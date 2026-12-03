// Package node serves the shards assigned to one address. Each shard is its
// own engine directory, so shards can later be moved independently.
package node

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Srihari87/shardline/cluster/engine"
	"github.com/Srihari87/shardline/cluster/kvpb"
	"github.com/Srihari87/shardline/cluster/shardmap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Request limits, enforced before anything reaches the engine.
const (
	MaxKey       = 64 << 10
	MaxValue     = 16 << 20
	MaxScanLimit = 10000
)

// Config for a node.
type Config struct {
	Addr     string // the address in the shard map that means "me"
	Dir      string // shard-<id> directories are created under it
	Backend  string // engine I/O backend
	Sync     bool
	Memtable int // engine memtable bytes (0 = default)
}

// Faults lets tests make this node misbehave.
type Faults struct {
	Down           atomic.Bool  // every call fails with Unavailable
	FailAggregates atomic.Int32 // fail the next N Aggregate calls with Unavailable
	AggregateDelay atomic.Int64 // nanoseconds to sleep in Aggregate (honors cancellation)
}

type Server struct {
	kvpb.UnimplementedNodeServer
	cfg    Config
	meta   kvpb.MetaClient
	Faults Faults

	mu  sync.RWMutex
	m   *kvpb.ShardMap
	dbs map[uint32]*engine.DB
}

func New(cfg Config, meta kvpb.MetaClient) (*Server, error) {
	if cfg.Addr == "" || cfg.Dir == "" {
		return nil, errors.New("node: Addr and Dir are required")
	}
	if cfg.Backend == "" {
		cfg.Backend = "pread"
	}
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, err
	}
	return &Server{cfg: cfg, meta: meta, dbs: map[uint32]*engine.DB{}}, nil
}

// Refresh fetches the shard map, opens engines for newly assigned shards
// and closes engines for shards no longer assigned here.
func (s *Server) Refresh(ctx context.Context) error {
	m, err := s.meta.GetShardMap(ctx, &kvpb.GetShardMapRequest{})
	if err != nil {
		return err
	}
	if err := shardmap.Validate(m); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.m != nil && m.Version < s.m.Version {
		return nil // never go back to an older map
	}
	mine := map[uint32]bool{}
	for _, sh := range m.Shards {
		if sh.Node != s.cfg.Addr {
			continue
		}
		mine[sh.Id] = true
		if s.dbs[sh.Id] == nil {
			dir := filepath.Join(s.cfg.Dir, fmt.Sprintf("shard-%d", sh.Id))
			db, err := engine.Open(dir, s.cfg.Backend, s.cfg.Sync, s.cfg.Memtable)
			if err != nil {
				return fmt.Errorf("open shard %d: %w", sh.Id, err)
			}
			s.dbs[sh.Id] = db
		}
	}
	for id, db := range s.dbs {
		if !mine[id] {
			db.Close()
			delete(s.dbs, id)
		}
	}
	s.m = m
	return nil
}

// RefreshLoop polls the metadata service until ctx ends.
func (s *Server) RefreshLoop(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			_ = s.Refresh(ctx)
		}
	}
}

// Close closes every engine.
func (s *Server) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, db := range s.dbs {
		db.Close()
		delete(s.dbs, id)
	}
}

// WrongShardPrefix starts the message of a wrong-shard error, which tells the
// caller to refresh its map and retry.
const WrongShardPrefix = "wrong shard"

// shardFor checks that this node serves shard id and that key (if any) is in
// it, under the node's current map.
func (s *Server) shardFor(id uint32, key []byte, checkKey bool) (*engine.DB, *kvpb.Shard, error) {
	if s.Faults.Down.Load() {
		return nil, nil, status.Error(codes.Unavailable, "node is down (fault injection)")
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.m == nil {
		return nil, nil, status.Error(codes.Unavailable, "node has no shard map yet")
	}
	for _, sh := range s.m.Shards {
		if sh.Id != id {
			continue
		}
		db := s.dbs[id]
		if sh.Node != s.cfg.Addr || db == nil || (checkKey && !shardmap.Contains(sh, key)) {
			break
		}
		return db, sh, nil
	}
	return nil, nil, status.Errorf(codes.FailedPrecondition, "%s: map version %d", WrongShardPrefix, s.m.Version)
}

func checkKey(k []byte) error {
	if len(k) == 0 || len(k) > MaxKey {
		return status.Error(codes.InvalidArgument, "key must be 1..64KiB")
	}
	return nil
}

func internal(err error) error { return status.Error(codes.Internal, err.Error()) }

func (s *Server) Get(_ context.Context, r *kvpb.KeyRequest) (*kvpb.GetResponse, error) {
	if err := checkKey(r.Key); err != nil {
		return nil, err
	}
	db, _, err := s.shardFor(r.Shard, r.Key, true)
	if err != nil {
		return nil, err
	}
	v, ok, err := db.Get(r.Key)
	if err != nil {
		return nil, internal(err)
	}
	return &kvpb.GetResponse{Found: ok, Value: v}, nil
}

func (s *Server) Put(_ context.Context, r *kvpb.PutRequest) (*kvpb.Empty, error) {
	if err := checkKey(r.Key); err != nil {
		return nil, err
	}
	if len(r.Value) > MaxValue {
		return nil, status.Error(codes.InvalidArgument, "value larger than 16MiB")
	}
	db, _, err := s.shardFor(r.Shard, r.Key, true)
	if err != nil {
		return nil, err
	}
	if err := db.Put(r.Key, r.Value); err != nil {
		return nil, internal(err)
	}
	return &kvpb.Empty{}, nil
}

func (s *Server) Delete(_ context.Context, r *kvpb.KeyRequest) (*kvpb.Empty, error) {
	if err := checkKey(r.Key); err != nil {
		return nil, err
	}
	db, _, err := s.shardFor(r.Shard, r.Key, true)
	if err != nil {
		return nil, err
	}
	if err := db.Delete(r.Key); err != nil {
		return nil, internal(err)
	}
	return &kvpb.Empty{}, nil
}

func (s *Server) Scan(_ context.Context, r *kvpb.ScanRequest) (*kvpb.ScanResponse, error) {
	db, sh, err := s.shardFor(r.Shard, nil, false)
	if err != nil {
		return nil, err
	}
	limit := int(r.Limit)
	if limit <= 0 || limit > MaxScanLimit {
		limit = MaxScanLimit
	}
	start, end := shardmap.Clip(sh, r.Start, r.End)
	pairs, more, err := db.Scan(start, end, limit)
	if err != nil {
		return nil, internal(err)
	}
	resp := &kvpb.ScanResponse{}
	for _, p := range pairs {
		resp.Pairs = append(resp.Pairs, &kvpb.KV{Key: p.Key, Value: p.Value})
	}
	if more && len(pairs) > 0 {
		resp.Resume = append(append([]byte{}, pairs[len(pairs)-1].Key...), 0) // next key after the last
	}
	return resp, nil
}

func (s *Server) Aggregate(ctx context.Context, r *kvpb.AggregateRequest) (*kvpb.Partial, error) {
	db, sh, err := s.shardFor(r.Shard, nil, false)
	if err != nil {
		return nil, err
	}
	if n := s.Faults.FailAggregates.Load(); n > 0 && s.Faults.FailAggregates.CompareAndSwap(n, n-1) {
		return nil, status.Error(codes.Unavailable, "injected failure")
	}
	if d := time.Duration(s.Faults.AggregateDelay.Load()); d > 0 {
		select {
		case <-time.After(d):
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}
	start, end := shardmap.Clip(sh, r.Start, r.End)
	p, err := db.Aggregate(start, end, r.Prefix)
	if err != nil {
		return nil, internal(err)
	}
	return &kvpb.Partial{Count: p.Count, Numeric: p.Numeric, Skipped: p.Skipped, Sum: p.Sum,
		Min: p.Min, Max: p.Max, BytesScanned: p.BytesScanned}, nil
}

// Stats reports engine counters for every shard served here.
func (s *Server) Stats(context.Context, *kvpb.StatsRequest) (*kvpb.NodeStats, error) {
	if s.Faults.Down.Load() {
		return nil, status.Error(codes.Unavailable, "node is down (fault injection)")
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := &kvpb.NodeStats{Node: s.cfg.Addr}
	if s.m != nil {
		out.MapVersion = s.m.Version
	}
	for id, db := range s.dbs {
		st, err := db.Stats()
		if err != nil {
			return nil, internal(err)
		}
		out.Shards = append(out.Shards, &kvpb.ShardStats{Shard: id, Writes: st.Writes,
			WalAppends: st.WalAppends, WalSyncs: st.WalSyncs, Flushes: st.Flushes,
			Compactions: st.Compactions, WriteStalls: st.WriteStalls, UserBytes: st.UserBytes,
			FlushBytes: st.FlushBytes, CompactionBytes: st.CompactionBytes, CacheHits: st.CacheHits,
			CacheMisses: st.CacheMisses, BloomSkips: st.BloomSkips, Sstables: st.SSTables,
			MemtableEntries: st.MemtableEntries})
	}
	sort.Slice(out.Shards, func(i, j int) bool { return out.Shards[i].Shard < out.Shards[j].Shard })
	return out, nil
}
