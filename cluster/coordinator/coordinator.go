// Package coordinator is the client-facing service: it routes keys to
// shards, merges range scans, runs aggregate queries across shards
// (scatter-gather with pushdown), and runs long queries as jobs.
package coordinator

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Srihari87/shardline/cluster/kvpb"
	"github.com/Srihari87/shardline/cluster/node"
	"github.com/Srihari87/shardline/cluster/shardmap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Config tunes failure handling and backpressure.
type Config struct {
	ShardTimeout  time.Duration // per attempt of a per-shard call
	Retries       int           // extra attempts for retryable failures
	MaxParallel   int           // shard calls in flight per query
	MaxJobs       int           // running jobs at once
	JobDeadline   time.Duration // a job fails after this long
	KeepFinished  int           // finished jobs kept for Status
	MaxScanResult int           // pairs returned by one Scan call
}

func (c *Config) defaults() {
	if c.ShardTimeout == 0 {
		c.ShardTimeout = 5 * time.Second
	}
	if c.Retries == 0 {
		c.Retries = 3
	}
	if c.MaxParallel == 0 {
		c.MaxParallel = 8
	}
	if c.MaxJobs == 0 {
		c.MaxJobs = 64
	}
	if c.JobDeadline == 0 {
		c.JobDeadline = 10 * time.Minute
	}
	if c.KeepFinished == 0 {
		c.KeepFinished = 1000
	}
	if c.MaxScanResult == 0 {
		c.MaxScanResult = 10000
	}
}

type Server struct {
	kvpb.UnimplementedCoordinatorServer
	cfg  Config
	meta kvpb.MetaClient

	mu    sync.RWMutex
	m     *kvpb.ShardMap
	conns map[string]*grpc.ClientConn

	metrics *metrics

	jobMu    sync.Mutex
	jobs     map[string]*job
	finished []string // ids of finished jobs, oldest first
	running  int
}

func New(cfg Config, meta kvpb.MetaClient) *Server {
	cfg.defaults()
	return &Server{cfg: cfg, meta: meta, conns: map[string]*grpc.ClientConn{}, jobs: map[string]*job{},
		metrics: newMetrics()}
}

// Close cancels running jobs and closes node connections.
func (s *Server) Close() {
	select {
	case <-s.metrics.stop:
	default:
		close(s.metrics.stop)
	}
	s.jobMu.Lock()
	for _, j := range s.jobs {
		j.cancel()
	}
	s.jobMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.conns {
		c.Close()
	}
	s.conns = map[string]*grpc.ClientConn{}
}

// ── shard map and connections ───────────────────────────────────────────────

func (s *Server) refresh(ctx context.Context) error {
	m, err := s.meta.GetShardMap(ctx, &kvpb.GetShardMapRequest{})
	if err != nil {
		return err
	}
	if err := shardmap.Validate(m); err != nil {
		return err
	}
	s.mu.Lock()
	if s.m == nil || m.Version >= s.m.Version {
		s.m = m
	}
	s.mu.Unlock()
	return nil
}

func (s *Server) shardMap(ctx context.Context) (*kvpb.ShardMap, error) {
	s.mu.RLock()
	m := s.m
	s.mu.RUnlock()
	if m != nil {
		return m, nil
	}
	if err := s.refresh(ctx); err != nil {
		return nil, status.Errorf(codes.Unavailable, "shard map: %v", err)
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.m, nil
}

func (s *Server) client(addr string) (kvpb.NodeClient, error) {
	s.mu.RLock()
	c := s.conns[addr]
	s.mu.RUnlock()
	if c == nil {
		s.mu.Lock()
		if c = s.conns[addr]; c == nil {
			var err error
			c, err = grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				s.mu.Unlock()
				return nil, err
			}
			s.conns[addr] = c
		}
		s.mu.Unlock()
	}
	return kvpb.NewNodeClient(c), nil
}

func isWrongShard(err error) bool {
	st, ok := status.FromError(err)
	return ok && st.Code() == codes.FailedPrecondition && strings.HasPrefix(st.Message(), node.WrongShardPrefix)
}

func retryable(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Aborted:
		return true
	}
	return isWrongShard(err)
}

// withShard calls fn on the shard owning key. A wrong-shard answer means
// our map is stale: refresh it once and try again.
func (s *Server) withShard(ctx context.Context, key []byte, fn func(context.Context, kvpb.NodeClient, *kvpb.Shard, uint64) error) error {
	for attempt := 0; ; attempt++ {
		m, err := s.shardMap(ctx)
		if err != nil {
			return err
		}
		sh := shardmap.Lookup(m, key)
		c, err := s.client(sh.Node)
		if err != nil {
			return status.Error(codes.Unavailable, err.Error())
		}
		cctx, cancel := context.WithTimeout(ctx, s.cfg.ShardTimeout)
		err = fn(cctx, c, sh, m.Version)
		cancel()
		if err == nil || !isWrongShard(err) || attempt > 0 {
			return err
		}
		if rerr := s.refresh(ctx); rerr != nil { // the caller's ctx: cctx is done
			return err
		}
	}
}

func checkKey(k []byte) error {
	if len(k) == 0 || len(k) > node.MaxKey {
		return status.Error(codes.InvalidArgument, "key must be 1..64KiB")
	}
	return nil
}

// ── key-value API ───────────────────────────────────────────────────────────

func (s *Server) Get(ctx context.Context, r *kvpb.ClientKey) (*kvpb.GetResponse, error) {
	if err := checkKey(r.Key); err != nil {
		return nil, err
	}
	var resp *kvpb.GetResponse
	err := s.withShard(ctx, r.Key, func(cctx context.Context, c kvpb.NodeClient, sh *kvpb.Shard, v uint64) (err error) {
		resp, err = c.Get(cctx, &kvpb.KeyRequest{Shard: sh.Id, Key: r.Key, MapVersion: v})
		return err
	})
	return resp, err
}

func (s *Server) Put(ctx context.Context, r *kvpb.ClientPut) (*kvpb.Empty, error) {
	if err := checkKey(r.Key); err != nil {
		return nil, err
	}
	err := s.withShard(ctx, r.Key, func(cctx context.Context, c kvpb.NodeClient, sh *kvpb.Shard, v uint64) error {
		_, err := c.Put(cctx, &kvpb.PutRequest{Shard: sh.Id, Key: r.Key, Value: r.Value, MapVersion: v})
		return err
	})
	return &kvpb.Empty{}, err
}

func (s *Server) Delete(ctx context.Context, r *kvpb.ClientKey) (*kvpb.Empty, error) {
	if err := checkKey(r.Key); err != nil {
		return nil, err
	}
	err := s.withShard(ctx, r.Key, func(cctx context.Context, c kvpb.NodeClient, sh *kvpb.Shard, v uint64) error {
		_, err := c.Delete(cctx, &kvpb.KeyRequest{Shard: sh.Id, Key: r.Key, MapVersion: v})
		return err
	})
	return &kvpb.Empty{}, err
}

// Scan walks the shards overlapping the range in key order (range
// partitioning: concatenating them is already sorted), paging each one.
func (s *Server) Scan(ctx context.Context, r *kvpb.ClientScan) (*kvpb.ClientScanResponse, error) {
	limit := int(r.Limit)
	if limit <= 0 || limit > s.cfg.MaxScanResult {
		limit = s.cfg.MaxScanResult
	}
	m, err := s.shardMap(ctx)
	if err != nil {
		return nil, err
	}
	out := &kvpb.ClientScanResponse{}
	for _, sh := range shardmap.Overlapping(m, r.Start, r.End) {
		start, end := shardmap.Clip(sh, r.Start, r.End)
		for len(out.Pairs) < limit {
			var resp *kvpb.ScanResponse
			err := s.callShard(ctx, sh, func(cctx context.Context, c kvpb.NodeClient) (err error) {
				resp, err = c.Scan(cctx, &kvpb.ScanRequest{Shard: sh.Id, Start: start, End: end,
					Limit: uint32(limit - len(out.Pairs)), MapVersion: m.Version})
				return err
			}, nil)
			if err != nil {
				return nil, err
			}
			out.Pairs = append(out.Pairs, resp.Pairs...)
			if len(resp.Resume) == 0 {
				break
			}
			start = resp.Resume
		}
		if len(out.Pairs) >= limit {
			out.Pairs = out.Pairs[:limit]
			break
		}
	}
	return out, nil
}

// callShard runs fn against a shard's node with a per-attempt timeout,
// retrying retryable failures with exponential backoff.
func (s *Server) callShard(ctx context.Context, sh *kvpb.Shard, fn func(context.Context, kvpb.NodeClient) error, retries *atomic.Uint32) error {
	var err error
	for attempt := 0; attempt <= s.cfg.Retries; attempt++ {
		if attempt > 0 {
			if retries != nil {
				retries.Add(1)
			}
			select {
			case <-time.After(time.Duration(10<<attempt) * time.Millisecond):
			case <-ctx.Done():
				return status.FromContextError(ctx.Err()).Err()
			}
			if isWrongShard(err) {
				_ = s.refresh(ctx)
			}
		}
		var c kvpb.NodeClient
		if c, err = s.client(sh.Node); err != nil {
			err = status.Error(codes.Unavailable, err.Error())
			continue
		}
		cctx, cancel := context.WithTimeout(ctx, s.cfg.ShardTimeout)
		err = fn(cctx, c)
		cancel()
		if err == nil || !retryable(err) || ctx.Err() != nil {
			break
		}
	}
	if err != nil && ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	if err != nil {
		return status.Errorf(status.Code(err), "shard %d (%s): %s", sh.Id, sh.Node, status.Convert(err).Message())
	}
	return nil
}

// ── queries ─────────────────────────────────────────────────────────────────

func (s *Server) Run(ctx context.Context, q *kvpb.Query) (*kvpb.QueryResult, error) {
	return s.run(ctx, q, nil)
}

// parseInt64 matches the engine's std::from_chars: optional '-', digits only.
func parseInt64(b []byte) (int64, bool) {
	if len(b) == 0 || len(b) > 20 {
		return 0, false
	}
	neg := b[0] == '-'
	if neg {
		b = b[1:]
		if len(b) == 0 {
			return 0, false
		}
	}
	var u uint64
	for _, c := range b {
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if u > (math.MaxUint64-d)/10 {
			return 0, false
		}
		u = u*10 + d
	}
	if neg {
		if u > 1<<63 {
			return 0, false
		}
		return -int64(u), true // -1<<63 wraps to itself: correct
	}
	if u > math.MaxInt64 {
		return 0, false
	}
	return int64(u), true
}

// aggregateRows is the no-pushdown path: every row of the shard range comes
// to the coordinator and is aggregated here.
func (s *Server) aggregateRows(ctx context.Context, sh *kvpb.Shard, q *kvpb.Query, version uint64, moved *atomic.Uint64, retries *atomic.Uint32) (*kvpb.Partial, error) {
	p := &kvpb.Partial{Min: math.MaxInt64, Max: math.MinInt64}
	start, end := shardmap.Clip(sh, q.Start, q.End)
	for {
		var resp *kvpb.ScanResponse
		err := s.callShard(ctx, sh, func(cctx context.Context, c kvpb.NodeClient) (err error) {
			resp, err = c.Scan(cctx, &kvpb.ScanRequest{Shard: sh.Id, Start: start, End: end, MapVersion: version})
			return err
		}, retries)
		if err != nil {
			return nil, err
		}
		for _, kv := range resp.Pairs {
			moved.Add(uint64(len(kv.Key) + len(kv.Value)))
			if len(q.Prefix) > 0 && !strings.HasPrefix(string(kv.Key), string(q.Prefix)) {
				continue
			}
			p.Count++
			x, ok := parseInt64(kv.Value)
			if !ok {
				p.Skipped++
				continue
			}
			p.Numeric++
			sum := p.Sum + x
			if (x > 0 && sum < p.Sum) || (x < 0 && sum > p.Sum) {
				return nil, status.Error(codes.InvalidArgument, "sum overflows int64")
			}
			p.Sum = sum
			p.Min = min(p.Min, x)
			p.Max = max(p.Max, x)
		}
		if len(resp.Resume) == 0 {
			return p, nil
		}
		start = resp.Resume
	}
}

// run is scatter-gather: one call per overlapping shard, at most MaxParallel
// at a time, each retried on its own; partial results are merged at the end.
// progress (optional) is called as each shard finishes.
func (s *Server) run(ctx context.Context, q *kvpb.Query, progress func(done, total int)) (*kvpb.QueryResult, error) {
	start := time.Now()
	res, err := s.runQuery(ctx, q, progress)
	rec := QueryRecord{Time: start.Unix(), Op: q.Op.String(), Start: string(q.Start), End: string(q.End),
		Prefix: string(q.Prefix), Pushdown: q.Pushdown, Millis: float64(time.Since(start).Microseconds()) / 1000}
	if err != nil {
		rec.Error = status.Convert(err).Message()
	} else {
		rec.Value, rec.HasValue, rec.Count = res.Value, res.HasValue, res.Count
		rec.BytesMoved, rec.Shards, rec.Retries = res.BytesMoved, res.Shards, res.Retries
	}
	s.metrics.recordQuery(rec)
	return res, err
}

func (s *Server) runQuery(ctx context.Context, q *kvpb.Query, progress func(done, total int)) (*kvpb.QueryResult, error) {
	m, err := s.shardMap(ctx)
	if err != nil {
		return nil, err
	}
	shards := shardmap.Overlapping(m, q.Start, q.End)
	partials := make([]*kvpb.Partial, len(shards))
	var moved atomic.Uint64
	var retries atomic.Uint32
	var done atomic.Int32
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	sem := make(chan struct{}, s.cfg.MaxParallel)
	errs := make(chan error, len(shards))
	var wg sync.WaitGroup
	for i, sh := range shards {
		wg.Add(1)
		go func(i int, sh *kvpb.Shard) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				errs <- status.FromContextError(ctx.Err()).Err()
				return
			}
			var p *kvpb.Partial
			var err error
			if q.Pushdown {
				err = s.callShard(ctx, sh, func(cctx context.Context, c kvpb.NodeClient) (e error) {
					p, e = c.Aggregate(cctx, &kvpb.AggregateRequest{Shard: sh.Id, Start: q.Start, End: q.End,
						Prefix: q.Prefix, MapVersion: m.Version})
					return e
				}, &retries)
				if err == nil {
					moved.Add(uint64(proto.Size(p)))
				}
			} else {
				p, err = s.aggregateRows(ctx, sh, q, m.Version, &moved, &retries)
			}
			if err != nil {
				errs <- err
				cancel() // no point finishing the other shards
				return
			}
			partials[i] = p
			if progress != nil {
				progress(int(done.Add(1)), len(shards))
			}
		}(i, sh)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			return nil, err
		}
	}

	res := &kvpb.QueryResult{Op: q.Op, Shards: uint32(len(shards)), BytesMoved: moved.Load(), Retries: retries.Load()}
	var numeric uint64
	mn, mx := int64(math.MaxInt64), int64(math.MinInt64)
	var sum int64
	for _, p := range partials {
		res.Count += p.Count
		numeric += p.Numeric
		next := sum + p.Sum
		if (p.Sum > 0 && next < sum) || (p.Sum < 0 && next > sum) {
			return nil, status.Error(codes.InvalidArgument, "sum overflows int64")
		}
		sum = next
		if p.Numeric > 0 {
			mn, mx = min(mn, p.Min), max(mx, p.Max)
		}
	}
	switch q.Op {
	case kvpb.AggOp_COUNT:
		res.Value, res.HasValue = int64(res.Count), true
	case kvpb.AggOp_SUM:
		res.Value, res.HasValue = sum, true
	case kvpb.AggOp_MIN:
		res.Value, res.HasValue = mn, numeric > 0
	case kvpb.AggOp_MAX:
		res.Value, res.HasValue = mx, numeric > 0
	default:
		return nil, status.Error(codes.InvalidArgument, "unknown operation")
	}
	if !res.HasValue {
		res.Value = 0
	}
	return res, nil
}

// ── jobs ────────────────────────────────────────────────────────────────────

type job struct {
	cancel context.CancelFunc
	mu     sync.Mutex
	st     *kvpb.JobStatus
}

func (j *job) snapshot() *kvpb.JobStatus {
	j.mu.Lock()
	defer j.mu.Unlock()
	return proto.Clone(j.st).(*kvpb.JobStatus)
}

func newID() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// Submit starts a query in the background and returns its id at once.
func (s *Server) Submit(_ context.Context, q *kvpb.Query) (*kvpb.JobId, error) {
	id, err := newID()
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	s.jobMu.Lock()
	if s.running >= s.cfg.MaxJobs {
		s.jobMu.Unlock()
		return nil, status.Errorf(codes.ResourceExhausted, "%d jobs already running", s.running)
	}
	s.running++
	// Detached from the Submit call, bounded by the job deadline.
	ctx, cancel := context.WithTimeout(context.Background(), s.cfg.JobDeadline)
	j := &job{cancel: cancel, st: &kvpb.JobStatus{Id: id, State: kvpb.JobState_RUNNING}}
	s.jobs[id] = j
	s.jobMu.Unlock()

	q = proto.Clone(q).(*kvpb.Query)
	go func() {
		defer cancel()
		res, err := s.run(ctx, q, func(done, total int) {
			j.mu.Lock()
			j.st.ShardsDone, j.st.ShardsTotal = uint32(done), uint32(total)
			j.mu.Unlock()
		})
		j.mu.Lock()
		switch {
		case j.st.State == kvpb.JobState_CANCELLED:
		case err != nil:
			j.st.State = kvpb.JobState_FAILED
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				j.st.Error = fmt.Sprintf("deadline of %s exceeded: %v", s.cfg.JobDeadline, err)
			} else {
				j.st.Error = status.Convert(err).Message()
			}
		default:
			j.st.State, j.st.Result = kvpb.JobState_DONE, res
			j.st.ShardsDone = res.Shards
			j.st.ShardsTotal = res.Shards
		}
		j.mu.Unlock()
		s.finish(id)
	}()
	return &kvpb.JobId{Id: id}, nil
}

// finish keeps at most KeepFinished finished jobs around for Status.
func (s *Server) finish(id string) {
	s.jobMu.Lock()
	defer s.jobMu.Unlock()
	s.running--
	s.finished = append(s.finished, id)
	for len(s.finished) > s.cfg.KeepFinished {
		delete(s.jobs, s.finished[0])
		s.finished = s.finished[1:]
	}
}

func (s *Server) lookup(id string) (*job, error) {
	s.jobMu.Lock()
	defer s.jobMu.Unlock()
	j := s.jobs[id]
	if j == nil {
		return nil, status.Errorf(codes.NotFound, "no job %q", id)
	}
	return j, nil
}

func (s *Server) Status(_ context.Context, r *kvpb.JobId) (*kvpb.JobStatus, error) {
	j, err := s.lookup(r.Id)
	if err != nil {
		return nil, err
	}
	return j.snapshot(), nil
}

// Cancel stops a running job; cancelling a finished job changes nothing.
func (s *Server) Cancel(_ context.Context, r *kvpb.JobId) (*kvpb.JobStatus, error) {
	j, err := s.lookup(r.Id)
	if err != nil {
		return nil, err
	}
	j.mu.Lock()
	if j.st.State == kvpb.JobState_RUNNING {
		j.st.State = kvpb.JobState_CANCELLED
		j.st.Error = "cancelled by request"
	}
	j.mu.Unlock()
	j.cancel()
	return j.snapshot(), nil
}
