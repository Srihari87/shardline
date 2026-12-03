package coordinator

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"io/fs"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Srihari87/shardline/cluster/kvpb"
	"google.golang.org/grpc/status"
)

//go:embed ui
var uiFiles embed.FS

const (
	maxBody    = 4 << 10
	maxLoadKey = 50000
)

// HTTPHandler serves the dashboard (/), its JSON API (/api/...) and
// Prometheus metrics (/metrics). It can write data (/api/load) and run
// queries, so bind it to localhost or a private network.
func (s *Server) HTTPHandler() http.Handler {
	ui, _ := fs.Sub(uiFiles, "ui")
	mux := http.NewServeMux()
	mux.Handle("GET /", http.FileServer(http.FS(ui)))
	mux.HandleFunc("GET /api/overview", s.handleOverview)
	mux.HandleFunc("GET /api/series", s.handleSeries)
	mux.HandleFunc("POST /api/query", s.handleQuery)
	mux.HandleFunc("POST /api/load", s.handleLoad)
	mux.HandleFunc("GET /metrics", s.handleMetrics)
	return securityHeaders(mux)
}

func securityHeaders(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Security-Policy", "default-src 'self'; img-src 'self' data:; frame-ancestors 'none'")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("X-Frame-Options", "DENY")
		h.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func httpError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	if !strings.HasPrefix(r.Header.Get("Content-Type"), "application/json") {
		httpError(w, http.StatusUnsupportedMediaType, "send application/json")
		return false
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		httpError(w, http.StatusBadRequest, "bad request body: "+err.Error())
		return false
	}
	return true
}

// ── overview ────────────────────────────────────────────────────────────────

// shardStats mirrors kvpb.ShardStats with every field always present (the
// generated struct omits zero values, which would drop shard id 0).
type shardStats struct {
	Shard           uint32 `json:"shard"`
	Writes          uint64 `json:"writes"`
	WalAppends      uint64 `json:"wal_appends"`
	WalSyncs        uint64 `json:"wal_syncs"`
	Flushes         uint64 `json:"flushes"`
	Compactions     uint64 `json:"compactions"`
	WriteStalls     uint64 `json:"write_stalls"`
	UserBytes       uint64 `json:"user_bytes"`
	FlushBytes      uint64 `json:"flush_bytes"`
	CompactionBytes uint64 `json:"compaction_bytes"`
	CacheHits       uint64 `json:"cache_hits"`
	CacheMisses     uint64 `json:"cache_misses"`
	BloomSkips      uint64 `json:"bloom_skips"`
	SSTables        uint64 `json:"sstables"`
	MemtableEntries uint64 `json:"memtable_entries"`
}

func toShardStats(in []*kvpb.ShardStats) []shardStats {
	out := make([]shardStats, 0, len(in))
	for _, x := range in {
		out = append(out, shardStats{x.Shard, x.Writes, x.WalAppends, x.WalSyncs, x.Flushes, x.Compactions,
			x.WriteStalls, x.UserBytes, x.FlushBytes, x.CompactionBytes, x.CacheHits, x.CacheMisses,
			x.BloomSkips, x.Sstables, x.MemtableEntries})
	}
	return out
}

type nodeView struct {
	Addr       string       `json:"addr"`
	Up         bool         `json:"up"`
	Error      string       `json:"error,omitempty"`
	MapVersion uint64       `json:"map_version"`
	Shards     []shardStats `json:"shards"`
}

type shardView struct {
	ID    uint32 `json:"id"`
	Start string `json:"start"`
	End   string `json:"end"`
	Node  string `json:"node"`
}

type overview struct {
	MapVersion uint64         `json:"map_version"`
	Shards     []shardView    `json:"shards"`
	Nodes      []nodeView     `json:"nodes"`
	Methods    []MethodStats  `json:"methods"`
	Queries    []QueryRecord  `json:"queries"`
	Jobs       map[string]int `json:"jobs"`
}

func (s *Server) handleOverview(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	_ = s.refresh(ctx) // show the newest map; fall back to the cached one
	m, err := s.shardMap(ctx)
	if err != nil {
		httpError(w, http.StatusServiceUnavailable, status.Convert(err).Message())
		return
	}
	out := overview{MapVersion: m.Version, Jobs: map[string]int{}}
	seen := map[string]bool{}
	var addrs []string
	for _, sh := range m.Shards {
		out.Shards = append(out.Shards, shardView{ID: sh.Id, Start: string(sh.Start), End: string(sh.End), Node: sh.Node})
		if !seen[sh.Node] {
			seen[sh.Node] = true
			addrs = append(addrs, sh.Node)
		}
	}
	sort.Strings(addrs)
	out.Nodes = make([]nodeView, len(addrs))
	var wg sync.WaitGroup
	for i, addr := range addrs {
		wg.Add(1)
		go func(i int, addr string) { // ask every node at once, 1s each
			defer wg.Done()
			v := nodeView{Addr: addr}
			c, err := s.client(addr)
			if err == nil {
				nctx, ncancel := context.WithTimeout(ctx, time.Second)
				var st *kvpb.NodeStats
				st, err = c.Stats(nctx, &kvpb.StatsRequest{})
				ncancel()
				if err == nil {
					v.Up, v.MapVersion, v.Shards = true, st.MapVersion, toShardStats(st.Shards)
				}
			}
			if err != nil {
				v.Error = status.Convert(err).Message()
			}
			out.Nodes[i] = v
		}(i, addr)
	}
	wg.Wait()
	out.Methods = s.metrics.methods()
	s.metrics.mu.Lock()
	out.Queries = append([]QueryRecord(nil), s.metrics.queries...)
	s.metrics.mu.Unlock()
	s.jobMu.Lock()
	for _, j := range s.jobs {
		out.Jobs[j.snapshot().State.String()]++
	}
	s.jobMu.Unlock()
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleSeries(w http.ResponseWriter, _ *http.Request) {
	s.metrics.mu.Lock()
	pts := append([]Point(nil), s.metrics.series...)
	s.metrics.mu.Unlock()
	writeJSON(w, http.StatusOK, pts)
}

// ── actions ─────────────────────────────────────────────────────────────────

type queryRequest struct {
	Op       string `json:"op"`
	Start    string `json:"start"`
	End      string `json:"end"`
	Prefix   string `json:"prefix"`
	Pushdown bool   `json:"pushdown"`
}

func (s *Server) handleQuery(w http.ResponseWriter, r *http.Request) {
	var q queryRequest
	if !decode(w, r, &q) {
		return
	}
	op, ok := kvpb.AggOp_value[strings.ToUpper(q.Op)]
	if !ok {
		httpError(w, http.StatusBadRequest, "op must be count, sum, min or max")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	start := time.Now()
	res, err := s.Run(ctx, &kvpb.Query{Op: kvpb.AggOp(op), Start: []byte(q.Start), End: []byte(q.End),
		Prefix: []byte(q.Prefix), Pushdown: q.Pushdown})
	s.metrics.observe("Run", time.Since(start), err != nil) // same counters as gRPC calls
	if err != nil {
		httpError(w, http.StatusBadGateway, status.Convert(err).Message())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"op": res.Op.String(), "value": res.Value, "has_value": res.HasValue,
		"count": res.Count, "bytes_moved": res.BytesMoved, "shards": res.Shards, "retries": res.Retries,
		"ms": float64(time.Since(start).Microseconds()) / 1000})
}

type loadRequest struct {
	N int `json:"n"`
}

// handleLoad writes N demo keys a0000000.. with numeric values (i % 1000),
// spread over every shard, so the dashboard has something to show.
func (s *Server) handleLoad(w http.ResponseWriter, r *http.Request) {
	var req loadRequest
	if !decode(w, r, &req) {
		return
	}
	if req.N < 1 || req.N > maxLoadKey {
		httpError(w, http.StatusBadRequest, fmt.Sprintf("n must be 1..%d", maxLoadKey))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
	defer cancel()
	start := time.Now()
	const workers = 8
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for g := 0; g < workers; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := g; i < req.N; i += workers {
				k := fmt.Sprintf("%c%07d", 'a'+rune(i%26), i)
				t0 := time.Now()
				_, err := s.Put(ctx, &kvpb.ClientPut{Key: []byte(k), Value: []byte(fmt.Sprint(i % 1000))})
				s.metrics.observe("Put", time.Since(t0), err != nil)
				if err != nil {
					errs <- err
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	if err := <-errs; err != nil {
		httpError(w, http.StatusBadGateway, status.Convert(err).Message())
		return
	}
	secs := time.Since(start).Seconds()
	writeJSON(w, http.StatusOK, map[string]any{"keys": req.N, "seconds": secs, "keys_per_sec": float64(req.N) / secs})
}

// ── Prometheus ──────────────────────────────────────────────────────────────

func (s *Server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	s.metrics.mu.Lock()
	defer s.metrics.mu.Unlock()
	names := make([]string, 0, len(s.metrics.byMethod))
	for n := range s.metrics.byMethod {
		names = append(names, n)
	}
	sort.Strings(names)
	fmt.Fprintln(w, "# HELP shardline_coordinator_rpc_seconds Coordinator RPC latency.")
	fmt.Fprintln(w, "# TYPE shardline_coordinator_rpc_seconds histogram")
	for _, n := range names {
		h := s.metrics.byMethod[n]
		var cum uint64
		for i, b := range bucketsUS {
			cum += h.counts[i]
			fmt.Fprintf(w, "shardline_coordinator_rpc_seconds_bucket{method=%q,le=\"%g\"} %d\n", n, b/1e6, cum)
		}
		fmt.Fprintf(w, "shardline_coordinator_rpc_seconds_bucket{method=%q,le=\"+Inf\"} %d\n", n, h.total)
		fmt.Fprintf(w, "shardline_coordinator_rpc_seconds_sum{method=%q} %g\n", n, h.sumUS/1e6)
		fmt.Fprintf(w, "shardline_coordinator_rpc_seconds_count{method=%q} %d\n", n, h.total)
	}
	fmt.Fprintln(w, "# HELP shardline_coordinator_rpc_errors_total Failed coordinator RPCs.")
	fmt.Fprintln(w, "# TYPE shardline_coordinator_rpc_errors_total counter")
	for _, n := range names {
		fmt.Fprintf(w, "shardline_coordinator_rpc_errors_total{method=%q} %d\n", n, s.metrics.byMethod[n].errors)
	}
}
