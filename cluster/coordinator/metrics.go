package coordinator

import (
	"context"
	"sort"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

// Latency histogram bucket upper bounds, in microseconds.
var bucketsUS = []float64{50, 100, 250, 500, 1e3, 2.5e3, 5e3, 1e4, 2.5e4, 5e4, 1e5, 2.5e5, 5e5, 1e6, 2.5e6, 5e6, 1e7}

type histogram struct {
	counts []uint64 // len(bucketsUS)+1; the last one is +Inf
	total  uint64
	errors uint64
	sumUS  float64
}

func newHistogram() *histogram { return &histogram{counts: make([]uint64, len(bucketsUS)+1)} }

func (h *histogram) add(us float64, failed bool) {
	i := sort.SearchFloat64s(bucketsUS, us)
	h.counts[i]++
	h.total++
	h.sumUS += us
	if failed {
		h.errors++
	}
}

func (h *histogram) clone() *histogram {
	c := *h
	c.counts = append([]uint64(nil), h.counts...)
	return &c
}

// minus returns h - o (counts since o was taken).
func (h *histogram) minus(o *histogram) *histogram {
	d := newHistogram()
	for i := range h.counts {
		d.counts[i] = h.counts[i] - o.counts[i]
	}
	d.total, d.errors, d.sumUS = h.total-o.total, h.errors-o.errors, h.sumUS-o.sumUS
	return d
}

// quantile returns the upper bound of the bucket holding quantile q (an
// estimate, accurate to one bucket).
func (h *histogram) quantile(q float64) float64 {
	if h.total == 0 {
		return 0
	}
	target := uint64(q*float64(h.total-1)) + 1
	var seen uint64
	for i, c := range h.counts {
		seen += c
		if seen >= target {
			if i < len(bucketsUS) {
				return bucketsUS[i]
			}
			return bucketsUS[len(bucketsUS)-1]
		}
	}
	return bucketsUS[len(bucketsUS)-1]
}

// Point is one second of coordinator traffic.
type Point struct {
	Time   int64   `json:"t"` // unix seconds
	Ops    uint64  `json:"ops"`
	Errors uint64  `json:"errors"`
	P50US  float64 `json:"p50_us"`
	P99US  float64 `json:"p99_us"`
}

// QueryRecord is one finished query, for the dashboard.
type QueryRecord struct {
	Time       int64   `json:"t"`
	Op         string  `json:"op"`
	Start      string  `json:"start"`
	End        string  `json:"end"`
	Prefix     string  `json:"prefix"`
	Pushdown   bool    `json:"pushdown"`
	Value      int64   `json:"value"`
	HasValue   bool    `json:"has_value"`
	Count      uint64  `json:"count"`
	BytesMoved uint64  `json:"bytes_moved"`
	Shards     uint32  `json:"shards"`
	Retries    uint32  `json:"retries"`
	Millis     float64 `json:"ms"`
	Error      string  `json:"error,omitempty"`
}

type metrics struct {
	mu       sync.Mutex
	byMethod map[string]*histogram
	all      *histogram
	last     *histogram // cumulative snapshot at the previous tick
	series   []Point    // last seriesLen seconds
	queries  []QueryRecord
	stop     chan struct{}
}

const (
	seriesLen  = 120
	keepRecent = 20
)

func newMetrics() *metrics {
	m := &metrics{byMethod: map[string]*histogram{}, all: newHistogram(), last: newHistogram(), stop: make(chan struct{})}
	go m.sample()
	return m
}

func (m *metrics) observe(method string, d time.Duration, failed bool) {
	us := float64(d.Microseconds())
	m.mu.Lock()
	defer m.mu.Unlock()
	h := m.byMethod[method]
	if h == nil {
		h = newHistogram()
		m.byMethod[method] = h
	}
	h.add(us, failed)
	m.all.add(us, failed)
}

func (m *metrics) sample() {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-m.stop:
			return
		case now := <-t.C:
			m.mu.Lock()
			d := m.all.minus(m.last)
			m.last = m.all.clone()
			m.series = append(m.series, Point{Time: now.Unix(), Ops: d.total, Errors: d.errors,
				P50US: d.quantile(0.5), P99US: d.quantile(0.99)})
			if len(m.series) > seriesLen {
				m.series = m.series[len(m.series)-seriesLen:]
			}
			m.mu.Unlock()
		}
	}
}

func (m *metrics) recordQuery(r QueryRecord) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.queries = append(m.queries, r)
	if len(m.queries) > keepRecent {
		m.queries = m.queries[len(m.queries)-keepRecent:]
	}
}

// MethodStats summarizes one RPC method since the coordinator started.
type MethodStats struct {
	Method string  `json:"method"`
	Calls  uint64  `json:"calls"`
	Errors uint64  `json:"errors"`
	MeanUS float64 `json:"mean_us"`
	P50US  float64 `json:"p50_us"`
	P99US  float64 `json:"p99_us"`
}

func (m *metrics) methods() []MethodStats {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []MethodStats
	for name, h := range m.byMethod {
		ms := MethodStats{Method: name, Calls: h.total, Errors: h.errors, P50US: h.quantile(0.5), P99US: h.quantile(0.99)}
		if h.total > 0 {
			ms.MeanUS = h.sumUS / float64(h.total)
		}
		out = append(out, ms)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Method < out[j].Method })
	return out
}

// UnaryInterceptor times every coordinator RPC for the dashboard and /metrics.
func (s *Server) UnaryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		start := time.Now()
		resp, err := h(ctx, req)
		method := info.FullMethod[strings.LastIndex(info.FullMethod, "/")+1:]
		s.metrics.observe(method, time.Since(start), err != nil && status.Code(err) != 5 /* NotFound is an answer */)
		return resp, err
	}
}
