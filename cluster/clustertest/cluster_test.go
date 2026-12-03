// Integration tests: a real cluster in one process (metadata service, three
// nodes backed by the C++ engine, and a coordinator), talking gRPC over
// localhost TCP. Run with -race.
package clustertest

import (
	"context"
	"fmt"
	"math/rand"
	"net"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/Srihari87/shardline/cluster/coordinator"
	"github.com/Srihari87/shardline/cluster/kvpb"
	"github.com/Srihari87/shardline/cluster/meta"
	"github.com/Srihari87/shardline/cluster/node"
	"github.com/Srihari87/shardline/cluster/shardmap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type cluster struct {
	meta    *meta.Server
	metaC   kvpb.MetaClient
	nodes   []*node.Server
	addrs   []string
	coord   *coordinator.Server
	client  kvpb.CoordinatorClient
	cleanup []func()
}

func listen(t *testing.T) (net.Listener, string) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return l, l.Addr().String()
}

func serve(t *testing.T, c *cluster, l net.Listener, register func(*grpc.Server)) {
	s := grpc.NewServer()
	register(s)
	go s.Serve(l)
	c.cleanup = append(c.cleanup, s.Stop)
}

func dial(t *testing.T, c *cluster, addr string) *grpc.ClientConn {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	c.cleanup = append(c.cleanup, func() { conn.Close() })
	return conn
}

// newCluster starts 3 nodes with 6 range shards split at b,e,h,m,s.
func newCluster(t *testing.T, cfg coordinator.Config) *cluster {
	t.Helper()
	c := &cluster{}
	t.Cleanup(func() {
		for i := len(c.cleanup) - 1; i >= 0; i-- {
			c.cleanup[i]()
		}
	})
	var lns []net.Listener
	for i := 0; i < 3; i++ {
		l, addr := listen(t)
		lns = append(lns, l)
		c.addrs = append(c.addrs, addr)
	}
	var splits [][]byte
	for _, s := range []string{"b", "e", "h", "m", "s"} {
		splits = append(splits, []byte(s))
	}
	m, err := shardmap.New(1, c.addrs, splits)
	if err != nil {
		t.Fatal(err)
	}
	if c.meta, err = meta.New(m); err != nil {
		t.Fatal(err)
	}
	ml, maddr := listen(t)
	serve(t, c, ml, func(s *grpc.Server) { kvpb.RegisterMetaServer(s, c.meta) })
	c.metaC = kvpb.NewMetaClient(dial(t, c, maddr))

	for i, l := range lns {
		n, err := node.New(node.Config{Addr: c.addrs[i], Dir: t.TempDir(), Sync: false, Memtable: 64 << 10}, c.metaC)
		if err != nil {
			t.Fatal(err)
		}
		if err := n.Refresh(context.Background()); err != nil {
			t.Fatal(err)
		}
		c.cleanup = append(c.cleanup, n.Close)
		serve(t, c, l, func(s *grpc.Server) { kvpb.RegisterNodeServer(s, n) })
		c.nodes = append(c.nodes, n)
	}

	c.coord = coordinator.New(cfg, c.metaC)
	c.cleanup = append(c.cleanup, c.coord.Close)
	cl, caddr := listen(t)
	cs := grpc.NewServer(grpc.UnaryInterceptor(c.coord.UnaryInterceptor()))
	kvpb.RegisterCoordinatorServer(cs, c.coord)
	go cs.Serve(cl)
	c.cleanup = append(c.cleanup, cs.Stop)
	c.client = kvpb.NewCoordinatorClient(dial(t, c, caddr))
	return c
}

func ctx(t *testing.T) context.Context {
	c, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return c
}

// load writes n keys spread over every shard (first letters a..z) with
// numeric values, returning the model.
func load(t *testing.T, c *cluster, n int) map[string]string {
	model := map[string]string{}
	rng := rand.New(rand.NewSource(1))
	for i := 0; i < n; i++ {
		k := fmt.Sprintf("%c%06d", 'a'+rune(i%26), i)
		v := strconv.Itoa(rng.Intn(2000) - 1000)
		if i%17 == 0 {
			v = "not-a-number"
		}
		if _, err := c.client.Put(ctx(t), &kvpb.ClientPut{Key: []byte(k), Value: []byte(v)}); err != nil {
			t.Fatal(err)
		}
		model[k] = v
	}
	return model
}

func TestRoutingGetPutDelete(t *testing.T) {
	c := newCluster(t, coordinator.Config{})
	model := load(t, c, 600)
	for i := 0; i < 600; i += 3 {
		k := fmt.Sprintf("%c%06d", 'a'+rune(i%26), i)
		if _, err := c.client.Delete(ctx(t), &kvpb.ClientKey{Key: []byte(k)}); err != nil {
			t.Fatal(err)
		}
		delete(model, k)
	}
	for i := 0; i < 600; i++ {
		k := fmt.Sprintf("%c%06d", 'a'+rune(i%26), i)
		r, err := c.client.Get(ctx(t), &kvpb.ClientKey{Key: []byte(k)})
		if err != nil {
			t.Fatal(err)
		}
		want, ok := model[k]
		if r.Found != ok || (ok && string(r.Value) != want) {
			t.Fatalf("%s: got (%v,%q), want (%v,%q)", k, r.Found, r.Value, ok, want)
		}
	}
	if len(model) != 400 {
		t.Fatalf("model has %d keys", len(model))
	}
	// every shard (two per node) holds part of the data
	m, _ := c.metaC.GetShardMap(ctx(t), &kvpb.GetShardMapRequest{})
	for _, sh := range m.Shards {
		r, err := c.client.Scan(ctx(t), &kvpb.ClientScan{Start: sh.Start, End: sh.End, Limit: 1})
		if err != nil || len(r.Pairs) == 0 {
			t.Fatalf("shard %d on %s is empty: %v", sh.Id, sh.Node, err)
		}
	}
}

func TestInvalidRequestsAreRejected(t *testing.T) {
	c := newCluster(t, coordinator.Config{})
	cases := []error{
		func() error { _, e := c.client.Put(ctx(t), &kvpb.ClientPut{Key: nil, Value: []byte("v")}); return e }(),
		func() error {
			_, e := c.client.Put(ctx(t), &kvpb.ClientPut{Key: make([]byte, node.MaxKey+1)})
			return e
		}(),
		func() error { _, e := c.client.Get(ctx(t), &kvpb.ClientKey{}); return e }(),
		func() error { _, e := c.client.Status(ctx(t), &kvpb.JobId{Id: "nope"}); return e }(),
		func() error { _, e := c.client.Run(ctx(t), &kvpb.Query{Op: kvpb.AggOp(99), Pushdown: true}); return e }(),
	}
	want := []codes.Code{codes.InvalidArgument, codes.InvalidArgument, codes.InvalidArgument, codes.NotFound, codes.InvalidArgument}
	for i, err := range cases {
		if status.Code(err) != want[i] {
			t.Errorf("case %d: got %v, want %v", i, err, want[i])
		}
	}
}

func TestScanAcrossShardsIsOrderedAndLimited(t *testing.T) {
	c := newCluster(t, coordinator.Config{})
	model := load(t, c, 900)
	var keys []string
	for k := range model {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	r, err := c.client.Scan(ctx(t), &kvpb.ClientScan{})
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Pairs) != len(keys) {
		t.Fatalf("got %d pairs, want %d", len(r.Pairs), len(keys))
	}
	for i, p := range r.Pairs {
		if string(p.Key) != keys[i] || string(p.Value) != model[keys[i]] {
			t.Fatalf("pair %d: got %s, want %s", i, p.Key, keys[i])
		}
	}
	// a range spanning three shards, with a limit inside the second
	r, err = c.client.Scan(ctx(t), &kvpb.ClientScan{Start: []byte("c"), End: []byte("n"), Limit: 70})
	if err != nil {
		t.Fatal(err)
	}
	var want []string
	for _, k := range keys {
		if k >= "c" && k < "n" {
			want = append(want, k)
		}
	}
	want = want[:70]
	for i, p := range r.Pairs {
		if string(p.Key) != want[i] {
			t.Fatalf("limited scan %d: got %s, want %s", i, p.Key, want[i])
		}
	}
	if len(r.Pairs) != 70 {
		t.Fatalf("limit not applied: %d", len(r.Pairs))
	}
}

func expected(model map[string]string, start, end, prefix string, op kvpb.AggOp) (int64, bool, uint64) {
	var count, numeric uint64
	var sum int64
	mn, mx := int64(1<<62), int64(-1<<62)
	for k, v := range model {
		if k < start || (end != "" && k >= end) || len(k) < len(prefix) || k[:len(prefix)] != prefix {
			continue
		}
		count++
		x, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			continue
		}
		numeric++
		sum += x
		mn, mx = min(mn, x), max(mx, x)
	}
	switch op {
	case kvpb.AggOp_COUNT:
		return int64(count), true, count
	case kvpb.AggOp_SUM:
		return sum, true, count
	}
	if numeric == 0 {
		return 0, false, count // MIN/MAX of nothing: no value
	}
	if op == kvpb.AggOp_MIN {
		return mn, true, count
	}
	return mx, true, count
}

func TestQueriesMatchAModelWithAndWithoutPushdown(t *testing.T) {
	c := newCluster(t, coordinator.Config{})
	model := load(t, c, 2000)
	for _, q := range []struct{ start, end, prefix string }{{"", "", ""}, {"c", "n", ""}, {"", "", "q"}, {"d", "f", "e0"}, {"zz", "", ""}} {
		for _, op := range []kvpb.AggOp{kvpb.AggOp_COUNT, kvpb.AggOp_SUM, kvpb.AggOp_MIN, kvpb.AggOp_MAX} {
			want, has, count := expected(model, q.start, q.end, q.prefix, op)
			var moved [2]uint64
			for i, push := range []bool{true, false} {
				r, err := c.client.Run(ctx(t), &kvpb.Query{Start: []byte(q.start), End: []byte(q.end), Prefix: []byte(q.prefix), Op: op, Pushdown: push})
				if err != nil {
					t.Fatal(err)
				}
				if r.Value != want || r.HasValue != has || r.Count != count {
					t.Fatalf("%v %v push=%v: got (%d,%v,%d), want (%d,%v,%d)", q, op, push, r.Value, r.HasValue, r.Count, want, has, count)
				}
				moved[i] = r.BytesMoved
			}
			if count > 100 && moved[0]*20 > moved[1] {
				t.Errorf("%v: pushdown moved %d bytes vs %d without", q, moved[0], moved[1])
			}
		}
	}
}

func TestStaleShardMapIsRefreshedOnWrongShard(t *testing.T) {
	c := newCluster(t, coordinator.Config{})
	if _, err := c.client.Put(ctx(t), &kvpb.ClientPut{Key: []byte("k1"), Value: []byte("1")}); err != nil {
		t.Fatal(err)
	}
	// Move the split between shards 3 [h,m) and 4 [m,s) to "l": key "l5" now
	// belongs to shard 4 on a different node. The coordinator still has v1.
	m, _ := c.metaC.GetShardMap(ctx(t), &kvpb.GetShardMapRequest{})
	m.Version = 2
	m.Shards[3].End, m.Shards[4].Start = []byte("l"), []byte("l")
	if _, err := c.metaC.SetShardMap(ctx(t), &kvpb.SetShardMapRequest{Map: m}); err != nil {
		t.Fatal(err)
	}
	for _, n := range c.nodes {
		if err := n.Refresh(ctx(t)); err != nil {
			t.Fatal(err)
		}
	}
	// stale route -> wrong shard -> refresh -> retry on the right node
	if _, err := c.client.Put(ctx(t), &kvpb.ClientPut{Key: []byte("l5"), Value: []byte("x")}); err != nil {
		t.Fatalf("put after map change: %v", err)
	}
	r, err := c.client.Get(ctx(t), &kvpb.ClientKey{Key: []byte("l5")})
	if err != nil || !r.Found || string(r.Value) != "x" {
		t.Fatalf("get after map change: %v %v", r, err)
	}
	// and the meta service refuses a version that skips ahead or goes back
	m.Version = 5
	if _, err := c.metaC.SetShardMap(ctx(t), &kvpb.SetShardMapRequest{Map: m}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition, got %v", err)
	}
}

func waitJob(t *testing.T, c *cluster, id string) *kvpb.JobStatus {
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		st, err := c.client.Status(ctx(t), &kvpb.JobId{Id: id})
		if err != nil {
			t.Fatal(err)
		}
		if st.State != kvpb.JobState_RUNNING {
			return st
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("job did not finish")
	return nil
}

func TestJobsCompleteRetryAndFail(t *testing.T) {
	c := newCluster(t, coordinator.Config{ShardTimeout: 2 * time.Second, Retries: 3})
	model := load(t, c, 1200)
	want, _, _ := expected(model, "", "", "", kvpb.AggOp_SUM)

	// transient failures on one node: retried, job still succeeds
	c.nodes[1].Faults.FailAggregates.Store(2)
	id, err := c.client.Submit(ctx(t), &kvpb.Query{Op: kvpb.AggOp_SUM, Pushdown: true})
	if err != nil {
		t.Fatal(err)
	}
	st := waitJob(t, c, id.Id)
	if st.State != kvpb.JobState_DONE || st.Result.Value != want || st.Result.Retries == 0 {
		t.Fatalf("job with transient failures: %v", st)
	}
	if st.ShardsDone != 6 || st.ShardsTotal != 6 {
		t.Fatalf("progress: %d/%d", st.ShardsDone, st.ShardsTotal)
	}

	// a node that stays down: the job fails and names the shard
	c.nodes[2].Faults.Down.Store(true)
	id, _ = c.client.Submit(ctx(t), &kvpb.Query{Op: kvpb.AggOp_COUNT, Pushdown: true})
	st = waitJob(t, c, id.Id)
	if st.State != kvpb.JobState_FAILED || st.Error == "" {
		t.Fatalf("job with a dead node: %v", st)
	}
	t.Logf("failure reported as: %s", st.Error)
	c.nodes[2].Faults.Down.Store(false)
}

func TestCancelStopsARunningJob(t *testing.T) {
	c := newCluster(t, coordinator.Config{ShardTimeout: 30 * time.Second})
	load(t, c, 100)
	for _, n := range c.nodes {
		n.Faults.AggregateDelay.Store(int64(20 * time.Second))
	}
	id, err := c.client.Submit(ctx(t), &kvpb.Query{Op: kvpb.AggOp_COUNT, Pushdown: true})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	start := time.Now()
	st, err := c.client.Cancel(ctx(t), &kvpb.JobId{Id: id.Id})
	if err != nil || st.State != kvpb.JobState_CANCELLED {
		t.Fatalf("cancel: %v %v", st, err)
	}
	st = waitJob(t, c, id.Id)
	if st.State != kvpb.JobState_CANCELLED {
		t.Fatalf("state after cancel: %v", st.State)
	}
	// the job's goroutines stop promptly (the shard calls honor cancellation)
	if time.Since(start) > 3*time.Second {
		t.Fatalf("cancel took %v", time.Since(start))
	}
}

func TestJobLimitAppliesBackpressure(t *testing.T) {
	c := newCluster(t, coordinator.Config{MaxJobs: 2, ShardTimeout: 30 * time.Second})
	for _, n := range c.nodes {
		n.Faults.AggregateDelay.Store(int64(10 * time.Second))
	}
	var ids []string
	for i := 0; i < 2; i++ {
		id, err := c.client.Submit(ctx(t), &kvpb.Query{Op: kvpb.AggOp_COUNT, Pushdown: true})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id.Id)
	}
	if _, err := c.client.Submit(ctx(t), &kvpb.Query{Op: kvpb.AggOp_COUNT, Pushdown: true}); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("third job: expected ResourceExhausted, got %v", err)
	}
	for _, id := range ids {
		c.client.Cancel(ctx(t), &kvpb.JobId{Id: id})
	}
}

func TestConcurrentClients(t *testing.T) {
	c := newCluster(t, coordinator.Config{})
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 150; i++ {
				k := []byte(fmt.Sprintf("%c-w%d-%d", 'a'+rune((w*7+i)%26), w, i))
				if _, err := c.client.Put(context.Background(), &kvpb.ClientPut{Key: k, Value: []byte("1")}); err != nil {
					errs <- err
					return
				}
				if i%25 == 0 {
					if _, err := c.client.Run(context.Background(), &kvpb.Query{Op: kvpb.AggOp_SUM, Pushdown: true}); err != nil {
						errs <- err
						return
					}
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	r, err := c.client.Run(ctx(t), &kvpb.Query{Op: kvpb.AggOp_SUM, Pushdown: true})
	if err != nil || r.Value != 8*150 {
		t.Fatalf("sum after concurrent writes: %v %v", r, err)
	}
}
