package clustertest

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Srihari87/shardline/cluster/coordinator"
	"github.com/Srihari87/shardline/cluster/kvpb"
)

func getJSON(t *testing.T, url string, v any) int {
	t.Helper()
	r, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	if v != nil {
		if err := json.NewDecoder(r.Body).Decode(v); err != nil {
			t.Fatal(err)
		}
	}
	return r.StatusCode
}

func post(t *testing.T, url, contentType, body string) (int, map[string]any) {
	t.Helper()
	r, err := http.Post(url, contentType, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	out := map[string]any{}
	_ = json.NewDecoder(r.Body).Decode(&out)
	return r.StatusCode, out
}

func TestDashboardAPI(t *testing.T) {
	c := newCluster(t, coordinator.Config{})
	srv := httptest.NewServer(c.coord.HTTPHandler())
	defer srv.Close()

	// load through the HTTP API, then the same query both ways
	if code, out := post(t, srv.URL+"/api/load", "application/json", `{"n":3000}`); code != 200 || out["keys"] != float64(3000) {
		t.Fatalf("load: %d %v", code, out)
	}
	_, push := post(t, srv.URL+"/api/query", "application/json", `{"op":"sum","pushdown":true}`)
	_, ship := post(t, srv.URL+"/api/query", "application/json", `{"op":"sum","pushdown":false}`)
	// values are i % 1000 for i in 0..2999: 3 * 499500
	if push["value"] != float64(1498500) || ship["value"] != push["value"] {
		t.Fatalf("sum: pushdown %v, shipped %v", push, ship)
	}
	if push["bytes_moved"].(float64)*20 > ship["bytes_moved"].(float64) {
		t.Fatalf("pushdown moved %v bytes vs %v", push["bytes_moved"], ship["bytes_moved"])
	}
	// gRPC traffic shows up in the RPC metrics
	if _, err := c.client.Get(ctx(t), &kvpb.ClientKey{Key: []byte("a0000000")}); err != nil {
		t.Fatal(err)
	}

	var ov struct {
		MapVersion uint64                `json:"map_version"`
		Shards     []struct{ ID uint32 } `json:"shards"`
		Nodes      []struct {
			Addr   string
			Up     bool
			Shards []struct {
				Shard  uint32
				Writes uint64
			}
		} `json:"nodes"`
		Methods []struct {
			Method string
			Calls  uint64
		} `json:"methods"`
		Queries []struct {
			Op         string
			Pushdown   bool
			BytesMoved uint64 `json:"bytes_moved"`
		} `json:"queries"`
	}
	if code := getJSON(t, srv.URL+"/api/overview", &ov); code != 200 {
		t.Fatalf("overview: %d", code)
	}
	raw := map[string]any{}
	getJSON(t, srv.URL+"/api/overview", &raw)
	for _, n := range raw["nodes"].([]any) {
		for _, sh := range n.(map[string]any)["shards"].([]any) {
			if _, ok := sh.(map[string]any)["shard"]; !ok {
				t.Fatal("a shard entry has no id (zero values must not be omitted)")
			}
		}
	}
	if len(ov.Shards) != 6 || len(ov.Nodes) != 3 {
		t.Fatalf("overview shape: %d shards, %d nodes", len(ov.Shards), len(ov.Nodes))
	}
	var writes uint64
	for _, n := range ov.Nodes {
		if !n.Up || len(n.Shards) != 2 {
			t.Fatalf("node %s: up=%v shards=%d", n.Addr, n.Up, len(n.Shards))
		}
		for _, s := range n.Shards {
			writes += s.Writes
		}
	}
	if writes != 3000 {
		t.Fatalf("engine stats count %d writes, want 3000", writes)
	}
	if len(ov.Queries) != 2 || !ov.Queries[0].Pushdown || ov.Queries[1].Pushdown {
		t.Fatalf("recent queries: %+v", ov.Queries)
	}
	found := false
	for _, m := range ov.Methods {
		found = found || (m.Method == "Get" && m.Calls == 1)
	}
	if !found {
		t.Fatalf("Get not counted in methods: %+v", ov.Methods)
	}

	// a node going down shows up as down, the overview still answers
	c.nodes[0].Faults.Down.Store(true)
	getJSON(t, srv.URL+"/api/overview", &ov)
	down := 0
	for _, n := range ov.Nodes {
		if !n.Up {
			down++
		}
	}
	if down != 1 {
		t.Fatalf("%d nodes down, want 1", down)
	}
	c.nodes[0].Faults.Down.Store(false)

	// the per-second series fills in
	time.Sleep(1200 * time.Millisecond)
	var series []map[string]float64
	getJSON(t, srv.URL+"/api/series", &series)
	if len(series) == 0 {
		t.Fatal("no series points")
	}

	// Prometheus text
	r, _ := http.Get(srv.URL + "/metrics")
	body, _ := io.ReadAll(r.Body)
	r.Body.Close()
	if !strings.Contains(string(body), `shardline_coordinator_rpc_seconds_count{method="Put"} 3000`) {
		t.Fatalf("metrics missing dashboard loads:\n%s", body)
	}
	if !strings.Contains(string(body), `shardline_coordinator_rpc_seconds_count{method="Get"} 1`) {
		t.Fatalf("metrics missing Get count:\n%s", body)
	}

	// the UI files are served with strict headers
	r, _ = http.Get(srv.URL + "/")
	page, _ := io.ReadAll(r.Body)
	r.Body.Close()
	if r.StatusCode != 200 || !strings.Contains(string(page), "<title>Shardline Dashboard</title>") {
		t.Fatalf("index: %d", r.StatusCode)
	}
	if csp := r.Header.Get("Content-Security-Policy"); !strings.Contains(csp, "default-src 'self'") {
		t.Fatalf("missing CSP: %q", csp)
	}
}

func TestDashboardRejectsBadRequests(t *testing.T) {
	c := newCluster(t, coordinator.Config{})
	srv := httptest.NewServer(c.coord.HTTPHandler())
	defer srv.Close()
	for _, tc := range []struct {
		path, ctype, body string
		want              int
	}{
		{"/api/load", "application/json", `{"n":0}`, 400},
		{"/api/load", "application/json", `{"n":50001}`, 400},
		{"/api/load", "application/json", `{"n":10,"extra":1}`, 400},                                        // unknown field
		{"/api/load", "text/plain", `{"n":10}`, 415},                                                        // not JSON
		{"/api/query", "application/json", `{"op":"drop table"}`, 400},                                      // unknown op
		{"/api/query", "application/json", `{"op":"sum","start":"` + strings.Repeat("x", 5000) + `"}`, 400}, // body too large
	} {
		if code, out := post(t, srv.URL+tc.path, tc.ctype, tc.body); code != tc.want {
			t.Errorf("%s %.40s: got %d %v, want %d", tc.path, tc.body, code, out, tc.want)
		}
	}
	// writes only through POST: a GET must not load anything
	if r, _ := http.Get(srv.URL + "/api/load"); r.StatusCode != http.StatusNotFound && r.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("GET /api/load: %d", r.StatusCode)
	}
}
