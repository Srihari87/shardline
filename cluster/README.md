# Cluster (L3 sharding + L4 distributed queries)

Go services around the C++ engine. Each node process serves some shards, each
shard is its own engine directory, and a coordinator routes clients to them.

```
 client ──gRPC──▶ coordinator ── routes by key range ──┬──▶ node1: shard 0, shard 3
                      │                                ├──▶ node2: shard 1
                      │  shard map (versioned)         └──▶ node3: shard 2
                      ▼                                        │ cgo
                    meta ◀──── nodes poll the map ────          ▼
                                                        C++ engine per shard
```

| Package | What it does |
|---|---|
| `engine` | cgo binding to `engine/include/shardline/c.h` |
| `shardmap` | range partitioning: validation, lookup, overlapping shards, clipping |
| `meta` | serves the shard map; accepts an update only as version current+1 |
| `node` | serves its shards; rejects keys it doesn't own ("wrong shard"); fault injection for tests |
| `coordinator` | client API: routing, scans, scatter-gather queries, jobs |
| `cmd/` | `shardline-meta`, `shardline-node`, `shardline-coord`, `shardline-cli` |
| `clustertest` | integration tests: a real cluster in one process over TCP |

## Design

**Range partitioning.** Shard *i* owns `[start_i, start_{i+1})`. Range scans
stay on the few shards that hold the range, and concatenating shard results
in shard order is already sorted, with no merge step. (Hash partitioning would
spread every scan over every shard.)

**Versioned shard map.** The metadata service holds the map; nodes poll it
and serve only the shards assigned to them. A node checks every request
against its current map and answers `FailedPrecondition: wrong shard` for a
key it doesn't own. The coordinator then refreshes its map and retries once.
Updates must be exactly version current+1, so two concurrent updates can't
silently overwrite each other.

**Scatter-gather with pushdown.** A query (`COUNT`, `SUM`, `MIN`, `MAX` over
a key range, optionally a key prefix) goes to every overlapping shard in
parallel, at most `MaxParallel` at a time. With pushdown, each node scans its
own data inside the engine (`shardline_aggregate`) and returns a ~20-byte
partial. Without it, every row travels to the coordinator. Each result
reports `bytes_moved`:

```
SUM = 9990000 count=20001 shards=4 bytes_moved=74         (pushdown)
SUM = 9990000 count=20001 shards=4 bytes_moved=217810     (no pushdown)
```

**Failures.** Every per-shard call has a timeout. Unavailable, deadline and
wrong-shard errors are retried with exponential backoff (3 retries by
default). A shard that still fails fails the query, naming the shard and
node, and cancels the other shard calls of that query.

**Jobs.** `Submit` starts a query in the background and returns a random
128-bit id. `Status` shows progress (shards done / total) and the result;
`Cancel` stops it and its in-flight shard calls. Jobs have a deadline, at most
`MaxJobs` run at once (more are rejected with `ResourceExhausted`), and
finished jobs are kept for `Status` up to a limit.

**Limits.** Keys 1 byte..64 KiB, values up to 16 MiB, at most 10,000 pairs
per scan page. Checked at the coordinator, the node and the C API.
Integer parsing for SUM/MIN/MAX is identical in the engine and the
coordinator (optional `-`, digits only, overflow-checked).

## Run it

```bash
docker compose up --build -d                    # meta, 3 nodes, coordinator
docker compose exec coord shardline-cli load 20000
docker compose exec coord shardline-cli query sum
docker compose exec coord shardline-cli query sum -no-pushdown
docker compose exec coord shardline-cli query count -prefix z
id=$(docker compose exec -T coord shardline-cli submit max -start h -end p)
docker compose exec coord shardline-cli status "$id"
docker compose stop node2                       # its shards now fail, naming the shard
docker compose down -v
```

Without Docker (macOS or Linux):

```bash
eval "$(cluster/build-engine.sh)"       # builds the engine for cgo, sets CGO_LDFLAGS
cd cluster && go build -o bin/ ./cmd/...
```

## Dashboard and metrics

`shardline-coord -http 127.0.0.1:8080` serves:

| Path | What |
|---|---|
| `/` | Dashboard: shard map and node health, live requests/s and p50/p99, per-shard engine metrics, query console (pushdown vs not), recorded benchmarks |
| `/api/overview`, `/api/series` | The JSON behind it; nodes report engine counters through the `Node.Stats` RPC |
| `/api/query`, `/api/load` | Run a query; load up to 50,000 demo keys |
| `/metrics` | Prometheus histograms of coordinator RPC latency, and error counters |

Latency comes from a gRPC interceptor with fixed buckets, so p50/p99 are
accurate to one bucket. The page uses no external code; a strict Content
Security Policy, `nosniff` and `frame-ancestors 'none'` are set, request
bodies are capped at 4 KiB with unknown fields rejected, and all values are
inserted as text. It has no authentication: Compose publishes it on
localhost only.

Engine metrics with Compose's 256 KiB memtables after loading 50,000 keys:
1.2-1.4 writes per fsync (group commit across the 8 load workers), write
amplification 3.7-5.9x, block cache hit rate 93-97%.

## Tests

```bash
eval "$(cluster/build-engine.sh)" && cd cluster
go test -race ./...                                   # unit + integration
go test ./shardmap -run '^$' -fuzz=Fuzz -fuzztime=30s  # fuzz the router
```

`clustertest` starts a metadata service, three nodes on real engines and a
coordinator over localhost TCP, and checks:

- routing, puts, gets and deletes against a model; every shard receives data
- invalid requests rejected (empty and oversized keys, unknown jobs and ops)
- cross-shard scans in order, with limits that end inside a shard
- every query op, with and without pushdown, equal to a model over five
  ranges/prefixes, and pushdown moving at least 20× fewer bytes
- a split point moved under a stale coordinator: wrong shard → refresh → retry
- jobs: retries through transient failures, a node that stays down fails the
  job with the shard named, cancel stops a slow job within seconds, the job
  limit rejects extra jobs
- 8 concurrent clients writing and querying, under `-race`
- the dashboard API: loads, queries both ways, engine stats per shard,
  a node going down, the metrics series, Prometheus output, security
  headers, and rejected requests (bad JSON, unknown fields, oversized bodies)

CI also boots the Compose cluster and checks query results end to end
(`scripts/cluster-smoke.sh`).

## Not yet

- Replication (phase 5): a node is a single point of failure for its shards.
- Moving or splitting shards with their data (needs snapshots from phase 5).
- TLS and authentication between services: they use plaintext gRPC, so run
  them on a private network only.
