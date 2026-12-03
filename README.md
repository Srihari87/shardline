# Shardline

A crash-safe, log-structured key-value store in **C++20** that does its disk
I/O through Linux **io_uring**, with a sharded distributed layer in **Go**
and a durable order-matching engine built on top.

The goal is to understand, and *measure*, what storage engines and
distributed databases do: write-ahead logging, crash recovery, LSM trees,
batched asynchronous I/O, sharding, and distributed query execution.

```
 client ──gRPC──▶ coordinator ── routes by key range ──▶ node ─┐  (Go)
                    scatter-gather, pushdown, jobs       node ─┼── cgo
                                                         node ─┘
                                                           │
   C++ engine per shard: WAL + group commit ─▶ memtable ─▶ SSTables
                         (pread or io_uring)   background flush + compaction
```

## Status

| Layer | What | Status |
|---|---|---|
| **L1** | Storage engine: WAL, group commit, multi-version memtable, SSTables with bloom filters, MANIFEST, background flush and compaction, snapshots, `pread` / `io_uring` (plain, SQPOLL, registered files) | **done** (phases 1-3) |
| **L3** | Range sharding, versioned shard map, nodes over gRPC | **done** (phase 4, [cluster/](cluster/README.md)) |
| **L4** | Coordinator: routing, cross-shard scans, scatter-gather with pushdown, jobs | **done** (phase 4) |
| L2 | Raft replication | planned, phase 5 ([raft/](raft/README.md)) |
| App | **Durable exchange**: order matching on the engine | **done** ([exchange/](exchange/README.md)) |

Plan and what's deferred: [docs/ROADMAP.md](docs/ROADMAP.md). Design:
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Dashboard

![Shardline dashboard](docs/dashboard.png)

`docker compose up --build -d`, then open <http://localhost:8080>: node
health and the shard map, live request rate and latency, per-shard engine
metrics (writes per fsync, flushes, compactions, write amplification, cache
hit rate, bloom skips), and a query console that runs a query with and
without pushdown side by side. Prometheus metrics are at `/metrics`.
A static version with the recorded benchmark results is published at
<https://srihari87.github.io/shardline/>.

## Results

Release build in a Linux container (comparison only; raw numbers in
[docs/results/](docs/results/)):

| Measurement | Result |
|---|---|
| Group commit, fsync on every write | 1 writer 2,501 puts/s → 8 writers 9,753 puts/s (**3.9×**) |
| Put without fsync | `pread` ~0.8 µs, `io_uring` ~28 µs (one buffered write per submission) |
| Get from SSTables (no cache) | `pread` 8.6 µs, `io_uring` 26.7 µs |
| Cluster SUM over 20k keys | **74 bytes** moved with pushdown vs 217,810 without |
| Exchange: match / journal / journal+fsync | 0.04 µs / 0.88 µs / 281 µs (p50) |

**Findings.** Grouping writers is what makes fsync affordable. A single
io_uring operation submitted and waited for costs more than a direct system
call into the page cache, and batching reads did not change that in a VM where
every read is a page-cache hit. io_uring's advantage needs device latency to
hide (`O_DIRECT`, data larger than memory), which is the next measurement on
real hardware.

## How it is tested

- **Unit tests** over every I/O backend: 66 on macOS, 199 on Linux, under
  AddressSanitizer + UBSan, and again under ThreadSanitizer
- **Models**: scans, compaction and MultiGet compared against `std::map`
  after random operations, flushes and reopens
- **Crash tests**: `kill -9` at random moments (including mid-flush and
  mid-compaction); every acknowledged write must survive. The exchange's book,
  fills and queue order must equal a reference that never crashed.
- **Damage tests**: random bytes flipped or truncated in WALs, SSTables and
  the MANIFEST must give `Corruption`, never a crash or wrong data
- **Cluster**: integration tests over TCP with Go's race detector; fault
  injection (node down, transient failures, slow nodes); a stale shard map;
  fuzzing of the router; the Docker Compose cluster checked end to end in CI
- **Limits** on key and value sizes at every boundary (coordinator, node, C API)

## Quick start

### macOS (engine logic, `pread` backend only)

```bash
brew install cmake
cmake -S . -B build -DCMAKE_BUILD_TYPE=Debug -DSHARDLINE_SANITIZE=ON
cmake --build build -j
ctest --test-dir build --output-on-failure
```

### Linux (both backends)

```bash
sudo apt install build-essential cmake ninja-build liburing-dev
scripts/check.sh          # sanitizer build, tests, crash tests, benchmark smoke
```

### Linux from a Mac, via Docker

```bash
scripts/dev-linux.sh scripts/check.sh   # same checks inside Ubuntu 24.04
scripts/dev-linux.sh                    # or an interactive shell
```

Need a free Linux machine? See [docs/SETUP.md](docs/SETUP.md).

### The cluster

```bash
docker compose up --build -d
docker compose exec coord shardline-cli load 20000
docker compose exec coord shardline-cli query sum            # pushdown
docker compose exec coord shardline-cli query sum -no-pushdown
```

More in [cluster/README.md](cluster/README.md).

### Benchmark and crash test

```bash
cmake -S . -B build-rel -DCMAKE_BUILD_TYPE=Release -DSHARDLINE_BUILD_TESTS=OFF
cmake --build build-rel -j
build-rel/bench/shardline_bench --backend io_uring --ops 100000 --threads 8 --sync 1
bench/matrix.sh build-rel        # backend x threads x sync
chaos/crash_test.sh 50 io_uring build-rel
```

## Using the engine

```cpp
#include "shardline/db.h"

shardline::Options opts;
opts.dir = "/tmp/mydb";
opts.backend = "io_uring";   // or "pread"
opts.sync = true;            // fsync the WAL before Put returns

std::unique_ptr<shardline::DB> db;
shardline::Status s = shardline::DB::Open(opts, &db);
s = db->Put("user:42", "Srihari");
std::string value;
s = db->Get("user:42", &value);   // value == "Srihari"
s = db->Delete("user:42");
```

## Repository layout

| Path | Contents |
|---|---|
| `engine/` | C++ engine: `db`, `wal`, `sstable`, `block_cache`, I/O backends, C API (`c.h`) |
| `tests/` | GoogleTest suites, parameterized over backends |
| `bench/` | `shardline_bench` and `matrix.sh` |
| `cluster/` | Go: shard map, meta, node, coordinator, CLI, integration tests |
| `exchange/` | Durable matching engine (uses tick2trade's order book) |
| `chaos/`, `tools/` | Crash tests and their drivers |
| `raft/` | Design notes for replication (phase 5) |
| `docs/` | Architecture, roadmap, setup, benchmarking, results |
| `docker/`, `docker-compose.yml`, `scripts/` | Dev container, cluster image, checks |

## Documentation

- [Architecture](docs/ARCHITECTURE.md): layers, WAL and SSTable formats, I/O model, durability
- [Roadmap](docs/ROADMAP.md): phases, checklists and what each one measures
- [Setup](docs/SETUP.md): building on macOS and Linux, and free ways to get Linux
- [Benchmarking](docs/BENCHMARKING.md): how to get numbers worth reporting

## License

MIT. See [LICENSE](LICENSE).
