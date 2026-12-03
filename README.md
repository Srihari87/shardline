# uringkv

A crash-safe key-value storage engine in C++20 that does its disk I/O through
Linux **io_uring**, built in layers toward a small distributed database:
single-node engine → Raft replication → sharding → distributed queries.

The goal is to understand, and *measure*, what modern storage engines do:
write-ahead logging, crash recovery, log-structured storage, batched
asynchronous I/O, and later consensus and distributed query execution.

```
                client
                  │  gRPC
        ┌─────────▼──────────┐
 L4     │ Query coordinator   │  scatter-gather queries, async long-running jobs
        └──┬──────┬──────┬───┘
 L3     shard A  shard B  shard C      key space split across shards
           │       │       │
 L2     ┌──▼──┐ ┌──▼──┐ ┌──▼──┐
        │Raft │ │Raft │ │Raft │      3 replicas per shard
        └──┬──┘ └──┬──┘ └──┬──┘
 L1     io_uring LSM engine on every node        ◀── you are here
```

## Status

| Layer | What | Status |
|---|---|---|
| **L1** | Single-node engine: WAL, memtable, SSTables, recovery, pluggable I/O (`pread` / `io_uring`) | **Phase 1 in progress**: WAL, recovery, memtable, SSTables, flush + log rotation, reads across tables, range scans, both backends, tests, crash test, benchmark done; manifest next, then compaction (phase 3) and the Go layers |
| L2 | Raft replication | planned ([raft/](raft/README.md)) |
| L3 | Sharding | planned ([shard/](shard/README.md)) |
| L4 | Distributed queries | planned ([coordinator/](coordinator/README.md)) |
| App | **Durable exchange**: order matching on the engine | **working** ([exchange/](exchange/README.md)) |

Full plan with milestones: [docs/ROADMAP.md](docs/ROADMAP.md).

## What works today

- **Write-ahead log** with per-record CRC-32, torn-write detection, and
  truncation of a damaged tail on recovery.
- **Flush and log rotation**: a full memtable (4 MiB) is written to a new
  SSTable (tmp file, fsync, rename, directory fsync), then a fresh WAL starts
  and older ones are deleted, so data can be larger than memory.
- **Recovery**: on open, leftover `.tmp` files are removed, every SSTable is
  opened and every WAL is replayed in order. A crash at any point of a flush
  recovers to the right data.
- **Reads**: memtable first, then SSTables newest to oldest; a tombstone
  stops the search.
- **Range scans**: `DB::Scan(start, end, fn)` merges the memtable and every
  SSTable with a heap; the newest version of each key wins and deleted keys
  are skipped.
- **`DB` API**: `Put`, `Get`, `Delete`, `Scan`, and atomic `WriteBatch`
  (all-or-nothing after a crash), safe to call from multiple threads.
- **SSTables**: sorted, immutable files with 4 KiB data blocks, an in-memory
  block index (one block read per lookup), tombstones for deletes, and a
  CRC-32 on every block so damage is reported, never returned as data.
- **Two I/O backends** behind one interface, selectable at runtime:
  `pread` (one system call per operation) and `io_uring` (Linux).
- **Tests** run against every backend available on the machine (91 on Linux,
  48 on macOS), under AddressSanitizer and UBSan.
- **Crash test**: kills the writer with `SIGKILL` at random moments, including
  in the middle of flushes, and checks that every acknowledged write survived.
- **Benchmark** with p50 / p99 / p99.9 latency.
- **Durable exchange** ([exchange/](exchange/README.md)): a limit-order
  matching engine that journals every order with its fills in one atomic
  batch before acknowledging it, and rebuilds the identical book after
  `kill -9`.

## First finding: naive io_uring is slower

Release build, Linux container on an Apple M-series laptop, 100-byte values
(container numbers are for comparison only; see
[docs/BENCHMARKING.md](docs/BENCHMARKING.md)):

| Backend | Put, no fsync | Put, fsync each write | Get (in memory) |
|---|---|---|---|
| `pread`    | ~1 µs (1.0M ops/s) | ~430 µs | ~0.3 µs |
| `io_uring` | ~20 µs (49K ops/s) | ~510 µs | ~0.3 µs |

Once data is flushed, reads come from SSTables: about 19 µs with `pread`
and 63 µs with single `io_uring` reads; a 100-key range scan takes about
45 µs and 144 µs (details in
[docs/results/](docs/results/)).

Submitting **one small buffered write at a time** through io_uring and waiting
for it costs ~20× more than a plain `pwrite`: for buffered writes to regular
files the kernel often hands the work to a worker thread. io_uring pays off
with **batching (group commit), `O_DIRECT`, registered buffers and many
operations in flight**, which is exactly what phase 2 builds and measures.

## Quick start

### macOS (engine logic, `pread` backend only)

```bash
brew install cmake
cmake -S . -B build -DCMAKE_BUILD_TYPE=Debug -DURINGKV_SANITIZE=ON
cmake --build build -j
ctest --test-dir build --output-on-failure
```

### Linux (both backends)

```bash
sudo apt install build-essential cmake ninja-build liburing-dev
scripts/check.sh          # sanitizer build, tests, crash test, benchmark smoke
```

### Linux from a Mac, via Docker

```bash
scripts/dev-linux.sh scripts/check.sh   # same checks inside Ubuntu 24.04
scripts/dev-linux.sh                    # or an interactive shell
```

Need a free Linux machine? See [docs/SETUP.md](docs/SETUP.md).

### Benchmark and crash test

```bash
cmake -S . -B build-rel -DCMAKE_BUILD_TYPE=Release -DURINGKV_BUILD_TESTS=OFF
cmake --build build-rel -j
build-rel/bench/uringkv_bench --backend io_uring --ops 100000 --value-size 100 --sync 1
chaos/crash_test.sh 50 io_uring build-rel
```

## Using the engine

```cpp
#include "uringkv/db.h"

uringkv::Options opts;
opts.dir = "/tmp/mydb";
opts.backend = "io_uring";   // or "pread"
opts.sync = true;            // fsync the WAL before Put returns

std::unique_ptr<uringkv::DB> db;
uringkv::Status s = uringkv::DB::Open(opts, &db);
s = db->Put("user:42", "Srihari");
std::string value;
s = db->Get("user:42", &value);   // value == "Srihari"
s = db->Delete("user:42");
```

## Repository layout

| Path | Contents |
|---|---|
| `engine/include/uringkv/` | Public API: `db.h`, `wal.h`, `sstable.h`, `io_backend.h`, `status.h` |
| `engine/src/` | Engine implementation and the two I/O backends |
| `tests/` | GoogleTest unit tests (parameterized over backends) |
| `bench/` | `uringkv_bench` latency and throughput benchmark |
| `tools/` | `uringkv_crashtool`, used by the crash test |
| `exchange/` | Durable matching engine built on the engine (uses tick2trade's order book) |
| `chaos/` | Crash and fault-injection tests |
| `raft/`, `shard/`, `coordinator/` | Design notes for layers L2–L4 |
| `docs/` | Architecture, roadmap, setup, benchmarking |
| `docker/`, `scripts/` | Linux dev container and check scripts |

## Documentation

- [Architecture](docs/ARCHITECTURE.md): layers, WAL and SSTable formats, I/O model, durability
- [Roadmap](docs/ROADMAP.md): phases, checklists and what each one measures
- [Setup](docs/SETUP.md): building on macOS and Linux, and free ways to get Linux
- [Benchmarking](docs/BENCHMARKING.md): how to get numbers worth reporting

## License

MIT. See [LICENSE](LICENSE).
