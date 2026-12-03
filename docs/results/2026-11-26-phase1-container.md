# Phase 1 baseline: pread vs io_uring (development container)

Comparison only; not a benchmark to quote as absolute performance.

| | |
|---|---|
| Date | 2026-11-26 |
| Machine | Apple M4 laptop, Docker Desktop Linux VM (arm64) |
| Kernel | 6.12.76-linuxkit |
| Filesystem | container `/tmp` (overlay on the VM disk) |
| Build | Release (`-DCMAKE_BUILD_TYPE=Release`), GCC 13 (Ubuntu 24.04) |
| Commit | phase 1 initial commit |

## Commands

```bash
build-linux-rel/bench/shardline_bench --backend pread    --ops 20000 --sync 0
build-linux-rel/bench/shardline_bench --backend io_uring --ops 20000 --sync 0
build-linux-rel/bench/shardline_bench --backend pread    --ops 2000  --sync 1
build-linux-rel/bench/shardline_bench --backend io_uring --ops 2000  --sync 1
```

## Results (single run each)

| Backend | Op | Sync | ops/s | mean | p50 | p99 | p99.9 |
|---|---|---|---|---|---|---|---|
| pread | put | off | 1,017,982 | 0.96 µs | 0.83 µs | 3.29 µs | 8.88 µs |
| pread | get | – | 3,258,722 | 0.29 µs | 0.25 µs | 0.67 µs | 1.12 µs |
| io_uring | put | off | 49,056 | 20.34 µs | 19.42 µs | 28.38 µs | 37.00 µs |
| io_uring | get | – | 3,207,548 | 0.29 µs | 0.29 µs | 0.58 µs | 1.17 µs |
| pread | put | on | 2,319 | 431 µs | 284 µs | 1,812 µs | 3,334 µs |
| io_uring | put | on | 1,968 | 508 µs | 321 µs | 2,734 µs | 3,231 µs |

`get` reads the in-memory table, so it does no I/O in phase 1.

## Takeaway

One small buffered write per submission makes io_uring ~20× slower than
`pwrite` without fsync; with fsync the device dominates and the two are
close. Phase 2 (group commit, O_DIRECT, registered buffers) targets this.
