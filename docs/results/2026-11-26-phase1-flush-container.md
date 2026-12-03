# Phase 1, step 2: reads from SSTables (development container)

Comparison only; not a benchmark to quote as absolute performance.

| | |
|---|---|
| Date | 2026-11-26 |
| Machine | Apple M4 laptop, Docker Desktop Linux VM (arm64), kernel 6.12 |
| Filesystem | container `/tmp` (overlay on the VM disk; reads mostly from the page cache) |
| Build | Release, GCC 13 (Ubuntu 24.04) |
| Settings | 100,000 keys, 100-byte values, `--sync 0`, default 4 MiB memtable (so most data is in SSTables) |

## Command

```bash
build-linux-rel/bench/shardline_bench --backend pread    --ops 100000 --value-size 100 --sync 0
build-linux-rel/bench/shardline_bench --backend io_uring --ops 100000 --value-size 100 --sync 0
```

## Results (single run each)

| Backend | Op | ops/s | mean | p50 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|
| pread | put | 700,245 | 1.41 µs | 0.75 µs | 1.54 µs | 6.04 µs | 16,717 µs |
| pread | get | 52,696 | 18.95 µs | 16.62 µs | 36.12 µs | 42.96 µs | 855 µs |
| io_uring | put | 45,876 | 21.75 µs | 19.67 µs | 29.46 µs | 35.83 µs | 31,690 µs |
| io_uring | get | 15,766 | 63.38 µs | 61.42 µs | 132.04 µs | 207.96 µs | 2,066 µs |

## Takeaways

- Reads now go to SSTables: a lookup checks the memtable, then tables newest
  to oldest, one block read each. Per-read cost went from ~0.3 µs (memory)
  to ~19 µs (`pread`).
- Single, synchronous io_uring reads are ~3× slower than `pread`, the same
  pattern as writes. Batching (phase 2) is what changes that.
- The `max` put latency (17–32 ms) is the flush: it runs inline on the
  writer that fills the memtable. Background flush is on the roadmap.

## Update 2026-12-03: range scans

Same setup, with `scan100` (1,000 scans of 100 consecutive keys from random
start points, across the memtable and 4 SSTables):

| Backend | Op | ops/s | mean | p50 | p99 | max |
|---|---|---|---|---|---|---|
| pread | scan100 | 22,113 | 45.20 µs | 47.42 µs | 70.38 µs | 136.33 µs |
| io_uring | scan100 | 6,924 | 144.37 µs | 152.79 µs | 242.62 µs | 273.33 µs |

A scan reads a few blocks per table one at a time; issuing those reads
together is exactly what batched io_uring submission (phase 2) is for.
