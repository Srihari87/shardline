# Exchange: cost of durability (development container)

Comparison only; not a benchmark to quote as absolute performance.

| | |
|---|---|
| Date | 2026-12-03 |
| Machine | Apple M4 laptop, Docker Desktop Linux VM (arm64) |
| Build | Release, GCC 13 (Ubuntu 24.04) |
| Command | `build-linux-rel/exchange/exchange_bench --backend {pread,io_uring} --orders 200000` |

```
backend=pread
match-only       177316 cmds   8433011 cmds/s  mean     0.07 us  p50    0.04  p99    0.25  p99.9     0.62  max    549.71 us
journal          177316 cmds    538603 cmds/s  mean     1.80 us  p50    0.75  p99    3.71  p99.9     8.71  max  17926.92 us
journal+fsync      4422 cmds      1920 cmds/s  mean   520.76 us  p50  284.25  p99 1767.21  p99.9  3197.46  max   9096.29 us
backend=io_uring
match-only       177316 cmds   7334760 cmds/s  mean     0.09 us  p50    0.04  p99    0.38  p99.9     1.50  max    641.21 us
journal          177316 cmds     40247 cmds/s  mean    24.70 us  p50   23.75  p99   39.50  p99.9   173.62  max  40293.12 us
journal+fsync      4422 cmds      2333 cmds/s  mean   428.39 us  p50  315.21  p99 1711.50  p99.9  2732.12  max   8788.92 us
```

The `max` of the journal rows (18–40 ms) is a memtable flush running inline
on the order that filled it.
