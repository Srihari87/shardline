# Phases 2-4: group commit, batched reads, pushdown (development container)

Comparison only. Release build, GCC 13, Docker Desktop Linux VM (arm64) on an
Apple M4 laptop, 100-byte values, block cache off (`--cache-mb 0`) so reads go
to the backend. Single runs. Commands: `bench/matrix.sh build-linux-rel 30000`,
`shardline_bench --ops 200000 --cache-mb 0`, `exchange_bench --orders 100000`.

## Group commit (fsync on every write)

| Backend | 1 writer | 8 writers | speedup |
|---|---|---|---|
| pread | 2,501 puts/s (p50 284 µs) | 9,753 puts/s (p50 571 µs) | 3.9× |
| io_uring | ~2,300 puts/s | 7,301 puts/s | ~3.2× |
| io_uring_fixed | 2,525 puts/s | 9,729 puts/s | 3.9× |
| io_uring_sqpoll | 2,223 puts/s | 9,210 puts/s | 4.1× |

Eight writers share each fsync, so throughput grows almost 4× while each
write waits about twice as long (it waits for the group's fsync).

## Reads from SSTables (200,000 keys, no block cache, single thread)

| Backend | get p50 | multiget (16 keys) p50 | scan100 p50 |
|---|---|---|---|
| pread | 8.6 µs | 131 µs | 59 µs |
| io_uring | 26.7 µs | 168 µs | 148 µs |

**Finding: batching io_uring reads did not beat pread here.** Every read hits
the page cache in this VM, so a `pread` costs about a microsecond and there is
no device latency for a batch to overlap; one io_uring submission plus
completion handling costs more than that. Batching pays off when reads wait
on the device: with `O_DIRECT` (deferred, see ROADMAP) or data larger than
memory. That is the next measurement, on a real Linux machine.

## Exchange (unchanged design, current engine)

| Mode | p50 | throughput |
|---|---|---|
| match only | 0.04 µs | 7.8 M cmds/s |
| journal | 0.88 µs | 658 K cmds/s |
| journal + fsync | 281 µs | 2.3 K cmds/s |

## Cluster pushdown (3 nodes on localhost, 20,001 keys)

| Query | bytes moved to the coordinator |
|---|---|
| `SUM`, pushdown | 74 |
| `SUM`, every row shipped | 217,810 |
