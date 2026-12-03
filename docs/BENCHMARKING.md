# Benchmarking

Numbers are only worth reporting if someone else could reproduce them.

## Rules

1. **Release build** (`-DCMAKE_BUILD_TYPE=Release`), never a sanitizer build:
   ASan makes the engine 100× slower or more.
2. **Real Linux, local SSD.** Containers and laptop VMs are fine for comparing
   two backends on the same machine, not for absolute numbers.
3. **Report percentiles**, not just averages: p50, p99, p99.9 and max.
4. **Say what you ran on**: CPU, cores, RAM, disk model, kernel, filesystem,
   and the exact command.
5. **Repeat** each run at least 3 times and report the median run.
6. **Same conditions for both sides** of any comparison (same machine, same
   value size, same sync setting, same data size).

## Running

```bash
cmake -S . -B build-rel -DCMAKE_BUILD_TYPE=Release -DSHARDLINE_BUILD_TESTS=OFF
cmake --build build-rel -j
for b in pread io_uring; do
  build-rel/bench/shardline_bench --backend $b --ops 200000 --value-size 100 --sync 0
  build-rel/bench/shardline_bench --backend $b --ops 20000  --value-size 100 --sync 1
done
```

Use `--dir` to put the database on the disk you want to measure (by default
it goes to the system temp directory, which may be RAM-backed `tmpfs`).

## Reducing noise on a dedicated Linux machine

```bash
sudo cpupower frequency-set -g performance     # fixed CPU frequency
taskset -c 2 build-rel/bench/shardline_bench ... # pin to one core
sync; echo 3 | sudo tee /proc/sys/vm/drop_caches  # cold page cache between runs
```

## What to compare (by phase)

| Phase | Comparison |
|---|---|
| 1 | `pread` vs `io_uring`, with and without fsync |
| 2 | + group commit (threads × sync), MultiGet batching, registered files, SQPOLL: `bench/matrix.sh` |
| 3 | shardline vs RocksDB on YCSB A–F; write/read/space amplification |
| 4 | bytes moved with vs without pushdown (`shardline-cli query ... -no-pushdown`); throughput vs shard count |
| 5 | latency with replication; failover time under fault injection |

## Results log

Record results in `docs/results/` (one file per run set) with the machine
details, commit hash and raw output. The README only quotes numbers that are
in that log.
