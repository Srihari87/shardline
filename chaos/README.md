# Chaos and crash tests

## `crash_test.sh` (works today)

```bash
chaos/crash_test.sh [ROUNDS] [BACKEND] [BUILD_DIR]
chaos/crash_test.sh 50 io_uring build-linux
```

Each round:
1. starts `shardline_crashtool write`, which opens the database (recovering it)
   and prints `ready`;
2. lets it write keys with `sync = true`, printing `acked N` after each
   durable write;
3. kills it with `SIGKILL` after a random 50–550 ms;
4. runs `shardline_crashtool verify` to check every acknowledged key is present
   with the right value.

It fails on the first lost write. It tests **process crashes**. Power-loss
testing (cutting a VM's disk) is on the roadmap.

Writes run with a 1 MiB memtable, so rounds also kill the process during
background flushes and compactions.

## `exchange_crash_test.sh` (works today)

```bash
chaos/exchange_crash_test.sh [ROUNDS] [BACKEND] [BUILD_DIR]
```

Kills the exchange mid-trading. After each round the recovered book, the
whole fill history and the queue order at every price (checked by sweeping
both books with market orders) must equal a reference matcher that never
crashed, and no acknowledged order may be missing.

## Cluster faults (phase 4, in the Go tests)

`cluster/clustertest` injects faults per node: down (every call fails),
transient failures, and slow calls. It checks retries, jobs that fail with the
shard named, cancellation, and recovery from a stale shard map. With Docker
Compose, `docker compose stop node2` shows the same behavior on real
containers.

## Planned (phase 5, with replication)

- Kill and restart nodes at random while clients write
- Network partitions and packet delay (`tc netem`, iptables)
- Slow or failing disks (device-mapper `dm-delay` / `dm-flakey`)
- Power-loss testing in a VM (cut the virtual disk, then recover)
