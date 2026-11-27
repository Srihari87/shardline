# Chaos and crash tests

## `crash_test.sh` (works today)

```bash
chaos/crash_test.sh [ROUNDS] [BACKEND] [BUILD_DIR]
chaos/crash_test.sh 50 io_uring build-linux
```

Each round:
1. starts `uringkv_crashtool write`, which opens the database (recovering it)
   and prints `ready`;
2. lets it write keys with `sync = true`, printing `acked N` after each
   durable write;
3. kills it with `SIGKILL` after a random 50–550 ms;
4. runs `uringkv_crashtool verify` to check every acknowledged key is present
   with the right value.

It fails on the first lost write. It tests **process crashes**. Power-loss
testing (cutting a VM's disk) is on the roadmap.

## Planned (phases 4–5)

- Kill and restart cluster nodes at random
- Network partitions and packet delay (`tc netem`, iptables)
- Slow or failing disks (device-mapper `dm-delay` / `dm-flakey`)
