# Architecture

uringkv is built in four layers. Each layer works and is measured on its own
before the next one is added.

| Layer | Responsibility | Directory |
|---|---|---|
| L1 | Single-node storage engine | `engine/` |
| L2 | Replication with Raft (survive machine failures) | `raft/` |
| L3 | Sharding (scale past one machine) | `shard/` |
| L4 | Distributed query processing | `coordinator/` |

This document covers L1 in detail. L2–L4 have design notes in their
directories.

## L1: the storage engine

### Write path (today)

```
Put(key, value)
  │
  ├─▶ 1. encode a WAL record (CRC-32 + length + type + key + value)
  ├─▶ 2. write it at the end of wal.log     (IoBackend::write_batch)
  ├─▶ 3. fdatasync, if Options::sync         (IoBackend::sync)
  └─▶ 4. insert into the memtable (std::map) and return OK
```

A write is visible only after step 2 (and durable after step 3). If the
process dies before step 4, recovery replays the record from the log.

### Read path (today)

`Get` looks the key up in the memtable. A tombstone (a key whose latest
record is a delete) reads as `NotFound`.

### Write path (phase 1 target: LSM tree)

```
memtable full ──▶ flush to an immutable, sorted SSTable file ──▶ new empty memtable
                                                                  └─▶ old WAL segment deleted
background: compaction merges SSTables, drops overwritten values and tombstones
```

Reads then check the memtable, then SSTables newest to oldest, using each
SSTable's **bloom filter** to skip files that cannot contain the key and its
**block index** to read only one block.

### WAL record format

All integers little-endian.

| Field | Type | Meaning |
|---|---|---|
| `crc32` | u32 | CRC-32 (IEEE) of every byte after the header |
| `len` | u32 | number of bytes after the header |
| `type` | u8 | `1` = put, `2` = delete |
| `klen` | u32 | key length |
| `vlen` | u32 | value length (0 for delete) |
| `key` | bytes | |
| `value` | bytes | |

Recovery reads records in order and stops at the first one that is
incomplete, has an impossible length, fails its checksum, or has an unknown
type. Everything from that point is truncated, so a crash in the middle of a
write (a *torn write*) loses at most that unacknowledged write, and later
appends never land after garbage.

### I/O backends

Every read, write and sync goes through `IoBackend`
(`engine/include/uringkv/io_backend.h`), so the same engine can be measured
with different I/O strategies:

| Backend | How it works | Platforms |
|---|---|---|
| `pread` | one blocking `pwrite` / `pread` / `fdatasync` system call per operation | Linux, macOS |
| `io_uring` | operations queued in a submission ring shared with the kernel; one `io_uring_submit_and_wait` per batch; completions read from the completion ring | Linux 5.1+ with liburing |

`write_batch` takes several writes at once. The `pread` backend issues them
one by one; the `io_uring` backend submits them in one system call. Short
writes are retried in both.

**Why io_uring is slower today** (see README): the engine submits one small
buffered write per `Put` and waits for it. Buffered writes to regular files
are often executed by a kernel worker thread, which costs much more than a
direct `pwrite` into the page cache. Phase 2 changes how the engine uses the
ring:

| Technique | What it buys |
|---|---|
| Group commit | many concurrent `Put`s share one WAL write and one fsync |
| `O_DIRECT` + own block cache | bypass the page cache; writes go straight to the device, no worker-thread punt |
| Registered buffers / files | skip per-operation pinning and fd lookups in the kernel |
| Many reads in flight | SSTable block reads for a multi-get or scan submitted together |
| SQPOLL (optional) | a kernel thread polls the ring, so submissions need no system call |

### Concurrency

Phase 1 uses one mutex around the WAL append and the memtable, so writes are
serialized. Group commit (phase 2) replaces this with a leader/follower
scheme: one writer flushes the batch for everyone waiting.

### Durability

| Setting | Survives process crash (`kill -9`) | Survives machine crash / power loss |
|---|---|---|
| `sync = true` | yes | yes, if the device honors flushes |
| `sync = false` | yes (data is in the OS page cache) | no: recent writes can be lost |

On Linux, `sync` uses `fdatasync`. On macOS, `fsync` does not force the
drive's write cache (`F_FULLFSYNC` would), so durability results should come
from Linux. `chaos/crash_test.sh` covers process crashes; power-loss testing
needs a VM whose disk can be cut off, which is on the roadmap.

### Error handling

No exceptions cross the public API: every operation returns a `Status`
(`OK`, `NotFound`, `IOError`, `Corruption`, `InvalidArgument`,
`NotSupported`).

## L2–L4

See [raft/README.md](../raft/README.md), [shard/README.md](../shard/README.md)
and [coordinator/README.md](../coordinator/README.md).
