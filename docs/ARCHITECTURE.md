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

### Directory layout

```
mydb/
  wal-000007.log   write-ahead log for the current memtable
  000006.sst       immutable sorted tables; a higher number is newer
  000004.sst
  000002.sst
```

WALs and SSTables share one increasing file number, so numbers also give the
order in which things happened.

### Write path

```
Put(key, value)
  │
  ├─▶ 1. append a WAL record (CRC-32 + length + type + key + value)
  ├─▶ 2. fdatasync, if Options::sync
  ├─▶ 3. insert into the memtable (std::map)
  └─▶ 4. memtable over Options::memtable_bytes (4 MiB)? ──▶ flush
```

A write is visible only after step 1 (and durable after step 2).

### Atomic write batches

`DB::Write(WriteBatch)` applies several puts and deletes all-or-nothing. A
batch is logged as **one** WAL record (type 3) whose value holds every
operation, so a single checksum covers the whole batch: a torn write drops
all of it on replay, never a prefix (`TornBatchIsAllOrNothing`). Single
`Put`/`Delete` calls still log one plain record each. The exchange uses
batches to store an order together with every fill it caused.

### Flush and log rotation

When the memtable is full (or on `DB::Flush()`), it is written out as a new
SSTable and the log that covered it is retired:

1. write every memtable entry (tombstones included) to `N.sst.tmp`, fsync it
2. rename it to `N.sst`, fsync the directory, so the table is durable
3. create `wal-M.log` for new writes, fsync the directory
4. open the new table for reads
5. delete **every** older WAL, fsync the directory, clear the memtable

Why a crash at any point is safe (recovery is described below):

| Crash during | Left on disk | After recovery |
|---|---|---|
| step 1 | `N.sst.tmp`, old WAL | `.tmp` deleted; data replayed from the old WAL |
| step 2–3 | `N.sst`, old WAL | old WAL replayed into the memtable: same values as `N.sst`, harmless |
| step 4–5 | `N.sst`, old WAL(s), new WAL | all WALs replayed oldest first; next flush deletes the old ones |

The rule that makes this work: **a WAL older than the newest SSTable never
survives a flush.** Recovery replays all WALs in file-number order, and the
next flush deletes every one of them, not just the current one. Otherwise a
stale log could replay an old value over a newer one sitting in an SSTable
(`LeftoverOldWalNeverResurrectsOldValues` tests exactly this).

### Recovery (`DB::Open`)

1. delete `*.tmp` files (an SSTable whose flush never finished)
2. open every SSTable, newest first
3. replay every WAL into the memtable in file-number order; keep appending to
   the newest one; remember the others so the next flush deletes them

### Read path

```
Get(key)
  memtable ──▶ newest SSTable ──▶ ... ──▶ oldest SSTable ──▶ NotFound
     │               │
     found / tombstone stops the search
```

Each SSTable answers found / deleted / absent with at most one block read.
A tombstone stops the search, which is how a delete hides a value in an
older table.

### Range scans

`DB::Scan(start, end, fn)` visits live keys in `[start, end)` in order. It
opens one cursor per source (the memtable and every SSTable, each positioned
with a seek) and merges them with a min-heap:

```
heap ordered by (key, age)          age 0 = memtable, 1 = newest table, ...
  pop smallest  ──▶  newest version of that key
                     ├─ value     ──▶ fn(key, value)
                     └─ tombstone ──▶ skip
                     then advance every other cursor sitting on the same key
```

Ties on a key are broken by age, so the first cursor popped for a key always
holds its newest version, and older versions are skipped. An SSTable cursor
(`SstReader::Iterator`) reads one checksum-checked block at a time, so a scan
of 100 keys touches a handful of blocks per table, not the whole file.

Limits for now: the scan holds the DB lock (writers wait until it finishes),
and `fn` must not call back into the DB. Snapshots (phase 3) would let scans
run without blocking writers.

**Read amplification.** Until compaction exists (phase 3), every flush adds a
table, and a key that was never written checks every one of them. The crash
test showed this directly: with a 64 KiB memtable, 40 rounds produced ~800
tables and verification slowed to a crawl. Each open table also holds a file
descriptor. Compaction and a table cache fix both.

### Write path (phase 3 target: compaction)

```
background: compaction merges SSTables, drops overwritten values and tombstones
```

With compaction, a manifest file will list the live tables, so that
replacing several tables with one merged table is a single atomic step.

### SSTable format

An SSTable (sorted string table) is an immutable file of key-value entries in
key order. The memtable is flushed to one when it fills up. Implemented in
`engine/src/sstable.cc` (`SstWriter`, `SstReader`); the flush that uses it is
step 2 of phase 1.

```
offset 0                                                          end of file
│ data block 0 │crc│ data block 1 │crc│ ... │ index block │crc│ footer (40 B) │
```

All integers little-endian.

**Data block** (cut when it reaches `SstOptions::block_size`, 4 KiB by
default; one entry larger than that gets a block to itself):

| Field | Type | Meaning |
|---|---|---|
| `type` | u8 | `1` = put, `2` = tombstone (the key was deleted) |
| `klen` | u32 | key length |
| `vlen` | u32 | value length (0 for a tombstone) |
| `key`, `value` | bytes | |

Entries are sorted by key (bytewise) and keys are unique within a file.

**Index block**: one entry per data block:

| Field | Type | Meaning |
|---|---|---|
| `klen` | u32 | length of the block's last key |
| `last_key` | bytes | the largest key in the block |
| `offset` | u64 | where the block starts |
| `size` | u32 | block length, not counting its crc |

**Footer** (fixed 40 bytes, so a reader finds it from the file size alone):

| Field | Type |
|---|---|
| magic (`URKVSST1`) | u64 |
| version (`1`) | u32 |
| index offset | u64 |
| index size | u32 |
| entry count | u64 |
| block count | u32 |
| CRC-32 of the 36 bytes above | u32 |

**Checksums.** Every data block and the index block is followed by the CRC-32
of its bytes. The reader checks the footer's checksum, magic and version, that
the index ends exactly where the footer begins, and that the index entries
are contiguous, in key order and inside the file, before using any offset.
A damaged file is reported as `Corruption`, never as wrong data.

**Point lookup** (`SstReader::Get`): the index is loaded into memory on open.
A binary search finds the first block whose last key is `>=` the target;
that is the only block that can contain it, so a lookup is **one block
read** (zero if the key is beyond the last key). The result is one of:

| Result | Meaning for the caller |
|---|---|
| `kFound` | here is the value |
| `kDeleted` | a tombstone: the key was deleted; don't look in older files |
| `kAbsent` | not in this file; keep looking in older files |

Tombstones are why deletes work across files: a newer file's tombstone hides
the value in an older file until compaction removes both.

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
