# Architecture

shardline is built in layers. Each layer works and is measured on its own
before the next one is added.

| Layer | Responsibility | Where | Language |
|---|---|---|---|
| L1 | Single-node storage engine (LSM tree, io_uring) | `engine/` | C++20 |
| L2 | Replication with Raft (survive machine failures) | `raft/` (planned, phase 5) | |
| L3 | Sharding by key range, versioned shard map | `cluster/shardmap`, `cluster/meta`, `cluster/node` | Go |
| L4 | Coordinator: routing, scatter-gather, pushdown, jobs | `cluster/coordinator` | Go |
| App | Durable matching engine on L1 | `exchange/` | C++20 |

The Go layer calls the engine through a small C API (`engine/include/shardline/c.h`)
and cgo. This document covers L1 in detail; L3/L4 are in
[cluster/README.md](../cluster/README.md).

## L1: the storage engine

```
           Put / Write(batch)                       Get / MultiGet / Scan
                  │                                          │
     group commit: one WAL write + one fsync     snapshot under the lock,
     per group of waiting writers                 I/O without it
                  │                                          │
                  ▼                                          ▼
   wal-N.log ◀── memtable (multi-version) ──────▶ memtable, then immutable
                  │  full                          memtable, then SSTables
                  ▼                                newest → oldest
   immutable memtable ── background flush ──▶ SSTable (bloom + index)
                                                    │
                          background size-tiered compaction
                                                    │
                       MANIFEST: live tables in order, oldest needed WAL
```

### Directory layout

```
mydb/
  MANIFEST         live SSTables (newest first), next file number, oldest WAL needed
  wal-000031.log   WAL of the current memtable
  wal-000029.log   WAL of the immutable memtable being flushed (if any)
  000030.sst       SSTables; order comes from the MANIFEST
  000022.sst
```

WALs and SSTables share one increasing file number.

### Write path and group commit

```
Write(batch)
  ├─ queue as a writer; wait until done or at the front
  ├─ front of the queue = leader:
  │    make room (switch memtable if full; stall only if the previous
  │    flush is still running or compaction is far behind)
  │    take every queued batch (up to 1 MiB)
  │    WAL: one write + one fdatasync for the whole group   (lock released)
  │    apply every batch to the memtable with new sequence numbers
  └─ wake the followers with the result
```

Each batch is still its own checksummed WAL record, so each one is
all-or-nothing on its own (a multi-op batch is one record of type 3). With 8
writers and a 3 ms fsync, the test sees far fewer fsyncs than writes
(`GroupCommitSharesOneFsyncAmongWaitingWriters`).

### Multi-version memtable and snapshots

Every write gets a sequence number. The memtable keeps one entry per
`(key, sequence)`, newest first, and never overwrites in place.

- `Get` takes the newest version from the memtable and the immutable
  memtable under the lock, copies the list of tables, and reads them
  without the lock.
- `Scan` records the current sequence number as its snapshot. It reads the
  active memtable in chunks of 256 keys under the lock, using only versions
  at or below the snapshot. The immutable memtable and the tables are frozen.
  The callback may call back into the DB, and writes made during the scan
  are not seen (`ScanCallbackMayWriteAndSeesASnapshot`).
- A flush writes only the newest version of each key.

### Flush (background)

When the memtable is full, the leader starts a new WAL and turns the
memtable into the immutable memtable. Writes continue at once, and the
background thread then:

1. writes it to `N.sst.tmp`, fsyncs, renames to `N.sst`, fsyncs the directory
2. writes a new MANIFEST: `N.sst` added at the front, and the WAL log number
   set to the WAL started at the switch
3. drops the immutable memtable and deletes WALs below the log number

| Crash during | After recovery |
|---|---|
| step 1 | `.tmp` deleted; the old WAL still holds the data |
| after 1, before 2 | `N.sst` isn't in the MANIFEST: deleted as an orphan; WAL replayed |
| after 2 | MANIFEST lists `N.sst`; WALs below the log number are skipped and deleted |

The MANIFEST is written as `MANIFEST.tmp`, fsynced, and renamed over the
old one, so a crash leaves either the old or the new one. Its last line is a
CRC-32 of the rest; any damage is reported as `Corruption`.

### Compaction (background, size-tiered)

Once `compaction_trigger` (4) **neighbouring** tables have sizes within 4×
of each other, they are merged into one with a heap merge (newest version
wins). Neighbours in age, so the merged table can take their place in the
newest-to-oldest order:

- overwritten values are always dropped
- tombstones are dropped only when the oldest table takes part (nothing older
  can be hiding behind them)
- the MANIFEST swaps the inputs for the output in one atomic rename; then the
  input files are deleted (readers holding them keep their open descriptors)

A crash mid-compaction leaves an unlisted output (deleted on recovery) and
the inputs still listed. After 20,000 random writes with an 8 KiB memtable,
the test sees 50+ flushes reduced to under 16 tables, with every value intact.

### Recovery (`DB::Open`)

1. delete `*.tmp`
2. read the MANIFEST (missing with SSTables present, unknown lines, bad
   numbers or a checksum mismatch: `Corruption`)
3. open the listed tables; delete unlisted ones; delete WALs below the log number
4. replay the remaining WALs in order (torn tail truncated)
5. write a fresh MANIFEST

File names are parsed with at most 18 digits, so a stray
`wal-99999999999999999999.log` is ignored instead of overflowing.

### Read path

```
Get(key): memtable → immutable memtable → tables newest → oldest
           each table: bloom filter says "no"? skip : one block (block cache first)
           found / tombstone stops the search
```

**MultiGet** resolves what it can from memory, then for each table collects
the distinct blocks its remaining keys need. Blocks not in the cache are read
with **one `read_batch` call per table**: one io_uring submission for all of
them.

**Scan** merges cursors (memtable chunks, immutable memtable, one
`SstReader::Iterator` per table) with a min-heap ordered by (key, age). The
first cursor popped for a key holds its newest version; older versions are
skipped and tombstones hidden.

### SSTable format (version 2)

```
│ data block │crc│ ... │ bloom filter │crc│ index block │crc│ footer (52 B) │
```

- **Data block** (~4 KiB): entries `type u8 | klen u32 | vlen u32 | key | value`,
  sorted, unique keys; type 1 = put, 2 = tombstone.
- **Bloom filter**: 10 bits per key, k = 6 hashes by double hashing
  (~1% false positives); the bit array, then k as a byte. An empty filter
  means "maybe" for every key.
- **Index**: one `klen u32 | last key | offset u64 | size u32` per block.
- **Footer**: magic `SHRDLSST`, version 2, index offset and size, filter
  offset and size, entry count, block count, CRC-32 of the 48 bytes before it.

Every block (data, filter, index) is followed by its CRC-32. Before using any
offset the reader checks the footer checksum, magic and version, that the
filter ends where the index begins and the index ends where the footer
begins (overflow-safe), and that the index entries are contiguous and in key
order. Damage is `Corruption`, never wrong data. `RandomDamageIsReportedNeverACrash`
flips and truncates random bytes of every file type and checks exactly that.

### Block cache

`BlockCache` is an LRU of checksum-verified data blocks, keyed by
(table number, offset), bounded by bytes (8 MiB default) and shared by all
tables. Blocks are reference-counted, so eviction never frees a block a
reader is using. Compaction drops the blocks of deleted tables.

### I/O backends

Every read, write and sync goes through `IoBackend`:

| Backend | How it works |
|---|---|
| `pread` | one blocking system call per operation (Linux, macOS) |
| `io_uring` | operations queued in the submission ring; one `io_uring_submit_and_wait` per batch |
| `io_uring_fixed` | + file descriptors registered with the ring on first use (`IOSQE_FIXED_FILE`) |
| `io_uring_sqpoll` | + a kernel thread polls the submission ring, so submitting needs no system call while it's awake |

`read_batch` and `write_batch` submit many operations at once; short reads and
writes are resubmitted for the remainder, and every submitted operation is
reaped even after an error so the ring never holds stale completions.

**Registered files and fd reuse.** A registered descriptor is cached per fd
number. After `close`, the OS hands that number to the next `open`, so a
stale registration would send I/O for the new file to the old one. The engine
calls `IoBackend::forget(fd)` before every close, and `forget` is **pure
virtual**: a wrapper backend that doesn't forward it fails to compile. (The
first version had a default no-op; a test wrapper didn't forward it, and the
SSTable tests on `io_uring_fixed` caught it.)
`ReusedDescriptorNumberGoesToTheNewFile` tests the scenario directly.

**Why single io_uring operations are slower than `pread`** (README, results):
a buffered write or read submitted alone and waited for costs more than a
direct system call into the page cache. io_uring pays off when operations
are batched (group commit, MultiGet) or when SQPOLL removes the submission
system call.

### Durability

| Setting | `kill -9` | power loss |
|---|---|---|
| `sync = true` | survives | survives, if the device honors flushes |
| `sync = false` | survives (page cache) | recent writes can be lost |

SSTables, the MANIFEST and directory changes are always fsynced. On macOS
`fsync` doesn't force the drive cache (`F_FULLFSYNC` would), so durability
numbers come from Linux. `chaos/crash_test.sh` kills the process at random
moments, including during flushes and compactions.

### Concurrency

One mutex guards the memtables, table list and WAL pointer; it is never held
during WAL writes (group commit), table reads, flush or compaction I/O. One
background thread does flushes and compactions. Tests run under ASan/UBSan
and ThreadSanitizer (`-DSHARDLINE_TSAN=ON`, also in CI).

### Error handling

No exceptions cross the public API: every operation returns a `Status`
(`OK`, `NotFound`, `IOError`, `Corruption`, `InvalidArgument`,
`NotSupported`). A background failure (flush or compaction) is remembered and
makes later writes fail, instead of continuing with memory ahead of disk.

## L2

See [raft/README.md](../raft/README.md) (phase 5).
