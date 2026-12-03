# Roadmap

Each phase ends with something that works, is tested, and has numbers.
Numbers in the README come only from runs you actually did (see
[BENCHMARKING.md](BENCHMARKING.md)).

## Phase 1: single-node engine core (L1)

Goal: a correct, crash-safe engine with a pluggable I/O layer.

- [x] CMake C++20 project, builds on macOS and Linux
- [x] `IoBackend` interface with `pread` and `io_uring` implementations
- [x] Write-ahead log with CRC-32, torn-write detection and tail truncation
- [x] Memtable with tombstones; `DB::Open/Put/Get/Delete`; recovery on open
- [x] Unit tests over every backend, ASan + UBSan
- [x] Crash test (`chaos/crash_test.sh`) and latency benchmark
- [x] **SSTable format, writer and reader**: data blocks + block index + footer,
      CRC-32 on every block, tombstones, one block read per lookup
      (`engine/src/sstable.cc`, 9 tests per backend)
- [x] **Flush**: write the memtable to an SSTable when it fills up
      (tmp file + fsync + rename + directory fsync)
- [x] Reads that check memtable → SSTables (newest first); tombstones stop the search
- [x] WAL rotation: a new log per memtable; every older log deleted after a flush
      (done together with the flush: a flush without it isn't crash-correct)
- [x] Atomic `WriteBatch` (one WAL record, one checksum)
- [x] Manifest file listing live SSTables (atomic rename for updates); done
      in phase 3, together with compaction
- [x] Iterator / range scan: `SstReader::Iterator` + heap merge of memtable and
      SSTables in `DB::Scan`, newest version wins, tombstones hidden

Done when: data larger than memory is stored and read back correctly, and
the crash test passes with flushes happening.

## Phase 2: make io_uring pay off ✅

Goal: show *when* and *why* io_uring beats blocking I/O, with numbers.

- [x] Group commit: concurrent writers share one WAL write + one fsync
      (leader/follower queue; each batch stays its own checksummed record)
- [x] Batched multi-get: `DB::MultiGet` reads every needed block of a table
      with one `read_batch` (one io_uring submission)
- [x] LRU block cache of checksum-verified blocks, shared by all tables
- [x] Registered files (`io_uring_register_files`), with `IoBackend::forget`
      (pure virtual) so a reused fd number can never reach an old file
- [x] SQPOLL mode (`io_uring_sqpoll` backend)
- [x] Benchmark: `--threads`, multiget phase, `bench/matrix.sh`
      (backend × threads × sync)
- [ ] `O_DIRECT` with registered buffers: deferred. Blocks start at unaligned
      offsets, so direct reads need an aligned-read layer first; the block
      cache delivers the "don't re-read hot blocks" half of the benefit now.

## Phase 3: LSM maintenance ✅

- [x] Bloom filter per SSTable (10 bits/key, ~1% false positives), format v2
- [x] MANIFEST: live tables in order + oldest needed WAL, replaced atomically
- [x] Background flush: immutable memtable + new WAL; writers no longer wait
      for the SSTable write (they stall only if the previous flush is still
      running)
- [x] Size-tiered compaction in the background thread; overwritten values
      dropped, tombstones dropped when the oldest table takes part
- [x] Snapshot reads: multi-version memtable (sequence numbers), reads do I/O
      without the lock, scans see a consistent snapshot and may call the DB
- [x] `DB::CompactAll`, write stalls and amplification counters in `DBStats`
- [x] ThreadSanitizer build (`-DSHARDLINE_TSAN=ON`), run in CI
- [ ] Table cache (cap open files): compaction already keeps the table count
      small (tests assert < 16 after 20k writes)
- [ ] Leveled compaction and a RocksDB/YCSB comparison

## Phase 4: distributed processing (L3 + L4, no replication yet) ✅

In Go, in [`cluster/`](../cluster/README.md), calling the C++ engine through
a C API and cgo.

- [x] gRPC services: Meta (shard map), Node (shards), Coordinator (clients)
- [x] Range sharding with a versioned map; nodes reject keys they don't own
      ("wrong shard"), the coordinator refreshes its map and retries
- [x] Coordinator: routing, ordered cross-shard scans with paging,
      scatter-gather `COUNT/SUM/MIN/MAX` with prefix filters
- [x] Pushdown vs ship-everything, with bytes moved reported per query
- [x] Long-running queries as jobs: submit, progress, cancel, deadline,
      per-shard retries with backoff, job limit (backpressure)
- [x] Fault injection on nodes (down, transient failures, slow calls)
- [x] Multi-node cluster with Docker Compose, smoke-tested in CI
- [ ] Shard splitting and moving data between nodes (needs phase 5 snapshots)

## Phase 5: replication (L2)

- [ ] Raft per shard (start with NuRaft or braft; optionally write our own)
- [ ] Raft log entries applied to the engine; snapshots from SSTables
- [ ] Leader election and failover; linearizable reads (read index)
- [ ] Fault injection in `chaos/`: kill nodes, partition the network, slow disks

Measure: write latency with replication, failover time, zero lost
acknowledged writes under failures.

## Stretch

- Shard splitting and rebalancing while serving traffic
- Power-loss testing in a VM (cut the virtual disk, then recover)
- Write our own Raft and compare it to the library

## Exchange (application on the engine)

A durable single-symbol limit-order exchange, `exchange/`.

- [x] Deterministic `Matcher` on tick2trade's array order book (price-time priority)
- [x] Command + fills journaled in one atomic batch before the acknowledgment
- [x] Recovery by journal replay, checked against the stored fills
- [x] Fill history queries by sequence range (range scans)
- [x] Crash test: book, fills and queue order equal a never-crashed reference
- [x] Benchmark: matching alone vs journal vs journal + fsync
- [ ] Book snapshots, so recovery replays only the journal after the last one
- [ ] Pipelined acknowledgments, so one sequencer thread can use the
      engine's group commit (many orders per fsync)
- [ ] Multiple symbols (one book per symbol, shared journal)
- [ ] Network front end (TCP/gRPC) and a market-data feed of book updates
- [ ] Replicate the journal with Raft (phase 4) for a hot standby
