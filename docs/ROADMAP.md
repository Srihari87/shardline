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
- [ ] Manifest file listing live SSTables (atomic rename for updates), needed
      once compaction replaces several tables at once
- [x] Iterator / range scan: `SstReader::Iterator` + heap merge of memtable and
      SSTables in `DB::Scan`, newest version wins, tombstones hidden

Done when: data larger than memory is stored and read back correctly, and
the crash test passes with flushes happening.

## Phase 2: make io_uring pay off

Goal: show *when* and *why* io_uring beats blocking I/O, with numbers.

- [ ] Group commit: concurrent writers share one WAL write + one fsync
- [ ] `O_DIRECT` for SSTable reads with an LRU block cache
- [ ] Registered buffers and files (`io_uring_register_buffers/files`)
- [ ] Batched multi-get: submit all needed block reads at once
- [ ] Optional SQPOLL mode
- [ ] Benchmark matrix: backend × threads × sync × value size

Measure: throughput and p99 for `pread` vs thread-pool `pread` vs
`io_uring` (plain, registered, SQPOLL); fsyncs per write with group commit.

## Phase 3: LSM maintenance

- [ ] Bloom filters per SSTable (bits per key configurable)
- [ ] Leveled or tiered compaction in a background thread
- [ ] Snapshots, so scans don't hold the lock that writers need
- [ ] Table cache: keep at most N SSTables open (LRU), so the file-descriptor
      count doesn't grow with the number of tables
- [ ] Flush in a background thread (writers don't wait for the SSTable write)
- [ ] Tombstone and overwrite garbage collection
- [ ] Compare against RocksDB on YCSB workloads A–F

Measure: write amplification, read amplification, space amplification,
throughput vs RocksDB.

## Phase 4: distributed processing (L3 + L4 without replication)

- [ ] gRPC server around the engine (one process = one node)
- [ ] Sharding by key range or hash; a small metadata service with the shard map
- [ ] Coordinator: scatter-gather `Get`, range `Scan`, `Count`/`Sum` over a range
- [ ] Pushdown: filter and aggregate on each shard, merge partial results
- [ ] Long-running queries as jobs: job id, progress, cancel, per-shard retry
- [ ] Multi-node cluster with Docker Compose

Measure: throughput vs number of shards, query latency vs data size, bytes
moved with and without pushdown.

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
- [ ] Group commit: batch many orders per fsync (with engine phase 2)
- [ ] Multiple symbols (one book per symbol, shared journal)
- [ ] Network front end (TCP/gRPC) and a market-data feed of book updates
- [ ] Replicate the journal with Raft (phase 4) for a hot standby
