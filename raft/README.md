# L2: replication with Raft (planned, phase 5)

**Goal:** a shard keeps serving and loses no acknowledged write when a
machine fails.

## Design

- Each shard is a **Raft group of 3 (or 5) nodes**: one leader, followers.
- A write goes to the leader, which appends it to the Raft log and replicates
  it. Once a **majority** has it, the entry is committed, applied to the local
  engine (`DB::Put`), and the client gets OK.
- If the leader stops sending heartbeats, followers time out and **elect** a
  new leader. Only a node with an up-to-date log can win.
- The Raft log replaces the engine's WAL as the source of truth for
  replicated writes. **Snapshots** come from the engine's SSTables, so a
  lagging or new node catches up without replaying the whole log.
- **Linearizable reads** use the read-index technique: the leader confirms it
  is still leader before answering.

## Implementation plan

1. Start with a C++ Raft library (eBay **NuRaft** or Baidu **braft**) to get
   a working replicated shard quickly.
2. Wire its state machine to `shardline::DB`.
3. Fault-injection tests in `chaos/`: kill the leader, partition the network,
   restart nodes; check that no acknowledged write is lost.
4. Stretch: write our own Raft and compare it to the library.

## Metrics

Write latency (p50/p99) with replication, leader failover time, throughput
under a node failure, and zero lost acknowledged writes.
