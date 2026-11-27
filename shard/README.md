# L3: sharding (planned, phase 4)

**Goal:** store and serve more data than one machine can, by splitting the
key space across nodes.

## Design

- **Partitioning**: by **key range** (fast range scans; needs splitting when a
  range gets hot) or by **hash** (even load; range scans touch every shard).
  We start with range partitioning because L4's range queries benefit from it.
- **Metadata service**: holds the shard map (key range → shard → nodes) with a
  version number. Clients and the coordinator cache it and refresh when a node
  answers "wrong shard". Later it runs as its own Raft group so it isn't a
  single point of failure.
- **Node process**: one gRPC server per node hosting one or more shards, each
  backed by its own `uringkv::DB` directory.

## Implementation plan

1. gRPC service: `Get`, `Put`, `Delete`, `Scan`, plus a `ShardInfo` call.
2. Static shard map from a config file; multi-node cluster with Docker Compose.
3. Metadata service with a versioned shard map and client-side routing.
4. Stretch: split a shard that grows too large and move it while serving.

## Metrics

Throughput as nodes are added (ideally close to linear), latency during a
shard move, and routing errors per minute after a map change.
