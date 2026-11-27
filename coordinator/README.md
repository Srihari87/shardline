# L4: distributed query processing (planned, phase 4)

**Goal:** run queries that span many shards efficiently, including ones that
take too long for a single request.

## Design

- **Scatter-gather**: the coordinator receives a query (range `Scan`,
  `Count`, `Sum`/`Min`/`Max` over a key range or prefix), sends it to every
  shard that owns part of the range, and merges the partial results.
- **Pushdown**: filters and aggregations run *on each shard, next to the
  data*; shards return small partial results (for example a partial count),
  instead of shipping every row to the coordinator.
- **Long-running queries as jobs**: an expensive query gets a job id and runs
  in the background. Clients poll progress or fetch results later; jobs can
  be cancelled; a failed shard sub-query is retried; jobs have deadlines.
- **Backpressure**: a limit on concurrent shard requests per query, so one
  large query cannot starve the rest.

## Implementation plan

1. Query protocol over gRPC with a small set of operators (scan, filter,
   count, sum, min, max, group-by-prefix).
2. Synchronous scatter-gather with pushdown.
3. Job manager: submit / status / cancel / result, with per-shard retry.
4. Benchmarks against "ship everything to the coordinator".

## Metrics

Query latency vs data size and shard count, bytes moved with vs without
pushdown, and job completion under injected shard failures.
