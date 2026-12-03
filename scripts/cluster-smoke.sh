#!/usr/bin/env bash
# End-to-end check against the docker compose cluster: load data through the
# coordinator, then compare query results with the values the load implies.
set -euo pipefail
cd "$(dirname "$0")/.."
cli() { docker compose exec -T coord shardline-cli "$@"; }

for _ in $(seq 1 30); do  # wait until every node has its shards
  cli put probe 1 >/dev/null 2>&1 && break
  sleep 1
done
cli del probe
cli load 5000                        # values i % 1000 for i in 0..4999
sum=$(cli query sum | sed -E 's/^SUM = (-?[0-9]+).*/\1/')
[ "$sum" = "2497500" ] || { echo "pushdown sum $sum, want 2497500"; exit 1; }
sum2=$(cli query sum -no-pushdown | sed -E 's/^SUM = (-?[0-9]+).*/\1/')
[ "$sum2" = "$sum" ] || { echo "no-pushdown sum $sum2 differs"; exit 1; }
cli query count -prefix z
id=$(cli submit max)
for _ in $(seq 1 30); do
  st=$(cli status "$id")
  case "$st" in *DONE*|*FAILED*|*CANCELLED*) break ;; esac
  sleep 1
done
echo "$st"
case "$st" in *"DONE"*"result=999"*) ;; *) echo "job did not finish with max=999"; exit 1 ;; esac
echo "cluster smoke test passed"
