#!/usr/bin/env bash
# Benchmark matrix: backend x threads x sync, printed as a markdown table.
#
#   bench/matrix.sh [BUILD_DIR] [OPS]
#
# Run a Release build on Linux for numbers worth comparing (docs/BENCHMARKING.md).
set -euo pipefail
BUILD="${1:-build-linux-rel}"
OPS="${2:-50000}"
BENCH="$BUILD/bench/shardline_bench"
[ -x "$BENCH" ] || { echo "build first: $BENCH" >&2; exit 2; }

echo "| backend | threads | sync | phase | ops/s | p50 us | p99 us | p99.9 us |"
echo "|---|---|---|---|---|---|---|---|"
for backend in pread io_uring io_uring_fixed io_uring_sqpoll; do
  "$BENCH" --backend "$backend" --ops 1 --sync 0 --csv >/dev/null 2>&1 || continue  # not available
  for sync in 0 1; do
    for threads in 1 8; do
      ops="$OPS"
      [ "$sync" = 1 ] && ops=$(( OPS / 10 ))  # fsync per group is slow
      "$BENCH" --backend "$backend" --ops "$ops" --threads "$threads" --sync "$sync" \
          --cache-mb 0 --csv |
        awk -F, '{printf "| %s | %s | %s | %s | %s | %s | %s | %s |\n", $1, $3, $4, $2, $6, $7, $8, $9}'
    done
  done
done
