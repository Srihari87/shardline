#!/usr/bin/env bash
# Crash-recovery test: kill the writer with SIGKILL at random moments and check
# that every acknowledged write survives.
#
#   chaos/crash_test.sh [ROUNDS] [BACKEND] [BUILD_DIR]
#   chaos/crash_test.sh 50 io_uring build
#
# Note: SIGKILL tests process crashes (the OS still flushes what was written).
# Surviving power loss also depends on fsync reaching the disk; see
# docs/ARCHITECTURE.md "Durability".
set -euo pipefail

ROUNDS="${1:-20}"
BACKEND="${2:-pread}"
BUILD="${3:-build}"
TOOL="$BUILD/tools/shardline_crashtool"
[ -x "$TOOL" ] || { echo "build first: $TOOL not found" >&2; exit 2; }

DIR="$(mktemp -d "${TMPDIR:-/tmp}/shardline-crash.XXXXXX")"
LOG="$DIR/writer.log"
trap 'rm -rf "$DIR"' EXIT

last=-1
for round in $(seq 1 "$ROUNDS"); do
  "$TOOL" write "$DIR/db" "$BACKEND" >"$LOG" 2>&1 &
  pid=$!
  # wait until recovery has finished (the log grows every round, so replay
  # gets slower), then let it write for a random 50-550 ms and pull the plug
  for _ in $(seq 1 600); do
    grep -q '^ready' "$LOG" 2>/dev/null && break
    kill -0 "$pid" 2>/dev/null || break
    sleep 0.05
  done
  sleep "0.$(( (RANDOM % 5) + 0 ))$(( RANDOM % 10 ))5"
  kill -9 "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true

  # nothing acked yet (killed during startup) is a valid outcome, not an error
  acked="$( (grep -o 'acked [0-9]*' "$LOG" || true) | tail -1 | awk '{print $2}')"
  acked="${acked:--1}"
  # each round reopens the same database, so key numbering restarts at 0 and
  # overwrites; everything up to the highest number acked in any round must exist
  [ "$acked" -gt "$last" ] && last="$acked"
  if [ "$last" -ge 0 ]; then
    "$TOOL" verify "$DIR/db" "$BACKEND" "$last" >/dev/null || {
      echo "round $round: FAILED (data lost after crash)" >&2
      "$TOOL" verify "$DIR/db" "$BACKEND" "$last" || true
      exit 1
    }
  fi
  if [ "$acked" -lt 0 ]; then
    printf 'round %3d: killed before the first write was acknowledged\n' "$round"
  else
    printf 'round %3d: killed after key %s, all acknowledged writes intact\n' "$round" "$acked"
  fi
done
echo "PASS: $ROUNDS crash rounds, backend=$BACKEND"
