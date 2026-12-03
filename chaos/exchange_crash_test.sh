#!/usr/bin/env bash
# Crash-recovery test for the exchange: kill it with SIGKILL mid-trading and
# check that every acknowledged order survived and that the rebuilt book,
# fill history and queue order equal a reference that never crashed.
#
#   chaos/exchange_crash_test.sh [ROUNDS] [BACKEND] [BUILD_DIR]
set -euo pipefail

ROUNDS="${1:-20}"
BACKEND="${2:-pread}"
BUILD="${3:-build}"
TOOL="$BUILD/exchange/exchange_crashtool"
[ -x "$TOOL" ] || { echo "build first: $TOOL not found" >&2; exit 2; }

DIR="$(mktemp -d "${TMPDIR:-/tmp}/exchange-crash.XXXXXX")"
LOG="$DIR/trader.log"
trap 'rm -rf "$DIR"' EXIT

last=0
for round in $(seq 1 "$ROUNDS"); do
  "$TOOL" write "$DIR/db" "$BACKEND" >"$LOG" 2>&1 &
  pid=$!
  for _ in $(seq 1 600); do   # wait for recovery to finish
    grep -q '^ready' "$LOG" 2>/dev/null && break
    kill -0 "$pid" 2>/dev/null || break
    sleep 0.05
  done
  sleep "0.$(( RANDOM % 5 ))$(( RANDOM % 10 ))5"
  kill -9 "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true

  acked="$( (grep -o 'acked [0-9]*' "$LOG" || true) | tail -1 | awk '{print $2}')"
  acked="${acked:-0}"
  [ "$acked" -gt "$last" ] && last="$acked"
  out="$("$TOOL" verify "$DIR/db" "$BACKEND" "$last" 2>&1)" || {
    echo "round $round: FAILED"; echo "$out"; exit 1
  }
  printf 'round %3d: killed after seq %s; %s\n' "$round" "$acked" "${out#ok: }"
done
echo "PASS: $ROUNDS exchange crash rounds, backend=$BACKEND"
