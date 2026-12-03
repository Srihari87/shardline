#!/usr/bin/env bash
# Build with sanitizers, run the unit tests, run the crash tests on every
# available backend, and a short benchmark. CI runs the same script, one
# phase per step so a slow or stuck phase is easy to spot.
#
#   scripts/check.sh [BUILD_DIR] [PHASE...]     phases: build unit chaos (default: all)
set -euo pipefail
cd "$(dirname "$0")/.."

if [ "$(uname)" = "Linux" ]; then BUILD="${1:-build-linux}"; else BUILD="${1:-build}"; fi
shift || true
PHASES="${*:-build unit chaos}"
has() { case " $PHASES " in *" $1 "*) return 0 ;; esac; return 1; }
stamp() { echo "== [$(date +%H:%M:%S)] $*"; }

if has build; then
  stamp "configure + build ($BUILD)"
  cmake -S . -B "$BUILD" -G "$(command -v ninja >/dev/null && echo Ninja || echo 'Unix Makefiles')" \
    -DCMAKE_BUILD_TYPE=Debug -DSHARDLINE_SANITIZE=ON >/dev/null
  cmake --build "$BUILD" -j "$(getconf _NPROCESSORS_ONLN 2>/dev/null || echo 4)"
fi

if has unit; then
  stamp "unit tests"
  # --timeout: a hung test fails with its name instead of stalling the job
  ctest --test-dir "$BUILD" --output-on-failure --timeout 300
fi

if has chaos; then
  BACKENDS=(pread)
  if "$BUILD/bench/shardline_bench" --backend io_uring --ops 1 --sync 0 >/dev/null 2>&1; then
    BACKENDS+=(io_uring)
  else
    echo "(io_uring backend not available here: macOS, old kernel, or blocked by seccomp)"
  fi
  for b in "${BACKENDS[@]}"; do
    stamp "crash test: $b"
    chaos/crash_test.sh "${CRASH_ROUNDS:-10}" "$b" "$BUILD"
    stamp "benchmark smoke: $b"
    "$BUILD/bench/shardline_bench" --backend "$b" --ops 5000 --sync 0
    stamp "exchange crash test: $b"
    chaos/exchange_crash_test.sh "${CRASH_ROUNDS:-10}" "$b" "$BUILD"
    stamp "exchange benchmark smoke: $b"
    "$BUILD/exchange/exchange_bench" --backend "$b" --orders 5000
  done
fi
stamp "ALL CHECKS PASSED ($PHASES)"
