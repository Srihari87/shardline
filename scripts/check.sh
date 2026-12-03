#!/usr/bin/env bash
# Build with sanitizers, run the unit tests, run the crash test on every
# available backend, and a short benchmark. CI runs the same script.
#
#   scripts/check.sh [BUILD_DIR]
set -euo pipefail
cd "$(dirname "$0")/.."

if [ "$(uname)" = "Linux" ]; then BUILD="${1:-build-linux}"; else BUILD="${1:-build}"; fi

cmake -S . -B "$BUILD" -G "$(command -v ninja >/dev/null && echo Ninja || echo 'Unix Makefiles')" \
  -DCMAKE_BUILD_TYPE=Debug -DURINGKV_SANITIZE=ON >/dev/null
cmake --build "$BUILD" -j "$(getconf _NPROCESSORS_ONLN 2>/dev/null || echo 4)"

echo "== unit tests"
ctest --test-dir "$BUILD" --output-on-failure

BACKENDS=(pread)
if "$BUILD/bench/uringkv_bench" --backend io_uring --ops 1 --sync 0 >/dev/null 2>&1; then
  BACKENDS+=(io_uring)
else
  echo "(io_uring backend not available here: macOS, old kernel, or blocked by seccomp)"
fi

for b in "${BACKENDS[@]}"; do
  echo "== crash test: $b"
  chaos/crash_test.sh "${CRASH_ROUNDS:-10}" "$b" "$BUILD" | tail -1
  echo "== benchmark smoke: $b"
  "$BUILD/bench/uringkv_bench" --backend "$b" --ops 5000 --sync 0
  echo "== exchange crash test: $b"
  chaos/exchange_crash_test.sh "${CRASH_ROUNDS:-10}" "$b" "$BUILD" | tail -1
  echo "== exchange benchmark smoke: $b"
  "$BUILD/exchange/exchange_bench" --backend "$b" --orders 5000
done
echo "ALL CHECKS PASSED"
