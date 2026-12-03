#!/usr/bin/env bash
# Builds the C++ engine as static libraries for cgo (Release, no sanitizers)
# and prints the environment `go build` / `go test` need.
#
#   eval "$(cluster/build-engine.sh)"   then   cd cluster && go test -race ./...
set -euo pipefail
cd "$(dirname "$0")/.."
BUILD="${SHARDLINE_GO_BUILD:-build-go}"
cmake -S . -B "$BUILD" -G "$(command -v ninja >/dev/null && echo Ninja || echo 'Unix Makefiles')" \
  -DCMAKE_BUILD_TYPE=Release -DSHARDLINE_BUILD_TESTS=OFF >/dev/null
cmake --build "$BUILD" --target shardline_c -j "$(getconf _NPROCESSORS_ONLN 2>/dev/null || echo 4)" >&2
echo "export CGO_LDFLAGS=\"-L$PWD/$BUILD/engine\""
