#!/usr/bin/env bash
# Open a Linux shell (Ubuntu 24.04 + liburing) with this repo mounted at /src.
#
#   scripts/dev-linux.sh                       # interactive shell
#   scripts/dev-linux.sh scripts/check.sh      # run a command and exit
#
# The build directory inside the container is build-linux/, so it never
# clashes with a macOS build in build/.
set -euo pipefail
cd "$(dirname "$0")/.."

IMAGE=shardline-dev
docker build -q -t "$IMAGE" -f docker/Dockerfile.dev docker >/dev/null

# seccomp=unconfined: Docker's default profile blocks io_uring syscalls.
FLAGS=(--rm -v "$PWD":/src -w /src --security-opt seccomp=unconfined)
# pass through settings scripts/check.sh reads
[ -n "${CRASH_ROUNDS:-}" ] && FLAGS+=(-e "CRASH_ROUNDS=$CRASH_ROUNDS")
[ -t 0 ] && FLAGS+=(-it)

if [ "$#" -eq 0 ]; then
  exec docker run "${FLAGS[@]}" "$IMAGE" bash
else
  exec docker run "${FLAGS[@]}" "$IMAGE" "$@"
fi
