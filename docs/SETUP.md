# Setup (everything free)

You need a C++20 compiler and CMake everywhere. io_uring additionally needs
**Linux (5.1+, ideally 6.x) and liburing**. macOS has no io_uring, so on a Mac
you develop the engine with the `pread` backend and use one of the free Linux
options below for io_uring.

Free-tier terms change often. Check each provider's current page before you
rely on it.

## 1. On your Mac: engine development

```bash
xcode-select --install        # compiler
brew install cmake            # build system (Homebrew is free)
cmake -S . -B build -DCMAKE_BUILD_TYPE=Debug -DSHARDLINE_SANITIZE=ON
cmake --build build -j
ctest --test-dir build --output-on-failure
```

Good for: writing and testing the engine logic, crash tests with `pread`.
Not for: io_uring, or durability and performance numbers.

For the Go cluster layer (`cluster/`):

```bash
brew install go               # Go 1.22 or newer
eval "$(cluster/build-engine.sh)"   # engine as static libraries for cgo
cd cluster && go test -race ./...
```

To change the gRPC protocol (`cluster/proto/kv.proto`), regenerate the code
(the generated files are committed, so this is only needed for edits):

```bash
brew install protobuf
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.34.2
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1
cd cluster && protoc --proto_path=proto --go_out=kvpb --go_opt=paths=source_relative \
  --go-grpc_out=kvpb --go-grpc_opt=paths=source_relative proto/kv.proto
```

## 2. Linux on your Mac, for io_uring

Pick one. All are free for personal use.

| Option | Notes |
|---|---|
| **Docker Desktop** (or **OrbStack**) | `scripts/dev-linux.sh` builds an Ubuntu 24.04 image with liburing and mounts the repo. Runs natively on Apple silicon. io_uring works because the script disables Docker's seccomp filter for that container. |
| **UTM** or **Multipass** | A full Ubuntu VM. Closer to a real machine; use it if Docker gives you trouble. |

Good for: building and testing the io_uring backend, development
benchmarks. Not for: published numbers (virtualized disks are noisy).

## 3. Continuous integration: GitHub Actions

`.github/workflows/ci.yml` runs `scripts/check.sh` on an Ubuntu runner on
every push and pull request: sanitizer build, tests on both backends, crash
test, benchmark smoke. GitHub-hosted runners are free and unlimited for
**public** repositories; private repositories get a monthly allowance of
free minutes.

## 4. Real Linux machines, for benchmarks and multi-node clusters

| Option | What you get | Best for |
|---|---|---|
| **Oracle Cloud Always Free** | Arm (Ampere) VMs with a combined allowance of several cores and tens of GB of RAM, plus block storage, free indefinitely; capacity in some regions is limited | A free multi-node cluster (phases 4–5) |
| **Google Cloud free trial** | Credit for new accounts for a limited period; machines with **local NVMe SSDs** available | Final disk benchmarks (local SSD gives stable numbers) |
| **Google Cloud Always Free** | One small `e2-micro` VM in some US regions | CI-style checks; too small for benchmarks |
| **AWS free tier** | Credit or small instances for new accounts, depending on when you sign up | Same as above |
| **GitHub Student Developer Pack** | Cloud credits from several providers while you're a student | Extra benchmark time |

Tips:
- Run benchmarks on machines with a **local SSD**, not network disks.
- Stop VMs when you're done; free credit runs out while they sit idle.
- Never commit cloud keys; use environment variables.

## Recommended path

1. Develop on the Mac (option 1), checking io_uring in Docker (option 2).
2. Push to a public GitHub repo so CI is free and runs on every change (option 3).
3. For phase 2 results, rent a local-NVMe VM for a few hours on free credit (option 4).
4. For phases 4–5, use Oracle Always Free Arm VMs as cluster nodes.

## Build options

| CMake option | Default | Meaning |
|---|---|---|
| `SHARDLINE_IO_URING` | ON | Build the io_uring backend when on Linux with liburing |
| `SHARDLINE_SANITIZE` | OFF | AddressSanitizer + UndefinedBehaviorSanitizer |
| `SHARDLINE_TSAN` | OFF | ThreadSanitizer (data races); can't be combined with `SHARDLINE_SANITIZE` |
| `SHARDLINE_BUILD_TESTS` | ON | Unit tests (downloads GoogleTest on first configure) |
