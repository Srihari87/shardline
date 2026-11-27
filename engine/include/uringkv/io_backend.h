#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string_view>

#include "uringkv/status.h"

namespace uringkv {

// One positional write. The buffer must stay valid until write_batch returns.
struct WriteOp {
  int fd;
  const void* data;
  size_t len;
  uint64_t offset;
};

// Every byte the engine reads or writes goes through an IoBackend, so the same
// engine can be benchmarked with different I/O strategies:
//
//   pread     plain pread/pwrite/fsync system calls, one per operation
//   io_uring  operations queued in a shared ring and submitted in batches
//
// Implementations must be safe to call from multiple threads.
class IoBackend {
 public:
  virtual ~IoBackend() = default;

  virtual std::string_view name() const = 0;

  // Write every op completely (short writes are retried). Returns the first
  // error. Ops may complete in any order, so they must not overlap.
  virtual Status write_batch(std::span<const WriteOp> ops) = 0;

  // Read up to len bytes at offset. *n_read is set to the bytes read, which is
  // less than len only at end of file.
  virtual Status read_at(int fd, void* buf, size_t len, uint64_t offset, size_t* n_read) = 0;

  // Make previous writes to fd durable (fdatasync semantics).
  virtual Status sync(int fd) = 0;

  Status write_at(int fd, const void* data, size_t len, uint64_t offset) {
    const WriteOp op{fd, data, len, offset};
    return write_batch(std::span<const WriteOp>(&op, 1));
  }
};

std::unique_ptr<IoBackend> make_pread_backend();

// nullptr when the io_uring backend wasn't compiled in or the kernel refuses
// to create a ring (old kernel, or a container's seccomp profile blocking it).
std::unique_ptr<IoBackend> make_io_uring_backend(unsigned queue_depth = 64);

// "pread" or "io_uring"; nullptr for an unknown or unavailable backend.
std::unique_ptr<IoBackend> make_backend(std::string_view name);

bool io_uring_available();

}  // namespace uringkv
