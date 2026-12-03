#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string_view>

#include "shardline/status.h"

namespace shardline {

// One positional write. The buffer must stay valid until write_batch returns.
struct WriteOp {
  int fd;
  const void* data;
  size_t len;
  uint64_t offset;
};

// One positional read. On success *n_read is the number of bytes read, which
// is less than len only at end of file.
struct ReadOp {
  int fd;
  void* buf;
  size_t len;
  uint64_t offset;
  size_t* n_read;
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

  // Read every op (in any order). The default issues them one at a time;
  // io_uring submits them together, which is the point of batched lookups.
  virtual Status read_batch(std::span<const ReadOp> ops) {
    for (const ReadOp& op : ops) {
      Status s = read_at(op.fd, op.buf, op.len, op.offset, op.n_read);
      if (!s.ok()) return s;
    }
    return Status::OK();
  }

  // Called just before the engine closes fd. A backend that caches per-fd
  // state (registered files) must drop it here: the number can be reused by
  // an unrelated file right after the close. Pure virtual on purpose: a
  // wrapper that forgot to forward it would silently send I/O for a new file
  // to an old one, so every backend has to decide explicitly.
  virtual void forget(int fd) = 0;

  Status write_at(int fd, const void* data, size_t len, uint64_t offset) {
    const WriteOp op{fd, data, len, offset};
    return write_batch(std::span<const WriteOp>(&op, 1));
  }
};

std::unique_ptr<IoBackend> make_pread_backend();

struct UringOptions {
  unsigned queue_depth = 64;
  // A kernel thread polls the submission queue, so submitting needs no
  // system call while it is awake (Linux 5.11+ for unprivileged use).
  bool sqpoll = false;
  // Register file descriptors with the ring once, instead of the kernel
  // looking each one up on every operation.
  bool fixed_files = false;
};

// nullptr when the io_uring backend wasn't compiled in or the kernel refuses
// to create a ring (old kernel, or a container's seccomp profile blocking it).
std::unique_ptr<IoBackend> make_io_uring_backend(const UringOptions& options = {});

// "pread", "io_uring", "io_uring_sqpoll" or "io_uring_fixed"; nullptr for an
// unknown or unavailable backend.
std::unique_ptr<IoBackend> make_backend(std::string_view name);
bool backend_available(std::string_view name);
bool io_uring_available();
// Every backend name make_backend knows, available here or not.
std::span<const std::string_view> all_backend_names();

}  // namespace shardline
