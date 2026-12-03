// The baseline backend: one blocking system call per operation.

#include <unistd.h>

#include <cerrno>

#include "shardline/io_backend.h"

namespace shardline {
namespace {

class PreadBackend final : public IoBackend {
 public:
  std::string_view name() const override { return "pread"; }

  Status write_batch(std::span<const WriteOp> ops) override {
    for (const WriteOp& op : ops) {
      const auto* p = static_cast<const char*>(op.data);
      size_t done = 0;
      while (done < op.len) {
        const ssize_t n = ::pwrite(op.fd, p + done, op.len - done,
                                   static_cast<off_t>(op.offset + done));
        if (n < 0) {
          if (errno == EINTR) continue;
          return Status::FromErrno("pwrite", errno);
        }
        done += static_cast<size_t>(n);
      }
    }
    return Status::OK();
  }

  Status read_at(int fd, void* buf, size_t len, uint64_t offset, size_t* n_read) override {
    auto* p = static_cast<char*>(buf);
    size_t done = 0;
    while (done < len) {
      const ssize_t n = ::pread(fd, p + done, len - done, static_cast<off_t>(offset + done));
      if (n < 0) {
        if (errno == EINTR) continue;
        return Status::FromErrno("pread", errno);
      }
      if (n == 0) break;  // end of file
      done += static_cast<size_t>(n);
    }
    *n_read = done;
    return Status::OK();
  }

  void forget(int) override {}  // no per-fd state

  Status sync(int fd) override {
#if defined(__APPLE__)
    // macOS has no fdatasync. (fsync there doesn't force the drive's cache;
    // F_FULLFSYNC would. Durability benchmarks belong on Linux anyway.)
    const int rc = ::fsync(fd);
#else
    const int rc = ::fdatasync(fd);
#endif
    return rc == 0 ? Status::OK() : Status::FromErrno("fdatasync", errno);
  }
};

}  // namespace

std::unique_ptr<IoBackend> make_pread_backend() { return std::make_unique<PreadBackend>(); }

}  // namespace shardline
