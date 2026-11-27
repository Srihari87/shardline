// io_uring backend (Linux only, built when liburing is found).
//
// Operations are placed in the ring's submission queue and handed to the
// kernel with one io_uring_submit_and_wait call per batch, instead of one
// system call per operation. This first version keeps one ring behind a
// mutex; registered buffers/files, O_DIRECT and SQPOLL come in phase 2 (see
// docs/ROADMAP.md).

#include <liburing.h>

#include <algorithm>
#include <cerrno>
#include <mutex>
#include <vector>

#include "uringkv/io_backend.h"

namespace uringkv {
namespace {

class UringBackend final : public IoBackend {
 public:
  explicit UringBackend(unsigned depth) : depth_(depth) {}
  ~UringBackend() override {
    if (ready_) io_uring_queue_exit(&ring_);
  }

  // false if the kernel refuses to set up a ring (old kernel, or a container
  // seccomp profile that blocks io_uring).
  bool Init() {
    ready_ = io_uring_queue_init(depth_, &ring_, 0) == 0;
    return ready_;
  }

  std::string_view name() const override { return "io_uring"; }

  Status write_batch(std::span<const WriteOp> ops) override {
    // Each pending op tracks how much of it is still unwritten, so short
    // writes are resubmitted for the remainder.
    struct Pending {
      WriteOp op;
      size_t done = 0;
    };
    std::vector<Pending> pending;
    pending.reserve(ops.size());
    for (const WriteOp& op : ops) pending.push_back({op, 0});

    std::lock_guard<std::mutex> lock(mu_);
    std::vector<size_t> todo(pending.size());
    for (size_t i = 0; i < todo.size(); ++i) todo[i] = i;

    while (!todo.empty()) {
      std::vector<size_t> next;
      for (size_t start = 0; start < todo.size(); start += depth_) {
        const size_t end = std::min(todo.size(), start + depth_);
        for (size_t j = start; j < end; ++j) {
          Pending& p = pending[todo[j]];
          io_uring_sqe* sqe = io_uring_get_sqe(&ring_);
          if (sqe == nullptr) return Status::IOError("io_uring: submission queue full");
          io_uring_prep_write(sqe, p.op.fd, static_cast<const char*>(p.op.data) + p.done,
                              static_cast<unsigned>(p.op.len - p.done), p.op.offset + p.done);
          io_uring_sqe_set_data64(sqe, todo[j]);
        }
        const unsigned n = static_cast<unsigned>(end - start);
        Status s = SubmitAndReap(n, [&](uint64_t idx, int res) -> Status {
          if (res < 0) return Status::FromErrno("io_uring write", -res);
          if (res == 0) return Status::IOError("io_uring write: wrote 0 bytes");
          Pending& p = pending[idx];
          p.done += static_cast<size_t>(res);
          if (p.done < p.op.len) next.push_back(idx);  // short write: go again
          return Status::OK();
        });
        if (!s.ok()) return s;
      }
      todo.swap(next);
    }
    return Status::OK();
  }

  Status read_at(int fd, void* buf, size_t len, uint64_t offset, size_t* n_read) override {
    std::lock_guard<std::mutex> lock(mu_);
    auto* p = static_cast<char*>(buf);
    size_t done = 0;
    while (done < len) {
      io_uring_sqe* sqe = io_uring_get_sqe(&ring_);
      if (sqe == nullptr) return Status::IOError("io_uring: submission queue full");
      io_uring_prep_read(sqe, fd, p + done, static_cast<unsigned>(len - done), offset + done);
      int got = 0;
      Status s = SubmitAndReap(1, [&](uint64_t, int res) -> Status {
        if (res < 0) return Status::FromErrno("io_uring read", -res);
        got = res;
        return Status::OK();
      });
      if (!s.ok()) return s;
      if (got == 0) break;  // end of file
      done += static_cast<size_t>(got);
    }
    *n_read = done;
    return Status::OK();
  }

  Status sync(int fd) override {
    std::lock_guard<std::mutex> lock(mu_);
    io_uring_sqe* sqe = io_uring_get_sqe(&ring_);
    if (sqe == nullptr) return Status::IOError("io_uring: submission queue full");
    io_uring_prep_fsync(sqe, fd, IORING_FSYNC_DATASYNC);
    return SubmitAndReap(1, [](uint64_t, int res) -> Status {
      return res < 0 ? Status::FromErrno("io_uring fdatasync", -res) : Status::OK();
    });
  }

 private:
  // Submit queued SQEs and consume exactly n completions. Always reaps all n
  // even after an error, so the ring is never left with stale completions.
  template <typename OnCompletion>
  Status SubmitAndReap(unsigned n, OnCompletion on_completion) {
    int rc;
    do {
      rc = io_uring_submit_and_wait(&ring_, n);
    } while (rc == -EINTR);
    if (rc < 0) return Status::FromErrno("io_uring_submit_and_wait", -rc);

    Status first_error;
    for (unsigned i = 0; i < n; ++i) {
      io_uring_cqe* cqe = nullptr;
      int wrc;
      do {
        wrc = io_uring_wait_cqe(&ring_, &cqe);
      } while (wrc == -EINTR);
      if (wrc < 0) return Status::FromErrno("io_uring_wait_cqe", -wrc);
      Status s = on_completion(io_uring_cqe_get_data64(cqe), cqe->res);
      io_uring_cqe_seen(&ring_, cqe);
      if (!s.ok() && first_error.ok()) first_error = s;
    }
    return first_error;
  }

  unsigned depth_;
  bool ready_ = false;
  io_uring ring_{};
  std::mutex mu_;
};

}  // namespace

std::unique_ptr<IoBackend> make_io_uring_backend(unsigned queue_depth) {
  auto backend = std::make_unique<UringBackend>(queue_depth);
  if (!backend->Init()) return nullptr;
  return backend;
}

}  // namespace uringkv
