// io_uring backend (Linux only, built when liburing is found).
//
// Operations are placed in the ring's submission queue and handed to the
// kernel with one io_uring_submit_and_wait call per batch, instead of one
// system call per operation. One ring, guarded by a mutex.
//
// Variants (UringOptions):
//   sqpoll       a kernel thread polls the submission queue, so submitting
//                costs no system call while that thread is awake
//   fixed_files  file descriptors are registered with the ring the first time
//                they are used (IOSQE_FIXED_FILE), so the kernel skips the
//                per-operation fd lookup. IoBackend::forget() unregisters a
//                descriptor before the engine closes it; otherwise a reused fd
//                number would still point at the old file.
#include <liburing.h>

#include <algorithm>
#include <cerrno>
#include <mutex>
#include <unordered_map>
#include <vector>

#include "shardline/io_backend.h"

namespace shardline {
namespace {

constexpr unsigned kFixedSlots = 4096;

class UringBackend final : public IoBackend {
 public:
  explicit UringBackend(const UringOptions& o) : opt_(o) {}

  ~UringBackend() override {
    if (ready_) io_uring_queue_exit(&ring_);
  }

  // false if the kernel refuses to set up the ring (old kernel, a container
  // seccomp profile that blocks io_uring, or SQPOLL not permitted).
  bool Init() {
    io_uring_params params{};
    if (opt_.sqpoll) {
      params.flags |= IORING_SETUP_SQPOLL;
      params.sq_thread_idle = 50;  // ms before the poll thread sleeps
    }
    if (io_uring_queue_init_params(opt_.queue_depth, &ring_, &params) != 0) return false;
    ready_ = true;
    if (opt_.fixed_files) {
      if (io_uring_register_files_sparse(&ring_, kFixedSlots) != 0) return false;
      for (unsigned i = kFixedSlots; i > 0; --i) free_slots_.push_back(static_cast<int>(i - 1));
    }
    return true;
  }

  std::string_view name() const override {
    if (opt_.sqpoll) return "io_uring_sqpoll";
    if (opt_.fixed_files) return "io_uring_fixed";
    return "io_uring";
  }

  Status write_batch(std::span<const WriteOp> ops) override {
    std::vector<size_t> done(ops.size(), 0);
    std::lock_guard<std::mutex> lock(mu_);
    return RunAll(ops.size(), [&](size_t i, io_uring_sqe* sqe) -> Status {
      const WriteOp& op = ops[i];
      return Prep(sqe, op.fd, [&](int fd) {
        io_uring_prep_write(sqe, fd, static_cast<const char*>(op.data) + done[i],
                            static_cast<unsigned>(op.len - done[i]), op.offset + done[i]);
      });
    }, [&](size_t i, int res, bool* again) -> Status {
      if (res < 0) return Status::FromErrno("io_uring write", -res);
      if (res == 0) return Status::IOError("io_uring write: wrote 0 bytes");
      done[i] += static_cast<size_t>(res);
      *again = done[i] < ops[i].len;  // short write: resubmit the remainder
      return Status::OK();
    });
  }

  Status read_batch(std::span<const ReadOp> ops) override {
    std::vector<size_t> done(ops.size(), 0);
    std::lock_guard<std::mutex> lock(mu_);
    Status s = RunAll(ops.size(), [&](size_t i, io_uring_sqe* sqe) -> Status {
      const ReadOp& op = ops[i];
      return Prep(sqe, op.fd, [&](int fd) {
        io_uring_prep_read(sqe, fd, static_cast<char*>(op.buf) + done[i],
                           static_cast<unsigned>(op.len - done[i]), op.offset + done[i]);
      });
    }, [&](size_t i, int res, bool* again) -> Status {
      if (res < 0) return Status::FromErrno("io_uring read", -res);
      done[i] += static_cast<size_t>(res);
      *again = res > 0 && done[i] < ops[i].len;  // res 0 = end of file
      return Status::OK();
    });
    if (!s.ok()) return s;
    for (size_t i = 0; i < ops.size(); ++i) *ops[i].n_read = done[i];
    return Status::OK();
  }

  Status read_at(int fd, void* buf, size_t len, uint64_t offset, size_t* n_read) override {
    const ReadOp op{fd, buf, len, offset, n_read};
    return read_batch(std::span<const ReadOp>(&op, 1));
  }

  Status sync(int fd) override {
    std::lock_guard<std::mutex> lock(mu_);
    return RunAll(1, [&](size_t, io_uring_sqe* sqe) -> Status {
      return Prep(sqe, fd, [&](int f) { io_uring_prep_fsync(sqe, f, IORING_FSYNC_DATASYNC); });
    }, [](size_t, int res, bool* again) -> Status {
      *again = false;
      return res < 0 ? Status::FromErrno("io_uring fdatasync", -res) : Status::OK();
    });
  }

  void forget(int fd) override {
    if (!opt_.fixed_files) return;
    std::lock_guard<std::mutex> lock(mu_);
    auto it = slots_.find(fd);
    if (it == slots_.end()) return;
    int none = -1;
    io_uring_register_files_update(&ring_, static_cast<unsigned>(it->second), &none, 1);
    free_slots_.push_back(it->second);
    slots_.erase(it);
  }

 private:
  // Fills in an SQE through prep(fd), using the registered slot for fd when
  // fixed files are on (registering it on first use). Falls back to the plain
  // fd if the table is full.
  template <typename PrepFn>
  Status Prep(io_uring_sqe* sqe, int fd, PrepFn prep) {
    if (!opt_.fixed_files) {
      prep(fd);
      return Status::OK();
    }
    auto it = slots_.find(fd);
    if (it == slots_.end() && !free_slots_.empty()) {
      const int slot = free_slots_.back();
      const int rc = io_uring_register_files_update(&ring_, static_cast<unsigned>(slot), &fd, 1);
      if (rc < 0) return Status::FromErrno("io_uring_register_files_update", -rc);
      free_slots_.pop_back();
      it = slots_.emplace(fd, slot).first;
    }
    if (it == slots_.end()) {
      prep(fd);  // table full: an unregistered fd still works
      return Status::OK();
    }
    prep(it->second);
    sqe->flags |= IOSQE_FIXED_FILE;
    return Status::OK();
  }

  // Runs n operations to completion, at most queue_depth in flight per
  // submission. prep(i, sqe) fills the SQE for op i; reap(i, res, &again) is
  // called per completion and sets again to resubmit op i (short read/write).
  // Every submitted SQE is always reaped, even after an error, so the ring is
  // never left with stale completions.
  template <typename PrepOp, typename ReapOp>
  Status RunAll(size_t n, PrepOp prep, ReapOp reap) {
    std::vector<size_t> todo(n);
    for (size_t i = 0; i < n; ++i) todo[i] = i;
    Status first_error;
    while (!todo.empty() && first_error.ok()) {
      std::vector<size_t> again_list;
      for (size_t start = 0; start < todo.size() && first_error.ok(); start += opt_.queue_depth) {
        const size_t end = std::min(todo.size(), start + opt_.queue_depth);
        unsigned queued = 0;
        for (size_t j = start; j < end; ++j) {
          io_uring_sqe* sqe = io_uring_get_sqe(&ring_);
          if (sqe == nullptr) {
            first_error = Status::IOError("io_uring: submission queue full");
            break;
          }
          Status s = prep(todo[j], sqe);
          io_uring_sqe_set_data64(sqe, todo[j]);
          if (!s.ok()) {
            io_uring_prep_nop(sqe);  // keep the submitted count consistent
            io_uring_sqe_set_data64(sqe, UINT64_MAX);
            if (first_error.ok()) first_error = s;
          }
          ++queued;
        }
        if (queued == 0) break;
        int rc;
        do {
          rc = io_uring_submit_and_wait(&ring_, queued);
        } while (rc == -EINTR);
        if (rc < 0) return Status::FromErrno("io_uring_submit_and_wait", -rc);
        for (unsigned k = 0; k < queued; ++k) {
          io_uring_cqe* cqe = nullptr;
          int wrc;
          do {
            wrc = io_uring_wait_cqe(&ring_, &cqe);
          } while (wrc == -EINTR);
          if (wrc < 0) return Status::FromErrno("io_uring_wait_cqe", -wrc);
          const uint64_t idx = io_uring_cqe_get_data64(cqe);
          const int res = cqe->res;
          io_uring_cqe_seen(&ring_, cqe);
          if (idx == UINT64_MAX) continue;  // placeholder nop
          bool again = false;
          Status s = reap(static_cast<size_t>(idx), res, &again);
          if (!s.ok() && first_error.ok()) first_error = s;
          if (s.ok() && again) again_list.push_back(static_cast<size_t>(idx));
        }
      }
      todo.swap(again_list);
    }
    return first_error;
  }

  UringOptions opt_;
  bool ready_ = false;
  io_uring ring_{};
  std::mutex mu_;
  std::unordered_map<int, int> slots_;  // fd -> registered slot
  std::vector<int> free_slots_;
};

}  // namespace

std::unique_ptr<IoBackend> make_io_uring_backend(const UringOptions& options) {
  auto backend = std::make_unique<UringBackend>(options);
  if (!backend->Init()) return nullptr;
  return backend;
}

}  // namespace shardline
