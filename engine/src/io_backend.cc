#include "shardline/io_backend.h"

#include <map>
#include <mutex>
#include <string>

namespace shardline {

#ifndef SHARDLINE_HAVE_IO_URING
std::unique_ptr<IoBackend> make_io_uring_backend(const UringOptions&) { return nullptr; }
#endif

namespace {
constexpr std::string_view kNames[] = {"pread", "io_uring", "io_uring_sqpoll", "io_uring_fixed"};
}  // namespace

std::span<const std::string_view> all_backend_names() { return kNames; }

std::unique_ptr<IoBackend> make_backend(std::string_view name) {
  if (name == "pread") return make_pread_backend();
  UringOptions o;
  if (name == "io_uring") return make_io_uring_backend(o);
  if (name == "io_uring_sqpoll") {
    o.sqpoll = true;
    return make_io_uring_backend(o);
  }
  if (name == "io_uring_fixed") {
    o.fixed_files = true;
    return make_io_uring_backend(o);
  }
  return nullptr;
}

// Probed once per name and cached: tearing down a ring with SQPOLL or
// registered files waits for the kernel (hundreds of ms in a VM), and test
// binaries ask for every backend many times at startup.
bool backend_available(std::string_view name) {
  static std::mutex mu;
  static std::map<std::string, bool, std::less<>> cache;
  std::lock_guard<std::mutex> lock(mu);
  if (auto it = cache.find(name); it != cache.end()) return it->second;
  const bool ok = make_backend(name) != nullptr;
  cache.emplace(std::string(name), ok);
  return ok;
}

bool io_uring_available() { return backend_available("io_uring"); }

}  // namespace shardline
