#pragma once

#include <cstdlib>
#include <filesystem>
#include <random>
#include <string>
#include <vector>

#include "shardline/io_backend.h"

namespace shardline::test {

// A fresh directory under the system temp dir, removed when it goes out of scope.
class TempDir {
 public:
  TempDir() {
    std::random_device rd;
    path_ = std::filesystem::temp_directory_path() /
            ("shardline-test-" + std::to_string(rd()) + std::to_string(rd()));
    std::filesystem::create_directories(path_);
  }
  ~TempDir() {
    std::error_code ec;
    std::filesystem::remove_all(path_, ec);
  }
  std::string path() const { return path_.string(); }
  std::string file(const std::string& name) const { return (path_ / name).string(); }

 private:
  std::filesystem::path path_;
};

// Backends available here: pread, plus the io_uring variants the kernel allows.
// The heavier DB and exchange suites: pread and plain io_uring. The SQPOLL and
// registered-file variants change only how I/O is submitted, so they run the
// I/O, SSTable and phase 2/3 suites (which include compaction's file churn).
// Set SHARDLINE_ALL_BACKENDS=1 to run everything on every variant.
inline std::vector<std::string> AvailableBackends();
inline std::vector<std::string> CoreBackends() {
  const char* all = std::getenv("SHARDLINE_ALL_BACKENDS");
  if (all != nullptr && std::string(all) == "1") return AvailableBackends();
  std::vector<std::string> names{"pread"};
  if (backend_available("io_uring")) names.emplace_back("io_uring");
  return names;
}

inline std::vector<std::string> AvailableBackends() {
  std::vector<std::string> names;
  for (std::string_view n : all_backend_names()) {
    if (backend_available(n)) names.emplace_back(n);
  }
  return names;
}

}  // namespace shardline::test
