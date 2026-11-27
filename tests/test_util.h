#pragma once

#include <filesystem>
#include <random>
#include <string>
#include <vector>

#include "uringkv/io_backend.h"

namespace uringkv::test {

// A fresh directory under the system temp dir, removed when it goes out of scope.
class TempDir {
 public:
  TempDir() {
    std::random_device rd;
    path_ = std::filesystem::temp_directory_path() /
            ("uringkv-test-" + std::to_string(rd()) + std::to_string(rd()));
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

// Backends available on this machine: always pread, plus io_uring on Linux.
inline std::vector<std::string> AvailableBackends() {
  std::vector<std::string> names{"pread"};
  if (io_uring_available()) names.push_back("io_uring");
  return names;
}

}  // namespace uringkv::test
