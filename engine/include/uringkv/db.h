#pragma once

#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>

#include "uringkv/io_backend.h"
#include "uringkv/status.h"
#include "uringkv/wal.h"

namespace uringkv {

struct Options {
  std::string dir;              // created if missing
  std::string backend = "pread";  // "pread" or "io_uring"
  // fsync the WAL on every write. Off = faster, but the last writes before a
  // machine crash (not a process crash) can be lost.
  bool sync = true;
};

// The single-node engine (layer L1).
//
// Phase 1 status: writes go to the WAL and an in-memory sorted table. The
// SSTable flush, compaction and bloom filters described in docs/ROADMAP.md are
// next; until then all data lives in memory and is rebuilt from the WAL on Open.
//
// Thread safety: all methods may be called concurrently (one mutex for now).
class DB {
 public:
  static Status Open(const Options& options, std::unique_ptr<DB>* out);
  ~DB();

  DB(const DB&) = delete;
  DB& operator=(const DB&) = delete;

  Status Put(std::string_view key, std::string_view value);
  Status Delete(std::string_view key);
  // NotFound if the key is absent or deleted.
  Status Get(std::string_view key, std::string* value) const;

  size_t live_keys() const;
  uint64_t wal_bytes() const;
  std::string_view backend_name() const { return io_->name(); }

 private:
  DB() = default;
  Status Write(RecordType type, std::string_view key, std::string_view value);

  Options options_;
  std::unique_ptr<IoBackend> io_;
  std::unique_ptr<Wal> wal_;
  mutable std::mutex mu_;
  // value = nullopt is a tombstone: the key was deleted after being written.
  std::map<std::string, std::optional<std::string>, std::less<>> memtable_;
};

}  // namespace uringkv
