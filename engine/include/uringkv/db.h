#pragma once

#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "uringkv/io_backend.h"
#include "uringkv/sstable.h"
#include "uringkv/status.h"
#include "uringkv/wal.h"

namespace uringkv {

struct Options {
  std::string dir;                // created if missing
  std::string backend = "pread";  // "pread" or "io_uring"
  // fsync the WAL on every write. Off = faster, but the last writes before a
  // machine crash (not a process crash) can be lost.
  bool sync = true;
  // Flush the memtable to an SSTable once it holds about this many bytes.
  size_t memtable_bytes = 4u << 20;
  size_t block_size = 4096;  // SSTable data block size
};

// Several puts and deletes applied atomically: after a crash either all of
// them are present or none. Later operations on the same key win.
class WriteBatch {
 public:
  void Put(std::string_view key, std::string_view value) {
    ops_.push_back({RecordType::kPut, std::string(key), std::string(value)});
  }
  void Delete(std::string_view key) { ops_.push_back({RecordType::kDelete, std::string(key), {}}); }
  void Clear() { ops_.clear(); }
  size_t size() const { return ops_.size(); }
  bool empty() const { return ops_.empty(); }

 private:
  friend class DB;
  std::vector<WalRecord> ops_;
};

// The single-node engine (layer L1).
//
// Directory layout:
//   wal-NNNNNN.log   write-ahead log for the current memtable (older ones are
//                    deleted after their data is flushed)
//   NNNNNN.sst       immutable sorted tables; a higher number is newer
//
// Writes go to the WAL and the memtable. When the memtable is full it is
// flushed to a new SSTable, a fresh WAL is started and older WALs are deleted.
// Reads check the memtable, then SSTables from newest to oldest; a tombstone
// stops the search.
//
// Thread safety: all methods may be called concurrently. One mutex for now;
// flushes run inline on the writer that fills the memtable.
class DB {
 public:
  static Status Open(const Options& options, std::unique_ptr<DB>* out);
  ~DB();

  DB(const DB&) = delete;
  DB& operator=(const DB&) = delete;

  Status Put(std::string_view key, std::string_view value);
  Status Delete(std::string_view key);
  // All of the batch or none of it survives a crash (one WAL record, one
  // checksum). Empty keys are rejected before anything is written.
  Status Write(const WriteBatch& batch);
  // NotFound if the key is absent or deleted.
  Status Get(std::string_view key, std::string* value) const;

  // Visits live keys in [start, end) in key order; an empty end means "to
  // the last key". fn returns false to stop early. Deleted keys are skipped.
  // Holds the DB lock for the whole scan (writers wait), so fn must not call
  // back into the DB, and the views it gets are valid only during the call.
  using ScanFn = std::function<bool(std::string_view key, std::string_view value)>;
  Status Scan(std::string_view start, std::string_view end, const ScanFn& fn) const;

  // Flush the memtable to an SSTable now (no-op if it is empty).
  Status Flush();

  // Number of live (not deleted) keys across memtable and SSTables. Reads
  // every SSTable: for tests and tools, not for production paths.
  Status CountLiveKeys(size_t* count) const;

  size_t sstable_count() const;
  size_t memtable_entries() const;
  uint64_t wal_bytes() const;
  std::string_view backend_name() const { return io_->name(); }

 private:
  struct Table {
    uint64_t number;
    std::unique_ptr<SstReader> reader;
  };

  DB() = default;
  void ApplyToMemtable(const WalRecord& op);
  Status FlushLocked();
  Status Recover();
  std::string WalPath(uint64_t number) const;
  std::string SstPath(uint64_t number) const;

  Options options_;
  std::unique_ptr<IoBackend> io_;
  mutable std::mutex mu_;

  std::unique_ptr<Wal> wal_;     // log for the current memtable
  uint64_t wal_number_ = 0;
  std::vector<uint64_t> old_wals_;  // replayed on open, deleted at the next flush
  uint64_t next_number_ = 1;     // next file number (shared by WALs and SSTables)

  // value = nullopt is a tombstone: the key was deleted after being written.
  std::map<std::string, std::optional<std::string>, std::less<>> memtable_;
  size_t memtable_bytes_ = 0;
  std::vector<Table> tables_;    // newest first
};

}  // namespace uringkv
