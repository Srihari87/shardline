#pragma once

#include <atomic>
#include <condition_variable>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "shardline/block_cache.h"
#include "shardline/io_backend.h"
#include "shardline/sstable.h"
#include "shardline/status.h"
#include "shardline/wal.h"

namespace shardline {

struct Options {
  std::string dir;  // created if missing
  // "pread", "io_uring", "io_uring_sqpoll" or "io_uring_fixed"
  std::string backend = "pread";
  // Use this backend instead of creating one from `backend` (tests use it to
  // wrap a backend, for example to count or slow down operations).
  std::shared_ptr<IoBackend> io;
  // fsync the WAL on every write. Off = faster, but the last writes before a
  // machine crash (not a process crash) can be lost.
  bool sync = true;
  // Switch to a new memtable (and flush the old one in the background) once
  // it holds about this many bytes.
  size_t memtable_bytes = 4u << 20;
  size_t block_size = 4096;     // SSTable data block size
  int bloom_bits_per_key = 10;  // 0 disables bloom filters
  // LRU cache of SSTable data blocks shared by all tables; 0 disables it.
  size_t block_cache_bytes = 8u << 20;
  // Size-tiered compaction merges this many neighbouring, similar-sized
  // tables into one. Set very high to disable compaction.
  size_t compaction_trigger = 4;
};

struct DBStats {
  uint64_t writes = 0;       // Write/Put/Delete calls that succeeded
  uint64_t wal_appends = 0;  // WAL writes: one per commit group
  uint64_t wal_syncs = 0;    // fdatasyncs: one per commit group when sync is on
  uint64_t flushes = 0;
  uint64_t compactions = 0;
  uint64_t write_stalls = 0;      // writes that waited for a flush or compaction
  uint64_t user_bytes = 0;        // key + value bytes written by callers
  uint64_t flush_bytes = 0;       // SSTable bytes written by flushes
  uint64_t compaction_bytes = 0;  // SSTable bytes written by compactions
  uint64_t block_cache_hits = 0;
  uint64_t block_cache_misses = 0;
  uint64_t bloom_skips = 0;  // table lookups answered by a bloom filter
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

// The single-node engine (layer L1), a log-structured merge tree.
//
// Directory layout:
//   MANIFEST         the live SSTables (newest first), the next file number,
//                    and the oldest WAL still needed; replaced atomically
//   wal-NNNNNN.log   write-ahead logs not yet covered by SSTables
//   NNNNNN.sst       immutable sorted tables (bloom filter + block index)
//
// Writes: WAL, then the memtable. A full memtable becomes immutable and a
// background thread flushes it to an SSTable while writes continue into a new
// memtable and a new WAL. The same thread compacts tables (size-tiered).
// Reads: memtable, immutable memtable, then SSTables newest to oldest; a
// tombstone stops the search. Reads take a snapshot under the lock and do
// their disk I/O without it.
//
// Thread safety: all methods may be called concurrently. Concurrent writers
// are committed in groups: one leader writes every queued batch with one WAL
// write and one fsync (group commit), then wakes the others.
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

  // Looks up many keys at once: (*values)[i] is the value of keys[i], or
  // nullopt if it is absent or deleted. Block reads that miss the cache are
  // batched per table into one read_batch (one io_uring submission).
  Status MultiGet(std::span<const std::string_view> keys,
                  std::vector<std::optional<std::string>>* values) const;

  // Visits live keys in [start, end) in key order; an empty end means "to
  // the last key". fn returns false to stop early. Deleted keys are skipped.
  // Works on a snapshot taken at the start: writes made meanwhile are not
  // seen, and fn may call back into the DB.
  using ScanFn = std::function<bool(std::string_view key, std::string_view value)>;
  Status Scan(std::string_view start, std::string_view end, const ScanFn& fn) const;

  // Flushes the memtable to an SSTable and waits for it (no-op if empty).
  Status Flush();
  // Merges every SSTable into one (dropping overwritten values and
  // tombstones) and waits for it.
  Status CompactAll();
  // Waits until no flush or compaction is pending. Returns a background error.
  Status WaitForBackgroundWork();

  // Number of live (not deleted) keys. Reads every SSTable: for tests and
  // tools, not for production paths.
  Status CountLiveKeys(size_t* count) const;

  DBStats stats() const;
  size_t sstable_count() const;
  size_t memtable_entries() const;
  uint64_t wal_bytes() const;
  std::string_view backend_name() const { return io_->name(); }

 private:
  // Multi-version memtable: one entry per (key, sequence number), newest
  // version of a key first. Writes never overwrite in place, so a scan that
  // started at sequence S keeps seeing the versions <= S. A flush writes only
  // the newest version of each key.
  struct MemKey {
    std::string key;
    uint64_t seq;
  };
  struct MemLookup {  // the same, without copying the key
    std::string_view key;
    uint64_t seq;
  };
  struct MemKeyLess {
    using is_transparent = void;
    static bool Less(std::string_view ak, uint64_t as, std::string_view bk, uint64_t bs) {
      const int c = ak.compare(bk);
      return c < 0 || (c == 0 && as > bs);  // key ascending, seq descending
    }
    bool operator()(const MemKey& a, const MemKey& b) const { return Less(a.key, a.seq, b.key, b.seq); }
    bool operator()(const MemKey& a, const MemLookup& b) const { return Less(a.key, a.seq, b.key, b.seq); }
    bool operator()(const MemLookup& a, const MemKey& b) const { return Less(a.key, a.seq, b.key, b.seq); }
  };
  using Memtable = std::map<MemKey, std::optional<std::string>, MemKeyLess>;
  // Newest version of key in m (end() if none).
  static Memtable::const_iterator FindNewest(const Memtable& m, std::string_view key);
  struct Table {
    uint64_t number;
    uint64_t size;
    std::unique_ptr<SstReader> reader;
  };
  using TablePtr = std::shared_ptr<const Table>;
  struct Writer {
    const WriteBatch* batch = nullptr;
    Status status;
    bool done = false;
    std::condition_variable cv;
  };
  // Yields sorted (key, value-or-tombstone) pairs; false when exhausted.
  using EntrySource =
      std::function<bool(std::string* key, std::optional<std::string>* value, Status* s)>;

  DB() = default;
  Status Recover();
  void ApplyToMemtable(const WalRecord& op);  // assigns the next sequence number
  void WaitForLogIdle(std::unique_lock<std::mutex>& lock) const;
  // Switches to a new memtable when the current one is full (or force),
  // waiting first (a write stall) if the previous one is still being flushed
  // or too many tables are waiting for compaction.
  Status MakeRoomForWrite(std::unique_lock<std::mutex>& lock, bool force);
  Status SwitchMemtable();  // mu_ held
  void BackgroundLoop();
  Status FlushImmutable(std::unique_lock<std::mutex>& lock);
  Status Compact(std::unique_lock<std::mutex>& lock, size_t first, size_t count);
  bool PickCompaction(size_t* first, size_t* count) const;  // mu_ held
  // Writes `next` to a new SSTable (tmp file, fsync, rename) and opens it.
  // *out is null if the source was empty.
  Status WriteTable(uint64_t number, const EntrySource& next, TablePtr* out, uint64_t* bytes);
  Status WriteManifest();                     // mu_ held
  void DeleteObsoleteWals();                  // mu_ held
  std::string WalPath(uint64_t number) const;
  std::string SstPath(uint64_t number) const;

  Options options_;
  std::shared_ptr<IoBackend> io_;  // declared first: destroyed after the tables
  std::unique_ptr<BlockCache> cache_;
  mutable std::mutex mu_;

  // Group commit: writers queue here; the front one leads a group.
  std::deque<Writer*> writers_;
  bool log_busy_ = false;  // a leader is writing the WAL without holding mu_
  mutable std::condition_variable log_idle_cv_;

  std::unique_ptr<Wal> wal_;  // log for the current memtable
  uint64_t wal_number_ = 0;
  std::vector<uint64_t> live_wals_;  // WAL files on disk, oldest first
  uint64_t log_number_ = 0;          // WALs below this are fully in SSTables
  uint64_t next_number_ = 1;         // next file number (WALs and SSTables)

  // value = nullopt is a tombstone: the key was deleted after being written.
  std::shared_ptr<Memtable> mem_;
  size_t mem_bytes_ = 0;
  uint64_t last_seq_ = 0;  // sequence number of the newest write
  std::shared_ptr<const Memtable> imm_;  // being flushed in the background
  uint64_t imm_log_cutoff_ = 0;          // WALs below this hold only imm_ data
  std::vector<TablePtr> tables_;         // newest first, as in the MANIFEST

  std::thread bg_thread_;
  std::condition_variable bg_cv_;  // background work to do, or work finished
  std::atomic<bool> shutting_down_{false};  // also read by compaction without mu_
  bool compacting_ = false;
  bool manual_compaction_ = false;
  Status bg_error_;  // first background failure; the DB then refuses writes
  DBStats stats_;
};

}  // namespace shardline
