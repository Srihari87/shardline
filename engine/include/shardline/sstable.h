#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "shardline/block_cache.h"
#include "shardline/io_backend.h"
#include "shardline/status.h"

namespace shardline {

// SSTable: an immutable, sorted file of key-value entries. The memtable is
// flushed to one of these when it fills up, and compaction merges them.
//
// File layout (integers little-endian; see docs/ARCHITECTURE.md):
//
//   [data block][crc32] ... [bloom filter][crc32] [index block][crc32] [footer]
//
//   data block entry : type u8 (1 put, 2 tombstone) | klen u32 | vlen u32 | key | value
//   index entry      : klen u32 | last key of the block | offset u64 | size u32
//   footer (52 bytes): magic u64 | version u32 (2) | index offset u64 | index size u32
//                      | filter offset u64 | filter size u32 | entry count u64
//                      | block count u32 | crc32 of the preceding 48 bytes
//
// Every block is followed by the CRC-32 of its bytes, so a damaged file is
// reported as Corruption instead of returning wrong data.

struct SstOptions {
  size_t block_size = 4096;  // target size of a data block before it is cut
  int bloom_bits_per_key = 10;  // 0 = no filter (~1% false positives at 10)
};

class SstWriter {
 public:
  // Creates (or truncates) the file at path.
  static Status Create(const std::string& path, IoBackend* io, const SstOptions& options,
                       std::unique_ptr<SstWriter>* out);
  ~SstWriter();

  SstWriter(const SstWriter&) = delete;
  SstWriter& operator=(const SstWriter&) = delete;

  // Keys must be added in strictly increasing order (bytewise). A value of
  // nullopt writes a tombstone: "this key was deleted".
  Status Add(std::string_view key, std::optional<std::string_view> value);

  // Writes the last data block, the index and the footer, then fsyncs and
  // closes the file. No Add after Finish.
  Status Finish();

  uint64_t entries() const { return entries_; }
  uint64_t file_size() const { return offset_; }

 private:
  SstWriter(int fd, IoBackend* io, SstOptions options) : fd_(fd), io_(io), options_(options) {}
  Status FlushBlock();
  Status WriteRaw(const std::string& bytes);

  int fd_;
  IoBackend* io_;
  SstOptions options_;
  std::string block_;           // current data block
  std::string block_last_key_;  // last key in the current block
  std::string last_key_;        // last key added overall
  std::string index_;           // encoded index entries so far
  std::vector<uint32_t> key_hashes_;  // for the bloom filter
  uint64_t offset_ = 0;         // bytes written so far
  uint64_t entries_ = 0;
  uint32_t blocks_ = 0;
  bool finished_ = false;
};

// Result of a point lookup in one SSTable.
struct SstLookup {
  enum class State {
    kAbsent,   // the key is not in this file: look in older files
    kFound,    // value is set
    kDeleted,  // a tombstone: the key was deleted, stop looking
  };
  State state = State::kAbsent;
  std::string value;
};

struct SstReaderOptions {
  BlockCache* cache = nullptr;  // optional, shared between tables
  uint64_t cache_id = 0;        // unique per table within one cache
};

class SstReader {
 public:
  // Reads and checks the footer and index. Corruption if they are damaged.
  static Status Open(const std::string& path, IoBackend* io, std::unique_ptr<SstReader>* out,
                     const SstReaderOptions& options = {});
  ~SstReader();

  SstReader(const SstReader&) = delete;
  SstReader& operator=(const SstReader&) = delete;

  // Binary-searches the index and reads at most one data block.
  Status Get(std::string_view key, SstLookup* result) const;

  // Looks up every keys[i] with want[i] set, writing results[i]. Collects the
  // distinct blocks those keys need that aren't cached and reads them with
  // ONE IoBackend::read_batch call (one io_uring submission).
  Status MultiGet(std::span<const std::string_view> keys, std::span<const bool> want,
                  std::span<SstLookup> results) const;

  // Visits every entry in key order (value is nullopt for tombstones),
  // checking every block's checksum.
  Status ForEach(
      const std::function<void(std::string_view key, std::optional<std::string_view> value)>& fn)
      const;

  uint64_t entries() const { return entries_; }
  uint32_t blocks() const { return static_cast<uint32_t>(index_.size()); }
  uint64_t file_size() const { return file_size_; }
  // Lookups answered "not here" by the bloom filter, without reading a block.
  uint64_t filter_skips() const { return filter_skips_.load(std::memory_order_relaxed); }

  // Walks entries in key order, tombstones included, reading one data block
  // at a time (checksum-checked) as it goes. Starts unpositioned: call Seek
  // or SeekToFirst. Must not outlive the reader. Not thread-safe.
  class Iterator {
   public:
    explicit Iterator(const SstReader* reader) : r_(reader) {}
    Iterator(const Iterator&) = delete;  // entries_ point into block_
    Iterator& operator=(const Iterator&) = delete;

    Status SeekToFirst();
    // First entry whose key is >= target; reads at most one block (plus the
    // next one if the target falls exactly between two blocks).
    Status Seek(std::string_view target);
    Status Next();  // requires Valid()

    bool Valid() const { return pos_ < entries_.size(); }
    std::string_view key() const { return entries_[pos_].key; }
    // nullopt for a tombstone.
    std::optional<std::string_view> value() const { return entries_[pos_].value; }

   private:
    struct Entry {
      std::string_view key;
      std::optional<std::string_view> value;
    };
    // Loads block i (or empties the iterator if i is past the last block),
    // then skips forward past any block with no entries.
    Status LoadBlock(size_t i);

    const SstReader* r_;
    size_t block_index_ = 0;
    BlockCache::Block block_;
    std::vector<Entry> entries_;
    size_t pos_ = 0;
  };

  std::unique_ptr<Iterator> NewIterator() const { return std::make_unique<Iterator>(this); }

 private:
  struct IndexEntry {
    std::string last_key;
    uint64_t offset;
    uint32_t size;  // block bytes, not counting the trailing crc
  };

  SstReader(int fd, IoBackend* io, const SstReaderOptions& o) : fd_(fd), io_(io), opt_(o) {}
  // From the cache, or read + checksum-verify (+ insert into the cache).
  Status ReadBlock(const IndexEntry& e, BlockCache::Block* block) const;
  // Checks the crc trailing a raw block read and strips it.
  static Status VerifyBlock(const IndexEntry& e, std::string* raw);
  // Index of the only block that can hold key, or index_.size() if none.
  size_t FindBlock(std::string_view key) const;

  int fd_;
  IoBackend* io_;
  SstReaderOptions opt_;
  std::vector<IndexEntry> index_;
  std::string filter_;  // bloom filter bits (empty = no filter)
  mutable std::atomic<uint64_t> filter_skips_{0};
  uint64_t entries_ = 0;
  uint64_t file_size_ = 0;
};

}  // namespace shardline
