#pragma once

#include <atomic>
#include <cstdint>
#include <list>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>

namespace shardline {

// LRU cache of checksum-verified SSTable data blocks, shared by every table
// of a DB. Keyed by (table id, block offset); bounded by total block bytes.
// A block handed out stays valid while the caller holds the shared_ptr, even
// if the cache evicts it meanwhile. Thread-safe.
class BlockCache {
 public:
  using Block = std::shared_ptr<const std::string>;

  explicit BlockCache(size_t capacity_bytes) : capacity_(capacity_bytes) {}

  Block Lookup(uint64_t table_id, uint64_t offset) {
    std::lock_guard<std::mutex> lock(mu_);
    auto it = map_.find(Key{table_id, offset});
    if (it == map_.end()) {
      misses_.fetch_add(1, std::memory_order_relaxed);
      return nullptr;
    }
    lru_.splice(lru_.begin(), lru_, it->second);  // most recently used
    hits_.fetch_add(1, std::memory_order_relaxed);
    return it->second->block;
  }

  void Insert(uint64_t table_id, uint64_t offset, Block block) {
    if (capacity_ == 0 || block->size() > capacity_) return;
    std::lock_guard<std::mutex> lock(mu_);
    const Key key{table_id, offset};
    if (auto it = map_.find(key); it != map_.end()) {
      used_ -= it->second->block->size();
      lru_.erase(it->second);
      map_.erase(it);
    }
    used_ += block->size();
    lru_.push_front(Entry{key, std::move(block)});
    map_[key] = lru_.begin();
    while (used_ > capacity_) {
      const Entry& victim = lru_.back();
      used_ -= victim.block->size();
      map_.erase(victim.key);
      lru_.pop_back();
    }
  }

  // Drops every block of a table (after it is deleted by a compaction).
  void EraseTable(uint64_t table_id) {
    std::lock_guard<std::mutex> lock(mu_);
    for (auto it = lru_.begin(); it != lru_.end();) {
      if (it->key.table == table_id) {
        used_ -= it->block->size();
        map_.erase(it->key);
        it = lru_.erase(it);
      } else {
        ++it;
      }
    }
  }

  uint64_t hits() const { return hits_.load(std::memory_order_relaxed); }
  uint64_t misses() const { return misses_.load(std::memory_order_relaxed); }
  size_t used_bytes() const {
    std::lock_guard<std::mutex> lock(mu_);
    return used_;
  }

 private:
  struct Key {
    uint64_t table;
    uint64_t offset;
    bool operator==(const Key&) const = default;
  };
  struct KeyHash {
    size_t operator()(const Key& k) const {
      return std::hash<uint64_t>()(k.table * 0x9E3779B97F4A7C15ULL ^ k.offset);
    }
  };
  struct Entry {
    Key key;
    Block block;
  };

  const size_t capacity_;
  mutable std::mutex mu_;
  std::list<Entry> lru_;  // front = most recently used
  std::unordered_map<Key, std::list<Entry>::iterator, KeyHash> map_;
  size_t used_ = 0;
  std::atomic<uint64_t> hits_{0}, misses_{0};
};

}  // namespace shardline
