#pragma once

// Bloom filter for one SSTable (internal to the engine).
//
// k hash functions are derived from one 32-bit hash by double hashing
// (h, h + delta, h + 2*delta, ...), as in LevelDB. With 10 bits per key the
// false-positive rate is about 1%: a lookup for a key that is not in the
// table reads no data block 99% of the time.
//
// Encoded as: bit array | k (u8). An empty or malformed filter means "maybe"
// for every key, so a damaged filter can cost reads but never lose data.

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace shardline::bloom {

inline uint32_t Hash(std::string_view key) {
  // FNV-1a, then a final avalanche so nearby keys spread across the array.
  uint32_t h = 2166136261u;
  for (unsigned char c : key) {
    h ^= c;
    h *= 16777619u;
  }
  h ^= h >> 15;
  h *= 0x2c1b3c6dU;
  h ^= h >> 12;
  h *= 0x297a2d39U;
  h ^= h >> 15;
  return h;
}

inline std::string Build(const std::vector<uint32_t>& hashes, int bits_per_key) {
  int k = static_cast<int>(bits_per_key * 0.69);  // ln 2 * bits/key is optimal
  if (k < 1) k = 1;
  if (k > 30) k = 30;
  size_t bits = hashes.size() * static_cast<size_t>(bits_per_key);
  if (bits < 64) bits = 64;  // tiny tables would otherwise have a high FP rate
  const size_t bytes = (bits + 7) / 8;
  bits = bytes * 8;
  std::string out(bytes, '\0');
  for (uint32_t h : hashes) {
    const uint32_t delta = (h >> 17) | (h << 15);
    for (int i = 0; i < k; ++i) {
      const size_t bit = h % bits;
      out[bit / 8] = static_cast<char>(out[bit / 8] | (1 << (bit % 8)));
      h += delta;
    }
  }
  out.push_back(static_cast<char>(k));
  return out;
}

inline bool MayContain(std::string_view filter, uint32_t h) {
  if (filter.size() < 2) return true;
  const int k = static_cast<unsigned char>(filter.back());
  if (k < 1 || k > 30) return true;  // unknown encoding: don't filter
  const size_t bits = (filter.size() - 1) * 8;
  const uint32_t delta = (h >> 17) | (h << 15);
  for (int i = 0; i < k; ++i) {
    const size_t bit = h % bits;
    if ((static_cast<unsigned char>(filter[bit / 8]) & (1 << (bit % 8))) == 0) return false;
    h += delta;
  }
  return true;
}

}  // namespace shardline::bloom
