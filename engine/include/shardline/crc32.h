#pragma once

#include <cstddef>
#include <cstdint>

namespace shardline {

// Standard CRC-32 (IEEE 802.3, the zlib/PNG one). crc32("123456789") == 0xCBF43926.
uint32_t crc32(const void* data, size_t len, uint32_t seed = 0);

}  // namespace shardline
