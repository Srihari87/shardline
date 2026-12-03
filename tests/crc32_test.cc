#include "shardline/crc32.h"

#include <gtest/gtest.h>

#include <string>

namespace shardline {

TEST(Crc32, StandardCheckValue) {
  const std::string s = "123456789";
  EXPECT_EQ(crc32(s.data(), s.size()), 0xCBF43926u);
}

TEST(Crc32, EmptyInputIsZero) { EXPECT_EQ(crc32("", 0), 0u); }

TEST(Crc32, IncrementalMatchesOneShot) {
  const std::string s = "the quick brown fox";
  const uint32_t whole = crc32(s.data(), s.size());
  const uint32_t part = crc32(s.data() + 5, s.size() - 5, crc32(s.data(), 5));
  EXPECT_EQ(whole, part);
}

}  // namespace shardline
