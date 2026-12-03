#include "shardline/wal.h"

#include <fcntl.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <filesystem>

#include "test_util.h"

namespace shardline {
namespace {

class WalTest : public ::testing::TestWithParam<std::string> {
 protected:
  void SetUp() override {
    io_ = make_backend(GetParam());
    ASSERT_NE(io_, nullptr);
  }

  std::vector<WalRecord> ReplayAll(const std::string& path, uint64_t* valid = nullptr) {
    std::unique_ptr<Wal> wal;
    EXPECT_TRUE(Wal::Open(path, io_.get(), &wal).ok());
    std::vector<WalRecord> out;
    EXPECT_TRUE(wal->Replay([&](const WalRecord& r) { out.push_back(r); }, valid).ok());
    return out;
  }

  test::TempDir dir_;
  std::unique_ptr<IoBackend> io_;
};

TEST_P(WalTest, AppendThenReplayRoundTrips) {
  const std::string path = dir_.file("wal.log");
  {
    std::unique_ptr<Wal> wal;
    ASSERT_TRUE(Wal::Open(path, io_.get(), &wal).ok());
    ASSERT_TRUE(wal->Replay([](const WalRecord&) {}).ok());
    ASSERT_TRUE(wal->Append({{RecordType::kPut, "a", "1"}, {RecordType::kPut, "b", "2"}}, true).ok());
    ASSERT_TRUE(wal->Append({{RecordType::kDelete, "a", ""}}, false).ok());
  }
  const auto recs = ReplayAll(path);
  ASSERT_EQ(recs.size(), 3u);
  EXPECT_EQ(recs[0].key, "a");
  EXPECT_EQ(recs[0].value, "1");
  EXPECT_EQ(recs[1].key, "b");
  EXPECT_EQ(recs[2].type, RecordType::kDelete);
}

TEST_P(WalTest, AppendBeforeReplayIsRejected) {
  std::unique_ptr<Wal> wal;
  ASSERT_TRUE(Wal::Open(dir_.file("wal.log"), io_.get(), &wal).ok());
  EXPECT_FALSE(wal->Append({{RecordType::kPut, "k", "v"}}, false).ok());
}

TEST_P(WalTest, TornTailIsDroppedAndTruncated) {
  const std::string path = dir_.file("wal.log");
  {
    std::unique_ptr<Wal> wal;
    ASSERT_TRUE(Wal::Open(path, io_.get(), &wal).ok());
    ASSERT_TRUE(wal->Replay([](const WalRecord&) {}).ok());
    ASSERT_TRUE(wal->Append({{RecordType::kPut, "good", "value"}}, true).ok());
  }
  const auto good_size = std::filesystem::file_size(path);

  // Simulate a crash in the middle of writing the next record: append only
  // the first 7 bytes of an encoded record.
  std::string partial;
  Wal::Encode({RecordType::kPut, "torn", "xxxxxxxx"}, &partial);
  partial.resize(7);
  {
    const int fd = ::open(path.c_str(), O_WRONLY | O_APPEND);
    ASSERT_GE(fd, 0);
    ASSERT_EQ(::write(fd, partial.data(), partial.size()), static_cast<ssize_t>(partial.size()));
    ::close(fd);
  }

  uint64_t valid = 0;
  const auto recs = ReplayAll(path, &valid);
  ASSERT_EQ(recs.size(), 1u);
  EXPECT_EQ(recs[0].key, "good");
  EXPECT_EQ(valid, good_size);
  EXPECT_EQ(std::filesystem::file_size(path), good_size);  // tail removed
}

TEST_P(WalTest, CorruptRecordStopsReplay) {
  const std::string path = dir_.file("wal.log");
  {
    std::unique_ptr<Wal> wal;
    ASSERT_TRUE(Wal::Open(path, io_.get(), &wal).ok());
    ASSERT_TRUE(wal->Replay([](const WalRecord&) {}).ok());
    ASSERT_TRUE(wal->Append({{RecordType::kPut, "one", "1"}}, true).ok());
    ASSERT_TRUE(wal->Append({{RecordType::kPut, "two", "2"}}, true).ok());
  }
  // Flip the last byte (inside record "two"'s value) so its checksum fails.
  {
    const int fd = ::open(path.c_str(), O_RDWR);
    ASSERT_GE(fd, 0);
    const off_t last = static_cast<off_t>(std::filesystem::file_size(path) - 1);
    char c = 0;
    ASSERT_EQ(::pread(fd, &c, 1, last), 1);
    c ^= 0x5A;
    ASSERT_EQ(::pwrite(fd, &c, 1, last), 1);
    ::close(fd);
  }
  const auto recs = ReplayAll(path);
  ASSERT_EQ(recs.size(), 1u);
  EXPECT_EQ(recs[0].key, "one");
}

TEST_P(WalTest, LargeRecordsSpanReadChunks) {
  const std::string path = dir_.file("wal.log");
  const std::string big(3u << 20, 'z');  // larger than the 1 MiB read chunk
  {
    std::unique_ptr<Wal> wal;
    ASSERT_TRUE(Wal::Open(path, io_.get(), &wal).ok());
    ASSERT_TRUE(wal->Replay([](const WalRecord&) {}).ok());
    ASSERT_TRUE(wal->Append({{RecordType::kPut, "big", big}, {RecordType::kPut, "small", "s"}}, true).ok());
  }
  const auto recs = ReplayAll(path);
  ASSERT_EQ(recs.size(), 2u);
  EXPECT_EQ(recs[0].value, big);
  EXPECT_EQ(recs[1].key, "small");
}

INSTANTIATE_TEST_SUITE_P(Backends, WalTest, ::testing::ValuesIn(test::AvailableBackends()),
                         [](const auto& info) { return info.param; });

}  // namespace
}  // namespace shardline
