#include "shardline/io_backend.h"

#include <fcntl.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <string>
#include <vector>

#include "test_util.h"

namespace shardline {
namespace {

class IoBackendTest : public ::testing::TestWithParam<std::string> {
 protected:
  void SetUp() override {
    io_ = make_backend(GetParam());
    ASSERT_NE(io_, nullptr);
  }
  int OpenFile(const std::string& name) {
    const int fd = ::open(dir_.file(name).c_str(), O_RDWR | O_CREAT | O_TRUNC, 0644);
    EXPECT_GE(fd, 0);
    return fd;
  }
  void Close(int fd) {
    io_->forget(fd);
    ::close(fd);
  }
  std::string ReadAll(int fd, size_t n) {
    std::string out(n, '\0');
    size_t got = 0;
    EXPECT_TRUE(io_->read_at(fd, out.data(), n, 0, &got).ok());
    out.resize(got);
    return out;
  }

  test::TempDir dir_;
  std::unique_ptr<IoBackend> io_;
};

TEST_P(IoBackendTest, ReadBatchReadsEverythingIncludingShortReadsAtEof) {
  const int fd = OpenFile("f");
  std::string data;
  for (int i = 0; i < 300; ++i) data += "block" + std::to_string(i) + std::string(50, char('a' + i % 26));
  ASSERT_TRUE(io_->write_at(fd, data.data(), data.size(), 0).ok());

  // 200 reads (more than the queue depth), the last one running past EOF
  std::vector<std::string> bufs(200);
  std::vector<size_t> got(200);
  std::vector<ReadOp> ops;
  for (size_t i = 0; i < bufs.size(); ++i) {
    const uint64_t off = (i * 97) % data.size();
    bufs[i].resize(i + 1 == bufs.size() ? 1000 : 40);
    ops.push_back(ReadOp{fd, bufs[i].data(), bufs[i].size(), i + 1 == bufs.size() ? data.size() - 10 : off, &got[i]});
  }
  ASSERT_TRUE(io_->read_batch(ops).ok());
  for (size_t i = 0; i + 1 < bufs.size(); ++i) {
    const size_t want = std::min<size_t>(40, data.size() - ops[i].offset);
    ASSERT_EQ(got[i], want) << i;
    ASSERT_EQ(bufs[i].substr(0, want), data.substr(ops[i].offset, want)) << i;
  }
  EXPECT_EQ(got.back(), 10u);  // short read at end of file
  Close(fd);
}

TEST_P(IoBackendTest, ManyWritesInOneBatch) {
  const int fd = OpenFile("f");
  std::vector<std::string> parts;
  std::vector<WriteOp> ops;
  uint64_t off = 0;
  for (int i = 0; i < 500; ++i) parts.push_back(std::string(37, char('A' + i % 26)));
  for (const auto& p : parts) {
    ops.push_back(WriteOp{fd, p.data(), p.size(), off});
    off += p.size();
  }
  ASSERT_TRUE(io_->write_batch(ops).ok());
  ASSERT_TRUE(io_->sync(fd).ok());
  std::string want;
  for (const auto& p : parts) want += p;
  EXPECT_EQ(ReadAll(fd, want.size() + 10), want);
  Close(fd);
}

// With registered files, a closed descriptor's number is soon reused by the
// next open. forget() must drop the registration, or writes meant for the new
// file would go to the old one.
TEST_P(IoBackendTest, ReusedDescriptorNumberGoesToTheNewFile) {
  const int a = OpenFile("a");
  ASSERT_TRUE(io_->write_at(a, "AAAA", 4, 0).ok());
  Close(a);
  const int b = OpenFile("b");
  ASSERT_EQ(a, b) << "test assumes the OS reuses the lowest free descriptor";
  ASSERT_TRUE(io_->write_at(b, "BBBB", 4, 0).ok());
  EXPECT_EQ(ReadAll(b, 4), "BBBB");
  Close(b);
  const int fa = ::open(dir_.file("a").c_str(), O_RDONLY);
  char buf[8] = {};
  ASSERT_EQ(::pread(fa, buf, 8, 0), 4);
  EXPECT_EQ(std::string(buf, 4), "AAAA");  // file a untouched
  ::close(fa);
}

TEST_P(IoBackendTest, ErrorsAreReportedNotHidden) {
  char buf[4];
  size_t got = 0;
  EXPECT_FALSE(io_->read_at(-1, buf, 4, 0, &got).ok());
  EXPECT_FALSE(io_->write_at(-1, "x", 1, 0).ok());
  // the backend still works afterwards (no stale completions left behind)
  const int fd = OpenFile("f");
  ASSERT_TRUE(io_->write_at(fd, "ok", 2, 0).ok());
  EXPECT_EQ(ReadAll(fd, 2), "ok");
  Close(fd);
}

INSTANTIATE_TEST_SUITE_P(Backends, IoBackendTest, ::testing::ValuesIn(test::AvailableBackends()),
                         [](const auto& info) { return info.param; });

}  // namespace
}  // namespace shardline
