#include "shardline/sstable.h"

#include <fcntl.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <atomic>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <map>
#include <random>

#include "test_util.h"

namespace shardline {
namespace {

// Wraps a backend and counts read calls, to check that a point lookup reads
// exactly one data block.
class CountingBackend final : public IoBackend {
 public:
  explicit CountingBackend(std::unique_ptr<IoBackend> inner) : inner_(std::move(inner)) {}
  std::string_view name() const override { return inner_->name(); }
  Status write_batch(std::span<const WriteOp> ops) override { return inner_->write_batch(ops); }
  Status read_at(int fd, void* buf, size_t len, uint64_t off, size_t* n) override {
    ++reads;
    return inner_->read_at(fd, buf, len, off, n);
  }
  Status sync(int fd) override { return inner_->sync(fd); }
  Status read_batch(std::span<const ReadOp> ops) override {
    reads += static_cast<int>(ops.size());
    return inner_->read_batch(ops);
  }
  void forget(int fd) override { inner_->forget(fd); }
  std::atomic<int> reads{0};

 private:
  std::unique_ptr<IoBackend> inner_;
};

std::string Key(int i) {
  char buf[32];
  std::snprintf(buf, sizeof(buf), "key%08d", i);
  return buf;
}

class SstTest : public ::testing::TestWithParam<std::string> {
 protected:
  void SetUp() override {
    auto inner = make_backend(GetParam());
    ASSERT_NE(inner, nullptr);
    io_ = std::make_unique<CountingBackend>(std::move(inner));
  }

  // Writes the given entries (nullopt = tombstone) to a new table.
  Status Write(const std::string& path, const std::map<std::string, std::optional<std::string>>& kv,
               size_t block_size = 4096) {
    std::unique_ptr<SstWriter> w;
    SstOptions opts;
    opts.block_size = block_size;
    Status s = SstWriter::Create(path, io_.get(), opts, &w);
    if (!s.ok()) return s;
    for (const auto& [k, v] : kv) {
      s = w->Add(k, v ? std::optional<std::string_view>(*v) : std::nullopt);
      if (!s.ok()) return s;
    }
    return w->Finish();
  }

  std::unique_ptr<SstReader> Open(const std::string& path, Status* status = nullptr) {
    std::unique_ptr<SstReader> r;
    Status s = SstReader::Open(path, io_.get(), &r);
    if (status != nullptr) *status = s;
    else EXPECT_TRUE(s.ok()) << s.ToString();
    return r;
  }

  // Flips one byte of the file at offset.
  static void Corrupt(const std::string& path, uint64_t offset) {
    const int fd = ::open(path.c_str(), O_RDWR);
    ASSERT_GE(fd, 0);
    char c = 0;
    ASSERT_EQ(::pread(fd, &c, 1, static_cast<off_t>(offset)), 1);
    c ^= 0x5A;
    ASSERT_EQ(::pwrite(fd, &c, 1, static_cast<off_t>(offset)), 1);
    ::close(fd);
  }

  test::TempDir dir_;
  std::unique_ptr<CountingBackend> io_;
};

TEST_P(SstTest, RoundTripWithTombstonesAndMissingKeys) {
  std::map<std::string, std::optional<std::string>> kv;
  std::mt19937 rng(7);
  for (int i = 0; i < 10000; i += 2) {  // even keys only, so odd keys are "between"
    if (i % 10 == 0) {
      kv[Key(i)] = std::nullopt;  // tombstone
    } else {
      kv[Key(i)] = std::string(rng() % 300, static_cast<char>('a' + i % 26));
    }
  }
  const std::string path = dir_.file("t.sst");
  ASSERT_TRUE(Write(path, kv).ok());

  auto r = Open(path);
  ASSERT_NE(r, nullptr);
  EXPECT_EQ(r->entries(), kv.size());
  EXPECT_GT(r->blocks(), 10u);  // the data really spans many blocks

  SstLookup got;
  for (const auto& [k, v] : kv) {
    ASSERT_TRUE(r->Get(k, &got).ok());
    if (v) {
      ASSERT_EQ(got.state, SstLookup::State::kFound) << k;
      EXPECT_EQ(got.value, *v);
    } else {
      EXPECT_EQ(got.state, SstLookup::State::kDeleted) << k;
    }
  }
  for (const std::string& absent : {std::string("a"), Key(1), Key(4321), Key(99999), std::string("zzz")}) {
    ASSERT_TRUE(r->Get(absent, &got).ok());
    EXPECT_EQ(got.state, SstLookup::State::kAbsent) << absent;
  }
}

TEST_P(SstTest, PointLookupReadsOneBlock) {
  std::map<std::string, std::optional<std::string>> kv;
  for (int i = 0; i < 5000; ++i) kv[Key(i)] = std::string(100, 'v');
  const std::string path = dir_.file("t.sst");
  ASSERT_TRUE(Write(path, kv).ok());
  auto r = Open(path);
  ASSERT_NE(r, nullptr);

  SstLookup got;
  const int before = io_->reads.load();
  ASSERT_TRUE(r->Get(Key(2500), &got).ok());
  EXPECT_EQ(got.state, SstLookup::State::kFound);
  EXPECT_EQ(io_->reads.load() - before, 1);  // index is in memory: one block read

  const int before_absent = io_->reads.load();
  ASSERT_TRUE(r->Get("zzz", &got).ok());  // beyond the last key: no read at all
  EXPECT_EQ(got.state, SstLookup::State::kAbsent);
  EXPECT_EQ(io_->reads.load() - before_absent, 0);
}

TEST_P(SstTest, ForEachVisitsEverythingInOrder) {
  std::map<std::string, std::optional<std::string>> kv;
  for (int i = 0; i < 3000; ++i) kv[Key(i)] = (i % 7 == 0) ? std::nullopt : std::optional(Key(i));
  const std::string path = dir_.file("t.sst");
  ASSERT_TRUE(Write(path, kv, /*block_size=*/512).ok());
  auto r = Open(path);
  ASSERT_NE(r, nullptr);

  auto it = kv.begin();
  size_t n = 0;
  ASSERT_TRUE(r->ForEach([&](std::string_view k, std::optional<std::string_view> v) {
                 ASSERT_NE(it, kv.end());
                 EXPECT_EQ(k, it->first);
                 EXPECT_EQ(v.has_value(), it->second.has_value());
                 if (v && it->second) EXPECT_EQ(*v, *it->second);
                 ++it;
                 ++n;
               }).ok());
  EXPECT_EQ(n, kv.size());
}

TEST_P(SstTest, ValueLargerThanABlock) {
  const std::string big(64 * 1024, 'B');
  const std::string path = dir_.file("t.sst");
  ASSERT_TRUE(Write(path, {{"a", "small"}, {"b", big}, {"c", "after"}}, 1024).ok());
  auto r = Open(path);
  ASSERT_NE(r, nullptr);
  SstLookup got;
  ASSERT_TRUE(r->Get("b", &got).ok());
  ASSERT_EQ(got.state, SstLookup::State::kFound);
  EXPECT_EQ(got.value, big);
  ASSERT_TRUE(r->Get("c", &got).ok());
  EXPECT_EQ(got.value, "after");
}

TEST_P(SstTest, EmptyTable) {
  const std::string path = dir_.file("t.sst");
  ASSERT_TRUE(Write(path, {}).ok());
  auto r = Open(path);
  ASSERT_NE(r, nullptr);
  EXPECT_EQ(r->entries(), 0u);
  EXPECT_EQ(r->blocks(), 0u);
  SstLookup got;
  ASSERT_TRUE(r->Get("anything", &got).ok());
  EXPECT_EQ(got.state, SstLookup::State::kAbsent);
}

TEST_P(SstTest, WriterRejectsBadInput) {
  std::unique_ptr<SstWriter> w;
  ASSERT_TRUE(SstWriter::Create(dir_.file("t.sst"), io_.get(), SstOptions{}, &w).ok());
  ASSERT_TRUE(w->Add("b", "1").ok());
  EXPECT_FALSE(w->Add("a", "2").ok());  // out of order
  EXPECT_FALSE(w->Add("b", "3").ok());  // duplicate
  EXPECT_FALSE(w->Add("", "4").ok());   // empty key
  ASSERT_TRUE(w->Finish().ok());
  EXPECT_FALSE(w->Add("c", "5").ok());  // after Finish
  EXPECT_FALSE(w->Finish().ok());       // twice
}

TEST_P(SstTest, CorruptDataBlockIsReportedNotReturned) {
  std::map<std::string, std::optional<std::string>> kv;
  for (int i = 0; i < 2000; ++i) kv[Key(i)] = std::string(50, 'x');
  const std::string path = dir_.file("t.sst");
  ASSERT_TRUE(Write(path, kv).ok());
  Corrupt(path, 100);  // inside the first data block

  auto r = Open(path);  // footer and index are intact, so Open succeeds
  ASSERT_NE(r, nullptr);
  SstLookup got;
  EXPECT_TRUE(r->Get(Key(0), &got).IsCorruption());
  ASSERT_TRUE(r->Get(Key(1999), &got).ok());  // other blocks still readable
  EXPECT_EQ(got.state, SstLookup::State::kFound);
  EXPECT_TRUE(r->ForEach([](std::string_view, std::optional<std::string_view>) {}).IsCorruption());
}

TEST_P(SstTest, CorruptIndexOrFooterFailsOpen) {
  std::map<std::string, std::optional<std::string>> kv;
  for (int i = 0; i < 2000; ++i) kv[Key(i)] = std::string(50, 'x');
  const std::string clean = dir_.file("clean.sst");
  ASSERT_TRUE(Write(clean, kv).ok());
  const uint64_t size = std::filesystem::file_size(clean);

  for (const uint64_t offset : {size - 1, size - 20, size - 45}) {  // footer crc, footer, index
    const std::string path = dir_.file("bad" + std::to_string(offset) + ".sst");
    std::filesystem::copy_file(clean, path);
    Corrupt(path, offset);
    Status s;
    Open(path, &s);
    EXPECT_TRUE(s.IsCorruption()) << "offset " << offset << ": " << s.ToString();
  }
}

TEST_P(SstTest, TruncatedOrForeignFileFailsOpen) {
  const std::string path = dir_.file("t.sst");
  ASSERT_TRUE(Write(path, {{"a", "1"}, {"b", "2"}}).ok());
  std::filesystem::resize_file(path, std::filesystem::file_size(path) - 3);
  Status s;
  Open(path, &s);
  EXPECT_TRUE(s.IsCorruption()) << s.ToString();

  const std::string tiny = dir_.file("tiny.sst");
  { std::ofstream(tiny) << "hello"; }
  Open(tiny, &s);
  EXPECT_TRUE(s.IsCorruption()) << s.ToString();
}

TEST_P(SstTest, IteratorWalksEverythingInOrder) {
  std::map<std::string, std::optional<std::string>> kv;
  for (int i = 0; i < 3000; ++i) kv[Key(i)] = (i % 7 == 0) ? std::nullopt : std::optional(Key(i));
  const std::string path = dir_.file("t.sst");
  ASSERT_TRUE(Write(path, kv, /*block_size=*/512).ok());
  auto r = Open(path);
  ASSERT_NE(r, nullptr);

  auto it = r->NewIterator();
  ASSERT_TRUE(it->SeekToFirst().ok());
  auto want = kv.begin();
  while (it->Valid()) {
    ASSERT_NE(want, kv.end());
    ASSERT_EQ(it->key(), want->first);
    ASSERT_EQ(it->value().has_value(), want->second.has_value());
    if (want->second) ASSERT_EQ(*it->value(), *want->second);
    ASSERT_TRUE(it->Next().ok());
    ++want;
  }
  EXPECT_EQ(want, kv.end());
}

TEST_P(SstTest, IteratorSeek) {
  std::map<std::string, std::optional<std::string>> kv;
  for (int i = 0; i < 2000; i += 2) kv[Key(i)] = Key(i);  // even keys only
  const std::string path = dir_.file("t.sst");
  ASSERT_TRUE(Write(path, kv, /*block_size=*/256).ok());
  auto r = Open(path);
  ASSERT_NE(r, nullptr);
  auto it = r->NewIterator();

  ASSERT_TRUE(it->Seek(Key(500)).ok());  // present
  ASSERT_TRUE(it->Valid());
  EXPECT_EQ(it->key(), Key(500));
  ASSERT_TRUE(it->Seek(Key(501)).ok());  // absent: lands on the next key
  ASSERT_TRUE(it->Valid());
  EXPECT_EQ(it->key(), Key(502));
  ASSERT_TRUE(it->Seek("").ok());  // before everything
  ASSERT_TRUE(it->Valid());
  EXPECT_EQ(it->key(), Key(0));
  ASSERT_TRUE(it->Seek(Key(1999)).ok());  // past the last key
  EXPECT_FALSE(it->Valid());

  // Every odd target lands on target+1, whichever block boundary it is near.
  for (int i = 1; i < 1998; i += 2) {
    ASSERT_TRUE(it->Seek(Key(i)).ok());
    ASSERT_TRUE(it->Valid()) << i;
    ASSERT_EQ(it->key(), Key(i + 1));
  }
}

TEST_P(SstTest, IteratorOnEmptyTable) {
  const std::string path = dir_.file("t.sst");
  ASSERT_TRUE(Write(path, {}).ok());
  auto r = Open(path);
  ASSERT_NE(r, nullptr);
  auto it = r->NewIterator();
  ASSERT_TRUE(it->SeekToFirst().ok());
  EXPECT_FALSE(it->Valid());
  ASSERT_TRUE(it->Seek("a").ok());
  EXPECT_FALSE(it->Valid());
}

TEST_P(SstTest, IteratorReportsCorruptBlock) {
  std::map<std::string, std::optional<std::string>> kv;
  for (int i = 0; i < 500; ++i) kv[Key(i)] = Key(i);
  const std::string path = dir_.file("t.sst");
  ASSERT_TRUE(Write(path, kv, 512).ok());
  Corrupt(path, 700);  // inside the second data block
  auto r = Open(path);
  ASSERT_NE(r, nullptr);
  auto it = r->NewIterator();
  Status s = it->SeekToFirst();
  while (s.ok() && it->Valid()) s = it->Next();
  EXPECT_EQ(s.code(), Status::Code::kCorruption);
}

INSTANTIATE_TEST_SUITE_P(Backends, SstTest, ::testing::ValuesIn(test::AvailableBackends()),
                         [](const auto& info) { return info.param; });

}  // namespace
}  // namespace shardline
