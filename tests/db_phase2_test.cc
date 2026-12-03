// Group commit, MultiGet and the block cache.
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <random>
#include <thread>

#include "test_util.h"
#include "shardline/db.h"

namespace shardline {
namespace {

// Wraps a backend: counts calls, optionally slows down sync.
class InstrumentedBackend final : public IoBackend {
 public:
  explicit InstrumentedBackend(std::unique_ptr<IoBackend> inner) : inner_(std::move(inner)) {}
  std::string_view name() const override { return inner_->name(); }
  Status write_batch(std::span<const WriteOp> ops) override { return inner_->write_batch(ops); }
  Status read_at(int fd, void* buf, size_t len, uint64_t off, size_t* n) override {
    ++reads;
    return inner_->read_at(fd, buf, len, off, n);
  }
  Status read_batch(std::span<const ReadOp> ops) override {
    ++read_batches;
    return inner_->read_batch(ops);
  }
  Status sync(int fd) override {
    ++syncs;
    if (slow_sync_ms > 0) std::this_thread::sleep_for(std::chrono::milliseconds(slow_sync_ms));
    return inner_->sync(fd);
  }
  void forget(int fd) override { inner_->forget(fd); }

  std::atomic<int> reads{0}, read_batches{0}, syncs{0};
  int slow_sync_ms = 0;

 private:
  std::unique_ptr<IoBackend> inner_;
};

class DBPhase2Test : public ::testing::TestWithParam<std::string> {
 protected:
  std::unique_ptr<DB> Open(bool sync = false, size_t memtable = 4u << 20, size_t cache = 8u << 20) {
    io_ = std::make_shared<InstrumentedBackend>(make_backend(GetParam()));
    Options o;
    o.dir = dir_.path();
    o.io = io_;
    o.sync = sync;
    o.memtable_bytes = memtable;
    o.block_cache_bytes = cache;
    std::unique_ptr<DB> db;
    EXPECT_TRUE(DB::Open(o, &db).ok());
    return db;
  }
  static std::string K(int i) {
    char b[16];
    std::snprintf(b, sizeof(b), "k%06d", i);
    return b;
  }

  test::TempDir dir_;
  std::shared_ptr<InstrumentedBackend> io_;
};

TEST_P(DBPhase2Test, GroupCommitSharesOneFsyncAmongWaitingWriters) {
  constexpr int kThreads = 8, kPerThread = 40;
  {
    auto db = Open(/*sync=*/true);
    io_->slow_sync_ms = 3;  // writers pile up behind a slow fsync, as on a real disk
    std::vector<std::thread> ts;
    for (int t = 0; t < kThreads; ++t) {
      ts.emplace_back([&, t] {
        for (int i = 0; i < kPerThread; ++i) ASSERT_TRUE(db->Put(K(t * 1000 + i), "v").ok());
      });
    }
    for (auto& th : ts) th.join();
    const DBStats st = db->stats();
    EXPECT_EQ(st.writes, uint64_t{kThreads * kPerThread});
    EXPECT_EQ(st.wal_syncs, st.wal_appends);
    EXPECT_LT(st.wal_syncs, st.writes / 2) << "writers were not grouped";
  }
  auto db = Open();
  for (int t = 0; t < kThreads; ++t) {
    for (int i = 0; i < kPerThread; ++i) {
      std::string v;
      ASSERT_TRUE(db->Get(K(t * 1000 + i), &v).ok()) << t << "/" << i;
    }
  }
}

TEST_P(DBPhase2Test, ConcurrentBatchesStayAtomicUnderGroupCommit) {
  auto db = Open(/*sync=*/true);
  std::vector<std::thread> ts;
  for (int t = 0; t < 6; ++t) {
    ts.emplace_back([&, t] {
      for (int i = 0; i < 30; ++i) {
        WriteBatch b;
        for (int j = 0; j < 5; ++j) b.Put("t" + std::to_string(t) + "-" + std::to_string(i) + "-" + std::to_string(j), "v");
        ASSERT_TRUE(db->Write(b).ok());
      }
    });
  }
  for (auto& th : ts) th.join();
  size_t live = 0;
  ASSERT_TRUE(db->CountLiveKeys(&live).ok());
  EXPECT_EQ(live, 6u * 30 * 5);
}

TEST_P(DBPhase2Test, MultiGetMatchesGetAcrossTables) {
  auto db = Open(false, /*memtable=*/8 * 1024);
  std::mt19937 rng(3);
  for (int i = 0; i < 3000; ++i) {
    const int k = static_cast<int>(rng() % 1500);
    if (rng() % 5 == 0) ASSERT_TRUE(db->Delete(K(k)).ok());
    else ASSERT_TRUE(db->Put(K(k), "v" + std::to_string(i)).ok());
  }
  ASSERT_GT(db->stats().flushes, 5u);
  std::vector<std::string> owned;
  for (int k = 0; k < 1600; k += 3) owned.push_back(K(k));  // includes never-written keys
  owned.push_back(K(5));  // a duplicate key in the request
  std::vector<std::string_view> keys(owned.begin(), owned.end());
  std::vector<std::optional<std::string>> got;
  ASSERT_TRUE(db->MultiGet(keys, &got).ok());
  ASSERT_EQ(got.size(), keys.size());
  for (size_t i = 0; i < keys.size(); ++i) {
    std::string v;
    const Status s = db->Get(keys[i], &v);
    if (s.IsNotFound()) EXPECT_FALSE(got[i].has_value()) << keys[i];
    else ASSERT_TRUE(got[i].has_value() && *got[i] == v) << keys[i];
  }
}

TEST_P(DBPhase2Test, MultiGetReadsEachTableWithOneBatch) {
  auto db = Open(false, 4u << 20, /*cache=*/0);
  for (int t = 0; t < 4; ++t) {  // 4 tables, each holding every 4th key
    for (int i = t; i < 2000; i += 4) ASSERT_TRUE(db->Put(K(i), std::string(64, 'v')).ok());
    ASSERT_TRUE(db->Flush().ok());
  }
  std::vector<std::string> owned;
  for (int i = 0; i < 2000; i += 7) owned.push_back(K(i));
  std::vector<std::string_view> keys(owned.begin(), owned.end());
  const int before = io_->read_batches.load();
  std::vector<std::optional<std::string>> got;
  ASSERT_TRUE(db->MultiGet(keys, &got).ok());
  EXPECT_LE(io_->read_batches.load() - before, 4) << "one read_batch per table at most";
  for (const auto& v : got) EXPECT_TRUE(v.has_value());
}

TEST_P(DBPhase2Test, BlockCacheServesRepeatedReads) {
  auto db = Open();
  for (int i = 0; i < 500; ++i) ASSERT_TRUE(db->Put(K(i), "v").ok());
  ASSERT_TRUE(db->Flush().ok());
  std::string v;
  ASSERT_TRUE(db->Get(K(123), &v).ok());
  const int reads = io_->reads.load();
  for (int r = 0; r < 50; ++r) ASSERT_TRUE(db->Get(K(123), &v).ok());
  EXPECT_EQ(io_->reads.load(), reads) << "repeated reads of a hot block hit the disk";
  EXPECT_GE(db->stats().block_cache_hits, 50u);
}

INSTANTIATE_TEST_SUITE_P(Backends, DBPhase2Test, ::testing::ValuesIn(test::AvailableBackends()),
                         [](const auto& info) { return info.param; });

}  // namespace
}  // namespace shardline
