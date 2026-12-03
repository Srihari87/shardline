#include "shardline/db.h"

#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>
#include <map>
#include <random>
#include <thread>
#include <vector>

#include "test_util.h"

namespace shardline {
namespace {

class DBTest : public ::testing::TestWithParam<std::string> {
 protected:
  std::unique_ptr<DB> OpenDB(size_t memtable_bytes = 4u << 20) {
    Options opts;
    opts.dir = dir_.path();
    opts.backend = GetParam();
    opts.memtable_bytes = memtable_bytes;
    // Logic tests: data reaches the OS on every write, which is all a clean
    // reopen needs. Durability under crashes is tested with fsync on by the
    // crash tests and the group commit test.
    opts.sync = false;
    std::unique_ptr<DB> db;
    const Status s = DB::Open(opts, &db);
    EXPECT_TRUE(s.ok()) << s.ToString();
    return db;
  }

  static size_t Live(DB* db) {
    size_t n = 0;
    EXPECT_TRUE(db->CountLiveKeys(&n).ok());
    return n;
  }

  static std::string Get(DB* db, std::string_view key) {
    std::string v;
    const Status s = db->Get(key, &v);
    if (s.IsNotFound()) return "<missing>";
    EXPECT_TRUE(s.ok()) << s.ToString();
    return v;
  }

  size_t FilesWithSuffix(const std::string& suffix) const {
    size_t n = 0;
    for (const auto& e : std::filesystem::directory_iterator(dir_.path())) {
      const std::string name = e.path().filename().string();
      if (name.size() >= suffix.size() &&
          name.compare(name.size() - suffix.size(), suffix.size(), suffix) == 0) {
        ++n;
      }
    }
    return n;
  }

  test::TempDir dir_;
};

// ── basics (memtable only) ──────────────────────────────────────────────────

TEST_P(DBTest, PutGetOverwriteDelete) {
  auto db = OpenDB();
  EXPECT_EQ(Get(db.get(), "k"), "<missing>");
  ASSERT_TRUE(db->Put("k", "v1").ok());
  EXPECT_EQ(Get(db.get(), "k"), "v1");
  ASSERT_TRUE(db->Put("k", "v2").ok());
  EXPECT_EQ(Get(db.get(), "k"), "v2");
  ASSERT_TRUE(db->Delete("k").ok());
  EXPECT_EQ(Get(db.get(), "k"), "<missing>");
  EXPECT_EQ(Live(db.get()), 0u);
}

TEST_P(DBTest, EmptyKeyIsRejected) {
  auto db = OpenDB();
  EXPECT_FALSE(db->Put("", "v").ok());
}

TEST_P(DBTest, ValuesWithBinaryBytes) {
  auto db = OpenDB();
  const std::string value("a\0b\xff", 4);
  ASSERT_TRUE(db->Put("bin", value).ok());
  EXPECT_EQ(Get(db.get(), "bin"), value);
  ASSERT_TRUE(db->Flush().ok());
  EXPECT_EQ(Get(db.get(), "bin"), value);  // and from an SSTable
}

TEST_P(DBTest, DataSurvivesReopen) {
  {
    auto db = OpenDB();
    for (int i = 0; i < 1000; ++i) {
      ASSERT_TRUE(db->Put("key" + std::to_string(i), "val" + std::to_string(i)).ok());
    }
    ASSERT_TRUE(db->Delete("key7").ok());
    ASSERT_TRUE(db->Put("key8", "changed").ok());
  }
  auto db = OpenDB();
  EXPECT_EQ(Live(db.get()), 999u);
  EXPECT_EQ(Get(db.get(), "key7"), "<missing>");
  EXPECT_EQ(Get(db.get(), "key8"), "changed");
  EXPECT_EQ(Get(db.get(), "key999"), "val999");
}

// ── flush to SSTables ───────────────────────────────────────────────────────

TEST_P(DBTest, DataLargerThanTheMemtable) {
  constexpr int kKeys = 5000;
  const std::string value(100, 'v');
  {
    auto db = OpenDB(/*memtable_bytes=*/16 * 1024);
    for (int i = 0; i < kKeys; ++i) ASSERT_TRUE(db->Put("key" + std::to_string(i), value).ok());
    EXPECT_GT(db->stats().flushes, 10u);              // many flushes happened
    ASSERT_TRUE(db->WaitForBackgroundWork().ok());
    EXPECT_LT(db->sstable_count(), 10u);              // and compaction merged them
    EXPECT_LT(db->memtable_entries(), 200u);          // memory stays bounded
    EXPECT_LT(db->wal_bytes(), 32u * 1024);           // and so does the log
    for (int i = 0; i < kKeys; ++i) ASSERT_EQ(Get(db.get(), "key" + std::to_string(i)), value) << i;
    EXPECT_EQ(Live(db.get()), static_cast<size_t>(kKeys));
  }
  auto db = OpenDB(16 * 1024);  // reopen: read from SSTables + the last WAL
  for (int i = 0; i < kKeys; ++i) ASSERT_EQ(Get(db.get(), "key" + std::to_string(i)), value) << i;
  EXPECT_EQ(Live(db.get()), static_cast<size_t>(kKeys));
  EXPECT_EQ(FilesWithSuffix(".log"), 1u);  // old logs were deleted
}

TEST_P(DBTest, NewestValueWinsAcrossTables) {
  auto db = OpenDB();
  ASSERT_TRUE(db->Put("k", "v1").ok());
  ASSERT_TRUE(db->Flush().ok());
  ASSERT_TRUE(db->Put("k", "v2").ok());
  EXPECT_EQ(Get(db.get(), "k"), "v2");  // memtable shadows the older table
  ASSERT_TRUE(db->Flush().ok());
  EXPECT_EQ(db->sstable_count(), 2u);
  EXPECT_EQ(Get(db.get(), "k"), "v2");  // newer table shadows the older one
  db.reset();
  db = OpenDB();
  EXPECT_EQ(Get(db.get(), "k"), "v2");
}

TEST_P(DBTest, DeleteHidesValueInOlderTable) {
  auto db = OpenDB();
  ASSERT_TRUE(db->Put("k", "v1").ok());
  ASSERT_TRUE(db->Put("other", "x").ok());
  ASSERT_TRUE(db->Flush().ok());
  ASSERT_TRUE(db->Delete("k").ok());
  EXPECT_EQ(Get(db.get(), "k"), "<missing>");  // tombstone in the memtable
  ASSERT_TRUE(db->Flush().ok());
  EXPECT_EQ(Get(db.get(), "k"), "<missing>");  // tombstone in the newer table
  EXPECT_EQ(Live(db.get()), 1u);
  db.reset();
  db = OpenDB();
  EXPECT_EQ(Get(db.get(), "k"), "<missing>");
  EXPECT_EQ(Get(db.get(), "other"), "x");
}

TEST_P(DBTest, FlushOfEmptyMemtableIsANoOp) {
  auto db = OpenDB();
  ASSERT_TRUE(db->Flush().ok());
  EXPECT_EQ(db->sstable_count(), 0u);
}

TEST_P(DBTest, LeftoverTmpFileFromAnUnfinishedFlushIsRemoved) {
  {
    auto db = OpenDB();
    ASSERT_TRUE(db->Put("k", "v").ok());
  }
  // a crash in the middle of writing an SSTable leaves a .tmp file behind
  { std::ofstream(dir_.file("000099.sst.tmp")) << "half-written table"; }
  auto db = OpenDB();
  EXPECT_FALSE(std::filesystem::exists(dir_.file("000099.sst.tmp")));
  EXPECT_EQ(Get(db.get(), "k"), "v");  // the data is still in the WAL
}

// A crash after a flush created the new log but before it deleted the old one
// leaves an old WAL whose data is already in an SSTable. It must be replayed
// before newer logs, and must never bring back an old value after it is gone.
TEST_P(DBTest, LeftoverOldWalNeverResurrectsOldValues) {
  {
    auto db = OpenDB();
    ASSERT_TRUE(db->Put("a", "old").ok());
    ASSERT_TRUE(db->Flush().ok());  // files: 000002.sst, wal-000003.log
    ASSERT_TRUE(db->Put("a", "new").ok());
  }
  // Recreate the log the flush deleted, as if the crash happened before deleting it.
  {
    auto io = make_backend(GetParam());
    std::unique_ptr<Wal> wal;
    ASSERT_TRUE(Wal::Open(dir_.file("wal-000001.log"), io.get(), &wal).ok());
    ASSERT_TRUE(wal->Replay([](const WalRecord&) {}).ok());
    ASSERT_TRUE(wal->Append({{RecordType::kPut, "a", "old"}}, true).ok());
  }
  auto db = OpenDB();
  EXPECT_EQ(Get(db.get(), "a"), "new");  // old log replayed first, newer log wins
  ASSERT_TRUE(db->Flush().ok());
  EXPECT_FALSE(std::filesystem::exists(dir_.file("wal-000001.log")));  // retired
  db.reset();
  db = OpenDB();
  EXPECT_EQ(Get(db.get(), "a"), "new");
  EXPECT_EQ(FilesWithSuffix(".log"), 1u);
}

// ── atomic write batches ────────────────────────────────────────────────────

TEST_P(DBTest, WriteBatchAppliesEverythingAndSurvivesReopen) {
  {
    auto db = OpenDB();
    ASSERT_TRUE(db->Put("gone", "x").ok());
    WriteBatch b;
    b.Put("a", "1");
    b.Put("b", "2");
    b.Delete("gone");
    b.Put("a", "1b");  // later op on the same key wins
    ASSERT_TRUE(db->Write(b).ok());
    EXPECT_EQ(Get(db.get(), "a"), "1b");
    EXPECT_EQ(Get(db.get(), "gone"), "<missing>");
  }
  auto db = OpenDB();
  EXPECT_EQ(Get(db.get(), "a"), "1b");
  EXPECT_EQ(Get(db.get(), "b"), "2");
  EXPECT_EQ(Get(db.get(), "gone"), "<missing>");
  ASSERT_TRUE(db->Flush().ok());  // and through an SSTable
  EXPECT_EQ(Get(db.get(), "a"), "1b");
}

TEST_P(DBTest, WriteBatchWithAnEmptyKeyWritesNothing) {
  auto db = OpenDB();
  WriteBatch b;
  b.Put("ok", "1");
  b.Put("", "bad");
  EXPECT_FALSE(db->Write(b).ok());
  EXPECT_EQ(Get(db.get(), "ok"), "<missing>");
}

// A crash that tears the batch record must lose the whole batch, never part.
TEST_P(DBTest, TornBatchIsAllOrNothing) {
  {
    auto db = OpenDB();
    ASSERT_TRUE(db->Put("before", "x").ok());
    WriteBatch b;
    for (int i = 0; i < 50; ++i) b.Put("batch" + std::to_string(i), std::string(100, 'v'));
    ASSERT_TRUE(db->Write(b).ok());
  }
  std::string wal;
  for (const auto& e : std::filesystem::directory_iterator(dir_.path())) {
    if (e.path().extension() == ".log") wal = e.path().string();
  }
  ASSERT_FALSE(wal.empty());
  const auto size = std::filesystem::file_size(wal);
  std::filesystem::resize_file(wal, size - 1000);  // cut into the middle of the batch
  auto db = OpenDB();
  EXPECT_EQ(Get(db.get(), "before"), "x");
  EXPECT_EQ(Live(db.get()), 1u);  // none of the 50
}

// ── range scans ─────────────────────────────────────────────────────────────

using KV = std::vector<std::pair<std::string, std::string>>;

KV ScanAll(DB* db, std::string_view start = "", std::string_view end = "", size_t limit = SIZE_MAX) {
  KV out;
  EXPECT_TRUE(db->Scan(start, end, [&](std::string_view k, std::string_view v) {
                  out.emplace_back(k, v);
                  return out.size() < limit;
                }).ok());
  return out;
}

TEST_P(DBTest, ScanMergesMemtableAndTables) {
  auto db = OpenDB();
  ASSERT_TRUE(db->Put("a", "1").ok());
  ASSERT_TRUE(db->Put("c", "old").ok());
  ASSERT_TRUE(db->Put("e", "gone-later").ok());
  ASSERT_TRUE(db->Flush().ok());            // table 1: a c e
  ASSERT_TRUE(db->Put("b", "2").ok());
  ASSERT_TRUE(db->Put("c", "new").ok());
  ASSERT_TRUE(db->Flush().ok());            // table 2: b c(new)
  ASSERT_TRUE(db->Delete("e").ok());        // memtable: e(tombstone) f
  ASSERT_TRUE(db->Put("f", "3").ok());

  const KV want = {{"a", "1"}, {"b", "2"}, {"c", "new"}, {"f", "3"}};
  EXPECT_EQ(ScanAll(db.get()), want);
  db.reset();
  db = OpenDB();
  EXPECT_EQ(ScanAll(db.get()), want);  // same answer after recovery
}

TEST_P(DBTest, ScanBoundsAndEarlyStop) {
  auto db = OpenDB(/*memtable_bytes=*/4 * 1024);  // spreads keys over many tables
  for (int i = 0; i < 1000; ++i) {
    char k[16];
    std::snprintf(k, sizeof(k), "k%04d", i);
    ASSERT_TRUE(db->Put(k, std::to_string(i)).ok());
  }
  ASSERT_GT(db->stats().flushes, 5u);

  KV got = ScanAll(db.get(), "k0100", "k0110");  // end is exclusive
  ASSERT_EQ(got.size(), 10u);
  EXPECT_EQ(got.front().first, "k0100");
  EXPECT_EQ(got.back().first, "k0109");

  got = ScanAll(db.get(), "k0995");  // no end: to the last key
  ASSERT_EQ(got.size(), 5u);
  EXPECT_EQ(got.back().first, "k0999");

  got = ScanAll(db.get(), "", "", /*limit=*/3);  // fn returned false
  ASSERT_EQ(got.size(), 3u);
  EXPECT_EQ(got[2].first, "k0002");

  EXPECT_TRUE(ScanAll(db.get(), "z").empty());
  EXPECT_TRUE(ScanAll(db.get(), "k0500", "k0500").empty());
}

// Random puts, deletes and flushes, checked against std::map after every
// phase, including after reopening.
TEST_P(DBTest, ScanMatchesAModelUnderRandomOperations) {
  std::mt19937 rng(42);
  std::map<std::string, std::string> model;
  auto db = OpenDB(/*memtable_bytes=*/2 * 1024);
  uint64_t flushes = 0;
  auto check = [&] {
    KV want(model.begin(), model.end());
    ASSERT_EQ(ScanAll(db.get()), want);
    // and a random sub-range
    std::string lo = "k" + std::to_string(rng() % 300), hi = "k" + std::to_string(rng() % 300);
    if (hi < lo) std::swap(lo, hi);
    KV sub(model.lower_bound(lo), model.lower_bound(hi));
    ASSERT_EQ(ScanAll(db.get(), lo, hi), sub) << lo << ".." << hi;
  };
  for (int round = 0; round < 5; ++round) {
    for (int op = 0; op < 600; ++op) {
      const std::string k = "k" + std::to_string(rng() % 300);
      if (rng() % 4 == 0) {
        ASSERT_TRUE(db->Delete(k).ok());
        model.erase(k);
      } else {
        const std::string v = "v" + std::to_string(rng());
        ASSERT_TRUE(db->Put(k, v).ok());
        model[k] = v;
      }
      if (rng() % 97 == 0) ASSERT_TRUE(db->Flush().ok());
    }
    check();
    flushes += db->stats().flushes;
    db.reset();
    db = OpenDB(2 * 1024);
    check();
  }
  EXPECT_GT(flushes, 10u);
}

// ── concurrency ─────────────────────────────────────────────────────────────

void ConcurrentWrites(DB* db, int threads, int per_thread) {
  std::vector<std::thread> ts;
  for (int t = 0; t < threads; ++t) {
    ts.emplace_back([=] {
      for (int i = 0; i < per_thread; ++i) {
        const std::string k = "t" + std::to_string(t) + "-" + std::to_string(i);
        ASSERT_TRUE(db->Put(k, k).ok());
      }
    });
  }
  for (auto& th : ts) th.join();
}

TEST_P(DBTest, ConcurrentWritersAllLand) {
  auto db = OpenDB();
  ConcurrentWrites(db.get(), 4, 250);
  EXPECT_EQ(Live(db.get()), 1000u);
}

TEST_P(DBTest, ConcurrentWritersWithFlushes) {
  auto db = OpenDB(/*memtable_bytes=*/8 * 1024);
  ConcurrentWrites(db.get(), 4, 500);
  EXPECT_GT(db->stats().flushes, 5u);
  EXPECT_EQ(Live(db.get()), 2000u);
  EXPECT_EQ(Get(db.get(), "t3-499"), "t3-499");
}

TEST(DBOpen, UnknownBackendIsNotSupported) {
  test::TempDir dir;
  Options opts;
  opts.dir = dir.path();
  opts.backend = "carrier-pigeon";
  std::unique_ptr<DB> db;
  const Status s = DB::Open(opts, &db);
  EXPECT_EQ(s.code(), Status::Code::kNotSupported);
}

INSTANTIATE_TEST_SUITE_P(Backends, DBTest, ::testing::ValuesIn(test::CoreBackends()),
                         [](const auto& info) { return info.param; });

}  // namespace
}  // namespace shardline
