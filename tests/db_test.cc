#include "uringkv/db.h"

#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>
#include <thread>
#include <vector>

#include "test_util.h"

namespace uringkv {
namespace {

class DBTest : public ::testing::TestWithParam<std::string> {
 protected:
  std::unique_ptr<DB> OpenDB(size_t memtable_bytes = 4u << 20) {
    Options opts;
    opts.dir = dir_.path();
    opts.backend = GetParam();
    opts.memtable_bytes = memtable_bytes;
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
    EXPECT_GT(db->sstable_count(), 10u);              // many flushes happened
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
  EXPECT_GT(db->sstable_count(), 5u);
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

INSTANTIATE_TEST_SUITE_P(Backends, DBTest, ::testing::ValuesIn(test::AvailableBackends()),
                         [](const auto& info) { return info.param; });

}  // namespace
}  // namespace uringkv
