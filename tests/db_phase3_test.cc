// Bloom filters, background flush, compaction, the MANIFEST, snapshot reads,
// and damaged files.
#include <gtest/gtest.h>

#include <atomic>
#include <filesystem>
#include <fstream>
#include <map>
#include <random>
#include <thread>

#include "test_util.h"
#include "shardline/db.h"

namespace shardline {
namespace {

namespace fs = std::filesystem;

class DBPhase3Test : public ::testing::TestWithParam<std::string> {
 protected:
  Status TryOpen(std::unique_ptr<DB>* db, size_t memtable = 4u << 20, size_t trigger = 4) {
    Options o;
    o.dir = dir_.path();
    o.backend = GetParam();
    o.sync = false;
    o.memtable_bytes = memtable;
    o.compaction_trigger = trigger;
    return DB::Open(o, db);
  }
  std::unique_ptr<DB> Open(size_t memtable = 4u << 20, size_t trigger = 4) {
    std::unique_ptr<DB> db;
    const Status s = TryOpen(&db, memtable, trigger);
    EXPECT_TRUE(s.ok()) << s.ToString();
    return db;
  }
  static std::string K(int i) {
    char b[16];
    std::snprintf(b, sizeof(b), "k%06d", i);
    return b;
  }
  static std::map<std::string, std::string> All(DB* db) {
    std::map<std::string, std::string> out;
    EXPECT_TRUE(db->Scan("", "", [&](std::string_view k, std::string_view v) {
                    out.emplace(k, v);
                    return true;
                  }).ok());
    return out;
  }
  std::vector<std::string> Files(const std::string& suffix) const {
    std::vector<std::string> out;
    for (const auto& e : fs::directory_iterator(dir_.path())) {
      const std::string n = e.path().filename().string();
      if (n.size() >= suffix.size() && n.compare(n.size() - suffix.size(), suffix.size(), suffix) == 0) {
        out.push_back(e.path().string());
      }
    }
    return out;
  }

  test::TempDir dir_;
};

// ── bloom filters ───────────────────────────────────────────────────────────

TEST_P(DBPhase3Test, BloomFiltersSkipTablesForMissingKeys) {
  auto db = Open(4u << 20, /*trigger=*/1000);  // keep 8 separate tables
  for (int t = 0; t < 8; ++t) {
    for (int i = 0; i < 500; ++i) ASSERT_TRUE(db->Put(K(t * 1000 + i), "v").ok());
    ASSERT_TRUE(db->Flush().ok());
  }
  ASSERT_EQ(db->sstable_count(), 8u);
  std::string v;
  for (int i = 0; i < 1000; ++i) EXPECT_TRUE(db->Get(K(500 + i * 7 % 400 + (i % 8) * 1000), &v).IsNotFound());
  // 1000 lookups x 8 tables; with ~1% false positives nearly all are skipped
  EXPECT_GT(db->stats().bloom_skips, 7500u);
  ASSERT_TRUE(db->Get(K(3005), &v).ok());  // present keys are never filtered out
}

// ── compaction ──────────────────────────────────────────────────────────────

TEST_P(DBPhase3Test, CompactionBoundsTablesAndKeepsEveryValue) {
  std::map<std::string, std::string> model;
  std::mt19937 rng(11);
  {
    auto db = Open(/*memtable=*/8 * 1024);
    for (int i = 0; i < 20000; ++i) {
      const std::string k = K(static_cast<int>(rng() % 3000));
      if (rng() % 6 == 0) {
        ASSERT_TRUE(db->Delete(k).ok());
        model.erase(k);
      } else {
        const std::string v = "v" + std::to_string(i);
        ASSERT_TRUE(db->Put(k, v).ok());
        model[k] = v;
      }
    }
    ASSERT_TRUE(db->WaitForBackgroundWork().ok());
    const DBStats st = db->stats();
    EXPECT_GT(st.flushes, 50u);
    EXPECT_GT(st.compactions, 10u);
    EXPECT_LT(db->sstable_count(), 16u) << "compaction did not keep up";
    ASSERT_EQ(All(db.get()), model);
  }
  auto db = Open(8 * 1024);
  ASSERT_EQ(All(db.get()), model);  // MANIFEST + WAL recovery
  EXPECT_EQ(Files(".sst").size(), db->sstable_count()) << "orphan tables left behind";
}

TEST_P(DBPhase3Test, CompactAllDropsOverwritesAndTombstones) {
  auto db = Open(4u << 20, 1000);
  for (int round = 0; round < 5; ++round) {
    for (int i = 0; i < 1000; ++i) ASSERT_TRUE(db->Put(K(i), "round" + std::to_string(round)).ok());
    ASSERT_TRUE(db->Flush().ok());
  }
  for (int i = 0; i < 1000; i += 2) ASSERT_TRUE(db->Delete(K(i)).ok());
  ASSERT_TRUE(db->CompactAll().ok());
  EXPECT_EQ(db->sstable_count(), 1u);
  const auto all = All(db.get());
  ASSERT_EQ(all.size(), 500u);
  for (const auto& [k, v] : all) EXPECT_EQ(v, "round4");
  // 5 versions of 1000 keys + 500 tombstones became 500 entries
  uint64_t size = 0;
  for (const auto& f : Files(".sst")) size += fs::file_size(f);
  EXPECT_LT(size, db->stats().flush_bytes / 8);
}

// ── snapshot reads ──────────────────────────────────────────────────────────

TEST_P(DBPhase3Test, ScanCallbackMayWriteAndSeesASnapshot) {
  auto db = Open();
  for (int i = 0; i < 1000; ++i) ASSERT_TRUE(db->Put(K(i), "old").ok());
  ASSERT_TRUE(db->Flush().ok());
  for (int i = 1000; i < 2000; ++i) ASSERT_TRUE(db->Put(K(i), "old").ok());  // in the memtable
  size_t seen = 0;
  ASSERT_TRUE(db->Scan("", "", [&](std::string_view k, std::string_view v) {
                  EXPECT_EQ(v, "old") << k;
                  // writing from inside a scan used to deadlock
                  EXPECT_TRUE(db->Put("zz-new-" + std::string(k), "x").ok());
                  ++seen;
                  return true;
                }).ok());
  EXPECT_EQ(seen, 2000u);
}

TEST_P(DBPhase3Test, ConcurrentReadersWritersScansAndBackgroundWork) {
  auto db = Open(/*memtable=*/16 * 1024);
  std::atomic<bool> stop{false};
  std::atomic<int> errors{0};
  std::vector<std::thread> ts;
  for (int w = 0; w < 3; ++w) {
    ts.emplace_back([&, w] {
      for (int i = 0; i < 3000; ++i) {
        if (!db->Put("w" + std::to_string(w) + "-" + K(i), std::string(40, 'a' + w)).ok()) ++errors;
      }
    });
  }
  for (int r = 0; r < 2; ++r) {
    ts.emplace_back([&] {
      std::string v;
      while (!stop) {
        for (int i = 0; i < 100; ++i) {
          const Status s = db->Get("w1-" + K(i), &v);
          if (!s.ok() && !s.IsNotFound()) ++errors;
          if (s.ok() && v != std::string(40, 'b')) ++errors;
        }
        std::string prev;
        const Status s = db->Scan("w0-", "w0.", [&](std::string_view k, std::string_view) {
          if (!prev.empty() && std::string_view(prev) >= k) ++errors;  // must stay ordered
          prev.assign(k);
          return true;
        });
        if (!s.ok()) ++errors;
      }
    });
  }
  for (int w = 0; w < 3; ++w) ts[w].join();
  stop = true;
  for (size_t i = 3; i < ts.size(); ++i) ts[i].join();
  EXPECT_EQ(errors.load(), 0);
  ASSERT_TRUE(db->WaitForBackgroundWork().ok());
  size_t live = 0;
  ASSERT_TRUE(db->CountLiveKeys(&live).ok());
  EXPECT_EQ(live, 9000u);
}

// ── MANIFEST and recovery ───────────────────────────────────────────────────

TEST_P(DBPhase3Test, OrphanTableFromAnUnfinishedFlushIsDeleted) {
  {
    auto db = Open();
    ASSERT_TRUE(db->Put("a", "1").ok());
    ASSERT_TRUE(db->Flush().ok());
    ASSERT_TRUE(db->Put("b", "2").ok());
  }
  // a table written but never added to the MANIFEST (crash before step 2)
  fs::copy_file(Files(".sst").front(), dir_.file("000900.sst"));
  auto db = Open();
  EXPECT_FALSE(fs::exists(dir_.file("000900.sst")));
  EXPECT_EQ(All(db.get()), (std::map<std::string, std::string>{{"a", "1"}, {"b", "2"}}));
}

TEST_P(DBPhase3Test, DamagedOrInconsistentManifestIsReported) {
  {
    auto db = Open();
    ASSERT_TRUE(db->Put("a", "1").ok());
    ASSERT_TRUE(db->Flush().ok());
  }
  const std::string manifest = dir_.file("MANIFEST");
  std::string text;
  {
    std::ifstream f(manifest);
    text.assign(std::istreambuf_iterator<char>(f), {});
  }
  std::unique_ptr<DB> db;
  for (size_t pos : {size_t{0}, text.size() / 2, text.size() - 3}) {  // flip one byte
    std::string bad = text;
    bad[pos] ^= 0x01;
    std::ofstream(manifest, std::ios::trunc) << bad;
    EXPECT_EQ(TryOpen(&db).code(), Status::Code::kCorruption) << pos;
  }
  std::ofstream(manifest, std::ios::trunc) << text;  // restore
  const std::string table = Files(".sst").front();
  fs::rename(table, table + ".moved");  // listed table missing
  EXPECT_EQ(TryOpen(&db).code(), Status::Code::kCorruption);
  fs::rename(table + ".moved", table);
  fs::remove(manifest);  // tables without a manifest
  EXPECT_EQ(TryOpen(&db).code(), Status::Code::kCorruption);
}

TEST_P(DBPhase3Test, StrayFilesWithHugeNumbersAreIgnored) {
  { std::ofstream(dir_.file("wal-99999999999999999999999999.log")) << "x"; }
  { std::ofstream(dir_.file("123456789012345678901234567890.sst")) << "x"; }
  { std::ofstream(dir_.file("wal-12ab.log")) << "x"; }
  auto db = Open();  // must not throw or overflow
  ASSERT_NE(db, nullptr);
  ASSERT_TRUE(db->Put("k", "v").ok());
}

// Random byte damage to any file: Open and reads must report an error or
// return data, never crash, hang or trip a sanitizer.
TEST_P(DBPhase3Test, RandomDamageIsReportedNeverACrash) {
  {
    auto db = Open(/*memtable=*/8 * 1024, 1000);
    for (int i = 0; i < 3000; ++i) ASSERT_TRUE(db->Put(K(i), std::string(30, 'v')).ok());
    ASSERT_TRUE(db->WaitForBackgroundWork().ok());
  }
  std::vector<std::pair<std::string, std::string>> originals;
  for (const auto& e : fs::directory_iterator(dir_.path())) {
    std::ifstream f(e.path(), std::ios::binary);
    originals.emplace_back(e.path().string(), std::string(std::istreambuf_iterator<char>(f), {}));
  }
  std::mt19937 rng(5);
  for (int round = 0; round < 60; ++round) {
    for (const auto& [path, data] : originals) std::ofstream(path, std::ios::binary | std::ios::trunc) << data;
    const auto& [path, data] = originals[rng() % originals.size()];
    std::string bad = data;
    if (!bad.empty()) {
      for (int flips = 0; flips < 1 + static_cast<int>(rng() % 4); ++flips) {
        bad[rng() % bad.size()] = static_cast<char>(rng());
      }
      if (rng() % 3 == 0) bad.resize(rng() % bad.size());  // truncation too
    }
    std::ofstream(path, std::ios::binary | std::ios::trunc) << bad;
    std::unique_ptr<DB> db;
    if (!TryOpen(&db, 8 * 1024, 1000).ok()) continue;  // reported: fine
    std::string v;
    for (int i = 0; i < 3000; i += 37) {
      const Status s = db->Get(K(i), &v);
      EXPECT_TRUE(s.ok() || s.IsNotFound() || s.code() == Status::Code::kCorruption) << s.ToString();
      if (s.ok()) {
        EXPECT_EQ(v, std::string(30, 'v'));  // never wrong data
      }
    }
    size_t n = 0;
    (void)db->CountLiveKeys(&n);
  }
}

INSTANTIATE_TEST_SUITE_P(Backends, DBPhase3Test, ::testing::ValuesIn(test::AvailableBackends()),
                         [](const auto& info) { return info.param; });

}  // namespace
}  // namespace shardline
