#include "uringkv/db.h"

#include <gtest/gtest.h>

#include <thread>
#include <vector>

#include "test_util.h"

namespace uringkv {
namespace {

class DBTest : public ::testing::TestWithParam<std::string> {
 protected:
  std::unique_ptr<DB> OpenDB() {
    Options opts;
    opts.dir = dir_.path();
    opts.backend = GetParam();
    std::unique_ptr<DB> db;
    const Status s = DB::Open(opts, &db);
    EXPECT_TRUE(s.ok()) << s.ToString();
    return db;
  }

  test::TempDir dir_;
};

TEST_P(DBTest, PutGetOverwriteDelete) {
  auto db = OpenDB();
  std::string v;
  EXPECT_TRUE(db->Get("k", &v).IsNotFound());
  ASSERT_TRUE(db->Put("k", "v1").ok());
  ASSERT_TRUE(db->Get("k", &v).ok());
  EXPECT_EQ(v, "v1");
  ASSERT_TRUE(db->Put("k", "v2").ok());
  ASSERT_TRUE(db->Get("k", &v).ok());
  EXPECT_EQ(v, "v2");
  ASSERT_TRUE(db->Delete("k").ok());
  EXPECT_TRUE(db->Get("k", &v).IsNotFound());
  EXPECT_EQ(db->live_keys(), 0u);
}

TEST_P(DBTest, EmptyKeyIsRejected) {
  auto db = OpenDB();
  EXPECT_FALSE(db->Put("", "v").ok());
}

TEST_P(DBTest, ValuesWithBinaryBytes) {
  auto db = OpenDB();
  const std::string value("a\0b\xff", 4);
  ASSERT_TRUE(db->Put("bin", value).ok());
  std::string v;
  ASSERT_TRUE(db->Get("bin", &v).ok());
  EXPECT_EQ(v, value);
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
  EXPECT_EQ(db->live_keys(), 999u);
  std::string v;
  EXPECT_TRUE(db->Get("key7", &v).IsNotFound());
  ASSERT_TRUE(db->Get("key8", &v).ok());
  EXPECT_EQ(v, "changed");
  ASSERT_TRUE(db->Get("key999", &v).ok());
  EXPECT_EQ(v, "val999");
}

TEST_P(DBTest, ConcurrentWritersAllLand) {
  auto db = OpenDB();
  constexpr int kThreads = 4;
  constexpr int kPerThread = 250;
  std::vector<std::thread> threads;
  for (int t = 0; t < kThreads; ++t) {
    threads.emplace_back([&, t] {
      for (int i = 0; i < kPerThread; ++i) {
        const std::string k = "t" + std::to_string(t) + "-" + std::to_string(i);
        ASSERT_TRUE(db->Put(k, k).ok());
      }
    });
  }
  for (auto& th : threads) th.join();
  EXPECT_EQ(db->live_keys(), static_cast<size_t>(kThreads * kPerThread));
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
