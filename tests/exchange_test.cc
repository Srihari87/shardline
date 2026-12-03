#include "shardline/exchange.h"

#include <gtest/gtest.h>

#include "test_util.h"
#include "shardline/order_gen.h"

namespace shardline::exchange {
namespace {

Order Limit(OrderId id, Side side, Price price, Qty qty) { return Order{id, side, price, qty, false}; }
Order Market(OrderId id, Side side, Qty qty) { return Order{id, side, 0, qty, true}; }

class ExchangeTest : public ::testing::TestWithParam<std::string> {
 protected:
  std::unique_ptr<Exchange> OpenEx(size_t memtable_bytes = 4u << 20) {
    Options opts;
    opts.dir = dir_.path();
    opts.backend = GetParam();
    opts.sync = false;  // tests check logic; the crash test checks durability
    opts.memtable_bytes = memtable_bytes;
    std::unique_ptr<Exchange> ex;
    const Status s = Exchange::Open(opts, &ex);
    EXPECT_TRUE(s.ok()) << s.ToString();
    return ex;
  }

  Ack Must(Exchange* ex, const Command& c) {
    Ack ack;
    const Status s = ex->Execute(c, &ack);
    EXPECT_TRUE(s.ok()) << s.ToString();
    return ack;
  }

  test::TempDir dir_;
};

TEST_P(ExchangeTest, PriceTimePriority) {
  auto ex = OpenEx();
  Must(ex.get(), Command::New(Limit(1, Side::kSell, 101, 5)));
  Must(ex.get(), Command::New(Limit(2, Side::kSell, 101, 5)));  // same price, later
  Must(ex.get(), Command::New(Limit(3, Side::kSell, 100, 2)));  // better price
  EXPECT_EQ(ex->matcher().best_ask(), 100);

  const Ack ack = Must(ex.get(), Command::New(Limit(4, Side::kBuy, 101, 8)));
  EXPECT_EQ(ack.seq, 4u);
  ASSERT_EQ(ack.fills.size(), 3u);
  EXPECT_EQ(ack.fills[0], (Fill{4, 0, 100, 2, 4, 3, Side::kBuy}));  // best price first
  EXPECT_EQ(ack.fills[1], (Fill{4, 1, 101, 5, 4, 1, Side::kBuy}));  // then time order
  EXPECT_EQ(ack.fills[2], (Fill{4, 2, 101, 1, 4, 2, Side::kBuy}));
  EXPECT_EQ(ack.rested, 0);
  EXPECT_EQ(ex->matcher().depth_at(101), 4);
  EXPECT_EQ(ex->matcher().best_bid(), 0);
}

TEST_P(ExchangeTest, RemainderRestsAndMarketOrdersNeverRest) {
  auto ex = OpenEx();
  Must(ex.get(), Command::New(Limit(1, Side::kSell, 105, 3)));
  Ack ack = Must(ex.get(), Command::New(Limit(2, Side::kBuy, 105, 10)));
  EXPECT_EQ(ack.fills.size(), 1u);
  EXPECT_EQ(ack.rested, 7);
  EXPECT_EQ(ex->matcher().best_bid(), 105);

  ack = Must(ex.get(), Command::New(Market(3, Side::kSell, 20)));  // only 7 available
  ASSERT_EQ(ack.fills.size(), 1u);
  EXPECT_EQ(ack.fills[0].qty, 7);
  EXPECT_EQ(ack.rested, 0);
  EXPECT_EQ(ex->matcher().resting_orders(), 0u);

  ack = Must(ex.get(), Command::New(Market(4, Side::kBuy, 5)));  // empty book: accepted, no fills
  EXPECT_TRUE(ack.fills.empty());
  EXPECT_EQ(ack.seq, 4u);
}

TEST_P(ExchangeTest, RejectionsChangeNothingAndAreNotJournaled) {
  auto ex = OpenEx();
  Must(ex.get(), Command::New(Limit(1, Side::kBuy, 99, 5)));
  const std::string before = ex->matcher().BookDigest();
  Ack ack;
  EXPECT_FALSE(ex->Submit(Limit(2, Side::kBuy, 99, 0), &ack).ok());          // qty 0
  EXPECT_FALSE(ex->Submit(Limit(3, Side::kBuy, 0, 5), &ack).ok());           // price too low
  EXPECT_FALSE(ex->Submit(Limit(4, Side::kBuy, kMaxPrice, 5), &ack).ok());   // too high
  EXPECT_FALSE(ex->Submit(Limit(1, Side::kSell, 99, 5), &ack).ok());         // duplicate id
  EXPECT_FALSE(ex->Submit(Limit(0, Side::kSell, 99, 5), &ack).ok());         // id 0
  EXPECT_TRUE(ex->Cancel(42, &ack).IsNotFound());                           // unknown
  EXPECT_EQ(ex->last_seq(), 1u);
  EXPECT_EQ(ex->matcher().BookDigest(), before);
  ex.reset();
  ex = OpenEx();
  EXPECT_EQ(ex->last_seq(), 1u);
}

TEST_P(ExchangeTest, CancelOnlyRestingOrders) {
  auto ex = OpenEx();
  Must(ex.get(), Command::New(Limit(1, Side::kBuy, 99, 5)));
  Must(ex.get(), Command::New(Limit(2, Side::kSell, 120, 5)));
  Must(ex.get(), Command::New(Market(3, Side::kBuy, 5)));  // fills order 2 completely
  Ack ack;
  EXPECT_TRUE(ex->Cancel(2, &ack).IsNotFound());  // already filled
  ASSERT_TRUE(ex->Cancel(1, &ack).ok());
  EXPECT_EQ(ack.seq, 4u);
  EXPECT_EQ(ex->matcher().best_bid(), 0);
  EXPECT_TRUE(ex->Cancel(1, &ack).IsNotFound());  // twice
}

TEST_P(ExchangeTest, FillsRangeQuery) {
  auto ex = OpenEx();
  for (OrderId id = 1; id <= 10; ++id) Must(ex.get(), Command::New(Limit(id, Side::kSell, 100, 1)));
  for (OrderId id = 11; id <= 15; ++id) Must(ex.get(), Command::New(Market(id, Side::kBuy, 2)));
  std::vector<Fill> fills;
  ASSERT_TRUE(ex->Fills(1, 100, &fills).ok());
  EXPECT_EQ(fills.size(), 10u);
  ASSERT_TRUE(ex->Fills(12, 14, &fills).ok());  // commands 12 and 13: 2 fills each
  ASSERT_EQ(fills.size(), 4u);
  EXPECT_EQ(fills.front().seq, 12u);
  EXPECT_EQ(fills.back().seq, 13u);
  ASSERT_TRUE(ex->Fills(1, 11, &fills).ok());  // resting orders only: no fills
  EXPECT_TRUE(fills.empty());
}

// The central property: a reopened exchange is indistinguishable from one
// that never stopped, including the queue order inside every price level.
TEST_P(ExchangeTest, RecoveryRebuildsTheIdenticalBook) {
  OrderGen gen(1), ref_gen(1);
  Matcher reference;
  uint64_t ref_seq = 0;
  std::vector<Fill> ref_fills;
  auto ex = OpenEx(/*memtable_bytes=*/32 * 1024);  // many flushes along the way

  auto step = [&](int n) {
    for (int i = 0; i < n; ++i) {
      const Command c = gen.Next();
      Ack got, want;
      const Status s = ex->Execute(c, &got);
      const Status r = reference.Apply(ref_gen.Next(), ref_seq + 1, &want);
      ASSERT_EQ(s.ok(), r.ok());
      if (!s.ok()) continue;
      ++ref_seq;
      ASSERT_EQ(got.seq, want.seq);
      ASSERT_EQ(got.fills, want.fills);
      ref_fills.insert(ref_fills.end(), want.fills.begin(), want.fills.end());
    }
  };

  uint64_t flushes = 0;
  for (int round = 0; round < 4; ++round) {
    step(3000);
    flushes += ex->db()->stats().flushes;
    ex.reset();
    ex = OpenEx(32 * 1024);
    ASSERT_EQ(ex->last_seq(), ref_seq);
    ASSERT_EQ(ex->matcher().BookDigest(), reference.BookDigest());
    std::vector<Fill> stored;
    ASSERT_TRUE(ex->Fills(0, UINT64_MAX, &stored).ok());
    ASSERT_EQ(stored, ref_fills);
  }
  EXPECT_GT(flushes, 3u);
  EXPECT_GT(ref_fills.size(), 1000u);
  EXPECT_GT(reference.resting_orders(), 10u);
}

TEST_P(ExchangeTest, TamperedFillIsDetectedOnOpen) {
  {
    auto ex = OpenEx();
    Must(ex.get(), Command::New(Limit(1, Side::kSell, 100, 5)));
    Must(ex.get(), Command::New(Limit(2, Side::kBuy, 100, 5)));  // fill: seq 2, index 0
    // rewrite the stored fill with a different quantity
    ASSERT_TRUE(ex->db()->Put(Exchange::FillKey(2, 0),
                              Exchange::EncodeFill(Fill{2, 0, 100, 4, 2, 1, Side::kBuy})).ok());
  }
  Options opts;
  opts.dir = dir_.path();
  opts.backend = GetParam();
  std::unique_ptr<Exchange> ex;
  EXPECT_EQ(Exchange::Open(opts, &ex).code(), Status::Code::kCorruption);
}

TEST(MatcherTest, CloneIsIndependentAndSweepsInTheSameOrder) {
  Matcher m;
  OrderGen gen(7);
  uint64_t seq = 0;
  for (int i = 0; i < 5000; ++i) {
    Ack ack;
    if (m.Apply(gen.Next(), seq + 1, &ack).ok()) ++seq;
  }
  auto c = m.Clone();
  EXPECT_EQ(c->BookDigest(), m.BookDigest());
  Ack a, b;
  const Command sweep = Command::New(Market(1u << 30, Side::kBuy, 1 << 30));
  ASSERT_TRUE(m.Apply(sweep, seq + 1, &a).ok());
  ASSERT_TRUE(c->Apply(sweep, seq + 1, &b).ok());
  EXPECT_EQ(a.fills, b.fills);
  EXPECT_FALSE(a.fills.empty());
  EXPECT_EQ(m.best_ask(), kMaxPrice);  // asks swept
}

INSTANTIATE_TEST_SUITE_P(Backends, ExchangeTest, ::testing::ValuesIn(test::CoreBackends()),
                         [](const auto& info) { return info.param; });

}  // namespace
}  // namespace shardline::exchange
