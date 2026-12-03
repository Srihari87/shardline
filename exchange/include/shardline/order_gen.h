#pragma once

#include <random>
#include <vector>

#include "shardline/exchange.h"

namespace shardline::exchange {

// Deterministic synthetic order flow for tests, the crash tool and the
// benchmark: the same seed always gives the same commands. Roughly 70% limit
// orders around a fixed mid (some cross and trade), 10% market orders and
// 20% cancels of recently issued ids (some already filled, so rejected).
class OrderGen {
 public:
  explicit OrderGen(uint64_t seed, Price mid = 1000) : rng_(seed), mid_(mid) {}

  Command Next() {
    const uint64_t roll = rng_() % 100;
    if (roll < 20 && !recent_.empty()) {
      return Command::Cancel(recent_[rng_() % recent_.size()]);
    }
    Order o;
    o.id = next_id_++;
    o.side = (rng_() % 2) != 0 ? Side::kBuy : Side::kSell;
    o.qty = 1 + static_cast<Qty>(rng_() % 50);
    if (roll < 30) {
      o.market = true;
    } else {
      // offset -5..15 ticks away from the mid on the order's own side, so most
      // orders rest and some cross the spread
      const auto off = static_cast<Price>(rng_() % 21) - 5;
      o.price = o.side == Side::kBuy ? mid_ - off : mid_ + off;
    }
    if (recent_.size() < kRecent) {
      recent_.push_back(o.id);
    } else {
      recent_[o.id % kRecent] = o.id;
    }
    return Command::New(o);
  }

 private:
  static constexpr size_t kRecent = 512;
  std::mt19937_64 rng_;
  Price mid_;
  OrderId next_id_ = 1;
  std::vector<OrderId> recent_;
};

}  // namespace shardline::exchange
