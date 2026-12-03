// Crash-test driver for the exchange (used by chaos/exchange_crash_test.sh).
//
//   exchange_crashtool write  DIR BACKEND        trade until killed; prints "acked SEQ"
//   exchange_crashtool verify DIR BACKEND SEQ    check recovery after a crash
//
// The order flow is OrderGen(seed 1), so a reference Matcher can recompute
// exactly what the exchange should hold. verify checks that:
//   - every acknowledged command (sequence <= SEQ) survived
//   - the stored fills equal a replay of the journal (done by Exchange::Open)
//   - the book and the fill history equal the reference's
//   - sweeping both books with market orders gives identical fills, which
//     checks the queue order inside every price level, not just the totals
#include <cstdio>
#include <cstdlib>
#include <string>

#include "shardline/exchange.h"
#include "shardline/order_gen.h"

using namespace shardline;
using namespace shardline::exchange;

namespace {

constexpr uint64_t kSeed = 1;

Status OpenEx(const std::string& dir, const std::string& backend, std::unique_ptr<Exchange>* ex) {
  Options opts;
  opts.dir = dir;
  opts.backend = backend;
  opts.sync = true;
  opts.memtable_bytes = 256 * 1024;  // flushes happen during trading too
  return Exchange::Open(opts, ex);
}

// Feeds the generator into a reference matcher until it has accepted `upto`
// commands. Returns false if the flow runs out of steps (should not happen).
bool AdvanceReference(OrderGen* gen, Matcher* ref, uint64_t upto, std::vector<Fill>* fills) {
  uint64_t seq = 0;
  for (uint64_t guard = 0; seq < upto; ++guard) {
    if (guard > upto * 4 + 1000) return false;
    Ack ack;
    if (ref->Apply(gen->Next(), seq + 1, &ack).ok()) {
      ++seq;
      if (fills != nullptr) fills->insert(fills->end(), ack.fills.begin(), ack.fills.end());
    }
  }
  return true;
}

int Write(const std::string& dir, const std::string& backend) {
  std::unique_ptr<Exchange> ex;
  Status s = OpenEx(dir, backend, &ex);
  if (!s.ok()) {
    std::fprintf(stderr, "open: %s\n", s.ToString().c_str());
    return 1;
  }
  // Resume the flow right after the last journaled command.
  OrderGen gen(kSeed);
  Matcher ref;
  if (!AdvanceReference(&gen, &ref, ex->last_seq(), nullptr)) return 1;
  std::printf("ready %llu\n", static_cast<unsigned long long>(ex->last_seq()));
  std::fflush(stdout);
  for (;;) {
    Ack ack;
    s = ex->Execute(gen.Next(), &ack);
    if (s.ok()) {
      std::printf("acked %llu\n", static_cast<unsigned long long>(ack.seq));
      std::fflush(stdout);
    } else if (s.code() == Status::Code::kIOError || s.code() == Status::Code::kCorruption) {
      std::fprintf(stderr, "execute: %s\n", s.ToString().c_str());
      return 1;
    }  // else a normal rejection
  }
}

int Fail(const std::string& what) {
  std::fprintf(stderr, "FAIL: %s\n", what.c_str());
  return 1;
}

int Verify(const std::string& dir, const std::string& backend, uint64_t acked) {
  std::unique_ptr<Exchange> ex;
  Status s = OpenEx(dir, backend, &ex);
  if (!s.ok()) return Fail("recovery: " + s.ToString());
  const uint64_t last = ex->last_seq();
  if (last < acked) {
    return Fail("lost acknowledged commands: recovered up to " + std::to_string(last) +
                ", acknowledged up to " + std::to_string(acked));
  }

  OrderGen gen(kSeed);
  Matcher ref;
  std::vector<Fill> ref_fills;
  if (!AdvanceReference(&gen, &ref, last, &ref_fills)) return Fail("reference ran out of orders");
  if (ex->matcher().BookDigest() != ref.BookDigest()) return Fail("book differs from the reference");

  std::vector<Fill> stored;
  s = ex->Fills(0, UINT64_MAX, &stored);
  if (!s.ok()) return Fail("read fills: " + s.ToString());
  if (stored != ref_fills) return Fail("fill history differs from the reference");

  // Sweep copies of both books from both sides: identical fills mean
  // identical queue order at every level.
  auto a = ex->matcher().Clone();
  auto b = ref.Clone();
  for (Side side : {Side::kBuy, Side::kSell}) {
    const OrderId id = (1ull << 62) + static_cast<OrderId>(side);
    const Command sweep = Command::New(Order{id, side, 0, 1 << 30, true});
    Ack x, y;
    if (!a->Apply(sweep, last + 1, &x).ok() || !b->Apply(sweep, last + 1, &y).ok() ||
        x.fills != y.fills) {
      return Fail("queue order differs from the reference");
    }
  }
  std::printf("ok: %llu commands, %zu fills, %llu resting orders\n",
              static_cast<unsigned long long>(last), stored.size(),
              static_cast<unsigned long long>(ref.resting_orders()));
  return 0;
}

}  // namespace

int main(int argc, char** argv) {
  if (argc >= 4 && std::string(argv[1]) == "write") return Write(argv[2], argv[3]);
  if (argc >= 5 && std::string(argv[1]) == "verify") {
    return Verify(argv[2], argv[3], std::strtoull(argv[4], nullptr, 10));
  }
  std::fprintf(stderr,
               "usage: exchange_crashtool write DIR BACKEND\n"
               "       exchange_crashtool verify DIR BACKEND ACKED_SEQ\n");
  return 2;
}
