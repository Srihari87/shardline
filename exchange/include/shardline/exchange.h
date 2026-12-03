#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "shardline/db.h"
#include "shardline/status.h"

// A durable, single-symbol limit-order exchange built on the storage engine.
//
//   client ──▶ Exchange::Execute(command)
//                1. Matcher validates and matches it in memory (price-time
//                   priority, tick2trade's order book)
//                2. the command + every fill it caused go to the DB as ONE
//                   atomic WriteBatch (one WAL record, one checksum)
//                3. only then is the command acknowledged
//
// The journal of commands is the source of truth; the book is derived state.
// Matching is deterministic, so on Open the journal is replayed through a
// fresh Matcher, which rebuilds the exact same book (same queue order), and
// the fills it regenerates must equal the stored fills byte for byte.
//
// See exchange/README.md.
namespace shardline::exchange {

enum class Side : uint8_t { kBuy = 0, kSell = 1 };
using Price = int32_t;  // integer ticks
using Qty = int32_t;    // integer lots
using OrderId = uint64_t;

constexpr Price kMaxPrice = 1 << 16;            // valid limit prices: 1 .. kMaxPrice-1
constexpr size_t kMaxRestingOrders = 1u << 16;  // order pool size

struct Order {
  OrderId id = 0;      // chosen by the client, must be unique and non-zero
  Side side = Side::kBuy;
  Price price = 0;     // ignored for market orders
  Qty qty = 0;         // > 0
  bool market = false; // never rests: any unfilled remainder is dropped
};

struct Command {
  enum class Type : uint8_t { kNew = 1, kCancel = 2 };
  Type type = Type::kNew;
  Order order;            // kNew
  OrderId cancel_id = 0;  // kCancel

  static Command New(const Order& o) { return Command{Type::kNew, o, 0}; }
  static Command Cancel(OrderId id) { return Command{Type::kCancel, {}, id}; }
};

// A trade. It prints at the resting order's price.
struct Fill {
  uint64_t seq = 0;    // sequence number of the command that caused it
  uint32_t index = 0;  // n-th fill of that command
  Price price = 0;
  Qty qty = 0;
  OrderId aggressor_id = 0;
  OrderId resting_id = 0;
  Side aggressor_side = Side::kBuy;
  bool operator==(const Fill&) const = default;
};

struct Ack {
  uint64_t seq = 0;  // sequence number assigned to the accepted command
  std::vector<Fill> fills;
  Qty rested = 0;    // quantity left resting in the book
};

// The deterministic core: order book + id bookkeeping, no I/O. The same
// sequence of commands always produces the same fills and the same book.
// Not thread-safe (an exchange has one sequencer).
class Matcher {
 public:
  Matcher();
  ~Matcher();
  Matcher(const Matcher&) = delete;
  Matcher& operator=(const Matcher&) = delete;

  // Validates and applies one command as sequence number seq. A rejected
  // command (InvalidArgument, or NotFound for cancelling an order that is not
  // resting) changes nothing.
  Status Apply(const Command& cmd, uint64_t seq, Ack* ack);

  Price best_bid() const;  // 0 when there are no bids
  Price best_ask() const;  // kMaxPrice when there are no asks
  int64_t depth_at(Price price) const;
  uint64_t resting_orders() const;

  // Every non-empty price level, as text. Equal digests = equal levels;
  // the queue order inside a level is checked by sweeping a Clone().
  std::string BookDigest() const;
  std::unique_ptr<Matcher> Clone() const;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

class Exchange {
 public:
  // Opens (or creates) the exchange's database and replays its journal.
  // Corruption if the stored fills do not match a replay of the journal.
  static Status Open(const Options& options, std::unique_ptr<Exchange>* out);
  ~Exchange();
  Exchange(const Exchange&) = delete;
  Exchange& operator=(const Exchange&) = delete;

  // Matches, journals (atomically with its fills) and acknowledges a command.
  // Rejected commands are not journaled and use no sequence number. If the
  // journal write fails the book is ahead of the disk, so the exchange halts:
  // every later call fails until it is reopened (which recovers from disk).
  Status Execute(const Command& cmd, Ack* ack);
  Status Submit(const Order& order, Ack* ack) { return Execute(Command::New(order), ack); }
  Status Cancel(OrderId id, Ack* ack) { return Execute(Command::Cancel(id), ack); }

  // Fills of commands with sequence numbers in [from_seq, to_seq), in order.
  // A range scan over the fill keys.
  Status Fills(uint64_t from_seq, uint64_t to_seq, std::vector<Fill>* out) const;

  uint64_t last_seq() const { return next_seq_ - 1; }
  const Matcher& matcher() const { return *matcher_; }
  DB* db() { return db_.get(); }

  // Key layout, exposed for tests and tools.
  static std::string JournalKey(uint64_t seq);              // "j/<seq:16 hex>"
  static std::string FillKey(uint64_t seq, uint32_t index); // "f/<seq:16 hex>/<index:8 hex>"
  static std::string EncodeFill(const Fill& f);

 private:
  Exchange() = default;
  Status Recover();

  std::unique_ptr<DB> db_;
  std::unique_ptr<Matcher> matcher_;
  uint64_t next_seq_ = 1;
  bool halted_ = false;
};

}  // namespace shardline::exchange
