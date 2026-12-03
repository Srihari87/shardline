#include "shardline/exchange.h"

#include <cinttypes>
#include <cstdio>
#include <unordered_map>
#include <unordered_set>

#include "t2t/order_book.hpp"

namespace shardline::exchange {
namespace {

// ── encoding (little-endian) ────────────────────────────────────────────────

template <typename T>
void PutInt(std::string* dst, T v) {
  using U = std::make_unsigned_t<T>;
  const auto u = static_cast<U>(v);
  for (size_t i = 0; i < sizeof(T); ++i) dst->push_back(static_cast<char>((u >> (8 * i)) & 0xFF));
}

template <typename T>
bool GetInt(std::string_view* in, T* v) {
  if (in->size() < sizeof(T)) return false;
  using U = std::make_unsigned_t<T>;
  U u = 0;
  for (size_t i = 0; i < sizeof(T); ++i) {
    u |= static_cast<U>(static_cast<unsigned char>((*in)[i])) << (8 * i);
  }
  *v = static_cast<T>(u);
  in->remove_prefix(sizeof(T));
  return true;
}

// command: type u8 | id u64 | side u8 | market u8 | price i32 | qty i32 | cancel_id u64
std::string EncodeCommand(const Command& c) {
  std::string out;
  PutInt<uint8_t>(&out, static_cast<uint8_t>(c.type));
  PutInt<uint64_t>(&out, c.order.id);
  PutInt<uint8_t>(&out, static_cast<uint8_t>(c.order.side));
  PutInt<uint8_t>(&out, c.order.market ? 1 : 0);
  PutInt<int32_t>(&out, c.order.price);
  PutInt<int32_t>(&out, c.order.qty);
  PutInt<uint64_t>(&out, c.cancel_id);
  return out;
}

bool DecodeCommand(std::string_view in, Command* c) {
  uint8_t type = 0, side = 0, market = 0;
  if (!GetInt(&in, &type) || !GetInt(&in, &c->order.id) || !GetInt(&in, &side) ||
      !GetInt(&in, &market) || !GetInt(&in, &c->order.price) || !GetInt(&in, &c->order.qty) ||
      !GetInt(&in, &c->cancel_id) || !in.empty()) {
    return false;
  }
  if ((type != 1 && type != 2) || side > 1 || market > 1) return false;
  c->type = static_cast<Command::Type>(type);
  c->order.side = static_cast<Side>(side);
  c->order.market = market == 1;
  return true;
}

// fill: seq u64 | index u32 | price i32 | qty i32 | aggressor u64 | resting u64 | side u8
bool DecodeFill(std::string_view in, Fill* f) {
  uint8_t side = 0;
  if (!GetInt(&in, &f->seq) || !GetInt(&in, &f->index) || !GetInt(&in, &f->price) ||
      !GetInt(&in, &f->qty) || !GetInt(&in, &f->aggressor_id) || !GetInt(&in, &f->resting_id) ||
      !GetInt(&in, &side) || !in.empty() || side > 1) {
    return false;
  }
  f->aggressor_side = static_cast<Side>(side);
  return true;
}

std::string Hex(uint64_t v, int width) {
  char buf[24];
  std::snprintf(buf, sizeof(buf), "%0*" PRIx64, width, v);
  return buf;
}

bool ParseHex(std::string_view s, uint64_t* v) {
  if (s.empty() || s.size() > 16) return false;
  *v = 0;
  for (char c : s) {
    int d;
    if (c >= '0' && c <= '9') d = c - '0';
    else if (c >= 'a' && c <= 'f') d = c - 'a' + 10;
    else return false;
    *v = (*v << 4) | static_cast<uint64_t>(d);
  }
  return true;
}

// '0' is the byte after '/', so ["j/", "j0") covers every journal key.
constexpr std::string_view kJournalBegin = "j/", kJournalEnd = "j0";
constexpr std::string_view kFillsBegin = "f/";

}  // namespace

// ───────────────────────────────── matcher ─────────────────────────────────

using Book = t2t::OrderBook<static_cast<size_t>(kMaxPrice), kMaxRestingOrders>;
static_assert(Book::kNoAsk == kMaxPrice);

struct Matcher::Impl {
  Book book;
  std::unordered_map<OrderId, int32_t> handles;  // resting order -> book handle
  std::unordered_set<OrderId> seen;              // every accepted order id
};

Matcher::Matcher() : impl_(std::make_unique<Impl>()) {}
Matcher::~Matcher() = default;

std::unique_ptr<Matcher> Matcher::Clone() const {
  auto m = std::make_unique<Matcher>();
  *m->impl_ = *impl_;
  return m;
}

Status Matcher::Apply(const Command& cmd, uint64_t seq, Ack* ack) {
  *ack = Ack{};
  Impl& m = *impl_;

  if (cmd.type == Command::Type::kCancel) {
    auto it = m.handles.find(cmd.cancel_id);
    if (it == m.handles.end() || !m.book.owns(it->second, cmd.cancel_id)) {
      return Status::NotFound("order " + std::to_string(cmd.cancel_id) + " is not resting");
    }
    m.book.cancel(it->second);
    m.handles.erase(it);
    ack->seq = seq;
    return Status::OK();
  }

  const Order& o = cmd.order;
  if (o.id == 0) return Status::InvalidArgument("order id must be non-zero");
  if (o.qty <= 0) return Status::InvalidArgument("quantity must be positive");
  if (!o.market && (o.price < 1 || o.price >= kMaxPrice)) {
    return Status::InvalidArgument("price out of range");
  }
  if (m.seen.count(o.id) != 0) return Status::InvalidArgument("duplicate order id");
  // Conservative but deterministic: a limit order might need a pool slot.
  if (!o.market && m.book.resting_count() >= kMaxRestingOrders) {
    return Status::InvalidArgument("book is full");
  }

  m.seen.insert(o.id);
  ack->seq = seq;
  uint32_t index = 0;
  const int32_t handle = m.book.add(
      o.id, static_cast<t2t::Side>(o.side), o.market ? 0 : o.price, o.qty, /*tag=*/0,
      /*trigger_ts=*/seq, o.market, [&](const t2t::Trade& t) {
        ack->fills.push_back(Fill{seq, index++, t.price, t.qty, t.aggressor_id, t.resting_id, o.side});
      });
  // Forget resting orders this one filled completely.
  for (const Fill& f : ack->fills) {
    auto it = m.handles.find(f.resting_id);
    if (it != m.handles.end() && !m.book.owns(it->second, f.resting_id)) m.handles.erase(it);
  }
  if (handle >= 0) {
    m.handles[o.id] = handle;
    ack->rested = m.book.handle_qty(handle);
  }
  return Status::OK();
}

Price Matcher::best_bid() const { return impl_->book.best_bid(); }
Price Matcher::best_ask() const { return impl_->book.best_ask(); }
uint64_t Matcher::resting_orders() const { return impl_->book.resting_count(); }

int64_t Matcher::depth_at(Price price) const {
  if (price < 1 || price >= kMaxPrice) return 0;
  return impl_->book.qty_at(price);
}

std::string Matcher::BookDigest() const {
  std::string out = "bid=" + std::to_string(best_bid()) + " ask=" + std::to_string(best_ask()) +
                    " resting=" + std::to_string(resting_orders()) + "\n";
  for (Price p = 1; p < kMaxPrice; ++p) {
    if (const int64_t q = impl_->book.qty_at(p); q != 0) {
      out += std::to_string(p) + ":" + std::to_string(q) + "\n";
    }
  }
  return out;
}

// ──────────────────────────────── exchange ────────────────────────────────

std::string Exchange::JournalKey(uint64_t seq) { return std::string(kJournalBegin) + Hex(seq, 16); }

std::string Exchange::FillKey(uint64_t seq, uint32_t index) {
  return std::string(kFillsBegin) + Hex(seq, 16) + "/" + Hex(index, 8);
}

std::string Exchange::EncodeFill(const Fill& f) {
  std::string out;
  PutInt<uint64_t>(&out, f.seq);
  PutInt<uint32_t>(&out, f.index);
  PutInt<int32_t>(&out, f.price);
  PutInt<int32_t>(&out, f.qty);
  PutInt<uint64_t>(&out, f.aggressor_id);
  PutInt<uint64_t>(&out, f.resting_id);
  PutInt<uint8_t>(&out, static_cast<uint8_t>(f.aggressor_side));
  return out;
}

Exchange::~Exchange() = default;

Status Exchange::Open(const Options& options, std::unique_ptr<Exchange>* out) {
  std::unique_ptr<Exchange> ex(new Exchange());
  Status s = DB::Open(options, &ex->db_);
  if (!s.ok()) return s;
  ex->matcher_ = std::make_unique<Matcher>();
  s = ex->Recover();
  if (!s.ok()) return s;
  *out = std::move(ex);
  return Status::OK();
}

// Replays the journal (in sequence order, thanks to the key layout and a range
// scan) through a fresh Matcher, then checks that the fills it regenerated are
// exactly the fills stored next to each command.
Status Exchange::Recover() {
  std::vector<std::pair<uint64_t, Command>> journal;
  Status decode;
  Status s = db_->Scan(kJournalBegin, kJournalEnd, [&](std::string_view k, std::string_view v) {
    uint64_t seq = 0;
    Command cmd;
    if (!ParseHex(k.substr(kJournalBegin.size()), &seq) || !DecodeCommand(v, &cmd)) {
      decode = Status::Corruption("exchange: bad journal entry " + std::string(k));
      return false;
    }
    journal.emplace_back(seq, cmd);
    return true;
  });
  if (!s.ok()) return s;
  if (!decode.ok()) return decode;

  std::vector<Fill> regenerated;
  for (size_t i = 0; i < journal.size(); ++i) {
    const auto& [seq, cmd] = journal[i];
    if (seq != i + 1) {
      return Status::Corruption("exchange: journal gap before sequence " + std::to_string(seq));
    }
    Ack ack;
    s = matcher_->Apply(cmd, seq, &ack);
    if (!s.ok()) {
      return Status::Corruption("exchange: journaled command " + std::to_string(seq) +
                                " is rejected on replay: " + s.ToString());
    }
    regenerated.insert(regenerated.end(), ack.fills.begin(), ack.fills.end());
  }
  next_seq_ = journal.size() + 1;

  // All stored fills, so an orphan fill past the journal is caught too.
  std::vector<Fill> stored;
  s = Fills(0, UINT64_MAX, &stored);
  if (!s.ok()) return s;
  if (stored != regenerated) {
    return Status::Corruption("exchange: stored fills (" + std::to_string(stored.size()) +
                              ") do not match a replay of the journal (" +
                              std::to_string(regenerated.size()) + ")");
  }
  return Status::OK();
}

Status Exchange::Execute(const Command& cmd, Ack* ack) {
  if (halted_) {
    return Status::IOError("exchange halted after a journal write failure; reopen to recover");
  }
  const uint64_t seq = next_seq_;
  Ack result;
  Status s = matcher_->Apply(cmd, seq, &result);
  if (!s.ok()) {
    *ack = Ack{};
    return s;  // rejected: nothing changed, nothing journaled
  }

  WriteBatch batch;
  batch.Put(JournalKey(seq), EncodeCommand(cmd));
  for (const Fill& f : result.fills) batch.Put(FillKey(f.seq, f.index), EncodeFill(f));
  s = db_->Write(batch);
  if (!s.ok()) {
    halted_ = true;  // memory is ahead of the journal; only a reopen is safe
    return s;
  }
  ++next_seq_;
  *ack = std::move(result);
  return Status::OK();
}

Status Exchange::Fills(uint64_t from_seq, uint64_t to_seq, std::vector<Fill>* out) const {
  out->clear();
  if (from_seq >= to_seq) return Status::OK();
  Status decode;
  Status s = db_->Scan(FillKey(from_seq, 0), FillKey(to_seq, 0),
                       [&](std::string_view k, std::string_view v) {
                         Fill f;
                         if (!DecodeFill(v, &f)) {
                           decode = Status::Corruption("exchange: bad fill " + std::string(k));
                           return false;
                         }
                         out->push_back(f);
                         return true;
                       });
  return s.ok() ? decode : s;
}

}  // namespace shardline::exchange
