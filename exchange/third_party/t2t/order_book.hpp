// order_book.hpp — a dense, array-indexed limit order book with price-time
// priority and O(1) add / match / cancel on the hot path.
//
// Why an array book instead of std::map<Price, Level>?
//   * A tree book pays a pointer-chasing, cache-missing O(log n) on every
//     operation. An array indexed directly by price tick turns "find the level
//     for this price" into a single load at a computed address — the difference
//     between ~150 ns and a few ns per touch under load.
//   * Resting orders live in an intrusive doubly-linked FIFO per price level,
//     drawn from a pre-allocated pool with a free list, so a busy session does
//     zero heap allocation and cancels are O(1) via the order's handle.
//
// The trade-off is a bounded price universe (kNumPriceLevels ticks) and memory
// proportional to that universe — exactly the trade real venues make with their
// fixed tick grids.
#pragma once

#include "common.hpp"
#include <array>
#include <cstdio>
#include <vector>

namespace t2t {

// A fill. Trades print at the passive (resting) order's price, per price-time
// priority: the order that was in the book first sets the price.
struct Trade {
    Price   price;
    Qty     qty;
    OrderId aggressor_id;
    OrderId resting_id;
    Side    aggressor_side;
    TsNanos trigger_ts;   // ingress ts of the event that caused this trade
};

template <std::size_t NumPriceLevels = (1u << 16),
          std::size_t MaxOrders      = (1u << 18)>
class OrderBook {
    static_assert((NumPriceLevels & (NumPriceLevels - 1)) == 0,
                  "price universe should be a power of two");

    static constexpr std::int32_t kNil = -1;

    // Intrusive node. When resting: part of its level's FIFO list. When free:
    // `next` links the free list. 32 bytes, two per cache line.
    struct Node {
        OrderId id;
        Qty     qty;
        Price   price;
        std::int32_t prev;   // intra-level FIFO
        std::int32_t next;
        std::uint32_t tag;   // owner tag (e.g. which strategy/participant)
        Side    side;
        bool    live;
    };

    struct Level {
        std::int32_t head{kNil};  // oldest resting order (front of FIFO)
        std::int32_t tail{kNil};  // newest
        std::int64_t total{0};    // aggregate resting qty at this price
    };

public:
    static constexpr Price kNoBid = 0;
    static constexpr Price kNoAsk = static_cast<Price>(NumPriceLevels);

    OrderBook() {
        nodes_.resize(MaxOrders);
        // Thread the free list through the whole pool up front.
        for (std::int32_t i = 0; i < static_cast<std::int32_t>(MaxOrders) - 1; ++i)
            nodes_[i].next = i + 1;
        nodes_[MaxOrders - 1].next = kNil;
        free_head_ = 0;
        levels_.resize(NumPriceLevels);
    }

    Price best_bid() const noexcept { return best_bid_; }
    Price best_ask() const noexcept { return best_ask_; }
    std::int64_t qty_at(Price p) const noexcept { return levels_[p].total; }
    std::uint64_t resting_count() const noexcept { return live_orders_; }

    // Mid price in ticks*2 (so a half-tick spread is representable). Returns -1
    // when the book is one-sided.
    std::int64_t micro_mid_x2() const noexcept {
        if (best_bid_ == kNoBid || best_ask_ == kNoAsk) return -1;
        return static_cast<std::int64_t>(best_bid_) + best_ask_;
    }

    // Add a (possibly marketable) limit order. Crosses against the opposite side
    // FIFO/price-time first, emitting a Trade per fill via on_trade; any residual
    // rests. Returns a handle (>=0) if a residual rested, or kNil if fully filled
    // or rejected. `marketable_only` = true means never rest (market order).
    template <class OnTrade>
    T2T_HOT std::int32_t add(OrderId id, Side side, Price price, Qty qty,
                             std::uint32_t tag, TsNanos trigger_ts,
                             bool marketable_only, OnTrade&& on_trade) noexcept {
        if (side == Side::Buy) {
            // Match up the ask ladder while the incoming buy crosses it. A market
            // order (marketable_only) sweeps regardless of the limit price.
            while (qty > 0 && best_ask_ != kNoAsk && (marketable_only || best_ask_ <= price)) {
                qty = consume_level<Side::Buy>(best_ask_, id, qty, trigger_ts, on_trade);
                if (levels_[best_ask_].head == kNil) advance_best_ask();
            }
            if (qty > 0 && !marketable_only) return rest<Side::Buy>(id, price, qty, tag);
            return kNil;
        } else {
            while (qty > 0 && best_bid_ != kNoBid && (marketable_only || best_bid_ >= price)) {
                qty = consume_level<Side::Sell>(best_bid_, id, qty, trigger_ts, on_trade);
                if (levels_[best_bid_].head == kNil) advance_best_bid();
            }
            if (qty > 0 && !marketable_only) return rest<Side::Sell>(id, price, qty, tag);
            return kNil;
        }
    }

    // Cancel a resting order by the handle returned from add(). O(1): unlink from
    // its level, fix best-of-book if the level emptied, recycle the node.
    bool cancel(std::int32_t handle) noexcept {
        if (handle < 0 || handle >= static_cast<std::int32_t>(MaxOrders)) return false;
        Node& n = nodes_[handle];
        if (!n.live) return false;
        unlink(handle, n);
        const Price p = n.price;
        const Side s = n.side;
        recycle(handle);
        if (levels_[p].head == kNil) {
            if (s == Side::Buy && p == best_bid_) advance_best_bid();
            else if (s == Side::Sell && p == best_ask_) advance_best_ask();
        }
        return true;
    }

    Qty handle_qty(std::int32_t handle) const noexcept {
        return (handle >= 0 && nodes_[handle].live) ? nodes_[handle].qty : 0;
    }

    // Identity-checked ownership. A handle alone is not enough: once an order is
    // filled or cancelled its pool node is recycled and may be reused by an
    // unrelated order, so an owner must confirm the node still carries its id
    // before reading or cancelling it. This closes the node-handle aliasing hole.
    bool owns(std::int32_t handle, OrderId id) const noexcept {
        return handle >= 0 && handle < static_cast<std::int32_t>(MaxOrders) &&
               nodes_[handle].live && nodes_[handle].id == id;
    }

private:
    // Consume resting liquidity at one price level against an aggressor.
    // Aggressor<Buy> hits asks; Aggressor<Sell> hits bids. Returns leftover qty.
    template <Side Aggressor, class OnTrade>
    T2T_ALWAYS_INLINE Qty consume_level(Price lvl_price, OrderId aggr_id, Qty qty,
                                        TsNanos trigger_ts, OnTrade&& on_trade) noexcept {
        Level& lvl = levels_[lvl_price];
        std::int32_t cur = lvl.head;
        while (cur != kNil && qty > 0) {
            Node& r = nodes_[cur];
            const Qty fill = qty < r.qty ? qty : r.qty;
            on_trade(Trade{lvl_price, fill, aggr_id, r.id, Aggressor, trigger_ts});
            r.qty      -= fill;
            qty        -= fill;
            lvl.total  -= fill;
            if (r.qty == 0) {
                const std::int32_t nxt = r.next;
                recycle(cur);
                cur = nxt;
                lvl.head = nxt;
                if (nxt != kNil) nodes_[nxt].prev = kNil; else lvl.tail = kNil;
            }
        }
        return qty;
    }

    template <Side S>
    T2T_ALWAYS_INLINE std::int32_t rest(OrderId id, Price price, Qty qty,
                                        std::uint32_t tag) noexcept {
        const std::int32_t h = alloc();
        if (T2T_UNLIKELY(h == kNil)) return kNil; // pool exhausted -> reject
        Node& n = nodes_[h];
        n.id = id; n.qty = qty; n.price = price; n.tag = tag; n.side = S; n.live = true;
        n.next = kNil;
        Level& lvl = levels_[price];
        n.prev = lvl.tail;
        if (lvl.tail != kNil) nodes_[lvl.tail].next = h; else lvl.head = h;
        lvl.tail = h;
        lvl.total += qty;
        if constexpr (S == Side::Buy) { if (price > best_bid_) best_bid_ = price; }
        else                          { if (price < best_ask_) best_ask_ = price; }
        return h;
    }

    T2T_ALWAYS_INLINE void unlink(std::int32_t h, Node& n) noexcept {
        Level& lvl = levels_[n.price];
        if (n.prev != kNil) nodes_[n.prev].next = n.next; else lvl.head = n.next;
        if (n.next != kNil) nodes_[n.next].prev = n.prev; else lvl.tail = n.prev;
        lvl.total -= n.qty;
    }

    void advance_best_bid() noexcept {
        Price p = best_bid_;
        while (p > kNoBid && levels_[p].head == kNil) --p;
        best_bid_ = (p == 0) ? kNoBid : p;
    }
    void advance_best_ask() noexcept {
        Price p = best_ask_;
        while (p < kNoAsk && levels_[p].head == kNil) ++p;
        best_ask_ = p; // clamps to kNoAsk when nothing rests above
    }

    T2T_ALWAYS_INLINE std::int32_t alloc() noexcept {
        const std::int32_t h = free_head_;
        if (T2T_UNLIKELY(h == kNil)) return kNil;
        free_head_ = nodes_[h].next;
        ++live_orders_;
        return h;
    }
    T2T_ALWAYS_INLINE void recycle(std::int32_t h) noexcept {
        nodes_[h].live = false;
        nodes_[h].next = free_head_;
        free_head_ = h;
        --live_orders_;
    }

    std::vector<Node>  nodes_;
    std::vector<Level> levels_;
    std::int32_t free_head_{kNil};
    std::uint64_t live_orders_{0};
    Price best_bid_{kNoBid};
    Price best_ask_{kNoAsk};
};

} // namespace t2t
