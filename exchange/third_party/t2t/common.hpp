// common.hpp — core types, portable high-resolution timing, and low-latency hints.
//
// Everything here is header-only and dependency-free so the hot path can be
// fully inlined by the compiler. Types are integer-based on purpose: prices are
// integer ticks and quantities are integer lots, so the matching path never
// touches floating point.
#pragma once

#include <cstdint>
#include <chrono>
#include <atomic>

namespace t2t {

// ---------------------------------------------------------------------------
// Branch prediction + inlining hints. These are advisory; on any compiler that
// doesn't understand them the code still compiles and runs correctly.
// ---------------------------------------------------------------------------
#if defined(__GNUC__) || defined(__clang__)
#  define T2T_LIKELY(x)   __builtin_expect(!!(x), 1)
#  define T2T_UNLIKELY(x) __builtin_expect(!!(x), 0)
#  define T2T_ALWAYS_INLINE inline __attribute__((always_inline))
#  define T2T_HOT __attribute__((hot))
#else
#  define T2T_LIKELY(x)   (x)
#  define T2T_UNLIKELY(x) (x)
#  define T2T_ALWAYS_INLINE inline
#  define T2T_HOT
#endif

// Cache line size. 64 B on x86-64 and on Apple Silicon's L1/L2 line for the
// purposes of false-sharing avoidance. We pad shared, concurrently-written
// fields to this so producer and consumer never fight over the same line.
static constexpr std::size_t kCacheLine = 64;

// ---------------------------------------------------------------------------
// Domain types
// ---------------------------------------------------------------------------
using Price   = std::int32_t;   // price in integer ticks (e.g. 1 tick = $0.01)
using Qty     = std::int32_t;   // quantity in lots
using OrderId = std::uint64_t;  // monotonically increasing id
using SeqNo   = std::uint64_t;  // feed sequence number
using TsNanos = std::uint64_t;  // nanoseconds since steady-clock epoch

enum class Side : std::uint8_t { Buy = 0, Sell = 1 };

T2T_ALWAYS_INLINE constexpr Side opposite(Side s) noexcept {
    return s == Side::Buy ? Side::Sell : Side::Buy;
}

enum class MsgType : std::uint8_t {
    Add    = 0,   // new limit order
    Market = 1,   // marketable order, no resting remainder
    Cancel = 2,   // cancel a resting order by handle
};

// A single market-data / order-entry message. Kept trivially copyable and small
// (fits in one cache line) so it moves through the SPSC ring by value with no
// indirection and no allocation.
struct alignas(kCacheLine) Message {
    TsNanos ingress_ts; // stamped the instant the message is produced
    SeqNo   seq;        // feed sequence number, gap-detectable downstream
    OrderId id;         // order id (for Add/Market) or target id (for Cancel)
    Price   price;      // limit price in ticks (ignored for Market)
    Qty     qty;        // size
    Side    side;
    MsgType type;
    std::uint8_t _pad[6];
};
static_assert(sizeof(Message) == kCacheLine, "Message should be one cache line");

// ---------------------------------------------------------------------------
// Timing. steady_clock maps to clock_gettime(CLOCK_MONOTONIC) on Linux and to
// mach_absolute_time on macOS — both nanosecond-resolution and monotonic, so
// this is a portable, honest tick-to-trade stopwatch. Overhead is ~15-25 ns per
// call; that is measured and reported by the harness so it can be reasoned about.
// ---------------------------------------------------------------------------
T2T_ALWAYS_INLINE TsNanos now_ns() noexcept {
    return static_cast<TsNanos>(
        std::chrono::steady_clock::now().time_since_epoch().count());
}

// Optional x86 timestamp counter, exposed for micro-benchmarking only. Not used
// on the portable hot path (it is not invariant across all cores/frequency
// states without care), but handy to show cycle-level cost on an interview box.
#if defined(__x86_64__) || defined(_M_X64)
#  include <x86intrin.h>
T2T_ALWAYS_INLINE std::uint64_t rdtsc() noexcept { return __rdtsc(); }
#  define T2T_HAVE_RDTSC 1
#else
#  define T2T_HAVE_RDTSC 0
#endif

// Spin hint for busy-wait loops — yields the core's pipeline to a sibling
// hyperthread without going to sleep, which is what a latency-critical spinner
// wants instead of std::this_thread::yield().
T2T_ALWAYS_INLINE void cpu_relax() noexcept {
#if defined(__x86_64__) || defined(_M_X64)
    _mm_pause();
#elif defined(__aarch64__)
    asm volatile("yield" ::: "memory");
#else
    std::atomic_thread_fence(std::memory_order_acquire);
#endif
}

} // namespace t2t
