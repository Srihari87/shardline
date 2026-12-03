// What does durability cost per order?
//
//   exchange_bench [--backend pread|io_uring] [--orders N]
//
// Runs the same synthetic order flow three ways and times every accepted
// command:
//   match-only     the Matcher alone, no storage (tick2trade's book)
//   journal        + atomic WriteBatch of command and fills, no fsync
//   journal+fsync  + fdatasync before acknowledging (survives power loss)
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <string>
#include <vector>

#include <unistd.h>

#include "shardline/exchange.h"
#include "shardline/order_gen.h"

using namespace shardline;
using namespace shardline::exchange;
using Clock = std::chrono::steady_clock;

namespace {

void Report(const char* label, std::vector<double>& lat_us, double total_s, size_t fills) {
  std::sort(lat_us.begin(), lat_us.end());
  auto pct = [&](double p) { return lat_us[static_cast<size_t>(p * (lat_us.size() - 1))]; };
  double sum = 0;
  for (double v : lat_us) sum += v;
  std::printf("%-14s %8zu cmds %9.0f cmds/s  mean %8.2f us  p50 %7.2f  p99 %7.2f  p99.9 %8.2f  max %9.2f us  fills %zu\n",
              label, lat_us.size(), lat_us.size() / total_s, sum / lat_us.size(), pct(0.50),
              pct(0.99), pct(0.999), lat_us.back(), fills);
}

}  // namespace

int main(int argc, char** argv) {
  std::string backend = "pread";
  size_t orders = 50000;
  for (int i = 1; i + 1 < argc; i += 2) {
    const std::string a = argv[i];
    if (a == "--backend") backend = argv[i + 1];
    else if (a == "--orders") orders = std::strtoull(argv[i + 1], nullptr, 10);
  }
  std::printf("backend=%s commands=%zu (synthetic flow: limits, markets, cancels)\n",
              backend.c_str(), orders);

  {  // match only
    Matcher m;
    OrderGen gen(1);
    std::vector<double> lat;
    size_t fills = 0;
    uint64_t seq = 0;
    const auto t0 = Clock::now();
    for (size_t i = 0; i < orders; ++i) {
      const Command c = gen.Next();
      Ack ack;
      const auto a = Clock::now();
      const bool ok = m.Apply(c, seq + 1, &ack).ok();
      const auto b = Clock::now();
      if (!ok) continue;
      ++seq;
      fills += ack.fills.size();
      lat.push_back(std::chrono::duration<double, std::micro>(b - a).count());
    }
    Report("match-only", lat, std::chrono::duration<double>(Clock::now() - t0).count(), fills);
  }

  for (bool sync : {false, true}) {
    const auto dir = std::filesystem::temp_directory_path() /
                     ("exchange-bench-" + std::to_string(::getpid()) + (sync ? "-s" : "-n"));
    std::filesystem::remove_all(dir);
    Options opts;
    opts.dir = dir.string();
    opts.backend = backend;
    opts.sync = sync;
    std::unique_ptr<Exchange> ex;
    Status s = Exchange::Open(opts, &ex);
    if (!s.ok()) {
      std::fprintf(stderr, "open: %s\n", s.ToString().c_str());
      return 1;
    }
    OrderGen gen(1);
    std::vector<double> lat;
    size_t fills = 0;
    const size_t n = sync ? std::min<size_t>(orders, 5000) : orders;  // fsync is slow
    const auto t0 = Clock::now();
    for (size_t i = 0; i < n; ++i) {
      const Command c = gen.Next();
      Ack ack;
      const auto a = Clock::now();
      s = ex->Execute(c, &ack);
      const auto b = Clock::now();
      if (s.code() == Status::Code::kIOError || s.code() == Status::Code::kCorruption) {
        std::fprintf(stderr, "execute: %s\n", s.ToString().c_str());
        return 1;
      }
      if (!s.ok()) continue;
      fills += ack.fills.size();
      lat.push_back(std::chrono::duration<double, std::micro>(b - a).count());
    }
    Report(sync ? "journal+fsync" : "journal", lat,
           std::chrono::duration<double>(Clock::now() - t0).count(), fills);
    ex.reset();
    std::filesystem::remove_all(dir);
  }
  return 0;
}
