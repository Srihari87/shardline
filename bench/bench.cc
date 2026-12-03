// Latency/throughput micro-benchmark for the single-node engine.
//
//   shardline_bench --backend io_uring --ops 100000 --threads 8 --sync 1
//
// Phases, each timed per operation (p50/p99/p99.9/max):
//   put       --ops keys written by --threads writers (group commit shares
//             fsyncs between them when --sync 1)
//   get       every key read back in random order by --threads readers
//   multiget  random batches of 16 keys (block reads batched per table)
//   scan100   range scans of 100 consecutive keys from random start points
// --cache-mb 0 disables the block cache so reads go to the backend.
// --csv prints one machine-readable line per phase (bench/matrix.sh uses it).
// See docs/BENCHMARKING.md for how to get numbers worth reporting.

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <mutex>
#include <numeric>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "shardline/db.h"

namespace {

using Clock = std::chrono::steady_clock;

struct Args {
  std::string backend = "pread";
  std::string dir;
  size_t ops = 100000;
  size_t value_size = 100;
  size_t threads = 1;
  size_t cache_mb = 8;
  bool sync = true;
  bool keep = false;
  bool csv = false;
};

void Usage() {
  std::fprintf(stderr,
               "usage: shardline_bench [--backend NAME] [--ops N] [--value-size BYTES] [--threads N]\n"
               "                     [--sync 0|1] [--cache-mb N] [--dir PATH] [--keep] [--csv]\n");
}

bool Parse(int argc, char** argv, Args* a) {
  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
    auto num = [&](size_t* out) {
      if (i + 1 >= argc) return false;
      *out = std::strtoull(argv[++i], nullptr, 10);
      return true;
    };
    size_t flag = 0;
    if (arg == "--backend" && i + 1 < argc) {
      a->backend = argv[++i];
    } else if (arg == "--dir" && i + 1 < argc) {
      a->dir = argv[++i];
    } else if (arg == "--ops") {
      if (!num(&a->ops)) return false;
    } else if (arg == "--value-size") {
      if (!num(&a->value_size)) return false;
    } else if (arg == "--threads") {
      if (!num(&a->threads)) return false;
    } else if (arg == "--cache-mb") {
      if (!num(&a->cache_mb)) return false;
    } else if (arg == "--sync") {
      if (!num(&flag)) return false;
      a->sync = flag != 0;
    } else if (arg == "--keep") {
      a->keep = true;
    } else if (arg == "--csv") {
      a->csv = true;
    } else {
      return false;
    }
  }
  return a->ops > 0 && a->threads > 0;
}

std::string Key(size_t i) {
  char buf[32];
  std::snprintf(buf, sizeof(buf), "key%016zu", i);
  return buf;
}

void Report(const Args& a, const char* label, std::vector<double>& lat, double total_s) {
  if (lat.empty()) return;
  std::sort(lat.begin(), lat.end());
  auto pct = [&](double p) { return lat[std::min(lat.size() - 1, static_cast<size_t>(p * lat.size()))]; };
  const double mean = std::accumulate(lat.begin(), lat.end(), 0.0) / lat.size();
  if (a.csv) {
    std::printf("%s,%s,%zu,%d,%zu,%.0f,%.2f,%.2f,%.2f\n", a.backend.c_str(), label, a.threads,
                a.sync ? 1 : 0, a.value_size, lat.size() / total_s, pct(0.50), pct(0.99), pct(0.999));
    return;
  }
  std::printf("%-8s %9zu ops %10.0f ops/s   mean %8.2f us  p50 %8.2f  p99 %8.2f  p99.9 %8.2f  max %9.2f us\n",
              label, lat.size(), lat.size() / total_s, mean, pct(0.50), pct(0.99), pct(0.999), lat.back());
}

double Micros(Clock::time_point a, Clock::time_point b) {
  return std::chrono::duration<double, std::micro>(b - a).count();
}

// Runs fn(i) for i in [0, n) split across threads, timing each call. Exits
// if any call fails. Returns the per-call latencies and the wall time.
template <typename Fn>
std::vector<double> Run(size_t threads, size_t n, double* secs, Fn fn) {
  std::atomic<bool> failed{false};
  std::vector<std::vector<double>> local(threads);
  const auto t0 = Clock::now();
  std::vector<std::thread> ts;
  for (size_t t = 0; t < threads; ++t) {
    ts.emplace_back([&, t] {
      for (size_t i = t; i < n && !failed; i += threads) {
        const auto a = Clock::now();
        const bool ok = fn(i);
        local[t].push_back(Micros(a, Clock::now()));
        if (!ok) failed = true;
      }
    });
  }
  for (auto& th : ts) th.join();
  *secs = std::chrono::duration<double>(Clock::now() - t0).count();
  if (failed) {
    std::fprintf(stderr, "benchmark operation failed\n");
    std::exit(1);
  }
  std::vector<double> all;
  for (auto& l : local) all.insert(all.end(), l.begin(), l.end());
  return all;
}

}  // namespace

int main(int argc, char** argv) {
  Args args;
  if (!Parse(argc, argv, &args)) {
    Usage();
    return 2;
  }
  const bool temp_dir = args.dir.empty();
  if (temp_dir) {
    args.dir = (std::filesystem::temp_directory_path() /
                ("shardline-bench-" + std::to_string(std::random_device{}()))).string();
  }
  std::filesystem::remove_all(args.dir);

  shardline::Options opts;
  opts.dir = args.dir;
  opts.backend = args.backend;
  opts.sync = args.sync;
  opts.block_cache_bytes = args.cache_mb << 20;
  std::unique_ptr<shardline::DB> db;
  shardline::Status s = shardline::DB::Open(opts, &db);
  if (!s.ok()) {
    std::fprintf(stderr, "open: %s\n", s.ToString().c_str());
    return 1;
  }
  if (!args.csv) {
    std::printf("backend=%s ops=%zu threads=%zu value=%zuB sync=%d cache=%zuMB\n",
                std::string(db->backend_name()).c_str(), args.ops, args.threads, args.value_size,
                args.sync ? 1 : 0, args.cache_mb);
  }
  const std::string value(args.value_size, 'v');
  double secs = 0;

  auto lat = Run(args.threads, args.ops, &secs, [&](size_t i) { return db->Put(Key(i), value).ok(); });
  Report(args, "put", lat, secs);

  std::vector<size_t> order(args.ops);
  std::iota(order.begin(), order.end(), 0);
  std::shuffle(order.begin(), order.end(), std::mt19937_64(42));
  lat = Run(args.threads, args.ops, &secs, [&](size_t i) {
    std::string out;
    return db->Get(Key(order[i]), &out).ok();
  });
  Report(args, "get", lat, secs);

  constexpr size_t kBatch = 16;
  lat = Run(args.threads, std::max<size_t>(1, args.ops / 100), &secs, [&](size_t i) {
    std::mt19937_64 rng(i);
    std::vector<std::string> owned;
    for (size_t k = 0; k < kBatch; ++k) owned.push_back(Key(rng() % args.ops));
    std::vector<std::string_view> keys(owned.begin(), owned.end());
    std::vector<std::optional<std::string>> got;
    if (!db->MultiGet(keys, &got).ok()) return false;
    return std::all_of(got.begin(), got.end(), [](const auto& v) { return v.has_value(); });
  });
  Report(args, "multiget", lat, secs);

  constexpr size_t kLen = 100;
  lat = Run(args.threads, std::max<size_t>(1, args.ops / kLen), &secs, [&](size_t i) {
    std::mt19937_64 rng(i + 7);
    const size_t start = args.ops > kLen ? rng() % (args.ops - kLen) : 0;
    size_t seen = 0;
    const bool ok = db->Scan(Key(start), "", [&](std::string_view, std::string_view) {
      return ++seen < kLen;
    }).ok();
    return ok && seen == std::min(kLen, args.ops);
  });
  Report(args, "scan100", lat, secs);

  if (!args.csv) {
    const shardline::DBStats st = db->stats();
    std::printf("writes=%llu wal_appends=%llu wal_syncs=%llu flushes=%llu sstables=%zu "
                "cache_hits=%llu cache_misses=%llu\n",
                static_cast<unsigned long long>(st.writes),
                static_cast<unsigned long long>(st.wal_appends),
                static_cast<unsigned long long>(st.wal_syncs),
                static_cast<unsigned long long>(st.flushes), db->sstable_count(),
                static_cast<unsigned long long>(st.block_cache_hits),
                static_cast<unsigned long long>(st.block_cache_misses));
  }
  db.reset();
  if (temp_dir && !args.keep) std::filesystem::remove_all(args.dir);
  return 0;
}
