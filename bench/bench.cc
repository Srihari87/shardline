// Latency/throughput micro-benchmark for the single-node engine.
//
//   uringkv_bench --backend io_uring --ops 100000 --value-size 100 --sync 1
//
// Writes --ops keys, reads them back in random order, then runs range scans
// of 100 keys from random start points, timing every operation and printing throughput and p50/p99/p99.9/max latency. See
// docs/BENCHMARKING.md for how to get numbers worth reporting.

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <numeric>
#include <random>
#include <string>
#include <vector>

#include "uringkv/db.h"

namespace {

struct Args {
  std::string backend = "pread";
  std::string dir;
  size_t ops = 100000;
  size_t value_size = 100;
  bool sync = true;
  bool keep = false;
};

void Usage() {
  std::fprintf(stderr,
               "usage: uringkv_bench [--backend pread|io_uring] [--ops N] [--value-size BYTES]\n"
               "                     [--sync 0|1] [--dir PATH] [--keep]\n");
}

bool Parse(int argc, char** argv, Args* a) {
  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
    auto next = [&]() -> const char* { return i + 1 < argc ? argv[++i] : nullptr; };
    if (arg == "--backend") {
      const char* v = next();
      if (!v) return false;
      a->backend = v;
    } else if (arg == "--ops") {
      const char* v = next();
      if (!v) return false;
      a->ops = std::strtoull(v, nullptr, 10);
    } else if (arg == "--value-size") {
      const char* v = next();
      if (!v) return false;
      a->value_size = std::strtoull(v, nullptr, 10);
    } else if (arg == "--sync") {
      const char* v = next();
      if (!v) return false;
      a->sync = std::string(v) != "0";
    } else if (arg == "--dir") {
      const char* v = next();
      if (!v) return false;
      a->dir = v;
    } else if (arg == "--keep") {
      a->keep = true;
    } else {
      return false;
    }
  }
  return a->ops > 0;
}

void Report(const char* label, std::vector<double>& lat_us, double total_s) {
  std::sort(lat_us.begin(), lat_us.end());
  auto pct = [&](double p) {
    const size_t idx = std::min(lat_us.size() - 1, static_cast<size_t>(p * lat_us.size()));
    return lat_us[idx];
  };
  const double mean = std::accumulate(lat_us.begin(), lat_us.end(), 0.0) / lat_us.size();
  std::printf("%-7s %9zu ops  %10.0f ops/s   mean %8.2f us  p50 %8.2f  p99 %8.2f  p99.9 %8.2f  max %9.2f us\n",
              label, lat_us.size(), lat_us.size() / total_s, mean, pct(0.50), pct(0.99), pct(0.999),
              lat_us.back());
}

std::string Key(size_t i) {
  char buf[32];
  std::snprintf(buf, sizeof(buf), "key%016zu", i);
  return buf;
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
                ("uringkv-bench-" + std::to_string(std::random_device{}())))
                   .string();
  }
  std::filesystem::remove_all(args.dir);

  uringkv::Options opts;
  opts.dir = args.dir;
  opts.backend = args.backend;
  opts.sync = args.sync;
  std::unique_ptr<uringkv::DB> db;
  uringkv::Status s = uringkv::DB::Open(opts, &db);
  if (!s.ok()) {
    std::fprintf(stderr, "open: %s\n", s.ToString().c_str());
    return 1;
  }

  std::printf("backend=%s ops=%zu value=%zuB sync=%d dir=%s\n", std::string(db->backend_name()).c_str(),
              args.ops, args.value_size, args.sync ? 1 : 0, args.dir.c_str());

  using Clock = std::chrono::steady_clock;
  const std::string value(args.value_size, 'v');
  std::vector<double> lat;
  lat.reserve(args.ops);

  auto t0 = Clock::now();
  for (size_t i = 0; i < args.ops; ++i) {
    const auto a = Clock::now();
    s = db->Put(Key(i), value);
    const auto b = Clock::now();
    if (!s.ok()) {
      std::fprintf(stderr, "put: %s\n", s.ToString().c_str());
      return 1;
    }
    lat.push_back(std::chrono::duration<double, std::micro>(b - a).count());
  }
  Report("put", lat, std::chrono::duration<double>(Clock::now() - t0).count());

  std::vector<size_t> order(args.ops);
  std::iota(order.begin(), order.end(), 0);
  std::shuffle(order.begin(), order.end(), std::mt19937_64(42));
  lat.clear();
  std::string out;
  t0 = Clock::now();
  for (size_t i : order) {
    const auto a = Clock::now();
    s = db->Get(Key(i), &out);
    const auto b = Clock::now();
    if (!s.ok()) {
      std::fprintf(stderr, "get %zu: %s\n", i, s.ToString().c_str());
      return 1;
    }
    lat.push_back(std::chrono::duration<double, std::micro>(b - a).count());
  }
  Report("get", lat, std::chrono::duration<double>(Clock::now() - t0).count());

  // Range scans of 100 consecutive keys from random start points.
  constexpr size_t kScanLen = 100;
  const size_t scans = std::max<size_t>(1, args.ops / kScanLen);
  std::mt19937_64 rng(7);
  lat.clear();
  t0 = Clock::now();
  for (size_t n = 0; n < scans; ++n) {
    const size_t start = args.ops > kScanLen ? rng() % (args.ops - kScanLen) : 0;
    size_t seen = 0;
    const auto a = Clock::now();
    s = db->Scan(Key(start), "", [&](std::string_view, std::string_view) {
      return ++seen < kScanLen;
    });
    const auto b = Clock::now();
    if (!s.ok() || seen != std::min(kScanLen, args.ops)) {
      std::fprintf(stderr, "scan %zu: %s (saw %zu keys)\n", start, s.ToString().c_str(), seen);
      return 1;
    }
    lat.push_back(std::chrono::duration<double, std::micro>(b - a).count());
  }
  Report("scan100", lat, std::chrono::duration<double>(Clock::now() - t0).count());
  std::printf("wal=%.1f MiB sstables=%zu\n", db->wal_bytes() / (1024.0 * 1024.0),
              db->sstable_count());

  db.reset();
  if (temp_dir && !args.keep) std::filesystem::remove_all(args.dir);
  return 0;
}
