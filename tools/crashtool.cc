// Helper for chaos/crash_test.sh.
//
//   shardline_crashtool write  DIR BACKEND   write key0, key1, ... forever, with
//                                          sync on, printing "acked N" after
//                                          each write is durable
//   shardline_crashtool verify DIR BACKEND N  check key0..keyN are all present
//                                          with the right values
//
// The script kills the writer with SIGKILL at a random moment, then verifies
// that every write it acknowledged survived. That is the durability promise:
// once Put returns OK (with sync on), the data is not lost.

#include <cstdio>
#include <cstdlib>
#include <string>

#include "shardline/db.h"

namespace {

std::string Value(long i) { return "value-" + std::to_string(i) + "-" + std::string(64, 'x'); }

int Open(const char* dir, const char* backend, std::unique_ptr<shardline::DB>* db) {
  shardline::Options opts;
  opts.dir = dir;
  opts.backend = backend;
  opts.sync = true;
  // small memtable so flushes (SSTable write, WAL rotation) happen every
  // round and sometimes get killed mid-way. Not smaller: without compaction
  // (phase 3) every flush adds a table, and reads and open files grow with
  // the table count across rounds.
  opts.memtable_bytes = 1u << 20;
  const shardline::Status s = shardline::DB::Open(opts, db);
  if (!s.ok()) {
    std::fprintf(stderr, "open: %s\n", s.ToString().c_str());
    return 1;
  }
  return 0;
}

}  // namespace

int main(int argc, char** argv) {
  if (argc >= 4 && std::string(argv[1]) == "write") {
    std::unique_ptr<shardline::DB> db;
    if (Open(argv[2], argv[3], &db) != 0) return 1;
    // recovery is done; the test script starts its kill timer only now
    std::printf("ready\n");
    std::fflush(stdout);
    for (long i = 0;; ++i) {
      const shardline::Status s = db->Put("key" + std::to_string(i), Value(i));
      if (!s.ok()) {
        std::fprintf(stderr, "put %ld: %s\n", i, s.ToString().c_str());
        return 1;
      }
      std::printf("acked %ld\n", i);
      std::fflush(stdout);
    }
  }
  if (argc >= 5 && std::string(argv[1]) == "verify") {
    std::unique_ptr<shardline::DB> db;
    if (Open(argv[2], argv[3], &db) != 0) return 1;
    const long n = std::strtol(argv[4], nullptr, 10);
    std::string v;
    for (long i = 0; i <= n; ++i) {
      const shardline::Status s = db->Get("key" + std::to_string(i), &v);
      if (!s.ok() || v != Value(i)) {
        std::fprintf(stderr, "LOST: key%ld (acked up to %ld): %s\n", i, n,
                     s.ok() ? "wrong value" : s.ToString().c_str());
        return 1;
      }
    }
    size_t live = 0;
    const shardline::Status cs = db->CountLiveKeys(&live);
    if (!cs.ok()) {
      std::fprintf(stderr, "count: %s\n", cs.ToString().c_str());
      return 1;
    }
    std::printf("ok: keys 0..%ld intact (%zu live keys, %zu sstables)\n", n, live,
                db->sstable_count());
    return 0;
  }
  std::fprintf(stderr,
               "usage: shardline_crashtool write DIR BACKEND\n"
               "       shardline_crashtool verify DIR BACKEND LAST_ACKED\n");
  return 2;
}
