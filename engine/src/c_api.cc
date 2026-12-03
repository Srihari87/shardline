#include "shardline/c.h"

#include <charconv>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <memory>
#include <string>

#include "shardline/db.h"

struct shardline_db {
  std::unique_ptr<shardline::DB> db;
};

namespace {

char* CopyOut(const std::string& s) {
  char* p = static_cast<char*>(std::malloc(s.size() + 1));
  if (p == nullptr) return nullptr;
  std::memcpy(p, s.data(), s.size());
  p[s.size()] = '\0';
  return p;
}

int Fail(const shardline::Status& s, char** err) {
  if (err != nullptr) *err = CopyOut(s.ToString());
  return -1;
}

void PutU32(std::string* out, uint32_t v) {
  for (int i = 0; i < 4; ++i) out->push_back(static_cast<char>((v >> (8 * i)) & 0xFF));
}

constexpr size_t kMaxKey = 64u << 10;    // limits enforced at the boundary
constexpr size_t kMaxValue = 16u << 20;

}  // namespace

extern "C" {

shardline_db* shardline_open(const char* dir, const char* backend, int sync, size_t memtable_bytes,
                         char** err) {
  if (dir == nullptr || backend == nullptr) {
    Fail(shardline::Status::InvalidArgument("dir and backend are required"), err);
    return nullptr;
  }
  shardline::Options o;
  o.dir = dir;
  o.backend = backend;
  o.sync = sync != 0;
  if (memtable_bytes > 0) o.memtable_bytes = memtable_bytes;
  auto handle = std::make_unique<shardline_db>();
  const shardline::Status s = shardline::DB::Open(o, &handle->db);
  if (!s.ok()) {
    Fail(s, err);
    return nullptr;
  }
  return handle.release();
}

void shardline_close(shardline_db* db) { delete db; }

void shardline_free(void* p) { std::free(p); }

int shardline_put(shardline_db* db, const char* key, size_t klen, const char* val, size_t vlen,
                char** err) {
  if (klen == 0 || klen > kMaxKey || vlen > kMaxValue) {
    return Fail(shardline::Status::InvalidArgument("key must be 1..64KiB, value at most 16MiB"), err);
  }
  const shardline::Status s = db->db->Put({key, klen}, {val, vlen});
  return s.ok() ? 0 : Fail(s, err);
}

int shardline_delete(shardline_db* db, const char* key, size_t klen, char** err) {
  if (klen == 0 || klen > kMaxKey) return Fail(shardline::Status::InvalidArgument("bad key length"), err);
  const shardline::Status s = db->db->Delete({key, klen});
  return s.ok() ? 0 : Fail(s, err);
}

int shardline_get(shardline_db* db, const char* key, size_t klen, char** val, size_t* vlen,
                char** err) {
  std::string v;
  const shardline::Status s = db->db->Get({key, klen}, &v);
  if (s.IsNotFound()) return 1;
  if (!s.ok()) return Fail(s, err);
  *val = CopyOut(v);
  *vlen = v.size();
  return *val == nullptr ? Fail(shardline::Status::IOError("out of memory"), err) : 0;
}

int shardline_scan(shardline_db* db, const char* start, size_t start_len, const char* end,
                 size_t end_len, size_t limit, char** buf, size_t* buf_len, int* more, char** err) {
  std::string out;
  size_t n = 0;
  *more = 0;
  const shardline::Status s = db->db->Scan({start, start_len}, {end, end_len},
                                         [&](std::string_view k, std::string_view v) {
                                           if (limit > 0 && n == limit) {
                                             *more = 1;
                                             return false;
                                           }
                                           PutU32(&out, static_cast<uint32_t>(k.size()));
                                           PutU32(&out, static_cast<uint32_t>(v.size()));
                                           out.append(k);
                                           out.append(v);
                                           ++n;
                                           return true;
                                         });
  if (!s.ok()) return Fail(s, err);
  *buf = CopyOut(out);
  *buf_len = out.size();
  return *buf == nullptr ? Fail(shardline::Status::IOError("out of memory"), err) : 0;
}

int shardline_aggregate(shardline_db* db, const char* start, size_t start_len, const char* end,
                      size_t end_len, const char* prefix, size_t prefix_len, uint64_t* count,
                      uint64_t* numeric, uint64_t* skipped, int64_t* sum, int64_t* min,
                      int64_t* max, uint64_t* bytes_scanned, char** err) {
  *count = *numeric = *skipped = *bytes_scanned = 0;
  *sum = 0;
  *min = std::numeric_limits<int64_t>::max();
  *max = std::numeric_limits<int64_t>::min();
  const std::string_view pre(prefix, prefix_len);
  bool overflow = false;
  const shardline::Status s = db->db->Scan({start, start_len}, {end, end_len},
                                         [&](std::string_view k, std::string_view v) {
    *bytes_scanned += k.size() + v.size();
    if (k.substr(0, pre.size()) != pre) return true;
    ++*count;
    int64_t x = 0;
    const auto [ptr, ec] = std::from_chars(v.data(), v.data() + v.size(), x);
    if (ec != std::errc() || ptr != v.data() + v.size()) {
      ++*skipped;
      return true;
    }
    ++*numeric;
    if (__builtin_add_overflow(*sum, x, sum)) overflow = true;
    if (x < *min) *min = x;
    if (x > *max) *max = x;
    return true;
  });
  if (!s.ok()) return Fail(s, err);
  if (overflow) return Fail(shardline::Status::InvalidArgument("sum overflows int64"), err);
  return 0;
}

void shardline_get_stats(shardline_db* db, shardline_stats* out) {
  const shardline::DBStats st = db->db->stats();
  out->writes = st.writes;
  out->wal_appends = st.wal_appends;
  out->wal_syncs = st.wal_syncs;
  out->flushes = st.flushes;
  out->compactions = st.compactions;
  out->write_stalls = st.write_stalls;
  out->user_bytes = st.user_bytes;
  out->flush_bytes = st.flush_bytes;
  out->compaction_bytes = st.compaction_bytes;
  out->block_cache_hits = st.block_cache_hits;
  out->block_cache_misses = st.block_cache_misses;
  out->bloom_skips = st.bloom_skips;
  out->sstables = db->db->sstable_count();
  out->memtable_entries = db->db->memtable_entries();
}

}  // extern "C"
