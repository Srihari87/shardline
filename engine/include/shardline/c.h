/* C API for the engine, used by the Go cluster layer through cgo.
 *
 * Conventions: functions return 0 on success, 1 for "not found" (get only)
 * and -1 on error. On error *err (if not NULL) receives a message allocated
 * with malloc; free it, and every buffer returned here, with shardline_free.
 * Keys and values are byte strings with explicit lengths (may contain NUL). */
#ifndef SHARDLINE_C_H_
#define SHARDLINE_C_H_

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct shardline_db shardline_db;

shardline_db* shardline_open(const char* dir, const char* backend, int sync, size_t memtable_bytes,
                         char** err);
void shardline_close(shardline_db* db);
void shardline_free(void* p);

int shardline_put(shardline_db* db, const char* key, size_t klen, const char* val, size_t vlen,
                char** err);
int shardline_delete(shardline_db* db, const char* key, size_t klen, char** err);
int shardline_get(shardline_db* db, const char* key, size_t klen, char** val, size_t* vlen,
                char** err);

/* Live keys in [start, end) (end_len 0 = no upper bound), at most `limit`
 * entries (limit 0 = no limit). *buf holds the entries back to back as
 *   klen u32 little-endian | vlen u32 little-endian | key | value
 * *more is 1 if the limit stopped the scan before the end of the range. */
int shardline_scan(shardline_db* db, const char* start, size_t start_len, const char* end,
                 size_t end_len, size_t limit, char** buf, size_t* buf_len, int* more, char** err);

/* Aggregate over live values in [start, end) whose key starts with prefix.
 * Values are parsed as base-10 int64; values that don't parse are counted in
 * *skipped and left out of sum/min/max. min/max are meaningful if *numeric > 0. */
int shardline_aggregate(shardline_db* db, const char* start, size_t start_len, const char* end,
                      size_t end_len, const char* prefix, size_t prefix_len, uint64_t* count,
                      uint64_t* numeric, uint64_t* skipped, int64_t* sum, int64_t* min,
                      int64_t* max, uint64_t* bytes_scanned, char** err);

/* Engine counters since open (see DBStats in db.h). */
typedef struct shardline_stats {
  uint64_t writes, wal_appends, wal_syncs, flushes, compactions, write_stalls;
  uint64_t user_bytes, flush_bytes, compaction_bytes;
  uint64_t block_cache_hits, block_cache_misses, bloom_skips;
  uint64_t sstables, memtable_entries;
} shardline_stats;

void shardline_get_stats(shardline_db* db, shardline_stats* out);

#ifdef __cplusplus
}
#endif

#endif /* SHARDLINE_C_H_ */
