#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "uringkv/io_backend.h"
#include "uringkv/status.h"

namespace uringkv {

enum class RecordType : uint8_t { kPut = 1, kDelete = 2 };

struct WalRecord {
  RecordType type;
  std::string key;
  std::string value;  // empty for kDelete
};

// Write-ahead log: every change is appended here (and optionally synced)
// before it is applied in memory, so it survives a crash.
//
// On-disk record format (all integers little-endian):
//
//   crc32 : u32   CRC-32 of everything after this field
//   len   : u32   number of bytes after this field
//   type  : u8    1 = put, 2 = delete
//   klen  : u32
//   vlen  : u32
//   key   : klen bytes
//   value : vlen bytes
//
// A crash can leave a partially written record at the end of the file (a torn
// write). Replay stops at the first record that is incomplete or fails its
// checksum, and the log is truncated there so new appends start clean.
class Wal {
 public:
  static Status Open(const std::string& path, IoBackend* io, std::unique_ptr<Wal>* out);
  ~Wal();

  Wal(const Wal&) = delete;
  Wal& operator=(const Wal&) = delete;

  // Call once after Open, before Append. fn is called for each valid record in
  // order. *valid_bytes (optional) is the length of the intact prefix.
  Status Replay(const std::function<void(const WalRecord&)>& fn, uint64_t* valid_bytes = nullptr);

  // Append records as one write (and fsync when sync is true). Either all of
  // them are applied after a crash or the torn tail is dropped on replay.
  Status Append(const std::vector<WalRecord>& records, bool sync);

  uint64_t size_bytes() const { return end_; }

  // Encode a record exactly as it is stored (exposed for tests).
  static void Encode(const WalRecord& record, std::string* dst);

 private:
  Wal(int fd, IoBackend* io) : fd_(fd), io_(io) {}
  int fd_;
  IoBackend* io_;
  uint64_t end_ = 0;
  bool replayed_ = false;
};

}  // namespace uringkv
