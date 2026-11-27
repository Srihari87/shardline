#include "uringkv/db.h"

#include <filesystem>
#include <system_error>

namespace uringkv {

Status DB::Open(const Options& options, std::unique_ptr<DB>* out) {
  if (options.dir.empty()) return Status::InvalidArgument("Options::dir is empty");
  std::error_code ec;
  std::filesystem::create_directories(options.dir, ec);
  if (ec) return Status::IOError("create " + options.dir + ": " + ec.message());

  std::unique_ptr<DB> db(new DB());
  db->options_ = options;
  db->io_ = make_backend(options.backend);
  if (db->io_ == nullptr) {
    return Status::NotSupported("I/O backend '" + options.backend +
                                "' is not available on this machine");
  }

  const std::string wal_path = (std::filesystem::path(options.dir) / "wal.log").string();
  Status s = Wal::Open(wal_path, db->io_.get(), &db->wal_);
  if (!s.ok()) return s;

  // Rebuild the memtable from the log.
  s = db->wal_->Replay([&](const WalRecord& r) {
    if (r.type == RecordType::kPut) {
      db->memtable_.insert_or_assign(r.key, r.value);
    } else {
      db->memtable_.insert_or_assign(r.key, std::nullopt);
    }
  });
  if (!s.ok()) return s;

  *out = std::move(db);
  return Status::OK();
}

DB::~DB() = default;

Status DB::Write(RecordType type, std::string_view key, std::string_view value) {
  if (key.empty()) return Status::InvalidArgument("key must not be empty");
  std::lock_guard<std::mutex> lock(mu_);
  // Log first, then apply: a write only becomes visible once it is in the WAL.
  Status s = wal_->Append({WalRecord{type, std::string(key), std::string(value)}}, options_.sync);
  if (!s.ok()) return s;
  if (type == RecordType::kPut) {
    memtable_.insert_or_assign(std::string(key), std::string(value));
  } else {
    memtable_.insert_or_assign(std::string(key), std::nullopt);
  }
  return Status::OK();
}

Status DB::Put(std::string_view key, std::string_view value) {
  return Write(RecordType::kPut, key, value);
}

Status DB::Delete(std::string_view key) { return Write(RecordType::kDelete, key, {}); }

Status DB::Get(std::string_view key, std::string* value) const {
  std::lock_guard<std::mutex> lock(mu_);
  auto it = memtable_.find(key);
  if (it == memtable_.end() || !it->second.has_value()) return Status::NotFound();
  *value = *it->second;
  return Status::OK();
}

size_t DB::live_keys() const {
  std::lock_guard<std::mutex> lock(mu_);
  size_t n = 0;
  for (const auto& [k, v] : memtable_) n += v.has_value() ? 1 : 0;
  return n;
}

uint64_t DB::wal_bytes() const {
  std::lock_guard<std::mutex> lock(mu_);
  return wal_->size_bytes();
}

}  // namespace uringkv
