#include "uringkv/db.h"

#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <filesystem>
#include <queue>
#include <system_error>

#include "coding.h"

namespace uringkv {
namespace {

namespace fs = std::filesystem;

// Rough memory cost of one memtable entry (map node + strings).
constexpr size_t kEntryOverhead = 64;

// Parses "<prefix><digits><suffix>" and returns the number.
std::optional<uint64_t> ParseNumber(const std::string& name, std::string_view prefix,
                                    std::string_view suffix) {
  if (name.size() <= prefix.size() + suffix.size()) return std::nullopt;
  if (name.compare(0, prefix.size(), prefix) != 0) return std::nullopt;
  if (name.compare(name.size() - suffix.size(), suffix.size(), suffix) != 0) return std::nullopt;
  const std::string digits = name.substr(prefix.size(), name.size() - prefix.size() - suffix.size());
  if (digits.empty() || !std::all_of(digits.begin(), digits.end(), [](unsigned char c) { return c >= '0' && c <= '9'; })) return std::nullopt;
  return std::stoull(digits);
}

// Batch record value: count u32, then per op: type u8 | klen u32 | vlen u32 | key | value
std::string EncodeBatch(const std::vector<WalRecord>& ops) {
  std::string out;
  coding::PutU32(&out, static_cast<uint32_t>(ops.size()));
  for (const WalRecord& op : ops) {
    out.push_back(static_cast<char>(op.type));
    coding::PutU32(&out, static_cast<uint32_t>(op.key.size()));
    coding::PutU32(&out, static_cast<uint32_t>(op.value.size()));
    out += op.key;
    out += op.value;
  }
  return out;
}

bool DecodeBatch(std::string_view in, std::vector<WalRecord>* ops) {
  if (in.size() < 4) return false;
  const uint32_t count = coding::GetU32(in.data());
  size_t pos = 4;
  ops->clear();
  for (uint32_t i = 0; i < count; ++i) {
    if (in.size() - pos < 9) return false;
    const auto type = static_cast<RecordType>(static_cast<unsigned char>(in[pos]));
    const uint32_t klen = coding::GetU32(in.data() + pos + 1);
    const uint32_t vlen = coding::GetU32(in.data() + pos + 5);
    pos += 9;
    if ((type != RecordType::kPut && type != RecordType::kDelete) ||
        in.size() - pos < static_cast<uint64_t>(klen) + vlen) {
      return false;
    }
    ops->push_back({type, std::string(in.substr(pos, klen)), std::string(in.substr(pos + klen, vlen))});
    pos += klen + vlen;
  }
  return pos == in.size();
}

// fsync a directory so that file creations, renames and deletions in it are
// durable, not just the file contents.
Status SyncDir(const std::string& dir) {
  const int fd = ::open(dir.c_str(), O_RDONLY | O_CLOEXEC);
  if (fd < 0) return Status::FromErrno("open dir " + dir, errno);
  const int rc = ::fsync(fd);
  const int err = errno;
  ::close(fd);
  return rc == 0 ? Status::OK() : Status::FromErrno("fsync dir " + dir, err);
}

}  // namespace

std::string DB::WalPath(uint64_t number) const {
  char name[32];
  std::snprintf(name, sizeof(name), "wal-%06llu.log", static_cast<unsigned long long>(number));
  return (fs::path(options_.dir) / name).string();
}

std::string DB::SstPath(uint64_t number) const {
  char name[32];
  std::snprintf(name, sizeof(name), "%06llu.sst", static_cast<unsigned long long>(number));
  return (fs::path(options_.dir) / name).string();
}

Status DB::Open(const Options& options, std::unique_ptr<DB>* out) {
  if (options.dir.empty()) return Status::InvalidArgument("Options::dir is empty");
  if (options.memtable_bytes == 0) return Status::InvalidArgument("memtable_bytes must be > 0");
  std::error_code ec;
  fs::create_directories(options.dir, ec);
  if (ec) return Status::IOError("create " + options.dir + ": " + ec.message());

  std::unique_ptr<DB> db(new DB());
  db->options_ = options;
  db->io_ = make_backend(options.backend);
  if (db->io_ == nullptr) {
    return Status::NotSupported("I/O backend '" + options.backend +
                                "' is not available on this machine");
  }
  Status s = db->Recover();
  if (!s.ok()) return s;
  *out = std::move(db);
  return Status::OK();
}

// Rebuild state from the directory:
//  - delete *.tmp files (an SSTable whose flush never finished)
//  - open every SSTable, newest first
//  - replay every WAL into the memtable, oldest first. Several WALs means a
//    crash happened during a flush after the new log was created; their data
//    is the same as or newer than what the SSTables hold, so replaying them
//    in order is always correct. All but the newest are deleted at the next
//    flush.
Status DB::Recover() {
  std::vector<uint64_t> wals, ssts;
  std::error_code ec;
  for (const auto& entry : fs::directory_iterator(options_.dir, ec)) {
    const std::string name = entry.path().filename().string();
    if (name.size() > 4 && name.compare(name.size() - 4, 4, ".tmp") == 0) {
      fs::remove(entry.path(), ec);
      continue;
    }
    if (auto n = ParseNumber(name, "wal-", ".log")) wals.push_back(*n);
    else if (auto m = ParseNumber(name, "", ".sst")) ssts.push_back(*m);
  }
  if (ec) return Status::IOError("list " + options_.dir + ": " + ec.message());

  uint64_t max_number = 0;
  for (uint64_t n : wals) max_number = std::max(max_number, n);
  for (uint64_t n : ssts) max_number = std::max(max_number, n);
  next_number_ = max_number + 1;

  std::sort(ssts.begin(), ssts.end(), std::greater<>());
  for (uint64_t n : ssts) {
    Table t{n, nullptr};
    Status s = SstReader::Open(SstPath(n), io_.get(), &t.reader);
    if (!s.ok()) return s;
    tables_.push_back(std::move(t));
  }

  Status batch_status;
  std::vector<WalRecord> batch_ops;
  auto apply = [&](const WalRecord& r) {
    if (r.type != RecordType::kBatch) {
      ApplyToMemtable(r);
    } else if (DecodeBatch(r.value, &batch_ops)) {
      for (const WalRecord& op : batch_ops) ApplyToMemtable(op);
    } else if (batch_status.ok()) {
      // the checksum matched, so this is a bug or deliberate damage, not a torn write
      batch_status = Status::Corruption("wal: malformed batch record");
    }
  };

  std::sort(wals.begin(), wals.end());
  for (size_t i = 0; i < wals.size(); ++i) {
    std::unique_ptr<Wal> wal;
    Status s = Wal::Open(WalPath(wals[i]), io_.get(), &wal);
    if (!s.ok()) return s;
    s = wal->Replay(apply);
    if (!s.ok()) return s;
    if (!batch_status.ok()) return batch_status;
    if (i + 1 < wals.size()) {
      old_wals_.push_back(wals[i]);  // closed now, deleted at the next flush
    } else {
      wal_ = std::move(wal);  // keep appending to the newest log
      wal_number_ = wals[i];
    }
  }

  if (wal_ == nullptr) {  // fresh database
    wal_number_ = next_number_++;
    Status s = Wal::Open(WalPath(wal_number_), io_.get(), &wal_);
    if (!s.ok()) return s;
    s = wal_->Replay([](const WalRecord&) {});
    if (!s.ok()) return s;
    s = SyncDir(options_.dir);
    if (!s.ok()) return s;
  }
  return Status::OK();
}

DB::~DB() = default;

// Flush steps, in an order where a crash at any point leaves a directory
// that Recover() turns back into the right data:
//  1. write the memtable to N.sst.tmp and fsync it
//  2. rename it to N.sst and fsync the directory      (now durable)
//  3. create wal-M.log for new writes, fsync the directory
//  4. open the new SSTable for reads
//  5. delete every older WAL (their data is in SSTables now), clear the memtable
Status DB::FlushLocked() {
  if (memtable_.empty() && old_wals_.empty()) return Status::OK();

  if (!memtable_.empty()) {
    const uint64_t sst_number = next_number_++;
    const std::string path = SstPath(sst_number);
    const std::string tmp = path + ".tmp";
    {
      std::unique_ptr<SstWriter> writer;
      SstOptions sst_options;
      sst_options.block_size = options_.block_size;
      Status s = SstWriter::Create(tmp, io_.get(), sst_options, &writer);
      if (!s.ok()) return s;
      for (const auto& [key, value] : memtable_) {
        s = writer->Add(key, value ? std::optional<std::string_view>(*value) : std::nullopt);
        if (!s.ok()) return s;
      }
      s = writer->Finish();  // fsyncs and closes the file
      if (!s.ok()) return s;
    }
    std::error_code ec;
    fs::rename(tmp, path, ec);
    if (ec) return Status::IOError("rename " + tmp + ": " + ec.message());
    Status s = SyncDir(options_.dir);
    if (!s.ok()) return s;

    Table table{sst_number, nullptr};
    s = SstReader::Open(path, io_.get(), &table.reader);
    if (!s.ok()) return s;
    tables_.insert(tables_.begin(), std::move(table));
  }

  // Start a new log, then retire the old ones.
  const uint64_t new_wal = next_number_++;
  std::unique_ptr<Wal> wal;
  Status s = Wal::Open(WalPath(new_wal), io_.get(), &wal);
  if (!s.ok()) return s;
  s = wal->Replay([](const WalRecord&) {});
  if (!s.ok()) return s;
  s = SyncDir(options_.dir);
  if (!s.ok()) return s;

  std::vector<uint64_t> retire = old_wals_;
  retire.push_back(wal_number_);
  wal_ = std::move(wal);
  wal_number_ = new_wal;
  old_wals_.clear();
  memtable_.clear();
  memtable_bytes_ = 0;

  for (uint64_t n : retire) {
    std::error_code ec;
    fs::remove(WalPath(n), ec);
    if (ec) return Status::IOError("delete " + WalPath(n) + ": " + ec.message());
  }
  return SyncDir(options_.dir);
}

Status DB::Flush() {
  std::lock_guard<std::mutex> lock(mu_);
  return FlushLocked();
}

void DB::ApplyToMemtable(const WalRecord& op) {
  if (op.type == RecordType::kPut) {
    memtable_.insert_or_assign(op.key, op.value);
  } else {
    memtable_.insert_or_assign(op.key, std::nullopt);
  }
  memtable_bytes_ += op.key.size() + op.value.size() + kEntryOverhead;
}

Status DB::Write(const WriteBatch& batch) {
  if (batch.empty()) return Status::OK();
  for (const WalRecord& op : batch.ops_) {
    if (op.key.empty()) return Status::InvalidArgument("key must not be empty");
  }
  std::lock_guard<std::mutex> lock(mu_);
  // Log first, then apply: a write only becomes visible once it is in the WAL.
  // A single op is logged as a plain record; several as one kBatch record.
  Status s = batch.ops_.size() == 1
                 ? wal_->Append(batch.ops_, options_.sync)
                 : wal_->Append({WalRecord{RecordType::kBatch, "", EncodeBatch(batch.ops_)}},
                                options_.sync);
  if (!s.ok()) return s;
  for (const WalRecord& op : batch.ops_) ApplyToMemtable(op);
  if (memtable_bytes_ >= options_.memtable_bytes) return FlushLocked();
  return Status::OK();
}

Status DB::Put(std::string_view key, std::string_view value) {
  WriteBatch b;
  b.Put(key, value);
  return Write(b);
}

Status DB::Delete(std::string_view key) {
  WriteBatch b;
  b.Delete(key);
  return Write(b);
}

Status DB::Get(std::string_view key, std::string* value) const {
  std::lock_guard<std::mutex> lock(mu_);
  if (auto it = memtable_.find(key); it != memtable_.end()) {
    if (!it->second.has_value()) return Status::NotFound();  // deleted
    *value = *it->second;
    return Status::OK();
  }
  SstLookup found;
  for (const Table& t : tables_) {  // newest first
    Status s = t.reader->Get(key, &found);
    if (!s.ok()) return s;
    if (found.state == SstLookup::State::kFound) {
      *value = std::move(found.value);
      return Status::OK();
    }
    if (found.state == SstLookup::State::kDeleted) return Status::NotFound();
  }
  return Status::NotFound();
}

// K-way merge over the memtable and every SSTable. A min-heap orders the
// sources by their current key, and on equal keys by age (0 = memtable,
// then newest table to oldest), so the first source popped for a key holds
// its newest version. Older versions of that key are then skipped.
Status DB::Scan(std::string_view start, std::string_view end, const ScanFn& fn) const {
  std::lock_guard<std::mutex> lock(mu_);

  struct Source {
    // memtable cursor (age 0) ...
    decltype(memtable_)::const_iterator mem, mem_end;
    // ... or an SSTable cursor (age >= 1)
    std::unique_ptr<SstReader::Iterator> sst;

    bool Valid() const { return sst ? sst->Valid() : mem != mem_end; }
    std::string_view key() const { return sst ? sst->key() : std::string_view(mem->first); }
    std::optional<std::string_view> value() const {
      if (sst) return sst->value();
      if (!mem->second) return std::nullopt;
      return std::string_view(*mem->second);
    }
    Status Next() {
      if (sst) return sst->Next();
      ++mem;
      return Status::OK();
    }
  };

  std::vector<Source> sources(tables_.size() + 1);
  sources[0].mem = memtable_.lower_bound(start);
  sources[0].mem_end = memtable_.end();
  for (size_t i = 0; i < tables_.size(); ++i) {  // tables_ is newest first
    sources[i + 1].sst = tables_[i].reader->NewIterator();
    Status s = sources[i + 1].sst->Seek(start);
    if (!s.ok()) return s;
  }

  // priority_queue keeps the largest on top, so "after" means lower priority.
  auto after = [&](size_t a, size_t b) {
    const int c = sources[a].key().compare(sources[b].key());
    return c != 0 ? c > 0 : a > b;
  };
  std::priority_queue<size_t, std::vector<size_t>, decltype(after)> heap(after);
  for (size_t i = 0; i < sources.size(); ++i) {
    if (sources[i].Valid()) heap.push(i);
  }

  std::string current;
  while (!heap.empty()) {
    const size_t i = heap.top();
    heap.pop();
    const std::string_view key = sources[i].key();
    if (!end.empty() && key >= end) break;
    if (const auto value = sources[i].value(); value.has_value()) {
      if (!fn(key, *value)) return Status::OK();
    }
    current.assign(key);  // advancing an SSTable cursor invalidates key

    // Advance this source and every older one sitting on the same key.
    Status s = sources[i].Next();
    if (!s.ok()) return s;
    if (sources[i].Valid()) heap.push(i);
    while (!heap.empty() && sources[heap.top()].key() == current) {
      const size_t j = heap.top();
      heap.pop();
      s = sources[j].Next();
      if (!s.ok()) return s;
      if (sources[j].Valid()) heap.push(j);
    }
  }
  return Status::OK();
}

Status DB::CountLiveKeys(size_t* count) const {
  std::lock_guard<std::mutex> lock(mu_);
  std::map<std::string, bool, std::less<>> live;  // key -> not deleted
  for (auto it = tables_.rbegin(); it != tables_.rend(); ++it) {  // oldest first
    Status s = it->reader->ForEach([&](std::string_view k, std::optional<std::string_view> v) {
      live.insert_or_assign(std::string(k), v.has_value());
    });
    if (!s.ok()) return s;
  }
  for (const auto& [k, v] : memtable_) live.insert_or_assign(k, v.has_value());
  *count = static_cast<size_t>(std::count_if(live.begin(), live.end(),
                                             [](const auto& kv) { return kv.second; }));
  return Status::OK();
}

size_t DB::sstable_count() const {
  std::lock_guard<std::mutex> lock(mu_);
  return tables_.size();
}

size_t DB::memtable_entries() const {
  std::lock_guard<std::mutex> lock(mu_);
  return memtable_.size();
}

uint64_t DB::wal_bytes() const {
  std::lock_guard<std::mutex> lock(mu_);
  return wal_->size_bytes();
}

}  // namespace uringkv
