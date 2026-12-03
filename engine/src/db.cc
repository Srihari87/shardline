#include "shardline/db.h"

#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cinttypes>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <set>
#include <sstream>
#include <system_error>

#include "coding.h"
#include "shardline/crc32.h"

namespace shardline {
namespace {

namespace fs = std::filesystem;

// Rough memory cost of one memtable entry (map node + strings).
constexpr size_t kEntryOverhead = 64;
constexpr const char* kManifest = "MANIFEST";
constexpr size_t kScanChunk = 256;  // memtable entries copied per lock hold

// Parses "<prefix><digits><suffix>" and returns the number. At most 18
// digits, so a stray file name can never overflow (or throw).
std::optional<uint64_t> ParseNumber(const std::string& name, std::string_view prefix,
                                    std::string_view suffix) {
  if (name.size() <= prefix.size() + suffix.size()) return std::nullopt;
  if (name.compare(0, prefix.size(), prefix) != 0) return std::nullopt;
  if (name.compare(name.size() - suffix.size(), suffix.size(), suffix) != 0) return std::nullopt;
  const std::string_view digits(name.data() + prefix.size(),
                                name.size() - prefix.size() - suffix.size());
  if (digits.empty() || digits.size() > 18) return std::nullopt;
  uint64_t n = 0;
  for (char c : digits) {
    if (c < '0' || c > '9') return std::nullopt;
    n = n * 10 + static_cast<uint64_t>(c - '0');
  }
  return n;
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
    if ((type != RecordType::kPut && type != RecordType::kDelete) || klen == 0 ||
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

// ── MANIFEST ────────────────────────────────────────────────────────────────
//
//   shardline-manifest 1
//   next <next file number>
//   log <oldest WAL still needed>
//   table <number> <size>        one line per live SSTable, newest first
//   crc <crc32 of every byte above, 8 hex digits>
//
// Written to MANIFEST.tmp, fsynced, renamed over MANIFEST, directory fsynced:
// a crash leaves either the old or the new manifest, never a mix.

struct ManifestData {
  uint64_t next = 1;
  uint64_t log = 0;
  std::vector<std::pair<uint64_t, uint64_t>> tables;  // (number, size), newest first
};

std::string EncodeManifest(const ManifestData& m) {
  std::string body = "shardline-manifest 1\n";
  body += "next " + std::to_string(m.next) + "\n";
  body += "log " + std::to_string(m.log) + "\n";
  for (const auto& [n, size] : m.tables) {
    body += "table " + std::to_string(n) + " " + std::to_string(size) + "\n";
  }
  char crc[16];
  std::snprintf(crc, sizeof(crc), "%08" PRIx32, crc32(body.data(), body.size()));
  return body + "crc " + crc + "\n";
}

bool ParseU64(std::string_view s, uint64_t* out) {
  if (s.empty() || s.size() > 18) return false;
  uint64_t v = 0;
  for (char c : s) {
    if (c < '0' || c > '9') return false;
    v = v * 10 + static_cast<uint64_t>(c - '0');
  }
  *out = v;
  return true;
}

Status DecodeManifest(const std::string& text, ManifestData* m) {
  const size_t crc_pos = text.rfind("crc ");
  if (crc_pos == std::string::npos || text.size() != crc_pos + 4 + 8 + 1 || text.back() != '\n') {
    return Status::Corruption("manifest: missing or malformed checksum line");
  }
  char want[16];
  std::snprintf(want, sizeof(want), "%08" PRIx32, crc32(text.data(), crc_pos));
  if (text.compare(crc_pos + 4, 8, want) != 0) return Status::Corruption("manifest: checksum mismatch");

  std::istringstream in(text.substr(0, crc_pos));
  std::string line;
  if (!std::getline(in, line) || line != "shardline-manifest 1") {
    return Status::Corruption("manifest: unknown header");
  }
  bool have_next = false, have_log = false;
  std::set<uint64_t> seen;
  while (std::getline(in, line)) {
    std::istringstream f(line);
    std::string tag, a, b, extra;
    f >> tag >> a;
    if (tag == "next" && ParseU64(a, &m->next) && !(f >> extra)) {
      have_next = true;
    } else if (tag == "log" && ParseU64(a, &m->log) && !(f >> extra)) {
      have_log = true;
    } else if (tag == "table") {
      uint64_t n = 0, size = 0;
      if (!(f >> b) || !ParseU64(a, &n) || !ParseU64(b, &size) || (f >> extra) ||
          !seen.insert(n).second) {
        return Status::Corruption("manifest: bad table line '" + line + "'");
      }
      m->tables.emplace_back(n, size);
    } else {
      return Status::Corruption("manifest: bad line '" + line + "'");
    }
  }
  if (!have_next || !have_log) return Status::Corruption("manifest: missing next/log");
  return Status::OK();
}

// ── cursors for scans and compaction ────────────────────────────────────────

class Cursor {
 public:
  virtual ~Cursor() = default;
  virtual bool Valid() const = 0;
  virtual std::string_view key() const = 0;
  virtual std::optional<std::string_view> value() const = 0;  // nullopt = tombstone
  virtual Status Next() = 0;
};

class SstCursor final : public Cursor {
 public:
  SstCursor(const SstReader* r, std::string_view start) : it_(r) { status_ = it_.Seek(start); }
  Status status() const { return status_; }
  bool Valid() const override { return it_.Valid(); }
  std::string_view key() const override { return it_.key(); }
  std::optional<std::string_view> value() const override { return it_.value(); }
  Status Next() override { return it_.Next(); }

 private:
  SstReader::Iterator it_;
  Status status_;
};

// Over an immutable memtable (no lock needed): the newest version of each
// key. Every version in it predates the scan, since it was frozen before.
template <typename Map, typename Lookup>
class MapCursor final : public Cursor {
 public:
  MapCursor(std::shared_ptr<const Map> m, std::string_view start)
      : m_(std::move(m)), it_(m_->lower_bound(Lookup{start, UINT64_MAX})) {}
  bool Valid() const override { return it_ != m_->end(); }
  std::string_view key() const override { return it_->first.key; }
  std::optional<std::string_view> value() const override {
    if (!it_->second) return std::nullopt;
    return std::string_view(*it_->second);
  }
  Status Next() override {
    const std::string& key = it_->first.key;
    auto next = it_;
    while (next != m_->end() && next->first.key == key) ++next;  // older versions
    it_ = next;
    return Status::OK();
  }

 private:
  std::shared_ptr<const Map> m_;
  typename Map::const_iterator it_;
};

// Over the active memtable, which writers keep changing: copies kScanChunk
// keys at a time while holding the DB lock, taking for each key the newest
// version with a sequence number <= snapshot. Writes made after the scan
// started have higher sequence numbers and are skipped, and since nothing is
// ever overwritten in place, the versions the scan needs are still there.
template <typename Map, typename Lookup>
class ChunkedMemCursor final : public Cursor {
 public:
  ChunkedMemCursor(std::shared_ptr<Map> m, std::mutex* mu, std::string_view start, uint64_t snapshot)
      : m_(std::move(m)), mu_(mu), snapshot_(snapshot) {
    Refill(start, /*inclusive=*/true);
  }
  bool Valid() const override { return pos_ < buf_.size(); }
  std::string_view key() const override { return buf_[pos_].first; }
  std::optional<std::string_view> value() const override {
    if (!buf_[pos_].second) return std::nullopt;
    return std::string_view(*buf_[pos_].second);
  }
  Status Next() override {
    if (++pos_ < buf_.size()) return Status::OK();
    if (!exhausted_) {
      const std::string last = buf_.back().first;
      Refill(last, /*inclusive=*/false);
    }
    return Status::OK();
  }

 private:
  void Refill(std::string_view from, bool inclusive) {
    buf_.clear();
    buf_.reserve(kScanChunk);  // no reallocation below: `taken` points into buf_
    pos_ = 0;
    std::lock_guard<std::mutex> lock(*mu_);
    // inclusive: every version of `from`; otherwise start after all of them
    auto it = inclusive ? m_->lower_bound(Lookup{from, UINT64_MAX}) : m_->upper_bound(Lookup{from, 0});
    std::string_view taken;  // key already emitted (older versions follow it)
    for (; it != m_->end(); ++it) {
      if (it->first.seq > snapshot_) continue;  // written after the scan began
      if (!buf_.empty() && it->first.key == taken) continue;
      if (buf_.size() == kScanChunk) return;
      buf_.emplace_back(it->first.key, it->second);
      taken = buf_.back().first;
    }
    exhausted_ = true;
  }

  std::shared_ptr<Map> m_;
  std::mutex* mu_;
  uint64_t snapshot_;
  std::vector<std::pair<std::string, std::optional<std::string>>> buf_;
  size_t pos_ = 0;
  bool exhausted_ = false;
};

// K-way merge of cursors ordered by age (index 0 = newest). Positioned on
// the newest version of the smallest key; Next() skips that key's older
// versions. A min-heap orders cursors by (key, age).
class MergingCursor {
 public:
  explicit MergingCursor(std::vector<std::unique_ptr<Cursor>> srcs) : srcs_(std::move(srcs)) {
    for (size_t i = 0; i < srcs_.size(); ++i) {
      if (srcs_[i]->Valid()) heap_.push_back(i);
    }
    std::make_heap(heap_.begin(), heap_.end(), After());
  }
  bool Valid() const { return !heap_.empty(); }
  std::string_view key() const { return srcs_[heap_.front()]->key(); }
  std::optional<std::string_view> value() const { return srcs_[heap_.front()]->value(); }
  Status Next() {
    current_.assign(key());  // advancing a cursor invalidates its key
    while (!heap_.empty() && srcs_[heap_.front()]->key() == current_) {
      std::pop_heap(heap_.begin(), heap_.end(), After());
      const size_t i = heap_.back();
      heap_.pop_back();
      Status s = srcs_[i]->Next();
      if (!s.ok()) return s;
      if (srcs_[i]->Valid()) {
        heap_.push_back(i);
        std::push_heap(heap_.begin(), heap_.end(), After());
      }
    }
    return Status::OK();
  }

 private:
  // "a comes after b": std heap functions keep the largest on top.
  struct AfterCmp {
    const std::vector<std::unique_ptr<Cursor>>* srcs;
    bool operator()(size_t a, size_t b) const {
      const int c = (*srcs)[a]->key().compare((*srcs)[b]->key());
      return c != 0 ? c > 0 : a > b;
    }
  };
  AfterCmp After() const { return AfterCmp{&srcs_}; }

  std::vector<std::unique_ptr<Cursor>> srcs_;
  std::vector<size_t> heap_;
  std::string current_;
};

}  // namespace

// ───────────────────────────── paths, open, close ──────────────────────────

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
  if (options.compaction_trigger < 2) return Status::InvalidArgument("compaction_trigger must be >= 2");
  if (options.bloom_bits_per_key < 0 || options.bloom_bits_per_key > 64) {
    return Status::InvalidArgument("bloom_bits_per_key must be in 0..64");
  }
  std::error_code ec;
  fs::create_directories(options.dir, ec);
  if (ec) return Status::IOError("create " + options.dir + ": " + ec.message());

  std::unique_ptr<DB> db(new DB());
  db->options_ = options;
  db->io_ = options.io != nullptr ? options.io : std::shared_ptr<IoBackend>(make_backend(options.backend));
  if (db->io_ == nullptr) {
    return Status::NotSupported("I/O backend '" + options.backend +
                                "' is not available on this machine");
  }
  if (options.block_cache_bytes > 0) db->cache_ = std::make_unique<BlockCache>(options.block_cache_bytes);
  db->mem_ = std::make_shared<Memtable>();
  Status s = db->Recover();
  if (!s.ok()) return s;
  db->bg_thread_ = std::thread([raw = db.get()] { raw->BackgroundLoop(); });
  *out = std::move(db);
  return Status::OK();
}

DB::~DB() {
  {
    std::lock_guard<std::mutex> lock(mu_);
    shutting_down_ = true;
  }
  bg_cv_.notify_all();
  if (bg_thread_.joinable()) bg_thread_.join();
  // The immutable memtable, if any, is still in its WAL: nothing is lost.
}

// Rebuilds state from the directory:
//  1. delete *.tmp files (a table or manifest whose write never finished)
//  2. read MANIFEST: the live tables, in order, and the oldest WAL needed
//  3. delete SSTables the manifest doesn't list (an unfinished flush or
//     compaction) and WALs older than its log number (already in tables)
//  4. replay the remaining WALs, oldest first, into the memtable
//  5. write a fresh MANIFEST
Status DB::Recover() {
  std::vector<uint64_t> wals, ssts;
  bool have_manifest = false;
  std::error_code ec;
  for (const auto& entry : fs::directory_iterator(options_.dir, ec)) {
    const std::string name = entry.path().filename().string();
    if (name.size() > 4 && name.compare(name.size() - 4, 4, ".tmp") == 0) {
      fs::remove(entry.path(), ec);
      continue;
    }
    if (name == kManifest) have_manifest = true;
    else if (auto n = ParseNumber(name, "wal-", ".log")) wals.push_back(*n);
    else if (auto m = ParseNumber(name, "", ".sst")) ssts.push_back(*m);
  }
  if (ec) return Status::IOError("list " + options_.dir + ": " + ec.message());

  ManifestData manifest;
  if (have_manifest) {
    std::ifstream f(fs::path(options_.dir) / kManifest, std::ios::binary);
    std::stringstream text;
    text << f.rdbuf();
    if (!f.good() && !f.eof()) return Status::IOError("read MANIFEST");
    Status s = DecodeManifest(text.str(), &manifest);
    if (!s.ok()) return s;
  } else if (!ssts.empty()) {
    return Status::Corruption("SSTables found but no MANIFEST in " + options_.dir);
  }

  std::set<uint64_t> listed;
  for (const auto& [n, size] : manifest.tables) {
    auto t = std::make_shared<Table>();
    t->number = n;
    t->size = size;
    if (!fs::exists(SstPath(n))) return Status::Corruption("MANIFEST lists missing table " + SstPath(n));
    Status s = SstReader::Open(SstPath(n), io_.get(), &t->reader, {cache_.get(), n});
    if (!s.ok()) return s;
    tables_.push_back(std::move(t));
    listed.insert(n);
  }
  for (uint64_t n : ssts) {
    if (listed.count(n) == 0) fs::remove(SstPath(n), ec);  // orphan of an unfinished write
  }

  uint64_t max_number = manifest.next > 0 ? manifest.next - 1 : 0;
  for (uint64_t n : wals) max_number = std::max(max_number, n);
  for (uint64_t n : ssts) max_number = std::max(max_number, n);
  next_number_ = max_number + 1;
  log_number_ = manifest.log;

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
  for (uint64_t n : wals) {
    if (n < log_number_) {
      fs::remove(WalPath(n), ec);  // fully contained in SSTables
      continue;
    }
    std::unique_ptr<Wal> wal;
    Status s = Wal::Open(WalPath(n), io_.get(), &wal);
    if (!s.ok()) return s;
    s = wal->Replay(apply);
    if (!s.ok()) return s;
    if (!batch_status.ok()) return batch_status;
    live_wals_.push_back(n);
    wal_ = std::move(wal);  // the newest one ends up as the current log
    wal_number_ = n;
  }

  if (wal_ == nullptr) {  // fresh database, or every WAL was already flushed
    wal_number_ = next_number_++;
    Status s = Wal::Open(WalPath(wal_number_), io_.get(), &wal_);
    if (!s.ok()) return s;
    s = wal_->Replay([](const WalRecord&) {});
    if (!s.ok()) return s;
    live_wals_.push_back(wal_number_);
  }
  if (log_number_ == 0) log_number_ = live_wals_.front();
  std::lock_guard<std::mutex> lock(mu_);
  return WriteManifest();
}

// ─────────────────────────────── manifest ──────────────────────────────────

Status DB::WriteManifest() {
  ManifestData m;
  m.next = next_number_;
  m.log = log_number_;
  for (const TablePtr& t : tables_) m.tables.emplace_back(t->number, t->size);
  const std::string text = EncodeManifest(m);
  const std::string path = (fs::path(options_.dir) / kManifest).string();
  const std::string tmp = path + ".tmp";

  const int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
  if (fd < 0) return Status::FromErrno("create " + tmp, errno);
  Status s = io_->write_at(fd, text.data(), text.size(), 0);
  if (s.ok()) s = io_->sync(fd);
  io_->forget(fd);
  if (::close(fd) != 0 && s.ok()) s = Status::FromErrno("close " + tmp, errno);
  if (!s.ok()) return s;
  std::error_code ec;
  fs::rename(tmp, path, ec);
  if (ec) return Status::IOError("rename " + tmp + ": " + ec.message());
  return SyncDir(options_.dir);
}

void DB::DeleteObsoleteWals() {
  std::error_code ec;
  auto it = live_wals_.begin();
  while (it != live_wals_.end() && *it < log_number_) {
    fs::remove(WalPath(*it), ec);
    it = live_wals_.erase(it);
  }
  SyncDir(options_.dir);  // best effort: a leftover old WAL is skipped on recovery
}

// ──────────────────────────────── writes ───────────────────────────────────

void DB::WaitForLogIdle(std::unique_lock<std::mutex>& lock) const {
  log_idle_cv_.wait(lock, [this] { return !log_busy_; });
}

void DB::ApplyToMemtable(const WalRecord& op) {
  MemKey k{op.key, ++last_seq_};
  if (op.type == RecordType::kPut) {
    mem_->emplace(std::move(k), op.value);
  } else {
    mem_->emplace(std::move(k), std::nullopt);
  }
  mem_bytes_ += op.key.size() + op.value.size() + kEntryOverhead;
}

DB::Memtable::const_iterator DB::FindNewest(const Memtable& m, std::string_view key) {
  auto it = m.lower_bound(MemLookup{key, UINT64_MAX});
  return it != m.end() && it->first.key == key ? it : m.end();
}

Status DB::SwitchMemtable() {
  const uint64_t n = next_number_++;
  std::unique_ptr<Wal> wal;
  Status s = Wal::Open(WalPath(n), io_.get(), &wal);
  if (!s.ok()) return s;
  s = wal->Replay([](const WalRecord&) {});
  if (!s.ok()) return s;
  s = SyncDir(options_.dir);
  if (!s.ok()) return s;
  imm_ = std::move(mem_);
  imm_log_cutoff_ = n;  // every WAL before this one holds only imm_ data
  mem_ = std::make_shared<Memtable>();
  mem_bytes_ = 0;
  wal_ = std::move(wal);
  wal_number_ = n;
  live_wals_.push_back(n);
  bg_cv_.notify_all();
  return Status::OK();
}

Status DB::MakeRoomForWrite(std::unique_lock<std::mutex>& lock, bool force) {
  // With compaction on, stop writes while a compaction runs and the table
  // count is far above the trigger, so reads don't degrade without bound.
  const size_t stop_tables =
      options_.compaction_trigger <= 16 ? options_.compaction_trigger * 6 : SIZE_MAX;
  bool stalled = false;
  for (;;) {
    if (!bg_error_.ok()) return bg_error_;
    if (shutting_down_) return Status::IOError("DB is shutting down");
    if (!force && mem_bytes_ < options_.memtable_bytes) return Status::OK();
    if (force && mem_->empty()) return Status::OK();
    if (imm_ != nullptr || (tables_.size() >= stop_tables && compacting_)) {
      if (!stalled) ++stats_.write_stalls;
      stalled = true;
      bg_cv_.wait(lock);  // previous flush or a compaction still running
      continue;
    }
    if (log_busy_) {  // a commit group is writing the current WAL
      WaitForLogIdle(lock);
      continue;
    }
    return SwitchMemtable();
  }
}

// Group commit (the LevelDB scheme). Every writer queues itself; the writer at
// the front becomes the leader, takes every batch queued behind it (up to a
// size cap), and writes them to the WAL with ONE write and ONE fsync while
// not holding mu_, so more writers can queue meanwhile. Then it applies the
// group to the memtable and wakes the followers. Each batch is still its own
// checksummed WAL record, so each one stays all-or-nothing on its own.
Status DB::Write(const WriteBatch& batch) {
  if (batch.empty()) return Status::OK();
  for (const WalRecord& op : batch.ops_) {
    if (op.key.empty()) return Status::InvalidArgument("key must not be empty");
  }
  Writer w;
  w.batch = &batch;
  std::unique_lock<std::mutex> lock(mu_);
  writers_.push_back(&w);
  w.cv.wait(lock, [&] { return w.done || writers_.front() == &w; });
  if (w.done) return w.status;  // a leader committed this batch for us

  Status s = MakeRoomForWrite(lock, /*force=*/false);
  std::vector<Writer*> group;
  if (s.ok()) {
    constexpr size_t kMaxGroupBytes = 1u << 20;
    std::vector<WalRecord> records;
    size_t bytes = 0;
    for (Writer* x : writers_) {
      if (!group.empty() && bytes >= kMaxGroupBytes) break;
      group.push_back(x);
      const auto& ops = x->batch->ops_;
      if (ops.size() == 1) {
        records.push_back(ops[0]);
      } else {
        records.push_back(WalRecord{RecordType::kBatch, "", EncodeBatch(ops)});
      }
      bytes += records.back().key.size() + records.back().value.size();
    }

    log_busy_ = true;
    lock.unlock();
    s = wal_->Append(records, options_.sync);  // one write (+ one fsync)
    lock.lock();
    log_busy_ = false;
    log_idle_cv_.notify_all();

    if (s.ok()) {
      ++stats_.wal_appends;
      if (options_.sync) ++stats_.wal_syncs;
      for (Writer* x : group) {
        for (const WalRecord& op : x->batch->ops_) {
          ApplyToMemtable(op);
          stats_.user_bytes += op.key.size() + op.value.size();
        }
      }
      stats_.writes += group.size();
    }
  } else {
    group.push_back(&w);  // could not make room: fail only this writer
  }
  for (Writer* x : group) {
    writers_.erase(std::find(writers_.begin(), writers_.end(), x));
    x->status = s;
    x->done = true;
    if (x != &w) x->cv.notify_one();
  }
  if (!writers_.empty()) writers_.front()->cv.notify_one();  // next leader
  return w.status;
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

// ──────────────────────── flush and compaction ─────────────────────────────

Status DB::Flush() {
  std::unique_lock<std::mutex> lock(mu_);
  Status s = MakeRoomForWrite(lock, /*force=*/true);
  if (!s.ok()) return s;
  bg_cv_.wait(lock, [&] { return imm_ == nullptr || !bg_error_.ok() || shutting_down_; });
  return bg_error_;
}

Status DB::CompactAll() {
  Status s = Flush();
  if (!s.ok()) return s;
  std::unique_lock<std::mutex> lock(mu_);
  manual_compaction_ = true;
  bg_cv_.notify_all();
  bg_cv_.wait(lock, [&] { return !manual_compaction_ || !bg_error_.ok() || shutting_down_; });
  return bg_error_;
}

Status DB::WaitForBackgroundWork() {
  std::unique_lock<std::mutex> lock(mu_);
  size_t f = 0, c = 0;
  bg_cv_.wait(lock, [&] {
    return !bg_error_.ok() || shutting_down_ ||
           (imm_ == nullptr && !compacting_ && !manual_compaction_ && !PickCompaction(&f, &c));
  });
  return bg_error_;
}

void DB::BackgroundLoop() {
  std::unique_lock<std::mutex> lock(mu_);
  for (;;) {
    size_t first = 0, count = 0;
    bg_cv_.wait(lock, [&] {
      return shutting_down_ || (bg_error_.ok() && (imm_ != nullptr || manual_compaction_ ||
                                                   PickCompaction(&first, &count)));
    });
    if (shutting_down_) break;
    Status s;
    if (imm_ != nullptr) {
      s = FlushImmutable(lock);
    } else if (manual_compaction_) {
      s = tables_.empty() ? Status::OK() : Compact(lock, 0, tables_.size());
      manual_compaction_ = false;
    } else if (PickCompaction(&first, &count)) {
      s = Compact(lock, first, count);
    }
    if (!s.ok() && bg_error_.ok()) bg_error_ = s;
    bg_cv_.notify_all();
  }
}

// Size-tiered: the newest run of `compaction_trigger` neighbouring tables
// whose sizes are within 4x of each other. Neighbours in age only, so the
// merged table can take their place in the newest-to-oldest order.
bool DB::PickCompaction(size_t* first, size_t* count) const {
  const size_t k = options_.compaction_trigger;
  if (compacting_ || tables_.size() < k) return false;
  for (size_t i = 0; i + k <= tables_.size(); ++i) {
    uint64_t lo = UINT64_MAX, hi = 0;
    for (size_t j = i; j < i + k; ++j) {
      lo = std::min(lo, tables_[j]->size);
      hi = std::max(hi, tables_[j]->size);
    }
    if (hi <= 4 * std::max<uint64_t>(lo, 1)) {
      *first = i;
      *count = k;
      return true;
    }
  }
  return false;
}

Status DB::WriteTable(uint64_t number, const EntrySource& next, TablePtr* out, uint64_t* bytes) {
  *out = nullptr;
  *bytes = 0;
  const std::string path = SstPath(number);
  const std::string tmp = path + ".tmp";
  std::unique_ptr<SstWriter> writer;
  SstOptions o;
  o.block_size = options_.block_size;
  o.bloom_bits_per_key = options_.bloom_bits_per_key;
  Status s = SstWriter::Create(tmp, io_.get(), o, &writer);
  if (!s.ok()) return s;
  std::string key;
  std::optional<std::string> value;
  Status src;
  while (next(&key, &value, &src)) {
    s = writer->Add(key, value ? std::optional<std::string_view>(*value) : std::nullopt);
    if (!s.ok()) break;
  }
  std::error_code ec;
  if (s.ok()) s = src;
  if (s.ok() && writer->entries() == 0) {  // everything was dropped
    writer.reset();
    fs::remove(tmp, ec);
    return Status::OK();
  }
  if (s.ok()) s = writer->Finish();  // fsyncs and closes
  if (!s.ok()) {
    writer.reset();
    fs::remove(tmp, ec);
    return s;
  }
  *bytes = writer->file_size();
  fs::rename(tmp, path, ec);
  if (ec) return Status::IOError("rename " + tmp + ": " + ec.message());
  s = SyncDir(options_.dir);
  if (!s.ok()) return s;
  auto t = std::make_shared<Table>();
  t->number = number;
  t->size = *bytes;
  s = SstReader::Open(path, io_.get(), &t->reader, {cache_.get(), number});
  if (!s.ok()) return s;
  *out = std::move(t);
  return Status::OK();
}

// Flush steps (the crash analysis is in docs/ARCHITECTURE.md):
//  1. write imm_ to N.sst.tmp, fsync, rename to N.sst, fsync the dir  (no lock)
//  2. MANIFEST += N.sst, log number = the WAL started when imm_ was frozen
//  3. drop imm_, delete the WALs below the log number
// Until step 2 the table is an orphan (deleted on recovery) and the WALs
// still hold the data; after it, recovery skips those WALs.
Status DB::FlushImmutable(std::unique_lock<std::mutex>& lock) {
  const std::shared_ptr<const Memtable> imm = imm_;
  const uint64_t cutoff = imm_log_cutoff_;
  const uint64_t number = next_number_++;
  lock.unlock();
  auto it = imm->begin();
  const EntrySource source = [&](std::string* k, std::optional<std::string>* v, Status*) {
    if (it == imm->end()) return false;
    *k = it->first.key;  // the newest version comes first
    *v = it->second;
    const std::string& key = it->first.key;
    while (it != imm->end() && it->first.key == key) ++it;  // skip older versions
    return true;
  };
  TablePtr table;
  uint64_t bytes = 0;
  Status s = WriteTable(number, source, &table, &bytes);
  lock.lock();
  if (!s.ok()) return s;
  if (table != nullptr) tables_.insert(tables_.begin(), table);
  log_number_ = cutoff;
  s = WriteManifest();
  if (!s.ok()) return s;
  imm_.reset();
  DeleteObsoleteWals();
  ++stats_.flushes;
  stats_.flush_bytes += bytes;
  return Status::OK();
}

// Merges tables_[first, first+count) (neighbours in age) into one table.
// Overwritten values are dropped; tombstones too when the run includes the
// oldest table, since then nothing older can be hiding behind them.
Status DB::Compact(std::unique_lock<std::mutex>& lock, size_t first, size_t count) {
  const std::vector<TablePtr> inputs(tables_.begin() + first, tables_.begin() + first + count);
  const bool drop_tombstones = first + count == tables_.size();
  const uint64_t number = next_number_++;
  compacting_ = true;
  lock.unlock();

  std::vector<std::unique_ptr<Cursor>> cursors;
  Status s;
  for (const TablePtr& t : inputs) {  // newest first = age order
    auto c = std::make_unique<SstCursor>(t->reader.get(), "");
    if (!c->status().ok()) s = c->status();
    cursors.push_back(std::move(c));
  }
  TablePtr table;
  uint64_t bytes = 0;
  if (s.ok()) {
    MergingCursor merged(std::move(cursors));
    const EntrySource source = [&](std::string* k, std::optional<std::string>* v, Status* st) {
      while (merged.Valid()) {
        if (shutting_down_) {
          *st = Status::IOError("compaction interrupted by shutdown");
          return false;
        }
        const auto val = merged.value();
        const bool keep = val.has_value() || !drop_tombstones;
        if (keep) {
          k->assign(merged.key());
          if (val) *v = std::string(*val); else v->reset();
        }
        *st = merged.Next();
        if (!st->ok()) return false;
        if (keep) return true;
      }
      return false;
    };
    s = WriteTable(number, source, &table, &bytes);
  }

  lock.lock();
  compacting_ = false;
  if (!s.ok()) return s;
  // Flushes only add tables at the front, so the inputs are still neighbours.
  auto pos = std::find(tables_.begin(), tables_.end(), inputs.front());
  if (static_cast<size_t>(tables_.end() - pos) < count ||
      !std::equal(inputs.begin(), inputs.end(), pos)) {
    return Status::Corruption("compaction inputs changed while merging");
  }
  pos = tables_.erase(pos, pos + static_cast<std::ptrdiff_t>(count));
  if (table != nullptr) tables_.insert(pos, table);
  s = WriteManifest();
  if (!s.ok()) return s;
  std::error_code ec;
  for (const TablePtr& t : inputs) {
    stats_.bloom_skips += t->reader->filter_skips();
    fs::remove(SstPath(t->number), ec);  // open readers keep their fd
    if (cache_ != nullptr) cache_->EraseTable(t->number);
  }
  SyncDir(options_.dir);
  ++stats_.compactions;
  stats_.compaction_bytes += bytes;
  return Status::OK();
}

// ──────────────────────────────── reads ────────────────────────────────────

Status DB::Get(std::string_view key, std::string* value) const {
  std::vector<TablePtr> tables;
  {
    std::lock_guard<std::mutex> lock(mu_);
    for (const Memtable* m : {static_cast<const Memtable*>(mem_.get()), imm_.get()}) {
      if (m == nullptr) continue;
      if (auto it = FindNewest(*m, key); it != m->end()) {
        if (!it->second.has_value()) return Status::NotFound();  // deleted
        *value = *it->second;
        return Status::OK();
      }
    }
    tables = tables_;  // snapshot; the I/O below runs without the lock
  }
  SstLookup found;
  for (const TablePtr& t : tables) {  // newest first
    Status s = t->reader->Get(key, &found);
    if (!s.ok()) return s;
    if (found.state == SstLookup::State::kFound) {
      *value = std::move(found.value);
      return Status::OK();
    }
    if (found.state == SstLookup::State::kDeleted) return Status::NotFound();
  }
  return Status::NotFound();
}

Status DB::MultiGet(std::span<const std::string_view> keys,
                    std::vector<std::optional<std::string>>* values) const {
  values->assign(keys.size(), std::nullopt);
  std::unique_ptr<bool[]> want(new bool[keys.size()]);
  size_t pending = 0;
  std::vector<TablePtr> tables;
  {
    std::lock_guard<std::mutex> lock(mu_);
    for (size_t i = 0; i < keys.size(); ++i) {
      want[i] = true;
      for (const Memtable* m : {static_cast<const Memtable*>(mem_.get()), imm_.get()}) {
        if (m == nullptr || !want[i]) continue;
        if (auto it = FindNewest(*m, keys[i]); it != m->end()) {
          want[i] = false;
          if (it->second.has_value()) (*values)[i] = *it->second;
        }
      }
      pending += want[i] ? 1 : 0;
    }
    tables = tables_;
  }
  std::vector<SstLookup> found(keys.size());
  for (const TablePtr& t : tables) {  // newest first
    if (pending == 0) break;
    Status s = t->reader->MultiGet(keys, std::span<const bool>(want.get(), keys.size()), found);
    if (!s.ok()) return s;
    for (size_t i = 0; i < keys.size(); ++i) {
      if (!want[i] || found[i].state == SstLookup::State::kAbsent) continue;
      want[i] = false;
      --pending;
      if (found[i].state == SstLookup::State::kFound) (*values)[i] = std::move(found[i].value);
    }
  }
  return Status::OK();
}

Status DB::Scan(std::string_view start, std::string_view end, const ScanFn& fn) const {
  std::vector<TablePtr> tables;
  std::shared_ptr<Memtable> mem;
  std::shared_ptr<const Memtable> imm;
  uint64_t snapshot = 0;
  {
    std::lock_guard<std::mutex> lock(mu_);
    mem = mem_;
    imm = imm_;
    tables = tables_;
    snapshot = last_seq_;
  }
  std::vector<std::unique_ptr<Cursor>> cursors;  // newest first
  cursors.push_back(
      std::make_unique<ChunkedMemCursor<Memtable, MemLookup>>(mem, &mu_, start, snapshot));
  if (imm != nullptr) cursors.push_back(std::make_unique<MapCursor<Memtable, MemLookup>>(imm, start));
  for (const TablePtr& t : tables) {
    auto c = std::make_unique<SstCursor>(t->reader.get(), start);
    if (!c->status().ok()) return c->status();
    cursors.push_back(std::move(c));
  }
  MergingCursor merged(std::move(cursors));
  while (merged.Valid()) {
    const std::string_view key = merged.key();
    if (!end.empty() && key >= end) break;
    if (const auto value = merged.value(); value.has_value()) {
      if (!fn(key, *value)) return Status::OK();
    }
    Status s = merged.Next();
    if (!s.ok()) return s;
  }
  return Status::OK();
}

Status DB::CountLiveKeys(size_t* count) const {
  size_t n = 0;
  Status s = Scan("", "", [&](std::string_view, std::string_view) {
    ++n;
    return true;
  });
  *count = n;
  return s;
}

// ──────────────────────────────── stats ────────────────────────────────────

DBStats DB::stats() const {
  std::lock_guard<std::mutex> lock(mu_);
  DBStats out = stats_;
  for (const TablePtr& t : tables_) out.bloom_skips += t->reader->filter_skips();
  if (cache_ != nullptr) {
    out.block_cache_hits = cache_->hits();
    out.block_cache_misses = cache_->misses();
  }
  return out;
}

size_t DB::sstable_count() const {
  std::lock_guard<std::mutex> lock(mu_);
  return tables_.size();
}

size_t DB::memtable_entries() const {
  std::lock_guard<std::mutex> lock(mu_);
  return mem_->size();
}

uint64_t DB::wal_bytes() const {
  std::unique_lock<std::mutex> lock(mu_);
  WaitForLogIdle(lock);
  return wal_->size_bytes();
}

}  // namespace shardline
