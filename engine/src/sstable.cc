#include "shardline/sstable.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <unordered_map>
#include <cerrno>

#include "bloom.h"
#include "coding.h"
#include "shardline/crc32.h"

namespace shardline {
namespace {

using coding::GetU32;
using coding::GetU64;
using coding::PutU32;
using coding::PutU64;

constexpr uint64_t kMagic = 0x5453534C44524853ULL;  // "SHRDLSST" read little-endian
constexpr uint32_t kVersion = 2;  // 2 = with a bloom filter block
// magic, version, index offset, index size, filter offset, filter size, entries, blocks
constexpr size_t kFooterBody = 8 + 4 + 8 + 4 + 8 + 4 + 8 + 4;
constexpr size_t kFooterSize = kFooterBody + 4;  // + crc = 52
constexpr size_t kCrcSize = 4;
constexpr size_t kEntryHeader = 1 + 4 + 4;  // type + klen + vlen
constexpr uint8_t kTypePut = 1;
constexpr uint8_t kTypeTombstone = 2;

// Calls fn(key, value) for each entry of a data block (already crc-checked).
// Corruption if an entry runs past the end of the block or has a bad type.
template <typename Fn>
Status ParseBlock(const std::string& block, Fn fn) {
  size_t pos = 0;
  while (pos < block.size()) {
    if (block.size() - pos < kEntryHeader) return Status::Corruption("sstable: truncated entry header");
    const auto type = static_cast<uint8_t>(block[pos]);
    const uint32_t klen = GetU32(block.data() + pos + 1);
    const uint32_t vlen = GetU32(block.data() + pos + 5);
    pos += kEntryHeader;
    if (block.size() - pos < static_cast<uint64_t>(klen) + vlen) {
      return Status::Corruption("sstable: entry runs past the end of its block");
    }
    if (type != kTypePut && type != kTypeTombstone) return Status::Corruption("sstable: bad entry type");
    const std::string_view key(block.data() + pos, klen);
    std::optional<std::string_view> value;
    if (type == kTypePut) value = std::string_view(block.data() + pos + klen, vlen);
    pos += klen + vlen;
    if (!fn(key, value)) break;  // fn returns false to stop early
  }
  return Status::OK();
}

}  // namespace

// ───────────────────────────────── writer ─────────────────────────────────

Status SstWriter::Create(const std::string& path, IoBackend* io, const SstOptions& options,
                         std::unique_ptr<SstWriter>* out) {
  if (options.block_size == 0) return Status::InvalidArgument("block_size must be > 0");
  const int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
  if (fd < 0) return Status::FromErrno("create " + path, errno);
  out->reset(new SstWriter(fd, io, options));
  return Status::OK();
}

SstWriter::~SstWriter() {
  if (fd_ >= 0) {
    io_->forget(fd_);
    ::close(fd_);
  }
}

Status SstWriter::Add(std::string_view key, std::optional<std::string_view> value) {
  if (finished_) return Status::InvalidArgument("sstable: Add after Finish");
  if (key.empty()) return Status::InvalidArgument("sstable: empty key");
  if (entries_ > 0 && key <= std::string_view(last_key_)) {
    return Status::InvalidArgument("sstable: keys must be added in strictly increasing order");
  }
  const std::string_view v = value.value_or(std::string_view());
  block_.push_back(static_cast<char>(value ? kTypePut : kTypeTombstone));
  PutU32(&block_, static_cast<uint32_t>(key.size()));
  PutU32(&block_, static_cast<uint32_t>(v.size()));
  block_.append(key);
  block_.append(v);
  block_last_key_.assign(key);
  last_key_.assign(key);
  if (options_.bloom_bits_per_key > 0) key_hashes_.push_back(bloom::Hash(key));
  ++entries_;
  return block_.size() >= options_.block_size ? FlushBlock() : Status::OK();
}

Status SstWriter::WriteRaw(const std::string& bytes) {
  Status s = io_->write_at(fd_, bytes.data(), bytes.size(), offset_);
  if (s.ok()) offset_ += bytes.size();
  return s;
}

Status SstWriter::FlushBlock() {
  if (block_.empty()) return Status::OK();
  const uint64_t block_offset = offset_;
  const auto block_size = static_cast<uint32_t>(block_.size());
  PutU32(&block_, crc32(block_.data(), block_size));  // trailing crc
  Status s = WriteRaw(block_);
  if (!s.ok()) return s;

  PutU32(&index_, static_cast<uint32_t>(block_last_key_.size()));
  index_.append(block_last_key_);
  PutU64(&index_, block_offset);
  PutU32(&index_, block_size);
  ++blocks_;
  block_.clear();
  return Status::OK();
}

Status SstWriter::Finish() {
  if (finished_) return Status::InvalidArgument("sstable: Finish called twice");
  Status s = FlushBlock();
  if (!s.ok()) return s;

  // Filter block (empty when filters are off), then the index.
  const uint64_t filter_offset = offset_;
  std::string filter = options_.bloom_bits_per_key > 0
                           ? bloom::Build(key_hashes_, options_.bloom_bits_per_key)
                           : std::string();
  const auto filter_size = static_cast<uint32_t>(filter.size());
  PutU32(&filter, crc32(filter.data(), filter_size));
  s = WriteRaw(filter);
  if (!s.ok()) return s;

  const uint64_t index_offset = offset_;
  const auto index_size = static_cast<uint32_t>(index_.size());
  std::string index_block = index_;
  PutU32(&index_block, crc32(index_.data(), index_.size()));
  s = WriteRaw(index_block);
  if (!s.ok()) return s;

  std::string footer;
  PutU64(&footer, kMagic);
  PutU32(&footer, kVersion);
  PutU64(&footer, index_offset);
  PutU32(&footer, index_size);
  PutU64(&footer, filter_offset);
  PutU32(&footer, filter_size);
  PutU64(&footer, entries_);
  PutU32(&footer, blocks_);
  PutU32(&footer, crc32(footer.data(), footer.size()));
  s = WriteRaw(footer);
  if (!s.ok()) return s;

  s = io_->sync(fd_);
  if (!s.ok()) return s;
  io_->forget(fd_);
  if (::close(fd_) != 0) {
    fd_ = -1;
    return Status::FromErrno("close sstable", errno);
  }
  fd_ = -1;
  finished_ = true;
  return Status::OK();
}

// ───────────────────────────────── reader ─────────────────────────────────

Status SstReader::Open(const std::string& path, IoBackend* io, std::unique_ptr<SstReader>* out,
                       const SstReaderOptions& options) {
  const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
  if (fd < 0) return Status::FromErrno("open " + path, errno);
  std::unique_ptr<SstReader> r(new SstReader(fd, io, options));

  struct stat st {};
  if (::fstat(fd, &st) != 0) return Status::FromErrno("fstat " + path, errno);
  r->file_size_ = static_cast<uint64_t>(st.st_size);
  if (r->file_size_ < kFooterSize) return Status::Corruption("sstable: file too small: " + path);

  // Footer: checksum first, then every field is checked before it is used.
  std::string footer(kFooterSize, '\0');
  size_t n = 0;
  Status s = io->read_at(fd, footer.data(), kFooterSize, r->file_size_ - kFooterSize, &n);
  if (!s.ok()) return s;
  if (n != kFooterSize) return Status::Corruption("sstable: short footer read");
  if (crc32(footer.data(), kFooterBody) != GetU32(footer.data() + kFooterBody)) {
    return Status::Corruption("sstable: footer checksum mismatch");
  }
  if (GetU64(footer.data()) != kMagic) return Status::Corruption("sstable: bad magic (not an sstable)");
  if (GetU32(footer.data() + 8) != kVersion) return Status::Corruption("sstable: unsupported version");
  const uint64_t index_offset = GetU64(footer.data() + 12);
  const uint32_t index_size = GetU32(footer.data() + 20);
  const uint64_t filter_offset = GetU64(footer.data() + 24);
  const uint32_t filter_size = GetU32(footer.data() + 32);
  r->entries_ = GetU64(footer.data() + 36);
  const uint32_t block_count = GetU32(footer.data() + 44);
  // Overflow-safe layout checks: [data][filter+crc][index+crc][footer]
  if (index_offset > r->file_size_ || index_size > r->file_size_ ||
      index_offset + index_size + kCrcSize + kFooterSize != r->file_size_) {
    return Status::Corruption("sstable: index does not end where the footer begins");
  }
  if (filter_offset > index_offset || filter_size > index_offset ||
      filter_offset + filter_size + kCrcSize != index_offset) {
    return Status::Corruption("sstable: filter does not end where the index begins");
  }

  // Filter block.
  std::string filter(filter_size + kCrcSize, '\0');
  s = io->read_at(fd, filter.data(), filter.size(), filter_offset, &n);
  if (!s.ok()) return s;
  if (n != filter.size()) return Status::Corruption("sstable: short filter read");
  if (crc32(filter.data(), filter_size) != GetU32(filter.data() + filter_size)) {
    return Status::Corruption("sstable: filter checksum mismatch");
  }
  filter.resize(filter_size);
  r->filter_ = std::move(filter);

  // Index block.
  std::string index(index_size + kCrcSize, '\0');
  s = io->read_at(fd, index.data(), index.size(), index_offset, &n);
  if (!s.ok()) return s;
  if (n != index.size()) return Status::Corruption("sstable: short index read");
  if (crc32(index.data(), index_size) != GetU32(index.data() + index_size)) {
    return Status::Corruption("sstable: index checksum mismatch");
  }

  uint64_t expected_offset = 0;  // blocks are contiguous from the start of the file
  size_t pos = 0;
  while (pos < index_size) {
    if (index_size - pos < 4) return Status::Corruption("sstable: truncated index entry");
    const uint32_t klen = GetU32(index.data() + pos);
    pos += 4;
    if (index_size - pos < static_cast<uint64_t>(klen) + 12) {
      return Status::Corruption("sstable: truncated index entry");
    }
    IndexEntry e;
    e.last_key.assign(index.data() + pos, klen);
    e.offset = GetU64(index.data() + pos + klen);
    e.size = GetU32(index.data() + pos + klen + 8);
    pos += klen + 12;
    if (e.offset != expected_offset || e.size == 0 ||
        e.offset + e.size + kCrcSize > filter_offset ||
        (!r->index_.empty() && e.last_key <= r->index_.back().last_key)) {
      return Status::Corruption("sstable: inconsistent index entry");
    }
    expected_offset = e.offset + e.size + kCrcSize;
    r->index_.push_back(std::move(e));
  }
  if (r->index_.size() != block_count || expected_offset != filter_offset) {
    return Status::Corruption("sstable: index does not cover the data blocks");
  }

  *out = std::move(r);
  return Status::OK();
}

SstReader::~SstReader() {
  io_->forget(fd_);
  ::close(fd_);
}

Status SstReader::VerifyBlock(const IndexEntry& e, std::string* raw) {
  if (crc32(raw->data(), e.size) != GetU32(raw->data() + e.size)) {
    return Status::Corruption("sstable: block checksum mismatch at offset " +
                              std::to_string(e.offset));
  }
  raw->resize(e.size);
  return Status::OK();
}

Status SstReader::ReadBlock(const IndexEntry& e, BlockCache::Block* block) const {
  if (opt_.cache != nullptr) {
    if (auto cached = opt_.cache->Lookup(opt_.cache_id, e.offset)) {
      *block = std::move(cached);
      return Status::OK();
    }
  }
  auto raw = std::make_shared<std::string>(e.size + kCrcSize, '\0');
  size_t n = 0;
  Status s = io_->read_at(fd_, raw->data(), raw->size(), e.offset, &n);
  if (!s.ok()) return s;
  if (n != raw->size()) return Status::Corruption("sstable: short block read");
  s = VerifyBlock(e, raw.get());
  if (!s.ok()) return s;
  if (opt_.cache != nullptr) opt_.cache->Insert(opt_.cache_id, e.offset, raw);
  *block = std::move(raw);
  return Status::OK();
}

size_t SstReader::FindBlock(std::string_view key) const {
  // First block whose last key is >= the key: the only block that can hold it.
  auto it = std::lower_bound(index_.begin(), index_.end(), key,
                             [](const IndexEntry& e, std::string_view k) {
                               return std::string_view(e.last_key) < k;
                             });
  return static_cast<size_t>(it - index_.begin());
}

namespace {
Status LookupInBlock(const std::string& block, std::string_view key, SstLookup* result) {
  return ParseBlock(block, [&](std::string_view k, std::optional<std::string_view> v) {
    if (k < key) return true;  // keep scanning
    if (k == key) {
      if (v) {
        result->state = SstLookup::State::kFound;
        result->value.assign(*v);
      } else {
        result->state = SstLookup::State::kDeleted;
      }
    }
    return false;  // found it, or passed where it would be
  });
}
}  // namespace

Status SstReader::Get(std::string_view key, SstLookup* result) const {
  *result = SstLookup{};
  if (!bloom::MayContain(filter_, bloom::Hash(key))) {
    filter_skips_.fetch_add(1, std::memory_order_relaxed);
    return Status::OK();
  }
  const size_t b = FindBlock(key);
  if (b == index_.size()) return Status::OK();  // larger than every key in the file
  BlockCache::Block block;
  Status s = ReadBlock(index_[b], &block);
  if (!s.ok()) return s;
  return LookupInBlock(*block, key, result);
}

Status SstReader::MultiGet(std::span<const std::string_view> keys, std::span<const bool> want,
                           std::span<SstLookup> results) const {
  // block index -> its data, for every block some wanted key needs
  std::unordered_map<size_t, BlockCache::Block> blocks;
  std::vector<size_t> block_of(keys.size(), index_.size());
  std::vector<size_t> to_read;
  for (size_t i = 0; i < keys.size(); ++i) {
    results[i] = SstLookup{};
    if (!want[i]) continue;
    if (!bloom::MayContain(filter_, bloom::Hash(keys[i]))) {
      filter_skips_.fetch_add(1, std::memory_order_relaxed);
      continue;
    }
    const size_t b = FindBlock(keys[i]);
    block_of[i] = b;
    if (b == index_.size() || blocks.count(b) != 0) continue;
    BlockCache::Block cached;
    if (opt_.cache != nullptr) cached = opt_.cache->Lookup(opt_.cache_id, index_[b].offset);
    if (cached == nullptr) to_read.push_back(b);
    blocks.emplace(b, std::move(cached));
  }

  if (!to_read.empty()) {
    std::vector<std::shared_ptr<std::string>> raws(to_read.size());
    std::vector<size_t> got(to_read.size(), 0);
    std::vector<ReadOp> ops(to_read.size());
    for (size_t j = 0; j < to_read.size(); ++j) {
      const IndexEntry& e = index_[to_read[j]];
      raws[j] = std::make_shared<std::string>(e.size + kCrcSize, '\0');
      ops[j] = ReadOp{fd_, raws[j]->data(), raws[j]->size(), e.offset, &got[j]};
    }
    Status s = io_->read_batch(ops);  // all misses in one submission
    if (!s.ok()) return s;
    for (size_t j = 0; j < to_read.size(); ++j) {
      const IndexEntry& e = index_[to_read[j]];
      if (got[j] != raws[j]->size()) return Status::Corruption("sstable: short block read");
      s = VerifyBlock(e, raws[j].get());
      if (!s.ok()) return s;
      if (opt_.cache != nullptr) opt_.cache->Insert(opt_.cache_id, e.offset, raws[j]);
      blocks[to_read[j]] = raws[j];
    }
  }

  for (size_t i = 0; i < keys.size(); ++i) {
    if (!want[i] || block_of[i] == index_.size()) continue;
    Status s = LookupInBlock(*blocks[block_of[i]], keys[i], &results[i]);
    if (!s.ok()) return s;
  }
  return Status::OK();
}

Status SstReader::ForEach(
    const std::function<void(std::string_view, std::optional<std::string_view>)>& fn) const {
  BlockCache::Block block;
  uint64_t seen = 0;
  for (const IndexEntry& e : index_) {
    Status s = ReadBlock(e, &block);
    if (!s.ok()) return s;
    s = ParseBlock(*block, [&](std::string_view k, std::optional<std::string_view> v) {
      fn(k, v);
      ++seen;
      return true;
    });
    if (!s.ok()) return s;
  }
  if (seen != entries_) return Status::Corruption("sstable: entry count does not match the footer");
  return Status::OK();
}

// ──────────────────────────────── iterator ────────────────────────────────

Status SstReader::Iterator::LoadBlock(size_t i) {
  entries_.clear();
  pos_ = 0;
  for (block_index_ = i; block_index_ < r_->index_.size(); ++block_index_) {
    Status s = r_->ReadBlock(r_->index_[block_index_], &block_);
    if (!s.ok()) return s;
    s = ParseBlock(*block_, [&](std::string_view k, std::optional<std::string_view> v) {
      entries_.push_back({k, v});
      return true;
    });
    if (!s.ok()) {
      entries_.clear();
      return s;
    }
    if (!entries_.empty()) break;
  }
  return Status::OK();
}

Status SstReader::Iterator::SeekToFirst() { return LoadBlock(0); }

Status SstReader::Iterator::Seek(std::string_view target) {
  // The first block whose last key is >= target holds the answer, if any.
  auto it = std::lower_bound(r_->index_.begin(), r_->index_.end(), target,
                             [](const IndexEntry& e, std::string_view k) {
                               return std::string_view(e.last_key) < k;
                             });
  Status s = LoadBlock(static_cast<size_t>(it - r_->index_.begin()));
  if (!s.ok()) return s;
  while (Valid() && key() < target) {
    s = Next();
    if (!s.ok()) return s;
  }
  return Status::OK();
}

Status SstReader::Iterator::Next() {
  if (++pos_ < entries_.size()) return Status::OK();
  return LoadBlock(block_index_ + 1);
}

}  // namespace shardline
