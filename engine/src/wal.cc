#include "uringkv/wal.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>

#include "uringkv/crc32.h"

namespace uringkv {
namespace {

constexpr size_t kHeaderSize = 8;        // crc32 + len
constexpr size_t kBodyFixedSize = 9;     // type + klen + vlen
constexpr uint32_t kMaxRecordBody = 64u << 20;  // sanity limit: 64 MiB
constexpr size_t kReadChunk = 1u << 20;

void PutU32(std::string* dst, uint32_t v) {
  for (int i = 0; i < 4; ++i) dst->push_back(static_cast<char>((v >> (8 * i)) & 0xFF));
}

uint32_t GetU32(const char* p) {
  uint32_t v = 0;
  for (int i = 0; i < 4; ++i) v |= static_cast<uint32_t>(static_cast<unsigned char>(p[i])) << (8 * i);
  return v;
}

}  // namespace

void Wal::Encode(const WalRecord& record, std::string* dst) {
  std::string body;
  body.reserve(kBodyFixedSize + record.key.size() + record.value.size());
  body.push_back(static_cast<char>(record.type));
  PutU32(&body, static_cast<uint32_t>(record.key.size()));
  PutU32(&body, static_cast<uint32_t>(record.value.size()));
  body += record.key;
  body += record.value;
  PutU32(dst, crc32(body.data(), body.size()));
  PutU32(dst, static_cast<uint32_t>(body.size()));
  *dst += body;
}

Status Wal::Open(const std::string& path, IoBackend* io, std::unique_ptr<Wal>* out) {
  const int fd = ::open(path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
  if (fd < 0) return Status::FromErrno("open " + path, errno);
  out->reset(new Wal(fd, io));
  return Status::OK();
}

Wal::~Wal() { ::close(fd_); }

Status Wal::Replay(const std::function<void(const WalRecord&)>& fn, uint64_t* valid_bytes) {
  // Read the whole log in chunks and decode records from a carry-over buffer.
  std::string buf;
  uint64_t file_off = 0;   // next byte to read from the file
  uint64_t valid_end = 0;  // end of the last intact record
  bool eof = false;
  std::string chunk(kReadChunk, '\0');

  for (;;) {
    // Decode every complete record currently buffered.
    size_t pos = 0;
    bool stop = false;
    while (buf.size() - pos >= kHeaderSize) {
      const uint32_t crc = GetU32(buf.data() + pos);
      const uint32_t len = GetU32(buf.data() + pos + 4);
      if (len < kBodyFixedSize || len > kMaxRecordBody) {
        stop = true;  // garbage length: treat as torn tail
        break;
      }
      if (buf.size() - pos - kHeaderSize < len) break;  // need more bytes
      const char* body = buf.data() + pos + kHeaderSize;
      if (crc32(body, len) != crc) {
        stop = true;  // checksum mismatch: torn or corrupt tail
        break;
      }
      const auto type = static_cast<RecordType>(static_cast<unsigned char>(body[0]));
      const uint32_t klen = GetU32(body + 1);
      const uint32_t vlen = GetU32(body + 5);
      if ((type != RecordType::kPut && type != RecordType::kDelete) ||
          static_cast<uint64_t>(kBodyFixedSize) + klen + vlen != len) {
        stop = true;
        break;
      }
      WalRecord rec{type, std::string(body + kBodyFixedSize, klen),
                    std::string(body + kBodyFixedSize + klen, vlen)};
      fn(rec);
      pos += kHeaderSize + len;
      valid_end += kHeaderSize + len;
    }
    buf.erase(0, pos);
    if (stop || eof) break;

    size_t n = 0;
    Status s = io_->read_at(fd_, chunk.data(), chunk.size(), file_off, &n);
    if (!s.ok()) return s;
    if (n == 0) {
      eof = true;
    } else {
      buf.append(chunk.data(), n);
      file_off += n;
    }
  }

  // Drop whatever follows the last intact record, so the next append doesn't
  // land after garbage that a later replay would stop at.
  struct stat st {};
  if (::fstat(fd_, &st) != 0) return Status::FromErrno("fstat wal", errno);
  if (static_cast<uint64_t>(st.st_size) > valid_end) {
    if (::ftruncate(fd_, static_cast<off_t>(valid_end)) != 0) {
      return Status::FromErrno("truncate wal", errno);
    }
    Status s = io_->sync(fd_);
    if (!s.ok()) return s;
  }
  end_ = valid_end;
  replayed_ = true;
  if (valid_bytes != nullptr) *valid_bytes = valid_end;
  return Status::OK();
}

Status Wal::Append(const std::vector<WalRecord>& records, bool sync) {
  if (!replayed_) return Status::InvalidArgument("Wal::Replay must be called before Append");
  if (records.empty()) return Status::OK();
  std::string batch;
  for (const WalRecord& r : records) Encode(r, &batch);
  Status s = io_->write_at(fd_, batch.data(), batch.size(), end_);
  if (!s.ok()) return s;
  end_ += batch.size();
  return sync ? io_->sync(fd_) : Status::OK();
}

}  // namespace uringkv
