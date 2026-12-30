#include "rstratix/storage/segment.hpp"

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <climits>
#include <cstring>
#include <format>
#include <system_error>

#include "rstratix/common/durable_file.hpp"
#include "rstratix/common/crc32c.hpp"
#include "rstratix/common/clock.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/common/metrics.hpp"
#include "rstratix/storage/object_store.hpp"
#include "rstratix/storage/sync.hpp"

namespace rstratix::storage {

namespace {
[[noreturn]] void throw_errno(const std::string& what) {
  throw std::system_error(errno, std::generic_category(), what);
}

// Positional write at the logical end of the segment (never relies on the file
// offset, which is 0 after reopening an existing segment).
void pwrite_all(int fd, const char* p, std::size_t n, std::uint64_t pos, const std::string& what) {
  while (n) {
    auto w = ::pwrite(fd, p, n, static_cast<off_t>(pos));
    if (w < 0) {
      if (errno == EINTR) continue;
      throw_errno(what);
    }
    p += w;
    pos += static_cast<std::uint64_t>(w);
    n -= static_cast<std::size_t>(w);
  }
}
// cut: no write call crosses a multiple of kSyncPiece.
void pwritev_all(int fd, std::span<const iovec> pieces, std::uint64_t pos, const std::string& what, bool cut) {
  std::vector<iovec> v(pieces.begin(), pieces.end());
  std::size_t i = 0;
  while (i < v.size()) {
    int cnt = static_cast<int>(std::min<std::size_t>(v.size() - i, IOV_MAX));
    std::size_t* short_len = nullptr;  // the piece cut for this call, and its full length
    std::size_t full = 0;
    if (cut) {
      std::size_t room = kSyncPiece - pos % kSyncPiece;
      for (int k = 0; k < cnt; ++k) {
        auto& len = v[i + static_cast<std::size_t>(k)].iov_len;
        if (len >= room) {
          short_len = &len, full = std::exchange(len, room);
          cnt = k + 1;
          break;
        }
        room -= len;
      }
    }
    auto w = ::pwritev(fd, v.data() + i, cnt, static_cast<off_t>(pos));
    if (short_len) *short_len = full;
    if (w < 0) {
      if (errno == EINTR) continue;
      throw_errno(what);
    }
    pos += static_cast<std::uint64_t>(w);
    auto left = static_cast<std::size_t>(w);  // skip what was written (short writes resume mid-piece)
    while (i < v.size() && left >= v[i].iov_len) left -= v[i++].iov_len;
    if (left) {
      v[i].iov_base = static_cast<char*>(v[i].iov_base) + left;
      v[i].iov_len -= left;
    }
  }
}
}  // namespace

std::string Segment::file_name(std::uint64_t base, const char* ext) { return std::format("{:020}{}", base, ext); }

struct Segment::File {
  int fd = -1;
  ~File() {
    if (fd >= 0) ::close(fd);
  }
};

Segment::~Segment() {
  if (map_) ::munmap(const_cast<char*>(map_), map_len_);
  if (fd_ >= 0) {
    trim_zeros();
    ::close(fd_);
  }
}

void Segment::trim_zeros() {
  if (fd_ < 0 || zeroed_end_ <= size_) return;
  if (::ftruncate(fd_, static_cast<off_t>(size_)) != 0) log::warn("ftruncate {}: {}", path_.string(), std::strerror(errno));
  zeroed_end_ = 0;
}

void Segment::zero_ahead(std::uint64_t upto, std::uint64_t chunk) {
  if (sealed_ || upto <= zeroed_end_) return;
  static const std::string zeros(kSyncPiece, '\0');
  auto from = std::max(size_, zeroed_end_), to = std::max(upto, from) + chunk;
  for (auto pos = from; pos < to;) {
    auto n = std::min<std::uint64_t>(zeros.size() - pos % zeros.size(), to - pos);
    pwrite_all(fd_, zeros.data(), n, pos, "write " + path_.string());
    pos += n;
  }
  zeroed_end_ = to;
}

std::unique_ptr<Segment> Segment::open(const std::filesystem::path& dir, std::uint64_t base, bool recover,
                                       std::size_t index_interval, std::size_t max_record) {
  std::unique_ptr<Segment> s(new Segment());
  s->dir_ = dir;
  s->base_ = s->next_ = base;
  s->index_interval_ = index_interval;
  s->max_record_ = max_record;
  s->path_ = dir / file_name(base, ".log");
  s->fd_ = ::open(s->path_.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
  if (s->fd_ < 0) throw_errno("open " + s->path_.string());
  struct stat st {};
  if (::fstat(s->fd_, &st) != 0) throw_errno("fstat");
  s->size_ = static_cast<std::uint64_t>(st.st_size);

  if (!recover && s->load_index()) return s;

  std::vector<RecordInfo> infos;
  auto res = s->scan(&infos);
  if (res.valid_bytes != s->size_) {
    if (res.zero_tail)  // a crash or kill while space was written ahead: nothing lost
      log::emit(log::Level::info, "storage", std::format("segment recovery: removing {} bytes of space written ahead", s->size_ - res.valid_bytes),
                {{"segment", s->path_.string()}, {"kept_bytes", std::to_string(res.valid_bytes)}});
    else
      log::emit(log::Level::warn, "storage", std::format("segment recovery: {}, truncating {} trailing bytes",
                                                         res.corrupted ? "corrupt record" : "torn write", s->size_ - res.valid_bytes),
                {{"segment", s->path_.string()}, {"kept_bytes", std::to_string(res.valid_bytes)}});
    if (::ftruncate(s->fd_, static_cast<off_t>(res.valid_bytes)) != 0) throw_errno("ftruncate");
    ::fdatasync(s->fd_);
    s->size_ = res.valid_bytes;
  }
  for (auto& ri : infos) s->index_record(ri);
  std::error_code ec;
  std::filesystem::remove(dir / file_name(base, ".idx"), ec);  // stale once we rescanned
  return s;
}

void Segment::index_record(const RecordInfo& ri) {
  if (index_.empty() || bytes_since_index_ >= index_interval_) {
    index_.emplace_back(ri.offset, ri.position);
    bytes_since_index_ = 0;
  }
  bytes_since_index_ += ri.size;
  next_ = ri.offset + 1;
  max_ts_ = std::max(max_ts_, ri.timestamp_ms);
  ++count_;
}

ScanResult Segment::scan(std::vector<RecordInfo>* out) const {
  ScanResult r;
  std::string buf;
  std::uint64_t pos = 0;
  while (pos + kRecordHeader <= size_) {
    buf.clear();
    if (read_at(pos, kRecordHeader, buf) != kRecordHeader) break;
    Reader hr(buf);
    auto word = hr.fixed<std::uint32_t>();
    auto len = word & kLenMask;
    auto crc = hr.fixed<std::uint32_t>();
    bool too_big = max_record_ && len > max_record_ && !(word & kBlockBit);
    if (len == 0 && crc == 0) {  // zeros written ahead of the appends: the end of the data
      r.zero_tail = true;
      break;
    }
    if (len == 0 || too_big || pos + kRecordHeader + len > size_) {
      r.corrupted = len == 0 || too_big;  // otherwise: clean torn tail
      break;
    }
    buf.clear();
    if (read_at(pos + kRecordHeader, len, buf) != len) break;
    if (crc32c(buf) != crc) {
      r.corrupted = true;
      break;
    }
    if (word & kBlockBit) {
      pos += kRecordHeader + len;
      continue;
    }
    try {
      Reader br(buf);
      br.u8();
      RecordInfo ri{br.varint(), br.svarint(), pos, static_cast<std::uint32_t>(kRecordHeader + len)};
      if (out) out->push_back(ri);
    } catch (const DecodeError&) {
      r.corrupted = true;
      break;
    }
    pos += kRecordHeader + len;
    ++r.records;
  }
  r.valid_bytes = pos;
  return r;
}

void Segment::append(std::string_view framed, const std::vector<RecordInfo>& infos) {
  if (sealed_ || closed_) throw std::logic_error("append to sealed segment");
  if (pieces_ && framed.size() > kSyncPiece) {
    iovec one{const_cast<char*>(framed.data()), framed.size()};
    pwritev_all(fd_, {&one, 1}, size_, "write " + path_.string(), true);
  } else {
    pwrite_all(fd_, framed.data(), framed.size(), size_, "write " + path_.string());
  }
  for (auto& ri : infos) index_record(ri);
  size_ += framed.size();
}

void Segment::append(std::span<const iovec> pieces, std::size_t bytes, const std::vector<RecordInfo>& infos) {
  if (sealed_ || closed_) throw std::logic_error("append to sealed segment");
  pwritev_all(fd_, pieces, size_, "write " + path_.string(), pieces_);
  for (auto& ri : infos) index_record(ri);
  size_ += bytes;
}

void Segment::flush() {
  static auto& h = metrics::Registry::global().histogram("rstratix_fsync_seconds", "", "fdatasync latency of log segments");
  if (fd_ < 0) return;
  auto t0 = mono_us();
  if (::fdatasync(fd_) != 0) throw_errno("fdatasync " + path_.string());
  h.observe_us(static_cast<std::uint64_t>(mono_us() - t0));
}

void Segment::seal() {
  if (sealed_) return;
  close_appends();
  persist();
  finish_seal();
}

void Segment::close_appends() {
  trim_zeros();
  closed_ = true;
}

void Segment::persist() {
  flush();
  write_index(dir_);
}

void Segment::finish_seal() {
  if (sealed_) return;
  sealed_ = true;
  map_file();
}

void Segment::map_file() {
  if (size_ > 0 && !map_) {
    void* m = ::mmap(nullptr, size_, PROT_READ, MAP_SHARED, fd_, 0);
    if (m != MAP_FAILED) {
      map_ = static_cast<const char*>(m);
      map_len_ = size_;
      ::madvise(m, size_, MADV_SEQUENTIAL);
    }
  }
}

void Segment::remove(bool keep_index) {
  std::error_code ec;
  if (object_) {
    ObjectStore::instance().remove_later(path_);
  } else {
    std::filesystem::remove(path_, ec);
  }
  if (!keep_index) std::filesystem::remove(dir_ / file_name(base_, ".idx"), ec);
}

std::uint64_t Segment::lookup(std::uint64_t offset) const {
  auto it = std::upper_bound(index_.begin(), index_.end(), offset,
                             [](std::uint64_t o, const auto& e) { return o < e.first; });
  if (it == index_.begin()) return 0;
  return std::prev(it)->second;
}

std::size_t Segment::read_at(std::uint64_t pos, std::size_t len, std::string& out) const {
  if (pos >= size_) return 0;
  len = std::min<std::uint64_t>(len, size_ - pos);
  if (map_ && pos + len <= map_len_) {
    out.append(map_ + pos, len);
    return len;
  }
  auto old = out.size();
  if (object_) {
    try {
      ObjectStore::instance().read(path_, size_, pos, len, out);
    } catch (...) {
      out.resize(old);
      failed_ = true;
      throw;
    }
    failed_ = false;
    return len;
  }
  auto file = moved_ ? moved_file() : nullptr;
  out.resize(old + len);
  std::size_t got = 0;
  while (got < len) {
    auto r = ::pread(file ? file->fd : fd_, out.data() + old + got, len - got, static_cast<off_t>(pos + got));
    if (r < 0) {
      if (errno == EINTR) continue;
      int e = errno;
      out.resize(old);
      if (moved_) {  // a volume that was mounted again needs a new file handle
        std::lock_guard lk(file_mu_);
        if (file_ == file) file_.reset();
      }
      errno = e;
      throw_errno("pread " + path_.string());
    }
    if (r == 0) break;
    got += static_cast<std::size_t>(r);
  }
  out.resize(old + got);
  return got;
}

std::shared_ptr<Segment::File> Segment::moved_file() const {
  std::lock_guard lk(file_mu_);
  if (file_) return file_;
  auto f = std::make_shared<File>();
  f->fd = ::open(path_.c_str(), O_RDONLY | O_CLOEXEC);
  struct stat st {};
  if (f->fd < 0 || ::fstat(f->fd, &st) != 0)
    throw std::runtime_error(std::format("{} was moved to the second storage tier, which cannot be read: {}", path_.string(), std::strerror(errno)));
  if (static_cast<std::uint64_t>(st.st_size) != size_)
    throw std::runtime_error(std::format("{} on the second storage tier is damaged: {} bytes instead of {}", path_.string(), st.st_size, size_));
  return file_ = std::move(f);
}

bool Segment::reachable() const {
  if (!moved_) return true;
  if (object_) return !failed_;
  std::error_code ec;
  auto n = std::filesystem::file_size(path_, ec);
  return !ec && n == size_;
}

std::unique_ptr<Segment> Segment::open_moved(const Moved& m, std::size_t max_record, const std::filesystem::path& home) {
  std::unique_ptr<Segment> s(new Segment());
  s->object_ = ObjectStore::is(m.dir);
  s->dir_ = s->object_ ? home : m.dir;
  s->path_ = m.dir / file_name(m.base, ".log");
  s->base_ = m.base;
  s->size_ = m.size;
  s->max_record_ = max_record;
  s->moved_ = true;
  if (!s->load_index()) s->index_.clear();  // read from the start of the file then
  s->next_ = m.next;
  s->count_ = m.count;
  s->max_ts_ = m.max_ts;
  s->sealed_ = true;
  return s;
}

Segment::Moved Segment::copy_to(const std::filesystem::path& dir) const {
  if (ObjectStore::is(dir)) {
    if (auto r = scan(); r.valid_bytes != size_) throw std::runtime_error(std::format("{}: invalid data at byte {}", path_.string(), r.valid_bytes));
    auto to = dir / file_name(base_, ".log");
    auto& store = ObjectStore::instance();
    store.put(to, size_, [&](std::uint64_t pos, std::size_t len, std::string& out) {
      if (copy_progress) copy_progress();
      if (read_at(pos, len, out) != len) throw std::runtime_error("short read of " + path_.string());
    });
    std::string mine;
    for (std::uint64_t pos = 0; pos < size_; pos += ObjectStore::kPart) {  // what the store gives back
      auto n = std::min<std::uint64_t>(ObjectStore::kPart, size_ - pos);
      mine.clear();
      if (copy_progress) copy_progress();
      read_at(pos, n, mine);
      if (store.get(to, pos, n) != mine) throw std::runtime_error("the copy " + to.string() + " differs from the original");
    }
    write_index(dir_);
    return {base_, size_, next_, count_, max_ts_, dir};
  }
  std::filesystem::create_directories(dir);
  auto to = dir / file_name(base_, ".log"), tmp = dir / file_name(base_, ".log.tmp");
  std::uint32_t crc = 0;
  {
    File out;
    out.fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (out.fd < 0) throw_errno("open " + tmp.string());
    std::string buf;
    for (std::uint64_t at = 0; at < size_; at += buf.size()) {
      buf.clear();
      if (copy_progress) copy_progress();
      if (!read_at(at, 1 << 20, buf)) throw std::runtime_error("short read of " + path_.string());
      crc = crc32c(crc, buf.data(), buf.size());
      pwrite_all(out.fd, buf.data(), buf.size(), at, "write " + tmp.string());
    }
    if (::fsync(out.fd) != 0) throw_errno("fsync " + tmp.string());
    ::posix_fadvise(out.fd, 0, 0, POSIX_FADV_DONTNEED);  // read back what the device has, not the cache
  }
  {
    File in;
    in.fd = ::open(tmp.c_str(), O_RDONLY | O_CLOEXEC);
    if (in.fd < 0) throw_errno("open " + tmp.string());
    std::string buf(1 << 20, '\0');
    std::uint32_t back = 0;
    std::uint64_t n = 0;
    for (;;) {
      if (copy_progress) copy_progress();
      auto r = ::read(in.fd, buf.data(), buf.size());
      if (r < 0 && errno == EINTR) continue;
      if (r < 0) throw_errno("read " + tmp.string());
      if (r == 0) break;
      back = crc32c(back, buf.data(), static_cast<std::size_t>(r));
      n += static_cast<std::uint64_t>(r);
    }
    if (n != size_ || back != crc) throw std::runtime_error("the copy " + tmp.string() + " differs from the original");
  }
  // The original itself may be damaged: a copy of that must not replace it unnoticed.
  if (auto r = scan(); r.valid_bytes != size_) throw std::runtime_error(std::format("{}: invalid data at byte {}", path_.string(), r.valid_bytes));
  std::filesystem::rename(tmp, to);
  write_index(dir);
  sync_directory(dir);
  return {base_, size_, next_, count_, max_ts_, dir};
}

// Index file: [u64 log_size][u64 next][u64 count][i64 max_ts][u32 n] n*(u64 off,u64 pos) [u32 crc]
void Segment::write_index(const std::filesystem::path& dir) const {
  std::string b;
  Writer w(b);
  w.fixed(size_);
  w.fixed(next_);
  w.fixed(count_);
  w.fixed(max_ts_);
  w.fixed(static_cast<std::uint32_t>(index_.size()));
  for (auto& [o, p] : index_) w.fixed(o), w.fixed(p);
  w.fixed(crc32c(b));
  auto tmp = dir / file_name(base_, ".idx.tmp");
  int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
  if (fd < 0) return;
  bool ok = ::write(fd, b.data(), b.size()) == static_cast<ssize_t>(b.size()) && ::fdatasync(fd) == 0;
  ::close(fd);
  std::error_code ec;
  if (ok) std::filesystem::rename(tmp, dir / file_name(base_, ".idx"), ec);
}

bool Segment::load_index() {
  auto p = dir_ / file_name(base_, ".idx");
  int fd = ::open(p.c_str(), O_RDONLY | O_CLOEXEC);
  if (fd < 0) return false;
  std::string b;
  char tmp[65536];
  for (;;) {
    auto r = ::read(fd, tmp, sizeof tmp);
    if (r <= 0) break;
    b.append(tmp, static_cast<std::size_t>(r));
  }
  ::close(fd);
  if (b.size() < 40) return false;
  auto body = std::string_view(b).substr(0, b.size() - 4);
  try {
    Reader cr(std::string_view(b).substr(b.size() - 4));
    if (cr.fixed<std::uint32_t>() != crc32c(body)) return false;
    Reader r(body);
    if (r.fixed<std::uint64_t>() != size_) return false;  // log changed since index was written
    next_ = r.fixed<std::uint64_t>();
    count_ = r.fixed<std::uint64_t>();
    max_ts_ = r.fixed<std::int64_t>();
    auto n = r.fixed<std::uint32_t>();
    index_.clear();
    index_.reserve(n);
    for (std::uint32_t i = 0; i < n; ++i) {
      auto o = r.fixed<std::uint64_t>();
      index_.emplace_back(o, r.fixed<std::uint64_t>());
    }
  } catch (const DecodeError&) {
    return false;
  }
  sealed_ = true;
  if (!moved_) map_file();
  return true;
}

}  // namespace rstratix::storage
