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
#include "rstratix/common/lz4.hpp"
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
constexpr std::uint64_t kCodedIndex = 0x3258444958535200;  // no log is that long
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
  if (fd_ < 0 || zeroed_end_ <= disk_) return;
  if (::ftruncate(fd_, static_cast<off_t>(disk_)) != 0) log::warn("ftruncate {}: {}", path_.string(), std::strerror(errno));
  zeroed_end_ = 0;
}

void Segment::zero_ahead(std::uint64_t more, std::uint64_t chunk) {
  auto upto = disk_ + more;
  if (coded_disk_ || crypt_.write) upto += (more / CodedFile::kBlock + 2) * CodedFile::kOverhead + CodedFile::kHeader;
  if (sealed_ || upto <= zeroed_end_) return;
  static const std::string zeros(kSyncPiece, '\0');
  auto from = std::max(disk_, zeroed_end_), to = std::max(upto, from) + chunk;
  for (auto pos = from; pos < to;) {
    auto n = std::min<std::uint64_t>(zeros.size() - pos % zeros.size(), to - pos);
    pwrite_all(fd_, zeros.data(), n, pos, "write " + path_.string());
    pos += n;
  }
  zeroed_end_ = to;
}

std::unique_ptr<Segment> Segment::open(const std::filesystem::path& dir, std::uint64_t base, bool recover,
                                       std::size_t index_interval, std::size_t max_record, const Crypt& crypt) {
  std::unique_ptr<Segment> s(new Segment());
  s->dir_ = dir;
  s->base_ = s->next_ = base;
  s->index_interval_ = index_interval;
  s->max_record_ = max_record;
  s->path_ = dir / file_name(base, ".log");
  s->fd_ = ::open(s->path_.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
  if (s->fd_ < 0) throw_errno("open " + s->path_.string());
  s->crypt_ = crypt;
  struct stat st {};
  if (::fstat(s->fd_, &st) != 0) throw_errno("fstat");
  s->size_ = s->disk_ = static_cast<std::uint64_t>(st.st_size);
  std::string head;
  s->read_disk(0, CodedFile::kHeader, head);
  if (CodedFile::cut_short(head)) {  // the process ended while it created the file: nothing was in it
    if (::ftruncate(s->fd_, 0) != 0) throw_errno("ftruncate");
    s->size_ = s->disk_ = 0;
  } else if (CodedFile::is_coded(head, s->path_.string())) {
    s->coded_disk_ = true;
  }

  if (!recover && s->load_index()) return s;

  // A key that is missing ends it here, before anything is cut.
  auto end = CodedFile::End::clean;
  if (s->coded_disk_) {
    s->coded_ = CodedFile::open(head, crypt.keys.get(), s->path_.string());
    end = s->coded_->walk(s->disk_, s->fetch());
    s->size_ = s->coded_->logical();
  }
  std::vector<RecordInfo> infos;
  auto res = s->scan(&infos);
  if (res.valid_bytes != s->size_ || end != CodedFile::End::clean) {
    auto keep = res.valid_bytes;
    if (s->coded_) keep = s->coded_->truncate(keep, s->fetch());
    bool ahead = res.zero_tail || (end == CodedFile::End::zeros && res.valid_bytes == s->size_);
    bool corrupt = res.corrupted || (end == CodedFile::End::damaged && res.valid_bytes == s->size_);
    if (ahead)  // a crash or kill while space was written ahead: nothing lost
      log::emit(log::Level::info, "storage", std::format("segment recovery: removing {} bytes of space written ahead", s->disk_ - keep),
                {{"segment", s->path_.string()}, {"kept_bytes", std::to_string(keep)}});
    else
      log::emit(log::Level::warn, "storage", std::format("segment recovery: {}, truncating {} trailing bytes",
                                                         corrupt ? "corrupt record" : "torn write", s->disk_ - keep),
                {{"segment", s->path_.string()}, {"kept_bytes", std::to_string(keep)}});
    if (::ftruncate(s->fd_, static_cast<off_t>(keep)) != 0) throw_errno("ftruncate");
    ::fdatasync(s->fd_);
    s->disk_ = keep;
    s->size_ = res.valid_bytes;
    if (!keep) s->coded_.reset(), s->coded_disk_ = false;  // it begins again, with a key of its own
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
  SegmentWindow in(*this);
  std::uint64_t pos = 0;
  while (pos + kRecordHeader <= size_) {
    auto head = in.at(pos, kRecordHeader);
    if (head.size() != kRecordHeader) break;
    Reader hr(head);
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
    auto body = in.at(pos + kRecordHeader, len);
    if (body.size() != len) break;
    if (crc32c(body) != crc) {
      r.corrupted = true;
      break;
    }
    if (word & kBlockBit) {
      pos += kRecordHeader + len;
      continue;
    }
    try {
      Reader br(body);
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
  if (in.damaged()) r.corrupted = true;
  r.valid_bytes = pos;
  if (auto* c = coding(); c && disk_) {  // read when the file was opened: without it the next start could not
    std::string head;
    read_disk(0, CodedFile::kHeader, head);
    if (head != c->header()) r.corrupted = true, r.valid_bytes = 0;
  }
  return r;
}

// Writes what `pieces` are in a coded file, and counts it once it is there.
template <class Put>
void Segment::put_coded(std::span<const iovec> pieces, const Put& put) {
  if (!coded_) coded_ = CodedFile::create(crypt_.key_for_new().get(), path_.string());
  enc_.clear();
  auto pending = coded_->encode(pieces, enc_);
  put(std::string_view(enc_));
  coded_->commit(std::move(pending));
  coded_disk_ = true;
  disk_ = coded_->physical();
  if (enc_.capacity() > (8u << 20)) std::string().swap(enc_);
}

void Segment::append(std::string_view framed, const std::vector<RecordInfo>& infos) {
  iovec one{const_cast<char*>(framed.data()), framed.size()};
  append({&one, 1}, framed.size(), infos);
}

void Segment::append(std::span<const iovec> pieces, std::size_t bytes, const std::vector<RecordInfo>& infos) {
  if (sealed_ || closed_) throw std::logic_error("append to sealed segment");
  auto put = [&](std::span<const iovec> v) {
    try {
      if (v.size() == 1 && (!pieces_ || v[0].iov_len <= kSyncPiece)) pwrite_all(fd_, static_cast<const char*>(v[0].iov_base), v[0].iov_len, disk_, "write " + path_.string());
      else pwritev_all(fd_, v, disk_, "write " + path_.string(), pieces_);
    } catch (...) {
      // The part that was written must not come back as data after a crash.
      if (::ftruncate(fd_, static_cast<off_t>(disk_)) == 0) zeroed_end_ = 0;
      throw;
    }
  };
  if (coded_ || (!disk_ && crypt_.key_for_new())) {
    put_coded(pieces, [&](std::string_view b) {
      iovec one{const_cast<char*>(b.data()), b.size()};
      put({&one, 1});
    });
  } else {
    put(pieces);
    disk_ += bytes;
  }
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
  if (disk_ > 0 && !map_) {
    void* m = ::mmap(nullptr, disk_, PROT_READ, MAP_SHARED, fd_, 0);
    if (m != MAP_FAILED) {
      map_ = static_cast<const char*>(m);
      map_len_ = disk_;
      ::madvise(m, disk_, MADV_SEQUENTIAL);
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

CodedFile::Fetch Segment::fetch() const {
  return [this](std::uint64_t pos, std::size_t len, std::string& buf) -> std::string_view {
    if (map_ && pos + len <= map_len_) return {map_ + pos, len};
    buf.clear();
    read_disk(pos, len, buf);
    return buf;
  };
}

// A segment on the second tier was perhaps out of reach when it was opened, and its index lost.
const CodedFile* Segment::coding() const {
  if (!coded_disk_) return nullptr;
  if (!moved_) return coded_.get();
  std::lock_guard lk(coded_mu_);
  if (!coded_) {
    std::string head;
    read_disk(0, CodedFile::kHeader, head);
    auto c = CodedFile::open(head, crypt_.keys.get(), path_.string());
    c->walk(disk_, fetch());
    if (c->logical() < size_) throw Damaged(std::format("{}: damaged at byte {}", path_.string(), c->physical()));
    coded_ = std::move(c);
  }
  return coded_.get();
}

std::string Segment::key() const {
  if (!coded_disk_) return {};
  auto* c = coding();
  return c ? c->key() : std::string();
}

bool Segment::as_new(const Crypt& c) const {
  if (!disk_) return true;  // decided by the first append
  auto k = c.key_for_new();
  auto* x = coding();
  return x ? x->written_with(k.get()) : !k;
}

Codec Segment::codec() const {
  auto* x = coding();
  return x ? x->codec() : Codec::none;
}

bool Segment::shrinks(Codec codec) const {
  if (codec == Codec::none || !size_ || kept_ == static_cast<std::uint8_t>(codec)) return false;
  constexpr std::uint64_t kSamples = 8;
  Lz4Encoder lz4;
  std::string block, small;
  std::uint64_t before = 0, after = CodedFile::kHeader;
  auto step = std::max<std::uint64_t>(CodedFile::kBlock, size_ / kSamples);
  for (std::uint64_t at = 0; at < size_; at += step) {
    block.clear(), small.clear();
    auto n = read_at(at, CodedFile::kBlock, block);
    if (!lz4.encode(block, small, n)) small = block;
    before += n, after += small.size() + CodedFile::kOverhead;
  }
  if (after < before - before / 10) return true;
  kept_ = static_cast<std::uint8_t>(codec);
  return false;
}

std::size_t Segment::read_some(std::uint64_t pos, std::size_t len, std::string& out, bool* damaged) const {
  if (pos >= size_) return 0;
  len = static_cast<std::size_t>(std::min<std::uint64_t>(len, size_ - pos));
  if (auto* c = coding()) return c->read(pos, len, out, fetch(), damaged);
  return read_disk(pos, len, out);
}

std::string_view SegmentWindow::at(std::uint64_t pos, std::size_t len) {
  if (pos < from_ || pos + len > from_ + buf_.size()) {
    buf_.clear();
    from_ = pos;
    damaged_ = false;
    seg_.read_some(pos, std::max(len, ahead_), buf_, &damaged_);
  }
  auto v = std::string_view(buf_).substr(static_cast<std::size_t>(pos - from_));
  if (v.size() >= len) damaged_ = false;  // further on
  return v.substr(0, len);
}

std::size_t Segment::read_disk(std::uint64_t pos, std::size_t len, std::string& out) const {
  if (pos >= disk_) return 0;
  len = static_cast<std::size_t>(std::min<std::uint64_t>(len, disk_ - pos));
  if (map_ && pos + len <= map_len_) {
    out.append(map_ + pos, len);
    return len;
  }
  auto old = out.size();
  if (object_) {
    try {
      ObjectStore::instance().read(path_, disk_, pos, len, out);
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
  if (static_cast<std::uint64_t>(st.st_size) != disk_)
    throw std::runtime_error(std::format("{} on the second storage tier is damaged: {} bytes instead of {}", path_.string(), st.st_size, disk_));
  return file_ = std::move(f);
}

bool Segment::reachable() const {
  if (!moved_) return true;
  if (object_) return !failed_;
  std::error_code ec;
  auto n = std::filesystem::file_size(path_, ec);
  return !ec && n == disk_;
}

std::unique_ptr<Segment> Segment::open_copy(const std::filesystem::path& file, const Segment& original, const Crypt& crypt) {
  std::unique_ptr<Segment> s(new Segment());
  s->dir_ = original.dir_;
  s->path_ = file;
  s->crypt_ = crypt;
  s->fd_ = ::open(file.c_str(), O_RDWR | O_CLOEXEC);
  if (s->fd_ < 0) throw_errno("open " + file.string());
  s->base_ = original.base_, s->next_ = original.next_, s->count_ = original.count_, s->max_ts_ = original.max_ts_;
  s->index_interval_ = original.index_interval_, s->max_record_ = original.max_record_;
  s->index_ = original.index_;
  s->size_ = s->disk_ = std::filesystem::file_size(file);
  std::string head;
  s->read_disk(0, CodedFile::kHeader, head);
  if (CodedFile::is_coded(head, file.string())) {
    s->coded_ = CodedFile::open(head, crypt.keys.get(), file.string());
    s->coded_->walk(s->disk_, s->fetch());
    s->coded_disk_ = true;
    s->size_ = s->coded_->logical();
  }
  s->closed_ = s->sealed_ = true;
  s->map_file();
  return s;
}

std::unique_ptr<Segment> Segment::open_held(const std::filesystem::path& dir, std::uint64_t base, const Crypt& crypt) {
  std::unique_ptr<Segment> s(new Segment());
  s->dir_ = dir;
  s->path_ = dir / file_name(base, ".log");
  s->base_ = base;
  s->crypt_ = crypt;
  s->moved_ = s->sealed_ = true;
  s->size_ = s->disk_ = std::filesystem::file_size(s->path_);
  std::string head;
  s->read_disk(0, CodedFile::kHeader, head);
  if (!CodedFile::is_coded(head, s->path_.string())) return s;
  s->coded_ = CodedFile::open(head, crypt.keys.get(), s->path_.string());
  s->coded_->walk(s->disk_, s->fetch());
  s->coded_disk_ = true;
  s->size_ = s->coded_->logical();
  return s;
}

std::unique_ptr<Segment> Segment::open_moved(const Moved& m, std::size_t max_record, const std::filesystem::path& home, const Crypt& crypt) {
  std::unique_ptr<Segment> s(new Segment());
  s->crypt_ = crypt;
  s->disk_ = m.disk ? m.disk : m.size;
  s->coded_disk_ = m.disk != 0;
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
    store.put(to, disk_, [&](std::uint64_t pos, std::size_t len, std::string& out) {
      if (copy_progress) copy_progress();
      if (read_disk(pos, len, out) != len) throw std::runtime_error("short read of " + path_.string());
    });
    std::string mine;
    for (std::uint64_t pos = 0; pos < disk_; pos += ObjectStore::kPart) {  // what the store gives back
      auto n = std::min<std::uint64_t>(ObjectStore::kPart, disk_ - pos);
      mine.clear();
      if (copy_progress) copy_progress();
      read_disk(pos, n, mine);
      if (store.get(to, pos, n) != mine) throw std::runtime_error("the copy " + to.string() + " differs from the original");
    }
    write_index(dir_);
    return {base_, size_, next_, count_, max_ts_, dir, coded_disk_ ? disk_ : 0, key()};
  }
  std::filesystem::create_directories(dir);
  auto to = dir / file_name(base_, ".log"), tmp = dir / file_name(base_, ".log.tmp");
  std::uint32_t crc = 0;
  {
    File out;
    out.fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (out.fd < 0) throw_errno("open " + tmp.string());
    std::string buf;
    for (std::uint64_t at = 0; at < disk_; at += buf.size()) {
      buf.clear();
      if (copy_progress) copy_progress();
      if (!read_disk(at, 1 << 20, buf)) throw std::runtime_error("short read of " + path_.string());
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
    if (n != disk_ || back != crc) throw std::runtime_error("the copy " + tmp.string() + " differs from the original");
  }
  // The original itself may be damaged: a copy of that must not replace it unnoticed.
  if (auto r = scan(); r.valid_bytes != size_) throw std::runtime_error(std::format("{}: invalid data at byte {}", path_.string(), r.valid_bytes));
  std::filesystem::rename(tmp, to);
  write_index(dir);
  sync_directory(dir);
  return {base_, size_, next_, count_, max_ts_, dir, coded_disk_ ? disk_ : 0, key()};
}

void Segment::write_file(const std::filesystem::path& to, const Crypt& crypt, Codec codec, const std::function<std::string_view(std::size_t len)>& give) {
  File out;
  out.fd = ::open(to.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
  if (out.fd < 0) throw_errno("open " + to.string());
  std::unique_ptr<CodedFile> coded;
  if (auto key = crypt.key_for_new(); key || codec != Codec::none) coded = CodedFile::create(key.get(), to.string(), codec);
  std::string buf;
  std::uint64_t at = 0;
  for (;;) {
    auto part = give(1 << 20);  // whole frames
    if (part.empty()) break;
    if (coded) {
      buf.clear();
      auto p = coded->encode(part, buf);
      pwrite_all(out.fd, buf.data(), buf.size(), at, "write " + to.string());
      coded->commit(std::move(p));
      at = coded->physical();
    } else {
      pwrite_all(out.fd, part.data(), part.size(), at, "write " + to.string());
      at += part.size();
    }
  }
  if (::fsync(out.fd) != 0) throw_errno("fsync " + to.string());
}

// Index file: [u64 log_size][u64 next][u64 count][i64 max_ts][u32 n] n*(u64 off,u64 pos) [u32 crc]
// Of a coded file: [u64 kCodedIndex] [CodedFile::save] and then the same.
void Segment::write_index(const std::filesystem::path& dir) const {
  std::string b;
  Writer w(b);
  if (auto* c = coding()) w.fixed(kCodedIndex), c->save(w);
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
    // The index of another file by the same name (one that was encrypted since, or the other way
    // round) says something else about the first bytes.
    if ((Reader(body).fixed<std::uint64_t>() == kCodedIndex) != coded_disk_) return false;
    std::unique_ptr<CodedFile> coded;
    if (coded_disk_) {
      r.fixed<std::uint64_t>();
      coded = CodedFile::load(r, crypt_.keys.get(), path_.string());
      if (coded->physical() != disk_) return false;
      std::string head;
      if (!moved_ && (read_disk(0, CodedFile::kHeader, head), head != coded->header())) return false;
      if (!moved_) size_ = coded->logical();
      else if (coded->logical() != size_) return false;
    }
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
    coded_ = std::move(coded);
  } catch (const DecodeError&) {
    return false;
  }
  sealed_ = true;
  if (!moved_) map_file();
  return true;
}

}  // namespace rstratix::storage
