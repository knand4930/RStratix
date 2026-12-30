#include "rstratix/raft/storage.hpp"

#include "rstratix/storage/capture.hpp"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <filesystem>
#include <mutex>
#include <system_error>

#include "rstratix/common/bytes.hpp"
#include "rstratix/common/crc32c.hpp"
#include "rstratix/common/durable_file.hpp"
#include "rstratix/common/log.hpp"

namespace rstratix::raft {

namespace {

namespace fs = std::filesystem;

constexpr std::uint8_t kEntry = 1, kHardState = 2, kReset = 3;
constexpr std::uint8_t kSnapVersion = 1;
constexpr std::uint32_t kMaxRecord = 1u << 30;
constexpr std::size_t kHeader = 8;

[[noreturn]] void fail(const std::string& what) { throw std::system_error(errno, std::generic_category(), what); }

// Appends [len][crc][payload] where the payload is produced by `fn(Writer&)`.
template <class F>
void put_record(std::string& out, F&& fn) {
  auto start = out.size();
  out.append(kHeader, '\0');
  Writer w(out);
  fn(w);
  auto len = static_cast<std::uint32_t>(out.size() - start - kHeader);
  auto crc = crc32c(0, out.data() + start + kHeader, len);
  std::string hdr;
  Writer h(hdr);
  h.fixed<std::uint32_t>(len);
  h.fixed<std::uint32_t>(crc);
  out.replace(start, kHeader, hdr);
}

void put_entry(std::string& out, const Entry& e) {
  put_record(out, [&](Writer& w) {
    w.u8(kEntry);
    w.varint(e.term);
    w.varint(e.index);
    w.u8(static_cast<std::uint8_t>(e.type));
    w.str(e.data);
  });
}

void put_hard_state(std::string& out, const HardState& hs) {
  put_record(out, [&](Writer& w) {
    w.u8(kHardState);
    w.varint(hs.term);
    w.varint(hs.vote);
    w.varint(hs.commit);
  });
}

void write_all(int fd, const char* p, std::size_t n, std::uint64_t off, const std::string& path) {
  while (n > 0) {
    auto w = ::pwrite(fd, p, n, static_cast<off_t>(off));
    if (w < 0) {
      if (errno == EINTR) continue;
      fail("pwrite " + path);
    }
    p += w;
    n -= static_cast<std::size_t>(w);
    off += static_cast<std::uint64_t>(w);
  }
}

std::string read_all(int fd, const std::string& path) {
  struct stat st {};
  if (::fstat(fd, &st) != 0) fail("fstat " + path);
  std::string s(static_cast<std::size_t>(st.st_size), '\0');
  std::size_t got = 0;
  while (got < s.size()) {
    auto r = ::pread(fd, s.data() + got, s.size() - got, static_cast<off_t>(got));
    if (r < 0) {
      if (errno == EINTR) continue;
      fail("pread " + path);
    }
    if (r == 0) break;
    got += static_cast<std::size_t>(r);
  }
  s.resize(got);
  return s;
}

struct Parsed {
  std::uint32_t len = 0;
  std::string_view payload;
};
// Validates the record at `pos`; false on a torn or corrupt record.
bool parse_record(std::string_view file, std::size_t pos, Parsed& out) {
  if (file.size() - pos < kHeader) return false;
  Reader h(file.substr(pos, kHeader));
  auto len = h.fixed<std::uint32_t>();
  auto crc = h.fixed<std::uint32_t>();
  if (len > kMaxRecord || len > file.size() - pos - kHeader) return false;
  auto payload = file.substr(pos + kHeader, len);
  if (crc32c(payload) != crc) return false;
  out = {len, payload};
  return true;
}

// Zeros written ahead by all groups of this process: at most 16 MiB a second. Under heavy
// writes the disk's bandwidth is the limit, not the number of flushes, and every byte
// written twice would be missing there.
bool may_write_zeros(std::uint64_t n) {
  constexpr double kRate = 16 << 20;
  static std::mutex mu;
  static double left = kRate;
  static auto at = std::chrono::steady_clock::now();
  std::lock_guard lk(mu);
  auto now = std::chrono::steady_clock::now();
  left = std::min(kRate, left + kRate * std::chrono::duration<double>(now - at).count());
  at = now;
  if (left < static_cast<double>(n)) return false;
  left -= static_cast<double>(n);
  return true;
}

}  // namespace

DiskStorage::DiskStorage(std::string dir, bool fsync) : dir_(std::move(dir)), fsync_(fsync) {}

DiskStorage::~DiskStorage() {
  if (fd_ < 0) return;
  if (zeroed_end_ > log_size_ && ::ftruncate(fd_, static_cast<off_t>(log_size_)) != 0)
    log::warn("raft storage {}: ftruncate failed", dir_);  // load() removes the zeros then
  ::close(fd_);
}

// A flush after an append that makes the file longer, or fills space only reserved, also
// commits the file system's journal. One that overwrites blocks already written does not,
// and every replicated write waits for this flush: 4 KiB appends reach 1246 instead of 261
// flushes per second on a network volume (gp3), 421 instead of 306 on a local NVMe disk.
// Large writes gain nothing, and would be written twice.
void DiskStorage::zero_ahead(std::uint64_t n) {
  constexpr std::uint64_t kMin = 64u << 10, kMax = 1u << 20, kLarge = 256u << 10;
  if (!fsync_ || n >= kLarge || log_size_ + n <= zeroed_end_) return;
  static const std::string zeros(kMax, '\0');
  const auto from = std::max(log_size_, zeroed_end_);
  const auto chunk = std::clamp(log_size_, kMin, kMax);  // little for a group that is hardly used
  const auto to = log_size_ + n + chunk;
  if (!may_write_zeros(to - from)) return;
  for (auto at = from; at < to;) {
    auto k = std::min<std::uint64_t>(zeros.size(), to - at);
    write_all(fd_, zeros.data(), static_cast<std::size_t>(k), at, dir_ + "/log");
    at += k;
  }
  zeroed_end_ = to;
}

std::unique_ptr<DiskStorage> DiskStorage::open(const std::string& dir, bool fsync) {
  std::error_code ec;
  fs::create_directories(dir, ec);
  if (ec) throw std::system_error(ec, "create " + dir);
  std::unique_ptr<DiskStorage> s(new DiskStorage(dir, fsync));
  auto path = dir + "/log";
  s->fd_ = ::open(path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
  if (s->fd_ < 0) fail("open " + path);
  if (fsync) sync_directory(dir);
  return s;
}

InitialState DiskStorage::load() {
  // ---- snapshot
  {
    auto path = dir_ + "/snapshot";
    int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd >= 0) {
      std::string file;
      try {
        file = read_all(fd, path);
      } catch (...) {
        ::close(fd);
        throw;
      }
      ::close(fd);
      Parsed p;
      if (!parse_record(file, 0, p)) throw std::runtime_error("raft storage: corrupt snapshot file " + path);
      Reader r(p.payload);
      if (r.u8() != kSnapVersion) throw std::runtime_error("raft storage: unknown snapshot version in " + path);
      snap_.index = r.varint();
      snap_.term = r.varint();
      auto n = r.varint();
      snap_.voters.clear();
      for (std::uint64_t i = 0; i < n; ++i) snap_.voters.push_back(r.varint());
      snap_.data = r.str();
      snap_.learners.clear();
      if (r.remaining())
        for (auto k = r.varint(); k > 0; --k) snap_.learners.push_back(r.varint());
      snap_file_bytes_ = file.size();
    }
  }
  // ---- log replay
  auto path = dir_ + "/log";
  auto file = read_all(fd_, path);
  std::vector<Entry> ents;
  base_ = 0;
  offsets_.clear();
  std::size_t pos = 0;
  bool corrupt = false;
  while (pos < file.size()) {
    Parsed p;
    if (!parse_record(file, pos, p)) {
      corrupt = true;
      break;
    }
    try {
      Reader r(p.payload);
      auto kind = r.u8();
      if (kind == kEntry) {
        Entry e;
        e.term = r.varint();
        e.index = r.varint();
        e.type = static_cast<EntryType>(r.u8());
        e.data = r.str();
        auto last = base_ + offsets_.size();
        if (offsets_.empty() && base_ == 0 && e.index > 1) base_ = e.index - 1, last = base_;  // tolerate
        if (e.index <= base_ || e.index > last + 1) {
          corrupt = true;  // non-contiguous
          break;
        }
        auto keep = static_cast<std::size_t>(e.index - base_ - 1);
        offsets_.resize(keep);
        ents.resize(keep);
        offsets_.push_back(pos);
        ents.push_back(std::move(e));
      } else if (kind == kHardState) {
        hs_.term = r.varint();
        hs_.vote = r.varint();
        hs_.commit = r.varint();
      } else if (kind == kReset) {
        base_ = r.varint();
        offsets_.clear();
        ents.clear();
      } else {
        corrupt = true;
        break;
      }
    } catch (const DecodeError&) {
      corrupt = true;
      break;
    }
    pos += kHeader + p.len;
  }
  if (corrupt) {
    // Zeros to the end are space written ahead that a crash left: nothing is lost.
    if (file.find_first_not_of('\0', pos) != std::string::npos)
      log::warn("raft storage {}: torn/corrupt log tail at offset {} of {}; truncating", dir_, pos, file.size());
    if (::ftruncate(fd_, static_cast<off_t>(pos)) != 0) fail("ftruncate " + path);
    if (fsync_ && ::fdatasync(fd_) != 0) fail("fdatasync " + path);
  }
  log_size_ = pos;
  loaded_ = true;

  InitialState st;
  st.hard_state = hs_;
  st.snapshot = snap_;
  if (base_ > snap_.index) {
    // A gap between the snapshot and the log cannot be bridged: start after the snapshot.
    log::warn("raft storage {}: log starts at {} beyond snapshot {}; discarding log", dir_, base_ + 1, snap_.index);
    std::string buf;
    append_reset(buf, snap_.index);
    write_all(fd_, buf.data(), buf.size(), log_size_, path);
    log_size_ += buf.size();
    ents.clear();
  }
  for (auto& e : ents)
    if (e.index > snap_.index) st.entries.push_back(std::move(e));
  return st;
}

void DiskStorage::append_reset(std::string& buf, std::uint64_t index) {
  put_record(buf, [&](Writer& w) {
    w.u8(kReset);
    w.varint(index);
  });
  base_ = index;
  offsets_.clear();
}

void DiskStorage::write_snapshot(const Snapshot& s) {
  std::string out;
  put_record(out, [&](Writer& w) {
    w.u8(kSnapVersion);
    w.varint(s.index);
    w.varint(s.term);
    w.varint(s.voters.size());
    for (auto v : s.voters) w.varint(v);
    w.str(s.data);
    if (!s.learners.empty()) {  // older versions ignore it
      w.varint(s.learners.size());
      for (auto v : s.learners) w.varint(v);
    }
  });
  write_durable(dir_ + "/snapshot", out, 0644, fsync_);
  snap_file_bytes_ = out.size();
  snap_ = s;
}

void DiskStorage::save(const Ready& r) {
  if (!loaded_) throw std::logic_error("raft storage: save() before load()");
  auto& buf = scratch_;
  buf.clear();
  if (r.snapshot) {
    write_snapshot(*r.snapshot);
    append_reset(buf, r.snapshot->index);
  }
  if (!r.entries.empty()) {
    auto first = r.entries.front().index;
    auto last = base_ + offsets_.size();
    if (first <= base_ || first > last + 1) append_reset(buf, first - 1);  // should not happen
    else offsets_.resize(static_cast<std::size_t>(first - base_ - 1));
    for (auto& e : r.entries) {
      offsets_.push_back(log_size_ + buf.size());
      put_entry(buf, e);
    }
  }
  // Only term, vote, entries and snapshots must be durable before replying. The commit
  // index is recomputed after a restart, so a commit-only change is written unsynced
  // (it saves one fdatasync on the commit path of every proposal).
  bool need_sync = r.snapshot || !r.entries.empty();
  if (r.hard_state) {
    need_sync = need_sync || r.hard_state->term != hs_.term || r.hard_state->vote != hs_.vote;
    hs_ = *r.hard_state;
    put_hard_state(buf, hs_);
  }
  if (buf.empty()) return;
  if (need_sync) zero_ahead(buf.size());
  write_all(fd_, buf.data(), buf.size(), log_size_, dir_ + "/log");
  log_size_ += buf.size();
  if (fsync_ && need_sync) {
    if (::fdatasync(fd_) != 0) fail("fdatasync " + dir_ + "/log");
    ++syncs_;
  }
  if (buf.capacity() > (8u << 20)) std::string().swap(buf);
}

void DiskStorage::compact(std::uint64_t index, std::uint64_t term, std::vector<NodeId> voters, std::vector<NodeId> learners, std::string data) {
  if (index <= snap_.index) return;
  write_snapshot(Snapshot{index, term, std::move(voters), std::move(learners), std::move(data)});

  // Rewrite the log: reset(base) + hard state + entries after index (copied verbatim).
  auto path = dir_ + "/log";
  auto last = base_ + offsets_.size();
  auto from = std::max(index, base_) + 1;
  std::uint64_t new_base = from - 1;
  std::string out;
  put_record(out, [&](Writer& w) {
    w.u8(kReset);
    w.varint(new_base);
  });
  put_hard_state(out, hs_);
  std::vector<std::uint64_t> new_offsets;
  if (from <= last) {
    auto span_start = offsets_[static_cast<std::size_t>(from - base_ - 1)];
    std::string span(static_cast<std::size_t>(log_size_ - span_start), '\0');
    std::size_t got = 0;
    while (got < span.size()) {
      auto n = ::pread(fd_, span.data() + got, span.size() - got, static_cast<off_t>(span_start + got));
      if (n < 0 && errno == EINTR) continue;
      if (n <= 0) fail("pread " + path);
      got += static_cast<std::size_t>(n);
    }
    for (auto i = from; i <= last; ++i) {
      auto off = static_cast<std::size_t>(offsets_[static_cast<std::size_t>(i - base_ - 1)] - span_start);
      Parsed p;
      if (!parse_record(span, off, p)) throw std::runtime_error("raft storage: corrupt record during compaction");
      new_offsets.push_back(out.size());
      out.append(span, off, kHeader + p.len);
    }
  }

  auto tmp = path + ".tmp";
  int nfd = ::open(tmp.c_str(), O_RDWR | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
  if (nfd < 0) fail("open " + tmp);
  try {
    write_all(nfd, out.data(), out.size(), 0, tmp);
    if (fsync_ && ::fdatasync(nfd) != 0) fail("fdatasync " + tmp);
    if (::rename(tmp.c_str(), path.c_str()) != 0) fail("rename " + tmp);
    if (fsync_) sync_directory(dir_);
  } catch (...) {
    ::close(nfd);
    throw;
  }
  ::close(fd_);
  fd_ = nfd;
  zeroed_end_ = 0;
  log_size_ = out.size();
  base_ = new_base;
  offsets_ = std::move(new_offsets);
}

void DiskStorage::capture(storage::Capture& c) const {
  c.file(dir_ + "/log", log_size_);
  c.file_if_exists(dir_ + "/snapshot");
}

namespace {
// Every record of a log, up to the first that is torn.
void each_record(std::string_view file, const std::function<void(std::string_view whole, std::string_view payload)>& fn) {
  for (std::size_t pos = 0; pos < file.size();) {
    Parsed p;
    if (!parse_record(file, pos, p)) return;
    fn(file.substr(pos, kHeader + p.len), p.payload);
    pos += kHeader + p.len;
  }
}
Entry entry_of(std::string_view payload) {
  Reader r(payload);
  r.u8();
  Entry e;
  e.term = r.varint();
  e.index = r.varint();
  e.type = static_cast<EntryType>(r.u8());
  e.data = r.str();
  return e;
}
std::string read_file(const std::string& path) {
  int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
  if (fd < 0) fail("open " + path);
  try {
    auto s = read_all(fd, path);
    ::close(fd);
    return s;
  } catch (...) {
    ::close(fd);
    throw;
  }
}
}  // namespace

std::string edit_log(const std::string& file, std::uint64_t size, const std::function<void(Entry&)>& edit) {
  auto in = read_file(file);
  if (in.size() > size) in.resize(size);
  std::string out;
  out.reserve(in.size());
  each_record(in, [&](std::string_view whole, std::string_view payload) {
    if (payload.empty() || static_cast<std::uint8_t>(payload[0]) != kEntry) {
      out += whole;
      return;
    }
    auto e = entry_of(payload);
    auto before = e;
    edit(e);
    if (e.data == before.data && e.type == before.type) out += whole;
    else put_entry(out, e);
  });
  return out;
}

void make_single_voter(const std::string& dir, NodeId self, const std::function<void(Entry&)>& edit,
                       const std::function<std::string(const std::string&)>& edit_snapshot, const std::string& last) {
  auto st = DiskStorage::open(dir, false)->load();
  if (!st.snapshot.empty()) {
    auto& s = st.snapshot;
    std::string out;
    put_record(out, [&](Writer& w) {
      w.u8(kSnapVersion);
      w.varint(s.index);
      w.varint(s.term);
      w.varint(s.voters.size());
      for (auto v : s.voters) w.varint(v);
      w.str(edit_snapshot(s.data));
      if (!s.learners.empty()) {
        w.varint(s.learners.size());
        for (auto v : s.learners) w.varint(v);
      }
    });
    write_durable(dir + "/snapshot", out, 0644, true);
  }
  std::string out;
  put_record(out, [&](Writer& w) {
    w.u8(kReset);
    w.varint(st.snapshot.index);
  });
  auto index = st.snapshot.index;
  for (auto& e : st.entries) {
    edit(e);
    put_entry(out, e);
    index = e.index;
  }
  HardState hs{st.hard_state.term + 1, 0, 0};
  auto add = [&](EntryType type, std::string data) {
    Entry e;
    e.term = hs.term;
    e.index = ++index;
    e.type = type;
    e.data = std::move(data);
    put_entry(out, e);
  };
  if (!last.empty()) add(EntryType::normal, last);
  add(EntryType::conf_change, ConfChange{ConfChange::Op::remove_voter, 0, {}, {self}, {}}.encode());
  hs.commit = index;
  put_hard_state(out, hs);
  write_durable(dir + "/log", out, 0644, true);
}

std::uint64_t DiskStorage::bytes() const { return log_size_ + snap_file_bytes_; }
std::uint64_t DiskStorage::last_index() const {
  auto l = base_ + offsets_.size();
  return offsets_.empty() ? std::max(l, snap_.index) : l;
}
std::uint64_t DiskStorage::first_index() const { return base_ + 1; }

namespace {
constexpr std::uint8_t kWrapVersion = 1;
}

std::string wrap_snapshot(const std::map<NodeId, std::string>& addrs, const std::string& user) {
  std::string out;
  Writer w(out);
  w.u8(kWrapVersion);
  w.varint(addrs.size());
  for (auto& [id, a] : addrs) {
    w.varint(id);
    w.str(a);
  }
  w.str(user);
  return out;
}

void unwrap_snapshot(const std::string& data, std::map<NodeId, std::string>& addrs, std::string& user) {
  Reader r(data);
  if (r.u8() != kWrapVersion) throw DecodeError("raft group: unknown snapshot wrapper version");
  auto n = r.varint();
  for (std::uint64_t i = 0; i < n; ++i) {
    auto id = r.varint();
    addrs[id] = r.str();
  }
  user = r.str();
}

std::string snapshot_without_addresses(const std::string& wrapped, const std::function<std::string(std::string)>& edit) {
  std::map<NodeId, std::string> addrs;
  std::string user;
  unwrap_snapshot(wrapped, addrs, user);
  return wrap_snapshot({}, edit(std::move(user)));
}

}  // namespace rstratix::raft
