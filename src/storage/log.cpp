#include "rstratix/storage/log.hpp"

#include <fcntl.h>
#include <unistd.h>

#include <charconv>
#include <system_error>
#include <format>
#include <mutex>
#include <unordered_map>

#include "rstratix/common/clock.hpp"
#include "rstratix/common/crc32c.hpp"
#include "rstratix/common/log.hpp"

namespace rstratix::storage {

namespace fs = std::filesystem;

std::unique_ptr<Log> Log::open(const fs::path& dir, LogConfig cfg) {
  std::unique_ptr<Log> l(new Log());
  l->dir_ = dir;
  l->cfg_ = cfg;
  fs::create_directories(dir);
  std::vector<std::uint64_t> bases;
  for (auto& e : fs::directory_iterator(dir)) {
    auto name = e.path().filename().string();
    if (name.ends_with(".cleaned") || name.ends_with(".tmp")) {
      fs::remove(e.path());  // interrupted compaction / index write
      continue;
    }
    if (e.path().extension() != ".log") continue;
    std::uint64_t b = 0;
    auto stem = e.path().stem().string();
    auto [p, ec] = std::from_chars(stem.data(), stem.data() + stem.size(), b);
    if (ec == std::errc{} && p == stem.data() + stem.size()) bases.push_back(b);
  }
  std::sort(bases.begin(), bases.end());
  for (std::size_t i = 0; i < bases.size(); ++i) {
    bool last = i + 1 == bases.size();
    auto seg = Segment::open(dir, bases[i], /*recover=*/last, cfg.index_interval, cfg.max_record_bytes);
    if (!last && !seg->sealed()) seg->seal();
    l->segs_.emplace(bases[i], std::move(seg));
  }
  if (l->segs_.empty()) l->segs_.emplace(0, Segment::open(dir, 0, true, cfg.index_interval, cfg.max_record_bytes));
  l->start_offset_ = l->segs_.begin()->first;
  l->last_flush_ms_ = now_ms();
  l->sync_ = std::make_shared<SyncHandle>(dir.string());
  l->sync_->set_fd(l->segs_.rbegin()->second->fd());
  return l;
}

Log::~Log() {
  try {
    std::unique_lock lk(mu_);
    flush_locked();
  } catch (const std::exception& e) {
    log::error("log {}: flush on close failed: {}", dir_.string(), e.what());
  }
  if (sync_) sync_->set_fd(-1);  // pending group-commit waiters complete: everything was flushed
}

Segment& Log::roll_if_needed(std::size_t incoming) {
  auto& active = *segs_.rbegin()->second;
  if (active.size_bytes() == 0 || active.size_bytes() + incoming <= cfg_.segment_bytes) return active;
  active.seal();
  auto base = active.next_offset();
  auto [it, _] = segs_.emplace(base, Segment::open(dir_, base, true, cfg_.index_interval, cfg_.max_record_bytes));
  sync_->set_fd(it->second->fd());  // the sealed segment was flushed by seal()
  return *it->second;
}

std::uint64_t Log::append(std::span<Message> msgs) {
  if (msgs.empty()) return end_offset();
  std::unique_lock lk(mu_);
  auto ts = now_ms();
  auto first = segs_.rbegin()->second->next_offset();
  scratch_.clear();
  std::vector<RecordInfo> infos;
  infos.reserve(msgs.size());
  std::string body;
  auto next = first;
  for (auto& m : msgs) {
    m.offset = next++;
    if (m.timestamp_ms == 0) m.timestamp_ms = ts;
    body.clear();
    Writer bw(body);
    encode_message(bw, m);
    if (cfg_.max_record_bytes && body.size() > cfg_.max_record_bytes) throw std::length_error("record exceeds maximum size");
    Writer w(scratch_);
    auto pos = scratch_.size();
    w.fixed(static_cast<std::uint32_t>(body.size()));
    w.fixed(crc32c(body));
    w.raw(body);
    infos.push_back({m.offset, m.timestamp_ms, pos, static_cast<std::uint32_t>(kRecordHeader + body.size())});
  }
  auto& seg = roll_if_needed(scratch_.size());
  auto base_pos = seg.size_bytes();
  for (auto& ri : infos) ri.position += base_pos;
  seg.append(scratch_, infos);
  dirty_ = true;
  auto seq = sync_->note_write();
  if (scratch_.capacity() > (8u << 20)) std::string().swap(scratch_);
  if (cfg_.fsync == FsyncPolicy::always) {
    // Group commit, never under the log lock: a network caller (DeferScope) completes
    // its reply when the sync threads report durability; other callers wait here.
    if (auto* d = DeferScope::current()) {
      d->add({sync_, seq});
    } else {
      lk.unlock();
      if (int e = SyncService::instance().wait({sync_, seq}))
        throw std::system_error(e, std::generic_category(), "fdatasync " + dir_.string());
    }
  }
  return first;
}

std::vector<Message> Log::read(std::uint64_t from, std::size_t max_msgs, std::size_t max_bytes) const {
  std::vector<Message> out;
  std::shared_lock lk(mu_);
  if (from < start_offset_) from = start_offset_;
  auto it = segs_.upper_bound(from);
  if (it != segs_.begin()) --it;
  std::size_t bytes = 0;
  std::string buf;
  for (; it != segs_.end() && out.size() < max_msgs; ++it) {
    auto& seg = *it->second;
    if (seg.next_offset() <= from) continue;
    std::uint64_t pos = seg.lookup(from);
    while (pos < seg.size_bytes() && out.size() < max_msgs) {
      buf.clear();
      std::size_t want = std::max<std::size_t>(cfg_.read_chunk_bytes, 4096);
      seg.read_at(pos, want, buf);
      std::size_t p = 0;
      bool progressed = false;
      while (p + kRecordHeader <= buf.size() && out.size() < max_msgs) {
        Reader hr(std::string_view(buf).substr(p, kRecordHeader));
        auto len = hr.fixed<std::uint32_t>();
        auto crc = hr.fixed<std::uint32_t>();
        if (p + kRecordHeader + len > buf.size()) {
          if (!progressed) {  // single record larger than the chunk
            buf.clear();
            seg.read_at(pos, kRecordHeader + len, buf);
            p = 0;
            if (buf.size() < kRecordHeader + len) return out;
            continue;
          }
          break;
        }
        auto body = std::string_view(buf).substr(p + kRecordHeader, len);
        if (crc32c(body) != crc) throw std::runtime_error(std::format("crc mismatch in {} at {}", seg.path().string(), pos + p));
        Reader br(body);
        auto m = decode_message(br);
        p += kRecordHeader + len;
        progressed = true;
        if (m.offset < from) continue;
        auto sz = m.approx_bytes();
        if (!out.empty() && bytes + sz > max_bytes) return out;
        bytes += sz;
        out.push_back(std::move(m));
      }
      if (!progressed) break;
      pos += p;
    }
  }
  return out;
}

std::optional<std::uint64_t> Log::offset_for_timestamp(std::int64_t ts) const {
  std::shared_lock lk(mu_);
  for (auto& [base, seg] : segs_) {
    if (seg->record_count() == 0 || seg->max_timestamp() < ts) continue;
    std::vector<RecordInfo> infos;
    seg->scan(&infos);
    for (auto& ri : infos)
      if (ri.timestamp_ms >= ts && ri.offset >= start_offset_) return ri.offset;
  }
  return std::nullopt;
}

std::uint64_t Log::start_offset() const {
  std::shared_lock lk(mu_);
  return start_offset_;
}
std::uint64_t Log::end_offset() const {
  std::shared_lock lk(mu_);
  return segs_.rbegin()->second->next_offset();
}
std::uint64_t Log::size_bytes() const {
  std::shared_lock lk(mu_);
  std::uint64_t n = 0;
  for (auto& [_, s] : segs_) n += s->size_bytes();
  return n;
}
std::size_t Log::segment_count() const {
  std::shared_lock lk(mu_);
  return segs_.size();
}

void Log::flush_locked() {
  if (!dirty_) return;
  segs_.rbegin()->second->flush();
  dirty_ = false;
  last_flush_ms_ = now_ms();
}

void Log::flush() {
  std::unique_lock lk(mu_);
  flush_locked();
}

void Log::tick(std::int64_t now) {
  if (cfg_.fsync != FsyncPolicy::interval) return;
  std::uint64_t seq;
  {
    std::unique_lock lk(mu_);
    if (!dirty_ || now - last_flush_ms_ < cfg_.fsync_interval_ms) return;
    dirty_ = false;
    last_flush_ms_ = now;
    seq = sync_->written();
  }
  // Flushed by the sync threads: neither the ticker nor publishers wait for the disk.
  SyncService::instance().request({{sync_, seq}}, [](int) {});
}

void Log::set_retention(std::uint64_t bytes, std::int64_t ms) {
  std::unique_lock lk(mu_);
  cfg_.retention_bytes = bytes;
  cfg_.retention_ms = ms;
}

std::size_t Log::enforce_retention(std::int64_t now) {
  std::unique_lock lk(mu_);
  std::uint64_t total = 0;
  for (auto& [_, s] : segs_) total += s->size_bytes();
  std::size_t removed = 0;
  while (segs_.size() > 1) {
    auto& oldest = *segs_.begin()->second;
    bool by_size = cfg_.retention_bytes && total > cfg_.retention_bytes;
    bool by_age = cfg_.retention_ms && oldest.max_timestamp() < now - cfg_.retention_ms;
    if (!by_size && !by_age) break;
    total -= oldest.size_bytes();
    oldest.remove();
    segs_.erase(segs_.begin());
    ++removed;
  }
  start_offset_ = std::max(start_offset_, segs_.begin()->first);
  return removed;
}

std::size_t Log::truncate_prefix(std::uint64_t offset) {
  std::unique_lock lk(mu_);
  std::size_t removed = 0;
  while (segs_.size() > 1 && segs_.begin()->second->next_offset() <= offset) {
    segs_.begin()->second->remove();
    segs_.erase(segs_.begin());
    ++removed;
  }
  // Everything is settled, including the active segment: start an empty active segment at
  // the next offset and delete the old one. Otherwise a fully consumed log keeps up to
  // segment_bytes on disk, and a full disk could never get space back. An empty file needs
  // no data blocks; if it cannot be created, the old segment simply stays.
  if (auto& active = *segs_.rbegin()->second; segs_.size() == 1 && active.size_bytes() > 0 && offset >= active.next_offset()) {
    auto base = active.next_offset();
    std::unique_ptr<Segment> fresh;
    try {
      fresh = Segment::open(dir_, base, true, cfg_.index_interval, cfg_.max_record_bytes);
    } catch (const std::exception&) {
      fresh.reset();
    }
    if (fresh) {
      sync_->set_fd(fresh->fd());
      active.remove();
      segs_.clear();
      segs_.emplace(base, std::move(fresh));
      ++removed;
    }
  }
  start_offset_ = std::max(start_offset_, std::min(offset, segs_.rbegin()->second->next_offset()));
  return removed;
}

std::size_t Log::compact() {
  std::unique_lock lk(mu_);
  // Pass 1: newest offset per key across the whole log.
  std::unordered_map<std::string, std::uint64_t> latest;
  std::string buf;
  for (auto& [_, seg] : segs_) {
    std::vector<RecordInfo> infos;
    seg->scan(&infos);
    for (auto& ri : infos) {
      buf.clear();
      seg->read_at(ri.position + kRecordHeader, ri.size - kRecordHeader, buf);
      Reader r(buf);
      auto m = decode_message(r);
      if (!m.key.empty()) latest[m.key] = m.offset;
    }
  }
  // Pass 2: rewrite sealed segments keeping only the newest record per key.
  std::size_t dropped = 0;
  for (auto it = segs_.begin(); it != segs_.end(); ++it) {
    auto& seg = it->second;
    if (!seg->sealed()) continue;
    std::vector<RecordInfo> infos;
    seg->scan(&infos);
    std::string out;
    std::size_t seg_dropped = 0;
    for (auto& ri : infos) {
      buf.clear();
      seg->read_at(ri.position, ri.size, buf);
      Reader r(std::string_view(buf).substr(kRecordHeader));
      auto m = decode_message(r);
      if (!m.key.empty() && latest[m.key] != m.offset) {
        ++seg_dropped;
        continue;
      }
      out += buf;
    }
    if (seg_dropped == 0) continue;
    auto base = it->first;
    auto tmp = dir_ / Segment::file_name(base, ".log.cleaned");
    int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) throw std::system_error(errno, std::generic_category(), "open " + tmp.string());
    bool ok = ::write(fd, out.data(), out.size()) == static_cast<ssize_t>(out.size()) && ::fdatasync(fd) == 0;
    ::close(fd);
    if (!ok) throw std::runtime_error("compaction write failed for " + tmp.string());
    auto final_path = seg->path();
    seg.reset();
    fs::remove(dir_ / Segment::file_name(base, ".idx"));
    fs::rename(tmp, final_path);
    seg = Segment::open(dir_, base, true, cfg_.index_interval, cfg_.max_record_bytes);
    seg->seal();
    dropped += seg_dropped;
  }
  return dropped;
}

VerifyReport Log::verify() const {
  std::shared_lock lk(mu_);
  VerifyReport rep;
  std::uint64_t expect_min = 0;
  for (auto& [base, seg] : segs_) {
    ++rep.segments;
    std::vector<RecordInfo> infos;
    auto r = seg->scan(&infos);
    rep.records += r.records;
    rep.bytes += r.valid_bytes;
    if (r.valid_bytes != seg->size_bytes())
      rep.errors.push_back(std::format("{}: invalid data at byte {}", seg->path().string(), r.valid_bytes));
    for (auto& ri : infos) {
      if (ri.offset < expect_min)
        rep.errors.push_back(std::format("{}: offset {} out of order", seg->path().string(), ri.offset));
      expect_min = ri.offset + 1;
    }
  }
  return rep;
}

}  // namespace rstratix::storage
