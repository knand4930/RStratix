#include "rstratix/storage/log.hpp"
#include "rstratix/storage/capture.hpp"
#include "rstratix/storage/object_store.hpp"

#include <fcntl.h>
#include <unistd.h>

#include <atomic>
#include <charconv>
#include <system_error>
#include <algorithm>
#include <format>
#include <fstream>
#include <mutex>
#include <cstring>
#include <bit>
#include <unordered_map>

#include <boost/json.hpp>

#include "rstratix/common/clock.hpp"
#include "rstratix/common/crc32c.hpp"
#include "rstratix/common/durable_file.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/common/metrics.hpp"

namespace rstratix::storage {

namespace fs = std::filesystem;
namespace json = boost::json;

namespace {
constexpr const char* kTieredFile = "tiered.json";
constexpr const char* kRollMark = ".rolling";
constexpr std::uint64_t kMaxUnsynced = 256 << 20;
constexpr std::size_t kMaxRolls = 2;  // further ones wait for the disk
}

struct Log::Roll {
  std::shared_ptr<Segment> seg;
  fs::path mark;
  std::mutex mu;
  std::atomic<bool> done{false};

  void finish() {
    std::lock_guard lk(mu);
    if (done) return;
    seg->persist();
    std::error_code ec;
    fs::remove(mark, ec);  // only now: the segment is complete on disk
    done = true;
  }
};

std::unique_ptr<Log> Log::open(const fs::path& dir, LogConfig cfg) {
  std::unique_ptr<Log> l(new Log());
  l->dir_ = dir;
  l->cfg_ = cfg;
  fs::create_directories(dir);
  std::vector<std::uint64_t> bases, rolling;
  auto number = [](const fs::path& p) -> std::optional<std::uint64_t> {
    std::uint64_t b = 0;
    auto stem = p.stem().string();
    auto [end, ec] = std::from_chars(stem.data(), stem.data() + stem.size(), b);
    if (ec != std::errc{} || end != stem.data() + stem.size()) return std::nullopt;
    return b;
  };
  for (auto& e : fs::directory_iterator(dir)) {
    auto name = e.path().filename().string();
    if (name.ends_with(".cleaned") || name.ends_with(".tmp")) {
      fs::remove(e.path());  // interrupted compaction / index write
      continue;
    }
    auto ext = e.path().extension();
    if (ext != ".log" && ext != kRollMark) continue;
    if (auto b = number(e.path())) (ext == ".log" ? bases : rolling).push_back(*b);
  }
  // Segments on the second tier. A local file that is listed is the rest of a move that
  // was interrupted after its copy had been verified.
  if (auto f = dir / kTieredFile; fs::exists(f)) {
    std::ifstream in(f);
    std::string body((std::istreambuf_iterator<char>(in)), {});
    boost::system::error_code ec;
    auto v = json::parse(body, ec);
    if (ec || !v.is_object()) throw std::runtime_error(f.string() + " is damaged: it says which segments are on the second storage tier");
    for (auto& x : v.as_object().at("segments").as_array()) {
      auto& o = x.as_object();
      Segment::Moved m{o.at("base").to_number<std::uint64_t>(), o.at("size").to_number<std::uint64_t>(), o.at("next").to_number<std::uint64_t>(),
                       o.at("count").to_number<std::uint64_t>(), o.at("max_ts").to_number<std::int64_t>(), std::string(o.at("dir").as_string())};
      std::error_code fe;
      if (!cfg.tier_dir.empty() && !ObjectStore::is(cfg.tier_dir) && !ObjectStore::is(m.dir) && !fs::exists(m.dir / Segment::file_name(m.base, ".log"), fe) &&
          fs::exists(cfg.tier_dir / Segment::file_name(m.base, ".log"), fe))
        m.dir = cfg.tier_dir;  // the volume is mounted somewhere else now
      auto seg = Segment::open_moved(m, cfg.max_record_bytes, dir);
      bool local = std::ranges::find(bases, m.base) != bases.end();
      if (!seg->reachable()) {
        if (local) continue;  // still complete here: it is moved again later
        log::emit(log::Level::error, "storage", "a segment on the second storage tier cannot be read; its records are unavailable until it can",
                  {{"segment", seg->path().string()}, {"first_offset", std::to_string(m.base)}, {"next_offset", std::to_string(m.next)}});
      }
      if (local) {
        std::erase(bases, m.base);
        fs::remove(dir / Segment::file_name(m.base, ".log"));
        if (!seg->in_object_store()) fs::remove(dir / Segment::file_name(m.base, ".idx"));
      }
      l->tiered_[m.base] = m;
      l->segs_.emplace(m.base, std::move(seg));
    }
  }
  std::sort(bases.begin(), bases.end());
  for (std::size_t i = 0; i < bases.size(); ++i) {
    bool last = i + 1 == bases.size();
    bool rolled = std::ranges::find(rolling, bases[i]) != rolling.end();
    auto seg = Segment::open(dir, bases[i], /*recover=*/last || rolled, cfg.index_interval, cfg.max_record_bytes);
    if (rolled && !last && seg->next_offset() < bases[i + 1]) {
      // A power failure while this segment was still being flushed took its end, but not
      // everything after it. Nothing behind the gap was ever reported durable (syncs go in
      // order), and a log has no gap: replicas and consumers rely on that. Set aside.
      for (auto j = i + 1; j < bases.size(); ++j) {
        auto from = dir / Segment::file_name(bases[j], ".log");
        fs::rename(from, dir / Segment::file_name(bases[j], ".log.lost"));
        std::error_code ec;
        fs::remove(dir / Segment::file_name(bases[j], ".idx"), ec);
        log::emit(log::Level::warn, "storage", "segment recovery: written after a segment whose end was lost in a power failure; set aside",
                  {{"segment", from.string()}, {"log_ends_at", std::to_string(seg->next_offset())}});
      }
      sync_directory(dir);
      bases.resize(i + 1);
      last = true;
    }
    if (!last && !seg->sealed()) seg->seal();
    l->segs_.emplace(bases[i], std::move(seg));
  }
  for (auto b : rolling) {
    std::error_code ec;
    fs::remove(dir / Segment::file_name(b, kRollMark), ec);
  }
  // The last segment takes the appends: it is always a local one.
  if (l->segs_.empty() || l->segs_.rbegin()->second->moved()) {
    auto base = l->segs_.empty() ? 0 : l->segs_.rbegin()->second->next_offset();
    l->segs_.emplace(base, Segment::open(dir, base, true, cfg.index_interval, cfg.max_record_bytes));
  }
  l->start_offset_ = l->segs_.begin()->first;
  l->last_flush_ms_ = now_ms();
  l->sync_ = std::make_shared<SyncHandle>(dir.string(), cfg.start_ahead);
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
  finish_rolls_locked(kMaxRolls - 1);
  // The full segment is flushed by a sync thread: appends do not wait for up to
  // segment_bytes to reach the disk. The marker is created before the next segment, so
  // whenever a crash leaves that one behind, it leaves the marker too.
  auto roll = std::make_shared<Roll>();
  roll->seg = segs_.rbegin()->second;
  auto base = active.next_offset();
  roll->mark = dir_ / Segment::file_name(active.base_offset(), kRollMark);
  if (int fd = ::open(roll->mark.c_str(), O_WRONLY | O_CREAT | O_CLOEXEC, 0644); fd >= 0) ::close(fd);
  else throw std::system_error(errno, std::generic_category(), "open " + roll->mark.string());
  std::shared_ptr<Segment> next = Segment::open(dir_, base, true, cfg_.index_interval, cfg_.max_record_bytes);
  // A handle of its own: the full file does not wait for a flush of the next one.
  auto own = std::make_shared<SyncHandle>(active.path().string());
  own->set_fd(active.fd());
  own->note_bytes(std::min(sync_->unsynced_bytes(), active.size_bytes()));
  sync_->rotate(next->fd());
  active.close_appends();
  auto seq = own->note_write();
  auto [it, _] = segs_.emplace(base, std::move(next));
  rolls_.push_back(roll);
  SyncService::instance().request({{std::move(own), seq}}, [roll](int err) {
    if (err) return;  // reported by the sync thread; tried again when the segment is sealed
    try {
      roll->finish();
    } catch (const std::exception& e) {
      log::error("sealing {}: {}", roll->seg->path().string(), e.what());
    }
  });
  return *it->second;
}

bool Log::rolling_locked(const Segment& s) const {
  return std::ranges::any_of(rolls_, [&](auto& r) { return r->seg.get() == &s; });
}

void Log::finish_rolls_locked(std::size_t keep) {
  while (!rolls_.empty()) {
    auto& r = *rolls_.front();
    if (!r.done && rolls_.size() <= keep) return;
    r.finish();
    r.seg->finish_seal();
    rolls_.erase(rolls_.begin());
  }
}

std::uint64_t Log::append(std::span<Message> msgs, bool keep_offsets) {
  if (msgs.empty()) return end_offset();
  std::unique_lock lk(mu_);
  auto ts = now_ms();
  auto first = segs_.rbegin()->second->next_offset();
  if (keep_offsets) {  // a replica copying records: offsets must continue the log
    if (msgs.front().offset < first) throw std::invalid_argument("append: offset below the end of the log");
    first = msgs.front().offset;
    for (std::size_t i = 1; i < msgs.size(); ++i)
      if (msgs[i].offset <= msgs[i - 1].offset) throw std::invalid_argument("append: offsets must increase");
  }
  scratch_.clear();
  std::vector<RecordInfo> infos;
  infos.reserve(msgs.size());
  // Record = [len][crc32c][encoded message]. Payloads of at least kExternalPayload bytes stay
  // where they are and go to the file through pwritev (CRC computed over the pieces): no
  // copy into the scratch buffer, so large records hold the log lock for less time.
  constexpr std::size_t kExternalPayload = 4096;
  struct Piece {
    std::size_t from, to;     // scratch_ range, or
    const std::string* ext;   // a payload written in place
  };
  std::vector<Piece> pieces;
  std::size_t mark = 0, total = 0;
  auto next = first;
  for (auto& m : msgs) {
    if (!keep_offsets) m.offset = next++;
    if (m.timestamp_ms == 0) m.timestamp_ms = ts;
    bool ext = m.payload.size() >= kExternalPayload;
    Writer w(scratch_);
    auto hdr = scratch_.size();
    w.fixed<std::uint32_t>(0);  // length and CRC, patched below
    w.fixed<std::uint32_t>(0);
    auto body_at = scratch_.size();
    encode_message_head(w, m, true);
    if (!ext) w.raw(m.payload);
    auto inline_len = scratch_.size() - body_at;
    auto body_len = inline_len + (ext ? m.payload.size() : 0);
    if (cfg_.max_record_bytes && body_len > cfg_.max_record_bytes) throw std::length_error("record exceeds maximum size");
    auto crc = crc32c(0, scratch_.data() + body_at, inline_len);
    if (ext) crc = crc32c(crc, m.payload.data(), m.payload.size());
    std::uint32_t le_len = static_cast<std::uint32_t>(body_len), le_crc = crc;
    if constexpr (std::endian::native == std::endian::big) le_len = std::byteswap(le_len), le_crc = std::byteswap(le_crc);
    std::memcpy(scratch_.data() + hdr, &le_len, 4);
    std::memcpy(scratch_.data() + hdr + 4, &le_crc, 4);
    infos.push_back({m.offset, m.timestamp_ms, total, static_cast<std::uint32_t>(kRecordHeader + body_len)});
    total += kRecordHeader + body_len;
    if (ext) {
      pieces.push_back({mark, scratch_.size(), nullptr});
      pieces.push_back({0, 0, &m.payload});
      mark = scratch_.size();
    }
  }
  // fsync=interval when producers are faster than the disk: they wait for it here, so that a
  // power failure never takes more than one segment (at most kMaxUnsynced) of confirmed data.
  if (cfg_.fsync == FsyncPolicy::interval)
    if (int e = sync_->keep_within(std::min<std::uint64_t>(cfg_.segment_bytes, kMaxUnsynced)))
      throw std::system_error(e, std::generic_category(), "fdatasync " + dir_.string());
  auto& seg = roll_if_needed(total);
  seg.write_in_pieces(cfg_.fsync == FsyncPolicy::always);
  if (cfg_.fsync == FsyncPolicy::always && cfg_.write_ahead_bytes && sync_->zeros_pay())
    seg.zero_ahead(seg.size_bytes() + total, std::min<std::uint64_t>(cfg_.write_ahead_bytes, cfg_.segment_bytes));
  auto base_pos = seg.size_bytes();
  for (auto& ri : infos) ri.position += base_pos;
  if (pieces.empty()) {
    seg.append(scratch_, infos);
  } else {
    pieces.push_back({mark, scratch_.size(), nullptr});
    std::vector<iovec> iov;
    iov.reserve(pieces.size());
    for (auto& p : pieces) {
      if (p.ext) iov.push_back({const_cast<char*>(p.ext->data()), p.ext->size()});
      else if (p.to > p.from) iov.push_back({scratch_.data() + p.from, p.to - p.from});
    }
    seg.append(iov, total, infos);
  }
  dirty_ = true;
  sync_->note_bytes(total);
  auto seq = cfg_.fsync == FsyncPolicy::always ? sync_->note_write(seg.size_bytes()) : sync_->note_write();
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

void Log::advance_to(std::uint64_t offset) {
  std::unique_lock lk(mu_);
  auto& active = *segs_.rbegin()->second;
  if (offset <= active.next_offset()) return;
  finish_rolls_locked(0);
  auto fresh = Segment::open(dir_, offset, true, cfg_.index_interval, cfg_.max_record_bytes);
  bool empty = active.record_count() == 0;
  if (!empty) active.seal();
  sync_->set_fd(fresh->fd());
  if (empty) {
    active.remove();
    segs_.erase(std::prev(segs_.end()));
  }
  segs_.emplace(offset, std::move(fresh));
  start_offset_ = std::max(start_offset_, segs_.begin()->first);
}

std::vector<Message> Log::read(std::uint64_t from, std::size_t max_msgs, std::size_t max_bytes) const {
  std::vector<Message> out;
  std::size_t bytes = 0;
  while (out.size() < max_msgs) {
    std::shared_ptr<Segment> seg;
    {
      std::shared_lock lk(mu_);
      if (from < start_offset_) from = start_offset_;
      auto it = segs_.upper_bound(from);
      if (it != segs_.begin()) --it;
      while (it != segs_.end() && it->second->next_offset() <= from) ++it;
      if (it == segs_.end()) return out;
      seg = it->second;
      if (!seg->sealed()) {  // still written to
        if (!read_segment(*seg, from, max_msgs, max_bytes, bytes, out) || std::next(it) == segs_.end()) return out;
        from = seg->next_offset();  // full, being flushed: go on with the one after it
        continue;
      }
    }
    // Sealed: nothing changes any more. A slow disk or tier does not hold up the writers.
    try {
      if (!read_segment(*seg, from, max_msgs, max_bytes, bytes, out)) return out;
    } catch (const std::exception&) {
      if (!out.empty()) return out;  // what was read is good; the next read reports the error
      std::shared_lock lk(mu_);
      auto it = segs_.find(seg->base_offset());
      if (it != segs_.end() && it->second == seg) throw;
      continue;  // expired, or moved, after it was picked: go on with what is there now
    }
    from = seg->next_offset();
  }
  return out;
}

// Appends the records of `seg` from offset `from` on; false when a limit was reached.
bool Log::read_segment(const Segment& seg, std::uint64_t from, std::size_t max_msgs, std::size_t max_bytes, std::size_t& bytes,
                       std::vector<Message>& out) const {
  std::string buf;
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
          if (buf.size() < kRecordHeader + len) return false;
          continue;
        }
        break;
      }
      auto body = std::string_view(buf).substr(p + kRecordHeader, len);
      if (crc32c(body) != crc) throw std::runtime_error(std::format("crc mismatch in {} at {}", seg.path().string(), pos + p));
      Reader br(body);
      auto m = decode_message(br, true);
      p += kRecordHeader + len;
      progressed = true;
      if (m.offset < from) continue;
      auto sz = m.approx_bytes();
      if (!out.empty() && bytes + sz > max_bytes) return false;
      bytes += sz;
      out.push_back(std::move(m));
    }
    if (!progressed) break;
    pos += p;
  }
  return out.size() < max_msgs;
}

std::optional<std::uint64_t> Log::offset_for_timestamp(std::int64_t ts) const {
  std::shared_lock lk(mu_);
  std::vector<std::shared_ptr<Segment>> sealed;
  for (auto& [base, seg] : segs_)
    if (seg->record_count() && seg->max_timestamp() >= ts && seg->sealed()) sealed.push_back(seg);
  auto start = start_offset_;
  auto find = [&](const Segment& seg) -> std::optional<std::uint64_t> {
    std::vector<RecordInfo> infos;
    seg.scan(&infos);
    for (auto& ri : infos)
      if (ri.timestamp_ms >= ts && ri.offset >= start) return ri.offset;
    return std::nullopt;
  };
  lk.unlock();
  for (auto& seg : sealed)
    if (auto o = find(*seg)) return o;
  lk.lock();
  for (auto& [_, seg] : segs_)  // the one written to, and any before it that is not sealed yet
    if (!seg->sealed() && seg->record_count() && seg->max_timestamp() >= ts)
      if (auto o = find(*seg)) return o;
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
  finish_rolls_locked(0);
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
  std::uint64_t seq;
  {
    std::unique_lock lk(mu_);
    finish_rolls_locked(kMaxRolls);
    if (cfg_.fsync != FsyncPolicy::interval) return;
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
  std::vector<std::shared_ptr<Segment>> moved;
  std::unique_lock lk(mu_);
  std::uint64_t total = 0;
  for (auto& [_, s] : segs_) total += s->size_bytes();
  std::size_t removed = 0;
  while (segs_.size() > 1) {
    auto& oldest = *segs_.begin()->second;
    bool by_size = cfg_.retention_bytes && total > cfg_.retention_bytes;
    bool by_age = cfg_.retention_ms && oldest.max_timestamp() < now - cfg_.retention_ms;
    if ((!by_size && !by_age) || rolling_locked(oldest)) break;
    total -= oldest.size_bytes();
    if (oldest.moved()) moved.push_back(segs_.begin()->second);
    else oldest.remove();
    segs_.erase(segs_.begin());
    ++removed;
  }
  start_offset_ = std::max(start_offset_, segs_.begin()->first);
  lk.unlock();
  drop_moved(moved);
  return removed;
}

std::size_t Log::truncate_prefix(std::uint64_t offset) {
  std::vector<std::shared_ptr<Segment>> moved;
  std::unique_lock lk(mu_);
  std::size_t removed = 0;
  finish_rolls_locked(kMaxRolls);
  while (segs_.size() > 1 && segs_.begin()->second->next_offset() <= offset && !rolling_locked(*segs_.begin()->second)) {
    if (auto& oldest = segs_.begin()->second; oldest->moved()) moved.push_back(oldest);
    else oldest->remove();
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
  lk.unlock();
  drop_moved(moved);
  return removed;
}

// ------------------------------------------------------------------ second tier
void Log::set_tiering(std::int64_t after_ms, std::uint64_t after_bytes) {
  std::unique_lock lk(mu_);
  cfg_.tier_after_ms = after_ms;
  cfg_.tier_after_bytes = after_bytes;
}

bool Log::slow(std::uint64_t from) const {
  std::shared_lock lk(mu_);
  auto it = segs_.upper_bound(std::max(from, start_offset_));
  if (it != segs_.begin()) --it;
  while (it != segs_.end() && it->second->next_offset() <= from) ++it;
  return it != segs_.end() && it->second->in_object_store();
}

TierInfo Log::tier_info() const {
  std::vector<std::shared_ptr<Segment>> moved;
  {
    std::shared_lock lk(mu_);
    for (auto& [_, s] : segs_)
      if (s->moved()) moved.push_back(s);
  }
  TierInfo t;
  for (auto& s : moved) ++t.segments, t.bytes += s->size_bytes(), t.unreachable += !s->reachable();
  return t;
}

void Log::save_tiered_locked() const {
  json::array a;
  for (auto& [_, m] : tiered_)
    a.push_back(json::object{{"base", m.base}, {"size", m.size}, {"next", m.next}, {"count", m.count}, {"max_ts", m.max_ts}, {"dir", m.dir.string()}});
  write_durable(dir_ / kTieredFile, json::serialize(json::object{{"segments", std::move(a)}}));
}

void Log::drop_moved(const std::vector<std::shared_ptr<Segment>>& gone) {
  if (gone.empty()) return;
  std::lock_guard lk(tiered_mu_);
  for (auto& s : gone) tiered_.erase(s->base_offset());
  try {
    save_tiered_locked();
  } catch (const std::exception& e) {
    // The files stay: after a restart these segments are there again and expire again.
    log::error("log {}: {}", dir_.string(), e.what());
    return;
  }
  for (auto& s : gone) s->remove();
}

bool Log::move_segment(std::int64_t now) {
  std::lock_guard one(move_mu_);
  std::shared_ptr<Segment> seg;
  std::filesystem::path to;
  {
    std::shared_lock lk(mu_);
    to = cfg_.tier_dir;
    if (to.empty() || (cfg_.tier_after_ms <= 0 && !cfg_.tier_after_bytes)) return false;
    std::uint64_t local = 0;
    for (auto& [_, s] : segs_)
      if (!s->moved()) {
        local += s->size_bytes();
        if (!seg && s->sealed() && s->size_bytes()) seg = s;  // the oldest one here
      }
    if (!seg) return false;
    bool old = cfg_.tier_after_ms > 0 && seg->max_timestamp() < now - cfg_.tier_after_ms;
    bool full = cfg_.tier_after_bytes && local > cfg_.tier_after_bytes;
    if (!old && !full) return false;
  }
  auto m = seg->copy_to(to);  // copied, forced to disk, read back
  {
    std::lock_guard lk(tiered_mu_);
    tiered_[m.base] = m;
    try {
      save_tiered_locked();
    } catch (...) {
      tiered_.erase(m.base);
      throw;
    }
  }
  std::shared_ptr<Segment> there = Segment::open_moved(m, cfg_.max_record_bytes, dir_);
  bool swapped = false;
  {
    std::unique_lock lk(mu_);
    if (auto it = segs_.find(m.base); it != segs_.end() && it->second == seg) it->second = there, swapped = true;
  }
  if (!swapped) {  // removed by retention during the copy
    drop_moved({there});
    return true;
  }
  seg->remove(there->in_object_store());
  static auto& n = metrics::Registry::global().counter("rstratix_tier_moved_segments_total", "", "Log segments moved to the second storage tier");
  static auto& b = metrics::Registry::global().counter("rstratix_tier_moved_bytes_total", "", "Bytes moved to the second storage tier");
  n.inc();
  b.inc(m.size);
  return true;
}

void Log::destroy() {
  std::lock_guard one(move_mu_);
  std::unique_lock lk(mu_);
  std::vector<std::shared_ptr<Segment>> moved;
  for (auto& [_, s] : segs_)
    if (s->moved()) moved.push_back(s);
  lk.unlock();
  for (auto& s : moved) s->remove();
  std::error_code ec;
  if (!cfg_.tier_dir.empty() && !ObjectStore::is(cfg_.tier_dir)) {  // only what is empty now
    fs::remove(cfg_.tier_dir, ec);
    fs::remove(cfg_.tier_dir.parent_path(), ec);
  }
}

std::size_t Log::compact() {
  std::unique_lock lk(mu_);
  finish_rolls_locked(0);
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
      auto m = decode_message(r, true);
      if (!m.key.empty()) latest[m.key] = m.offset;
    }
  }
  // Pass 2: rewrite sealed segments keeping only the newest record per key.
  std::size_t dropped = 0;
  for (auto it = segs_.begin(); it != segs_.end(); ++it) {
    auto& seg = it->second;
    if (!seg->sealed() || seg->moved()) continue;
    std::vector<RecordInfo> infos;
    seg->scan(&infos);
    std::string out;
    std::size_t seg_dropped = 0;
    for (auto& ri : infos) {
      buf.clear();
      seg->read_at(ri.position, ri.size, buf);
      Reader r(std::string_view(buf).substr(kRecordHeader));
      auto m = decode_message(r, true);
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

void Log::capture(Capture& c) const {
  std::shared_lock lk(mu_);
  for (auto& [base, s] : segs_) {
    auto file = dir_ / Segment::file_name(base, ".log");
    if (s->moved()) {
      c.moved(file, s->path(), s->size_bytes());
      continue;
    }
    c.file(file, s->size_bytes());
    if (s->sealed()) c.file_if_exists(dir_ / Segment::file_name(base, ".idx"));  // otherwise it is built again
    else c.file_if_exists(dir_ / Segment::file_name(base, kRollMark));
  }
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
