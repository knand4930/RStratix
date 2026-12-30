#include "rstratix/broker/stream.hpp"

#include "rstratix/storage/capture.hpp"

#include <fcntl.h>
#include <unistd.h>

#include <charconv>
#include <format>
#include <fstream>
#include <iterator>
#include <map>
#include <algorithm>
#include <string_view>
#include <unordered_map>

#include "rstratix/broker/subject.hpp"
#include "rstratix/common/bytes.hpp"
#include "rstratix/common/clock.hpp"
#include "rstratix/common/crc32c.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/common/metrics.hpp"

namespace rstratix {

namespace json = boost::json;

json::object StreamConfig::to_json() const {
  json::object o;
  o["name"] = name;
  o["description"] = description;
  o["subjects"] = jsonu::to_array(subjects);
  o["partitions"] = partitions;
  o["storage"] = storage;
  o["retention_bytes"] = retention_bytes;
  o["retention_ms"] = retention_ms;
  o["max_msgs"] = max_msgs;
  o["max_msg_size"] = max_msg_size;
  o["retention"] = retention == StreamRetention::interest ? "interest" : "limits";
  o["compact"] = compact;
  o["dedup_window_ms"] = dedup_window_ms;
  o["dedup_max_entries"] = dedup_max_entries;
  o["producer_sequences"] = producer_sequences;
  o["max_producers"] = max_producers;
  o["replicas"] = replicas;
  if (leaders > 1) o["leaders"] = leaders;
  o["follower_reads"] = follower_reads;
  o["partitioner"] = partitioner;
  o["partitioner_params"] = partitioner_params;
  o["segment_bytes"] = segment_bytes;
  if (tier_after_ms) o["tier_after_ms"] = tier_after_ms;
  if (tier_after_bytes) o["tier_after_bytes"] = tier_after_bytes;
  if (!compression.empty()) o["compression"] = compression;
  o["fsync"] = fsync;
  o["deny_purge"] = deny_purge;
  o["sealed"] = sealed;
  o["schema_subject"] = schema_subject;
  if (!mirror.empty()) o["mirror"] = mirror;
  if (epoch) o["epoch"] = epoch;
  return o;
}

Result<StreamConfig> StreamConfig::from_json(const json::object& o) {
  StreamConfig c;
  c.name = jsonu::str(o, "name");
  if (c.name.empty()) return err(Errc::invalid_argument, "stream name is required");
  for (char ch : c.name)
    if (ch == ' ' || ch == '*' || ch == '>' || ch == '\0' || ch == '\\' || ch == '/')
      return err(Errc::invalid_argument, "stream name must not contain spaces, '*', '>', '/' or '\\'");
  // dots separate a tenant namespace ("acme.orders"); never leading, trailing or doubled
  if (c.name.front() == '.' || c.name.back() == '.' || c.name.find("..") != std::string::npos)
    return err(Errc::invalid_argument, "stream name must not start or end with '.' or contain '..'");
  c.description = jsonu::str(o, "description");
  c.subjects = jsonu::strs(o, "subjects");
  for (auto& s : c.subjects)
    if (!valid_filter(s)) return err(Errc::invalid_argument, "invalid subject filter: " + s);
  c.partitions = jsonu::num<std::uint32_t>(o, "partitions", 1);
  if (c.partitions == 0) return err(Errc::invalid_argument, "partitions must be >= 1");
  c.storage = jsonu::str(o, "storage", "file");
  c.retention_bytes = jsonu::num<std::uint64_t>(o, "retention_bytes", 0);
  c.retention_ms = jsonu::num<std::int64_t>(o, "retention_ms", 0);
  c.max_msgs = jsonu::num<std::uint64_t>(o, "max_msgs", 0);
  c.max_msg_size = jsonu::num<std::size_t>(o, "max_msg_size", 0);
  auto r = jsonu::str(o, "retention", "limits");
  if (r == "interest") c.retention = StreamRetention::interest;
  else if (r != "limits") return err(Errc::invalid_argument, "retention must be limits|interest");
  c.compact = jsonu::boolean(o, "compact", false);
  c.dedup_window_ms = jsonu::num<std::int64_t>(o, "dedup_window_ms", 120'000);
  c.dedup_max_entries = jsonu::num<std::size_t>(o, "dedup_max_entries", 0);
  c.producer_sequences = jsonu::boolean(o, "producer_sequences", false);
  c.max_producers = jsonu::num<std::size_t>(o, "max_producers", 10'000);
  if (c.producer_sequences && !c.max_producers) return err(Errc::invalid_argument, "max_producers must be >= 1");
  c.replicas = std::max<std::uint32_t>(1, jsonu::num<std::uint32_t>(o, "replicas", 1));
  c.leaders = std::max<std::uint32_t>(1, jsonu::num<std::uint32_t>(o, "leaders", 1));
  if (c.leaders > 1) {
    if (c.replicas < 2) return err(Errc::invalid_argument, "leaders needs a replicated stream (replicas > 1)");
    if (c.leaders > c.partitions) return err(Errc::invalid_argument, "leaders must not exceed partitions");
    if (c.leaders > 64) return err(Errc::invalid_argument, "leaders must not exceed 64");
  }
  c.follower_reads = jsonu::boolean(o, "follower_reads", false);
  if (c.replicas > 1) {
    if (std::any_of(c.subjects.begin(), c.subjects.end(), [&](auto& s) { return s != c.name; }))
      return err(Errc::invalid_argument, "replicated streams take direct publishes only (no subject capture)");
    if (c.storage == "memory") return err(Errc::invalid_argument, "replicated streams need persistent storage");
  }
  c.partitioner = jsonu::str(o, "partitioner", "hash");
  c.partitioner_params = jsonu::obj(o, "partitioner_params");
  c.segment_bytes = jsonu::num<std::size_t>(o, "segment_bytes", 0);
  c.tier_after_ms = jsonu::num<std::int64_t>(o, "tier_after_ms", 0);
  c.tier_after_bytes = jsonu::num<std::uint64_t>(o, "tier_after_bytes", 0);
  if (c.tier_after_ms < 0) return err(Errc::invalid_argument, "tier_after_ms must not be negative");
  if (c.tiered() && c.storage != "file") return err(Errc::invalid_argument, "tiered storage needs storage=file");
  if (c.tiered() && c.compact) return err(Errc::invalid_argument, "a compacted stream cannot use tiered storage: moved segments are not rewritten");
  c.compression = jsonu::str(o, "compression");
  if (!c.compression.empty() && !storage::codec_of(c.compression)) return err(Errc::invalid_argument, "compression must be off|lz4");
  c.fsync = jsonu::str(o, "fsync");
  if (!c.fsync.empty() && c.fsync != "always" && c.fsync != "interval" && c.fsync != "never")
    return err(Errc::invalid_argument, "fsync must be always|interval|never");
  c.deny_purge = jsonu::boolean(o, "deny_purge", false);
  c.sealed = jsonu::boolean(o, "sealed", false);
  c.schema_subject = jsonu::str(o, "schema_subject");
  c.mirror = jsonu::str(o, "mirror");
  c.epoch = jsonu::num<std::uint64_t>(o, "epoch", 0);
  return c;
}

storage::LogConfig Stream::log_config(const StreamConfig& c) const {
  auto lc = defaults_;
  if (c.segment_bytes) lc.segment_bytes = c.segment_bytes;
  if (c.fsync == "always") lc.fsync = FsyncPolicy::always;
  else if (c.fsync == "interval") lc.fsync = FsyncPolicy::interval;
  else if (c.fsync == "never") lc.fsync = FsyncPolicy::never;
  // Replicated: the Raft log is what makes an acknowledged write durable, and the copy
  // is flushed before that log is compacted.
  if (c.replicas > 1 && lc.fsync == FsyncPolicy::always) lc.fsync = FsyncPolicy::interval;
  lc.retention_bytes = c.retention_bytes;
  lc.retention_ms = c.retention_ms;
  lc.tier_after_ms = c.tier_after_ms;
  lc.tier_after_bytes = c.tier_after_bytes;
  return lc;
}

std::unique_ptr<storage::PartitionStore> Stream::open_partition(const StreamConfig& c, std::uint32_t p) const {
  auto lc = log_config(c);
  auto id = std::to_string(p);
  if (!lc.tier_dir.empty()) lc.tier_dir = lc.tier_dir / "streams" / dir_.filename() / id;
  return storage::StorageBackends::instance().create(c.storage, dir_ / id, lc);
}

Result<std::unique_ptr<Stream>> Stream::open(StreamConfig cfg, const std::filesystem::path& dir,
                                             const storage::LogConfig& defaults) {
  register_builtin_strategies();
  std::unique_ptr<Stream> s(new Stream());
  s->dir_ = dir;
  s->defaults_ = defaults;
  s->partitioner_ = Partitioners::instance().create(cfg.partitioner, cfg.partitioner_params);
  if (!s->partitioner_) return err(Errc::invalid_argument, "unknown partitioner: " + cfg.partitioner);
  if (!storage::StorageBackends::instance().contains(cfg.storage))
    return err(Errc::invalid_argument, "unknown storage backend: " + cfg.storage);
  if (cfg.subjects.empty()) cfg.subjects.push_back(cfg.name);
  try {
    for (std::uint32_t p = 0; p < cfg.partitions; ++p) s->parts_.push_back(s->open_partition(cfg, p));
  } catch (const std::exception& e) {
    return err(Errc::internal, std::format("opening stream {}: {}", cfg.name, e.what()));
  }
  if (cfg.replicas > 1 && !s->parts_.front()->replicable())
    return err(Errc::invalid_argument, "storage backend " + cfg.storage + " cannot hold replicated streams");
  for (std::size_t p = 0; p < s->parts_.size(); ++p) {
    s->part_mu_.push_back(std::make_unique<std::mutex>());
    s->producers_.push_back(std::make_unique<Producers>());
  }
  s->dedup_.configure(cfg.dedup_window_ms, cfg.dedup_max_entries);
  s->replicated_ = cfg.replicas > 1;
  s->cfg_ = std::move(cfg);
  try {
    s->load_state();
    s->rebuild_dedup();
  } catch (const std::exception& e) {
    // Records on a storage tier that cannot be reached: serve the rest.
    log::error("stream {}: what it remembers for deduplication is incomplete: {}", s->cfg_.name, e.what());
  }
  return s;
}

Stream::~Stream() = default;

void Stream::rebuild_dedup() {
  if (!dedup_.enabled()) return;
  auto since = now_ms() - cfg_.dedup_window_ms;
  for (std::uint32_t p = 0; p < parts_.size(); ++p) {
    auto start = parts_[p]->offset_for_timestamp(since);
    if (!start) continue;
    for (auto off = *start; off < parts_[p]->end_offset();) {
      auto batch = parts_[p]->read(off, 4096, 16 << 20);
      if (batch.empty()) break;
      for (auto& m : batch)
        if (!m.msg_id.empty() && !sequenced(m)) dedup_.record(m.msg_id, p, m.offset, m.timestamp_ms);
      off = batch.back().offset + 1;
    }
  }
}

// Called without the stream lock held (it takes it briefly to read the subject).
Result<void> Stream::validate(Message& m) const {
  std::string subject;
  {
    std::shared_lock lk(mu_);
    subject = cfg_.schema_subject;
  }
  return validate_message(schemas_.get(), subject, m);
}

std::uint32_t Stream::select_locked(const Message& m) const {
  std::lock_guard sl(select_mu_);
  return partitioner_->select(m, static_cast<std::uint32_t>(parts_.size()));
}

std::uint64_t Stream::append_partition(std::uint32_t p, std::span<Message> msgs) {
  std::lock_guard pl(*part_mu_[p]);
  auto first = parts_[p]->append(msgs);
  trim_locked(p);
  return first;
}

void Stream::trim_locked(std::uint32_t p) {
  if (cfg_.max_msgs && parts_[p]->end_offset() - parts_[p]->start_offset() > cfg_.max_msgs)
    parts_[p]->truncate_prefix(parts_[p]->end_offset() - cfg_.max_msgs);
}

// ------------------------------------------------------------------ producer sequences
std::optional<std::pair<std::string_view, std::uint64_t>> Stream::parse_sequence(std::string_view id) {
  auto colon = id.rfind(':');
  if (colon == std::string_view::npos || colon == 0 || colon + 1 == id.size()) return std::nullopt;
  std::uint64_t n = 0;
  auto [end, ec] = std::from_chars(id.data() + colon + 1, id.data() + id.size(), n);
  if (ec != std::errc{} || end != id.data() + id.size()) return std::nullopt;
  return std::pair(id.substr(0, colon), n);
}

void Stream::Producers::record(std::string_view name, State s, std::size_t max) {
  auto [it, fresh] = map.try_emplace(std::string(name), s);
  if (!fresh) {
    by_age.erase({it->second.ts, it->first});
    s.ts = std::max(s.ts, it->second.ts);
    if (s.seq < it->second.seq) s.seq = it->second.seq, s.offset = it->second.offset;
    it->second = s;
  }
  by_age.emplace(it->second.ts, it->first);
  while (map.size() > max) {
    map.erase(by_age.begin()->second);
    by_age.erase(by_age.begin());
  }
}

// Called under partition p's append lock with stored messages (offsets assigned).
void Stream::record_producers(std::uint32_t p, std::span<const Message> ms, std::int64_t ts) {
  if (!cfg_.producer_sequences) return;
  // the last number of each producer in the batch is the one that counts
  std::unordered_map<std::string_view, Producers::State> last;
  for (auto& m : ms)
    if (auto s = parse_sequence(m.msg_id))
      if (auto& e = last[s->first]; !e.ts || s->second >= e.seq) e = {s->second, m.offset, ts};
  for (auto& [name, st] : last) producers_[p]->record(name, st, cfg_.max_producers);
  if (!last.empty()) state_dirty_ = true;
}

// A number identifies a message only if a repeat reaches the same partition.
Result<void> Stream::check_sequence_locked(const Message& m, bool explicit_partition) const {
  if (parts_.size() == 1 || explicit_partition || !sequenced(m)) return {};
  if (cfg_.partitioner == "hash" && !m.key.empty()) return {};
  return err(Errc::invalid_argument,
             "producer_sequences on several partitions needs a key (hash partitioner) or an explicit partition, so that a repeated message "
             "reaches the partition that holds it");
}

// State file: u32 crc32c(body) | body
// body: u8 version | varint duplicates | varint parts | parts x (varint end offset
//       | varint n | n x (str producer | varint seq | varint offset | svarint ts))
// It is written without flushing the log first, so after a power loss it can be ahead of
// the log: entries pointing past the end are dropped and the partition is read again.
void Stream::load_state() {
  if (!parts_.front()->persistent()) return;
  std::vector<std::optional<std::uint64_t>> upto(parts_.size());
  std::ifstream in(dir_ / "state", std::ios::binary);
  std::string data((std::istreambuf_iterator<char>(in)), {});
  try {
    if (data.size() > 4) {
      Reader h(data);
      auto crc = h.fixed<std::uint32_t>();
      auto body = std::string_view(data).substr(4);
      if (crc32c(body) != crc) throw DecodeError("checksum");
      Reader r(body);
      if (r.u8() != 1) throw DecodeError("version");
      duplicates_ = r.varint();
      auto n = r.varint();
      for (std::uint64_t p = 0; p < n; ++p) {
        auto end = r.varint();
        auto k = r.varint();
        for (std::uint64_t i = 0; i < k; ++i) {
          auto name = r.str();
          Producers::State st;
          st.seq = r.varint();
          st.offset = r.varint();
          st.ts = r.svarint();
          if (cfg_.producer_sequences && p < parts_.size() && st.offset < parts_[p]->end_offset())
            producers_[p]->record(name, st, cfg_.max_producers);
        }
        if (p < parts_.size() && end <= parts_[p]->end_offset()) upto[p] = end;
      }
    }
  } catch (const DecodeError& e) {
    log::warn("stream {}: state file unreadable ({}); reading the log instead", cfg_.name, e.what());
    std::fill(upto.begin(), upto.end(), std::nullopt);
  }
  if (cfg_.producer_sequences)
    for (std::uint32_t p = 0; p < parts_.size(); ++p) rebuild_producers(p, upto[p].value_or(0));
}

void Stream::rebuild_producers(std::uint32_t p, std::uint64_t from) {
  for (auto off = std::max(from, parts_[p]->start_offset()); off < parts_[p]->end_offset();) {
    auto batch = parts_[p]->read(off, 4096, 16 << 20);
    if (batch.empty()) break;
    record_producers(p, batch, batch.back().timestamp_ms);
    off = batch.back().offset + 1;
  }
}

void Stream::save_state() {
  std::lock_guard sl(state_mu_);
  if (!state_dirty_.exchange(false)) return;
  std::string body;
  Writer w(body);
  std::filesystem::path path;
  {
    std::shared_lock lk(mu_);
    if (parts_.empty() || !parts_.front()->persistent()) return;
    path = dir_ / "state";
    w.u8(1);
    w.varint(duplicates_.load());
    w.varint(parts_.size());
    for (std::uint32_t p = 0; p < parts_.size(); ++p) {
      std::lock_guard pl(*part_mu_[p]);
      // Without producer sequences nothing vouches for the log: if they are enabled
      // later, the partition is read from its start.
      w.varint(cfg_.producer_sequences ? parts_[p]->end_offset() : 0);
      w.varint(producers_[p]->map.size());
      for (auto& [name, st] : producers_[p]->map) {
        w.str(name);
        w.varint(st.seq);
        w.varint(st.offset);
        w.svarint(st.ts);
      }
    }
  }
  std::string rec;
  Writer(rec).fixed(crc32c(body));
  rec += body;
  auto tmp = path;
  tmp += ".tmp";
  int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
  bool ok = fd >= 0;
  for (std::size_t at = 0; ok && at < rec.size();) {
    auto n = ::write(fd, rec.data() + at, rec.size() - at);
    if (n <= 0) ok = false;
    else at += static_cast<std::size_t>(n);
  }
  ok = ok && ::fdatasync(fd) == 0;
  if (fd >= 0) ::close(fd);
  std::error_code ec;
  if (ok) std::filesystem::rename(tmp, path, ec);
  if (!ok || ec) {
    state_dirty_ = true;  // retried at the next housekeeping round
    std::filesystem::remove(tmp, ec);
    log::warn("stream {}: cannot write the state file", path.parent_path().string());
  }
}

std::vector<Stream::ProducerState> Stream::producers(const std::string& only) const {
  std::vector<ProducerState> out;
  std::shared_lock lk(mu_);
  for (std::uint32_t p = 0; p < parts_.size(); ++p) {
    std::lock_guard pl(*part_mu_[p]);
    auto& m = producers_[p]->map;
    auto add = [&](const std::string& n, const Producers::State& s) { out.push_back({n, p, s.seq, s.offset, s.ts}); };
    if (only.empty()) {
      for (auto& [n, s] : m) add(n, s);
    } else if (auto it = m.find(only); it != m.end()) {
      add(it->first, it->second);
    }
  }
  return out;
}

std::optional<PublishAck> Stream::lookup(const std::string& id) const {
  std::shared_lock lk(mu_);
  if (!dedup_.enabled()) return std::nullopt;
  auto h = const_cast<DedupWindow&>(dedup_).check(id, now_ms());
  if (!h) return std::nullopt;
  return PublishAck{cfg_.name, h->partition, h->offset, true};
}

static Error read_only_copy(const StreamConfig& c) {
  return {Errc::rejected, std::format("stream {} is a read-only copy kept by the federation link {}: only federation.promote opens it for writing", c.name, c.mirror)};
}

std::optional<Error> Stream::write_refusal() const {
  std::shared_lock lk(mu_);
  if (cfg_.mirror.empty()) return std::nullopt;
  return read_only_copy(cfg_);
}

// Called with mu_ shared.
Result<PublishAck> Stream::publish_locked(Message& m, std::optional<std::uint32_t> partition) {
  if (!cfg_.mirror.empty()) return std::unexpected(read_only_copy(cfg_));
  if (cfg_.sealed) return err(Errc::rejected, "stream is sealed");
  if (cfg_.max_msg_size && m.payload.size() > cfg_.max_msg_size)
    return err(Errc::limit_exceeded, "message exceeds stream max_msg_size");
  if (partition && *partition >= parts_.size()) return err(Errc::invalid_argument, "partition out of range");
  if (auto c = check_sequence_locked(m, partition.has_value()); !c) return std::unexpected(c.error());
  auto now = now_ms();
  if (sequenced(m)) {
    try {
      auto p = partition ? *partition : select_locked(m);
      std::lock_guard pl(*part_mu_[p]);
      auto s = *parse_sequence(m.msg_id);
      if (auto it = producers_[p]->map.find(std::string(s.first)); it != producers_[p]->map.end() && s.second <= it->second.seq) {
        note_duplicates(1);
        return PublishAck{cfg_.name, p, it->second.offset, true};
      }
      auto off = parts_[p]->append(std::span<Message>(&m, 1));
      record_producers(p, std::span<const Message>(&m, 1), now);
      trim_locked(p);
      return PublishAck{cfg_.name, p, off, false};
    } catch (const std::exception& e) {
      return err(Errc::internal, std::string("append failed: ") + e.what());
    }
  }
  bool dedup = !m.msg_id.empty() && dedup_.enabled();
  const std::string id = dedup ? m.msg_id : std::string();
  const std::string* ids[1] = {&id};
  ClaimGuard claim(dedup_);
  if (dedup) {
    std::vector<std::optional<DedupWindow::Hit>> hits;
    dedup_.acquire(ids, now, hits);
    if (hits[0]) {
      note_duplicates(1);
      return PublishAck{cfg_.name, hits[0]->partition, hits[0]->offset, true};
    }
    claim.ids.push_back(&id);
  }
  std::uint64_t off;
  std::uint32_t p;
  try {
    p = partition ? *partition : select_locked(m);
    off = append_partition(p, std::span<Message>(&m, 1));
  } catch (const std::exception& e) {
    return err(Errc::internal, std::string("append failed: ") + e.what());
  }
  if (dedup) {
    DedupWindow::Commit c{&id, p, off};
    dedup_.commit(std::span(&c, 1), now);
    claim.ids[0] = nullptr;
  }
  return PublishAck{cfg_.name, p, off, false};
}

Result<PublishAck> Stream::publish(Message m, std::optional<std::uint32_t> partition) {
  if (replicated_) {
    auto rep = replicator();
    if (!rep) return err(Errc::unavailable, "replicated stream: replication is not running on this node (starting, stopping or not configured)");
    std::vector<Message> one;
    one.push_back(std::move(m));
    auto r = rep->publish(std::move(one), partition);
    if (!r) return std::unexpected(r.error());
    return std::move(r->front());
  }
  if (auto v = validate(m); !v) return std::unexpected(v.error());  // outside the publish lock
  Result<PublishAck> r;
  std::function<void(std::uint32_t, std::uint64_t)> hook;
  {
    std::shared_lock lk(mu_);
    r = publish_locked(m, partition);
    hook = hook_;
  }
  if (r && !r->duplicate && hook) hook(r->partition, r->offset + 1);
  return r;
}

Result<std::vector<PublishAck>> Stream::publish_batch(std::vector<Message> msgs, std::optional<std::uint32_t> partition) {
  if (replicated_) {
    auto rep = replicator();
    if (!rep) return err(Errc::unavailable, "replicated stream: replication is not running on this node (starting, stopping or not configured)");
    return rep->publish(std::move(msgs), partition);
  }
  std::vector<PublishAck> acks(msgs.size());
  for (std::size_t i = 0; i < msgs.size(); ++i)  // outside the publish lock; all or nothing
    if (auto v = validate(msgs[i]); !v) return err(v.error().code, std::format("message {}: {}", i, v.error().message));
  std::map<std::uint32_t, std::uint64_t> touched;
  std::function<void(std::uint32_t, std::uint64_t)> hook;
  {
    std::shared_lock lk(mu_);
    if (!cfg_.mirror.empty()) return std::unexpected(read_only_copy(cfg_));
    if (cfg_.sealed) return err(Errc::rejected, "stream is sealed");
    if (partition && *partition >= parts_.size()) return err(Errc::invalid_argument, "partition out of range");
    auto now = now_ms();
    bool dedup = false;
    for (auto& m : msgs) {
      if (cfg_.max_msg_size && m.payload.size() > cfg_.max_msg_size)
        return err(Errc::limit_exceeded, "message exceeds stream max_msg_size");
      if (auto c = check_sequence_locked(m, partition.has_value()); !c) return std::unexpected(c.error());
      dedup |= !m.msg_id.empty() && !sequenced(m);
    }
    dedup = dedup && dedup_.enabled();
    // Ids are claimed, not locked: producers with different ids append in parallel. A
    // repeated id inside the batch is a duplicate of its first occurrence.
    std::vector<std::string> ids;               // distinct ids, owned (messages are moved below)
    std::vector<std::ptrdiff_t> claim_of(msgs.size(), -1), dup_of(msgs.size(), -1);
    std::vector<std::optional<DedupWindow::Hit>> hits;
    ClaimGuard claim(dedup_);
    if (dedup) {
      std::unordered_map<std::string_view, std::size_t> first;
      for (std::size_t i = 0; i < msgs.size(); ++i) {
        if (msgs[i].msg_id.empty() || sequenced(msgs[i])) continue;
        auto [it, fresh] = first.try_emplace(msgs[i].msg_id, i);
        if (!fresh) {
          dup_of[i] = static_cast<std::ptrdiff_t>(it->second);
          continue;
        }
        claim_of[i] = static_cast<std::ptrdiff_t>(ids.size());
        ids.push_back(msgs[i].msg_id);
      }
      std::vector<const std::string*> ptrs;
      ptrs.reserve(ids.size());
      for (auto& id : ids) ptrs.push_back(&id);
      dedup_.acquire(ptrs, now, hits);
      for (std::size_t k = 0; k < ids.size(); ++k) claim.ids.push_back(hits[k] ? nullptr : &ids[k]);
    }
    std::map<std::uint32_t, std::vector<std::size_t>> groups;
    std::vector<DedupWindow::Commit> commits;
    try {
      for (std::size_t i = 0; i < msgs.size(); ++i) {
        if (dup_of[i] >= 0) continue;  // answered once its first occurrence is placed
        if (claim_of[i] >= 0)
          if (auto& h = hits[static_cast<std::size_t>(claim_of[i])]) {
            acks[i] = {cfg_.name, h->partition, h->offset, true};
            note_duplicates(1);
            continue;
          }
        groups[partition ? *partition : select_locked(msgs[i])].push_back(i);
      }
    } catch (const std::exception& e) {
      return err(Errc::internal, std::string("partition selection failed: ") + e.what());
    }
    for (auto& [p, idx] : groups) {
      std::vector<Message> batch;
      batch.reserve(idx.size());
      std::uint64_t first;
      try {
        if (!cfg_.producer_sequences) {
          for (auto i : idx) batch.push_back(std::move(msgs[i]));
          first = append_partition(p, batch);
        } else {
          // Checked and appended under the partition's lock: numbers of one producer that
          // are not above the highest stored (or an earlier one of this batch) are repeats.
          std::lock_guard pl(*part_mu_[p]);
          std::unordered_map<std::string, std::uint64_t> high;
          std::vector<std::size_t> kept, repeats;
          std::vector<std::string> names;
          for (auto i : idx) {
            if (auto s = parse_sequence(msgs[i].msg_id)) {
              std::string name(s->first);
              auto h = high.find(name);
              if (h == high.end())
                if (auto it = producers_[p]->map.find(name); it != producers_[p]->map.end()) h = high.emplace(name, it->second.seq).first;
              if (h != high.end() && s->second <= h->second) {
                repeats.push_back(i);
                names.push_back(std::move(name));
                continue;
              }
              high[std::move(name)] = s->second;
            }
            kept.push_back(i);
            batch.push_back(std::move(msgs[i]));
          }
          first = parts_[p]->end_offset();
          if (!batch.empty()) {
            first = parts_[p]->append(batch);
            record_producers(p, batch, now);
            trim_locked(p);
          }
          for (std::size_t k = 0; k < repeats.size(); ++k) {
            auto it = producers_[p]->map.find(names[k]);
            acks[repeats[k]] = {cfg_.name, p, it != producers_[p]->map.end() ? it->second.offset : 0, true};
          }
          note_duplicates(repeats.size());
          idx = std::move(kept);
          if (idx.empty()) continue;
        }
      } catch (const std::exception& e) {
        return err(Errc::internal, std::string("append failed: ") + e.what());
      }
      commits.clear();
      for (std::size_t k = 0; k < idx.size(); ++k) {
        acks[idx[k]] = {cfg_.name, p, first + k, false};
        if (auto c = claim_of[idx[k]]; c >= 0) {
          auto u = static_cast<std::size_t>(c);
          commits.push_back({&ids[u], p, first + k});
          claim.ids[u] = nullptr;
        }
      }
      if (!commits.empty()) dedup_.commit(commits, now);
      touched[p] = first + idx.size();
    }
    for (std::size_t i = 0; i < msgs.size(); ++i)
      if (dup_of[i] >= 0) {
        auto& o = acks[static_cast<std::size_t>(dup_of[i])];
        acks[i] = {cfg_.name, o.partition, o.offset, true};
        note_duplicates(1);
      }
    hook = hook_;
  }
  if (hook)
    for (auto [p, end] : touched) hook(p, end);
  return acks;
}

Result<std::vector<Message>> Stream::fetch(std::uint32_t p, std::uint64_t offset, std::size_t max_msgs,
                                           std::size_t max_bytes) const {
  std::shared_lock lk(mu_);
  if (p >= parts_.size()) return err(Errc::invalid_argument, "partition out of range");
  try {
    return parts_[p]->read(offset, max_msgs, max_bytes);
  } catch (const std::exception& e) {
    return err(Errc::internal, std::string("read failed: ") + e.what());
  }
}

bool Stream::slow(std::uint32_t p, std::uint64_t offset) const {
  std::shared_lock lk(mu_);
  return p < parts_.size() && parts_[p]->slow(offset);
}

Result<std::uint64_t> Stream::offset_for_timestamp(std::uint32_t p, std::int64_t ts) const {
  std::shared_lock lk(mu_);
  if (p >= parts_.size()) return err(Errc::invalid_argument, "partition out of range");
  try {
    auto o = parts_[p]->offset_for_timestamp(ts);
    return o ? *o : parts_[p]->end_offset();
  } catch (const std::exception& e) {
    return err(Errc::internal, std::string("read failed: ") + e.what());
  }
}

bool Stream::captures(std::string_view subject) const {
  std::shared_lock lk(mu_);
  for (auto& f : cfg_.subjects)
    if (subject_matches(f, subject)) return true;
  return false;
}

StreamConfig Stream::config() const {
  std::shared_lock lk(mu_);
  return cfg_;
}

Result<void> Stream::update(const StreamConfig& next) {
  Changing c(changing_);
  std::unique_lock lk(mu_);
  if (next.name != cfg_.name) return err(Errc::invalid_argument, "stream name cannot change");
  if (next.storage != cfg_.storage) return err(Errc::invalid_argument, "storage backend cannot change");
  if ((next.replicas > 1) != (cfg_.replicas > 1)) return err(Errc::invalid_argument, "a stream cannot become replicated or stop being so; create a new stream");
  if (next.leaders != cfg_.leaders) return err(Errc::invalid_argument, "leaders cannot change; create a new stream");
  if (next.epoch < cfg_.epoch) return err(Errc::conflict, "stream " + cfg_.name + " was promoted meanwhile, nothing was changed");
  if (next.partitions < cfg_.partitions)
    return err(Errc::invalid_argument, "partition count can only increase (key ordering would break)");
  if (next.partitioner != cfg_.partitioner || next.partitioner_params != cfg_.partitioner_params) {
    auto p = Partitioners::instance().create(next.partitioner, next.partitioner_params);
    if (!p) return err(Errc::invalid_argument, "unknown partitioner: " + next.partitioner);
    partitioner_ = std::move(p);
  }
  try {
    for (auto p = cfg_.partitions; p < next.partitions; ++p) parts_.push_back(open_partition(next, p));
  } catch (const std::exception& e) {
    return err(Errc::internal, e.what());
  }
  while (part_mu_.size() < parts_.size()) part_mu_.push_back(std::make_unique<std::mutex>());
  while (producers_.size() < parts_.size()) producers_.push_back(std::make_unique<Producers>());
  bool learn = next.producer_sequences && !cfg_.producer_sequences;
  for (auto& part : parts_) {
    part->set_retention(next.retention_bytes, next.retention_ms);
    part->set_tiering(next.tier_after_ms, next.tier_after_bytes);
  }
  dedup_.configure(next.dedup_window_ms, next.dedup_max_entries);
  auto subjects = next.subjects.empty() ? std::vector<std::string>{next.name} : next.subjects;
  cfg_ = next;
  cfg_.subjects = std::move(subjects);
  if (!cfg_.producer_sequences)
    for (auto& t : producers_) *t = {};
  else if (learn)  // just enabled: learn from what is stored
    for (std::uint32_t p = 0; p < parts_.size(); ++p) rebuild_producers(p, 0);
  state_dirty_ = true;
  return {};
}

std::uint32_t Stream::partition_count() const {
  std::shared_lock lk(mu_);
  return static_cast<std::uint32_t>(parts_.size());
}
std::uint64_t Stream::start_offset(std::uint32_t p) const {
  std::shared_lock lk(mu_);
  return p < parts_.size() ? parts_[p]->start_offset() : 0;
}
std::uint64_t Stream::end_offset(std::uint32_t p) const {
  std::shared_lock lk(mu_);
  return p < parts_.size() ? parts_[p]->end_offset() : 0;
}

void Stream::tick(std::int64_t now) {
  std::shared_lock lk(mu_);
  for (auto& p : parts_) p->tick(now);
}

void Stream::flush() {
  std::shared_lock lk(mu_);
  for (auto& p : parts_) p->flush();
}

// ------------------------------------------------------------------ replication
void Stream::note_duplicates(std::uint64_t n) {
  if (!n) return;
  duplicates_.fetch_add(n, std::memory_order_relaxed);
  state_dirty_ = true;
}

void Stream::raise_duplicates(std::uint64_t total) {
  auto cur = duplicates_.load(std::memory_order_relaxed);
  while (cur < total && !duplicates_.compare_exchange_weak(cur, total, std::memory_order_relaxed)) {}
  if (cur < total) state_dirty_ = true;
}

void Stream::set_replicator(std::shared_ptr<Replicator> r) {
  std::unique_lock lk(mu_);
  replicator_ = std::move(r);
}

std::shared_ptr<Stream::Replicator> Stream::replicator() const {
  std::shared_lock lk(mu_);
  return replicator_;
}

bool Stream::leads_or_follows(std::uint32_t p) const {
  if (!replicated_) return true;
  auto r = replicator();
  return r && (r->leading(p) || (config().follower_reads && !r->read_refusal(p)));
}

std::optional<Error> Stream::read_refusal(std::optional<std::uint32_t> p) const {
  if (!replicated_) return std::nullopt;
  if (auto r = replicator()) return r->read_refusal(p);
  return Error{Errc::unavailable, "replicated stream: replication is not running on this node (starting, stopping or not configured)"};
}

Result<std::vector<std::uint32_t>> Stream::prepare_replicated(std::vector<Message>& ms, std::optional<std::uint32_t> partition) const {
  for (std::size_t i = 0; i < ms.size(); ++i)
    if (auto v = validate(ms[i]); !v) return err(v.error().code, std::format("message {}: {}", i, v.error().message));
  std::shared_lock lk(mu_);
  if (!cfg_.mirror.empty()) return std::unexpected(read_only_copy(cfg_));
  if (cfg_.sealed) return err(Errc::rejected, "stream is sealed");
  if (partition && *partition >= parts_.size()) return err(Errc::invalid_argument, "partition out of range");
  auto now = now_ms();
  std::vector<std::uint32_t> out;
  out.reserve(ms.size());
  try {
    for (auto& m : ms) {
      if (cfg_.max_msg_size && m.payload.size() > cfg_.max_msg_size) return err(Errc::limit_exceeded, "message exceeds stream max_msg_size");
      // Checked here because an entry must not fail once it is committed.
      if (defaults_.max_record_bytes && m.approx_bytes() + 64 > defaults_.max_record_bytes)
        return err(Errc::limit_exceeded, "message exceeds max_record_bytes");
      if (auto c = check_sequence_locked(m, partition.has_value()); !c) return std::unexpected(c.error());
      if (!m.timestamp_ms) m.timestamp_ms = now;
      // With several leaders a repeated id must reach the leader that knows it.
      if (cfg_.leaders > 1 && !partition && m.key.empty() && !m.msg_id.empty()) out.push_back(crc32c(m.msg_id) % static_cast<std::uint32_t>(parts_.size()));
      else out.push_back(partition ? *partition : select_locked(m));
    }
  } catch (const std::exception& e) {
    return err(Errc::internal, std::string("partition selection failed: ") + e.what());
  }
  return out;
}

std::optional<DedupWindow::Hit> Stream::stored_duplicate(const Message& m, std::uint32_t p, std::int64_t now) {
  if (m.msg_id.empty()) return std::nullopt;
  std::shared_lock lk(mu_);
  if (sequenced(m)) {
    auto s = *parse_sequence(m.msg_id);
    std::lock_guard pl(*part_mu_.at(p));
    auto it = producers_[p]->map.find(std::string(s.first));
    if (it == producers_[p]->map.end() || s.second > it->second.seq) return std::nullopt;
    return DedupWindow::Hit{p, it->second.offset};
  }
  return dedup_.enabled() ? dedup_.check(m.msg_id, now) : std::nullopt;
}

storage::PartitionStore* Stream::store(std::uint32_t p) const {
  std::shared_lock lk(mu_);
  return p < parts_.size() ? parts_[p].get() : nullptr;
}

std::uint64_t Stream::apply_publish(std::uint32_t p, std::span<Message> ms, std::int64_t ts, std::span<const storage::PayloadAt> at) {
  std::uint64_t first;
  std::function<void(std::uint32_t, std::uint64_t)> hook;
  {
    std::shared_lock lk(mu_);
    {
      std::lock_guard pl(*part_mu_.at(p));
      first = at.empty() ? parts_[p]->append(ms) : parts_[p]->append_placed(ms, at);
      record_producers(p, ms, ts);
      trim_locked(p);
    }
    if (dedup_.enabled())
      for (auto& m : ms)
        if (!m.msg_id.empty() && !sequenced(m)) dedup_.record(m.msg_id, p, m.offset, ts);
    hook = hook_;
  }
  if (hook) hook(p, first + ms.size());
  return first;
}

void Stream::apply_truncate(std::uint32_t p, std::uint64_t upto) {
  std::shared_lock lk(mu_);
  if (p < parts_.size()) parts_[p]->truncate_prefix(upto);
}

void Stream::import_messages(std::uint32_t p, std::vector<Message> ms) {
  if (ms.empty()) return;
  std::shared_lock lk(mu_);
  std::lock_guard pl(*part_mu_.at(p));
  import_locked(p, ms);
}

void Stream::import_locked(std::uint32_t p, std::vector<Message>& ms) {
  if (ms.empty()) return;
  auto now = now_ms();
  parts_[p]->append_at(ms);
  record_producers(p, ms, ms.back().timestamp_ms);
  if (auto w = cfg_.dedup_window_ms; dedup_.enabled())
    for (auto& m : ms)
      if (!m.msg_id.empty() && !sequenced(m) && m.timestamp_ms > now - w) dedup_.record(m.msg_id, p, m.offset, m.timestamp_ms);
}

void Stream::advance_to(std::uint32_t p, std::uint64_t offset, bool drop_older) {
  std::shared_lock lk(mu_);
  std::lock_guard pl(*part_mu_.at(p));
  parts_[p]->advance_to(offset);
  if (drop_older) parts_[p]->truncate_prefix(offset);
}

void Stream::apply_mirror(std::uint32_t p, std::vector<Message> ms, std::uint64_t to) {
  std::function<void(std::uint32_t, std::uint64_t)> hook;
  {
    std::shared_lock lk(mu_);
    std::lock_guard pl(*part_mu_.at(p));
    import_locked(p, ms);
    parts_[p]->advance_to(to);  // what follows the last message was compacted away at the source
    trim_locked(p);
    hook = hook_;
  }
  if (hook) hook(p, to);
}

Result<void> Stream::mirror_append(const std::string& link, std::uint64_t epoch, std::uint32_t p, std::uint64_t from, std::uint64_t to,
                                   std::vector<Message> ms) {
  std::function<void(std::uint32_t, std::uint64_t)> hook;
  try {
    std::shared_lock lk(mu_);  // a promotion waits for this append, or comes first
    if (replicated_) return err(Errc::internal, "stream " + cfg_.name + " is replicated: its copy is written through its leader");
    if (cfg_.mirror != link || cfg_.epoch != epoch) return err(Errc::conflict, "stream " + cfg_.name + " is no longer a copy kept by the link " + link);
    if (p >= parts_.size()) return err(Errc::invalid_argument, "partition out of range");
    std::lock_guard pl(*part_mu_[p]);
    if (auto end = parts_[p]->end_offset(); end != from) return err(Errc::conflict, std::format("the copy ends at offset {}, not {}", end, from));
    import_locked(p, ms);
    parts_[p]->advance_to(to);
    trim_locked(p);
    hook = hook_;
  } catch (const std::exception& e) {
    return err(Errc::internal, std::string("append failed: ") + e.what());
  }
  if (hook) hook(p, to);
  return {};
}

void Stream::import_producers(const std::vector<ProducerState>& ps, std::uint64_t dups) {
  std::shared_lock lk(mu_);
  for (auto& s : ps) {
    if (s.partition >= parts_.size() || !cfg_.producer_sequences) continue;
    std::lock_guard pl(*part_mu_[s.partition]);
    producers_[s.partition]->record(s.producer, {s.sequence, s.offset, s.ts}, cfg_.max_producers);
  }
  raise_duplicates(dups);
  state_dirty_ = true;
}

void Stream::enforce_retention(std::int64_t now,
                               const std::function<std::optional<std::uint64_t>(std::uint32_t)>& interest_floor) {
  std::shared_lock lk(mu_);
  dedup_.expire(now);
  for (std::uint32_t p = 0; p < parts_.size(); ++p) {
    parts_[p]->enforce_retention(now);
    if (cfg_.retention == StreamRetention::interest && interest_floor)
      if (auto floor = interest_floor(p)) parts_[p]->truncate_prefix(*floor);
  }
}

storage::Codec Stream::compression(const std::string& node_default) const {
  std::shared_lock lk(mu_);
  if (cfg_.storage != "file") return storage::Codec::none;
  return storage::codec_of(cfg_.compression.empty() ? node_default : cfg_.compression).value_or(storage::Codec::none);
}

std::size_t Stream::move_segments(std::int64_t now, std::stop_token st, storage::Codec codec) {
  std::size_t n = 0;
  for (std::uint32_t p = 0;; ++p) {
    // The lock is given up between segments: copying one can take seconds.
    for (int k = 0; k < 16; ++k) {
      std::shared_lock lk(mu_);
      if (p >= parts_.size() || st.stop_requested()) return n;
      try {
        if (!parts_[p]->move_segment(now, codec)) break;
        ++n;
      } catch (const std::exception& e) {
        if (st.stop_requested()) return n;  // given up on purpose
        static auto& errors = metrics::Registry::global().counter("rstratix_tier_errors_total", "", "Failed moves to the second storage tier (the data stays where it was)");
        errors.inc();
        log::error("stream {}: moving a segment to the second storage tier failed, it stays where it is: {}", cfg_.name, e.what());
        break;
      }
    }
  }
}

std::size_t Stream::rewrite_segments(const storage::Rewrite& what, std::stop_token st) {
  struct GiveUp {};
  auto mine = what;
  mine.pace = [&](std::size_t bytes) {
    if (changing_) throw GiveUp{};
    if (what.pace) what.pace(bytes);
  };
  std::size_t n = 0;
  for (std::uint32_t p = 0;; ++p)
    for (;;) {
      std::shared_lock lk(mu_);  // given up between segments, and when somebody wants to change the stream
      if (p >= parts_.size() || st.stop_requested()) return n;
      try {
        if (!parts_[p]->rewrite_segment(mine)) break;
        ++n;
      } catch (const GiveUp&) {
        return n;  // later
      } catch (const std::exception& e) {
        if (st.stop_requested()) return n;
        static auto& errors = metrics::Registry::global().counter("rstratix_storage_rewrite_errors_total", "", "Segments that could not be written again (they stay as they are)");
        errors.inc();
        log::error("stream {}: writing a segment again failed, it stays as it is: {}", cfg_.name, e.what());
        break;
      }
    }
}

Result<void> Stream::purge(std::optional<std::uint64_t> up_to) {
  std::shared_lock lk(mu_);
  if (!cfg_.mirror.empty()) return std::unexpected(read_only_copy(cfg_));
  if (cfg_.deny_purge) return err(Errc::forbidden, "stream has deny_purge set");
  for (auto& p : parts_) p->truncate_prefix(up_to ? *up_to : p->end_offset());
  return {};
}

std::size_t Stream::compact() {
  std::shared_lock lk(mu_);
  std::size_t n = 0;
  if (!cfg_.compact) return 0;
  for (auto& p : parts_) n += p->compact();
  return n;
}

void Stream::capture(storage::Capture& c, std::uint32_t partitions, std::uint32_t index, std::uint32_t count) const {
  std::shared_lock lk(mu_);
  // The state first: it never knows of messages that the logs do not have.
  if (!parts_.empty() && parts_.front()->persistent()) c.file_if_exists(dir_ / "state");
  for (std::uint32_t p = index; p < std::min<std::size_t>(partitions, parts_.size()); p += count) parts_[p]->capture(c);
}

storage::VerifyReport Stream::verify() const {
  std::shared_lock lk(mu_);
  storage::VerifyReport total;
  for (auto& p : parts_) {
    auto r = p->verify();
    total.segments += r.segments;
    total.records += r.records;
    total.bytes += r.bytes;
    total.errors.insert(total.errors.end(), r.errors.begin(), r.errors.end());
  }
  return total;
}

json::object Stream::info() const {
  std::shared_lock lk(mu_);
  json::object o;
  o["config"] = cfg_.to_json();
  json::array parts;
  std::uint64_t msgs = 0, bytes = 0, published = 0, tiered = 0, unreachable = 0, compressed = 0, unpacked = 0;
  for (std::uint32_t p = 0; p < parts_.size(); ++p) {
    json::object po;
    auto s = parts_[p]->start_offset(), e = parts_[p]->end_offset(), b = parts_[p]->size_bytes();
    po["partition"] = p;
    po["start_offset"] = s;
    po["end_offset"] = e;
    po["bytes"] = b;
    if (auto t = parts_[p]->tier_info(); t.segments) {
      po["tiered_segments"] = t.segments;
      po["tiered_bytes"] = t.bytes;
      po["tiered_unreachable"] = t.unreachable;
      tiered += t.bytes;
      unreachable += t.unreachable;
    }
    if (auto c = parts_[p]->coding_info(); c.compressed) {
      po["compressed_segments"] = c.compressed;
      compressed += c.disk, unpacked += c.logical;
    }
    msgs += e - s;
    published += e;  // every message ever stored has an offset below the end
    bytes += b;
    parts.push_back(std::move(po));
  }
  o["partitions"] = std::move(parts);
  o["messages"] = msgs;
  o["bytes"] = bytes;
  if (tiered) o["tiered_bytes"] = tiered, o["tiered_unreachable"] = unreachable;
  if (compressed) o["compressed_bytes"] = compressed, o["compressed_from_bytes"] = unpacked;  // in data_dir
  o["published"] = published;
  o["duplicates"] = duplicates_.load();
  o["persistent"] = parts_.empty() ? false : parts_[0]->persistent();
  // It asks the replication, which looks at streams with its own lock held.
  auto rep = replicator_;
  lk.unlock();
  if (rep) o["replication"] = rep->describe();
  return o;
}

void Stream::destroy() {
  Changing c(changing_);
  std::unique_lock lk(mu_);
  for (auto& p : parts_) p->destroy();
  parts_.clear();
  std::error_code ec;
  std::filesystem::remove_all(dir_, ec);
}

void Stream::set_append_hook(std::function<void(std::uint32_t, std::uint64_t)> h) {
  std::unique_lock lk(mu_);
  hook_ = std::move(h);
}

std::uint32_t Stream::select_partition(const Message& m) const {
  std::shared_lock lk(mu_);
  return select_locked(m);
}

}  // namespace rstratix
