#include "rstratix/broker/stream.hpp"

#include <format>
#include <map>
#include <string_view>
#include <unordered_map>

#include "rstratix/broker/subject.hpp"
#include "rstratix/common/clock.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/common/log.hpp"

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
  o["partitioner"] = partitioner;
  o["partitioner_params"] = partitioner_params;
  o["segment_bytes"] = segment_bytes;
  o["fsync"] = fsync;
  o["deny_purge"] = deny_purge;
  o["sealed"] = sealed;
  o["schema_subject"] = schema_subject;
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
  c.partitioner = jsonu::str(o, "partitioner", "hash");
  c.partitioner_params = jsonu::obj(o, "partitioner_params");
  c.segment_bytes = jsonu::num<std::size_t>(o, "segment_bytes", 0);
  c.fsync = jsonu::str(o, "fsync");
  if (!c.fsync.empty() && c.fsync != "always" && c.fsync != "interval" && c.fsync != "never")
    return err(Errc::invalid_argument, "fsync must be always|interval|never");
  c.deny_purge = jsonu::boolean(o, "deny_purge", false);
  c.sealed = jsonu::boolean(o, "sealed", false);
  c.schema_subject = jsonu::str(o, "schema_subject");
  return c;
}

storage::LogConfig Stream::log_config(const StreamConfig& c) const {
  auto lc = defaults_;
  if (c.segment_bytes) lc.segment_bytes = c.segment_bytes;
  if (c.fsync == "always") lc.fsync = FsyncPolicy::always;
  else if (c.fsync == "interval") lc.fsync = FsyncPolicy::interval;
  else if (c.fsync == "never") lc.fsync = FsyncPolicy::never;
  lc.retention_bytes = c.retention_bytes;
  lc.retention_ms = c.retention_ms;
  return lc;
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
  auto lc = s->log_config(cfg);
  try {
    for (std::uint32_t p = 0; p < cfg.partitions; ++p)
      s->parts_.push_back(storage::StorageBackends::instance().create(cfg.storage, dir / std::to_string(p), lc));
  } catch (const std::exception& e) {
    return err(Errc::internal, std::format("opening stream {}: {}", cfg.name, e.what()));
  }
  for (std::size_t p = 0; p < s->parts_.size(); ++p) s->part_mu_.push_back(std::make_unique<std::mutex>());
  s->dedup_.configure(cfg.dedup_window_ms, cfg.dedup_max_entries);
  s->cfg_ = std::move(cfg);
  s->rebuild_dedup();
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
        if (!m.msg_id.empty()) dedup_.record(m.msg_id, p, m.offset, m.timestamp_ms);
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
  if (cfg_.max_msgs && parts_[p]->end_offset() - parts_[p]->start_offset() > cfg_.max_msgs)
    parts_[p]->truncate_prefix(parts_[p]->end_offset() - cfg_.max_msgs);
  return first;
}

// Called with mu_ shared.
Result<PublishAck> Stream::publish_locked(Message& m, std::optional<std::uint32_t> partition) {
  if (cfg_.sealed) return err(Errc::rejected, "stream is sealed");
  if (cfg_.max_msg_size && m.payload.size() > cfg_.max_msg_size)
    return err(Errc::limit_exceeded, "message exceeds stream max_msg_size");
  if (partition && *partition >= parts_.size()) return err(Errc::invalid_argument, "partition out of range");
  auto now = now_ms();
  bool dedup = !m.msg_id.empty() && dedup_.enabled();
  const std::string id = dedup ? m.msg_id : std::string();
  const std::string* ids[1] = {&id};
  ClaimGuard claim(dedup_);
  if (dedup) {
    std::vector<std::optional<DedupWindow::Hit>> hits;
    dedup_.acquire(ids, now, hits);
    if (hits[0]) {
      duplicates_.fetch_add(1, std::memory_order_relaxed);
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
  published_.fetch_add(1, std::memory_order_relaxed);
  return PublishAck{cfg_.name, p, off, false};
}

Result<PublishAck> Stream::publish(Message m, std::optional<std::uint32_t> partition) {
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

Result<std::vector<PublishAck>> Stream::publish_batch(std::vector<Message> msgs) {
  std::vector<PublishAck> acks(msgs.size());
  for (std::size_t i = 0; i < msgs.size(); ++i)  // outside the publish lock; all or nothing
    if (auto v = validate(msgs[i]); !v) return err(v.error().code, std::format("message {}: {}", i, v.error().message));
  std::map<std::uint32_t, std::uint64_t> touched;
  std::function<void(std::uint32_t, std::uint64_t)> hook;
  {
    std::shared_lock lk(mu_);
    if (cfg_.sealed) return err(Errc::rejected, "stream is sealed");
    auto now = now_ms();
    bool dedup = false;
    for (auto& m : msgs) {
      if (cfg_.max_msg_size && m.payload.size() > cfg_.max_msg_size)
        return err(Errc::limit_exceeded, "message exceeds stream max_msg_size");
      dedup |= !m.msg_id.empty();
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
        if (msgs[i].msg_id.empty()) continue;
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
            duplicates_.fetch_add(1, std::memory_order_relaxed);
            continue;
          }
        groups[select_locked(msgs[i])].push_back(i);
      }
    } catch (const std::exception& e) {
      return err(Errc::internal, std::string("partition selection failed: ") + e.what());
    }
    for (auto& [p, idx] : groups) {
      std::vector<Message> batch;
      batch.reserve(idx.size());
      for (auto i : idx) batch.push_back(std::move(msgs[i]));
      std::uint64_t first;
      try {
        first = append_partition(p, batch);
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
      published_.fetch_add(idx.size(), std::memory_order_relaxed);
    }
    for (std::size_t i = 0; i < msgs.size(); ++i)
      if (dup_of[i] >= 0) {
        auto& o = acks[static_cast<std::size_t>(dup_of[i])];
        acks[i] = {cfg_.name, o.partition, o.offset, true};
        duplicates_.fetch_add(1, std::memory_order_relaxed);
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

Result<std::uint64_t> Stream::offset_for_timestamp(std::uint32_t p, std::int64_t ts) const {
  std::shared_lock lk(mu_);
  if (p >= parts_.size()) return err(Errc::invalid_argument, "partition out of range");
  auto o = parts_[p]->offset_for_timestamp(ts);
  return o ? *o : parts_[p]->end_offset();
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
  std::unique_lock lk(mu_);
  if (next.name != cfg_.name) return err(Errc::invalid_argument, "stream name cannot change");
  if (next.storage != cfg_.storage) return err(Errc::invalid_argument, "storage backend cannot change");
  if (next.partitions < cfg_.partitions)
    return err(Errc::invalid_argument, "partition count can only increase (key ordering would break)");
  if (next.partitioner != cfg_.partitioner || next.partitioner_params != cfg_.partitioner_params) {
    auto p = Partitioners::instance().create(next.partitioner, next.partitioner_params);
    if (!p) return err(Errc::invalid_argument, "unknown partitioner: " + next.partitioner);
    partitioner_ = std::move(p);
  }
  auto lc = log_config(next);
  try {
    for (auto p = cfg_.partitions; p < next.partitions; ++p)
      parts_.push_back(storage::StorageBackends::instance().create(next.storage, dir_ / std::to_string(p), lc));
  } catch (const std::exception& e) {
    return err(Errc::internal, e.what());
  }
  while (part_mu_.size() < parts_.size()) part_mu_.push_back(std::make_unique<std::mutex>());
  for (auto& part : parts_) part->set_retention(next.retention_bytes, next.retention_ms);
  dedup_.configure(next.dedup_window_ms, next.dedup_max_entries);
  auto subjects = next.subjects.empty() ? std::vector<std::string>{next.name} : next.subjects;
  cfg_ = next;
  cfg_.subjects = std::move(subjects);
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

Result<void> Stream::purge(std::optional<std::uint64_t> up_to) {
  std::shared_lock lk(mu_);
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
  std::uint64_t msgs = 0, bytes = 0;
  for (std::uint32_t p = 0; p < parts_.size(); ++p) {
    json::object po;
    auto s = parts_[p]->start_offset(), e = parts_[p]->end_offset(), b = parts_[p]->size_bytes();
    po["partition"] = p;
    po["start_offset"] = s;
    po["end_offset"] = e;
    po["bytes"] = b;
    msgs += e - s;
    bytes += b;
    parts.push_back(std::move(po));
  }
  o["partitions"] = std::move(parts);
  o["messages"] = msgs;
  o["bytes"] = bytes;
  o["published"] = published_.load();
  o["duplicates"] = duplicates_.load();
  o["persistent"] = parts_.empty() ? false : parts_[0]->persistent();
  return o;
}

void Stream::destroy() {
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
