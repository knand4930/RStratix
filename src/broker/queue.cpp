#include "rstratix/broker/queue.hpp"

#include "rstratix/storage/capture.hpp"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cstring>
#include <format>
#include <unordered_set>

#include "rstratix/broker/subject.hpp"
#include "rstratix/common/bytes.hpp"
#include "rstratix/common/clock.hpp"
#include "rstratix/common/crc32c.hpp"
#include "rstratix/common/durable_file.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/common/metrics.hpp"

namespace rstratix {

namespace json = boost::json;

namespace {
auto& m_consumed = metrics::Registry::global().counter("rstratix_messages_consumed_total", "", "Messages delivered to consumers (queues, subscriptions, fetches)");
auto& m_acked = metrics::Registry::global().counter("rstratix_messages_acked_total", "", "Queue messages acknowledged");
auto& m_nacked = metrics::Registry::global().counter("rstratix_messages_nacked_total", "", "Queue messages negatively acknowledged");
auto& m_timeouts = metrics::Registry::global().counter("rstratix_ack_timeouts_total", "", "Deliveries not acknowledged within ack_wait");
auto& m_expired = metrics::Registry::global().counter("rstratix_messages_expired_total", "", "Messages expired by TTL");
auto& m_delivery_latency = metrics::Registry::global().histogram("rstratix_delivery_latency_seconds", "", "Publish-to-delivery latency for queue messages");
auto& m_processing = metrics::Registry::global().histogram("rstratix_processing_time_seconds", "", "Delivery-to-ack time (consumer processing)");
}  // namespace

// ------------------------------------------------------------------ config
json::object QueueConfig::to_json() const {
  json::object o;
  o["name"] = name;
  o["description"] = description;
  o["durable"] = durable;
  o["lazy"] = lazy;
  o["auto_delete"] = auto_delete;
  o["subjects"] = jsonu::to_array(subjects);
  o["message_ttl_ms"] = message_ttl_ms;
  o["expires_ms"] = expires_ms;
  o["max_length"] = max_length;
  o["max_length_bytes"] = max_length_bytes;
  o["overflow"] = overflow == Overflow::drop_head        ? "drop_head"
                  : overflow == Overflow::reject_publish ? "reject_publish"
                                                         : "reject_publish_dlx";
  o["dead_letter_queue"] = dead_letter_queue;
  o["dead_letter_exchange"] = dead_letter_exchange;
  o["dead_letter_routing_key"] = dead_letter_routing_key;
  o["max_deliveries"] = max_deliveries;
  o["ack_wait_ms"] = ack_wait_ms;
  o["backoff"] = backoff;
  o["backoff_params"] = backoff_params;
  o["max_priority"] = max_priority;
  o["dispatch"] = dispatch;
  o["dispatch_params"] = dispatch_params;
  o["dedup_window_ms"] = dedup_window_ms;
  o["memory_window"] = memory_window;
  o["replicas"] = replicas;
  o["max_lease_ms"] = max_lease_ms;
  o["consumer_timeout_ms"] = consumer_timeout_ms;
  o["prefetch_bytes"] = prefetch_bytes;
  if (prefetch_target_ms) o["prefetch_target_ms"] = prefetch_target_ms;
  o["schema_subject"] = schema_subject;
  o["shards"] = shards;
  if (!shard_of.empty()) o["shard_of"] = shard_of;
  o["dispatch_scan_limit"] = dispatch_scan_limit;
  o["segment_bytes"] = segment_bytes;
  o["fsync"] = fsync;
  return o;
}

Result<QueueConfig> QueueConfig::from_json(const json::object& o) {
  QueueConfig c;
  c.name = jsonu::str(o, "name");
  if (c.name.empty()) return err(Errc::invalid_argument, "queue name is required");
  for (char ch : c.name)
    if (ch == ' ' || ch == '\0' || ch == '\\') return err(Errc::invalid_argument, "invalid character in queue name");
  if (c.name.find("..") != std::string::npos || c.name.front() == '/')
    return err(Errc::invalid_argument, "invalid queue name");
  c.description = jsonu::str(o, "description");
  c.durable = jsonu::boolean(o, "durable", true);
  c.lazy = jsonu::boolean(o, "lazy", false);
  c.auto_delete = jsonu::boolean(o, "auto_delete", false);
  c.subjects = jsonu::strs(o, "subjects");
  for (auto& s : c.subjects)
    if (!valid_filter(s)) return err(Errc::invalid_argument, "invalid subject filter: " + s);
  c.message_ttl_ms = jsonu::num<std::int64_t>(o, "message_ttl_ms", 0);
  c.expires_ms = jsonu::num<std::int64_t>(o, "expires_ms", 0);
  c.max_length = jsonu::num<std::uint64_t>(o, "max_length", 0);
  c.max_length_bytes = jsonu::num<std::uint64_t>(o, "max_length_bytes", 0);
  auto of = jsonu::str(o, "overflow", "drop_head");
  if (of == "drop_head") c.overflow = Overflow::drop_head;
  else if (of == "reject_publish") c.overflow = Overflow::reject_publish;
  else if (of == "reject_publish_dlx") c.overflow = Overflow::reject_publish_dlx;
  else return err(Errc::invalid_argument, "overflow must be drop_head|reject_publish|reject_publish_dlx");
  c.dead_letter_queue = jsonu::str(o, "dead_letter_queue");
  c.dead_letter_exchange = jsonu::str(o, "dead_letter_exchange");
  c.dead_letter_routing_key = jsonu::str(o, "dead_letter_routing_key");
  c.max_deliveries = jsonu::num<std::uint32_t>(o, "max_deliveries", 0);
  c.ack_wait_ms = jsonu::num<std::int64_t>(o, "ack_wait_ms", 30'000);
  c.backoff = jsonu::str(o, "backoff", "fixed");
  c.backoff_params = jsonu::obj(o, "backoff_params");
  auto mp = jsonu::num<std::int64_t>(o, "max_priority", 0);
  if (mp < 0 || mp > 255) return err(Errc::invalid_argument, "max_priority must be 0..255");
  c.max_priority = static_cast<std::uint8_t>(mp);
  c.dispatch = jsonu::str(o, "dispatch", "round_robin");
  c.dispatch_params = jsonu::obj(o, "dispatch_params");
  c.dedup_window_ms = jsonu::num<std::int64_t>(o, "dedup_window_ms", 0);
  c.memory_window = jsonu::num<std::uint64_t>(o, "memory_window", 100'000);
  c.replicas = jsonu::num<std::uint32_t>(o, "replicas", 1);
  c.max_lease_ms = jsonu::num<std::int64_t>(o, "max_lease_ms", 0);
  c.consumer_timeout_ms = jsonu::num<std::int64_t>(o, "consumer_timeout_ms", 0);
  c.prefetch_bytes = jsonu::num<std::uint64_t>(o, "prefetch_bytes", c.prefetch_bytes);
  c.prefetch_target_ms = jsonu::num<std::uint32_t>(o, "prefetch_target_ms", 0);
  c.schema_subject = jsonu::str(o, "schema_subject");
  c.shards = std::max<std::uint32_t>(1, jsonu::num<std::uint32_t>(o, "shards", 1));
  c.shard_of = jsonu::str(o, "shard_of");
  if (c.shards > (1u << kShardBits)) return err(Errc::invalid_argument, "shards must be 1..64");
  if (c.shards > 1 && c.replicas > 1) return err(Errc::invalid_argument, "a queue is either sharded or replicated (not both yet)");
  if (c.name.find('#') != std::string::npos && c.shard_of.empty()) return err(Errc::invalid_argument, "'#' is reserved in queue names");
  if (c.replicas == 0) c.replicas = 1;
  if (c.replicas > 1 && !c.durable) return err(Errc::invalid_argument, "replicated queues must be durable");
  if (c.replicas > 1 && !c.subjects.empty())
    return err(Errc::invalid_argument, "replicated queues take direct publishes only (no subject capture)");
  c.dispatch_scan_limit = jsonu::num<std::size_t>(o, "dispatch_scan_limit", 1024);
  c.segment_bytes = jsonu::num<std::size_t>(o, "segment_bytes", 0);
  c.fsync = jsonu::str(o, "fsync");
  if (c.lazy && !c.durable) return err(Errc::invalid_argument, "lazy requires durable");
  return c;
}

// ------------------------------------------------------------------ lifecycle
std::int64_t Queue::now_ms_cached() { return now_ms(); }

Result<std::unique_ptr<Queue>> Queue::open(QueueConfig cfg, const std::filesystem::path& dir,
                                           const storage::LogConfig& defaults) {
  register_builtin_strategies();
  std::unique_ptr<Queue> q(new Queue());
  q->backoff_ = Backoffs::instance().create(cfg.backoff, cfg.backoff_params);
  if (!q->backoff_) return err(Errc::invalid_argument, "unknown backoff policy: " + cfg.backoff);
  q->dispatcher_ = Dispatchers::instance().create(cfg.dispatch, cfg.dispatch_params);
  if (!q->dispatcher_) return err(Errc::invalid_argument, "unknown dispatch policy: " + cfg.dispatch);
  q->dir_ = dir;
  q->defaults_ = defaults;
  q->dedup_.configure(cfg.dedup_window_ms, 0);
  q->cfg_ = std::move(cfg);
  q->name_ = q->cfg_.name;
  q->shards_ = std::max<std::uint32_t>(1, q->cfg_.shards);
  q->last_activity_ = now_ms();
  if (q->cfg_.durable) {
    auto lc = defaults;
    if (q->cfg_.segment_bytes) lc.segment_bytes = q->cfg_.segment_bytes;
    if (q->cfg_.fsync == "always") lc.fsync = FsyncPolicy::always;
    else if (q->cfg_.fsync == "never") lc.fsync = FsyncPolicy::never;
    else if (q->cfg_.fsync == "interval") lc.fsync = FsyncPolicy::interval;
    q->defaults_ = lc;
    lc.retention_bytes = 0;
    lc.retention_ms = 0;
    lc.start_ahead = false;
    try {
      std::filesystem::create_directories(dir);
      q->store_ = storage::StorageBackends::instance().create("file", dir / "messages", lc);
      q->recover();
    } catch (const std::exception& e) {
      return err(Errc::internal, std::format("opening queue {}: {}", q->cfg_.name, e.what()));
    }
  }
  return q;
}

void Queue::set_admission(std::shared_ptr<Admission> a) {
  std::lock_guard lk(mu_);
  if (adm_) return;
  adm_ = std::move(a);
  if (!adm_) return;
  adm_->tasks.fetch_add(entries_.size() + backlog_n_, std::memory_order_relaxed);  // recovered messages
  adm_->workers.fetch_add(consumers_.size(), std::memory_order_relaxed);
}

Queue::~Queue() {
  set_meter(nullptr);
  if (adm_) {
    Admission::release(adm_->tasks, entries_.size() + backlog_n_);
    Admission::release(adm_->workers, consumers_.size());
  }
  if (ack_fd_ >= 0) {
    trim_journal();
    ::fdatasync(ack_fd_);
    if (ack_sync_) ack_sync_->set_fd(-1);
    ::close(ack_fd_);
  }
}

void Queue::open_ack_journal() {
  if (ack_fd_ >= 0) ::close(ack_fd_);
  auto p = dir_ / "acks.wal";
  ack_fd_ = ::open(p.c_str(), O_WRONLY | O_CREAT | O_CLOEXEC, 0644);
  struct stat st {};
  if (ack_fd_ < 0 || ::fstat(ack_fd_, &st) != 0) throw std::system_error(errno, std::generic_category(), "open " + p.string());
  ack_pos_ = static_cast<std::uint64_t>(st.st_size);  // recovery has removed whatever followed the last record
  ack_zeroed_ = 0;
  if (!ack_sync_) ack_sync_ = std::make_shared<storage::SyncHandle>(p.string());
  ack_sync_->set_fd(ack_fd_);
}

// Removes the space written ahead, so that the file ends with its last record.
void Queue::trim_journal() {
  if (ack_zeroed_ > ack_pos_ && ::ftruncate(ack_fd_, static_cast<off_t>(ack_pos_)) != 0)
    log::warn("queue {}: ack journal not trimmed: {}", cfg_.name, std::strerror(errno));
  ack_zeroed_ = 0;
}

// Writes at the end of the journal. With fsync=always zeros are kept written ahead, so that
// a flush does not have to commit a new file size as well (recovery stops at the zeros).
void Queue::journal_write_locked(std::string_view rec) {
  auto put = [&](std::string_view data, std::uint64_t pos) {
    while (!data.empty()) {
      auto n = ::pwrite(ack_fd_, data.data(), data.size(), static_cast<off_t>(pos));
      if (n < 0 && errno == EINTR) continue;
      if (n <= 0) return false;
      data.remove_prefix(static_cast<std::size_t>(n));
      pos += static_cast<std::uint64_t>(n);
    }
    return true;
  };
  if (defaults_.fsync == FsyncPolicy::always && defaults_.write_ahead_bytes && ack_pos_ + rec.size() > ack_zeroed_) {
    static const std::string zeros(256 << 10, '\0');
    auto from = std::max(ack_pos_, ack_zeroed_);
    if (put(zeros, from)) ack_zeroed_ = from + zeros.size();  // otherwise: slower, not wrong
  }
  if (put(rec, ack_pos_)) ack_pos_ += rec.size();
  else log::error("queue {}: ack journal write failed: {}", cfg_.name, std::strerror(errno));
  ack_dirty_ = true;
  auto wseq = ack_sync_->note_write();
  if (defaults_.fsync == FsyncPolicy::always) {
    // Never fsync under the queue lock. A network caller (DeferScope) replies once the
    // ack is durable; internal removals (expiry, TTL) are flushed by the sync threads
    // without waiting — losing one in a power failure only means a redelivery.
    if (auto* d = storage::DeferScope::current()) d->add({ack_sync_, wseq});
    else storage::SyncService::instance().request({{ack_sync_, wseq}}, [](int) {});
    ack_dirty_ = false;
  }
}

// Ack journal record: [u64 seq][u32 crc32c(seq)]
void Queue::recover() {
  std::unordered_set<std::uint64_t> removed;
  std::map<std::uint64_t, std::uint64_t> ranges;  // settled [from, to)
  auto p = dir_ / "acks.wal";
  std::string data;
  if (int fd = ::open(p.c_str(), O_RDONLY | O_CLOEXEC); fd >= 0) {
    char buf[1 << 16];
    for (ssize_t r; (r = ::read(fd, buf, sizeof buf)) > 0;) data.append(buf, static_cast<std::size_t>(r));
    ::close(fd);
  }
  // Records (top two bits of the first word):
  //   00 removal [u64 seq][u32 crc]
  //   11 floor   [u64 floor|bits][u32 crc]            everything below was settled
  //   01 range   [u64 from|bits][u64 to][u32 crc]     [from, to) settled
  //   10 retry   [u64 seq|bits][u32 deliveries][i64 deliver_at_ms][u32 crc]
  // A retry record carries the delivery count across restarts, so max_deliveries and
  // backoff still apply to a message that keeps failing.
  std::uint64_t floor = 0;
  std::size_t pos = 0;
  while (pos + 12 <= data.size()) {
    Reader r(std::string_view(data).substr(pos));
    auto word = r.fixed<std::uint64_t>();
    auto kind = word & kFloorBits;
    if (kind == kFloorBits) {
      if (crc32c(0, data.data() + pos, 8) != r.fixed<std::uint32_t>()) break;
      floor = std::max(floor, word & ~kFloorBits);
      pos += 12;
    } else if (kind == kRangeBit) {
      if (pos + kRangeRecord > data.size()) break;
      auto to = r.fixed<std::uint64_t>();
      if (crc32c(0, data.data() + pos, kRangeRecord - 4) != r.fixed<std::uint32_t>()) break;
      auto from = word & ~kFloorBits;
      if (to > from) ranges[from] = std::max(ranges[from], to);
      pos += kRangeRecord;
    } else if (kind == kRetryBit) {
      if (pos + kRetryRecord > data.size()) break;
      auto deliveries = r.fixed<std::uint32_t>();
      auto at = r.fixed<std::int64_t>();
      if (crc32c(0, data.data() + pos, kRetryRecord - 4) != r.fixed<std::uint32_t>()) break;
      pending_retry_[word & ~kFloorBits] = {deliveries, at};
      pos += kRetryRecord;
    } else {
      if (crc32c(0, data.data() + pos, 8) != r.fixed<std::uint32_t>()) break;
      removed.insert(word);
      pos += 12;
    }
  }
  if (pos != data.size()) {
    bool ahead = data.find_first_not_of('\0', pos) == std::string::npos;  // space written ahead: nothing lost
    log::emit(ahead ? log::Level::info : log::Level::warn, "storage",
              ahead ? "queue ack journal recovery: removing space written ahead" : "queue ack journal recovery: truncating corrupt tail",
              {{"queue", cfg_.name}, {"bytes", std::to_string(data.size() - pos)}});
    if (::truncate(p.c_str(), static_cast<off_t>(pos)) != 0)
      throw std::system_error(errno, std::generic_category(), "truncate ack journal");
  }
  open_ack_journal();
  // Ranges may overlap (a purge covers earlier acknowledgements): join them.
  for (auto it = ranges.begin(); it != ranges.end();) {
    auto next = std::next(it);
    if (next == ranges.end() || next->first > it->second) {
      it = next;
      continue;
    }
    it->second = std::max(it->second, next->second);
    ranges.erase(next);
  }

  // compact() moves the store's start only logically (whole segments are deleted later);
  // the journal's floor record restores it, so settled messages below it stay settled.
  if (floor > store_->start_offset()) store_->truncate_prefix(std::min(floor, store_->end_offset()));
  // End of the settled range containing `off`, or `off` when it is in none.
  auto range_end = [&](std::uint64_t off) {
    auto it = ranges.upper_bound(off);
    if (it == ranges.begin()) return off;
    --it;
    return off < it->second ? it->second : off;
  };
  auto now = now_ms();
  auto end = store_->end_offset();
  auto limit = window_limit();
  std::uint64_t off = store_->start_offset();
  std::size_t restored = 0;
  bool full = false;
  while (off < end && !full) {
    if (auto j = range_end(off); j != off) {
      off = j;
      continue;
    }
    auto batch = store_->read(off, 4096, 16 << 20);
    if (batch.empty()) break;
    std::uint64_t settled_to = 0;
    for (auto& m : batch) {
      if (m.offset < settled_to) continue;
      if (entries_.size() >= limit) {
        off = m.offset;
        full = true;
        break;
      }
      if (auto j = range_end(m.offset); j != m.offset) {  // settled, up to there
        off = settled_to = j;
        continue;
      }
      off = m.offset + 1;
      if (removed.contains(m.offset)) continue;
      if (!m.msg_id.empty()) dedup_.record(m.msg_id, 0, m.offset, m.timestamp_ms);
      auto bytes = m.approx_bytes();
      index_locked(m, bytes, m.timestamp_ms, now);
      ++restored;
    }
  }
  next_seq_ = end;
  read_pos_ = std::min(off, end);
  if (!full) read_pos_ = end;
  // Whatever lies beyond the window stays on disk: count it and keep its journal state.
  if (read_pos_ < end) {
    std::uint64_t unsettled = end - read_pos_;
    for (auto& [from, to] : ranges) {
      auto a = std::max(from, read_pos_), b = std::min(to, end);
      if (a >= b) continue;
      skip_ranges_[a] = b;
      unsettled -= std::min(unsettled, b - a);
    }
    for (auto seq : removed)
      if (seq >= read_pos_ && seq < end && range_end(seq) == seq) {
        skip_.insert(seq);
        if (unsettled) --unsettled;
      }
    backlog_n_ = unsettled;
    auto total = std::max<std::uint64_t>(1, end - store_->start_offset());
    backlog_bytes_ = static_cast<std::uint64_t>(static_cast<double>(store_->size_bytes()) * static_cast<double>(end - read_pos_) / static_cast<double>(total));
    // Deduplication must still see recent ids on disk: rescan the dedup window only.
    if (dedup_.enabled()) {
      auto from = std::max(read_pos_, store_->offset_for_timestamp(now - cfg_.dedup_window_ms).value_or(end));
      for (auto o = from; o < end;) {
        auto batch = store_->read(o, 4096, 16 << 20);
        if (batch.empty()) break;
        for (auto& m : batch) {
          o = m.offset + 1;
          if (!m.msg_id.empty()) dedup_.record(m.msg_id, 0, m.offset, m.timestamp_ms);
        }
      }
    }
  }
  std::erase_if(pending_retry_, [&](auto& kv) { return kv.first < read_pos_; });
  if (restored || backlog_n_)
    log::emit(log::Level::info, "recovery", "queue recovered unacknowledged messages",
              {{"queue", cfg_.name}, {"messages", std::to_string(restored + backlog_n_)}, {"in_memory", std::to_string(restored)},
               {"on_disk", std::to_string(backlog_n_)}});
}

// Indexes a stored message in memory (ready or delayed); takes its payload unless lazy.
Queue::Entry& Queue::index_locked(Message& m, std::shared_ptr<Message> made, std::size_t bytes, std::int64_t enqueued_at, std::int64_t now) {
  Entry e;
  e.seq = m.offset;
  e.prio = std::min(m.priority, cfg_.max_priority);
  e.expires_at = m.expires_at_ms;
  e.bytes = bytes;
  e.timer = timers_.end();
  e.enqueued_at = enqueued_at;
  auto deliver_at = m.deliver_at_ms;
  if (!pending_retry_.empty())
    if (auto rt = pending_retry_.find(m.offset); rt != pending_retry_.end()) {
      e.deliveries = rt->second.first;
      deliver_at = std::max(deliver_at, rt->second.second);
      pending_retry_.erase(rt);
    }
  e.memory = sizeof(Entry) + 128 + (cfg_.lazy ? 0 : bytes);  // the entry, its index nodes, the message
  if (!cfg_.lazy) e.msg = made ? std::move(made) : std::make_shared<Message>(std::move(m));
  auto [it, _] = entries_.emplace(e.seq, std::move(e));
  bytes_ += it->second.bytes;
  memory_ += it->second.memory;
  if (meter_) meter_->queued.fetch_add(static_cast<std::int64_t>(it->second.memory), std::memory_order_relaxed);
  if (deliver_at > now) make_delayed_locked(it->second, deliver_at);
  else make_ready_locked(it->second);
  return it->second;
}

// Reads the disk backlog into the memory window. Runs once the window has drained to
// three quarters, then fills it, so a store read serves many messages.
void Queue::refill_locked(std::int64_t now) {
  if (!backlog_n_ || !store_) return;
  auto limit = window_limit();
  if (limit != ~0ull && entries_.size() > limit - limit / 4) return;
  auto end = store_->end_offset();
  while (backlog_n_ && entries_.size() < limit && read_pos_ < end) {
    auto want = static_cast<std::size_t>(std::min<std::uint64_t>(limit - entries_.size(), 4096));
    auto batch = store_->read(read_pos_, want, 16 << 20);
    if (batch.empty()) break;
    for (auto& m : batch) {
      if (m.offset < read_pos_) continue;  // in a settled range
      while (!skip_ranges_.empty() && skip_ranges_.begin()->second <= m.offset) skip_ranges_.erase(skip_ranges_.begin());
      if (!skip_ranges_.empty() && skip_ranges_.begin()->first <= m.offset) {
        read_pos_ = skip_ranges_.begin()->second;
        skip_ranges_.erase(skip_ranges_.begin());
        continue;
      }
      if (entries_.size() >= limit) break;
      read_pos_ = m.offset + 1;
      if (skip_.erase(m.offset)) continue;
      auto bytes = m.approx_bytes();
      backlog_bytes_ -= std::min(backlog_bytes_, static_cast<std::uint64_t>(bytes));
      --backlog_n_;
      index_locked(m, bytes, m.timestamp_ms, now);
    }
  }
  if (backlog_n_ && read_pos_ >= end) {
    log::emit(log::Level::warn, "storage", "queue backlog count corrected", {{"queue", cfg_.name}, {"count", std::to_string(backlog_n_)}});
    backlog_n_ = 0;
  }
  if (!backlog_n_) backlog_bytes_ = 0;
}

void Queue::set_dead_letter(DeadLetterFn fn) {
  std::lock_guard lk(mu_);
  dead_letter_ = std::move(fn);
}

// ------------------------------------------------------------------ state helpers
void Queue::arm_lease_locked(Entry& e, std::int64_t deadline) {
  e.lease_deadline = deadline;
  if (!leases_.empty() && deadline < leases_.back().first) {  // out of order (capped lease): use the tree
    e.timer = timers_.emplace(deadline, e.seq);
    return;
  }
  leases_.emplace_back(deadline, e.seq);
  if (leases_.size() > 2 * inflight_n_ + 4096) {  // mostly settled leases: compact (amortised O(1))
    std::erase_if(leases_, [&](const auto& l) {
      auto it = entries_.find(l.second);
      return it == entries_.end() || it->second.state != State::inflight || it->second.lease_deadline != l.first;
    });
  }
}

void Queue::make_ready_locked(Entry& e) {
  e.state = State::ready;
  e.timer = timers_.end();
  auto& set = ready_[e.prio];
  set.insert(set.end(), e.seq);  // mostly the newest: placed without a search
  ++ready_n_;
}

void Queue::make_delayed_locked(Entry& e, std::int64_t at) {
  e.state = State::delayed;
  e.timer = timers_.emplace(at, e.seq);
  ++delayed_n_;
}

void Queue::release_consumer_slot_locked(Entry& e) {
  if (!e.consumer) return;
  for (auto& c : consumers_)
    if (c.id == e.consumer && c.in_flight) {
      --c.in_flight;
      if (cfg_.prefetch_target_ms && !c.in_flight) c.window.idle(mono_us());
      c.in_flight_bytes -= std::min<std::uint64_t>(c.in_flight_bytes, e.bytes);
      break;
    }
  e.consumer = 0;
}

void Queue::clear_state_locked(Entry& e) {
  switch (e.state) {
    case State::ready:
      if (auto it = ready_.find(e.prio); it != ready_.end()) it->second.erase(e.seq);
      --ready_n_;
      break;
    case State::delayed:
      if (e.timer != timers_.end()) timers_.erase(e.timer);
      --delayed_n_;
      break;
    case State::inflight:
      if (e.timer != timers_.end()) timers_.erase(e.timer);
      --inflight_n_;
      release_consumer_slot_locked(e);
      break;
    case State::dead:
      if (e.timer != timers_.end()) timers_.erase(e.timer);
      if (auto it = dead_.find(e.seq); it != dead_.end()) {
        if (it->second.sent) --dead_sent_;
        dead_.erase(it);
      }
      break;
    case State::none: break;
  }
  e.timer = timers_.end();
  e.lease_deadline = 0;  // any queued lease entry for it is now stale
  e.state = State::none;
}

std::shared_ptr<const Message> Queue::load_shared_locked(const Entry& e) const {
  if (e.msg) return e.msg;  // shared with the queue's entry: no copy
  // Lazy: read ahead. Deliveries are mostly in sequence order, so one store read serves
  // the next messages too; only those still waiting to be delivered are kept (bounded).
  if (auto it = readahead_.find(e.seq); it != readahead_.end()) {
    auto p = std::move(it->second);
    readahead_.erase(it);
    return p;
  }
  readahead_.clear();
  std::shared_ptr<const Message> out;
  for (auto& m : store_->read(e.seq, kReadahead, 1 << 20)) {
    if (m.offset == e.seq) {
      out = std::make_shared<const Message>(std::move(m));
    } else if (auto x = entries_.find(m.offset); x != entries_.end() && x->second.state == State::ready) {
      auto off = m.offset;
      readahead_.emplace(off, std::make_shared<const Message>(std::move(m)));
    }
  }
  if (!out) throw std::runtime_error(std::format("queue {}: message {} missing from store", cfg_.name, e.seq));
  return out;
}

Message Queue::load_locked(const Entry& e) const {
  if (e.msg) return *e.msg;
  auto v = store_->read(e.seq, 1, 1);
  if (v.empty() || v[0].offset != e.seq) throw std::runtime_error(std::format("queue {}: message {} missing from store", cfg_.name, e.seq));
  return std::move(v[0]);
}

// Ends a batch: its records in one write with one flush. Neighbouring removals become one
// range record.
void Queue::flush_journal_locked() {
  journal_batch_ = false;
  if (!journal_seqs_.empty()) {
    std::ranges::sort(journal_seqs_);
    for (std::size_t i = 0, j; i < journal_seqs_.size(); i = j) {
      for (j = i + 1; j < journal_seqs_.size() && journal_seqs_[j] <= journal_seqs_[j - 1] + 1;) ++j;
      if (journal_seqs_[j - 1] == journal_seqs_[i]) journal_buf_ += remove_record(journal_seqs_[i]);
      else journal_buf_ += range_record(journal_seqs_[i], journal_seqs_[j - 1] + 1);
    }
    journal_seqs_.clear();
  }
  if (journal_buf_.empty() || ack_fd_ < 0) return;
  journal_write_locked(journal_buf_);
  journal_buf_.clear();
}

std::string Queue::remove_record(std::uint64_t seq) {
  std::string rec;
  Writer w(rec);
  w.fixed(seq);
  w.fixed(crc32c(0, rec.data(), 8));
  return rec;
}

void Queue::journal_remove_locked(std::uint64_t seq) {
  if (ack_fd_ < 0) return;
  if (journal_batch_) journal_seqs_.push_back(seq);
  else journal_append_locked(remove_record(seq));
}

std::string Queue::range_record(std::uint64_t from, std::uint64_t to) {
  std::string rec;
  Writer w(rec);
  w.fixed(from | kRangeBit);
  w.fixed(to);
  w.fixed(crc32c(0, rec.data(), rec.size()));
  return rec;
}

void Queue::journal_range_locked(std::uint64_t from, std::uint64_t to) {
  if (ack_fd_ < 0 || from >= to) return;
  journal_append_locked(range_record(from, to));
}

std::string Queue::retry_record(std::uint64_t seq, std::uint32_t deliveries, std::int64_t at) {
  std::string rec;
  Writer w(rec);
  w.fixed(seq | kRetryBit);
  w.fixed(deliveries);
  w.fixed(at);
  w.fixed(crc32c(0, rec.data(), rec.size()));
  return rec;
}

void Queue::journal_retry_locked(const Entry& e, std::int64_t at) {
  if (ack_fd_ < 0) return;
  journal_append_locked(retry_record(e.seq, e.deliveries, at));
}

void Queue::journal_append_locked(std::string_view rec) {
  if (journal_batch_) journal_buf_ += rec;  // written once by flush_journal_locked()
  else journal_write_locked(rec);
}

void Queue::remove_locked(std::uint64_t seq, Effects* fx, const char* reason) {
  auto it = entries_.find(seq);
  if (it == entries_.end()) return;
  auto& e = it->second;
  clear_state_locked(e);
  if (reason) {
    ++dead_reasons_[reason];
    if (std::string_view(reason) == "expired") m_expired.inc();
  }
  if (fx && reason) {
    try {
      fx->dead.emplace_back(dead_message_locked(e, reason), reason);
    } catch (const std::exception& ex) {
      log::error("{}", ex.what());
    }
  }
  bytes_ -= std::min<std::uint64_t>(bytes_, e.bytes);
  memory_ -= e.memory;
  if (meter_) meter_->queued.fetch_sub(static_cast<std::int64_t>(e.memory), std::memory_order_relaxed);
  if (replicated_ && reason) removed_out_.push_back(seq);  // decided here: replicate it
  journal_remove_locked(seq);
  entries_.erase(it);
  if (adm_) Admission::release(adm_->tasks);
}

Message Queue::dead_message_locked(const Entry& e, const char* reason) const {
  auto m = load_locked(e);
  m.headers.emplace_back("x-death-reason", reason);
  m.headers.emplace_back("x-death-queue", cfg_.name);
  m.headers.emplace_back("x-delivery-count", std::to_string(e.deliveries));
  m.deliver_at_ms = 0;
  m.expires_at_ms = 0;
  return m;
}

// The end of a job in this queue. With somewhere to go it is only removed once it is stored
// there: a crash, or a target that cannot take it now, does not lose it.
void Queue::dead_locked(Entry& e, Effects& fx, const char* reason) {
  if (!dead_letter_ || (cfg_.dead_letter_queue.empty() && cfg_.dead_letter_exchange.empty())) return remove_locked(e.seq, &fx, reason);
  clear_state_locked(e);
  ++dead_reasons_[reason];
  if (std::string_view(reason) == "expired") m_expired.inc();
  e.state = State::dead;
  dead_[e.seq] = {reason};
  dead_unsent_.push_back(e.seq);
  dead_work_ = true;
}

// Hands over some of the dead letters that wait; false when there is nothing to do now.
bool Queue::send_dead(Effects& fx) {
  if (!dead_work_) return false;
  struct Letter {
    std::uint64_t id;
    Message m;
    std::string reason;
  };
  std::vector<Letter> out;
  std::vector<std::uint64_t> stored, failed;
  DeadLetterFn dl;
  QueueConfig cfg;
  {
    std::lock_guard lk(mu_);
    auto now = now_ms();
    bool later = false;
    for (auto& [id, l] : loose_) {
      if (!l.retry_at) continue;
      if (l.retry_at > now || out.size() >= 64) {
        later = true;
        continue;
      }
      l.retry_at = 0;
      out.push_back({id, l.msg, l.reason});
    }
    while (!dead_unsent_.empty() && out.size() < 64 && dead_sent_ < kDeadWindow) {
      auto seq = dead_unsent_.front();
      dead_unsent_.pop_front();
      auto d = dead_.find(seq);
      if (d == dead_.end() || d->second.sent) continue;  // settled or taken back meanwhile
      try {
        out.push_back({seq, dead_message_locked(entries_.at(seq), d->second.reason), d->second.reason});
      } catch (const std::exception& ex) {
        log::error("{}", ex.what());
        stored.push_back(seq);  // unreadable: nothing to hand over
      }
      d->second.sent = true;
      ++dead_sent_;
    }
    dead_work_ = !dead_unsent_.empty() || later;
    if (out.empty() && stored.empty()) return false;
    dl = dead_letter_;
    cfg = cfg_;
  }
  Sending here{this, &fx, sending_};
  sending_ = &here;
  for (auto& l : out) {
    auto r = dl ? dl(cfg, std::move(l.m), l.reason, l.id) : DeadResult::stored;
    if (r == DeadResult::stored) stored.push_back(l.id);
    else if (r == DeadResult::retry) failed.push_back(l.id);
  }
  sending_ = here.outer;
  settle_dead(stored, failed, fx);
  return true;
}

void Queue::settle_dead(std::span<const std::uint64_t> stored, std::span<const std::uint64_t> failed, Effects& fx) {
  std::lock_guard lk(mu_);
  auto now = now_ms();
  const bool mine = decides_locked();
  auto held = [&](std::uint64_t id) -> Entry* {
    auto it = entries_.find(id);
    return it == entries_.end() || it->second.state != State::dead ? nullptr : &it->second;
  };
  for (auto id : stored) {
    if (id & kLoose) {
      loose_.erase(id);
    } else if (auto* e = held(id)) {
      if (!mine) {  // the copy that leads now decides, and does it again
        clear_state_locked(*e);
        make_ready_locked(*e);
        continue;
      }
      remove_locked(id, nullptr, nullptr);
      if (replicated_) removed_out_.push_back(id);
    }
  }
  for (auto id : failed) {
    if (id & kLoose) {
      if (auto it = loose_.find(id); it != loose_.end()) it->second.retry_at = now + 1'000, dead_work_ = true;
    } else if (auto* e = held(id)) {
      if (auto& d = dead_.at(id); d.sent) d.sent = false, --dead_sent_;
      if (e->timer == timers_.end()) e->timer = timers_.emplace(now + 1'000, id);
    }
  }
  if (!stored.empty()) dispatch_locked(fx, now);  // room in the memory window
}

thread_local Queue::Sending* Queue::sending_ = nullptr;

void Queue::dead_letter_done(std::uint64_t id, bool stored) {
  std::span<const std::uint64_t> one(&id, 1), none;
  for (auto* s = sending_; s; s = s->outer)
    if (s->q == this) return settle_dead(stored ? one : none, stored ? none : one, *s->fx);
  Effects fx;
  settle_dead(stored ? one : none, stored ? none : one, fx);
  run_effects(fx);
}

Queue::Consumer* Queue::consumer_locked(std::uint64_t id) {
  for (auto& c : consumers_)
    if (c.id == id) return &c;
  return nullptr;
}

std::uint32_t Queue::credit_locked(const Consumer& c) const {
  return cfg_.prefetch_target_ms ? c.window.limit(c.prefetch) : c.prefetch;
}

void Queue::set_meter(std::shared_ptr<TenantMeter> m) {
  std::lock_guard lk(mu_);
  if (m == meter_) return;
  if (meter_) meter_->queued.fetch_sub(static_cast<std::int64_t>(memory_), std::memory_order_relaxed);
  meter_ = std::move(m);
  if (meter_) meter_->queued.fetch_add(static_cast<std::int64_t>(memory_), std::memory_order_relaxed);
}

struct Queue::AckClock {
  std::int64_t us = mono_us(), ms = now_ms();
  // Deliveries of one batch took equally long: counted together.
  std::uint64_t took = 0, times = 0;
  void processed(std::uint64_t t) {
    if (t != took) flush(), took = t;
    ++times;
  }
  void flush() {
    if (times) m_processing.observe_us(took, std::exchange(times, 0));
  }
  ~AckClock() { flush(); }
};

void Queue::credit_ack_locked(const Entry& e, bool ok, bool timeout) {
  AckClock at;
  credit_ack_locked(e, ok, timeout, at);
}

void Queue::credit_ack_locked(const Entry& e, bool ok, bool timeout, AckClock& at) {
  if (ok && e.delivered_at_us) {
    auto us = static_cast<double>(std::max<std::int64_t>(0, at.us - e.delivered_at_us));
    at.processed(static_cast<std::uint64_t>(us));
    proc_avg_us_ = proc_samples_ ? proc_avg_us_ * 0.9 + us * 0.1 : us;  // per-queue moving average (consumer scaling)
    ++proc_samples_;
  }
  if (ok) m_acked.inc();
  else if (timeout) m_timeouts.inc();
  else m_nacked.inc();
  if (auto* c = consumer_locked(e.consumer)) {
    if (cfg_.prefetch_target_ms && !timeout && e.delivered_at_us)
      c->window.completed(at.us, e.delivered_at_us, cfg_.prefetch_target_ms * 1000ll, c->prefetch);
    if (ok) ++c->acked, c->last_ack_at = at.ms;
    else if (timeout) ++c->timeouts;
    else ++c->nacked;
  }
}

void Queue::requeue_locked(Entry& e, Effects& fx, std::int64_t delay_ms, std::int64_t now) {
  clear_state_locked(e);
  if (cfg_.max_deliveries && e.deliveries >= cfg_.max_deliveries && decides_locked()) {
    ++dead_lettered_;
    dead_locked(e, fx, "max_deliveries");
    return;
  }
  auto d = delay_ms >= 0 ? delay_ms : backoff_->delay_ms(std::max<std::uint32_t>(1, e.deliveries));
  if (e.deliveries) journal_retry_locked(e, d > 0 ? now + d : 0);
  if (replicated_ && e.deliveries) retries_out_.push_back({e.seq, e.deliveries, d > 0 ? now + d : 0});
  if (d > 0) make_delayed_locked(e, now + d);
  else make_ready_locked(e);
}

void Queue::run_effects(Effects& fx) {
  report_removals();
  deliver(fx);
  for (Effects more; send_dead(more); more = {}) {
    report_removals();
    deliver(more);
  }
}

void Queue::report_removals() {
  if (replicated_) {
    std::vector<std::uint64_t> removed;
    std::vector<Retry> retries;
    RemovedFn fn;
    RetryFn rfn;
    {
      std::lock_guard lk(mu_);
      removed.swap(removed_out_);
      retries.swap(retries_out_);
      fn = on_removed_;
      rfn = on_retry_;
    }
    if (!removed.empty() && fn) fn(std::move(removed));
    if (!retries.empty() && rfn) rfn(std::move(retries));
  }
}

void Queue::deliver(Effects& fx) {
  for (auto& [fn, d] : fx.deliveries) {
    d.queue = name_;  // left out under the lock
    try {
      if (fn) (*fn)(std::move(d));
    } catch (const std::exception& e) {
      log::error("queue {}: consumer callback threw: {}", cfg_.name, e.what());
    }
  }
  if (!fx.dead.empty()) {
    DeadLetterFn dl;
    QueueConfig cfg;
    {
      std::lock_guard lk(mu_);
      dl = dead_letter_;
      cfg = cfg_;
    }
    if (!dl) return;
    const bool target = !cfg.dead_letter_queue.empty() || !cfg.dead_letter_exchange.empty();
    for (auto& [m, reason] : fx.dead) {
      if (!target) {
        (void)dl(cfg, std::move(m), reason, 0);
        continue;
      }
      std::uint64_t id;
      {
        std::lock_guard lk(mu_);
        if (loose_.size() >= 10'000) {  // the target has been away for long: these are only in memory
          if (loose_next_++ % 1'000 == 0) log::warn("queue {}: too many dead letters wait for their target; dropping", cfg.name);
          continue;
        }
        id = kLoose | ++loose_next_;
        loose_[id] = {m, reason, 0};
      }
      auto r = dl(cfg, std::move(m), reason, id);
      if (r == DeadResult::waiting) continue;
      std::lock_guard lk(mu_);
      if (r == DeadResult::stored) loose_.erase(id);
      else loose_[id].retry_at = now_ms() + 1'000, dead_work_ = true;
    }
  }
}

// ------------------------------------------------------------------ dispatch
void Queue::dispatch_locked(Effects& fx, std::int64_t now) {
  if (backlog_n_) refill_locked(now);
  if (consumers_.empty() || ready_n_ == 0 || purging_) return;
  fx.deliveries.reserve(fx.deliveries.size() + std::min<std::size_t>(ready_n_, 4096));
  std::vector<ConsumerView> views;
  views.reserve(consumers_.size());
  auto over_bytes = [&](const Consumer& c) { return cfg_.prefetch_bytes && c.in_flight && c.in_flight_bytes >= cfg_.prefetch_bytes; };
  for (auto& c : consumers_)
    views.push_back(c.paused || over_bytes(c) ? ConsumerView{c.id, 1, 1} : ConsumerView{c.id, c.in_flight, credit_locked(c)});
  auto any_credit = [&] {
    for (auto& v : views)
      if (v.has_credit()) return true;
    return false;
  };
  if (meter_ && meter_->output_full()) {  // the tick tries again
    meter_->held_back.fetch_add(1, std::memory_order_relaxed);
    return;
  }
  // The tenant's delivery rate: a token is taken before a consumer is chosen, and given
  // back when nothing could be delivered with it.
  struct Token {
    TenantMeter* m;
    bool held = false;
    bool take() { return held || (held = m->delivery.take()); }
    ~Token() {
      if (held) m->delivery.give_back();
    }
  } token{meter_ && meter_->delivery.limited() ? meter_.get() : nullptr};
  std::size_t skipped = 0;
  const auto at_us = mono_us();
  struct Waited {  // messages that waited equally long are counted together
    std::uint64_t us = 0, times = 0;
    void add(std::uint64_t t) {
      if (t != us) flush(), us = t;
      ++times;
    }
    void flush() {
      if (times) m_delivery_latency.observe_us(us, std::exchange(times, 0));
    }
    ~Waited() { flush(); }
  } waited;
  for (auto& [prio, set] : ready_) {
    for (auto it = set.begin(); it != set.end();) {
      if (!any_credit()) return;
      if (token.m && !token.take()) {
        token.m->held_back.fetch_add(1, std::memory_order_relaxed);
        return;
      }
      if (cfg_.dispatch_scan_limit && skipped >= cfg_.dispatch_scan_limit) return;
      auto seq = *it;
      auto& e = entries_.at(seq);
      if (e.expires_at && e.expires_at <= now) {
        ++it;
        if (decides_locked()) ++expired_, dead_locked(e, fx, "expired");
        continue;
      }
      std::shared_ptr<const Message> msgp;
      try {
        msgp = load_shared_locked(e);
      } catch (const std::exception& ex) {
        log::error("{}", ex.what());
        ++it;
        remove_locked(seq, nullptr, nullptr);
        continue;
      }
      int idx = dispatcher_->pick(*msgp, views);
      if (idx < 0 || static_cast<std::size_t>(idx) >= consumers_.size()) {
        ++skipped;
        ++it;
        continue;
      }
      auto& c = consumers_[static_cast<std::size_t>(idx)];
      it = set.erase(it);
      --ready_n_;
      token.held = false;  // used
      if (meter_) meter_->delivered.fetch_add(1, std::memory_order_relaxed);
      if (cfg_.prefetch_target_ms && !c.in_flight) c.window.busy(at_us);
      e.state = State::inflight;
      e.consumer = c.id;
      e.owner = c.owner;
      ++e.deliveries;
      if (e.deliveries > 1) ++redelivered_;
      ++c.in_flight;
      c.in_flight_bytes += e.bytes;
      ++views[static_cast<std::size_t>(idx)].in_flight;
      if (over_bytes(c)) views[static_cast<std::size_t>(idx)] = ConsumerView{c.id, 1, 1};  // byte budget used up
      ++inflight_n_;
      if (cfg_.ack_wait_ms > 0) arm_lease_locked(e, now + cfg_.ack_wait_ms);
      e.delivered_at_us = at_us;
      e.lease_start = now;
      ++delivered_;
      ++c.delivered;
      c.last_delivery_at = now;
      m_consumed.inc();
      if (msgp->timestamp_ms && now >= msgp->timestamp_ms) waited.add(static_cast<std::uint64_t>(now - msgp->timestamp_ms) * 1000);
      fx.deliveries.emplace_back(c.fn, Delivery{{}, seq, c.id, e.deliveries, e.deliveries > 1, std::move(msgp)});
    }
  }
}

// ------------------------------------------------------------------ public API
Result<std::uint64_t> Queue::publish(Message m) {
  std::vector<Message> one;
  one.push_back(std::move(m));
  auto r = publish_batch(std::move(one));
  return std::move(r.front());
}

// Publishes a batch under one lock with one store append (one write, one sync ticket)
// and one dispatch. Each message gets its own result: its sequence number, the
// sequence of the original for a duplicate id, or the reason it was refused.
std::vector<Result<std::uint64_t>> Queue::publish_batch(std::vector<Message> ms) {
  Effects fx;
  std::vector<Result<std::uint64_t>> results;
  results.reserve(ms.size());
  for (std::size_t i = 0; i < ms.size(); ++i) results.push_back(err(Errc::internal, "not processed"));
  // Schema validation before taking the queue lock: parsing and checking payloads must
  // not serialise the queue.
  std::vector<bool> invalid;
  std::string subject;
  {
    std::lock_guard lk(mu_);
    subject = cfg_.schema_subject;
  }
  if (!subject.empty()) {
    invalid.assign(ms.size(), false);
    for (std::size_t i = 0; i < ms.size(); ++i)
      if (auto v = validate_message(schemas_.get(), subject, ms[i]); !v) results[i] = std::unexpected(v.error()), invalid[i] = true;
  }
  {
    std::unique_lock lk(mu_);
    if (replicated_) {
      for (auto& r : results) r = err(Errc::invalid_argument, std::format("queue {} is replicated: publish to it directly, through its leader", cfg_.name));
      return results;
    }
    auto now = now_ms();
    last_activity_ = now;
    std::vector<std::size_t> accepted;
    accepted.reserve(ms.size());
    std::vector<std::uint64_t> sizes(ms.size(), 0);
    std::unordered_map<std::string, std::size_t> batch_ids;  // duplicates within this batch
    std::vector<std::pair<std::size_t, std::size_t>> dup_of;  // (index, original index)
    std::uint64_t pending_n = 0, pending_bytes = 0;
    for (std::size_t i = 0; i < ms.size(); ++i) {
      auto& m = ms[i];
      if (!invalid.empty() && invalid[i]) continue;  // results[i] holds the validation error
      if (!m.msg_id.empty() && dedup_.enabled()) {
        if (auto hit = dedup_.check(m.msg_id, now)) {
          ++duplicates_;
          results[i] = hit->offset;
          continue;
        }
        if (auto it = batch_ids.find(m.msg_id); it != batch_ids.end()) {
          ++duplicates_;
          dup_of.emplace_back(i, it->second);
          continue;
        }
      }
      if (!invalid.empty() && invalid[i]) continue;  // results[i] holds the validation error
      auto sz = m.approx_bytes();
      auto over = [&] {
        return (cfg_.max_length && ready_n_ + delayed_n_ + backlog_n_ + pending_pub_n_ + pending_n >= cfg_.max_length) ||
               (cfg_.max_length_bytes && bytes_ + backlog_bytes_ + pending_pub_bytes_ + pending_bytes + sz > cfg_.max_length_bytes);
      };
      if (over()) {
        if (cfg_.overflow == Overflow::reject_publish) {
          results[i] = err(Errc::rejected, "queue is full");
          continue;
        }
        if (cfg_.overflow == Overflow::reject_publish_dlx) {
          m.headers.emplace_back("x-death-reason", "maxlen");
          m.headers.emplace_back("x-death-queue", cfg_.name);
          fx.dead.emplace_back(std::move(m), "maxlen");
          ++dead_lettered_;
          results[i] = err(Errc::rejected, "queue is full (dead-lettered)");
          continue;
        }
        // drop_head: discard the oldest ready messages to make room
        if (ready_n_ == 0 && backlog_n_) refill_locked(now);
        while (over() && ready_n_ > 0) {
          for (auto& [_, set] : ready_)
            if (!set.empty()) {
              ++dropped_;
              remove_locked(*set.begin(), &fx, "maxlen");
              break;
            }
          if (ready_n_ == 0 && backlog_n_) refill_locked(now);
        }
        if (over()) {
          results[i] = err(Errc::rejected, "queue is full (all messages in flight or delayed)");
          continue;
        }
      }
      if (cfg_.message_ttl_ms && !m.expires_at_ms) m.expires_at_ms = now + cfg_.message_ttl_ms;
      m.priority = std::min(m.priority, cfg_.max_priority);
      if (!m.timestamp_ms) m.timestamp_ms = now;
      // Node-wide task admission (max_tasks): reserved before anything is stored, so the
      // limit is never exceeded and a refused message was never accepted (nothing lost).
      if (adm_ && !adm_->reserve_task()) {
        results[i] = err(Errc::limit_exceeded, std::format("task limit reached ({} queued messages on this node, max_tasks); retry later or raise max_tasks",
                                                           adm_->tasks.load()));
        continue;
      }
      if (!m.msg_id.empty() && dedup_.enabled()) batch_ids.emplace(m.msg_id, i);
      sizes[i] = sz;
      accepted.push_back(i);
      ++pending_n;
      pending_bytes += sz;
    }
    if (!accepted.empty()) {
      std::vector<Message> batch;
      if (accepted.size() == ms.size()) {
        batch.swap(ms);  // everything accepted (the common case): no per-message move
      } else {
        batch.reserve(accepted.size());
        for (auto i : accepted) batch.push_back(std::move(ms[i]));
      }
      bool stored = true;
      // Plain durable queues write to the store without holding the queue lock (the log
      // has its own); dedup, lazy windows and replication keep the single-lock path.
      std::vector<std::shared_ptr<Message>> made;
      bool unlocked = store_ && !dedup_.enabled() && !windowed() && !replicated_;
      try {
        if (unlocked) {
          ++publishing_;
          pending_pub_n_ += pending_n;
          pending_pub_bytes_ += pending_bytes;
          auto* store = store_.get();
          const bool keeps = !cfg_.lazy;
          lk.unlock();
          try {
            store->append(std::span<Message>(batch));  // one write for the whole batch
            if (keeps) {
              made.reserve(batch.size());
              for (auto& m : batch) made.push_back(std::make_shared<Message>(std::move(m)));
            }
          } catch (...) {
            lk.lock();
            pending_pub_n_ -= pending_n, pending_pub_bytes_ -= pending_bytes;
            if (--publishing_ == 0) pub_cv_.notify_all();
            throw;
          }
          lk.lock();
          pending_pub_n_ -= pending_n, pending_pub_bytes_ -= pending_bytes;
          if (--publishing_ == 0) pub_cv_.notify_all();
        } else if (store_) {
          store_->append(std::span<Message>(batch));  // one write for the whole batch
        } else {
          for (auto& m : batch) m.offset = next_seq_++;
        }
      } catch (const std::exception& e) {
        stored = false;
        if (adm_) Admission::release(adm_->tasks, accepted.size());
        for (auto i : accepted) results[i] = err(Errc::internal, std::string("queue append failed: ") + e.what());
      }
      if (stored) {
        for (std::size_t k = 0; k < batch.size(); ++k) {
          auto& m = made.empty() ? batch[k] : *made[k];
          auto seq = m.offset;
          next_seq_ = std::max(next_seq_, seq + 1);
          if (!m.msg_id.empty()) dedup_.record(m.msg_id, 0, seq, now);
          ++published_;
          results[accepted[k]] = seq;
          if (backlog_n_ || entries_.size() >= window_limit()) {
            // The window is full: the message waits on disk, read in as the window drains.
            ++backlog_n_;
            backlog_bytes_ += sizes[accepted[k]];
            continue;
          }
          index_locked(m, made.empty() ? nullptr : std::move(made[k]), sizes[accepted[k]], now, now);
          read_pos_ = seq + 1;
        }
      }
    }
    for (auto [i, orig] : dup_of) results[i] = results[orig];
    dispatch_locked(fx, now);
  }
  run_effects(fx);
  return results;
}

std::uint64_t Queue::add_consumer(std::uint64_t owner, std::uint32_t prefetch, DeliverFn fn) {
  if (adm_ && !adm_->reserve_worker()) return 0;  // node-wide worker limit (max_workers)
  Effects fx;
  std::uint64_t id;
  {
    std::lock_guard lk(mu_);
    id = next_consumer_++;
    consumers_.push_back({id, owner, prefetch, 0, std::make_shared<const DeliverFn>(std::move(fn)), now_ms()});
    had_consumer_ = true;
    last_activity_ = now_ms();
    dispatch_locked(fx, last_activity_);
  }
  run_effects(fx);
  return id;
}

bool Queue::remove_consumer(std::uint64_t cid) {
  Effects fx;
  {
    std::lock_guard lk(mu_);
    auto it = std::find_if(consumers_.begin(), consumers_.end(), [&](auto& c) { return c.id == cid; });
    if (it == consumers_.end()) return false;
    auto gone = *it;
    gone.removed_at = now_ms();
    gone.fn = nullptr;
    removed_consumers_.push_back(std::move(gone));
    while (removed_consumers_.size() > 256 || (!removed_consumers_.empty() && now_ms() - removed_consumers_.front().removed_at > 600'000))
      removed_consumers_.pop_front();
    consumers_.erase(it);
    if (adm_) Admission::release(adm_->workers);
    std::vector<std::uint64_t> held;
    for (auto& [seq, e] : entries_)
      if (e.state == State::inflight && e.consumer == cid) held.push_back(seq);
    std::sort(held.begin(), held.end());
    auto now = now_ms();
    for (auto seq : held)
      if (auto e = entries_.find(seq); e != entries_.end()) requeue_locked(e->second, fx, 0, now);
    last_activity_ = now;
    dispatch_locked(fx, now);
  }
  run_effects(fx);
  return true;
}

void Queue::remove_owner(std::uint64_t owner) {
  std::vector<std::uint64_t> ids;
  {
    std::lock_guard lk(mu_);
    for (auto& c : consumers_)
      if (c.owner == owner) ids.push_back(c.id);
  }
  for (auto id : ids) remove_consumer(id);
  Effects fx;
  {
    std::lock_guard lk(mu_);
    std::vector<std::uint64_t> held;
    for (auto& [seq, e] : entries_)
      if (e.state == State::inflight && e.consumer == 0 && e.owner == owner) held.push_back(seq);
    auto now = now_ms();
    for (auto seq : held)
      if (auto e = entries_.find(seq); e != entries_.end()) requeue_locked(e->second, fx, 0, now);
    dispatch_locked(fx, now);
  }
  run_effects(fx);
}

void Queue::release_all() {
  std::set<std::uint64_t> owners;
  std::vector<std::uint64_t> ids;
  {
    std::lock_guard lk(mu_);
    for (auto& c : consumers_) ids.push_back(c.id);
    std::vector<std::uint64_t> dead;  // the copy that leads now sends them
    for (auto& [seq, e] : entries_) {
      if (e.state == State::inflight && e.consumer == 0) owners.insert(e.owner);
      if (e.state == State::dead) dead.push_back(seq);
    }
    for (auto seq : dead) {
      auto& e = entries_.at(seq);
      clear_state_locked(e);
      make_ready_locked(e);
    }
  }
  for (auto id : ids) remove_consumer(id);
  for (auto o : owners) remove_owner(o);
}

Result<void> Queue::set_prefetch(std::uint64_t cid, std::uint32_t prefetch) {
  Effects fx;
  {
    std::lock_guard lk(mu_);
    auto it = std::find_if(consumers_.begin(), consumers_.end(), [&](auto& c) { return c.id == cid; });
    if (it == consumers_.end()) return err(Errc::not_found, "unknown consumer");
    it->prefetch = prefetch;
    dispatch_locked(fx, now_ms());
  }
  run_effects(fx);
  return {};
}

std::vector<Delivery> Queue::pull(std::uint64_t owner, std::size_t max) {
  Effects fx;
  std::vector<Delivery> out;
  {
    std::lock_guard lk(mu_);
    auto now = now_ms();
    last_activity_ = now;
    if (purging_) return out;
    if (backlog_n_) refill_locked(now);
    if (meter_ && meter_->delivery.limited()) {
      auto left = meter_->delivery.available();
      if (left < max && ready_n_ > left) meter_->held_back.fetch_add(1, std::memory_order_relaxed);
      max = static_cast<std::size_t>(std::min<std::uint64_t>(max, left));
    }
    for (auto& [prio, set] : ready_) {
      for (auto it = set.begin(); it != set.end() && out.size() < max;) {
        auto seq = *it;
        auto& e = entries_.at(seq);
        if (e.expires_at && e.expires_at <= now) {
          ++it;
          if (decides_locked()) ++expired_, dead_locked(e, fx, "expired");
          continue;
        }
        std::shared_ptr<const Message> msgp;
        try {
          msgp = load_shared_locked(e);
        } catch (const std::exception& ex) {
          log::error("{}", ex.what());
          ++it;
          remove_locked(seq, nullptr, nullptr);
          continue;
        }
        it = set.erase(it);
        --ready_n_;
        e.state = State::inflight;
        e.consumer = 0;
        e.owner = owner;
        ++e.deliveries;
        if (e.deliveries > 1) ++redelivered_;
        ++inflight_n_;
        ++delivered_;
        e.delivered_at_us = mono_us();
        e.lease_start = now;
        m_consumed.inc();
        if (msgp->timestamp_ms && now >= msgp->timestamp_ms) m_delivery_latency.observe_us(static_cast<std::uint64_t>(now - msgp->timestamp_ms) * 1000);
        if (cfg_.ack_wait_ms > 0) arm_lease_locked(e, now + cfg_.ack_wait_ms);
        out.push_back(Delivery{cfg_.name, seq, 0, e.deliveries, e.deliveries > 1, std::move(msgp)});
      }
      if (out.size() >= max) break;
    }
    if (meter_) {
      meter_->delivery.charge(out.size());
      meter_->delivered.fetch_add(out.size(), std::memory_order_relaxed);
    }
  }
  run_effects(fx);
  return out;
}

// The entry for an in-flight delivery held by `owner` (0 = any).
Result<Queue::Entry*> Queue::lease_locked(std::uint64_t tag, std::uint64_t owner) {
  auto it = entries_.find(tag);
  if (it == entries_.end() || it->second.state != State::inflight) {
    if (cancelled_.contains(tag)) return err(Errc::rejected, std::format("job {} was cancelled", tag));
    return err(Errc::not_found, std::format("unknown delivery tag {} (lease expired or already settled)", tag));
  }
  if (owner && it->second.owner != owner)
    return err(Errc::forbidden, std::format("delivery {} is leased by another connection", tag));
  return &it->second;
}

Result<void> Queue::check_lease(std::uint64_t tag, std::uint64_t owner) const {
  std::lock_guard lk(mu_);
  auto it = entries_.find(tag);
  if (it == entries_.end() || it->second.state != State::inflight) {
    if (cancelled_.contains(tag)) return err(Errc::rejected, std::format("job {} was cancelled", tag));
    return err(Errc::not_found, std::format("unknown delivery tag {} (lease expired or already settled)", tag));
  }
  if (owner && it->second.owner != owner) return err(Errc::forbidden, std::format("delivery {} is leased by another connection", tag));
  return {};
}

std::vector<std::uint64_t> Queue::ack_range(std::uint64_t tag) const {
  std::lock_guard lk(mu_);
  std::vector<std::uint64_t> tags{tag};
  auto it = entries_.find(tag);
  if (it == entries_.end()) return tags;
  auto owner_c = it->second.consumer, owner_o = it->second.owner;
  for (auto& [seq, e] : entries_)
    if (seq < tag && e.state == State::inflight && e.consumer == owner_c && e.owner == owner_o) tags.push_back(seq);
  return tags;
}

Result<void> Queue::ack(std::uint64_t tag, bool multiple, std::uint64_t owner) {
  Effects fx;
  {
    std::lock_guard lk(mu_);
    auto lease = lease_locked(tag, owner);
    if (!lease) return std::unexpected(lease.error());
    auto it = entries_.find(tag);
    std::vector<std::uint64_t> tags{tag};
    if (multiple) {
      auto owner_c = it->second.consumer, owner_o = it->second.owner;
      for (auto& [seq, e] : entries_)
        if (seq < tag && e.state == State::inflight && e.consumer == owner_c && e.owner == owner_o) tags.push_back(seq);
    }
    journal_batch_ = true;
    for (auto t : tags) {
      if (auto e = entries_.find(t); e != entries_.end()) credit_ack_locked(e->second, true, false);
      remove_locked(t, nullptr, nullptr);
      ++acked_;
    }
    flush_journal_locked();
    last_activity_ = now_ms();
    dispatch_locked(fx, last_activity_);
  }
  run_effects(fx);
  return {};
}

// Acknowledges many deliveries under one lock with one ack-journal write. Unknown or
// already-settled tags are skipped (acks are idempotent); returns how many were acked.
std::size_t Queue::ack_batch(std::span<const std::uint64_t> tags, std::uint64_t owner) {
  Effects fx;
  std::size_t n = 0;
  {
    std::lock_guard lk(mu_);
    journal_batch_ = true;
    AckClock at;
    fx.settled.reserve(tags.size());
    for (auto tag : tags) {
      auto it = entries_.find(tag);
      if (it == entries_.end() || it->second.state != State::inflight) continue;
      if (owner && it->second.owner != owner) continue;  // not this connection's lease
      credit_ack_locked(it->second, true, false, at);
      if (it->second.msg) fx.settled.push_back(std::move(it->second.msg));
      remove_locked(tag, nullptr, nullptr);
      ++acked_;
      ++n;
    }
    flush_journal_locked();
    last_activity_ = now_ms();
    dispatch_locked(fx, last_activity_);
  }
  run_effects(fx);
  return n;
}

Result<void> Queue::nack(std::uint64_t tag, bool requeue, std::int64_t delay_ms, std::uint64_t owner) {
  Effects fx;
  {
    std::lock_guard lk(mu_);
    if (auto lease = lease_locked(tag, owner); !lease) return std::unexpected(lease.error());
    auto it = entries_.find(tag);
    auto now = now_ms();
    credit_ack_locked(it->second, false, false);
    if (!requeue) {
      ++dead_lettered_;
      dead_locked(it->second, fx, "rejected");
    } else {
      requeue_locked(it->second, fx, delay_ms, now);
    }
    last_activity_ = now;
    dispatch_locked(fx, now);
  }
  run_effects(fx);
  return {};
}

Result<void> Queue::term(std::uint64_t tag, std::uint64_t owner) {
  Effects fx;
  {
    std::lock_guard lk(mu_);
    if (auto lease = lease_locked(tag, owner); !lease) return std::unexpected(lease.error());
    ++dropped_;
    remove_locked(tag, nullptr, nullptr);
    if (replicated_) removed_out_.push_back(tag);  // on every copy, or the next leader hands it out again
    dispatch_locked(fx, now_ms());
  }
  run_effects(fx);
  return {};
}

Result<void> Queue::in_progress(std::uint64_t tag, std::uint64_t owner) {
  std::lock_guard lk(mu_);
  auto lease = lease_locked(tag, owner);
  if (!lease) return std::unexpected(lease.error());
  auto& e = **lease;
  if (cfg_.ack_wait_ms <= 0) return {};
  auto now = now_ms();
  auto deadline = now + cfg_.ack_wait_ms;
  if (cfg_.max_lease_ms > 0) {
    auto cap = e.lease_start + cfg_.max_lease_ms;
    if (now >= cap) return err(Errc::rejected, std::format("lease of delivery {} reached max_lease_ms ({} ms)", tag, cfg_.max_lease_ms));
    deadline = std::min(deadline, cap);
  }
  if (e.timer != timers_.end()) timers_.erase(e.timer), e.timer = timers_.end();
  arm_lease_locked(e, deadline);
  return {};
}

Queue::CancelOutcome Queue::cancel(std::uint64_t seq) {
  Effects fx;
  CancelOutcome out = CancelOutcome::not_found;
  {
    std::lock_guard lk(mu_);
    if (auto it = entries_.find(seq); it != entries_.end()) {
      out = it->second.state == State::inflight ? CancelOutcome::in_flight : CancelOutcome::pending;
      if (out == CancelOutcome::in_flight) {
        cancelled_.insert(seq);
        cancelled_order_.push_back(seq);
        while (cancelled_order_.size() > 65'536) cancelled_.erase(cancelled_order_.front()), cancelled_order_.pop_front();
      }
      remove_locked(seq, nullptr, "cancelled");  // settled now (journal, replication)
      ++cancelled_n_;
    } else if (backlog_n_ && seq >= read_pos_ && seq < next_seq_ && !skip_.contains(seq)) {
      auto r = skip_ranges_.upper_bound(seq);
      if (r == skip_ranges_.begin() || std::prev(r)->second <= seq) {
        skip_.insert(seq);
        --backlog_n_;
        journal_remove_locked(seq);
        if (adm_) Admission::release(adm_->tasks);
        if (replicated_) removed_out_.push_back(seq);
        ++dead_reasons_["cancelled"];
        ++cancelled_n_;
        out = CancelOutcome::pending;
      }
    }
    if (out != CancelOutcome::not_found) dispatch_locked(fx, now_ms());
  }
  run_effects(fx);
  return out;
}

Result<std::uint32_t> Queue::set_paused(std::uint64_t cid, bool paused, std::uint64_t owner) {
  Effects fx;
  std::uint32_t in_flight = 0;
  {
    std::lock_guard lk(mu_);
    auto* c = consumer_locked(cid);
    if (!c) return err(Errc::not_found, std::format("unknown consumer {}", cid));
    if (owner && c->owner != owner) return err(Errc::forbidden, std::format("consumer {} belongs to another connection", cid));
    c->paused = paused;
    in_flight = c->in_flight;
    if (!paused) dispatch_locked(fx, now_ms());
  }
  run_effects(fx);
  return in_flight;
}

bool Queue::owns_consumer(std::uint64_t cid, std::uint64_t owner) const {
  std::lock_guard lk(mu_);
  for (auto& c : consumers_)
    if (c.id == cid) return c.owner == owner;
  return false;
}

void Queue::tick(std::int64_t now) {
  Effects fx;
  {
    std::lock_guard lk(mu_);
    while (!leases_.empty() && leases_.front().first <= now) {
      auto [deadline, seq] = leases_.front();
      leases_.pop_front();
      auto it = entries_.find(seq);
      if (it == entries_.end() || it->second.state != State::inflight || it->second.lease_deadline != deadline) continue;  // stale
      auto& e = it->second;
      credit_ack_locked(e, false, true);
      log::emit(log::Level::debug, "delivery", "ack wait expired, redelivering",
                {{"queue", cfg_.name}, {"tag", std::to_string(seq)}, {"deliveries", std::to_string(e.deliveries)}});
      requeue_locked(e, fx, -1, now);
    }
    while (!timers_.empty() && timers_.begin()->first <= now) {
      auto seq = timers_.begin()->second;
      auto& e = entries_.at(seq);
      if (e.state == State::delayed) {
        clear_state_locked(e);
        make_ready_locked(e);
      } else if (e.state == State::dead) {  // its target could not take it: again
        timers_.erase(e.timer);
        e.timer = timers_.end();
        dead_unsent_.push_back(seq);
        dead_work_ = true;
      } else {  // ack wait expired -> redeliver
        credit_ack_locked(e, false, true);
        log::emit(log::Level::debug, "delivery", "ack wait expired, redelivering",
                  {{"queue", cfg_.name}, {"tag", std::to_string(seq)}, {"deliveries", std::to_string(e.deliveries)}});
        requeue_locked(e, fx, -1, now);
      }
    }
    // Expire messages at the head of each priority level (RabbitMQ semantics).
    // On a replicated queue only the leader decides: a follower may be behind, and would
    // expire (and dead-letter) jobs that were settled in time.
    if (decides_locked())
      for (auto& [prio, set] : ready_) {
        while (!set.empty()) {
          auto& e = entries_.at(*set.begin());
          if (!e.expires_at || e.expires_at > now) break;
          ++expired_;
          dead_locked(e, fx, "expired");
        }
      }
    std::erase_if(ready_, [](auto& kv) { return kv.second.empty(); });
    if (ack_dirty_ && ack_fd_ >= 0 && defaults_.fsync == FsyncPolicy::interval &&
        now - last_ack_sync_ >= defaults_.fsync_interval_ms) {
      storage::SyncService::instance().request({{ack_sync_, ack_sync_->written()}}, [](int) {});  // off the lock and thread
      ack_dirty_ = false;
      last_ack_sync_ = now;
    }
    if (store_) store_->tick(now);
    dedup_.expire(now);
    if (cfg_.consumer_timeout_ms > 0) {
      // A consumer that holds jobs but has neither acked nor received anything for this
      // long is released: its jobs go back to the queue for other workers.
      std::vector<std::uint64_t> stale;
      for (auto& c : consumers_) {
        auto last = std::max({c.last_ack_at, c.last_delivery_at, c.created_at});
        if (c.in_flight && now - last > cfg_.consumer_timeout_ms) stale.push_back(c.id);
      }
      for (auto cid : stale) {
        log::emit(log::Level::warn, "delivery", "consumer timed out; its jobs are requeued",
                  {{"queue", cfg_.name}, {"consumer", std::to_string(cid)}});
        auto it = std::find_if(consumers_.begin(), consumers_.end(), [&](auto& c) { return c.id == cid; });
        if (it == consumers_.end()) continue;
        ++it->timeouts;
        std::vector<std::uint64_t> held;
        for (auto& [seq, e] : entries_)
          if (e.state == State::inflight && e.consumer == cid) held.push_back(seq);
        std::sort(held.begin(), held.end());
        for (auto seq : held)
          if (auto e = entries_.find(seq); e != entries_.end()) requeue_locked(e->second, fx, 0, now);
        it->paused = true;  // no new deliveries until the worker shows activity (resume / ack)
      }
    }
    dispatch_locked(fx, now);
  }
  run_effects(fx);
}

std::size_t Queue::purge() {
  std::lock_guard lk(mu_);
  std::vector<std::uint64_t> seqs;
  for (auto& [seq, e] : entries_)
    if (e.state != State::inflight && e.state != State::dead) seqs.push_back(seq);
  for (auto s : seqs) remove_locked(s, nullptr, nullptr);
  std::erase_if(ready_, [](auto& kv) { return kv.second.empty(); });
  auto n = seqs.size();
  if (backlog_n_) {  // the whole disk backlog in one journal record
    journal_range_locked(read_pos_, next_seq_);
    n += backlog_n_;
    if (adm_) Admission::release(adm_->tasks, backlog_n_);
    backlog_n_ = backlog_bytes_ = 0;
    read_pos_ = next_seq_;
    skip_.clear();
    skip_ranges_.clear();
    pending_retry_.clear();
  }
  return n;
}

void Queue::compact() {
  std::lock_guard lk(mu_);
  if (!store_) return;
  // A batch appended but not yet indexed would look settled: try again next time.
  if (publishing_) return;
  auto floor = backlog_n_ ? read_pos_ : next_seq_;
  for (auto& [seq, _] : entries_) floor = std::min(floor, seq);
  store_->truncate_prefix(floor);
  // Rewrite the ack journal: the floor, then what is settled above it as ranges between
  // live messages (one record per gap, not per message), retry state, and the backlog's
  // journal state.
  auto start = store_->start_offset();
  std::string out;
  Writer w(out);
  w.fixed(start | kFloorBits);  // must survive: segments below may still be on disk
  w.fixed(crc32c(0, out.data(), 8));
  auto settled = [&](std::uint64_t a, std::uint64_t b) {
    if (a >= b) return;
    if (b - a == 1) {
      auto pos = out.size();
      w.fixed(a);
      w.fixed(crc32c(0, out.data() + pos, 8));
    } else {
      out += range_record(a, b);
    }
  };
  std::vector<std::uint64_t> live;
  live.reserve(entries_.size());
  for (auto& [seq, _] : entries_) live.push_back(seq);
  std::sort(live.begin(), live.end());
  auto prev = start;
  for (auto seq : live) {
    if (seq < start) continue;
    settled(prev, seq);
    prev = seq + 1;
    auto& e = entries_.at(seq);
    if (e.deliveries) out += retry_record(seq, e.deliveries, e.state == State::delayed && e.timer != timers_.end() ? e.timer->first : 0);
  }
  auto top = backlog_n_ ? read_pos_ : next_seq_;
  settled(prev, top);
  if (backlog_n_) {
    for (auto& [a, b] : skip_ranges_) settled(a, b);
    for (auto seq : skip_) settled(seq, seq + 1);
    for (auto& [seq, rt] : pending_retry_) out += retry_record(seq, rt.first, rt.second);
  }
  try {
    write_durable(dir_ / "acks.wal", out);
  } catch (const std::exception& e) {
    log::warn("queue {}: ack journal not compacted: {}", cfg_.name, e.what());
    open_ack_journal();  // the file may have been replaced before the error
    return;
  }
  open_ack_journal();
  ack_dirty_ = false;
}

void Queue::flush() {
  std::lock_guard lk(mu_);
  if (store_) store_->flush();
  if (ack_fd_ >= 0) ::fdatasync(ack_fd_);
  ack_dirty_ = false;
}

void Queue::capture_settled(storage::Capture& c) const {
  std::lock_guard lk(mu_);
  if (store_ && ack_fd_ >= 0) c.file(dir_ / "acks.wal", ack_pos_);
}

void Queue::capture_messages(storage::Capture& c) const {
  std::lock_guard lk(mu_);
  if (store_) store_->capture(c);
}

std::size_t Queue::rewrite_segments(const std::function<void(std::size_t)>& pace, std::stop_token st) {
  std::unique_lock lk(mu_);
  if (!store_ || destroying_) return 0;
  rewriting_ = true;
  lk.unlock();
  std::size_t n = 0;
  try {
    while (!st.stop_requested() && store_->rewrite_segment({true, storage::Codec::none, [&](std::size_t bytes) {
      if (destroying_) throw std::runtime_error("the queue is being deleted");
      if (pace) pace(bytes);
    }})) ++n;
  } catch (const std::exception& e) {
    if (!st.stop_requested() && !destroying_) log::error("queue {}: writing a segment again failed, it stays as it is: {}", name_, e.what());
  }
  lk.lock();
  rewriting_ = false;
  lk.unlock();
  pub_cv_.notify_all();
  return n;
}

void Queue::destroy() {
  destroying_ = true;
  std::unique_lock lk(mu_);
  pub_cv_.wait(lk, [&] { return publishing_ == 0 && !rewriting_; });  // no append may outlive the store
  if (ack_sync_) ack_sync_->set_fd(-1);
  if (ack_fd_ >= 0) ::close(ack_fd_), ack_fd_ = -1;
  if (store_) store_->destroy(), store_.reset();
  if (adm_) {
    Admission::release(adm_->tasks, entries_.size() + backlog_n_);
    Admission::release(adm_->workers, consumers_.size());
    adm_.reset();
  }
  if (meter_) meter_->queued.fetch_sub(static_cast<std::int64_t>(memory_), std::memory_order_relaxed);
  memory_ = 0;
  entries_.clear();
  ready_.clear();
  timers_.clear();
  leases_.clear();
  consumers_.clear();
  std::error_code ec;
  std::filesystem::remove_all(dir_, ec);
}

bool Queue::idle_expired(std::int64_t now) const {
  std::lock_guard lk(mu_);
  return cfg_.expires_ms && consumers_.empty() && now - last_activity_ > cfg_.expires_ms;
}

bool Queue::auto_delete_due() const {
  std::lock_guard lk(mu_);
  return cfg_.auto_delete && had_consumer_ && consumers_.empty();
}

QueueConfig Queue::config() const {
  std::lock_guard lk(mu_);
  return cfg_;
}

Result<void> Queue::check_update(const QueueConfig& next) const {
  std::lock_guard lk(mu_);
  return check_update_locked(next);
}

Result<void> Queue::check_update_locked(const QueueConfig& next) const {
  if (next.name != cfg_.name || next.durable != cfg_.durable || next.lazy != cfg_.lazy || (next.replicas > 1) != (cfg_.replicas > 1))
    return err(Errc::invalid_argument, "name, durable, lazy and replicas cannot change");
  if (next.max_priority != cfg_.max_priority) return err(Errc::invalid_argument, "max_priority cannot change");
  if (next.shards != cfg_.shards || next.shard_of != cfg_.shard_of) return err(Errc::invalid_argument, "shards cannot change");
  if (!Backoffs::instance().create(next.backoff, next.backoff_params)) return err(Errc::invalid_argument, "unknown backoff policy: " + next.backoff);
  if (!Dispatchers::instance().create(next.dispatch, next.dispatch_params)) return err(Errc::invalid_argument, "unknown dispatch policy: " + next.dispatch);
  return {};
}

Result<void> Queue::update(const QueueConfig& next) {
  std::lock_guard lk(mu_);
  if (auto r = check_update_locked(next); !r) return r;
  backoff_ = Backoffs::instance().create(next.backoff, next.backoff_params);
  dispatcher_ = Dispatchers::instance().create(next.dispatch, next.dispatch_params);
  dedup_.configure(next.dedup_window_ms, 0);
  cfg_ = next;
  return {};
}

std::size_t Queue::depth() const {
  std::lock_guard lk(mu_);
  return ready_n_ + delayed_n_ + backlog_n_;
}

json::object Queue::info() const {
  std::lock_guard lk(mu_);
  json::object o;
  o["config"] = cfg_.to_json();
  o["ready"] = ready_n_ + backlog_n_;  // includes messages waiting on disk (lazy window)
  o["delayed"] = delayed_n_;
  o["unacked"] = inflight_n_;
  o["dead_letters_waiting"] = dead_.size() + loose_.size();  // for their target
  o["bytes"] = bytes_ + backlog_bytes_;
  o["in_memory"] = entries_.size();
  o["on_disk_backlog"] = backlog_n_;
  o["consumers"] = consumers_.size();
  std::uint64_t prefetch_total = 0;
  bool unbounded = consumers_.empty();
  for (auto& c : consumers_) {
    if (!c.prefetch) unbounded = true;
    prefetch_total += c.prefetch;
  }
  o["prefetch_total"] = unbounded ? 0 : prefetch_total;  // 0 = unbounded / no consumers
  o["avg_processing_ms"] = proc_samples_ ? proc_avg_us_ / 1000.0 : 0.0;
  o["published"] = published_;
  o["delivered"] = delivered_;
  o["acked"] = acked_;
  o["redelivered"] = redelivered_;
  o["dead_lettered"] = dead_lettered_;
  o["expired"] = expired_;
  o["dropped"] = dropped_;
  o["duplicates"] = duplicates_;
  json::object reasons;
  for (auto& [k, v] : dead_reasons_) reasons[k] = v;
  o["removal_reasons"] = std::move(reasons);
  o["cancelled"] = cancelled_n_;
  o["oldest_ready_age_ms"] = [&] {
    std::int64_t oldest = 0;
    for (auto& [_, set] : ready_)
      if (!set.empty())
        if (auto e = entries_.find(*set.begin()); e != entries_.end() && e->second.enqueued_at)
          oldest = std::max(oldest, now_ms() - e->second.enqueued_at);
    return oldest;
  }();
  return o;
}

std::int64_t Queue::oldest_ready_age_ms() const {
  std::lock_guard lk(mu_);
  std::int64_t oldest = 0;
  for (auto& [_, set] : ready_)
    if (!set.empty())
      if (auto e = entries_.find(*set.begin()); e != entries_.end() && e->second.enqueued_at)
        oldest = std::max(oldest, now_ms() - e->second.enqueued_at);
  return oldest;
}

json::array Queue::consumers_info() const {
  std::lock_guard lk(mu_);
  json::array a;
  auto describe = [&](const Consumer& c, bool removed) {
    std::string state;
    if (removed) state = "disconnected";
    else if (c.paused) state = "paused";
    else if (c.timeouts + c.nacked >= 5 && (c.timeouts + c.nacked) * 2 > c.delivered) state = "failing";
    else if (credit_locked(c) && c.in_flight >= credit_locked(c)) state = "busy";
    else if (c.in_flight > 0) state = "active";
    else state = "idle";
    return json::object{{"queue", cfg_.name},          {"consumer_id", c.id},          {"connection_id", c.owner},
                        {"prefetch", c.prefetch},      {"in_flight", c.in_flight},     {"delivered", c.delivered},
                        {"prefetch_effective", credit_locked(c)},
                        {"acked", c.acked},            {"nacked", c.nacked},           {"timeouts", c.timeouts},
                        {"created_at", c.created_at},  {"last_delivery_at", c.last_delivery_at},
                        {"last_ack_at", c.last_ack_at}, {"removed_at", c.removed_at},  {"state", state}};
  };
  for (auto& c : consumers_) a.push_back(describe(c, false));
  for (auto& c : removed_consumers_) a.push_back(describe(c, true));
  return a;
}

// ------------------------------------------------------------------ replication
void Queue::set_replicated(RemovedFn on_removed, RetryFn on_retry, std::function<bool()> leads) {
  std::lock_guard lk(mu_);
  on_removed_ = std::move(on_removed);
  on_retry_ = std::move(on_retry);
  leads_ = std::move(leads);
  replicated_ = true;
}

bool Queue::replicated() const {
  return replicated_;
}

std::vector<Message> Queue::read_stored(std::uint64_t from, std::size_t max) const {
  std::lock_guard lk(mu_);
  if (!store_) return {};
  return store_->read(std::max(from, store_->start_offset()), max, 16 << 20);
}

std::uint64_t Queue::next_seq() const {
  std::lock_guard lk(mu_);
  return next_seq_;
}

std::vector<std::optional<Result<std::uint64_t>>> Queue::prepare_replicated(std::vector<Message>& ms, bool committed) {
  std::vector<std::optional<Result<std::uint64_t>>> out(ms.size());
  std::lock_guard lk(mu_);
  auto now = now_ms();
  last_activity_ = now;
  std::unordered_set<std::string> batch_ids;
  std::uint64_t pending_n = 0, pending_bytes = 0;
  for (std::size_t i = 0; i < ms.size(); ++i) {
    auto& m = ms[i];
    if (!m.msg_id.empty() && dedup_.enabled()) {
      if (auto hit = dedup_.check(m.msg_id, now)) {
        ++duplicates_;
        out[i] = hit->offset;
        continue;
      }
      if (!batch_ids.insert(m.msg_id).second) {
        ++duplicates_;
        out[i] = err(Errc::already_exists, "duplicate message id within the batch");
        continue;
      }
    }
    if (auto v = validate_message(schemas_.get(), cfg_.schema_subject, m); !v && !committed) {
      out[i] = std::unexpected(v.error());
      continue;
    }
    auto sz = m.approx_bytes();
    // Replicated queues refuse when full (overflow=reject_publish): dropping or
    // dead-lettering would have to be decided identically on every node.
    if (!committed && ((cfg_.max_length && ready_n_ + delayed_n_ + backlog_n_ + pending_n >= cfg_.max_length) ||
                       (cfg_.max_length_bytes && bytes_ + backlog_bytes_ + pending_bytes + sz > cfg_.max_length_bytes))) {
      out[i] = err(Errc::rejected, "queue is full");
      continue;
    }
    if (cfg_.message_ttl_ms && !m.expires_at_ms) m.expires_at_ms = now + cfg_.message_ttl_ms;
    m.priority = std::min(m.priority, cfg_.max_priority);
    if (!m.timestamp_ms) m.timestamp_ms = now;
    ++pending_n;
    pending_bytes += sz;
  }
  return out;
}

std::uint64_t Queue::apply_publish(std::vector<Message> ms, std::span<const storage::PayloadAt> at) {
  Effects fx;
  std::uint64_t first;
  {
    std::lock_guard lk(mu_);
    first = next_seq_;
    if (ms.empty()) return first;
    auto now = now_ms();
    if (store_) at.empty() ? store_->append(std::span<Message>(ms)) : store_->append_placed(ms, at);
    else
      for (auto& m : ms) m.offset = next_seq_++;
    if (adm_) adm_->tasks.fetch_add(ms.size(), std::memory_order_relaxed);
    first = ms.front().offset;
    for (auto& m : ms) {
      auto seq = m.offset;
      next_seq_ = std::max(next_seq_, seq + 1);
      if (!m.msg_id.empty()) dedup_.record(m.msg_id, 0, seq, m.timestamp_ms ? m.timestamp_ms : now);
      ++published_;
      auto sz = m.approx_bytes();
      if (backlog_n_ || entries_.size() >= window_limit()) {
        ++backlog_n_;
        backlog_bytes_ += sz;
        continue;
      }
      index_locked(m, sz, m.timestamp_ms ? m.timestamp_ms : now, now);
      read_pos_ = seq + 1;
    }
    dispatch_locked(fx, now);
  }
  run_effects(fx);
  return first;
}

void Queue::apply_settle(std::span<const std::uint64_t> seqs) {
  Effects fx;
  {
    std::lock_guard lk(mu_);
    journal_batch_ = true;
    for (auto seq : seqs) {
      if (entries_.contains(seq)) {
        remove_locked(seq, nullptr, nullptr);
        ++acked_;
      } else if (backlog_n_ && seq >= read_pos_ && seq < next_seq_ && !skip_.contains(seq)) {
        auto r = skip_ranges_.upper_bound(seq);
        if (r != skip_ranges_.begin() && std::prev(r)->second > seq) continue;  // settled already
        skip_.insert(seq);
        --backlog_n_;
        journal_remove_locked(seq);
        if (adm_) Admission::release(adm_->tasks);
        ++acked_;
      }
    }
    flush_journal_locked();
    dispatch_locked(fx, now_ms());
  }
  run_effects(fx);
}

Queue::Purge Queue::begin_purge() {
  std::lock_guard lk(mu_);
  ++purging_;
  Purge p{next_seq_, {}};
  for (auto& [seq, e] : entries_)
    if (e.state == State::inflight || e.state == State::dead) p.keep.push_back(seq);
  std::sort(p.keep.begin(), p.keep.end());
  return p;
}

void Queue::end_purge() {
  Effects fx;
  {
    std::lock_guard lk(mu_);
    if (--purging_ == 0) dispatch_locked(fx, now_ms());
  }
  run_effects(fx);
}

// Settles the disk backlog in [from, to), which lies between read_pos_ and next_seq_, with
// one journal record. Returns how many jobs that were.
std::uint64_t Queue::skip_backlog_locked(std::uint64_t from, std::uint64_t to) {
  if (from >= to) return 0;
  auto n = to - from;
  auto a = skip_.lower_bound(from), b = skip_.lower_bound(to);
  n -= static_cast<std::uint64_t>(std::distance(a, b));
  skip_.erase(a, b);
  auto lo = from, hi = to;
  auto r = skip_ranges_.upper_bound(from);
  if (r != skip_ranges_.begin() && std::prev(r)->second >= from) --r;
  while (r != skip_ranges_.end() && r->first <= to) {  // one range with those it meets
    auto x = std::max(r->first, from), y = std::min(r->second, to);
    if (y > x) n -= std::min(n, y - x);
    lo = std::min(lo, r->first);
    hi = std::max(hi, r->second);
    r = skip_ranges_.erase(r);
  }
  skip_ranges_[lo] = hi;
  std::erase_if(pending_retry_, [&](auto& kv) { return kv.first >= from && kv.first < to; });
  journal_range_locked(from, to);
  return n;
}

std::size_t Queue::apply_purge(const Purge& p) {
  Effects fx;
  std::size_t n = 0;
  {
    std::lock_guard lk(mu_);
    journal_batch_ = true;
    std::vector<std::uint64_t> gone;
    for (auto& [seq, _] : entries_)
      if (seq < p.upto && !std::binary_search(p.keep.begin(), p.keep.end(), seq)) gone.push_back(seq);
    for (auto seq : gone) remove_locked(seq, nullptr, nullptr);
    std::erase_if(ready_, [](auto& kv) { return kv.second.empty(); });
    n = gone.size();
    if (auto to = std::min(p.upto, next_seq_); backlog_n_ && read_pos_ < to) {
      // What the leader keeps in memory may still be on disk only here.
      std::uint64_t settled = 0, from = read_pos_;
      for (auto k = std::lower_bound(p.keep.begin(), p.keep.end(), read_pos_); k != p.keep.end() && *k < to; ++k) {
        settled += skip_backlog_locked(from, *k);
        from = *k + 1;
      }
      settled = std::min(settled + skip_backlog_locked(from, to), backlog_n_);
      if (adm_) Admission::release(adm_->tasks, settled);
      auto left = backlog_n_ - settled;
      // The sizes of single jobs are only known on disk: an estimate until it is read.
      backlog_bytes_ = static_cast<std::uint64_t>(static_cast<double>(backlog_bytes_) * static_cast<double>(left) / static_cast<double>(backlog_n_));
      backlog_n_ = left;
      n += settled;
      if (!backlog_n_) {
        backlog_bytes_ = 0;
        read_pos_ = next_seq_;
        skip_.clear();
        skip_ranges_.clear();
        pending_retry_.clear();
      }
    }
    flush_journal_locked();
    last_activity_ = now_ms();
    dispatch_locked(fx, last_activity_);
  }
  run_effects(fx);
  return n;
}

std::pair<std::uint64_t, std::vector<Message>> Queue::export_state() const {
  std::lock_guard lk(mu_);
  std::vector<std::uint64_t> seqs;
  seqs.reserve(entries_.size());
  for (auto& [seq, _] : entries_) seqs.push_back(seq);
  std::sort(seqs.begin(), seqs.end());
  std::vector<Message> out;
  out.reserve(seqs.size() + backlog_n_);
  for (auto seq : seqs) {
    auto m = load_locked(entries_.at(seq));
    m.offset = seq;
    out.push_back(std::move(m));
  }
  if (backlog_n_ && store_) {
    for (auto off = read_pos_; off < next_seq_;) {
      auto batch = store_->read(off, 4096, 16 << 20);
      if (batch.empty()) break;
      for (auto& m : batch) {
        off = m.offset + 1;
        if (skip_.contains(m.offset)) continue;
        auto r = skip_ranges_.upper_bound(m.offset);
        if (r != skip_ranges_.begin() && std::prev(r)->second > m.offset) continue;
        out.push_back(std::move(m));
      }
    }
  }
  return {next_seq_, std::move(out)};
}

void Queue::import_state(std::uint64_t next, std::vector<Message> unsettled) {
  std::vector<ChunkItem> items;
  items.reserve(unsettled.size());
  for (auto& m : unsettled) {
    auto seq = m.offset;
    items.push_back({seq, 0, std::move(m)});
  }
  import_range(0, next, std::move(items));
}

std::uint64_t Queue::first_seq() const {
  std::lock_guard lk(mu_);
  return store_ ? store_->start_offset() : 0;
}

Queue::Chunk Queue::export_range(std::uint64_t from, std::uint64_t until, std::uint64_t have_until, std::size_t max_bytes,
                                 std::size_t max_items) const {
  std::lock_guard lk(mu_);
  Chunk c;
  auto to = std::min(until, next_seq_);
  if (!store_ || from >= to) {
    c.to = std::max(from, to);
    return c;
  }
  auto start = store_->start_offset();
  if (from < start) {  // below the stored range everything is settled
    c.to = std::min(start, to);
    return c;
  }
  auto in_backlog = [&](std::uint64_t seq) {
    if (!backlog_n_ || seq < read_pos_ || seq >= next_seq_ || skip_.contains(seq)) return false;
    auto r = skip_ranges_.upper_bound(seq);
    return r == skip_ranges_.begin() || std::prev(r)->second <= seq;
  };
  auto retry_of = [&](std::uint64_t seq) -> std::uint32_t {
    if (auto it = pending_retry_.find(seq); it != pending_retry_.end()) return it->second.first;
    return 0;
  };
  auto pos = from;
  // sequences the receiver already stores: unsettled ones and retry counts only
  constexpr std::uint64_t kMaxScan = 1'000'000;
  auto known_end = std::min(to, std::max(from, have_until));
  for (std::uint64_t scanned = 0; pos < known_end && c.items.size() < max_items && scanned < kMaxScan; ++pos, ++scanned) {
    if (auto it = entries_.find(pos); it != entries_.end()) c.items.push_back({pos, it->second.deliveries, std::nullopt});
    else if (in_backlog(pos)) c.items.push_back({pos, retry_of(pos), std::nullopt});
  }
  // sequences the receiver lacks: payloads from the store
  std::size_t bytes = 0;
  while (pos >= known_end && pos < to && c.items.size() < max_items && bytes < max_bytes) {
    auto batch = store_->read(pos, std::min<std::size_t>(4096, max_items - c.items.size()), max_bytes - bytes);
    if (batch.empty()) {
      pos = to;
      break;
    }
    for (auto& m : batch) {
      if (m.offset >= to) break;
      pos = m.offset + 1;
      std::uint32_t d = 0;
      bool live = false;
      if (auto it = entries_.find(m.offset); it != entries_.end()) live = true, d = it->second.deliveries;
      else if (in_backlog(m.offset)) live = true, d = retry_of(m.offset);
      if (!live) continue;
      bytes += m.approx_bytes();
      auto seq = m.offset;
      c.items.push_back({seq, d, std::move(m)});
      if (c.items.size() >= max_items || bytes >= max_bytes) break;
    }
  }
  c.to = std::min(pos, to);
  return c;
}

void Queue::import_range(std::uint64_t from, std::uint64_t to, std::vector<ChunkItem> items) {
  Effects fx;
  {
    std::lock_guard lk(mu_);
    auto now = now_ms();
    std::unordered_map<std::uint64_t, ChunkItem*> listed;
    listed.reserve(items.size());
    for (auto& it : items) listed.emplace(it.seq, &it);
    auto hi = std::min(to, next_seq_);
    // 1. settle what this copy holds in [from, hi) and the chunk does not list
    std::vector<std::uint64_t> gone;
    if (hi > from && hi - from < entries_.size()) {
      for (auto seq = from; seq < hi; ++seq)
        if (entries_.contains(seq) && !listed.contains(seq)) gone.push_back(seq);
    } else {
      for (auto& [seq, _] : entries_)
        if (seq >= from && seq < hi && !listed.contains(seq)) gone.push_back(seq);
    }
    journal_batch_ = true;
    for (auto seq : gone) remove_locked(seq, nullptr, nullptr);
    if (backlog_n_)
      for (auto seq = std::max(from, read_pos_); seq < hi; ++seq) {
        if (listed.contains(seq) || skip_.contains(seq)) continue;
        auto r = skip_ranges_.upper_bound(seq);
        if (r != skip_ranges_.begin() && std::prev(r)->second > seq) {
          seq = std::prev(r)->second - 1;
          continue;
        }
        skip_.insert(seq);
        if (backlog_n_) --backlog_n_;
        journal_remove_locked(seq);
        if (adm_) Admission::release(adm_->tasks);
      }
    // 2. retry counts of what this copy already stores
    for (auto& it : items) {
      if (it.seq >= next_seq_ || !it.deliveries) continue;
      if (auto e = entries_.find(it.seq); e != entries_.end()) {
        if (e->second.deliveries < it.deliveries) {
          e->second.deliveries = it.deliveries;
          journal_retry_locked(e->second, 0);
        }
      } else {
        pending_retry_[it.seq] = {it.deliveries, 0};
        journal_append_locked(retry_record(it.seq, it.deliveries, 0));
      }
    }
    flush_journal_locked();
    // 3. what this copy is missing: appended in sequence order, settled gaps as tombstones
    if (store_ && from <= next_seq_ && next_seq_ < to) {
      std::vector<Message> chunk;
      std::uint64_t tomb_from = next_seq_;
      bool in_tomb = false;
      auto flush = [&] {
        if (chunk.empty()) return;
        store_->append(std::span<Message>(chunk));
        for (auto& m : chunk) {
          next_seq_ = std::max(next_seq_, m.offset + 1);
          if (m.payload.empty() && m.headers.size() == 1 && m.headers[0].first == "x-rstratix-tombstone") {
            // settled: below the window it only moves the read position; in the disk
            // backlog, refill must skip it (merged into ranges)
            if (!backlog_n_) {
              read_pos_ = m.offset + 1;
            } else if (!skip_ranges_.empty() && skip_ranges_.rbegin()->second == m.offset) {
              skip_ranges_.rbegin()->second = m.offset + 1;
            } else {
              skip_ranges_[m.offset] = m.offset + 1;
            }
            continue;
          }
          if (adm_) adm_->tasks.fetch_add(1, std::memory_order_relaxed);
          if (!m.msg_id.empty()) dedup_.record(m.msg_id, 0, m.offset, m.timestamp_ms ? m.timestamp_ms : now);
          if (auto it = listed.find(m.offset); it != listed.end() && it->second->deliveries) {
            pending_retry_[m.offset] = {it->second->deliveries, 0};
            journal_append_locked(retry_record(m.offset, it->second->deliveries, 0));
          }
          auto sz = m.approx_bytes();
          if (backlog_n_ || entries_.size() >= window_limit()) {
            ++backlog_n_;
            backlog_bytes_ += sz;
            continue;
          }
          index_locked(m, sz, m.timestamp_ms ? m.timestamp_ms : now, now);
          read_pos_ = m.offset + 1;
        }
        chunk.clear();
      };
      for (auto seq = next_seq_; seq < to; ++seq) {
        auto it = listed.find(seq);
        if (it != listed.end() && it->second->msg) {
          if (in_tomb) journal_range_locked(tomb_from, seq), in_tomb = false;
          chunk.push_back(std::move(*it->second->msg));
        } else {
          if (!in_tomb) tomb_from = seq, in_tomb = true;
          Message t;
          t.headers.emplace_back("x-rstratix-tombstone", "1");
          chunk.push_back(std::move(t));
        }
        if (chunk.size() >= 4096) flush();
      }
      flush();
      if (in_tomb) journal_range_locked(tomb_from, to);
      if (!backlog_n_) read_pos_ = next_seq_;
    }
    dispatch_locked(fx, now);
  }
  run_effects(fx);
}

void Queue::apply_retry(const Retry& r) {
  std::lock_guard lk(mu_);
  auto now = now_ms();
  if (auto it = entries_.find(r.seq); it != entries_.end()) {
    auto& e = it->second;
    if (e.deliveries >= r.deliveries) return;  // the leader's own requeue, or older news
    e.deliveries = r.deliveries;
    journal_retry_locked(e, r.deliver_at);
    if (e.state == State::ready && r.deliver_at > now) {
      clear_state_locked(e);
      make_delayed_locked(e, r.deliver_at);
    }
  } else if (backlog_n_ && r.seq >= read_pos_ && r.seq < next_seq_) {
    auto& pr = pending_retry_[r.seq];
    if (pr.first >= r.deliveries) return;
    pr = {r.deliveries, r.deliver_at};
    journal_append_locked(retry_record(r.seq, r.deliveries, r.deliver_at));
  }
}

}  // namespace rstratix
