#include "rstratix/broker/queue.hpp"

#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <cstring>
#include <format>
#include <unordered_set>

#include "rstratix/broker/subject.hpp"
#include "rstratix/common/bytes.hpp"
#include "rstratix/common/clock.hpp"
#include "rstratix/common/crc32c.hpp"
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
  adm_->tasks.fetch_add(entries_.size(), std::memory_order_relaxed);  // recovered messages
  adm_->workers.fetch_add(consumers_.size(), std::memory_order_relaxed);
}

Queue::~Queue() {
  if (adm_) {
    Admission::release(adm_->tasks, entries_.size());
    Admission::release(adm_->workers, consumers_.size());
  }
  if (ack_fd_ >= 0) {
    ::fdatasync(ack_fd_);
    if (ack_sync_) ack_sync_->set_fd(-1);
    ::close(ack_fd_);
  }
}

void Queue::open_ack_journal() {
  if (ack_fd_ >= 0) ::close(ack_fd_);
  auto p = dir_ / "acks.wal";
  ack_fd_ = ::open(p.c_str(), O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
  if (ack_fd_ < 0) throw std::system_error(errno, std::generic_category(), "open " + p.string());
  if (!ack_sync_) ack_sync_ = std::make_shared<storage::SyncHandle>(p.string());
  ack_sync_->set_fd(ack_fd_);
}

// Ack journal record: [u64 seq][u32 crc32c(seq)]
void Queue::recover() {
  std::unordered_set<std::uint64_t> removed;
  auto p = dir_ / "acks.wal";
  std::string data;
  if (int fd = ::open(p.c_str(), O_RDONLY | O_CLOEXEC); fd >= 0) {
    char buf[1 << 16];
    for (ssize_t r; (r = ::read(fd, buf, sizeof buf)) > 0;) data.append(buf, static_cast<std::size_t>(r));
    ::close(fd);
  }
  // Records: removal = [u64 seq][u32 crc]; floor = [u64 floor|kFloorBits][u32 crc]; retry = [u64 seq|kRetryBit][u32 deliveries]
  // [i64 deliver_at_ms][u32 crc]. A retry record carries the delivery count across restarts,
  // so max_deliveries and backoff still apply to a message that keeps failing.
  std::unordered_map<std::uint64_t, std::pair<std::uint32_t, std::int64_t>> retries;
  std::uint64_t floor = 0;  // everything below was settled before the last compaction
  std::size_t pos = 0;
  while (pos + 12 <= data.size()) {
    Reader r(std::string_view(data).substr(pos));
    auto word = r.fixed<std::uint64_t>();
    if ((word & kFloorBits) == kFloorBits) {
      if (crc32c(0, data.data() + pos, 8) != r.fixed<std::uint32_t>()) break;
      floor = std::max(floor, word & ~kFloorBits);
      pos += 12;
    } else if (word & kRetryBit) {
      if (pos + kRetryRecord > data.size()) break;
      auto deliveries = r.fixed<std::uint32_t>();
      auto at = r.fixed<std::int64_t>();
      if (crc32c(0, data.data() + pos, kRetryRecord - 4) != r.fixed<std::uint32_t>()) break;
      retries[word & ~kRetryBit] = {deliveries, at};
      pos += kRetryRecord;
    } else {
      if (crc32c(0, data.data() + pos, 8) != r.fixed<std::uint32_t>()) break;
      removed.insert(word);
      pos += 12;
    }
  }
  if (pos != data.size()) {
    log::emit(log::Level::warn, "storage", "queue ack journal recovery: truncating corrupt tail",
              {{"queue", cfg_.name}, {"bytes", std::to_string(data.size() - pos)}});
    if (::truncate(p.c_str(), static_cast<off_t>(pos)) != 0)
      throw std::system_error(errno, std::generic_category(), "truncate ack journal");
  }
  open_ack_journal();

  // compact() moves the store's start only logically (whole segments are deleted later);
  // the journal's floor record restores it, so settled messages below it stay settled.
  if (floor > store_->start_offset()) store_->truncate_prefix(std::min(floor, store_->end_offset()));
  auto now = now_ms();
  std::size_t restored = 0;
  for (auto off = store_->start_offset(); off < store_->end_offset();) {
    auto batch = store_->read(off, 4096, 16 << 20);
    if (batch.empty()) break;
    for (auto& m : batch) {
      off = m.offset + 1;
      if (m.offset < floor || removed.contains(m.offset)) continue;
      Entry e;
      e.seq = m.offset;
      e.prio = std::min(m.priority, cfg_.max_priority);
      e.expires_at = m.expires_at_ms;
      e.bytes = m.approx_bytes();
      e.timer = timers_.end();
      e.enqueued_at = m.timestamp_ms;
      auto deliver_at = m.deliver_at_ms;
      if (auto rt = retries.find(m.offset); rt != retries.end()) {
        e.deliveries = rt->second.first;
        deliver_at = std::max(deliver_at, rt->second.second);
      }
      if (!m.msg_id.empty()) dedup_.record(m.msg_id, 0, m.offset, m.timestamp_ms);
      if (!cfg_.lazy) e.msg = std::make_shared<Message>(std::move(m));
      auto [it, _] = entries_.emplace(e.seq, std::move(e));
      bytes_ += it->second.bytes;
      if (deliver_at > now) make_delayed_locked(it->second, deliver_at);
      else make_ready_locked(it->second);
      ++restored;
    }
  }
  next_seq_ = store_->end_offset();
  if (restored) log::emit(log::Level::info, "recovery", "queue recovered unacknowledged messages", {{"queue", cfg_.name}, {"messages", std::to_string(restored)}});
}

void Queue::set_dead_letter(DeadLetterFn fn) {
  std::lock_guard lk(mu_);
  dead_letter_ = std::move(fn);
}

// ------------------------------------------------------------------ state helpers
void Queue::make_ready_locked(Entry& e) {
  e.state = State::ready;
  e.timer = timers_.end();
  ready_[e.prio].insert(e.seq);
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
    case State::none: break;
  }
  e.timer = timers_.end();
  e.state = State::none;
}

std::shared_ptr<const Message> Queue::load_shared_locked(const Entry& e) const {
  if (e.msg) return e.msg;  // shared with the queue's entry: no copy
  return std::make_shared<const Message>(load_locked(e));
}

Message Queue::load_locked(const Entry& e) const {
  if (e.msg) return *e.msg;
  auto v = store_->read(e.seq, 1, 1);
  if (v.empty() || v[0].offset != e.seq) throw std::runtime_error(std::format("queue {}: message {} missing from store", cfg_.name, e.seq));
  return std::move(v[0]);
}

void Queue::flush_journal_locked() {
  if (journal_buf_.empty() || ack_fd_ < 0) return;
  if (::write(ack_fd_, journal_buf_.data(), journal_buf_.size()) != static_cast<ssize_t>(journal_buf_.size()))
    log::error("queue {}: ack journal write failed: {}", cfg_.name, std::strerror(errno));
  journal_buf_.clear();
}

void Queue::journal_remove_locked(std::uint64_t seq) {
  if (ack_fd_ < 0) return;
  std::string rec;
  Writer w(rec);
  w.fixed(seq);
  w.fixed(crc32c(0, rec.data(), 8));
  journal_append_locked(rec);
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
  if (journal_batch_ && defaults_.fsync != FsyncPolicy::always) {
    // fsync=always writes immediately: a sync ticket must never precede its data.
    journal_buf_ += rec;  // written once by flush_journal_locked() (batch acks)
  } else if (::write(ack_fd_, rec.data(), rec.size()) != static_cast<ssize_t>(rec.size())) {
    log::error("queue {}: ack journal write failed: {}", cfg_.name, std::strerror(errno));
  }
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
      auto m = load_locked(e);
      m.headers.emplace_back("x-death-reason", reason);
      m.headers.emplace_back("x-death-queue", cfg_.name);
      m.headers.emplace_back("x-delivery-count", std::to_string(e.deliveries));
      m.deliver_at_ms = 0;
      m.expires_at_ms = 0;
      fx->dead.emplace_back(std::move(m), reason);
    } catch (const std::exception& ex) {
      log::error("{}", ex.what());
    }
  }
  bytes_ -= std::min<std::uint64_t>(bytes_, e.bytes);
  journal_remove_locked(seq);
  entries_.erase(it);
  if (adm_) Admission::release(adm_->tasks);
}

Queue::Consumer* Queue::consumer_locked(std::uint64_t id) {
  for (auto& c : consumers_)
    if (c.id == id) return &c;
  return nullptr;
}

void Queue::credit_ack_locked(const Entry& e, bool ok, bool timeout) {
  if (ok && e.delivered_at_us) {
    auto us = static_cast<double>(std::max<std::int64_t>(0, mono_us() - e.delivered_at_us));
    m_processing.observe_us(static_cast<std::uint64_t>(us));
    proc_avg_us_ = proc_samples_ ? proc_avg_us_ * 0.9 + us * 0.1 : us;  // per-queue moving average (consumer scaling)
    ++proc_samples_;
  }
  if (ok) m_acked.inc();
  else if (timeout) m_timeouts.inc();
  else m_nacked.inc();
  if (auto* c = consumer_locked(e.consumer)) {
    if (ok) ++c->acked, c->last_ack_at = now_ms();
    else if (timeout) ++c->timeouts;
    else ++c->nacked;
  }
}

void Queue::requeue_locked(Entry& e, Effects& fx, std::int64_t delay_ms, std::int64_t now) {
  clear_state_locked(e);
  if (cfg_.max_deliveries && e.deliveries >= cfg_.max_deliveries) {
    ++dead_lettered_;
    remove_locked(e.seq, &fx, "max_deliveries");
    return;
  }
  auto d = delay_ms >= 0 ? delay_ms : backoff_->delay_ms(std::max<std::uint32_t>(1, e.deliveries));
  if (e.deliveries) journal_retry_locked(e, d > 0 ? now + d : 0);
  if (d > 0) make_delayed_locked(e, now + d);
  else make_ready_locked(e);
}

void Queue::run_effects(Effects& fx) {
  for (auto& [fn, d] : fx.deliveries) {
    try {
      fn(std::move(d));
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
    if (dl)
      for (auto& [m, reason] : fx.dead) dl(cfg, std::move(m), reason);
  }
}

// ------------------------------------------------------------------ dispatch
void Queue::dispatch_locked(Effects& fx, std::int64_t now) {
  if (consumers_.empty() || ready_n_ == 0) return;
  std::vector<ConsumerView> views;
  views.reserve(consumers_.size());
  for (auto& c : consumers_) views.push_back({c.id, c.in_flight, c.prefetch});
  auto any_credit = [&] {
    for (auto& v : views)
      if (v.has_credit()) return true;
    return false;
  };
  std::size_t skipped = 0;
  for (auto& [prio, set] : ready_) {
    for (auto it = set.begin(); it != set.end();) {
      if (!any_credit()) return;
      if (cfg_.dispatch_scan_limit && skipped >= cfg_.dispatch_scan_limit) return;
      auto seq = *it;
      auto& e = entries_.at(seq);
      if (e.expires_at && e.expires_at <= now) {
        ++it;
        ++expired_;
        remove_locked(seq, &fx, "expired");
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
      e.state = State::inflight;
      e.consumer = c.id;
      e.owner = c.owner;
      ++e.deliveries;
      if (e.deliveries > 1) ++redelivered_;
      ++c.in_flight;
      ++views[static_cast<std::size_t>(idx)].in_flight;
      ++inflight_n_;
      e.timer = cfg_.ack_wait_ms > 0 ? timers_.emplace(now + cfg_.ack_wait_ms, seq) : timers_.end();
      e.delivered_at_us = mono_us();
      ++delivered_;
      ++c.delivered;
      c.last_delivery_at = now;
      m_consumed.inc();
      if (msgp->timestamp_ms && now >= msgp->timestamp_ms) m_delivery_latency.observe_us(static_cast<std::uint64_t>(now - msgp->timestamp_ms) * 1000);
      fx.deliveries.emplace_back(c.fn, Delivery{cfg_.name, seq, c.id, e.deliveries, e.deliveries > 1, Message{}, std::move(msgp)});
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
  {
    std::lock_guard lk(mu_);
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
      auto sz = m.approx_bytes();
      auto over = [&] {
        return (cfg_.max_length && ready_n_ + delayed_n_ + pending_n >= cfg_.max_length) ||
               (cfg_.max_length_bytes && bytes_ + pending_bytes + sz > cfg_.max_length_bytes);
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
        while (over() && ready_n_ > 0) {
          for (auto& [_, set] : ready_)
            if (!set.empty()) {
              ++dropped_;
              remove_locked(*set.begin(), &fx, "maxlen");
              break;
            }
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
      batch.reserve(accepted.size());
      for (auto i : accepted) batch.push_back(std::move(ms[i]));
      bool stored = true;
      try {
        if (store_) store_->append(std::span<Message>(batch));  // one write for the whole batch
        else
          for (auto& m : batch) m.offset = next_seq_++;
      } catch (const std::exception& e) {
        stored = false;
        if (adm_) Admission::release(adm_->tasks, accepted.size());
        for (auto i : accepted) results[i] = err(Errc::internal, std::string("queue append failed: ") + e.what());
      }
      if (stored) {
        for (std::size_t k = 0; k < batch.size(); ++k) {
          auto& m = batch[k];
          auto seq = m.offset;
          next_seq_ = std::max(next_seq_, seq + 1);
          if (!m.msg_id.empty()) dedup_.record(m.msg_id, 0, seq, now);
          Entry e;
          e.seq = seq;
          e.prio = m.priority;
          e.expires_at = m.expires_at_ms;
          e.bytes = sizes[accepted[k]];
          e.timer = timers_.end();
          e.enqueued_at = now;
          auto deliver_at = m.deliver_at_ms;
          if (!cfg_.lazy) e.msg = std::make_shared<Message>(std::move(m));
          auto [it, _] = entries_.emplace(seq, std::move(e));
          bytes_ += it->second.bytes;
          ++published_;
          if (deliver_at > now) make_delayed_locked(it->second, deliver_at);
          else make_ready_locked(it->second);
          results[accepted[k]] = seq;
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
    consumers_.push_back({id, owner, prefetch, 0, std::move(fn), now_ms()});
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
    for (auto& [prio, set] : ready_) {
      for (auto it = set.begin(); it != set.end() && out.size() < max;) {
        auto seq = *it;
        auto& e = entries_.at(seq);
        if (e.expires_at && e.expires_at <= now) {
          ++it;
          ++expired_;
          remove_locked(seq, &fx, "expired");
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
        m_consumed.inc();
        if (msgp->timestamp_ms && now >= msgp->timestamp_ms) m_delivery_latency.observe_us(static_cast<std::uint64_t>(now - msgp->timestamp_ms) * 1000);
        e.timer = cfg_.ack_wait_ms > 0 ? timers_.emplace(now + cfg_.ack_wait_ms, seq) : timers_.end();
        out.push_back(Delivery{cfg_.name, seq, 0, e.deliveries, e.deliveries > 1, Message{}, std::move(msgp)});
      }
      if (out.size() >= max) break;
    }
  }
  run_effects(fx);
  return out;
}

Result<void> Queue::ack(std::uint64_t tag, bool multiple) {
  Effects fx;
  {
    std::lock_guard lk(mu_);
    auto it = entries_.find(tag);
    if (it == entries_.end() || it->second.state != State::inflight)
      return err(Errc::not_found, std::format("unknown delivery tag {}", tag));
    std::vector<std::uint64_t> tags{tag};
    if (multiple) {
      auto owner_c = it->second.consumer, owner_o = it->second.owner;
      for (auto& [seq, e] : entries_)
        if (seq < tag && e.state == State::inflight && e.consumer == owner_c && e.owner == owner_o) tags.push_back(seq);
    }
    for (auto t : tags) {
      if (auto e = entries_.find(t); e != entries_.end()) credit_ack_locked(e->second, true, false);
      remove_locked(t, nullptr, nullptr);
      ++acked_;
    }
    last_activity_ = now_ms();
    dispatch_locked(fx, last_activity_);
  }
  run_effects(fx);
  return {};
}

// Acknowledges many deliveries under one lock with one ack-journal write. Unknown or
// already-settled tags are skipped (acks are idempotent); returns how many were acked.
std::size_t Queue::ack_batch(std::span<const std::uint64_t> tags) {
  Effects fx;
  std::size_t n = 0;
  {
    std::lock_guard lk(mu_);
    journal_batch_ = true;
    for (auto tag : tags) {
      auto it = entries_.find(tag);
      if (it == entries_.end() || it->second.state != State::inflight) continue;
      credit_ack_locked(it->second, true, false);
      remove_locked(tag, nullptr, nullptr);
      ++acked_;
      ++n;
    }
    journal_batch_ = false;
    flush_journal_locked();
    last_activity_ = now_ms();
    dispatch_locked(fx, last_activity_);
  }
  run_effects(fx);
  return n;
}

Result<void> Queue::nack(std::uint64_t tag, bool requeue, std::int64_t delay_ms) {
  Effects fx;
  {
    std::lock_guard lk(mu_);
    auto it = entries_.find(tag);
    if (it == entries_.end() || it->second.state != State::inflight)
      return err(Errc::not_found, std::format("unknown delivery tag {}", tag));
    auto now = now_ms();
    credit_ack_locked(it->second, false, false);
    if (!requeue) {
      ++dead_lettered_;
      remove_locked(tag, &fx, "rejected");
    } else {
      requeue_locked(it->second, fx, delay_ms, now);
    }
    last_activity_ = now;
    dispatch_locked(fx, now);
  }
  run_effects(fx);
  return {};
}

Result<void> Queue::term(std::uint64_t tag) {
  Effects fx;
  {
    std::lock_guard lk(mu_);
    auto it = entries_.find(tag);
    if (it == entries_.end() || it->second.state != State::inflight)
      return err(Errc::not_found, std::format("unknown delivery tag {}", tag));
    ++dropped_;
    remove_locked(tag, nullptr, nullptr);
    dispatch_locked(fx, now_ms());
  }
  run_effects(fx);
  return {};
}

Result<void> Queue::in_progress(std::uint64_t tag) {
  std::lock_guard lk(mu_);
  auto it = entries_.find(tag);
  if (it == entries_.end() || it->second.state != State::inflight)
    return err(Errc::not_found, std::format("unknown delivery tag {}", tag));
  auto& e = it->second;
  if (e.timer != timers_.end()) timers_.erase(e.timer);
  e.timer = cfg_.ack_wait_ms > 0 ? timers_.emplace(now_ms() + cfg_.ack_wait_ms, tag) : timers_.end();
  return {};
}

void Queue::tick(std::int64_t now) {
  Effects fx;
  {
    std::lock_guard lk(mu_);
    while (!timers_.empty() && timers_.begin()->first <= now) {
      auto seq = timers_.begin()->second;
      auto& e = entries_.at(seq);
      if (e.state == State::delayed) {
        clear_state_locked(e);
        make_ready_locked(e);
      } else {  // ack wait expired -> redeliver
        credit_ack_locked(e, false, true);
        log::emit(log::Level::debug, "delivery", "ack wait expired, redelivering",
                  {{"queue", cfg_.name}, {"tag", std::to_string(seq)}, {"deliveries", std::to_string(e.deliveries)}});
        requeue_locked(e, fx, -1, now);
      }
    }
    // Expire messages at the head of each priority level (RabbitMQ semantics).
    for (auto& [prio, set] : ready_) {
      while (!set.empty()) {
        auto& e = entries_.at(*set.begin());
        if (!e.expires_at || e.expires_at > now) break;
        ++expired_;
        remove_locked(e.seq, &fx, "expired");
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
    dispatch_locked(fx, now);
  }
  run_effects(fx);
}

std::size_t Queue::purge() {
  std::lock_guard lk(mu_);
  std::vector<std::uint64_t> seqs;
  for (auto& [seq, e] : entries_)
    if (e.state != State::inflight) seqs.push_back(seq);
  for (auto s : seqs) remove_locked(s, nullptr, nullptr);
  std::erase_if(ready_, [](auto& kv) { return kv.second.empty(); });
  return seqs.size();
}

void Queue::compact() {
  std::lock_guard lk(mu_);
  if (!store_) return;
  auto floor = next_seq_;
  for (auto& [seq, _] : entries_) floor = std::min(floor, seq);
  store_->truncate_prefix(floor);
  // Rewrite the ack journal with only the removals still needed above the log start.
  auto start = store_->start_offset();
  std::string out;
  Writer w(out);
  w.fixed(start | kFloorBits);  // must survive: segments below may still be on disk
  w.fixed(crc32c(0, out.data(), 8));
  for (auto s = start; s < next_seq_; ++s) {
    if (auto it = entries_.find(s); it != entries_.end()) {
      auto& e = it->second;
      if (e.deliveries) out += retry_record(s, e.deliveries, e.state == State::delayed && e.timer != timers_.end() ? e.timer->first : 0);
      continue;
    }
    auto pos = out.size();
    w.fixed(s);
    w.fixed(crc32c(0, out.data() + pos, 8));
  }
  auto tmp = dir_ / "acks.wal.tmp";
  int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
  if (fd < 0) return;
  bool ok = ::write(fd, out.data(), out.size()) == static_cast<ssize_t>(out.size()) && ::fdatasync(fd) == 0;
  ::close(fd);
  if (!ok) return;
  std::error_code ec;
  std::filesystem::rename(tmp, dir_ / "acks.wal", ec);
  if (!ec) {
    open_ack_journal();
    ack_dirty_ = false;
  }
}

void Queue::flush() {
  std::lock_guard lk(mu_);
  if (store_) store_->flush();
  if (ack_fd_ >= 0) ::fdatasync(ack_fd_);
  ack_dirty_ = false;
}

void Queue::destroy() {
  std::lock_guard lk(mu_);
  if (ack_sync_) ack_sync_->set_fd(-1);
  if (ack_fd_ >= 0) ::close(ack_fd_), ack_fd_ = -1;
  if (store_) store_->destroy(), store_.reset();
  if (adm_) {
    Admission::release(adm_->tasks, entries_.size());
    Admission::release(adm_->workers, consumers_.size());
    adm_.reset();
  }
  entries_.clear();
  ready_.clear();
  timers_.clear();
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

Result<void> Queue::update(const QueueConfig& next) {
  std::lock_guard lk(mu_);
  if (next.name != cfg_.name || next.durable != cfg_.durable || next.lazy != cfg_.lazy)
    return err(Errc::invalid_argument, "name, durable and lazy cannot change");
  if (next.max_priority != cfg_.max_priority) return err(Errc::invalid_argument, "max_priority cannot change");
  auto b = Backoffs::instance().create(next.backoff, next.backoff_params);
  if (!b) return err(Errc::invalid_argument, "unknown backoff policy: " + next.backoff);
  auto d = Dispatchers::instance().create(next.dispatch, next.dispatch_params);
  if (!d) return err(Errc::invalid_argument, "unknown dispatch policy: " + next.dispatch);
  backoff_ = std::move(b);
  dispatcher_ = std::move(d);
  dedup_.configure(next.dedup_window_ms, 0);
  cfg_ = next;
  return {};
}

std::size_t Queue::depth() const {
  std::lock_guard lk(mu_);
  return ready_n_ + delayed_n_;
}

json::object Queue::info() const {
  std::lock_guard lk(mu_);
  json::object o;
  o["config"] = cfg_.to_json();
  o["ready"] = ready_n_;
  o["delayed"] = delayed_n_;
  o["unacked"] = inflight_n_;
  o["bytes"] = bytes_;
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
    else if (c.timeouts + c.nacked >= 5 && (c.timeouts + c.nacked) * 2 > c.delivered) state = "failing";
    else if (c.prefetch && c.in_flight >= c.prefetch) state = "busy";
    else if (c.in_flight > 0) state = "active";
    else state = "idle";
    return json::object{{"queue", cfg_.name},          {"consumer_id", c.id},          {"connection_id", c.owner},
                        {"prefetch", c.prefetch},      {"in_flight", c.in_flight},     {"delivered", c.delivered},
                        {"acked", c.acked},            {"nacked", c.nacked},           {"timeouts", c.timeouts},
                        {"created_at", c.created_at},  {"last_delivery_at", c.last_delivery_at},
                        {"last_ack_at", c.last_ack_at}, {"removed_at", c.removed_at},  {"state", state}};
  };
  for (auto& c : consumers_) a.push_back(describe(c, false));
  for (auto& c : removed_consumers_) a.push_back(describe(c, true));
  return a;
}

}  // namespace rstratix
