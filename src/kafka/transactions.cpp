#include "rstratix/kafka/transactions.hpp"

#include <format>
#include <random>

#include "rstratix/common/clock.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/common/log.hpp"

namespace rstratix::kafka {

namespace json = boost::json;

std::string producer_name(std::int64_t pid, std::int16_t epoch) { return std::format("k{:x}e{}", static_cast<std::uint64_t>(pid), epoch); }
std::string sequence_id(std::int64_t pid, std::int16_t epoch, std::int64_t seq) { return std::format("k{:x}e{}:{}", static_cast<std::uint64_t>(pid), epoch, seq); }

std::int64_t new_producer_id() {
  // Random, not counted: unique without coordination between nodes or a write to disk.
  static thread_local std::mt19937_64 g{(static_cast<std::uint64_t>(std::random_device{}()) << 32) | std::random_device{}()};
  return static_cast<std::int64_t>(g() >> 2);
}

Transactions::Transactions(Broker& b, std::filesystem::path journal, Limits l) : broker_(b), lim_(l), journal_(std::move(journal)) {
  for (auto& [kind, o] : journal_.load())
    if (kind == "tid") {
      auto& t = txns_[jsonu::str(o, "t")];
      t.pid = jsonu::num<std::int64_t>(o, "p", -1);
      t.epoch = jsonu::num<std::int16_t>(o, "e", -1);
      t.timeout_ms = jsonu::num<std::int32_t>(o, "ms", 60'000);
    }
}

void Transactions::persist(const std::string& tid, const Txn& t) {
  journal_.append("tid", json::object{{"t", tid}, {"p", t.pid}, {"e", t.epoch}, {"ms", t.timeout_ms}});
  if (journal_.entries_since_compact() > 10'000 + 2 * txns_.size()) {
    std::vector<storage::MetaStore::Entry> all;
    for (auto& [id, x] : txns_) all.emplace_back("tid", json::object{{"t", id}, {"p", x.pid}, {"e", x.epoch}, {"ms", x.timeout_ms}});
    journal_.compact(all);
  }
}

Transactions::Txn* Transactions::find(const std::string& tid) {
  auto it = txns_.find(tid);
  return it == txns_.end() ? nullptr : &it->second;
}

std::int16_t Transactions::check(Txn* t, std::int64_t pid, std::int16_t epoch) const {
  if (!t || t->pid != pid) return ec::invalid_producer_id_mapping;
  if (t->epoch != epoch) return ec::invalid_producer_epoch;  // fenced by a newer producer
  if (t->ending) return ec::concurrent_transactions;
  return ec::none;
}

void Transactions::clear(Txn& t) {
  total_ -= t.bytes;
  t.bytes = 0;
  t.items.clear();
  t.offsets.clear();
  t.open = false;
}

void Transactions::bump(Txn& t) {
  if (t.pid < 0 || t.epoch >= 32'766) t.pid = new_producer_id(), t.epoch = 0;
  else ++t.epoch;
  t.next_seq.clear();
  t.last_end.reset();
}

Transactions::Ids Transactions::init(const std::string& tid, std::int32_t timeout_ms) {
  if (timeout_ms <= 0 || timeout_ms > lim_.max_timeout_ms) return {ec::invalid_transaction_timeout, -1, -1};
  std::lock_guard lk(mu_);
  auto& t = txns_[tid];
  if (t.ending) return {ec::concurrent_transactions, -1, -1};
  clear(t);  // the previous producer's open transaction
  bump(t);
  t.timeout_ms = timeout_ms;
  try {
    persist(tid, t);
  } catch (const std::exception& e) {
    log::error("kafka: cannot store a producer epoch: {}", e.what());
    return {ec::storage_error, -1, -1};
  }
  return {ec::none, t.pid, t.epoch};
}

std::int16_t Transactions::touch(const std::string& tid, std::int64_t pid, std::int16_t epoch) {
  std::lock_guard lk(mu_);
  auto* t = find(tid);
  if (auto e = check(t, pid, epoch)) return e;
  if (!t->open) {
    t->open = true;
    t->since = mono_us() / 1000;
  }
  return ec::none;
}

std::int16_t Transactions::add_records(const std::string& tid, const std::string& topic, std::uint32_t partition, Batch b) {
  std::lock_guard lk(mu_);
  auto* t = find(tid);
  if (auto e = check(t, b.producer_id, b.producer_epoch)) return e;
  if (!t->open) return ec::invalid_txn_state;
  auto [it, fresh] = t->next_seq.try_emplace({topic, partition}, b.base_sequence);
  auto n = static_cast<std::int64_t>(b.messages.size());
  if (b.base_sequence + n <= it->second) return ec::none;  // a repeat of what is held already
  if (b.base_sequence != it->second) return ec::out_of_order_sequence;
  std::size_t bytes = 0;
  for (auto& m : b.messages) bytes += m.approx_bytes() + 64;
  if (t->bytes + bytes > lim_.max_bytes || total_ + bytes > lim_.max_total_bytes) {
    if (fresh) t->next_seq.erase(it);
    return ec::policy_violation;
  }
  for (std::int64_t i = 0; i < n; ++i) {
    auto& m = b.messages[static_cast<std::size_t>(i)];
    m.msg_id = sequence_id(b.producer_id, b.producer_epoch, b.base_sequence + i);
    m.subject = topic;
    t->items.push_back({false, topic, partition, std::move(m)});
  }
  it->second += n;
  t->bytes += bytes;
  total_ += bytes;
  return ec::none;
}

std::int16_t Transactions::add_offsets(const std::string& tid, std::int64_t pid, std::int16_t epoch, std::vector<Broker::TxnOffset> offsets) {
  std::lock_guard lk(mu_);
  auto* t = find(tid);
  if (auto e = check(t, pid, epoch)) return e;
  if (!t->open) return ec::invalid_txn_state;
  for (auto& o : offsets) {
    std::erase_if(t->offsets, [&](auto& x) { return x.group == o.group && x.stream == o.stream && x.partition == o.partition; });
    t->offsets.push_back(std::move(o));
  }
  return ec::none;
}

std::int16_t Transactions::end(const std::string& tid, std::int64_t pid, std::int16_t epoch, bool commit, std::string* why) {
  std::vector<Broker::TxnItem> items;
  std::vector<Broker::TxnOffset> offsets;
  {
    std::lock_guard lk(mu_);
    auto* t = find(tid);
    if (auto e = check(t, pid, epoch)) return e;
    if (!t->open) return t->last_end == commit ? ec::none : ec::invalid_txn_state;  // a repeated request
    if (!commit) {
      clear(*t);
      t->last_end = false;
      return ec::none;
    }
    t->ending = true;
    items = std::move(t->items);
    offsets = t->offsets;  // kept for offsets_pending
  }
  auto r = broker_.publish_txn(std::move(items), std::move(offsets));
  std::lock_guard lk(mu_);
  auto& t = txns_.at(tid);
  t.ending = false;
  clear(t);
  if (!r) {
    // Refused as a whole, or logged and re-applied at the next start: the producer cannot
    // tell, so it must not simply go on.
    if (why) *why = r.error().message;
    log::emit(log::Level::error, "kafka", "transaction commit failed", {{"transactional_id", tid}, {"error", r.error().message}});
    bump(t);
    try {
      persist(tid, t);
    } catch (const std::exception&) {
    }
    return r.error().code == Errc::internal ? ec::storage_error : ec::invalid_txn_state;
  }
  t.last_end = true;
  return ec::none;
}

void Transactions::tick() {
  std::lock_guard lk(mu_);
  auto now = mono_us() / 1000;
  for (auto& [tid, t] : txns_) {
    if (!t.open || t.ending || now - t.since < t.timeout_ms) continue;
    clear(t);
    bump(t);
    try {
      persist(tid, t);
    } catch (const std::exception& e) {
      log::error("kafka: cannot store a producer epoch: {}", e.what());
    }
    log::emit(log::Level::warn, "kafka", "transaction aborted: it was open for longer than its timeout", {{"transactional_id", tid}});
  }
}

bool Transactions::offsets_pending(const std::string& group) const {
  std::lock_guard lk(mu_);
  return std::ranges::any_of(txns_, [&](auto& kv) {
    return std::ranges::any_of(kv.second.offsets, [&](auto& o) { return o.group == group; });
  });
}

std::size_t Transactions::open_count() const {
  std::lock_guard lk(mu_);
  return static_cast<std::size_t>(std::ranges::count_if(txns_, [](auto& kv) { return kv.second.open; }));
}

}  // namespace rstratix::kafka
