#include "rstratix/kafka/cluster_transactions.hpp"

#include <algorithm>

#include "rstratix/common/bytes.hpp"
#include "rstratix/common/clock.hpp"
#include "rstratix/common/exec.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/common/metrics.hpp"
#include "rstratix/kafka/async.hpp"

namespace rstratix::kafka {

namespace asio = boost::asio;
using asio::awaitable;
using asio::use_awaitable;
using namespace std::chrono_literals;

namespace {

auto& m_commits = metrics::Registry::global().counter("rstratix_kafka_cluster_commits_total", "", "Transactions of Kafka clients applied on a cluster");
auto& m_aborts = metrics::Registry::global().counter("rstratix_kafka_cluster_timeouts_total", "", "Transactions of Kafka clients aborted because of their timeout, on a cluster");

constexpr std::size_t kPiece = 1 << 20;       // records written or published at once
constexpr std::size_t kPieceRecords = 10'000;
constexpr std::int64_t kMissingMs = 30'000;   // a topic unknown for so long has been deleted

// Requests between the gateways of the replicas.
enum class Ask : std::uint8_t { data = 1, offsets, settled, publish, create };

awaitable<void> pause(std::chrono::milliseconds t) {
  asio::steady_timer timer(co_await asio::this_coro::executor, t);
  boost::system::error_code e;
  co_await timer.async_wait(asio::redirect_error(use_awaitable, e));
}
bool unreachable(std::int16_t e) {
  return e == ec::coordinator_loading || e == ec::coordinator_not_available || e == ec::not_coordinator || e == ec::request_timed_out;
}
std::size_t size_of(const std::vector<Message>& ms) {
  std::size_t n = 0;
  for (auto& m : ms) n += m.approx_bytes() + 64;
  return n;
}
void put_messages(Writer& w, const std::vector<Message>& ms) {
  w.varint(ms.size());
  for (auto& m : ms) encode_message(w, m);
}
std::vector<Message> get_messages(Reader& r) {
  std::vector<Message> ms;
  for (auto n = r.varint(); n; --n) ms.push_back(decode_message(r));
  return ms;
}

}  // namespace

ClusterTransactions::ClusterTransactions(asio::io_context& io, Broker& b, Hooks h, Options o) : io_(io), b_(b), h_(std::move(h)), o_(o) {}

// ------------------------------------------------------------------ the state, from the stream
void ClusterTransactions::clear(const std::string& tid, Txn& t) {
  total_ -= t.bytes;
  t.bytes = 0;
  t.items.clear();
  t.offsets.clear();
  t.open = t.ending = false;
  live_.erase(tid);
}

// Must not depend on anything but the records replayed so far: every coordinator has to
// come to the same verdict. (Limits are therefore only looked at before writing.)
ClusterTransactions::Verdict ClusterTransactions::step(const std::string& tid, std::string_view record, const At* at) {
  Reader r(record);
  auto op = static_cast<Op>(r.u8());
  auto it = txns_.find(tid);
  auto* t = it == txns_.end() ? nullptr : &it->second;
  if (op == Op::init) {
    auto prev_pid = r.svarint();
    auto prev_epoch = static_cast<std::int16_t>(r.svarint());
    // Decided by someone who did not know the present state: ask again.
    if (t ? t->pid != prev_pid || t->epoch != prev_epoch || t->ending : prev_pid != -1) return {ec::concurrent_transactions};
    if (!at) return {};
    if (!t) t = &txns_[tid];
    clear(tid, *t);
    t->pid = r.svarint();
    t->epoch = static_cast<std::int16_t>(r.svarint());
    t->timeout_ms = static_cast<std::int32_t>(r.varint());
    t->next_seq.clear();
    t->used = at->ts;
    return {};
  }
  auto pid = r.svarint();
  auto epoch = static_cast<std::int16_t>(r.svarint());
  if (!t || t->pid != pid) return {ec::invalid_producer_id_mapping};
  if (t->epoch != epoch) return {ec::invalid_producer_epoch};
  if (at) t->used = at->ts;
  auto open = [&] {
    if (t->open) return;
    t->open = true;
    t->since = at->ts;
    t->first = at->offset;
    live_.insert(tid);
  };
  switch (op) {
    case Op::data: {
      if (t->ending) return {ec::concurrent_transactions};
      auto topic = r.str();
      auto part = static_cast<std::uint32_t>(r.varint());
      auto seq = r.svarint();
      auto n = static_cast<std::int64_t>(r.varint());
      std::pair key{topic, part};
      if (auto s = t->next_seq.find(key); s != t->next_seq.end()) {
        if (seq + n <= s->second) return {ec::none, true};  // a repeat
        if (seq != s->second) return {ec::out_of_order_sequence};
      }
      if (!at) {
        if (t->bytes + record.size() > o_.limits.max_bytes || total_ + record.size() > o_.limits.max_total_bytes) return {ec::policy_violation};
        return {};
      }
      std::vector<Message> ms;
      for (auto i = n; i > 0; --i) ms.push_back(decode_message(r));
      open();
      t->next_seq[key] = seq + n;
      auto bytes = size_of(ms);
      t->bytes += bytes;
      total_ += bytes;
      t->items.push_back({std::move(topic), part, std::move(ms)});
      return {};
    }
    case Op::offsets: {
      if (t->ending) return {ec::concurrent_transactions};
      if (!at) return {};
      open();
      for (auto n = r.varint(); n; --n) {
        Broker::TxnOffset o;
        o.group = r.str();
        o.stream = r.str();
        o.partition = static_cast<std::uint32_t>(r.varint());
        o.offset = r.varint();
        std::erase_if(t->offsets, [&](auto& x) { return x.group == o.group && x.stream == o.stream && x.partition == o.partition; });
        t->offsets.push_back(std::move(o));
      }
      return {};
    }
    case Op::commit:
      // Every record a producer was told of opened the transaction: none is open, so there
      // is nothing to commit, or it has been.
      if (!t->open || t->ending) return {ec::none, true};
      if (at) t->ending = true;
      return {};
    case Op::abort:
      if (t->ending) return {ec::invalid_txn_state};
      if (!t->open) return {ec::none, true};
      if (at) clear(tid, *t);
      return {};
    case Op::finished:
      if (!t->ending) return {ec::none, true};
      if (at) clear(tid, *t);
      return {};
    default: return {ec::invalid_request};
  }
}

std::string ClusterTransactions::state_record(std::uint64_t x, std::size_t index, std::size_t count, const std::vector<std::string>& tids) const {
  std::string s;
  Writer w(s);
  w.u8(static_cast<std::uint8_t>(Op::state));
  w.varint(x);
  w.varint(index);
  w.varint(count);
  w.varint(tids.size());
  for (auto& id : tids) {
    auto& t = txns_.at(id);
    w.str(id);
    w.svarint(t.pid);
    w.svarint(t.epoch);
    w.varint(static_cast<std::uint64_t>(t.timeout_ms));
    w.svarint(t.used);
    w.varint(t.next_seq.size());
    for (auto& [k, seq] : t.next_seq) {
      w.str(k.first);
      w.varint(k.second);
      w.svarint(seq);
    }
  }
  return s;
}

// A checkpoint is the state at offset `x`, where its first record must be: anything written
// in between is not in it, and then it does not count.
void ClusterTransactions::replay_state(std::string_view record, std::uint64_t offset, std::int64_t) {
  Reader r(record);
  r.u8();
  auto x = r.varint(), index = r.varint(), count = r.varint();
  if (x + index != offset) return;
  if (!index) building_ = {}, building_.x = x;
  if (building_.x != x || building_.next != index) return;
  ++building_.next;
  for (auto n = r.varint(); n; --n) {
    auto id = r.str();
    Txn t;
    t.pid = r.svarint();
    t.epoch = static_cast<std::int16_t>(r.svarint());
    t.timeout_ms = static_cast<std::int32_t>(r.varint());
    t.used = r.svarint();
    for (auto k = r.varint(); k; --k) {
      auto topic = r.str();
      auto p = static_cast<std::uint32_t>(r.varint());
      t.next_seq[{std::move(topic), p}] = r.svarint();
    }
    building_.tids.insert(id);
    building_.fresh.emplace(std::move(id), std::move(t));
  }
  if (building_.next != count) return;
  // Known ids already have this state: the checkpoint was made from the same records.
  std::erase_if(txns_, [&](auto& kv) { return !building_.tids.contains(kv.first) && !live_.contains(kv.first); });
  for (auto& [id, t] : building_.fresh) txns_.try_emplace(id, std::move(t));
  checkpoint_ = x;
  since_checkpoint_ = 0;
  building_ = {};
}

void ClusterTransactions::forget() {
  std::lock_guard lk(mu_);
  if (!leading_ && !applied_) return;
  txns_.clear();
  live_.clear();
  total_ = applied_ = since_checkpoint_ = 0;
  verdicts_.clear();
  building_ = {};
  checkpoint_.reset();
  missing_.clear();
  leading_ = false;
}

bool ClusterTransactions::catch_up(Stream& s) {
  std::lock_guard lk(mu_);
  auto end = s.end_offset(0);
  applied_ = std::max(applied_, s.start_offset(0));
  while (applied_ < end) {
    auto ms = s.fetch(0, applied_, 10'000, 8 << 20);
    if (!ms || ms->empty()) return false;  // nothing may be skipped
    for (auto& m : *ms) {
      if (m.offset != applied_) return false;
      std::int16_t code = ec::invalid_request;
      std::string_view rec = m.payload;
      try {
        if (!rec.empty() && static_cast<Op>(rec.front()) == Op::state) {
          replay_state(rec, m.offset, m.timestamp_ms);
        } else {
          At at{m.offset, m.timestamp_ms};
          code = step(m.key, rec, &at).code;
        }
      } catch (const std::exception& e) {
        log::emit(log::Level::error, "kafka", "unreadable record in the transaction stream", {{"offset", std::to_string(m.offset)}, {"error", e.what()}});
      }
      since_checkpoint_ += m.approx_bytes();
      verdicts_[m.offset] = code;
      if (verdicts_.size() > 10'000) verdicts_.erase(verdicts_.begin());
      applied_ = m.offset + 1;
    }
  }
  leading_ = true;
  return true;
}

// ------------------------------------------------------------------ the coordinator
awaitable<std::int16_t> ClusterTransactions::lead() {
  auto* R = h_.replication();
  auto s = b_.stream(std::string(kTransactionsTopic));
  if (!R || !s) co_return ec::coordinator_not_available;
  if (!R->stream_leader(std::string(kTransactionsTopic)).local) {
    forget();
    co_return ec::not_coordinator;
  }
  bool far;
  {
    std::lock_guard lk(mu_);
    far = !leading_ || s->end_offset(0) > applied_ + 100;
  }
  bool ok = far ? co_await exec::offload("transaction", [self = shared_from_this(), s] { return self->catch_up(*s); }) : catch_up(*s);
  co_return ok ? ec::none : ec::coordinator_loading;
}

awaitable<std::int16_t> ClusterTransactions::write(std::string tid, std::string record) {
  struct Count {
    std::atomic<int>& n;
    explicit Count(std::atomic<int>& x) : n(x) { ++n; }
    ~Count() { --n; }
  };
  std::optional<Count> writing;
  for (int i = 0;; ++i) {  // a checkpoint needs a moment without writes
    writing.emplace(writing_);
    if (!frozen_) break;
    writing.reset();
    if (i == 2000) co_return ec::coordinator_loading;
    co_await pause(2ms);
  }
  if (auto e = co_await lead()) co_return e;
  {
    std::lock_guard lk(mu_);
    auto v = step(tid, record, nullptr);
    if (v.code || v.noop) co_return v.code;
  }
  auto* R = h_.replication();
  if (!R) co_return ec::coordinator_not_available;
  std::vector<Message> ms(1);
  ms[0].subject = kTransactionsTopic;
  ms[0].key = tid;
  ms[0].payload = std::move(record);
  auto r = co_await await_callback<Result<std::vector<PublishAck>>>(
      [&](auto cb) { R->publish_stream(std::string(kTransactionsTopic), std::move(ms), 0u, std::move(cb)); });
  if (!r) {
    // Not written, or nobody knows: the client asks again, and a repeat is recognised.
    log::debug("kafka: a transaction record was not acknowledged: {}", r.error().message);
    R = h_.replication();
    co_return R && R->stream_leader(std::string(kTransactionsTopic)).local ? ec::coordinator_not_available : ec::not_coordinator;
  }
  auto s = b_.stream(std::string(kTransactionsTopic));
  if (!s || !catch_up(*s)) co_return ec::coordinator_loading;
  std::lock_guard lk(mu_);
  auto v = verdicts_.find(r->front().offset);
  co_return v == verdicts_.end() ? ec::coordinator_loading : v->second;
}

awaitable<Transactions::Ids> ClusterTransactions::init(std::string tid, std::int32_t timeout_ms) {
  if (timeout_ms <= 0 || timeout_ms > o_.limits.max_timeout_ms) co_return Transactions::Ids{ec::invalid_transaction_timeout, -1, -1};
  if (auto e = co_await lead()) co_return Transactions::Ids{e, -1, -1};
  std::int64_t pid = -1, prev_pid = -1;
  std::int16_t epoch = -1, prev_epoch = -1;
  bool ending = false;
  {
    std::lock_guard lk(mu_);
    if (auto it = txns_.find(tid); it != txns_.end()) prev_pid = it->second.pid, prev_epoch = it->second.epoch, ending = it->second.ending;
  }
  if (ending) {  // the previous producer's commit comes first
    finish(tid);
    co_return Transactions::Ids{ec::concurrent_transactions, -1, -1};
  }
  if (prev_pid < 0 || prev_epoch >= 32'766) pid = new_producer_id(), epoch = 0;
  else pid = prev_pid, epoch = static_cast<std::int16_t>(prev_epoch + 1);
  std::string rec;
  Writer w(rec);
  w.u8(static_cast<std::uint8_t>(Op::init));
  w.svarint(prev_pid);
  w.svarint(prev_epoch);
  w.svarint(pid);
  w.svarint(epoch);
  w.varint(static_cast<std::uint64_t>(timeout_ms));
  if (auto e = co_await write(tid, std::move(rec))) co_return Transactions::Ids{e, -1, -1};
  co_return Transactions::Ids{ec::none, pid, epoch};
}

awaitable<std::int16_t> ClusterTransactions::touch(std::string tid, std::int64_t pid, std::int16_t epoch) {
  if (auto e = co_await lead()) co_return e;
  bool ending;
  {
    std::lock_guard lk(mu_);
    auto it = txns_.find(tid);
    if (it == txns_.end() || it->second.pid != pid) co_return ec::invalid_producer_id_mapping;
    if (it->second.epoch != epoch) co_return ec::invalid_producer_epoch;
    ending = it->second.ending;
  }
  if (!ending) co_return ec::none;
  finish(tid);
  co_return ec::concurrent_transactions;
}

awaitable<std::int16_t> ClusterTransactions::end(std::string tid, std::int64_t pid, std::int16_t epoch, bool commit) {
  std::string rec;
  Writer w(rec);
  w.u8(static_cast<std::uint8_t>(commit ? Op::commit : Op::abort));
  w.svarint(pid);
  w.svarint(epoch);
  if (auto e = co_await write(tid, std::move(rec))) co_return e;
  if (!commit) co_return ec::none;
  // Decided. The answer waits until the records can be read, but not for ever: the
  // producer's next transaction is held back anyway until this one is finished.
  finish(tid);
  for (auto began = mono_us(); mono_us() - began < 10'000'000;) {
    {
      std::lock_guard lk(mu_);
      auto it = txns_.find(tid);
      if (it == txns_.end() || !it->second.ending || it->second.pid != pid || it->second.epoch != epoch) break;
    }
    co_await pause(1ms);
  }
  co_return ec::none;
}

// ------------------------------------------------------------------ applying a commit
void ClusterTransactions::finish(const std::string& tid) {
  std::int64_t pid;
  std::int16_t epoch;
  {
    std::lock_guard lk(mu_);
    auto it = txns_.find(tid);
    if (it == txns_.end() || !it->second.ending || it->second.finishing) return;
    it->second.finishing = true;
    pid = it->second.pid;
    epoch = it->second.epoch;
  }
  asio::co_spawn(io_, apply(tid, pid, epoch), [self = shared_from_this(), tid](std::exception_ptr e, bool ok) {
    if (e) {
      try {
        std::rethrow_exception(e);
      } catch (const std::exception& x) {
        log::error("kafka: applying a transaction failed, it will be repeated: {}", x.what());
      }
    }
    if (!e && ok) m_commits.inc();
    std::lock_guard lk(self->mu_);
    if (auto it = self->txns_.find(tid); it != self->txns_.end()) it->second.finishing = false;
  });
}

// false: not finished; the next tick, or the next coordinator, repeats it.
awaitable<bool> ClusterTransactions::apply(std::string tid, std::int64_t pid, std::int16_t epoch) {
  auto self = shared_from_this();
  // The transaction, as long as it still waits to be applied. Call with the lock held.
  auto find = [self, tid, pid, epoch]() -> Txn* {
    auto it = self->txns_.find(tid);
    return it != self->txns_.end() && it->second.ending && it->second.pid == pid && it->second.epoch == epoch ? &it->second : nullptr;
  };
  // Several attempts: leaders move.
  auto persist = [self](std::string topic, std::uint32_t part, std::vector<Message> ms) -> awaitable<bool> {
    for (int i = 0; i < 20; ++i) {
      auto e = co_await self->deliver(topic, part, ms);
      if (e == ec::unknown_topic) {
        std::lock_guard lk(self->mu_);
        auto since = self->missing_.try_emplace(topic, mono_us() / 1000).first->second;
        if (mono_us() / 1000 - since > kMissingMs) {
          log::emit(log::Level::warn, "kafka", "records of a committed transaction dropped: their topic was deleted", {{"topic", topic}});
          co_return true;
        }
      } else {
        std::lock_guard lk(self->mu_);
        self->missing_.erase(topic);
      }
      if (!e) co_return true;
      if (i == 19)
        log::emit(log::Level::warn, "kafka", "a committed transaction cannot be applied yet",
                  {{"topic", topic}, {"partition", std::to_string(part)}, {"error", std::to_string(e)}});
      co_await pause(std::chrono::milliseconds(std::min(500, 20 << std::min(i, 5))));
    }
    co_return false;
  };
  std::map<std::pair<std::string, std::uint32_t>, std::vector<std::size_t>> by;
  std::vector<Broker::TxnOffset> offsets;
  {
    std::lock_guard lk(mu_);
    auto* t = find();
    if (!t) co_return true;
    for (std::size_t i = 0; i < t->items.size(); ++i) by[{t->items[i].topic, t->items[i].partition}].push_back(i);
    offsets = t->offsets;
  }
  // One partition: its records in order, some at a time.
  auto partition = [self, find, persist](std::string topic, std::uint32_t part, std::vector<std::size_t> items) -> awaitable<bool> {
    for (std::size_t i = 0; i < items.size();) {
      std::vector<Message> ms;
      {
        std::lock_guard lk(self->mu_);
        auto* t = find();
        if (!t) co_return false;
        for (std::size_t bytes = 0; i < items.size(); ++i) {
          auto& more = t->items[items[i]].messages;
          auto n = size_of(more);
          if (!ms.empty() && (bytes + n > kPiece || ms.size() + more.size() > kPieceRecords)) break;
          bytes += n;
          ms.insert(ms.end(), more.begin(), more.end());
        }
      }
      if (!co_await persist(topic, part, std::move(ms))) co_return false;
    }
    co_return true;
  };
  if (!by.empty()) {
    struct Join {
      std::atomic<std::size_t> left;
      std::atomic<bool> ok{true};
    };
    auto join = std::make_shared<Join>();
    join->left = by.size();
    bool ok = co_await await_callback<bool>([&](auto cb) {
      for (auto& [k, items] : by)
        asio::co_spawn(io_, partition(k.first, k.second, items), [join, cb](std::exception_ptr e, bool good) {
          if (e || !good) join->ok = false;
          if (--join->left == 0) cb(join->ok.load());
        });
    });
    if (!ok) co_return false;
  }
  if (!offsets.empty()) {
    std::vector<Message> ms;
    for (auto& o : offsets) ms.push_back(h_.offset_record(o));
    {
      std::lock_guard lk(mu_);
      if (!find()) co_return false;
    }
    if (!co_await persist(h_.offsets_topic, 0, std::move(ms))) co_return false;
  }
  std::string rec;
  Writer w(rec);
  w.u8(static_cast<std::uint8_t>(Op::finished));
  w.svarint(pid);
  w.svarint(epoch);
  co_return !co_await write(tid, std::move(rec));
}

awaitable<std::int16_t> ClusterTransactions::publish(std::string topic, std::uint32_t partition, std::vector<Message> ms) {
  auto* R = h_.replication();
  if (!R) co_return ec::not_leader;
  if (!R->is_replicated_stream(topic)) co_return ec::unknown_topic;
  auto r = co_await await_callback<Result<std::vector<PublishAck>>>([&](auto cb) { R->publish_stream(topic, std::move(ms), partition, std::move(cb)); });
  if (r) co_return ec::none;
  if (r.error().code == Errc::not_found) co_return ec::unknown_topic;
  if (r.error().code == Errc::unavailable) co_return ec::not_leader;
  log::emit(log::Level::error, "kafka", "a stream refuses records of a committed transaction", {{"topic", topic}, {"error", r.error().message}});
  co_return ec::policy_violation;
}

awaitable<std::int16_t> ClusterTransactions::deliver(std::string topic, std::uint32_t partition, std::vector<Message> ms) {
  auto* R = h_.replication();
  if (!R) co_return ec::not_leader;
  if (!R->is_replicated_stream(topic)) co_return ec::unknown_topic;
  auto l = R->partition_leader(topic, partition);
  if (l.local) co_return co_await publish(std::move(topic), partition, std::move(ms));
  if (!l.id || l.id == R->id()) co_return ec::not_leader;
  std::string req;
  Writer w(req);
  w.u8(static_cast<std::uint8_t>(Ask::publish));
  w.str(topic);
  w.varint(partition);
  put_messages(w, ms);
  co_return co_await ask(l.id, std::move(req), 10s);
}

// ------------------------------------------------------------------ between the replicas
awaitable<std::int16_t> ClusterTransactions::ask(std::uint64_t node, std::string request, std::chrono::milliseconds timeout) {
  auto* R = h_.replication();
  if (!R) co_return ec::coordinator_not_available;
  auto a = co_await await_callback<std::optional<std::string>>([&](auto cb) { R->ask(node, std::move(request), timeout, std::move(cb)); });
  if (!a) co_return ec::request_timed_out;
  try {
    Reader r(*a);
    co_return static_cast<std::int16_t>(r.svarint());
  } catch (const std::exception&) {
    co_return ec::request_timed_out;
  }
}
awaitable<std::int16_t> ClusterTransactions::at_coordinator(std::string request) {
  auto* R = h_.replication();
  if (!R) co_return ec::coordinator_not_available;
  auto l = R->stream_leader(std::string(kTransactionsTopic));
  if (l.local) co_return co_await serve(std::move(request));
  if (!l.id || l.id == R->id()) co_return ec::coordinator_not_available;
  co_return co_await ask(l.id, std::move(request), 10s);
}

awaitable<std::int16_t> ClusterTransactions::serve(std::string request) {
  Reader r(request);
  switch (static_cast<Ask>(r.u8())) {
    case Ask::data: {
      auto tid = r.str(), record = r.str();
      Reader d(record);
      d.u8(), d.svarint(), d.svarint();
      // This node applies the commit later and must know the topic then: one it has not
      // heard of yet would look like one that was deleted.
      if (auto* R = h_.replication(); !R || !R->is_replicated_stream(d.str())) co_return ec::coordinator_loading;
      co_return co_await write(std::move(tid), std::move(record));
    }
    case Ask::offsets: {
      auto tid = r.str();
      co_return co_await write(std::move(tid), r.str());
    }
    case Ask::settled: {
      auto group = r.str();
      if (auto e = co_await lead()) co_return e;
      co_return settled(group);
    }
    case Ask::publish: {
      auto topic = r.str();
      auto part = static_cast<std::uint32_t>(r.varint());
      co_return co_await publish(std::move(topic), part, get_messages(r));
    }
    case Ask::create:
      co_await exec::offload("transaction", [self = shared_from_this()] { self->h_.create(); });
      co_return ec::none;
  }
  co_return ec::invalid_request;
}

void ClusterTransactions::handle(std::string request, std::function<void(std::string)> reply) {
  asio::co_spawn(asio::make_strand(io_), [self = shared_from_this(), request = std::move(request)]() -> awaitable<std::int16_t> { co_return co_await self->serve(request); },
                 [reply = std::move(reply)](std::exception_ptr e, std::int16_t code) {
                   std::string s;
                   Writer(s).svarint(e ? ec::invalid_request : code);
                   reply(std::move(s));
                 });
}

awaitable<std::uint64_t> ClusterTransactions::coordinator() {
  auto* R = h_.replication();
  if (!R) co_return 0;
  if (!R->is_replicated_stream(std::string(kTransactionsTopic))) {
    auto m = R->metadata_leader();
    std::string req(1, static_cast<char>(Ask::create));
    if (m.local) co_await serve(std::move(req));
    else if (m.id) co_await ask(m.id, std::move(req), 10s);
    R = h_.replication();
    if (!R) co_return 0;
  }
  co_return R->stream_leader(std::string(kTransactionsTopic)).id;
}

awaitable<std::int16_t> ClusterTransactions::add_records(std::string tid, std::string topic, std::uint32_t partition, Batch b) {
  // In pieces: each is one entry of the replicated log. A repeat of the whole batch finds
  // the first pieces done.
  for (std::size_t i = 0; i < b.messages.size();) {
    std::vector<Message> ms;
    auto seq = b.base_sequence + static_cast<std::int64_t>(i);
    for (std::size_t bytes = 0; i < b.messages.size() && ms.size() < kPieceRecords; ++i) {
      auto& m = b.messages[i];
      auto n = m.approx_bytes() + 64;
      if (!ms.empty() && bytes + n > kPiece) break;
      bytes += n;
      m.msg_id = sequence_id(b.producer_id, b.producer_epoch, b.base_sequence + static_cast<std::int64_t>(i));
      m.subject = topic;
      ms.push_back(std::move(m));
    }
    std::string rec;
    Writer w(rec);
    w.u8(static_cast<std::uint8_t>(Op::data));
    w.svarint(b.producer_id);
    w.svarint(b.producer_epoch);
    w.str(topic);
    w.varint(partition);
    w.svarint(seq);
    put_messages(w, ms);
    std::string req;
    Writer q(req);
    q.u8(static_cast<std::uint8_t>(Ask::data));
    q.str(tid);
    q.str(rec);
    auto e = co_await at_coordinator(std::move(req));
    if (e) co_return unreachable(e) ? ec::not_enough_replicas : e;  // both: the producer repeats the batch
  }
  co_return ec::none;
}

awaitable<std::int16_t> ClusterTransactions::add_offsets(std::string tid, std::int64_t pid, std::int16_t epoch, std::vector<Broker::TxnOffset> offsets) {
  if (offsets.empty()) co_return ec::none;
  std::string rec;
  Writer w(rec);
  w.u8(static_cast<std::uint8_t>(Op::offsets));
  w.svarint(pid);
  w.svarint(epoch);
  w.varint(offsets.size());
  for (auto& o : offsets) {
    w.str(o.group);
    w.str(o.stream);
    w.varint(o.partition);
    w.varint(o.offset);
  }
  std::string req;
  Writer q(req);
  q.u8(static_cast<std::uint8_t>(Ask::offsets));
  q.str(tid);
  q.str(rec);
  auto e = co_await at_coordinator(std::move(req));
  co_return unreachable(e) ? ec::coordinator_loading : e;
}

awaitable<std::int16_t> ClusterTransactions::group_settled(std::string group) {
  auto* R = h_.replication();
  if (!R || !R->is_replicated_stream(std::string(kTransactionsTopic))) co_return ec::none;
  std::string req;
  Writer w(req);
  w.u8(static_cast<std::uint8_t>(Ask::settled));
  w.str(group);
  auto e = co_await at_coordinator(std::move(req));
  co_return unreachable(e) ? ec::coordinator_loading : e;
}
std::int16_t ClusterTransactions::settled(const std::string& group) const {
  std::lock_guard lk(mu_);
  for (auto& id : live_)
    for (auto& o : txns_.at(id).offsets)
      if (o.group == group) return ec::unstable_offset_commit;
  return ec::none;
}

// ------------------------------------------------------------------ housekeeping
awaitable<void> ClusterTransactions::tick() {
  auto* R = h_.replication();
  if (!R || !R->is_replicated_stream(std::string(kTransactionsTopic))) co_return;
  if (co_await lead()) co_return;
  std::vector<std::string> ending;
  std::vector<std::pair<std::string, std::string>> late;
  {
    std::lock_guard lk(mu_);
    auto now = now_ms();
    for (auto& id : live_) {
      auto& t = txns_.at(id);
      if (t.ending) {
        ending.push_back(id);
      } else if (now - t.since > t.timeout_ms) {  // fenced, as by a new producer that never comes
        std::string rec;
        Writer w(rec);
        w.u8(static_cast<std::uint8_t>(Op::init));
        w.svarint(t.pid);
        w.svarint(t.epoch);
        bool next = t.epoch < 32'766;
        w.svarint(next ? t.pid : new_producer_id());
        w.svarint(next ? t.epoch + 1 : 0);
        w.varint(static_cast<std::uint64_t>(t.timeout_ms));
        late.emplace_back(id, std::move(rec));
      }
    }
  }
  for (auto& id : ending) finish(id);
  for (auto& [id, rec] : late)
    if (!co_await write(id, std::move(rec))) {
      m_aborts.inc();
      log::emit(log::Level::warn, "kafka", "transaction aborted: it was open for longer than its timeout", {{"transactional_id", id}});
    }
  co_await checkpoint();
}

awaitable<void> ClusterTransactions::checkpoint() {
  auto* R = h_.replication();
  auto s = b_.stream(std::string(kTransactionsTopic));
  if (!R || !s) co_return;
  std::optional<std::uint64_t> cut;
  bool due;
  {
    std::lock_guard lk(mu_);
    due = since_checkpoint_ > o_.checkpoint_bytes;
    if (checkpoint_ && *checkpoint_ > s->start_offset(0) &&
        std::ranges::none_of(live_, [&](auto& id) { return txns_.at(id).first < *checkpoint_; }))
      cut = checkpoint_;
  }
  if (cut) {
    auto r = co_await await_callback<Result<void>>([&](auto cb) { R->truncate_stream(std::string(kTransactionsTopic), 0, *cut, std::move(cb)); });
    if (!r) log::debug("kafka: the transaction stream was not cut: {}", r.error().message);
  }
  if (!due || frozen_.exchange(true)) co_return;
  struct Thaw {
    std::atomic<bool>& f;
    ~Thaw() { f = false; }
  } thaw{frozen_};
  for (int i = 0; writing_; ++i) {
    if (i == 1000) co_return;  // next time
    co_await pause(2ms);
  }
  if (co_await lead()) co_return;
  std::vector<Message> ms;
  {
    std::lock_guard lk(mu_);
    std::vector<std::vector<std::string>> parts(1);
    auto now = now_ms();
    for (auto& [id, t] : txns_) {
      if (!live_.contains(id) && now - t.used > o_.expire_ms) continue;
      if (parts.back().size() == 1000) parts.emplace_back();
      parts.back().push_back(id);
    }
    for (std::size_t i = 0; i < parts.size(); ++i) {
      auto& m = ms.emplace_back();
      m.subject = kTransactionsTopic;
      m.payload = state_record(applied_, i, parts.size(), parts[i]);
    }
  }
  R = h_.replication();
  if (!R) co_return;
  auto r = co_await await_callback<Result<std::vector<PublishAck>>>(
      [&](auto cb) { R->publish_stream(std::string(kTransactionsTopic), std::move(ms), 0u, std::move(cb)); });
  if (r) catch_up(*s);
}

std::size_t ClusterTransactions::open_count() const {
  std::lock_guard lk(mu_);
  return live_.size();
}

}  // namespace rstratix::kafka
