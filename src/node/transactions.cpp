#include "rstratix/node/transactions.hpp"

#include <format>
#include <future>
#include <set>

#include "rstratix/common/bytes.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/common/metrics.hpp"

namespace rstratix {

namespace json = boost::json;
using namespace std::chrono_literals;

namespace {
const std::string kLog(Replication::kTransactionsStream);
constexpr std::size_t kMaxBytes = 16u << 20;        // one transaction: one entry of the replicated log
constexpr std::size_t kMaxItems = 10'000;
constexpr std::size_t kOpenBytes = 64u << 20;       // read ahead of the destinations
constexpr std::size_t kPieceBytes = 4u << 20, kPieceItems = 5'000;  // per step of a destination
constexpr std::size_t kUnasked = 1'000;             // answers kept for requests that are not there yet
constexpr auto kMissing = 15s;                      // a destination nobody knows any more was deleted
constexpr auto kAnswer = 20s;
enum : std::uint8_t { kRecord = 1, kCreate = 2 };   // requests, and the first byte of a record

auto& m_txns = metrics::Registry::global().counter("rstratix_cluster_transactions_total", "", "Transactions across replicated streams and queues stored at all their destinations (counted by the coordinator)");
auto& m_retries = metrics::Registry::global().counter("rstratix_cluster_transaction_retries_total", "", "Steps of committed cluster transactions that a destination could not take at once");

std::string encode(const std::vector<Broker::TxnItem>& items) {
  std::string s;
  Writer w(s);
  w.u8(kRecord);
  w.varint(items.size());
  for (auto& it : items) {
    w.u8(it.queue);
    w.str(it.name);
    w.varint(it.partition.value_or(0));
    encode_message(w, it.msg);
  }
  return s;
}
std::vector<Broker::TxnItem> decode(std::string_view rec) {
  Reader r(rec);
  if (r.u8() != kRecord) throw DecodeError("unknown transaction record");
  std::vector<Broker::TxnItem> items;
  for (auto n = r.varint(); n > 0; --n) {
    auto& it = items.emplace_back();
    it.queue = r.u8() != 0;
    it.name = r.str();
    it.partition = static_cast<std::uint32_t>(r.varint());
    it.msg = decode_message(r);
  }
  return items;
}
std::string encode_acks(const std::vector<Broker::TxnAck>& acks) {
  std::string s;
  Writer w(s);
  for (auto& a : acks) {
    w.varint(a.partition);
    w.varint(a.offset + 1);
    w.u8(a.duplicate);
  }
  return s;
}
Error lost(const std::string& why) {
  return {Errc::unavailable, "outcome unknown: " + why + "; a committed transaction is completed by the next coordinator"};
}
std::string wire(const Result<std::string>& r) {
  std::string s;
  Writer w(s);
  w.u8(r ? 0 : static_cast<std::uint8_t>(r.error().code) + 1);
  if (r) s += *r;
  else w.str(r.error().message);
  return s;
}
Result<std::string> unwire(const std::optional<std::string>& a) {
  if (!a) return std::unexpected(lost("the coordinator of the transactions did not answer in time"));
  try {
    Reader r(*a);
    if (auto c = r.u8()) return std::unexpected(Error{static_cast<Errc>(c - 1), r.str()});
    return a->substr(1);
  } catch (const std::exception&) {
    return std::unexpected(lost("unreadable answer of the coordinator"));
  }
}
}  // namespace

ReplicatedTransactions::ReplicatedTransactions(Broker& b, Replication& r) : b_(b), r_(r) {
  r_.set_request_handler([this](std::string request, std::function<void(std::string)> reply) {
    if (!request.empty() && static_cast<std::uint8_t>(request.front()) == kCreate)
      return later([this, reply = std::move(reply)] { reply(wire(create_log() ? Result<std::string>(std::string()) : err(Errc::unavailable, "not created"))); });
    submit(std::move(request), [reply = std::move(reply)](Result<std::string> a) { reply(wire(a)); });
  }, Replication::Service::transactions);
  thread_ = std::thread([this] { run(); });
}

ReplicatedTransactions::~ReplicatedTransactions() { stop(); }

void ReplicatedTransactions::stop() {
  {
    std::lock_guard lk(mu_);
    if (stopping_) return;
    stopping_ = true;
  }
  cv_.notify_all();
  if (thread_.joinable()) thread_.join();
  std::vector<std::function<void()>> rest;
  {
    std::lock_guard lk(mu_);
    rest.swap(tasks_);
  }
  for (auto& f : rest) f();  // somebody waits for their answers: refused
  forget("the node is stopping");
}

void ReplicatedTransactions::later(std::function<void()> f) {
  {
    std::lock_guard lk(mu_);
    if (!stopping_) {
      tasks_.push_back(std::exchange(f, nullptr));
      wake_ = true;
    }
  }
  if (f) return f();  // refuses
  cv_.notify_all();
}

json::object ReplicatedTransactions::stats() const {
  std::lock_guard lk(mu_);
  return {{"coordinator", leading_}, {"open", open_.size()}, {"open_bytes", open_bytes_}, {"committed", committed_}};
}

// ------------------------------------------------------------------ any replica
void ReplicatedTransactions::publish(std::vector<Broker::TxnItem> items, Done done) {
  if (items.empty()) return done(std::vector<Broker::TxnAck>{});
  if (items.size() > kMaxItems) return done(err(Errc::limit_exceeded, std::format("a transaction on replicated destinations has at most {} messages", kMaxItems)));
  auto max_payload = b_.config().max_payload;
  // What a destination would refuse has to be found before the commit.
  std::map<std::string, std::vector<std::size_t>> queues;
  std::size_t bytes = 0;
  for (std::size_t i = 0; i < items.size(); ++i) {
    auto& it = items[i];
    auto no = [&](Errc c, const std::string& why) { done(err(c, std::format("item {}: {}", i, why))); };
    if (max_payload && it.msg.payload.size() > max_payload) return no(Errc::limit_exceeded, "payload exceeds max_payload");
    if (!it.queue && Replication::internal(it.name)) return no(Errc::forbidden, "stream " + it.name + " is written by the server only");
    if (it.msg.subject.empty()) it.msg.subject = it.name;
    bytes += it.msg.approx_bytes() + it.name.size() + 16;
    if (it.queue) {
      auto q = b_.queue(it.name);
      if (!q) return no(Errc::not_found, "unknown queue " + it.name);
      if (!q->replicated()) return no(Errc::invalid_argument, "queue " + it.name + " is not replicated; a transaction covers replicated destinations or local ones, not both");
      queues[it.name].push_back(i);
      continue;
    }
    auto s = b_.stream(it.name);
    if (!s) return no(Errc::not_found, "unknown stream " + it.name);
    if (!s->replicated()) return no(Errc::invalid_argument, "stream " + it.name + " is not replicated; a transaction covers replicated destinations or local ones, not both");
    std::vector<Message> one;
    one.push_back(std::move(it.msg));
    auto p = s->prepare_replicated(one, it.partition);
    if (!p) return no(p.error().code, p.error().message);
    it.msg = std::move(one.front());
    it.partition = p->front();
  }
  if (bytes > kMaxBytes) return done(err(Errc::limit_exceeded, std::format("a transaction on replicated destinations has at most {} MiB", kMaxBytes >> 20)));
  for (auto& [name, idx] : queues) {
    auto q = b_.queue(name);
    std::vector<Message> ms;
    for (auto i : idx) ms.push_back(items[i].msg);
    if (!q) return done(err(Errc::not_found, "unknown queue " + name));
    auto pre = q->prepare_replicated(ms);
    for (std::size_t k = 0; k < idx.size(); ++k) {
      if (pre[k] && !*pre[k]) return done(err(pre[k]->error().code, std::format("item {}: {}", idx[k], pre[k]->error().message)));
      items[idx[k]].msg = std::move(ms[k]);  // a repeated id is found again when it is applied
    }
  }
  auto n = items.size();
  send(encode(items), [n, done = std::move(done)](Result<std::string> a) {
    if (!a) return done(std::unexpected(a.error()));
    std::vector<Broker::TxnAck> acks(n);
    try {
      Reader r(*a);
      for (auto& x : acks) {
        x.partition = static_cast<std::uint32_t>(r.varint());
        x.offset = r.varint() - 1;
        x.duplicate = r.u8() != 0;
      }
    } catch (const std::exception&) {
      return done(std::unexpected(lost("unreadable answer of the coordinator")));
    }
    done(std::move(acks));
  });
}

void ReplicatedTransactions::publish_routed(std::vector<Broker::TxnItem> items, Done done) {
  if (items.size() == 1 && publish_direct(items.front(), done)) return;
  publish_counted(std::move(items), std::move(done));
}

void ReplicatedTransactions::publish_counted(std::vector<Broker::TxnItem> items, Done done) {
  std::vector<std::pair<bool, std::string>> to;
  for (auto& it : items) to.emplace_back(it.queue, it.name);
  {
    std::lock_guard lk(mu_);
    for (auto& t : to) ++routed_[t];
  }
  publish(std::move(items), [this, to = std::move(to), done = std::move(done)](Acks a) {
    {
      std::lock_guard lk(mu_);
      for (auto& t : to)
        if (auto it = routed_.find(t); it != routed_.end() && --it->second == 0) routed_.erase(it);
    }
    done(std::move(a));
  });
}

bool ReplicatedTransactions::publish_direct(Broker::TxnItem& item, Done& done) {
  if (!item.msg.msg_id.empty() || item.partition) return false;
  if (item.queue ? !r_.leader(item.name).local
                 : Replication::internal(item.name) || r_.stream_leaders(item.name) != 1 || r_.stream_refusal(item.name).has_value())
    return false;
  {
    std::lock_guard lk(mu_);
    if (stopping_ || routed_.contains({item.queue, item.name})) return false;
  }
  if (item.msg.subject.empty()) item.msg.subject = item.name;
  std::vector<Message> ms{item.msg};
  auto name = item.name;
  bool queue = item.queue;
  // The leadership can move just now. What was certainly not stored takes the log after all.
  auto settle = [this, item = std::move(item), done = std::move(done)](Result<Broker::TxnAck> a) mutable {
    if (a) return done(std::vector<Broker::TxnAck>{*a});
    if (a.error().code != Errc::unavailable || a.error().message.contains("outcome unknown")) return done(std::unexpected(a.error()));
    std::vector<Broker::TxnItem> again;
    again.push_back(std::move(item));
    publish_counted(std::move(again), std::move(done));
  };
  if (queue)
    r_.publish(name, std::move(ms), [settle = std::move(settle)](std::vector<Result<std::uint64_t>> r) mutable {
      if (!r.front()) return settle(std::unexpected(r.front().error()));
      Broker::TxnAck a;
      a.offset = *r.front();
      settle(a);
    });
  else
    r_.publish_stream(name, std::move(ms), std::nullopt, [settle = std::move(settle)](Result<std::vector<PublishAck>> r) mutable {
      if (!r) return settle(std::unexpected(r.error()));
      Broker::TxnAck a;
      a.partition = r->front().partition;
      a.offset = r->front().offset;
      a.duplicate = r->front().duplicate;
      settle(a);
    });
  return true;
}

void ReplicatedTransactions::send(std::string record, Reply reply) {
  if (!r_.is_replicated_stream(kLog))
    return later([this, record = std::move(record), reply = std::move(reply)]() mutable {
      if (!create_log()) return reply(err(Errc::unavailable, "the transaction log is being created, nothing was stored; retry"));
      send(std::move(record), std::move(reply));
    });
  auto l = r_.stream_leader(kLog);
  if (l.local) return submit(std::move(record), std::move(reply));
  if (!l.id || l.id == r_.id()) return reply(err(Errc::unavailable, "the coordinator of the transactions is being elected, nothing was stored; retry"));
  r_.ask(l.id, std::move(record), kAnswer, [reply = std::move(reply)](std::optional<std::string> a) { reply(unwire(a)); }, Replication::Service::transactions);
}

// On the thread of this object. True once this node knows the log.
bool ReplicatedTransactions::create_log() {
  for (int i = 0; i < 50; ++i) {
    {
      std::lock_guard lk(mu_);
      if (stopping_) return false;
    }
    if (r_.is_replicated_stream(kLog) && (r_.stream_leader(kLog).id)) return true;
    if (auto m = r_.metadata_leader(); m.local && !b_.stream(kLog)) {
      json::object cfg{{"name", kLog}, {"partitions", 1}, {"replicas", r_.clients().size()}, {"segment_bytes", 16 << 20},
                       {"dedup_window_ms", 0}, {"description", "transactions across replicated streams and queues"}};
      auto r = r_.create_stream(std::move(cfg));
      if (!r && r.error().code != Errc::already_exists) log::emit(log::Level::warn, "transactions", "cannot create the transaction log yet", {{"error", r.error().message}});
    } else if (!m.local && m.id && i % 10 == 0) {
      r_.ask(m.id, std::string(1, static_cast<char>(kCreate)), 5s, [](auto) {}, Replication::Service::transactions);
    }
    std::this_thread::sleep_for(100ms);
  }
  return false;
}

// ------------------------------------------------------------------ the coordinator
void ReplicatedTransactions::submit(std::string record, Reply reply) {
  // This node will apply it: it must know the destinations, or they would look deleted.
  try {
    std::set<std::pair<bool, std::string>> seen;
    for (auto& it : decode(record))
      if (seen.emplace(it.queue, it.name).second && !(it.queue ? r_.is_replicated(it.name) : r_.is_replicated_stream(it.name)))
        return reply(err(Errc::unavailable, "the coordinator does not know " + it.name + " yet, nothing was stored; retry"));
  } catch (const std::exception& e) {
    return reply(err(Errc::invalid_argument, std::string("unreadable transaction: ") + e.what()));
  }
  std::vector<Message> ms(1);
  ms[0].subject = kLog;
  ms[0].payload = std::move(record);
  r_.publish_stream(kLog, std::move(ms), 0u, [this, reply = std::move(reply)](Result<std::vector<PublishAck>> a) {
    if (!a) return reply(std::unexpected(a.error()));
    auto at = a->front().offset;
    std::optional<std::string> ready;
    bool gone = false;
    {
      std::lock_guard lk(mu_);
      if (auto it = finished_.find(at); it != finished_.end()) ready = std::move(it->second), finished_.erase(it);
      else if (stopping_) gone = true;
      else replies_[at] = reply;
      wake_ = true;
    }
    cv_.notify_all();
    if (ready) reply(std::move(*ready));
    if (gone) reply(std::unexpected(lost("the node is stopping")));
  });
}

void ReplicatedTransactions::run() {
  for (;;) {
    std::vector<std::function<void()>> todo;
    {
      std::unique_lock lk(mu_);
      cv_.wait_for(lk, open_.empty() ? 200ms : 10ms, [&] { return wake_ || stopping_; });
      wake_ = false;
      if (stopping_) return;
      todo.swap(tasks_);
    }
    try {
      for (auto& f : todo) f();
      while (lead()) {}
    } catch (const std::exception& e) {
      log::emit(log::Level::error, "transactions", "the coordinator failed and starts again", {{"error", e.what()}});
      forget("the coordinator had to start again");
      std::this_thread::sleep_for(500ms);
    }
  }
}

void ReplicatedTransactions::forget(const std::string& why) {
  std::map<std::uint64_t, Reply> gone;
  {
    std::lock_guard lk(mu_);
    ++generation_;
    leading_ = false;
    open_.clear();
    open_bytes_ = 0;
    to_.clear();
    finished_.clear();
    gone.swap(replies_);
  }
  for (auto& [_, r] : gone) r(std::unexpected(lost(why)));
}

bool ReplicatedTransactions::lead() {
  auto s = b_.stream(kLog);
  bool mine = s && r_.stream_leader(kLog).local;
  auto log = r_.stream_group(kLog);
  bool was;
  {
    std::lock_guard lk(mu_);
    if (stopping_) return false;
    was = leading_ || (!mine && !replies_.empty());  // a request can be noted after the leadership went
  }
  if (was && (!mine || log != log_)) forget("another replica coordinates the transactions now");
  if (!mine) return false;
  {
    std::lock_guard lk(mu_);
    if (!leading_) {
      leading_ = true;
      log_ = log;
      cursor_ = cut_ = s->start_offset(0);
      // `finished_` and `replies_` may already hold entries of this leadership
    }
  }
  bool more = read_log(*s);
  more |= hand_out();
  cut_log(*s);
  return more;
}

bool ReplicatedTransactions::read_log(Stream& s) {
  {
    std::lock_guard lk(mu_);
    if (open_bytes_ >= kOpenBytes) return false;
  }
  if (cursor_ >= s.end_offset(0)) return false;
  auto ms = s.fetch(0, cursor_, 1'000, 8u << 20);
  if (!ms) throw std::runtime_error("reading the transaction log: " + ms.error().message);
  if (ms->empty()) return false;
  std::vector<std::function<void()>> after;
  for (auto& m : *ms) {
    std::vector<Broker::TxnItem> items;
    try {
      items = decode(m.payload);
    } catch (const std::exception& e) {
      log::emit(log::Level::error, "transactions", "unreadable record in the transaction log", {{"offset", std::to_string(m.offset)}, {"error", e.what()}});
    }
    std::map<Replication::TxnTarget, Part> parts;
    Open o;
    o.acks.resize(items.size());
    for (std::size_t i = 0; i < items.size(); ++i) {
      auto& it = items[i];
      auto p = *it.partition;
      o.acks[i].partition = it.queue ? 0 : p;
      auto leaders = it.queue ? 1 : std::max(1u, r_.stream_leaders(it.name));
      auto& part = parts[{it.queue, it.name, it.queue ? 0 : p % leaders}];
      part.txn = m.offset;
      part.item.push_back(i);
      auto n = it.msg.approx_bytes();
      part.bytes += n;
      o.bytes += n;
      part.pieces.push_back({m.offset, p, std::move(it.msg)});
    }
    std::lock_guard lk(mu_);
    cursor_ = m.offset + 1;
    o.left = parts.size();
    open_bytes_ += o.bytes;
    open_[m.offset] = std::move(o);
    for (auto& [t, part] : parts) to_[t].waiting.push_back(std::move(part));
    if (parts.empty()) finish_locked(m.offset, after);
  }
  for (auto& f : after) f();
  return true;
}

// Gives every destination that is free its next step. Returns whether there was any.
bool ReplicatedTransactions::hand_out() {
  struct Step {
    Replication::TxnTarget to;
    std::uint64_t upto = 0;
    std::size_t parts = 0;
    std::vector<Replication::TxnPiece> pieces;
  };
  std::vector<Step> steps;
  std::uint64_t gen, log;
  {
    std::lock_guard lk(mu_);
    gen = generation_;
    log = log_;
    auto now = Clock::now();
    for (auto it = to_.begin(); it != to_.end();) {
      auto& [t, d] = *it;
      if (d.waiting.empty() && !d.busy) {
        it = to_.erase(it);
        continue;
      }
      ++it;
      if (d.busy || now < d.retry_at) continue;
      Step s{t, 0, 0, {}};
      std::size_t bytes = 0;
      for (auto& part : d.waiting) {
        if (s.parts && (bytes + part.bytes > kPieceBytes || s.pieces.size() + part.pieces.size() > kPieceItems)) break;
        bytes += part.bytes;
        s.pieces.insert(s.pieces.end(), part.pieces.begin(), part.pieces.end());
        s.upto = part.txn;
        ++s.parts;
      }
      d.busy = true;
      steps.push_back(std::move(s));
    }
  }
  for (auto& s : steps)
    r_.apply_transactions(s.to, log, s.upto, std::move(s.pieces),
                          [this, to = s.to, gen, parts = s.parts](Result<std::vector<PublishAck>> r) { settled(to, gen, parts, std::move(r)); });
  return !steps.empty();
}

void ReplicatedTransactions::settled(const Replication::TxnTarget& to, std::uint64_t gen, std::size_t parts, Result<std::vector<PublishAck>> r) {
  std::vector<std::function<void()>> after;
  {
    std::lock_guard lk(mu_);
    if (gen != generation_) return;
    auto it = to_.find(to);
    if (it == to_.end()) return;
    auto& d = it->second;
    d.busy = false;
    auto now = Clock::now();
    bool drop = false;
    if (!r) {
      m_retries.inc();
      ++d.failures;
      d.retry_at = now + std::chrono::milliseconds(std::min(500, 5 << std::min(d.failures, 7)));
      if (r.error().code == Errc::not_found) {
        if (d.missing_since == Clock::time_point{}) d.missing_since = now;
        drop = now - d.missing_since > kMissing;
      } else {
        d.missing_since = {};
      }
      if (d.failures % 40 == 0 || drop)
        log::emit(log::Level::warn, "transactions", drop ? "messages of committed transactions dropped: their destination was deleted" : "committed transactions cannot be stored yet",
                  {{"destination", to.name}, {"error", r.error().message}});
      if (!drop) return;
    }
    d.failures = 0;
    std::size_t at = 0;
    for (; parts && !d.waiting.empty(); --parts) {
      auto& part = d.waiting.front();
      auto o = open_.find(part.txn);
      if (o != open_.end()) {
        for (std::size_t k = 0; k < part.item.size(); ++k, ++at) {
          auto& a = o->second.acks[part.item[k]];
          if (drop || at >= r->size()) a.offset = Replication::kTxnApplied;
          else a.offset = (*r)[at].offset, a.duplicate = (*r)[at].duplicate;
        }
        if (--o->second.left == 0) finish_locked(part.txn, after);
      }
      d.waiting.pop_front();
    }
    wake_ = true;
  }
  cv_.notify_all();
  for (auto& f : after) f();
}

void ReplicatedTransactions::finish_locked(std::uint64_t txn, std::vector<std::function<void()>>& after) {
  auto o = open_.find(txn);
  auto answer = encode_acks(o->second.acks);
  open_bytes_ -= o->second.bytes;
  open_.erase(o);
  ++committed_;
  m_txns.inc();
  if (auto it = replies_.find(txn); it != replies_.end()) {
    after.push_back([reply = std::move(it->second), answer = std::move(answer)] { reply(answer); });
    replies_.erase(it);
    return;
  }
  finished_[txn] = std::move(answer);  // its request may be a moment behind
  while (finished_.size() > kUnasked) finished_.erase(finished_.begin());
}

void ReplicatedTransactions::cut_log(Stream& s) {
  std::uint64_t upto;
  {
    std::lock_guard lk(mu_);
    upto = open_.empty() ? cursor_ : open_.begin()->first;
    if (upto <= cut_ || Clock::now() < cut_at_) return;
    cut_at_ = Clock::now() + 1s;
  }
  (void)s;
  r_.truncate_stream(kLog, 0, upto, [this, upto](Result<void> r) {
    std::lock_guard lk(mu_);
    if (r) cut_ = std::max(cut_, upto);
  });
}

}  // namespace rstratix
