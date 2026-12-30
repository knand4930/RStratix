#include "rstratix/client/cluster_client.hpp"

#include <algorithm>
#include <format>
#include <random>

#include "rstratix/common/json_util.hpp"

namespace rstratix::client {

namespace json = boost::json;
using Clock = std::chrono::steady_clock;

namespace {
constexpr std::chrono::seconds kSettling{10};
enum class Verdict { fatal, refused, unknown };  // refused = certainly not carried out

Verdict judge(const Error& e) {
  if (e.code != Errc::unavailable) return Verdict::fatal;
  auto& m = e.message;
  if (m.starts_with("outcome unknown") || m == "request timed out" || m == "connection lost") return Verdict::unknown;
  return Verdict::refused;
}

// "... not_leader: queue x is served by replica 2 at host:port" -> host:port
std::string leader_in(const std::string& m) {
  if (m.find("not_leader: ") == std::string::npos) return {};
  auto at = m.rfind(" at ");
  if (at == std::string::npos || m.find(" is served by replica ") == std::string::npos) return {};
  auto ep = m.substr(at + 4);
  return ep.find(':') == std::string::npos || ep.find(' ') != std::string::npos ? std::string() : ep;
}

std::uint64_t random64() {
  static thread_local std::mt19937_64 g{std::random_device{}()};
  return g();
}
// A stream may have several leaders: where a partition is served is remembered by itself.
std::string partition_of(const std::string& stream, std::uint32_t p) { return "s:" + stream + '\x01' + std::to_string(p); }
}  // namespace

ClusterClient::ClusterClient(ClusterOptions o) : o_(std::move(o)), endpoints_(o_.endpoints) {
  std::random_device rd;
  // No ':' in it: "<name>:<number>" ids are producer sequences, which must arrive in order.
  id_prefix_ = std::format("cc-{:08x}{:08x}-", rd(), rd());
}

Result<std::unique_ptr<ClusterClient>> ClusterClient::connect(ClusterOptions opts) {
  if (opts.endpoints.empty()) opts.endpoints.push_back(std::format("{}:{}", opts.client.host, opts.client.port));
  for (auto& e : opts.endpoints)
    if (e.find(':') == std::string::npos) e += ":7420";
  std::unique_ptr<ClusterClient> c(new ClusterClient(std::move(opts)));
  Error why{Errc::unavailable, "no endpoint answered"};
  Ptr first;
  for (std::size_t i = 0; i < c->o_.endpoints.size() && !first; ++i) first = c->pick("", nullptr, &why);
  if (!first) return std::unexpected(why);
  c->thread_ = std::jthread([p = c.get()](std::stop_token st) { p->maintain(st); });
  return c;
}

ClusterClient::~ClusterClient() { close(); }

void ClusterClient::close() {
  if (!closed_.exchange(true)) {
    thread_.request_stop();
    cv_.notify_all();
    if (thread_.joinable()) thread_.join();
  }
  std::list<Ptr> all;
  {
    std::lock_guard lk(mu_);
    all.swap(lost_);
    for (auto& [_, c] : conns_) all.push_back(std::move(c));
    conns_.clear();
  }
  // A handler may be calling this client at this moment. All connections end first, so that
  // no call waits for an answer; then every handler returns, and only then a connection is
  // freed: a handler that held the last reference would have waited for its own thread.
  for (auto& c : all) c->close();
  for (auto it = all.begin(); it != all.end();) {
    auto next = std::next(it);
    if (!(*it)->close_and_wait()) {  // called from this one's own handler: the destructor waits
      std::lock_guard lk(mu_);
      lost_.splice(lost_.end(), all, it);
    }
    it = next;
  }
}

std::string ClusterClient::next_id() { return id_prefix_ + std::to_string(next_msg_.fetch_add(1)); }

ClusterClient::Ptr ClusterClient::dial(const std::string& endpoint, Error* why) {
  {
    std::unique_lock lk(mu_);
    cv_.wait(lk, [&] { return !dialing_.contains(endpoint) || closed_; });
    if (closed_) {
      if (why) *why = {Errc::rejected, "client closed"};
      return nullptr;
    }
    if (auto it = conns_.find(endpoint); it != conns_.end()) {
      if (it->second->connected()) return it->second;
      drop_locked(endpoint);
    }
    dialing_.insert(endpoint);
  }
  auto o = o_.client;
  auto colon = endpoint.rfind(':');
  o.host = endpoint.substr(0, colon);
  if (o.host.size() > 2 && o.host.front() == '[') o.host = o.host.substr(1, o.host.size() - 2);
  int port = std::atoi(endpoint.c_str() + colon + 1);
  Result<std::unique_ptr<Client>> r = port > 0 && port < 65536 ? (o.port = static_cast<std::uint16_t>(port), Client::connect(std::move(o)))
                                                                : err(Errc::invalid_argument, "bad endpoint " + endpoint);
  Ptr c = r ? Ptr(std::move(*r)) : nullptr;
  bool again = false;
  {
    std::lock_guard lk(mu_);
    dialing_.erase(endpoint);
    if (c && !closed_) {
      conns_[endpoint] = c;
      again = !ever_.insert(endpoint).second;
      if (std::find(endpoints_.begin(), endpoints_.end(), endpoint) == endpoints_.end()) endpoints_.push_back(endpoint);
    }
  }
  cv_.notify_all();
  if (!c) {
    if (why) *why = r.error();
    return nullptr;
  }
  if (again) ++reconnects_;
  if (o_.on_connection) o_.on_connection(endpoint, true);
  return c;
}

void ClusterClient::drop_locked(const std::string& endpoint) {
  auto it = conns_.find(endpoint);
  if (it == conns_.end()) return;
  lost_.push_back(std::move(it->second));
  conns_.erase(it);
}

// The connection to use for a resource: its known leader, else the current home endpoint.
// An endpoint that does not answer makes the next call try the following one.
ClusterClient::Ptr ClusterClient::pick(const std::string& resource, std::string* endpoint, Error* why) {
  std::string ep;
  bool known = false;
  {
    std::lock_guard lk(mu_);
    if (auto it = leaders_.find(resource); it != leaders_.end()) ep = it->second, known = true;
    else ep = endpoints_[home_ % endpoints_.size()];
  }
  auto c = dial(ep, why);
  if (!c) {
    std::lock_guard lk(mu_);
    if (known) {
      if (auto it = leaders_.find(resource); it != leaders_.end() && it->second == ep) leaders_.erase(it);
    }
    if (endpoints_[home_ % endpoints_.size()] == ep) ++home_;
  }
  if (endpoint) *endpoint = ep;
  return c;
}

void ClusterClient::note_error(const std::string& resource, const std::string& endpoint, const Ptr& c, const Error& e) {
  stale_ = true;
  auto to = leader_in(e.message);
  bool lost = !c->connected();
  {
    std::lock_guard lk(mu_);
    if (lost)
      if (auto it = conns_.find(endpoint); it != conns_.end() && it->second == c) drop_locked(endpoint);
    if (!to.empty() && to != endpoint) {
      leaders_[resource] = to;
    } else {
      // Unknown leader: ask the others in turn.
      leaders_.erase(resource);
      if (endpoints_[home_ % endpoints_.size()] == endpoint) ++home_;
    }
  }
  if (lost && o_.on_connection) o_.on_connection(endpoint, false);
}

bool ClusterClient::pause(int attempt, Clock::time_point deadline, std::stop_token st) {
  auto d = std::min<std::int64_t>(o_.backoff_max.count(), std::max<std::int64_t>(1, o_.backoff_min.count()) << std::min(attempt, 16));
  d = d / 2 + static_cast<std::int64_t>(random64() % static_cast<std::uint64_t>(d / 2 + 1));
  auto until = Clock::now() + std::chrono::milliseconds(d);
  if (until >= deadline) return false;
  std::unique_lock lk(mu_);
  cv_.wait_until(lk, st, until, [&] { return closed_.load(); });
  return !closed_ && !st.stop_requested();
}

template <class T>
Result<T> ClusterClient::with(const std::string& resource, bool idempotent, const std::function<Result<T>(Client&)>& fn,
                              std::chrono::milliseconds timeout) {
  auto deadline = Clock::now() + timeout;
  Error last{Errc::unavailable, "client closed"};
  bool ambiguous = false;
  int redirects = 0;
  for (int attempt = 0; !closed_; ++attempt) {
    std::string ep;
    auto c = pick(resource, &ep, &last);
    if (c) {
      auto r = fn(*c);
      if (r) return r;
      last = r.error();
      auto v = settling(resource, last) ? Verdict::refused : judge(last);
      if (v == Verdict::fatal) return r;
      note_error(resource, ep, c, last);
      if (v == Verdict::unknown) {
        ambiguous = true;
        if (!idempotent) return r;
      }
      // Told where the leader is: go there at once, unless nodes keep pointing at each other.
      if (auto to = leader_in(last.message); !to.empty() && to != ep && ++redirects % 3 != 0 && Clock::now() < deadline) {
        attempt = -1;
        continue;
      }
    } else if (last.code != Errc::unavailable) {
      return std::unexpected(last);  // refused credentials, bad endpoint: retrying cannot help
    }
    if (!pause(attempt, deadline)) break;
  }
  if (ambiguous && !last.message.starts_with("outcome unknown")) last.message = "outcome unknown: " + last.message;
  return std::unexpected(last);
}

Result<std::vector<Client::TxnAck>> ClusterClient::publish_txn(std::vector<Client::TxnItem> items) {
  for (auto& it : items)
    if (it.msg.msg_id.empty()) it.msg.msg_id = next_id();
  return with<std::vector<Client::TxnAck>>("txn", true, [&](Client& c) { return c.publish_txn(items); }, o_.retry_timeout);
}

Result<proto::PubAckBody> ClusterClient::publish_stream(const std::string& stream, Message m, std::optional<std::uint32_t> partition) {
  if (m.msg_id.empty()) m.msg_id = next_id();
  return with<proto::PubAckBody>(partition ? partition_of(stream, *partition) : "s:" + stream, true, [&](Client& c) { return c.publish_stream(stream, m, partition); }, o_.retry_timeout);
}

Result<std::vector<proto::PubAckBody::StreamAck>> ClusterClient::publish_batch(const std::string& stream, std::vector<Message> msgs) {
  for (auto& m : msgs)
    if (m.msg_id.empty()) m.msg_id = next_id();
  return with<std::vector<proto::PubAckBody::StreamAck>>("s:" + stream, true, [&](Client& c) { return c.publish_batch(stream, msgs); },
                                                         o_.retry_timeout);
}

Result<std::vector<Message>> ClusterClient::fetch(const std::string& stream, std::uint32_t partition, std::uint64_t offset, std::uint32_t max_msgs,
                                                  std::uint32_t max_bytes, std::uint32_t wait_ms) {
  return with<std::vector<Message>>(partition_of(stream, partition), true,
                                    [&](Client& c) { return c.fetch(stream, partition, offset, max_msgs, max_bytes, wait_ms); }, o_.retry_timeout);
}

Result<Offsets> ClusterClient::offsets(const std::string& stream, std::uint32_t partition, std::int64_t ts) {
  return with<Offsets>(partition_of(stream, partition), true, [&](Client& c) { return c.offsets(stream, partition, ts); }, o_.retry_timeout);
}

Result<void> ClusterClient::run_group_consumer(const GroupConsumerOptions& o, const std::function<bool(const Message&, std::uint32_t)>& handler,
                                               std::stop_token st) {
  if (o.streams.empty()) return err(Errc::invalid_argument, "no streams");
  auto resource = "s:" + o.streams.front();
  auto deadline = Clock::now() + o_.retry_timeout;
  Error last{Errc::unavailable, "client closed"};
  auto seen = [&](const Message& m, std::uint32_t p) {
    deadline = Clock::now() + o_.retry_timeout;  // progress: the next outage gets the full time
    return handler(m, p);
  };
  for (int attempt = 0; !closed_ && !st.stop_requested(); ++attempt) {
    std::string ep;
    auto began = Clock::now();
    if (auto c = pick(resource, &ep, &last)) {
      auto r = c->run_group_consumer(o, seen, st);
      if (r && (c->connected() || st.stop_requested())) return r;
      last = r ? Error{Errc::unavailable, "connection lost"} : r.error();
      // not_found / conflict: the membership did not survive the failover; join again
      if (last.code != Errc::unavailable && last.code != Errc::not_found && last.code != Errc::conflict) return std::unexpected(last);
      note_error(resource, ep, c, last);
    } else if (last.code != Errc::unavailable) {
      return std::unexpected(last);
    }
    if (Clock::now() - began > std::chrono::seconds(5)) {  // it had been working (perhaps idle)
      attempt = 0;
      deadline = Clock::now() + o_.retry_timeout;
    }
    if (!pause(attempt, deadline, st)) break;
  }
  if (st.stop_requested()) return {};
  return std::unexpected(last);
}

Result<std::uint64_t> ClusterClient::publish_queue(const std::string& queue, Message m) {
  return with<std::uint64_t>("q:" + queue, o_.retry_ambiguous || !m.msg_id.empty(), [&](Client& c) { return c.publish_queue(queue, m); },
                             o_.retry_timeout);
}

Result<proto::PubAckBody> ClusterClient::publish(Message m) {
  return with<proto::PubAckBody>("", o_.retry_ambiguous, [&](Client& c) { return c.publish(m); }, o_.retry_timeout);
}

Result<json::value> ClusterClient::admin(const json::object& req) {
  auto op = jsonu::str(req, "op");
  auto name = jsonu::str(req, "name");
  // Requests about one stream or queue go to its leader; the rest find the metadata leader.
  std::string resource = "meta";
  if (op.starts_with("group.") && !jsonu::str(req, "stream").empty()) resource = "s:" + jsonu::str(req, "stream");
  else if (!name.empty() && op != "stream.delete" && op.starts_with("stream.")) resource = "s:" + name;
  else if (!name.empty() && op != "queue.delete" && op.starts_with("queue.")) resource = "q:" + name;
  bool reads = op.ends_with(".list") || op.ends_with(".info") || op.ends_with(".status") || op == "stream.producers" || op == "stream.lookup";
  // Adding a replica that is there, or removing one that is gone, changes nothing: these are
  // sent again when the connection broke before the answer.
  bool again = reads || op == "replicas.add" || op == "replicas.remove";
  int calls = 0;
  auto r = with<json::value>(resource, again || o_.retry_ambiguous, [&](Client& c) {
    auto x = c.admin(req);
    if (++calls > 1 && op == "replicas.remove" && !x && x.error().code == Errc::not_found) return c.admin({{"op", "replicas.list"}});  // the first request did it
    return x;
  }, o_.retry_timeout);
  if (r && (op == "queue.create" || op == "stream.create")) {
    if (auto* cfg = req.if_contains("config"); name.empty() && cfg && cfg->is_object()) name = jsonu::str(cfg->as_object(), "name");
    std::lock_guard lk(mu_);
    std::erase_if(created_, [](auto& e) { return Clock::now() - e.second > kSettling; });
    created_[(op == "queue.create" ? "q:" : "s:") + name] = Clock::now();
  } else if (r && (op == "queue.delete" || op == "stream.delete")) {
    std::lock_guard lk(mu_);
    created_.erase((op == "queue.delete" ? "q:" : "s:") + name);
  }
  return r;
}

// A node may hear of a new queue or stream a moment after its creation was confirmed: for
// one this client created just now, "unknown" means "not yet".
bool ClusterClient::settling(const std::string& resource, const Error& e) {
  if (e.code != Errc::not_found) return false;
  std::lock_guard lk(mu_);
  auto it = created_.find(resource.substr(0, resource.find('\x01')));
  return it != created_.end() && Clock::now() - it->second <= kSettling;
}

Result<void> ClusterClient::attach(const std::shared_ptr<Sub>& s) {
  Error why;
  std::string ep;
  auto c = pick("", &ep, &why);
  if (!c) return std::unexpected(why);
  auto r = c->subscribe(s->filter, s->handler, s->group);
  if (!r) {
    if (judge(r.error()) != Verdict::fatal) note_error("", ep, c, r.error());
    return std::unexpected(r.error());
  }
  s->on = c;
  s->sid = *r;
  return {};
}

Result<void> ClusterClient::attach(const std::shared_ptr<Consumer>& k) {
  Error why;
  std::string ep;
  auto c = pick("q:" + k->queue, &ep, &why);
  if (!c) return std::unexpected(why);
  // The raw pointer is valid while the handler runs: the client joins its callback thread
  // before it is destroyed.
  auto r = c->consume(k->queue, k->prefetch, [h = k->handler, p = c.get()](Delivery d) { h(std::move(d), *p); });
  if (!r) {
    auto e = r.error();
    if (settling("q:" + k->queue, e)) e.code = Errc::unavailable;  // worth another try
    if (judge(e) != Verdict::fatal) note_error("q:" + k->queue, ep, c, e);
    return std::unexpected(e);
  }
  k->on = c;
  k->cid = *r;
  k->checked = Clock::now();
  return {};
}

namespace {
// Runs `attach` until it works, a retry cannot help, or time is up.
template <class F, class P>
Result<void> attach_retrying(F attach, P pause, std::mutex& mu) {
  for (int attempt = 0;; ++attempt) {
    Result<void> r;
    {
      std::lock_guard lk(mu);
      r = attach();
    }
    if (r || judge(r.error()) == Verdict::fatal) return r;
    if (!leader_in(r.error().message).empty() && attempt < 2) continue;
    if (!pause(attempt)) return r;
  }
}
}  // namespace

Result<std::uint64_t> ClusterClient::subscribe(const std::string& filter, std::function<void(Message)> handler, const std::string& queue_group) {
  auto s = std::make_shared<Sub>(Sub{filter, queue_group, std::move(handler), {}, 0});
  auto deadline = Clock::now() + o_.retry_timeout;
  if (auto r = attach_retrying([&] { return attach(s); }, [&](int n) { return pause(n, deadline); }, attach_mu_); !r) return std::unexpected(r.error());
  std::lock_guard lk(mu_);
  subs_[next_id_] = s;
  return next_id_++;
}

Result<std::uint64_t> ClusterClient::consume(const std::string& queue, std::uint32_t prefetch, std::function<void(Delivery, Client&)> handler) {
  auto k = std::make_shared<Consumer>();
  k->queue = queue;
  k->prefetch = prefetch;
  k->handler = std::move(handler);
  auto deadline = Clock::now() + o_.retry_timeout;
  if (auto r = attach_retrying([&] { return attach(k); }, [&](int n) { return pause(n, deadline); }, attach_mu_); !r) return std::unexpected(r.error());
  std::lock_guard lk(mu_);
  consumers_[next_id_] = k;
  return next_id_++;
}

void ClusterClient::unsubscribe(std::uint64_t id) {
  std::shared_ptr<Sub> s;
  {
    std::lock_guard lk(mu_);
    auto it = subs_.find(id);
    if (it == subs_.end()) return;
    s = it->second;
    subs_.erase(it);
  }
  std::lock_guard lk(attach_mu_);
  if (auto c = s->on.lock(); c && c->connected()) (void)c->unsubscribe(s->sid);
}

void ClusterClient::cancel(std::uint64_t id) {
  std::shared_ptr<Consumer> k;
  {
    std::lock_guard lk(mu_);
    auto it = consumers_.find(id);
    if (it == consumers_.end()) return;
    k = it->second;
    consumers_.erase(it);
  }
  std::lock_guard lk(attach_mu_);
  if (auto c = k->on.lock(); c && c->connected()) (void)c->cancel(k->queue, k->cid);
}

std::vector<std::string> ClusterClient::endpoints() const {
  std::lock_guard lk(mu_);
  return endpoints_;
}

// Every node with an open connection is asked; one that was removed may hold an old list.
void ClusterClient::refresh_endpoints() {
  std::vector<Ptr> nodes;
  {
    std::lock_guard lk(mu_);
    for (auto& [_, c] : conns_)
      if (c->connected()) nodes.push_back(c);
  }
  for (auto& c : nodes) {
    if (closed_) return;
    auto r = c->admin({{"op", "replicas.list"}});
    if (!r || !r->is_object()) continue;  // not replicated, or an older version
    auto& o = r->as_object();
    std::vector<std::string> now;
    if (auto* rs = o.if_contains("replicas"); rs && rs->is_array())
      for (auto& x : rs->as_array())
        if (x.is_object())
          if (auto ep = jsonu::str(x.as_object(), "client"); ep.rfind(':') != std::string::npos) now.push_back(ep);
    if (now.empty()) continue;
    std::lock_guard lk(mu_);
    auto n = jsonu::num<std::uint64_t>(o, "changes", 0);
    if (n < changes_) continue;
    changes_ = n;
    for (auto& e : o_.endpoints)
      if (std::ranges::find(now, e) == now.end()) now.push_back(e);
    auto home = endpoints_[home_ % endpoints_.size()];
    auto at = std::ranges::find(now, home);
    home_ = at == now.end() ? 0 : static_cast<std::size_t>(at - now.begin());
    endpoints_ = std::move(now);
  }
}

// Restores subscriptions and consumers whose connection was lost or whose queue is led
// by another node now, and destroys connections nobody uses any more.
void ClusterClient::maintain(std::stop_token st) {
  int failures = 0;
  while (!st.stop_requested()) {
    std::list<Ptr> dead;
    std::vector<std::pair<std::uint64_t, std::shared_ptr<Sub>>> subs;
    std::vector<std::pair<std::uint64_t, std::shared_ptr<Consumer>>> consumers;
    std::vector<std::string> gone;
    {
      std::unique_lock lk(mu_);
      cv_.wait_for(lk, st, std::chrono::milliseconds(100), [] { return false; });
      if (st.stop_requested()) return;
      for (auto& [ep, c] : conns_)
        if (!c->connected()) gone.push_back(ep);
      for (auto& ep : gone) drop_locked(ep);
      for (auto it = lost_.begin(); it != lost_.end();) {
        auto next = std::next(it);
        if (it->use_count() == 1) dead.splice(dead.end(), lost_, it);
        it = next;
      }
      for (auto& s : subs_) subs.push_back(s);
      for (auto& k : consumers_) consumers.push_back(k);
    }
    for (auto& c : dead) (void)c->close_and_wait();  // first: a handler must not free its own connection
    dead.clear();  // outside the lock: joins their threads
    if (o_.on_connection)
      for (auto& ep : gone) o_.on_connection(ep, false);
    bool failed = false;
    auto alive = [](const std::weak_ptr<Client>& w) {
      auto c = w.lock();
      return c && c->connected();
    };
    for (auto& [id, s] : subs) {
      std::lock_guard lk(attach_mu_);
      if (alive(s->on)) continue;
      {
        std::lock_guard lk2(mu_);
        if (!subs_.contains(id)) continue;
      }
      if (!attach(s)) failed = true;
    }
    for (auto& [id, k] : consumers) {
      std::lock_guard lk(attach_mu_);
      if (auto c = k->on.lock(); c && c->connected()) {
        if (Clock::now() - k->checked < std::chrono::seconds(1)) continue;
        k->checked = Clock::now();
        // A node that lost the leadership keeps the connection open: ask.
        auto r = c->set_prefetch(k->queue, k->cid, k->prefetch);
        // not_leader, or forbidden / not_found: the node dropped the consumer when it lost
        // the leadership (and may lead again by now).
        bool moved = !r && r.error().message.find("not_leader: ") != std::string::npos;
        if (r || (!moved && r.error().code != Errc::forbidden && r.error().code != Errc::not_found)) continue;
        if (moved) (void)c->cancel(k->queue, k->cid);
        std::lock_guard lk2(mu_);
        if (auto to = leader_in(r.error().message); !to.empty()) leaders_["q:" + k->queue] = to;
        else leaders_.erase("q:" + k->queue);
      }
      {
        std::lock_guard lk2(mu_);
        if (!consumers_.contains(id)) continue;
      }
      if (!attach(k)) failed = true;
    }
    if (!gone.empty()) stale_ = true;
    auto age = Clock::now() - refreshed_;
    if (o_.refresh.count() > 0 && (age >= o_.refresh || (stale_ && age >= std::min<Clock::duration>(o_.refresh, std::chrono::milliseconds(300))))) {
      stale_ = false;
      refresh_endpoints();
      refreshed_ = Clock::now();
    }
    if (failed) pause(failures++, Clock::time_point::max(), st);
    else failures = 0;
  }
}

template Result<std::uint64_t> ClusterClient::with(const std::string&, bool, const std::function<Result<std::uint64_t>(Client&)>&,
                                                   std::chrono::milliseconds);
template Result<json::value> ClusterClient::with(const std::string&, bool, const std::function<Result<json::value>(Client&)>&,
                                                 std::chrono::milliseconds);
using BatchAcks = std::vector<Result<std::uint64_t>>;
template Result<BatchAcks> ClusterClient::with(const std::string&, bool, const std::function<Result<BatchAcks>(Client&)>&,
                                               std::chrono::milliseconds);
template Result<std::string> ClusterClient::with(const std::string&, bool, const std::function<Result<std::string>(Client&)>&,
                                                 std::chrono::milliseconds);

}  // namespace rstratix::client
