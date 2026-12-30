#include "rstratix/ops/trace.hpp"
#include "rstratix/cache/types.hpp"
#include "rstratix/common/exec.hpp"
#include "rstratix/storage/sync.hpp"
#include "rstratix/http/http_server.hpp"

#include <boost/beast/core.hpp>
#include <boost/beast/core/detail/base64.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>
#include <charconv>
#include <future>
#include <deque>
#include <set>
#include <openssl/rand.h>
#include <unordered_map>

#include "rstratix/broker/admin.hpp"
#include "rstratix/broker/subject.hpp"
#include "rstratix/common/clock.hpp"
#include "rstratix/common/ids.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/common/metrics.hpp"
#include "rstratix/auth/token_store.hpp"
#include "rstratix/net/tcp_server.hpp"
#include "rstratix/node/replication.hpp"

namespace rstratix::http {

namespace beast = boost::beast;
namespace bhttp = beast::http;
namespace ws = beast::websocket;
namespace json = boost::json;
using asio::awaitable;
using asio::use_awaitable;
using tcp = asio::ip::tcp;
using Request = bhttp::request<bhttp::string_body>;
using Response = bhttp::response<bhttp::string_body>;

namespace {

auto& m_http_requests = metrics::Registry::global().counter("rstratix_http_requests_total", "", "HTTP requests");
auto& m_ws_sessions = metrics::Registry::global().gauge("rstratix_websocket_sessions", "", "Open WebSocket sessions");

std::string b64_encode(std::string_view s) {
  std::string out(beast::detail::base64::encoded_size(s.size()), '\0');
  out.resize(beast::detail::base64::encode(out.data(), s.data(), s.size()));
  return out;
}
std::string b64_decode(std::string_view s) {
  std::string out(beast::detail::base64::decoded_size(s.size()), '\0');
  auto r = beast::detail::base64::decode(out.data(), s.data(), s.size());
  out.resize(r.first);
  return out;
}

// ---------------------------------------------------------------- browser sessions
// Dashboard sign-in: the token is checked once and kept here, in memory only; the browser
// receives an HttpOnly cookie with a random 256-bit secret instead. Every request re-checks
// the token exactly as a Bearer request would (revocation, expiry, roles, IP rules), so a
// session never outlives what its token allows. Only the SHA-256 of a secret is stored.
// Process-wide: one store for every listener of the node.
struct WebSession {
  std::string handle;  // public id (listing / ending sessions); not a credential
  std::string token, name, token_id, ip, user_agent;
  std::int64_t created_ms = 0, last_ms = 0, expires_ms = 0;
  bool persistent = false;
};
class WebSessions {
 public:
  static WebSessions& instance() {
    static WebSessions s;
    return s;
  }
  // Returns the cookie secret.
  std::string create(WebSession w, std::size_t max) {
    unsigned char raw[32];
    RAND_bytes(raw, sizeof raw);
    static const char* k = "0123456789abcdef";
    std::string secret;
    for (auto b : raw) secret.push_back(k[b >> 4]), secret.push_back(k[b & 15]);
    w.handle = random_hex(8);
    std::lock_guard lk(mu_);
    while (max && m_.size() >= max) {  // end the least recently used session
      auto lru = std::min_element(m_.begin(), m_.end(), [](auto& a, auto& b) { return a.second.last_ms < b.second.last_ms; });
      m_.erase(lru);
    }
    m_[auth::TokenStore::sha256_hex(secret)] = std::move(w);
    return secret;
  }
  // The live session for a cookie secret (its last use updated), or nullopt when unknown or
  // expired (an expired session is removed).
  std::optional<WebSession> touch(const std::string& secret, std::int64_t now, std::int64_t idle_ms) {
    std::lock_guard lk(mu_);
    auto it = m_.find(auth::TokenStore::sha256_hex(secret));
    if (it == m_.end()) return std::nullopt;
    if (expired(it->second, now, idle_ms)) {
      m_.erase(it);
      return std::nullopt;
    }
    it->second.last_ms = now;
    return it->second;
  }
  bool erase(const std::string& secret) {
    std::lock_guard lk(mu_);
    return m_.erase(auth::TokenStore::sha256_hex(secret)) > 0;
  }
  bool erase_handle(const std::string& handle) {
    std::lock_guard lk(mu_);
    return std::erase_if(m_, [&](auto& e) { return e.second.handle == handle; }) > 0;
  }
  std::vector<WebSession> list(std::int64_t now, std::int64_t idle_ms, const std::function<bool(const WebSession&)>& valid) {
    std::lock_guard lk(mu_);
    std::erase_if(m_, [&](auto& e) { return expired(e.second, now, idle_ms) || !valid(e.second); });
    std::vector<WebSession> out;
    for (auto& [_, w] : m_) out.push_back(w);
    std::sort(out.begin(), out.end(), [](auto& a, auto& b) { return a.last_ms > b.last_ms; });
    return out;
  }

 private:
  static bool expired(const WebSession& w, std::int64_t now, std::int64_t idle_ms) {
    return now >= w.expires_ms || (idle_ms > 0 && now - w.last_ms >= idle_ms);
  }
  std::mutex mu_;
  std::unordered_map<std::string, WebSession> m_;
};

// The session cookie of the listener on `port` ("rstratix_session_<port>": browsers do not
// separate cookies by port, so nodes on one host need distinct names).
std::string session_cookie_name(std::uint16_t port) { return "rstratix_session_" + std::to_string(port); }
std::string cookie_value(const Request& req, const std::string& name) {
  for (auto it = req.find(bhttp::field::cookie); it != req.end() && it->name() == bhttp::field::cookie; ++it) {
    std::string_view v = it->value();
    while (!v.empty()) {
      auto semi = v.find(';');
      auto part = v.substr(0, semi);
      while (!part.empty() && part.front() == ' ') part.remove_prefix(1);
      auto eq = part.find('=');
      if (eq != std::string_view::npos && part.substr(0, eq) == name) return std::string(part.substr(eq + 1));
      if (semi == std::string_view::npos) break;
      v.remove_prefix(semi + 1);
    }
  }
  return {};
}
// "host[:port]" of an Origin header ("" when absent or "null").
std::string origin_host(std::string_view origin) {
  auto p = origin.find("://");
  if (p == std::string_view::npos) return {};
  return std::string(origin.substr(p + 3));
}

std::string url_decode(std::string_view s, bool plus_is_space = true) {
  std::string out;
  for (std::size_t i = 0; i < s.size(); ++i) {
    if (s[i] == '%' && i + 2 < s.size()) {
      unsigned v = 0;
      std::from_chars(s.data() + i + 1, s.data() + i + 3, v, 16);
      out.push_back(static_cast<char>(v));
      i += 2;
    } else if (s[i] == '+' && plus_is_space) out.push_back(' ');
    else out.push_back(s[i]);
  }
  return out;
}

struct Target {
  std::vector<std::string> parts;
  std::unordered_map<std::string, std::string> query;
  std::string q(const std::string& k, std::string def = {}) const {
    auto it = query.find(k);
    return it == query.end() ? def : it->second;
  }
  std::uint64_t qn(const std::string& k, std::uint64_t def) const {
    auto v = q(k);
    std::uint64_t out = def;
    if (!v.empty()) std::from_chars(v.data(), v.data() + v.size(), out);
    return out;
  }
};

Target parse_target(std::string_view t) {
  Target out;
  auto qpos = t.find('?');
  auto path = t.substr(0, qpos);
  for (auto& p : split(std::string(path), '/'))
    if (!p.empty()) out.parts.push_back(url_decode(p, false));  // '+' is literal in paths
  if (qpos != std::string_view::npos)
    for (auto& kv : split(std::string(t.substr(qpos + 1)), '&')) {
      auto eq = kv.find('=');
      if (eq == std::string::npos) out.query[url_decode(kv)] = "";
      else out.query[url_decode(kv.substr(0, eq))] = url_decode(kv.substr(eq + 1));
    }
  return out;
}

// Which surface a request belongs to (drives listener routing and auth policy).
std::string surface_of(const std::vector<std::string>& P) {
  if (P.empty() || (P.size() == 1 && P[0] == "index.html")) return "dashboard";
  if (P[0] == "healthz" || P[0] == "readyz") return "probe";
  if (P[0] == "metrics") return "monitoring";
  if (P[0] == "ws") return "websocket";
  if (P[0] == "internal") return "internal";
  if (P.size() >= 3 && P[0] == "api" && P[1] == "v1") {
    if (P[2] == "logs") return "logging";
    if (P[2] == "metrics" || P[2] == "health") return "monitoring";
  }
  return "management";
}

unsigned status_for(Errc c) {
  switch (c) {
    case Errc::not_found: return 404;
    case Errc::already_exists: case Errc::conflict: return 409;
    case Errc::invalid_argument: return 400;
    case Errc::limit_exceeded: return 413;
    case Errc::forbidden: return 403;
    case Errc::unauthenticated: return 401;
    case Errc::no_responders: return 503;
    case Errc::rejected: return 429;
    case Errc::unavailable: return 503;
    default: return 500;
  }
}

json::object message_json(const Message& m) {
  json::object o;
  o["subject"] = m.subject;
  o["offset"] = m.offset;
  o["timestamp_ms"] = m.timestamp_ms;
  if (!m.key.empty()) o["key"] = m.key;
  if (!m.reply_to.empty()) o["reply_to"] = m.reply_to;
  if (!m.msg_id.empty()) o["msg_id"] = m.msg_id;
  if (m.priority) o["priority"] = m.priority;
  json::object h;
  for (auto& [k, v] : m.headers) h[k] = v;
  if (!h.empty()) o["headers"] = std::move(h);
  bool printable = true;
  for (unsigned char c : m.payload)
    if (c < 0x20 && c != '\n' && c != '\r' && c != '\t') {
      printable = false;
      break;
    }
  if (printable) o["data"] = m.payload;
  else o["data_b64"] = b64_encode(m.payload);
  return o;
}

Message message_from_json(const json::object& o) {
  Message m;
  m.subject = jsonu::str(o, "subject");
  m.key = jsonu::str(o, "key");
  m.reply_to = jsonu::str(o, "reply_to");
  m.msg_id = jsonu::str(o, "msg_id");
  m.priority = jsonu::num<std::uint8_t>(o, "priority", 0);
  if (auto d = jsonu::num<std::int64_t>(o, "delay_ms", 0)) m.deliver_at_ms = now_ms() + d;
  if (auto t = jsonu::num<std::int64_t>(o, "ttl_ms", 0)) m.expires_at_ms = now_ms() + t;
  for (auto& [k, v] : jsonu::obj(o, "headers"))
    if (v.is_string()) m.headers.emplace_back(std::string(k), std::string(v.as_string()));
  if (o.contains("data_b64")) m.payload = b64_decode(jsonu::str(o, "data_b64"));
  else m.payload = jsonu::str(o, "data");
  return m;
}

json::object puback_json(const PublishResult& r) {
  json::array s, q;
  for (auto& a : r.stream_acks)
    s.push_back(json::object{{"stream", a.stream}, {"partition", a.partition}, {"offset", a.offset}, {"duplicate", a.duplicate}});
  for (auto& [name, seq] : r.queued) q.push_back(json::object{{"queue", name}, {"seq", seq}});
  json::object o{{"ok", true}, {"subscribers", r.subscribers}, {"streams", std::move(s)}, {"queues", std::move(q)}};
  if (!r.errors.empty()) {  // some destinations have it and some refused it
    json::array e;
    for (auto& x : r.errors) e.push_back(json::object{{"error", errc_name(x.code)}, {"message", x.message}});
    o["errors"] = std::move(e);
  }
  return o;
}

}  // namespace

// A fetch within the delivery rate of the tenant owning the stream: refused while the
// tenant is above it (these requests cannot wait).
Result<std::vector<Message>> metered_fetch(Broker& b, const std::string& stream, std::uint32_t part, std::uint64_t offset, std::size_t max,
                                           std::size_t max_bytes) {
  auto meter = b.tenants().meter_of(stream);
  if (!meter) return b.fetch(stream, part, offset, max, max_bytes);
  auto left = meter->delivery.available();
  if (!left) {
    meter->held_back.fetch_add(1, std::memory_order_relaxed);
    return err(Errc::limit_exceeded, "the tenant is above its delivery rate; retry later");
  }
  auto r = b.fetch(stream, part, offset, static_cast<std::size_t>(std::min<std::uint64_t>(max, left)), max_bytes);
  if (r) meter->delivery.charge(r->size()), meter->delivered.fetch_add(r->size(), std::memory_order_relaxed);
  return r;
}

// ===================================================================== queues
namespace {

// A replicated queue is read and settled on its leader only, as over TCP: another node's copy
// would hand out jobs that somebody is working on.
std::optional<Error> queue_refusal(const HttpServer& srv, const std::string& name, const Queue& q) {
  if (!q.replicated()) return std::nullopt;
  auto* R = srv.replication();
  if (!R) return Error{Errc::unavailable, "queue " + name + " is replicated, and replication is not running on this node"};
  if (R->leader(name).local) return std::nullopt;
  return R->not_leader(name);
}

struct Settlement {
  std::string op;  // ack, nack, term, progress
  std::uint64_t tag = 0;
  bool multiple = false, requeue = true;
  std::int64_t delay_ms = -1;
};

// `done` runs once: at once, or for an acknowledgement on a replicated queue when a majority
// has it (then on a replication thread).
void settle(const HttpServer& srv, Broker& b, const std::string& name, const Settlement& s, std::function<void(Result<void>)> done) {
  if (!b.queue(name)) return done(err(Errc::not_found, "unknown queue"));
  auto [q, tag] = b.shard_of_tag(name, s.tag);
  if (!q) return done(err(Errc::not_found, std::format("unknown delivery tag {}", s.tag)));
  if (auto e = queue_refusal(srv, name, *q)) return done(std::unexpected(std::move(*e)));
  if (s.op == "ack" && q->replicated()) {
    auto* R = srv.replication();
    if (!R) return done(err(Errc::unavailable, "replication is stopping on this node"));
    if (auto lease = q->check_lease(tag, 0); !lease) return done(std::move(lease));
    return R->settle(name, s.multiple ? q->ack_range(tag) : std::vector<std::uint64_t>{tag}, std::move(done));
  }
  done(s.op == "ack"    ? q->ack(tag, s.multiple)
       : s.op == "nack" ? q->nack(tag, s.requeue, s.delay_ms)
       : s.op == "term" ? q->term(tag)
                        : q->in_progress(tag));
}

// From every shard, each time starting with another one.
std::vector<Delivery> pull(Broker& b, const std::string& name, std::size_t max) {
  static std::atomic<std::size_t> next{0};
  auto all = b.shards(name);
  std::vector<Delivery> out;
  auto first = all.size() > 1 ? next.fetch_add(1, std::memory_order_relaxed) : 0;
  for (std::size_t i = 0; i < all.size() && out.size() < max; ++i) {
    auto k = static_cast<std::uint32_t>((first + i) % all.size());
    for (auto& d : all[k]->pull(0, max - out.size())) {
      if (all.size() > 1) d.tag = shard_tag(k, d.tag);
      out.push_back(std::move(d));
    }
  }
  return out;
}

}  // namespace

// ===================================================================== WebSocket session
template <class WsStream>
class WsSession : public std::enable_shared_from_this<WsSession<WsStream>> {
 public:
  WsSession(HttpServer& srv, WsStream ws, auth::Principal p, bool authed, std::string peer)
      : srv_(srv), b_(srv.broker()), ws_(std::move(ws)), signal_(ws_.get_executor()), watch_timer_(ws_.get_executor()), check_timer_(ws_.get_executor()), owner_(b_.new_owner_id()),
        principal_(std::move(p)), authed_(authed), peer_(std::move(peer)) {
    conn_ = b_.connections().open(owner_, "ws", peer_);
    b_.connections().identify(conn_, principal_.name, "websocket", principal_.token_id, principal_.tenant);
    signal_.expires_at(asio::steady_timer::time_point::max());
    check_timer_.expires_at(asio::steady_timer::time_point::max());
    max_pending_ = b_.config().max_pending_bytes;
    m_ws_sessions.add(1);
  }
  ~WsSession() { m_ws_sessions.add(-1); }

  awaitable<void> run(const Request& req) {
    auto self = this->shared_from_this();
    ws_.set_option(ws::stream_base::timeout::suggested(beast::role_type::server));
    co_await ws_.async_accept(req, use_awaitable);
    asio::co_spawn(ws_.get_executor(), [self]() -> awaitable<void> { co_await self->writer(); }, asio::detached);
    asio::co_spawn(ws_.get_executor(), [self]() -> awaitable<void> { co_await self->check_credentials(); }, asio::detached);
    try {
      beast::flat_buffer buf;
      for (;;) {
        co_await ws_.async_read(buf, use_awaitable);
        auto text = beast::buffers_to_string(buf.data());
        buf.consume(buf.size());
        if (conn_) {
          conn_->frames_in++;
          conn_->bytes_in += text.size();
          conn_->last_activity = now_ms();
        }
        handle(text);
      }
    } catch (const std::exception& e) {
      log::debug("websocket {} closed: {}", owner_, e.what());
    }
    closed_ = true;
    if (log_sub_) log::unsubscribe(log_sub_);
    signal_.cancel();
    watch_timer_.cancel();
    check_timer_.cancel();
    b_.on_disconnect(owner_);
    b_.connections().close(owner_, close_reason_);
  }

 private:
  void send(json::object o, bool droppable = false) {
    auto s = json::serialize(o);
    bool schedule = false;
    {
      std::lock_guard lk(mu_);
      if (max_pending_ && pending_ + s.size() > max_pending_) {
        if (droppable) return;
        overflow_ = true;
      } else {
        pending_ += s.size();
        out_.push_back(std::move(s));
      }
      if (!scheduled_) schedule = scheduled_ = true;
    }
    if (schedule) {
      auto self = this->shared_from_this();
      asio::post(ws_.get_executor(), [self] { self->signal_.cancel(); });
    }
  }

  awaitable<void> writer() {
    auto self = this->shared_from_this();
    while (!closed_) {
      std::deque<std::string> batch;
      bool overflow;
      {
        std::lock_guard lk(mu_);
        batch.swap(out_);
        pending_ = 0;
        overflow = overflow_;
        if (batch.empty()) scheduled_ = false;
      }
      if (overflow) {
        boost::system::error_code ec;
        co_await ws_.async_close(ws::close_code::policy_error, asio::redirect_error(use_awaitable, ec));
        co_return;
      }
      if (batch.empty()) {
        boost::system::error_code ec;
        co_await signal_.async_wait(asio::redirect_error(use_awaitable, ec));
        continue;
      }
      for (auto& m : batch) {
        boost::system::error_code ec;
        ws_.text(true);
        co_await ws_.async_write(asio::buffer(m), asio::redirect_error(use_awaitable, ec));
        if (ec) co_return;
      }
    }
  }

  void error(const json::object& req, const Error& e) {
    send(json::object{{"type", "error"}, {"id", req.contains("id") ? req.at("id") : json::value()},
                      {"code", errc_name(e.code)}, {"message", e.message}});
  }
  void ok(const json::object& req, json::object extra = {}) {
    extra["type"] = "ok";
    if (req.contains("id")) extra["id"] = req.at("id");
    send(std::move(extra));
  }

  // Ends the session when its token expires or is revoked, also while it only listens.
  awaitable<void> check_credentials() {
    auto self = this->shared_from_this();
    while (!closed_) {
      if (authed_ && !srv_.principal_still_valid(principal_)) {
        log::emit(log::Level::warn, "auth", "closing session: access token revoked or expired",
                  {{"connection", std::to_string(owner_)}, {"principal", principal_.name}, {"token_id", principal_.token_id}});
        close_reason_ = "token revoked or expired";
        beast::get_lowest_layer(ws_).close();  // run() ends the session
        co_return;
      }
      // An expiry is known in advance; whether a token was revoked has to be asked.
      std::int64_t wait = authed_ && !principal_.token_id.empty() ? 1000 : std::numeric_limits<std::int64_t>::max();
      if (authed_ && principal_.expires_at_ms) wait = std::min(wait, std::max<std::int64_t>(1, principal_.expires_at_ms - now_ms()));
      wait = std::min<std::int64_t>(wait, 3'600'000);  // the clock may be set meanwhile
      check_timer_.expires_after(std::chrono::milliseconds(wait));
      boost::system::error_code ec;
      co_await check_timer_.async_wait(asio::redirect_error(use_awaitable, ec));
    }
  }

  // A node that no longer leads a replicated queue lets go of its consumers. Theirs would wait
  // for ever: they are told to attach to the new leader.
  awaitable<void> watch() {
    auto self = this->shared_from_this();
    while (!closed_ && !watched_.empty()) {
      boost::system::error_code ec;
      watch_timer_.expires_after(std::chrono::milliseconds(500));
      co_await watch_timer_.async_wait(asio::redirect_error(use_awaitable, ec));
      for (auto it = watched_.begin(); it != watched_.end() && !closed_;) {
        auto& [qn, cid] = *it;
        auto q = b_.queue(qn);
        std::optional<Error> e;
        if (!q) e = Error{Errc::not_found, "queue " + qn + " was deleted"};
        else if (e = queue_refusal(srv_, qn, *q); !e && !q->owns_consumer(cid, owner_)) e = Error{Errc::unavailable, "the leader of queue " + qn + " changed; consume again"};
        if (!e) {
          ++it;
          continue;
        }
        if (q) q->remove_consumer(cid);
        send(json::object{{"type", "canceled"}, {"queue", qn}, {"consumer", cid}, {"code", errc_name(e->code)}, {"message", e->message}});
        it = watched_.erase(it);
      }
    }
    watching_ = false;
  }

  void handle(const std::string& text) {
    boost::system::error_code ec;
    auto v = json::parse(text, ec);
    if (ec || !v.is_object()) {
      send(json::object{{"type", "error"}, {"message", "expected JSON object"}});
      return;
    }
    auto& o = v.as_object();
    auto op = jsonu::str(o, "op");
    if (op == "connect") {
      auth::Credentials c{jsonu::str(o, "user"), jsonu::str(o, "password"), jsonu::str(o, "token"), {}, peer_, "ws", "websocket"};
      auto pol = srv_.policy("websocket");
      std::string method = c.token.empty() ? "password" : "token";
      Result<auth::Principal> r = err(Errc::unauthenticated, "authentication method '" + method + "' is not allowed");
      if (pol.mode == "none" || pol.allows(method)) r = srv_.auth().authenticate(c);
      if (r) {
        if (auto confined = b_.tenants().confines(r->tenant)) r->confined = *confined;
        else r = std::unexpected(confined.error());
      }
      log::audit(c.user, "ws.connect", "websocket", r.has_value());
      if (!r) return error(o, r.error());
      principal_ = *r;
      authed_ = true;
      check_timer_.cancel();  // other credentials, another expiry
      return ok(o, json::object{{"principal", principal_.name}});
    }
    if (!authed_) return error(o, {Errc::unauthenticated, "send {\"op\":\"connect\"} first"});
    if (op == "pub") {
      auto m = message_from_json(o);
      if (!principal_.can_publish(m.subject)) return error(o, {Errc::forbidden, "publish not permitted"});
      if (b_.admission().publish.load(std::memory_order_relaxed) == PublishGate::reject) {
        b_.admission().publishes_rejected.fetch_add(1, std::memory_order_relaxed);
        return error(o, {Errc::unavailable, "node is under resource pressure: publish refused, retry later"});
      }
      if (principal_.confined)
        if (auto q = b_.tenants().admit_publish(principal_.tenant, 1, m.approx_bytes(), m.payload.size(), true); !q) return error(o, q.error());
      storage::DeferScope ds;
      auto r = b_.publish(std::move(m));
      if (!r) return error(o, r.error());
      auto tickets = ds.take();
      if (tickets.empty()) return ok(o, puback_json(*r));
      // fsync=always: reply from the group-commit completion, not by blocking the loop
      auto self = this->shared_from_this();
      storage::SyncService::instance().request(std::move(tickets), [self, req = json::object(o), ack = puback_json(*r)](int err) mutable {
        if (err) self->error(req, {Errc::internal, std::format("durable write failed: {}", std::strerror(err))});
        else self->ok(req, std::move(ack));
      });
      return;
    }
    if (op == "sub") {
      auto subject = jsonu::str(o, "subject");
      auto sid = jsonu::num<std::uint64_t>(o, "sid", next_sid_++);
      if (!valid_filter(subject)) return error(o, {Errc::invalid_argument, "invalid subject"});
      if (!principal_.can_subscribe(subject)) return error(o, {Errc::forbidden, "subscribe not permitted"});
      auto sub = std::make_shared<Subscription>();
      sub->owner = owner_;
      sub->filter = subject;
      sub->queue_group = jsonu::str(o, "queue_group");
      sub->max_msgs = jsonu::num<std::uint64_t>(o, "max_msgs", 0);
      std::weak_ptr<WsSession> weak = this->shared_from_this();
      sub->deliver = [weak, sid](const Message& m) {
        if (auto s = weak.lock()) {
          auto j = message_json(m);
          j["type"] = "msg";
          j["sid"] = sid;
          s->send(std::move(j), true);
        }
      };
      subs_[sid] = b_.subscribe(sub);
      return ok(o, json::object{{"sid", sid}});
    }
    if (op == "unsub") {
      auto sid = jsonu::num<std::uint64_t>(o, "sid", 0);
      if (auto it = subs_.find(sid); it != subs_.end()) b_.unsubscribe(it->second), subs_.erase(it);
      return ok(o);
    }
    if (op == "consume") {
      auto qn = jsonu::str(o, "queue");
      if (!principal_.can_consume(qn)) return error(o, {Errc::forbidden, "consume not permitted"});
      auto q = b_.queue(qn);
      if (!q) return error(o, {Errc::not_found, "unknown queue"});
      if (auto e = queue_refusal(srv_, qn, *q)) return error(o, *e);
      std::weak_ptr<WsSession> weak = this->shared_from_this();
      auto prefetch = jsonu::num<std::uint32_t>(o, "prefetch", 1);
      // One consumer per shard; the client sees the id of the first.
      auto all = b_.shards(qn);
      auto primary = std::make_shared<std::atomic<std::uint64_t>>(0);
      std::vector<std::uint64_t> ids;
      for (std::uint32_t k = 0; k < all.size(); ++k) {
        auto id = all[k]->add_consumer(owner_, prefetch, [weak, qn, k, primary, sharded = all.size() > 1](Delivery d) {
          auto s = weak.lock();
          if (!s) return;
          auto j = message_json(d.message());
          j["type"] = "deliver";
          j["queue"] = qn;
          j["tag"] = sharded ? shard_tag(k, d.tag) : d.tag;
          j["consumer"] = k == 0 ? d.consumer : primary->load();
          j["delivery_count"] = d.delivery_count;
          j["redelivered"] = d.redelivered;
          s->send(std::move(j));
        });
        if (!id) {
          for (std::size_t i = 0; i < ids.size(); ++i) all[i]->remove_consumer(ids[i]);
          return error(o, {Errc::limit_exceeded, "worker limit reached on this node (max_workers); retry later"});
        }
        if (k == 0) primary->store(id);
        ids.push_back(id);
      }
      if (ids.empty()) return error(o, {Errc::not_found, "unknown queue"});
      if (q->replicated()) {
        watched_.emplace(qn, ids.front());
        if (!watching_) {
          watching_ = true;
          asio::co_spawn(ws_.get_executor(), [self = this->shared_from_this()]() -> awaitable<void> { co_await self->watch(); }, asio::detached);
        }
      }
      return ok(o, json::object{{"consumer", ids.front()}});
    }
    if (op == "ack" || op == "nack" || op == "term" || op == "progress") {
      auto qn = jsonu::str(o, "queue");
      if (!principal_.can_consume(qn)) return error(o, {Errc::forbidden, "consume not permitted"});
      Settlement s{op, jsonu::num<std::uint64_t>(o, "tag", 0), jsonu::boolean(o, "multiple"), jsonu::boolean(o, "requeue", true),
                   jsonu::num<std::int64_t>(o, "delay_ms", -1)};
      json::object id;
      if (o.contains("id")) id["id"] = o.at("id");
      return settle(srv_, b_, qn, s, [self = this->shared_from_this(), id = std::move(id)](Result<void> r) {
        if (r) self->ok(id);
        else self->error(id, r.error());
      });
    }
    if (op == "fetch") {
      auto st = jsonu::str(o, "stream");
      if (!principal_.can_consume(st)) return error(o, {Errc::forbidden, "consume not permitted"});
      if (auto s = b_.stream(st); s && s->slow(jsonu::num<std::uint32_t>(o, "partition", 0), jsonu::num<std::uint64_t>(o, "offset", 0)))
        return error(o, {Errc::invalid_argument, "these messages are in the object store: read them with GET /api/v1/streams/{name}/messages"});
      auto r = metered_fetch(b_, st, jsonu::num<std::uint32_t>(o, "partition", 0), jsonu::num<std::uint64_t>(o, "offset", 0),
                        jsonu::num<std::size_t>(o, "max", 100), jsonu::num<std::size_t>(o, "max_bytes", 1 << 20));
      if (!r) return error(o, r.error());
      json::array a;
      for (auto& m : *r) a.push_back(message_json(m));
      return ok(o, json::object{{"messages", std::move(a)}});
    }
    if (!srv_.auth().required() || principal_.token_id.empty() || srv_.principal_still_valid(principal_)) {
    } else {
      return error(o, {Errc::unauthenticated, "access token revoked or expired"});
    }
    if (op == "logs.follow") {
      if (!principal_.has(auth::cap::logs_read)) return error(o, {Errc::forbidden, "logs.read capability required"});
      log::Query q;
      q.service = jsonu::str(o, "service");
      q.node = jsonu::str(o, "node");
      q.component = jsonu::str(o, "component");
      q.search = jsonu::str(o, "search");
      q.trace_id = jsonu::str(o, "trace_id");
      q.min_level = log::parse_level(jsonu::str(o, "level", "trace"));
      if (log_sub_) log::unsubscribe(log_sub_);
      std::weak_ptr<WsSession> weak = this->shared_from_this();
      log_sub_ = log::subscribe([weak, q](const log::Record& r) {
        if (!log::matches(r, q)) return;
        if (auto s = weak.lock()) {
          boost::system::error_code ec;
          auto rec = json::parse(r.to_json(), ec);
          s->send(json::object{{"type", "log"}, {"record", std::move(rec)}}, true);
        }
      });
      return ok(o);
    }
    if (op == "logs.unfollow") {
      if (log_sub_) log::unsubscribe(log_sub_), log_sub_ = 0;
      return ok(o);
    }
    if (op == "admin") {
      auto r = srv_.admin(principal_, jsonu::obj(o, "request"), AdminContext{random_hex(16), random_hex(8), peer_, "ws"});
      if (!r) return error(o, r.error());
      return ok(o, json::object{{"result", *r}});
    }
    error(o, {Errc::invalid_argument, "unknown op " + op});
  }

  HttpServer& srv_;
  Broker& b_;
  WsStream ws_;
  asio::steady_timer signal_, watch_timer_, check_timer_;
  std::string close_reason_ = "websocket closed";
  std::set<std::pair<std::string, std::uint64_t>> watched_;  // consumers of replicated queues
  bool watching_ = false;
  std::uint64_t owner_;
  auth::Principal principal_;
  bool authed_;
  std::string peer_;
  std::shared_ptr<ConnectionStats> conn_;
  std::uint64_t log_sub_ = 0;
  bool closed_ = false;
  std::mutex mu_;
  std::deque<std::string> out_;
  std::size_t pending_ = 0, max_pending_ = 0;
  bool scheduled_ = false, overflow_ = false;
  std::unordered_map<std::uint64_t, std::uint64_t> subs_;
  std::uint64_t next_sid_ = 1;
};

// ===================================================================== HTTP session
template <class Stream>
class HttpSession : public std::enable_shared_from_this<HttpSession<Stream>> {
 public:
  HttpSession(HttpServer& srv, Stream s) : srv_(srv), b_(srv.broker()), stream_(std::move(s)) {}

  awaitable<void> run() {
    auto self = this->shared_from_this();
    try {
      if constexpr (!std::is_same_v<Stream, beast::tcp_stream>) {
        beast::get_lowest_layer(stream_).expires_after(std::chrono::seconds(30));
        co_await stream_.async_handshake(asio::ssl::stream_base::server, use_awaitable);
      }
      beast::flat_buffer buf;
      for (;;) {
        beast::get_lowest_layer(stream_).expires_after(std::chrono::seconds(60));
        bhttp::request_parser<bhttp::string_body> parser;
        parser.header_limit(16 * 1024);  // the token of an identity provider can fill most of the usual 8 KiB
        auto mp = b_.config().max_payload;
        parser.body_limit(mp ? mp + 4096 : std::numeric_limits<std::uint64_t>::max());
        co_await bhttp::async_read(stream_, buf, parser, use_awaitable);
        auto req = parser.release();
        m_http_requests.inc();
        if (ws::is_upgrade(req)) {
          auto target = parse_target(req.target());
          if (target.parts.size() == 1 && target.parts[0] == "ws") {
            beast::get_lowest_layer(stream_).expires_never();
            if (!srv_.serves("websocket")) break;
            if (!b_.admission().admit_connection(b_.connections().active())) {  // WebSocket sessions count as connections
              auto res = reply_err({Errc::unavailable, "node is at its connection limit or under resource pressure; retry later"});
              res.set(bhttp::field::retry_after, "1");
              res.keep_alive(false);
              res.prepare_payload();
              co_await bhttp::async_write(stream_, res, use_awaitable);
              break;
            }
            // Not a structured binding: GCC 15 does not destroy one that lives across co_await.
            auto who = principal_for(req, "ws", "websocket");
            auto peer = peer_ip();
            auto wss = std::make_shared<WsSession<ws::stream<Stream>>>(srv_, ws::stream<Stream>(std::move(stream_)), who.first, who.second, peer);
            co_await wss->run(req);
            co_return;
          }
        }
        // Request / trace correlation: honour incoming ids, otherwise create them.
        ctx_ = AdminContext{};
        ctx_.request_id = std::string(req["X-Request-Id"]);
        if (ctx_.request_id.empty() || ctx_.request_id.size() > 128) ctx_.request_id = random_hex(8);
        auto span = trace::start(std::string(req.method_string()) + " " + std::string(req.target().substr(0, req.target().find('?'))), trace::Kind::server, req["traceparent"]);
        ctx_.trace_id = span ? span->context().trace_id : trace_id_from_traceparent(req["traceparent"]);
        if (ctx_.trace_id.empty()) ctx_.trace_id = random_hex(16);
        ctx_.peer_ip = peer_ip();
        ctx_.channel = "http";
        Response res;
        std::vector<storage::SyncTicket> tickets;
        log::set_thread_service("http-listener");
        // Heavy management requests run on the blocking pool (exec router); durable
        // writes made by the request are awaited asynchronously before replying.
        auto handle_req = [this, &req, &tickets] {
          log::Scope scope("http", ctx_.trace_id, ctx_.request_id);
          storage::DeferScope ds;
          auto r = route(req);
          tickets = ds.take();
          return r;
        };
        try {
          auto wl = exec::http_workload(req.method_string(), req.target());
          if (wl.empty() && waits_for_majority(req)) wl = "replicated_publish";
          if (wl.empty() && waits_for_object_store(req)) wl = "tier_read";
          res = co_await exec::offload(std::move(wl), std::move(handle_req));
        } catch (const exec::Overloaded& e) {
          res = reply_err({Errc::unavailable, e.what()});
          res.set(bhttp::field::retry_after, "1");
        }
        if (!tickets.empty()) {
          if (int err = co_await storage::async_durable(std::move(tickets), use_awaitable))
            res = reply_err({Errc::internal, std::format("durable write failed: {}", std::strerror(err))});
        }
        res.set("X-Request-Id", ctx_.request_id);
        res.set("traceparent", span ? trace::to_traceparent(span->context()) : make_traceparent(ctx_.trace_id));
        if (span) {
          span->attr("http.response.status_code", static_cast<std::int64_t>(res.result_int()));
          span->attr("http.request.method", std::string(req.method_string()));
          span->attr("client.address", ctx_.peer_ip);
          if (res.result_int() < 500) span->ok();
          else span->fail("HTTP " + std::to_string(res.result_int()));
          span.reset();
        }
        res.keep_alive(req.keep_alive());
        res.prepare_payload();
        co_await bhttp::async_write(stream_, res, use_awaitable);
        if (!res.keep_alive()) break;
      }
    } catch (const std::exception& e) {
      log::debug("http session ended: {}", e.what());
    }
    boost::system::error_code ec;
    beast::get_lowest_layer(stream_).socket().shutdown(tcp::socket::shutdown_send, ec);
  }

 private:
  std::string peer_ip() {
    boost::system::error_code ec;
    auto ep = beast::get_lowest_layer(stream_).socket().remote_endpoint(ec);
    return ec ? std::string("?") : ep.address().to_string();
  }

  // A session cookie counts only on requests a page of this node made itself: fetches carry
  // the X-RStratix-Session header (other sites cannot add it without a CORS grant, which this
  // server never gives), WebSocket upgrades an Origin equal to the Host. This blocks
  // cross-site request forgery and cross-site WebSocket hijacking.
  static bool session_request(const Request& req, std::string_view channel) {
    if (channel == "ws") {
      auto host = std::string(req[bhttp::field::host]);
      return !host.empty() && origin_host(req[bhttp::field::origin]) == host;
    }
    return req.find("X-RStratix-Session") != req.end();
  }
  bool tls() const { return !std::is_same_v<Stream, beast::tcp_stream>; }
  std::string session_cookie(const std::string& value, std::int64_t max_age_s, bool persistent) {
    auto c = session_cookie_name(srv_.port()) + "=" + value + "; Path=/; HttpOnly; SameSite=Strict";
    if (tls() || b_.config().session_cookie_secure) c += "; Secure";
    if (persistent || max_age_s == 0) c += "; Max-Age=" + std::to_string(max_age_s);
    return c;
  }
  json::object session_json(const WebSession& w) {
    auto idle = b_.config().session_idle_ms;
    return {{"id", w.handle},
            {"principal", w.name},
            {"token_id", w.token_id},
            {"ip", w.ip},
            {"user_agent", w.user_agent},
            {"created_ms", w.created_ms},
            {"last_used_ms", w.last_ms},
            {"expires_ms", idle > 0 ? std::min(w.expires_ms, w.last_ms + idle) : w.expires_ms},
            {"persistent", w.persistent}};
  }

  // Cache over HTTP (docs/CACHE.md):
  //   GET    /api/v1/cache                         statistics            (cache.read)
  //   GET    /api/v1/cache/keys?match=&cursor=&count=   key scan         (cache.read)
  //   GET    /api/v1/cache/keys/<key>[?raw=true]   value and TTL         (cache.read)
  //   PUT    /api/v1/cache/keys/<key>              {"value","ttl_ms","nx","xx"} or raw body (?ttl_ms=)  (cache.write)
  //   DELETE /api/v1/cache/keys/<key>                                    (cache.write)
  //   POST   /api/v1/cache/flush                   delete every key      (cache.admin)
  std::optional<Response> cache_route(const Request& req, const std::vector<std::string>& P, const Target& t) {
    if (P.size() < 3 || P[0] != "api" || P[1] != "v1" || P[2] != "cache") return std::nullopt;
    if (!b_.config().cache_enabled) return reply_err({Errc::unavailable, "the cache is disabled on this node (cache_enabled = false)"});
    auto [p, authed] = principal_for(req, "http", "management");
    if (!authed) {
      auto res = reply_err({Errc::unauthenticated, "authentication required"});
      res.set(bhttp::field::www_authenticate, "Bearer");
      return res;
    }
    auto need = [&](const char* cap) -> std::optional<Response> {
      bool ok = p.has(cap) || (std::string_view(cap) == "cache.read" && p.has("cache.write"));
      if (ok) return std::nullopt;
      return reply_err({Errc::forbidden, std::string("requires ") + cap});
    };
    auto& c = b_.cache();
    auto method = req.method();
    if (P.size() == 3 && method == bhttp::verb::get) {
      if (auto e = need("cache.read")) return e;
      auto st = c.stats();
      double ratio = st.hits + st.misses ? static_cast<double>(st.hits) / static_cast<double>(st.hits + st.misses) : 0.0;
      json::object by_type;
      for (int ty = 0; ty < 5; ++ty) by_type[cache::type_name(static_cast<cache::Type>(ty))] = st.keys_by_type[ty];
      auto cs = c.settings();
      return reply_json(200, json::object{{"keys", st.keys},
                                          {"keys_by_type", std::move(by_type)},
                                          {"eviction_samples", cs.samples},
                                          {"compact_max_entries", cs.compact_max_entries},
                                          {"compact_max_value_bytes", cs.compact_max_value},
                                          {"keys_with_ttl", st.keys_with_ttl},
                                          {"memory_bytes", st.used_memory},
                                          {"max_memory_bytes", st.max_memory},
                                          {"eviction_policy", std::string(cache::policy_name(st.policy))},
                                          {"hits", st.hits},
                                          {"misses", st.misses},
                                          {"hit_ratio", ratio},
                                          {"writes", st.writes},
                                          {"deletes", st.deletes},
                                          {"expired", st.expired},
                                          {"evicted", st.evicted},
                                          {"oom_rejections", st.oom_rejections},
                                          {"shards", st.shards},
                                          {"threading", st.single ? "single" : b_.config().cache_threading},
                                          {"threads", metrics::Registry::global().gauge("rstratix_cache_threads").value()},
                                          {"table_slots", st.table_slots},
                                          {"snapshot", snapshot_json(c)},
                                          {"commands", metrics::Registry::global().counter("rstratix_cache_commands_total").value()},
                                          {"connections", metrics::Registry::global().gauge("rstratix_cache_connections").value()}});
    }
    if (c.loading()) return reply_err({Errc::unavailable, "the cache is loading its snapshot"});
    if (P.size() == 4 && P[3] == "flush" && method == bhttp::verb::post) {
      if (auto e = need("cache.admin")) return e;
      c.flush();
      log::audit(p.name, "cache.flush", "cache", true);
      return reply_json(200, json::object{{"flushed", true}});
    }
    if (P.size() == 4 && P[3] == "keys" && method == bhttp::verb::get) {
      if (auto e = need("cache.read")) return e;
      std::uint64_t cur = t.qn("cursor", 0);
      auto count = std::clamp<std::uint64_t>(t.qn("count", 100), 1, 10000);
      auto match = t.q("match", "*");
      std::optional<cache::Type> type;
      if (auto ty = t.q("type"); !ty.empty()) {
        for (int k = 0; k < 5; ++k)
          if (ty == cache::type_name(static_cast<cache::Type>(k))) type = static_cast<cache::Type>(k);
        if (!type) return reply_err({Errc::invalid_argument, "type must be string, hash, list, set or zset"});
      }
      std::vector<std::string> names;
      auto next = c.scan(cur, match, count, [&](std::string_view k) { names.emplace_back(k); }, type);
      json::array keys;
      bool detail = t.q("detail") == "true" || t.q("detail") == "1";
      for (auto& k : names) {
        if (!detail) {
          keys.push_back(json::string(k));
          continue;
        }
        auto ty = c.type(k);
        if (!ty) continue;  // expired meanwhile
        keys.push_back(json::object{{"key", k}, {"type", std::string(cache::type_name(*ty))}, {"ttl_ms", c.pttl(k)},
                                    {"memory_bytes", c.memory_usage(k).value_or(0)}});
      }
      return reply_json(200, json::object{{"cursor", std::to_string(next)}, {"keys", std::move(keys)}});
    }
    if (P.size() >= 5 && P[3] == "keys") {
      std::string key = P[4];
      for (std::size_t i = 5; i < P.size(); ++i) key += "/" + P[i];  // keys may contain '/'
      if (method == bhttp::verb::get) {
        if (auto e = need("cache.read")) return e;
        auto ty = c.type(key);
        if (!ty) return reply_err({Errc::not_found, "no such key"});
        if (*ty != cache::Type::string) return reply_json(200, collection_json(c, key, *ty, t));
        std::string v;
        if (!c.get(key, [&](std::string_view x) { v.assign(x); })) return reply_err({Errc::not_found, "no such key"});
        auto ttl = c.pttl(key);
        if (t.q("raw") == "true" || t.q("raw") == "1") {
          auto res = reply(200, std::move(v), "application/octet-stream");
          res.set("X-RStratix-TTL-Ms", std::to_string(ttl));
          return res;
        }
        json::object o{{"key", key}, {"type", "string"}, {"ttl_ms", ttl}, {"length", v.size()},
                       {"memory_bytes", c.memory_usage(key).value_or(0)}, {"encoding", c.encoding(key).value_or("")}};
        if (valid_utf8(v)) o["value"] = v;
        else o["value_base64"] = b64_encode(v);
        return reply_json(200, o);
      }
      if (method == bhttp::verb::put) {
        if (auto e = need("cache.write")) return e;
        std::string value;
        cache::SetOptions so;
        std::int64_t ttl = static_cast<std::int64_t>(t.qn("ttl_ms", 0));
        if (req[bhttp::field::content_type].starts_with("application/json")) {
          boost::system::error_code ec;
          auto v = json::parse(req.body(), ec);
          if (ec || !v.is_object() || (!v.as_object().contains("value") && !v.as_object().contains("value_base64")))
            return reply_err({Errc::invalid_argument, "body must be {\"value\": \"...\"} (or value_base64), optional ttl_ms, nx, xx"});
          auto& o = v.as_object();
          value = o.contains("value") ? jsonu::str(o, "value") : b64_decode(jsonu::str(o, "value_base64"));
          if (auto* x = o.if_contains("ttl_ms"); x && x->is_number()) ttl = x->to_number<std::int64_t>();
          if (auto* x = o.if_contains("nx"); x && x->is_bool()) so.nx = x->as_bool();
          if (auto* x = o.if_contains("xx"); x && x->is_bool()) so.xx = x->as_bool();
        } else {
          value = req.body();
        }
        if (ttl < 0) return reply_err({Errc::invalid_argument, "ttl_ms must be positive"});
        if (ttl) so.expire_at_ms = now_ms() + ttl;
        auto r = c.set(key, value, so);
        if (r == cache::Status::not_set) return reply_json(409, json::object{{"error", "conflict"}, {"message", so.nx ? "key exists (nx)" : "key does not exist (xx)"}});
        if (r == cache::Status::oom) return reply_err({Errc::unavailable, std::string(cache::status_message(r))});
        if (r != cache::Status::ok) return reply_err({Errc::invalid_argument, std::string(cache::status_message(r))});
        return reply_json(200, json::object{{"key", key}, {"stored", true}, {"ttl_ms", ttl ? ttl : -1}});
      }
      if (method == bhttp::verb::delete_) {
        if (auto e = need("cache.write")) return e;
        return reply_json(200, json::object{{"key", key}, {"deleted", c.del(key)}});
      }
    }
    return reply_err({Errc::not_found, "no such cache endpoint"});
  }
  // A collection: its size, encoding, memory and up to `limit` elements (?limit=, default 100).
  static json::value text_or_b64(std::string_view v) {
    if (valid_utf8(v)) return json::string(v);
    return json::object{{"base64", b64_encode(v)}};
  }
  static json::value snapshot_json(cache::Cache& c) {
    auto* s = c.snapshots();
    if (!s) return nullptr;
    auto i = s->info();
    return json::object{{"loading", i.loading}, {"load_error", i.load_error}, {"loaded_keys", i.loaded_keys}, {"in_progress", i.saving},
                        {"content_ms", i.last_content_ms}, {"keys", i.last_keys}, {"bytes", i.last_bytes}, {"took_ms", i.last_took_ms},
                        {"ok", i.last_ok}, {"error", i.last_error}, {"interval_s", s->settings().interval_s}};
  }
  json::object collection_json(cache::Cache& c, const std::string& key, cache::Type ty, const Target& t) {
    auto limit = std::clamp<std::uint64_t>(t.qn("limit", 100), 1, 10000);
    json::object o{{"key", key}, {"type", std::string(cache::type_name(ty))}, {"ttl_ms", c.pttl(key)},
                   {"memory_bytes", c.memory_usage(key).value_or(0)}, {"encoding", c.encoding(key).value_or("")}};
    json::array items;
    std::size_t len = 0;
    c.with(key, ty, cache::Access::read, [&](cache::Obj* x) {
      if (!x) return;
      len = x->size();
      std::size_t n = 0;
      switch (ty) {
        case cache::Type::hash:
          static_cast<cache::HashObj*>(x)->map().for_each([&](std::string_view f, std::string_view v) {
            if (n++ < limit) items.push_back(json::object{{"field", text_or_b64(f)}, {"value", text_or_b64(v)}});
          });
          break;
        case cache::Type::set:
          static_cast<cache::SetObj*>(x)->map().for_each([&](std::string_view m, std::string_view) {
            if (n++ < limit) items.push_back(text_or_b64(m));
          });
          break;
        case cache::Type::list:
          static_cast<cache::ListObj*>(x)->range(0, static_cast<std::int64_t>(limit) - 1, [&](std::string_view v) { items.push_back(text_or_b64(v)); });
          break;
        case cache::Type::zset:
          static_cast<cache::ZSetObj*>(x)->range_rank(0, limit - 1, false, [&](std::string_view m, double sc) {
            items.push_back(json::object{{"member", text_or_b64(m)}, {"score", std::isfinite(sc) ? json::value(sc) : json::value(cache::format_score(sc))}});
          });
          break;
        case cache::Type::string: break;
      }
    });
    o["length"] = len;
    o["items"] = std::move(items);
    o["truncated"] = len > limit;
    return o;
  }
  static bool valid_utf8(std::string_view s) {
    std::size_t i = 0;
    while (i < s.size()) {
      auto c = static_cast<unsigned char>(s[i]);
      std::size_t n = c < 0x80 ? 1 : (c >> 5) == 6 ? 2 : (c >> 4) == 14 ? 3 : (c >> 3) == 30 ? 4 : 0;
      if (!n || i + n > s.size()) return false;
      for (std::size_t k = 1; k < n; ++k)
        if ((static_cast<unsigned char>(s[i + k]) >> 6) != 2) return false;
      i += n;
    }
    return true;
  }

  // Browser sessions:
  //   POST   /api/v1/session {"token": "...", "remember": bool}  sign in; sets the cookie
  //   GET    /api/v1/session                                     this browser's session
  //   DELETE /api/v1/session                                     sign out; clears the cookie
  //   GET    /api/v1/auth/web-sessions                           all sessions (audit.read)
  //   DELETE /api/v1/auth/web-sessions/<id>                      end one (token.manage)
  std::optional<Response> session_route(const Request& req, const std::vector<std::string>& P) {
    if (P.size() < 3 || P[0] != "api" || P[1] != "v1") return std::nullopt;
    auto method = req.method();
    auto name = session_cookie_name(srv_.port());
    if (P.size() == 3 && P[2] == "session") {
      if (method == bhttp::verb::post) {
        auto pol = srv_.policy("management");
        if (pol.mode == "none")
          return reply_err({Errc::invalid_argument, "authentication is disabled on this node: no sign-in is needed"});
        if (!pol.allows("token")) return reply_err({Errc::forbidden, "token sign-in is not allowed on this listener"});
        boost::system::error_code ec;
        auto v = json::parse(req.body(), ec);
        if (ec || !v.is_object()) return reply_err({Errc::invalid_argument, "body must be a JSON object with \"token\""});
        auto token = jsonu::str(v.as_object(), "token", "");
        if (token.empty()) return reply_err({Errc::invalid_argument, "\"token\" is required"});
        bool remember = false;
        if (auto* r = v.as_object().if_contains("remember"); r && r->is_bool()) remember = r->as_bool();
        auth::Credentials c;
        c.peer_ip = peer_ip();
        c.channel = "http";
        c.surface = "management";
        c.token = token;
        auto r = srv_.auth().authenticate(c);
        if (!r) {
          b_.connections().reject("http authentication failed");
          log::audit("token", "http.session", "management", false);
          auto res = reply_err({Errc::unauthenticated, "the access token is not valid"});
          res.set(bhttp::field::www_authenticate, "Bearer");
          return res;
        }
        auto cfg = b_.config();
        auto now = now_ms();
        WebSession w;
        w.token = token;
        w.name = r->name;
        w.token_id = r->token_id;
        w.ip = c.peer_ip;
        w.user_agent = std::string(req[bhttp::field::user_agent]).substr(0, 200);
        w.created_ms = w.last_ms = now;
        w.expires_ms = now + (cfg.session_ttl_ms > 0 ? cfg.session_ttl_ms : 24ll * 3600 * 1000);
        if (r->expires_at_ms > 0) w.expires_ms = std::min(w.expires_ms, r->expires_at_ms);
        w.persistent = remember;
        auto info = session_json(w);
        auto secret = WebSessions::instance().create(std::move(w), cfg.session_max);
        log::audit(r->name, "http.session", "management", true, {{"action", "sign-in"}, {"session", std::string(info["id"].as_string())}});
        auto res = reply_json(200, json::object{{"name", r->name}, {"token_id", r->token_id}, {"session", info}});
        res.set(bhttp::field::set_cookie, session_cookie(secret, std::max<std::int64_t>(1, (info["expires_ms"].as_int64() - now) / 1000), remember));
        return res;
      }
      if (method == bhttp::verb::get) {
        auto sid = cookie_value(req, name);
        auto w = sid.empty() || !session_request(req, "http") ? std::nullopt
                                                               : WebSessions::instance().touch(sid, now_ms(), b_.config().session_idle_ms);
        if (!w) return reply_err({Errc::unauthenticated, "no active session in this browser"});
        if (!principal_for(req, "http", "management").second) return reply_err({Errc::unauthenticated, "the session's access token is no longer valid"});
        return reply_json(200, json::object{{"session", session_json(*w)}});
      }
      if (method == bhttp::verb::delete_) {
        auto sid = cookie_value(req, name);
        bool ended = !sid.empty() && session_request(req, "http") && WebSessions::instance().erase(sid);
        if (ended) log::audit("session", "http.session", "management", true, {{"action", "sign-out"}});
        auto res = reply_json(200, json::object{{"signed_out", ended}});
        res.set(bhttp::field::set_cookie, session_cookie("", 0, false));
        return res;
      }
      return reply_err({Errc::invalid_argument, "use POST, GET or DELETE"});
    }
    if (P.size() >= 4 && P[2] == "auth" && P[3] == "web-sessions") {
      auto [p, authed] = principal_for(req, "http", "management");
      if (!authed) return reply_err({Errc::unauthenticated, "authentication required"});
      if (P.size() == 4 && method == bhttp::verb::get) {
        if (!p.has("audit.read")) return reply_err({Errc::forbidden, "requires audit.read"});
        auto mine = cookie_value(req, name);
        std::string mine_handle;
        if (!mine.empty())
          if (auto w = WebSessions::instance().touch(mine, now_ms(), b_.config().session_idle_ms)) mine_handle = w->handle;
        json::array out;
        auto valid = [this](const WebSession& w) {
          auth::Principal q;
          q.token_id = w.token_id;
          return srv_.principal_still_valid(q);
        };
        for (auto& w : WebSessions::instance().list(now_ms(), b_.config().session_idle_ms, valid)) {
          auto o = session_json(w);
          o["current"] = w.handle == mine_handle;
          out.push_back(std::move(o));
        }
        return reply_json(200, out);
      }
      if (P.size() == 5 && method == bhttp::verb::delete_) {
        if (!p.has("token.manage")) return reply_err({Errc::forbidden, "requires token.manage"});
        if (!WebSessions::instance().erase_handle(P[4])) return reply_err({Errc::not_found, "no such session"});
        log::audit(p.name, "http.session", "management", true, {{"action", "end"}, {"session", P[4]}});
        return reply_json(200, json::object{{"ended", P[4]}});
      }
    }
    return std::nullopt;
  }

  // Credentials, when presented, are always verified (even on an open node), so a bad or
  // revoked token is reported instead of silently treated as anonymous.
  // Applies the surface's authentication policy. Credentials, when presented on a
  // required/optional surface, are always verified (a bad or revoked token is reported,
  // never silently treated as anonymous).
  std::pair<auth::Principal, bool> principal_for(const Request& req, const char* channel = "http", std::string surface = "management") {
    auto pol = srv_.policy(surface);
    if (pol.mode == "none") return {auth::surface_principal(surface), true};
    auth::Credentials c;
    c.peer_ip = peer_ip();
    c.channel = channel;
    c.surface = surface;
    std::string from_session;  // cookie secret, when the credentials come from a browser session
    auto h = req[bhttp::field::authorization];
    if (h.starts_with("Bearer ")) c.token = std::string(h.substr(7));
    else if (h.starts_with("Basic ")) {
      auto dec = b64_decode(h.substr(6));
      auto colon = dec.find(':');
      c.user = dec.substr(0, colon);
      if (colon != std::string::npos) c.password = dec.substr(colon + 1);
    } else if (auto t = parse_target(req.target()).q("token"); !t.empty()) {
      c.token = t;  // for browsers' WebSocket API which cannot set headers
    } else if (auto sid = cookie_value(req, session_cookie_name(srv_.port())); !sid.empty() && session_request(req, channel)) {
      auto w = WebSessions::instance().touch(sid, now_ms(), b_.config().session_idle_ms);
      if (!w) {
        log::audit("session", "http.auth", surface, false, {{"reason", "session ended or unknown"}});
        return {auth::Principal{}, false};
      }
      c.token = w->token;
      from_session = sid;
    }
    if constexpr (!std::is_same_v<Stream, beast::tcp_stream>) {
      if (pol.allows("mtls")) c.tls_subject = net::peer_subject(stream_.native_handle());
    }
    if (c.token.empty() && c.user.empty() && c.tls_subject.empty()) {
      if (pol.mode == "optional") return {auth::surface_principal(surface), true};
      auto anon = srv_.auth().authenticate(c);  // e.g. an auth file granting anonymous access
      if (anon) {
        if (auto confined = b_.tenants().confines(anon->tenant)) {
          anon->confined = *confined;
          return {*anon, true};
        }
      }
      return {auth::Principal{}, false};
    }
    std::string method = !c.token.empty() ? "token" : !c.user.empty() ? "password" : "mtls";
    if (!pol.allows(method)) {
      b_.connections().reject("method not allowed on " + surface);
      log::audit(c.user.empty() ? method : c.user, "http.auth", surface, false, {{"reason", "method " + method + " not allowed"}});
      return {auth::Principal{}, false};
    }
    auto r = srv_.auth().authenticate(c);
    if (!r && !from_session.empty()) WebSessions::instance().erase(from_session);  // its token no longer works
    if (!r) {
      b_.connections().reject("http authentication failed");
      // never log the target: it may carry ?token=
      log::audit(c.user.empty() ? "token" : c.user, "http.auth", surface, false);
      return {auth::Principal{}, false};
    }
    auto p = *r;
    auto confined = b_.tenants().confines(p.tenant);
    if (!confined) {
      b_.connections().reject("unknown tenant");
      log::audit(p.name, "http.auth", surface, false, {{"tenant", p.tenant}, {"reason", confined.error().message}});
      return {auth::Principal{}, false};
    }
    p.confined = *confined;
    return {p, true};
  }

  Response reply(unsigned status, std::string body, std::string_view type = "application/json") {
    Response res{static_cast<bhttp::status>(status), 11};
    res.set(bhttp::field::server, "rstratix");
    res.set(bhttp::field::content_type, type);
    res.set(bhttp::field::cache_control, "no-store");
    res.body() = std::move(body);
    return res;
  }
  Response reply_json(unsigned status, const json::value& v) { return reply(status, json::serialize(v)); }
  // Resource-pressure admission for HTTP publishes (503 + Retry-After while rejecting).
  std::optional<Response> publish_gate() {
    auto& adm = b_.admission();
    if (adm.publish.load(std::memory_order_relaxed) != PublishGate::reject) return std::nullopt;
    adm.publishes_rejected.fetch_add(1, std::memory_order_relaxed);
    auto r = reply_err({Errc::unavailable, "node is under resource pressure: publish refused, retry later"});
    r.set(bhttp::field::retry_after, "1");
    return r;
  }
  // A tenant's quotas. A request over HTTP is refused where a session would be slowed down.
  Result<void> tenant_quota(const auth::Principal& p, const Message& m, bool to_queue) {
    if (!p.confined) return {};
    return b_.tenants().admit_publish(p.tenant, 1, m.approx_bytes(), m.payload.size(), to_queue);
  }
  Response reply_err(const Error& e) {
    return reply_json(status_for(e.code), json::object{{"error", errc_name(e.code)}, {"message", e.message}});
  }
  Response admin(const auth::Principal& p, json::object req) {
    auto r = srv_.admin(p, req, ctx_);
    if (!r) return reply_err(r.error());
    return reply_json(200, *r);
  }

  // What goes to a replicated stream or queue blocks until a majority has it: never on this loop.
  bool waits_for_majority(const Request& req) const {
    if (req.method() != bhttp::verb::post) return false;
    auto P = parse_target(req.target()).parts;
    if (P.size() == 5 && P[2] == "exchanges" && P[4] == "publish") return b_.replicates();
    if (P.size() >= 5 && P[2] == "queues" && (P[4] == "ack" || (P.size() == 5 && P[4] == "messages"))) {
      auto q = b_.queue(P[3]);
      return q && q->replicated();
    }
    if (P.size() != 5 || P[2] != "streams" || P[4] != "messages") return false;
    auto s = b_.stream(P[3]);
    return s && s->replicated();
  }

  bool waits_for_object_store(const Request& req) const {
    if (req.method() != bhttp::verb::get) return false;
    auto t = parse_target(req.target());
    if (t.parts.size() != 5 || t.parts[2] != "streams" || t.parts[4] != "messages") return false;
    auto s = b_.stream(t.parts[3]);
    auto part = static_cast<std::uint32_t>(t.qn("partition", 0));
    return s && part < s->partition_count() && s->slow(part, t.q("since_ms").empty() ? t.qn("offset", 0) : s->start_offset(part));
  }

  Response route(const Request& req) {
    auto t = parse_target(req.target());
    auto method = req.method();
    auto& P = t.parts;
    auto surface = surface_of(P);
    if (surface != "probe" && !srv_.serves(surface))
      return reply_json(404, json::object{
          {"error", "not_found"},
          {"message", "the " + surface + " surface is not served on this port"},
          {"hint", surface == "monitoring" || surface == "logging"
                       ? "the " + surface + " component is not enabled on this node, or listens on another port (see `rstratix auth status`). Enable it with: sudo rstratix component install " + surface + " && sudo rstratix restart"
                       : "this surface listens on another port or is disabled; `rstratix auth status` lists the listeners"}});
    if (P.empty() || (P.size() == 1 && P[0] == "index.html")) {
      if (!b_.config().dashboard_enabled) return reply(404, "{}");
      return reply(200, srv_.dashboard_page(), "text/html; charset=utf-8");
    }
    if (P.size() == 1 && P[0] == "healthz") return reply_json(200, json::object{{"status", "ok"}});
    if (P.size() == 1 && P[0] == "readyz")
      return srv_.ready() ? reply_json(200, json::object{{"status", "ready"}})
                          : reply_json(503, json::object{{"status", "not ready"}, {"reason", "node draining or stopping"}});
    if (P.size() == 1 && P[0] == "metrics") {
      if (!principal_for(req, "http", "monitoring").second) {
        auto res = reply_err({Errc::unauthenticated, "monitoring requires authentication"});
        res.set(bhttp::field::www_authenticate, "Bearer");
        return res;
      }
      return reply(200, metrics::Registry::global().render_prometheus(), "text/plain; version=0.0.4");
    }
    if (surface == "management") {
      if (auto r = session_route(req, P)) return std::move(*r);
      if (auto r = cache_route(req, P, t)) return std::move(*r);
    }
    if (auto& api = srv_.api_handler(); api && !P.empty() && (P[0] == "api" || P[0] == "internal")) {
      ApiRequest ar;
      ar.method = std::string(req.method_string());
      ar.parts = P;
      ar.query = {t.query.begin(), t.query.end()};
      for (auto& f : req) {
        std::string n(f.name_string());
        std::transform(n.begin(), n.end(), n.begin(), [](unsigned char c) { return std::tolower(c); });
        ar.headers[n] = std::string(f.value());
      }
      ar.body = req.body();
      ar.ctx = ctx_;
      for (auto& p : P) ar.path += "/" + p;
      auto authenticate = [&] { return principal_for(req, "http", surface); };
      if (auto r = api(ar, authenticate)) {
        auto res = reply(r->status, std::move(r->body), r->content_type);
        for (auto& [k, v] : r->headers) res.set(k, v);
        return res;
      }
    }
    if (P.size() < 2 || P[0] != "api" || P[1] != "v1") return reply_err({Errc::not_found, "no such endpoint"});

    auto [principal, authed] = principal_for(req, "http", surface);
    if (!authed) {
      auto res = reply_err({Errc::unauthenticated, "authentication required"});
      res.set(bhttp::field::www_authenticate, "Bearer");
      return res;
    }
    json::object body;
    if (!req.body().empty() && req[bhttp::field::content_type].starts_with("application/json")) {
      boost::system::error_code ec;
      auto v = json::parse(req.body(), ec);
      if (ec || !v.is_object()) return reply_err({Errc::invalid_argument, "body must be a JSON object"});
      body = v.as_object();
    }
    std::vector<std::string> R(P.begin() + 2, P.end());  // resource path
    auto is = [&](bhttp::verb v, std::size_t n, const char* a = nullptr, const char* c = nullptr) {
      return method == v && R.size() == n && (!a || R[0] == a) && (!c || (R.size() > 2 && R[2] == c));
    };

    // generic admin endpoint: POST /api/v1/admin {"op": ...}
    if (is(bhttp::verb::post, 1, "admin")) return admin(principal, body);
    if (is(bhttp::verb::get, 1, "overview")) return admin(principal, {{"op", "overview"}});
    if (is(bhttp::verb::post, 1, "verify")) return admin(principal, {{"op", "verify"}});
    if (is(bhttp::verb::get, 1, "whoami")) return admin(principal, {{"op", "whoami"}});
    if (is(bhttp::verb::get, 1, "strategies")) return admin(principal, {{"op", "strategies.list"}});

    // config
    if (is(bhttp::verb::get, 1, "config")) return admin(principal, {{"op", "config.get"}});
    if (method == bhttp::verb::put && R.size() == 2 && R[0] == "config")
      return admin(principal, {{"op", "config.set"}, {"key", R[1]}, {"value", jsonu::str(body, "value", req.body())}});

    // streams / queues / pipelines: list, create, get, update, delete
    for (const char* kind : {"streams", "queues", "pipelines"}) {
      std::string k = kind, single = k.substr(0, k.size() - 1);
      if (R.empty() || R[0] != k) continue;
      if (is(bhttp::verb::get, 1)) return admin(principal, {{"op", single + ".list"}});
      if (is(bhttp::verb::post, 1)) return admin(principal, {{"op", single + ".create"}, {"config", body}});
      if (R.size() == 2) {
        if (method == bhttp::verb::get) return admin(principal, {{"op", single + ".info"}, {"name", R[1]}});
        if (method == bhttp::verb::put) {
          body["name"] = R[1];
          return admin(principal, {{"op", single + ".update"}, {"config", body}});
        }
        if (method == bhttp::verb::delete_) return admin(principal, {{"op", single + ".delete"}, {"name", R[1]}});
      }
      if (R.size() == 3 && method == bhttp::verb::post && (R[2] == "purge" || R[2] == "compact"))
        return admin(principal, {{"op", single + "." + R[2]}, {"name", R[1]}});
    }

    // stream messages: GET /streams/{s}/messages?partition=&offset=&max=   POST = publish
    if (R.size() == 3 && R[0] == "streams" && R[2] == "messages") {
      if (method == bhttp::verb::get) {
        if (!principal.can_consume(R[1])) return reply_err({Errc::forbidden, "consume not permitted"});
        std::uint64_t offset = t.qn("offset", 0);
        auto part = static_cast<std::uint32_t>(t.qn("partition", 0));
        if (auto ts = t.q("since_ms"); !ts.empty()) {
          if (auto s = b_.stream(R[1])) {
            auto o = s->offset_for_timestamp(part, static_cast<std::int64_t>(t.qn("since_ms", 0)));
            if (o) offset = *o;
          }
        }
        auto r = metered_fetch(b_, R[1], part, offset, t.qn("max", 100), t.qn("max_bytes", 1 << 20));
        if (!r) return reply_err(r.error());
        json::array a;
        for (auto& m : *r) a.push_back(message_json(m));
        return reply_json(200, json::object{{"messages", std::move(a)}});
      }
      if (method == bhttp::verb::post) {
        if (!principal.can_publish(R[1])) return reply_err({Errc::forbidden, "publish not permitted"});
      if (auto g = publish_gate()) return std::move(*g);
        auto m = message_from_req(req, body, R[1]);
        if (auto q = tenant_quota(principal, m, false); !q) return reply_err(q.error());
        std::optional<std::uint32_t> part;
        if (auto p = t.q("partition"); !p.empty()) part = static_cast<std::uint32_t>(t.qn("partition", 0));
        auto r = b_.publish_stream(R[1], std::move(m), part);
        if (!r) return reply_err(r.error());
        PublishResult pr;
        pr.stream_acks.push_back(*r);
        return reply_json(200, puback_json(pr));
      }
    }
    // queue messages: POST publish, GET pull (?max=N), POST /queues/{q}/ack/{tag} etc.
    if (R.size() == 3 && R[0] == "queues" && R[2] == "messages") {
      if (method == bhttp::verb::post) {
        if (!principal.can_publish(R[1])) return reply_err({Errc::forbidden, "publish not permitted"});
      if (auto g = publish_gate()) return std::move(*g);
        auto m = message_from_req(req, body, R[1]);
        if (auto q = tenant_quota(principal, m, true); !q) return reply_err(q.error());
        auto p = std::make_shared<std::promise<Result<PublishResult>>>();
        auto f = p->get_future();
        if (b_.publish_queue_replicated(R[1], m, [p](Result<PublishResult> x) { p->set_value(std::move(x)); })) {
          auto r = f.get();
          if (!r) return reply_err(r.error());
          return reply_json(200, json::object{{"ok", true}, {"seq", r->queued.empty() ? 0 : r->queued.front().second}});
        }
        auto r = b_.publish_queue(R[1], std::move(m));
        if (!r) return reply_err(r.error());
        return reply_json(200, json::object{{"ok", true}, {"seq", *r}});
      }
      if (method == bhttp::verb::get) {
        if (!principal.can_consume(R[1])) return reply_err({Errc::forbidden, "consume not permitted"});
        auto q = b_.queue(R[1]);
        if (!q) return reply_err({Errc::not_found, "unknown queue"});
        if (auto e = queue_refusal(srv_, R[1], *q)) return reply_err(*e);
        json::array a;
        for (auto& d : pull(b_, R[1], t.qn("max", 1))) {
          auto j = message_json(d.message());
          j["tag"] = d.tag;
          j["delivery_count"] = d.delivery_count;
          j["redelivered"] = d.redelivered;
          a.push_back(std::move(j));
        }
        return reply_json(200, json::object{{"messages", std::move(a)}});
      }
    }
    if (R.size() == 4 && R[0] == "queues" && method == bhttp::verb::post &&
        (R[2] == "ack" || R[2] == "nack" || R[2] == "term" || R[2] == "progress")) {
      if (!principal.can_consume(R[1])) return reply_err({Errc::forbidden, "consume not permitted"});
      Settlement s{R[2], 0, t.q("multiple") == "true", t.q("requeue", "true") == "true",
                   static_cast<std::int64_t>(t.qn("delay_ms", static_cast<std::uint64_t>(-1)))};
      std::from_chars(R[3].data(), R[3].data() + R[3].size(), s.tag);
      auto p = std::make_shared<std::promise<Result<void>>>();
      auto f = p->get_future();
      settle(srv_, b_, R[1], s, [p](Result<void> x) { p->set_value(std::move(x)); });
      auto r = f.get();
      if (!r) return reply_err(r.error());
      return reply_json(200, json::object{{"ok", true}});
    }

    // exchanges
    if (!R.empty() && R[0] == "exchanges") {
      if (is(bhttp::verb::get, 1)) return admin(principal, {{"op", "exchange.list"}});
      if (is(bhttp::verb::post, 1)) return admin(principal, {{"op", "exchange.declare"}, {"config", body}});
      if (R.size() == 2 && method == bhttp::verb::delete_) return admin(principal, {{"op", "exchange.delete"}, {"name", R[1]}});
      if (R.size() == 3 && R[2] == "bindings" && (method == bhttp::verb::post || method == bhttp::verb::delete_))
        return admin(principal, {{"op", method == bhttp::verb::post ? "bind" : "unbind"}, {"exchange", R[1]}, {"binding", body}});
      if (R.size() == 3 && R[2] == "publish" && method == bhttp::verb::post) {
        if (!principal.can_publish(R[1])) return reply_err({Errc::forbidden, "publish not permitted"});
      if (auto g = publish_gate()) return std::move(*g);
        auto m = message_from_req(req, body, t.q("routing_key"));
        if (!t.q("routing_key").empty()) m.subject = t.q("routing_key");
        if (auto q = tenant_quota(principal, m, true); !q) return reply_err(q.error());
        auto p = std::make_shared<std::promise<Result<PublishResult>>>();
        auto f = p->get_future();
        auto r = b_.publish_exchange_replicated(R[1], m, [p](Result<PublishResult> x) { p->set_value(std::move(x)); }) ? f.get()
                                                                                                                     : b_.publish_exchange(R[1], std::move(m));
        if (!r) return reply_err(r.error());
        return reply_json(200, puback_json(*r));
      }
    }
    // consumer groups
    if (!R.empty() && R[0] == "groups") {
      if (is(bhttp::verb::get, 1)) return admin(principal, {{"op", "group.list"}});
      if (R.size() == 2 && method == bhttp::verb::get) return admin(principal, {{"op", "group.describe"}, {"group", R[1]}});
      if (R.size() == 2 && method == bhttp::verb::delete_) return admin(principal, {{"op", "group.delete"}, {"group", R[1]}});
      if (R.size() == 3 && R[2] == "offsets" && method == bhttp::verb::post) {
        body["op"] = "group.reset_offset";
        body["group"] = R[1];
        return admin(principal, body);
      }
    }
    // core publish: POST /api/v1/publish/{subject}
    if (R.size() == 2 && R[0] == "publish" && method == bhttp::verb::post) {
      if (!principal.can_publish(R[1])) return reply_err({Errc::forbidden, "publish not permitted"});
      if (auto g = publish_gate()) return std::move(*g);
      auto m = message_from_req(req, body, R[1]);
      if (auto q = tenant_quota(principal, m, true); !q) return reply_err(q.error());
      auto r = b_.publish(std::move(m));
      if (!r) return reply_err(r.error());
      return reply_json(200, puback_json(*r));
    }
    return reply_err({Errc::not_found, "no such endpoint"});
  }

  // Message from an HTTP request: JSON body {"data":..,"headers":..} when content-type is
  // JSON and `?raw` is absent; otherwise the raw body is the payload and metadata comes
  // from X-RStratix-* headers. Any "X-Header-<Name>" header becomes a message header.
  static Message message_from_req(const Request& req, const json::object& body, const std::string& subject) {
    Message m;
    if (!body.empty() && (body.contains("data") || body.contains("data_b64"))) m = message_from_json(body);
    else m.payload = req.body();
    if (m.subject.empty()) m.subject = subject;
    auto hdr = [&](const char* n) { return std::string(req[n]); };
    if (auto v = hdr("X-RStratix-Key"); !v.empty()) m.key = v;
    if (auto v = hdr("X-RStratix-Msg-Id"); !v.empty()) m.msg_id = v;
    if (auto v = hdr("X-RStratix-Reply-To"); !v.empty()) m.reply_to = v;
    if (auto v = hdr("X-RStratix-Priority"); !v.empty()) m.priority = static_cast<std::uint8_t>(std::stoi(v));
    if (auto v = hdr("X-RStratix-Delay-Ms"); !v.empty()) m.deliver_at_ms = now_ms() + std::stoll(v);
    if (auto v = hdr("X-RStratix-TTL-Ms"); !v.empty()) m.expires_at_ms = now_ms() + std::stoll(v);
    for (auto& f : req) {
      auto name = f.name_string();
      if (name.size() > 9 && beast::iequals(name.substr(0, 9), "X-Header-"))
        m.headers.emplace_back(std::string(name.substr(9)), std::string(f.value()));
    }
    return m;
  }

  HttpServer& srv_;
  Broker& b_;
  Stream stream_;
  AdminContext ctx_;
};

// ===================================================================== server
HttpServer::HttpServer(asio::io_context& io, Broker& broker, auth::AuthProvider& auth,
                       std::shared_ptr<asio::ssl::context> tls)
    : io_(io), broker_(broker), auth_(auth), tls_(std::move(tls)) {}

HttpServer::~HttpServer() { stop(); }

Result<json::value> HttpServer::admin(const auth::Principal& p, const json::object& req, const AdminContext& ctx) {
  if (admin_) return admin_(p, req, ctx);
  return admin_call(broker_, p, req);
}

bool HttpServer::principal_still_valid(const auth::Principal& p) const { return !validator_ || validator_(p); }

auth::AuthPolicy HttpServer::policy(const std::string& surface) const {
  if (policy_) return policy_(surface);
  auth::AuthPolicy p;
  p.mode = auth_.required() ? "required" : "none";
  return p;
}

bool HttpServer::serves(const std::string& surface) const {
  std::lock_guard lk(cfg_mu_);
  return surfaces_.empty() || surfaces_.contains(surface);
}

std::vector<std::string> HttpServer::allowlist() const {
  std::lock_guard lk(cfg_mu_);
  return allow_;
}

void HttpServer::start(const std::string& host, std::uint16_t port) {
  host_ = host;
  if (running_) return;
  auto acc = std::make_shared<tcp::acceptor>(asio::make_strand(io_));
  tcp::endpoint ep(asio::ip::make_address(host), port ? port : port_);
  acc->open(ep.protocol());
  acc->set_option(asio::socket_base::reuse_address(true));
  acc->set_option(asio::detail::socket_option::boolean<SOL_SOCKET, SO_REUSEPORT>(true));
  acc->bind(ep);
  acc->listen(asio::socket_base::max_listen_connections);
  port_ = acc->local_endpoint().port();
  {
    std::lock_guard lk(mu_);
    acceptor_ = acc;
  }
  running_ = true;
  stopping_ = false;
  asio::co_spawn(acc->get_executor(), accept_loop(acc), asio::detached);
  log::emit(log::Level::info, "listener", std::format("HTTP/WebSocket listening on {}:{}{}", host, port_, tls_ ? " (TLS)" : ""),
            {{"port", std::to_string(port_)}});
}

void HttpServer::restart() {
  stop();
  start(host_, port_);
}

// Stops accepting new HTTP connections. In-flight requests and open keep-alive /
// WebSocket sessions finish normally (so stopping it from a dashboard request works).
void HttpServer::stop() {
  std::shared_ptr<tcp::acceptor> acc;
  {
    std::lock_guard lk(mu_);
    acc = std::move(acceptor_);
  }
  running_ = false;
  stopping_ = true;
  if (acc) asio::post(acc->get_executor(), [acc] {
      boost::system::error_code ec;
      acc->close(ec);
    });
}

awaitable<void> HttpServer::accept_loop(std::shared_ptr<tcp::acceptor> acc) {
  for (;;) {
    tcp::socket sock(asio::make_strand(io_));
    boost::system::error_code ec;
    co_await acc->async_accept(sock, asio::redirect_error(use_awaitable, ec));
    if (ec) {
      if (ec == asio::error::operation_aborted || !acc->is_open()) break;
      continue;
    }
    {
      boost::system::error_code pe;
      auto ep = sock.remote_endpoint(pe);
      auto allow = allowlist();
      if (!allow.empty() && (pe || !auth::ip_allowed(allow, ep.address().to_string()))) {
        broker_.connections().reject("ip not in listener allowlist");
        sock.close(ec);
        continue;
      }
    }
    auto ex = sock.get_executor();
    if (tls_) {
      auto s = std::make_shared<HttpSession<beast::ssl_stream<beast::tcp_stream>>>(
          *this, beast::ssl_stream<beast::tcp_stream>(beast::tcp_stream(std::move(sock)), *tls_));
      asio::co_spawn(ex, [s]() -> awaitable<void> { co_await s->run(); }, asio::detached);
    } else {
      auto s = std::make_shared<HttpSession<beast::tcp_stream>>(*this, beast::tcp_stream(std::move(sock)));
      asio::co_spawn(ex, [s]() -> awaitable<void> { co_await s->run(); }, asio::detached);
    }
  }
}

}  // namespace rstratix::http
