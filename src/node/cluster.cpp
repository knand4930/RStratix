#include <openssl/hmac.h>

#include <algorithm>
#include <filesystem>

#include "rstratix/node/resources.hpp"
#include "rstratix/common/clock.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/net/http_client.hpp"
#include "rstratix/node/runtime.hpp"

namespace rstratix::node {

namespace fs = std::filesystem;

const char* to_string(MemberState s) {
  switch (s) {
    case MemberState::alive: return "alive";
    case MemberState::suspect: return "suspect";
    case MemberState::dead: return "dead";
    case MemberState::draining: return "draining";
    case MemberState::left: return "removed";
  }
  return "unknown";
}

namespace {
MemberState parse_state(const std::string& s) {
  if (s == "alive") return MemberState::alive;
  if (s == "dead") return MemberState::dead;
  if (s == "draining") return MemberState::draining;
  if (s == "removed") return MemberState::left;
  return MemberState::suspect;
}
std::string hmac_hex(const std::string& key, const std::string& data) {
  unsigned char md[EVP_MAX_MD_SIZE];
  unsigned int n = 0;
  HMAC(EVP_sha256(), key.data(), static_cast<int>(key.size()), reinterpret_cast<const unsigned char*>(data.data()), data.size(), md, &n);
  static const char* k = "0123456789abcdef";
  std::string s(n * 2, '0');
  for (unsigned i = 0; i < n; ++i) s[2 * i] = k[md[i] >> 4], s[2 * i + 1] = k[md[i] & 15];
  return s;
}
json::object principal_to_json(const auth::Principal& p) {
  return json::object{{"name", p.name},       {"roles", jsonu::to_array(p.roles)}, {"perms", p.perms.to_json()},
                      {"tenant", p.tenant},   {"confined", p.confined},            {"method", p.method}, {"token_id", p.token_id},
                      {"clusters", jsonu::to_array(p.clusters)}, {"nodes", jsonu::to_array(p.nodes)}};
}
auth::Principal principal_from_json(const json::object& o) {
  auth::Principal p;
  p.name = jsonu::str(o, "name");
  p.roles = jsonu::strs(o, "roles");
  p.perms = auth::Permissions::from_json(jsonu::obj(o, "perms"));
  p.tenant = jsonu::str(o, "tenant");
  p.confined = jsonu::boolean(o, "confined", false);
  p.method = jsonu::str(o, "method");
  p.token_id = jsonu::str(o, "token_id");
  p.clusters = jsonu::strs(o, "clusters");
  p.nodes = jsonu::strs(o, "nodes");
  return p;
}
}  // namespace

json::object Member::to_json(std::int64_t now) const {
  return json::object{{"node_id", node_id},
                      {"url", url},
                      {"version", version},
                      {"incarnation", incarnation},
                      {"started_at", incarnation},
                      {"state", to_string(state)},
                      {"draining", draining},
                      {"last_heartbeat", last_heartbeat},
                      {"heartbeat_age_ms", last_heartbeat ? now - last_heartbeat : -1},
                      {"joined_at", joined_at},
                      {"rtt_ms", rtt_ms},
                      {"last_error", last_error},
                      {"view_hash", view_hash},
                      {"summary", summary}};
}

json::object ClusterEvent::to_json() const {
  return json::object{{"ts_ms", ts_ms}, {"node_id", node_id}, {"event", event}, {"detail", detail}};
}

// ================================================================== agent
ClusterAgent::ClusterAgent(Runtime& rt) : rt_(rt), incarnation_(rt.started_at()) {
  auto cfg = rt_.config();
  store_ = std::make_unique<storage::MetaStore>(fs::path(cfg.data_dir) / "meta" / "cluster");
  for (auto& [k, v] : store_->load()) {
    auto id = jsonu::str(v, "node_id");
    if (k == "peer" && id != rt_.node_id()) {
      Member m;
      m.node_id = id;
      m.url = jsonu::str(v, "url");
      m.joined_at = jsonu::num<std::int64_t>(v, "joined_at");
      m.state = MemberState::suspect;
      members_[id] = m;
    } else if (k == "removed") {
      removed_[id] = jsonu::num<std::int64_t>(v, "incarnation");
    } else if (k == "restored") {
      removed_.erase(id);
    }
  }
  for (auto& [id, _] : removed_)
    if (auto it = members_.find(id); it != members_.end()) it->second.state = MemberState::left;
  coordinator_ = rt_.node_id();
}

bool ClusterAgent::enabled() const { return !rt_.config().cluster_secret.empty(); }

std::string ClusterAgent::self_url() const {
  auto c = rt_.config();
  if (!c.advertise_url.empty()) return c.advertise_url;
  auto host = c.http_host;
  if (host == "0.0.0.0" || host == "::" || host.empty()) {
    char h[256] = {};
    ::gethostname(h, sizeof h - 1);
    host = h;
  }
  return std::format("{}://{}:{}", c.tls_cert.empty() ? "http" : "https", host, rt_.http_port());
}

void ClusterAgent::event(const std::string& node, const std::string& ev, const std::string& detail) {
  {
    std::lock_guard lk(mu_);
    events_.push_back({now_ms(), node, ev, detail});
    while (events_.size() > 2000) events_.pop_front();
  }
  auto level = ev == "dead" || ev == "suspect" ? log::Level::warn : log::Level::info;
  log::emit(level, "cluster", "membership: " + ev, {{"node", node}, {"detail", detail}});
}

std::vector<ClusterEvent> ClusterAgent::events(std::size_t limit) const {
  std::lock_guard lk(mu_);
  std::vector<ClusterEvent> v;
  for (auto it = events_.rbegin(); it != events_.rend() && v.size() < limit; ++it) v.push_back(*it);
  std::reverse(v.begin(), v.end());
  return v;
}

Member ClusterAgent::self_member() const {
  Member m;
  m.node_id = rt_.node_id();
  m.url = self_url();
  m.version = RSTRATIX_VERSION;
  m.cluster = rt_.config().cluster_name;
  m.incarnation = incarnation_;
  m.last_heartbeat = now_ms();
  m.joined_at = incarnation_;
  m.draining = rt_.draining();
  m.state = m.draining ? MemberState::draining : MemberState::alive;
  auto l = rt_.sampler().latest();
  auto get = [&](const char* sect, const char* k) -> json::value {
    if (auto* o = l.if_contains(sect); o && o->is_object())
      if (auto* v = o->as_object().if_contains(k)) return *v;
    return 0;
  };
  m.summary = json::object{{"cpu_pct", get("process", "cpu_pct")},
                           {"rss_bytes", get("process", "rss_bytes")},
                           {"memory_pct", l.contains("memory_pct") ? l.at("memory_pct") : json::value(0)},
                           {"disk_used_pct", get("disk", "used_pct")},
                           {"connections", get("connections", "open")},
                           {"published_ps", get("messages", "published_ps")},
                           {"consumed_ps", get("messages", "consumed_ps")},
                           {"net_in_bps", get("network", "in_bps")},
                           {"net_out_bps", get("network", "out_bps")},
                           {"services_running", get("services", "running")},
                           {"services_failed", get("services", "failed")},
                           {"uptime_s", static_cast<double>(now_ms() - rt_.started_at()) / 1000.0},
                           {"tcp_port", rt_.tcp_port()},
                           {"http_port", rt_.http_port()},
                           {"hostname", get("system", "hostname")},
                           {"capacity", rt_.resources().capacity_summary()}};  // capacity-aware distribution
  m.view_hash = view_hash();
  return m;
}

std::string ClusterAgent::view_hash() const {
  std::vector<std::string> ids{rt_.node_id()};
  {
    std::lock_guard lk(mu_);
    for (auto& [id, m] : members_)
      if (m.state == MemberState::alive || m.state == MemberState::draining) ids.push_back(id);
  }
  std::sort(ids.begin(), ids.end());
  std::string all;
  for (auto& i : ids) all += i + ",";
  return auth::TokenStore::sha256_hex(all).substr(0, 16);
}

std::vector<Member> ClusterAgent::members() const {
  std::vector<Member> v{self_member()};
  std::lock_guard lk(mu_);
  for (auto& [_, m] : members_) v.push_back(m);
  return v;
}

std::optional<Member> ClusterAgent::member(const std::string& id) const {
  if (id == rt_.node_id()) return self_member();
  std::lock_guard lk(mu_);
  auto it = members_.find(id);
  if (it == members_.end()) return std::nullopt;
  return it->second;
}

std::string ClusterAgent::coordinator() const {
  std::lock_guard lk(mu_);
  return coordinator_;
}

std::pair<std::string, std::string> ClusterAgent::sign(const std::string& path, const std::string& body) const {
  auto ts = std::to_string(now_ms());
  return {ts, hmac_hex(rt_.config().cluster_secret, ts + "\n" + path + "\n" + body)};
}

bool ClusterAgent::verify_signature(const std::string& path, const std::string& body, const std::string& ts,
                                    const std::string& sig, std::string& error) const {
  auto secret = rt_.config().cluster_secret;
  if (secret.empty()) return error = "cluster RPC disabled on this node (no cluster_secret)", false;
  std::int64_t t = 0;
  try {
    t = std::stoll(ts);
  } catch (...) {
    return error = "missing timestamp", false;
  }
  if (std::llabs(now_ms() - t) > 30'000) return error = "timestamp outside the 30s window (clock skew or replay)", false;
  if (!auth::constant_time_equal(hmac_hex(secret, ts + "\n" + path + "\n" + body), sig)) return error = "bad signature", false;
  return true;
}

void ClusterAgent::apply_member_digest(const json::object& msg) {
  auto now = now_ms();
  if (auto* r = msg.if_contains("removed"); r && r->is_object())
    for (auto& [id, inc] : r->as_object()) {
      std::string sid(id);
      auto incv = inc.is_number() ? inc.to_number<std::int64_t>() : 0;
      if (sid == rt_.node_id()) continue;
      if (removed_.contains(sid) && removed_[sid] >= incv) continue;
      removed_[sid] = incv;
      if (auto it = members_.find(sid); it != members_.end() && it->second.incarnation <= incv) it->second.state = MemberState::left;
      store_->append("removed", json::object{{"node_id", sid}, {"incarnation", incv}});
    }
  if (auto* ms = msg.if_contains("members"); ms && ms->is_array())
    for (auto& e : ms->as_array()) {
      if (!e.is_object()) continue;
      auto id = jsonu::str(e.as_object(), "node_id");
      auto url = jsonu::str(e.as_object(), "url");
      if (id.empty() || id == rt_.node_id() || url.empty() || removed_.contains(id)) continue;
      if (!members_.contains(id)) {  // learned indirectly: we will contact it ourselves
        Member m;
        m.node_id = id;
        m.url = url;
        m.state = MemberState::suspect;
        m.joined_at = now;
        members_[id] = m;
        store_->append("peer", json::object{{"node_id", id}, {"url", url}, {"joined_at", now}});
      }
    }
}

Result<json::object> ClusterAgent::on_gossip(const json::object& msg) {
  auto cfg = rt_.config();
  if (jsonu::str(msg, "cluster") != cfg.cluster_name)
    return err(Errc::conflict, std::format("cluster name mismatch: this node is in '{}'", cfg.cluster_name));
  auto from = jsonu::obj(msg, "from");
  auto id = jsonu::str(from, "node_id");
  if (id.empty()) return err(Errc::invalid_argument, "gossip without sender");
  if (id == rt_.node_id()) return err(Errc::conflict, "duplicate node_id: another node uses " + id);
  auto inc = jsonu::num<std::int64_t>(from, "incarnation");
  bool joined = false, recovered = false;
  {
    std::lock_guard lk(mu_);
    if (auto r = removed_.find(id); r != removed_.end()) {
      if (r->second >= inc) return json::object{{"ok", false}, {"removed_you", true}};
      removed_.erase(r);  // restarted with a new incarnation: rejoin
      store_->append("restored", json::object{{"node_id", id}});
    }
    auto& m = members_[id];
    joined = m.node_id.empty();
    recovered = !joined && (m.state == MemberState::dead || m.state == MemberState::suspect) && m.last_heartbeat;
    bool restarted = !joined && m.incarnation && m.incarnation != inc;
    if (joined || m.url != jsonu::str(from, "url"))
      store_->append("peer", json::object{{"node_id", id}, {"url", jsonu::str(from, "url")}, {"joined_at", now_ms()}});
    m.node_id = id;
    m.url = jsonu::str(from, "url");
    m.version = jsonu::str(from, "version");
    m.incarnation = inc;
    m.last_heartbeat = now_ms();
    if (!m.joined_at) m.joined_at = now_ms();
    m.draining = jsonu::boolean(from, "draining");
    m.state = m.draining ? MemberState::draining : MemberState::alive;
    m.summary = jsonu::obj(from, "summary");
    m.view_hash = jsonu::str(from, "view_hash");
    m.last_error.clear();
    apply_member_digest(msg);
    if (restarted) events_.push_back({now_ms(), id, "restarted", "new incarnation " + std::to_string(inc)});
  }
  if (joined) event(id, "joined", jsonu::str(from, "url"));
  else if (recovered) event(id, "alive", "heartbeats resumed");

  json::object resp{{"ok", true}};
  if (auto* recs = msg.if_contains("security_records"); recs && recs->is_array()) rt_.tokens().merge(recs->as_array());
  auto mine = auth::TokenStore::sha256_hex(json::serialize(rt_.tokens().export_since(0)));
  resp["security_hash"] = mine;
  if (jsonu::str(msg, "security_hash") != mine) resp["security_records"] = rt_.tokens().export_since(0);
  auto self = self_member();
  resp["self"] = self.to_json(now_ms());
  json::array ms;
  json::object removed;
  {
    std::lock_guard lk(mu_);
    for (auto& [mid, m] : members_)
      if (m.state != MemberState::left) ms.push_back(json::object{{"node_id", mid}, {"url", m.url}});
    for (auto& [rid, rinc] : removed_) removed[rid] = rinc;
  }
  resp["members"] = std::move(ms);
  resp["removed"] = std::move(removed);
  return resp;
}

void ClusterAgent::tick() {
  auto now = now_ms();
  if (!enabled()) {
    std::lock_guard lk(mu_);
    coordinator_ = rt_.node_id();
    return;
  }
  auto cfg = rt_.config();
  // targets: known members (not removed) + configured seeds not yet known by url
  std::vector<std::pair<std::string, std::string>> targets;  // node id ("" for seeds), url
  {
    std::lock_guard lk(mu_);
    for (auto& [id, m] : members_)
      if (m.state != MemberState::left && !m.url.empty()) targets.emplace_back(id, m.url);
  }
  for (auto& seed : split(cfg.cluster_seeds, ',')) {
    auto u = trim(seed);
    if (u.empty() || u == self_url()) continue;
    if (std::none_of(targets.begin(), targets.end(), [&](auto& t) { return t.second == u; })) targets.emplace_back("", u);
  }
  auto self = self_member();
  auto security = rt_.tokens().export_since(0);
  auto sec_hash = auth::TokenStore::sha256_hex(json::serialize(security));
  json::array digest;
  json::object removed;
  {
    std::lock_guard lk(mu_);
    for (auto& [id, m] : members_)
      if (m.state != MemberState::left) digest.push_back(json::object{{"node_id", id}, {"url", m.url}});
    for (auto& [id, inc] : removed_) removed[id] = inc;
  }
  for (auto& [id, url] : targets) {
    json::object msg{{"cluster", cfg.cluster_name}, {"from", self.to_json(now)}, {"members", digest},
                     {"removed", removed}, {"security_hash", sec_hash}};
    bool push_security;
    {
      std::lock_guard lk(mu_);
      push_security = id.empty() || pending_security_[id];
    }
    if (push_security) msg["security_records"] = security;
    auto body = json::serialize(msg);
    auto [ts, sig] = sign("/internal/v1/gossip", body);
    net::HttpClientRequest req{url + "/internal/v1/gossip", "POST", body,
                               {{"X-RStratix-Node", rt_.node_id()}, {"X-RStratix-Timestamp", ts}, {"X-RStratix-Signature", sig}},
                               std::chrono::milliseconds(std::max<std::uint32_t>(200, std::min(cfg.cluster_rpc_timeout_ms, cfg.heartbeat_interval_ms * 2))),
                               cfg.cluster_tls_ca};
    auto res = net::http_fetch(req);
    if (!res || res->status != 200) {
      std::string e = !res ? res.error().message : std::format("HTTP {}: {}", res->status, res->body.substr(0, 200));
      std::lock_guard lk(mu_);
      if (!id.empty())
        if (auto it = members_.find(id); it != members_.end()) it->second.last_error = e;
      continue;
    }
    boost::system::error_code ec;
    auto v = json::parse(res->body, ec);
    if (ec || !v.is_object()) continue;
    auto& o = v.as_object();
    if (jsonu::boolean(o, "removed_you")) {
      log::emit(log::Level::warn, "cluster", "this node was removed from the cluster by an administrator; peer ignores it",
                {{"peer", url}});
      continue;
    }
    if (auto* recs = o.if_contains("security_records"); recs && recs->is_array()) rt_.tokens().merge(recs->as_array());
    auto peer = jsonu::obj(o, "self");
    auto pid = jsonu::str(peer, "node_id");
    if (pid.empty() || pid == rt_.node_id()) continue;
    bool joined = false, recovered = false;
    {
      std::lock_guard lk(mu_);
      if (removed_.contains(pid) && removed_[pid] >= jsonu::num<std::int64_t>(peer, "incarnation")) continue;
      auto& m = members_[pid];
      joined = m.node_id.empty();
      recovered = !joined && (m.state == MemberState::dead || m.state == MemberState::suspect) && m.last_heartbeat;
      if (joined) store_->append("peer", json::object{{"node_id", pid}, {"url", jsonu::str(peer, "url")}, {"joined_at", now}});
      m.node_id = pid;
      m.url = jsonu::str(peer, "url");
      m.version = jsonu::str(peer, "version");
      m.incarnation = jsonu::num<std::int64_t>(peer, "incarnation");
      m.last_heartbeat = now_ms();
      if (!m.joined_at) m.joined_at = now;
      m.draining = jsonu::boolean(peer, "draining");
      m.state = m.draining ? MemberState::draining : MemberState::alive;
      m.summary = jsonu::obj(peer, "summary");
      m.view_hash = jsonu::str(peer, "view_hash");
      m.rtt_ms = res->elapsed_ms;
      m.last_error.clear();
      apply_member_digest(o);
      auto now_hash = auth::TokenStore::sha256_hex(json::serialize(rt_.tokens().export_since(0)));
      pending_security_[pid] = jsonu::str(o, "security_hash") != now_hash;
      if (!id.empty() && id != pid) members_.erase(id);  // seed entry resolved to a real id
    }
    if (joined) event(pid, "joined", url);
    else if (recovered) event(pid, "alive", "heartbeats resumed");
  }
  update_states(now_ms());
}

void ClusterAgent::update_states(std::int64_t now) {
  auto cfg = rt_.config();
  std::vector<std::pair<std::string, std::string>> changes;
  std::string coord = rt_.draining() ? "" : rt_.node_id();
  {
    std::lock_guard lk(mu_);
    for (auto& [id, m] : members_) {
      if (m.state == MemberState::left) continue;
      auto age = m.last_heartbeat ? now - m.last_heartbeat : now - m.joined_at;
      auto next = m.state;
      if (age > cfg.dead_after_ms) next = MemberState::dead;
      else if (age > cfg.suspect_after_ms) next = MemberState::suspect;
      if (next != m.state && (next == MemberState::dead || next == MemberState::suspect)) {
        if (!(m.state == MemberState::dead && next == MemberState::suspect)) {
          if (m.last_heartbeat || next == MemberState::dead)
            changes.emplace_back(id, std::format("{} (no heartbeat for {} ms; last error: {})", to_string(next), age,
                                                 m.last_error.empty() ? "none" : m.last_error));
          m.state = next;
        }
      }
      if (m.state == MemberState::alive && (coord.empty() || id < coord)) coord = id;
    }
  }
  for (auto& [id, detail] : changes) event(id, detail.substr(0, detail.find(' ')), detail);
  std::string old;
  {
    std::lock_guard lk(mu_);
    old = coordinator_;
    coordinator_ = coord.empty() ? rt_.node_id() : coord;
  }
  if (old != coordinator_) event(coordinator_, "coordinator", "elected coordinator (lowest alive node id), previous: " + old);
}

Result<void> ClusterAgent::remove(const std::string& id, const std::string& by) {
  if (id == rt_.node_id()) return err(Errc::conflict, "a node cannot remove itself; drain and stop it, then remove it from another node");
  std::int64_t inc;
  {
    std::lock_guard lk(mu_);
    auto it = members_.find(id);
    if (it == members_.end()) return err(Errc::not_found, "unknown node " + id);
    if (it->second.state == MemberState::alive && !it->second.draining)
      log::emit(log::Level::warn, "cluster", "removing a node that is still alive; it will be ignored by peers until it restarts",
                {{"node", id}});
    inc = it->second.incarnation;
    removed_[id] = inc;
    it->second.state = MemberState::left;
    store_->append("removed", json::object{{"node_id", id}, {"incarnation", inc}});
  }
  event(id, "removed", "by " + by);
  return {};
}

Result<json::value> ClusterAgent::forward(const std::string& node, const auth::Principal& who, const json::object& req,
                                          const AdminContext& ctx) {
  if (!enabled()) return err(Errc::unavailable, "cluster RPC disabled (no cluster_secret configured)");
  auto m = member(node);
  if (!m) return err(Errc::not_found, "unknown node " + node);
  if (m->state == MemberState::left) return err(Errc::not_found, "node " + node + " was removed from the cluster");
  auto cfg = rt_.config();
  json::object msg{{"from", rt_.node_id()}, {"principal", principal_to_json(who)}, {"request", req},
                   {"ctx", json::object{{"trace_id", ctx.trace_id}, {"request_id", ctx.request_id}, {"peer_ip", ctx.peer_ip},
                                        {"channel", "cluster:" + rt_.node_id()}}}};
  auto body = json::serialize(msg);
  auto [ts, sig] = sign("/internal/v1/admin", body);
  auto res = net::http_fetch({m->url + "/internal/v1/admin", "POST", body,
                              {{"X-RStratix-Node", rt_.node_id()}, {"X-RStratix-Timestamp", ts}, {"X-RStratix-Signature", sig},
                               {"X-Request-Id", ctx.request_id}, {"traceparent", "00-" + ctx.trace_id + "-0000000000000001-01"}},
                              std::chrono::milliseconds(cfg.cluster_rpc_timeout_ms), cfg.cluster_tls_ca});
  if (!res) {
    log::emit(log::Level::error, "cluster", "forwarded call failed", {{"node", node}, {"op", jsonu::str(req, "op")}, {"error", res.error().message}});
    return err(Errc::unavailable, std::format("node {} unreachable ({}): {}", node, to_string(m->state), res.error().message));
  }
  boost::system::error_code ec;
  auto v = json::parse(res->body, ec);
  if (ec || !v.is_object()) return err(Errc::internal, "malformed reply from node " + node);
  auto& o = v.as_object();
  if (res->status != 200) {
    auto code = jsonu::str(o, "error");
    Errc c = Errc::internal;
    for (int i = 0; i <= static_cast<int>(Errc::unauthenticated); ++i)
      if (code == errc_name(static_cast<Errc>(i))) c = static_cast<Errc>(i);
    return err(c, std::format("[{}] {}", node, jsonu::str(o, "message")));
  }
  return o.contains("result") ? o.at("result") : json::value(o);
}

Result<json::value> ClusterAgent::on_forwarded(const json::object& msg) {
  auto p = principal_from_json(jsonu::obj(msg, "principal"));
  if (!p.confined) {  // also from a node that does not say so (up to 0.18)
    auto c = rt_.broker().tenants().confines(p.tenant);
    if (!c) return std::unexpected(c.error());
    p.confined = *c;
  }
  p.method = "cluster:" + jsonu::str(msg, "from") + "/" + p.method;
  auto c = jsonu::obj(msg, "ctx");
  AdminContext ctx{jsonu::str(c, "trace_id"), jsonu::str(c, "request_id"), jsonu::str(c, "peer_ip"), jsonu::str(c, "channel")};
  log::Scope scope("cluster-rpc", ctx.trace_id, ctx.request_id);
  auto req = jsonu::obj(msg, "request");
  req["node"] = rt_.node_id();
  return rt_.call(p, req, ctx);
}

json::array ClusterAgent::probe_peers() {
  json::array out;
  auto cfg = rt_.config();
  for (auto& m : members()) {
    if (m.node_id == rt_.node_id() || m.state == MemberState::left) continue;
    json::object r{{"node_id", m.node_id}, {"url", m.url}, {"state", to_string(m.state)}};
    auto res = net::http_fetch({m.url + "/healthz", "GET", "", {}, std::chrono::milliseconds(2000), cfg.cluster_tls_ca});
    if (res && res->status == 200) {
      r["reachable"] = true;
      r["rtt_ms"] = res->elapsed_ms;
    } else {
      r["reachable"] = false;
      r["error"] = res ? std::format("HTTP {}", res->status) : res.error().message;
    }
    out.push_back(std::move(r));
  }
  return out;
}

json::object ClusterAgent::status() const {
  auto ms = members();
  std::map<std::string, int> by;
  bool consistent = true;
  auto mine = view_hash();
  for (auto& m : ms) {
    by[to_string(m.state)]++;
    if ((m.state == MemberState::alive || m.state == MemberState::draining) && !m.view_hash.empty() && m.view_hash != mine)
      consistent = false;
  }
  json::object states;
  for (auto& [k, v] : by) states[k] = v;
  auto healthy = !by.contains("dead") && !by.contains("suspect");
  return json::object{{"cluster_name", rt_.config().cluster_name},
                      {"mode", enabled() ? "cluster" : "standalone"},
                      {"self", rt_.node_id()},
                      {"self_url", self_url()},
                      {"coordinator", coordinator()},
                      {"members", ms.size()},
                      {"states", std::move(states)},
                      {"view_hash", mine},
                      {"membership_consistent", consistent},
                      {"health", !healthy ? "degraded" : consistent ? "healthy" : "converging"},
                      {"replication", "queues and streams with replicas > 1 replicate through Raft (see replication.status)"}};
}

}  // namespace rstratix::node
