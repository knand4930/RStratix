// The management API: one implementation behind REST, WebSocket, the binary ADMIN op,
// the rstratix CLI, the dashboard and node-to-node forwarding.
#include <algorithm>
#include <charconv>
#include <unistd.h>

#include <filesystem>
#include <thread>

#include "rstratix/node/resources.hpp"
#include "rstratix/compute/engine.hpp"
#include "rstratix/common/crc32c.hpp"
#include "rstratix/common/exec.hpp"
#include "rstratix/auth/auth.hpp"
#include "rstratix/common/clock.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/node/runtime.hpp"
#include "rstratix/ops/sysinfo.hpp"
#include "rstratix/storage/partition_store.hpp"

namespace rstratix::node {

std::vector<std::string>& loaded_plugins();

namespace fs = std::filesystem;

namespace {

using auth::Principal;
namespace cap = auth::cap;

Result<json::value> ok(json::object extra = {}) {
  extra["ok"] = true;
  return json::value(std::move(extra));
}

// "1h", "15m", "30s", "2d", "500ms" or epoch milliseconds -> epoch ms.
std::int64_t parse_since(const std::string& s) {
  if (s.empty()) return 0;
  std::int64_t n = 0;
  auto [p, ec] = std::from_chars(s.data(), s.data() + s.size(), n);
  if (ec != std::errc{}) return 0;
  std::string_view unit(p, s.data() + s.size() - p);
  if (unit.empty()) return n > 100'000'000'000 ? n : now_ms() - n * 1000;  // bare small number = seconds
  std::int64_t mult = unit == "ms" ? 1 : unit == "s" ? 1000 : unit == "m" ? 60'000 : unit == "h" ? 3'600'000 : unit == "d" ? 86'400'000 : 0;
  return mult ? now_ms() - n * mult : 0;
}

std::int64_t parse_duration_ms(const json::object& o, const char* ms_key, const char* str_key) {
  if (o.contains(ms_key)) return jsonu::num<std::int64_t>(o, ms_key);
  auto s = jsonu::str(o, str_key);
  if (s.empty()) return 0;
  auto since = parse_since(s);
  return since ? now_ms() - since : 0;
}

json::value parse_or_null(const std::string& s) {
  boost::system::error_code ec;
  auto v = json::parse(s, ec);
  return ec ? json::value(nullptr) : v;
}

// Operations that only read state (no audit line on success).
bool read_only(const std::string& op) {
  static const std::vector<std::string> ro = {"ping", "whoami", "strategies.list", "overview", "verify"};
  if (std::find(ro.begin(), ro.end(), op) != ro.end()) return true;
  for (auto* suffix : {".list", ".info", ".get", ".inspect", ".status", ".health", ".members", ".events", ".history",
                       ".query", ".stats", ".overview", ".throughput", ".latency", ".consumers", ".storage", ".replication",
                       ".errors", ".tasks", ".connections", ".describe", ".rules", ".channels", ".crashes", ".sessions", ".validate"})
    if (op.ends_with(suffix)) return true;
  return op.starts_with("metrics.") || op.starts_with("logs.");
}

// Ops executed on the receiving node regardless of "node" (cluster-wide views).
bool cluster_wide(const std::string& op) {
  return op.starts_with("cluster.") || op == "node.list" || op == "node.health" || op == "node.remove" || op.starts_with("token.") ||
         op.starts_with("role.") || op.starts_with("user.") || op == "auth.methods" || op == "whoami" || op == "ping";
}

Result<void> need(const Principal& p, const char* capability) {
  if (p.has(capability)) return {};
  return err(Errc::forbidden, std::format("{} lacks the '{}' capability", p.name, capability));
}

json::object token_json(const auth::TokenRecord& t) { return t.to_json(false); }

}  // namespace

// ================================================================== call
Result<json::value> Runtime::call(const Principal& who, const json::object& req, const AdminContext& ctx) {
  auto op = jsonu::str(req, "op");
  auto node = jsonu::str(req, "node");
  log::Scope scope("control-plane", ctx.trace_id, ctx.request_id);
  if (!who.can_access_cluster(config().cluster_name))
    return err(Errc::forbidden, "token is not valid for cluster " + config().cluster_name);

  Result<json::value> r;
  if (!node.empty() && node != node_id_ && node != "all" && !cluster_wide(op)) {
    if (!who.can_access_node(node)) r = err(Errc::forbidden, std::format("{} may not access node {}", who.name, node));
    else r = cluster_->forward(node, who, req, ctx);
  } else {
    if (!cluster_wide(op) && !who.can_access_node(node_id_))
      r = err(Errc::forbidden, std::format("{} may not access node {} (token node scope)", who.name, node_id_));
    else {
      try {
        r = call_local(who, req, ctx);
      } catch (const std::exception& e) {
        log::emit(log::Level::error, "control-plane", "management operation failed with an exception", {{"op", op}, {"error", e.what()}});
        r = err(Errc::internal, std::string("internal error: ") + e.what());
      }
    }
  }
  if (!read_only(op) || (!r && r.error().code == Errc::forbidden)) {
    auto target = jsonu::str(req, "name");
    if (target.empty()) target = jsonu::str(req, "id");
    if (target.empty()) target = node.empty() ? node_id_ : node;
    log::audit(who.name, op, target, r.has_value() || r.error().code != Errc::forbidden,
               {{"outcome", r ? "ok" : std::string(errc_name(r.error().code))}, {"method", who.method}, {"token_id", who.token_id},
                {"peer", ctx.peer_ip}, {"channel", ctx.channel}});
  }
  return r;
}

Result<json::value> Runtime::call_local(const Principal& who, const json::object& req, const AdminContext& ctx) {
  auto op = jsonu::str(req, "op");
  auto name = jsonu::str(req, "name");
  auto cfg = config();

  // ------------------------------------------------------------- identity
  if (op == "ping") return json::value(json::object{{"ok", true}, {"node_id", node_id_}, {"region", cfg.region}, {"time_ms", now_ms()}});
  if (op == "whoami") {
    json::array caps;
    if (who.is_admin()) caps.push_back("*");
    else
      for (auto& c : cap::all())
        if (who.has(c)) caps.push_back(json::string(c));
    return json::value(json::object{{"name", who.name},        {"roles", jsonu::to_array(who.roles)},
                                    {"method", who.method},    {"token_id", who.token_id},
                                    {"tenant", who.tenant},    {"capabilities", std::move(caps)},
                                    {"clusters", jsonu::to_array(who.clusters)}, {"nodes", jsonu::to_array(who.nodes)},
                                    {"node_id", node_id_},     {"cluster", cfg.cluster_name},
                                    {"auth_required", auth_->required()}, {"permissions", who.perms.to_json()}});
  }

  // ------------------------------------------------------------- tokens & roles
  if (op == "token.list" || op == "token.get") {
    if (auto r = need(who, cap::token_read); !r) return std::unexpected(r.error());
    if (op == "token.get") {
      auto t = tokens_->get(jsonu::str(req, "id"));
      if (!t) return err(Errc::not_found, "unknown token");
      return json::value(token_json(*t));
    }
    json::array a;
    bool all = jsonu::boolean(req, "all", false);
    for (auto& t : tokens_->list())
      if (all || t.active(now_ms()) || now_ms() - std::max(t.revoked_at, t.expires_at) < 7ll * 86'400'000) a.push_back(token_json(t));
    return json::value(std::move(a));
  }
  if (op == "token.create") {
    if (auto r = need(who, cap::token_manage); !r) return std::unexpected(r.error());
    auth::TokenSpec spec;
    spec.name = jsonu::str(req, "name");
    spec.description = jsonu::str(req, "description");
    spec.roles = jsonu::strs(req, "roles");
    spec.clusters = jsonu::strs(req, "clusters");
    spec.nodes = jsonu::strs(req, "nodes");
    spec.ip_allow = jsonu::strs(req, "ip_allow");
    spec.tenant = jsonu::str(req, "tenant");
    spec.ttl_ms = parse_duration_ms(req, "ttl_ms", "ttl");
    // No privilege escalation: every capability granted must be held by the creator.
    for (auto& role : spec.roles) {
      auto perms = tokens_->resolve_role(role);
      if (!perms) return err(Errc::invalid_argument, "unknown role: " + role);
      if (!who.is_admin()) {
        if (perms->admin) return err(Errc::forbidden, "only a super_admin may issue super_admin tokens");
        for (auto& c : perms->capabilities)
          if (c == "*" || !who.has(c)) return err(Errc::forbidden, std::format("cannot grant role {}: you lack '{}'", role, c));
      }
    }
    if (!who.nodes.empty() && spec.nodes.empty()) spec.nodes = who.nodes;  // scope never widens
    if (!who.clusters.empty() && spec.clusters.empty()) spec.clusters = who.clusters;
    auto issued = tokens_->create(spec, who.name);
    if (!issued) return std::unexpected(issued.error());
    auto o = token_json(issued->record);
    o["token"] = issued->token;  // the only time the secret is ever returned
    o["warning"] = "Copy this token now: it is not stored and cannot be shown again.";
    return json::value(std::move(o));
  }
  if (op == "token.revoke" || op == "token.rotate" || op == "token.delete") {
    auto id = jsonu::str(req, "id");
    bool own = !who.token_id.empty() && id == who.token_id;
    if (!own)
      if (auto r = need(who, cap::token_manage); !r) return std::unexpected(r.error());
    if (op == "token.revoke") {
      if (auto r = tokens_->revoke(id, who.name); !r) return std::unexpected(r.error());
      auto closed = tcp_->close_where([&](std::uint64_t cid) {
        auto c = broker_->connections().get(cid);
        return c && c->token_id == id;
      }, "token revoked");
      return ok({{"id", id}, {"sessions_closed", closed}});
    }
    if (op == "token.delete") {
      if (auto r = tokens_->remove(id, who.name); !r) return std::unexpected(r.error());
      return ok({{"id", id}});
    }
    auto issued = tokens_->rotate(id, who.name, jsonu::num<std::int64_t>(req, "grace_ms", 0));
    if (!issued) return std::unexpected(issued.error());
    auto o = token_json(issued->record);
    o["token"] = issued->token;
    o["warning"] = "Copy this token now: it is not stored and cannot be shown again.";
    return json::value(std::move(o));
  }
  // ------------------------------------------------------------- users
  if (op == "user.list" || op == "user.get") {
    if (auto r = need(who, cap::token_read); !r) return std::unexpected(r.error());
    if (op == "user.get") {
      auto u = tokens_->get_user(jsonu::str(req, "username"));
      if (!u) return err(Errc::not_found, "unknown user " + jsonu::str(req, "username"));
      return json::value(u->to_json(false));
    }
    json::array a;
    for (auto& u : tokens_->users()) a.push_back(u.to_json(false));
    return json::value(std::move(a));
  }
  if (op.starts_with("user.")) {
    auto username = jsonu::str(req, "username");
    bool self_password = op == "user.password" && who.method == "password" && who.name == username;
    if (!self_password)
      if (auto r = need(who, cap::token_manage); !r) return std::unexpected(r.error());
    // no privilege escalation through user roles either
    for (auto& role : jsonu::strs(req, "roles")) {
      auto perms = tokens_->resolve_role(role);
      if (!perms) return err(Errc::invalid_argument, "unknown role: " + role);
      if (!who.is_admin() && perms->admin) return err(Errc::forbidden, "only a super_admin may grant super_admin");
      if (!who.is_admin())
        for (auto& c : perms->capabilities)
          if (c == "*" || !who.has(c)) return err(Errc::forbidden, std::format("cannot grant role {}: you lack '{}'", role, c));
    }
    if (op == "user.add") {
      auth::UserSpec spec{username, jsonu::str(req, "description"), jsonu::str(req, "tenant"), jsonu::strs(req, "roles"),
                          jsonu::strs(req, "services"), auth::Permissions::from_json(jsonu::obj(req, "permissions"))};
      auto u = tokens_->add_user(spec, jsonu::str(req, "password"), who.name);
      if (!u) return std::unexpected(u.error());
      return json::value(u->to_json(false));
    }
    if (op == "user.update") {
      auto u = tokens_->update_user(username, req, who.name);
      if (!u) return std::unexpected(u.error());
      return json::value(u->to_json(false));
    }
    if (op == "user.password") {
      if (auto r = tokens_->set_password(username, jsonu::str(req, "password"), who.name); !r) return std::unexpected(r.error());
      return ok({{"username", username}});
    }
    if (op == "user.disable" || op == "user.enable") {
      if (auto r = tokens_->set_user_disabled(username, op == "user.disable", who.name); !r) return std::unexpected(r.error());
      return ok({{"username", username}, {"disabled", op == "user.disable"}});
    }
    if (op == "user.delete") {
      if (auto r = tokens_->delete_user(username, who.name); !r) return std::unexpected(r.error());
      return ok({{"username", username}});
    }
    return err(Errc::invalid_argument, "unknown user op " + op);
  }

  // ------------------------------------------------------------- auth policies & endpoints
  if (op == "auth.status" || op == "endpoints.list") {
    if (auto r = need(who, op == "auth.status" ? cap::token_read : cap::config_read); !r) return std::unexpected(r.error());
    json::array listeners;
    for (auto& l : listeners_)
      listeners.push_back(json::object{{"service", l.service}, {"protocol", l.protocol}, {"surfaces", jsonu::to_array(l.surfaces)},
                                       {"host", l.cfg.host}, {"port", l.port()}, {"tls", l.tls}, {"allow", l.cfg.allow},
                                       {"running", l.running()}, {"url", url_for(l.surfaces.front())},
                                       {"quic_port", l.tcp ? l.tcp->quic_port() : 0}, {"udp_port", l.tcp ? l.tcp->udp_port() : 0},
                                       {"kafka_port", l.tcp ? l.tcp->kafka_port() : 0}});
    if (op == "endpoints.list") return json::value(json::object{{"node", node_id_}, {"listeners", std::move(listeners)}});
    json::array surfaces;
    for (auto& sf : auth_surfaces()) {
      auto p = policy(sf);
      auto* l = listener_for(sf == "producer" || sf == "consumer" ? "broker" : sf);
      if (sf == "task" && !l) l = listener_for("broker");
      surfaces.push_back(json::object{{"surface", sf}, {"mode", p.mode}, {"methods", jsonu::to_array(p.methods)},
                                      {"configured", cfg.get("auth_" + sf).value_or("inherit")},
                                      {"listener", l ? json::value(l->service) : json::value(nullptr)},
                                      {"endpoint", l ? json::value(url_for(l->surfaces.front())) : json::value(nullptr)},
                                      {"tls", l && l->tls}, {"allow", l ? json::value(l->cfg.allow) : json::value("")}});
    }
    surfaces.push_back(json::object{{"surface", "internal"}, {"mode", cluster_->enabled() ? "hmac" : "disabled (standalone)"},
                                    {"methods", json::array{"hmac-sha256"}}, {"configured", "always on"},
                                    {"note", "node-to-node calls are always HMAC-signed with cluster_secret; this cannot be turned off"}});
    {
      auto rc = config();
      std::string mode = !rc.replication_id ? "disabled" : rc.replication_tls_cert.empty() ? "hmac (not encrypted)" : "mutual tls + hmac";
      surfaces.push_back(json::object{{"surface", "replication"}, {"mode", mode},
                                      {"methods", json::array{"hmac-sha256", "mtls"}},
                                      {"note", "Raft between replicas (replication_id, replication_peers); queues and streams with replicas > 1 are replicated"}});
    }
    std::size_t active = 0, users_active = 0, users_disabled = 0, users_locked = 0;
    for (auto& t : tokens_->list()) active += t.active(now_ms());
    for (auto& u : tokens_->users()) {
      if (u.disabled) ++users_disabled;
      else if (u.locked_until > now_ms()) ++users_locked;
      else ++users_active;
    }
    return json::value(json::object{
        {"node", node_id_}, {"cluster", cfg.cluster_name}, {"default_required", cfg.auth_default_required()},
        {"auth_file", cfg.auth_file}, {"surfaces", std::move(surfaces)}, {"listeners", std::move(listeners)},
        {"tokens", json::object{{"active", active}, {"total", tokens_->list().size()}}},
        {"users", json::object{{"active", users_active}, {"disabled", users_disabled}, {"locked", users_locked}}},
        {"lockout", json::object{{"max_failures", cfg.auth_lockout_failures}, {"lockout_ms", cfg.auth_lockout_ms}}},
        {"password_hashing", std::format("argon2id m={}KiB t={} p=1", cfg.password_memory_kib, cfg.password_iterations)},
        {"allow_unauthenticated_exposure", cfg.allow_unauthenticated_exposure}});
  }
  if (op == "auth.policy.set") {
    if (auto r = need(who, cap::config_write); !r) return std::unexpected(r.error());
    auto surface = jsonu::str(req, "surface");
    if (std::find(auth_surfaces().begin(), auth_surfaces().end(), surface) == auth_surfaces().end())
      return err(Errc::invalid_argument, "unknown surface '" + surface + "' (management, dashboard, monitoring, logging, websocket, broker, producer, consumer, task)");
    auto mode = jsonu::str(req, "mode");
    if (!mode.empty())
      if (auto r = set_config("auth_" + surface, mode, who.name); !r) return std::unexpected(r.error());
    if (req.contains("methods")) {
      std::string csv;
      for (auto& m : jsonu::strs(req, "methods")) csv += (csv.empty() ? "" : ",") + m;
      if (auto r = set_config("auth_methods_" + surface, csv, who.name); !r) return std::unexpected(r.error());
    }
    auto p = policy(surface);
    return ok({{"surface", surface}, {"mode", p.mode}, {"methods", jsonu::to_array(p.methods)}});
  }
  if (op == "auth.methods") {
    return json::value(json::array{
        json::object{{"method", "token"}, {"description", "rsx_ access tokens: SHA-256 stored, expiry, revocation, rotation, cluster/node/IP scopes"}},
        json::object{{"method", "oidc"}, {"description", "JWT access tokens (RS256, ES256) of the issuer in oidc_issuer; sent like a token and allowed where the method token is"}},
        json::object{{"method", "password"}, {"description", "username/password users, Argon2id hashes, lockout after repeated failures"}},
        json::object{{"method", "mtls"}, {"description", "client certificates (tls_verify_client); subject mapped to a user in the auth file"}},
        json::object{{"method", "auth_file"}, {"description", "static users/roles JSON file (auth_file), reloaded on SIGHUP"}},
        json::object{{"method", "hmac"}, {"description", "node-to-node: HMAC-SHA256 over cluster_secret with 30 s replay window (always on)"}},
        json::object{{"method", "plugin"}, {"description", "custom AuthProvider plugins (auth_provider=<name>)"}}});
  }

  if (op == "role.list") {
    if (auto r = need(who, cap::token_read); !r) return std::unexpected(r.error());
    json::array a;
    for (auto& r : tokens_->roles()) {
      auto o = r.to_json();
      o["builtin"] = r.origin == "builtin";
      a.push_back(std::move(o));
    }
    return json::value(std::move(a));
  }
  if (op == "role.create" || op == "role.update" || op == "role.delete") {
    if (auto r = need(who, cap::role_manage); !r) return std::unexpected(r.error());
    if (op == "role.delete") {
      if (auto r = tokens_->delete_role(name); !r) return std::unexpected(r.error());
      return ok({{"name", name}});
    }
    auth::RoleRecord rr;
    rr.name = name;
    rr.description = jsonu::str(req, "description");
    rr.perms = auth::Permissions::from_json(jsonu::obj(req, "permissions"));
    if (auto r = tokens_->put_role(rr); !r) return std::unexpected(r.error());
    return ok({{"name", name}});
  }
  if (op == "auth.history") {
    if (auto r = need(who, cap::audit_read); !r) return std::unexpected(r.error());
    json::array a;
    for (auto& e : tokens_->history(jsonu::num<std::size_t>(req, "limit", 200), jsonu::boolean(req, "failures"), jsonu::str(req, "principal")))
      a.push_back(e.to_json());
    return json::value(std::move(a));
  }
  if (op == "auth.sessions" || op == "connection.list") {
    if (auto r = need(who, op == "auth.sessions" ? cap::audit_read : cap::metrics_read); !r) return std::unexpected(r.error());
    auto all = broker_->connections().list(jsonu::boolean(req, "include_closed", op == "connection.list"), cfg.idle_connection_ms,
                                           jsonu::num<std::size_t>(req, "limit", 1000));
    if (op == "connection.list") return json::value(std::move(all));
    json::array a;
    for (auto& c : all)
      if (!jsonu::str(c.as_object(), "principal").empty()) a.push_back(c);
    return json::value(std::move(a));
  }
  if (op == "connection.close") {
    if (auto r = need(who, cap::node_write); !r) return std::unexpected(r.error());
    auto id = jsonu::num<std::uint64_t>(req, "id");
    auto n = tcp_->close_where([&](std::uint64_t c) { return c == id; }, "closed by administrator " + who.name);
    if (!n) return err(Errc::not_found, "no open binary-protocol connection with that id");
    return ok({{"closed", n}});
  }

  // ------------------------------------------------------------- cluster & nodes
  if (op == "cluster.list" || op == "cluster.status" || op == "cluster.health" || op == "cluster.inspect") {
    if (auto r = need(who, cap::cluster_read); !r) return std::unexpected(r.error());
    auto st = cluster_->status();
    if (op == "cluster.list") return json::value(json::array{st});
    if (op == "cluster.inspect") {
      json::array members, events;
      for (auto& m : cluster_->members()) members.push_back(m.to_json(now_ms()));
      for (auto& e : cluster_->events(100)) events.push_back(e.to_json());
      st["members_detail"] = std::move(members);
      st["events"] = std::move(events);
      st["heartbeat_interval_ms"] = cfg.heartbeat_interval_ms;
      st["suspect_after_ms"] = cfg.suspect_after_ms;
      st["dead_after_ms"] = cfg.dead_after_ms;
      st["seeds"] = jsonu::to_array(split(cfg.cluster_seeds, ','));
    }
    return json::value(std::move(st));
  }
  if (op == "cluster.members" || op == "node.list" || op == "node.health") {
    if (auto r = need(who, op == "cluster.members" ? cap::cluster_read : cap::node_read); !r) return std::unexpected(r.error());
    json::array a;
    auto coord = cluster_->coordinator();
    for (auto& m : cluster_->members()) {
      auto o = m.to_json(now_ms());
      o["is_self"] = m.node_id == node_id_;
      o["role"] = m.node_id == coord ? "coordinator" : "member";
      if (op == "node.health") {
        auto s = jsonu::obj(o, "summary");
        bool healthy = (m.state == MemberState::alive || m.state == MemberState::draining) && jsonu::num<int>(s, "services_failed") == 0;
        o = json::object{{"node_id", m.node_id}, {"state", to_string(m.state)}, {"healthy", healthy},
                         {"services_failed", s["services_failed"]}, {"cpu_pct", s["cpu_pct"]}, {"memory_pct", s["memory_pct"]},
                         {"disk_used_pct", s["disk_used_pct"]}, {"heartbeat_age_ms", o["heartbeat_age_ms"]}, {"last_error", m.last_error}};
      }
      a.push_back(std::move(o));
    }
    return json::value(std::move(a));
  }
  if (op == "cluster.events") {
    if (auto r = need(who, cap::cluster_read); !r) return std::unexpected(r.error());
    json::array a;
    for (auto& e : cluster_->events(jsonu::num<std::size_t>(req, "limit", 200))) a.push_back(e.to_json());
    return json::value(std::move(a));
  }
  if (op == "node.inspect" || op == "node.status") {
    if (auto r = need(who, cap::node_read); !r) return std::unexpected(r.error());
    auto ps = ops::process_stats();
    auto sys = ops::system_stats();
    auto disk = ops::disk_stats(cfg.data_dir);
    json::object svc;
    for (auto& s : services_.list()) svc[s->name()] = ops::to_string(s->state());
    json::object o{{"node_id", node_id_},
                   {"cluster", cfg.cluster_name},
                   {"version", RSTRATIX_VERSION},
                   {"state", draining_ ? "draining" : "running"},
                   {"role", cluster_->coordinator() == node_id_ ? "coordinator" : "member"},
                   {"pid", ps.pid},
                   {"hostname", sys.hostname},
                   {"kernel", sys.kernel},
                   {"started_at", started_at_},
                   {"uptime_s", static_cast<double>(now_ms() - started_at_) / 1000.0},
                   {"unclean_previous_shutdown", unclean_},
                   {"url", cluster_->self_url()},
                   {"tcp_port", tcp_port()},
                   {"http_port", http_port()},
                   {"draining", draining_.load()},
                   {"services", std::move(svc)},
                   {"cpus", sys.cpus},
                   {"rss_bytes", ps.rss_bytes},
                   {"threads", ps.threads},
                   {"open_fds", ps.open_fds},
                   {"fd_limit", ps.fd_limit},
                   {"mem_total", sys.mem_total},
                   {"mem_available", sys.mem_available},
                   {"disk_total", disk.total},
                   {"disk_available", disk.available},
                   {"disk_used_pct", disk.used_pct()},
                   {"load", json::array{sys.load1, sys.load5, sys.load15}}};
    if (op == "node.inspect") {
      o["metrics"] = sampler_->latest();
      o["connections"] = broker_->connections().list(false, cfg.idle_connection_ms, 1000);
      json::object c;
      for (auto& [k, v] : cfg.dump()) c[k] = v;
      o["config"] = std::move(c);
    }
    return json::value(std::move(o));
  }
  if (op == "node.drain" || op == "node.undrain") {
    if (auto r = need(who, cap::node_write); !r) return std::unexpected(r.error());
    set_draining(op == "node.drain");
    return ok({{"node_id", node_id_}, {"draining", draining_.load()}});
  }
  if (op == "node.shutdown") {
    if (auto r = need(who, cap::node_write); !r) return std::unexpected(r.error());
    if (!shutdown_hook_) return err(Errc::unavailable, "shutdown is only available when running as rstratixd");
    log::emit(log::Level::warn, "node", "shutdown requested through the management API", {{"by", who.name}});
    std::thread([h = shutdown_hook_] {
      std::this_thread::sleep_for(std::chrono::milliseconds(200));  // let the HTTP reply go out
      h();
    }).detach();
    return ok({{"node_id", node_id_}, {"shutting_down", true}});
  }
  if (op == "node.remove") {
    if (auto r = need(who, cap::cluster_write); !r) return std::unexpected(r.error());
    if (auto r = cluster_->remove(jsonu::str(req, "node"), who.name); !r) return std::unexpected(r.error());
    return ok({{"removed", jsonu::str(req, "node")}});
  }

  // ------------------------------------------------------------- services
  if (op == "service.list" || op == "service.health") {
    if (auto r = need(who, cap::service_read); !r) return std::unexpected(r.error());
    json::array a;
    for (auto& s : services_.list()) {
      auto i = s->info();
      i["node"] = node_id_;
      i["host"] = ops::system_stats().hostname;
      if (op == "service.health") i = json::object{{"name", s->name()}, {"node", node_id_}, {"status", i["status"]}, {"healthy", i["healthy"]}, {"detail", i["health_detail"]}};
      a.push_back(std::move(i));
    }
    return json::value(std::move(a));
  }
  if (op == "service.inspect" || op == "service.status") {
    if (auto r = need(who, cap::service_read); !r) return std::unexpected(r.error());
    auto s = services_.get(name);
    if (!s) return err(Errc::not_found, "unknown service " + name + " (see `rstratix service list`)");
    auto o = op == "service.inspect" ? services_.inspect(name) : s->info();
    o["node"] = node_id_;
    if (op == "service.inspect") {
      log::Query q;
      q.service = name;
      q.min_level = log::Level::warn;
      q.limit = 20;
      json::array recent;
      for (auto& rec : log::query(q)) recent.push_back(parse_or_null(rec.to_json()));
      o["recent_problems"] = std::move(recent);
    }
    return json::value(std::move(o));
  }
  if (op == "service.events") {
    if (auto r = need(who, cap::service_read); !r) return std::unexpected(r.error());
    json::array a;
    for (auto& e : services_.events(jsonu::num<std::size_t>(req, "limit", 200))) a.push_back(e.to_json());
    return json::value(std::move(a));
  }
  if ((op == "service.start" || op == "service.stop" || op == "service.restart") && !services_.get(name)) {
    // friendly names (broker, task-distribution, management, dashboard, ...) act on all mapped services
    auto targets = resolve_services(name);
    if (targets.empty()) return err(Errc::not_found, "unknown service " + name + " (see `rstratix service list`)");
    if (auto r = need(who, cap::service_control); !r) return std::unexpected(r.error());
    json::array done;
    for (auto& t : targets) {
      auto sub = req;
      sub["name"] = t;
      auto r = call_local(who, sub, ctx);
      if (!r) return err(r.error().code, t + ": " + r.error().message);
      done.push_back(json::string(t));
    }
    return ok({{"alias", name}, {"services", std::move(done)}});
  }
  if (op == "service.start" || op == "service.stop" || op == "service.restart" || op == "service.enable" ||
      op == "service.disable" || op == "service.recover") {
    if (auto r = need(who, cap::service_control); !r) return std::unexpected(r.error());
    Result<void> r;
    if (op == "service.start") r = services_.start(name, who.name);
    else if (op == "service.stop") r = services_.stop(name, who.name, jsonu::boolean(req, "cascade"));
    else if (op == "service.restart") r = services_.restart(name, who.name);
    else if (op == "service.enable") r = services_.set_enabled(name, true, who.name);
    else if (op == "service.disable") r = services_.set_enabled(name, false, who.name);
    else {
      auto s = services_.get(name);
      if (!s) r = err(Errc::not_found, "unknown service " + name);
      else if (s->state() != ops::ServiceState::failed && s->health().healthy) r = err(Errc::conflict, name + " is not failed or unhealthy; nothing to recover");
      else r = services_.restart(name, who.name);
    }
    if (!r) return std::unexpected(r.error());
    auto s = services_.get(name);
    return ok({{"service", name}, {"status", ops::to_string(s->state())}});
  }

  // ------------------------------------------------------------- logs
  if (op == "logs.query" || op == "logs.export") {
    if (auto r = need(who, cap::logs_read); !r) return std::unexpected(r.error());
    log::Query q;
    q.service = jsonu::str(req, "service");
    q.component = jsonu::str(req, "component");
    q.search = jsonu::str(req, "search");
    q.trace_id = jsonu::str(req, "trace_id");
    q.request_id = jsonu::str(req, "request_id");
    q.min_level = log::parse_level(jsonu::str(req, "level", "trace"));
    if (auto s = parse_since(jsonu::str(req, "since")); s) q.since_us = s * 1000;
    if (req.contains("since_ms")) q.since_us = jsonu::num<std::int64_t>(req, "since_ms") * 1000;
    if (auto u = jsonu::str(req, "until"); !u.empty()) q.until_us = parse_since(u) * 1000;
    if (req.contains("until_ms")) q.until_us = jsonu::num<std::int64_t>(req, "until_ms") * 1000;
    q.after_seq = jsonu::num<std::uint64_t>(req, "after_seq", 0);
    q.limit = std::max<std::size_t>(1, jsonu::num<std::size_t>(req, "limit", op == "logs.export" ? 100'000 : 200));
    q.include_files = jsonu::boolean(req, "history", true);
    auto target = jsonu::str(req, "node");
    json::array records;
    for (auto& rec : log::query(q)) records.push_back(parse_or_null(rec.to_json()));
    json::object out{{"node", node_id_}, {"last_seq", log::last_seq()}};
    if (target == "all" && cluster_->enabled()) {  // cluster-wide fan-out, merged by time
      json::array errors;
      for (auto& m : cluster_->members()) {
        if (m.node_id == node_id_ || (m.state != MemberState::alive && m.state != MemberState::draining)) continue;
        auto fwd = req;
        fwd["node"] = m.node_id;
        auto r = cluster_->forward(m.node_id, who, fwd, ctx);
        if (!r) {
          errors.push_back(json::object{{"node", m.node_id}, {"error", r.error().message}});
          continue;
        }
        if (auto* rs = r->as_object().if_contains("records"); rs && rs->is_array())
          for (auto& x : rs->as_array()) records.push_back(x);
      }
      std::sort(records.begin(), records.end(), [](auto& a, auto& b) {
        return jsonu::num<std::int64_t>(a.as_object(), "ts_us") < jsonu::num<std::int64_t>(b.as_object(), "ts_us");
      });
      if (records.size() > q.limit) records.erase(records.begin(), records.begin() + static_cast<std::ptrdiff_t>(records.size() - q.limit));
      out["node_errors"] = std::move(errors);
      out["node"] = "all";
    }
    out["records"] = std::move(records);
    return json::value(std::move(out));
  }
  if (op == "logs.stats") {
    if (auto r = need(who, cap::logs_read); !r) return std::unexpected(r.error());
    auto s = log::stats();
    json::object lv, er, wr;
    for (auto& [k, v] : s.by_level) lv[k] = v;
    for (auto& [k, v] : s.errors_by_component) er[k] = v;
    for (auto& [k, v] : s.warnings_by_component) wr[k] = v;
    auto o = log::options();
    json::array services;
    for (auto& sv : services_.list()) services.push_back(json::string(sv->name()));
    for (auto* extra : {"main", "supervisor", "control-plane"}) services.push_back(extra);
    return json::value(json::object{{"by_level", std::move(lv)}, {"errors_by_component", std::move(er)},
                                    {"warnings_by_component", std::move(wr)}, {"dropped", s.dropped}, {"files", s.files},
                                    {"file_bytes", s.file_bytes}, {"dir", o.dir}, {"ring_capacity", o.ring_capacity},
                                    {"retention_ms", o.retention_ms}, {"max_files", o.max_files}, {"last_seq", log::last_seq()},
                                    {"level", log::level_name(log::level())}, {"services", std::move(services)}});
  }

  // ------------------------------------------------------------- resources / scaling
  if (op == "resources.status" || op == "scaling.status" || op == "protection.status" || op == "distribution.status" ||
      op == "workers.status" || op == "concurrency.status" || op == "metrics.resources") {
    if (auto r = need(who, cap::metrics_read); !r) return std::unexpected(r.error());
    auto& rm = *resources_;
    if (op == "resources.status") return json::value(rm.resources());
    if (op == "scaling.status") return json::value(rm.scaling());
    if (op == "protection.status") return json::value(rm.protection());
    if (op == "distribution.status") return json::value(rm.distribution());
    if (op == "metrics.resources") return json::value(rm.metrics());
    auto res = rm.resources();
    auto& lim = res["limits"].as_object();
    auto& use = res["usage"].as_object();
    if (op == "workers.status") {
      auto sc = rm.scaling();
      return json::value(json::object{{"workers", use["workers"]}, {"limit", lim["workers"]},
                                      {"consumers", sc["consumers"]}, {"pools", sc["pools"]}});
    }
    return json::value(json::object{{"auto_scaling", res["auto_scaling"]},
                                    {"connections", json::object{{"active", use["connections"]}, {"limit", lim["connections"]},
                                                                 {"pct", use["connections_pct"]}, {"bytes_per_connection", use["bytes_per_connection"]}}},
                                    {"workers", json::object{{"active", use["workers"]}, {"limit", lim["workers"]}}},
                                    {"tasks", json::object{{"pending", use["tasks_pending"]}, {"limit", lim["tasks"]}}},
                                    {"cores", lim["cores"]},
                                    {"io_threads", io_thread_count()},
                                    {"blocking_threads", lim["blocking_threads"]},
                                    {"pressure", res["pressure"]}});
  }

  // ------------------------------------------------------------- metrics
  if (op.starts_with("metrics.") || op == "overview") {
    if (auto r = need(who, cap::metrics_read); !r) return std::unexpected(r.error());
    auto l = sampler_->latest();
    auto pick = [&](std::initializer_list<const char*> keys) {
      json::object o{{"ts_ms", l["ts_ms"]}, {"node", node_id_}};
      for (auto* k : keys)
        if (auto* v = l.if_contains(k)) o[k] = *v;
      return o;
    };
    if (op == "overview") return admin_call(*broker_, auth::Principal::allow_all(who.name), req);
    if (op == "metrics.overview") return json::value(l);
    if (op == "metrics.exec") {  // pools, workloads, group commit, kernel engines
      auto o = exec::Router::instance().stats();
      json::object kernels;
      for (std::size_t k = 0; k < compute::kKernelCount; ++k) {
        auto kk = static_cast<compute::Kernel>(k);
        kernels[compute::kernel_name(kk)] = compute::engine_name(compute::engine_for(kk));
      }
      o["compute"] = json::object{{"mode", compute::engine_mode()}, {"fortran_built", compute::fortran_available()}, {"kernels", std::move(kernels)}};
      o["crc32c"] = json::object{{"impl", crc32c_impl_name()}, {"auto", crc32c_impl_name(crc32c_auto_impl())}};
      return json::value(std::move(o));
    }
    if (op == "metrics.history") return json::value(sampler_->history(jsonu::num<std::size_t>(req, "points", 300), parse_since(jsonu::str(req, "since"))));
    if (op == "metrics.throughput") return json::value(pick({"messages", "network", "disk"}));
    if (op == "metrics.latency") {
      auto o = pick({"latency"});
      auto fs = metrics::Registry::global().histogram("rstratix_fsync_seconds").snapshot();
      o["fsync"] = json::object{{"count", fs.count}, {"avg_ms", fs.mean_us() / 1000}, {"p99_ms", static_cast<double>(fs.quantile_us(0.99)) / 1000}, {"p999_ms", static_cast<double>(fs.quantile_us(0.999)) / 1000}, {"p9999_ms", static_cast<double>(fs.quantile_us(0.9999)) / 1000}};
      return json::value(std::move(o));
    }
    if (op == "metrics.consumers") {
      auto o = pick({"consumers", "workers", "tasks"});
      json::array lag;
      for (auto& g : broker_->groups().list()) {
        auto gname = jsonu::str(g.as_object(), "group");
        auto d = broker_->groups().describe(gname);
        if (auto* offs = d.if_contains("offsets"); offs && offs->is_array())
          for (auto& x : offs->as_array()) {
            auto sname = jsonu::str(x.as_object(), "stream");
            auto p = jsonu::num<std::uint32_t>(x.as_object(), "partition");
            if (auto s = broker_->stream(sname)) {
              auto end = s->end_offset(p), c = jsonu::num<std::uint64_t>(x.as_object(), "offset");
              lag.push_back(json::object{{"group", gname}, {"stream", sname}, {"partition", p}, {"lag", end > c ? end - c : 0}});
            }
          }
      }
      o["group_lag"] = std::move(lag);
      return json::value(std::move(o));
    }
    if (op == "metrics.storage") {
      auto o = pick({"disk", "streams", "queues"});
      json::array per;
      for (auto& s : broker_->streams()) {
        auto i = s->info();
        per.push_back(json::object{{"stream", s->config().name}, {"bytes", i["bytes"]}, {"messages", i["messages"]},
                                   {"partitions", s->partition_count()}, {"retention_bytes", s->config().retention_bytes},
                                   {"retention_ms", s->config().retention_ms}, {"storage", s->config().storage}});
      }
      o["per_stream"] = std::move(per);
      o["log_files_bytes"] = log::stats().file_bytes;
      return json::value(std::move(o));
    }
    if (op == "metrics.replication") return json::value(pick({"replication", "cluster"}));
    if (op == "metrics.errors") return json::value(pick({"errors"}));
    if (op == "metrics.tasks") return json::value(pick({"tasks", "workers", "queues"}));
    if (op == "metrics.connections") return json::value(pick({"connections", "network"}));
    return err(Errc::invalid_argument, "unknown metrics view: " + op);
  }

  // ------------------------------------------------------------- messaging inspection
  if (op == "consumer.list" || op == "consumer.inspect") {
    if (auto r = need(who, cap::messaging_read); !r) return std::unexpected(r.error());
    json::array a;
    for (auto& q : broker_->queues())
      for (auto& c : q->consumers_info()) {
        auto o = c.as_object();
        o["kind"] = "queue";
        o["id"] = std::format("queue:{}:{}", jsonu::str(o, "queue"), jsonu::num<std::uint64_t>(o, "consumer_id"));
        if (auto conn = broker_->connections().get(jsonu::num<std::uint64_t>(o, "connection_id"))) {
          o["remote"] = conn->remote;
          o["principal"] = conn->principal;
          o["client_id"] = conn->client_id;
        }
        a.push_back(std::move(o));
      }
    for (auto& g : broker_->groups().list()) {
      auto gname = jsonu::str(g.as_object(), "group");
      auto d = broker_->groups().describe(gname);
      if (auto* ms = d.if_contains("members"); ms && ms->is_array())
        for (auto& m : ms->as_array()) {
          auto mo = m.as_object();
          mo["kind"] = "group";
          mo["group"] = gname;
          mo["generation"] = d["generation"];
          mo["state"] = "active";
          mo["id"] = std::format("group:{}:{}", gname, jsonu::str(mo, "member_id"));
          a.push_back(std::move(mo));
        }
    }
    for (auto& s : broker_->subscriptions()) {
      if (s->owner == 0) continue;
      json::object o{{"kind", "subscription"}, {"id", std::format("sub:{}", s->id)}, {"subject", s->filter},
                     {"queue_group", s->queue_group}, {"connection_id", s->owner}, {"delivered", s->delivered.load()},
                     {"state", "active"}};
      if (auto conn = broker_->connections().get(s->owner)) o["remote"] = conn->remote, o["principal"] = conn->principal;
      a.push_back(std::move(o));
    }
    if (op == "consumer.list") return json::value(std::move(a));
    auto id = jsonu::str(req, "id");
    for (auto& c : a)
      if (jsonu::str(c.as_object(), "id") == id || std::to_string(jsonu::num<std::uint64_t>(c.as_object(), "consumer_id")) == id ||
          jsonu::str(c.as_object(), "member_id") == id)
        return json::value(c);
    return err(Errc::not_found, "unknown consumer " + id + " (ids look like queue:<q>:<n>, group:<g>:<member>, sub:<n>)");
  }
  if (op == "partition.list" || op == "partition.inspect") {
    if (auto r = need(who, cap::messaging_read); !r) return std::unexpected(r.error());
    auto only = jsonu::str(req, "stream");
    auto id = jsonu::str(req, "id");
    json::array a;
    for (auto& s : broker_->streams()) {
      auto sname = s->config().name;
      if (!only.empty() && only != sname) continue;
      auto info = s->info();
      auto& parts = info["partitions"].as_array();
      for (auto& p : parts) {
        auto po = p.as_object();
        auto pn = jsonu::num<std::uint32_t>(po, "partition");
        po["id"] = std::format("{}-{}", sname, pn);
        po["stream"] = sname;
        po["leader"] = node_id_;
        po["replicas"] = json::array{json::string(node_id_)};
        po["in_sync_replicas"] = json::array{json::string(node_id_)};
        if (auto* rp = info.if_contains("replication"); rp && rp->is_object()) {
          // replica ids of the stream's Raft group; the leader alone knows who is in sync
          auto& ro = rp->as_object();
          for (auto [to, from] : {std::pair{"leader", "leader"}, {"leader_client", "leader_client"}, {"replicas", "replicas"}})
            if (auto* v = ro.if_contains(from)) po[to] = *v;
          auto* is = ro.if_contains("in_sync");
          po["in_sync_replicas"] = is ? *is : json::value(nullptr);
        }
        po["messages"] = jsonu::num<std::uint64_t>(po, "end_offset") - jsonu::num<std::uint64_t>(po, "start_offset");
        json::array lags;
        for (auto& g : broker_->groups().list()) {
          auto gname = jsonu::str(g.as_object(), "group");
          if (auto c = broker_->groups().committed(gname, sname, pn)) {
            auto end = s->end_offset(pn);
            lags.push_back(json::object{{"group", gname}, {"committed", *c}, {"lag", end > *c ? end - *c : 0}});
          }
        }
        po["consumer_groups"] = std::move(lags);
        if (op == "partition.inspect" && jsonu::str(po, "id") == id) return json::value(std::move(po));
        a.push_back(std::move(po));
      }
    }
    if (op == "partition.inspect") return err(Errc::not_found, "unknown partition " + id + " (ids look like <stream>-<n>)");
    return json::value(std::move(a));
  }
  if (op == "topic.list" || op == "topic.inspect") {
    if (auto r = need(who, cap::messaging_read); !r) return std::unexpected(r.error());
    json::array a;
    for (auto& s : broker_->streams()) {
      auto c = s->config();
      if (op == "topic.inspect" && c.name != name) continue;
      auto i = s->info();
      json::object o{{"name", c.name}, {"subjects", jsonu::to_array(c.subjects)}, {"partitions", s->partition_count()},
                     {"messages", i["messages"]}, {"bytes", i["bytes"]}, {"retention", c.retention == StreamRetention::interest ? "interest" : "limits"},
                     {"retention_ms", c.retention_ms}, {"retention_bytes", c.retention_bytes}, {"compact", c.compact},
                     {"storage", c.storage}, {"replication_factor", c.replicas}};
      if (op == "topic.inspect") {
        o["detail"] = std::move(i);
        json::array groups;
        for (auto& g : broker_->groups().list()) {
          auto gname = jsonu::str(g.as_object(), "group");
          for (std::uint32_t p = 0; p < s->partition_count(); ++p)
            if (broker_->groups().committed(gname, c.name, p)) {
              groups.push_back(json::string(gname));
              break;
            }
        }
        o["consumer_groups"] = std::move(groups);
        return json::value(std::move(o));
      }
      a.push_back(std::move(o));
    }
    if (op == "topic.inspect") return err(Errc::not_found, "unknown topic " + name);
    return json::value(std::move(a));
  }
  if (op == "queue.inspect" || op == "stream.inspect") {
    auto r = admin_call(*broker_, who, json::object{{"op", op == "queue.inspect" ? "queue.info" : "stream.info"}, {"name", name}});
    if (!r) return r;
    auto o = r->as_object();
    if (op == "queue.inspect")
      if (auto q = broker_->queue(name)) {
        o["consumers_detail"] = q->consumers_info();
        auto rates = sampler_->queue_rates();
        if (rates.contains(name)) o["rates"] = json::object{{"publish_ps", rates[name].first}, {"ack_ps", rates[name].second}};
      }
    return json::value(std::move(o));
  }

  // ------------------------------------------------------------- alerts
  if (op.starts_with("alerts.")) {
    bool write = op == "alerts.ack" || op == "alerts.resolve" || op.starts_with("alerts.rule.") || op.starts_with("alerts.channel.");
    if (auto r = need(who, write ? cap::alerts_manage : cap::alerts_read); !r) return std::unexpected(r.error());
    if (op == "alerts.list" || op == "alerts.history") {
      json::array a;
      for (auto& i : alerts_->incidents(op == "alerts.list" && !jsonu::boolean(req, "all"), jsonu::num<std::size_t>(req, "limit", 500)))
        a.push_back(i.to_json());
      return json::value(std::move(a));
    }
    if (op == "alerts.get") {
      auto i = alerts_->incident(jsonu::str(req, "id"));
      if (!i) return err(Errc::not_found, "unknown incident");
      auto o = i->to_json();
      log::Query q;  // related log lines around the incident for investigation
      q.since_us = (i->started_at - 60'000) * 1000;
      q.until_us = ((i->resolved_at ? i->resolved_at : now_ms()) + 5000) * 1000;
      q.min_level = log::Level::warn;
      q.limit = 100;
      json::array related;
      for (auto& rec : log::query(q)) related.push_back(parse_or_null(rec.to_json()));
      o["related_logs"] = std::move(related);
      return json::value(std::move(o));
    }
    if (op == "alerts.ack" || op == "alerts.resolve") {
      auto id = jsonu::str(req, "id");
      auto note = jsonu::str(req, "note");
      auto r = op == "alerts.ack" ? alerts_->acknowledge(id, who.name, note) : alerts_->resolve(id, who.name, note);
      if (!r) return std::unexpected(r.error());
      return ok({{"id", id}});
    }
    if (op == "alerts.rules") {
      json::array a;
      for (auto& r : alerts_->rules()) a.push_back(r.to_json());
      return json::value(json::object{{"rules", std::move(a)}, {"types", jsonu::to_array(AlertEngine::rule_types())}});
    }
    if (op == "alerts.rule.put") {
      auto r = AlertRule::from_json(jsonu::obj(req, "rule"));
      if (!r) return std::unexpected(r.error());
      if (r->channels.empty()) r->channels = {"log"};
      if (auto p = alerts_->put_rule(*r); !p) return std::unexpected(p.error());
      return ok({{"id", r->id}});
    }
    if (op == "alerts.rule.delete") {
      if (auto p = alerts_->delete_rule(jsonu::str(req, "id")); !p) return std::unexpected(p.error());
      return ok();
    }
    if (op == "alerts.channels") {
      json::array a;
      for (auto& c : alerts_->channels()) a.push_back(c.to_json());
      return json::value(std::move(a));
    }
    if (op == "alerts.channel.put") {
      auto c = AlertChannel::from_json(jsonu::obj(req, "channel"));
      if (!c) return std::unexpected(c.error());
      if (auto p = alerts_->put_channel(*c); !p) return std::unexpected(p.error());
      return ok({{"name", c->name}});
    }
    if (op == "alerts.channel.delete") {
      if (auto p = alerts_->delete_channel(name); !p) return std::unexpected(p.error());
      return ok();
    }
    if (op == "alerts.channel.test") {
      auto r = alerts_->test_channel(name);
      if (!r) return std::unexpected(r.error());
      return json::value(*r);
    }
    return err(Errc::invalid_argument, "unknown alerts op " + op);
  }

  // ------------------------------------------------------------- diagnostics
  if (op.starts_with("diagnostics.") || op == "verify") {
    if (auto r = need(who, cap::diagnostics_run); !r) return std::unexpected(r.error());
    if (op == "verify") return json::value(broker_->verify());
    if (op == "diagnostics.run") return json::value(run_diagnostics(*this, req));
    if (op == "diagnostics.report") return json::value(diagnostics_report(*this));
    if (op == "diagnostics.crashes") return json::value(list_crashes(*this));
    if (op == "diagnostics.connectivity") return json::value(cluster_->probe_peers());
    return err(Errc::invalid_argument, "unknown diagnostics op " + op);
  }

  // ------------------------------------------------------------- config & plugins
  if (op == "config.get" || op == "config.validate") {
    if (auto r = need(who, cap::config_read); !r) return std::unexpected(r.error());
    if (op == "config.validate") {
      auto d = run_diagnostics(*this, json::object{{"verify_storage", false}, {"probe_peers", false}});
      for (auto& c : d["checks"].as_array())
        if (jsonu::str(c.as_object(), "check") == "configuration") return json::value(c);
      return ok();
    }
    json::object values;
    for (auto& [k, v] : cfg.dump()) values[k] = v;
    json::array keys;
    for (auto& k : Config::keys())
      keys.push_back(json::object{{"name", k.name}, {"dynamic", k.dynamic}, {"description", k.description}});
    return json::value(json::object{{"node", node_id_}, {"values", std::move(values)}, {"keys", std::move(keys)}});
  }
  if (op == "config.set") {
    if (auto r = need(who, cap::config_write); !r) return std::unexpected(r.error());
    auto key = jsonu::str(req, "key");
    if (auto r = set_config(key, jsonu::str(req, "value"), who.name); !r) return std::unexpected(r.error());
    return ok({{"key", key}, {"value", config().get(key).value_or("")}});
  }
  if (op == "config.history" || op == "config.overrides" || op == "config.backups") {
    if (auto r = need(who, cap::config_read); !r) return std::unexpected(r.error());
    if (op == "config.history") return json::value(config_history(jsonu::num<std::size_t>(req, "limit", 200)));
    if (op == "config.overrides") return json::value(config_overrides());
    return json::value(config_backups());
  }
  if (op == "config.reload") {
    if (auto r = need(who, cap::config_write); !r) return std::unexpected(r.error());
    auto r = reload_config(who.name);
    if (!r) return std::unexpected(r.error());
    return json::value(*r);
  }
  if (op == "encryption.status") {
    if (auto r = need(who, cap::config_read); !r) return std::unexpected(r.error());
    return json::value(encryption_status());
  }
  if (op == "system.info") {
    if (auto r = need(who, cap::node_read); !r) return std::unexpected(r.error());
    std::error_code ec;
    auto exe = fs::read_symlink("/proc/self/exe", ec).string();
    return json::value(json::object{{"version", RSTRATIX_VERSION}, {"storage_format", kStorageFormat}, {"executable", exe},
                                    {"config_file", cfg.config_file}, {"config_dir", cfg.config_dir}, {"data_dir", cfg.data_dir},
                                    {"profile", cfg.profile}, {"log_files", cfg.log_files},
                                    {"systemd", std::getenv("INVOCATION_ID") != nullptr},
                                    {"pid", static_cast<std::int64_t>(::getpid())}});
  }
  if (op == "backup.create" || op == "backup.status" || op == "backup.list") {
    if (auto r = need(who, op == "backup.create" ? cap::config_write : cap::config_read); !r) return std::unexpected(r.error());
    if (op == "backup.status") return json::value(backup_->status());
    if (op == "backup.create") {
      auto r = backup_->start(name, who.name);
      return r ? Result<json::value>(json::value(std::move(*r))) : std::unexpected(r.error());
    }
    auto r = backup_->list();
    return r ? Result<json::value>(json::value(std::move(*r))) : std::unexpected(r.error());
  }
  if (op == "config.reset" || op == "config.backup" || op == "config.restore") {
    if (auto r = need(who, cap::config_write); !r) return std::unexpected(r.error());
    if (op == "config.reset") {
      if (auto r = reset_config(jsonu::str(req, "key"), who.name); !r) return std::unexpected(r.error());
      return ok({{"key", jsonu::str(req, "key")}});
    }
    auto r = op == "config.backup" ? backup_config(who.name) : restore_config(name, who.name);
    if (!r) return std::unexpected(r.error());
    return json::value(*r);
  }
  if (op == "plugins.list") {
    if (auto r = need(who, cap::config_read); !r) return std::unexpected(r.error());
    auto st = admin_call(*broker_, who, json::object{{"op", "strategies.list"}});
    json::object o{{"plugin_dir", cfg.plugin_dir}, {"loaded", jsonu::to_array(loaded_plugins())}};
    if (st) o["registries"] = *st;
    return json::value(std::move(o));
  }

  // ------------------------------------------------------------- data plane management
  if (op == "metadata.compact") {
    if (auto r = need(who, cap::config_write); !r) return std::unexpected(r.error());
    broker_->compact_metadata();
    return ok();
  }
  // Everything else (streams, queues, exchanges, bindings, pipelines, groups) is the
  // broker's resource API with per-resource RBAC.
  return admin_call(*broker_, who, req);
}

// ================================================================== REST mapping
namespace {

unsigned status_for(Errc c) {
  switch (c) {
    case Errc::not_found: return 404;
    case Errc::already_exists: case Errc::conflict: return 409;
    case Errc::invalid_argument: return 400;
    case Errc::limit_exceeded: return 413;
    case Errc::forbidden: return 403;
    case Errc::unauthenticated: return 401;
    case Errc::rejected: return 429;
    case Errc::unavailable: case Errc::no_responders: return 503;
    default: return 500;
  }
}

http::ApiReply reply(const Result<json::value>& r) {
  if (!r) return {status_for(r.error().code), json::serialize(json::object{{"error", errc_name(r.error().code)}, {"message", r.error().message}})};
  return {200, json::serialize(*r)};
}

}  // namespace

std::optional<http::ApiReply> Runtime::handle_api(const http::ApiRequest& req, const http::Authenticate& authenticate) {
  auto& P = req.parts;
  // ---- internal node-to-node RPC (HMAC authenticated, never user credentials)
  if (P.size() == 3 && P[0] == "internal" && P[1] == "v1" && req.method == "POST") {
    std::string error;
    auto header = [&](const char* k) { auto it = req.headers.find(k); return it == req.headers.end() ? std::string() : it->second; };
    if (!cluster_->verify_signature(req.path, req.body, header("x-rstratix-timestamp"), header("x-rstratix-signature"), error)) {
      log::emit(log::Level::warn, "cluster", "rejected internal RPC", {{"path", req.path}, {"peer", req.ctx.peer_ip}, {"reason", error}});
      return http::ApiReply{401, json::serialize(json::object{{"error", "unauthenticated"}, {"message", error}})};
    }
    boost::system::error_code ec;
    auto v = json::parse(req.body, ec);
    if (ec || !v.is_object()) return http::ApiReply{400, R"({"error":"invalid_argument","message":"body must be JSON"})"};
    if (P[2] == "gossip") {
      auto r = cluster_->on_gossip(v.as_object());
      if (!r) return reply(std::unexpected(r.error()));
      return http::ApiReply{200, json::serialize(*r)};
    }
    if (P[2] == "admin") {
      auto r = cluster_->on_forwarded(v.as_object());
      if (!r) return reply(r);
      return http::ApiReply{200, json::serialize(json::object{{"ok", true}, {"result", *r}})};
    }
    return http::ApiReply{404, R"({"error":"not_found"})"};
  }
  if (P.size() < 3 || P[0] != "api" || P[1] != "v1") return std::nullopt;

  const std::string& m = req.method;
  std::vector<std::string> R(P.begin() + 2, P.end());
  json::object body;
  if (!req.body.empty()) {
    boost::system::error_code ec;
    auto v = json::parse(req.body, ec);
    if (!ec && v.is_object()) body = v.as_object();
  }
  // Build the management request for this route (or fall through to built-in routes).
  json::object op;
  auto with_query = [&](json::object o) {
    for (auto& [k, v] : req.query)
      if (!o.contains(k)) o[k] = v;
    return o;
  };
  auto is = [&](const char* method, std::size_t n, std::initializer_list<const char*> fixed) {
    if (m != method || R.size() != n) return false;
    std::size_t i = 0;
    for (auto* f : fixed) {
      if (f && R[i] != f) return false;
      ++i;
    }
    return true;
  };
  bool download = false;
  std::string download_name;

  if (is("GET", 1, {"cluster"})) op = {{"op", "cluster.status"}};
  else if (is("GET", 2, {"cluster", "members"})) op = {{"op", "cluster.members"}};
  else if (is("GET", 2, {"cluster", "events"})) op = with_query({{"op", "cluster.events"}});
  else if (is("GET", 2, {"cluster", "inspect"})) op = {{"op", "cluster.inspect"}};
  else if (is("GET", 1, {"nodes"})) op = {{"op", "node.list"}};
  else if (is("GET", 2, {"nodes", "health"})) op = {{"op", "node.health"}};
  else if (is("GET", 2, {"nodes", nullptr})) op = {{"op", "node.inspect"}, {"node", R[1]}};
  else if (is("POST", 3, {"nodes", nullptr, nullptr}) && (R[2] == "drain" || R[2] == "undrain" || R[2] == "shutdown")) op = {{"op", "node." + R[2]}, {"node", R[1]}};
  else if ((is("POST", 3, {"nodes", nullptr, "remove"})) || is("DELETE", 2, {"nodes", nullptr})) op = {{"op", "node.remove"}, {"node", R[1]}};
  else if (is("GET", 1, {"services"})) op = with_query({{"op", "service.list"}});
  else if (is("GET", 2, {"services", "events"})) op = with_query({{"op", "service.events"}});
  else if (is("GET", 2, {"services", "health"})) op = with_query({{"op", "service.health"}});
  else if (is("GET", 2, {"services", nullptr})) op = with_query({{"op", "service.inspect"}, {"name", R[1]}});
  else if (is("POST", 3, {"services", nullptr, nullptr})) op = with_query({{"op", "service." + R[2]}, {"name", R[1]}});
  else if (is("GET", 1, {"logs"})) op = with_query({{"op", "logs.query"}});
  else if (is("GET", 2, {"logs", "stats"})) op = {{"op", "logs.stats"}};
  else if (is("GET", 2, {"logs", "export"})) op = with_query({{"op", "logs.export"}}), download = true, download_name = "rstratix-logs.jsonl";
  else if (is("GET", 2, {"metrics", nullptr})) op = with_query({{"op", "metrics." + R[1]}});
  else if (is("GET", 1, {"consumers"})) op = with_query({{"op", "consumer.list"}});
  else if (is("GET", 1, {"resources"})) op = {{"op", "resources.status"}};
  else if (is("GET", 1, {"scaling"})) op = {{"op", "scaling.status"}};
  else if (is("GET", 1, {"protection"})) op = {{"op", "protection.status"}};
  else if (is("GET", 1, {"distribution"})) op = {{"op", "distribution.status"}};
  else if (is("GET", 1, {"workers"})) op = {{"op", "workers.status"}};
  else if (is("GET", 1, {"concurrency"})) op = {{"op", "concurrency.status"}};
  else if (is("GET", 2, {"consumers", nullptr})) op = with_query({{"op", "consumer.inspect"}, {"id", R[1]}});
  else if (is("GET", 1, {"connections"})) op = with_query({{"op", "connection.list"}});
  else if (is("DELETE", 2, {"connections", nullptr})) op = {{"op", "connection.close"}, {"id", std::stoull(R[1])}};
  else if (is("GET", 1, {"partitions"})) op = with_query({{"op", "partition.list"}});
  else if (is("GET", 2, {"partitions", nullptr})) op = {{"op", "partition.inspect"}, {"id", R[1]}};
  else if (is("GET", 1, {"topics"})) op = {{"op", "topic.list"}};
  else if (is("GET", 2, {"topics", nullptr})) op = {{"op", "topic.inspect"}, {"name", R[1]}};
  else if (is("GET", 1, {"tokens"})) op = with_query({{"op", "token.list"}});
  else if (is("POST", 1, {"tokens"})) op = body, op["op"] = "token.create";
  else if (is("GET", 2, {"tokens", nullptr})) op = {{"op", "token.get"}, {"id", R[1]}};
  else if (is("DELETE", 2, {"tokens", nullptr})) op = {{"op", "token.delete"}, {"id", R[1]}};
  else if (is("POST", 3, {"tokens", nullptr, nullptr})) op = body, op["op"] = "token." + R[2], op["id"] = R[1];
  else if (is("GET", 1, {"roles"})) op = {{"op", "role.list"}};
  else if (is("POST", 1, {"roles"})) op = body, op["op"] = "role.create";
  else if (is("PUT", 2, {"roles", nullptr})) op = body, op["op"] = "role.update", op["name"] = R[1];
  else if (is("DELETE", 2, {"roles", nullptr})) op = {{"op", "role.delete"}, {"name", R[1]}};
  else if (is("GET", 2, {"auth", "history"})) op = with_query({{"op", "auth.history"}}), op["failures"] = req.q("failures") == "true";
  else if (is("GET", 2, {"auth", "sessions"})) op = {{"op", "auth.sessions"}};
  else if (is("GET", 1, {"alerts"})) op = with_query({{"op", "alerts.list"}}), op["all"] = req.q("all") == "true";
  else if (is("GET", 2, {"alerts", "history"})) op = with_query({{"op", "alerts.history"}});
  else if (is("GET", 2, {"alerts", "rules"})) op = {{"op", "alerts.rules"}};
  else if (is("POST", 2, {"alerts", "rules"})) op = {{"op", "alerts.rule.put"}, {"rule", body}};
  else if (is("PUT", 3, {"alerts", "rules", nullptr})) body["id"] = R[2], op = {{"op", "alerts.rule.put"}, {"rule", body}};
  else if (is("DELETE", 3, {"alerts", "rules", nullptr})) op = {{"op", "alerts.rule.delete"}, {"id", R[2]}};
  else if (is("GET", 2, {"alerts", "channels"})) op = {{"op", "alerts.channels"}};
  else if (is("POST", 2, {"alerts", "channels"})) op = {{"op", "alerts.channel.put"}, {"channel", body}};
  else if (is("DELETE", 3, {"alerts", "channels", nullptr})) op = {{"op", "alerts.channel.delete"}, {"name", R[2]}};
  else if (is("POST", 4, {"alerts", "channels", nullptr, "test"})) op = {{"op", "alerts.channel.test"}, {"name", R[2]}};
  else if (is("GET", 2, {"alerts", nullptr})) op = {{"op", "alerts.get"}, {"id", R[1]}};
  else if (is("POST", 3, {"alerts", nullptr, nullptr}) && (R[2] == "ack" || R[2] == "resolve")) op = body, op["op"] = "alerts." + R[2], op["id"] = R[1];
  else if (is("GET", 1, {"diagnostics"})) op = with_query({{"op", "diagnostics.run"}}), op["verify_storage"] = req.q("verify_storage", "true") == "true", op["probe_peers"] = req.q("probe_peers", "true") == "true";
  else if (is("GET", 2, {"diagnostics", "report"})) op = {{"op", "diagnostics.report"}}, download = req.q("download") == "true", download_name = "rstratix-diagnostics-" + node_id_ + ".json";
  else if (is("GET", 2, {"diagnostics", "crashes"})) op = {{"op", "diagnostics.crashes"}};
  else if (is("GET", 2, {"diagnostics", "connectivity"})) op = {{"op", "diagnostics.connectivity"}};
  else if (is("GET", 2, {"config", "validate"})) op = {{"op", "config.validate"}};
  else if (is("GET", 1, {"plugins"})) op = {{"op", "plugins.list"}};
  else if (is("GET", 2, {"auth", "status"})) op = {{"op", "auth.status"}};
  else if (is("GET", 2, {"auth", "methods"})) op = {{"op", "auth.methods"}};
  else if (is("PUT", 3, {"auth", "policies", nullptr})) op = body, op["op"] = "auth.policy.set", op["surface"] = R[2];
  else if (is("GET", 1, {"endpoints"})) op = {{"op", "endpoints.list"}};
  else if (is("GET", 1, {"users"})) op = {{"op", "user.list"}};
  else if (is("POST", 1, {"users"})) op = body, op["op"] = "user.add";
  else if (is("GET", 2, {"users", nullptr})) op = {{"op", "user.get"}, {"username", R[1]}};
  else if (is("PUT", 2, {"users", nullptr})) op = body, op["op"] = "user.update", op["username"] = R[1];
  else if (is("DELETE", 2, {"users", nullptr})) op = {{"op", "user.delete"}, {"username", R[1]}};
  else if (is("POST", 3, {"users", nullptr, nullptr}) && (R[2] == "disable" || R[2] == "enable" || R[2] == "password"))
    op = body, op["op"] = "user." + R[2], op["username"] = R[1];
  else if (is("GET", 2, {"config", "history"})) op = with_query({{"op", "config.history"}});
  else if (is("GET", 2, {"config", "overrides"})) op = {{"op", "config.overrides"}};
  else if (is("DELETE", 3, {"config", "overrides", nullptr})) op = {{"op", "config.reset"}, {"key", R[2]}};
  else if (is("POST", 1, {"backups"})) op = {{"op", "backup.create"}, {"name", jsonu::str(body, "name")}};
  else if (is("GET", 1, {"encryption"})) op = {{"op", "encryption.status"}};
  else if (is("GET", 1, {"backups"})) op = {{"op", "backup.list"}};
  else if (is("GET", 2, {"backups", "status"})) op = {{"op", "backup.status"}};
  else if (is("POST", 2, {"config", "backup"})) op = {{"op", "config.backup"}};
  else if (is("POST", 2, {"config", "reload"})) op = {{"op", "config.reload"}};
  else if (is("GET", 1, {"system"})) op = {{"op", "system.info"}};
  else if (is("GET", 2, {"config", "backups"})) op = {{"op", "config.backups"}};
  else if (is("POST", 2, {"config", "restore"})) op = {{"op", "config.restore"}, {"name", jsonu::str(body, "name")}};
  else if (is("GET", 2, {"queues", nullptr}) && req.q("inspect") == "true") op = {{"op", "queue.inspect"}, {"name", R[1]}};
  else return std::nullopt;

  if (!req.q("node").empty() && !op.contains("node")) op["node"] = req.q("node");
  auto [principal, authed] = authenticate();
  if (!authed)
    return http::ApiReply{401, R"({"error":"unauthenticated","message":"authentication required: send Authorization: Bearer <token>"})",
                          "application/json", {{"WWW-Authenticate", "Bearer"}}};
  auto r = call(principal, op, req.ctx);
  if (r && download) {
    if (jsonu::str(op, "op") == "logs.export") {
      std::string out;
      for (auto& rec : r->as_object()["records"].as_array()) out += json::serialize(rec) + "\n";
      return http::ApiReply{200, std::move(out), "application/x-ndjson", {{"Content-Disposition", "attachment; filename=\"" + download_name + "\""}}};
    }
    return http::ApiReply{200, json::serialize(*r), "application/json", {{"Content-Disposition", "attachment; filename=\"" + download_name + "\""}}};
  }
  return reply(r);
}

}  // namespace rstratix::node
