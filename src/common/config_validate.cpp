#include <algorithm>
#include <filesystem>
#include <boost/asio/ip/address.hpp>
#include <boost/asio/ip/network_v4.hpp>
#include <boost/asio/ip/network_v6.hpp>
#include <format>
#include <map>
#include <set>

#include <openssl/opensslv.h>

#include "rstratix/auth/oidc.hpp"
#include "rstratix/compute/engine.hpp"
#include "rstratix/common/crc32c.hpp"
#include "rstratix/common/exec.hpp"
#include "rstratix/common/config.hpp"
#include "rstratix/storage/coded_file.hpp"
#include "rstratix/storage/keyring.hpp"

namespace rstratix {

namespace ip = boost::asio::ip;

ListenerConfig Config::listener(const std::string& s) const {
  ListenerConfig l;
  if (auto it = listeners.find(s); it != listeners.end()) l = it->second;
  if (s == "task") {
    if (l.host.empty()) l.host = tcp_host;
    l.enabled = task_enabled && l.enabled;
    return l;
  }
  if (s == "broker") {
    if (l.host.empty()) l.host = tcp_host;
    if (!l.port) l.port = tcp_port;
    l.enabled = tcp_enabled && l.enabled;
    return l;
  }
  if (l.host.empty()) l.host = http_host;
  if (!l.port) l.port = http_port;
  l.enabled = l.enabled && http_enabled;
  return l;
}

std::string Config::auth_mode(const std::string& s) const {
  auto get = [&](const std::string& k) {
    auto it = auth_modes.find(k);
    return it == auth_modes.end() ? std::string("inherit") : it->second;
  };
  auto m = get(s);
  if (m == "inherit" && (s == "producer" || s == "consumer" || s == "task")) m = get("broker");
  if (m == "inherit") m = auth_default_required() ? "required" : "none";
  return m;
}

std::vector<std::string> Config::auth_method_list(const std::string& s) const {
  std::vector<std::string> out;
  auto it = auth_methods.find(s);
  if (it == auth_methods.end() && (s == "producer" || s == "consumer" || s == "task")) it = auth_methods.find("broker");
  if (it != auth_methods.end())
    for (auto& m : split(it->second, ','))
      if (auto t = trim(m); !t.empty()) out.push_back(t);
  if (out.empty()) out = {"token", "password", "mtls"};
  return out;
}

namespace {
bool parse_addr(const std::string& h, ip::address& out) {
  boost::system::error_code ec;
  out = ip::make_address(h, ec);
  return !ec;
}
bool valid_allow(const std::string& csv, std::string& bad) {
  for (auto& part : split(csv, ',')) {
    auto c = trim(part);
    if (c.empty()) continue;
    boost::system::error_code ec;
    if (c.find('/') == std::string::npos) ip::make_address(c, ec);
    else if (c.find(':') != std::string::npos) ip::make_network_v6(c, ec);
    else ip::make_network_v4(c, ec);
    if (ec) return bad = c, false;
  }
  return true;
}
bool overlaps(const ip::address& a, const ip::address& b) {
  return a == b || a.is_unspecified() || b.is_unspecified();
}
}  // namespace

ConfigReport Config::validate() const {
  ConfigReport r;
  auto err = [&](std::string m) { r.errors.push_back(std::move(m)); };
  auto warn = [&](std::string m) { r.warnings.push_back(std::move(m)); };

  if (std::find(profiles().begin(), profiles().end(), profile) == profiles().end()) err("unknown profile '" + profile + "'");
  if (std::string e; !exec::Router::validate_routes(exec_routes, &e)) err(e);
  if (overload_policy != "backpressure" && overload_policy != "reject") err("overload_policy must be backpressure or reject");
  for (auto [name, hi, crit] : std::initializer_list<std::tuple<const char*, std::uint32_t, std::uint32_t>>{
           {"memory", memory_high_pct, memory_critical_pct}, {"cpu", cpu_high_pct, cpu_critical_pct}, {"fd", fd_high_pct, fd_critical_pct}})
    if (hi == 0 || hi > crit || crit > 100) err(std::format("{0}_high_pct ({1}) must be > 0 and <= {0}_critical_pct ({2}) <= 100", name, hi, crit));
  if (disk_free_critical_pct > disk_free_low_pct || disk_free_low_pct >= 100)
    err(std::format("disk_free_critical_pct ({}) must be <= disk_free_low_pct ({}) < 100", disk_free_critical_pct, disk_free_low_pct));
  if (disk_latency_high_ms > disk_latency_critical_ms)
    err(std::format("disk_latency_high_ms ({}) must be <= disk_latency_critical_ms ({})", disk_latency_high_ms, disk_latency_critical_ms));
  if (replica_lag_high > replica_lag_critical)
    err(std::format("replica_lag_high ({}) must be <= replica_lag_critical ({})", replica_lag_high, replica_lag_critical));
  if (backpressure_max_delay_ms > 10'000) err("backpressure_max_delay_ms must be at most 10000");
  if (memory_reserve_pct >= 90) err("memory_reserve_pct must be below 90");
  if (host_memory_low_pct >= 100) err("host_memory_low_pct must be below 100 (0 = ignore host memory)");
  if (host_memory_critical_own_pct > 100) err("host_memory_critical_own_pct must be at most 100");
  if (scaling_hysteresis_pct >= 50) err("scaling_hysteresis_pct must be below 50");
  if (resource_interval_ms < 50) err("resource_interval_ms must be at least 50");
  if (consumers_max && consumers_min > consumers_max) err("consumers_min must be <= consumers_max");
  if (compute_engine != "auto" && compute_engine != "cpp" && compute_engine != "fortran")
    err("compute_engine must be auto, cpp or fortran");
  else if (compute_engine == "fortran" && !compute::fortran_available())
    err("compute_engine=fortran: this build has no Fortran engine (use auto or cpp)");
  static const std::map<std::string, Crc32cImpl> crc_impls = {
      {"auto", Crc32cImpl::Auto}, {"sw", Crc32cImpl::Sw}, {"hw1", Crc32cImpl::Hw1}, {"hw3", Crc32cImpl::Hw3}, {"asm3", Crc32cImpl::Asm3}};
  if (auto it = crc_impls.find(crc32c_impl); it == crc_impls.end() || !crc32c_impl_supported(it->second))
    err("crc32c_impl=" + crc32c_impl + " is not supported on this CPU/build (auto, sw, hw1, hw3, asm3)");
  struct L {
    std::string name, proto;  // proto: http | tcp
    std::vector<std::string> surfaces;
    ip::address addr;
    std::string host;
    std::uint16_t port;
    bool tls;
    std::string allow;
  };
  std::vector<L> ls;
  auto add = [&](const std::string& surface, const std::string& proto, const ListenerConfig& lc) {
    ip::address a;
    if (!parse_addr(lc.host, a)) return err(std::format("{}: invalid bind address '{}'", surface, lc.host));
    std::string bad;
    if (!valid_allow(lc.allow, bad)) return err(std::format("{}: invalid entry '{}' in {}_allow", surface, bad, surface));
    bool tls = lc.tls && !tls_cert.empty();
    if (proto == "http") {
      for (auto& l : ls)
        if (l.proto == "http" && l.host == lc.host && l.port == lc.port && (l.port != 0 || surface != "")) {
          if (l.tls != tls) return err(std::format("{} and {} share {}:{} but disagree on TLS", surface, l.surfaces.front(), lc.host, lc.port));
          if (l.allow != lc.allow)
            warn(std::format("{} shares {}:{} with {}: the listener uses the allowlist of the first surface", surface, lc.host, lc.port, l.surfaces.front()));
          l.surfaces.push_back(surface);
          return;
        }
    }
    ls.push_back({surface, proto, {surface}, a, lc.host, lc.port, tls, lc.allow});
  };
  if (auto b = listener("broker"); b.enabled) add("broker", "tcp", b);
  if (task_enabled) {
    auto t = listener("task");
    if (!t.port) err("task_enabled=true requires task_port");
    else add("task", "tcp", t);
  }
  for (auto& s : http_surfaces()) {
    auto l = listener(s);
    if (l.enabled) add(s, "http", l);
  }
  // conflicts between distinct listeners (port 0 = ephemeral, never conflicts)
  for (std::size_t i = 0; i < ls.size(); ++i)
    for (std::size_t j = i + 1; j < ls.size(); ++j) {
      auto& a = ls[i];
      auto& b = ls[j];
      if (!a.port || a.port != b.port || !overlaps(a.addr, b.addr)) continue;
      err(std::format("port conflict: {} ({}:{}) and {} ({}:{}) cannot both bind", a.surfaces.front(), a.host, a.port,
                      b.surfaces.front(), b.host, b.port));
    }
  // exposure: unauthenticated surfaces must not be reachable from anywhere
  for (auto& l : ls) {
    for (auto& s : l.surfaces) {
      std::vector<std::string> classes{s};
      if (s == "broker") classes = {"broker", "producer", "consumer", "task"};
      for (auto& c : classes) {
        auto mode = auth_mode(c);
        if (mode == "required" || c == "dashboard" || c == "internal") continue;
        bool restricted = l.addr.is_loopback() || !trim(l.allow).empty() || (l.tls && tls_verify_client);
        if (restricted) continue;
        auto msg = std::format("auth_{}={} but {} listens on {}:{} without an allowlist or mutual TLS", c, mode, l.surfaces.front(),
                               l.host, l.port);
        if (allow_unauthenticated_exposure) warn(msg + " (allowed by allow_unauthenticated_exposure)");
        else err(msg + ": bind to 127.0.0.1, set " + l.surfaces.front() + "_allow, enable mTLS, require auth, or set allow_unauthenticated_exposure=true");
      }
    }
  }
  if (cache_threading == "single" && cache_io_threads > 1)
    err("cache_threading=single serves the cache with one thread: leave cache_io_threads at 0 (or 1), or use multi");
  if (!cache_snapshot_load && (cache_snapshot_interval_s || cache_snapshot_on_shutdown))
    warn("snapshots of the cache are written but not loaded: cache_snapshot_load=false");
  if (cache_snapshot_interval_s && cache_snapshot_interval_s < 10)
    warn("cache_snapshot_interval_s is under 10: every snapshot writes the whole cache");
  if (quic_port || udp_port) {
    auto b = listener("broker");
    if (!b.enabled) err("quic_port and udp_port belong to the broker listener: they need tcp_enabled=true");
    if (quic_port && quic_port == udp_port) err("quic_port and udp_port are both UDP ports: they must differ");
    if (quic_port && (tls_cert.empty() || tls_key.empty())) err("quic_port needs tls_cert and tls_key (QUIC is always encrypted)");
#if OPENSSL_VERSION_NUMBER < 0x30500000L || defined(OPENSSL_NO_QUIC)
    if (quic_port) err("quic_port: this build has no QUIC support (it needs OpenSSL 3.5 or newer)");
#endif
    ip::address a;
    if (udp_port && parse_addr(b.host, a) && !a.is_loopback()) {
      warn("udp_port: datagrams are not encrypted, tokens included; use it on trusted networks only, or quic_port");
      // Mutual TLS protects the TCP listener, not this one.
      if (trim(b.allow).empty() && !allow_unauthenticated_exposure)
        for (auto* c : {"producer", "task"})
          if (auto mode = auth_mode(c); mode != "required")
            err(std::format("auth_{}={} but udp_port listens on {} without an allowlist: set broker_allow or require auth", c, mode, b.host));
    }
  }
  if (!trace_endpoint.empty() && !trace_endpoint.starts_with("http://") && !trace_endpoint.starts_with("https://"))
    err("trace_endpoint must be an http:// or https:// URL");
  if (trace_sample_per_million > 1'000'000) err("trace_sample_per_million must be 0 to 1000000");
  if (auth_scram_iterations && auth_scram_iterations < 4096) err("auth_scram_iterations must be 0 or at least 4096");
  if (!oidc_issuer.empty()) {
    if (oidc_jwks_file.empty() && !oidc_issuer.starts_with("https://") && !auth::loopback_url(oidc_issuer))
      err("oidc_issuer must be an https:// URL (http:// only on this machine), or set oidc_jwks_file");
    if (trim(oidc_audience).find_first_not_of(", ") == std::string::npos) err("oidc_issuer needs oidc_audience: without it tokens for other services would be accepted");
    // The provider of an open node accepts any credentials, a token that OIDC refuses included.
    if (!auth_default_required()) err("oidc_issuer needs auth_required = true or an auth_file");
    if (auth_provider == "none") err("oidc_issuer cannot be used with auth_provider = none, which accepts everybody");
    bool any = false;
    for (auto& a : split(oidc_algorithms, ','))
      if (auto t = trim(a); t == "RS256" || t == "ES256") any = true;
      else if (!t.empty()) err("oidc_algorithms: " + t + " is not supported (RS256, ES256)");
    if (!any) err("oidc_algorithms must name RS256, ES256 or both");
    if (trim(oidc_name_claim).empty() || trim(oidc_roles_claim).empty()) err("oidc_name_claim and oidc_roles_claim must not be empty");
    if (!auth::parse_role_map(oidc_role_map)) err("oidc_role_map must be a list of claim value=role, separated by commas");
    if (oidc_clock_skew_ms < 0 || oidc_clock_skew_ms > 300'000) err("oidc_clock_skew_ms must be 0 to 300000");
    if (oidc_refresh_ms < 1000 || oidc_refresh_ms > 86'400'000) err("oidc_refresh_ms must be 1000 to 86400000");
    if (oidc_kid_refresh_ms < 1000 || oidc_kid_refresh_ms > 3'600'000) err("oidc_kid_refresh_ms must be 1000 to 3600000");
    if (oidc_cache_ms < oidc_refresh_ms || oidc_cache_ms > 30ll * 86'400'000) err("oidc_cache_ms must be at least oidc_refresh_ms and at most 30 days");
    if (oidc_tenant_optional && oidc_tenant_claim.empty()) warn("oidc_tenant_optional has no effect without oidc_tenant_claim");
    if (oidc_default_role == "super_admin" || oidc_default_role == "cluster_admin") warn("oidc_default_role = " + oidc_default_role + ": every user of the issuer administers this node");
  } else if (!oidc_audience.empty() || !oidc_jwks_file.empty()) {
    warn("oidc_audience and oidc_jwks_file have no effect without oidc_issuer");
  }
  if (kafka_port) {
    if (!listener("broker").enabled) err("kafka_port belongs to the broker listener: it needs tcp_enabled=true");
    if (kafka_port == tcp_port || kafka_port == http_port) err("kafka_port must differ from tcp_port and http_port");
    if (kafka_topic_replicas == 1 || kafka_topic_replicas > 9) err("kafka_topic_replicas must be 0 or 2 to 9");
    if (kafka_topic_leaders < 1 || kafka_topic_leaders > 64) err("kafka_topic_leaders must be 1 to 64");
    if (kafka_max_txn_bytes < 1024) err("kafka_max_txn_bytes must be at least 1024");
  }
  if (!tls_cert.empty() && tls_key.empty()) err("tls_cert is set but tls_key is missing");
  if (tls_verify_client && tls_ca.empty()) err("tls_verify_client=true requires tls_ca");
  if (!cluster_secret.empty()) {
    if (cluster_secret.size() < 16) err("cluster_secret must be at least 16 characters");
    if (!listener("internal").enabled) warn("cluster_secret is set but the internal surface is disabled: this node cannot receive heartbeats");
    if (dead_after_ms <= suspect_after_ms) err("dead_after_ms must be greater than suspect_after_ms");
    if (suspect_after_ms < 2 * heartbeat_interval_ms) warn("suspect_after_ms is less than two heartbeat intervals: expect false suspicions");
    // Peers on other machines reach this node's internal surface (cluster HTTP). The
    // packaged configuration binds HTTP to 127.0.0.1, so a cluster across hosts needs
    // http_host (or the internal listener) set to an address the peers can reach.
    ip::address in_addr;
    if (auto in = listener("internal"); in.enabled && parse_addr(in.host, in_addr) && in_addr.is_loopback()) {
      auto local = [](std::string_view s) {
        return s.find("127.") != std::string_view::npos || s.find("localhost") != std::string_view::npos || s.find("[::1]") != std::string_view::npos;
      };
      bool remote_peer = !trim(advertise_url).empty() && !local(advertise_url);
      for (auto& s : split(cluster_seeds, ','))
        if (!trim(s).empty() && !local(s)) remote_peer = true;
      if (remote_peer)
        warn(std::format("cluster_seeds / advertise_url name other hosts but the internal surface listens on {}:{}: peers cannot reach "
                         "this node. Set http_host = 0.0.0.0 (or this node's private address) and limit access with http_allow or a firewall",
                         in.host, in.port));
    }
  } else if (!trim(cluster_seeds).empty()) {
    err("cluster_seeds requires cluster_secret (node-to-node calls are always authenticated)");
  }
  if (!encryption_key_file.empty()) {
    try {
      storage::Keyring::names_in(encryption_key_file);
      auto in = std::filesystem::weakly_canonical(encryption_key_file), of = std::filesystem::weakly_canonical(data_dir);
      if (std::mismatch(of.begin(), of.end(), in.begin(), in.end()).first == of.end()) warn("encryption_key_file is inside data_dir: whoever takes the disk has the key too");
    } catch (const std::exception& e) {
      err(e.what());
    }
  } else if (encryption_rewrite) {
    warn("encryption_rewrite has no effect without encryption_key_file");
  }
  if (!storage::codec_of(storage_compression)) err("storage_compression must be off|lz4");
  if (!backup_dir.empty()) {
    auto in = std::filesystem::weakly_canonical(backup_dir), of = std::filesystem::weakly_canonical(data_dir);
    if (std::mismatch(of.begin(), of.end(), in.begin(), in.end()).first == of.end()) err("backup_dir must not be inside data_dir");
  }
  if (replication_spare && !replication_id) err("replication_spare needs replication_id, replication_peers and replication_clients, as a replica does");
  if (replication_replace_after_ms && replication_replace_after_ms < 60'000)
    warn("replication_replace_after_ms below one minute: a restart of a node would already start copying everything to a spare");
  for (auto& [k, v] : auth_modes)
    if (std::find(auth_surfaces().begin(), auth_surfaces().end(), k) == auth_surfaces().end()) err("unknown auth surface " + k);
  if (password_memory_kib < 8192) warn("password_memory_kib below 8 MiB weakens Argon2id");
  if (!enabled_services.empty() && trim(enabled_services).empty()) err("enabled_services is blank");
  return r;
}

const std::vector<std::string>& Config::profiles() {
  static const std::vector<std::string> p = {"minimal", "standard", "full", "standalone", "cluster", "production", "management", "custom"};
  return p;
}

bool Config::apply_profile(Config& c, const std::string& name) {
  c.profile = name;
  auto off = [&](std::initializer_list<const char*> surfaces) {
    for (auto* s : surfaces) c.listeners[s].enabled = false;
  };
  if (name == "minimal") {
    // Low-resource servers: broker + task queues + storage + CLI management on loopback.
    // No dashboard, monitoring endpoint, log store, WebSocket, alerting or pipelines.
    c.io_threads = 2;
    c.exec_blocking_threads = 1;  // pools start only when used
    c.exec_compute_threads = 1;
    c.sync_threads = 1;
    c.read_buffer_bytes = 4096;
    c.log_files = false;  // stderr -> journald
    c.log_ring_capacity = 2000;
    c.metrics_history = 60;
    c.metrics_interval_ms = 10'000;
    c.dashboard_enabled = false;
    off({"dashboard", "monitoring", "logging", "websocket"});
    c.alerts_enabled = false;
    c.pipelines_enabled = false;
    c.segment_bytes = 64 * 1024 * 1024;
    return true;
  }
  if (name == "standard") {
    // Broker, tasks, storage, cluster communication, management API, metrics endpoint;
    // logs to journald; no dashboard or WebSocket gateway.
    c.log_files = false;
    c.dashboard_enabled = false;
    off({"dashboard", "logging", "websocket"});
    return true;
  }
  if (name == "full" || name == "standalone" || name == "custom") return true;  // every surface available
  if (name == "cluster") {
    c.tcp_host = c.http_host = "0.0.0.0";
    c.auth_required = true;
    c.heartbeat_interval_ms = 1000;
    return true;
  }
  if (name == "production") {
    c.tcp_host = c.http_host = "0.0.0.0";
    c.auth_required = true;
    c.fsync = FsyncPolicy::interval;
    c.log_json = true;
    c.crash_dumps = true;
    c.listeners["management"].host = "0.0.0.0";
    c.listeners["dashboard"].host = "0.0.0.0";
    c.listeners["monitoring"].host = "0.0.0.0";
    return true;
  }
  if (name == "management") {  // dedicated management server: no client data plane
    c.tcp_enabled = false;
    c.http_host = "0.0.0.0";
    c.auth_required = true;
    c.disabled_services = "scheduler,housekeeping";
    c.pipelines_enabled = false;
    return true;
  }
  return false;
}

std::string Config::to_file() const {
  std::string out = "# RStratix configuration (key = value). Generated by rstratix config.\n";
  for (auto& k : keys()) {
    auto v = get(k.name);
    if (!v) continue;
    Config defaults;
    if (defaults.get(k.name) == v && k.name != "profile") continue;  // only non-default values
    out += std::format("{} = {}\n", k.name, *v);
  }
  return out;
}

}  // namespace rstratix
