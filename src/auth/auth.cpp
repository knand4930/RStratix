#include "rstratix/auth/auth.hpp"

#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/core_names.h>
#include <openssl/kdf.h>
#include <openssl/params.h>
#include <openssl/rand.h>

// Argon2 parameter names arrived in OpenSSL 3.2's headers; Ubuntu 24.04 ships 3.0. They
// are fixed strings, so define them there: argon2id() then finds no ARGON2ID KDF at run
// time on OpenSSL < 3.2 and hash_password() falls back to PBKDF2, as before.
#ifndef OSSL_KDF_PARAM_THREADS
#define OSSL_KDF_PARAM_THREADS "threads"
#endif
#ifndef OSSL_KDF_PARAM_ARGON2_LANES
#define OSSL_KDF_PARAM_ARGON2_LANES "lanes"
#endif
#ifndef OSSL_KDF_PARAM_ARGON2_MEMCOST
#define OSSL_KDF_PARAM_ARGON2_MEMCOST "memcost"
#endif

#include <boost/asio/ip/address.hpp>
#include <boost/asio/ip/network_v4.hpp>
#include <boost/asio/ip/network_v6.hpp>
#include <charconv>
#include <format>
#include <map>
#include <optional>
#include <fstream>
#include <mutex>
#include <sstream>

#include "rstratix/broker/subject.hpp"
#include "rstratix/common/config.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/common/log.hpp"

namespace rstratix::auth {

namespace json = boost::json;

bool glob_match(std::string_view p, std::string_view s) {
  std::size_t pi = 0, si = 0, star = std::string_view::npos, mark = 0;
  while (si < s.size()) {
    if (pi < p.size() && (p[pi] == '?' || p[pi] == s[si])) ++pi, ++si;
    else if (pi < p.size() && p[pi] == '*') star = pi++, mark = si;
    else if (star != std::string_view::npos) pi = star + 1, si = ++mark;
    else return false;
  }
  while (pi < p.size() && p[pi] == '*') ++pi;
  return pi == p.size();
}

const std::vector<std::string>& cap::all() {
  static const std::vector<std::string> v = {
      cluster_read, cluster_write, node_read, node_write, service_read, service_control, logs_read,
      metrics_read, config_read, config_write, token_read, token_manage, role_manage, alerts_read,
      alerts_manage, diagnostics_run, audit_read, messaging_read, messaging_manage, cache_read, cache_write, cache_admin};
  return v;
}

void Permissions::merge(const Permissions& o) {
  admin = admin || o.admin;
  auto cat = [](auto& a, auto& b) { a.insert(a.end(), b.begin(), b.end()); };
  cat(capabilities, o.capabilities);
  cat(publish, o.publish);
  cat(subscribe, o.subscribe);
  cat(consume, o.consume);
  cat(manage, o.manage);
  cat(deny_publish, o.deny_publish);
  cat(deny_subscribe, o.deny_subscribe);
  cat(deny_consume, o.deny_consume);
  cat(deny_manage, o.deny_manage);
}

Permissions Permissions::from_json(const json::object& o) {
  Permissions p;
  p.admin = jsonu::boolean(o, "admin", false);
  p.capabilities = jsonu::strs(o, "capabilities");
  p.publish = jsonu::strs(o, "publish");
  p.subscribe = jsonu::strs(o, "subscribe");
  p.consume = jsonu::strs(o, "consume");
  p.manage = jsonu::strs(o, "manage");
  p.deny_publish = jsonu::strs(o, "deny_publish");
  p.deny_subscribe = jsonu::strs(o, "deny_subscribe");
  p.deny_consume = jsonu::strs(o, "deny_consume");
  p.deny_manage = jsonu::strs(o, "deny_manage");
  return p;
}

json::object Permissions::to_json() const {
  return json::object{{"admin", admin},
                      {"capabilities", jsonu::to_array(capabilities)},
                      {"publish", jsonu::to_array(publish)},
                      {"subscribe", jsonu::to_array(subscribe)},
                      {"consume", jsonu::to_array(consume)},
                      {"manage", jsonu::to_array(manage)},
                      {"deny_publish", jsonu::to_array(deny_publish)},
                      {"deny_subscribe", jsonu::to_array(deny_subscribe)},
                      {"deny_consume", jsonu::to_array(deny_consume)},
                      {"deny_manage", jsonu::to_array(deny_manage)}};
}

namespace {
bool any_subject(const std::vector<std::string>& filters, std::string_view s) {
  for (auto& f : filters)
    if (subject_matches(f, s)) return true;
  return false;
}
bool any_glob(const std::vector<std::string>& globs, std::string_view s) {
  for (auto& g : globs)
    if (glob_match(g, s)) return true;
  return false;
}
}  // namespace

namespace {
// Tenant namespace: "<tenant>." prefix.
bool in_namespace(const std::string& tenant, std::string_view name) {
  return name.size() > tenant.size() + 1 && name.starts_with(tenant) && name[tenant.size()] == '.';
}
// A specific reply inbox ("_INBOX.<id>...", second token literal): never "_INBOX.>" or
// "_INBOX.*", which would expose other tenants' replies.
bool own_inbox(std::string_view s) {
  if (!s.starts_with("_INBOX.") || s.size() < 8) return false;
  auto rest = s.substr(7);
  auto tok = rest.substr(0, rest.find('.'));
  return !tok.empty() && tok != "*" && tok != ">" && tok != "#";
}
}  // namespace

bool Principal::has(std::string_view c) const {
  if (confined) return false;  // tenant principals hold no control-plane capability
  if (perms.admin) return true;
  auto dot = c.find('.');
  for (auto& x : perms.capabilities) {
    if (x == "*" || x == c) return true;
    if (dot != std::string_view::npos && x.size() == dot + 2 && x.ends_with(".*") && c.substr(0, dot) == std::string_view(x).substr(0, dot))
      return true;
  }
  return false;
}
bool Principal::can_access_node(std::string_view node) const {
  return nodes.empty() || std::find(nodes.begin(), nodes.end(), node) != nodes.end();
}
bool Principal::can_access_cluster(std::string_view cluster) const {
  return clusters.empty() || std::find(clusters.begin(), clusters.end(), cluster) != clusters.end();
}

bool Principal::can_publish(std::string_view s) const {
  if (confined && !in_namespace(tenant, s) && !own_inbox(s)) return false;
  if (any_subject(perms.deny_publish, s)) return false;
  return perms.admin || any_subject(perms.publish, s);
}
bool Principal::can_subscribe(std::string_view s) const {
  if (confined && !in_namespace(tenant, s) && !own_inbox(s)) return false;
  if (any_subject(perms.deny_subscribe, s)) return false;
  return perms.admin || any_subject(perms.subscribe, s);
}
bool Principal::can_consume(std::string_view r) const {
  if (confined && !in_namespace(tenant, r)) return false;
  if (any_glob(perms.deny_consume, r)) return false;
  return perms.admin || any_glob(perms.consume, r);  // reading message data; inspection uses messaging.read
}
bool Principal::can_manage(std::string_view r) const {
  if (confined && !in_namespace(tenant, r)) return false;
  if (any_glob(perms.deny_manage, r)) return false;
  return perms.admin || any_glob(perms.manage, r) || has(cap::messaging_manage);
}

bool AuthPolicy::allows(const std::string& m) const { return std::find(methods.begin(), methods.end(), m) != methods.end(); }

Principal surface_principal(const std::string& s) {
  Principal p;
  p.name = "anonymous@" + s;
  p.method = "anonymous";
  auto& perms = p.perms;
  if (s == "management") perms.admin = true;  // explicitly unauthenticated management: full access (validated exposure)
  else if (s == "monitoring") perms.capabilities = {cap::metrics_read, cap::cluster_read, cap::node_read, cap::service_read};
  else if (s == "logging") perms.capabilities = {cap::logs_read};
  else if (s == "producer") perms.publish = {">", "#"};
  else if (s == "consumer") perms.subscribe = {">", "#"}, perms.consume = {"*"};
  else if (s == "task") perms.publish = {">", "#"}, perms.consume = {"*"};
  else if (s == "broker" || s == "websocket") perms.publish = {">", "#"}, perms.subscribe = {">", "#"}, perms.consume = {"*"};
  return p;
}

const std::map<std::string, Permissions>& builtin_roles() {
  static const std::map<std::string, Permissions> roles = [] {
    std::map<std::string, Permissions> m;
    auto caps = [](std::initializer_list<const char*> l) { return std::vector<std::string>(l.begin(), l.end()); };
    Permissions super;
    super.admin = true;
    m["super_admin"] = super;
    Permissions cluster;
    for (auto& c : cap::all())
      if (c != cap::role_manage) cluster.capabilities.push_back(c);
    cluster.publish = {">"};
    cluster.subscribe = {">"};
    cluster.consume = {"*"};
    cluster.manage = {"*"};
    m["cluster_admin"] = cluster;
    Permissions node;
    node.capabilities = caps({cap::cluster_read, cap::node_read, cap::node_write, cap::service_read, cap::service_control,
                              cap::logs_read, cap::metrics_read, cap::config_read, cap::alerts_read, cap::diagnostics_run});
    m["node_admin"] = node;
    Permissions ops;
    ops.capabilities = caps({cap::cluster_read, cap::node_read, cap::service_read, cap::service_control, cap::logs_read,
                             cap::metrics_read, cap::config_read, cap::alerts_read, cap::alerts_manage,
                             cap::diagnostics_run, cap::audit_read, cap::messaging_read, cap::messaging_manage,
                             cap::cache_read, cap::cache_write, cap::cache_admin});
    m["operations"] = ops;
    Permissions cache_client;  // applications that only use the cache
    cache_client.capabilities = caps({cap::cache_read, cap::cache_write});
    m["cache_client"] = cache_client;
    Permissions mon;
    mon.capabilities = caps({cap::cluster_read, cap::node_read, cap::service_read, cap::logs_read, cap::metrics_read,
                             cap::config_read, cap::alerts_read, cap::alerts_manage, cap::diagnostics_run,
                             cap::audit_read, cap::messaging_read});
    m["monitoring_admin"] = mon;
    Permissions ro;
    ro.capabilities = caps({cap::cluster_read, cap::node_read, cap::service_read, cap::logs_read, cap::metrics_read,
                            cap::config_read, cap::alerts_read, cap::messaging_read});
    m["read_only"] = ro;
    return m;
  }();
  return roles;
}

std::string role_description(const std::string& r) {
  if (r == "super_admin") return "Everything, including token and role management";
  if (r == "cluster_admin") return "All cluster, node, service, messaging and token operations; cannot edit roles";
  if (r == "node_admin") return "Manage nodes and services (limit with token node scope)";
  if (r == "operations") return "Operate services, alerts, diagnostics and messaging resources";
  if (r == "monitoring_admin") return "Read everything and manage alerts";
  if (r == "read_only") return "Read-only access to cluster, metrics, logs and messaging state";
  if (r == "cache_client") return "Read and write cache keys (Redis protocol and /api/v1/cache); nothing else";
  return "custom role";
}

bool valid_cidr(std::string_view cidr) {
  boost::system::error_code ec;
  if (cidr.find('/') == std::string_view::npos) {
    boost::asio::ip::make_address(cidr, ec);
    return !ec;
  }
  if (cidr.find(':') != std::string_view::npos) boost::asio::ip::make_network_v6(cidr, ec);
  else boost::asio::ip::make_network_v4(cidr, ec);
  return !ec;
}

bool ip_allowed(const std::vector<std::string>& allow, std::string_view ip_str) {
  if (allow.empty()) return true;
  boost::system::error_code ec;
  auto ip = boost::asio::ip::make_address(ip_str, ec);
  if (ec) return false;
  if (ip.is_v6() && ip.to_v6().is_v4_mapped()) ip = boost::asio::ip::make_address_v4(boost::asio::ip::v4_mapped, ip.to_v6());
  for (auto& c : allow) {
    if (c.find('/') == std::string::npos) {
      auto a = boost::asio::ip::make_address(c, ec);
      if (!ec && a == ip) return true;
      continue;
    }
    if (ip.is_v4() && c.find(':') == std::string::npos) {
      auto net = boost::asio::ip::make_network_v4(c, ec);
      if (!ec && boost::asio::ip::make_network_v4(ip.to_v4(), net.prefix_length()).network() == net.network()) return true;
    } else if (ip.is_v6() && c.find(':') != std::string::npos) {
      auto net = boost::asio::ip::make_network_v6(c, ec);
      if (!ec && boost::asio::ip::make_network_v6(ip.to_v6(), net.prefix_length()).network() == net.network()) return true;
    }
  }
  return false;
}

Principal Principal::allow_all(std::string name) {
  Principal p;
  p.name = std::move(name);
  p.perms.admin = true;
  return p;
}

bool constant_time_equal(std::string_view a, std::string_view b) {
  if (a.size() != b.size()) return false;
  return CRYPTO_memcmp(a.data(), b.data(), a.size()) == 0;
}

namespace {
std::string to_hex(const unsigned char* d, std::size_t n) {
  static const char* k = "0123456789abcdef";
  std::string s(n * 2, '0');
  for (std::size_t i = 0; i < n; ++i) s[2 * i] = k[d[i] >> 4], s[2 * i + 1] = k[d[i] & 15];
  return s;
}
std::string from_hex(std::string_view h) {
  std::string out;
  for (std::size_t i = 0; i + 1 < h.size(); i += 2) {
    unsigned v = 0;
    std::from_chars(h.data() + i, h.data() + i + 2, v, 16);
    out.push_back(static_cast<char>(v));
  }
  return out;
}
std::string pbkdf2(std::string_view secret, std::string_view salt, unsigned iters) {
  unsigned char out[32];
  PKCS5_PBKDF2_HMAC(secret.data(), static_cast<int>(secret.size()), reinterpret_cast<const unsigned char*>(salt.data()),
                    static_cast<int>(salt.size()), static_cast<int>(iters), EVP_sha256(), sizeof out, out);
  return to_hex(out, sizeof out);
}
}  // namespace

std::string hash_secret(std::string_view secret, unsigned iterations) {
  unsigned char salt[16];
  RAND_bytes(salt, sizeof salt);
  std::string s(reinterpret_cast<char*>(salt), sizeof salt);
  return std::format("pbkdf2-sha256${}${}${}", iterations, to_hex(salt, sizeof salt), pbkdf2(secret, s, iterations));
}

namespace {
std::string b64_nopad(const unsigned char* d, std::size_t n) {
  static const char* k = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  std::string out;
  std::uint32_t buf = 0;
  int bits = 0;
  for (std::size_t i = 0; i < n; ++i) {
    buf = (buf << 8) | d[i];
    bits += 8;
    while (bits >= 6) out.push_back(k[(buf >> (bits -= 6)) & 63]);
  }
  if (bits) out.push_back(k[(buf << (6 - bits)) & 63]);
  return out;
}
std::string b64_decode_nopad(std::string_view s) {
  std::string out;
  std::uint32_t buf = 0;
  int bits = 0;
  for (char c : s) {
    int v = c >= 'A' && c <= 'Z' ? c - 'A' : c >= 'a' && c <= 'z' ? c - 'a' + 26 : c >= '0' && c <= '9' ? c - '0' + 52 : c == '+' ? 62 : c == '/' ? 63 : -1;
    if (v < 0) continue;
    buf = (buf << 6) | static_cast<std::uint32_t>(v);
    bits += 6;
    if (bits >= 8) out.push_back(static_cast<char>((buf >> (bits -= 8)) & 0xff));
  }
  return out;
}
bool argon2id(std::string_view secret, std::string_view salt, const Argon2Params& p, unsigned char* out, std::size_t out_len) {
  EVP_KDF* kdf = EVP_KDF_fetch(nullptr, "ARGON2ID", nullptr);
  if (!kdf) return false;
  EVP_KDF_CTX* ctx = EVP_KDF_CTX_new(kdf);
  EVP_KDF_free(kdf);
  if (!ctx) return false;
  std::uint32_t threads = 1, lanes = p.lanes, mem = p.memory_kib, iter = p.iterations;
  OSSL_PARAM params[] = {
      OSSL_PARAM_construct_octet_string(OSSL_KDF_PARAM_PASSWORD, const_cast<char*>(secret.data()), secret.size()),
      OSSL_PARAM_construct_octet_string(OSSL_KDF_PARAM_SALT, const_cast<char*>(salt.data()), salt.size()),
      OSSL_PARAM_construct_uint32(OSSL_KDF_PARAM_ITER, &iter),
      OSSL_PARAM_construct_uint32(OSSL_KDF_PARAM_THREADS, &threads),
      OSSL_PARAM_construct_uint32(OSSL_KDF_PARAM_ARGON2_LANES, &lanes),
      OSSL_PARAM_construct_uint32(OSSL_KDF_PARAM_ARGON2_MEMCOST, &mem),
      OSSL_PARAM_construct_end()};
  bool ok = EVP_KDF_derive(ctx, out, out_len, params) == 1;
  EVP_KDF_CTX_free(ctx);
  return ok;
}
}  // namespace

std::string hash_password(std::string_view secret, const Argon2Params& p) {
  unsigned char salt[16], out[32];
  RAND_bytes(salt, sizeof salt);
  std::string s(reinterpret_cast<char*>(salt), sizeof salt);
  if (!argon2id(secret, s, p, out, sizeof out)) return hash_secret(secret);  // OpenSSL without Argon2: PBKDF2 fallback
  return std::format("$argon2id$v=19$m={},t={},p={}${}${}", p.memory_kib, p.iterations, p.lanes, b64_nopad(salt, sizeof salt),
                     b64_nopad(out, sizeof out));
}

bool is_password_hash(std::string_view e) { return e.starts_with("$argon2id$") || e.starts_with("pbkdf2-sha256$"); }

bool verify_secret(std::string_view secret, std::string_view encoded) {
  if (encoded.starts_with("$argon2id$")) {
    auto parts = split(std::string(encoded), '$');  // "", argon2id, v=19, m=..,t=..,p=.., salt, hash
    if (parts.size() != 6 || parts[2] != "v=19") return false;
    Argon2Params p{};
    for (auto& kv : split(parts[3], ',')) {
      auto eq = kv.find('=');
      if (eq == std::string::npos) return false;
      std::uint32_t v = 0;
      std::from_chars(kv.data() + eq + 1, kv.data() + kv.size(), v);
      if (kv[0] == 'm') p.memory_kib = v;
      else if (kv[0] == 't') p.iterations = v;
      else if (kv[0] == 'p') p.lanes = v;
    }
    auto salt = b64_decode_nopad(parts[4]);
    auto expect = b64_decode_nopad(parts[5]);
    if (expect.empty() || expect.size() > 64 || !p.memory_kib || !p.iterations || !p.lanes) return false;
    std::string got(expect.size(), '\0');
    if (!argon2id(secret, salt, p, reinterpret_cast<unsigned char*>(got.data()), got.size())) return false;
    return constant_time_equal(got, expect);
  }
  auto parts = split(std::string(encoded), '$');
  if (parts.size() != 4 || parts[0] != "pbkdf2-sha256") return false;
  unsigned iters = 0;
  std::from_chars(parts[1].data(), parts[1].data() + parts[1].size(), iters);
  if (!iters) return false;
  return constant_time_equal(pbkdf2(secret, from_hex(parts[2]), iters), parts[3]);
}

namespace {

class NoAuth final : public AuthProvider {
 public:
  Result<Principal> authenticate(const Credentials& c) override {
    return Principal::allow_all(c.user.empty() ? "anonymous" : c.user);
  }
  bool required() const override { return false; }
};

// JSON file:
// { "roles": { "<role>": { permissions... } },
//   "users": [ { "name": "...", "password": "<pbkdf2 hash>", "token": "<pbkdf2 hash>",
//                "tls_subject": "CN=...", "roles": ["..."], "tenant": "...", "permissions": {...} } ],
//   "anonymous": { "roles": [...] }          // optional; absent = anonymous rejected }
class FileAuth final : public AuthProvider {
 public:
  explicit FileAuth(std::string path) : path_(std::move(path)) {
    if (auto r = reload(); !r) throw std::runtime_error(r.error().message);
  }

  Result<void> reload() override {
    std::ifstream in(path_);
    if (!in) return err(Errc::not_found, "cannot open auth file " + path_);
    std::stringstream ss;
    ss << in.rdbuf();
    boost::system::error_code ec;
    auto v = json::parse(ss.str(), ec);
    if (ec || !v.is_object()) return err(Errc::invalid_argument, "auth file is not a JSON object: " + path_);
    auto& root = v.as_object();
    std::map<std::string, Permissions> roles;
    for (auto& [name, r] : jsonu::obj(root, "roles"))
      if (r.is_object()) roles[std::string(name)] = Permissions::from_json(r.as_object());
    std::vector<User> users;
    if (auto* arr = root.if_contains("users"); arr && arr->is_array()) {
      for (auto& u : arr->as_array()) {
        if (!u.is_object()) continue;
        auto& uo = u.as_object();
        User usr;
        usr.p.name = jsonu::str(uo, "name");
        usr.password = jsonu::str(uo, "password");
        usr.token = jsonu::str(uo, "token");
        usr.tls_subject = jsonu::str(uo, "tls_subject");
        usr.p.tenant = jsonu::str(uo, "tenant");
        usr.p.roles = jsonu::strs(uo, "roles");
        for (auto& r : usr.p.roles) {
          auto it = roles.find(r);
          if (it != roles.end()) usr.p.perms.merge(it->second);
          else if (auto b = builtin_roles().find(r); b != builtin_roles().end()) usr.p.perms.merge(b->second);
          else return err(Errc::invalid_argument, "user " + usr.p.name + " references unknown role " + r);
        }
        usr.p.perms.merge(Permissions::from_json(jsonu::obj(uo, "permissions")));
        if (usr.p.name.empty()) return err(Errc::invalid_argument, "user without name in auth file");
        users.push_back(std::move(usr));
      }
    }
    std::optional<Principal> anon;
    if (auto* a = root.if_contains("anonymous"); a && a->is_object()) {
      Principal p;
      for (auto& r : jsonu::strs(a->as_object(), "roles"))
        if (auto it = roles.find(r); it != roles.end()) p.perms.merge(it->second);
      anon = p;
    }
    std::unique_lock lk(mu_);
    users_ = std::move(users);
    anonymous_ = std::move(anon);
    log::info("auth: loaded {} users from {}", users_.size(), path_);
    return {};
  }

  Result<Principal> authenticate(const Credentials& c) override {
    std::shared_lock lk(mu_);
    auto with = [](Principal p, const char* m) {
      p.method = m;
      return p;
    };
    if (!c.tls_subject.empty())
      for (auto& u : users_)
        if (!u.tls_subject.empty() && u.tls_subject == c.tls_subject) return with(u.p, "mtls");
    if (!c.token.empty())
      for (auto& u : users_)
        if (!u.token.empty() && (c.user.empty() || c.user == u.p.name) && verify_secret(c.token, u.token)) return with(u.p, "token");
    if (!c.user.empty())
      for (auto& u : users_)
        if (u.p.name == c.user && !u.password.empty() && verify_secret(c.password, u.password)) return with(u.p, "password");
    if (c.user.empty() && c.token.empty() && anonymous_) return *anonymous_;
    return err(Errc::unauthenticated, "invalid credentials");
  }

 private:
  struct User {
    Principal p;
    std::string password, token, tls_subject;
  };
  std::string path_;
  std::shared_mutex mu_;
  std::vector<User> users_;
  std::optional<Principal> anonymous_;
};

}  // namespace

void register_builtin_auth_providers() {
  static std::once_flag once;
  std::call_once(once, [] {
    AuthProviders::instance().add("none", [](const json::object&) { return std::make_unique<NoAuth>(); });
    AuthProviders::instance().add("file", [](const json::object& p) -> std::unique_ptr<AuthProvider> {
      auto path = jsonu::str(p, "file");
      if (path.empty()) return std::make_unique<NoAuth>();
      return std::make_unique<FileAuth>(path);
    });
  });
}

}  // namespace rstratix::auth
