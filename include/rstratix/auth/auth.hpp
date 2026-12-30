#pragma once
#include <boost/json.hpp>
#include <map>
#include <memory>
#include <shared_mutex>
#include <string>
#include <vector>

#include "rstratix/broker/errors.hpp"
#include "rstratix/broker/strategies.hpp"

namespace rstratix::auth {

// Administrative capabilities (control plane). "*" or "<area>.*" grant whole areas.
namespace cap {
inline constexpr const char* cluster_read = "cluster.read";
inline constexpr const char* cluster_write = "cluster.write";
inline constexpr const char* node_read = "node.read";
inline constexpr const char* node_write = "node.write";
inline constexpr const char* service_read = "service.read";
inline constexpr const char* service_control = "service.control";
inline constexpr const char* logs_read = "logs.read";
inline constexpr const char* metrics_read = "metrics.read";
inline constexpr const char* config_read = "config.read";
inline constexpr const char* config_write = "config.write";
inline constexpr const char* token_read = "token.read";
inline constexpr const char* token_manage = "token.manage";
inline constexpr const char* role_manage = "role.manage";
inline constexpr const char* alerts_read = "alerts.read";
inline constexpr const char* alerts_manage = "alerts.manage";
inline constexpr const char* diagnostics_run = "diagnostics.run";
inline constexpr const char* audit_read = "audit.read";
inline constexpr const char* messaging_read = "messaging.read";
inline constexpr const char* messaging_manage = "messaging.manage";
inline constexpr const char* cache_read = "cache.read";    // cache: GET, MGET, TTL, SCAN, ...
inline constexpr const char* cache_write = "cache.write";  // cache: SET, DEL, INCR, EXPIRE, ... (includes reading)
inline constexpr const char* cache_admin = "cache.admin";  // cache: FLUSHALL, SAVE, BGSAVE, CONFIG SET maxmemory*
const std::vector<std::string>& all();
}  // namespace cap

// Role permissions. Subject lists use subject wildcards (*, >, #); resource lists
// (queues, streams, exchanges, groups) use '*' globs. deny_* always wins over allow.
struct Permissions {
  bool admin = false;  // everything, including config and user management
  std::vector<std::string> capabilities;  // control-plane capabilities (see cap::)
  std::vector<std::string> publish, subscribe, consume, manage;
  std::vector<std::string> deny_publish, deny_subscribe, deny_consume, deny_manage;
  void merge(const Permissions& o);
  static Permissions from_json(const boost::json::object& o);
  boost::json::object to_json() const;
};

struct Principal {
  std::string name = "anonymous";
  std::vector<std::string> roles;
  Permissions perms;
  std::string tenant;  // optional tenant label
  // Set at login when `tenant` is a registered tenant (broker/tenants.hpp): every check is
  // then confined to the namespace "<tenant>." and no control-plane capability applies.
  // A tenant label that is not registered keeps its old meaning (a label only).
  bool confined = false;
  std::string method = "none";  // none | password | token | oidc | mtls | cluster
  std::string token_id;         // set when authenticated by an access token
  std::int64_t expires_at_ms = 0;  // token expiry (0 = none); sessions are re-checked when it passes
  std::vector<std::string> clusters, nodes;  // scope restrictions (empty = any)

  bool has(std::string_view capability) const;
  bool can_access_node(std::string_view node) const;
  bool can_access_cluster(std::string_view cluster) const;

  bool can_publish(std::string_view subject) const;
  bool can_subscribe(std::string_view subject) const;
  bool can_consume(std::string_view resource) const;  // queues, streams, groups
  bool can_manage(std::string_view resource) const;   // create/update/delete resources
  bool is_admin() const { return perms.admin && !confined; }  // confined tenants are never administrators
  static Principal allow_all(std::string name = "anonymous");
};

struct Credentials {
  std::string user, password, token;
  std::string tls_subject;  // client certificate subject (mTLS); set by the transport
  std::string peer_ip;      // set by the transport, for IP restrictions and history
  std::string channel;      // tcp | http | ws
  std::string surface;      // management | monitoring | logging | dashboard | websocket | broker | ...
};

// Authentication + authorization source. Built-ins: "none" (allow everything) and
// "file" (JSON users/roles file, hot-reloadable). JWTs of an OIDC issuer: auth/oidc.hpp.
// Plugins may add LDAP etc.
struct AuthProvider {
  virtual ~AuthProvider() = default;
  virtual Result<Principal> authenticate(const Credentials& c) = 0;
  virtual Result<void> reload() { return {}; }
  virtual bool required() const { return true; }
  // Whether tokens of an identity provider are accepted (Kafka offers OAUTHBEARER then).
  virtual bool bearer_enabled() const { return false; }
  // Challenge-response logins (auth/scram.hpp). The caller runs the exchange with the
  // stored verifier ("" = no such user) and reports the outcome, which counts like any
  // other login: account state, lockout, history.
  virtual bool scram_enabled() const { return false; }
  virtual std::string scram_verifier(const std::string& /*user*/, bool /*sha512*/) { return {}; }
  virtual Result<Principal> scram_login(const Credentials& /*c*/, bool /*proof_ok*/) { return err(Errc::unauthenticated, "SCRAM is not available"); }
};
using AuthProviders = StrategyRegistry<AuthProvider>;
void register_builtin_auth_providers();

// Per-surface authentication policy (see Config::auth_mode / auth_method_list).
//   required: valid credentials of an allowed method are mandatory
//   optional: credentials are verified when presented, anonymous callers get the
//             surface's anonymous permissions
//   none:     credentials are ignored; everyone gets the surface's anonymous permissions
struct AuthPolicy {
  std::string mode = "required";
  std::vector<std::string> methods{"token", "password", "mtls"};
  bool allows(const std::string& method) const;
};
// What an anonymous caller may do on a surface whose policy is none/optional.
Principal surface_principal(const std::string& surface);

// Built-in roles: super_admin, cluster_admin, node_admin, operations,
// monitoring_admin, read_only.
const std::map<std::string, Permissions>& builtin_roles();
std::string role_description(const std::string& role);

// True if `ip` lies in any CIDR in `allow` (empty list = allowed). Accepts plain IPs.
bool ip_allowed(const std::vector<std::string>& allow, std::string_view ip);
bool valid_cidr(std::string_view cidr);

bool glob_match(std::string_view pattern, std::string_view s);

// Password hashing. New hashes use Argon2id in PHC format
// "$argon2id$v=19$m=<KiB>,t=<iterations>,p=<lanes>$<salt b64>$<hash b64>" (OpenSSL 3.2+).
// Legacy "pbkdf2-sha256$<iterations>$<salt hex>$<hash hex>" hashes still verify.
struct Argon2Params {
  std::uint32_t memory_kib = 19456;  // OWASP minimum recommendation (19 MiB)
  std::uint32_t iterations = 2;
  std::uint32_t lanes = 1;
};
std::string hash_password(std::string_view secret, const Argon2Params& p = {});
std::string hash_secret(std::string_view secret, unsigned iterations = 210'000);  // legacy PBKDF2
bool verify_secret(std::string_view secret, std::string_view encoded);
bool is_password_hash(std::string_view encoded);
bool constant_time_equal(std::string_view a, std::string_view b);

}  // namespace rstratix::auth
