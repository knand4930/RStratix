#pragma once
#include <atomic>
#include <boost/json.hpp>
#include <deque>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "rstratix/auth/auth.hpp"
#include "rstratix/auth/oidc.hpp"
#include "rstratix/storage/meta_store.hpp"

namespace rstratix::auth {

// An administrative access token. The secret is never stored: only SHA-256(secret).
// Token string format: "rsx_<16 hex id>_<43 char base64url secret>".
struct TokenRecord {
  std::string id, name, description;
  std::string hash;                         // hex sha256 of the secret part
  std::vector<std::string> roles;
  std::vector<std::string> clusters, nodes; // scope restrictions (empty = any)
  std::vector<std::string> ip_allow;        // CIDRs / IPs (empty = any)
  std::string tenant;
  std::string created_by, rotated_from;
  std::int64_t created_at = 0, expires_at = 0, revoked_at = 0;  // ms; 0 = never / not revoked
  std::string revoked_by;
  std::int64_t updated_at = 0;              // LWW version (us) for cluster replication
  std::string origin;                       // node that wrote updated_at (tie-break)
  // usage (node-local, not replicated)
  std::int64_t last_used_at = 0;
  std::string last_ip;
  std::uint64_t use_count = 0;

  bool active(std::int64_t now_ms) const { return !revoked_at && (!expires_at || now_ms < expires_at); }
  std::string status(std::int64_t now_ms) const;
  boost::json::object to_json(bool with_hash = false) const;  // never contains the secret
  static TokenRecord from_json(const boost::json::object& o);
};

struct RoleRecord {
  std::string name, description;
  Permissions perms;
  std::int64_t updated_at = 0;
  std::string origin;
  bool deleted = false;
  boost::json::object to_json() const;
  static RoleRecord from_json(const boost::json::object& o);
};

// A username/password account (Argon2id hash only; replicated like tokens).
struct UserRecord {
  std::string username, description, password_hash, tenant, created_by;
  std::vector<std::string> roles;
  std::vector<std::string> scram;          // SCRAM verifiers, when auth_scram_iterations is set
  Permissions permissions;                 // direct grants in addition to roles
  std::vector<std::string> services;       // surfaces this user may authenticate to (empty = any)
  bool disabled = false, deleted = false;
  std::int64_t created_at = 0, password_changed_at = 0, updated_at = 0;
  std::string origin;
  // node-local activity (not replicated)
  std::uint32_t failed_attempts = 0;
  std::int64_t locked_until = 0, last_login_at = 0;
  std::string last_ip;
  std::uint64_t logins = 0;
  boost::json::object to_json(bool with_hash = false) const;
  static UserRecord from_json(const boost::json::object& o);
};

struct UserSpec {
  std::string username, description, tenant;
  std::vector<std::string> roles, services;
  Permissions permissions;
};

struct LockoutPolicy {
  std::uint32_t max_failures = 5;    // 0 = never lock
  std::int64_t lockout_ms = 300'000;
};

struct AuthEvent {
  std::int64_t ts_ms = 0;
  std::string principal, method, token_id, ip, channel, reason;
  bool success = false;
  boost::json::object to_json() const;
};

struct TokenSpec {
  std::string name, description, tenant;
  std::vector<std::string> roles, clusters, nodes, ip_allow;
  std::int64_t ttl_ms = 0;  // 0 = no expiry
};

struct IssuedToken {
  TokenRecord record;
  std::string token;  // full secret token: returned exactly once
};

// Durable token / role store with authentication history. Thread-safe.
class TokenStore {
 public:
  // Advances on every token, role or user change (local or replicated). Listeners
  // re-validate open sessions only when it moves (or a session's token expires).
  std::int64_t revision() const { return revision_.load(std::memory_order_acquire); }
  TokenStore(std::filesystem::path file, std::string node_id, std::string cluster_name);

  Result<IssuedToken> create(const TokenSpec& spec, const std::string& created_by);
  Result<void> revoke(const std::string& id, const std::string& by);
  // Issues a new token with the same roles/scopes; the old one is revoked after
  // `grace_ms` (0 = immediately).
  Result<IssuedToken> rotate(const std::string& id, const std::string& by, std::int64_t grace_ms = 0);
  Result<void> remove(const std::string& id, const std::string& by);  // purge record of revoked/expired token
  std::optional<TokenRecord> get(const std::string& id) const;
  std::vector<TokenRecord> list() const;
  bool empty() const;
  bool is_active(const std::string& id) const;

  // Verifies a presented token. On success returns the resolved principal.
  Result<Principal> authenticate(std::string_view token, const std::string& ip, const std::string& channel);

  // Users (username/password, Argon2id). Passwords are hashed here; never stored plain.
  Result<UserRecord> add_user(const UserSpec& spec, const std::string& password, const std::string& by);
  Result<UserRecord> update_user(const std::string& username, const boost::json::object& changes, const std::string& by);
  Result<void> set_password(const std::string& username, const std::string& password, const std::string& by);
  Result<void> set_user_disabled(const std::string& username, bool disabled, const std::string& by);
  Result<void> delete_user(const std::string& username, const std::string& by);
  std::optional<UserRecord> get_user(const std::string& username) const;
  std::vector<UserRecord> users() const;
  bool has_user(const std::string& username) const;
  Result<Principal> authenticate_password(const std::string& username, const std::string& password, const std::string& ip,
                                          const std::string& channel, const std::string& surface);
  // The proof of a SCRAM exchange was checked by the caller.
  Result<Principal> authenticate_scram(const std::string& username, bool proof_ok, const std::string& ip, const std::string& channel,
                                       const std::string& surface);
  std::string scram_verifier(const std::string& username, bool sha512) const;
  // From now on passwords also leave SCRAM verifiers: when they are set, and at the next
  // password login of existing users. 0 = none are made or used.
  void set_scram(unsigned iterations) { scram_iterations_ = iterations; }
  bool scram_enabled() const { return scram_iterations_ > 0; }
  void set_lockout(LockoutPolicy p);
  void set_password_params(Argon2Params p);
  static Result<void> check_password_strength(const std::string& password);

  // Roles: built-ins are immutable; custom roles may be created/updated/deleted.
  Result<void> put_role(RoleRecord r);
  Result<void> delete_role(const std::string& name);
  std::vector<RoleRecord> roles() const;  // built-in + custom
  std::optional<Permissions> resolve_role(const std::string& name) const;

  // Authentication history (ring buffer, newest last).
  void record(AuthEvent e);
  std::vector<AuthEvent> history(std::size_t limit, bool failures_only = false, const std::string& principal = {}) const;

  // Cluster replication (last-writer-wins on updated_at, origin tie-break).
  std::int64_t version() const;
  boost::json::array export_since(std::int64_t version) const;
  std::size_t merge(const boost::json::array& records);  // returns number applied

  void persist_usage();
  void set_history_capacity(std::size_t n);

  static std::string sha256_hex(std::string_view data);
  static bool parse(std::string_view token, std::string& id, std::string& secret);

 private:
  void persist_token_locked(const TokenRecord& r);
  void persist_role_locked(const RoleRecord& r);
  std::int64_t next_version_locked();
  bool newer(std::int64_t a_ver, const std::string& a_origin, std::int64_t b_ver, const std::string& b_origin) const;

  std::string node_, cluster_;
  std::unique_ptr<storage::MetaStore> meta_;
  mutable std::mutex mu_;
  std::map<std::string, TokenRecord> tokens_;
  std::map<std::string, RoleRecord> roles_;
  std::map<std::string, UserRecord> users_;
  LockoutPolicy lockout_;
  std::atomic<unsigned> scram_iterations_{0};
  std::vector<std::string> make_scram(const std::string& password) const;
  Result<Principal> login(const std::string& username, const std::function<bool(const UserRecord&)>& verify, const std::string& ip,
                          const std::string& channel, const std::string& surface);
  Argon2Params argon_;
  void persist_user_locked(const UserRecord& u);
  std::int64_t clock_ = 0;
  std::atomic<std::int64_t> revision_{0};  // mirrors clock_ for lock-free change detection
  std::deque<AuthEvent> history_;
  std::size_t history_cap_ = 10'000;
};

// Auth provider used by all listeners: rsx_ tokens via the TokenStore, JWTs that name the
// configured issuer via OidcAuth, everything else
// via the configured base provider (file users, mTLS, plugins). Records history.
class CompositeAuth final : public AuthProvider {
 public:
  CompositeAuth(std::unique_ptr<AuthProvider> base, std::shared_ptr<TokenStore> tokens, bool force_required);
  Result<Principal> authenticate(const Credentials& c) override;
  Result<void> reload() override {
    if (oidc_) (void)oidc_->reload();
    return base_->reload();
  }
  void set_oidc(std::unique_ptr<OidcAuth> o) { oidc_ = std::move(o); }  // before the listeners start
  bool bearer_enabled() const override { return oidc_ != nullptr; }
  bool required() const override;
  bool scram_enabled() const override { return tokens_ && tokens_->scram_enabled(); }
  std::string scram_verifier(const std::string& user, bool sha512) override { return tokens_ ? tokens_->scram_verifier(user, sha512) : std::string(); }
  Result<Principal> scram_login(const Credentials& c, bool proof_ok) override {
    if (!tokens_) return err(Errc::unauthenticated, "SCRAM is not available");
    return tokens_->authenticate_scram(c.user, proof_ok, c.peer_ip, c.channel, c.surface);
  }
  void set_required(bool r) { force_required_ = r; }
  // Rechecks a principal obtained earlier (revocation / expiry of its token or JWT).
  bool still_valid(const Principal& p) const;

 private:
  std::unique_ptr<AuthProvider> base_;
  std::shared_ptr<TokenStore> tokens_;
  std::unique_ptr<OidcAuth> oidc_;
  std::atomic<bool> force_required_;
};

}  // namespace rstratix::auth
