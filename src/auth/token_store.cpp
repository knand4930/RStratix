#include "rstratix/auth/token_store.hpp"

#include "rstratix/auth/scram.hpp"

#include <openssl/evp.h>
#include <openssl/rand.h>

#include <algorithm>
#include <format>

#include "rstratix/common/clock.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/common/metrics.hpp"

namespace rstratix::auth {

namespace json = boost::json;

namespace {
std::string hex(const unsigned char* d, std::size_t n) {
  static const char* k = "0123456789abcdef";
  std::string s(n * 2, '0');
  for (std::size_t i = 0; i < n; ++i) s[2 * i] = k[d[i] >> 4], s[2 * i + 1] = k[d[i] & 15];
  return s;
}
std::string b64url(const unsigned char* d, std::size_t n) {
  static const char* k = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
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
std::int64_t now_us_i() {
  return std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
}
}  // namespace

// ------------------------------------------------------------------ records
std::string TokenRecord::status(std::int64_t now) const {
  if (revoked_at) return "revoked";
  if (expires_at && now >= expires_at) return "expired";
  return "active";
}

json::object TokenRecord::to_json(bool with_hash) const {
  json::object o{{"id", id},
                 {"name", name},
                 {"description", description},
                 {"prefix", "rsx_" + id + "_…"},
                 {"roles", jsonu::to_array(roles)},
                 {"clusters", jsonu::to_array(clusters)},
                 {"nodes", jsonu::to_array(nodes)},
                 {"ip_allow", jsonu::to_array(ip_allow)},
                 {"tenant", tenant},
                 {"created_by", created_by},
                 {"rotated_from", rotated_from},
                 {"created_at", created_at},
                 {"expires_at", expires_at},
                 {"revoked_at", revoked_at},
                 {"revoked_by", revoked_by},
                 {"updated_at", updated_at},
                 {"origin", origin},
                 {"last_used_at", last_used_at},
                 {"last_ip", last_ip},
                 {"use_count", use_count},
                 {"status", status(now_ms())}};
  if (with_hash) o["hash"] = hash;
  return o;
}

TokenRecord TokenRecord::from_json(const json::object& o) {
  TokenRecord r;
  r.id = jsonu::str(o, "id");
  r.name = jsonu::str(o, "name");
  r.description = jsonu::str(o, "description");
  r.hash = jsonu::str(o, "hash");
  r.roles = jsonu::strs(o, "roles");
  r.clusters = jsonu::strs(o, "clusters");
  r.nodes = jsonu::strs(o, "nodes");
  r.ip_allow = jsonu::strs(o, "ip_allow");
  r.tenant = jsonu::str(o, "tenant");
  r.created_by = jsonu::str(o, "created_by");
  r.rotated_from = jsonu::str(o, "rotated_from");
  r.created_at = jsonu::num<std::int64_t>(o, "created_at");
  r.expires_at = jsonu::num<std::int64_t>(o, "expires_at");
  r.revoked_at = jsonu::num<std::int64_t>(o, "revoked_at");
  r.revoked_by = jsonu::str(o, "revoked_by");
  r.updated_at = jsonu::num<std::int64_t>(o, "updated_at");
  r.origin = jsonu::str(o, "origin");
  r.last_used_at = jsonu::num<std::int64_t>(o, "last_used_at");
  r.last_ip = jsonu::str(o, "last_ip");
  r.use_count = jsonu::num<std::uint64_t>(o, "use_count");
  return r;
}

json::object RoleRecord::to_json() const {
  return json::object{{"name", name},        {"description", description}, {"permissions", perms.to_json()},
                      {"updated_at", updated_at}, {"origin", origin},       {"deleted", deleted}};
}

RoleRecord RoleRecord::from_json(const json::object& o) {
  RoleRecord r;
  r.name = jsonu::str(o, "name");
  r.description = jsonu::str(o, "description");
  r.perms = Permissions::from_json(jsonu::obj(o, "permissions"));
  r.updated_at = jsonu::num<std::int64_t>(o, "updated_at");
  r.origin = jsonu::str(o, "origin");
  r.deleted = jsonu::boolean(o, "deleted");
  return r;
}

json::object UserRecord::to_json(bool with_hash) const {
  json::object o{{"username", username},  {"description", description}, {"roles", jsonu::to_array(roles)},
                 {"permissions", permissions.to_json()}, {"services", jsonu::to_array(services)}, {"tenant", tenant},
                 {"disabled", disabled},  {"deleted", deleted},         {"created_at", created_at},
                 {"created_by", created_by}, {"password_changed_at", password_changed_at},
                 {"updated_at", updated_at}, {"origin", origin},      {"failed_attempts", failed_attempts},
                 {"locked_until", locked_until}, {"last_login_at", last_login_at}, {"last_ip", last_ip}, {"logins", logins},
                 {"status", deleted ? "deleted" : disabled ? "disabled" : locked_until > now_ms() ? "locked" : "active"},
                 {"hash_algorithm", password_hash.starts_with("$argon2id$") ? "argon2id" : "pbkdf2-sha256"}};
  o["scram"] = !scram.empty();
  if (with_hash) {
    o["password_hash"] = password_hash;
    o["scram"] = jsonu::to_array(scram);
  }
  return o;
}

UserRecord UserRecord::from_json(const json::object& o) {
  UserRecord u;
  u.username = jsonu::str(o, "username");
  u.description = jsonu::str(o, "description");
  u.password_hash = jsonu::str(o, "password_hash");
  if (auto it = o.find("scram"); it != o.end() && it->value().is_array()) u.scram = jsonu::strs(o, "scram");
  u.roles = jsonu::strs(o, "roles");
  u.permissions = Permissions::from_json(jsonu::obj(o, "permissions"));
  u.services = jsonu::strs(o, "services");
  u.tenant = jsonu::str(o, "tenant");
  u.disabled = jsonu::boolean(o, "disabled");
  u.deleted = jsonu::boolean(o, "deleted");
  u.created_at = jsonu::num<std::int64_t>(o, "created_at");
  u.created_by = jsonu::str(o, "created_by");
  u.password_changed_at = jsonu::num<std::int64_t>(o, "password_changed_at");
  u.updated_at = jsonu::num<std::int64_t>(o, "updated_at");
  u.origin = jsonu::str(o, "origin");
  return u;
}

json::object AuthEvent::to_json() const {
  return json::object{{"ts_ms", ts_ms},  {"principal", principal}, {"method", method}, {"token_id", token_id},
                      {"ip", ip},        {"channel", channel},     {"success", success}, {"reason", reason}};
}

// ------------------------------------------------------------------ store
std::string TokenStore::sha256_hex(std::string_view data) {
  unsigned char md[EVP_MAX_MD_SIZE];
  unsigned int n = 0;
  EVP_Digest(data.data(), data.size(), md, &n, EVP_sha256(), nullptr);
  return hex(md, n);
}

bool TokenStore::parse(std::string_view t, std::string& id, std::string& secret) {
  if (!t.starts_with("rsx_")) return false;
  t.remove_prefix(4);
  auto us = t.find('_');
  if (us != 16) return false;
  id = std::string(t.substr(0, 16));
  secret = std::string(t.substr(17));
  for (char c : id)
    if (!std::isxdigit(static_cast<unsigned char>(c))) return false;
  return secret.size() >= 32;
}

TokenStore::TokenStore(std::filesystem::path file, std::string node_id, std::string cluster_name)
    : node_(std::move(node_id)), cluster_(std::move(cluster_name)),
      meta_(std::make_unique<storage::MetaStore>(std::move(file))) {
  std::map<std::string, std::pair<std::int64_t, std::pair<std::string, std::uint64_t>>> usage;
  for (auto& [kind, v] : meta_->load()) {
    if (kind == "token") {
      auto r = TokenRecord::from_json(v);
      auto it = tokens_.find(r.id);
      if (it == tokens_.end() || newer(r.updated_at, r.origin, it->second.updated_at, it->second.origin)) tokens_[r.id] = r;
    } else if (kind == "role") {
      auto r = RoleRecord::from_json(v);
      auto it = roles_.find(r.name);
      if (it == roles_.end() || newer(r.updated_at, r.origin, it->second.updated_at, it->second.origin)) roles_[r.name] = r;
    } else if (kind == "user") {
      auto u = UserRecord::from_json(v);
      auto it = users_.find(u.username);
      if (it == users_.end() || newer(u.updated_at, u.origin, it->second.updated_at, it->second.origin)) users_[u.username] = u;
    } else if (kind == "usage") {
      usage[jsonu::str(v, "id")] = {jsonu::num<std::int64_t>(v, "at"),
                                    {jsonu::str(v, "ip"), jsonu::num<std::uint64_t>(v, "count")}};
    }
  }
  for (auto& [id, u] : usage)
    if (auto it = tokens_.find(id); it != tokens_.end()) {
      it->second.last_used_at = u.first;
      it->second.last_ip = u.second.first;
      it->second.use_count = u.second.second;
    }
  for (auto& [_, t] : tokens_) clock_ = std::max(clock_, t.updated_at);
  for (auto& [_, r] : roles_) clock_ = std::max(clock_, r.updated_at);
  for (auto& [_, u] : users_) clock_ = std::max(clock_, u.updated_at);
  // compact the journal
  std::vector<storage::MetaStore::Entry> snap;
  for (auto& [_, t] : tokens_) {
    snap.emplace_back("token", t.to_json(true));
    if (t.use_count) snap.emplace_back("usage", json::object{{"id", t.id}, {"at", t.last_used_at}, {"ip", t.last_ip}, {"count", t.use_count}});
  }
  for (auto& [_, r] : roles_) snap.emplace_back("role", r.to_json());
  for (auto& [_, u] : users_) snap.emplace_back("user", u.to_json(true));
  meta_->compact(snap);
}

bool TokenStore::newer(std::int64_t av, const std::string& ao, std::int64_t bv, const std::string& bo) const {
  return av > bv || (av == bv && ao > bo);
}

std::int64_t TokenStore::next_version_locked() {
  clock_ = std::max(clock_ + 1, now_us_i());
  revision_.fetch_add(1, std::memory_order_release);
  return clock_;
}

void TokenStore::persist_token_locked(const TokenRecord& r) { meta_->append("token", r.to_json(true)); }
void TokenStore::persist_role_locked(const RoleRecord& r) { meta_->append("role", r.to_json()); }

Result<IssuedToken> TokenStore::create(const TokenSpec& spec, const std::string& created_by) {
  if (spec.roles.empty()) return err(Errc::invalid_argument, "a token needs at least one role");
  for (auto& c : spec.ip_allow)
    if (!valid_cidr(c)) return err(Errc::invalid_argument, "invalid IP/CIDR: " + c);
  if (spec.ttl_ms < 0) return err(Errc::invalid_argument, "ttl must be >= 0");
  std::lock_guard lk(mu_);
  for (auto& r : spec.roles)
    if (!builtin_roles().contains(r) && (!roles_.contains(r) || roles_[r].deleted))
      return err(Errc::invalid_argument, "unknown role: " + r);
  unsigned char idb[8], sec[32];
  RAND_bytes(idb, sizeof idb);
  RAND_bytes(sec, sizeof sec);
  IssuedToken out;
  auto& r = out.record;
  r.id = hex(idb, sizeof idb);
  auto secret = b64url(sec, sizeof sec);
  out.token = "rsx_" + r.id + "_" + secret;
  r.hash = sha256_hex(secret);
  r.name = spec.name.empty() ? "token-" + r.id.substr(0, 6) : spec.name;
  r.description = spec.description;
  r.roles = spec.roles;
  r.clusters = spec.clusters;
  r.nodes = spec.nodes;
  r.ip_allow = spec.ip_allow;
  r.tenant = spec.tenant;
  r.created_by = created_by;
  r.created_at = now_ms();
  r.expires_at = spec.ttl_ms ? r.created_at + spec.ttl_ms : 0;
  r.updated_at = next_version_locked();
  r.origin = node_;
  tokens_[r.id] = r;
  persist_token_locked(r);
  log::emit(log::Level::info, "auth", "access token created",
            {{"token_id", r.id}, {"name", r.name}, {"by", created_by}, {"roles", json::serialize(jsonu::to_array(r.roles))}});
  return out;
}

Result<void> TokenStore::revoke(const std::string& id, const std::string& by) {
  std::lock_guard lk(mu_);
  auto it = tokens_.find(id);
  if (it == tokens_.end()) return err(Errc::not_found, "unknown token " + id);
  if (it->second.revoked_at) return {};
  it->second.revoked_at = now_ms();
  it->second.revoked_by = by;
  it->second.updated_at = next_version_locked();
  it->second.origin = node_;
  persist_token_locked(it->second);
  log::emit(log::Level::info, "auth", "access token revoked", {{"token_id", id}, {"by", by}});
  return {};
}

Result<IssuedToken> TokenStore::rotate(const std::string& id, const std::string& by, std::int64_t grace_ms) {
  TokenSpec spec;
  {
    std::lock_guard lk(mu_);
    auto it = tokens_.find(id);
    if (it == tokens_.end()) return err(Errc::not_found, "unknown token " + id);
    if (!it->second.active(now_ms())) return err(Errc::conflict, "token is not active");
    auto& t = it->second;
    spec = {t.name, t.description, t.tenant, t.roles, t.clusters, t.nodes, t.ip_allow,
            t.expires_at ? std::max<std::int64_t>(1, t.expires_at - t.created_at) : 0};
  }
  auto issued = create(spec, by);
  if (!issued) return issued;
  std::lock_guard lk(mu_);
  auto& nt = tokens_[issued->record.id];
  nt.rotated_from = id;
  nt.updated_at = next_version_locked();
  persist_token_locked(nt);
  issued->record = nt;
  auto& old = tokens_[id];
  if (grace_ms > 0) old.expires_at = now_ms() + grace_ms;
  else {
    old.revoked_at = now_ms();
    old.revoked_by = by + " (rotated)";
  }
  old.updated_at = next_version_locked();
  old.origin = node_;
  persist_token_locked(old);
  log::emit(log::Level::info, "auth", "access token rotated", {{"token_id", id}, {"new_token_id", nt.id}, {"by", by}});
  return issued;
}

Result<void> TokenStore::remove(const std::string& id, const std::string& by) {
  std::lock_guard lk(mu_);
  auto it = tokens_.find(id);
  if (it == tokens_.end()) return err(Errc::not_found, "unknown token " + id);
  if (it->second.active(now_ms())) return err(Errc::conflict, "revoke the token before deleting it");
  // Keep a revoked tombstone so replication cannot resurrect it; just drop usage fields.
  it->second.updated_at = next_version_locked();
  it->second.description = "(deleted by " + by + ")";
  persist_token_locked(it->second);
  return {};
}

std::optional<TokenRecord> TokenStore::get(const std::string& id) const {
  std::lock_guard lk(mu_);
  auto it = tokens_.find(id);
  if (it == tokens_.end()) return std::nullopt;
  return it->second;
}

std::vector<TokenRecord> TokenStore::list() const {
  std::lock_guard lk(mu_);
  std::vector<TokenRecord> v;
  for (auto& [_, t] : tokens_) v.push_back(t);
  std::sort(v.begin(), v.end(), [](auto& a, auto& b) { return a.created_at > b.created_at; });
  return v;
}

bool TokenStore::empty() const {
  std::lock_guard lk(mu_);
  return tokens_.empty();
}

bool TokenStore::is_active(const std::string& id) const {
  std::lock_guard lk(mu_);
  auto it = tokens_.find(id);
  return it != tokens_.end() && it->second.active(now_ms());
}

std::optional<Permissions> TokenStore::resolve_role(const std::string& name) const {
  if (auto b = builtin_roles().find(name); b != builtin_roles().end()) return b->second;
  std::lock_guard lk(mu_);
  auto it = roles_.find(name);
  if (it == roles_.end() || it->second.deleted) return std::nullopt;
  return it->second.perms;
}

Result<Principal> TokenStore::authenticate(std::string_view token, const std::string& ip, const std::string& channel) {
  std::string id, secret;
  auto fail = [&](std::string reason, std::string tid = {}) -> Result<Principal> {
    metrics::Registry::global().counter("rstratix_auth_failures_total").inc();
    record({now_ms(), "token:" + (tid.empty() ? std::string("?") : tid), "token", tid, ip, channel, reason, false});
    return err(Errc::unauthenticated, "invalid or expired access token");
  };
  if (!parse(token, id, secret)) return fail("malformed token");
  TokenRecord rec;
  bool found = false;
  {
    std::lock_guard lk(mu_);  // never call fail()/record() while holding mu_ (record locks it)
    if (auto it = tokens_.find(id); it != tokens_.end()) rec = it->second, found = true;
  }
  if (!found) return fail("unknown token", id);
  if (!constant_time_equal(sha256_hex(secret), rec.hash)) return fail("bad secret", id);
  auto now = now_ms();
  if (rec.revoked_at) return fail("revoked", id);
  if (rec.expires_at && now >= rec.expires_at) return fail("expired", id);
  if (!ip_allowed(rec.ip_allow, ip)) return fail("ip not allowed: " + ip, id);
  if (!rec.clusters.empty() && std::find(rec.clusters.begin(), rec.clusters.end(), cluster_) == rec.clusters.end())
    return fail("cluster not allowed: " + cluster_, id);
  Principal p;
  p.name = rec.name;
  p.roles = rec.roles;
  p.tenant = rec.tenant;
  p.method = "token";
  p.token_id = rec.id;
  p.expires_at_ms = rec.expires_at;
  p.clusters = rec.clusters;
  p.nodes = rec.nodes;
  for (auto& r : rec.roles)
    if (auto perms = resolve_role(r)) p.perms.merge(*perms);
  {
    std::lock_guard lk(mu_);
    auto& t = tokens_[id];
    t.last_used_at = now;
    t.last_ip = ip;
    t.use_count++;
  }
  record({now, p.name, "token", id, ip, channel, "", true});
  return p;
}

// ------------------------------------------------------------------ users
void TokenStore::persist_user_locked(const UserRecord& u) { meta_->append("user", u.to_json(true)); }
void TokenStore::set_lockout(LockoutPolicy p) {
  std::lock_guard lk(mu_);
  lockout_ = p;
}
void TokenStore::set_password_params(Argon2Params p) {
  std::lock_guard lk(mu_);
  argon_ = p;
}

Result<void> TokenStore::check_password_strength(const std::string& pw) {
  if (pw.size() < 12) return err(Errc::invalid_argument, "password must be at least 12 characters");
  int classes = 0;
  bool lower = false, upper = false, digit = false, other = false;
  for (unsigned char c : pw) lower |= std::islower(c) != 0, upper |= std::isupper(c) != 0, digit |= std::isdigit(c) != 0, other |= !std::isalnum(c);
  classes = lower + upper + digit + other;
  if (classes < 2 && pw.size() < 20) return err(Errc::invalid_argument, "password needs at least two of: lower case, upper case, digits, symbols (or 20+ characters)");
  return {};
}

namespace {
bool valid_username(const std::string& u) {
  if (u.empty() || u.size() > 64) return false;
  for (unsigned char c : u)
    if (!std::isalnum(c) && c != '_' && c != '-' && c != '.' && c != '@') return false;
  return true;
}
}  // namespace

Result<UserRecord> TokenStore::add_user(const UserSpec& spec, const std::string& password, const std::string& by) {
  if (!valid_username(spec.username)) return err(Errc::invalid_argument, "username must be 1-64 chars of [A-Za-z0-9_.@-]");
  if (auto r = check_password_strength(password); !r) return std::unexpected(r.error());
  for (auto& r : spec.roles)
    if (!resolve_role(r)) return err(Errc::invalid_argument, "unknown role: " + r);
  Argon2Params ap;
  {
    std::lock_guard lk(mu_);
    if (auto it = users_.find(spec.username); it != users_.end() && !it->second.deleted)
      return err(Errc::already_exists, "user " + spec.username + " already exists");
    ap = argon_;
  }
  auto hash = hash_password(password, ap);  // slow on purpose: outside the lock
  auto scram = make_scram(password);
  std::lock_guard lk(mu_);
  UserRecord u;
  u.username = spec.username;
  u.description = spec.description;
  u.tenant = spec.tenant;
  u.roles = spec.roles;
  u.services = spec.services;
  u.permissions = spec.permissions;
  u.password_hash = hash;
  u.scram = std::move(scram);
  u.created_by = by;
  u.created_at = u.password_changed_at = now_ms();
  u.updated_at = next_version_locked();
  u.origin = node_;
  users_[u.username] = u;
  persist_user_locked(u);
  log::emit(log::Level::info, "auth", "user created", {{"user", u.username}, {"by", by}});
  return u;
}

Result<UserRecord> TokenStore::update_user(const std::string& name, const json::object& ch, const std::string& by) {
  for (auto& r : jsonu::strs(ch, "roles"))
    if (!resolve_role(r)) return err(Errc::invalid_argument, "unknown role: " + r);
  std::lock_guard lk(mu_);
  auto it = users_.find(name);
  if (it == users_.end() || it->second.deleted) return err(Errc::not_found, "unknown user " + name);
  auto& u = it->second;
  if (ch.contains("roles")) u.roles = jsonu::strs(ch, "roles");
  if (ch.contains("permissions")) u.permissions = Permissions::from_json(jsonu::obj(ch, "permissions"));
  if (ch.contains("services")) u.services = jsonu::strs(ch, "services");
  if (ch.contains("description")) u.description = jsonu::str(ch, "description");
  if (ch.contains("tenant")) u.tenant = jsonu::str(ch, "tenant");
  u.updated_at = next_version_locked();
  u.origin = node_;
  persist_user_locked(u);
  log::emit(log::Level::info, "auth", "user updated", {{"user", name}, {"by", by}});
  return u;
}

Result<void> TokenStore::set_password(const std::string& name, const std::string& pw, const std::string& by) {
  if (auto r = check_password_strength(pw); !r) return r;
  Argon2Params ap;
  {
    std::lock_guard lk(mu_);
    auto it = users_.find(name);
    if (it == users_.end() || it->second.deleted) return err(Errc::not_found, "unknown user " + name);
    ap = argon_;
  }
  auto hash = hash_password(pw, ap);
  auto scram = make_scram(pw);
  std::lock_guard lk(mu_);
  auto& u = users_[name];
  u.password_hash = hash;
  u.scram = std::move(scram);
  u.password_changed_at = now_ms();
  u.failed_attempts = 0;
  u.locked_until = 0;
  u.updated_at = next_version_locked();
  u.origin = node_;
  persist_user_locked(u);
  log::emit(log::Level::info, "auth", "user password changed", {{"user", name}, {"by", by}});
  return {};
}

Result<void> TokenStore::set_user_disabled(const std::string& name, bool d, const std::string& by) {
  std::lock_guard lk(mu_);
  auto it = users_.find(name);
  if (it == users_.end() || it->second.deleted) return err(Errc::not_found, "unknown user " + name);
  it->second.disabled = d;
  if (!d) it->second.locked_until = 0, it->second.failed_attempts = 0;
  it->second.updated_at = next_version_locked();
  it->second.origin = node_;
  persist_user_locked(it->second);
  log::emit(log::Level::info, "auth", d ? "user disabled" : "user enabled", {{"user", name}, {"by", by}});
  return {};
}

Result<void> TokenStore::delete_user(const std::string& name, const std::string& by) {
  std::lock_guard lk(mu_);
  auto it = users_.find(name);
  if (it == users_.end() || it->second.deleted) return err(Errc::not_found, "unknown user " + name);
  auto& u = it->second;
  u.deleted = true;
  u.disabled = true;
  u.scram.clear();
  u.password_hash = "";  // tombstone: keeps replication from resurrecting the account
  u.updated_at = next_version_locked();
  u.origin = node_;
  persist_user_locked(u);
  log::emit(log::Level::info, "auth", "user deleted", {{"user", name}, {"by", by}});
  return {};
}

std::optional<UserRecord> TokenStore::get_user(const std::string& name) const {
  std::lock_guard lk(mu_);
  auto it = users_.find(name);
  if (it == users_.end() || it->second.deleted) return std::nullopt;
  return it->second;
}

std::vector<UserRecord> TokenStore::users() const {
  std::lock_guard lk(mu_);
  std::vector<UserRecord> v;
  for (auto& [_, u] : users_)
    if (!u.deleted) v.push_back(u);
  return v;
}

bool TokenStore::has_user(const std::string& name) const {
  std::lock_guard lk(mu_);
  auto it = users_.find(name);
  return it != users_.end() && !it->second.deleted;
}

Result<Principal> TokenStore::authenticate_password(const std::string& name, const std::string& pw, const std::string& ip,
                                                    const std::string& channel, const std::string& surface) {
  auto p = login(name, [&](const UserRecord& u) { return verify_secret(pw, u.password_hash); }, ip, channel, surface);
  if (p && scram_enabled()) {  // an account from before SCRAM was turned on
    auto u = get_user(name);
    if (u && u->scram.empty()) {
      auto s = make_scram(pw);
      std::lock_guard lk(mu_);
      if (auto it = users_.find(name); it != users_.end() && it->second.password_hash == u->password_hash) {
        it->second.scram = std::move(s);
        it->second.updated_at = next_version_locked();
        it->second.origin = node_;
        persist_user_locked(it->second);
      }
    }
  }
  return p;
}

Result<Principal> TokenStore::authenticate_scram(const std::string& name, bool ok, const std::string& ip, const std::string& channel,
                                                 const std::string& surface) {
  return login(name, [ok](const UserRecord&) { return ok; }, ip, channel, surface);
}

std::vector<std::string> TokenStore::make_scram(const std::string& pw) const {
  auto n = scram_iterations_.load();
  if (!n) return {};
  return {make_scram_verifier(pw, false, n), make_scram_verifier(pw, true, n)};
}

std::string TokenStore::scram_verifier(const std::string& name, bool sha512) const {
  if (!scram_enabled()) return {};
  std::lock_guard lk(mu_);
  auto it = users_.find(name);
  if (it == users_.end() || it->second.deleted) return {};
  for (auto& s : it->second.scram)
    if (s.starts_with(sha512 ? "SCRAM-SHA-512$" : "SCRAM-SHA-256$")) return s;
  return {};
}

Result<Principal> TokenStore::login(const std::string& name, const std::function<bool(const UserRecord&)>& verify, const std::string& ip,
                                    const std::string& channel, const std::string& surface) {
  UserRecord u;
  LockoutPolicy lp;
  {
    std::lock_guard lk(mu_);
    auto it = users_.find(name);
    if (it != users_.end() && !it->second.deleted) u = it->second;
    lp = lockout_;
  }
  auto fail = [&](const std::string& reason) -> Result<Principal> {
    metrics::Registry::global().counter("rstratix_auth_failures_total").inc();
    record({now_ms(), name, "password", "", ip, channel, reason, false});
    return err(Errc::unauthenticated, "invalid username or password");
  };
  if (u.username.empty()) return fail("unknown user");
  auto now = now_ms();
  if (u.disabled) return fail("user disabled");
  if (u.locked_until > now) return fail(std::format("locked out for {} more seconds", (u.locked_until - now) / 1000));
  if (!surface.empty() && !u.services.empty() && std::find(u.services.begin(), u.services.end(), surface) == u.services.end())
    return fail("user not allowed on service " + surface);
  if (!verify(u)) {
    std::uint32_t failures = 0;
    bool locked = false;
    {
      std::lock_guard lk(mu_);
      auto& rec = users_[name];
      failures = ++rec.failed_attempts;
      if (lp.max_failures && failures >= lp.max_failures) rec.locked_until = now + lp.lockout_ms, locked = true;
    }
    if (locked)
      log::emit(log::Level::warn, "auth", "user locked out after repeated failures",
                {{"user", name}, {"failures", std::to_string(failures)}, {"ip", ip}});
    return fail("bad password");  // record() takes mu_: must be called unlocked
  }
  Principal p;
  p.name = u.username;
  p.roles = u.roles;
  p.tenant = u.tenant;
  p.method = "password";
  for (auto& r : u.roles)
    if (auto perms = resolve_role(r)) p.perms.merge(*perms);
  p.perms.merge(u.permissions);
  {
    std::lock_guard lk(mu_);
    auto& rec = users_[name];
    rec.failed_attempts = 0;
    rec.last_login_at = now;
    rec.last_ip = ip;
    rec.logins++;
  }
  record({now, p.name, "password", "", ip, channel, surface, true});
  return p;
}

Result<void> TokenStore::put_role(RoleRecord r) {
  if (r.name.empty()) return err(Errc::invalid_argument, "role name required");
  if (builtin_roles().contains(r.name)) return err(Errc::conflict, "built-in roles cannot be modified");
  for (auto& c : r.perms.capabilities) {
    bool ok = c == "*" || std::find(cap::all().begin(), cap::all().end(), c) != cap::all().end();
    if (!ok && c.ends_with(".*"))
      for (auto& k : cap::all()) ok = ok || k.starts_with(c.substr(0, c.size() - 1));
    if (!ok) return err(Errc::invalid_argument, "unknown capability: " + c);
  }
  std::lock_guard lk(mu_);
  r.updated_at = next_version_locked();
  r.origin = node_;
  r.deleted = false;
  roles_[r.name] = r;
  persist_role_locked(r);
  return {};
}

Result<void> TokenStore::delete_role(const std::string& name) {
  if (builtin_roles().contains(name)) return err(Errc::conflict, "built-in roles cannot be deleted");
  std::lock_guard lk(mu_);
  auto it = roles_.find(name);
  if (it == roles_.end() || it->second.deleted) return err(Errc::not_found, "unknown role " + name);
  for (auto& [_, t] : tokens_)
    if (t.active(now_ms()) && std::find(t.roles.begin(), t.roles.end(), name) != t.roles.end())
      return err(Errc::conflict, "role is used by active token " + t.id);
  it->second.deleted = true;
  it->second.updated_at = next_version_locked();
  it->second.origin = node_;
  persist_role_locked(it->second);
  return {};
}

std::vector<RoleRecord> TokenStore::roles() const {
  std::vector<RoleRecord> v;
  for (auto& [n, p] : builtin_roles()) v.push_back({n, role_description(n), p, 0, "builtin", false});
  std::lock_guard lk(mu_);
  for (auto& [_, r] : roles_)
    if (!r.deleted) v.push_back(r);
  return v;
}

void TokenStore::record(AuthEvent e) {
  log::emit(e.success ? log::Level::info : log::Level::warn, "auth",
            e.success ? "authentication succeeded" : "authentication failed",
            {{"principal", e.principal}, {"method", e.method}, {"token_id", e.token_id}, {"ip", e.ip},
             {"channel", e.channel}, {"reason", e.reason}});
  std::lock_guard lk(mu_);
  history_.push_back(std::move(e));
  while (history_.size() > history_cap_) history_.pop_front();
}

std::vector<AuthEvent> TokenStore::history(std::size_t limit, bool failures_only, const std::string& principal) const {
  std::lock_guard lk(mu_);
  std::vector<AuthEvent> out;
  for (auto it = history_.rbegin(); it != history_.rend() && out.size() < limit; ++it) {
    if (failures_only && it->success) continue;
    if (!principal.empty() && it->principal != principal) continue;
    out.push_back(*it);
  }
  std::reverse(out.begin(), out.end());
  return out;
}

void TokenStore::set_history_capacity(std::size_t n) {
  std::lock_guard lk(mu_);
  history_cap_ = std::max<std::size_t>(1, n);
}

std::int64_t TokenStore::version() const {
  std::lock_guard lk(mu_);
  return clock_;
}

json::array TokenStore::export_since(std::int64_t v) const {
  std::lock_guard lk(mu_);
  json::array a;
  for (auto& [_, t] : tokens_)
    if (t.updated_at > v) {
      auto o = t.to_json(true);
      o.erase("last_used_at"), o.erase("last_ip"), o.erase("use_count"), o.erase("status");
      a.push_back(json::object{{"kind", "token"}, {"record", std::move(o)}});
    }
  for (auto& [_, r] : roles_)
    if (r.updated_at > v) a.push_back(json::object{{"kind", "role"}, {"record", r.to_json()}});
  for (auto& [_, u] : users_)
    if (u.updated_at > v) {
      auto o = u.to_json(true);
      for (auto* k : {"failed_attempts", "locked_until", "last_login_at", "last_ip", "logins", "status"}) o.erase(k);
      a.push_back(json::object{{"kind", "user"}, {"record", std::move(o)}});
    }
  return a;
}

std::size_t TokenStore::merge(const json::array& records) {
  std::lock_guard lk(mu_);
  std::size_t applied = 0;
  for (auto& e : records) {
    if (!e.is_object()) continue;
    auto kind = jsonu::str(e.as_object(), "kind");
    auto rec = jsonu::obj(e.as_object(), "record");
    if (kind == "token") {
      auto r = TokenRecord::from_json(rec);
      if (r.id.empty() || r.hash.empty()) continue;
      auto it = tokens_.find(r.id);
      if (it != tokens_.end() && !newer(r.updated_at, r.origin, it->second.updated_at, it->second.origin)) continue;
      if (it != tokens_.end()) {  // keep node-local usage counters
        r.last_used_at = it->second.last_used_at;
        r.last_ip = it->second.last_ip;
        r.use_count = it->second.use_count;
      }
      tokens_[r.id] = r;
      persist_token_locked(r);
      clock_ = std::max(clock_, r.updated_at);
      revision_.fetch_add(1, std::memory_order_release);
      ++applied;
    } else if (kind == "user") {
      auto u = UserRecord::from_json(rec);
      if (u.username.empty()) continue;
      auto it = users_.find(u.username);
      if (it != users_.end() && !newer(u.updated_at, u.origin, it->second.updated_at, it->second.origin)) continue;
      if (it != users_.end()) {
        u.failed_attempts = it->second.failed_attempts;
        u.locked_until = it->second.locked_until;
        u.last_login_at = it->second.last_login_at;
        u.last_ip = it->second.last_ip;
        u.logins = it->second.logins;
      }
      users_[u.username] = u;
      persist_user_locked(u);
      clock_ = std::max(clock_, u.updated_at);
      revision_.fetch_add(1, std::memory_order_release);
      ++applied;
    } else if (kind == "role") {
      auto r = RoleRecord::from_json(rec);
      if (r.name.empty()) continue;
      auto it = roles_.find(r.name);
      if (it != roles_.end() && !newer(r.updated_at, r.origin, it->second.updated_at, it->second.origin)) continue;
      roles_[r.name] = r;
      persist_role_locked(r);
      clock_ = std::max(clock_, r.updated_at);
      revision_.fetch_add(1, std::memory_order_release);
      ++applied;
    }
  }
  return applied;
}

void TokenStore::persist_usage() {
  std::lock_guard lk(mu_);
  for (auto& [_, t] : tokens_)
    if (t.use_count)
      meta_->append("usage", json::object{{"id", t.id}, {"at", t.last_used_at}, {"ip", t.last_ip}, {"count", t.use_count}});
}

// ------------------------------------------------------------------ composite
CompositeAuth::CompositeAuth(std::unique_ptr<AuthProvider> base, std::shared_ptr<TokenStore> tokens, bool force_required)
    : base_(std::move(base)), tokens_(std::move(tokens)), force_required_(force_required) {}

bool CompositeAuth::required() const { return force_required_ || base_->required(); }

Result<Principal> CompositeAuth::authenticate(const Credentials& c) {
  if (tokens_ && c.token.starts_with("rsx_")) return tokens_->authenticate(c.token, c.peer_ip, c.channel);
  if (tokens_ && !c.user.empty() && c.token.empty() && tokens_->has_user(c.user))
    return tokens_->authenticate_password(c.user, c.password, c.peer_ip, c.channel, c.surface);
  if (oidc_ && oidc_->mine(c.token)) {
    auto p = oidc_->check(c);
    if (!p) metrics::Registry::global().counter("rstratix_auth_failures_total").inc();
    if (tokens_) tokens_->record({now_ms(), p ? p->name : "token", "oidc", "", c.peer_ip, c.channel, p ? "" : p.error().message, p.has_value()});
    if (!p) return err(Errc::unauthenticated, "invalid credentials");
    return p;
  }
  auto r = base_->authenticate(c);
  if (!r && oidc_ && c.token.starts_with("eyJ")) r = err(Errc::unauthenticated, "not a token of oidc_issuer");  // one that differs in a "/" is common
  if (tokens_) {
    std::string who = !c.user.empty() ? c.user : !c.tls_subject.empty() ? c.tls_subject : (c.token.empty() ? "anonymous" : "token");
    if (r) tokens_->record({now_ms(), r->name, r->method, "", c.peer_ip, c.channel, "", true});
    else metrics::Registry::global().counter("rstratix_auth_failures_total").inc(), tokens_->record({now_ms(), who, c.token.empty() ? (c.tls_subject.empty() ? "password" : "mtls") : "token", "",
                          c.peer_ip, c.channel, r.error().message, false});
  }
  if (!r && oidc_ && !c.token.empty()) return err(Errc::unauthenticated, "invalid credentials");
  return r;
}

bool CompositeAuth::still_valid(const Principal& p) const {
  if (p.token_id.empty() || !tokens_) return !p.expires_at_ms || now_ms() < p.expires_at_ms;
  return tokens_->is_active(p.token_id);
}

}  // namespace rstratix::auth
