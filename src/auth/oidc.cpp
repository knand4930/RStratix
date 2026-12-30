#include "rstratix/auth/oidc.hpp"

#include <openssl/bn.h>
#include <openssl/core_names.h>
#include <openssl/ec.h>
#include <openssl/ecdsa.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/param_build.h>

#include <algorithm>
#include <cmath>
#include <format>
#include <fstream>

#include "rstratix/common/clock.hpp"
#include "rstratix/common/config.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/common/metrics.hpp"
#include "rstratix/net/http_client.hpp"

namespace rstratix::auth {

namespace json = boost::json;

namespace {

template <auto F>
struct Free {
  template <class T>
  void operator()(T* p) const { F(p); }
};
using Bn = std::unique_ptr<BIGNUM, Free<BN_free>>;
using Pkey = std::unique_ptr<EVP_PKEY, Free<EVP_PKEY_free>>;
using PkeyCtx = std::unique_ptr<EVP_PKEY_CTX, Free<EVP_PKEY_CTX_free>>;
using MdCtx = std::unique_ptr<EVP_MD_CTX, Free<EVP_MD_CTX_free>>;
using Sig = std::unique_ptr<ECDSA_SIG, Free<ECDSA_SIG_free>>;
using Bld = std::unique_ptr<OSSL_PARAM_BLD, Free<OSSL_PARAM_BLD_free>>;
using Params = std::unique_ptr<OSSL_PARAM, Free<OSSL_PARAM_free>>;

// OpenSSL leaves its errors on a queue of the thread, where the TLS code of the same event
// loop would find them and close a connection that has nothing to do with the token.
struct ClearErrors {
  ~ClearErrors() { ERR_clear_error(); }
};

// Base64url without padding. Strict: one text for one value.
std::optional<std::string> unb64(std::string_view s) {
  if (s.size() % 4 == 1) return std::nullopt;
  std::string out;
  out.reserve(s.size() * 3 / 4);
  std::uint32_t buf = 0;
  int bits = 0;
  for (char c : s) {
    int v = c >= 'A' && c <= 'Z' ? c - 'A' : c >= 'a' && c <= 'z' ? c - 'a' + 26 : c >= '0' && c <= '9' ? c - '0' + 52 : c == '-' ? 62 : c == '_' ? 63 : -1;
    if (v < 0) return std::nullopt;
    buf = (buf << 6) | static_cast<std::uint32_t>(v);
    if ((bits += 6) >= 8) out.push_back(static_cast<char>((buf >> (bits -= 8)) & 0xff));
  }
  if (buf & ((1u << bits) - 1)) return std::nullopt;
  return out;
}
const unsigned char* bytes(std::string_view s) { return reinterpret_cast<const unsigned char*>(s.data()); }
Bn number(const std::string& s) { return Bn(BN_bin2bn(bytes(s), static_cast<int>(s.size()), nullptr)); }

std::optional<json::object> object(std::string_view text) {
  boost::system::error_code ec;
  auto v = json::parse(text, ec);
  if (ec || !v.is_object()) return std::nullopt;
  return std::move(v.as_object());
}

struct Jwt {
  json::object header, claims;
  std::string_view signed_part;
  std::string signature;
};
std::optional<Jwt> parse_jwt(std::string_view t) {
  if (t.size() > OidcAuth::kMaxToken || !t.starts_with("eyJ")) return std::nullopt;  // {"
  auto a = t.find('.'), b = a == t.npos ? a : t.find('.', a + 1);
  if (b == t.npos || t.find('.', b + 1) != t.npos) return std::nullopt;
  auto h = unb64(t.substr(0, a)), p = unb64(t.substr(a + 1, b - a - 1)), s = unb64(t.substr(b + 1));
  if (!h || !p || !s) return std::nullopt;
  auto ho = object(*h), po = object(*p);
  if (!ho || !po) return std::nullopt;
  return Jwt{std::move(*ho), std::move(*po), t.substr(0, b), std::move(*s)};
}

// Text from a token on its way to the log.
std::string shown(std::string_view s) {
  std::string o = "\"";
  for (char c : s.substr(0, 64)) o += c >= 0x20 && c < 0x7f ? c : '?';
  return o + (s.size() > 64 ? "...\"" : "\"");
}

// A claim by its name, or else by a path: realm_access.roles
const json::value* claim(const json::object& o, std::string_view name) {
  if (auto* v = o.if_contains(name)) return v;
  auto dot = name.find('.');
  if (dot == name.npos) return nullptr;
  auto* v = o.if_contains(name.substr(0, dot));
  return v && v->is_object() ? claim(v->as_object(), name.substr(dot + 1)) : nullptr;
}
// An array of strings, or one string of words as in "scope".
std::vector<std::string> words(const json::value* v) {
  std::vector<std::string> out;
  if (v && v->is_array()) {
    for (auto& e : v->as_array())
      if (e.is_string() && !e.as_string().empty()) out.emplace_back(e.as_string());
  } else if (v && v->is_string()) {
    for (auto& w : split(std::string(v->as_string()), ' '))
      if (!w.empty()) out.push_back(w);
  }
  return out;
}
// Seconds since 1970 as ms.
std::optional<std::int64_t> time_ms(const json::value* v) {
  double d = 0;
  if (v && v->is_int64()) d = static_cast<double>(v->as_int64());
  else if (v && v->is_uint64()) d = static_cast<double>(v->as_uint64());
  else if (v && v->is_double()) d = v->as_double();
  else return std::nullopt;
  if (!(d >= 0 && d < 1e11)) return std::nullopt;  // also NaN
  return static_cast<std::int64_t>(d * 1000);
}

Pkey make_key(const char* type, OSSL_PARAM_BLD* bld) {
  Params params(OSSL_PARAM_BLD_to_param(bld));
  PkeyCtx ctx(EVP_PKEY_CTX_new_from_name(nullptr, type, nullptr));
  EVP_PKEY* k = nullptr;
  if (!params || !ctx || EVP_PKEY_fromdata_init(ctx.get()) != 1 || EVP_PKEY_fromdata(ctx.get(), &k, EVP_PKEY_PUBLIC_KEY, params.get()) != 1) return nullptr;
  return Pkey(k);
}
Pkey rsa_key(const std::string& n, const std::string& e) {
  auto bn = number(n), be = number(e);
  Bld b(OSSL_PARAM_BLD_new());
  if (!bn || !be || !b || BN_num_bits(bn.get()) < 2048 || BN_num_bits(bn.get()) > 8192 || BN_num_bits(be.get()) > 64 || !BN_is_odd(be.get()) || BN_is_one(be.get()))
    return nullptr;
  if (OSSL_PARAM_BLD_push_BN(b.get(), OSSL_PKEY_PARAM_RSA_N, bn.get()) != 1 || OSSL_PARAM_BLD_push_BN(b.get(), OSSL_PKEY_PARAM_RSA_E, be.get()) != 1) return nullptr;
  return make_key("RSA", b.get());
}
Pkey p256_key(const std::string& x, const std::string& y) {
  Bld b(OSSL_PARAM_BLD_new());
  if (x.size() != 32 || y.size() != 32 || !b) return nullptr;
  auto point = "\x04" + x + y;
  if (OSSL_PARAM_BLD_push_utf8_string(b.get(), OSSL_PKEY_PARAM_GROUP_NAME, "prime256v1", 0) != 1 ||
      OSSL_PARAM_BLD_push_octet_string(b.get(), OSSL_PKEY_PARAM_PUB_KEY, point.data(), point.size()) != 1)
    return nullptr;
  auto k = make_key("EC", b.get());
  if (!k) return nullptr;
  PkeyCtx c(EVP_PKEY_CTX_new_from_pkey(nullptr, k.get(), nullptr));
  return c && EVP_PKEY_public_check(c.get()) == 1 ? std::move(k) : nullptr;  // on the curve
}

bool verify(EVP_PKEY* key, bool ec, std::string_view text, const std::string& sig) {
  std::string der;
  if (ec) {  // a JWT carries r and s side by side
    if (sig.size() != 64) return false;
    Sig s(ECDSA_SIG_new());
    auto r = number(sig.substr(0, 32)), v = number(sig.substr(32));
    if (!s || !r || !v || ECDSA_SIG_set0(s.get(), r.get(), v.get()) != 1) return false;
    (void)r.release(), (void)v.release();
    unsigned char* p = nullptr;
    int n = i2d_ECDSA_SIG(s.get(), &p);
    if (n <= 0) return false;
    der.assign(reinterpret_cast<char*>(p), static_cast<std::size_t>(n));
    OPENSSL_free(p);
  }
  auto& raw = ec ? der : sig;
  MdCtx c(EVP_MD_CTX_new());
  return c && EVP_DigestVerifyInit(c.get(), nullptr, EVP_sha256(), nullptr, key) == 1 &&
         EVP_DigestVerify(c.get(), bytes(raw), raw.size(), bytes(text), text.size()) == 1;
}

metrics::Gauge& m_keys = metrics::Registry::global().gauge("rstratix_oidc_keys", "", "Public keys of the OIDC issuer in use");
metrics::Counter& m_reads = metrics::Registry::global().counter("rstratix_oidc_key_reads_total", "", "Reads of the OIDC issuer's keys");
metrics::Counter& m_read_errors = metrics::Registry::global().counter("rstratix_oidc_key_read_errors_total", "", "Reads of the OIDC issuer's keys that failed");

}  // namespace

struct OidcAuth::Key {
  std::string kid, alg;
  Pkey key;
};

OidcOptions OidcOptions::from(const Config& c) {
  auto list = [](const std::string& csv) {
    std::vector<std::string> v;
    for (auto& x : split(csv, ','))
      if (!trim(x).empty()) v.push_back(trim(x));
    return v;
  };
  OidcOptions o;
  o.issuer = c.oidc_issuer;
  o.audiences = list(c.oidc_audience);
  o.algorithms = list(c.oidc_algorithms);
  o.jwks_file = c.oidc_jwks_file;
  o.ca_file = c.oidc_ca;
  o.name_claim = c.oidc_name_claim;
  o.roles_claim = c.oidc_roles_claim;
  o.tenant_claim = c.oidc_tenant_claim;
  o.tenant_optional = c.oidc_tenant_optional;
  o.role_map = parse_role_map(c.oidc_role_map).value_or(std::multimap<std::string, std::string>{});
  o.default_role = c.oidc_default_role;
  o.clock_skew_ms = c.oidc_clock_skew_ms;
  o.refresh_ms = c.oidc_refresh_ms;
  o.cache_ms = c.oidc_cache_ms;
  o.kid_refresh_ms = c.oidc_kid_refresh_ms;
  return o;
}

std::optional<std::multimap<std::string, std::string>> parse_role_map(const std::string& csv) {
  std::multimap<std::string, std::string> m;
  for (auto& e : split(csv, ',')) {
    if (trim(e).empty()) continue;
    auto eq = e.rfind('=');
    if (eq == std::string::npos) return std::nullopt;
    auto from = trim(e.substr(0, eq)), to = trim(e.substr(eq + 1));
    if (from.empty() || to.empty()) return std::nullopt;
    m.emplace(from, to);
  }
  return m;
}

bool loopback_url(const std::string& url) {
  auto u = net::parse_url(url);
  if (!u || u->host.contains('@')) return false;
  if (u->host == "localhost" || u->host == "::1") return true;
  return u->host.starts_with("127.") && u->host.find_first_not_of("0123456789.") == std::string::npos;
}

OidcAuth::OidcAuth(OidcOptions o, Roles roles) : o_(std::move(o)), roles_(std::move(roles)) {
  thread_ = std::thread([this] { run(); });
}

OidcAuth::~OidcAuth() {
  {
    std::lock_guard lk(mu_);
    stop_ = true;
  }
  cv_.notify_all();
  thread_.join();
}

// ------------------------------------------------------------------ keys
Result<std::string> OidcAuth::fetch(const std::string& url) const {
  // A key that anyone on the way could replace protects nothing. An issuer elsewhere does
  // not get to send us to a service of this machine either.
  if (!url.starts_with("https://") && !(loopback_url(url) && loopback_url(o_.issuer))) return err(Errc::invalid_argument, "not an https:// URL: " + url);
  net::HttpClientRequest r;
  r.url = url;
  r.headers = {{"Accept", "application/json"}};
  r.timeout = std::chrono::seconds(10);
  r.ca_file = o_.ca_file;
  r.max_body = kMaxKeySet;
  r.cancel = &stop_;
  auto a = net::http_fetch(r);
  if (!a) return std::unexpected(a.error());
  if (a->status != 200) return err(Errc::unavailable, std::format("GET {}: HTTP {}", url, a->status));
  return std::move(a->body);
}

Result<std::shared_ptr<const OidcAuth::KeySet>> OidcAuth::load() const {
  if (!o_.jwks_file.empty()) {
    std::ifstream in(o_.jwks_file, std::ios::binary);
    if (!in) return err(Errc::not_found, "cannot open " + o_.jwks_file);
    std::string text(kMaxKeySet + 1, '\0');
    in.read(text.data(), static_cast<std::streamsize>(text.size()));
    text.resize(static_cast<std::size_t>(in.gcount()));
    if (text.size() > kMaxKeySet) return err(Errc::invalid_argument, o_.jwks_file + " is larger than 1 MiB");
    return parse_keys(text);
  }
  auto base = o_.issuer;
  while (base.ends_with('/')) base.pop_back();
  auto text = fetch(base + "/.well-known/openid-configuration");
  if (!text) return std::unexpected(text.error());
  auto doc = object(*text);
  if (!doc) return err(Errc::invalid_argument, "the issuer's configuration document is not a JSON object");
  if (auto iss = jsonu::str(*doc, "issuer"); iss != o_.issuer)
    return err(Errc::invalid_argument, std::format("the configuration document is for issuer {}, not {}", shown(iss), o_.issuer));
  auto keys = fetch(jsonu::str(*doc, "jwks_uri"));
  if (!keys) return std::unexpected(keys.error());
  return parse_keys(*keys);
}

Result<std::shared_ptr<const OidcAuth::KeySet>> OidcAuth::parse_keys(const std::string& text) {
  ClearErrors clear;
  auto doc = object(text);
  auto* list = doc ? doc->if_contains("keys") : nullptr;
  if (!list || !list->is_array()) return err(Errc::invalid_argument, "the key set is not a JSON object with \"keys\"");
  auto out = std::make_shared<KeySet>();
  for (auto& v : list->as_array()) {
    if (!v.is_object() || out->size() >= 100) continue;
    auto& k = v.as_object();
    // Keys for encryption and of kinds that we do not use are normal here.
    if (auto use = jsonu::str(k, "use", "sig"); use != "sig") continue;
    if (k.contains("key_ops") && !std::ranges::contains(jsonu::strs(k, "key_ops"), "verify")) continue;
    auto part = [&](const char* n) { return unb64(jsonu::str(k, n)).value_or(""); };
    Key key;
    key.kid = jsonu::str(k, "kid");
    auto kty = jsonu::str(k, "kty");
    if (kty == "RSA") key.alg = "RS256", key.key = rsa_key(part("n"), part("e"));
    else if (kty == "EC" && jsonu::str(k, "crv") == "P-256") key.alg = "ES256", key.key = p256_key(part("x"), part("y"));
    else continue;
    if (auto alg = jsonu::str(k, "alg", key.alg); alg != key.alg) continue;
    if (!key.key) {
      log::emit(log::Level::warn, "auth", "a key of the OIDC issuer is not usable", {{"kid", shown(key.kid)}, {"kty", kty}});
      continue;
    }
    out->push_back(std::move(key));
  }
  if (out->empty()) return err(Errc::invalid_argument, "the key set has no usable RS256 or ES256 key");
  return std::shared_ptr<const KeySet>(std::move(out));
}

void OidcAuth::run() {
  log::set_thread_service("auth");
  std::int64_t last = 0, next = 0;
  int failures = 0;
  std::unique_lock lk(mu_);
  while (!stop_) {
    auto now = mono_us();
    auto due = asked_ ? std::min(next, last + o_.kid_refresh_ms * 1000) : next;
    if (!now_ && now < due) {
      cv_.wait_for(lk, std::chrono::microseconds(due - now));
      continue;
    }
    now_ = asked_ = false;
    last = now;
    lk.unlock();
    Result<std::shared_ptr<const KeySet>> got = err(Errc::internal, "");
    try {
      got = load();
    } catch (const std::exception& e) {  // for example a CA file that is not there
      got = err(Errc::unavailable, e.what());
    }
    m_reads.inc();
    if (stop_) return;
    if (!got) {
      m_read_errors.inc();
      log::emit(log::Level::warn, "auth", "the OIDC issuer's keys were not read; the previous ones stay in use for the cache time",
                {{"issuer", o_.issuer}, {"error", got.error().message}});
    }
    lk.lock();
    ++reads_;
    if (got) {
      if (!keys_ || failures) log::emit(log::Level::info, "auth", "OIDC keys read", {{"issuer", o_.issuer}, {"keys", std::to_string((*got)->size())}});
      failures = 0;
      keys_ = std::move(*got);
      fetched_ = mono_us();
      m_keys.set(static_cast<double>(keys_->size()));
      next = fetched_ + o_.refresh_ms * 1000;
    } else {  // soon again at first: a node often starts before the issuer
      next = mono_us() + std::min<std::int64_t>(o_.refresh_ms, 1000ll << std::min(failures++, 6)) * 1000;
    }
    cv_.notify_all();
  }
}

void OidcAuth::ask() {
  {
    std::lock_guard lk(mu_);
    if (std::exchange(asked_, true)) return;
  }
  cv_.notify_all();
}

Result<void> OidcAuth::reload() {
  {
    std::lock_guard lk(mu_);
    now_ = true;
  }
  cv_.notify_all();
  return {};
}

bool OidcAuth::wait_first(std::chrono::milliseconds t) {
  std::unique_lock lk(mu_);
  return cv_.wait_for(lk, t, [&] { return reads_ > 0; });
}

std::size_t OidcAuth::keys() const {
  std::lock_guard lk(mu_);
  return keys_ ? keys_->size() : 0;
}

// ------------------------------------------------------------------ tokens
bool OidcAuth::mine(std::string_view token) const {
  auto t = parse_jwt(token);
  return t && jsonu::str(t->claims, "iss") == o_.issuer;
}

Result<Principal> OidcAuth::authenticate(const Credentials& c) {
  auto p = check(c);
  if (!p) return err(Errc::unauthenticated, "invalid credentials");
  return p;
}

Result<Principal> OidcAuth::check(const Credentials& c) {
  auto no = [](std::string why) -> Result<Principal> { return err(Errc::unauthenticated, std::move(why)); };
  auto t = parse_jwt(c.token);
  if (!t) return no("not a JWT, or larger than 12 KiB");
  // ---- signature. The key decides the algorithm and the token has to agree: a public key
  // never becomes an HMAC secret.
  auto alg = jsonu::str(t->header, "alg"), typ = jsonu::str(t->header, "typ", "JWT"), kid = jsonu::str(t->header, "kid");
  if ((alg != "RS256" && alg != "ES256") || !std::ranges::contains(o_.algorithms, alg)) return no("algorithm " + shown(alg) + " is not allowed");
  std::ranges::transform(typ, typ.begin(), [](unsigned char x) { return static_cast<char>(std::tolower(x)); });
  if (typ != "jwt" && typ != "at+jwt" && typ != "application/at+jwt") return no("a JWT of type " + shown(typ) + " is not an access token");
  if (t->header.contains("crit")) return no("the token has critical extensions that are not known here");
  std::shared_ptr<const KeySet> keys;
  std::int64_t age = 0;
  {
    std::lock_guard lk(mu_);
    keys = keys_;
    age = mono_us() - fetched_;
  }
  if (!keys) return no("the issuer's keys have not been read yet");
  if (age > o_.cache_ms * 1000) return no("the issuer's keys are older than oidc_cache_ms");
  const Key* key = nullptr;
  bool several = false;
  for (auto& k : *keys)
    if (k.alg == alg && (kid.empty() || k.kid == kid)) several = key != nullptr, key = key ? key : &k;
  if (!key) {
    ask();  // the issuer may have new ones
    return no("unknown key id " + shown(kid));
  }
  if (several) return no(kid.empty() ? "the token names no key and the issuer has several" : "the issuer has several keys with id " + shown(kid));
  ClearErrors clear;
  if (!verify(key->key.get(), alg == "ES256", t->signed_part, t->signature)) return no("the signature is wrong");
  // ---- claims
  if (auto iss = jsonu::str(t->claims, "iss"); iss != o_.issuer) return no("issuer " + shown(iss) + " is not " + o_.issuer);
  auto* aud = t->claims.if_contains("aud");
  auto ours = [&](const json::value& v) { return v.is_string() && std::ranges::contains(o_.audiences, std::string_view(v.as_string())); };
  if (!aud || !(aud->is_array() ? std::ranges::any_of(aud->as_array(), ours) : ours(*aud))) return no("the token is for another audience");
  auto now = now_ms();
  auto exp = time_ms(t->claims.if_contains("exp"));
  if (!exp) return no("the token has no valid expiry time");
  if (now >= *exp + o_.clock_skew_ms) return no(std::format("expired {} s ago", (now - *exp) / 1000));
  if (auto* v = t->claims.if_contains("nbf")) {
    auto nbf = time_ms(v);
    if (!nbf || now < *nbf - o_.clock_skew_ms) return no("not valid yet");
  }
  // ---- who that is
  Principal p;
  auto text = [&](const std::string& name) {
    auto* v = claim(t->claims, name);
    std::string s = v && v->is_string() ? std::string(v->as_string()) : std::string();
    bool plain = s.size() <= 256 && std::ranges::none_of(s, [](unsigned char x) { return x < 0x20 || x == 0x7f; });
    return plain ? s : std::string();
  };
  p.name = text(o_.name_claim);
  if (p.name.empty()) return no("claim " + o_.name_claim + " has no usable name");
  if (!c.user.empty() && c.user != p.name) return no("the token belongs to " + shown(p.name) + ", not to user " + shown(c.user));
  p.method = "oidc";
  p.expires_at_ms = *exp + o_.clock_skew_ms;
  if (!o_.tenant_claim.empty()) {
    p.tenant = text(o_.tenant_claim);
    // Without a tenant nobody is confined: only a token that says nothing at all may do that.
    if (p.tenant.empty() && (!o_.tenant_optional || claim(t->claims, o_.tenant_claim))) return no("claim " + o_.tenant_claim + " names no tenant");
  }
  auto grant = [&](const std::string& role) {
    if (std::ranges::contains(p.roles, role)) return;
    if (auto perms = roles_(role)) p.perms.merge(*perms), p.roles.push_back(role);
  };
  for (auto& v : words(claim(t->claims, o_.roles_claim))) {
    if (o_.role_map.empty()) grant(v);
    else
      for (auto [i, end] = o_.role_map.equal_range(v); i != end; ++i) grant(i->second);
  }
  if (p.roles.empty() && !o_.default_role.empty()) grant(o_.default_role);
  if (p.roles.empty()) return no("claim " + o_.roles_claim + " gives " + shown(p.name) + " no role that exists here");
  return p;
}

}  // namespace rstratix::auth
