#pragma once
// Login with JWT access tokens of an OpenID Connect / OAuth 2 issuer. The signature is
// checked here with the issuer's public keys; the issuer is asked for keys only, by a
// thread of its own, never by a login.
#include <atomic>
#include <condition_variable>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "rstratix/auth/auth.hpp"

namespace rstratix {
struct Config;
}

namespace rstratix::auth {

struct OidcOptions {
  std::string issuer;                  // exactly the token's "iss"
  std::vector<std::string> audiences;  // one of them must be in "aud"
  std::vector<std::string> algorithms{"RS256", "ES256"};
  std::string jwks_file;               // keys from this file instead of the issuer
  std::string ca_file;                 // CA bundle for the issuer (empty = system)
  std::string name_claim = "sub", roles_claim = "roles", tenant_claim;
  bool tenant_optional = false;        // accept tokens without tenant_claim: their users belong to no tenant
  std::multimap<std::string, std::string> role_map;  // claim value -> role; empty = the values are role names
  std::string default_role;            // for tokens that give no role (empty = refused)
  std::int64_t clock_skew_ms = 30'000;
  std::int64_t refresh_ms = 300'000;       // how often the keys are read again
  std::int64_t cache_ms = 86'400'000;      // keys stay in use this long without a successful read
  std::int64_t kid_refresh_ms = 10'000;    // at most one early read per this time for unknown key ids
  static OidcOptions from(const Config& c);
};

// "claim value=role,..." of oidc_role_map; nullopt = malformed.
std::optional<std::multimap<std::string, std::string>> parse_role_map(const std::string& csv);
// http:// is accepted for these hosts only.
bool loopback_url(const std::string& url);

class OidcAuth final : public AuthProvider {
 public:
  static constexpr std::size_t kMaxToken = 12 * 1024;
  static constexpr std::size_t kMaxKeySet = 1 << 20;
  using Roles = std::function<std::optional<Permissions>(const std::string&)>;

  OidcAuth(OidcOptions o, Roles roles);
  ~OidcAuth() override;
  OidcAuth(const OidcAuth&) = delete;
  OidcAuth& operator=(const OidcAuth&) = delete;

  // Whether a credential is a JWT that names our issuer. Says nothing about its validity.
  bool mine(std::string_view token) const;
  // The error says what is wrong: for the log and the history, not for the caller.
  Result<Principal> check(const Credentials& c);
  // The same with one text for every refusal.
  Result<Principal> authenticate(const Credentials& c) override;
  // Reads the keys again now, in the background.
  Result<void> reload() override;
  // Waits until the keys were read once, successfully or not.
  bool wait_first(std::chrono::milliseconds t);
  std::size_t keys() const;

 private:
  struct Key;
  using KeySet = std::vector<Key>;
  Result<std::shared_ptr<const KeySet>> load() const;
  Result<std::string> fetch(const std::string& url) const;
  static Result<std::shared_ptr<const KeySet>> parse_keys(const std::string& text);
  void run();
  void ask();  // an early read, for an unknown key id

  const OidcOptions o_;
  const Roles roles_;
  mutable std::mutex mu_;
  std::condition_variable cv_;
  std::shared_ptr<const KeySet> keys_;
  std::int64_t fetched_ = 0;  // mono_us of the last successful read
  std::uint64_t reads_ = 0;
  bool asked_ = false, now_ = true;
  std::atomic<bool> stop_{false};
  std::thread thread_;
};

}  // namespace rstratix::auth
