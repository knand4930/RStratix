#include "rstratix/auth/scram.hpp"

#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>
#include <openssl/rand.h>

#include <charconv>
#include <format>

#include "rstratix/auth/auth.hpp"

namespace rstratix::auth {

namespace {
const EVP_MD* md(bool s512) { return s512 ? EVP_sha512() : EVP_sha256(); }

std::string b64(std::string_view s) {
  std::string o(4 * ((s.size() + 2) / 3) + 1, '\0');
  auto n = EVP_EncodeBlock(reinterpret_cast<unsigned char*>(o.data()), reinterpret_cast<const unsigned char*>(s.data()), static_cast<int>(s.size()));
  o.resize(static_cast<std::size_t>(n));
  return o;
}
std::string unb64(std::string_view s) {
  if (s.empty() || s.size() % 4 || s.size() > 4096) return {};
  std::string o(s.size() / 4 * 3 + 1, '\0');
  auto n = EVP_DecodeBlock(reinterpret_cast<unsigned char*>(o.data()), reinterpret_cast<const unsigned char*>(s.data()), static_cast<int>(s.size()));
  if (n < 0) return {};
  auto pad = s.ends_with("==") ? 2 : s.ends_with('=') ? 1 : 0;
  o.resize(static_cast<std::size_t>(n - pad));
  return b64(o) == s ? o : std::string();  // only the one proper spelling
}
std::string hmac(bool s512, std::string_view key, std::string_view data) {
  unsigned char out[EVP_MAX_MD_SIZE];
  unsigned n = 0;
  HMAC(md(s512), key.data(), static_cast<int>(key.size()), reinterpret_cast<const unsigned char*>(data.data()), data.size(), out, &n);
  return {reinterpret_cast<char*>(out), n};
}
std::string digest(bool s512, std::string_view data) {
  unsigned char out[EVP_MAX_MD_SIZE];
  unsigned n = 0;
  EVP_Digest(data.data(), data.size(), out, &n, md(s512), nullptr);
  return {reinterpret_cast<char*>(out), n};
}
std::string random_bytes(std::size_t n) {
  std::string s(n, '\0');
  if (RAND_bytes(reinterpret_cast<unsigned char*>(s.data()), static_cast<int>(n)) != 1) throw std::runtime_error("no random numbers");
  return s;
}
std::string_view name(bool s512) { return s512 ? "SCRAM-SHA-512" : "SCRAM-SHA-256"; }

struct Parts {
  unsigned iterations = 0;
  std::string salt, stored, server;
};
bool parse(std::string_view v, bool s512, Parts& p) {
  if (!v.starts_with(name(s512))) return false;
  v.remove_prefix(name(s512).size());
  auto a = v.find(':'), b = v.rfind('$'), c = v.rfind(':');
  if (!v.starts_with('$') || a == v.npos || b <= a || c <= b) return false;
  std::from_chars(v.data() + 1, v.data() + a, p.iterations);
  p.salt = unb64(v.substr(a + 1, b - a - 1));
  p.stored = unb64(v.substr(b + 1, c - b - 1));
  p.server = unb64(v.substr(c + 1));
  return p.iterations && !p.salt.empty() && !p.stored.empty() && !p.server.empty();
}
// The value of "k=value" at the front of s (up to a comma), removed from s.
bool take(std::string_view& s, char k, std::string_view& out) {
  if (s.size() < 2 || s[0] != k || s[1] != '=') return false;
  auto e = s.find(',');
  out = s.substr(2, e == s.npos ? e : e - 2);
  s = e == s.npos ? std::string_view{} : s.substr(e + 1);
  return true;
}
}  // namespace

std::string make_scram_verifier(std::string_view password, bool s512, unsigned iterations) {
  auto salt = random_bytes(24);
  std::string salted(static_cast<std::size_t>(EVP_MD_get_size(md(s512))), '\0');
  PKCS5_PBKDF2_HMAC(password.data(), static_cast<int>(password.size()), reinterpret_cast<const unsigned char*>(salt.data()), static_cast<int>(salt.size()),
                    static_cast<int>(iterations), md(s512), static_cast<int>(salted.size()), reinterpret_cast<unsigned char*>(salted.data()));
  auto out = std::format("{}${}:{}${}:{}", name(s512), iterations, b64(salt), b64(digest(s512, hmac(s512, salted, "Client Key"))), b64(hmac(s512, salted, "Server Key")));
  OPENSSL_cleanse(salted.data(), salted.size());
  return out;
}

bool ScramServer::first(std::string_view m) {
  // "n,," or "y,," (a client that could bind channels; we do not offer it), then the bare message
  if (!m.starts_with("n,") && !m.starts_with("y,")) return false;
  auto c = m.find(',', 2);
  if (c == m.npos || (c != 2 && !m.substr(2).starts_with("a="))) return false;
  gs2_ = m.substr(0, c + 1);
  auto rest = m.substr(c + 1);
  first_bare_ = rest;
  std::string_view u, r;
  if (!take(rest, 'n', u) || !take(rest, 'r', r) || r.empty() || r.size() > 512) return false;
  for (std::size_t i = 0; i < u.size(); ++i) {
    if (u[i] != '=') user_ += u[i];
    else if (u.substr(i).starts_with("=2C")) user_ += ',', i += 2;
    else if (u.substr(i).starts_with("=3D")) user_ += '=', i += 2;
    else return false;
  }
  nonce_ = std::string(r) + b64(random_bytes(18));
  return !user_.empty();
}

std::string ScramServer::challenge(std::string_view verifier) {
  Parts p;
  if (!parse(verifier, sha512_, p)) {
    static const std::string secret = random_bytes(32);
    p.salt = hmac(false, secret, user_).substr(0, 24);
    p.iterations = 16'384;
    stored_.clear();
  } else {
    stored_ = p.stored;
    server_key_ = p.server;
  }
  server_first_ = std::format("r={},s={},i={}", nonce_, b64(p.salt), p.iterations);
  return server_first_;
}

bool ScramServer::finish(std::string_view m, std::string& reply) {
  auto at = m.rfind(",p=");
  reply = "e=invalid-proof";
  if (at == m.npos || server_first_.empty()) return false;
  auto bare = m.substr(0, at);
  auto proof = unb64(m.substr(at + 3));
  std::string_view c, r;
  auto rest = bare;
  if (!take(rest, 'c', c) || !take(rest, 'r', r) || unb64(c) != gs2_ || r != nonce_) return false;
  if (stored_.empty() || proof.size() != stored_.size()) return false;
  auto auth = first_bare_ + "," + server_first_ + "," + std::string(bare);
  auto sig = hmac(sha512_, stored_, auth);
  for (std::size_t i = 0; i < proof.size(); ++i) proof[i] = static_cast<char>(proof[i] ^ sig[i]);  // = ClientKey
  if (!constant_time_equal(digest(sha512_, proof), stored_)) return false;
  reply = "v=" + b64(hmac(sha512_, server_key_, auth));
  return true;
}

}  // namespace rstratix::auth
