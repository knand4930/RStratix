// Login with JWT access tokens: tokens made here with fresh keys, an issuer in this process
// that can rotate its keys, stall and go away, and every protocol that takes a token.
#include <openssl/core_names.h>
#include <openssl/ec.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>
#include <openssl/pem.h>
#include <openssl/rsa.h>

#include <boost/asio.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/websocket.hpp>
#include <fstream>
#include <mutex>

#include "node_fixture.hpp"
#include "pki.hpp"
#include "rstratix/auth/oidc.hpp"
#include "rstratix/client/client.hpp"
#include "rstratix/client/udp_publisher.hpp"
#include "rstratix/common/clock.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/kafka/protocol.hpp"
#include "trio_fixture.hpp"

using namespace rstratix;
using namespace std::chrono_literals;
namespace asio = boost::asio;
namespace beast = boost::beast;
namespace bhttp = boost::beast::http;
namespace json = boost::json;

namespace {

std::string b64u(std::string_view s) {
  static const char* k = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
  std::string o;
  std::uint32_t buf = 0;
  int bits = 0;
  for (unsigned char c : s) {
    buf = (buf << 8) | c;
    for (bits += 8; bits >= 6;) o += k[(buf >> (bits -= 6)) & 63];
  }
  if (bits) o += k[(buf << (6 - bits)) & 63];
  return o;
}

struct SigningKey {
  std::string kid;
  bool ec;
  std::shared_ptr<EVP_PKEY> key;
  explicit SigningKey(std::string id, bool es = false, unsigned bits = 2048)
      : kid(std::move(id)), ec(es), key(es ? EVP_EC_gen("P-256") : EVP_RSA_gen(bits), EVP_PKEY_free) {}
  std::string part(const char* name, int size = 0) const {
    BIGNUM* n = nullptr;
    CHECK(EVP_PKEY_get_bn_param(key.get(), name, &n) == 1);
    std::string s(static_cast<std::size_t>(size ? size : BN_num_bytes(n)), '\0');
    BN_bn2binpad(n, reinterpret_cast<unsigned char*>(s.data()), static_cast<int>(s.size()));
    BN_free(n);
    return s;
  }
  json::object jwk() const {
    if (ec) return {{"kty", "EC"}, {"crv", "P-256"}, {"use", "sig"}, {"kid", kid}, {"x", b64u(part(OSSL_PKEY_PARAM_EC_PUB_X, 32))}, {"y", b64u(part(OSSL_PKEY_PARAM_EC_PUB_Y, 32))}};
    return {{"kty", "RSA"}, {"alg", "RS256"}, {"use", "sig"}, {"kid", kid}, {"n", b64u(part(OSSL_PKEY_PARAM_RSA_N))}, {"e", b64u(part(OSSL_PKEY_PARAM_RSA_E))}};
  }
  std::string pem() const {
    BIO* b = BIO_new(BIO_s_mem());
    PEM_write_bio_PUBKEY(b, key.get());
    char* p = nullptr;
    auto n = BIO_get_mem_data(b, &p);
    std::string s(p, static_cast<std::size_t>(n));
    BIO_free(b);
    return s;
  }
  std::string signature(const std::string& text) const {
    std::shared_ptr<EVP_MD_CTX> c(EVP_MD_CTX_new(), EVP_MD_CTX_free);
    std::size_t n = 0;
    auto* d = reinterpret_cast<const unsigned char*>(text.data());
    CHECK(EVP_DigestSignInit(c.get(), nullptr, EVP_sha256(), nullptr, key.get()) == 1);
    CHECK(EVP_DigestSign(c.get(), nullptr, &n, d, text.size()) == 1);
    std::string s(n, '\0');
    CHECK(EVP_DigestSign(c.get(), reinterpret_cast<unsigned char*>(s.data()), &n, d, text.size()) == 1);
    s.resize(n);
    if (!ec) return s;
    auto* p = reinterpret_cast<const unsigned char*>(s.data());
    ECDSA_SIG* sig = d2i_ECDSA_SIG(nullptr, &p, static_cast<long>(s.size()));
    std::string raw(64, '\0');
    BN_bn2binpad(ECDSA_SIG_get0_r(sig), reinterpret_cast<unsigned char*>(raw.data()), 32);
    BN_bn2binpad(ECDSA_SIG_get0_s(sig), reinterpret_cast<unsigned char*>(raw.data()) + 32, 32);
    ECDSA_SIG_free(sig);
    return raw;
  }
  // `head` changes the header: a null value removes a field.
  std::string token(const json::object& claims, json::object head = {}) const {
    json::object h{{"alg", ec ? "ES256" : "RS256"}, {"typ", "at+jwt"}, {"kid", kid}};
    for (auto& [k, v] : head)
      if (v.is_null()) h.erase(k);
      else h[k] = v;
    auto text = b64u(json::serialize(h)) + "." + b64u(json::serialize(claims));
    return text + "." + b64u(signature(text));
  }
};

std::string key_set(std::initializer_list<const SigningKey*> keys) {
  json::array a;
  for (auto* k : keys) a.push_back(k->jwk());
  return json::serialize(json::object{{"keys", a}});
}

const char* kIssuer = "https://id.example/realm";
json::object claims(json::object more = {}, std::string iss = kIssuer) {
  json::object c{{"iss", iss}, {"aud", "rstratix"}, {"sub", "ann"}, {"roles", {"read_only"}}, {"exp", now_ms() / 1000 + 300}};
  for (auto& [k, v] : more)
    if (v.is_null()) c.erase(k);
    else c[k] = v;
  return c;
}
void write(const std::filesystem::path& p, const std::string& text) {  // replaced at once: a reader sees one or the other
  auto tmp = p.string() + ".new";
  std::ofstream(tmp) << text;
  std::filesystem::rename(tmp, p);
}

// The discovery document and the keys of an issuer, over HTTP or HTTPS.
struct Issuer {
  std::mutex mu;
  std::string keys, name, jwks_uri;  // the last two: empty = what is right
  std::atomic<int> reads{0};
  std::atomic<bool> offline{false}, stall{false};
  asio::io_context io;
  std::unique_ptr<asio::ssl::context> tls;
  asio::ip::tcp::acceptor acc{io, {asio::ip::make_address("127.0.0.1"), 0}};
  std::vector<std::thread> threads;

  explicit Issuer(std::string k, const std::filesystem::path& pki = {}) : keys(std::move(k)) {
    if (!pki.empty()) {
      tls = std::make_unique<asio::ssl::context>(asio::ssl::context::tls_server);
      tls->use_certificate_chain_file((pki / "server.pem").string());
      tls->use_private_key_file((pki / "server.key").string(), asio::ssl::context::pem);
    }
    for (int i = 0; i < 2; ++i) accept();
    for (int i = 0; i < 2; ++i) threads.emplace_back([this] { io.run(); });
  }
  ~Issuer() {
    stall = false;
    io.stop();
    for (auto& t : threads) t.join();
  }
  std::string url() const { return std::format("{}:{}", tls ? "https://localhost" : "http://127.0.0.1", acc.local_endpoint().port()); }
  void set_keys(std::string k) {
    std::lock_guard lk(mu);
    keys = std::move(k);
  }
  void accept() {
    auto s = std::make_shared<asio::ip::tcp::socket>(io);
    acc.async_accept(*s, [this, s](boost::system::error_code e) {
      if (e) return;
      boost::system::error_code ec;
      if (offline) s->close(ec);
      else if (tls) {
        asio::ssl::stream<asio::ip::tcp::socket&> t(*s, *tls);
        t.handshake(asio::ssl::stream_base::server, ec);
        if (!ec) serve(t);
      } else serve(*s);
      accept();
    });
  }
  template <class S>
  void serve(S& s) {
    boost::system::error_code ec;
    beast::flat_buffer buf;
    bhttp::request<bhttp::string_body> rq;
    bhttp::read(s, buf, rq, ec);
    if (ec) return;
    while (stall) std::this_thread::sleep_for(10ms);
    bhttp::response<bhttp::string_body> rs{bhttp::status::ok, 11};
    {
      std::lock_guard lk(mu);
      if (rq.target() == "/.well-known/openid-configuration")
        rs.body() = json::serialize(json::object{{"issuer", name.empty() ? url() : name}, {"jwks_uri", jwks_uri.empty() ? url() + "/keys" : jwks_uri}});
      else if (rq.target() == "/keys") rs.body() = keys, ++reads;
      else rs.result(404);
    }
    rs.prepare_payload();
    bhttp::write(s, rs, ec);
  }
};

auth::OidcOptions options(const std::string& file = {}, const std::string& issuer = kIssuer) {
  auth::OidcOptions o;
  o.issuer = issuer;
  o.audiences = {"rstratix", "events"};
  o.jwks_file = file;
  o.clock_skew_ms = 5000;
  return o;
}
std::optional<auth::Permissions> role(const std::string& name) {
  auto i = auth::builtin_roles().find(name);
  return i == auth::builtin_roles().end() ? std::nullopt : std::optional(i->second);
}
auth::Credentials bearer(std::string token) {
  auth::Credentials c;
  c.token = std::move(token);
  return c;
}
// Why a token is refused, "" when it is accepted.
std::string why(auth::OidcAuth& a, const std::string& token) {
  auto r = a.check(bearer(token));
  auto shown = a.authenticate(bearer(token));  // what the caller gets says nothing
  if (shown.has_value() != r.has_value()) r = a.check(bearer(token));  // new keys were read in between
  CHECK_EQ(shown.has_value(), r.has_value());
  if (!shown) CHECK_EQ(shown.error().message, "invalid credentials");
  return r ? "" : r.error().message;
}

// A node that takes its keys from a file.
struct OidcNode {
  rtest::TempDir d;
  SigningKey key{"k1"};
  std::uint16_t kafka = static_cast<std::uint16_t>(trio::free_ports(1)[0]);
  std::unique_ptr<TestNode> n;
  explicit OidcNode(std::function<void(Config&)> tweak = {}) {
    write(d.path / "jwks.json", key_set({&key}));
    n = std::make_unique<TestNode>([&](Config& c) {
      c.auth_required = true;
      c.oidc_issuer = kIssuer;
      c.oidc_audience = "rstratix";
      c.oidc_jwks_file = (d.path / "jwks.json").string();
      c.oidc_clock_skew_ms = 0;
      c.kafka_port = kafka;
      if (tweak) tweak(c);
    });
  }
  std::string token(json::object more = {}) const { return key.token(claims(std::move(more))); }
  std::string short_token(double seconds, json::object more = {}) const {
    more["exp"] = static_cast<double>(now_ms()) / 1000 + seconds;
    return token(std::move(more));
  }
  Result<std::unique_ptr<client::Client>> connect(const std::string& tok) const {
    client::Options o;
    o.port = n->rt->tcp_port();
    o.token = tok;
    return client::Client::connect(o);
  }
};

struct Ws {
  asio::io_context io;
  beast::websocket::stream<asio::ip::tcp::socket> ws{io};
  Ws(std::uint16_t port, const std::string& target) {
    ws.next_layer().connect({asio::ip::make_address("127.0.0.1"), port});
    ws.handshake("localhost", target);
  }
  json::object call(json::object o) {
    ws.write(asio::buffer(json::serialize(o)));
    return read();
  }
  json::object read() {
    beast::flat_buffer b;
    ws.read(b);
    return json::parse(beast::buffers_to_string(b.data())).as_object();
  }
};

struct Kafka {
  asio::io_context io;
  asio::ip::tcp::socket s{io};
  int corr = 0;
  explicit Kafka(std::uint16_t port) { s.connect({asio::ip::make_address("127.0.0.1"), port}); }
  std::string call(kafka::Api api, int v, const kafka::Out& body) {
    kafka::Out o;
    o.i32(0), o.i16(static_cast<int>(api)), o.i16(v), o.i32(++corr), o.str("test");
    o.b += body.b;
    o.patch32(0, static_cast<std::uint32_t>(o.b.size() - 4));
    asio::write(s, asio::buffer(o.b));
    char h[4];
    asio::read(s, asio::buffer(h));
    auto n = kafka::In({h, 4}).i32();
    std::string r(static_cast<std::size_t>(n), 0);
    asio::read(s, asio::buffer(r));
    return r.substr(4);
  }
  std::pair<int, std::vector<std::string>> handshake(const std::string& mech, int v = 1) {
    kafka::Out h;
    h.str(mech);
    auto r = call(kafka::Api::sasl_handshake, v, h);
    kafka::In in(r);
    int code = in.i16();
    std::vector<std::string> have;
    for (auto n = in.count(); n > 0; --n) have.emplace_back(in.str());
    return {code, have};
  }
  struct Answer {
    int code;
    std::string message;
    std::int64_t lifetime;
  };
  Answer authenticate(const std::string& message) {
    kafka::Out a;
    a.bytes(message);
    auto r = call(kafka::Api::sasl_authenticate, 1, a);
    kafka::In in(r);
    Answer x;
    x.code = in.i16();
    x.message = std::string(in.nstr().value_or(""));
    in.bytes();
    x.lifetime = in.i64();
    return x;
  }
  Answer login(const std::string& token, const std::string& head = "n,,") {
    CHECK_EQ(handshake("OAUTHBEARER").first, 0);
    return authenticate(head + "\x01" "auth=Bearer " + token + "\x01\x01");
  }
  int create(const std::string& topic) {
    kafka::Out o;
    o.count(1), o.str(topic), o.i32(1), o.i16(1), o.count(0), o.count(0), o.i32(10'000), o.boolean(false);
    auto r = call(kafka::Api::create_topics, 4, o);
    kafka::In in(r);
    in.i32(), in.count(), in.str();
    return in.i16();
  }
  // Waits for the server to close the connection; how long that took.
  std::int64_t closed_after_ms() {
    auto t0 = mono_us();
    char c;
    boost::system::error_code ec;
    s.read_some(asio::buffer(&c, 1), ec);
    CHECK(ec);
    return (mono_us() - t0) / 1000;
  }
};
}  // namespace

// ===================================================================== tokens
TEST("oidc/tokens: signature, algorithm, issuer, audience and times") {
  rtest::TempDir d;
  SigningKey rsa("r1"), ec("e1", true), other("r1"), other_ec("e1", true);
  write(d.path / "k", key_set({&rsa, &ec}));
  auth::OidcAuth a(options((d.path / "k").string()), role);
  CHECK(a.wait_first(5s));
  CHECK_EQ(a.keys(), 2u);
  auto refused = [&](const std::string& token, std::string_view reason) {
    auto w = why(a, token);
    if (!w.contains(reason)) throw rtest::Failure("expected a refusal with \"" + std::string(reason) + "\", got \"" + w + "\"");
  };

  for (auto* k : {&rsa, &ec}) {
    CHECK_EQ(why(a, k->token(claims())), "");
    CHECK_EQ(why(a, k->token(claims(), {{"kid", nullptr}})), "");  // one key per algorithm: no doubt which
    CHECK_EQ(why(a, k->token(claims(), {{"typ", nullptr}})), "");
    CHECK_EQ(why(a, k->token(claims({{"aud", {"else", "events"}}}))), "");
  }
  auto p = REQUIRE_OK(a.check(bearer(rsa.token(claims({{"exp", 4'000'000'000}})))));
  CHECK_EQ(p.name, "ann");
  CHECK_EQ(p.method, "oidc");
  CHECK_EQ(p.expires_at_ms, 4'000'000'005'000);  // with the tolerated clock difference
  CHECK(p.has("metrics.read") && !p.has("token.manage") && !p.is_admin());

  auto now = now_ms() / 1000;
  refused(rsa.token(claims({{"exp", now - 60}})), "expired 6");
  CHECK_EQ(why(a, rsa.token(claims({{"exp", now - 2}}))), "");  // inside the tolerance
  refused(rsa.token(claims({{"exp", nullptr}})), "no valid expiry");
  refused(rsa.token(claims({{"exp", "4000000000"}})), "no valid expiry");
  refused(rsa.token(claims({{"exp", 1e300}})), "no valid expiry");
  refused(rsa.token(claims({{"exp", -5}})), "no valid expiry");
  refused(rsa.token(claims({{"nbf", now + 60}})), "not valid yet");
  refused(rsa.token(claims({{"nbf", "soon"}})), "not valid yet");
  CHECK_EQ(why(a, rsa.token(claims({{"nbf", now + 2}}))), "");
  refused(rsa.token(claims({{"aud", "billing"}})), "another audience");
  refused(rsa.token(claims({{"aud", {"billing", 7}}})), "another audience");
  refused(rsa.token(claims({{"aud", nullptr}})), "another audience");
  refused(rsa.token(claims({}, "https://evil.example")), "issuer \"https://evil.example\"");
  refused(rsa.token(claims({}, std::string(kIssuer) + "/")), "issuer");
  CHECK(!a.mine(rsa.token(claims({}, "https://evil.example"))));
  CHECK(a.mine(rsa.token(claims())));
  CHECK(!a.mine("rsx_0000000000000000_x") && !a.mine("") && !a.mine("a.b.c"));

  // ---- algorithms
  auto unsigned_part = [&](json::object head) { return b64u(json::serialize(head)) + "." + b64u(json::serialize(claims())); };
  for (auto* none : {"none", "None", "NONE", ""}) {
    refused(unsigned_part({{"alg", none}, {"kid", "r1"}}) + ".", "is not allowed");
    refused(rsa.token(claims(), {{"alg", none}}), "is not allowed");
  }
  refused(rsa.token(claims(), {{"alg", nullptr}}), "is not allowed");
  // The public key as an HMAC secret, in each form an attacker can guess
  for (auto& secret : {rsa.pem(), rsa.part(OSSL_PKEY_PARAM_RSA_N), json::serialize(rsa.jwk())}) {
    auto text = unsigned_part({{"alg", "HS256"}, {"kid", "r1"}});
    unsigned char md[32];
    unsigned n = 0;
    HMAC(EVP_sha256(), secret.data(), static_cast<int>(secret.size()), reinterpret_cast<const unsigned char*>(text.data()), text.size(), md, &n);
    std::string mac(reinterpret_cast<char*>(md), n);
    refused(text + "." + b64u(mac), "\"HS256\" is not allowed");
    auto as_rsa = unsigned_part({{"alg", "RS256"}, {"kid", "r1"}});
    refused(as_rsa + "." + b64u(mac), "signature is wrong");
  }
  for (auto* alg : {"RS384", "PS256", "ES384", "HS512", "EdDSA"}) refused(rsa.token(claims(), {{"alg", alg}}), "is not allowed");
  refused(rsa.token(claims(), {{"alg", "ES256"}}), "unknown key id");  // the RSA key is no ES256 key
  refused(ec.token(claims(), {{"kid", "r1"}}), "unknown key id");
  refused(rsa.token(claims(), {{"typ", "logout+jwt"}}), "not an access token");
  refused(rsa.token(claims(), {{"crit", {"exp"}}}), "critical");

  // ---- signature
  refused(other.token(claims()), "signature is wrong");  // the right key id, another key
  refused(other_ec.token(claims()), "signature is wrong");
  refused(rsa.token(claims(), {{"kid", "r2"}}), "unknown key id \"r2\"");
  for (auto* k : {&rsa, &ec}) {
    auto good = k->token(claims());
    auto dot = good.find('.'), last = good.rfind('.');
    refused(good.substr(0, dot + 1) + b64u(json::serialize(claims({{"roles", {"super_admin"}}}))) + good.substr(last), "signature is wrong");
    refused(good.substr(0, last + 1), "signature is wrong");
    refused(good.substr(0, last + 1) + b64u(std::string(64, '\0')), "signature is wrong");
    for (auto at : {last + 1, last + 20, good.size() - 10}) {
      auto bad = good;
      bad[at] = bad[at] == 'A' ? 'B' : 'A';
      refused(bad, "signature is wrong");
    }
    refused(good + "A", "");
    CHECK(!why(a, good + "=").empty());
    CHECK(!why(a, good + ".x").empty());
    CHECK(!why(a, " " + good).empty());
  }
  refused(rsa.token(claims({{"pad", std::string(12'000, 'x')}})), "not a JWT, or larger");
  CHECK_EQ(why(a, rsa.token(claims({{"pad", std::string(6'000, 'x')}}))), "");
  for (auto* junk : {"", "eyJ", "eyJ.eyJ.eyJ", "..", "eyJhbGciOiJSUzI1NiJ9..", "eyJhbGciOiJSUzI1NiJ9.W10.AAAA"}) refused(junk, "not a JWT");
  // The user that comes along has to be the token's
  auto c = bearer(rsa.token(claims()));
  c.user = "bob";
  CHECK(!a.check(c));
  c.user = "ann";
  CHECK(a.check(c).has_value());

  auto o = options((d.path / "k").string());
  o.algorithms = {"ES256"};
  auth::OidcAuth only_ec(o, role);
  CHECK(only_ec.wait_first(5s));
  CHECK_EQ(why(only_ec, ec.token(claims())), "");
  CHECK(why(only_ec, rsa.token(claims())).contains("is not allowed"));
}

TEST("oidc/key sets: unusable keys are left out, a bad file keeps the old keys, rotation in the file") {
  rtest::TempDir d;
  auto file = d.path / "k";
  SigningKey k1("k1"), k2("k2"), ec("e", true), weak("weak", false, 1024);
  auto off_curve = ec.jwk();
  off_curve["kid"] = "off";
  off_curve["y"] = off_curve["x"];
  auto enc = k2.jwk();
  enc["use"] = "enc";
  auto wrong_alg = k2.jwk();
  wrong_alg["alg"] = "RS512";
  json::array keys{k1.jwk(), weak.jwk(), off_curve, enc, wrong_alg, json::object{{"kty", "oct"}, {"k", "c2VjcmV0"}, {"kid", "h"}}, json::object{{"kty", "RSA"}, {"kid", "empty"}}, 7};
  write(file, json::serialize(json::object{{"keys", keys}}));
  auto o = options(file.string());
  o.refresh_ms = 200;
  o.kid_refresh_ms = 50;
  auth::OidcAuth a(o, role);
  CHECK(a.wait_first(5s));
  CHECK_EQ(a.keys(), 1u);
  CHECK_EQ(why(a, k1.token(claims())), "");
  CHECK(why(a, weak.token(claims())).contains("unknown key id"));
  CHECK(why(a, k2.token(claims())).contains("unknown key id"));

  for (auto* bad : {"", "{", "[]", R"({"keys":[]})", R"({"keys":7})"}) {
    write(file, bad);
    REQUIRE_OK(a.reload());
    std::this_thread::sleep_for(60ms);
    CHECK_EQ(why(a, k1.token(claims())), "");
  }
  write(file, key_set({&k1, &k2}));
  CHECK(rtest::eventually([&] { return why(a, k2.token(claims())).empty(); }));
  CHECK_EQ(why(a, k1.token(claims())), "");
  CHECK(why(a, k1.token(claims(), {{"kid", nullptr}})).contains("has several"));
  write(file, key_set({&k2}));  // the old key is withdrawn
  CHECK(rtest::eventually([&] { return !why(a, k1.token(claims())).empty(); }));
  CHECK_EQ(why(a, k2.token(claims())), "");
}

TEST("oidc/claims: roles, mapping, default role, tenant, name") {
  rtest::TempDir d;
  SigningKey k("k");
  write(d.path / "k", key_set({&k}));
  auto with = [&](std::function<void(auth::OidcOptions&)> f, json::object more) {
    auto o = options((d.path / "k").string());
    f(o);
    auth::OidcAuth a(o, role);
    CHECK(a.wait_first(5s));
    return a.check(bearer(k.token(claims(std::move(more)))));
  };
  auto plain = [](auth::OidcOptions&) {};
  using V = std::vector<std::string>;
  CHECK_EQ(REQUIRE_OK(with(plain, {{"roles", {"read_only", "nonsense", 3, "cache_client", "read_only"}}})).roles, (V{"read_only", "cache_client"}));
  CHECK_EQ(REQUIRE_OK(with(plain, {{"roles", "openid  cache_client"}})).roles, V{"cache_client"});
  CHECK(!with(plain, {{"roles", nullptr}}));
  CHECK(!with(plain, {{"roles", json::array{}}}));
  CHECK(!with(plain, {{"roles", {"nonsense"}}}));
  CHECK(!with(plain, {{"roles", json::object{{"super_admin", true}}}}));

  auto mapped = [](auth::OidcOptions& o) {
    o.roles_claim = "realm_access.roles";
    o.role_map = *auth::parse_role_map("/ops = operations, /ops=cache_client,a=b=read_only");
  };
  CHECK_EQ(REQUIRE_OK(with(mapped, {{"realm_access", {{"roles", {"/ops"}}}}})).roles, (V{"operations", "cache_client"}));
  CHECK_EQ(REQUIRE_OK(with(mapped, {{"realm_access.roles", {"a=b"}}})).roles, V{"read_only"});  // a claim of that very name
  CHECK(!with(mapped, {{"realm_access", {{"roles", {"super_admin"}}}}}));  // not in the mapping
  CHECK(!auth::parse_role_map("ops") && !auth::parse_role_map("=x") && !auth::parse_role_map("x=") && auth::parse_role_map("")->empty());

  auto def = [](auth::OidcOptions& o) { o.default_role = "cache_client"; };
  CHECK_EQ(REQUIRE_OK(with(def, {{"roles", {"nonsense"}}})).roles, V{"cache_client"});
  CHECK_EQ(REQUIRE_OK(with(def, {})).roles, V{"read_only"});
  CHECK(!with([](auth::OidcOptions& o) { o.default_role = "gone"; }, {{"roles", nullptr}}));

  auto tenant = [](auth::OidcOptions& o) { o.tenant_claim = "org"; };
  CHECK_EQ(REQUIRE_OK(with(tenant, {{"org", "acme"}})).tenant, "acme");
  CHECK_EQ(REQUIRE_OK(with(plain, {{"org", "acme"}})).tenant, "");
  for (auto& bad : json::array{nullptr, "", 7, json::array{"acme"}, std::string("a\nb")}) CHECK(!with(tenant, {{"org", bad}}));
  auto optional = [](auth::OidcOptions& o) { o.tenant_claim = "org", o.tenant_optional = true; };
  CHECK_EQ(REQUIRE_OK(with(optional, {})).tenant, "");
  CHECK(!with(optional, {{"org", 7}}));  // there, but not understood: not "no tenant"

  CHECK_EQ(REQUIRE_OK(with([](auth::OidcOptions& o) { o.name_claim = "client_id"; }, {{"client_id", "svc"}})).name, "svc");
  for (auto& bad : json::array{nullptr, "", 7, std::string("a\x01"), std::string(300, 'a')}) CHECK(!with(plain, {{"sub", bad}}));
}

// ===================================================================== the issuer
TEST("oidc/issuer: discovery, rotation without restart, at most one early read, offline") {
  SigningKey k1("k1"), k2("k2"), k3("k3");
  Issuer is(key_set({&k1}));
  auto o = options({}, is.url());
  o.refresh_ms = 60'000;
  o.kid_refresh_ms = 700;
  auth::OidcAuth a(o, role);
  CHECK(a.wait_first(5s));
  auto tok = [&](const SigningKey& k) { return k.token(claims({}, is.url())); };
  CHECK_EQ(why(a, tok(k1)), "");
  CHECK_EQ(is.reads.load(), 1);

  // A new key: the first token asks for it, a later one is accepted.
  is.set_keys(key_set({&k1, &k2}));
  CHECK(why(a, tok(k2)).contains("unknown key id"));
  CHECK(rtest::eventually([&] { return why(a, tok(k2)).empty(); }));
  CHECK_EQ(is.reads.load(), 2);
  // Many unknown ids in a row: one read per kid_refresh_ms, and no waiting for it.
  auto t0 = mono_us();
  for (int i = 0; i < 2000; ++i) CHECK(!a.check(bearer(k3.token(claims({}, is.url()), {{"kid", "x" + std::to_string(i % 50)}}))));
  auto took = (mono_us() - t0) / 1000;
  CHECK(is.reads.load() <= 3 + took / 700);

  // The issuer hangs: logins with known keys do not notice.
  is.stall = true;
  (void)a.reload();
  std::this_thread::sleep_for(50ms);
  auto known = bearer(tok(k1));
  t0 = mono_us();
  for (int i = 0; i < 100; ++i) CHECK(a.check(known).has_value());
  CHECK(mono_us() - t0 < 1'000'000);
  is.stall = false;
}

TEST("oidc/issuer offline: logins go on for the cache time, and again when it is back; a stop does not wait") {
  SigningKey k1("k1");
  Issuer is(key_set({&k1}));
  auto o = options({}, is.url());
  o.refresh_ms = 100;
  o.cache_ms = 1500;
  o.kid_refresh_ms = 100;
  auth::OidcAuth a(o, role);
  CHECK(a.wait_first(5s));
  auto tok = k1.token(claims({}, is.url()));
  CHECK_EQ(why(a, tok), "");
  is.offline = true;
  std::this_thread::sleep_for(600ms);
  CHECK_EQ(why(a, tok), "");
  CHECK(rtest::eventually([&] { return why(a, tok).contains("older than"); }));
  is.offline = false;
  CHECK(rtest::eventually([&] { return why(a, tok).empty(); }));

  // Offline from the start: refused, then found by itself.
  is.offline = true;
  auth::OidcAuth late(o, role);
  CHECK(late.wait_first(5s));
  CHECK(why(late, tok).contains("not been read yet"));
  is.offline = false;
  CHECK(rtest::eventually([&] { return why(late, tok).empty(); }));

  is.stall = true;
  std::int64_t t0 = 0;
  {
    auth::OidcAuth hanging(o, role);
    CHECK(!hanging.wait_first(200ms));
    t0 = mono_us();
  }
  CHECK(mono_us() - t0 < 2'000'000);
  is.stall = false;
}

TEST("oidc/issuer: HTTPS with a CA file, documents that are not the issuer's") {
  rtest::TempDir d;
  SigningKey k("k");
  {
    Issuer is(key_set({&k}));
    auto o = options({}, is.url());
    auto keys = [&] {
      auth::OidcAuth a(o, role);
      CHECK(a.wait_first(5s));
      return a.keys();
    };
    is.name = "https://other.example";
    CHECK_EQ(keys(), 0u);
    is.name.clear();
    is.jwks_uri = "http://192.0.2.1/keys";  // plain HTTP to another machine
    CHECK_EQ(keys(), 0u);
    is.jwks_uri = "file:///etc/passwd";
    CHECK_EQ(keys(), 0u);
    is.jwks_uri.clear();
    is.set_keys(std::string(2 << 20, ' ') + key_set({&k}));  // over the limit
    CHECK_EQ(keys(), 0u);
    is.set_keys(key_set({&k}));
    CHECK_EQ(keys(), 1u);
  }
  if (!make_pki(d.path)) {
    std::cout << "        (HTTPS part skipped: no openssl CLI)\n";
    return;
  }
  Issuer is(key_set({&k}), d.path);
  auto o = options({}, is.url());
  o.ca_file = (d.path / "ca.pem").string();
  auth::OidcAuth a(o, role);
  CHECK(a.wait_first(5s));
  CHECK_EQ(why(a, k.token(claims({}, is.url()))), "");
  o.ca_file.clear();  // not signed by a CA of the system
  auth::OidcAuth b(o, role);
  CHECK(b.wait_first(5s));
  CHECK_EQ(b.keys(), 0u);
  o.ca_file = (d.path / "missing.pem").string();
  auth::OidcAuth c(o, role);
  CHECK(c.wait_first(5s));
  CHECK_EQ(c.keys(), 0u);
  for (auto* u : {"http://localhost:1/x", "http://127.0.0.1", "http://[::1]:80/"}) CHECK(auth::loopback_url(u));
  for (auto* u : {"http://127.evil.example/", "http://localhost.evil.example/", "http://127.0.0.1@evil.example/", "http://10.0.0.1/", "ftp://localhost/"}) CHECK(!auth::loopback_url(u));
}

TEST("oidc/configuration is checked at the start") {
  auto errors = [](std::function<void(Config&)> f) {
    Config c;
    c.auth_required = true;
    c.oidc_issuer = kIssuer;
    c.oidc_audience = "rstratix";
    f(c);
    std::string all;
    for (auto& e : c.validate().errors) all += e + "\n";
    return all;
  };
  CHECK_EQ(errors([](Config&) {}), "");
  CHECK_EQ(errors([](Config& c) { c.oidc_issuer = "http://127.0.0.1:8080/realm"; }), "");
  CHECK_EQ(errors([](Config& c) { c.oidc_issuer = "urn:local", c.oidc_jwks_file = "/etc/keys.json"; }), "");
  CHECK(errors([](Config& c) { c.oidc_issuer = "http://id.example"; }).contains("oidc_issuer"));
  CHECK(errors([](Config& c) { c.oidc_audience = " , "; }).contains("oidc_audience"));
  CHECK(errors([](Config& c) { c.auth_required = false; }).contains("auth_required"));
  CHECK(errors([](Config& c) { c.auth_provider = "none"; }).contains("auth_provider"));
  for (auto* bad : {"none", "HS256", "RS256,HS256", "", "rs256"}) CHECK(errors([&](Config& c) { c.oidc_algorithms = bad; }).contains("oidc_algorithms"));
  CHECK(errors([](Config& c) { c.oidc_role_map = "ops"; }).contains("oidc_role_map"));
  CHECK(errors([](Config& c) { c.oidc_clock_skew_ms = 400'000; }).contains("oidc_clock_skew_ms"));
  CHECK(errors([](Config& c) { c.oidc_cache_ms = 1000; }).contains("oidc_cache_ms"));
}

// ===================================================================== a node
TEST("oidc/node: HTTP, native protocol, WebSocket and cache, next to RStratix tokens; nothing leaks") {
  OidcNode o;
  auto& n = *o.n;
  auto boot = n.bootstrap_token();
  CHECK_EQ(n.api("GET", "/api/v1/whoami", boot).first, 200u);
  auto tok = o.token({{"roles", {"operations"}}});
  auto [st, me] = n.api("GET", "/api/v1/whoami", tok);
  CHECK_EQ(st, 200u);
  CHECK_EQ(me.as_object().at("name").as_string(), "ann");
  CHECK_EQ(me.as_object().at("method").as_string(), "oidc");
  CHECK_EQ(n.api("GET", "/api/v1/whoami", o.token({{"pad", std::string(6500, 'x')}})).first, 200u);  // a token of almost 9 KiB
  CHECK_EQ(n.api("POST", "/api/v1/tokens", tok, {{"name", "x"}, {"roles", {"read_only"}}}).first, 403u);

  // Roles that administrators made here count as well.
  CHECK_EQ(n.api("POST", "/api/v1/roles", boot, {{"name", "chat"}, {"permissions", {{"publish", {"chat.>"}}, {"subscribe", {"chat.>"}}}}}).first / 100, 2u);
  auto chat = o.token({{"roles", {"chat", "cache_client"}}});
  auto c = REQUIRE_OK(o.connect(chat));
  Message m;
  m.subject = "chat.a";
  m.payload = "hi";
  REQUIRE_OK(c->publish(m));
  m.subject = "other.a";
  CHECK(!c->publish(m));

  Ws ws(n.rt->http_port(), "/ws?token=" + chat);
  CHECK_EQ(ws.call({{"op", "pub"}, {"subject", "chat.b"}, {"data", "x"}, {"id", 1}}).at("type").as_string(), "ok");
  CHECK_EQ(ws.call({{"op", "pub"}, {"subject", "other.b"}, {"data", "x"}, {"id", 1}}).at("type").as_string(), "error");

  asio::io_context io;
  asio::ip::tcp::socket r(io);
  r.connect({asio::ip::make_address("127.0.0.1"), n.rt->tcp_port()});
  auto redis = [&](std::vector<std::string> args) {
    auto q = "*" + std::to_string(args.size()) + "\r\n";
    for (auto& a : args) q += "$" + std::to_string(a.size()) + "\r\n" + a + "\r\n";
    asio::write(r, asio::buffer(q));
    asio::streambuf b;
    auto len = asio::read_until(r, b, "\r\n");
    return std::string(asio::buffers_begin(b.data()), asio::buffers_begin(b.data()) + static_cast<std::ptrdiff_t>(len) - 2);
  };
  CHECK(redis({"AUTH", o.short_token(-5)}).starts_with("-WRONGPASS"));
  CHECK_EQ(redis({"AUTH", chat}), "+OK");
  CHECK_EQ(redis({"SET", "k", "v"}), "+OK");
  CHECK(redis({"FLUSHALL"}).starts_with("-NOPERM"));

  // Every refusal looks the same to the caller; the history knows the reason.
  SigningKey foreign("k1");
  auto text = [&](const std::string& t) {
    auto x = o.connect(t);
    CHECK(!x);
    CHECK_EQ(n.api("GET", "/api/v1/whoami", t).first, 401u);
    return x.error().message;
  };
  auto expired = o.short_token(-5), forged = foreign.token(claims()), elsewhere = o.key.token(claims({}, "https://evil.example"));
  auto first = text(expired);
  for (auto& t : {forged, elsewhere, o.token({{"aud", "x"}}), o.token({{"roles", {"nope"}}})}) CHECK_EQ(text(t), first);
  auto history = json::serialize(n.api("GET", "/api/v1/auth/history?limit=200", boot).second);
  for (auto* reason : {"expired", "signature is wrong", "not a token of oidc_issuer", "another audience", "no role that exists"}) CHECK(history.contains(reason));
  rstratix::log::flush();
  auto disk = slurp_dir(n.dir.path);
  CHECK(disk.contains("signature is wrong"));
  for (auto& t : {tok, chat, expired, forged}) {
    CHECK(!disk.contains(t.substr(t.rfind('.'))));  // no signature: nothing to replay
    CHECK(!history.contains(t.substr(t.rfind('.'))));
  }
}

TEST("oidc/dashboard sign-in, UDP and the command line take such a token too") {
  std::uint16_t udp = 0;
  {
    asio::io_context io;
    udp = asio::ip::udp::socket(io, {asio::ip::make_address("127.0.0.1"), 0}).local_endpoint().port();
  }
  OidcNode o([&](Config& c) { c.udp_port = udp; });
  auto tok = o.token({{"roles", {"cluster_admin"}}});
  auto [st, session] = o.n->api("POST", "/api/v1/session", {}, {{"token", tok}});
  CHECK_EQ(st, 200u);
  CHECK_EQ(session.as_object().at("name").as_string(), "ann");
  CHECK(session.as_object().at("session").as_object().at("expires_ms").as_int64() <= now_ms() + 300'000);  // not longer than the token
  CHECK_EQ(o.n->api("POST", "/api/v1/session", {}, {{"token", o.short_token(-5)}}).first, 401u);

  auto send = [&](const std::string& t) {
    client::UdpOptions u;
    u.port = udp;
    u.token = t;
    auto p = REQUIRE_OK(client::UdpPublisher::open(u));
    return p->publish_stream("s", Message{.subject = "s.x", .payload = "1"}).has_value();
  };
  StreamConfig sc;
  sc.name = "s";
  REQUIRE_OK(o.n->rt->broker().create_stream(sc));
  CHECK(send(tok));
  CHECK(!send(o.short_token(-5)));
  CHECK(!send(o.token({{"roles", {"read_only"}}})));

  write(o.d.path / "token", tok + "\n");
  auto cli = [&](const std::string& args) {
    return std::system(std::format("RSTRATIX_CONFIG_DIR={} {} {} --server {} <{} >/dev/null 2>&1", (o.d.path / "cfg").string(), RSTRATIX_CLI_PATH, args, o.n->url(),
                                   (o.d.path / "token").string()).c_str());
  };
  CHECK_EQ(cli("login --token -"), 0);
  CHECK_EQ(cli("config get log_level"), 0);
  write(o.d.path / "token", o.short_token(-5) + "\n");
  CHECK(cli("login --token -") != 0);
}

TEST("oidc/sessions end when the token expires: native protocol, WebSocket, cache, Kafka") {
  OidcNode o;
  auto port = o.n->rt->tcp_port();
  REQUIRE_OK(o.n->rt->tokens().put_role([] {
    auth::RoleRecord r;
    r.name = "app";
    r.perms.subscribe = {">"};
    return r;
  }()));
  auto tok = o.short_token(2.5, {{"roles", {"app", "cache_client"}}});
  auto t0 = mono_us();
  auto ms = [&] { return (mono_us() - t0) / 1000; };
  auto c = REQUIRE_OK(o.connect(tok));
  auto c2 = REQUIRE_OK(o.connect(o.token({{"roles", {"app"}}})));  // stays
  Ws at_upgrade(o.n->rt->http_port(), "/ws?token=" + tok), later(o.n->rt->http_port(), "/ws");
  CHECK_EQ(later.call({{"op", "connect"}, {"token", tok}}).at("type").as_string(), "ok");
  CHECK_EQ(at_upgrade.call({{"op", "sub"}, {"subject", "x.>"}}).at("type").as_string(), "ok");  // from now on it only listens
  asio::io_context io;
  asio::ip::tcp::socket r(io);
  r.connect({asio::ip::make_address("127.0.0.1"), port});
  asio::write(r, asio::buffer(std::format("*2\r\n$4\r\nAUTH\r\n${}\r\n{}\r\n", tok.size(), tok)));
  char ok[5];
  asio::read(r, asio::buffer(ok));
  CHECK_EQ(std::string_view(ok, 5), "+OK\r\n");
  Kafka k(o.kafka);
  CHECK_EQ(k.login(tok).code, 0);
  CHECK(ms() < 2300);
  CHECK(c->flush().has_value());

  k.closed_after_ms();
  CHECK(ms() >= 2300 && ms() < 6000);
  boost::system::error_code ec;
  r.read_some(asio::buffer(ok), ec);
  CHECK(ec);
  for (auto* w : {&at_upgrade, &later}) {
    beast::flat_buffer b;
    w->ws.read(b, ec);
    CHECK(ec);
  }
  CHECK(rtest::eventually([&] { return !c->flush(); }, 3s));
  CHECK(ms() >= 2300 && ms() < 7000);
  CHECK(c2->flush().has_value());
  CHECK(!o.connect(tok));
}

TEST("oidc/revoked RStratix tokens end WebSocket sessions that only listen") {
  OidcNode o;
  auto boot = o.n->bootstrap_token();
  auto t = o.n->api("POST", "/api/v1/tokens", boot, {{"name", "w"}, {"roles", {"cluster_admin"}}}).second.as_object();
  Ws w(o.n->rt->http_port(), "/ws?token=" + std::string(t.at("token").as_string()));
  CHECK_EQ(w.call({{"op", "sub"}, {"subject", "x.>"}}).at("type").as_string(), "ok");
  CHECK_EQ(o.n->api("POST", "/api/v1/tokens/" + std::string(t.at("id").as_string()) + "/revoke", boot).first, 200u);
  boost::system::error_code ec;
  beast::flat_buffer b;
  w.ws.read(b, ec);
  CHECK(ec);
}

TEST("oidc/Kafka: OAUTHBEARER over the wire, renewal on the open connection, refusals") {
  OidcNode o;
  auto [code, have] = Kafka(o.kafka).handshake("OAUTHBEARER");
  CHECK_EQ(code, 0);
  CHECK_EQ(have, (std::vector<std::string>{"PLAIN", "OAUTHBEARER"}));
  {
    TestNode plain([p = trio::free_ports(1)[0]](Config& c) { c.auth_required = true, c.kafka_port = static_cast<std::uint16_t>(p); });
    auto [no, offered] = Kafka(plain.rt->config().kafka_port).handshake("OAUTHBEARER");
    CHECK_EQ(no, kafka::ec::unsupported_sasl_mechanism);
    CHECK_EQ(offered, std::vector<std::string>{"PLAIN"});
  }
  auto admin = [&](double s) { return o.short_token(s, {{"roles", {"cluster_admin"}}}); };
  Kafka k(o.kafka);
  auto a = k.login(admin(3));
  CHECK_EQ(a.code, 0);
  CHECK(a.lifetime > 1000 && a.lifetime <= 3000);  // tells the client when to log in again
  CHECK_EQ(k.create("orders"), 0);
  a = k.login(admin(60), "n,a=ann,");
  CHECK_EQ(a.code, 0);
  CHECK(a.lifetime > 50'000);
  std::this_thread::sleep_for(4500ms);  // the first token has expired, the connection has not
  CHECK_EQ(k.create("more"), 0);
  // PLAIN with the user name "token" takes such a token as well
  Kafka plain(o.kafka);
  CHECK_EQ(plain.handshake("PLAIN").first, 0);
  CHECK_EQ(plain.authenticate(std::string("\0token\0", 7) + admin(60)).code, 0);

  auto good = admin(60);
  std::string sep = "\x01";
  auto refused = [&](const std::string& message) {
    Kafka x(o.kafka);
    CHECK_EQ(x.handshake("OAUTHBEARER").first, 0);
    auto r = x.authenticate(message);
    CHECK_EQ(r.code, kafka::ec::sasl_authentication_failed);
    CHECK(!r.message.empty());
    CHECK(x.closed_after_ms() < 3000);
    return r.message;
  };
  auto msg = [&](const std::string& t) { return "n,," + sep + "auth=Bearer " + t + sep + sep; };
  auto generic = refused(msg(admin(-5)));
  CHECK_EQ(refused(msg(good.substr(0, good.size() - 8) + "AAAAAAAA")), generic);
  CHECK_EQ(refused("n,a=bob," + sep + "auth=Bearer " + good + sep + sep), generic);
  for (auto& bad : {std::string(), std::string("n,,"), "p=tls-unique,," + sep + "auth=Bearer " + good + sep + sep, "n,," + sep + "auth=Basic " + good + sep + sep,
                    "n,," + sep + sep, "n,," + sep + "auth=Bearer " + sep + sep, "n,," + sep + "auth=Bearer " + good, "n,,x" + sep + "auth=Bearer " + good + sep + sep})
    refused(bad);
  Kafka ext(o.kafka);  // extensions are allowed and ignored
  CHECK_EQ(ext.handshake("OAUTHBEARER").first, 0);
  CHECK_EQ(ext.authenticate("n,," + sep + "host=h" + sep + "auth=Bearer " + good + sep + "port=9092" + sep + sep).code, 0);
  // Another user, or another tenant, needs another connection
  CHECK_EQ(ext.login(o.token({{"sub", "bob"}})).code, kafka::ec::sasl_authentication_failed);
}

TEST("oidc/tenants: a token's tenant confines it on every protocol; an unknown one is refused") {
  OidcNode o([](Config& c) {
    c.oidc_tenant_claim = "org";
    c.oidc_tenant_optional = true;
    c.unknown_tenant = "refuse";
  });
  auto& n = *o.n;
  auto root = o.token({{"roles", {"super_admin"}}});
  CHECK_EQ(n.api("GET", "/api/v1/config", root).first, 200u);
  auto admin = REQUIRE_OK(o.connect(root));
  REQUIRE_OK(admin->admin({{"op", "tenant.create"}, {"name", "acme"}, {"quotas", {{"connections", 2}}}}));
  REQUIRE_OK(admin->admin({{"op", "stream.create"}, {"config", {{"name", "globex.s"}}}}));

  auto acme = o.token({{"roles", {"super_admin"}}, {"org", "acme"}});  // even with the highest role
  CHECK_EQ(n.api("GET", "/api/v1/config", acme).first, 403u);
  CHECK_EQ(n.api("GET", "/api/v1/streams/globex.s", acme).first / 100, 4u);
  auto stranger = o.token({{"roles", {"super_admin"}}, {"org", "initech"}});
  CHECK_EQ(n.api("GET", "/api/v1/whoami", stranger).first, 401u);
  CHECK(!o.connect(stranger));
  CHECK_EQ(Kafka(o.kafka).login(stranger).code, kafka::ec::sasl_authentication_failed);

  auto c = REQUIRE_OK(o.connect(acme));
  Message m;
  m.subject = "acme.x", m.payload = "1";
  REQUIRE_OK(c->publish(m));
  m.subject = "globex.x";
  CHECK(!c->publish(m));
  CHECK(!c->admin({{"op", "config.get"}}));

  Ws ws(n.rt->http_port(), "/ws?token=" + acme);
  CHECK_EQ(ws.call({{"op", "sub"}, {"subject", "acme.>"}}).at("type").as_string(), "ok");
  CHECK_EQ(ws.call({{"op", "sub"}, {"subject", ">"}}).at("type").as_string(), "error");
  Ws ws2(n.rt->http_port(), "/ws");
  CHECK_EQ(ws2.call({{"op", "connect"}, {"token", stranger}}).at("type").as_string(), "error");

  Kafka k(o.kafka);
  CHECK_EQ(k.login(acme).code, 0);
  CHECK_EQ(k.create("globex.t"), kafka::ec::topic_authorization_failed);
  CHECK_EQ(k.create("acme.t"), 0);
  CHECK_EQ(k.login(root).code, kafka::ec::sasl_authentication_failed);  // no way out of the tenant on this connection
}

TEST("oidc/CONNECT again renews a session without counting it twice in the tenant's quota") {
  OidcNode o([](Config& c) { c.oidc_tenant_claim = "org", c.oidc_tenant_optional = true; });
  auto admin = REQUIRE_OK(o.connect(o.token({{"roles", {"super_admin"}}})));
  REQUIRE_OK(admin->admin({{"op", "tenant.create"}, {"name", "acme"}, {"quotas", {{"connections", 2}}}}));
  asio::io_context io;
  asio::ip::tcp::socket s(io);
  s.connect({asio::ip::make_address("127.0.0.1"), o.n->rt->tcp_port()});
  std::string in;
  auto call = [&](proto::Op op, const std::string& body) {
    std::string out;
    proto::append_frame(out, op, 1, body);
    asio::write(s, asio::buffer(out));
    for (;;) {
      proto::FrameView f;
      if (auto n = proto::parse_frame(in, f)) {
        auto got = f.op;
        in.erase(0, n);
        return got;
      }
      char b[4096];
      in.append(b, s.read_some(asio::buffer(b)));
    }
  };
  auto hello = [&](double seconds) { return json::serialize(json::object{{"token", o.short_token(seconds, {{"roles", {"operations"}}, {"org", "acme"}})}}); };
  CHECK(call(proto::Op::CONNECT, hello(2)) == proto::Op::OK);
  for (int i = 0; i < 5; ++i) CHECK(call(proto::Op::CONNECT, hello(60)) == proto::Op::OK);
  std::this_thread::sleep_for(3500ms);
  CHECK(call(proto::Op::PING, "") == proto::Op::PONG);
  auto acme = o.token({{"roles", {"operations"}}, {"org", "acme"}});
  auto second = REQUIRE_OK(o.connect(acme));
  CHECK(!o.connect(acme));  // the quota is two
}

TEST("oidc/cluster: a tenant stays confined when a node passes its call on to another") {
  rtest::TempDir d;
  SigningKey key("k1");
  write(d.path / "jwks.json", key_set({&key}));
  auto cfg = [&](std::string seeds) {
    return [&, seeds](Config& c) {
      c.cluster_secret = "test-cluster-secret-0123456789abcdef";
      c.cluster_seeds = seeds;
      c.auth_required = true;
      c.oidc_issuer = kIssuer;
      c.oidc_audience = "rstratix";
      c.oidc_jwks_file = (d.path / "jwks.json").string();
      c.oidc_tenant_claim = "org";
      c.oidc_tenant_optional = true;
    };
  };
  TestNode n1(cfg(""), "node-1");
  TestNode n2(cfg(n1.url()), "node-2");
  auto root = key.token(claims({{"roles", {"super_admin"}}})), acme = key.token(claims({{"roles", {"super_admin"}}, {"org", "acme"}}));
  CHECK(rtest::eventually([&] { return n1.api("GET", "/api/v1/services?node=node-2", root).first == 200u; }, 10s));
  for (auto* n : {&n1, &n2}) REQUIRE_OK(n->rt->broker().tenants().create("acme", {}));
  CHECK_EQ(n1.api("GET", "/api/v1/services", acme).first, 403u);
  CHECK_EQ(n1.api("GET", "/api/v1/services?node=node-2", acme).first, 403u);
  CHECK_EQ(n1.api("POST", "/api/v1/nodes/node-2/drain", acme).first, 403u);
  CHECK(!n2.rt->draining());
}

TEST("auth-policies/WebSocket connect obeys the methods and the policy of its surface") {
  TestNode n([](Config& c) {
    c.set("auth_websocket", "required");
    c.set("auth_methods_websocket", "token");
  });
  auto boot = n.bootstrap_token();
  CHECK_EQ(n.api("POST", "/api/v1/users", boot, {{"username", "ops"}, {"password", "Ops-Passw0rd-1"}, {"roles", {"operations"}}}).first, 200u);
  Ws ws(n.rt->http_port(), "/ws?token=" + boot);
  auto type = [&](json::object o) {
    o["op"] = "connect";
    return std::string(ws.call(std::move(o))["type"].as_string());
  };
  CHECK_EQ(type({{"user", "root"}, {"password", "guess"}}), "error");
  CHECK_EQ(type({{"token", "guess"}}), "error");
  CHECK_EQ(type({{"user", "ops"}, {"password", "Ops-Passw0rd-1"}}), "error");  // tokens only
  CHECK_EQ(type({{"token", boot}}), "ok");
  CHECK_EQ(n.api("PUT", "/api/v1/auth/policies/websocket", boot, {{"methods", {"token", "password"}}}).first, 200u);
  CHECK_EQ(type({{"user", "ops"}, {"password", "Ops-Passw0rd-1"}}), "ok");
}
