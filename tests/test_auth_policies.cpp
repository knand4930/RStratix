// Per-surface authentication, separate listeners, users (Argon2id), config validation,
// persisted runtime configuration, and the token-generation CLI flow.
#include <boost/asio.hpp>
#include <cstdio>
#include <openssl/kdf.h>
#include <set>

#include "node_fixture.hpp"
#include "rstratix/auth/token_store.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/client/client.hpp"

using namespace rstratix;
namespace json = boost::json;
namespace asio = boost::asio;
using namespace std::chrono_literals;

namespace {
// Argon2id needs OpenSSL 3.2+. Older OpenSSL (Ubuntu 24.04 ships 3.0) hashes new
// passwords with PBKDF2 instead, so the expected hash format follows the library.
bool have_argon2() {
  static const bool yes = [] {
    EVP_KDF* k = EVP_KDF_fetch(nullptr, "ARGON2ID", nullptr);
    EVP_KDF_free(k);
    return k != nullptr;
  }();
  return yes;
}
std::pair<unsigned, std::string> get(const std::string& url, const std::string& token = {}, const std::string& basic = {}) {
  net::HttpClientRequest r{url, "GET", "", {}};
  if (!token.empty()) r.headers.emplace_back("Authorization", "Bearer " + token);
  if (!basic.empty()) r.headers.emplace_back("Authorization", "Basic " + basic);
  auto res = net::http_fetch(r);
  if (!res) throw rtest::Failure(res.error().message);
  return {res->status, res->body};
}
std::string b64(const std::string& in) {
  static const char* k = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  std::string out;
  std::uint32_t buf = 0;
  int bits = 0;
  for (unsigned char c : in) {
    buf = (buf << 8) | c;
    bits += 8;
    while (bits >= 6) out.push_back(k[(buf >> (bits -= 6)) & 63]);
  }
  if (bits) out.push_back(k[(buf << (6 - bits)) & 63]);
  while (out.size() % 4) out.push_back('=');
  return out;
}
}  // namespace

TEST("auth-policies/argon2id hashing and legacy verification") {
  auto h = auth::hash_password("correct horse battery");
  CHECK(h.starts_with(have_argon2() ? "$argon2id$v=19$m=19456,t=2,p=1$" : "pbkdf2-sha256$"));
  CHECK(auth::verify_secret("correct horse battery", h));
  CHECK(!auth::verify_secret("correct horse batterY", h));
  CHECK(h != auth::hash_password("correct horse battery"));
  CHECK(auth::verify_secret("legacy", auth::hash_secret("legacy", 1000)));
  CHECK(!auth::verify_secret("x", "$argon2id$v=19$m=0,t=0,p=0$$"));
}

TEST("auth-policies/users: argon2id, lockout, disable, delete, services, replication") {
  rtest::TempDir d;
  auth::TokenStore ts(d.path / "sec", "n1", "c");
  // PBKDF2 (no Argon2 in OpenSSL < 3.2) takes ~0.25 s per check: a 200 ms lock would end
  // before the test sees it
  const std::int64_t lock_ms = have_argon2() ? 200 : 3000;
  ts.set_lockout({3, lock_ms});
  CHECK(!ts.add_user({"bob", "", "", {"read_only"}, {}, {}}, "short", "admin"));  // weak password
  auto u = REQUIRE_OK(ts.add_user({"worker", "", "", {"read_only"}, {"task"}, [] {
    auth::Permissions p;
    p.consume = {"jobs*"};
    return p;
  }()}, "Worker-Passw0rd!", "admin"));
  CHECK(u.password_hash.starts_with(have_argon2() ? "$argon2id$" : "pbkdf2-sha256$"));
  CHECK(!ts.add_user({"worker", "", "", {"read_only"}, {}, {}}, "Another-Passw0rd", "admin"));
  auto p = REQUIRE_OK(ts.authenticate_password("worker", "Worker-Passw0rd!", "1.2.3.4", "tcp", "task"));
  CHECK(p.can_consume("jobs-high"));
  CHECK(!p.can_consume("orders"));
  CHECK_EQ(p.method, "password");
  CHECK(!ts.authenticate_password("worker", "Worker-Passw0rd!", "1.2.3.4", "http", "management"));  // service restricted
  for (int i = 0; i < 3; ++i) CHECK(!ts.authenticate_password("worker", "wrong", "6.6.6.6", "tcp", "task"));
  CHECK(!ts.authenticate_password("worker", "Worker-Passw0rd!", "1.2.3.4", "tcp", "task"));  // locked
  CHECK_EQ(ts.get_user("worker")->to_json().at("status").as_string(), "locked");
  std::this_thread::sleep_for(std::chrono::milliseconds(lock_ms + 50));
  REQUIRE_OK(ts.authenticate_password("worker", "Worker-Passw0rd!", "1.2.3.4", "tcp", "task"));
  REQUIRE_OK(ts.set_user_disabled("worker", true, "admin"));
  CHECK(!ts.authenticate_password("worker", "Worker-Passw0rd!", "1.2.3.4", "tcp", "task"));
  REQUIRE_OK(ts.set_user_disabled("worker", false, "admin"));
  REQUIRE_OK(ts.set_password("worker", "Rotated-Passw0rd!", "admin"));
  CHECK(!ts.authenticate_password("worker", "Worker-Passw0rd!", "1.2.3.4", "tcp", "task"));
  REQUIRE_OK(ts.authenticate_password("worker", "Rotated-Passw0rd!", "1.2.3.4", "tcp", "task"));
  // replication to another node + persistence, then deletion tombstone
  rtest::TempDir d2;
  auth::TokenStore other(d2.path / "sec", "n2", "c");
  other.merge(ts.export_since(0));
  REQUIRE_OK(other.authenticate_password("worker", "Rotated-Passw0rd!", "x", "tcp", "task"));
  REQUIRE_OK(ts.delete_user("worker", "admin"));
  other.merge(ts.export_since(0));
  CHECK(!other.authenticate_password("worker", "Rotated-Passw0rd!", "x", "tcp", "task"));
  CHECK(slurp_dir(d.path).find("Rotated-Passw0rd!") == std::string::npos);
}

TEST("auth-policies/config validation: conflicts, exposure, addresses, profiles") {
  Config c;
  CHECK(c.validate().ok());  // secure defaults: loopback, no auth needed
  CHECK_EQ(c.tcp_host, "127.0.0.1");
  Config exposed;
  exposed.http_host = "0.0.0.0";
  auto r = exposed.validate();
  CHECK(!r.ok());
  CHECK(r.errors.front().find("auth_management=none") != std::string::npos);
  exposed.set("management_allow", "10.0.0.0/8");
  exposed.set("monitoring_allow", "10.0.0.0/8");
  exposed.set("logging_allow", "10.0.0.0/8");
  exposed.set("websocket_allow", "10.0.0.0/8");
  CHECK(exposed.validate().ok());
  Config clash;
  clash.tcp_port = 9000;
  clash.http_port = 9000;
  CHECK(!clash.validate().ok());
  Config sep;
  sep.set("monitoring_port", "9092");
  sep.set("management_port", "9092");
  CHECK(sep.validate().ok());  // same host:port -> one shared listener, fine
  sep.set("management_host", "0.0.0.0");
  sep.set("auth_management", "required");
  CHECK(!sep.validate().ok());  // 0.0.0.0:9092 overlaps 127.0.0.1:9092 of monitoring
  Config bad;
  CHECK(!bad.set("auth_broker", "sometimes"));
  CHECK(!bad.set("auth_methods_broker", "kerberos"));
  bad.set("management_host", "not-an-ip");
  CHECK(!bad.validate().ok());
  Config seeds;
  seeds.cluster_seeds = "http://x:1";
  CHECK(!seeds.validate().ok());  // seeds without a secret
  Config prod;
  CHECK(Config::apply_profile(prod, "production"));
  CHECK(prod.auth_required);
  CHECK(prod.validate().ok());
  CHECK(!Config::apply_profile(prod, "nope"));
  auto file = prod.to_file();
  CHECK(file.find("auth_required = true") != std::string::npos);
}

TEST("auth-policies/separate listeners with independent policies") {
  TestNode n([](Config& c) {
    c.auth_required = true;
    c.set("monitoring_port", "0");
    c.set("auth_monitoring", "none");          // monitoring open on loopback
    c.set("auth_producer", "none");             // anonymous producers allowed...
    c.set("auth_consumer", "required");         // ...but consumers must authenticate
    c.set("auth_methods_management", "token");  // management: tokens only
  });
  auto boot = n.bootstrap_token();
  // management requires a token; monitoring is open
  CHECK_EQ(get(n.url() + "/api/v1/services").first, 401u);
  CHECK_EQ(get(n.url() + "/api/v1/metrics/overview").first, 200u);
  CHECK_EQ(get(n.url() + "/metrics").first, 200u);
  CHECK_EQ(get(n.url() + "/api/v1/services", boot).first, 200u);
  // a password user cannot use management (tokens only) but can be created
  CHECK_EQ(n.api("POST", "/api/v1/users", boot, {{"username", "ops"}, {"password", "Ops-Passw0rd-1"}, {"roles", {"operations"}}}).first, 200u);
  CHECK_EQ(get(n.url() + "/api/v1/services", {}, b64("ops:Ops-Passw0rd-1")).first, 401u);
  CHECK_EQ(n.api("PUT", "/api/v1/auth/policies/management", boot, {{"methods", {"token", "password"}}}).first, 200u);
  CHECK_EQ(get(n.url() + "/api/v1/services", {}, b64("ops:Ops-Passw0rd-1")).first, 200u);
  CHECK_EQ(get(n.url() + "/api/v1/services", {}, b64("ops:wrong-password")).first, 401u);
  // binary protocol: anonymous publish allowed, anonymous consume refused
  client::Options o;
  o.port = n.rt->tcp_port();
  auto anon = REQUIRE_OK(client::Client::connect(o));
  CHECK_EQ(n.api("POST", "/api/v1/streams", boot, {{"name", "ev"}}).first, 200u);
  REQUIRE_OK(anon->publish_stream("ev", [] { Message m; m.payload = "x"; return m; }()));
  auto denied = anon->fetch("ev", 0, 0);
  CHECK(!denied);
  // a worker user with password works on the consumer side
  CHECK_EQ(n.api("POST", "/api/v1/users", boot, {{"username", "reader"}, {"password", "Reader-Passw0rd-1"}, {"roles", {"cluster_admin"}}}).first, 200u);
  o.user = "reader";
  o.password = "Reader-Passw0rd-1";
  auto reader = REQUIRE_OK(client::Client::connect(o));
  CHECK_EQ(REQUIRE_OK(reader->fetch("ev", 0, 0)).size(), 1u);
  // policy changes apply immediately and are validated + persisted
  CHECK_EQ(n.api("PUT", "/api/v1/auth/policies/monitoring", boot, {{"mode", "required"}}).first, 200u);
  CHECK_EQ(get(n.url() + "/metrics").first, 401u);
  auto [st, status] = n.api("GET", "/api/v1/auth/status", boot);
  CHECK_EQ(st, 200u);
  CHECK(json::serialize(status).find("\"internal\"") != std::string::npos);
  auto overrides = n.api("GET", "/api/v1/config/overrides", boot).second;
  CHECK_EQ(overrides.as_object().at("auth_monitoring").as_string(), "required");
}

// Without auth_required and auth_file, `required` on one surface once let everybody in as administrator.
TEST("auth-policies/one required surface on an open node refuses unknown credentials and none") {
  auto status = [](TestNode& n, const std::string& path, const std::string& token = {}, const std::string& basic = {}) {
    return get(n.url() + path, token, basic).first;
  };
  {
    TestNode n([](Config& c) { c.set("auth_management", "required"); });
    auto boot = n.bootstrap_token();
    CHECK(!boot.empty());
    CHECK_EQ(status(n, "/api/v1/services"), 401u);
    CHECK_EQ(status(n, "/api/v1/services", "whatever"), 401u);
    CHECK_EQ(status(n, "/api/v1/services", {}, b64("root:guess")), 401u);
    CHECK_EQ(status(n, "/api/v1/services", boot), 200u);
    CHECK_EQ(status(n, "/metrics"), 200u);  // still open
    // Through the broker port: messages, as configured, but no management.
    for (std::string user : {"", "root"}) {
      client::Options o;
      o.port = n.rt->tcp_port();
      o.user = user, o.password = user;
      auto c = REQUIRE_OK(client::Client::connect(o));
      CHECK(!c->admin({{"op", "stream.create"}, {"config", {{"name", "bad" + user}}}}).has_value());
      CHECK(!c->admin({{"op", "config.get"}}).has_value());
    }
  }
  {
    TestNode n([](Config& c) { c.set("auth_consumer", "required"); });
    auto boot = n.bootstrap_token();
    CHECK_EQ(n.api("POST", "/api/v1/streams", boot, {{"name", "ev"}}).first, 200u);
    client::Options o;
    o.port = n.rt->tcp_port();
    auto anon = REQUIRE_OK(client::Client::connect(o));
    Message m;
    m.payload = "x";
    REQUIRE_OK(anon->publish_stream("ev", m));
    CHECK(!anon->fetch("ev", 0, 0).has_value());
    o.user = o.password = "root";
    if (auto c = client::Client::connect(o)) CHECK(!(*c)->fetch("ev", 0, 0).has_value());
    o.user = o.password = "", o.token = boot;
    CHECK_EQ(REQUIRE_OK(REQUIRE_OK(client::Client::connect(o))->fetch("ev", 0, 0)).size(), 1u);
  }
  {  // The policy is set while the node runs: it holds at once.
    TestNode n;
    CHECK_EQ(status(n, "/api/v1/services", {}, b64("root:guess")), 200u);
    CHECK(n.api("PUT", "/api/v1/auth/policies/management", "", {{"mode", "required"}}).first == 200u);
    CHECK_EQ(status(n, "/api/v1/services", {}, b64("root:guess")), 401u);
    CHECK_EQ(status(n, "/api/v1/services"), 401u);
  }
}

TEST("auth-policies/dedicated listeners on separate ports") {
  rtest::TempDir d;
  // pick free ports
  auto free_port = [] {
    asio::io_context io;
    asio::ip::tcp::acceptor a(io, {asio::ip::make_address("127.0.0.1"), 0});
    return a.local_endpoint().port();
  };
  auto mport = free_port(), dport = free_port();
  TestNode n([&](Config& c) {
    c.set("management_port", std::to_string(mport));
    c.set("dashboard_port", std::to_string(dport));
    c.set("monitoring_port", std::to_string(dport));
  });
  auto& ls = n.rt->listeners();
  std::set<std::string> names;
  for (auto& l : ls) names.insert(l.service);
  CHECK(names.contains("management-listener"));
  CHECK(names.contains("dashboard+monitoring-listener"));
  auto m = "http://127.0.0.1:" + std::to_string(mport), dsh = "http://127.0.0.1:" + std::to_string(dport);
  CHECK_EQ(get(m + "/api/v1/services").first, 200u);
  CHECK_EQ(get(dsh + "/api/v1/services").first, 404u);  // management not served on the dashboard port
  CHECK_EQ(get(dsh + "/").first, 200u);
  CHECK_EQ(get(dsh + "/metrics").first, 200u);
  CHECK_EQ(get(m + "/").first, 404u);
  // stopping the dashboard listener leaves management (and the broker) running
  rstratix::net::HttpClientRequest stop{m + "/api/v1/services/dashboard+monitoring-listener/stop", "POST", "", {}};
  CHECK_EQ(rstratix::net::http_fetch(stop)->status, 200u);
  CHECK(!rstratix::net::http_fetch({dsh + "/", "GET", "", {}, std::chrono::milliseconds(500)}).has_value() ||
        rstratix::net::http_fetch({dsh + "/", "GET", "", {}, std::chrono::milliseconds(500)})->status != 200);
  CHECK_EQ(get(m + "/api/v1/services").first, 200u);
  rstratix::net::HttpClientRequest start{m + "/api/v1/services/dashboard/start", "POST", "", {}};  // alias
  CHECK_EQ(rstratix::net::http_fetch(start)->status, 200u);
  CHECK_EQ(get(dsh + "/").first, 200u);
  // invalid configuration refuses to start, listing the problem
  Config bad = n.cfg;
  bad.data_dir = d.str();
  bad.http_host = "0.0.0.0";
  bool threw = false;
  try {
    rstratix::node::Runtime rt(bad);
  } catch (const std::exception& e) {
    threw = std::string(e.what()).find("invalid configuration") != std::string::npos;
  }
  CHECK(threw);
}

TEST("auth-policies/runtime config persists across restart; backup and restore; typed query params") {
  rtest::TempDir d;
  std::string backup;
  {
    TestNode n([&](Config& c) { c.data_dir = d.str(); });
    CHECK_EQ(n.api("PUT", "/api/v1/config/publish_rate", {}, {{"value", "777"}}).first, 200u);
    CHECK_EQ(n.api("PUT", "/api/v1/config/max_connections", {}, {{"value", "9"}}).first, 200u);
    auto [bs, b] = n.api("POST", "/api/v1/config/backup");
    CHECK_EQ(bs, 200u);
    backup = std::string(b.as_object().at("name").as_string());
    CHECK_EQ(n.api("PUT", "/api/v1/config/publish_rate", {}, {{"value", "5"}}).first, 200u);
    for (int i = 0; i < 30; ++i) rstratix::log::emit(rstratix::log::Level::info, "restart-test", "before restart " + std::to_string(i));
    // typed query parameters on GET routes
    auto [ls, logs] = n.api("GET", "/api/v1/logs?component=restart-test&limit=3");
    CHECK_EQ(logs.as_object().at("records").as_array().size(), 3u);
  }
  TestNode n([&](Config& c) { c.data_dir = d.str(); });
  CHECK_EQ(n.rt->config().publish_rate, 5u);  // persisted override survives restart
  CHECK_EQ(n.rt->config().max_connections, 9u);
  auto hist = n.api("GET", "/api/v1/config/history").second;
  CHECK(hist.as_array().size() >= 3);
  CHECK_EQ(n.api("POST", "/api/v1/config/restore", {}, {{"name", backup}}).first, 200u);
  CHECK_EQ(n.rt->config().publish_rate, 777u);
  CHECK_EQ(n.api("DELETE", "/api/v1/config/overrides/max_connections").first, 200u);
  CHECK_EQ(n.rt->config().max_connections, 0u);
  // log history written before the restart is still searchable
  auto [ls, logs] = n.api("GET", "/api/v1/logs?component=restart-test&search=before%20restart%207");
  CHECK_EQ(logs.as_object().at("records").as_array().size(), 1u);
}

TEST("auth-policies/rstratix generate --token: first token, existing-token menu") {
  TestNode n([](Config& c) { c.auth_required = true; });
  rtest::TempDir home;
  auto run = [&](const std::string& args) {
    auto cmd = std::format("RSTRATIX_CONFIG_DIR={} {} {} --server {} </dev/null 2>&1", (home.path / "cfg").string(), RSTRATIX_CLI_PATH, args, n.url());
    std::string out;
    FILE* p = ::popen(cmd.c_str(), "r");
    char buf[4096];
    while (auto k = std::fread(buf, 1, sizeof buf, p)) out.append(buf, k);
    int rc = ::pclose(p);
    return std::pair{WEXITSTATUS(rc), out};
  };
  // 1. no stored token: authenticates with the node's bootstrap token, stores + shows once
  auto [rc1, o1] = run("generate --token --name admin-cli --data-dir " + n.dir.str());
  CHECK_EQ(rc1, 0);
  CHECK(o1.find("New token") != std::string::npos);
  CHECK(o1.find("revoke it") != std::string::npos);
  auto [rcw, ow] = run("whoami");
  CHECK(ow.find("admin-cli") != std::string::npos);
  // 2. existing token: menu, non-interactive without --choice is refused
  auto [rc2, o2] = run("generate --token");
  CHECK(rc2 != 0);
  CHECK(o2.find("An authentication token already exists") != std::string::npos);
  CHECK(o2.find("[2] Generate a new token and replace existing") != std::string::npos);
  CHECK(o2.find("Expires:     Never") != std::string::npos);
  // [1] keep
  auto [rc3, o3] = run("generate --token --choice 1");
  CHECK_EQ(rc3, 0);
  CHECK(o3.find("Keeping the existing token") != std::string::npos);
  // [3] additional read-only token: stored token unchanged
  auto [rc4, o4] = run("generate --token --choice 3 --role readonly --name viewer");
  CHECK_EQ(rc4, 0);
  CHECK(o4.find("read_only") != std::string::npos);
  CHECK(o4.find("unchanged") != std::string::npos);
  // [2] replace: new token stored, old one revoked
  auto list_before = n.api("GET", "/api/v1/tokens?all=true", n.bootstrap_token()).second;
  auto [rc5, o5] = run("generate --token --choice 2");
  CHECK_EQ(rc5, 0);
  CHECK(o5.find("revoked") != std::string::npos);
  auto [rc6, o6] = run("auth token list");
  CHECK_EQ(rc6, 0);
  CHECK(o6.find("revoked") != std::string::npos);
  CHECK(o6.find("viewer") != std::string::npos);
  auto [rc7, o7] = run("auth status");
  CHECK_EQ(rc7, 0);
  CHECK(o7.find("management") != std::string::npos);
  CHECK(o7.find("hmac") != std::string::npos);
  // [4] cancel
  auto [rc8, o8] = run("generate --token --choice 4");
  CHECK(rc8 != 0);
  CHECK(o8.find("cancelled") != std::string::npos);
}
