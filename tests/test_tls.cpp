// TLS and mutual TLS over the binary protocol. Certificates are generated with the
// openssl CLI; the test is skipped (passes trivially) when openssl is unavailable.
#include <cstdlib>
#include <fstream>
#include <thread>

#include "fixture.hpp"
#include "pki.hpp"

using namespace rstratix;


TEST("tls/server TLS with verification and mutual TLS identity") {
  rtest::TempDir pki;
  if (!make_pki(pki.path)) {
    std::cout << "        (skipped: openssl CLI not available)\n";
    return;
  }
  auto p = [&](const char* f) { return (pki.path / f).string(); };
  auto authfile = pki.path / "auth.json";
  {
    std::ofstream f(authfile);
    f << R"({"roles":{"svc":{"publish":["secure.>"],"subscribe":["_INBOX.>"]}},
            "users":[{"name":"cert-user","tls_subject":"O=acme,CN=client1","roles":["svc"]}]})";
  }
  auto ctx = net::make_server_tls(p("server.pem"), p("server.key"), p("ca.pem"), /*verify_client=*/true);
  TestServer srv([&](Config& c) { c.auth_file = authfile.string(); }, ctx);

  client::Options o;
  o.host = "localhost";
  o.port = srv.tcp_port();
  o.tls = true;
  o.tls_ca = p("ca.pem");
  // no client certificate -> handshake rejected (mTLS required)
  CHECK(!client::Client::connect(o));
  o.tls_cert = p("client.pem");
  o.tls_key = p("client.key");
  auto c = REQUIRE_OK(client::Client::connect(o));
  CHECK_EQ(c->server_info().at("principal").as_string(), "cert-user");
  CHECK(c->server_info().at("tls").as_bool());
  REQUIRE_OK(c->publish([] { Message m; m.subject = "secure.data"; m.payload = "x"; return m; }()));
  CHECK(!c->publish([] { Message m; m.subject = "other"; return m; }()));
  // wrong CA -> client refuses the server
  client::Options bad = o;
  bad.tls_ca = p("client.pem");
  CHECK(!client::Client::connect(bad));
}

TEST("tls/new certificates without a restart: next handshakes use them, open connections stay") {
  rtest::TempDir now, later;
  if (!make_pki(now.path) || !make_pki(later.path)) {
    std::cout << "        (skipped: openssl CLI not available)\n";
    return;
  }
  auto p = [&](const char* f) { return (now.path / f).string(); };
  auto ctx = net::make_server_tls(p("server.pem"), p("server.key"), p("ca.pem"), /*verify_client=*/true);
  TestServer srv([](Config&) {}, ctx);
  std::filesystem::copy_file(now.path / "ca.pem", now.path / "ca.old");
  auto options = [&](const std::string& ca, const std::filesystem::path& who) {
    client::Options o;
    o.host = "localhost";
    o.port = srv.tcp_port();
    o.tls = true;
    o.tls_ca = ca;
    o.tls_cert = (who / "client.pem").string();
    o.tls_key = (who / "client.key").string();
    return o;
  };
  auto old_client = options(p("ca.old"), now.path), new_client = options((later.path / "ca.pem").string(), later.path);
  auto open = REQUIRE_OK(client::Client::connect(old_client));
  CHECK(!client::Client::connect(new_client));
  CHECK(net::tls_expiry(*ctx) > now_ms() / 1000 + 3'600);

  std::filesystem::copy_file(later.path / "server.pem", p("server.pem"), std::filesystem::copy_options::overwrite_existing);
  bool threw = false;
  try {
    net::reload_server_tls(*ctx);  // the key belongs to the old certificate still
  } catch (const std::exception&) {
    threw = true;
  }
  CHECK(threw);
  REQUIRE_OK(client::Client::connect(old_client));
  for (auto f : {"server.key", "ca.pem"})
    std::filesystem::copy_file(later.path / f, p(f), std::filesystem::copy_options::overwrite_existing);
  // while others connect all the time
  std::atomic<bool> stop{false};
  std::atomic<int> refused{0}, made{0};
  std::vector<std::thread> ts;
  for (int i = 0; i < 4; ++i)
    ts.emplace_back([&] {
      while (!stop) {
        bool ok = client::Client::connect(old_client).has_value() || client::Client::connect(new_client).has_value();
        ++(ok ? made : refused);
      }
    });
  std::this_thread::sleep_for(std::chrono::milliseconds(200));
  for (int i = 0; i < 20; ++i) net::reload_server_tls(*ctx);
  std::this_thread::sleep_for(std::chrono::milliseconds(200));
  stop = true;
  for (auto& t : ts) t.join();
  CHECK(made > 0);
  CHECK_EQ(refused.load(), 0);
  CHECK(!client::Client::connect(old_client));  // its CA and the server's certificate are both gone
  REQUIRE_OK(client::Client::connect(new_client));
  REQUIRE_OK(open->publish([] { Message m; m.subject = "still.here"; return m; }()));
}
