// TLS and mutual TLS over the binary protocol. Certificates are generated with the
// openssl CLI; the test is skipped (passes trivially) when openssl is unavailable.
#include <cstdlib>
#include <fstream>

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
