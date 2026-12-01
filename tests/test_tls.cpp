// TLS and mutual TLS over the binary protocol. Certificates are generated with the
// openssl CLI; the test is skipped (passes trivially) when openssl is unavailable.
#include <cstdlib>
#include <fstream>

#include "fixture.hpp"

using namespace rstratix;

namespace {
bool make_pki(const std::filesystem::path& d) {
  auto run = [&](const std::string& cmd) { return std::system(("cd " + d.string() + " && " + cmd + " >/dev/null 2>&1").c_str()) == 0; };
  if (std::system("command -v openssl >/dev/null 2>&1") != 0) return false;
  return run("openssl req -x509 -newkey rsa:2048 -nodes -keyout ca.key -out ca.pem -days 1 -subj /CN=test-ca") &&
         run("openssl req -newkey rsa:2048 -nodes -keyout server.key -out server.csr -subj /CN=localhost") &&
         run("printf 'subjectAltName=DNS:localhost,IP:127.0.0.1' > san.ext") &&
         run("openssl x509 -req -in server.csr -CA ca.pem -CAkey ca.key -CAcreateserial -out server.pem -days 1 -extfile san.ext") &&
         run("openssl req -newkey rsa:2048 -nodes -keyout client.key -out client.csr -subj /CN=client1/O=acme") &&
         run("openssl x509 -req -in client.csr -CA ca.pem -CAkey ca.key -CAcreateserial -out client.pem -days 1");
}
}  // namespace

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
