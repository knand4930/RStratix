// The binary protocol over QUIC, and publishing with UDP datagrams.
#include <array>
#include <fstream>
#include <netinet/in.h>
#include <set>
#include <sys/socket.h>
#include <unistd.h>

#include "fixture.hpp"
#include "pki.hpp"
#include "rstratix/client/udp_publisher.hpp"
#include "rstratix/net/udp_server.hpp"
#include "trio_fixture.hpp"

using namespace rstratix;
using namespace std::chrono_literals;

namespace {
struct Server : TestServer {
  explicit Server(const std::function<void(net::TcpServer&)>& setup, std::function<void(Config&)> tweak = {}) : TestServer(std::move(tweak)) {
    tcp->stop();
    setup(*tcp);
    tcp->start("127.0.0.1", 0);
  }
};
net::QuicServerOptions quic_opts(const std::filesystem::path& d) {
  net::QuicServerOptions q;
  q.cert = (d / "server.pem").string();
  q.key = (d / "server.key").string();
  return q;
}
client::Options quic_client(const std::filesystem::path& d, std::uint16_t port) {
  client::Options o;
  o.host = "localhost";
  o.port = port;
  o.quic = true;
  o.tls_ca = (d / "ca.pem").string();
  return o;
}
void make_stream(Broker& b, const std::string& name) {
  StreamConfig c;
  c.name = name;
  REQUIRE_OK(b.create_stream(c));
}
Message text(std::string p) {
  Message m;
  m.subject = "t.x";
  m.payload = std::move(p);
  return m;
}
bool skip(const std::filesystem::path& d) {
  if (net::quic::supported() && make_pki(d)) return false;
  std::cout << "        (skipped: no QUIC in this OpenSSL, or no openssl CLI)\n";
  return true;
}
}  // namespace

TEST("quic/streams, queues, subscriptions, large and many messages") {
  rtest::TempDir pki;
  if (skip(pki.path)) return;
  Server srv([&](net::TcpServer& t) { t.set_quic(quic_opts(pki.path)); });
  make_stream(*srv.broker, "s");
  auto c = REQUIRE_OK(client::Client::connect(quic_client(pki.path, srv.tcp->quic_port())));
  CHECK_EQ(boost::json::value_to<std::string>(c->server_info().at("transport")), "quic");
  // pushes
  std::atomic<int> got{0};
  REQUIRE_OK(c->subscribe("t.>", [&](Message) { ++got; }));
  for (int i = 0; i < 100; ++i) REQUIRE_OK(c->publish(text("hello")));
  CHECK(rtest::eventually([&] { return got == 100; }));
  // more than the flow-control windows, both ways
  std::string big(6 << 20, 'b');
  for (std::size_t i = 0; i < big.size(); i += 4096) big[i] = static_cast<char>('a' + i / 4096 % 26);
  REQUIRE_OK(c->publish_stream("s", text(big)));
  auto back = REQUIRE_OK(c->fetch("s", 0, 0, 10, 32 << 20));
  CHECK(back.size() == 1 && back[0].payload == big);
  // pipelined batches from several connections
  std::vector<std::thread> ts;
  std::atomic<int> ok{0};
  for (int k = 0; k < 4; ++k)
    ts.emplace_back([&] {
      auto p = client::Client::connect(quic_client(pki.path, srv.tcp->quic_port()));
      if (!p) return;
      auto prod = (*p)->stream_producer("s", 100, 4);
      std::vector<std::future<Result<client::Client::StreamProducer::Ack>>> fs;
      for (int i = 0; i < 2000; ++i) fs.push_back(prod->publish(text(std::string(100, 'x'))));
      for (auto& f : fs) ok += f.get().has_value();
    });
  for (auto& t : ts) t.join();
  CHECK_EQ(ok.load(), 8000);
  CHECK_EQ(srv.broker->stream("s")->end_offset(0), 8001u);
  // the server goes away: pending and later requests fail, nothing hangs
  srv.tcp->stop();
  CHECK(rtest::eventually([&] { return !c->connected(); }, 5s));
  CHECK(!c->flush());
}

TEST("quic/certificates are verified, client certificates identify, allowlist applies") {
  rtest::TempDir pki;
  if (skip(pki.path)) return;
  auto p = [&](const char* f) { return (pki.path / f).string(); };
  auto authfile = pki.path / "auth.json";
  std::ofstream(authfile) << R"({"roles":{"svc":{"publish":["secure.>"]}},
      "users":[{"name":"cert-user","tls_subject":"O=acme,CN=client1","roles":["svc"]}]})";
  Server srv([&](net::TcpServer& t) {
    auto q = quic_opts(pki.path);
    q.ca = p("ca.pem");
    q.verify_client = true;
    t.set_quic(q);
  }, [&](Config& c) { c.auth_file = authfile.string(); });
  auto o = quic_client(pki.path, srv.tcp->quic_port());
  o.connect_timeout = 1500ms;
  CHECK(!client::Client::connect(o));  // no client certificate
  o.tls_cert = p("client.pem");
  o.tls_key = p("client.key");
  auto untrusting = o;
  untrusting.tls_ca = "";
  CHECK(!client::Client::connect(untrusting));  // the test CA is not a system CA
  auto wrong = o;
  wrong.host = "127.0.0.2";
  CHECK(!client::Client::connect(wrong));  // not in the certificate (and not listening)
  auto c = REQUIRE_OK(client::Client::connect(o));
  CHECK_EQ(boost::json::value_to<std::string>(c->server_info().at("principal")), "cert-user");
  auto m = text("x");
  m.subject = "secure.a";
  REQUIRE_OK(c->publish(m));
  m.subject = "other.a";
  CHECK(!c->publish(m));
  srv.tcp->set_allowlist({"10.0.0.0/8"});
  CHECK(!client::Client::connect(o));
}

TEST("udp/publish, answers, repeats stored once") {
  Server srv([&](net::TcpServer& t) { t.set_udp(0); });
  make_stream(*srv.broker, "s");
  QueueConfig q;
  q.name = "q";
  REQUIRE_OK(srv.broker->create_queue(q));
  client::UdpOptions o;
  o.port = srv.tcp->udp_port();
  auto u = REQUIRE_OK(client::UdpPublisher::open(o));
  REQUIRE_OK(u->ping());
  std::atomic<int> got{0};
  auto c = srv.client();
  REQUIRE_OK(c->subscribe("t.>", [&](Message) { ++got; }));
  REQUIRE_OK(u->publish(text("fire and forget")));
  CHECK(rtest::eventually([&] { return got == 1; }));
  auto m = text("x");
  m.msg_id = "id-1";
  auto a = REQUIRE_OK(u->publish_stream("s", m));
  CHECK(!a.streams.at(0).duplicate);
  CHECK(REQUIRE_OK(u->publish_stream("s", m)).streams.at(0).duplicate);  // what a repeat after a lost answer does
  REQUIRE_OK(u->publish_stream("s", text(std::string(60'000, 'y'))));    // a fragmented datagram
  CHECK_EQ(srv.broker->stream("s")->end_offset(0), 2u);
  REQUIRE_OK(u->publish_queue("q", text("job")));
  CHECK_EQ(srv.broker->queue("q")->depth(), 1u);
  REQUIRE_OK(c->admin({{"op", "exchange.declare"}, {"config", {{"name", "ex"}, {"type", "direct"}}}}));
  REQUIRE_OK(c->admin({{"op", "bind"}, {"exchange", "ex"}, {"binding", {{"destination", "q"}, {"key", "t.x"}}}}));
  CHECK_EQ(REQUIRE_OK(u->publish_exchange("ex", text("routed"))).queued.size(), 1u);
  CHECK_EQ(srv.broker->queue("q")->depth(), 2u);
  auto unknown = u->publish_exchange("nope", text("x"));
  CHECK(!unknown && unknown.error().code == Errc::not_found);
  auto none = u->publish_stream("nope", text("x"));
  CHECK(!none && none.error().code == Errc::not_found);
  CHECK(!u->publish_stream("s", text(std::string(70'000, 'z'))));
  // nobody there: an error after the repeats, not a hang
  srv.tcp->stop();
  client::UdpOptions gone = o;
  gone.first_timeout = 10ms;
  gone.attempts = 3;
  auto g = REQUIRE_OK(client::UdpPublisher::open(gone));
  auto r = g->publish_stream("s", text("x"));
  CHECK(!r && r.error().message.starts_with("outcome unknown"));
  CHECK_EQ(g->repeats(), 2u);
}

TEST("transports/an exchange with replicated targets is reached the same way over TCP, QUIC and UDP") {
  rtest::TempDir pki;
  bool quic = !skip(pki.path);
  boost::asio::io_context io;
  std::array<int, 6> ports{};  // UDP 0-2, QUIC 3-5
  {
    std::vector<boost::asio::ip::udp::socket> held;
    for (auto& p : ports) p = held.emplace_back(io, boost::asio::ip::udp::endpoint(boost::asio::ip::make_address("127.0.0.1"), 0)).local_endpoint().port();
  }
  trio::Trio t(10'000, [&](Config& c, int i) {
    if (i >= 3) return;
    c.udp_port = static_cast<std::uint16_t>(ports[i]);
    if (!quic) return;
    c.quic_port = static_cast<std::uint16_t>(ports[3 + i]);
    c.listeners["broker"].tls = false;
    c.tls_cert = (pki.path / "server.pem").string();
    c.tls_key = (pki.path / "server.key").string();
  });
  auto c = t.client();
  REQUIRE_OK(c->admin({{"op", "queue.create"}, {"config", {{"name", "q"}, {"replicas", 3}, {"dedup_window_ms", 60'000}}}}));
  std::multiset<std::string> want;
  for (int i = 0; i < 3; ++i) {
    CHECK(rtest::eventually([&] { return t.rt[i]->broker().queue("q") != nullptr; }));
    auto d = t.direct(i);
    REQUIRE_OK(d->admin({{"op", "exchange.declare"}, {"config", {{"name", "ex"}, {"type", "direct"}}}}));
    REQUIRE_OK(d->admin({{"op", "bind"}, {"exchange", "ex"}, {"binding", {{"destination", "q"}, {"key", "t.x"}}}}));
    auto add = [&](const char* how, auto& via) {  // to a node that mostly does not lead the queue
      auto id = std::format("{}-{}", how, i);
      auto m = text(id);
      m.msg_id = id;
      CHECK_EQ(REQUIRE_OK(via.publish_exchange("ex", m)).queued.size(), 1u);
      REQUIRE_OK(via.publish_exchange("ex", m));  // sent again: stored once
      want.insert(id);
    };
    add("tcp", *d);
    client::UdpOptions o;
    o.port = static_cast<std::uint16_t>(ports[i]);
    add("udp", *REQUIRE_OK(client::UdpPublisher::open(o)));
    if (quic) add("quic", *REQUIRE_OK(client::Client::connect(quic_client(pki.path, static_cast<std::uint16_t>(ports[3 + i])))));
  }
  for (int i = 0; i < 3; ++i)
    CHECK(rtest::eventually([&] {
      std::multiset<std::string> have;
      for (auto& m : t.rt[i]->broker().queue("q")->export_state().second) have.insert(m.payload);
      return have == want;
    }));
}

TEST("udp/garbage is ignored, answers are small, permissions and allowlist hold") {
  rtest::TempDir d;
  auto authfile = d.path / "auth.json";
  std::ofstream(authfile) << R"({"roles":{},"users":[{"name":"u","password":"p","roles":[]}]})";
  Server srv([&](net::TcpServer& t) { t.set_udp(0); }, [&](Config& c) { c.auth_file = authfile.string(); });
  make_stream(*srv.broker, "s");
  int fd = ::socket(AF_INET, SOCK_DGRAM, 0);
  sockaddr_in to{};
  to.sin_family = AF_INET;
  to.sin_port = htons(srv.tcp->udp_port());
  to.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  CHECK(::connect(fd, reinterpret_cast<sockaddr*>(&to), sizeof to) == 0);
  timeval tv{0, 200'000};
  ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
  std::string head(net::kUdpMagic);
  Writer(head).str("");
  for (auto& bad : {std::string("x"), std::string(net::kUdpMagic), head + std::string("\xff\xff\xff\xff\x0a", 5), head + std::string(8, '\0')})
    (void)!::send(fd, bad.data(), bad.size(), 0);
  // 200 pings in one datagram: at most three times its size comes back
  std::string many = head;
  for (int i = 1; i <= 200; ++i) proto::append_frame(many, proto::Op::PING, static_cast<std::uint32_t>(i), {});
  (void)!::send(fd, many.data(), many.size(), 0);
  std::size_t back = 0;
  char buf[2048];
  for (ssize_t n; (n = ::recv(fd, buf, sizeof buf, 0)) > 0;) back += static_cast<std::size_t>(n);
  CHECK(back > 0 && back <= 3 * many.size());
  ::close(fd);
  client::UdpOptions o;
  o.port = srv.tcp->udp_port();
  auto u = REQUIRE_OK(client::UdpPublisher::open(o));
  auto r = u->publish_stream("s", text("x"));
  CHECK(!r && r.error().code == Errc::unauthenticated);
  CHECK_EQ(srv.broker->stream("s")->end_offset(0), 0u);
  srv.tcp->set_allowlist({"10.0.0.0/8"});
  o.first_timeout = 20ms;
  o.attempts = 2;
  CHECK(!REQUIRE_OK(client::UdpPublisher::open(o))->ping());
}
