// Fault-tolerance tests: process crashes (SIGKILL), hostile/garbage clients, slow
// consumers, consumer death, and on-disk corruption.
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <fstream>

#include "fixture.hpp"
#include "rstratix/common/bytes.hpp"
#include "rstratix/net/protocol.hpp"

using namespace rstratix;
using namespace std::chrono_literals;
namespace json = boost::json;

namespace {

Message msg(std::string subject, std::string payload) {
  Message m;
  m.subject = std::move(subject);
  m.payload = std::move(payload);
  return m;
}

// Raw protocol socket for misbehaving-client tests.
struct RawConn {
  asio::io_context io;
  asio::ip::tcp::socket s{io};
  explicit RawConn(std::uint16_t port) { s.connect({asio::ip::make_address("127.0.0.1"), port}); }
  void send(proto::Op op, std::uint32_t corr, std::string_view body) {
    std::string f;
    proto::append_frame(f, op, corr, body);
    asio::write(s, asio::buffer(f));
  }
  void send_raw(std::string_view bytes) { asio::write(s, asio::buffer(bytes)); }
  // true if the server closed the connection within `timeout`
  bool closed_by_peer(std::chrono::milliseconds timeout = 3s) {
    s.non_blocking(true);
    auto end = std::chrono::steady_clock::now() + timeout;
    char buf[65536];
    while (std::chrono::steady_clock::now() < end) {
      boost::system::error_code ec;
      s.read_some(asio::buffer(buf), ec);
      if (ec == asio::error::eof || ec == asio::error::connection_reset) return true;
      if (ec && ec != asio::error::would_block) return true;
      std::this_thread::sleep_for(5ms);
    }
    return false;
  }
};

}  // namespace

TEST("fault/SIGKILL mid-write loses no acknowledged message (fsync=always)") {
  rtest::TempDir d;
  int fds[2];
  CHECK(::pipe(fds) == 0);
  pid_t pid = ::fork();
  if (pid == 0) {  // child: write as fast as possible, report each durable ack
    ::close(fds[0]);
    Config c;
    c.data_dir = d.str();
    c.fsync = FsyncPolicy::always;
    Broker b(c);
    StreamConfig sc;
    sc.name = "ledger";
    (void)b.create_stream(sc);
    QueueConfig qc;
    qc.name = "jobs";
    (void)b.create_queue(qc);
    for (std::uint32_t i = 0;; ++i) {
      auto a = b.publish_stream("ledger", msg("ledger", std::to_string(i)), std::nullopt);
      auto q = b.publish_queue("jobs", msg("jobs", std::to_string(i)));
      if (!a || !q) ::_exit(3);
      if (::write(fds[1], &i, sizeof i) != sizeof i) ::_exit(4);
    }
  }
  ::close(fds[1]);
  std::uint32_t last = 0, v;
  auto start = std::chrono::steady_clock::now();
  while (std::chrono::steady_clock::now() - start < 400ms && ::read(fds[0], &v, sizeof v) == sizeof v) last = v;
  ::kill(pid, SIGKILL);  // no destructors, no flush, possibly mid-write
  while (::read(fds[0], &v, sizeof v) == sizeof v) last = v;
  ::close(fds[0]);
  int status = 0;
  ::waitpid(pid, &status, 0);
  CHECK(WIFSIGNALED(status));
  CHECK(last > 10);

  Config c;
  c.data_dir = d.str();
  Broker b(c);  // crash recovery
  auto s = b.stream("ledger");
  CHECK(s);
  CHECK(s->end_offset(0) >= last + 1);  // every acknowledged append is present
  auto all = REQUIRE_OK(b.fetch("ledger", 0, 0, 1'000'000, 1u << 30));
  for (std::size_t i = 0; i < all.size(); ++i) CHECK_EQ(all[i].payload, std::to_string(i));
  CHECK(b.queue("jobs")->depth() >= last + 1);
  CHECK(b.verify().at("ok").as_bool());
}

TEST("fault/garbage and oversized frames close only the offending connection") {
  TestServer srv([](Config& c) { c.max_payload = 1 << 20; });
  auto good = srv.client();
  {
    RawConn bad(srv.tcp_port());
    bad.send_raw(std::string("\x02\x00\x00\x00garbage-bytes", 17));  // length < 5
    CHECK(bad.closed_by_peer());
  }
  {
    RawConn big(srv.tcp_port());  // 100 MB frame header vs. 1 MB max_payload
    std::string hdr;
    Writer w(hdr);
    w.fixed<std::uint32_t>(100u << 20);
    big.send_raw(hdr);
    CHECK(big.closed_by_peer());
  }
  {
    RawConn junk(srv.tcp_port());  // valid frame, undecodable body
    junk.send(proto::Op::CONNECT, 1, "{}");
    junk.send(proto::Op::PUB, 2, "\xff\xff\xff");
    CHECK(junk.closed_by_peer());
  }
  REQUIRE_OK(good->publish(msg("still.alive", "yes")));
  CHECK(rtest::eventually([&] { return srv.tcp->connections() == 1; }));
}

TEST("fault/slow consumer is disconnected, publishers unaffected") {
  TestServer srv([](Config& c) { c.max_pending_bytes = 256 * 1024; });
  RawConn slow(srv.tcp_port());
  slow.send(proto::Op::CONNECT, 1, "{}");
  std::string sub;
  Writer w(sub);
  w.str("firehose");
  w.str("");
  w.varint(0);
  w.varint(1);
  slow.send(proto::Op::SUB, 2, sub);
  std::this_thread::sleep_for(50ms);
  // shrink the kernel receive buffer effect by never reading; flood the subject
  auto pub = srv.client();
  std::string payload(16 * 1024, 'x');
  bool disconnected = false;
  for (int i = 0; i < 5000 && !disconnected; ++i) {
    REQUIRE_OK(pub->publish_async(msg("firehose", payload)));
    if (i % 200 == 199) {
      REQUIRE_OK(pub->flush());
      disconnected = srv.tcp->connections() == 1;
    }
  }
  CHECK(rtest::eventually([&] { return srv.tcp->connections() == 1; }));
  REQUIRE_OK(pub->publish(msg("other", "fine")));
}

TEST("fault/slow subscriber holds publishers back instead of being dropped") {
  TestServer srv([](Config& c) {
    c.max_pending_bytes = 256 * 1024;
    c.subscriber_backpressure_ms = 15000;
  });
  RawConn slow(srv.tcp_port());
  slow.send(proto::Op::CONNECT, 1, "{}");
  std::string sub;
  Writer w(sub);
  w.str("firehose");
  w.str("");
  w.varint(0);
  w.varint(1);
  slow.send(proto::Op::SUB, 2, sub);
  std::this_thread::sleep_for(50ms);
  constexpr int kMsgs = 1000;
  constexpr std::size_t kSize = 16 * 1024;
  std::atomic<std::size_t> got{0};
  std::thread reader([&] {
    std::this_thread::sleep_for(500ms);  // stalls long enough to pass max_pending_bytes
    char buf[65536];
    auto end = std::chrono::steady_clock::now() + 30s;
    while (got < kMsgs * kSize && std::chrono::steady_clock::now() < end) {
      boost::system::error_code ec;
      auto n = slow.s.read_some(asio::buffer(buf), ec);
      if (ec) break;
      got += n;
    }
  });
  auto pub = srv.client();
  std::string payload(kSize, 'x');
  for (int i = 0; i < kMsgs; ++i) REQUIRE_OK(pub->publish_async(msg("firehose", payload)));
  REQUIRE_OK(pub->flush());
  reader.join();
  CHECK(got >= kMsgs * kSize);              // every message reached the slow subscriber
  CHECK(srv.tcp->connections() == 2);       // and it was not disconnected
}

TEST("fault/consumer death returns in-flight work to other consumers") {
  TestServer srv;
  auto admin = srv.client();
  REQUIRE_OK(admin->admin({{"op", "queue.create"}, {"config", {{"name", "critical"}, {"ack_wait_ms", 60000}}}}));
  for (int i = 0; i < 5; ++i) REQUIRE_OK(admin->publish_queue("critical", msg("", std::to_string(i))));
  {
    auto dying = srv.client();
    std::atomic<int> held{0};
    REQUIRE_OK(dying->consume("critical", 100, [&](client::Delivery) { ++held; }));  // never acks
    CHECK(rtest::eventually([&] { return held == 5; }));
    dying->close();  // abrupt disconnect
  }
  auto survivor = srv.client();
  std::atomic<int> done{0};
  auto* sp = survivor.get();
  REQUIRE_OK(survivor->consume("critical", 100, [&, sp](client::Delivery d) {
    CHECK(d.redelivered);
    (void)sp->ack("critical", d.tag);
    ++done;
  }));
  CHECK(rtest::eventually([&] { return done == 5; }));  // long before ack_wait (60s)
}

TEST("fault/on-disk corruption is detected by verify and repaired on restart") {
  rtest::TempDir d;
  Config c;
  c.data_dir = d.str();
  c.fsync = FsyncPolicy::always;
  {
    Broker b(c);
    StreamConfig sc;
    sc.name = "audit";
    REQUIRE_OK(b.create_stream(sc));
    for (int i = 0; i < 50; ++i) REQUIRE_OK(b.publish_stream("audit", msg("audit", std::string(100, 'a')), 0));
    b.stop();
  }
  std::filesystem::path seg;
  for (auto& e : std::filesystem::recursive_directory_iterator(d.path / "streams"))
    if (e.path().extension() == ".log") seg = e.path();
  {
    std::fstream f(seg, std::ios::in | std::ios::out | std::ios::binary);
    f.seekp(static_cast<std::streamoff>(std::filesystem::file_size(seg) / 2));
    f.put('\x7f');
  }
  Broker b(c);  // recovery truncates at the first bad record (active segment)
  auto end = b.stream("audit")->end_offset(0);
  CHECK(end > 10 && end < 50);
  CHECK(b.verify().at("ok").as_bool());
  REQUIRE_OK(b.publish_stream("audit", msg("audit", "after-repair"), 0));
}
