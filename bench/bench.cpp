// rstratix-bench — throughput / latency benchmarks against an RStratix node.
//
// By default it starts an in-process node on ephemeral ports (so numbers include the
// full network stack over loopback). Use --server host:port to target a remote node.
#include <algorithm>
#include <iostream>
#include <fstream>
#include <numeric>

#include <boost/asio.hpp>

#include "rstratix/auth/auth.hpp"
#include "rstratix/broker/broker.hpp"
#include "rstratix/client/client.hpp"
#include "rstratix/common/clock.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/net/protocol.hpp"
#include "rstratix/net/tcp_server.hpp"

using namespace rstratix;
namespace asio = boost::asio;
using clk = std::chrono::steady_clock;

// Kernel micro-benchmarks (no node needed): --only=crc, --only=compute.
int bench_crc(int argc, char** argv);      // bench/bench_crc.cpp
int bench_compute(int argc, char** argv);  // bench/bench_compute.cpp

namespace {

struct Opts {
  std::string server;
  std::size_t msgs = 200'000, size = 128, batch = 500, producers = 1;
  std::string fsync = "interval", only, data_dir = "./rstratix-bench-data";  // real disk: /tmp is often tmpfs, where fsync is free;
  std::size_t connections = 10'000;
  int server_pid = 0;
  unsigned io_threads = 0, partitions = 1;
};

std::unique_ptr<client::Client> connect(const std::string& host, std::uint16_t port) {
  client::Options o;
  o.host = host;
  o.port = port;
  auto c = client::Client::connect(o);
  if (!c) {
    std::cerr << "connect failed: " << c.error().message << "\n";
    std::exit(1);
  }
  return std::move(*c);
}

void report(const char* name, std::size_t n, std::size_t size, clk::duration d) {
  double s = std::chrono::duration<double>(d).count();
  std::printf("%-34s %12.0f msg/s %10.1f MB/s   (%zu msgs x %zu B in %.2fs)\n", name, n / s, n * size / s / 1e6, n, size, s);
}

void latency(const char* name, std::vector<double>& us) {
  std::sort(us.begin(), us.end());
  auto pct = [&](double p) { return us[std::min(us.size() - 1, static_cast<std::size_t>(p * us.size()))]; };
  std::printf("%-34s p50 %7.1f us  p99 %7.1f us  p99.9 %7.1f us  max %7.1f us\n", name, pct(0.5), pct(0.99), pct(0.999), us.back());
}

}  // namespace

int main(int argc, char** argv) {
  Opts o;
  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    auto v = [&] { return a.substr(a.find('=') + 1); };
    if (a.starts_with("--server=")) o.server = v();
    else if (a.starts_with("--msgs=")) o.msgs = std::stoull(v());
    else if (a.starts_with("--size=")) o.size = std::stoull(v());
    else if (a.starts_with("--batch=")) o.batch = std::stoull(v());
    else if (a.starts_with("--producers=")) o.producers = std::stoull(v());
    else if (a.starts_with("--fsync=")) o.fsync = v();
    else if (a.starts_with("--only=")) o.only = v();
    else if (a.starts_with("--data-dir=")) o.data_dir = v();
    else if (a.starts_with("--connections=")) o.connections = std::stoull(v());
    else if (a.starts_with("--server-pid=")) o.server_pid = std::stoi(v());
    else if (a.starts_with("--io-threads=")) o.io_threads = static_cast<unsigned>(std::stoul(v()));
    else if (a.starts_with("--partitions=")) o.partitions = static_cast<unsigned>(std::stoul(v()));
    else {
      std::cout << "usage: rstratix-bench [--server=host:port] [--msgs=N] [--size=B] [--batch=N]\n"
                   "                      [--producers=N] [--fsync=always|interval|never] [--only=core|stream|queue|latency|durable|connections|crc|compute]\n";
      return a == "--help" ? 0 : 2;
    }
  }
  if (o.only == "crc") return bench_crc(argc, argv);
  if (o.only == "compute") return bench_compute(argc, argv);
  log::set_level(log::Level::warn);
  log::set_audit(false);
  std::string host = "127.0.0.1";
  std::uint16_t port = 0;
  std::unique_ptr<Broker> broker;
  std::unique_ptr<auth::AuthProvider> auth;
  asio::io_context io;
  std::unique_ptr<net::TcpServer> tcp;
  std::vector<std::thread> threads;
  if (o.server.empty()) {
    std::filesystem::remove_all(o.data_dir);
    Config c;
    c.data_dir = o.data_dir;
    c.set("fsync", o.fsync);
    c.max_pending_bytes = 0;
    broker = std::make_unique<Broker>(c);
    broker->start();
    auth::register_builtin_auth_providers();
    auth = auth::AuthProviders::instance().create("none");
    tcp = std::make_unique<net::TcpServer>(io, *broker, *auth);
    tcp->start("127.0.0.1", 0);
    port = tcp->port();
    auto nio = o.io_threads ? o.io_threads : std::max(2u, std::thread::hardware_concurrency() / 2);
    for (unsigned i = 0; i < nio; ++i) threads.emplace_back([&] { io.run(); });
    std::printf("in-process node, fsync=%s, %zu threads, data in %s\n", o.fsync.c_str(), threads.size(), o.data_dir.c_str());
  } else {
    auto colon = o.server.rfind(':');
    host = o.server.substr(0, colon);
    port = static_cast<std::uint16_t>(std::stoi(o.server.substr(colon + 1)));
  }
  if (o.only == "connections") {
    // Memory cost of idle connections: N real sessions (CONNECT + PING), server RSS before/after.
    auto rss = [&] {
      std::ifstream in(o.server_pid ? std::format("/proc/{}/status", o.server_pid) : std::string("/proc/self/status"));
      for (std::string line; std::getline(in, line);)
        if (line.starts_with("VmRSS:")) return std::stoull(line.substr(6)) * 1024;
      return 0ull;
    };
    auto before = rss();
    asio::io_context cio;
    std::vector<std::unique_ptr<asio::ip::tcp::socket>> socks;
    socks.reserve(o.connections);
    std::string hello;
    proto::append_frame(hello, proto::Op::CONNECT, 1, R"({"client_id":"bench"})");
    proto::append_frame(hello, proto::Op::PING, 2, "");
    auto t0 = clk::now();
    for (std::size_t i = 0; i < o.connections; ++i) {
      auto sk = std::make_unique<asio::ip::tcp::socket>(cio);
      boost::system::error_code ec;
      sk->connect({asio::ip::make_address(host), port}, ec);
      if (ec) {
        std::cerr << "stopped at " << i << " connections: " << ec.message() << "\n";
        break;
      }
      asio::write(*sk, asio::buffer(hello), ec);
      socks.push_back(std::move(sk));
    }
    std::size_t ready = 0;
    for (auto& sk : socks) {  // wait for CONNECT reply + PONG so every session is fully set up
      std::string in;
      char buf[1024];
      boost::system::error_code ec;
      int frames = 0;
      while (frames < 2 && !ec) {
        in.append(buf, sk->read_some(asio::buffer(buf), ec));
        proto::FrameView f;
        std::size_t off = 0, used;
        frames = 0;
        while ((used = proto::parse_frame(std::string_view(in).substr(off), f))) off += used, ++frames;
      }
      ready += frames >= 2;
    }
    auto took = std::chrono::duration<double>(clk::now() - t0).count();
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    auto after = rss();
    auto per = socks.empty() ? 0.0 : static_cast<double>(after - before) / static_cast<double>(socks.size());
    std::printf("%zu idle connections (%zu fully established) in %.2fs: server RSS %.1f MiB -> %.1f MiB = %.0f bytes/connection%s\n",
                socks.size(), ready, took, before / 1048576.0, after / 1048576.0, per, o.server_pid ? "" : " (in-process: includes client sockets)");
    return 0;
  }
  auto admin = connect(host, port);
  std::string payload(o.size, 'x');
  auto want = [&](const char* k) { return o.only.empty() || o.only == k; };

  if (want("core")) {  // fire-and-forget pub/sub fan-out to one subscriber
    auto sub = connect(host, port);
    std::atomic<std::size_t> got{0};
    (void)sub->subscribe("bench.core", [&](Message) { ++got; });
    (void)sub->flush();
    std::vector<std::unique_ptr<client::Client>> pubs;
    for (std::size_t p = 0; p < o.producers; ++p) pubs.push_back(connect(host, port));
    auto t0 = clk::now();
    std::vector<std::thread> ts;
    for (auto& pc : pubs)
      ts.emplace_back([&, c = pc.get()] {
        Message m;
        m.subject = "bench.core";
        m.payload = payload;
        for (std::size_t i = 0; i < o.msgs / o.producers; ++i) (void)c->publish_async(m);
        (void)c->flush();
      });
    for (auto& t : ts) t.join();
    auto pub_done = clk::now();
    auto total = (o.msgs / o.producers) * o.producers;
    while (got < total && clk::now() - pub_done < std::chrono::seconds(30)) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    report("core pub (at-most-once)", total, o.size, pub_done - t0);
    report("core pub->sub end-to-end", got.load(), o.size, clk::now() - t0);
  }
  if (want("stream")) {  // durable batched appends, then replay
    (void)admin->admin({{"op", "stream.create"}, {"config", {{"name", "bench"}, {"partitions", 4}, {"dedup_window_ms", 0}}}});
    std::vector<Message> batch(o.batch);
    for (auto& m : batch) m.payload = payload;
    auto t0 = clk::now();
    std::size_t sent = 0;
    while (sent < o.msgs) {
      auto r = admin->publish_batch("bench", batch);
      if (!r) {
        std::cerr << r.error().message << "\n";
        return 1;
      }
      sent += batch.size();
    }
    report("stream publish (acked batches)", sent, o.size, clk::now() - t0);
    t0 = clk::now();
    std::size_t read = 0;
    for (std::uint32_t p = 0; p < 4; ++p)
      for (std::uint64_t off = 0;;) {
        auto r = admin->fetch("bench", p, off, 10'000, 16 << 20);
        if (!r || r->empty()) break;
        read += r->size();
        off = r->back().offset + 1;
      }
    report("stream replay (fetch)", read, o.size, clk::now() - t0);
  }
  if (want("queue")) {  // durable work queue: publish then consume with acks
    (void)admin->admin({{"op", "queue.create"}, {"config", {{"name", "bench-q"}}}});
    auto n = std::min<std::size_t>(o.msgs, 100'000);
    Message m;
    m.payload = payload;
    auto t0 = clk::now();
    for (std::size_t i = 0; i < n; ++i) (void)admin->publish_queue("bench-q", m);
    report("queue publish (acked, sync)", n, o.size, clk::now() - t0);
    auto cons = connect(host, port);
    std::atomic<std::size_t> got{0};
    auto* cp = cons.get();
    t0 = clk::now();
    (void)cons->consume("bench-q", 1000, [&, cp](client::Delivery d) {
      (void)cp->ack("bench-q", d.tag);
      ++got;
    });
    while (got < n && clk::now() - t0 < std::chrono::seconds(60)) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    report("queue consume + ack (prefetch 1000)", got.load(), o.size, clk::now() - t0);
  }
  if (want("latency")) {  // request/reply round trip
    auto responder = connect(host, port);
    auto* rp = responder.get();
    (void)responder->subscribe("bench.echo", [rp](Message m) {
      Message r;
      r.subject = m.reply_to;
      r.payload = std::move(m.payload);
      (void)rp->publish_async(std::move(r));
    });
    (void)responder->flush();
    std::vector<double> us;
    for (int i = 0; i < 20'000; ++i) {
      auto t0 = clk::now();
      if (!admin->request("bench.echo", payload, std::chrono::seconds(2))) continue;
      us.push_back(std::chrono::duration<double, std::micro>(clk::now() - t0).count());
    }
    if (!us.empty()) latency("request/reply round trip", us);
    std::vector<double> pub_us;
    Message m;
    m.subject = "bench.lat";
    m.payload = payload;
    (void)admin->admin({{"op", "stream.create"}, {"config", {{"name", "lat"}, {"subjects", {"bench.lat"}}}}});
    for (int i = 0; i < 20'000; ++i) {
      auto t0 = clk::now();
      (void)admin->publish(m);
      pub_us.push_back(std::chrono::duration<double, std::micro>(clk::now() - t0).count());
    }
    latency("persisted publish ack", pub_us);
  }

  if (o.only == "durable") {
    // Durable publishing (run with --fsync=always): N producers each wait for every ack,
    // while an unrelated connection measures PING round trips. A rising ping latency means
    // disk syncs are stalling network threads that other clients share.
    (void)admin->admin({{"op", "stream.create"},
                        {"config", {{"name", "durable"}, {"subjects", {"bench.durable"}}, {"partitions", o.partitions}, {"dedup_window_ms", 0}}}});
    std::atomic<bool> done{false};
    std::vector<double> ping_us;
    auto pinger = connect(host, port);
    std::thread pt([&] {
      while (!done) {
        auto t0 = clk::now();
        if (pinger->flush()) ping_us.push_back(std::chrono::duration<double, std::micro>(clk::now() - t0).count());
        std::this_thread::sleep_for(std::chrono::microseconds(200));
      }
    });
    std::vector<std::unique_ptr<client::Client>> pubs;
    for (std::size_t p = 0; p < o.producers; ++p) pubs.push_back(connect(host, port));
    std::vector<std::vector<double>> per(o.producers);
    std::atomic<std::size_t> errors{0};
    auto each = std::max<std::size_t>(1, o.msgs / o.producers);
    auto t0 = clk::now();
    std::vector<std::thread> ts;
    for (std::size_t p = 0; p < o.producers; ++p)
      ts.emplace_back([&, p] {
        Message m;
        m.subject = "bench.durable";
        m.payload = payload;
        per[p].reserve(each);
        for (std::size_t i = 0; i < each; ++i) {
          auto a0 = clk::now();
          if (!pubs[p]->publish(m)) ++errors;
          per[p].push_back(std::chrono::duration<double, std::micro>(clk::now() - a0).count());
        }
      });
    for (auto& t : ts) t.join();
    auto secs = std::chrono::duration<double>(clk::now() - t0).count();
    done = true;
    pt.join();
    std::vector<double> all;
    for (auto& v : per) all.insert(all.end(), v.begin(), v.end());
    std::printf("durable publish: fsync=%s producers=%zu partitions=%u io_threads=%zu: %zu msgs in %.2fs = %.0f msg/s, %zu errors\n",
                o.fsync.c_str(), o.producers, o.partitions, threads.size(), all.size(), secs, all.size() / secs, errors.load());
    latency("publish ack (per producer, waits for durability)", all);
    if (!ping_us.empty()) latency("PING on an unrelated connection during the load", ping_us);
  }

  admin.reset();
  if (tcp) {
    tcp->stop();
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    io.stop();
    for (auto& t : threads) t.join();
    tcp.reset();
    broker->stop();
  }
  return 0;
}
