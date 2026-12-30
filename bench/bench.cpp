// rstratix-bench — throughput / latency benchmarks against an RStratix node.
//
// By default it starts an in-process node on ephemeral ports (so numbers include the
// full network stack over loopback). Use --server host:port to target a remote node.
#include <algorithm>
#include <iostream>
#include <memory>
#include <format>
#include <fstream>
#include <numeric>
#include <random>

#include <netinet/in.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <unistd.h>

#include <boost/asio.hpp>
#include <boost/version.hpp>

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
  std::string compression;  // of the stream: "" = as the node is set
  bool json = false;        // events with ids, times and numbers that differ, instead of one text
  std::size_t connections = 10'000;
  int server_pid = 0;
  // --only=connections
  std::string servers, server_pids, source_ips, hold_until_file, label;
  std::size_t inflight = 2000, mem_guard_mb = 2048, connect_timeout_ms = 30'000;
  double hold_sec = 5, active_sec = 3;
  unsigned client_threads = 4;
  unsigned io_threads = 0, partitions = 1;
};

// An event as a web shop would write it, about 400 bytes.
std::string event(std::uint64_t i) {
  std::mt19937_64 r(i);
  auto hex = [&] { return std::format("{:08x}-{:04x}-4{:03x}-a{:03x}-{:012x}", r() & 0xffffffff, r() & 0xffff, r() & 0xfff, r() & 0xfff, r() & 0xffffffffffff); };
  std::string items;
  for (auto n = r() % 4 + 1; n; --n) items += std::format(R"({}{{"sku":"SKU-{:06}","quantity":{},"unit_price":{}.{:02},"currency":"EUR"}})", items.empty() ? "" : ",", r() % 100000, r() % 5 + 1, r() % 200, r() % 100);
  return std::format(R"({{"event_id":"{}","type":"order.created","occurred_at":"2026-12-30T{:02}:{:02}:{:02}.{:03}Z","customer":{{"id":{},"email":"user{}@example.com","country":"DE"}},"items":[{}],"status":"pending"}})",
                     hex(), r() % 24, r() % 60, r() % 60, r() % 1000, r() % 10000000, r() % 1000000, items);
}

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

// ---- --only=connections: idle-connection capacity (memory, accept rate, CPU, active-client latency)

std::vector<std::string> split_list(const std::string& s) {
  std::vector<std::string> out;
  std::size_t b = 0;
  while (b <= s.size()) {
    auto e = s.find(',', b);
    if (e == std::string::npos) e = s.size();
    if (e > b) out.push_back(s.substr(b, e - b));
    b = e + 1;
  }
  return out;
}

// "127.0.0.2-127.0.0.40,127.0.1.1" -> every address in the ranges / list.
std::vector<asio::ip::address_v4> parse_source_ips(const std::string& s) {
  std::vector<asio::ip::address_v4> out;
  for (auto& item : split_list(s)) {
    auto dash = item.find('-');
    auto lo = asio::ip::make_address_v4(item.substr(0, dash)).to_uint();
    auto hi = dash == std::string::npos ? lo : asio::ip::make_address_v4(item.substr(dash + 1)).to_uint();
    for (auto a = lo; a <= hi; ++a) out.push_back(asio::ip::address_v4(a));
  }
  return out;
}

std::uint64_t meminfo_kb(std::string_view key) {
  std::ifstream in("/proc/meminfo");
  for (std::string line; std::getline(in, line);)
    if (line.starts_with(key) && line.size() > key.size() && line[key.size()] == ':') return std::stoull(line.substr(key.size() + 1));
  return 0;
}

std::uint64_t proc_rss(int pid) {
  std::ifstream in(pid ? std::format("/proc/{}/status", pid) : std::string("/proc/self/status"));
  for (std::string line; std::getline(in, line);)
    if (line.starts_with("VmRSS:")) return std::stoull(line.substr(6)) * 1024;
  return 0;
}

std::uint64_t proc_cpu_ticks(int pid) {  // utime + stime
  std::ifstream in(pid ? std::format("/proc/{}/stat", pid) : std::string("/proc/self/stat"));
  std::string s((std::istreambuf_iterator<char>(in)), {});
  auto p = s.rfind(')');
  if (p == std::string::npos) return 0;
  std::istringstream f(s.substr(p + 2));  // field 3 (state) onwards
  std::string tok;
  std::uint64_t ut = 0, st = 0;
  for (int field = 3; f >> tok; ++field) {
    if (field == 14) ut = std::stoull(tok);
    if (field == 15) {
      st = std::stoull(tok);
      break;
    }
  }
  return ut + st;
}

std::uint64_t vmstat(std::string_view key) {  // e.g. pswpout: pages swapped out since boot
  std::ifstream in("/proc/vmstat");
  std::string k;
  std::uint64_t v = 0;
  while (in >> k >> v)
    if (k == key) return v;
  return 0;
}

std::uint64_t sockstat_tcp_mem_pages() {
  std::ifstream in("/proc/net/sockstat");
  for (std::string line; std::getline(in, line);)
    if (line.starts_with("TCP:")) {
      auto p = line.find(" mem ");
      if (p != std::string::npos) return std::stoull(line.substr(p + 5));
    }
  return 0;
}

struct Pcts {
  double p50 = 0, p95 = 0, p99 = 0, max = 0;
  std::size_t n = 0;
};
Pcts pcts(std::vector<double> v) {
  Pcts r;
  if (v.empty()) return r;
  std::sort(v.begin(), v.end());
  auto at = [&](double p) { return v[std::min(v.size() - 1, static_cast<std::size_t>(p * static_cast<double>(v.size())))]; };
  r.p50 = at(0.5), r.p95 = at(0.95), r.p99 = at(0.99), r.max = v.back(), r.n = v.size();
  return r;
}

struct ConnRamp {
  std::size_t target = 0;
  std::atomic<std::size_t> next{0}, ok{0}, failed{0};
  std::atomic<bool> stop{false};
  std::vector<std::atomic<std::size_t>> per_ep;
  std::mutex mu;
  std::vector<int> fds;  // established sessions, detached from asio: 4 bytes each on the client side
  std::string stop_reason, last_error;
  void halt(std::string why) {
    std::lock_guard lk(mu);
    if (stop_reason.empty()) stop_reason = std::move(why);
    stop = true;
  }
};

// Per-operation connect timeout. Boost 1.86+ has asio::cancel_after; with older Boost
// (Ubuntu 24.04 ships 1.83) a timer cancels the socket's pending operation instead. Both
// complete the operation with operation_aborted. The worker runs on a strand, so the timer
// handler and the guarded operation never run at the same time; `live` stops a handler that
// was already queued when the operation finished from touching a destroyed socket.
#if BOOST_VERSION >= 108600
struct OpDeadline {
  OpDeadline(asio::ip::tcp::socket&, std::chrono::milliseconds) {}
};
auto op_token(std::chrono::milliseconds timeout) { return asio::cancel_after(timeout, asio::as_tuple(asio::use_awaitable)); }
#else
struct OpDeadline {
  std::shared_ptr<bool> live = std::make_shared<bool>(true);
  asio::steady_timer timer;
  OpDeadline(asio::ip::tcp::socket& s, std::chrono::milliseconds d) : timer(s.get_executor(), d) {
    timer.async_wait([&s, live = live](const boost::system::error_code& ec) {
      if (!ec && *live) s.cancel();
    });
  }
  ~OpDeadline() {
    *live = false;
    timer.cancel();
  }
};
auto op_token(std::chrono::milliseconds) { return asio::as_tuple(asio::use_awaitable); }
#endif
// Awaits start() (a socket operation) with a deadline of d.
template <class Start>
auto timed(asio::ip::tcp::socket& s, std::chrono::milliseconds d, Start start) -> decltype(start()) {
  OpDeadline deadline(s, d);
  co_return co_await start();
}

// GCC reports a false -Wmismatched-new-delete for asio's coroutine-frame allocator once the
// coroutine is inlined into its spawner; the frame is allocated and freed by awaitable_frame_base.
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wmismatched-new-delete"
asio::awaitable<void> conn_worker(ConnRamp& R, const std::vector<asio::ip::tcp::endpoint>& eps,
                                  const std::vector<asio::ip::address_v4>& srcs, const std::string& hello,
                                  std::chrono::milliseconds timeout, std::size_t max_failed) {
  auto ex = co_await asio::this_coro::executor;
  auto tok = op_token(timeout);
  std::string in;
  char buf[2048];
  while (!R.stop) {
    auto i = R.next.fetch_add(1);
    if (i >= R.target) co_return;
    auto epi = i % eps.size();
    asio::ip::tcp::socket s(ex);
    boost::system::error_code ec;
    auto fail = [&](const std::string& what) {
      {
        std::lock_guard lk(R.mu);
        R.last_error = what;
      }
      if (R.failed.fetch_add(1) + 1 >= max_failed) R.halt(std::format("too many connect errors (last: {})", what));
    };
    s.open(asio::ip::tcp::v4(), ec);
    if (ec) {
      if (ec.value() == EMFILE || ec.value() == ENFILE) R.halt("fd limit: " + ec.message());
      else fail("socket: " + ec.message());
      co_return;
    }
    ::linger lg{1, 0};  // close with RST: no TIME_WAIT pile-up between runs
    ::setsockopt(s.native_handle(), SOL_SOCKET, SO_LINGER, &lg, sizeof lg);
    if (!srcs.empty()) {
      int one = 1;  // defer port choice to connect(): ports are then per (src, dst) 4-tuple, not per source IP
      ::setsockopt(s.native_handle(), IPPROTO_IP, IP_BIND_ADDRESS_NO_PORT, &one, sizeof one);
      s.bind({srcs[(i / eps.size()) % srcs.size()], 0}, ec);
      if (ec) {
        fail("bind: " + ec.message());
        continue;
      }
    }
    auto [ce] = co_await timed(s, timeout, [&] { return s.async_connect(eps[epi], tok); });
    if (ce) {
      fail("connect: " + ce.message());
      continue;
    }
    auto [we, wn] = co_await timed(s, timeout, [&] { return asio::async_write(s, asio::buffer(hello), tok); });
    if (we) {
      fail("write: " + we.message());
      continue;
    }
    in.clear();
    int frames = 0;
    bool err_reply = false;
    while (frames < 2) {  // CONNECT reply + PONG: the session is fully set up server-side
      auto [re, n] = co_await timed(s, timeout, [&] { return s.async_read_some(asio::buffer(buf), tok); });
      if (re) {
        fail("handshake read: " + re.message());
        break;
      }
      in.append(buf, n);
      proto::FrameView f;
      std::size_t off = 0, used;
      frames = 0;
      while ((used = proto::parse_frame(std::string_view(in).substr(off), f))) {
        off += used, ++frames;
        if (f.op == proto::Op::ERR) err_reply = true;
      }
    }
    if (frames < 2) continue;
    if (err_reply) {
      fail("server refused CONNECT (ERR reply)");
      continue;
    }
    int fd = s.release(ec);
    if (ec) {
      fail("release: " + ec.message());
      continue;
    }
    {
      std::lock_guard lk(R.mu);
      R.fds.push_back(fd);
    }
    ++R.per_ep[epi];
    ++R.ok;
  }
}

int bench_connections(const Opts& o, const std::string& host, std::uint16_t port) {
  using namespace std::chrono_literals;
  std::vector<asio::ip::tcp::endpoint> eps;
  for (auto& s : split_list(o.servers.empty() ? std::format("{}:{}", host, port) : o.servers)) {
    auto colon = s.rfind(':');
    eps.emplace_back(asio::ip::make_address(s.substr(0, colon)), static_cast<std::uint16_t>(std::stoi(s.substr(colon + 1))));
  }
  std::vector<int> pids;
  for (auto& p : split_list(o.server_pids)) pids.push_back(std::stoi(p));
  if (pids.empty() && o.server_pid) pids.push_back(o.server_pid);
  bool in_process = o.server.empty() && o.servers.empty();
  if (pids.empty() && in_process) pids.push_back(0);  // self
  auto srcs = parse_source_ips(o.source_ips);
  const double tck = static_cast<double>(::sysconf(_SC_CLK_TCK));

  ::rlimit rl{};
  ::getrlimit(RLIMIT_NOFILE, &rl);
  const std::size_t fd_reserve = 64;
  std::size_t fd_cap = rl.rlim_cur > fd_reserve ? rl.rlim_cur - fd_reserve : 0;

  ConnRamp R;
  R.target = o.connections;
  bool fd_capped = false;
  if (R.target > fd_cap) R.target = fd_cap, fd_capped = true;
  R.per_ep = std::vector<std::atomic<std::size_t>>(eps.size());
  R.fds.reserve(R.target);
  if (srcs.empty() && R.target > 25'000)
    std::fprintf(stderr, "warning: %zu connections from one source IP; loopback ports run out near 28k per destination (use --source-ips)\n", R.target);

  // Active probe clients (one per node), connected before the ramp so they never compete for ports.
  std::vector<std::unique_ptr<client::Client>> probes;
  if (o.active_sec > 0)
    for (auto& ep : eps) {
      client::Options co;
      co.host = ep.address().to_string();
      co.port = ep.port();
      co.client_id = "bench-probe";
      auto c = client::Client::connect(co);
      if (!c) {
        std::fprintf(stderr, "probe connect to %s failed: %s\n", co.host.c_str(), c.error().message.c_str());
        return 1;
      }
      probes.push_back(std::move(*c));
    }

  auto sum_rss = [&] {
    std::vector<std::uint64_t> v;
    for (int p : pids) v.push_back(proc_rss(p));
    return v;
  };
  auto ticks = [&] {
    std::vector<std::uint64_t> v;
    for (int p : pids) v.push_back(proc_cpu_ticks(p));
    return v;
  };
  auto rss_before = sum_rss();
  auto avail0 = meminfo_kb("MemAvailable"), slab0 = meminfo_kb("Slab"), sunr0 = meminfo_kb("SUnreclaim");
  auto tcpmem0 = sockstat_tcp_mem_pages();
  auto swapout0 = vmstat("pswpout");
  const std::uint64_t guard_kb = o.mem_guard_mb * 1024;
  if (avail0 < guard_kb) {
    std::fprintf(stderr, "refusing: MemAvailable %llu MiB is already below the memory guard %zu MiB\n",
                 static_cast<unsigned long long>(avail0 / 1024), o.mem_guard_mb);
    return 3;
  }

  std::string hello;
  proto::append_frame(hello, proto::Op::CONNECT, 1, std::format(R"({{"client_id":"{}"}})", o.label.empty() ? "bench-idle" : o.label));
  proto::append_frame(hello, proto::Op::PING, 2, "");
  std::size_t max_failed = std::max<std::size_t>(1000, R.target / 100);
  std::size_t window = std::max<std::size_t>(1, std::min(o.inflight, std::max<std::size_t>(R.target, 1)));

  // ---- ramp
  std::atomic<std::uint64_t> avail_min{avail0};
  auto cpu_r0 = ticks();
  auto t0 = clk::now();
  std::atomic<bool> ramp_done{false};
  std::thread monitor([&] {
    auto last_print = clk::now();
    while (!ramp_done) {
      auto a = meminfo_kb("MemAvailable");
      if (a < avail_min) avail_min = a;
      if (a < guard_kb)
        R.halt(std::format("memory guard: MemAvailable {} MiB < guard {} MiB", a / 1024, o.mem_guard_mb));
      if (clk::now() - last_print > 2s) {
        last_print = clk::now();
        double el = std::chrono::duration<double>(clk::now() - t0).count();
        std::fprintf(stderr, "[%s] ramp %.1fs: %zu established, %zu failed, %.0f conn/s, MemAvailable %llu MiB\n",
                     o.label.c_str(), el, R.ok.load(), R.failed.load(), static_cast<double>(R.ok.load()) / el,
                     static_cast<unsigned long long>(a / 1024));
      }
      std::this_thread::sleep_for(100ms);
    }
  });
  {
    asio::io_context cio;
    for (std::size_t w = 0; w < window; ++w)
      // Each worker on its own strand: the deadline timer and the guarded op must not race across threads.
      asio::co_spawn(asio::make_strand(cio), conn_worker(R, eps, srcs, hello, std::chrono::milliseconds(o.connect_timeout_ms), max_failed),
                     [&R](std::exception_ptr e) {
                       if (!e) return;
                       try {
                         std::rethrow_exception(e);
                       } catch (const std::exception& x) {
                         R.halt(std::string("worker exception: ") + x.what());
                       }
                     });
    std::vector<std::thread> ts;
    for (unsigned t = 0; t < std::max(1u, o.client_threads); ++t) ts.emplace_back([&] { cio.run(); });
    for (auto& t : ts) t.join();
  }
  auto ramp_sec = std::chrono::duration<double>(clk::now() - t0).count();
  auto cpu_r1 = ticks();
  ramp_done = true;
  monitor.join();
  if (fd_capped && R.stop_reason.empty() && R.ok + R.failed >= R.target)
    R.stop_reason = std::format("fd limit: RLIMIT_NOFILE={} caps this process at {} sockets", rl.rlim_cur, fd_cap);
  std::size_t est = R.ok;

  // ---- idle hold: connections open, nothing sent; sample server CPU
  auto cpu_h0 = ticks();
  auto th0 = clk::now();
  for (auto end = th0 + std::chrono::duration<double>(o.hold_sec); clk::now() < end;) {
    auto a = meminfo_kb("MemAvailable");
    if (a < avail_min) avail_min = a;
    std::this_thread::sleep_for(100ms);
  }
  auto hold_sec = std::chrono::duration<double>(clk::now() - th0).count();
  auto cpu_h1 = ticks();
  auto rss_after = sum_rss();
  auto avail1 = meminfo_kb("MemAvailable"), slab1 = meminfo_kb("Slab"), sunr1 = meminfo_kb("SUnreclaim");
  auto tcpmem1 = sockstat_tcp_mem_pages();
  auto swapout1 = vmstat("pswpout");
  auto client_rss = proc_rss(0);

  // ---- active client while the idle connections are held: PING round trip + small publish ack
  std::vector<double> ping_us, pub_us;
  if (!probes.empty()) {
    Message m;
    m.subject = "bench.scale.probe";
    m.payload = std::string(64, 'x');
    auto end = clk::now() + std::chrono::duration<double>(o.active_sec);
    for (std::size_t k = 0; clk::now() < end; ++k) {
      auto& c = probes[k % probes.size()];
      auto a = clk::now();
      bool ok1 = c->flush().has_value();
      auto b = clk::now();
      bool ok2 = c->publish(m).has_value();
      auto d = clk::now();
      if (ok1) ping_us.push_back(std::chrono::duration<double, std::micro>(b - a).count());
      if (ok2) pub_us.push_back(std::chrono::duration<double, std::micro>(d - b).count());
    }
  }
  auto pp = pcts(ping_us), pb = pcts(pub_us);

  // ---- report
  auto cpu_pct = [&](std::uint64_t a, std::uint64_t b, double sec) { return sec > 0 ? static_cast<double>(b - a) / tck / sec * 100.0 : 0.0; };
  std::uint64_t rb = 0, ra = 0;
  double cpu_ramp = 0, cpu_hold = 0;
  std::string nodes;
  for (std::size_t k = 0; k < pids.size(); ++k) {
    rb += rss_before[k], ra += rss_after[k];
    auto cr = cpu_pct(cpu_r0[k], cpu_r1[k], ramp_sec), ch = cpu_pct(cpu_h0[k], cpu_h1[k], hold_sec);
    cpu_ramp += cr, cpu_hold += ch;
    std::size_t conns = k < eps.size() ? R.per_ep[k].load() : 0;
    double per = conns ? (static_cast<double>(rss_after[k]) - static_cast<double>(rss_before[k])) / static_cast<double>(conns) : 0.0;
    nodes += std::format(R"({}{{"pid":{},"server":"{}","connections":{},"rss_before":{},"rss_after":{},"bytes_per_conn":{:.0f},"cpu_ramp_pct":{:.1f},"cpu_hold_pct":{:.1f}}})",
                         k ? "," : "", pids[k], k < eps.size() ? std::format("{}:{}", eps[k].address().to_string(), eps[k].port()) : std::string("?"),
                         conns, rss_before[k], rss_after[k], per, cr, ch);
  }
  double per_conn = est ? (static_cast<double>(ra) - static_cast<double>(rb)) / static_cast<double>(est) : 0.0;
  double rate = ramp_sec > 0 ? static_cast<double>(est) / ramp_sec : 0.0;
  auto sd = [](std::uint64_t a, std::uint64_t b) { return static_cast<long long>(b) - static_cast<long long>(a); };
  std::string reason = R.stop_reason.empty() ? (est >= o.connections ? "target reached" : "incomplete: " + R.last_error) : R.stop_reason;
  std::string reason_json;
  for (char ch : reason) reason_json += ch == '"' || ch == '\\' ? std::string{'\\', ch} : std::string{ch};

  std::printf("connections: %zu/%zu established (%zu failed) in %.2fs = %.0f conn/s; stop: %s\n", est, o.connections, R.failed.load(), ramp_sec,
              rate, reason.c_str());
  if (!pids.empty())
    std::printf("server RSS: %.1f MiB -> %.1f MiB = %.0f bytes/connection%s; server CPU: ramp %.1f%%, idle hold %.1f%% (of one core)\n",
                rb / 1048576.0, ra / 1048576.0, per_conn, in_process ? " (in-process: includes client sockets)" : "", cpu_ramp, cpu_hold);
  std::printf("host: MemAvailable %llu -> %llu MiB (min %llu), Slab %+lld MiB, SUnreclaim %+lld MiB, TCP mem %+lld pages, swapped out %llu MiB; client RSS %.1f MiB\n",
              static_cast<unsigned long long>(avail0 / 1024), static_cast<unsigned long long>(avail1 / 1024),
              static_cast<unsigned long long>(avail_min.load() / 1024), sd(slab0, slab1) / 1024, sd(sunr0, sunr1) / 1024, sd(tcpmem0, tcpmem1),
              static_cast<unsigned long long>((swapout1 - swapout0) * 4096 / 1048576), client_rss / 1048576.0);
  if (pp.n)
    std::printf("active client (%zu idle held): PING p50 %.1f p95 %.1f p99 %.1f max %.1f us; PUB ack p50 %.1f p95 %.1f p99 %.1f max %.1f us\n", est,
                pp.p50, pp.p95, pp.p99, pp.max, pb.p50, pb.p95, pb.p99, pb.max);
  std::fputs(std::format(
      R"(RESULT {{"label":"{}","target":{},"established":{},"failed":{},"stop":"{}","ramp_sec":{:.3f},"conn_per_sec":{:.0f},"fd_limit":{},"source_ips":{},"inflight":{},)"
      R"("rss_before":{},"rss_after":{},"bytes_per_conn":{:.0f},"cpu_ramp_pct":{:.1f},"cpu_hold_pct":{:.1f},"hold_sec":{:.1f},"nodes":[{}],)"
      R"("memavail_before_kb":{},"memavail_after_kb":{},"memavail_min_kb":{},"slab_delta_kb":{},"sunreclaim_delta_kb":{},"tcp_mem_delta_pages":{},"swapout_kb":{},"client_rss":{},)"
      R"("ping_us":{{"n":{},"p50":{:.1f},"p95":{:.1f},"p99":{:.1f},"max":{:.1f}}},"pub_us":{{"n":{},"p50":{:.1f},"p95":{:.1f},"p99":{:.1f},"max":{:.1f}}}}})"
      "\n",
      o.label, o.connections, est, R.failed.load(), reason_json, ramp_sec, rate, rl.rlim_cur, srcs.size(), window, rb, ra, per_conn, cpu_ramp, cpu_hold,
      hold_sec, nodes, avail0, avail1, avail_min.load(), sd(slab0, slab1), sd(sunr0, sunr1), sd(tcpmem0, tcpmem1), (swapout1 - swapout0) * 4, client_rss, pp.n, pp.p50, pp.p95,
      pp.p99, pp.max, pb.n, pb.p50, pb.p95, pb.p99, pb.max).c_str(), stdout);
  std::fflush(stdout);

  // Orchestrated runs: keep the sockets open until the harness has measured the whole fleet.
  if (!o.hold_until_file.empty())
    while (!std::filesystem::exists(o.hold_until_file)) std::this_thread::sleep_for(200ms);
  probes.clear();
  for (int fd : R.fds) ::close(fd);
  return 0;
}
#pragma GCC diagnostic pop

}  // namespace

int main(int argc, char** argv) {
  Opts o;
  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    auto v = [&] { return a.substr(a.find('=') + 1); };
    if (a.starts_with("--server=")) o.server = v();
    else if (a.starts_with("--msgs=")) o.msgs = std::stoull(v());
    else if (a.starts_with("--size=")) o.size = std::stoull(v());
    else if (a == "--json") o.json = true;
    else if (a.starts_with("--compression=")) o.compression = v();
    else if (a.starts_with("--batch=")) o.batch = std::stoull(v());
    else if (a.starts_with("--producers=")) o.producers = std::stoull(v());
    else if (a.starts_with("--fsync=")) o.fsync = v();
    else if (a.starts_with("--only=")) o.only = v();
    else if (a.starts_with("--data-dir=")) o.data_dir = v();
    else if (a.starts_with("--connections=")) o.connections = std::stoull(v());
    else if (a.starts_with("--server-pid=")) o.server_pid = std::stoi(v());
    else if (a.starts_with("--servers=")) o.servers = v();
    else if (a.starts_with("--server-pids=")) o.server_pids = v();
    else if (a.starts_with("--source-ips=")) o.source_ips = v();
    else if (a.starts_with("--inflight=")) o.inflight = std::stoull(v());
    else if (a.starts_with("--mem-guard-mb=")) o.mem_guard_mb = std::stoull(v());
    else if (a.starts_with("--connect-timeout-ms=")) o.connect_timeout_ms = std::stoull(v());
    else if (a.starts_with("--hold-sec=")) o.hold_sec = std::stod(v());
    else if (a.starts_with("--active-sec=")) o.active_sec = std::stod(v());
    else if (a.starts_with("--client-threads=")) o.client_threads = static_cast<unsigned>(std::stoul(v()));
    else if (a.starts_with("--hold-until-file=")) o.hold_until_file = v();
    else if (a.starts_with("--label=")) o.label = v();
    else if (a.starts_with("--io-threads=")) o.io_threads = static_cast<unsigned>(std::stoul(v()));
    else if (a.starts_with("--partitions=")) o.partitions = static_cast<unsigned>(std::stoul(v()));
    else {
      std::cout << "usage: rstratix-bench [--server=host:port] [--msgs=N] [--size=B] [--batch=N]\n"
                   "                      [--producers=N] [--fsync=always|interval|never] [--only=core|stream|queue|latency|durable|connections|crc|compute]\n"
                   "  stream: [--json] [--compression=off|lz4]\n"
                   "  connections: [--connections=N] [--servers=h:p,h:p] [--server-pids=P,P] [--source-ips=A-B,C]\n"
                   "               [--inflight=2000] [--mem-guard-mb=2048] [--hold-sec=5] [--active-sec=3] [--client-threads=4]\n"
                   "               [--connect-timeout-ms=30000] [--hold-until-file=PATH] [--label=NAME]\n";
      return a == "--help" ? 0 : 2;
    }
  }
  if (o.server.empty() && !o.servers.empty()) o.server = split_list(o.servers).front();  // external nodes: no in-process node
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
    int rc = bench_connections(o, host, port);
    if (tcp) {  // in-process node: stop it cleanly (joinable I/O threads would otherwise terminate())
      tcp->stop();
      io.stop();
      for (auto& t : threads) t.join();
      tcp.reset();
      broker->stop();
    }
    return rc;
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
    if (auto r = admin->admin({{"op", "stream.create"}, {"config", {{"name", "bench"}, {"partitions", 4}, {"dedup_window_ms", 0}, {"compression", o.compression}}}}); !r) std::cerr << r.error().message << "\n";
    std::vector<Message> batch(o.batch);
    std::vector<std::string> events;
    for (std::uint64_t i = 0; o.json && i < 200'000; ++i) events.push_back(event(i));
    for (auto& m : batch) m.payload = payload;
    auto t0 = clk::now();
    std::size_t sent = 0;
    std::size_t bytes = 0;
    while (sent < o.msgs) {
      for (std::size_t i = 0; o.json && i < batch.size(); ++i) batch[i].payload = events[(sent + i) % events.size()], bytes += batch[i].payload.size();
      auto r = admin->publish_batch("bench", batch);
      if (!r) {
        std::cerr << r.error().message << "\n";
        return 1;
      }
      sent += batch.size();
    }
    if (o.json) o.size = bytes / sent;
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
