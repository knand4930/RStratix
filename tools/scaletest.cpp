// rstratix-scaletest: queue depth and connection-count scalability against a real broker.
//
//   depth        publish N jobs into one queue, restart the broker, drain them all.
//                Reports publish/drain rates, broker memory while N jobs wait, recovery
//                time, disk use, and checks every job arrives exactly once.
//   concurrency  P producer and C consumer connections on one queue, each producer
//                publishing M jobs. Reports throughput, delivery latency, broker memory
//                and CPU, per-consumer spread, and checks every job arrives exactly once.
//
//   rstratix-scaletest --daemon build-pkg/rstratixd --data /var/tmp/rsx-scale --scenario depth
//                      [--messages 10000000] [--size 256] [--window 100000] [--lazy 1] [--drain-prefetch 1000]
//   rstratix-scaletest --daemon ... --scenario soak [--minutes 1440] [--rate 10000] [--out soak.jsonl]
//   rstratix-scaletest --daemon ... --scenario concurrency [--producers 1000] [--consumers 1000]
//                      [--per-producer 1000] [--prefetch 10]
//   tenants      a steady tenant publishes and consumes at a low rate while another one,
//                over many connections, asks for far more than its quotas. The noisy tenant
//                is switched on and off in turn; reports the steady tenant's p99 from
//                publish to delivery without it, with it, and with it unlimited.
//   rstratix-scaletest --daemon ... --scenario tenants [--seconds 60] [--rate 500] [--max-rise 20]
//
// One JSON line per scenario on stdout (prefixed RESULT); progress on stderr. Memory is
// the broker's anonymous RSS (heap); mmap'd log pages are page cache, reported apart.
// Exit code 0 only if every job was delivered exactly once.
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <format>
#include <fstream>
#include <iostream>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <boost/json.hpp>

#include "rstratix/auth/auth.hpp"
#include "rstratix/broker/schema.hpp"
#include "rstratix/client/client.hpp"

namespace fs = std::filesystem;
namespace json = boost::json;
using namespace std::chrono_literals;
using namespace rstratix;
using Clock = std::chrono::steady_clock;

namespace {

struct Args {
  std::string daemon = "rstratixd", data = "rstratix-scaletest-data", scenario = "depth", fsync = "interval";
  std::uint64_t messages = 10'000'000, window = 100'000, size = 256;
  bool lazy = true, single_ack = false;
  int minutes = 60, rate = 10'000, seconds = 60;
  double max_rise = 0;               // tenants: fail when the p99 rises by more than this many percent
  std::vector<std::string> server;   // more options for the broker
  std::string out;  // soak: per-minute JSON lines
  int port = 18520, producers = 1000, consumers = 1000, per_producer = 1000, prefetch = 10, drain_prefetch = 1000;
};

double secs(Clock::duration d) { return std::chrono::duration<double>(d).count(); }
std::int64_t now_us() {
  return std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
}

class Server {
 public:
  explicit Server(const Args& a) : a_(a) {}
  ~Server() { stop(SIGKILL); }
  void start() {
    pid_ = ::fork();
    if (pid_ == 0) {
      auto log = fs::path(a_.data) / "rstratixd.log";
      if (auto* f = std::freopen(log.c_str(), "a", stderr)) (void)f;
      std::vector<std::string> args = {a_.daemon, "--profile=standard", "--data_dir=" + a_.data, "--tcp_port=" + std::to_string(a_.port),
                                       "--http_port=" + std::to_string(a_.port + 60), "--auth_required=false", "--fsync=" + a_.fsync,
                                       "--tcp_host=127.0.0.1", "--http_host=127.0.0.1", "--log_stderr=false"};
      args.insert(args.end(), a_.server.begin(), a_.server.end());
      std::vector<char*> argv;
      for (auto& s : args) argv.push_back(s.data());
      argv.push_back(nullptr);
      ::execv(a_.daemon.c_str(), argv.data());
      std::perror("execv");
      std::_Exit(127);
    }
  }
  std::unique_ptr<client::Client> connect(std::chrono::milliseconds wait = 600s, std::string user = {}) const {
    auto end = Clock::now() + wait;
    client::Options o;
    o.port = static_cast<std::uint16_t>(a_.port);
    o.client_id = "scaletest";
    if (!user.empty()) o.user = o.password = user;
    while (Clock::now() < end) {
      if (auto c = client::Client::connect(o)) return std::move(*c);
      std::this_thread::sleep_for(20ms);
    }
    return nullptr;
  }
  void stop(int sig) {
    if (pid_ <= 0) return;
    ::kill(pid_, sig);
    int st = 0;
    ::waitpid(pid_, &st, 0);
    pid_ = -1;
  }
  pid_t pid() const { return pid_; }

 private:
  const Args& a_;
  pid_t pid_ = -1;
};

// Broker RSS and CPU from /proc, sampled in the background; peak per phase.
class Sampler {
 public:
  explicit Sampler(pid_t pid) : pid_(pid), t_([this](std::stop_token st) { run(st); }) {}
  std::uint64_t rss_mib() const { return read_rss() >> 20; }
  std::uint64_t file_mib() const { return status_kib("RssFile:") >> 10; }
  std::uint64_t take_peak_mib() { return peak_.exchange(read_rss()) >> 20; }
  double cpu_seconds() const {
    std::ifstream f(std::format("/proc/{}/stat", pid_));
    std::string s((std::istreambuf_iterator<char>(f)), {});
    auto p = s.rfind(')');
    if (p == std::string::npos) return 0;
    std::istringstream in(s.substr(p + 2));
    std::string tok;
    double ut = 0, st = 0;
    for (int i = 3; in >> tok; ++i) {
      if (i == 14) ut = std::stod(tok);
      if (i == 15) {
        st = std::stod(tok);
        break;
      }
    }
    return (ut + st) / static_cast<double>(::sysconf(_SC_CLK_TCK));
  }

 private:
  // Anonymous resident memory: the broker's own heap. File-mapped log pages (mmap'd
  // segments) are page cache the kernel reclaims under pressure, reported separately.
  std::uint64_t read_rss() const { return status_kib("RssAnon:") << 10; }
  std::uint64_t status_kib(std::string_view key) const {
    std::ifstream f(std::format("/proc/{}/status", pid_));
    for (std::string line; std::getline(f, line);)
      if (line.starts_with(key)) return std::stoull(line.substr(key.size()));
    return 0;
  }
  void run(std::stop_token st) {
    while (!st.stop_requested()) {
      auto r = read_rss();
      auto p = peak_.load();
      while (r > p && !peak_.compare_exchange_weak(p, r)) {
      }
      std::this_thread::sleep_for(100ms);
    }
  }
  pid_t pid_;
  std::atomic<std::uint64_t> peak_{0};
  std::jthread t_;
};

std::uint64_t dir_bytes(const fs::path& p) {
  std::uint64_t n = 0;
  std::error_code ec;
  for (auto& e : fs::recursive_directory_iterator(p, ec))
    if (e.is_regular_file(ec)) n += e.file_size(ec);
  return n;
}

json::object queue_info(client::Client& c, const std::string& q) {
  auto r = c.admin({{"op", "queue.info"}, {"name", q}});
  return r && r->is_object() ? r->as_object() : json::object{};
}
std::uint64_t num(const json::object& o, const char* k) {
  auto it = o.find(k);
  return it == o.end() ? 0 : it->value().to_number<std::uint64_t>();
}

// payload: 8-byte id, 8-byte send time (µs), padding
std::string payload(std::uint64_t id, std::size_t size) {
  std::string p(std::max<std::size_t>(size, 16), 'x');
  auto t = now_us();
  std::memcpy(p.data(), &id, 8);
  std::memcpy(p.data() + 8, &t, 8);
  return p;
}
std::uint64_t pid_of(const std::string& p) {
  std::uint64_t id = ~0ull;
  if (p.size() >= 16) std::memcpy(&id, p.data(), 8);
  return id;
}
std::int64_t sent_of(const std::string& p) {
  std::int64_t t = 0;
  if (p.size() >= 16) std::memcpy(&t, p.data() + 8, 8);
  return t;
}

// Exactly-once bookkeeping: one counter per job id.
struct Seen {
  explicit Seen(std::uint64_t n) : c(n) {}
  std::vector<std::atomic<std::uint8_t>> c;
  std::atomic<std::uint64_t> got{0}, dup{0}, bad{0};
  void mark(std::uint64_t id) {
    if (id >= c.size()) {
      ++bad;
      return;
    }
    if (c[id].fetch_add(1, std::memory_order_relaxed)) ++dup;
    else ++got;
  }
};

// Publishes ids [from, to) through an adaptive batching producer, bounded in flight.
bool publish_range(client::Client& c, const std::string& q, std::uint64_t from, std::uint64_t to, std::size_t size,
                   std::atomic<std::uint64_t>& done_count, std::atomic<std::uint64_t>& errors) {
  auto prod = c.queue_producer(q, 1000, 4);
  std::mutex mu;
  std::condition_variable cv;
  std::uint64_t outstanding = 0;
  for (auto id = from; id < to; ++id) {
    {
      std::unique_lock lk(mu);
      cv.wait(lk, [&] { return outstanding < 20'000; });
      ++outstanding;
    }
    Message m;
    m.payload = payload(id, size);
    prod->publish(std::move(m), [&](Result<std::uint64_t> r) {
      if (!r) ++errors;
      ++done_count;
      std::lock_guard lk(mu);
      --outstanding;
      cv.notify_one();
    });
  }
  std::unique_lock lk(mu);
  cv.wait(lk, [&] { return outstanding == 0; });
  return true;
}

// Consumes until `seen` has every id or progress stops for `idle`.
void drain(const Server& srv, const std::string& q, int consumers, std::uint32_t prefetch, Seen& seen, std::uint64_t n,
           std::vector<std::int64_t>* lat, std::mutex* lat_mu, std::vector<std::uint64_t>* per_consumer,
           std::chrono::seconds idle = 60s, bool single_ack = false) {
  std::vector<std::unique_ptr<client::Client>> cs;
  std::vector<std::shared_ptr<client::Client::AckBatcher>> ackers;
  for (int i = 0; i < consumers; ++i) {
    auto c = srv.connect(30s);
    if (!c) break;
    auto acker = c->ack_batcher(q, 256);
    auto* slot = per_consumer ? &(*per_consumer)[static_cast<std::size_t>(i)] : nullptr;
    auto* cp = c.get();
    auto r = c->consume(q, prefetch, [&seen, acker, lat, lat_mu, slot, cp, &q, single_ack](client::Delivery d) {
      if (lat) {
        auto us = now_us() - sent_of(d.msg.payload);
        std::lock_guard lk(*lat_mu);
        lat->push_back(us);
      }
      if (slot) std::atomic_ref<std::uint64_t>(*slot).fetch_add(1, std::memory_order_relaxed);
      seen.mark(pid_of(d.msg.payload));
      if (single_ack) (void)cp->ack(q, d.tag);
      else acker->ack(d.tag);
    });
    if (!r) break;
    ackers.push_back(acker);
    cs.push_back(std::move(c));
  }
  auto last = seen.got.load();
  auto last_t = Clock::now();
  while (seen.got.load() < n) {
    std::this_thread::sleep_for(100ms);
    if (auto g = seen.got.load(); g != last) {
      last = g;
      last_t = Clock::now();
    } else if (Clock::now() - last_t > idle) {
      break;
    }
  }
  std::this_thread::sleep_for(300ms);  // let the last acks reach the broker
}

int depth_scenario(const Args& a) {
  const std::string q = "scale";
  std::error_code ec;
  fs::remove_all(a.data, ec);
  fs::create_directories(a.data);
  Server srv(a);
  srv.start();
  auto admin = srv.connect(30s);
  if (!admin) return std::cerr << "broker did not start\n", 2;
  Sampler smp(srv.pid());
  std::this_thread::sleep_for(1s);  // start-up settles
  auto idle_rss = smp.rss_mib();
  auto cr = admin->admin({{"op", "queue.create"},
                          {"config", {{"name", q}, {"lazy", a.lazy}, {"memory_window", a.window}, {"ack_wait_ms", 0}}}});
  if (!cr) return std::cerr << "queue.create: " << cr.error().message << "\n", 2;

  // 1. publish
  std::cerr << std::format("publishing {} jobs of {} bytes (lazy={}, window={})\n", a.messages, a.size, a.lazy, a.window);
  smp.take_peak_mib();
  const int P = 4;
  std::atomic<std::uint64_t> done{0}, errors{0};
  auto t0 = Clock::now();
  {
    std::vector<std::jthread> ts;
    for (int t = 0; t < P; ++t)
      ts.emplace_back([&, t] {
        auto c = srv.connect(30s);
        if (!c) return;
        auto from = a.messages * static_cast<std::uint64_t>(t) / P, to = a.messages * static_cast<std::uint64_t>(t + 1) / P;
        publish_range(*c, q, from, to, a.size, done, errors);
      });
    std::jthread progress([&](std::stop_token st) {
      while (!st.stop_requested() && done.load() < a.messages) {
        for (int i = 0; i < 50 && !st.stop_requested(); ++i) std::this_thread::sleep_for(100ms);
        if (st.stop_requested()) break;
        std::cerr << std::format("  published {:>11} / {}  rss {} MiB\n", done.load(), a.messages, smp.rss_mib());
      }
    });
  }
  auto pub_s = secs(Clock::now() - t0);
  auto pub_peak = smp.take_peak_mib();
  auto info = queue_info(*admin, q);
  auto depth = num(info, "ready") + num(info, "delayed") + num(info, "unacked");
  auto loaded_rss = smp.rss_mib();
  auto disk = dir_bytes(a.data);
  std::cerr << std::format("published in {:.1f} s ({:.0f}/s); depth {}, in memory {}, rss {} MiB (peak {}), disk {:.1f} GiB\n", pub_s,
                           static_cast<double>(a.messages) / pub_s, depth, num(info, "in_memory"), loaded_rss, pub_peak,
                           static_cast<double>(disk) / (1 << 30));
  admin.reset();

  // 2. restart (graceful), time until the queue is back with every job
  srv.stop(SIGTERM);
  auto t1 = Clock::now();
  srv.start();
  admin = srv.connect();
  if (!admin) return std::cerr << "broker did not restart\n", 2;
  auto recovery_s = secs(Clock::now() - t1);
  Sampler smp2(srv.pid());
  auto info2 = queue_info(*admin, q);
  auto depth2 = num(info2, "ready") + num(info2, "delayed") + num(info2, "unacked");
  auto restart_rss = smp2.rss_mib();
  std::cerr << std::format("restarted in {:.1f} s; depth {}, rss {} MiB\n", recovery_s, depth2, restart_rss);

  // 3. drain with 4 consumers, batched acks
  Seen seen(a.messages);
  smp2.take_peak_mib();
  auto t2 = Clock::now();
  {
    std::jthread progress([&](std::stop_token st) {
      while (!st.stop_requested() && seen.got.load() < a.messages) {
        for (int i = 0; i < 50 && !st.stop_requested(); ++i) std::this_thread::sleep_for(100ms);
        if (st.stop_requested()) break;
        std::cerr << std::format("  consumed  {:>11} / {}  rss {} MiB\n", seen.got.load(), a.messages, smp2.rss_mib());
      }
    });
    drain(srv, q, 4, static_cast<std::uint32_t>(a.drain_prefetch), seen, a.messages, nullptr, nullptr, nullptr, 60s, a.single_ack);
  }
  auto drain_s = secs(Clock::now() - t2);
  auto drain_peak = smp2.take_peak_mib();
  auto info3 = queue_info(*admin, q);
  auto left = num(info3, "ready") + num(info3, "delayed") + num(info3, "unacked");
  auto missing = a.messages - seen.got.load();
  bool ok = errors == 0 && depth == a.messages && depth2 == a.messages && missing == 0 && seen.dup == 0 && seen.bad == 0 && left == 0;

  json::object r{{"scenario", "depth"},
                 {"messages", a.messages},
                 {"payload_bytes", a.size},
                 {"lazy", a.lazy},
                 {"memory_window", a.window},
                 {"publish_s", pub_s},
                 {"publish_rate_per_s", static_cast<double>(a.messages) / pub_s},
                 {"publish_errors", errors.load()},
                 {"rss_idle_mib", idle_rss},
                 {"rss_peak_publish_mib", pub_peak},
                 {"rss_loaded_mib", loaded_rss},
                 {"disk_gib", static_cast<double>(disk) / (1 << 30)},
                 {"depth_after_publish", depth},
                 {"recovery_s", recovery_s},
                 {"depth_after_restart", depth2},
                 {"rss_after_restart_mib", restart_rss},
                 {"drain_s", drain_s},
                 {"drain_rate_per_s", static_cast<double>(seen.got.load()) / drain_s},
                 {"rss_peak_drain_mib", drain_peak},
                 {"mapped_log_pages_mib", smp2.file_mib()},
                 {"delivered_once", seen.got.load()},
                 {"missing", missing},
                 {"duplicates", seen.dup.load()},
                 {"left_in_queue", left},
                 {"ok", ok}};
  std::cout << "RESULT " << json::serialize(r) << std::endl;
  admin.reset();
  srv.stop(SIGTERM);
  if (ok) fs::remove_all(a.data, ec);
  return ok ? 0 : 1;
}

int concurrency_scenario(const Args& a) {
  const std::string q = "conc";
  std::error_code ec;
  fs::remove_all(a.data, ec);
  fs::create_directories(a.data);
  Server srv(a);
  srv.start();
  auto admin = srv.connect(30s);
  if (!admin) return std::cerr << "broker did not start\n", 2;
  Sampler smp(srv.pid());
  std::this_thread::sleep_for(1s);  // start-up settles
  auto idle_rss = smp.rss_mib();
  if (auto cr = admin->admin({{"op", "queue.create"}, {"config", {{"name", q}, {"ack_wait_ms", 0}}}}); !cr)
    return std::cerr << "queue.create: " << cr.error().message << "\n", 2;
  const std::uint64_t n = static_cast<std::uint64_t>(a.producers) * static_cast<std::uint64_t>(a.per_producer);
  std::cerr << std::format("{} producers x {} jobs, {} consumers (prefetch {})\n", a.producers, a.per_producer, a.consumers, a.prefetch);

  Seen seen(n);
  std::vector<std::int64_t> lat;
  lat.reserve(n);
  std::mutex lat_mu;
  std::vector<std::uint64_t> per_consumer(static_cast<std::size_t>(a.consumers), 0);
  auto cpu0 = smp.cpu_seconds();
  smp.take_peak_mib();
  std::atomic<std::uint64_t> errors{0}, connected{0};
  std::atomic<bool> go{false};
  Clock::time_point t0;
  std::jthread consumers([&] { drain(srv, q, a.consumers, static_cast<std::uint32_t>(a.prefetch), seen, n, &lat, &lat_mu, &per_consumer, 120s, a.single_ack); });
  // connect every producer first, then start them together
  std::vector<std::unique_ptr<client::Client>> pcs(static_cast<std::size_t>(a.producers));
  {
    std::vector<std::jthread> conn;
    for (int t = 0; t < 16; ++t)
      conn.emplace_back([&, t] {
        for (int i = t; i < a.producers; i += 16)
          if ((pcs[static_cast<std::size_t>(i)] = srv.connect(60s))) ++connected;
      });
  }
  std::this_thread::sleep_for(500ms);  // consumers subscribe
  auto rss_connected = smp.rss_mib();
  t0 = Clock::now();
  {
    std::vector<std::jthread> ps;
    for (int i = 0; i < a.producers; ++i)
      ps.emplace_back([&, i] {
        auto& c = pcs[static_cast<std::size_t>(i)];
        if (!c) return;
        for (int k = 0; k < a.per_producer; ++k) {
          Message m;
          m.payload = payload(static_cast<std::uint64_t>(i) * static_cast<std::uint64_t>(a.per_producer) + static_cast<std::uint64_t>(k), a.size);
          if (!c->publish_queue(q, std::move(m))) ++errors;
        }
      });
  }
  auto pub_s = secs(Clock::now() - t0);
  consumers.join();
  auto total_s = secs(Clock::now() - t0);
  auto cpu = smp.cpu_seconds() - cpu0;
  auto peak = smp.take_peak_mib();
  std::sort(lat.begin(), lat.end());
  auto pct = [&](double p) { return lat.empty() ? 0.0 : static_cast<double>(lat[std::min(lat.size() - 1, static_cast<std::size_t>(p * static_cast<double>(lat.size())))]) / 1000.0; };
  auto [mn, mx] = std::minmax_element(per_consumer.begin(), per_consumer.end());
  auto info = queue_info(*admin, q);
  auto left = num(info, "ready") + num(info, "delayed") + num(info, "unacked");
  auto missing = n - seen.got.load();
  bool ok = errors == 0 && missing == 0 && seen.dup == 0 && seen.bad == 0 && left == 0 && connected == static_cast<std::uint64_t>(a.producers);
  json::object r{{"scenario", "concurrency"},
                 {"producers", a.producers},
                 {"producers_connected", connected.load()},
                 {"consumers", a.consumers},
                 {"prefetch", a.prefetch},
                 {"messages", n},
                 {"publish_s", pub_s},
                 {"end_to_end_s", total_s},
                 {"throughput_per_s", static_cast<double>(seen.got.load()) / total_s},
                 {"latency_p50_ms", pct(0.50)},
                 {"latency_p99_ms", pct(0.99)},
                 {"latency_p999_ms", pct(0.999)},
                 {"latency_max_ms", lat.empty() ? 0.0 : static_cast<double>(lat.back()) / 1000.0},
                 {"per_consumer_min", per_consumer.empty() ? 0 : *mn},
                 {"per_consumer_max", per_consumer.empty() ? 0 : *mx},
                 {"broker_cpu_core_s", cpu},
                 {"rss_idle_mib", idle_rss},
                 {"rss_connected_mib", rss_connected},
                 {"rss_peak_mib", peak},
                 {"publish_errors", errors.load()},
                 {"delivered_once", seen.got.load()},
                 {"missing", missing},
                 {"duplicates", seen.dup.load()},
                 {"left_in_queue", left},
                 {"ok", ok}};
  std::cout << "RESULT " << json::serialize(r) << std::endl;
  pcs.clear();
  admin.reset();
  srv.stop(SIGTERM);
  if (ok) fs::remove_all(a.data, ec);
  return ok ? 0 : 1;
}


// Steady load for a long time; one JSON line per minute: throughput, delivery latency
// (p50/p99/p99.9/max in that minute), broker memory and CPU, queue depth, errors.
int soak_scenario(const Args& a) {
  const std::string q = "soak";
  std::error_code ec;
  fs::remove_all(a.data, ec);
  fs::create_directories(a.data);
  Server srv(a);
  srv.start();
  auto admin = srv.connect(30s);
  if (!admin) return std::cerr << "broker did not start\n", 2;
  Sampler smp(srv.pid());
  if (auto cr = admin->admin({{"op", "queue.create"}, {"config", {{"name", q}, {"ack_wait_ms", 30000}}}}); !cr)
    return std::cerr << "queue.create: " << cr.error().message << "\n", 2;
  std::ofstream out(a.out.empty() ? fs::path(a.data).parent_path() / "soak.jsonl" : fs::path(a.out), std::ios::app);
  std::mutex mu;
  std::vector<std::int64_t> lat;
  std::atomic<std::uint64_t> sent{0}, got{0}, perr{0}, dup{0};
  std::atomic<bool> stop{false};
  // consumers
  std::vector<std::unique_ptr<client::Client>> cs;
  std::vector<std::shared_ptr<client::Client::AckBatcher>> ackers;
  for (int i = 0; i < 4; ++i) {
    auto c = srv.connect(10s);
    auto acker = c->ack_batcher(q, 256);
    (void)c->consume(q, 500, [&, acker](client::Delivery d) {
      auto us = now_us() - sent_of(d.msg.payload);
      {
        std::lock_guard lk(mu);
        lat.push_back(us);
      }
      ++got;
      if (d.redelivered) ++dup;
      acker->ack(d.tag);
    });
    ackers.push_back(acker);
    cs.push_back(std::move(c));
  }
  // producers: fixed total rate
  std::vector<std::jthread> ps;
  for (int t = 0; t < 4; ++t)
    ps.emplace_back([&, t] {
      auto c = srv.connect(10s);
      if (!c) return;
      auto prod = c->queue_producer(q, 500, 4);
      auto per = std::max(1, a.rate / 4);
      auto interval = std::chrono::nanoseconds(1'000'000'000LL / per);
      auto next = Clock::now();
      std::uint64_t id = static_cast<std::uint64_t>(t) << 56;
      std::atomic<std::uint64_t> open{0};
      while (!stop) {
        next += interval;
        std::this_thread::sleep_until(next);
        Message m;
        m.payload = payload(id++, a.size);
        ++sent;
        ++open;
        prod->publish(std::move(m), [&](Result<std::uint64_t> r) {
          if (!r) ++perr;
          --open;
        });
      }
      for (int i = 0; i < 1000 && open; ++i) std::this_thread::sleep_for(10ms);  // the last answers, before the connection closes
      prod.reset();
      c.reset();  // what is still unanswered fails now, while `open` exists
    });
  auto start = Clock::now();
  auto cpu0 = smp.cpu_seconds();
  std::uint64_t got0 = 0;
  std::cerr << std::format("soak: {} msg/s for {} min; one line per minute\n", a.rate, a.minutes);
  for (int minute = 1; minute <= a.minutes; ++minute) {
    std::this_thread::sleep_until(start + std::chrono::minutes(minute));
    std::vector<std::int64_t> w;
    {
      std::lock_guard lk(mu);
      w.swap(lat);
    }
    std::sort(w.begin(), w.end());
    auto pct = [&](double p) { return w.empty() ? 0.0 : static_cast<double>(w[std::min(w.size() - 1, static_cast<std::size_t>(p * static_cast<double>(w.size())))]) / 1000.0; };
    auto cpu = smp.cpu_seconds();
    auto info = queue_info(*admin, q);
    auto g = got.load();
    json::object line{{"minute", minute},
                      {"delivered_per_s", static_cast<double>(g - got0) / 60.0},
                      {"p50_ms", pct(0.5)},
                      {"p99_ms", pct(0.99)},
                      {"p999_ms", pct(0.999)},
                      {"p9999_ms", pct(0.9999)},
                      {"max_ms", w.empty() ? 0.0 : static_cast<double>(w.back()) / 1000.0},
                      {"broker_cpu_pct", (cpu - cpu0) / 60.0 * 100.0},
                      {"broker_heap_mib", smp.rss_mib()},
                      {"depth", num(info, "ready") + num(info, "delayed") + num(info, "unacked")},
                      {"sent", sent.load()},
                      {"delivered", g},
                      {"publish_errors", perr.load()},
                      {"redelivered", dup.load()}};
    cpu0 = cpu;
    got0 = g;
    out << json::serialize(line) << std::endl;
    std::cerr << json::serialize(line) << std::endl;
  }
  stop = true;
  ps.clear();
  std::this_thread::sleep_for(2s);
  bool ok = perr == 0 && got.load() + 100 >= sent.load();
  std::cout << "RESULT " << json::serialize(json::object{{"scenario", "soak"}, {"minutes", a.minutes}, {"rate", a.rate},
                                                         {"sent", sent.load()}, {"delivered", got.load()},
                                                         {"publish_errors", perr.load()}, {"ok", ok}})
            << std::endl;
  cs.clear();
  admin.reset();
  srv.stop(SIGTERM);
  return ok ? 0 : 1;
}

// Cost of broker-side schema validation: the same JSON jobs into a plain queue and into
// a queue validated against a registered JSON Schema (release build, real daemon).
int schema_scenario(const Args& a) {
  std::error_code ec;
  fs::remove_all(a.data, ec);
  fs::create_directories(a.data);
  Server srv(a);
  srv.start();
  auto admin = srv.connect(30s);
  if (!admin) return std::cerr << "broker did not start\n", 2;
  Sampler smp(srv.pid());
  const char* schema = R"({"type":"object","properties":{"id":{"type":"integer","minimum":0},"customer":{"type":"string","minLength":1},
    "amount":{"type":"number","exclusiveMinimum":0},"currency":{"enum":["EUR","USD","INR"]},
    "items":{"type":"array","items":{"type":"object","properties":{"sku":{"type":"string","pattern":"^[A-Z]{3}-[0-9]+$"},"qty":{"type":"integer","minimum":1}},"required":["sku","qty"]}}},
    "required":["id","customer","amount","currency","items"],"additionalProperties":false})";
  if (!admin->admin({{"op", "schema.register"}, {"subject", "orders-value"}, {"schema", json::parse(schema)}})) return 2;
  (void)admin->admin({{"op", "queue.create"}, {"config", {{"name", "plain"}, {"lazy", true}}}});
  (void)admin->admin({{"op", "queue.create"}, {"config", {{"name", "checked"}, {"lazy", true}, {"schema_subject", "orders-value"}}}});
  auto job = [](std::uint64_t i) {
    return std::format(R"({{"id":{},"customer":"customer-{}","amount":{}.5,"currency":"EUR","items":[{{"sku":"ABC-{}","qty":2}},{{"sku":"XYZ-7","qty":1}}]}})",
                       i, i % 1000, i % 500 + 1, i % 97);
  };
  json::object result{{"scenario", "schema"}, {"messages", a.messages}, {"payload_bytes", job(12345).size()}};
  for (auto q : {"plain", "checked"}) {
    auto c = srv.connect(10s);
    auto prod = c->queue_producer(q, 1000, 4);
    std::mutex mu;
    std::condition_variable cv;
    std::uint64_t out = 0;
    std::atomic<std::uint64_t> bad{0};
    auto cpu0 = smp.cpu_seconds();
    auto t0 = Clock::now();
    for (std::uint64_t i = 0; i < a.messages; ++i) {
      {
        std::unique_lock lk(mu);
        cv.wait(lk, [&] { return out < 20'000; });
        ++out;
      }
      Message m;
      m.payload = job(i);
      prod->publish(std::move(m), [&](Result<std::uint64_t> r) {
        if (!r) ++bad;
        std::lock_guard lk(mu);
        --out;
        cv.notify_one();
      });
    }
    std::unique_lock lk(mu);
    cv.wait(lk, [&] { return out == 0; });
    auto s = secs(Clock::now() - t0);
    auto cpu = smp.cpu_seconds() - cpu0;
    result[std::string(q) + "_per_s"] = static_cast<double>(a.messages) / s;
    result[std::string(q) + "_broker_cpu_us_per_msg"] = cpu * 1e6 / static_cast<double>(a.messages);
    result[std::string(q) + "_errors"] = bad.load();
    std::cerr << std::format("{}: {:.0f} jobs/s, broker CPU {:.2f} us/job, errors {}\n", q, static_cast<double>(a.messages) / s,
                             cpu * 1e6 / static_cast<double>(a.messages), bad.load());
  }
  std::cout << "RESULT " << json::serialize(result) << std::endl;
  admin.reset();
  srv.stop(SIGTERM);
  fs::remove_all(a.data, ec);
  return 0;
}

// Where the validation time goes (in process, no broker): JSON parse, validation with
// and without a regex pattern.
int tenants_scenario(Args a) {
  std::error_code ec;
  fs::remove_all(a.data, ec);
  fs::create_directories(a.data);
  auto users = fs::path(a.data) / "users.json";
  {
    json::object all{{"publish", {">"}}, {"subscribe", {">"}}, {"consume", {"*"}}, {"manage", {"*"}}};
    json::array us;
    for (std::string u : {"steady", "noisy", "root"}) {
      json::object o{{"name", u}, {"password", auth::hash_secret(u, 1000)}, {"roles", {"all"}}};
      if (u == "root") o["permissions"] = json::object{{"admin", true}};
      else o["tenant"] = u;
      us.push_back(std::move(o));
    }
    std::ofstream(users) << json::serialize(json::object{{"roles", {{"all", all}}}, {"users", std::move(us)}});
  }
  a.server.push_back("--auth_required=true");
  a.server.push_back("--auth_file=" + users.string());
  Server srv(a);
  srv.start();
  auto root = srv.connect(30s, "root");
  if (!root) return std::cerr << "broker did not start\n", 2;
  auto admin = [&](json::object o) {
    auto r = root->admin(o);
    if (!r) std::cerr << json::serialize(o) << ": " << r.error().message << "\n";
    return r ? *r : json::object{};
  };
  const json::object quotas{{"publish_rate", 2000}, {"publish_burst", 200}, {"delivery_rate", 2000}, {"delivery_burst", 200}, {"memory_bytes", 32 << 20}};
  admin({{"op", "tenant.create"}, {"name", "steady"}});
  admin({{"op", "tenant.create"}, {"name", "noisy"}, {"quotas", quotas}});
  for (auto q : {"steady.jobs", "noisy.jobs"}) admin({{"op", "queue.create"}, {"config", {{"name", q}}}});

  // ---- the steady tenant: open-loop, one message every 1/rate s; delivery times by phase
  enum Phase { alone, limited, unlimited, settling };
  std::atomic<int> phase{settling};
  std::atomic<bool> stop{false};
  std::mutex mu;
  std::vector<std::int64_t> lat[3];
  auto cons = srv.connect(10s, "steady"), prod = srv.connect(10s, "steady");
  if (!cons || !prod) return std::cerr << "cannot connect\n", 2;
  std::atomic<std::uint64_t> sent{0}, received{0}, errors{0};
  auto sub = cons->consume("steady.jobs", 100, [&](client::Delivery d) {
    auto us = now_us() - std::stoll(d.msg.payload);
    ++received;
    if (auto p = phase.load(); p < settling) {
      std::lock_guard lk(mu);
      lat[p].push_back(us);
    }
    (void)cons->ack(d.queue, d.tag);
  });
  if (!sub) return std::cerr << "consume: " << sub.error().message << "\n", 2;
  std::jthread steady([&] {
    auto next = Clock::now();
    const auto step = std::chrono::nanoseconds(1'000'000'000 / a.rate);
    while (!stop) {
      std::this_thread::sleep_until(next += step);
      Message m;
      m.payload = std::to_string(now_us());
      if (prod->publish_queue("steady.jobs", std::move(m))) ++sent;
      else ++errors;
    }
  });

  // ---- the noisy tenant: 8 publishers sending batches without a pause, 8 consumers
  std::atomic<std::uint64_t> asked{0}, taken{0}, refused{0}, got{0};
  auto noise = [&](std::atomic<bool>& off) {
    std::vector<std::jthread> ts;
    for (int i = 0; i < 8; ++i) {
      ts.emplace_back([&] {
        auto c = srv.connect(10s, "noisy");
        while (c && !off) {
          std::vector<Message> ms(100);
          for (auto& m : ms) m.payload = std::string(1024, 'n');
          asked += 100;
          if (auto r = c->publish_queue_batch("noisy.jobs", std::move(ms))) taken += 100;
          else ++refused, std::this_thread::sleep_for(10ms);
        }
      });
      ts.emplace_back([&] {
        auto c = srv.connect(10s, "noisy");
        if (!c) return;
        auto id = c->consume("noisy.jobs", 1000, [&](client::Delivery d) {
          ++got;
          (void)c->ack(d.queue, d.tag);
        });
        while (!off) std::this_thread::sleep_for(20ms);
        if (id) (void)c->cancel("noisy.jobs", *id);
      });
    }
  };
  // Phases in turn, so that a drift of the machine meets all of them alike.
  const int rounds = 4;
  const auto part = std::chrono::milliseconds(a.seconds * 1000 / (rounds * 5));
  double noisy_s[3] = {};
  std::uint64_t noisy_n[3] = {}, noisy_d[3] = {};
  auto run = [&](Phase p, std::chrono::milliseconds t) {
    std::atomic<bool> off{false};
    std::jthread n;
    if (p != alone) n = std::jthread([&] { noise(off); });
    std::this_thread::sleep_for(500ms);  // connections, first burst
    phase = p;
    auto n0 = taken.load(), d0 = got.load();
    auto t0 = Clock::now();
    std::this_thread::sleep_for(t);
    phase = settling;
    noisy_s[p] += secs(Clock::now() - t0), noisy_n[p] += taken - n0, noisy_d[p] += got - d0;
    off = true;
    if (n.joinable()) n.join();
    admin({{"op", "queue.purge"}, {"name", "noisy.jobs"}});
    std::this_thread::sleep_for(300ms);
  };
  for (int r = 0; r < rounds; ++r) {
    run(r % 2 ? limited : alone, 2 * part);
    run(r % 2 ? alone : limited, 2 * part);
  }
  auto usage = admin({{"op", "tenant.info"}, {"name", "noisy"}});
  admin({{"op", "tenant.update"}, {"name", "noisy"}, {"quotas", json::object{}}});
  run(unlimited, rounds * part);
  stop = true;
  steady.join();
  for (auto end = Clock::now() + 5s; received < sent && Clock::now() < end;) std::this_thread::sleep_for(10ms);
  auto pct = [&](int p, double q) {
    auto& v = lat[p];
    std::sort(v.begin(), v.end());
    return v.empty() ? 0.0 : static_cast<double>(v[std::min(v.size() - 1, static_cast<std::size_t>(q * static_cast<double>(v.size())))]) / 1000.0;
  };
  auto rise = [&](int p, double q) { return (pct(p, q) / std::max(pct(alone, q), 0.001) - 1) * 100; };
  bool ok = errors == 0 && received == sent && !lat[alone].empty() && !lat[limited].empty() && (a.max_rise <= 0 || rise(limited, 0.99) <= a.max_rise);
  json::object r{{"scenario", "tenants"}, {"steady_rate", a.rate}, {"steady_sent", sent.load()}, {"steady_received", received.load()}, {"steady_errors", errors.load()}, {"noisy_quotas", quotas}};
  const char* names[] = {"alone", "noisy_limited", "noisy_unlimited"};
  for (int p = 0; p < 3; ++p)
    r[names[p]] = json::object{{"samples", lat[p].size()}, {"p50_ms", pct(p, 0.5)}, {"p99_ms", pct(p, 0.99)}, {"p999_ms", pct(p, 0.999)},
                               {"noisy_published_per_s", static_cast<double>(noisy_n[p]) / std::max(noisy_s[p], 0.001)},
                               {"noisy_delivered_per_s", static_cast<double>(noisy_d[p]) / std::max(noisy_s[p], 0.001)}};
  r["p99_rise_percent"] = rise(limited, 0.99);
  r["p99_rise_unlimited_percent"] = rise(unlimited, 0.99);
  if (usage.is_object() && usage.as_object().contains("usage")) r["noisy_usage"] = usage.at("usage");
  r["ok"] = ok;
  std::cout << "RESULT " << json::serialize(r) << "\n";
  return ok ? 0 : 1;
}

int schema_micro(const Args& a) {
  auto with = R"({"type":"object","properties":{"id":{"type":"integer","minimum":0},"customer":{"type":"string","minLength":1},
    "amount":{"type":"number","exclusiveMinimum":0},"currency":{"enum":["EUR","USD","INR"]},
    "items":{"type":"array","items":{"type":"object","properties":{"sku":{"type":"string","pattern":"^[A-Z]{3}-[0-9]+$"},"qty":{"type":"integer","minimum":1}},"required":["sku","qty"]}}},
    "required":["id","customer","amount","currency","items"],"additionalProperties":false})";
  std::string without = with;
  without.replace(without.find(R"(,"pattern":"^[A-Z]{3}-[0-9]+$")"), std::strlen(R"(,"pattern":"^[A-Z]{3}-[0-9]+$")"), "");
  auto s1 = *JsonSchema::compile(json::parse(with));
  auto s2 = *JsonSchema::compile(json::parse(without));
  std::vector<std::string> jobs;
  for (std::uint64_t i = 0; i < 1000; ++i)
    jobs.push_back(std::format(R"({{"id":{},"customer":"customer-{}","amount":{}.5,"currency":"EUR","items":[{{"sku":"ABC-{}","qty":2}},{{"sku":"XYZ-7","qty":1}}]}})", i, i % 1000, i % 500 + 1, i % 97));
  auto n = std::max<std::uint64_t>(a.messages, 100'000);
  auto run = [&](const char* what, auto&& fn) {
    auto t0 = Clock::now();
    std::uint64_t ok = 0;
    for (std::uint64_t i = 0; i < n; ++i) ok += fn(jobs[i % jobs.size()]);
    auto us = secs(Clock::now() - t0) * 1e6 / static_cast<double>(n);
    std::cerr << std::format("{:<28} {:.3f} us/msg (ok {})\n", what, us, ok);
    return us;
  };
  json::object r{{"scenario", "schema-micro"}};
  r["parse_us"] = run("parse only", [](const std::string& j) {
    boost::system::error_code ec;
    auto v = json::parse(j, ec);
    return !ec && v.is_object();
  });
  r["validate_with_regex_us"] = run("parse + validate (pattern)", [&](const std::string& j) { return s1->validate(json::parse(j)); });
  r["validate_no_regex_us"] = run("parse + validate (no pattern)", [&](const std::string& j) { return s2->validate(json::parse(j)); });
  std::cout << "RESULT " << json::serialize(r) << std::endl;
  return 0;
}

}  // namespace

int main(int argc, char** argv) {
  ::signal(SIGPIPE, SIG_IGN);
  Args a;
  bool rate_set = false;
  for (int i = 1; i < argc; ++i) {
    std::string k = argv[i];
    if (i + 1 >= argc) return std::cerr << "missing value for " << k << "\n", 2;
    std::string v = argv[++i];
    if (k == "--daemon") a.daemon = v;
    else if (k == "--data") a.data = v;
    else if (k == "--scenario") a.scenario = v;
    else if (k == "--fsync") a.fsync = v;
    else if (k == "--port") a.port = std::stoi(v);
    else if (k == "--messages") a.messages = std::stoull(v);
    else if (k == "--size") a.size = std::stoull(v);
    else if (k == "--window") a.window = std::stoull(v);
    else if (k == "--lazy") a.lazy = v != "0";
    else if (k == "--ack") a.single_ack = v == "single";
    else if (k == "--producers") a.producers = std::stoi(v);
    else if (k == "--consumers") a.consumers = std::stoi(v);
    else if (k == "--per-producer") a.per_producer = std::stoi(v);
    else if (k == "--prefetch") a.prefetch = std::stoi(v);
    else if (k == "--drain-prefetch") a.drain_prefetch = std::stoi(v);
    else if (k == "--minutes") a.minutes = std::stoi(v);
    else if (k == "--rate") a.rate = std::stoi(v), rate_set = true;
    else if (k == "--seconds") a.seconds = std::stoi(v);
    else if (k == "--max-rise") a.max_rise = std::stod(v);
    else if (k == "--out") a.out = v;
    else return std::cerr << "unknown option " << k << "\n", 2;
  }
  a.daemon = fs::absolute(a.daemon).string();
  if (a.scenario == "depth") return depth_scenario(a);
  if (a.scenario == "concurrency") return concurrency_scenario(a);
  if (a.scenario == "soak") return soak_scenario(a);
  if (a.scenario == "schema") return schema_scenario(a);
  if (a.scenario == "tenants") {
    if (!rate_set) a.rate = 500;
    return tenants_scenario(a);
  }
  if (a.scenario == "schema-micro") return schema_micro(a);
  std::cerr << "scenario must be depth, concurrency, soak, schema or tenants\n";
  return 2;
}
