// Resource manager: detection, effective limits, admission control, pressure-driven
// protection, pool autoscaling and the API/CLI contract.
#include <atomic>
#include <thread>

#include "fixture.hpp"
#include "node_fixture.hpp"
#include "rstratix/common/exec.hpp"
#include "rstratix/node/resources.hpp"
#include "test.hpp"

using namespace rstratix;
namespace json = boost::json;

namespace {
void fast_loop(Config& c) {
  c.auth_required = false;
  c.resource_interval_ms = 50;
  c.scaling_cooldown_ms = 100;
}
json::object get(TestNode& n, const std::string& path) {
  auto [st, v] = n.api("GET", path);
  if (st != 200) throw rtest::Failure(path + " -> HTTP " + std::to_string(st));
  return v.as_object();
}
unsigned put(TestNode& n, const std::string& key, const std::string& value) {
  return n.api("PUT", "/api/v1/config/" + key, {}, {{"value", value}}).first;
}
std::unique_ptr<client::Client> connect(TestNode& n) {
  client::Options o;
  o.port = n.rt->tcp_port();
  auto c = client::Client::connect(o);
  if (!c) throw rtest::Failure("connect: " + c.error().message);
  return std::move(*c);
}
}  // namespace

TEST("resources/config values: auto, null, unlimited, units, dotted aliases") {
  Config c;
  CHECK(c.set("max_memory", "4GB"));
  CHECK_EQ(c.max_memory, 4ull << 30);
  CHECK(c.set("resources.memory.max_memory", "512 MiB"));
  CHECK_EQ(c.max_memory, 512ull << 20);
  CHECK(c.set("concurrency.max_connections", "200_000"));
  CHECK_EQ(c.max_connections, 200'000u);
  CHECK(c.set("max_connections", "null"));
  CHECK_EQ(c.max_connections, 0u);
  CHECK(c.set("max_tasks", "unlimited"));
  CHECK_EQ(c.max_tasks, std::numeric_limits<std::uint64_t>::max());
  CHECK(c.set("max_workers", "auto"));
  CHECK_EQ(c.max_workers, 0u);
  CHECK(!c.set("max_connections", "1M"));  // count suffixes are refused (only byte units)
  CHECK(!c.set("max_memory", "lots"));
  CHECK_EQ(Config::canonical_key("networking.max_connections_per_node"), "max_connections");
  c.memory_high_pct = 95;
  c.memory_critical_pct = 90;
  CHECK(!c.validate().ok());
}

TEST("resources/detection and effective limits with reasons and warnings") {
  TestNode n(fast_loop);
  auto r = get(n, "/api/v1/resources");
  auto det = r["detected"].as_object();
  CHECK(json::value_to<std::uint64_t>(det["cores_online"]) >= 1);
  CHECK(json::value_to<std::uint64_t>(det["memory_total"]) > 0);
  CHECK(json::value_to<std::uint64_t>(det["fd_soft"]) > 0);
  auto lim = r["limits"].as_object();
  for (auto* k : {"cores", "memory", "connections", "workers", "tasks", "blocking_threads"}) {
    CHECK(lim.contains(k));
    CHECK(!jsonu::str(lim[k].as_object(), "reason").empty());
  }
  CHECK_EQ(jsonu::str(lim["connections"].as_object(), "source"), "auto");
  CHECK(lim["tasks"].as_object()["value"].is_null());  // automatic = no fixed cap
  // a request beyond the descriptor limit is capped and explained
  auto fds = json::value_to<std::uint64_t>(det["fd_soft"]);
  CHECK_EQ(put(n, "concurrency.max_connections", std::to_string(fds * 4)), 200u);
  auto c = get(n, "/api/v1/resources")["limits"].as_object()["connections"].as_object();
  CHECK_EQ(jsonu::str(c, "source"), "configured");
  CHECK(json::value_to<std::uint64_t>(c["value"]) < fds);
  CHECK(jsonu::str(c, "warning").find("RLIMIT_NOFILE") != std::string::npos);
  CHECK_EQ(put(n, "max_connections", "unlimited"), 200u);
  CHECK(get(n, "/api/v1/resources")["limits"].as_object()["connections"].as_object()["value"].is_null());
  CHECK_EQ(put(n, "max_connections", "auto"), 200u);
  // invalid thresholds are rejected as a whole
  CHECK(put(n, "memory_high_pct", "99") >= 400u);
  // the API contract the dashboard relies on
  for (auto* p : {"/api/v1/scaling", "/api/v1/protection", "/api/v1/distribution", "/api/v1/metrics/resources", "/api/v1/workers",
                  "/api/v1/concurrency"})
    (void)get(n, p);
  auto sc = get(n, "/api/v1/scaling");
  CHECK(sc.contains("pools") && sc.contains("consumers") && sc.contains("thresholds"));
  auto pr = get(n, "/api/v1/protection");
  CHECK(pr["dimensions"].as_object().contains("memory"));
  CHECK(pr["actions"].as_object().contains("publish"));
}

TEST("resources/max_tasks and max_workers are exact admission limits") {
  TestNode n([](Config& c) {
    fast_loop(c);
    c.max_tasks = 5;
    c.max_workers = 2;
  });
  auto cl = connect(n);
  REQUIRE_OK(cl->admin({{"op", "queue.create"}, {"config", {{"name", "a"}}}}));
  REQUIRE_OK(cl->admin({{"op", "queue.create"}, {"config", {{"name", "b"}}}}));
  Message m;
  m.payload = "t";
  int ok = 0, refused = 0;
  for (int i = 0; i < 8; ++i) {
    auto r = cl->publish_queue(i % 2 ? "a" : "b", m);  // limit is node-wide, across queues
    if (r) ++ok;
    else if (r.error().code == Errc::limit_exceeded) ++refused;
  }
  CHECK_EQ(ok, 5);
  CHECK_EQ(refused, 3);
  // completing a task frees capacity
  auto got = REQUIRE_OK(cl->get("a", 1));
  REQUIRE_OK(cl->ack("a", got.front().tag, false, true));
  CHECK(cl->publish_queue("a", m).has_value());
  CHECK(!cl->publish_queue("a", m).has_value());
  // workers
  auto w1 = cl->consume("a", 1, [](client::Delivery) {});
  auto w2 = cl->consume("b", 1, [](client::Delivery) {});
  auto w3 = cl->consume("b", 1, [](client::Delivery) {});
  CHECK(w1.has_value() && w2.has_value());
  CHECK(!w3.has_value());
  if (!w3) CHECK(w3.error().message.find("worker limit") != std::string::npos);
  REQUIRE_OK(cl->cancel("a", *w1));
  CHECK(rtest::eventually([&] { return cl->consume("b", 1, [](client::Delivery) {}).has_value(); }));
  auto pr = get(n, "/api/v1/protection")["counters"].as_object();
  CHECK(json::value_to<std::uint64_t>(pr["tasks_rejected"]) >= 3);
  CHECK(json::value_to<std::uint64_t>(pr["workers_rejected"]) >= 1);
}

TEST("resources/connection admission: limit reached -> clear error, room again after close") {
  TestNode n([](Config& c) {
    fast_loop(c);
    c.max_connections = 3;
  });
  auto a = connect(n), b = connect(n), c = connect(n);
  client::Options o;
  o.port = n.rt->tcp_port();
  auto d = client::Client::connect(o);
  CHECK(!d.has_value());
  c.reset();
  CHECK(rtest::eventually([&] { return client::Client::connect(o).has_value(); }));
  CHECK(json::value_to<std::uint64_t>(get(n, "/api/v1/protection")["counters"].as_object()["connections_rejected"]) >= 1);
}

TEST("resources/memory pressure: producers refused (retryable), connections closed, then recovery") {
  TestNode n(fast_loop);
  auto cl = connect(n);
  REQUIRE_OK(cl->admin({{"op", "queue.create"}, {"config", {{"name", "q"}}}}));
  Message m;
  m.payload = "x";
  REQUIRE_OK(cl->publish_queue("q", m));
  // a budget far below the process' own memory: critical immediately
  CHECK_EQ(put(n, "max_memory", "1MB"), 200u);
  CHECK(rtest::eventually([&] { return jsonu::str(get(n, "/api/v1/protection"), "state") == "critical"; }));
  auto r = cl->publish_queue("q", m);
  CHECK(!r.has_value());
  if (!r) CHECK(r.error().code == Errc::unavailable);
  client::Options o;
  o.port = n.rt->tcp_port();
  CHECK(!client::Client::connect(o).has_value());
  // the management API stays reachable, and consumers keep draining work
  auto got = REQUIRE_OK(cl->get("q", 1));
  CHECK_EQ(got.size(), 1u);
  REQUIRE_OK(cl->ack("q", got.front().tag, false, true));
  // capacity back: levels step down after the cooldown, admission reopens
  CHECK_EQ(put(n, "max_memory", "auto"), 200u);
  CHECK(rtest::eventually([&] { return jsonu::str(get(n, "/api/v1/protection"), "state") == "ok"; }, std::chrono::seconds(5)));
  CHECK(cl->publish_queue("q", m).has_value());
  CHECK(client::Client::connect(o).has_value());
  bool saw = false;
  auto res = get(n, "/api/v1/resources");  // named: the loop must not outlive it
  for (auto& e : res["history"].as_array())
    saw |= jsonu::str(e.as_object(), "message").find("memory pressure ok -> ") != std::string::npos;
  CHECK(saw);
  // with automatic scaling off, pressure no longer gates (only configured limits apply)
  CHECK_EQ(put(n, "max_memory", "1MB"), 200u);
  CHECK_EQ(put(n, "resources_auto_scaling", "false"), 200u);
  std::this_thread::sleep_for(std::chrono::milliseconds(200));
  CHECK(cl->publish_queue("q", m).has_value());
}

TEST("resources/pages of mapped files are not the node's own memory: reading much history refuses nobody") {
  TestNode n([](Config& c) {
    fast_loop(c);
    c.segment_bytes = 4 << 20;
  });
  auto cl = connect(n);
  REQUIRE_OK(cl->admin({{"op", "stream.create"}, {"config", {{"name", "s"}}}}));
  constexpr int kBatches = 200;
  for (int i = 0; i < kBatches; ++i) {
    std::vector<Message> ms(16);
    for (auto& m : ms) m.payload.assign(64 << 10, static_cast<char>('a' + i % 26));
    REQUIRE_OK(cl->publish_batch("s", std::move(ms)));
  }
  std::uint64_t at = 0;
  while (at < kBatches * 16) {
    auto ms = REQUIRE_OK(cl->fetch("s", 0, at, 16, 1 << 20, 1000));
    if (!ms.empty()) at = ms.back().offset + 1;
  }
  auto usage = [&] { return get(n, "/api/v1/resources").at("usage").as_object(); };
  auto num = [](const json::object& o, const char* k) { return json::value_to<std::uint64_t>(o.at(k)); };
  constexpr std::uint64_t M = 1 << 20;
  CHECK(rtest::eventually([&] { auto u = usage(); return num(u, "rss_bytes") > num(u, "own_memory_bytes") + 150 * M; }));
  // A limit that the own memory keeps well, and that all resident pages exceed.
  auto limit = num(usage(), "own_memory_bytes") * 3 / 2;
  CHECK_EQ(put(n, "max_memory", std::to_string(limit)), 200u);
  for (int i = 0; i < 10; ++i, std::this_thread::sleep_for(std::chrono::milliseconds(50)))
    CHECK_EQ(jsonu::str(get(n, "/api/v1/resources").at("pressure").as_object(), "memory"), "ok");
  // The fast reading may count as network pressure on a slow card; that passes.
  Message m;
  m.payload = "x";
  CHECK(rtest::eventually([&] { return cl->publish_stream("s", m).has_value(); }));
}

TEST("resources/host short of memory: producers slowed, refused only when the broker holds the memory") {
  using node::memory_pressure_pct;
  constexpr std::uint64_t G = 1ull << 30;
  // plenty available on the host: the broker's own share decides
  CHECK_EQ(memory_pressure_pct(10, 32 * G, 8 * G, 80, 92), 10.0);
  CHECK_EQ(memory_pressure_pct(95, 32 * G, 8 * G, 80, 92), 95.0);
  // host under 5% available, the broker small (other processes took the memory): elevated
  // (delay producers), never critical (refusing publishes would free nothing)
  CHECK_EQ(memory_pressure_pct(2, 32 * G, G, 80, 92), 80.0);
  CHECK_EQ(memory_pressure_pct(39, 32 * G, G, 80, 92), 80.0);
  // host short and the broker holds a real share of its budget: critical
  CHECK_EQ(memory_pressure_pct(40, 32 * G, G, 80, 92), 92.0);
  // unknown host size: own share only
  CHECK_EQ(memory_pressure_pct(30, 0, 0, 80, 92), 30.0);
  // configurable: host_memory_low_pct 10 (2 GiB of 32 counts as short), host_memory_critical_own_pct 90
  CHECK_EQ(memory_pressure_pct(50, 32 * G, 2 * G, 80, 92, 10, 90), 80.0);
  CHECK_EQ(memory_pressure_pct(90, 32 * G, 2 * G, 80, 92, 10, 90), 92.0);
  CHECK_EQ(memory_pressure_pct(50, 32 * G, 2 * G, 80, 92, 5, 40), 50.0);  // 6 % available: not short at 5 %
  // host_memory_low_pct 0: host memory never counts
  CHECK_EQ(memory_pressure_pct(50, 32 * G, 0, 80, 92, 0, 40), 50.0);
}

TEST("resources/worker pools grow on demand within bounds and freeze under pressure") {
  auto& r = exec::Router::instance();
  r.stop();
  CHECK(r.configure({4, 0, 1000, "", 0}));
  std::atomic<int> running{0}, peak{0};
  std::atomic<bool> release{false};
  for (int i = 0; i < 10; ++i)
    r.post("diagnostics", [&] {
      auto now = ++running;
      for (auto p = peak.load(); now > p && !peak.compare_exchange_weak(p, now);) {}
      while (!release) std::this_thread::sleep_for(std::chrono::milliseconds(1));
      --running;
    });
  CHECK(rtest::eventually([&] { return peak.load() == 4; }));
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  CHECK_EQ(peak.load(), 4);  // never above the configured maximum
  release = true;
  CHECK(rtest::eventually([&] { return running.load() == 0; }));
  r.stop();
  CHECK(r.configure({4, 0, 1000, "", 0}));
  r.set_growth_frozen(true);
  release = false;
  peak = 0;
  for (int i = 0; i < 6; ++i)
    r.post("diagnostics", [&] {
      auto now = ++running;
      for (auto p = peak.load(); now > p && !peak.compare_exchange_weak(p, now);) {}
      while (!release) std::this_thread::sleep_for(std::chrono::milliseconds(1));
      --running;
    });
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  CHECK_EQ(peak.load(), 1);  // frozen: the pool keeps its one thread, work stays queued (not lost)
  r.set_growth_frozen(false);
  release = true;
  CHECK(rtest::eventually([&] { return running.load() == 0; }));
  r.stop();
  CHECK(r.configure({}));
}

TEST("resources/consumer-scaling advice follows backlog and processing time") {
  TestNode n(fast_loop);
  auto cl = connect(n);
  REQUIRE_OK(cl->admin({{"op", "queue.create"}, {"config", {{"name", "jobs"}}}}));
  Message m;
  m.payload = "j";
  for (int i = 0; i < 50; ++i) REQUIRE_OK(cl->publish_queue("jobs", m));
  CHECK(rtest::eventually([&] {
    auto scaling = get(n, "/api/v1/scaling");  // named: the loop must not outlive it
    for (auto& q : scaling["consumers"].as_array())
      if (jsonu::str(q.as_object(), "queue") == "jobs" && json::value_to<std::uint64_t>(q.as_object().at("desired")) >= 1 &&
          json::value_to<std::uint64_t>(q.as_object().at("backlog")) == 50)
        return true;
    return false;
  }));
  CHECK_EQ(put(n, "consumers_max", "3"), 200u);
  CHECK_EQ(put(n, "consumers_min", "2"), 200u);
  CHECK(rtest::eventually([&] {
    auto scaling = get(n, "/api/v1/scaling");  // named: the loop must not outlive it
    for (auto& q : scaling["consumers"].as_array())
      if (jsonu::str(q.as_object(), "queue") == "jobs") {
        auto d = json::value_to<std::uint64_t>(q.as_object().at("desired"));
        return d >= 2 && d <= 3;
      }
    return false;
  }));
}

TEST("resources/producer delay: grows under critical pressure, bounded, released gradually") {
  using node::next_publish_delay_us;
  constexpr std::uint32_t base = 5000, max = 100'000;
  CHECK_EQ(next_publish_delay_us(0, Pressure::ok, base, max), 0u);
  CHECK_EQ(next_publish_delay_us(0, Pressure::elevated, base, max), base);
  CHECK_EQ(next_publish_delay_us(base, Pressure::elevated, base, max), base);  // steady while elevated
  std::uint32_t d = base;
  std::vector<std::uint32_t> up;
  for (int i = 0; i < 5; ++i) up.push_back(d = next_publish_delay_us(d, Pressure::critical, base, max));
  CHECK(up == (std::vector<std::uint32_t>{20'000, 40'000, 80'000, 100'000, 100'000}));
  CHECK_EQ(next_publish_delay_us(d, Pressure::elevated, base, max), 50'000u);
  int steps = 0;
  for (; d && steps < 50; ++steps) {
    auto n = next_publish_delay_us(d, Pressure::ok, base, max);
    CHECK(n <= d / 2);
    d = n;
  }
  CHECK_EQ(d, 0u);
  CHECK(steps >= 5 && steps <= 10);
  CHECK_EQ(next_publish_delay_us(0, Pressure::critical, 0, 0), 0u);  // no delay configured
}

TEST("resources/slow durable writes slow producers, never refuse them, then recover") {
  TestNode n([](Config& c) {
    fast_loop(c);
    c.disk_latency_high_ms = 1000, c.disk_latency_critical_ms = 4000;
    c.backpressure_delay_ms = 1, c.backpressure_max_delay_ms = 8;
  });
  auto cl = connect(n);
  REQUIRE_OK(cl->admin({{"op", "queue.create"}, {"config", {{"name", "q"}}}}));
  auto& h = metrics::Registry::global().histogram("rstratix_fsync_seconds");
  // Syncs of 8 s, as a failing disk reports them, until the controller reacts.
  CHECK(rtest::eventually([&] {
    for (int i = 0; i < 200; ++i) h.observe_us(8'000'000);
    auto p = get(n, "/api/v1/protection");
    return jsonu::str(p["dimensions"].as_object()["disk_latency"].as_object(), "level") == "critical";
  }));
  Message m;
  m.payload = "x";
  CHECK(cl->publish_queue("q", m).has_value());
  auto p = get(n, "/api/v1/protection");
  CHECK_EQ(jsonu::str(p["actions"].as_object(), "publish"), "delayed");
  CHECK(p["actions"].as_object()["publish_delay_ms"].to_number<double>() <= 8.0);
  CHECK(rtest::eventually([&] {
    auto q = get(n, "/api/v1/protection");
    return jsonu::str(q, "state") == "ok" && jsonu::str(q["actions"].as_object(), "publish") == "normal";
  }, std::chrono::seconds(10)));
}
