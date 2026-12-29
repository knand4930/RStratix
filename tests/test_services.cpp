#include <atomic>

#include "rstratix/ops/service.hpp"
#include "rstratix/ops/sysinfo.hpp"
#include "test.hpp"

using namespace rstratix;
using namespace rstratix::ops;

TEST("services/lifecycle, dependencies, cascade, disable") {
  ServiceManager m;
  std::atomic<int> ticks{0};
  auto base = std::make_shared<CallbackService>("base", "core", "", std::vector<std::string>{}, CallbackService::Hooks{});
  auto worker = std::make_shared<LoopService>("worker", "worker", "", std::vector<std::string>{"base"}, [] { return std::int64_t{5}; },
                                              [&](std::stop_token) { ++ticks; });
  m.add(base);
  m.add(worker);
  REQUIRE_OK(m.start("worker"));  // starts its dependency first
  CHECK(base->running());
  CHECK(rtest::eventually([&] { return ticks > 3; }));
  CHECK_EQ(worker->threads().size(), 1u);
  CHECK(worker->health().healthy);
  auto r = m.stop("base");
  CHECK(!r);
  CHECK(r.error().code == Errc::conflict);
  REQUIRE_OK(m.stop("base", "test", true));  // cascade
  CHECK(!worker->running());
  REQUIRE_OK(m.restart("worker"));
  CHECK(worker->running());
  CHECK_EQ(worker->restarts(), 1u);
  REQUIRE_OK(m.set_enabled("worker", false));
  CHECK(worker->state() == ServiceState::disabled);
  CHECK(!m.start("worker"));
  REQUIRE_OK(m.set_enabled("worker", true));
  CHECK(worker->running());
  CHECK(!m.events().empty());
  m.stop_all();
  CHECK(!worker->running());
}

TEST("services/crash is detected and auto-restarted with backoff, then gives up") {
  ServiceManager m;
  m.max_restarts = 2;
  std::atomic<int> runs{0};
  auto flaky = std::make_shared<LoopService>("flaky", "worker", "", std::vector<std::string>{}, [] { return std::int64_t{5}; },
                                             [&](std::stop_token) {
                                               ++runs;
                                               throw std::runtime_error("boom");
                                             });
  m.add(flaky);
  REQUIRE_OK(m.start("flaky"));
  CHECK(rtest::eventually([&] { return flaky->state() == ServiceState::failed; }));
  CHECK_EQ(flaky->last_error(), "boom");
  CHECK(!flaky->health().healthy);
  m.supervise_once();  // within backoff (500 ms): no restart yet
  CHECK_EQ(flaky->restarts(), 0u);
  CHECK(rtest::eventually([&] {
    m.supervise_once();
    return flaky->restarts() >= 2;
  }, std::chrono::seconds(5)));
  CHECK(rtest::eventually([&] { return flaky->state() == ServiceState::failed; }));
  std::this_thread::sleep_for(std::chrono::milliseconds(2200));
  m.supervise_once();
  CHECK_EQ(flaky->restarts(), 2u);  // restart limit reached: stays failed for an operator
  REQUIRE_OK(m.restart("flaky"));   // manual recovery still possible
  CHECK(rtest::eventually([&] { return runs.load() >= 4; }));
  m.stop_all();
}

TEST("services/a worker that crashes while its service is starting is failed, not running") {
  struct AtOnce : Service {
    AtOnce() : Service("at-once", "worker", "", {}) {}
    void on_start() override { fail("boom"); }  // as a worker thread does that is faster than start()
    void on_stop() override {}
  };
  ServiceManager m;
  auto s = std::make_shared<AtOnce>();
  m.add(s);
  (void)m.start("at-once");
  CHECK(s->state() == ServiceState::failed);
  CHECK(!s->health().healthy);
  CHECK_EQ(s->last_error(), "boom");
  std::this_thread::sleep_for(std::chrono::milliseconds(600));
  m.supervise_once();
  CHECK_EQ(s->restarts(), 1u);  // the supervisor sees it
}

TEST("services/process introspection reads real OS data") {
  auto p = ops::process_stats();
  CHECK(p.pid > 0);
  CHECK(p.rss_bytes > 0);
  CHECK(p.threads >= 1);
  CHECK(p.open_fds > 0);
  CHECK(p.start_time_ms > 0);
  auto s = ops::system_stats();
  CHECK(s.cpus > 0);
  CHECK(s.mem_total > 0);
  auto ts = ops::thread_stats();
  bool found = false;
  for (auto& t : ts) found |= t.tid == ops::current_tid();
  CHECK(found);
  CHECK(ops::disk_stats("/").total > 0);
}
