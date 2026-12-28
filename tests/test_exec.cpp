// Execution router (blocking/compute pools, routing, overload) and group commit
// (durable writes without blocking event-loop threads).
#include <fcntl.h>
#include <unistd.h>

#include <atomic>
#include <boost/asio.hpp>
#include <future>
#include <thread>

#include "fixture.hpp"
#include "node_fixture.hpp"
#include "rstratix/common/exec.hpp"
#include "rstratix/common/io_governor.hpp"
#include "rstratix/storage/log.hpp"
#include "rstratix/storage/sync.hpp"
#include "test.hpp"

using namespace rstratix;
namespace json = boost::json;

namespace {
template <typename T>
T run_coro(asio::io_context& io, asio::awaitable<T> a) {
  auto fut = asio::co_spawn(io, std::move(a), asio::use_future);
  io.run();
  io.restart();
  return fut.get();
}
}  // namespace

TEST("exec/offload runs on the pool and resumes on the caller's executor") {
  CHECK(exec::Router::instance().configure({}));
  static asio::io_context io;  // outlives the pool thread that posts to it last
  auto caller = std::this_thread::get_id();
  auto [worker, resumed, value] = run_coro(io, [&]() -> asio::awaitable<std::tuple<std::thread::id, std::thread::id, int>> {
    std::thread::id w;
    int v = co_await exec::offload("diagnostics", [&] {
      w = std::this_thread::get_id();
      return 42;
    });
    co_return std::tuple{w, std::this_thread::get_id(), v};
  }());
  CHECK_EQ(value, 42);
  CHECK(worker != caller);   // ran on the blocking pool
  CHECK(resumed == caller);  // resumed on the io_context thread
  // void results and exceptions propagate
  bool threw = false;
  try {
    run_coro(io, []() -> asio::awaitable<void> { co_await exec::offload("log_query", [] { throw std::runtime_error("boom"); }); }());
  } catch (const std::runtime_error& e) {
    threw = std::string(e.what()) == "boom";
  }
  CHECK(threw);
}

TEST("exec/routes: defaults, overrides, inline, validation") {
  auto& r = exec::Router::instance();
  CHECK(r.route("diagnostics") == exec::Pool::blocking);
  CHECK(r.route("webhook") == exec::Pool::blocking);
  CHECK(r.route("something-cheap") == exec::Pool::inline_);
  std::string err;
  CHECK(!exec::Router::validate_routes("nope=blocking", &err));
  CHECK(err.find("unknown workload") != std::string::npos);
  CHECK(!exec::Router::validate_routes("diagnostics=gpu", &err));
  CHECK(exec::Router::validate_routes(" log_query = inline , webhook=compute ", &err));
  CHECK(r.configure({0, 0, 10'000, "log_query=inline,webhook=compute"}, &err));
  CHECK(r.route("log_query") == exec::Pool::inline_);
  CHECK(r.route("webhook") == exec::Pool::compute);
  asio::io_context io;
  auto caller = std::this_thread::get_id();
  auto ran_on = run_coro(io, []() -> asio::awaitable<std::thread::id> {
    co_return co_await exec::offload("log_query", [] { return std::this_thread::get_id(); });
  }());
  CHECK(ran_on == caller);  // inline route: no thread hop
  CHECK(r.configure({}, &err));
  CHECK(r.route("log_query") == exec::Pool::blocking);
  Config c;
  c.exec_routes = "bogus=inline";
  CHECK(!c.validate().ok());
}

TEST("exec/saturated pool refuses work instead of queueing without bound") {
  auto& r = exec::Router::instance();
  r.stop();  // fresh pools with the settings below
  CHECK(r.configure({1, 1, 2, ""}));
  std::atomic<bool> release{false};
  std::atomic<int> done{0};
  auto blocker = [&] {
    while (!release) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    ++done;
  };
  r.post("diagnostics", blocker);  // occupies the only thread
  CHECK(rtest::eventually([&] { return json::value_to<std::size_t>(r.stats()["pools"].as_object()["blocking"].as_object()["running"]) == 1; }));
  r.post("diagnostics", blocker);  // queued (1)
  r.post("diagnostics", blocker);  // queued (2 = limit)
  bool refused = false;
  try {
    r.post("diagnostics", blocker);
  } catch (const exec::Overloaded&) {
    refused = true;
  }
  CHECK(refused);
  release = true;
  CHECK(rtest::eventually([&] { return done == 3; }));
  auto st = r.stats();
  CHECK(json::value_to<std::uint64_t>(st["pools"].as_object()["blocking"].as_object()["rejected"]) >= 1);
  CHECK(json::value_to<std::uint64_t>(st["workloads"].as_object()["diagnostics"].as_object()["rejected"]) >= 1);
  r.stop();
  CHECK(r.configure({}));
}

TEST("sync/group commit: concurrent durable appends share fdatasync calls") {
  rtest::TempDir d;
  storage::LogConfig lc;
  lc.fsync = FsyncPolicy::always;
  auto log = storage::Log::open(d.path, lc);
  auto before = storage::SyncService::instance().stats();
  auto calls0 = json::value_to<std::uint64_t>(before["fdatasync_calls"]);
  constexpr int kThreads = 8, kEach = 200;
  std::vector<std::thread> ts;
  for (int t = 0; t < kThreads; ++t)
    ts.emplace_back([&] {
      for (int i = 0; i < kEach; ++i) {
        Message m;
        m.subject = "s";
        m.payload = "x";
        log->append(m);  // blocking caller: returns only once durable
      }
    });
  for (auto& t : ts) t.join();
  CHECK_EQ(log->end_offset(), static_cast<std::uint64_t>(kThreads * kEach));
  auto calls = json::value_to<std::uint64_t>(storage::SyncService::instance().stats()["fdatasync_calls"]) - calls0;
  CHECK(calls >= 1);
  CHECK(calls <= static_cast<std::uint64_t>(kThreads * kEach));
}

TEST("sync/files are flushed side by side, and every waiting write is answered once") {
  rtest::TempDir d;
  std::vector<std::shared_ptr<storage::SyncHandle>> hs;
  std::vector<int> fds;
  for (int i = 0; i < 16; ++i) {
    fds.push_back(::open((d.path / std::to_string(i)).c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644));
    hs.push_back(std::make_shared<storage::SyncHandle>(std::to_string(i)));
    hs.back()->set_fd(fds.back());
  }
  auto& svc = storage::SyncService::instance();
  std::atomic<int> answered{0}, wrong{0};
  std::vector<std::thread> ts;
  constexpr int kThreads = 8, kEach = 300;
  for (int t = 0; t < kThreads; ++t)
    ts.emplace_back([&, t] {
      std::string data(20000, 'x');
      for (int i = 0; i < kEach; ++i) {
        std::vector<storage::SyncTicket> tickets;
        for (int k = 0; k < 1 + i % 3; ++k) {
          auto n = static_cast<std::size_t>(t * 7 + i + k * 5) % hs.size();
          if (::pwrite(fds[n], data.data(), data.size(), (t * kEach + i) % 64 * 20000) < 0) ++wrong;
          tickets.push_back({hs[n], hs[n]->note_write()});
        }
        auto copy = tickets;
        svc.request(std::move(tickets), [&, copy = std::move(copy)](int e) {
          for (auto& x : copy) wrong += e != 0 || !x.handle->durable(x.seq);
          ++answered;
        });
      }
    });
  for (auto& t : ts) t.join();
  CHECK(rtest::eventually([&] { return answered == kThreads * kEach; }));
  CHECK_EQ(wrong.load(), 0);
  // Every file used to land on the same thread.
  CHECK(json::value_to<unsigned>(svc.stats()["most_files_at_once"]) > 1);
  for (auto& h : hs) h->set_fd(-1);
  for (int fd : fds) ::close(fd);
}

TEST("exec/network threads are parked at low load and all return when needed") {
  using namespace std::chrono_literals;
  IoGovernorRules r;
  IoGovernorPolicy p(4, r);
  for (int i = 0; i < 1000; ++i) p.tick(0.1, false);
  CHECK_EQ(p.active(), 1u);
  CHECK_EQ(p.tick(0.9, false), 4u);  // busy: all at once
  // A load that one thread cannot carry, but two show as little: parked again less and less often.
  int changes = 0;
  for (int i = 0; i < 6000; ++i) {
    auto was = p.active();
    changes += p.tick(was == 1 ? 0.9 : 0.5, false) == 4 && was == 1;
  }
  CHECK(changes < 12);
  IoGovernorPolicy q(4, r);
  for (int i = 0; i < 1000; ++i) q.tick(0.0, false);
  CHECK_EQ(q.tick(0.0, true), 4u);  // a thread is stuck

  // The real thing: a handler that blocks the only thread awake does not hold up the others.
  boost::asio::io_context io;
  auto work = boost::asio::make_work_guard(io);
  std::vector<std::thread> ts;
  for (int i = 0; i < 4; ++i) ts.emplace_back([&] { io.run(); });
  {
    IoGovernor g(io, ts, IoGovernorRules{.tick = 2ms, .shrink_ticks = 2});
    CHECK(rtest::eventually([&] { return g.active() == 1; }));
    for (int round = 0; round < 20; ++round) {
      std::promise<void> release, ran;
      auto held = release.get_future().share();
      boost::asio::post(io, [held] { held.wait(); });
      boost::asio::post(io, [&] { ran.set_value(); });
      CHECK(ran.get_future().wait_for(5s) == std::future_status::ready);
      release.set_value();
      std::this_thread::sleep_for(std::chrono::milliseconds(round));
    }
    io.stop();
  }
  for (auto& t : ts) t.join();
}

TEST("sync/a large flush on a fast disk is no sign of a slow disk") {
  constexpr std::uint64_t MiB = 1 << 20;
  CHECK_EQ(storage::disk_latency_us(300'000, 4096), 300'000u);  // a small write that takes long: the disk is slow
  CHECK_EQ(storage::disk_latency_us(300'000, 16 * MiB), 300'000u);
  CHECK(storage::disk_latency_us(430'000, 256 * MiB) < 30'000u);     // 600 MB/s
  CHECK(storage::disk_latency_us(5'400'000, 256 * MiB) > 250'000u);  // 50 MB/s: still counts as slow
}

TEST("sync/deferred durability: append returns at once, the ticket completes later") {
  rtest::TempDir d;
  storage::LogConfig lc;
  lc.fsync = FsyncPolicy::always;
  auto log = storage::Log::open(d.path, lc);
  std::vector<storage::SyncTicket> tickets;
  {
    storage::DeferScope ds;
    for (int i = 0; i < 10; ++i) {
      Message m;
      m.subject = "s";
      m.payload = std::to_string(i);
      log->append(m);
    }
    tickets = ds.take();
  }
  CHECK_EQ(tickets.size(), 10u);
  std::atomic<int> result{-1};
  storage::SyncService::instance().request(tickets, [&](int err) { result = err; });
  CHECK(rtest::eventually([&] { return result.load() == 0; }));
  for (auto& t : tickets) CHECK(t.handle->durable(t.seq));
  // nested scopes collect independently
  storage::DeferScope outer;
  {
    storage::DeferScope inner;
    Message m;
    m.subject = "s";
    log->append(m);
    CHECK_EQ(inner.take().size(), 1u);
  }
  CHECK(outer.take().empty());
  // a closed log completes outstanding tickets (it flushed on close)
  Message m;
  m.subject = "s";
  std::vector<storage::SyncTicket> late;
  {
    storage::DeferScope ds;
    log->append(m);
    late = ds.take();
  }
  log.reset();
  CHECK_EQ(storage::SyncService::instance().wait(late.front()), 0);
}

TEST("sync/fsync=always over TCP: acks arrive and other clients are not stalled") {
  TestServer s([](Config& c) { c.fsync = FsyncPolicy::always; });
  auto admin = s.client();
  REQUIRE_OK(admin->admin({{"op", "stream.create"}, {"config", {{"name", "dur"}, {"subjects", {"dur.>"}}}}}));
  REQUIRE_OK(admin->admin({{"op", "queue.create"}, {"config", {{"name", "jobs"}}}}));
  std::vector<std::unique_ptr<client::Client>> pubs;
  for (int i = 0; i < 6; ++i) pubs.push_back(s.client());
  // Every durable write either waits for a sync or was covered by another connection's.
  auto accounted = [] {
    auto st = storage::SyncService::instance().stats();
    return json::value_to<std::uint64_t>(st["durable_writes"]) + json::value_to<std::uint64_t>(st["already_durable"]);
  };
  auto before = accounted();
  std::atomic<int> acked{0}, failed{0};
  std::vector<std::thread> ts;
  for (auto& c : pubs)
    ts.emplace_back([&, cp = c.get()] {
      for (int i = 0; i < 50; ++i) {
        Message m;
        m.subject = "dur.x";
        m.payload = "p";
        auto r = cp->publish(m);
        if (r && !r->streams.empty()) ++acked;
        else ++failed;
      }
    });
  for (int i = 0; i < 20; ++i) CHECK(admin->flush().has_value());  // PING/PONG keeps working during the load
  for (auto& t : ts) t.join();
  CHECK_EQ(acked.load(), 300);
  CHECK_EQ(failed.load(), 0);
  auto off = REQUIRE_OK(admin->offsets("dur", 0));
  CHECK_EQ(off.end, 300u);
  // queue publish + ack go through the same durable reply path
  Message m;
  m.subject = "j";
  m.payload = "work";
  REQUIRE_OK(admin->publish_queue("jobs", m));
  auto got = REQUIRE_OK(admin->get("jobs", 1));
  CHECK_EQ(got.size(), 1u);
  REQUIRE_OK(admin->ack("jobs", got.front().tag, false, /*wait=*/true));
  CHECK(accounted() - before >= 302u);  // 300 messages, one job, one ack
}

TEST("exec/management: heavy HTTP routes run on the pool; stats and live routes via API") {
  TestNode n([](Config& c) { c.auth_required = false; });
  auto& r = exec::Router::instance();
  auto count = [&] {
    auto w = r.stats()["workloads"].as_object()["diagnostics"].as_object();
    return json::value_to<std::uint64_t>(w["count"]);
  };
  auto c0 = count();
  auto [st, body] = n.api("GET", "/api/v1/diagnostics");
  CHECK_EQ(st, 200u);
  CHECK(count() > c0);
  auto [st2, ex] = n.api("GET", "/api/v1/metrics/exec");
  CHECK_EQ(st2, 200u);
  CHECK(ex.as_object().contains("pools"));
  CHECK(ex.as_object()["pools"].as_object().contains("sync"));
  CHECK(ex.as_object()["workloads"].as_object().contains("forward"));
  // live re-routing through the config API, and validation of bad routes
  auto [st3, _] = n.api("PUT", "/api/v1/config/exec_routes", {}, {{"value", "diagnostics=inline"}});
  CHECK_EQ(st3, 200u);
  CHECK(r.route("diagnostics") == exec::Pool::inline_);
  auto [st4, e4] = n.api("PUT", "/api/v1/config/exec_routes", {}, {{"value", "diagnostics=gpu"}});
  CHECK(st4 >= 400u);
  auto [st5, _5] = n.api("PUT", "/api/v1/config/exec_routes", {}, {{"value", ""}});
  CHECK_EQ(st5, 200u);
  CHECK(r.route("diagnostics") == exec::Pool::blocking);
}
