// rstratix-crashtest: persistence reliability under process crashes and a full disk.
//
// Starts the real rstratixd as a child process, drives load with acknowledgements,
// kills the broker with SIGKILL at a random moment, restarts it on the same data
// directory and verifies the guarantees:
//
//   stream    every acknowledged publish is present after the crash, no duplicates,
//             storage CRC verification passes
//   queue     no acknowledged-as-published job is lost; no job whose ack the broker
//             confirmed reappears (at-least-once without resurrection)
//   diskfull  with RLIMIT_FSIZE, writes beyond the limit are refused with an error,
//             the broker stays up, and everything acknowledged earlier is intact
//
//   rstratix-crashtest --daemon build/rstratixd --data /var/tmp/rsx-crash --scenario stream|queue|diskfull|all
//                      [--iterations 20] [--fsync interval|always|never] [--port 18420] [--seed N]
//
// Exit code 0 only if every check passed. Process crashes are tested here; power loss
// additionally depends on fdatasync (fsync=always, or the interval window).
#include <signal.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <format>
#include <iostream>
#include <map>
#include <mutex>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "rstratix/client/client.hpp"

namespace fs = std::filesystem;
using namespace std::chrono_literals;
using namespace rstratix;

namespace {

struct Args {
  std::string daemon = "rstratixd", data = "rstratix-crashtest-data", scenario = "all", fsync = "interval";
  int iterations = 20, port = 18420;
  std::uint64_t seed = 0;
};

std::uint64_t g_failures = 0;
void fail(const std::string& what) {
  ++g_failures;
  std::cout << "  FAIL " << what << std::endl;
}

class Server {
 public:
  Server(const Args& a, std::uint64_t fsize_limit = 0) : a_(a), fsize_(fsize_limit) {}
  ~Server() { kill(SIGKILL); }
  void start() {
    pid_ = ::fork();
    if (pid_ == 0) {
      if (fsize_) {
        rlimit rl{fsize_, fsize_};
        ::setrlimit(RLIMIT_FSIZE, &rl);
      }
      auto log = fs::path(a_.data) / "rstratixd.log";
      if (auto* f = std::freopen(log.c_str(), "a", stderr)) (void)f;
      std::vector<std::string> args = {a_.daemon, "--profile=standard", "--data_dir=" + a_.data, "--tcp_port=" + std::to_string(a_.port),
                                       "--http_port=" + std::to_string(a_.port + 60), "--auth_required=false", "--fsync=" + a_.fsync,
                                       "--tcp_host=127.0.0.1", "--http_host=127.0.0.1"};
      std::vector<char*> argv;
      for (auto& s : args) argv.push_back(s.data());
      argv.push_back(nullptr);
      ::execv(a_.daemon.c_str(), argv.data());
      std::perror("execv");
      std::_Exit(127);
    }
  }
  std::unique_ptr<client::Client> connect(std::chrono::milliseconds wait = 15s) {
    auto end = std::chrono::steady_clock::now() + wait;
    client::Options o;
    o.port = static_cast<std::uint16_t>(a_.port);
    o.client_id = "crashtest";
    while (std::chrono::steady_clock::now() < end) {
      if (auto c = client::Client::connect(o)) return std::move(*c);
      std::this_thread::sleep_for(50ms);
    }
    return nullptr;
  }
  void kill(int sig) {
    if (pid_ <= 0) return;
    ::kill(pid_, sig);
    int st = 0;
    ::waitpid(pid_, &st, 0);
    pid_ = -1;
  }
  bool alive() const { return pid_ > 0 && ::kill(pid_, 0) == 0; }

 private:
  const Args& a_;
  std::uint64_t fsize_;
  pid_t pid_ = -1;
};

std::string id_payload(std::uint64_t id) { return std::format("id:{:016x}", id); }
std::uint64_t parse_id(const std::string& p) { return p.size() == 19 ? std::stoull(p.substr(3), nullptr, 16) : ~0ull; }

// ------------------------------------------------------------------ stream
void stream_scenario(const Args& a, std::mt19937_64& rng) {
  std::cout << "stream: " << a.iterations << " crash iterations, fsync=" << a.fsync << std::endl;
  std::set<std::uint64_t> acked;  // acknowledged across all iterations
  std::uint64_t next_id = 1;
  for (int it = 0; it < a.iterations; ++it) {
    Server srv(a);
    srv.start();
    auto admin = srv.connect();
    if (!admin) return fail("broker did not start");
    (void)admin->admin({{"op", "stream.create"}, {"config", {{"name", "crash"}, {"partitions", 4}, {"dedup_window_ms", 0}}}});
    // verify everything acknowledged so far survived the previous crash
    std::multiset<std::uint64_t> present;
    for (std::uint32_t part = 0; part < 4; ++part) {
      auto off = admin->offsets("crash", part, -1);
      std::uint64_t at = off ? off->at : 0;
      for (;;) {
        auto ms = admin->fetch("crash", part, at, 5000);
        if (!ms || ms->empty()) break;
        for (auto& m : *ms) {
          present.insert(parse_id(m.payload));
          at = m.offset + 1;
        }
      }
    }
    std::size_t lost = 0, dups = 0;
    for (auto id : acked) lost += !present.contains(id);
    for (auto it2 = present.begin(); it2 != present.end(); it2 = present.upper_bound(*it2)) dups += present.count(*it2) > 1;
    auto v = admin->admin({{"op", "verify"}});
    bool crc_ok = v && v->as_object().at("ok").as_bool();
    std::cout << std::format("  iteration {:>2}: {} acknowledged so far, {} stored, lost {}, duplicates {}, CRC {}", it, acked.size(),
                             present.size(), lost, dups, crc_ok ? "ok" : "FAILED")
              << std::endl;
    if (lost) fail(std::format("stream: {} acknowledged messages lost", lost));
    if (dups) fail(std::format("stream: {} duplicated messages", dups));
    if (!crc_ok) fail("stream: storage verification failed");
    // load + crash
    std::atomic<bool> stop{false};
    std::mutex mu;
    std::vector<std::thread> ts;
    std::atomic<std::uint64_t> ids{next_id};
    for (int t = 0; t < 4; ++t)
      ts.emplace_back([&] {
        auto c = srv.connect(2s);
        if (!c) return;
        while (!stop) {
          auto id = ids.fetch_add(1);
          Message m;
          m.subject = "crash";
          m.payload = id_payload(id);
          m.key = std::to_string(id % 97);
          if (auto r = c->publish_stream("crash", std::move(m)); r) {
            std::lock_guard lk(mu);
            acked.insert(id);  // the broker acknowledged it: it must survive
          } else {
            break;  // broker gone
          }
        }
      });
    std::this_thread::sleep_for(std::chrono::milliseconds(200 + rng() % 1300));
    srv.kill(SIGKILL);
    stop = true;
    for (auto& t : ts) t.join();
    next_id = ids.load();
  }
  // final check after the last crash
  Server srv(a);
  srv.start();
  auto admin = srv.connect();
  if (!admin) return fail("broker did not restart after the last crash");
  std::set<std::uint64_t> present;
  for (std::uint32_t part = 0; part < 4; ++part) {
    std::uint64_t at = 0;
    if (auto off = admin->offsets("crash", part, -1)) at = off->at;
    for (;;) {
      auto ms = admin->fetch("crash", part, at, 5000);
      if (!ms || ms->empty()) break;
      for (auto& m : *ms) present.insert(parse_id(m.payload)), at = m.offset + 1;
    }
  }
  std::size_t lost = 0;
  for (auto id : acked) lost += !present.contains(id);
  std::cout << std::format("stream result: {} acknowledged publishes across {} SIGKILLs, lost {}", acked.size(), a.iterations, lost) << std::endl;
  if (lost) fail("stream: acknowledged messages lost after the final crash");
}

// ------------------------------------------------------------------ queue
void queue_scenario(const Args& a, std::mt19937_64& rng) {
  std::cout << "queue: " << a.iterations << " crash iterations, fsync=" << a.fsync << std::endl;
  // ack_unknown: the ack was sent but its reply never came (broker killed meanwhile); the
  // job may or may not be settled, so it counts neither as lost nor as resurrected.
  std::set<std::uint64_t> published, confirmed_acked, ack_unknown;
  std::uint64_t next_id = 1;
  auto drain_check = [&](client::Client& c, int it) {
    // Pull everything currently in the queue without acknowledging (it stays queued).
    std::set<std::uint64_t> present;
    auto info = c.admin({{"op", "queue.info"}, {"name", "crashq"}});
    std::uint64_t depth = 0;
    if (info) {
      auto& o = info->as_object();
      depth = o.at("ready").to_number<std::uint64_t>() + o.at("unacked").to_number<std::uint64_t>() + o.at("delayed").to_number<std::uint64_t>();
    }
    // Pull in rounds until the queue is empty (a single pull is capped).
    for (;;) {
      auto worker = c.get("crashq", 50000);
      if (!worker || worker->empty()) break;
      for (auto& d : *worker) present.insert(parse_id(d.msg.payload));
    }
    std::size_t lost = 0, resurrected = 0;
    for (auto id : published)
      if (!confirmed_acked.contains(id) && !ack_unknown.contains(id) && !present.contains(id)) ++lost;
    for (auto id : confirmed_acked) resurrected += present.contains(id);
    std::cout << std::format("  iteration {:>2}: published {}, acks confirmed {}, queued now {} (depth {}), lost {}, resurrected acks {}", it,
                             published.size(), confirmed_acked.size(), present.size(), depth, lost, resurrected)
              << std::endl;
    if (lost) fail(std::format("queue: {} acknowledged jobs lost", lost));
    if (resurrected) fail(std::format("queue: {} jobs reappeared after their ack was confirmed", resurrected));
    return present;
  };
  for (int it = 0; it <= a.iterations; ++it) {
    Server srv(a);
    srv.start();
    auto c = srv.connect();
    if (!c) return fail("broker did not start");
    (void)c->admin({{"op", "queue.create"}, {"config", {{"name", "crashq"}, {"ack_wait_ms", 0}}}});
    auto present = drain_check(*c, it);
    // the pulled deliveries are released when this connection closes
    c.reset();
    if (it == a.iterations) break;
    std::atomic<bool> stop{false};
    std::mutex mu;
    std::vector<std::thread> ts;
    std::atomic<std::uint64_t> ids{next_id};
    for (int t = 0; t < 3; ++t)
      ts.emplace_back([&] {
        auto p = srv.connect(2s);
        if (!p) return;
        while (!stop) {
          auto id = ids.fetch_add(1);
          Message m;
          m.payload = id_payload(id);
          if (auto r = p->publish_queue("crashq", std::move(m)); r) {
            std::lock_guard lk(mu);
            published.insert(id);
          } else {
            break;
          }
        }
      });
    ts.emplace_back([&] {  // a worker that confirms its acks
      auto w = srv.connect(2s);
      if (!w) return;
      while (!stop) {
        auto ds = w->get("crashq", 50);
        if (!ds) break;
        for (auto& d : *ds) {
          auto id = parse_id(d.msg.payload);
          if (w->ack("crashq", d.tag, false, /*wait=*/true)) {
            std::lock_guard lk(mu);
            confirmed_acked.insert(id);
            ack_unknown.erase(id);
          } else {
            std::lock_guard lk(mu);
            ack_unknown.insert(id);
            return;
          }
        }
      }
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(200 + rng() % 1300));
    srv.kill(SIGKILL);
    stop = true;
    for (auto& t : ts) t.join();
    next_id = ids.load();
  }
}

// ------------------------------------------------------------------ disk full
void diskfull_scenario(const Args& a) {
  std::cout << "diskfull: broker under RLIMIT_FSIZE" << std::endl;
  std::uint64_t limit = 4ull << 20;  // 4 MiB per file
  std::set<std::uint64_t> acked;
  std::uint64_t refused = 0, id = 1;
  {
    Server srv(a, limit);
    srv.start();
    auto c = srv.connect();
    if (!c) return fail("broker did not start under a file-size limit");
    (void)c->admin({{"op", "stream.create"}, {"config", {{"name", "full"}, {"partitions", 1}, {"segment_bytes", 64ull << 20}}}});
    std::string pad(1024, 'p');
    for (int i = 0; i < 8000; ++i) {  // ~8 MiB: crosses the 4 MiB limit
      Message m;
      m.payload = id_payload(id) + pad;
      if (c->publish_stream("full", std::move(m))) acked.insert(id);
      else ++refused;
      ++id;
    }
    bool alive = srv.alive() && c->flush().has_value();
    std::cout << std::format("  {} accepted, {} refused, broker {}", acked.size(), refused, alive ? "still up" : "DOWN") << std::endl;
    if (!refused) fail("diskfull: writes beyond the limit were not refused");
    if (!alive) fail("diskfull: the broker died when the disk filled");
    srv.kill(SIGTERM);
  }
  Server srv(a);  // restart without the limit
  srv.start();
  auto c = srv.connect();
  if (!c) return fail("broker did not restart after the disk-full test");
  std::set<std::uint64_t> present;
  std::uint64_t at = 0;
  for (;;) {
    auto ms = c->fetch("full", 0, at, 5000, 64 << 20);
    if (!ms || ms->empty()) break;
    for (auto& m : *ms) present.insert(parse_id(m.payload.substr(0, 19))), at = m.offset + 1;
  }
  std::size_t lost = 0;
  for (auto x : acked) lost += !present.contains(x);
  auto v = c->admin({{"op", "verify"}});
  bool crc_ok = v && v->as_object().at("ok").as_bool();
  std::cout << std::format("  after restart: {} of {} accepted present, CRC {}", acked.size() - lost, acked.size(), crc_ok ? "ok" : "FAILED") << std::endl;
  if (lost) fail(std::format("diskfull: {} accepted messages lost", lost));
  if (!crc_ok) fail("diskfull: storage verification failed after the disk filled");
  Message m;
  m.payload = id_payload(id);
  if (!c->publish_stream("full", std::move(m))) fail("diskfull: writes did not resume after space returned");
}

}  // namespace

int main(int argc, char** argv) {
  Args a;
  for (int i = 1; i + 1 < argc; i += 2) {
    std::string k = argv[i], v = argv[i + 1];
    if (k == "--daemon") a.daemon = v;
    else if (k == "--data") a.data = v;
    else if (k == "--scenario") a.scenario = v;
    else if (k == "--iterations") a.iterations = std::stoi(v);
    else if (k == "--fsync") a.fsync = v;
    else if (k == "--port") a.port = std::stoi(v);
    else if (k == "--seed") a.seed = std::stoull(v);
    else {
      std::cerr << "unknown option " << k << "\n";
      return 2;
    }
  }
  std::mt19937_64 rng(a.seed ? a.seed : std::random_device{}());
  ::signal(SIGPIPE, SIG_IGN);
  auto run = [&](const std::string& s, auto fn) {
    if (a.scenario != "all" && a.scenario != s) return;
    std::error_code ec;
    fs::remove_all(a.data, ec);
    fs::create_directories(a.data);
    fn();
  };
  run("stream", [&] { stream_scenario(a, rng); });
  run("queue", [&] { queue_scenario(a, rng); });
  run("diskfull", [&] { diskfull_scenario(a); });
  std::cout << (g_failures ? std::format("FAILED: {} check(s)", g_failures) : std::string("PASSED: all checks")) << std::endl;
  return g_failures ? 1 : 0;
}
