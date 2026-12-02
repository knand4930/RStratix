// rstratix-loadtest: workload, fault and storage scenarios against a real broker process.
//
//   rstratix-loadtest --daemon <rstratixd> --scenario NAME [options] [--data DIR] [--port P]
//
// queues        --queues N --messages M (per queue): create N durable queues, publish M jobs
//               to each, drain with consumers that each serve many queues; exactly-once check,
//               creation time, broker memory per 1,000 queues, open file descriptors
// mixed         --messages N: one queue with priorities 0-9 (70/20/10 % at 0/5/9), 20 % of
//               jobs with a TTL of 0.2-5 s, consumers that ack 70 %, nack-retry 20 % (100 ms
//               delay) and hold 10 % unacknowledged for 5 s (a large unacked backlog),
//               max_deliveries 5 into a dead-letter queue. Every job must end acked,
//               expired or dead-lettered; no job acked twice
// churn         --seconds S --clients C: each client loops connect, publish 10, take and ack
//               some, disconnect (half abruptly, with deliveries unacknowledged). Connections
//               per second; every published job must end acked; fd and memory leak check
// worker-crash  --messages N --workers W: worker processes consume and ack; one is SIGKILLed
//               every 300 ms and replaced. Every job must be acked at least once
// disk-full     --mib M: broker data on an M MiB tmpfs (user + mount namespace, no root);
//               publish until refused, check the broker stays up, every acknowledged job is
//               readable, and publishing resumes after space is freed
// io-faults     broker with librstratix_faultfs.so (--faultlib): EIO, ENOSPC and slow
//               storage while publishing; then a restart without faults: every acknowledged
//               job must still be there
// cold          --messages N: durable lazy backlog, restart warm vs with the data files
//               dropped from the page cache (posix_fadvise), drain rates; optionally under a
//               memory limit (--memory-mib, systemd user scope) for page-cache pressure
//
// One RESULT {json} line on stdout; exit status 1 if a check fails.
#include <fcntl.h>
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <boost/json.hpp>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <filesystem>
#include <format>
#include <fstream>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "rstratix/client/client.hpp"

namespace fs = std::filesystem;
namespace json = boost::json;
using namespace std::chrono_literals;
using namespace rstratix;
using Clock = std::chrono::steady_clock;

namespace {

struct Args {
  std::string daemon = "rstratixd", data = "rstratix-loadtest-data", scenario, faultlib;
  int port = 18720, queues = 1000, clients = 50, workers = 8, seconds = 60, mib = 64, memory_mib = 0;
  std::uint64_t messages = 100;
};

std::uint64_t g_fail = 0;
void fail(const std::string& s) {
  ++g_fail;
  std::cerr << "  FAIL " << s << std::endl;
}
double secs_since(Clock::time_point t) { return std::chrono::duration<double>(Clock::now() - t).count(); }
std::int64_t wall_ms() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
}

std::string payload(std::uint64_t id, std::size_t size = 64) {
  std::string p(std::max<std::size_t>(size, 8), 'l');
  std::memcpy(p.data(), &id, 8);
  return p;
}
std::uint64_t id_of(const std::string& p) {
  std::uint64_t id = 0;
  if (p.size() >= 8) std::memcpy(&id, p.data(), 8);
  return id;
}

// ------------------------------------------------------------------ broker process
class Server {
 public:
  explicit Server(const Args& a) : a_(a) {}
  ~Server() { stop(SIGKILL); }
  // wrap: optional command prefix (e.g. unshare + mount for a tmpfs data dir)
  void start(const std::vector<std::pair<std::string, std::string>>& env = {}, const std::string& sh_prefix = {}) {
    fs::create_directories(a_.data);
    pid_ = ::fork();
    if (pid_ == 0) {
      ::setpgid(0, 0);
      if (auto* f = std::freopen((fs::path(a_.data).parent_path() / (fs::path(a_.data).filename().string() + ".log")).c_str(), "a", stderr)) (void)f;
      for (auto& [k, v] : env) ::setenv(k.c_str(), v.c_str(), 1);
      std::string args = std::format("{} --profile=standard --data_dir={} --tcp_port={} --http_port={} --auth_required=false "
                                     "--tcp_host=127.0.0.1 --http_host=127.0.0.1 --log_stderr=true",
                                     a_.daemon, a_.data, a_.port, a_.port + 60);
      // the prefix (unshare ..., systemd-run ...) runs the daemon command given after it
      std::string cmd = "exec " + (sh_prefix.empty() ? args : sh_prefix + " " + args);
      ::execl("/bin/sh", "sh", "-c", cmd.c_str(), nullptr);
      std::_Exit(127);
    }
  }
  void stop(int sig) {
    if (pid_ <= 0) return;
    ::kill(-pid_, sig);  // the whole group (sh/unshare wrappers included)
    int st = 0;
    ::waitpid(pid_, &st, 0);
    pid_ = -1;
  }
  bool alive() const { return pid_ > 0 && ::kill(pid_, 0) == 0; }
  std::unique_ptr<client::Client> connect(std::chrono::milliseconds wait = 30s) const {
    client::Options o;
    o.port = static_cast<std::uint16_t>(a_.port);
    o.client_id = "loadtest";
    o.request_timeout = 10s;
    auto end = Clock::now() + wait;
    while (Clock::now() < end) {
      if (auto c = client::Client::connect(o)) return std::move(*c);
      std::this_thread::sleep_for(20ms);
    }
    return nullptr;
  }
  // the rstratixd process (the child itself, or the daemon under sh/unshare)
  pid_t daemon_pid() const {
    for (auto& e : fs::directory_iterator("/proc")) {
      auto name = e.path().filename().string();
      if (!std::all_of(name.begin(), name.end(), ::isdigit)) continue;
      std::ifstream f(e.path() / "cmdline");
      std::string cmd((std::istreambuf_iterator<char>(f)), {});
      if (cmd.find("rstratixd") != std::string::npos && cmd.find("--data_dir=" + a_.data) != std::string::npos) return std::stoi(name);
    }
    return -1;
  }
  std::uint64_t rss_mib() const {
    std::ifstream f(std::format("/proc/{}/status", daemon_pid()));
    for (std::string l; std::getline(f, l);)
      if (l.starts_with("VmRSS:")) return std::stoull(l.substr(6)) >> 10;
    return 0;
  }
  std::size_t open_fds() const {
    std::error_code ec;
    std::size_t n = 0;
    for (auto& e : fs::directory_iterator(std::format("/proc/{}/fd", daemon_pid()), ec)) (void)e, ++n;
    return n;
  }

 private:
  const Args& a_;
  pid_t pid_ = -1;
};

json::object admin(client::Client& c, json::object req) {
  auto r = c.admin(std::move(req));
  return r && r->is_object() ? r->as_object() : json::object{{"error", r ? "not an object" : r.error().message}};
}
std::uint64_t num(const json::object& o, const char* k) {
  auto it = o.find(k);
  return it != o.end() && it->value().is_number() ? it->value().to_number<std::uint64_t>() : 0;
}

// ------------------------------------------------------------------ queues
int queues_scenario(const Args& a, json::object& R) {
  Server s(a);
  s.start();
  auto c = s.connect();
  if (!c) return fail("broker did not start"), 1;
  auto fd0 = s.open_fds();
  auto rss0 = s.rss_mib();
  auto t = Clock::now();
  for (int i = 0; i < a.queues; ++i) {
    auto r = admin(*c, {{"op", "queue.create"}, {"config", {{"name", std::format("lq-{}", i)}, {"durable", true}}}});
    if (r.contains("error")) return fail("queue.create failed: " + json::serialize(r)), 1;
  }
  R["create_s"] = secs_since(t);
  R["rss_mib_empty"] = rss0;
  R["rss_mib_after_create"] = s.rss_mib();
  R["fds_after_create"] = s.open_fds() - fd0;
  std::cerr << std::format("created {} queues in {:.1f} s; RSS {} -> {} MiB\n", a.queues, secs_since(t), rss0, s.rss_mib());
  const std::uint64_t total = static_cast<std::uint64_t>(a.queues) * a.messages;
  std::vector<std::atomic<std::uint8_t>> seen(total);
  std::atomic<std::uint64_t> got{0}, dup{0}, perr{0};
  // publish: 16 connections, round-robin over the queues, pipelined producers per queue
  t = Clock::now();
  {
    std::vector<std::thread> ts;
    for (int p = 0; p < 16; ++p)
      ts.emplace_back([&, p] {
        auto cl = s.connect();
        for (int q = p; q < a.queues; q += 16) {
          auto prod = cl->queue_producer(std::format("lq-{}", q), 1000, 4);
          std::atomic<std::uint64_t> out{0};
          for (std::uint64_t k = 0; k < a.messages; ++k) {
            Message m;
            m.payload = payload(static_cast<std::uint64_t>(q) * a.messages + k);
            ++out;
            prod->publish(std::move(m), [&](Result<std::uint64_t> r) {
              if (!r) ++perr;
              --out;
            });
          }
          while (out.load()) std::this_thread::sleep_for(1ms);
        }
      });
    for (auto& th : ts) th.join();
  }
  R["publish_per_s"] = static_cast<double>(total) / secs_since(t);
  R["publish_errors"] = perr.load();
  R["rss_mib_loaded"] = s.rss_mib();
  // drain: 16 consumer connections, each consuming its share of the queues
  t = Clock::now();
  std::vector<std::unique_ptr<client::Client>> cons;
  std::vector<std::shared_ptr<client::Client::AckBatcher>> ackers;
  std::mutex amu;
  for (int p = 0; p < 16; ++p) {
    auto cl = s.connect();
    for (int q = p; q < a.queues; q += 16) {
      auto qn = std::format("lq-{}", q);
      auto acker = cl->ack_batcher(qn, 500);
      {
        std::lock_guard lk(amu);
        ackers.push_back(acker);
      }
      (void)cl->consume(qn, 200, [&, acker](client::Delivery d) {
        auto id = id_of(d.msg.payload);
        if (id < total && seen[id].fetch_add(1) > 0) ++dup;
        ++got;
        acker->ack(d.tag);
      });
    }
    cons.push_back(std::move(cl));
  }
  while (got.load() < total && secs_since(t) < 600) std::this_thread::sleep_for(20ms);
  R["drain_per_s"] = static_cast<double>(got.load()) / secs_since(t);
  std::uint64_t missing = 0;
  for (auto& x : seen) missing += x.load() == 0;
  R["jobs"] = total;
  R["missing"] = missing;
  R["duplicates"] = dup.load();
  R["fds_open_with_consumers"] = s.open_fds();
  R["rss_mib_peak_end"] = s.rss_mib();
  std::cerr << std::format("{} jobs over {} queues: published {:.0f}/s, drained {:.0f}/s; missing {}, duplicates {}\n", total, a.queues,
                           R["publish_per_s"].as_double(), R["drain_per_s"].as_double(), missing, dup.load());
  if (missing) fail(std::format("{} jobs never delivered", missing));
  if (dup) fail(std::format("{} jobs delivered twice", dup.load()));
  if (perr) fail(std::format("{} publish errors", perr.load()));
  return 0;
}

// ------------------------------------------------------------------ mixed
int mixed_scenario(const Args& a, json::object& R) {
  Server s(a);
  s.start();
  auto c = s.connect();
  if (!c) return fail("broker did not start"), 1;
  admin(*c, {{"op", "queue.create"}, {"config", {{"name", "mixed-dlq"}, {"durable", true}}}});
  auto cr = admin(*c, {{"op", "queue.create"},
                       {"config", {{"name", "mixed"}, {"durable", true}, {"max_priority", 9}, {"ack_wait_ms", 3000}, {"max_deliveries", 5},
                                   {"dead_letter_queue", "mixed-dlq"}}}});
  if (cr.contains("error")) return fail("queue.create: " + json::serialize(cr)), 1;
  const std::uint64_t N = a.messages;
  std::mt19937_64 rng(11);
  std::vector<std::uint8_t> prio(N);
  std::vector<std::int64_t> ttl(N);
  std::uint64_t with_ttl = 0;
  {
    auto prod = c->queue_producer("mixed", 1000, 8);
    std::atomic<std::uint64_t> out{0}, perr{0};
    auto now = wall_ms();
    for (std::uint64_t i = 0; i < N; ++i) {
      auto r = rng() % 100;
      prio[i] = r < 70 ? 0 : r < 90 ? 5 : 9;
      Message m;
      m.payload = payload(i);
      m.priority = prio[i];
      if (rng() % 100 < 20) {
        ttl[i] = 200 + static_cast<std::int64_t>(rng() % 4800);
        m.expires_at_ms = now + ttl[i];
        ++with_ttl;
      }
      ++out;
      prod->publish(std::move(m), [&](Result<std::uint64_t> r) {
        if (!r) ++perr;
        --out;
      });
    }
    while (out.load()) std::this_thread::sleep_for(1ms);
    R["publish_errors"] = perr.load();
  }
  R["jobs"] = N;
  R["with_ttl"] = with_ttl;
  // consumers: start after 1 s so the short TTLs get a chance to expire
  std::this_thread::sleep_for(1s);
  std::vector<std::atomic<std::uint8_t>> acked(N);
  std::atomic<std::uint64_t> acks{0}, nacks{0}, held{0}, double_ack{0}, deliveries{0};
  std::atomic<std::uint64_t> pos_sum[10] = {};
  std::atomic<std::uint64_t> pos_n[10] = {};
  std::atomic<bool> stop{false};
  std::vector<std::thread> ts;
  for (int w = 0; w < 8; ++w)
    ts.emplace_back([&, w] {
      auto cl = s.connect();
      std::mt19937 r(static_cast<unsigned>(100 + w));
      struct Held {
        Clock::time_point until;
        std::uint64_t tag, id;
      };
      std::vector<Held> holding;
      while (!stop) {
        auto ds = cl->get("mixed", 100);
        if (!ds) break;
        for (auto& d : *ds) {
          auto id = id_of(d.msg.payload);
          auto n = deliveries.fetch_add(1);
          if (id < N && d.delivery_count <= 1) pos_sum[prio[id]] += n, ++pos_n[prio[id]];
          auto x = r() % 100;
          if (x < 70) {
            if (cl->ack("mixed", d.tag, false, true)) {
              if (id < N && acked[id].fetch_add(1) > 0) ++double_ack;
              ++acks;
            }
          } else if (x < 90) {
            (void)cl->nack("mixed", d.tag, true, 100);
            ++nacks;
          } else {
            holding.push_back({Clock::now() + 5s, d.tag, id});  // large unacknowledged backlog
            ++held;
          }
        }
        // ack held jobs once their hold time is over (unless the lease already expired)
        // (held past ack_wait_ms, the lease may have expired: the ack is then refused and the
        // job is redelivered to another consumer)
        for (auto it = holding.begin(); it != holding.end();) {
          if (Clock::now() < it->until) {
            ++it;
            continue;
          }
          if (cl->ack("mixed", it->tag, false, true)) {
            if (it->id < N && acked[it->id].fetch_add(1) > 0) ++double_ack;
            ++acks;
          }
          it = holding.erase(it);
        }
        if (ds->empty()) std::this_thread::sleep_for(10ms);
      }
    });
  auto t = Clock::now();
  std::uint64_t peak_unacked = 0;
  for (;;) {
    std::this_thread::sleep_for(500ms);
    auto info = admin(*c, {{"op", "queue.info"}, {"name", "mixed"}});
    peak_unacked = std::max(peak_unacked, num(info, "unacked"));
    if (num(info, "depth") + num(info, "unacked") + num(info, "delayed") == 0 || secs_since(t) > 300) break;
  }
  stop = true;
  for (auto& th : ts) th.join();
  auto info = admin(*c, {{"op", "queue.info"}, {"name", "mixed"}});
  auto dlq = admin(*c, {{"op", "queue.info"}, {"name", "mixed-dlq"}});
  std::uint64_t acked_ids = 0;
  for (auto& x : acked) acked_ids += x.load() > 0;
  auto expired = num(info, "expired"), dead = std::max(num(info, "dead_lettered"), num(dlq, "depth"));
  R["acked_jobs"] = acked_ids;
  R["expired"] = expired;
  R["dead_lettered"] = dead;
  R["nacks"] = nacks.load();
  R["held_unacked"] = held.load();
  R["peak_unacked"] = peak_unacked;
  R["double_acked"] = double_ack.load();
  json::object order;
  for (int p : {0, 5, 9})
    if (pos_n[p]) order[std::to_string(p)] = static_cast<double>(pos_sum[p]) / static_cast<double>(pos_n[p]);
  R["mean_first_delivery_position_by_priority"] = order;
  R["seconds"] = secs_since(t);
  auto accounted = acked_ids + expired + dead;
  std::cerr << std::format("mixed: {} jobs -> {} acked, {} expired, {} dead-lettered; {} nacks, peak unacked {}\n", N, acked_ids, expired, dead,
                           nacks.load(), peak_unacked);
  // an expired or dead-lettered job may also have been acked by a consumer before; never fewer
  if (accounted < N) fail(std::format("{} jobs neither acked, expired nor dead-lettered", N - accounted));
  if (double_ack) fail(std::format("{} jobs acknowledged twice", double_ack.load()));
  if (pos_n[9] && pos_n[0] && static_cast<double>(pos_sum[9]) / pos_n[9] > static_cast<double>(pos_sum[0]) / pos_n[0])
    fail("priority 9 was not delivered ahead of priority 0 on average");
  return 0;
}

// ------------------------------------------------------------------ churn
int churn_scenario(const Args& a, json::object& R) {
  Server s(a);
  s.start();
  auto c = s.connect();
  if (!c) return fail("broker did not start"), 1;
  admin(*c, {{"op", "queue.create"}, {"config", {{"name", "churn"}, {"durable", true}, {"ack_wait_ms", 2000}}}});
  std::this_thread::sleep_for(500ms);
  auto fd0 = s.open_fds();
  auto rss0 = s.rss_mib();
  std::atomic<std::uint64_t> connects{0}, connect_errors{0}, published{0}, abrupt{0}, next{0};
  std::mutex mu;
  std::set<std::uint64_t> pub_ids, acked_ids;
  std::atomic<bool> stop{false};
  std::vector<std::thread> ts;
  auto t = Clock::now();
  for (int k = 0; k < a.clients; ++k)
    ts.emplace_back([&, k] {
      std::mt19937 r(static_cast<unsigned>(k));
      while (!stop) {
        auto cl = s.connect(2s);
        if (!cl) {
          ++connect_errors;
          continue;
        }
        ++connects;
        for (int i = 0; i < 10; ++i) {
          auto id = next.fetch_add(1);
          Message m;
          m.payload = payload(id);
          if (cl->publish_queue("churn", std::move(m))) {
            std::lock_guard lk(mu);
            pub_ids.insert(id);
          }
        }
        published += 10;
        auto ds = cl->get("churn", 10);
        bool rude = r() % 2;
        if (ds)
          for (auto& d : *ds) {
            if (rude) break;  // drop the connection with these deliveries unacknowledged
            if (cl->ack("churn", d.tag, false, true)) {
              std::lock_guard lk(mu);
              acked_ids.insert(id_of(d.msg.payload));
            }
          }
        if (rude) ++abrupt;
        cl.reset();  // disconnect
      }
    });
  std::this_thread::sleep_for(std::chrono::seconds(a.seconds));
  stop = true;
  for (auto& th : ts) th.join();
  auto churn_s = secs_since(t);
  // drain what is left (unacked deliveries of dropped connections come back)
  auto w = s.connect();
  for (auto end = Clock::now() + 60s; Clock::now() < end;) {
    auto ds = w->get("churn", 1000);
    if (!ds || ds->empty()) {
      auto info = admin(*w, {{"op", "queue.info"}, {"name", "churn"}});
      if (num(info, "depth") + num(info, "unacked") == 0) break;
      std::this_thread::sleep_for(100ms);
      continue;
    }
    for (auto& d : *ds)
      if (w->ack("churn", d.tag, false, true)) {
        std::lock_guard lk(mu);
        acked_ids.insert(id_of(d.msg.payload));
      }
  }
  w.reset();
  std::this_thread::sleep_for(2s);  // closed sessions are released
  std::uint64_t lost = 0;
  for (auto id : pub_ids) lost += !acked_ids.contains(id);
  R["clients"] = a.clients;
  R["connects"] = connects.load();
  R["connects_per_s"] = static_cast<double>(connects.load()) / churn_s;
  R["connect_errors"] = connect_errors.load();
  R["abrupt_disconnects"] = abrupt.load();
  R["jobs_published"] = pub_ids.size();
  R["lost"] = lost;
  R["fds_before"] = fd0;
  R["fds_after"] = s.open_fds();
  R["rss_mib_before"] = rss0;
  R["rss_mib_after"] = s.rss_mib();
  std::cerr << std::format("churn: {} connections ({:.0f}/s), {} abrupt; {} jobs, lost {}; fds {} -> {}, RSS {} -> {} MiB\n", connects.load(),
                           R["connects_per_s"].as_double(), abrupt.load(), pub_ids.size(), lost, fd0, s.open_fds(), rss0, s.rss_mib());
  if (lost) fail(std::format("{} published jobs were never acked", lost));
  if (s.open_fds() > fd0 + 16) fail(std::format("file descriptors leaked: {} -> {}", fd0, s.open_fds()));
  return 0;
}

// ------------------------------------------------------------------ worker crash
int worker_crash_scenario(const Args& a, json::object& R) {
  Server s(a);
  s.start();
  auto c = s.connect();
  if (!c) return fail("broker did not start"), 1;
  admin(*c, {{"op", "queue.create"}, {"config", {{"name", "work"}, {"durable", true}, {"ack_wait_ms", 2000}}}});
  const std::uint64_t N = a.messages;
  {
    auto prod = c->queue_producer("work", 1000, 8);
    std::atomic<std::uint64_t> out{0};
    for (std::uint64_t i = 0; i < N; ++i) {
      Message m;
      m.payload = payload(i);
      ++out;
      prod->publish(std::move(m), [&](Result<std::uint64_t>) { --out; });
    }
    while (out.load()) std::this_thread::sleep_for(1ms);
  }
  auto dir = fs::path(a.data).parent_path() / "workers";
  fs::remove_all(dir);  // id files of an earlier run would be counted again
  fs::create_directories(dir);
  // a worker records the job id (one write()) before acking it: a job no worker ever
  // recorded was never delivered; one recorded twice was processed twice (at-least-once)
  auto spawn = [&](int slot, int gen) -> pid_t {
    auto pid = ::fork();
    if (pid == 0) {
      auto f = ::open((dir / std::format("w{}-{}.ids", slot, gen)).c_str(), O_CREAT | O_WRONLY | O_APPEND, 0644);
      client::Options o;
      o.port = static_cast<std::uint16_t>(a.port);
      auto cl = client::Client::connect(o);
      if (!cl) std::_Exit(3);
      for (;;) {
        auto ds = (*cl)->get("work", 50);
        if (!ds) std::_Exit(4);
        if (ds->empty()) std::this_thread::sleep_for(5ms);
        for (auto& d : *ds) {
          auto id = id_of(d.msg.payload);
          (void)::write(f, &id, 8);
          std::this_thread::sleep_for(100us);  // "processing"
          (void)(*cl)->ack("work", d.tag, false, true);
        }
      }
    }
    return pid;
  };
  std::vector<pid_t> pids(static_cast<std::size_t>(a.workers));
  std::vector<int> gens(static_cast<std::size_t>(a.workers), 0);
  for (int w = 0; w < a.workers; ++w) pids[static_cast<std::size_t>(w)] = spawn(w, 0);
  std::mt19937 r(5);
  std::uint64_t kills = 0;
  auto t = Clock::now();
  for (;;) {
    std::this_thread::sleep_for(300ms);
    auto info = admin(*c, {{"op", "queue.info"}, {"name", "work"}});
    if (num(info, "depth") + num(info, "unacked") == 0 || secs_since(t) > 600) break;
    auto w = static_cast<std::size_t>(r() % static_cast<unsigned>(a.workers));
    ::kill(pids[w], SIGKILL);
    ::waitpid(pids[w], nullptr, 0);
    ++kills;
    pids[w] = spawn(static_cast<int>(w), ++gens[w]);
  }
  for (auto p : pids) ::kill(p, SIGKILL), ::waitpid(p, nullptr, 0);
  std::vector<std::uint32_t> count(N);
  for (auto& e : fs::directory_iterator(dir)) {
    std::ifstream in(e.path(), std::ios::binary);
    std::uint64_t id;
    while (in.read(reinterpret_cast<char*>(&id), 8))
      if (id < N) ++count[id];
  }
  std::uint64_t missing = 0, twice = 0;
  for (auto n : count) missing += n == 0, twice += n > 1;
  R["jobs"] = N;
  R["workers"] = a.workers;
  R["worker_kills"] = kills;
  R["seconds"] = secs_since(t);
  R["missing"] = missing;
  R["processed_more_than_once"] = twice;  // at-least-once: a worker killed before its ack
  auto info = admin(*c, {{"op", "queue.info"}, {"name", "work"}});
  R["queue_left"] = num(info, "depth") + num(info, "unacked");
  std::cerr << std::format("worker-crash: {} jobs, {} worker SIGKILLs; never delivered {}, processed twice {}\n", N, kills, missing, twice);
  if (missing) fail(std::format("{} jobs never delivered to any worker", missing));
  if (num(R, "queue_left")) fail("jobs left in the queue");
  return 0;
}

// ------------------------------------------------------------------ disk full (tmpfs)
int disk_full_scenario(const Args& a, json::object& R) {
  Server s(a);
  fs::create_directories(a.data);
  // private user + mount namespace: an M MiB tmpfs over the data directory, then the daemon
  s.start({}, std::format("unshare -rm sh -c 'mount -t tmpfs -o size={}m tmpfs {} && exec \"$@\"' sh", a.mib, a.data));
  auto c = s.connect();
  if (!c) return fail("broker did not start on the tmpfs"), 1;
  admin(*c, {{"op", "queue.create"}, {"config", {{"name", "fill"}, {"durable", true}}}});
  std::uint64_t acked = 0, refused = 0;
  std::string first_error;
  std::set<std::uint64_t> ids;
  for (std::uint64_t i = 0; refused < 50 && i < 10'000'000; ++i) {
    Message m;
    m.payload = payload(i, 16 * 1024);
    if (auto r = c->publish_queue("fill", std::move(m))) {
      ++acked;
      ids.insert(i);
    } else {
      if (first_error.empty()) first_error = r.error().message;
      ++refused;
      if (!s.alive()) break;
      c = s.connect(5s);
      if (!c) break;
    }
  }
  R["tmpfs_mib"] = a.mib;
  R["acknowledged_before_full"] = acked;
  R["acknowledged_mib"] = static_cast<double>(acked) * 16.0 / 1024.0;
  R["first_error"] = first_error;
  bool up = s.alive() && (c = s.connect(5s)) != nullptr;
  R["broker_up_when_full"] = up;
  std::cerr << std::format("disk-full: {} x 16 KiB acknowledged, then refused: \"{}\"; broker {}\n", acked, first_error, up ? "up" : "DOWN");
  if (!up) return fail("the broker did not survive a full disk"), 1;
  if (!refused) fail("the disk never filled");
  // every acknowledged job readable; acking frees space
  std::uint64_t read_back = 0;
  for (;;) {
    auto ds = c->get("fill", 500);
    if (!ds || ds->empty()) break;
    for (auto& d : *ds) {
      read_back += ids.contains(id_of(d.msg.payload));
      (void)c->ack("fill", d.tag, false, false);
    }
  }
  R["acknowledged_read_back"] = read_back;
  if (read_back != acked) fail(std::format("{} acknowledged jobs missing on a full disk", acked - read_back));
  admin(*c, {{"op", "queue.purge"}, {"name", "fill"}});
  // housekeeping (retention_check_ms, 30 s by default) gives the settled segments back
  bool resumed = false;
  std::string last_error;
  auto t_free = Clock::now();
  for (int i = 0; secs_since(t_free) < 90 && !resumed; ++i) {
    Message m;
    m.payload = payload(99'000'000 + static_cast<std::uint64_t>(i), 16 * 1024);
    auto r = c->publish_queue("fill", std::move(m));
    resumed = static_cast<bool>(r);
    if (!resumed) {
      last_error = r.error().message;
      std::this_thread::sleep_for(500ms);
    }
  }
  R["publish_resumed_after_freeing"] = resumed;
  R["resumed_after_s"] = resumed ? secs_since(t_free) : -1.0;
  if (!resumed) R["error_after_freeing"] = last_error;
  std::cerr << std::format("  read back {} of {}; publishing {} after freeing space\n", read_back, acked, resumed ? "resumed" : "DID NOT resume");
  if (!resumed) fail("publishing did not resume after space was freed");
  return 0;
}

// ------------------------------------------------------------------ io faults
int io_faults_scenario(const Args& a, json::object& R) {
  if (a.faultlib.empty()) return std::cerr << "--faultlib <librstratix_faultfs.so> is required\n", 2;
  auto ctl = (fs::path(a.data).parent_path() / "fault.ctl").string();
  auto set_mode = [&](const char* m) { std::ofstream(ctl, std::ios::trunc) << m; };
  set_mode("ok");
  Server s(a);
  s.start({{"LD_PRELOAD", fs::absolute(a.faultlib).string()}, {"RSX_FAULT_PATH", fs::absolute(a.data).string()}, {"RSX_FAULT_CTL", ctl},
           {"RSX_FAULT_DELAY_MS", "200"}});
  auto c = s.connect();
  if (!c) return fail("broker did not start with the fault library"), 1;
  admin(*c, {{"op", "queue.create"}, {"config", {{"name", "io"}, {"durable", true}}}});
  std::mutex mu;
  std::set<std::uint64_t> acked;
  std::uint64_t next = 0;
  auto publish_for = [&](double sec, std::vector<double>* lat) {
    std::uint64_t ok = 0, bad = 0;
    std::string err;
    auto end = Clock::now() + std::chrono::duration<double>(sec);
    while (Clock::now() < end) {
      if (!c) c = s.connect(2s);
      if (!c) continue;
      Message m;
      auto id = next++;
      m.payload = payload(id, 1024);
      auto t = Clock::now();
      if (auto r = c->publish_queue("io", std::move(m))) {
        ++ok;
        if (lat) lat->push_back(secs_since(t) * 1000);
        std::lock_guard lk(mu);
        acked.insert(id);
      } else {
        ++bad;
        if (err.empty()) err = r.error().message;
      }
    }
    return std::tuple{ok, bad, err};
  };
  auto [ok0, bad0, e0] = publish_for(3, nullptr);
  json::object phases;
  for (const char* mode : {"eio", "enospc"}) {
    set_mode(mode);
    std::this_thread::sleep_for(100ms);
    auto [ok, bad, err] = publish_for(3, nullptr);
    set_mode("ok");
    std::this_thread::sleep_for(100ms);
    auto [ok2, bad2, err2] = publish_for(3, nullptr);
    phases[mode] = json::object{{"acked_during_fault", ok}, {"refused_during_fault", bad}, {"error", err}, {"broker_up", s.alive()},
                                {"acked_after_recovery", ok2}, {"refused_after_recovery", bad2}};
    std::cerr << std::format("io-faults {}: {} acked / {} refused (\"{}\"); after recovery {} acked / {} refused; broker {}\n", mode, ok, bad,
                             err, ok2, bad2, s.alive() ? "up" : "DOWN");
    if (!s.alive()) {
      fail(std::string("broker exited on ") + mode);
      s.start({{"LD_PRELOAD", fs::absolute(a.faultlib).string()}, {"RSX_FAULT_PATH", fs::absolute(a.data).string()}, {"RSX_FAULT_CTL", ctl},
               {"RSX_FAULT_DELAY_MS", "200"}});
      c = s.connect();
    }
  }
  std::vector<double> slow_lat;
  set_mode("slow");
  auto [oks, bads, es] = publish_for(5, &slow_lat);
  set_mode("ok");
  std::sort(slow_lat.begin(), slow_lat.end());
  auto pct = [&](double p) { return slow_lat.empty() ? 0.0 : slow_lat[std::min(slow_lat.size() - 1, static_cast<std::size_t>(p * slow_lat.size()))]; };
  phases["slow_200ms"] = json::object{{"acked", oks}, {"refused", bads}, {"publish_p50_ms", pct(0.5)}, {"publish_p99_ms", pct(0.99)}};
  R["phases"] = phases;
  R["acked_before_faults"] = ok0;
  // restart without the fault library: every acknowledged job must be there
  s.stop(SIGTERM);
  Server s2(a);
  s2.start();
  auto c2 = s2.connect();
  std::set<std::uint64_t> found;
  for (; c2;) {
    auto ds = c2->get("io", 1000);
    if (!ds || ds->empty()) break;
    for (auto& d : *ds) {
      found.insert(id_of(d.msg.payload));
      (void)c2->ack("io", d.tag, false, false);
    }
  }
  std::uint64_t lost = 0;
  for (auto id : acked) lost += !found.contains(id);
  R["acknowledged_total"] = acked.size();
  R["lost_after_restart"] = lost;
  std::cerr << std::format("restart without faults: {} acknowledged, {} lost\n", acked.size(), lost);
  if (lost) fail(std::format("{} acknowledged jobs lost after storage faults", lost));
  return 0;
}

// ------------------------------------------------------------------ cold restart
void drop_cache(const fs::path& dir) {
  std::error_code ec;
  for (auto& e : fs::recursive_directory_iterator(dir, ec)) {
    if (!e.is_regular_file(ec)) continue;
    int fd = ::open(e.path().c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) continue;
    ::fdatasync(fd);
    ::posix_fadvise(fd, 0, 0, POSIX_FADV_DONTNEED);
    ::close(fd);
  }
}

int cold_scenario(const Args& a, json::object& R) {
  const std::uint64_t N = a.messages;
  auto fill = [&]() {
    Server s(a);
    s.start();
    auto c = s.connect();
    admin(*c, {{"op", "queue.create"}, {"config", {{"name", "cold"}, {"durable", true}, {"lazy", true}}}});
    auto prod = c->queue_producer("cold", 1000, 8);
    std::atomic<std::uint64_t> out{0};
    for (std::uint64_t i = 0; i < N; ++i) {
      while (out.load() > 50'000) std::this_thread::sleep_for(100us);
      Message m;
      m.payload = payload(i, 256);
      ++out;
      prod->publish(std::move(m), [&](Result<std::uint64_t>) { --out; });
    }
    while (out.load()) std::this_thread::sleep_for(1ms);
    s.stop(SIGTERM);
  };
  auto run = [&](bool cold, int memory_mib) {
    if (cold) drop_cache(a.data);
    Server s(a);
    auto t = Clock::now();
    std::string prefix = memory_mib ? std::format("systemd-run --user --scope -q -p MemoryMax={}M -p MemorySwapMax=0", memory_mib) : "";
    s.start({}, prefix);
    auto c = s.connect(600s);
    auto recover_s = secs_since(t);
    std::uint64_t got = 0;
    std::vector<std::atomic<std::uint8_t>> seen(N);
    std::uint64_t dup = 0;
    auto t1 = Clock::now();
    for (; c;) {
      auto ds = c->get("cold", 2000);
      if (!ds || ds->empty()) break;
      for (auto& d : *ds) {
        auto id = id_of(d.msg.payload);
        if (id < N && seen[id].fetch_add(1)) ++dup;
        ++got;
      }
      (void)c->ack("cold", ds->back().tag, true, false);
    }
    auto drain_s = secs_since(t1);
    json::object o{{"recover_s", recover_s}, {"drain_s", drain_s}, {"drain_per_s", static_cast<double>(got) / drain_s}, {"delivered", got},
                   {"duplicates", dup}, {"rss_mib_end", s.rss_mib()}};
    s.stop(SIGTERM);
    return o;
  };
  fill();
  auto warm = run(false, 0);
  fs::remove_all(a.data);
  fill();
  auto cold = run(true, 0);
  R["jobs"] = N;
  R["warm"] = warm;
  R["cold"] = cold;
  if (a.memory_mib) {
    fs::remove_all(a.data);
    fill();
    R["cold_with_memory_limit"] = run(true, a.memory_mib);
    R["memory_limit_mib"] = a.memory_mib;
  }
  std::cerr << "cold: warm " << json::serialize(warm) << "\n      cold " << json::serialize(cold) << "\n";
  for (auto* k : {"warm", "cold", "cold_with_memory_limit"}) {
    auto it = R.find(k);
    if (it == R.end()) continue;
    auto& o = it->value().as_object();
    if (num(o, "delivered") != N) fail(std::format("{}: delivered {} of {}", k, num(o, "delivered"), N));
    if (num(o, "duplicates")) fail(std::format("{}: {} duplicates", k, num(o, "duplicates")));
  }
  return 0;
}

}  // namespace

int main(int argc, char** argv) {
  ::signal(SIGPIPE, SIG_IGN);
  Args a;
  for (int i = 1; i + 1 < argc; i += 2) {
    std::string k = argv[i], v = argv[i + 1];
    if (k == "--daemon") a.daemon = v;
    else if (k == "--data") a.data = v;
    else if (k == "--scenario") a.scenario = v;
    else if (k == "--port") a.port = std::stoi(v);
    else if (k == "--queues") a.queues = std::stoi(v);
    else if (k == "--messages") a.messages = std::stoull(v);
    else if (k == "--clients") a.clients = std::stoi(v);
    else if (k == "--workers") a.workers = std::stoi(v);
    else if (k == "--seconds") a.seconds = std::stoi(v);
    else if (k == "--mib") a.mib = std::stoi(v);
    else if (k == "--memory-mib") a.memory_mib = std::stoi(v);
    else if (k == "--faultlib") a.faultlib = v;
    else return std::cerr << "unknown option " << k << "\n", 2;
  }
  a.daemon = fs::absolute(a.daemon).string();
  a.data = fs::absolute(a.data).string();
  std::error_code ec;
  fs::remove_all(a.data, ec);
  fs::create_directories(fs::path(a.data).parent_path());
  json::object R{{"scenario", a.scenario}};
  int rc;
  if (a.scenario == "queues") rc = queues_scenario(a, R);
  else if (a.scenario == "mixed") rc = mixed_scenario(a, R);
  else if (a.scenario == "churn") rc = churn_scenario(a, R);
  else if (a.scenario == "worker-crash") rc = worker_crash_scenario(a, R);
  else if (a.scenario == "disk-full") rc = disk_full_scenario(a, R);
  else if (a.scenario == "io-faults") rc = io_faults_scenario(a, R);
  else if (a.scenario == "cold") rc = cold_scenario(a, R);
  else return std::cerr << "scenario: queues | mixed | churn | worker-crash | disk-full | io-faults | cold\n", 2;
  R["ok"] = g_fail == 0 && rc == 0;
  std::cout << "RESULT " << json::serialize(R) << std::endl;
  return g_fail || rc ? 1 : 0;
}
