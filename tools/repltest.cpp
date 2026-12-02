// rstratix-repltest: three real rstratixd processes replicating a queue with Raft.
//
// Phases:
//   1. throughput   batched publishing through the leader (replicated, majority-acked)
//   2. failover     producers + a confirming consumer run while the leader is SIGKILLed;
//                   measures the time until publishing succeeds again on the new leader
//   3. rejoin       the killed node restarts and catches up; every copy converges
//   4. quorum loss  with two nodes down, writes are refused (no split brain); they resume
//                   once a majority is back
//   5. verify       drain everything: no acknowledged publish lost, no job whose ack was
//                   confirmed comes back; redeliveries after failover are counted
//
//   rstratix-repltest --daemon build/rstratixd --data /var/tmp/rsx-repl [--seconds 10] [--port 18620] [--pki DIR]
//
// One RESULT JSON line on stdout; exit code 0 only if every check passed.
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <filesystem>
#include <format>
#include <iostream>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include <boost/json.hpp>

#include "rstratix/client/client.hpp"

namespace fs = std::filesystem;
namespace json = boost::json;
using namespace std::chrono_literals;
using namespace rstratix;
using Clock = std::chrono::steady_clock;

namespace {

struct Args {
  std::string daemon = "rstratixd", data = "rstratix-repltest-data";
  std::string pki;  // optional: ca.pem + node<N>.pem/.key (CN rstratix-node-N) -> Raft over mutual TLS
  int port = 18620, seconds = 10;
};

std::uint64_t g_fail = 0;
void fail(const std::string& s) {
  ++g_fail;
  std::cerr << "  FAIL " << s << std::endl;
}
double ms_since(Clock::time_point t) { return std::chrono::duration<double, std::milli>(Clock::now() - t).count(); }

struct Node {
  int idx = 0;  // 1..3
  pid_t pid = -1;
  int tcp = 0;
};

class Cluster {
 public:
  explicit Cluster(const Args& a) : a_(a) {
    for (int i = 1; i <= 3; ++i) nodes_[i] = Node{i, -1, a.port + i};
  }
  ~Cluster() {
    for (auto& [i, n] : nodes_) kill(i, SIGKILL);
  }
  std::string peers() const {
    return std::format("1=127.0.0.1:{},2=127.0.0.1:{},3=127.0.0.1:{}", a_.port + 101, a_.port + 102, a_.port + 103);
  }
  std::string clients() const {
    return std::format("1=127.0.0.1:{},2=127.0.0.1:{},3=127.0.0.1:{}", a_.port + 1, a_.port + 2, a_.port + 3);
  }
  void start(int i) {
    auto dir = fs::path(a_.data) / std::format("n{}", i);
    fs::create_directories(dir);
    auto pid = ::fork();
    if (pid == 0) {
      auto log = dir / "rstratixd.log";
      if (auto* f = std::freopen(log.c_str(), "a", stderr)) (void)f;
      std::vector<std::string> args = {a_.daemon,
                                       "--profile=standard",
                                       "--data_dir=" + dir.string(),
                                       std::format("--tcp_port={}", a_.port + i),
                                       std::format("--http_port={}", a_.port + 50 + i),
                                       "--tcp_host=127.0.0.1",
                                       "--http_host=127.0.0.1",
                                       "--auth_required=false",
                                       "--log_stderr=false",
                                       "--cluster_secret=repltest-secret-0123456789",
                                       std::format("--replication_id={}", i),
                                       std::format("--replication_port={}", a_.port + 100 + i),
                                       "--replication_peers=" + peers(),
                                       "--replication_clients=" + clients(),
                                       "--replication_tick_ms=50",
                                       "--replication_election_ticks=10"};
      if (!a_.pki.empty()) {
        auto f = [&](const std::string& n) { return (fs::path(a_.pki) / n).string(); };
        args.push_back("--replication_tls_cert=" + f(std::format("node{}.pem", i)));
        args.push_back("--replication_tls_key=" + f(std::format("node{}.key", i)));
        args.push_back("--replication_tls_ca=" + f("ca.pem"));
        args.push_back("--replication_tls_cn_prefix=rstratix-node-");
      }
      std::vector<char*> argv;
      for (auto& s : args) argv.push_back(s.data());
      argv.push_back(nullptr);
      ::execv(a_.daemon.c_str(), argv.data());
      std::perror("execv");
      std::_Exit(127);
    }
    nodes_[i].pid = pid;
  }
  void kill(int i, int sig) {
    auto& n = nodes_[i];
    if (n.pid <= 0) return;
    ::kill(n.pid, sig);
    int st = 0;
    ::waitpid(n.pid, &st, 0);
    n.pid = -1;
  }
  bool up(int i) const { return nodes_.at(i).pid > 0; }
  std::unique_ptr<client::Client> connect(int i, std::chrono::milliseconds wait = 10s) const {
    client::Options o;
    o.port = static_cast<std::uint16_t>(a_.port + i);
    o.client_id = "repltest";
    o.request_timeout = 3s;
    auto end = Clock::now() + wait;
    while (Clock::now() < end) {
      if (auto c = client::Client::connect(o)) return std::move(*c);
      std::this_thread::sleep_for(50ms);
    }
    return nullptr;
  }
  json::object info(int i, const std::string& q) const {
    auto c = connect(i, 2s);
    if (!c) return {};
    auto r = c->admin({{"op", "queue.info"}, {"name", q}});
    return r && r->is_object() ? r->as_object() : json::object{};
  }
  // The node currently leading `q` (0 = none known).
  int leader(const std::string& q) const {
    for (int i = 1; i <= 3; ++i) {
      if (!up(i)) continue;
      auto o = info(i, q);
      if (auto it = o.find("replication"); it != o.end()) {
        auto& r = it->value().as_object();
        if (r.at("role").as_string() == "leader") return i;
      }
    }
    return 0;
  }
  int wait_leader(const std::string& q, std::chrono::milliseconds max = 20s) const {
    auto end = Clock::now() + max;
    while (Clock::now() < end) {
      if (int l = leader(q)) return l;
      std::this_thread::sleep_for(50ms);
    }
    return 0;
  }

 private:
  const Args& a_;
  std::map<int, Node> nodes_;
};

std::string payload(std::uint64_t id) {
  std::string p(64, 'r');
  std::memcpy(p.data(), &id, 8);
  return p;
}
std::uint64_t id_of(const std::string& p) {
  std::uint64_t id = 0;
  if (p.size() >= 8) std::memcpy(&id, p.data(), 8);
  return id;
}

std::uint64_t depth_of(const json::object& o) {
  auto n = [&](const char* k) { return o.contains(k) ? o.at(k).to_number<std::uint64_t>() : 0; };
  return n("ready") + n("delayed") + n("unacked");
}

}  // namespace

int main(int argc, char** argv) {
  ::signal(SIGPIPE, SIG_IGN);
  Args a;
  for (int i = 1; i + 1 < argc; i += 2) {
    std::string k = argv[i], v = argv[i + 1];
    if (k == "--daemon") a.daemon = fs::absolute(v).string();
    else if (k == "--data") a.data = v;
    else if (k == "--port") a.port = std::stoi(v);
    else if (k == "--seconds") a.seconds = std::stoi(v);
    else if (k == "--pki") a.pki = fs::absolute(v).string();
    else return std::cerr << "unknown option " << k << "\n", 2;
  }
  a.daemon = fs::absolute(a.daemon).string();
  std::error_code ec;
  fs::remove_all(a.data, ec);
  const std::string q = "jobs";
  json::object result{{"scenario", "replication"}, {"replicas", 3}, {"tls", !a.pki.empty()}};

  Cluster c(a);
  for (int i = 1; i <= 3; ++i) c.start(i);
  // create the replicated queue through whichever node leads the metadata group
  bool created = false;
  auto t_create = Clock::now();
  while (!created && ms_since(t_create) < 20000) {
    for (int i = 1; i <= 3 && !created; ++i) {
      auto cl = c.connect(i, 5s);
      if (!cl) continue;
      auto r = cl->admin({{"op", "queue.create"}, {"config", {{"name", q}, {"replicas", 3}, {"ack_wait_ms", 5000}}}});
      if (r) created = true;
    }
    if (!created) std::this_thread::sleep_for(100ms);
  }
  if (!created) return std::cerr << "could not create the replicated queue\n", 1;
  int leader = c.wait_leader(q);
  if (!leader) return std::cerr << "no queue leader elected\n", 1;
  std::cerr << std::format("queue created; leader is node {} ({:.0f} ms after start)\n", leader, ms_since(t_create));

  // ---------------------------------------------------------------- 1. throughput
  {
    auto cl = c.connect(leader);
    auto prod = cl->queue_producer(q, 1000, 8);
    const std::uint64_t n = 200'000;
    std::atomic<std::uint64_t> done{0}, bad{0};
    std::mutex mu;
    std::condition_variable cv;
    std::uint64_t out = 0;
    auto t0 = Clock::now();
    for (std::uint64_t i = 0; i < n; ++i) {
      {
        std::unique_lock lk(mu);
        cv.wait(lk, [&] { return out < 20'000; });
        ++out;
      }
      Message m;
      m.payload = payload(1'000'000'000 + i);
      prod->publish(std::move(m), [&](Result<std::uint64_t> r) {
        if (!r) ++bad;
        ++done;
        std::lock_guard lk(mu);
        --out;
        cv.notify_one();
      });
    }
    {
      std::unique_lock lk(mu);
      cv.wait(lk, [&] { return out == 0; });
    }
    auto s = ms_since(t0) / 1000;
    result["throughput_publish_per_s"] = static_cast<double>(n) / s;
    result["throughput_errors"] = bad.load();
    // latency: one publish at a time, majority-acknowledged
    std::vector<double> lat;
    for (int i = 0; i < 2000; ++i) {
      Message m;
      m.payload = payload(2'000'000'000ull + static_cast<std::uint64_t>(i));
      auto t = Clock::now();
      if (cl->publish_queue(q, std::move(m))) lat.push_back(ms_since(t));
    }
    std::sort(lat.begin(), lat.end());
    if (!lat.empty()) {
      result["publish_latency_p50_ms"] = lat[lat.size() / 2];
      result["publish_latency_p99_ms"] = lat[lat.size() * 99 / 100];
    }
    std::cerr << std::format("throughput {:.0f} publishes/s (3 replicas, majority-acked), {} errors; p50 {:.2f} ms\n",
                             static_cast<double>(n) / s, bad.load(), lat.empty() ? 0.0 : lat[lat.size() / 2]);
    // drain the throughput phase so the verification below only sees phase-2 jobs
    std::atomic<std::uint64_t> got{0};
    auto w = c.connect(leader);
    auto acker = w->ack_batcher(q, 512);
    (void)w->consume(q, 2000, [&](client::Delivery d) {
      acker->ack(d.tag);
      ++got;
    });
    auto t1 = Clock::now();
    while (got < n + lat.size() && ms_since(t1) < 60000) std::this_thread::sleep_for(50ms);
    std::this_thread::sleep_for(500ms);
    result["throughput_drain_per_s"] = static_cast<double>(got.load()) / (ms_since(t1) / 1000);
  }
  for (int i = 1; i <= 3; ++i) {
    auto d = depth_of(c.info(i, q));
    if (d) std::this_thread::sleep_for(500ms);
  }

  // ---------------------------------------------------------------- 2. failover
  std::mutex mu;
  std::set<std::uint64_t> published, confirmed_acked, ack_unknown;
  std::map<std::uint64_t, int> delivered;  // id -> times
  std::atomic<bool> stop{false};
  std::atomic<std::uint64_t> next_id{1};
  std::atomic<std::int64_t> last_ok_ms{0}, first_err_ms{0};
  auto now_ms = [] {
    return std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now().time_since_epoch()).count();
  };
  std::atomic<std::uint64_t> publish_errors{0};
  std::vector<std::thread> ts;
  for (int t = 0; t < 2; ++t)
    ts.emplace_back([&] {  // producer: follows the leader
      std::unique_ptr<client::Client> cl;
      while (!stop) {
        if (!cl) {
          int l = c.leader(q);
          if (!l) {
            std::this_thread::sleep_for(20ms);
            continue;
          }
          cl = c.connect(l, 1s);
          if (!cl) continue;
        }
        auto id = next_id.fetch_add(1);
        Message m;
        m.payload = payload(id);
        if (auto r = cl->publish_queue(q, std::move(m))) {
          std::lock_guard lk(mu);
          published.insert(id);
          last_ok_ms = now_ms();
        } else {
          ++publish_errors;
          cl.reset();
        }
      }
    });
  ts.emplace_back([&] {  // consumer: confirms every ack, follows the leader
    while (!stop) {
      int l = c.leader(q);
      if (!l) {
        std::this_thread::sleep_for(20ms);
        continue;
      }
      auto w = c.connect(l, 1s);
      if (!w) continue;
      while (!stop) {
        auto ds = w->get(q, 50);
        if (!ds) break;
        if (ds->empty()) {
          std::this_thread::sleep_for(5ms);
          continue;
        }
        bool broken = false;
        for (auto& d : *ds) {
          auto id = id_of(d.msg.payload);
          {
            std::lock_guard lk(mu);
            ++delivered[id];
          }
          if (w->ack(q, d.tag, false, /*wait=*/true)) {
            std::lock_guard lk(mu);
            confirmed_acked.insert(id);
            ack_unknown.erase(id);
          } else {
            std::lock_guard lk(mu);
            ack_unknown.insert(id);
            broken = true;
            break;
          }
        }
        if (broken) break;
      }
    }
  });
  std::this_thread::sleep_for(std::chrono::seconds(a.seconds / 2));
  leader = c.leader(q);
  auto kill_at = now_ms();
  c.kill(leader, SIGKILL);
  std::cerr << std::format("SIGKILL leader node {}\n", leader);
  // failover: first successful publish after the kill
  while (last_ok_ms.load() <= kill_at && now_ms() - kill_at < 30000) std::this_thread::sleep_for(5ms);
  auto failover_ms = last_ok_ms.load() > kill_at ? last_ok_ms.load() - kill_at : -1;
  int new_leader = c.wait_leader(q, 5s);
  result["failover_ms"] = failover_ms;
  std::cerr << std::format("publishing resumed {} ms after the kill; new leader node {}\n", failover_ms, new_leader);
  if (failover_ms < 0) fail("publishing did not resume after the leader was killed");
  std::this_thread::sleep_for(std::chrono::seconds(a.seconds / 2));

  // ---------------------------------------------------------------- 3. rejoin
  auto rejoin_t = Clock::now();
  c.start(leader);
  int killed = leader;
  bool converged = false;
  stop = true;
  for (auto& t : ts) t.join();
  ts.clear();
  while (ms_since(rejoin_t) < 30000) {
    std::set<std::uint64_t> depths;
    bool all = true;
    for (int i = 1; i <= 3; ++i) {
      auto o = c.info(i, q);
      if (o.empty()) {
        all = false;
        break;
      }
      depths.insert(depth_of(o));
    }
    if (all && depths.size() == 1) {
      converged = true;
      break;
    }
    std::this_thread::sleep_for(100ms);
  }
  result["rejoin_converged_ms"] = converged ? ms_since(rejoin_t) : -1.0;
  std::cerr << std::format("node {} rejoined; copies {} ({:.0f} ms)\n", killed, converged ? "converged" : "DID NOT converge", ms_since(rejoin_t));
  if (!converged) fail("replica copies did not converge after the rejoin");

  // ---------------------------------------------------------------- 4. quorum loss
  {
    int l = c.wait_leader(q);
    std::vector<int> others;
    for (int i = 1; i <= 3; ++i)
      if (i != l) others.push_back(i);
    c.kill(others[0], SIGKILL);
    c.kill(others[1], SIGKILL);
    auto cl = c.connect(l, 2s);
    std::this_thread::sleep_for(1500ms);  // check-quorum: the lone leader steps down
    bool refused = true;
    std::uint64_t stray = 0;
    if (cl) {
      Message m;
      m.payload = payload(9'000'000'000ull);
      if (auto r = cl->publish_queue(q, std::move(m))) {
        refused = false;
        stray = *r;
      }
    }
    result["quorum_loss_writes_refused"] = refused;
    std::cerr << std::format("two nodes down: writes {}\n", refused ? "refused (no majority)" : "ACCEPTED");
    if (!refused) fail(std::format("a write was acknowledged without a majority (seq {})", stray));
    auto back = Clock::now();
    c.start(others[0]);
    c.start(others[1]);
    int l2 = c.wait_leader(q, 30s);
    bool resumed = false;
    while (l2 && ms_since(back) < 30000 && !resumed) {
      auto cl2 = c.connect(l2, 2s);
      Message m;
      m.payload = payload(next_id.fetch_add(1));
      auto id = id_of(m.payload);
      if (cl2)
        if (auto r = cl2->publish_queue(q, std::move(m))) {
          std::lock_guard lk(mu);
          published.insert(id);
          resumed = true;
          break;
        }
      std::this_thread::sleep_for(100ms);
      l2 = c.wait_leader(q, 5s);
    }
    result["quorum_restored_ms"] = resumed ? ms_since(back) : -1.0;
    std::cerr << std::format("majority back: writes {} ({:.0f} ms)\n", resumed ? "resumed" : "DID NOT resume", ms_since(back));
    if (!resumed) fail("writes did not resume after the majority came back");
  }

  // ---------------------------------------------------------------- 5. verify
  int l = c.wait_leader(q);
  std::set<std::uint64_t> remaining;
  {
    auto w = c.connect(l, 5s);
    for (; w;) {
      auto ds = w->get(q, 5000);
      if (!ds || ds->empty()) break;
      for (auto& d : *ds) {
        auto id = id_of(d.msg.payload);
        remaining.insert(id);
        (void)w->ack(q, d.tag, false, true);
      }
    }
  }
  std::uint64_t lost = 0, resurrected = 0, redelivered = 0;
  for (auto id : published)
    if (!confirmed_acked.contains(id) && !ack_unknown.contains(id) && !remaining.contains(id)) ++lost;
  for (auto id : confirmed_acked) resurrected += remaining.contains(id);
  for (auto& [id, n] : delivered) redelivered += n > 1 ? n - 1 : 0;
  result["published_acknowledged"] = published.size();
  result["acks_confirmed"] = confirmed_acked.size();
  result["remaining_after_failover"] = remaining.size();
  result["lost"] = lost;
  result["resurrected_acks"] = resurrected;
  result["redeliveries"] = redelivered;
  result["publish_errors_during_failover"] = publish_errors.load();
  std::cerr << std::format("verify: {} published, {} acks confirmed, {} still queued; lost {}, resurrected {}, redeliveries {}\n",
                           published.size(), confirmed_acked.size(), remaining.size(), lost, resurrected, redelivered);
  if (lost) fail(std::format("{} acknowledged publishes lost", lost));
  if (resurrected) fail(std::format("{} jobs came back after their ack was confirmed", resurrected));
  std::this_thread::sleep_for(1s);
  std::set<std::uint64_t> final_depths;
  for (int i = 1; i <= 3; ++i) final_depths.insert(depth_of(c.info(i, q)));
  result["final_depths_equal"] = final_depths.size() == 1;
  if (final_depths.size() != 1) fail("replica depths differ at the end");
  result["ok"] = g_fail == 0;
  std::cout << "RESULT " << json::serialize(result) << std::endl;
  for (int i = 1; i <= 3; ++i) c.kill(i, SIGTERM);
  if (!g_fail) fs::remove_all(a.data, ec);
  return g_fail ? 1 : 0;
}
