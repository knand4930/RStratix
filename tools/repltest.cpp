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
// --scenario stream: a replicated stream instead. Producers publish through ClusterClient
// while leaders are SIGKILLed and restarted one after the other; at the end every copy must
// hold every acknowledged message exactly once, at the same offsets.
//
// --scenario txn: the same, but every producer writes transactions (publish_txn) across two
// streams and a queue: each must arrive everywhere exactly once.
//
// --scenario deadletter: jobs go to two replicated queues and none is ever done. One queue's
// jobs are refused by a consumer (every second one until max_deliveries), the other's expire.
// Leaders are SIGKILLed meanwhile. In the end the dead-letter queue, replicated too, must have
// every acknowledged job exactly once, and the other two must be empty on every copy.
//
// --leaders N (stream, membership, txn): the partitions of the stream are led by N groups,
// spread over the nodes.
//
// --scenario throughput: how fast a queue and a stream take messages of --size bytes from
// --producers threads that send --batch messages at a time (for --seconds each), how fast one
// consumer then gets them, how long a single publish takes, and how many bytes the nodes
// write to disk for each byte sent (not with --remote). No faults.
//
// --server KEY=VALUE,... adds settings to every node (any scenario).
//
// --scenario membership: in every round an empty node with a new id joins and the oldest one is
// removed, so that all the machines the cluster began with are replaced while producers go on
// publishing to a stream and a queue. Every second round a leader is SIGKILLed in the middle
// of the change. Then the copies are compared as above, and the queue is drained and checked.
//
// Remote mode (--remote HOST,HOST,...): the nodes run on separate machines, controlled over
// ssh (--ssh, "{host}" is replaced; the user needs sudo). --daemon and --data are then paths
// on those machines. Node N runs on machine N, and `membership` needs a fourth machine; a
// new node takes over the machine of the one removed before. --faults chooses what happens
// to a leader, in turn:
//   kill       SIGKILL
//   power      immediate reboot without a sync: the page cache is lost, as in a power cut
//   partition  iptables drops the Raft port in both directions; clients still reach the node
// The machines must be made for the test: data is erased, iptables rules are flushed.
//
// One RESULT JSON line on stdout; exit code 0 only if every check passed.
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <filesystem>
#include <format>
#include <fstream>
#include <iostream>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include <boost/json.hpp>

#include "rstratix/client/cluster_client.hpp"

namespace fs = std::filesystem;
namespace json = boost::json;
using namespace std::chrono_literals;
using namespace rstratix;
using Clock = std::chrono::steady_clock;

namespace {

struct Args {
  std::string daemon = "rstratixd", data = "rstratix-repltest-data";
  std::string scenario = "failover";  // failover | resync | stream | membership
  std::uint64_t backlog = 1'000'000;  // resync: jobs published while a follower is down
  bool wipe = false;                  // resync: the follower restarts with an empty disk
  std::uint64_t snapshot_every = 200;
  std::string pki;  // optional: ca.pem + node<N>.pem/.key (CN rstratix-node-N) -> Raft over mutual TLS
  int port = 18620, seconds = 10;
  std::size_t size = 4096, batch = 64;  // throughput
  int producers = 8;                    // throughput
  std::vector<std::string> server;      // further settings of the nodes
  int rounds = 20;            // membership
  int leaders = 1;            // of the stream (stream, membership, txn)
  int parts() const { return std::max(3, leaders); }
  int pace_ms = 0;            // stream: pause of a producer after each batch (long runs: every copy is read into memory)
  std::uint64_t preload = 0;  // membership: MiB written to the stream before the first round
  std::vector<std::string> remote;
  std::string ssh =
      "ssh -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=4 -o ServerAliveInterval=2 -o ServerAliveCountMax=3 {host}";
  std::vector<std::string> faults{"kill"};
};

std::string shell_quote(const std::string& s) {
  std::string r = "'";
  for (char ch : s) r += ch == '\'' ? std::string("'\\''") : std::string(1, ch);
  return r + "'";
}
std::vector<std::string> split_list(const std::string& s) {
  std::vector<std::string> out;
  for (std::size_t at = 0; at <= s.size();) {
    auto e = std::min(s.find(',', at), s.size());
    if (e > at) out.push_back(s.substr(at, e - at));
    at = e + 1;
  }
  return out;
}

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
  std::string peers, clients;  // its configuration, which stays as it was at the first start
  bool join = false;
};

class Cluster {
 public:
  explicit Cluster(const Args& a) : a_(a) {
    for (int i = 1; i <= 3; ++i) nodes_[i] = Node{i, -1, a.port + i, peers(), clients(), false};
    for (std::size_t m = 0; m < a.remote.size(); ++m)  // what an earlier run left
      ssh(static_cast<int>(m) + 1, std::format("pkill -9 -f 'data_dir[=]{}/n'; iptables -F; rm -rf {}/n*; mkdir -p {}", a_.data, a_.data, a_.data));
  }
  ~Cluster() {
    for (auto& [i, n] : nodes_) kill(i, SIGKILL);
  }
  bool is_remote() const { return !a_.remote.empty(); }
  std::string host(int i) const { return is_remote() ? a_.remote[static_cast<std::size_t>(i - 1) % a_.remote.size()] : "127.0.0.1"; }
  std::string client_addr(int i) const { return std::format("{}:{}", host(i), a_.port + i); }
  std::string raft_addr(int i) const { return std::format("{}:{}", host(i), a_.port + 100 + i); }
  std::string peers() const { return std::format("1={},2={},3={}", raft_addr(1), raft_addr(2), raft_addr(3)); }
  std::string clients() const { return std::format("1={},2={},3={}", client_addr(1), client_addr(2), client_addr(3)); }
  // As root on the machine of node i; the exit status, 255 when it cannot be reached.
  int ssh(int i, const std::string& cmd) const {
    auto t = a_.ssh;
    for (std::size_t at; (at = t.find("{host}")) != std::string::npos;) t.replace(at, 6, host(i));
    int st = std::system((t + " " + shell_quote("sudo sh -c " + shell_quote(cmd)) + " </dev/null >/dev/null 2>&1").c_str());
    return WIFEXITED(st) ? WEXITSTATUS(st) : -1;
  }
  // The machine answers and accepts commands (again).
  bool wait_machine(int i, std::chrono::seconds max = 300s) const {
    for (auto end = Clock::now() + max; Clock::now() < end; std::this_thread::sleep_for(1s))
      if (ssh(i, "true") == 0) return true;
    return false;
  }
  void fault(int i, const std::string& kind) {
    if (kind == "kill") return kill(i, SIGKILL);
    if (kind == "power") {
      ssh(i, "echo 1 > /proc/sys/kernel/sysrq; echo b > /proc/sysrq-trigger");
      nodes_[i].pid = -1;
    } else if (kind == "partition") {
      ssh(i, std::format("for c in INPUT OUTPUT; do for d in dport sport; do iptables -A $c -p tcp --$d {}:{} -j DROP; done; done", a_.port + 100, a_.port + 199));
    }
  }
  void repair(int i, const std::string& kind) {
    if (kind == "partition") {
      if (ssh(i, "iptables -F") != 0) fail("cannot heal the partition of node " + std::to_string(i));
      return;
    }
    if (kind == "power") {
      std::this_thread::sleep_for(5s);  // until it is really down
      if (!wait_machine(i)) return fail("the machine of node " + std::to_string(i) + " did not come back");
    }
    start(i);
  }
  // Removes what a node that left the cluster has stored.
  void erase(int i) {
    std::error_code ec;
    if (is_remote()) ssh(i, std::format("rm -rf {}/n{}", a_.data, i));
    else fs::remove_all(fs::path(a_.data) / std::format("n{}", i), ec);  // many rounds with much data fill a disk
  }
  // A further node, configured with the replicas of the moment and itself.
  void prepare(int i, const std::vector<int>& now) {
    Node n{i, -1, a_.port + i, std::format("{}={}", i, raft_addr(i)), std::format("{}={}", i, client_addr(i)), true};
    for (int k : now) {
      n.peers += std::format(",{}={}", k, raft_addr(k));
      n.clients += std::format(",{}={}", k, client_addr(k));
    }
    nodes_[i] = std::move(n);
  }
  std::vector<std::string> command(int i, const fs::path& dir) const {
    std::vector<std::string> args = {a_.daemon,
                                     "--profile=standard",
                                     "--data_dir=" + dir.string(),
                                     std::format("--tcp_port={}", a_.port + i),
                                     std::format("--http_port={}", a_.port + 50 + i),
                                     "--tcp_host=" + host(i),
                                     "--http_host=127.0.0.1",
                                     "--auth_required=false",
                                     "--log_stderr=false",
                                     "--cluster_secret=repltest-secret-0123456789",
                                     std::format("--replication_id={}", i),
                                     std::format("--replication_port={}", a_.port + 100 + i),
                                     "--replication_peers=" + nodes_.at(i).peers,
                                     "--replication_clients=" + nodes_.at(i).clients,
                                     std::format("--replication_join={}", nodes_.at(i).join),
                                     "--replication_tick_ms=50",
                                     "--replication_election_ticks=10",
                                     std::format("--replication_snapshot_every={}", a_.snapshot_every)};
    if (!a_.pki.empty()) {
      auto f = [&](const std::string& n) { return (fs::path(a_.pki) / n).string(); };
      args.push_back("--replication_tls_cert=" + f(std::format("node{}.pem", i)));
      args.push_back("--replication_tls_key=" + f(std::format("node{}.key", i)));
      args.push_back("--replication_tls_ca=" + f("ca.pem"));
      args.push_back("--replication_tls_cn_prefix=rstratix-node-");
    }
    for (auto& x : a_.server) args.push_back("--" + x);
    if (is_remote()) args.push_back("--allow_unauthenticated_exposure=true");  // machines made for the test, on a private network
    return args;
  }
  void start(int i) {
    auto dir = fs::path(a_.data) / std::format("n{}", i);
    if (is_remote()) {
      std::string line;
      for (auto& x : command(i, dir)) line += shell_quote(x) + " ";
      if (ssh(i, std::format("mkdir -p {0}; (ulimit -n 65536) 2>/dev/null && ulimit -n 65536; setsid {1} >> {0}/stderr.log 2>&1 < /dev/null & echo $! > {0}.pid", dir.string(), line)) != 0)
        fail("cannot start node " + std::to_string(i));
      nodes_[i].pid = 1;  // runs, as far as this side knows
      return;
    }
    fs::create_directories(dir);
    auto pid = ::fork();
    if (pid == 0) {
      auto log = dir / "rstratixd.log";
      if (auto* f = std::freopen(log.c_str(), "a", stderr)) (void)f;
      auto args = command(i, dir);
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
    if (is_remote()) {
      ssh(i, std::format("p=$(cat {0}/n{1}.pid); kill -{2} $p; for t in $(seq 300); do kill -0 $p 2>/dev/null || exit 0; sleep 0.1; done; exit 1", a_.data, i, sig));
      n.pid = -1;
      return;
    }
    ::kill(n.pid, sig);
    int st = 0;
    ::waitpid(n.pid, &st, 0);
    n.pid = -1;
  }
  // What the node has sent to its disk so far.
  std::uint64_t written(int i) const {
    std::ifstream in(std::format("/proc/{}/io", nodes_.at(i).pid));
    for (std::string k; in >> k;) {
      std::uint64_t v = 0;
      in >> v;
      if (k == "write_bytes:") return v;
    }
    return 0;
  }
  bool up(int i) const { return nodes_.at(i).pid > 0; }
  std::unique_ptr<client::Client> connect(int i, std::chrono::milliseconds wait = 10s) const {
    client::Options o;
    o.host = host(i);
    o.connect_timeout = std::min<std::chrono::milliseconds>(wait, 2s);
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


// A follower misses a large backlog (killed, optionally with its disk wiped), restarts
// behind the leader's compacted log and resynchronises in chunks; then it takes over
// leadership and its copy is drained and checked job by job.
int resync_scenario(const Args& a) {
  const std::string q = "jobs";
  json::object result{{"scenario", "resync"}, {"backlog", a.backlog}, {"wipe", a.wipe}, {"tls", !a.pki.empty()}};
  Cluster c(a);
  for (int i = 1; i <= 3; ++i) c.start(i);
  bool created = false;
  for (auto t = Clock::now(); !created && ms_since(t) < 20000; std::this_thread::sleep_for(100ms))
    for (int i = 1; i <= 3 && !created; ++i)
      if (auto cl = c.connect(i, 5s))
        created = cl->admin({{"op", "queue.create"}, {"config", {{"name", q}, {"replicas", 3}, {"lazy", true}, {"ack_wait_ms", 0}}}}).has_value();
  if (!created) return std::cerr << "could not create the queue\n", 1;
  int L = c.wait_leader(q);
  int F = L == 1 ? 2 : 1;
  c.kill(F, SIGKILL);
  std::cerr << std::format("leader {}, follower {} killed; publishing {} jobs\n", L, F, a.backlog);
  // 1. backlog while F is down
  auto t0 = Clock::now();
  {
    auto cl = c.connect(L);
    auto prod = cl->queue_producer(q, 1000, 8);
    std::mutex mu;
    std::condition_variable cv;
    std::uint64_t out = 0;
    std::atomic<std::uint64_t> bad{0};
    for (std::uint64_t i = 0; i < a.backlog; ++i) {
      {
        std::unique_lock lk(mu);
        cv.wait(lk, [&] { return out < 50'000; });
        ++out;
      }
      Message m;
      m.payload = payload(i);
      prod->publish(std::move(m), [&](Result<std::uint64_t> r) {
        if (!r) ++bad;
        std::lock_guard lk(mu);
        --out;
        cv.notify_one();
      });
      if (i && i % 10'000'000 == 0) std::cerr << std::format("  {} published\n", i);
    }
    std::unique_lock lk(mu);
    cv.wait(lk, [&] { return out == 0; });
    result["publish_errors"] = bad.load();
    if (bad) fail(std::format("{} publish errors", bad.load()));
  }
  result["publish_per_s"] = static_cast<double>(a.backlog) / (ms_since(t0) / 1000);
  // 2. settle a third of the first jobs; the rest of them get a retry (consumer closes)
  std::set<std::uint64_t> acked, retried;
  {
    auto w = c.connect(L);
    std::uint64_t want = std::min<std::uint64_t>(a.backlog, 60'000);
    std::vector<std::uint64_t> tags;
    for (std::uint64_t got = 0; got < want;) {
      auto ds = w->get(q, 5000);
      if (!ds || ds->empty()) break;
      for (auto& d : *ds) {
        auto id = id_of(d.msg.payload);
        if (id % 3 == 0) tags.push_back(d.tag), acked.insert(id);
        else retried.insert(id);
        ++got;
      }
    }
    for (std::size_t i = 0; i < tags.size(); i += 5000)
      (void)w->ack_batch(q, std::vector<std::uint64_t>(tags.begin() + static_cast<std::ptrdiff_t>(i),
                                                        tags.begin() + static_cast<std::ptrdiff_t>(std::min(tags.size(), i + 5000))),
                         true);
  }  // connection closed: the unacked deliveries are requeued (retry count 1, replicated)
  std::this_thread::sleep_for(1s);
  auto linfo = c.info(L, q);
  auto target_next = linfo.at("next_seq").to_number<std::uint64_t>();
  result["leader_depth"] = depth_of(linfo);
  // 3. restart F (optionally with an empty disk), measure the resync and the leader meanwhile
  if (a.wipe) fs::remove_all(fs::path(a.data) / std::format("n{}", F));
  auto t1 = Clock::now();
  c.start(F);
  std::atomic<bool> probing{true};
  std::vector<double> probe;
  std::mutex pmu;
  std::set<std::uint64_t> probes;
  std::thread prober([&] {
    auto cl = c.connect(L);
    for (std::uint64_t i = 0; probing && cl; ++i) {
      Message m;
      m.payload = payload(1'000'000'000'000ull + i);
      auto t = Clock::now();
      if (cl->publish_queue(q, std::move(m))) {
        std::lock_guard lk(pmu);
        probe.push_back(ms_since(t));
        probes.insert(1'000'000'000'000ull + i);
      }
      std::this_thread::sleep_for(20ms);
    }
  });
  bool caught_up = false;
  while (ms_since(t1) < 3'600'000) {
    auto fi = c.info(F, q);
    if (!fi.empty() && fi.contains("next_seq") && fi.at("next_seq").to_number<std::uint64_t>() >= target_next) {
      caught_up = true;
      break;
    }
    std::this_thread::sleep_for(200ms);
  }
  auto resync_ms = ms_since(t1);
  probing = false;
  prober.join();
  // depths equal once the probes are replicated too
  bool equal = false;
  for (auto t = Clock::now(); ms_since(t) < 60000 && !equal; std::this_thread::sleep_for(200ms))
    equal = depth_of(c.info(F, q)) == depth_of(c.info(L, q));
  std::sort(probe.begin(), probe.end());
  result["resync_ms"] = caught_up ? resync_ms : -1.0;
  result["copies_equal"] = equal;
  if (!probe.empty()) {
    result["leader_publish_p50_ms_during_resync"] = probe[probe.size() / 2];
    result["leader_publish_max_ms_during_resync"] = probe.back();
  }
  std::cerr << std::format("follower {} caught up: {} in {:.1f} s; copies {}\n", F, caught_up ? "yes" : "NO", resync_ms / 1000,
                           equal ? "equal" : "DIFFER");
  if (!caught_up || !equal) fail("the follower did not converge");
  // 4. F leads; drain its copy and check every job
  if (auto cl = c.connect(L)) (void)cl->admin({{"op", "replication.transfer"}, {"name", q}, {"to", F}});
  bool f_leads = false;
  for (auto t = Clock::now(); ms_since(t) < 15000 && !f_leads; std::this_thread::sleep_for(100ms)) f_leads = c.leader(q) == F;
  result["resynced_replica_leads"] = f_leads;
  if (!f_leads) fail("leadership did not move to the resynced replica");
  std::uint64_t got = 0, wrong = 0, retry_ok = 0, retry_lost = 0;
  {
    auto w = c.connect(f_leads ? F : c.leader(q));
    std::vector<std::uint64_t> tags;
    for (int empty_rounds = 0;;) {
      auto ds = w->get(q, 20'000);
      if (!ds) {
        std::cerr << "  drain: get failed: " << ds.error().message << std::endl;
        if (got >= a.backlog / 2 + 1 || ++empty_rounds > 20) break;
        w = c.connect(f_leads ? F : c.leader(q));
        continue;
      }
      if (ds->empty()) {
        if (++empty_rounds > 20) break;  // the window may be refilling
        std::this_thread::sleep_for(100ms);
        continue;
      }
      empty_rounds = 0;
      tags.clear();
      for (auto& d : *ds) {
        auto id = id_of(d.msg.payload);
        ++got;
        if (acked.contains(id)) ++wrong;
        if (retried.contains(id)) (d.delivery_count >= 2 ? retry_ok : retry_lost)++;
        tags.push_back(d.tag);
      }
      (void)w->ack_batch(q, tags, true);
    }
  }
  auto expected = a.backlog - acked.size() + probes.size();
  result["drained"] = got;
  result["expected"] = expected;
  result["acked_jobs_returned"] = wrong;
  result["retry_counts_kept"] = retry_ok;
  result["retry_counts_lost"] = retry_lost;
  std::cerr << std::format("drained {} of {} expected from the resynced replica; acked returned {}; retry counts kept {} / lost {}\n", got,
                           expected, wrong, retry_ok, retry_lost);
  if (got != expected) fail(std::format("drained {} jobs, expected {}", got, expected));
  if (wrong) fail("acked jobs came back");
  if (retry_lost) fail("retry counts were lost in the resync");
  result["ok"] = g_fail == 0;
  std::cout << "RESULT " << json::serialize(result) << std::endl;
  for (int i = 1; i <= 3; ++i) c.kill(i, SIGTERM);
  std::error_code ec;
  if (!g_fail && a.remote.empty()) fs::remove_all(a.data, ec);
  return g_fail ? 1 : 0;
}

struct Copies {
  std::vector<std::vector<std::string>> all;
  std::uint64_t missing = 0, doubled = 0;
  bool equal() const { return std::ranges::all_of(all, [&](auto& c) { return c == all.front(); }); }
};
// Reads every copy at its own node (follower_reads); `last`: messages each producer wrote.
Copies read_copies(const Cluster& c, const std::string& name, std::uint32_t parts, const std::vector<int>& nodes,
                   const std::vector<std::uint64_t>& last) {
  Copies out;
  std::uint64_t expected = 0;
  for (auto x : last) expected += x;
  for (int i : nodes) {
    std::vector<std::string> recs;
    for (auto t = Clock::now(); ms_since(t) < 60000; std::this_thread::sleep_for(200ms)) {
      recs.clear();
      auto cl = c.connect(i, 5s);
      if (!cl) continue;
      bool ok = true;
      for (std::uint32_t p = 0; p < parts && ok; ++p)
        for (std::uint64_t at = 0;;) {
          auto ms = cl->fetch(name, p, at, 5000, 8 << 20);
          if (!ms) {
            ok = false;
            break;
          }
          if (ms->empty()) break;
          for (auto& m : *ms) recs.push_back(std::format("{}/{}/{}", p, m.offset, m.msg_id));
          at = ms->back().offset + 1;
        }
      if (ok && recs.size() >= expected) break;
    }
    std::map<std::string, int> seen;
    for (auto& r : recs) ++seen[r.substr(r.rfind('/') + 1)];
    for (std::size_t k = 0; k < last.size(); ++k)
      for (std::uint64_t n = 1; n <= last[k]; ++n) out.missing += !seen.contains(std::format("p{}:{}", k, n));
    for (auto& [_, n] : seen) out.doubled += n > 1;
    out.all.push_back(std::move(recs));
  }
  return out;
}

// Takes everything out of the queue; how often each job came.
std::map<std::uint64_t, int> drain_jobs(client::ClusterClient& cl, const std::string& queue, std::uint64_t expected) {
  std::mutex mu;
  std::map<std::uint64_t, int> got;
  auto sub = cl.consume(queue, 500, [&](client::Delivery d, client::Client& on) {
    {
      std::lock_guard lk(mu);
      ++got[id_of(d.msg.payload)];
    }
    on.ack(queue, d.tag);
  });
  if (!sub) fail("consume: " + sub.error().message);
  for (auto t = Clock::now(); ms_since(t) < 60000; std::this_thread::sleep_for(50ms)) {
    std::lock_guard lk(mu);
    if (got.size() >= expected) break;
  }
  std::this_thread::sleep_for(500ms);
  if (sub) (void)cl.cancel(*sub);
  std::lock_guard lk(mu);
  return got;
}

// Leaders die while producers publish; every copy is then compared record by record.
int stream_scenario(const Args& a) {
  const std::string name = "events", second = "audit", queue = "jobs";
  const bool txn = a.scenario == "txn";
  constexpr int kProducers = 6;
  const std::uint64_t per = txn ? 4 : 20;  // messages for `name` in one batch or transaction
  const int kParts = a.parts();
  json::object result{{"scenario", a.scenario}, {"replicas", 3}, {"leaders", a.leaders}, {"tls", !a.pki.empty()}};
  Cluster c(a);
  for (int i = 1; i <= 3; ++i) c.start(i);
  client::ClusterOptions o;
  for (int i = 1; i <= 3; ++i) o.endpoints.push_back(c.client_addr(i));
  o.client.connect_timeout = 1s;
  o.client.request_timeout = 3s;
  std::unique_ptr<client::ClusterClient> cc;
  for (auto t = Clock::now(); !cc && ms_since(t) < 20000; std::this_thread::sleep_for(100ms))
    if (auto r = client::ClusterClient::connect(o)) cc = std::move(*r);
  if (!cc) return std::cerr << "no node answers\n", 1;
  json::object cfg{{"name", name}, {"partitions", kParts}, {"leaders", a.leaders}, {"replicas", 3}, {"follower_reads", true}, {"producer_sequences", true}};
  if (auto r = cc->admin({{"op", "stream.create"}, {"config", cfg}}); !r) return std::cerr << "create: " << r.error().message << "\n", 1;
  if (txn) {
    json::object s2{{"name", second}, {"replicas", 3}, {"follower_reads", true}, {"producer_sequences", true}};
    if (auto r = cc->admin({{"op", "stream.create"}, {"config", s2}}); !r) return std::cerr << "create: " << r.error().message << "\n", 1;
    json::object q{{"name", queue}, {"durable", true}, {"replicas", 3}, {"dedup_window_ms", 3'600'000}};
    if (auto r = cc->admin({{"op", "queue.create"}, {"config", q}}); !r) return std::cerr << "create: " << r.error().message << "\n", 1;
    Message m;
    m.msg_id = "p99:1";
    m.payload = payload(0);
    if (auto r = cc->publish_txn({{false, second, -1, m}}); !r) return std::cerr << "first transaction: " << r.error().message << "\n", 1;
  }
  auto leader = [&] {
    for (auto t = Clock::now(); ms_since(t) < 20000; std::this_thread::sleep_for(20ms))
      for (int i = 1; i <= 3; ++i) {
        if (!c.up(i)) continue;
        auto cl = c.connect(i, 1s);
        if (!cl) continue;
        auto r = cl->admin({{"op", "stream.info"}, {"name", name}});
        if (!r) continue;
        auto* rep = r->as_object().if_contains("replication");
        if (rep && rep->as_object().at("serving").as_bool()) return i;
      }
    return 0;
  };
  // Every producer writes its own numbered batches; an unknown outcome is sent again as is.
  std::atomic<bool> stop{false};
  std::atomic<std::uint64_t> batches{0}, errors{0};
  std::vector<std::uint64_t> last(kProducers, 0);
  std::vector<double> gap(kProducers, 0);
  std::atomic<double> pause{0};  // the longest one since the last fault
  std::vector<std::thread> ps;
  for (int k = 0; k < kProducers; ++k)
    ps.emplace_back([&, k] {
      auto prev = Clock::now();
      for (std::uint64_t seq = 1; !stop;) {
        std::vector<Message> ms;
        for (std::uint64_t i = 0; i < per; ++i) {
          Message m;
          m.msg_id = std::format("p{}:{}", k, seq + i);
          m.key = std::format("k{}", (seq + i) % 11);
          m.payload = std::string(100, 's');
          ms.push_back(std::move(m));
        }
        if (txn) {
          std::vector<client::Client::TxnItem> items;
          for (auto& m : ms) items.push_back({false, name, -1, std::move(m)});
          Message m;
          m.msg_id = std::format("p{}:{}", k, seq / per + 1);
          m.payload = "x";
          items.push_back({false, second, -1, m});
          auto job = static_cast<std::uint64_t>(k) << 32 | (seq / per + 1);
          m.msg_id = std::format("job-{}", job);
          m.payload = payload(job);
          items.push_back({true, queue, -1, std::move(m)});
          for (;;) {
            auto r = cc->publish_txn(items);
            if (r) break;
            ++errors;
            std::cerr << std::format("  producer {} after {:.0f} ms: {}\n", k, ms_since(prev), r.error().message);
          }
        } else {
          while (!cc->publish_batch(name, ms)) ++errors;
        }
        auto took = ms_since(prev);
        gap[static_cast<std::size_t>(k)] = std::max(gap[static_cast<std::size_t>(k)], took);
        for (auto p = pause.load(); p < took && !pause.compare_exchange_weak(p, took);) {}
        prev = Clock::now();
        seq += per;
        if (a.pace_ms) std::this_thread::sleep_for(std::chrono::milliseconds(a.pace_ms)), prev = Clock::now();
        last[static_cast<std::size_t>(k)] = seq - 1;
        ++batches;
      }
    });
  auto t0 = Clock::now();
  int kills = 0;
  std::map<std::string, std::vector<double>> pauses;
  while (ms_since(t0) < a.seconds * 1000.0) {
    std::this_thread::sleep_for(1500ms);
    int l = leader();
    if (!l) {
      fail("no leader");
      break;
    }
    auto kind = a.faults[static_cast<std::size_t>(kills) % a.faults.size()];
    pause = 0;
    auto began = Clock::now();
    c.fault(l, kind);
    ++kills;
    std::this_thread::sleep_for(kind == "partition" ? 6000ms : 1500ms);
    c.repair(l, kind);
    if (c.is_remote() && !c.connect(l, 60s)) fail(std::format("node {} does not serve again", l));
    std::this_thread::sleep_for(c.is_remote() ? 3000ms : 1000ms);
    pauses[kind].push_back(pause.load());
    std::cerr << std::format("  {} of leader {}: longest pause {:.0f} ms, repaired after {:.1f} s\n", kind, l, pause.load(), ms_since(began) / 1000);
  }
  auto elapsed = ms_since(t0) / 1000;
  stop = true;
  for (auto& t : ps) t.join();
  std::uint64_t expected = 0;
  for (auto x : last) expected += x;
  if (txn) {
    std::vector<std::uint64_t> each;
    for (auto x : last) each.push_back(x / per);
    std::uint64_t total = 0;
    for (auto x : each) total += x;
    auto s2 = read_copies(c, second, 1, {1, 2, 3}, each);
    for (auto& copy : s2.all)
      if (copy.size() != total + 1) fail(std::format("a copy of {} has {} messages, expected {}", second, copy.size(), total + 1));
    if (s2.missing || s2.doubled || !s2.equal()) fail(std::format("{}: {} missing, {} twice, copies equal: {}", second, s2.missing, s2.doubled, s2.equal()));
    auto got = drain_jobs(*cc, queue, total);
    std::uint64_t twice = 0;
    for (auto& [_, n] : got) twice += n > 1;
    if (got.size() != total) fail(std::format("{} jobs, expected {}", got.size(), total));
    if (twice) fail(std::format("{} jobs came twice", twice));
    result["transactions"] = total;
    result["transactions_per_s"] = static_cast<double>(total) / elapsed;
  }
  auto copies = read_copies(c, name, static_cast<std::uint32_t>(kParts), {1, 2, 3}, last);
  for (auto& copy : copies.all)
    if (copy.size() != expected) fail(std::format("a copy has {} messages, expected {}", copy.size(), expected));
  auto missing = copies.missing, doubled = copies.doubled;
  bool equal = copies.equal();
  if (missing) fail(std::format("{} acknowledged messages missing", missing));
  if (doubled) fail(std::format("{} messages stored twice", doubled));
  if (!equal) fail("the copies differ");
  result["seconds"] = elapsed;
  result["leader_faults"] = kills;
  json::object by;
  for (auto& [kind, v] : pauses) {
    std::ranges::sort(v);
    by[kind] = {{"runs", v.size()}, {"pause_ms_median", v[v.size() / 2]}, {"pause_ms_max", v.back()}};
  }
  result["faults"] = by;
  result["messages"] = expected;
  result["messages_per_s"] = static_cast<double>(expected) / elapsed;
  result["publish_errors_after_retries"] = errors.load();
  result["longest_publish_pause_ms"] = *std::max_element(gap.begin(), gap.end());
  result["missing"] = missing;
  result["doubled"] = doubled;
  result["copies_equal"] = equal;
  result["ok"] = g_fail == 0;
  std::cout << "RESULT " << json::serialize(result) << std::endl;
  cc.reset();
  for (int i = 1; i <= 3; ++i) c.kill(i, SIGTERM);
  std::error_code ec;
  if (!g_fail && a.remote.empty()) fs::remove_all(a.data, ec);
  return g_fail ? 1 : 0;
}

int deadletter_scenario(const Args& a) {
  const std::vector<std::string> from{"refused", "expiring"};
  const std::string dead = "dead";
  constexpr int kProducers = 4, kBatch = 50;
  json::object result{{"scenario", "deadletter"}, {"replicas", 3}, {"tls", !a.pki.empty()}};
  Cluster c(a);
  for (int i = 1; i <= 3; ++i) c.start(i);
  client::ClusterOptions o;
  for (int i = 1; i <= 3; ++i) o.endpoints.push_back(c.client_addr(i));
  o.client.connect_timeout = 1s;
  o.client.request_timeout = 3s;
  std::unique_ptr<client::ClusterClient> cc;
  for (auto t = Clock::now(); !cc && ms_since(t) < 20000; std::this_thread::sleep_for(100ms))
    if (auto r = client::ClusterClient::connect(o)) cc = std::move(*r);
  if (!cc) return std::cerr << "no node answers\n", 1;
  for (auto cfg : {json::object{{"name", dead}},
                   json::object{{"name", from[0]}, {"dead_letter_queue", dead}, {"max_deliveries", 2}},
                   json::object{{"name", from[1]}, {"dead_letter_queue", dead}, {"message_ttl_ms", 300}}}) {
    cfg["replicas"] = 3;
    cfg["dedup_window_ms"] = 3'600'000;
    if (auto r = cc->admin({{"op", "queue.create"}, {"config", cfg}}); !r) return std::cerr << "create: " << r.error().message << "\n", 1;
  }
  auto refuse = cc->consume(from[0], 200, [&](client::Delivery d, client::Client& on) { (void)on.nack(from[0], d.tag, id_of(d.msg.payload) % 2 == 0, 1); });
  if (!refuse) return std::cerr << "consume: " << refuse.error().message << "\n", 1;
  std::atomic<bool> stop{false};
  std::atomic<std::uint64_t> retries{0};
  std::vector<std::uint64_t> last(kProducers, 0);
  std::vector<std::thread> ps;
  for (int k = 0; k < kProducers; ++k)
    ps.emplace_back([&, k] {
      auto& queue = from[static_cast<std::size_t>(k) % 2];
      while (!stop) {
        std::vector<Message> ms;
        for (int i = 0; i < kBatch; ++i) {
          Message m;
          auto id = static_cast<std::uint64_t>(k) << 40 | (last[static_cast<std::size_t>(k)] + static_cast<std::uint64_t>(i));
          m.msg_id = std::format("job-{}", id);
          m.payload = payload(id);
          ms.push_back(std::move(m));
        }
        for (;;) {  // the same ids until all are stored
          using Acks = std::vector<Result<std::uint64_t>>;
          auto r = cc->with<Acks>(queue, true, [&](client::Client& on) -> Result<Acks> {
            auto acks = on.publish_queue_batch(queue, ms);
            if (acks)
              for (auto& x : *acks)
                if (!x) return std::unexpected(x.error());  // also "not the leader": then the next node is asked
            return acks;
          }, 10s);
          if (r) break;
          ++retries;
          std::this_thread::sleep_for(20ms);
        }
        last[static_cast<std::size_t>(k)] += kBatch;
        std::this_thread::sleep_for(std::chrono::milliseconds(a.pace_ms ? a.pace_ms : 50));
      }
    });
  auto t0 = Clock::now();
  int kills = 0;
  while (ms_since(t0) < a.seconds * 1000.0) {
    std::this_thread::sleep_for(1500ms);
    const std::string of = kills % 3 == 0 ? dead : from[static_cast<std::size_t>(kills % 3 - 1)];
    int l = c.wait_leader(of);
    if (!l) {
      fail("no leader");
      break;
    }
    c.fault(l, "kill");
    ++kills;
    std::this_thread::sleep_for(1000ms);
    c.repair(l, "kill");
    std::cerr << std::format("  leader {} of {} killed\n", l, of);
  }
  stop = true;
  for (auto& t : ps) t.join();
  std::uint64_t total = 0;
  for (auto n : last) total += n;
  auto left = [&](int i, const std::string& q) {
    auto o = c.info(i, q);
    return o.empty() ? 1 : depth_of(o) + o.at("dead_letters_waiting").to_number<std::uint64_t>();
  };
  auto settled = Clock::now();
  for (auto& q : from)
    for (int i = 1; i <= 3; ++i) {
      while (left(i, q) && ms_since(settled) < 60000) std::this_thread::sleep_for(100ms);
      if (auto n = left(i, q)) fail(std::format("{} jobs are left in {} on node {}", n, q, i));
    }
  result["settled_after_ms"] = ms_since(settled);
  cc->cancel(*refuse);
  auto got = drain_jobs(*cc, dead, total);
  std::uint64_t doubled = 0, missing = 0;
  for (auto& [_, n] : got) doubled += n > 1;
  for (int k = 0; k < kProducers; ++k)
    for (std::uint64_t i = 0; i < last[static_cast<std::size_t>(k)]; ++i) missing += !got.contains(static_cast<std::uint64_t>(k) << 40 | i);
  if (missing) fail(std::format("{} of {} jobs are not in the dead-letter queue", missing, total));
  if (doubled) fail(std::format("{} jobs came twice", doubled));
  result["dead_letters"] = total;
  result["leader_kills"] = kills;
  result["publish_retries"] = retries.load();
  result["missing"] = missing;
  result["doubled"] = doubled;
  result["ok"] = g_fail == 0;
  std::cout << "RESULT " << json::serialize(result) << std::endl;
  cc.reset();
  for (int i = 1; i <= 3; ++i) c.kill(i, SIGTERM);
  std::error_code ec;
  if (!g_fail) fs::remove_all(a.data, ec);
  return g_fail ? 1 : 0;
}

// The whole cluster is exchanged, one machine at a time, while it serves.
int membership_scenario(const Args& a) {
  const std::string name = "events", queue = "jobs";
  constexpr int kProducers = 4;
  const int kParts = a.parts();
  json::object result{{"scenario", "membership"}, {"rounds", a.rounds}, {"leaders", a.leaders}, {"tls", !a.pki.empty()}};
  Cluster c(a);
  std::vector<int> now{1, 2, 3};
  for (int i : now) c.start(i);
  client::ClusterOptions o;
  for (int i : now) o.endpoints.push_back(c.client_addr(i));  // these three will all be gone
  o.client.connect_timeout = 1s;
  o.client.request_timeout = 3s;
  auto connect = [&](const std::vector<int>& nodes) {
    auto x = o;
    x.endpoints.clear();
    for (int i : nodes) x.endpoints.push_back(c.client_addr(i));
    std::unique_ptr<client::ClusterClient> cl;
    for (auto t = Clock::now(); !cl && ms_since(t) < 20000; std::this_thread::sleep_for(50ms))
      if (auto r = client::ClusterClient::connect(x)) cl = std::move(*r);
    return cl;
  };
  auto cc = connect(now);
  if (!cc) return std::cerr << "no node answers\n", 1;
  if (auto r = cc->admin({{"op", "stream.create"}, {"config", {{"name", name}, {"partitions", kParts}, {"leaders", a.leaders}, {"replicas", 3}, {"follower_reads", true}, {"producer_sequences", true}}}}); !r)
    return std::cerr << "create: " << r.error().message << "\n", 1;
  if (auto r = cc->admin({{"op", "queue.create"}, {"config", {{"name", queue}, {"durable", true}, {"replicas", 3}, {"dedup_window_ms", 3'600'000}}}}); !r)
    return std::cerr << "create: " << r.error().message << "\n", 1;

  // Data that every new replica has to copy.
  const std::uint64_t preloaded = a.preload * 1024;
  for (std::uint64_t n = 0; n < preloaded;) {
    std::vector<Message> ms;
    for (int i = 0; i < 1000 && n < preloaded; ++i) {
      Message m;
      m.msg_id = std::format("pre:{}", ++n);
      m.key = std::format("k{}", n % 11);
      m.payload = std::string(1024, static_cast<char>('a' + n % 26));
      ms.push_back(std::move(m));
    }
    if (auto r = cc->publish_batch(name, ms); !r) return std::cerr << "preload: " << r.error().message << "\n", 1;
  }

  std::atomic<bool> stop{false};
  std::atomic<std::uint64_t> errors{0};
  std::vector<std::uint64_t> last(kProducers, 0);
  std::uint64_t jobs = 0;
  std::vector<double> gap(kProducers + 1, 0);
  std::vector<std::thread> ps;
  for (int k = 0; k < kProducers; ++k)
    ps.emplace_back([&, k] {
      auto me = static_cast<std::size_t>(k);
      auto prev = Clock::now();
      for (std::uint64_t seq = 1; !stop; seq += 20) {
        std::vector<Message> ms;
        for (std::uint64_t i = 0; i < 20; ++i) {
          Message m;
          m.msg_id = std::format("p{}:{}", k, seq + i);
          m.key = std::format("k{}", (seq + i) % 11);
          m.payload = std::string(100, 's');
          ms.push_back(std::move(m));
        }
        for (;;) {
          auto r = cc->publish_batch(name, ms);
          if (r) break;
          ++errors;
          std::cerr << std::format("  producer {} after {:.0f} ms: {}\n", k, ms_since(prev), r.error().message);
        }
        gap[me] = std::max(gap[me], ms_since(prev));
        prev = Clock::now();
        last[me] = seq + 19;
        std::this_thread::sleep_for(2ms);
      }
    });
  ps.emplace_back([&] {
    auto prev = Clock::now();
    while (!stop) {
      Message m;
      m.msg_id = std::format("job-{}", jobs + 1);
      m.payload = payload(jobs + 1);
      for (;;) {
        auto r = cc->publish_queue(queue, m);
        if (r) break;
        ++errors;
        std::cerr << std::format("  queue producer after {:.0f} ms: {}\n", ms_since(prev), r.error().message);
      }
      gap.back() = std::max(gap.back(), ms_since(prev));
      prev = Clock::now();
      ++jobs;
      std::this_thread::sleep_for(1ms);
    }
  });

  int kills = 0;
  double slowest = 0;
  std::vector<double> took;
  auto t0 = Clock::now();
  auto lead = [&](bool metadata) {
    for (auto t = Clock::now(); ms_since(t) < 20000; std::this_thread::sleep_for(20ms))
      for (int i : now) {
        auto cl = c.up(i) ? c.connect(i, 1s) : nullptr;
        if (!cl) continue;
        if (metadata) {
          auto r = cl->admin({{"op", "replicas.list"}});
          if (!r) continue;
          for (auto& x : r->as_object().at("replicas").as_array())
            if (x.as_object().at("self").as_bool() && x.as_object().at("metadata_leader").as_bool()) return i;
        } else if (auto r = cl->admin({{"op", "stream.info"}, {"name", name}})) {
          auto* rep = r->as_object().if_contains("replication");
          if (rep && rep->as_object().at("serving").as_bool()) return i;
        }
      }
    return 0;
  };
  // The change is complete when the newest replica says so.
  auto finished = [&](int on, std::size_t n) {
    json::value seen;
    for (auto t = Clock::now(); ms_since(t) < 90000 + static_cast<double>(a.preload) * 200; std::this_thread::sleep_for(50ms)) {
      auto cl = c.connect(on, 1s);
      if (!cl) continue;
      auto r = cl->admin({{"op", "replicas.list"}});
      if (!r) continue;
      seen = *r;
      if (r->as_object().at("finished").as_bool() && r->as_object().at("replicas").as_array().size() == n) return true;
    }
    std::cerr << json::serialize(seen) << "\n";
    return false;
  };
  for (int round = 0; round < a.rounds && !g_fail; ++round) {
    auto began = Clock::now();
    int fresh = 4 + round, oldest = now.front();
    c.prepare(fresh, now);
    c.start(fresh);
    auto change = [&](const json::object& req) {
      if (auto r = cc->admin(req); !r) fail(std::format("round {}: {}: {}", round, json::serialize(req), r.error().message));
    };
    auto crash = [&](bool metadata) {
      int l = lead(metadata);
      if (!l) return fail("no leader");
      auto kind = a.faults[static_cast<std::size_t>(kills) % a.faults.size()];
      c.fault(l, kind);
      ++kills;
      std::this_thread::sleep_for(kind == "partition" ? 5000ms : 700ms);
      c.repair(l, kind);
    };
    change({{"op", "replicas.add"}, {"id", fresh}, {"raft", c.raft_addr(fresh)}, {"client", c.client_addr(fresh)}});
    if (round % 4 == 1) crash(false);
    if (round % 4 == 3) crash(true);
    if (!finished(fresh, 4)) fail(std::format("round {}: replica {} did not become a member", round, fresh));
    now.push_back(fresh);
    change({{"op", "replicas.remove"}, {"id", oldest}});
    if (round % 4 == 1) crash(true);
    if (!finished(fresh, 3)) fail(std::format("round {}: replica {} was not removed", round, oldest));
    now.erase(now.begin());
    c.kill(oldest, SIGTERM);
    c.erase(oldest);
    took.push_back(ms_since(began) / 1000);
    slowest = std::max(slowest, ms_since(began));
    std::cerr << std::format("  round {}: replicas {} {} {} after {:.1f} s\n", round + 1, now[0], now[1], now[2], ms_since(began) / 1000);
  }
  auto elapsed = ms_since(t0) / 1000;
  stop = true;
  for (auto& t : ps) t.join();
  std::uint64_t expected = 0;
  for (auto x : last) expected += x;
  auto copies = read_copies(c, name, static_cast<std::uint32_t>(kParts), now, last);
  std::size_t pre = 0;
  if (!copies.all.empty()) pre = static_cast<std::size_t>(std::ranges::count_if(copies.all.front(), [](auto& x) { return x.find("/pre:") != std::string::npos; }));
  if (pre != preloaded) fail(std::format("{} of {} preloaded messages are there", pre, preloaded));
  if (copies.missing) fail(std::format("{} acknowledged messages missing", copies.missing));
  if (copies.doubled) fail(std::format("{} messages stored twice", copies.doubled));
  if (!copies.equal()) fail("the copies differ");
  // Drain the queue through a client that only knows the new machines.
  std::map<std::uint64_t, int> got;
  auto drain = connect(now);
  if (!drain) fail("no node answers after the exchange");
  else got = drain_jobs(*drain, queue, jobs);
  std::uint64_t lost_jobs = 0, twice = 0;
  for (std::uint64_t n = 1; n <= jobs; ++n) lost_jobs += !got.contains(n);
  for (auto& [_, n] : got) twice += n > 1;
  if (lost_jobs) fail(std::format("{} acknowledged jobs missing", lost_jobs));
  result["seconds"] = elapsed;
  result["slowest_round_ms"] = slowest;
  result["round_s"] = json::value_from(took);
  result["preloaded_mib"] = a.preload;
  result["leader_kills"] = kills;
  result["messages"] = expected;
  result["jobs"] = jobs;
  result["publish_errors_after_retries"] = errors.load();
  result["longest_publish_pause_ms"] = *std::max_element(gap.begin(), gap.end());
  result["missing"] = copies.missing;
  result["doubled"] = copies.doubled;
  result["copies_equal"] = copies.equal();
  result["jobs_missing"] = lost_jobs;
  result["jobs_delivered_twice"] = twice;
  result["ok"] = g_fail == 0;
  std::cout << "RESULT " << json::serialize(result) << std::endl;
  drain.reset();
  cc.reset();
  for (int i : now) c.kill(i, SIGTERM);
  std::error_code ec;
  if (!g_fail && a.remote.empty()) fs::remove_all(a.data, ec);
  return g_fail ? 1 : 0;
}

int throughput_scenario(const Args& a) {
  const std::string queue = "jobs", stream = "events";
  json::object result{{"scenario", "throughput"}, {"replicas", 3}, {"leaders", a.leaders}, {"size", a.size}, {"batch", a.batch},
                      {"producers", a.producers}, {"tls", !a.pki.empty()}};
  Cluster c(a);
  for (int i = 1; i <= 3; ++i) c.start(i);
  client::ClusterOptions o;
  for (int i = 1; i <= 3; ++i) o.endpoints.push_back(c.client_addr(i));
  std::unique_ptr<client::ClusterClient> cc;
  for (auto t = Clock::now(); !cc && ms_since(t) < 20000; std::this_thread::sleep_for(100ms))
    if (auto r = client::ClusterClient::connect(o)) cc = std::move(*r);
  if (!cc) return std::cerr << "no node answers\n", 1;
  if (auto r = cc->admin({{"op", "queue.create"}, {"config", {{"name", queue}, {"replicas", 3}, {"ack_wait_ms", 600'000}}}}); !r)
    return std::cerr << "create: " << r.error().message << "\n", 1;
  if (auto r = cc->admin({{"op", "stream.create"}, {"config", {{"name", stream}, {"partitions", a.leaders}, {"leaders", a.leaders}, {"replicas", 3}, {"follower_reads", true}}}}); !r)
    return std::cerr << "create: " << r.error().message << "\n", 1;
  int leader = c.wait_leader(queue);
  if (!leader) return std::cerr << "no leader\n", 1;
  auto text = [&](std::uint64_t id) {  // does not compress
    std::string p(std::max<std::size_t>(a.size, 8), '\0');
    std::memcpy(p.data(), &id, 8);
    std::uint64_t x = id * 0x9E3779B97F4A7C15ull | 1;
    for (std::size_t i = 8; i < p.size(); ++i) x ^= x << 13, x ^= x >> 7, x ^= x << 17, p[i] = static_cast<char>(x);
    return p;
  };
  std::vector<std::string> bodies;
  for (std::uint64_t i = 0; i < 1024; ++i) bodies.push_back(text(i));
  auto disk = [&] {
    std::uint64_t n = 0;
    if (!c.is_remote())
      for (int i = 1; i <= 3; ++i) n += c.written(i);
    return n;
  };
  for (bool jobs : {true, false}) {
    std::string k = jobs ? "queue_" : "stream_";
    std::vector<std::unique_ptr<client::Client>> conns;
    for (int i = 0; i < a.producers; ++i)
      if (auto x = c.connect(leader)) conns.push_back(std::move(x));
      else return std::cerr << "no connection\n", 1;
    std::vector<double> lat;
    for (int i = 0; i < 500; ++i) {
      Message m;
      m.payload = bodies[static_cast<std::size_t>(i)];
      auto t = Clock::now();
      bool ok = jobs ? conns[0]->publish_queue(queue, std::move(m)).has_value() : cc->publish_batch(stream, {std::move(m)}).has_value();
      if (ok) lat.push_back(ms_since(t));
    }
    std::sort(lat.begin(), lat.end());
    if (lat.size() < 500) fail(k + "single publishes failed");
    else result[k + "single_p50_ms"] = lat[250], result[k + "single_p99_ms"] = lat[495];
    std::atomic<std::uint64_t> sent{0}, bad{0};
    std::mutex mu;
    lat.clear();
    auto disk0 = disk();
    auto t0 = Clock::now();
    std::vector<std::thread> ts;
    for (int w = 0; w < a.producers; ++w)
      ts.emplace_back([&, w] {
        for (std::uint64_t n = static_cast<std::uint64_t>(w) * 131; ms_since(t0) < a.seconds * 1000;) {
          std::vector<Message> ms(a.batch);
          for (auto& m : ms) {
            m.payload = bodies[n++ % bodies.size()];
            if (!jobs) m.key = std::format("k{}", n % 97);
          }
          auto t = Clock::now();
          std::uint64_t ok = 0;
          if (jobs) {
            if (auto r = conns[static_cast<std::size_t>(w)]->publish_queue_batch(queue, std::move(ms)))
              ok = static_cast<std::uint64_t>(std::ranges::count_if(*r, [](auto& x) { return x.has_value(); }));
          } else if (cc->publish_batch(stream, std::move(ms))) {
            ok = a.batch;
          }
          sent += ok, bad += a.batch - ok;
          std::lock_guard lk(mu);
          lat.push_back(ms_since(t));
        }
      });
    for (auto& t : ts) t.join();
    auto s = ms_since(t0) / 1000;
    std::sort(lat.begin(), lat.end());
    result[k + "publish_per_s"] = static_cast<double>(sent) / s;
    result[k + "publish_mb_per_s"] = static_cast<double>(sent * a.size) / s / 1e6;
    result[k + "batch_p50_ms"] = lat[lat.size() / 2];
    result[k + "batch_p99_ms"] = lat[lat.size() * 99 / 100];
    if (bad) fail(std::format("{}{} publishes failed", k, bad.load()));
    std::this_thread::sleep_for(3s);  // what is still in the page cache goes to disk
    if (!c.is_remote()) result[k + "disk_bytes_per_byte_and_node"] = static_cast<double>(disk() - disk0) / static_cast<double>(sent * a.size) / 3;
    // read again
    auto want = sent + 500;
    std::atomic<std::uint64_t> got{0};
    auto t1 = Clock::now();
    if (jobs) {
      auto w = c.connect(leader);
      auto acker = w->ack_batcher(queue, 512);
      (void)w->consume(queue, 2000, [&](client::Delivery d) {
        acker->ack(d.tag);
        ++got;
      });
      while (got < want && ms_since(t1) < 120000) std::this_thread::sleep_for(1ms);
    } else {
      for (std::uint32_t p = 0; p < static_cast<std::uint32_t>(a.leaders); ++p)
        for (std::uint64_t at = 0;;) {
          auto ms = conns[0]->fetch(stream, p, at, 5000, 8 << 20);
          if (!ms || ms->empty()) break;
          got += ms->size(), at = ms->back().offset + 1;
        }
    }
    result[k + "read_per_s"] = static_cast<double>(got) / (ms_since(t1) / 1000);
    if (got < want) fail(std::format("{}: {} of {} came back", k, got.load(), want));
  }
  result["ok"] = g_fail == 0;
  std::cout << "RESULT " << json::serialize(result) << std::endl;
  cc.reset();
  for (int i = 1; i <= 3; ++i) c.kill(i, SIGTERM);
  std::error_code ec;
  if (!g_fail && a.remote.empty()) fs::remove_all(a.data, ec);
  return g_fail ? 1 : 0;
}

}  // namespace

int main(int argc, char** argv) {
  ::signal(SIGPIPE, SIG_IGN);
  Args a;
  auto usage = [](std::ostream& o) {
    o << "usage: rstratix-repltest --daemon PATH --data DIR [--seconds N] [--port N] [--pki DIR]\n"
         "                         [--scenario replication|resync|stream|txn|membership|deadletter|throughput] [--leaders N] [--backlog N] [--wipe 0|1]\n"
         "                         [--snapshot-every N] [--rounds N] [--preload MIB] [--pace-ms N]\n"
         "                         [--size BYTES] [--batch N] [--producers N] [--server KEY=VALUE,...]\n"
         "                         [--remote HOST,HOST,... [--ssh 'ssh ... {host}'] [--faults kill,power,partition]]\n"
         "Starts three rstratixd processes under DIR (wiped first and removed on success).\n";
  };
  for (int i = 1; i < argc; ++i)
    if (std::string_view h = argv[i]; h == "--help" || h == "-h") return usage(std::cout), 0;
  if (argc % 2 == 0) return std::cerr << "option " << argv[argc - 1] << " needs a value\n", usage(std::cerr), 2;
  for (int i = 1; i + 1 < argc; i += 2) {
    std::string k = argv[i], v = argv[i + 1];
    if (k == "--daemon") a.daemon = fs::absolute(v).string();
    else if (k == "--data") a.data = v;
    else if (k == "--port") a.port = std::stoi(v);
    else if (k == "--seconds") a.seconds = std::stoi(v);
    else if (k == "--pki") a.pki = fs::absolute(v).string();
    else if (k == "--scenario") a.scenario = v;
    else if (k == "--backlog") a.backlog = std::stoull(v);
    else if (k == "--wipe") a.wipe = v != "0";
    else if (k == "--remote") a.remote = split_list(v);
    else if (k == "--ssh") a.ssh = v;
    else if (k == "--faults") a.faults = split_list(v);
    else if (k == "--pace-ms") a.pace_ms = std::stoi(v);
    else if (k == "--preload") a.preload = std::stoull(v);
    else if (k == "--leaders") a.leaders = std::clamp(std::stoi(v), 1, 64);
    else if (k == "--rounds") a.rounds = std::clamp(std::stoi(v), 1, 45);
    else if (k == "--size") a.size = std::stoull(v);
    else if (k == "--batch") a.batch = std::clamp<std::size_t>(std::stoull(v), 1, 10'000);
    else if (k == "--producers") a.producers = std::clamp(std::stoi(v), 1, 256);
    else if (k == "--server") a.server = split_list(v);
    else if (k == "--snapshot-every") a.snapshot_every = std::stoull(v);
    else return std::cerr << "unknown option " << k << "\n", usage(std::cerr), 2;
  }
  a.daemon = fs::absolute(a.daemon).string();
  if (!a.remote.empty()) {
    a.data = fs::absolute(a.data).string();
    if (a.remote.size() < (a.scenario == "membership" ? 4u : 3u)) return std::cerr << "--remote: not enough machines\n", 2;
    if (a.scenario != "stream" && a.scenario != "txn" && a.scenario != "membership" && a.scenario != "throughput")
      return std::cerr << "--remote: only for the scenarios stream, txn, membership and throughput\n", 2;
    if (a.data.size() < 6 || !std::ranges::all_of(a.data, [](unsigned char ch) { return std::isalnum(ch) || std::strchr("/._-", ch); }))
      return std::cerr << "--data: a plain absolute path on the machines\n", 2;
  }
  for (auto& f : a.faults)
    if (f != "kill" && (a.remote.empty() || (f != "power" && f != "partition"))) return std::cerr << "--faults: kill; with --remote also power, partition\n", 2;
  if (a.faults.empty()) return std::cerr << "--faults is empty\n", 2;
  std::error_code ec;
  if (a.remote.empty()) fs::remove_all(a.data, ec);
  if (a.scenario == "resync") return resync_scenario(a);
  if (a.scenario == "stream" || a.scenario == "txn") return stream_scenario(a);
  if (a.scenario == "membership") return membership_scenario(a);
  if (a.scenario == "throughput") return throughput_scenario(a);
  if (a.scenario == "deadletter") return deadletter_scenario(a);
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
  if (!g_fail && a.remote.empty()) fs::remove_all(a.data, ec);
  return g_fail ? 1 : 0;
}
