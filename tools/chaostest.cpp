// rstratix-chaostest: fault injection on a real multi-process replicated cluster.
//
// Every replica-to-replica link runs through an in-process TCP proxy that can be cut
// and healed per direction, so network partitions are real (connections refused and
// broken) without root privileges. Client connections go to the nodes directly.
//
//   rstratix-chaostest --daemon <rstratixd> [--nodes 3|5] [--scenario partition|ack-kill|soak]
//                      [--minutes N] [--backlog N] [--port P] [--data DIR] [--out FILE]
//
// partition  isolate the leader (failover; no write acknowledged without a majority),
//            heal (rejoin), split the cluster minority/majority (5 nodes), cut every link
//            (no majority: writes refused), heal (recovery); then verify
// ack-kill   SIGKILL the leader while a consumer confirms acks on a backlog; verify that
//            no confirmed ack comes back and nothing acknowledged is lost
// soak       mixed workload for --minutes: 2 producers, 3 consumers acking or nack-retrying,
//            producers pausing above 50,000 outstanding jobs (steady state),
//            a follower SIGKILL every 5 minutes and a leader SIGKILL every 15 minutes;
//            one JSON line per minute (rates, publish p99, max replication lag, RSS per node)
//
// Verification (every scenario): every publish the cluster acknowledged is either
// confirmed-acked or still queued at the end ("lost" otherwise), no job whose ack was
// confirmed is still queued ("resurrected"), and every replica ends with the same depth.
// Prints RESULT {json}; exit status 1 if any check fails.
#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <signal.h>
#include <sys/socket.h>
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
  std::string daemon = "rstratixd", data = "rstratix-chaostest-data", scenario = "partition", out;
  int nodes = 3, port = 19700, minutes = 10;
  std::uint64_t backlog = 200'000;
};

std::uint64_t g_fail = 0;
void fail(const std::string& s) {
  ++g_fail;
  std::cerr << "  FAIL " << s << std::endl;
}
double ms_since(Clock::time_point t) { return std::chrono::duration<double, std::milli>(Clock::now() - t).count(); }
std::int64_t now_ms() { return std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now().time_since_epoch()).count(); }

// ------------------------------------------------------------------ link proxies
// One listener per directed link i->j (node i dials node j through it). cut(i, j) closes
// the link's open connections and refuses new ones until heal(i, j).
class Links {
 public:
  Links(int nodes, int base) : n_(nodes), base_(base) {}
  ~Links() { stop(); }
  int port(int from, int to) const { return base_ + 300 + from * 10 + to; }
  void start(const std::map<int, int>& raft_ports) {
    for (int i = 1; i <= n_; ++i)
      for (int j = 1; j <= n_; ++j)
        if (i != j) links_.push_back(std::make_unique<Link>(this, i, j, port(i, j), raft_ports.at(j)));
    for (auto& l : links_) l->run();
  }
  void cut(int i, int j) { set(i, j, true); }
  void heal(int i, int j) { set(i, j, false); }
  void isolate(int i) {
    for (int j = 1; j <= n_; ++j)
      if (j != i) cut(i, j), cut(j, i);
  }
  void split(const std::set<int>& side) {  // cut every link crossing the side's boundary
    for (int i = 1; i <= n_; ++i)
      for (int j = 1; j <= n_; ++j)
        if (i != j && side.contains(i) != side.contains(j)) cut(i, j);
  }
  void cut_all() {
    for (auto& l : links_) l->set_cut(true);
  }
  void heal_all() {
    for (auto& l : links_) l->set_cut(false);
  }
  void stop() {
    for (auto& l : links_) l->stop();
    links_.clear();
  }

 private:
  struct Link {
    Links* owner;
    int from, to, listen_port, target_port;
    int lfd = -1;
    std::atomic<bool> cut{false}, stopping{false};
    std::thread acceptor;
    std::mutex mu;
    std::vector<int> open;  // sockets of live connections (both ends)
    std::vector<std::thread> pumps;
    Link(Links* o, int f, int t, int lp, int tp) : owner(o), from(f), to(t), listen_port(lp), target_port(tp) {}
    void run() {
      lfd = ::socket(AF_INET, SOCK_STREAM, 0);
      int one = 1;
      ::setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
      sockaddr_in a{};
      a.sin_family = AF_INET;
      a.sin_port = htons(static_cast<std::uint16_t>(listen_port));
      a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
      if (::bind(lfd, reinterpret_cast<sockaddr*>(&a), sizeof a) != 0 || ::listen(lfd, 64) != 0) {
        std::cerr << "proxy: cannot listen on " << listen_port << ": " << std::strerror(errno) << "\n";
        std::exit(2);
      }
      acceptor = std::thread([this] { accept_loop(); });
    }
    void accept_loop() {
      while (!stopping) {
        pollfd p{lfd, POLLIN, 0};
        if (::poll(&p, 1, 100) <= 0) continue;
        int c = ::accept(lfd, nullptr, nullptr);
        if (c < 0) continue;
        if (cut) {
          ::close(c);  // partitioned: refuse
          continue;
        }
        int s = ::socket(AF_INET, SOCK_STREAM, 0);
        sockaddr_in a{};
        a.sin_family = AF_INET;
        a.sin_port = htons(static_cast<std::uint16_t>(target_port));
        a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        if (::connect(s, reinterpret_cast<sockaddr*>(&a), sizeof a) != 0) {
          ::close(c);
          ::close(s);
          continue;
        }
        std::lock_guard lk(mu);
        open.push_back(c);
        open.push_back(s);
        pumps.emplace_back([this, c, s] { pump(c, s); });
      }
    }
    void pump(int a, int b) {
      char buf[64 * 1024];
      pollfd p[2] = {{a, POLLIN, 0}, {b, POLLIN, 0}};
      while (!stopping && !cut) {
        if (::poll(p, 2, 100) <= 0) continue;
        bool done = false;
        for (int k = 0; k < 2 && !done; ++k) {
          if (!(p[k].revents & (POLLIN | POLLHUP | POLLERR))) continue;
          auto n = ::read(p[k].fd, buf, sizeof buf);
          if (n <= 0) {
            done = true;
            break;
          }
          for (ssize_t off = 0; off < n;) {
            auto w = ::write(p[1 - k].fd, buf + off, static_cast<std::size_t>(n - off));
            if (w <= 0) {
              done = true;
              break;
            }
            off += w;
          }
        }
        if (done) break;
      }
      ::shutdown(a, SHUT_RDWR);
      ::shutdown(b, SHUT_RDWR);
      ::close(a);
      ::close(b);
      std::lock_guard lk(mu);
      std::erase(open, a);
      std::erase(open, b);
    }
    void set_cut(bool c) {
      cut = c;
      if (c) {
        std::lock_guard lk(mu);
        for (int fd : open) ::shutdown(fd, SHUT_RDWR);  // break live connections now
      }
    }
    void stop() {
      stopping = true;
      set_cut(true);
      if (acceptor.joinable()) acceptor.join();
      std::vector<std::thread> ts;
      {
        std::lock_guard lk(mu);
        ts.swap(pumps);
      }
      for (auto& t : ts) t.join();
      if (lfd >= 0) ::close(lfd);
    }
  };
  void set(int i, int j, bool c) {
    for (auto& l : links_)
      if (l->from == i && l->to == j) l->set_cut(c);
  }
  int n_, base_;
  std::vector<std::unique_ptr<Link>> links_;
};

// ------------------------------------------------------------------ cluster
class Cluster {
 public:
  explicit Cluster(const Args& a) : a_(a), links_(a.nodes, a.port) {
    for (int i = 1; i <= a.nodes; ++i) raft_[i] = a.port + 100 + i;
  }
  ~Cluster() {
    for (int i = 1; i <= a_.nodes; ++i) kill(i, SIGKILL);
    links_.stop();
  }
  Links& links() { return links_; }
  int n() const { return a_.nodes; }
  int client_port(int i) const { return a_.port + i; }
  void start_links() { links_.start(raft_); }
  // node i reaches peer j through the proxy for link i->j
  std::string peers_for(int i) const {
    std::string s;
    for (int j = 1; j <= a_.nodes; ++j)
      s += std::format("{}{}=127.0.0.1:{}", s.empty() ? "" : ",", j, j == i ? raft_.at(j) : links_.port(i, j));
    return s;
  }
  std::string clients() const {
    std::string s;
    for (int j = 1; j <= a_.nodes; ++j) s += std::format("{}{}=127.0.0.1:{}", s.empty() ? "" : ",", j, client_port(j));
    return s;
  }
  void start(int i) {
    auto dir = fs::path(a_.data) / std::format("n{}", i);
    fs::create_directories(dir);
    auto pid = ::fork();
    if (pid == 0) {
      if (auto* f = std::freopen((dir / "rstratixd.log").c_str(), "a", stderr)) (void)f;
      std::vector<std::string> args = {a_.daemon,
                                       "--profile=standard",
                                       "--data_dir=" + dir.string(),
                                       std::format("--tcp_port={}", client_port(i)),
                                       std::format("--http_port={}", a_.port + 50 + i),
                                       "--tcp_host=127.0.0.1",
                                       "--http_host=127.0.0.1",
                                       "--auth_required=false",
                                       "--log_stderr=true",
                                       "--cluster_secret=chaostest-secret-0123456789",
                                       std::format("--replication_id={}", i),
                                       std::format("--replication_port={}", raft_.at(i)),
                                       "--replication_peers=" + peers_for(i),
                                       "--replication_clients=" + clients(),
                                       "--replication_tick_ms=50",
                                       "--replication_election_ticks=10",
                                       "--replication_snapshot_every=5000"};
      std::vector<char*> argv;
      for (auto& s : args) argv.push_back(s.data());
      argv.push_back(nullptr);
      ::execv(a_.daemon.c_str(), argv.data());
      std::perror("execv");
      std::_Exit(127);
    }
    pid_[i] = pid;
  }
  void kill(int i, int sig) {
    auto it = pid_.find(i);
    if (it == pid_.end() || it->second <= 0) return;
    ::kill(it->second, sig);
    int st = 0;
    ::waitpid(it->second, &st, 0);
    it->second = -1;
  }
  bool up(int i) const { return pid_.contains(i) && pid_.at(i) > 0; }
  std::uint64_t rss_kib(int i) const {
    if (!up(i)) return 0;
    std::ifstream in(std::format("/proc/{}/status", pid_.at(i)));
    for (std::string l; std::getline(in, l);)
      if (l.starts_with("VmRSS:")) return std::stoull(l.substr(6));
    return 0;
  }
  std::unique_ptr<client::Client> connect(int i, std::chrono::milliseconds wait = 5s) const {
    client::Options o;
    o.port = static_cast<std::uint16_t>(client_port(i));
    o.client_id = "chaostest";
    o.request_timeout = 3s;
    auto end = Clock::now() + wait;
    while (Clock::now() < end) {
      if (auto c = client::Client::connect(o)) return std::move(*c);
      std::this_thread::sleep_for(50ms);
    }
    return nullptr;
  }
  json::object admin(int i, json::object req) const {
    auto c = connect(i, 1500ms);
    if (!c) return {};
    auto r = c->admin(std::move(req));
    return r && r->is_object() ? r->as_object() : json::object{};
  }
  json::object info(int i, const std::string& q) const { return admin(i, {{"op", "queue.info"}, {"name", q}}); }
  // A node that believes it leads q. During a partition two nodes may (an isolated old
  // leader until check-quorum steps it down); prefer the one that is not cut off.
  int leader(const std::string& q, const std::set<int>& exclude = {}) const {
    for (int i = 1; i <= a_.nodes; ++i) {
      if (!up(i) || exclude.contains(i)) continue;
      auto o = info(i, q);
      if (auto it = o.find("replication"); it != o.end() && it->value().is_object())
        if (auto r = it->value().as_object().find("role"); r != it->value().as_object().end() && r->value() == "leader") return i;
    }
    return 0;
  }
  int wait_leader(const std::string& q, std::chrono::milliseconds max = 20s, const std::set<int>& exclude = {}) const {
    auto end = Clock::now() + max;
    while (Clock::now() < end) {
      if (int l = leader(q, exclude)) return l;
      std::this_thread::sleep_for(50ms);
    }
    return 0;
  }
  std::uint64_t depth(int i, const std::string& q) const {
    auto o = info(i, q);
    std::uint64_t d = 0;
    for (auto* k : {"depth", "unacked", "delayed"})
      if (auto it = o.find(k); it != o.end() && it->value().is_number()) d += it->value().to_number<std::uint64_t>();
    return d;
  }
  // largest replication lag (entries) the leader reports for q
  std::uint64_t max_lag(int leader, const std::string& q) const {
    auto st = admin(leader, {{"op", "replication.status"}});
    std::uint64_t mx = 0;
    if (auto qs = st.find("queues"); qs != st.end() && qs->value().is_object())
      if (auto g = qs->value().as_object().find(q); g != qs->value().as_object().end() && g->value().is_object())
        if (auto ps = g->value().as_object().find("peers"); ps != g->value().as_object().end()) {
          auto each = [&](const json::value& p) {
            if (p.is_object())
              if (auto l = p.as_object().find("lag"); l != p.as_object().end() && l->value().is_number())
                mx = std::max(mx, l->value().to_number<std::uint64_t>());
          };
          if (ps->value().is_array())
            for (auto& p : ps->value().as_array()) each(p);
          else if (ps->value().is_object())
            for (auto& [_, p] : ps->value().as_object()) each(p);
        }
    return mx;
  }

 private:
  const Args& a_;
  Links links_;
  std::map<int, int> raft_;
  std::map<int, pid_t> pid_;
};

std::string payload(std::uint64_t id, std::size_t size = 64) {
  std::string p(std::max<std::size_t>(size, 8), 'c');
  std::memcpy(p.data(), &id, 8);
  return p;
}
std::uint64_t id_of(const std::string& p) {
  std::uint64_t id = 0;
  if (p.size() >= 8) std::memcpy(&id, p.data(), 8);
  return id;
}

bool create_queue(Cluster& c, const std::string& q) {
  auto t = Clock::now();
  while (ms_since(t) < 30000) {
    for (int i = 1; i <= c.n(); ++i) {
      auto r = c.admin(i, {{"op", "queue.create"}, {"config", {{"name", q}, {"replicas", c.n()}, {"ack_wait_ms", 5000}}}});
      if (!r.empty() && !r.contains("error")) return true;
      if (auto e = r.find("message"); e != r.end() && e->value().is_string() && std::string(e->value().as_string()).find("exists") != std::string::npos)
        return true;
    }
    std::this_thread::sleep_for(200ms);
  }
  return false;
}

// ------------------------------------------------------------------ workload + ledger
struct Ledger {
  std::mutex mu;
  std::set<std::uint64_t> published, confirmed_acked, ack_unknown;
  std::map<std::uint64_t, int> delivered;
  std::vector<double> pub_lat_ms;  // current minute
  std::uint64_t publish_errors = 0, nacks = 0;
};

// Producers and a confirming consumer that follow the leader. nack_pct of deliveries are
// nacked (requeued for retry) instead of acked.
class Workload {
 public:
  // max_backlog > 0: producers pause while more than this many published jobs are not
  // yet acked (steady state for long runs instead of an ever-growing queue)
  Workload(Cluster& c, std::string q, Ledger& L, int producers, int nack_pct, int consumers = 1, std::uint64_t max_backlog = 0)
      : c_(c), q_(std::move(q)), L_(L), max_backlog_(max_backlog) {
    for (int p = 0; p < producers; ++p) ts_.emplace_back([this] { produce(); });
    for (int k = 0; k < consumers; ++k) ts_.emplace_back([this, nack_pct, k] { consume(nack_pct, 42 + static_cast<unsigned>(k)); });
  }
  ~Workload() { stop(); }
  void stop() {
    stop_ = true;
    for (auto& t : ts_)
      if (t.joinable()) t.join();
  }
  std::atomic<std::int64_t> last_ok_ms{0};
  // newest acknowledged write per node (a failover counts only writes on the new side)
  std::atomic<std::int64_t> last_ok_by[8] = {};
  std::set<int> avoid;  // nodes clients should not follow (e.g. an isolated old leader)
  std::mutex avoid_mu;

 private:
  int pick_leader() {
    std::set<int> ex;
    {
      std::lock_guard lk(avoid_mu);
      ex = avoid;
    }
    return c_.leader(q_, ex);
  }
  void produce() {
    std::unique_ptr<client::Client> cl;
    int node = 0;
    while (!stop_) {
      if (!cl) {
        node = pick_leader();
        if (!node || !(cl = c_.connect(node, 1s))) {
          std::this_thread::sleep_for(20ms);
          continue;
        }
      }
      if (max_backlog_) {
        std::size_t outstanding;
        {
          std::lock_guard lk(L_.mu);
          outstanding = L_.published.size() - std::min(L_.published.size(), L_.confirmed_acked.size());
        }
        if (outstanding > max_backlog_) {
          std::this_thread::sleep_for(10ms);
          continue;
        }
      }
      auto id = next_id_.fetch_add(1);
      Message m;
      m.payload = payload(id);
      auto t = Clock::now();
      if (auto r = cl->publish_queue(q_, std::move(m))) {
        std::lock_guard lk(L_.mu);
        L_.published.insert(id);
        L_.pub_lat_ms.push_back(ms_since(t));
        auto ms = now_ms();
        last_ok_ms = ms;
        if (node > 0 && node < 8) last_ok_by[node] = ms;
      } else {
        std::lock_guard lk(L_.mu);
        ++L_.publish_errors;
        cl.reset();
      }
    }
  }
  void consume(int nack_pct, unsigned seed) {
    std::mt19937 rng(seed);
    while (!stop_) {
      int l = pick_leader();
      auto w = l ? c_.connect(l, 1s) : nullptr;
      if (!w) {
        std::this_thread::sleep_for(20ms);
        continue;
      }
      while (!stop_) {
        auto ds = w->get(q_, 50);
        if (!ds) break;
        if (ds->empty()) {
          std::this_thread::sleep_for(5ms);
          continue;
        }
        bool broken = false;
        for (auto& d : *ds) {
          auto id = id_of(d.msg.payload);
          {
            std::lock_guard lk(L_.mu);
            ++L_.delivered[id];
          }
          if (nack_pct && static_cast<int>(rng() % 100) < nack_pct) {
            if (w->nack(q_, d.tag, true, 0)) {
              std::lock_guard lk(L_.mu);
              ++L_.nacks;
              continue;
            }
            broken = true;
            break;
          }
          if (w->ack(q_, d.tag, false, /*wait=*/true)) {
            std::lock_guard lk(L_.mu);
            L_.confirmed_acked.insert(id);
            L_.ack_unknown.erase(id);
          } else {
            std::lock_guard lk(L_.mu);
            L_.ack_unknown.insert(id);
            broken = true;
            break;
          }
        }
        if (broken) break;
      }
    }
  }
  Cluster& c_;
  std::string q_;
  Ledger& L_;
  std::uint64_t max_backlog_ = 0;
  std::atomic<bool> stop_{false};
  std::atomic<std::uint64_t> next_id_{1};
  std::vector<std::thread> ts_;
};

// Drains the queue at the leader and checks the ledger. Adds lost/resurrected/converged.
void verify(Cluster& c, const std::string& q, Ledger& L, json::object& result) {
  int l = c.wait_leader(q, 30s);
  std::set<std::uint64_t> remaining;
  if (auto w = l ? c.connect(l, 5s) : nullptr)
    for (;;) {
      auto ds = w->get(q, 5000);
      if (!ds || ds->empty()) break;
      for (auto& d : *ds) remaining.insert(id_of(d.msg.payload));
      (void)w->ack(q, ds->back().tag, /*multiple=*/true, /*wait=*/true);  // one ack per batch
    }
  std::lock_guard lk(L.mu);
  std::uint64_t lost = 0, resurrected = 0, redelivered = 0;
  for (auto id : L.published)
    if (!L.confirmed_acked.contains(id) && !L.ack_unknown.contains(id) && !remaining.contains(id)) ++lost;
  for (auto id : L.confirmed_acked) resurrected += remaining.contains(id);
  for (auto& [id, n] : L.delivered) redelivered += n > 1 ? n - 1 : 0;
  result["published_acknowledged"] = L.published.size();
  result["acks_confirmed"] = L.confirmed_acked.size();
  result["remaining"] = remaining.size();
  result["lost"] = lost;
  result["resurrected_acks"] = resurrected;
  result["redeliveries"] = redelivered;
  result["nacks"] = L.nacks;
  result["publish_errors"] = L.publish_errors;
  std::cerr << std::format("verify: {} published, {} acks confirmed, {} still queued; lost {}, resurrected {}, redeliveries {}\n",
                           L.published.size(), L.confirmed_acked.size(), remaining.size(), lost, resurrected, redelivered);
  if (lost) fail(std::format("{} acknowledged publishes lost", lost));
  if (resurrected) fail(std::format("{} jobs came back after their ack was confirmed", resurrected));
  bool equal = false;
  auto t = Clock::now();
  while (ms_since(t) < 20000 && !equal) {
    std::set<std::uint64_t> ds;
    for (int i = 1; i <= c.n(); ++i)
      if (c.up(i)) ds.insert(c.depth(i, q));
    equal = ds.size() == 1;
    if (!equal) std::this_thread::sleep_for(200ms);
  }
  result["final_depths_equal"] = equal;
  if (!equal) fail("replica depths differ at the end");
}

// Time until a node outside `exclude` acknowledges a write sent after `since`.
std::int64_t wait_writes(Workload& w, std::int64_t since, const std::set<int>& exclude = {}, std::int64_t max_ms = 30000) {
  auto newest = [&] {
    std::int64_t m = 0;
    for (int i = 1; i < 8; ++i)
      if (!exclude.contains(i)) m = std::max(m, w.last_ok_by[i].load());
    return m;
  };
  // a write acknowledged within the first 50 ms may have been sent before the cut
  while (newest() <= since + 50 && now_ms() - since < max_ms) std::this_thread::sleep_for(5ms);
  return newest() > since + 50 ? newest() - since : -1;
}

// ------------------------------------------------------------------ scenarios
int partition_scenario(Cluster& c, const std::string& q, json::object& result) {
  Ledger L;
  Workload w(c, q, L, 2, 0);
  std::this_thread::sleep_for(3s);
  // 1. isolate the leader
  int old = c.leader(q);
  {
    std::lock_guard lk(w.avoid_mu);
    w.avoid = {old};
  }
  auto t_iso = now_ms();
  c.links().isolate(old);
  std::cerr << std::format("partition: leader node {} isolated from every peer\n", old);
  auto failover = wait_writes(w, t_iso, {old});
  int nl = c.wait_leader(q, 10s, {old});
  result["isolated_leader_failover_ms"] = failover;
  result["new_leader"] = nl;
  std::cerr << std::format("  writes resumed on the majority after {} ms (new leader node {})\n", failover, nl);
  if (failover < 0) fail("the majority did not elect a leader and resume writes");
  // the isolated node alone must not acknowledge writes
  {
    std::this_thread::sleep_for(1500ms);  // check-quorum steps the isolated leader down
    auto cl = c.connect(old, 2s);
    bool refused = true;
    if (cl) {
      Message m;
      m.payload = payload(9'000'000'000ull);
      if (cl->publish_queue(q, std::move(m))) refused = false;
    }
    result["isolated_node_writes_refused"] = refused;
    std::cerr << std::format("  isolated node: writes {}\n", refused ? "refused" : "ACCEPTED");
    if (!refused) fail("the isolated node acknowledged a write without a majority");
  }
  std::this_thread::sleep_for(3s);
  // 2. heal: the old leader rejoins as a follower
  auto t_heal = Clock::now();
  c.links().heal_all();
  {
    std::lock_guard lk(w.avoid_mu);
    w.avoid.clear();
  }
  std::this_thread::sleep_for(2s);
  std::set<std::uint64_t> ds;
  for (int i = 1; i <= c.n(); ++i) ds.insert(c.depth(i, q));
  result["heal_rejoin_ms"] = ms_since(t_heal);
  // 3. minority/majority split (5 nodes: {leader, one follower} vs three; 3 nodes: leader alone)
  int l = c.wait_leader(q, 10s);
  std::set<int> minority{l};
  if (c.n() >= 5)
    for (int i = 1; i <= c.n() && minority.size() < 2; ++i)
      if (i != l) minority.insert(i);
  {
    std::lock_guard lk(w.avoid_mu);
    w.avoid = minority;
  }
  auto t_split = now_ms();
  c.links().split(minority);
  auto split_failover = wait_writes(w, t_split, minority);
  result["split_minority_size"] = minority.size();
  result["split_failover_ms"] = split_failover;
  std::cerr << std::format("split: minority of {} cut off; majority resumed writes after {} ms\n", minority.size(), split_failover);
  if (split_failover < 0) fail("the majority side did not resume writes after the split");
  std::this_thread::sleep_for(3s);
  c.links().heal_all();
  {
    std::lock_guard lk(w.avoid_mu);
    w.avoid.clear();
  }
  std::this_thread::sleep_for(3s);
  // 4. full partition: no majority anywhere
  auto t_cut = now_ms();
  c.links().cut_all();
  std::this_thread::sleep_for(2500ms);
  auto ok_after_cut = w.last_ok_ms.load();
  std::this_thread::sleep_for(3s);
  bool refused = w.last_ok_ms.load() == ok_after_cut;
  result["full_partition_writes_refused"] = refused;
  std::cerr << std::format("full partition: writes {}\n", refused ? "refused everywhere" : "STILL ACKNOWLEDGED");
  if (!refused) fail("writes were acknowledged with every link cut");
  auto t_back = now_ms();
  c.links().heal_all();
  auto recovered = wait_writes(w, t_back);
  result["majority_recovery_ms"] = recovered;
  std::cerr << std::format("links healed: writes resumed after {} ms\n", recovered);
  if (recovered < 0) fail("writes did not resume after the partition healed");
  (void)t_cut;
  std::this_thread::sleep_for(2s);
  w.stop();
  verify(c, q, L, result);
  return 0;
}

int ack_kill_scenario(Cluster& c, const std::string& q, const Args& a, json::object& result) {
  Ledger L;
  // backlog through the leader (batched producer), recorded as published
  int l = c.wait_leader(q);
  {
    auto cl = c.connect(l);
    auto prod = cl->queue_producer(q, 1000, 8);
    std::mutex mu;
    std::condition_variable cv;
    std::uint64_t out = 0;
    for (std::uint64_t i = 0; i < a.backlog; ++i) {
      {
        std::unique_lock lk(mu);
        cv.wait(lk, [&] { return out < 20'000; });
        ++out;
      }
      Message m;
      m.payload = payload(5'000'000'000ull + i);
      auto id = 5'000'000'000ull + i;
      prod->publish(std::move(m), [&, id](Result<std::uint64_t> r) {
        {
          std::lock_guard lk(L.mu);
          if (r) L.published.insert(id);
        }
        std::lock_guard lk(mu);
        --out;
        cv.notify_one();
      });
    }
    std::unique_lock lk(mu);
    cv.wait(lk, [&] { return out == 0; });
  }
  std::cerr << std::format("ack-kill: backlog of {} jobs on leader node {}\n", L.published.size(), l);
  Workload w(c, q, L, 0, 0);  // consumer only: confirms every ack
  // kill once acks are flowing (2,000 confirmed), at most 2 minutes
  auto t_flow = Clock::now();
  for (;;) {
    std::size_t n;
    {
      std::lock_guard lk(L.mu);
      n = L.confirmed_acked.size();
    }
    if (n >= std::min<std::uint64_t>(a.backlog / 4, 2'000)) break;
    if (ms_since(t_flow) > 120000) {
      fail(std::format("acks did not start flowing ({} confirmed in 2 minutes)", n));
      return 1;
    }
    std::this_thread::sleep_for(10ms);
  }
  auto t_kill = Clock::now();
  std::size_t acked_before;
  {
    std::lock_guard lk(L.mu);
    acked_before = L.confirmed_acked.size();
  }
  c.kill(l, SIGKILL);
  std::cerr << std::format("SIGKILL leader node {} after {} confirmed acks\n", l, acked_before);
  int nl = c.wait_leader(q, 20s, {l});
  result["acks_before_kill"] = acked_before;
  result["new_leader_ms"] = nl ? ms_since(t_kill) : -1.0;
  // acks resume on the new leader
  auto t_wait = Clock::now();
  std::size_t after = acked_before;
  while (ms_since(t_wait) < 30000) {
    {
      std::lock_guard lk(L.mu);
      after = L.confirmed_acked.size();
    }
    if (after > acked_before + 1000) break;
    std::this_thread::sleep_for(10ms);
  }
  result["acks_resumed_ms"] = after > acked_before + 1000 ? ms_since(t_kill) : -1.0;
  std::cerr << std::format("  acks resumed after {:.0f} ms on node {}\n", ms_since(t_kill), nl);
  if (after <= acked_before + 1000) fail("acks did not resume after the leader was killed");
  std::this_thread::sleep_for(3s);
  w.stop();
  c.start(l);  // the killed node rejoins; all replicas must converge
  std::this_thread::sleep_for(3s);
  verify(c, q, L, result);
  return 0;
}

int soak_scenario(Cluster& c, const std::string& q, const Args& a, json::object& result) {
  Ledger L;
  Workload w(c, q, L, 2, 10, 3, 50'000);  // 10% of deliveries nacked for retry; backlog capped at 50k
  std::ofstream out;
  if (!a.out.empty()) out.open(a.out, std::ios::app);
  std::mt19937 rng(7);
  std::uint64_t prev_pub = 0, prev_ack = 0, follower_kills = 0, leader_kills = 0;
  std::uint64_t worst_p99_ms = 0, max_lag = 0, max_rss = 0;
  for (int minute = 1; minute <= a.minutes; ++minute) {
    std::this_thread::sleep_for(60s);
    int l = c.leader(q);
    std::string event;
    if (minute % 15 == 0 && l) {  // leader failure
      c.kill(l, SIGKILL);
      ++leader_kills;
      event = std::format("leader {} killed", l);
      std::this_thread::sleep_for(5s);
      c.start(l);
    } else if (minute % 5 == 0 && l) {  // follower failure
      int f = l;
      while (f == l) f = 1 + static_cast<int>(rng() % static_cast<unsigned>(c.n()));
      c.kill(f, SIGKILL);
      ++follower_kills;
      event = std::format("follower {} killed", f);
      std::this_thread::sleep_for(5s);
      c.start(f);
    }
    std::vector<double> lat;
    std::uint64_t pub, ack, errs;
    {
      std::lock_guard lk(L.mu);
      lat.swap(L.pub_lat_ms);
      pub = L.published.size();
      ack = L.confirmed_acked.size();
      errs = L.publish_errors;
    }
    std::sort(lat.begin(), lat.end());
    auto pct = [&](double p) { return lat.empty() ? 0.0 : lat[std::min(lat.size() - 1, static_cast<std::size_t>(p * static_cast<double>(lat.size())))]; };
    int ln = c.leader(q);
    auto lag = ln ? c.max_lag(ln, q) : 0;
    json::object rss;
    for (int i = 1; i <= c.n(); ++i) {
      auto r = c.rss_kib(i);
      rss[std::to_string(i)] = r;
      max_rss = std::max<std::uint64_t>(max_rss, r);
    }
    worst_p99_ms = std::max<std::uint64_t>(worst_p99_ms, static_cast<std::uint64_t>(pct(0.99)));
    max_lag = std::max(max_lag, lag);
    json::object row{{"minute", minute},
                     {"published_per_s", static_cast<double>(pub - prev_pub) / 60.0},
                     {"acked_per_s", static_cast<double>(ack - prev_ack) / 60.0},
                     {"publish_p50_ms", pct(0.5)},
                     {"publish_p99_ms", pct(0.99)},
                     {"publish_p999_ms", pct(0.999)},
                     {"publish_errors_total", errs},
                     {"leader", ln},
                     {"max_replication_lag", lag},
                     {"queue_depth", ln ? c.depth(ln, q) : 0},
                     {"rss_kib", rss},
                     {"event", event}};
    prev_pub = pub;
    prev_ack = ack;
    std::cerr << json::serialize(row) << "\n";
    if (out) out << json::serialize(row) << "\n" << std::flush;
  }
  w.stop();
  for (int i = 1; i <= c.n(); ++i)
    if (!c.up(i)) c.start(i);
  std::this_thread::sleep_for(3s);
  result["minutes"] = a.minutes;
  result["follower_kills"] = follower_kills;
  result["leader_kills"] = leader_kills;
  result["worst_minute_publish_p99_ms"] = worst_p99_ms;
  result["max_replication_lag"] = max_lag;
  result["max_rss_kib"] = max_rss;
  verify(c, q, L, result);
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
    else if (k == "--port") a.port = std::stoi(v);
    else if (k == "--nodes") a.nodes = std::stoi(v);
    else if (k == "--scenario") a.scenario = v;
    else if (k == "--minutes") a.minutes = std::stoi(v);
    else if (k == "--backlog") a.backlog = std::stoull(v);
    else if (k == "--out") a.out = v;
    else return std::cerr << "unknown option " << k << "\n", 2;
  }
  if (a.nodes != 3 && a.nodes != 5) return std::cerr << "--nodes must be 3 or 5\n", 2;
  a.daemon = fs::absolute(a.daemon).string();
  std::error_code ec;
  fs::remove_all(a.data, ec);
  const std::string q = "chaos";
  json::object result{{"scenario", a.scenario}, {"nodes", a.nodes}};
  Cluster c(a);
  c.start_links();
  for (int i = 1; i <= a.nodes; ++i) c.start(i);
  if (!create_queue(c, q)) return std::cerr << "could not create the replicated queue\n", 1;
  auto t0 = Clock::now();
  int l = c.wait_leader(q, 30s);
  if (!l) return std::cerr << "no queue leader elected\n", 1;
  result["first_leader_ms"] = ms_since(t0);
  std::cerr << std::format("{} nodes up; queue leader node {}\n", a.nodes, l);
  int rc;
  if (a.scenario == "partition") rc = partition_scenario(c, q, result);
  else if (a.scenario == "ack-kill") rc = ack_kill_scenario(c, q, a, result);
  else if (a.scenario == "soak") rc = soak_scenario(c, q, a, result);
  else return std::cerr << "unknown scenario " << a.scenario << "\n", 2;
  result["ok"] = g_fail == 0 && rc == 0;
  std::cout << "RESULT " << json::serialize(result) << std::endl;
  for (int i = 1; i <= a.nodes; ++i) c.kill(i, SIGTERM);
  if (!g_fail) fs::remove_all(a.data, ec);
  return g_fail ? 1 : 0;
}
