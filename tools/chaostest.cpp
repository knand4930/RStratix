// rstratix-chaostest: fault injection on a real multi-process replicated cluster.
//
// Every replica-to-replica link runs through an in-process TCP proxy that can be cut
// and healed per direction, so network partitions are real (connections refused and
// broken) without root privileges. Client connections go to the nodes directly.
//
//   rstratix-chaostest --daemon <rstratixd> [--nodes 3|5] [--scenario partition|ack-kill|soak|mixed]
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
// mixed      the queue workload of soak and, at the same time, a stream with 6 leaders and
//            tiered storage, transactions, exactly-once processing over the Kafka protocol and
//            the cache of every node (mixedload.hpp). Each message is checked while the test
//            runs. A node is killed every --kill-every seconds (300), each third time the queue's
//            leader. --tiered 1: the nodes have a tier_dir (always so in local mode). In
//            remote mode the nodes need kafka_port (--kafka-port, 9092)
//
// Remote mode (--remote 1=10.0.1.10,2=10.0.2.10,3=10.0.3.10): the nodes are real servers
// running the packaged rstratix service, reached at <host>:7420 (--client-port). The tool
// controls them over ssh (--ssh, "{host}" is replaced): SIGKILL / start through systemctl,
// network partitions with iptables rules that drop the Raft port (--raft-port) between
// hosts, and two scenarios that need separate machines:
//
// power-loss  crash the leader's host, then a follower's, with the kernel's immediate
//             reboot (no sync, no shutdown: unflushed page cache is lost, as in a power
//             cut); measure failover and the time until the host serves again; verify
// resync      a follower is stopped while --backlog jobs are published, its whole data
//             directory is erased (a replaced disk), and it restarts: time until it holds
//             the backlog again, leader publish latency meanwhile, then an exact drain
// bench       batched publishing through the leader, one-at-a-time publish latency and
//             consume + ack rate, over the real network (works locally too)
//
// In remote mode each run uses a new queue (chaos-<scenario>-<time>) and leaves the nodes
// running. --token-file gives an admin token when the nodes require authentication.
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
#include <array>
#include <atomic>
#include <bit>
#include <boost/json.hpp>
#include <chrono>
#include <cctype>
#include <condition_variable>
#include <cstdio>
#include <ctime>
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

#include "mixedload.hpp"
#include "rstratix/client/client.hpp"

namespace fs = std::filesystem;
namespace json = boost::json;
using namespace std::chrono_literals;
using namespace rstratix;
using Clock = std::chrono::steady_clock;

namespace {

struct Args {
  std::string daemon = "rstratixd", data = "rstratix-chaostest-data", scenario = "partition", out;
  int nodes = 3, port = 19700, minutes = 10, kill_every = 300, kafka_port = 9092, rate = 200;
  bool tiered = false;
  std::uint64_t backlog = 200'000;
  // remote mode
  std::map<int, std::string> remote;  // replica id -> host
  std::string ssh = "ssh -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=5 {host}";
  std::string token;
  int client_port = 7420, raft_port = 7490;
};

std::string shell_quote(const std::string& s) {
  std::string r = "'";
  for (char ch : s) r += ch == '\'' ? std::string("'\\''") : std::string(1, ch);
  return r + "'";
}

// Commands on the nodes of a remote cluster, through ssh.
class Remote {
 public:
  explicit Remote(const Args& a) : a_(a) {}
  Remote(const Remote&) = default;
  std::string ssh(int i) const {
    std::string t = a_.ssh;
    for (std::size_t p; (p = t.find("{host}")) != std::string::npos;) t.replace(p, 6, a_.remote.at(i));
    return t;
  }
  int run(int i, const std::string& cmd) const { return std::system((ssh(i) + " " + shell_quote(cmd) + " >/dev/null 2>&1").c_str()); }
  std::string out(int i, const std::string& cmd) const {
    std::string r;
    if (FILE* f = ::popen((ssh(i) + " " + shell_quote(cmd) + " 2>/dev/null").c_str(), "r")) {
      char buf[4096];
      for (std::size_t n; (n = std::fread(buf, 1, sizeof buf, f)) > 0;) r.append(buf, n);
      ::pclose(f);
    }
    return r;
  }
  // one command per node, all at once
  void run_all(const std::map<int, std::string>& cmds) const {
    std::vector<std::thread> ts;
    for (auto& [i, cmd] : cmds) ts.emplace_back([this, i, cmd] { run(i, cmd); });
    for (auto& t : ts) t.join();
  }

 private:
  const Args& a_;
};

// Network faults between replicas: in-process proxies (local) or iptables (remote).
class Net {
 public:
  virtual ~Net() = default;
  virtual void isolate(int i) = 0;
  virtual void split(const std::set<int>& side) = 0;
  virtual void cut_all() = 0;
  virtual void heal_all() = 0;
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
class Links : public Net {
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
  void isolate(int i) override {
    for (int j = 1; j <= n_; ++j)
      if (j != i) cut(i, j), cut(j, i);
  }
  void split(const std::set<int>& side) override {  // cut every link crossing the side's boundary
    for (int i = 1; i <= n_; ++i)
      for (int j = 1; j <= n_; ++j)
        if (i != j && side.contains(i) != side.contains(j)) cut(i, j);
  }
  void cut_all() override {
    for (auto& l : links_) l->set_cut(true);
  }
  void heal_all() override {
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

// Remote partitions: on each host, chain RSXCHAOS (hooked into INPUT and OUTPUT) drops
// Raft traffic to and from the hosts it is cut off from. Client and cluster-HTTP
// connections are not touched, as with the local proxies.
class IptablesNet : public Net {
 public:
  IptablesNet(const Args& a, const Remote& r) : a_(a), r_(r) {
    std::map<int, std::string> cmds;
    for (auto& [i, _] : a_.remote)
      cmds[i] =
          "sudo sh -c 'iptables -w -N RSXCHAOS 2>/dev/null; iptables -w -C INPUT -j RSXCHAOS 2>/dev/null || iptables -w -I INPUT -j RSXCHAOS;"
          " iptables -w -C OUTPUT -j RSXCHAOS 2>/dev/null || iptables -w -I OUTPUT -j RSXCHAOS; iptables -w -F RSXCHAOS'";
    r_.run_all(cmds);
  }
  ~IptablesNet() override { heal_all(); }
  void isolate(int i) override {
    std::set<int> others;
    for (auto& [j, _] : a_.remote)
      if (j != i) others.insert(j);
    apply({{i, others}});
  }
  void split(const std::set<int>& side) override {
    std::map<int, std::set<int>> b;
    for (auto& [i, _] : a_.remote)
      for (auto& [j, __] : a_.remote)
        if (i != j && side.contains(i) != side.contains(j)) b[i].insert(j);
    apply(b);
  }
  void cut_all() override {
    std::map<int, std::set<int>> b;
    for (auto& [i, _] : a_.remote)
      for (auto& [j, __] : a_.remote)
        if (i != j) b[i].insert(j);
    apply(b);
  }
  void heal_all() override {
    std::map<int, std::string> cmds;
    for (auto& [i, _] : a_.remote) cmds[i] = "sudo iptables -w -F RSXCHAOS";
    r_.run_all(cmds);
  }

 private:
  // on host i, drop Raft packets exchanged with every host in block[i]
  void apply(const std::map<int, std::set<int>>& block) {
    std::map<int, std::string> cmds;
    for (auto& [i, peers] : block) {
      std::string c;
      for (int j : peers)
        for (auto* dir : {"-s", "-d"})
          for (auto* port : {"--dport", "--sport"})
            c += std::format("iptables -w -A RSXCHAOS {} {} -p tcp {} {} -j DROP; ", dir, a_.remote.at(j), port, a_.raft_port);
      cmds[i] = "sudo sh -c " + shell_quote(c);
    }
    r_.run_all(cmds);
  }
  const Args& a_;
  const Remote& r_;
};

// ------------------------------------------------------------------ cluster
class Cluster {
 public:
  explicit Cluster(const Args& a) : a_(a), links_(a.nodes, a.port), remote_(a) {
    for (int i = 1; i <= a.nodes; ++i) raft_[i] = a.port + 100 + i;
    if (is_remote()) {
      net_ = std::make_unique<IptablesNet>(a_, remote_);
      for (auto& [i, _] : a_.remote) pid_[i] = 1;  // the services run already
    }
  }
  ~Cluster() {
    if (is_remote()) {
      net_.reset();  // heal
      for (int i = 1; i <= a_.nodes; ++i)
        if (!up(i)) start(i);  // leave the cluster running
      return;
    }
    for (int i = 1; i <= a_.nodes; ++i) kill(i, SIGKILL);
    links_.stop();
  }
  bool is_remote() const { return !a_.remote.empty(); }
  Net& links() { return net_ ? *net_ : static_cast<Net&>(links_); }
  int n() const { return a_.nodes; }
  int client_port(int i) const { return is_remote() ? a_.client_port : a_.port + i; }
  int kafka_port(int i) const { return is_remote() ? a_.kafka_port : a_.port + 70 + i; }
  std::string host(int i) const { return is_remote() ? a_.remote.at(i) : "127.0.0.1"; }
  void start_links() {
    if (!is_remote()) links_.start(raft_);
  }
  // Erases node i's data (it must be stopped): a replaced disk.
  void wipe(int i) {
    if (is_remote()) remote_.run(i, "sudo sh -c 'rm -rf /var/lib/rstratix/*'");
    else {
      std::error_code ec;
      fs::remove_all(fs::path(a_.data) / std::format("n{}", i), ec);
    }
  }
  // Remote only: crash host i at once (kernel reboot without sync, like a power cut).
  // Returns at once: the ssh session dies with the host and would hang until its
  // keepalive gives up, so it runs on a detached thread.
  void crash_host(int i) {
    std::thread([r = remote_, i] { r.run(i, "sudo sh -c 'echo 1 > /proc/sys/kernel/sysrq; echo b > /proc/sysrq-trigger'"); }).detach();
    pid_[i] = -1;
  }
  // Remote only: wait until node i answers again (the service starts at boot). ms, or -1.
  double wait_serving(int i, std::chrono::seconds max) {
    auto t = Clock::now();
    while (Clock::now() - t < max) {
      if (auto c = connect(i, 2s)) {
        if (c->admin({{"op", "replication.status"}})) {
          pid_[i] = 1;
          return ms_since(t);
        }
      }
      std::this_thread::sleep_for(1s);
    }
    return -1;
  }
  const Remote& remote() const { return remote_; }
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
    if (is_remote()) {
      remote_.run(i, "sudo systemctl start rstratix");
      pid_[i] = 1;
      return;
    }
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
      if (a_.scenario == "mixed") {
        args.push_back(std::format("--kafka_port={}", kafka_port(i)));
        args.push_back("--tier_dir=" + fs::absolute(fs::path(a_.data) / std::format("tier{}", i)).string());
        fs::create_directories(fs::path(a_.data) / std::format("tier{}", i));
      }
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
    if (is_remote()) {
      // SIGKILL like a crash, then stop: systemd would otherwise restart it after RestartSec
      remote_.run(i, sig == SIGKILL ? "sudo systemctl kill -s SIGKILL rstratix; sudo systemctl stop rstratix" : "sudo systemctl stop rstratix");
      it->second = -1;
      return;
    }
    ::kill(it->second, sig);
    int st = 0;
    ::waitpid(it->second, &st, 0);
    it->second = -1;
  }
  bool up(int i) const { return pid_.contains(i) && pid_.at(i) > 0; }
  std::uint64_t rss_kib(int i) const {
    if (!up(i)) return 0;
    if (is_remote()) {
      auto o = remote_.out(i, "ps -o rss= -C rstratixd | head -1");
      try {
        return std::stoull(o);
      } catch (...) {
        return 0;
      }
    }
    std::ifstream in(std::format("/proc/{}/status", pid_.at(i)));
    for (std::string l; std::getline(in, l);)
      if (l.starts_with("VmRSS:")) return std::stoull(l.substr(6));
    return 0;
  }
  std::uint64_t open_files(int i) const {
    if (!up(i)) return 0;
    if (is_remote()) return std::strtoull(remote_.out(i, "sudo sh -c 'ls /proc/$(pidof -s rstratixd)/fd | wc -l'").c_str(), nullptr, 10);
    std::error_code ec;
    std::uint64_t n = 0;
    for (fs::directory_iterator it(std::format("/proc/{}/fd", pid_.at(i)), ec), end; !ec && it != end; it.increment(ec)) ++n;
    return n;
  }
  std::unique_ptr<client::Client> connect(int i, std::chrono::milliseconds wait = 5s) const {
    client::Options o;
    o.host = host(i);
    o.port = static_cast<std::uint16_t>(client_port(i));
    o.token = a_.token;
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
  // jobs held: ready + unacked + delayed (queue.info calls queued jobs "ready")
  std::uint64_t depth(int i, const std::string& q) const { return held(info(i, q)); }
  static std::uint64_t num(const json::object& o, const char* k) {
    auto it = o.find(k);
    return it != o.end() && it->value().is_number() ? it->value().to_number<std::uint64_t>() : 0;
  }
  static std::uint64_t held(const json::object& o) { return num(o, "ready") + num(o, "unacked") + num(o, "delayed"); }
  // What every replica must agree on once caught up: the jobs held and the next sequence
  // number (replicated state). "published" / "acked" are per-process statistics that
  // restart at zero with the process or a snapshot install, so they are not compared.
  // "" if the node did not answer.
  std::string replica_state(int i, const std::string& q) const {
    auto o = info(i, q);
    if (!o.contains("ready")) return "";
    return std::format("held={} next_seq={}", held(o), num(o, "next_seq"));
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
  Remote remote_;
  std::unique_ptr<Net> net_;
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
// Job ids are consecutive numbers: one bit each, so a day of jobs fits in a few megabytes.
class IdSet {  // bits in blocks, which exist only where there are ids: some scenarios begin at billions
 public:
  bool insert(std::uint64_t id) {
    auto& w = blocks_[id / kBits][id % kBits / 64];
    bool fresh = !(w >> (id % 64) & 1);
    w |= 1ull << (id % 64);
    n_ += fresh;
    return fresh;
  }
  void erase(std::uint64_t id) {
    if (contains(id)) blocks_[id / kBits][id % kBits / 64] &= ~(1ull << (id % 64)), --n_;
  }
  bool contains(std::uint64_t id) const {
    auto b = blocks_.find(id / kBits);
    return b != blocks_.end() && (b->second[id % kBits / 64] >> (id % 64) & 1);
  }
  std::size_t size() const { return n_; }
  template <class F>
  void each(F&& f) const {
    for (auto& [k, block] : blocks_)
      for (std::size_t w = 0; w < block.size(); ++w)
        for (auto b = block[w]; b; b &= b - 1) f(k * kBits + w * 64 + static_cast<std::uint64_t>(std::countr_zero(b)));
  }

 private:
  static constexpr std::uint64_t kBits = 1 << 16;
  std::map<std::uint64_t, std::array<std::uint64_t, kBits / 64>> blocks_;  // new ones are zero
  std::size_t n_ = 0;
};

struct Ledger {
  std::mutex mu;
  IdSet published, confirmed_acked, ack_unknown, delivered;
  std::uint64_t redelivered = 0;
  std::vector<double> pub_lat_ms;  // current minute
  std::vector<std::pair<std::int64_t, int>> ok_at;  // (now_ms, node) of every acknowledged publish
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
        L_.ok_at.emplace_back(ms, node);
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
            L_.redelivered += !L_.delivered.insert(id);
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
  std::uint64_t lost = 0, resurrected = 0, redelivered = L.redelivered;
  L.published.each([&](std::uint64_t id) { lost += !L.confirmed_acked.contains(id) && !L.ack_unknown.contains(id) && !remaining.contains(id); });
  for (auto id : remaining) resurrected += L.confirmed_acked.contains(id);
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
  std::set<std::string> states;
  auto t = Clock::now();
  while (ms_since(t) < 30000 && !equal) {
    states.clear();
    for (int i = 1; i <= c.n(); ++i)
      if (c.up(i)) states.insert(c.replica_state(i, q));
    equal = states.size() == 1 && !states.begin()->empty();
    if (!equal) std::this_thread::sleep_for(200ms);
  }
  result["replicas_identical"] = equal;
  if (!states.empty()) result["replica_state"] = *states.begin();
  std::cerr << std::format("replicas: {}\n", equal ? "identical, " + *states.begin() : "DIFFER");
  if (!equal)
    for (auto& st : states) std::cerr << "  " << (st.empty() ? std::string("(no answer)") : st) << "\n";
  if (!equal) fail("replicas differ at the end (jobs held or replicated counters)");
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

// The longest pause between acknowledged writes (on nodes outside `exclude`) from `since`
// to `until`: the outage the clients saw. Returns {pause ms, ms from `since` to the write
// that ended it}; {-1, -1} if no write followed the pause.
std::pair<std::int64_t, std::int64_t> write_outage(Ledger& L, std::int64_t since, std::int64_t until, const std::set<int>& exclude = {}) {
  std::vector<std::int64_t> ts;
  {
    std::lock_guard lk(L.mu);
    for (auto& [ms, node] : L.ok_at)
      if (ms >= since && ms <= until && !exclude.contains(node)) ts.push_back(ms);
  }
  std::sort(ts.begin(), ts.end());
  if (ts.empty()) return {-1, -1};
  std::int64_t prev = since, gap = 0, end = -1;
  for (auto t : ts) {
    if (t - prev > gap) gap = t - prev, end = t;
    prev = t;
  }
  return {gap, end < 0 ? 0 : end - since};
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
  c.links().isolate(old);
  auto t_iso = now_ms();  // after the cut is in place (remote: after the ssh command returned)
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
  c.links().split(minority);
  auto t_split = now_ms();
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
  c.links().heal_all();
  auto t_back = now_ms();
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
  // acks resume on the new leader: the first confirmed ack after the kill, then 1,000 more
  // (over a network each confirmed ack is one majority commit, a few ms)
  auto t_wait = Clock::now();
  std::size_t after = acked_before;
  double first_ms = -1;
  while (ms_since(t_wait) < 60000) {
    {
      std::lock_guard lk(L.mu);
      after = L.confirmed_acked.size();
    }
    if (first_ms < 0 && after > acked_before) first_ms = ms_since(t_kill);
    if (after > acked_before + 1000) break;
    std::this_thread::sleep_for(2ms);
  }
  result["acks_resumed_ms"] = first_ms;
  result["acks_1000_more_ms"] = after > acked_before + 1000 ? ms_since(t_kill) : -1.0;
  std::cerr << std::format("  first confirmed ack on node {} after {:.0f} ms; 1,000 more after {:.0f} ms\n", nl, first_ms, ms_since(t_kill));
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
      L.ok_at.clear();  // not used here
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

int mixed_scenario(Cluster& c, const std::string& q, const Args& a, json::object& result) {
  tools::MixOptions mo;
  for (int i = 1; i <= c.n(); ++i) mo.nodes.push_back({c.host(i), c.client_port(i), c.kafka_port(i)});
  mo.token = a.token;
  mo.stamp = std::to_string(std::time(nullptr));
  mo.tiered = a.tiered || !c.is_remote();
  mo.rate = a.rate;
  if (a.minutes < 60) {  // small enough that segments are moved and removed in a short run
    mo.segment_bytes = 1 << 20, mo.tier_after_bytes = 2 << 20, mo.retention_bytes = 64 << 20;
    mo.reread_minutes = 1;
  }
  tools::MixedLoad mix(mo);
  if (auto e = mix.setup(); !e.empty()) return fail("setup: " + e), 1;
  Ledger L;
  Workload w(c, q, L, 2, 10, 3, 50'000);
  mix.start();
  std::ofstream out;
  if (!a.out.empty()) out.open(a.out, std::ios::app);
  std::mt19937 rng(7);
  std::uint64_t kills = 0, leader_kills = 0, prev_pub = 0;
  json::object prev;
  auto t0 = Clock::now(), next_kill = t0 + std::chrono::seconds(a.kill_every);
  std::uint64_t last_event = 0;
  for (int minute = 1; minute <= a.minutes; ++minute) {
    std::string event;
    while (Clock::now() < t0 + std::chrono::minutes(minute)) {
      std::this_thread::sleep_for(100ms);
      if (Clock::now() < next_kill || t0 + std::chrono::minutes(a.minutes) - Clock::now() < 20s) continue;
      next_kill += std::chrono::seconds(a.kill_every);
      int l = c.leader(q), f = 1 + static_cast<int>(rng() % static_cast<unsigned>(c.n()));
      if (++kills % 3 == 0 && l) f = l;
      leader_kills += f == l;
      c.kill(f, SIGKILL);
      std::this_thread::sleep_for(5s);
      c.start(f);
      last_event = static_cast<std::uint64_t>(minute);
      event += std::format("{}node {} killed{}", event.empty() ? "" : ", ", f, f == l ? " (leader of the queue)" : "");
    }
    auto now = mix.counts();
    std::uint64_t pub, ack;
    std::vector<double> lat;
    {
      std::lock_guard lk(L.mu);
      lat.swap(L.pub_lat_ms);
      L.ok_at.clear();
      pub = L.published.size(), ack = L.confirmed_acked.size();
    }
    std::sort(lat.begin(), lat.end());
    json::object rss, files;
    for (int i = 1; i <= c.n(); ++i) rss[std::to_string(i)] = c.rss_kib(i), files[std::to_string(i)] = c.open_files(i);
    json::object row{{"minute", minute}, {"queue_published", pub}, {"queue_acked", ack}, {"queue_p99_ms", lat.empty() ? 0.0 : lat[lat.size() * 99 / 100]},
                     {"mix", now}, {"rss_kib", rss}, {"open_files", files}, {"event", event}};
    // A minute without a failure in which some part did nothing is a stall.
    if (minute > 1 && last_event + 1 < static_cast<std::uint64_t>(minute)) {
      for (const char* k : {"stream_sent", "stream_read", "txn_sent", "txn_read", "txn_jobs", "kafka_sent", "kafka_read", "cache_ops"})
        if (now.at(k) == prev.at(k)) fail(std::format("minute {}: no progress of {}", minute, k));
      if (pub == prev_pub) fail(std::format("minute {}: no progress of the queue", minute));
    }
    prev = now, prev_pub = pub;
    std::cerr << json::serialize(row) << "\n";
    if (out) out << json::serialize(row) << "\n" << std::flush;
  }
  w.stop();
  for (int i = 1; i <= c.n(); ++i)
    if (!c.up(i)) c.start(i);
  json::object m;
  for (auto& b : mix.finish(m)) fail(b);
  result["mix"] = std::move(m);
  result["minutes"] = a.minutes;
  result["kills"] = kills;
  result["leader_kills"] = leader_kills;
  verify(c, q, L, result);
  return 0;
}

// Every 200 ms until stopped: each reachable node's Raft view of q, one line per sample
// (time since start, then per node: role/term/leader/commit and the leader's peers).
class RaftProbe {
 public:
  RaftProbe(Cluster& c, std::string q, std::set<int> skip) : c_(c), q_(std::move(q)), skip_(std::move(skip)) {
    t_ = std::thread([this] { run(); });
  }
  ~RaftProbe() {
    stop_ = true;
    t_.join();
  }

 private:
  void run() {
    auto t0 = Clock::now();
    while (!stop_) {
      std::string line = std::format("  probe +{:5.0f}ms", ms_since(t0));
      for (int i = 1; i <= c_.n(); ++i) {
        if (skip_.contains(i)) continue;
        auto st = c_.admin(i, {{"op", "replication.status"}});
        auto qs = st.find("queues");
        if (qs == st.end() || !qs->value().is_object()) {
          line += std::format(" | n{} -", i);
          continue;
        }
        auto g = qs->value().as_object().find(q_);
        if (g == qs->value().as_object().end()) continue;
        auto v = g->value();
        if (v.is_object())
          if (auto r = v.as_object().find("raft"); r != v.as_object().end()) v = r->value();
        if (!v.is_object()) continue;
        auto& o = v.as_object();
        auto num = [&](const char* k) { auto it = o.find(k); return it != o.end() && it->value().is_number() ? it->value().to_number<std::uint64_t>() : 0; };
        auto str = [&](const char* k) { auto it = o.find(k); return it != o.end() && it->value().is_string() ? std::string(it->value().as_string()) : std::string("?"); };
        line += std::format(" | n{} {} t{} L{} c{} p{}", i, str("role"), num("term"), num("leader"), num("commit"), num("pending_proposals"));
        if (auto ps = o.find("peers"); ps != o.end() && ps->value().is_array())
          for (auto& pv : ps->value().as_array())
            if (pv.is_object()) {
              auto& po = pv.as_object();
              auto pn = [&](const char* k) { auto it = po.find(k); return it != po.end() && it->value().is_number() ? it->value().to_number<std::uint64_t>() : 0; };
              auto pa = po.find("active");
              line += std::format(" [{}:lag{}{}]", pn("id"), pn("lag"), pa != po.end() && pa->value().is_bool() && !pa->value().as_bool() ? ",inactive" : "");
            }
      }
      std::cerr << line << std::endl;
      std::this_thread::sleep_for(200ms);
    }
  }
  Cluster& c_;
  std::string q_;
  std::set<int> skip_;
  std::atomic<bool> stop_{false};
  std::thread t_;
};

// Remote: power cut of the leader's host, then of a follower's, under load.
int power_loss_scenario(Cluster& c, const std::string& q, json::object& result) {
  if (!c.is_remote()) return std::cerr << "power-loss needs --remote\n", 2;
  Ledger L;
  Workload w(c, q, L, 2, 0);
  std::this_thread::sleep_for(5s);
  for (const char* role : {"leader", "follower"}) {
    int l = c.wait_leader(q, 20s);
    int target = l;
    if (std::string_view(role) == "follower")
      for (int i = 1; i <= c.n(); ++i)
        if (i != l) target = i;
    {
      std::lock_guard lk(w.avoid_mu);
      w.avoid = {target};
    }
    auto t = now_ms();
    auto t_crash = Clock::now();
    std::int64_t resumed;
    {
      std::unique_ptr<RaftProbe> probe;
      if (std::getenv("CHAOS_PROBE")) probe = std::make_unique<RaftProbe>(c, q, std::set<int>{target});
      c.crash_host(target);
      std::cerr << std::format("power-loss: host of {} node {} crashed (immediate reboot)\n", role, target);
      std::this_thread::sleep_for(3s);  // the host is gone well before this
      resumed = wait_writes(w, t + 3000, {target});  // writes flow again (or never stopped)
      if (resumed >= 0) std::this_thread::sleep_for(1s);
    }
    auto [pause, resumed_at] = write_outage(L, t, now_ms(), {target});
    if (resumed < 0) resumed_at = -1;
    double back = c.wait_serving(target, 600s);
    if (back >= 0) back = ms_since(t_crash);  // from the crash
    result[std::format("{}_crash_longest_write_pause_ms", role)] = pause;
    result[std::format("{}_crash_writes_resumed_ms", role)] = resumed_at;
    result[std::format("{}_crash_host_serving_again_ms", role)] = back;
    std::cerr << std::format("  longest pause in acknowledged writes {} ms (ended {} ms after the crash); node {} serving again {:.1f} s after the crash\n",
                             pause, resumed_at, target, back / 1000);
    if (resumed_at < 0) fail(std::format("writes did not resume after the {} host crashed", role));
    if (back < 0) fail(std::format("node {} did not come back after its host rebooted", target));
    {
      std::lock_guard lk(w.avoid_mu);
      w.avoid.clear();
    }
    std::this_thread::sleep_for(10s);
  }
  w.stop();
  verify(c, q, L, result);
  return 0;
}

// Publishes n jobs through node l with batching; returns the number acknowledged.
std::uint64_t publish_backlog(Cluster& c, int l, const std::string& q, std::uint64_t n, std::uint64_t first_id) {
  auto cl = c.connect(l);
  if (!cl) return 0;
  auto prod = cl->queue_producer(q, 1000, 8);
  std::atomic<std::uint64_t> ok{0};
  std::mutex mu;
  std::condition_variable cv;
  std::uint64_t out = 0;
  for (std::uint64_t i = 0; i < n; ++i) {
    {
      std::unique_lock lk(mu);
      cv.wait(lk, [&] { return out < 20'000; });
      ++out;
    }
    Message m;
    m.payload = payload(first_id + i);
    prod->publish(std::move(m), [&](Result<std::uint64_t> r) {
      if (r) ++ok;
      std::lock_guard lk(mu);
      --out;
      cv.notify_one();
    });
  }
  std::unique_lock lk(mu);
  cv.wait(lk, [&] { return out == 0; });
  return ok.load();
}

// A follower misses a backlog and loses its disk, then catches up from the others.
int resync_scenario(Cluster& c, const std::string& q, const Args& a, json::object& result) {
  int l = c.wait_leader(q, 20s);
  int f = l == 1 ? 2 : 1;
  result["leader"] = l;
  result["wiped_follower"] = f;
  c.kill(f, SIGKILL);
  std::cerr << std::format("resync: follower node {} stopped; publishing {} jobs through leader node {}\n", f, a.backlog, l);
  auto t0 = Clock::now();
  auto published = publish_backlog(c, l, q, a.backlog, 7'000'000'000ull);
  result["backlog_published"] = published;
  result["backlog_publish_per_s_two_replicas"] = static_cast<double>(published) / (ms_since(t0) / 1000);
  if (published != a.backlog) fail(std::format("{} of {} backlog publishes acknowledged", published, a.backlog));
  auto leader_depth = c.depth(l, q);
  c.wipe(f);
  std::cerr << std::format("  node {} data directory erased; restarting it (leader depth {})\n", f, leader_depth);
  auto t_start = Clock::now();
  c.start(f);
  // leader latency while the follower resynchronizes
  std::vector<double> lat;
  std::atomic<bool> stop{false};
  std::thread probe([&] {
    auto cl = c.connect(l);
    for (std::uint64_t i = 0; cl && !stop; ++i) {
      Message m;
      m.payload = payload(8'000'000'000ull + i);
      auto t = Clock::now();
      if (cl->publish_queue(q, std::move(m))) lat.push_back(ms_since(t));
      std::this_thread::sleep_for(20ms);
    }
  });
  double caught_up = -1;
  // the leader keeps receiving the probe's publishes, so compare with the backlog
  while (ms_since(t_start) < 900'000) {
    auto lf = c.depth(f, q);
    if (lf >= leader_depth) {
      caught_up = ms_since(t_start);
      break;
    }
    std::this_thread::sleep_for(250ms);
  }
  stop = true;
  probe.join();
  std::sort(lat.begin(), lat.end());
  result["resync_ms"] = caught_up;
  result["leader_publish_p50_ms_during_resync"] = lat.empty() ? -1.0 : lat[lat.size() / 2];
  result["leader_publish_p99_ms_during_resync"] = lat.empty() ? -1.0 : lat[lat.size() * 99 / 100];
  std::cerr << std::format("  node {} holds the same {} jobs as the leader after {:.1f} s; leader publish p50 {:.2f} ms meanwhile\n", f,
                           c.depth(f, q), caught_up / 1000, lat.empty() ? -1.0 : lat[lat.size() / 2]);
  if (caught_up < 0) fail("the wiped follower did not catch up within 15 minutes");
  // exact drain at the leader: every backlog job once
  const std::uint64_t expect = published + lat.size();
  std::atomic<std::uint64_t> got{0};
  std::mutex mu;
  std::set<std::uint64_t> seen;
  std::uint64_t dups = 0;
  auto w = c.connect(l);
  auto acker = w->ack_batcher(q, 512);
  auto t_drain = Clock::now();
  (void)w->consume(q, 2000, [&](client::Delivery d) {
    {
      std::lock_guard lk(mu);
      if (!seen.insert(id_of(d.msg.payload)).second) ++dups;
    }
    acker->ack(d.tag);
    ++got;
  });
  while (got < expect && ms_since(t_drain) < 600'000) std::this_thread::sleep_for(50ms);
  std::this_thread::sleep_for(1s);
  result["drained"] = got.load();
  result["drain_per_s"] = static_cast<double>(got.load()) / (ms_since(t_drain) / 1000);
  result["drain_duplicates"] = dups;
  std::cerr << std::format("  drained {} of {} ({} duplicates)\n", got.load(), expect, dups);
  if (got != expect) fail(std::format("drained {} jobs, expected {}", got.load(), expect));
  bool equal = false;
  for (auto t = Clock::now(); ms_since(t) < 60000 && !equal; std::this_thread::sleep_for(500ms)) {
    std::set<std::string> st;
    for (int i = 1; i <= c.n(); ++i) st.insert(c.replica_state(i, q));
    equal = st.size() == 1 && st.begin()->starts_with("held=0 ");
  }
  result["replicas_drained_equal"] = equal;
  if (!equal) fail("replicas did not all reach depth 0 after the drain");
  return 0;
}

// Throughput and latency of a replicated queue over the network.
int bench_scenario(Cluster& c, const std::string& q, const Args& a, json::object& result) {
  int l = c.wait_leader(q, 20s);
  auto cl = c.connect(l);
  if (!cl) return std::cerr << "cannot connect to the leader\n", 1;
  result["leader"] = l;
  const std::uint64_t n = a.backlog;
  {
    auto prod = cl->queue_producer(q, 1000, 8);
    std::atomic<std::uint64_t> bad{0};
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
        std::lock_guard lk(mu);
        --out;
        cv.notify_one();
      });
    }
    std::unique_lock lk(mu);
    cv.wait(lk, [&] { return out == 0; });
    auto s = ms_since(t0) / 1000;
    result["batched_publish_per_s"] = static_cast<double>(n) / s;
    result["batched_publish_errors"] = bad.load();
    std::cerr << std::format("bench: {} batched publishes in {:.2f} s = {:.0f}/s, {} errors\n", n, s, static_cast<double>(n) / s, bad.load());
  }
  std::vector<double> lat;
  for (int i = 0; i < 3000; ++i) {
    Message m;
    m.payload = payload(2'000'000'000ull + static_cast<std::uint64_t>(i));
    auto t = Clock::now();
    if (cl->publish_queue(q, std::move(m))) lat.push_back(ms_since(t));
  }
  std::sort(lat.begin(), lat.end());
  auto pct = [&](double p) { return lat.empty() ? -1.0 : lat[std::min(lat.size() - 1, static_cast<std::size_t>(p * static_cast<double>(lat.size())))]; };
  result["single_publish_p50_ms"] = pct(0.5);
  result["single_publish_p99_ms"] = pct(0.99);
  result["single_publish_p999_ms"] = pct(0.999);
  std::cerr << std::format("bench: one publish at a time p50 {:.2f} ms, p99 {:.2f} ms, p99.9 {:.2f} ms\n", pct(0.5), pct(0.99), pct(0.999));
  const std::uint64_t total = n + lat.size();
  std::atomic<std::uint64_t> got{0};
  auto w = c.connect(l);
  auto acker = w->ack_batcher(q, 512);
  auto t1 = Clock::now();
  (void)w->consume(q, 2000, [&](client::Delivery d) {
    acker->ack(d.tag);
    ++got;
  });
  while (got < total && ms_since(t1) < 120000) std::this_thread::sleep_for(20ms);
  auto s1 = ms_since(t1) / 1000;
  result["consume_ack_per_s"] = static_cast<double>(got.load()) / s1;
  std::cerr << std::format("bench: consumed and acked {} in {:.2f} s = {:.0f}/s\n", got.load(), s1, static_cast<double>(got.load()) / s1);
  if (got < total) fail(std::format("consumed {} of {} jobs", got.load(), total));
  std::this_thread::sleep_for(1s);
  bool equal = false;
  for (auto t = Clock::now(); ms_since(t) < 60000 && !equal; std::this_thread::sleep_for(500ms)) {
    std::set<std::string> st;
    for (int i = 1; i <= c.n(); ++i) st.insert(c.replica_state(i, q));
    equal = st.size() == 1 && st.begin()->starts_with("held=0 ");
  }
  result["replicas_drained_equal"] = equal;
  if (!equal) fail("replicas did not all reach depth 0");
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
    else if (k == "--kill-every") a.kill_every = std::max(10, std::stoi(v));
    else if (k == "--kafka-port") a.kafka_port = std::stoi(v);
    else if (k == "--rate") a.rate = std::stoi(v);
    else if (k == "--tiered") a.tiered = v == "1";
    else if (k == "--minutes") a.minutes = std::stoi(v);
    else if (k == "--backlog") a.backlog = std::stoull(v);
    else if (k == "--out") a.out = v;
    else if (k == "--remote") {
      for (std::size_t p = 0; p < v.size();) {
        auto e = v.find(',', p);
        auto item = v.substr(p, e == std::string::npos ? std::string::npos : e - p);
        auto eq = item.find('=');
        if (eq == std::string::npos) return std::cerr << "--remote takes id=host,id=host,...\n", 2;
        a.remote[std::stoi(item.substr(0, eq))] = item.substr(eq + 1);
        p = e == std::string::npos ? v.size() : e + 1;
      }
      a.nodes = static_cast<int>(a.remote.size());
    } else if (k == "--ssh") a.ssh = v;
    else if (k == "--token-file") {
      std::ifstream in(v);
      std::getline(in, a.token);
      while (!a.token.empty() && std::isspace(static_cast<unsigned char>(a.token.back()))) a.token.pop_back();
    } else if (k == "--client-port") a.client_port = std::stoi(v);
    else if (k == "--raft-port") a.raft_port = std::stoi(v);
    else return std::cerr << "unknown option " << k << "\n", 2;
  }
  if (a.nodes != 3 && a.nodes != 5) return std::cerr << "--nodes must be 3 or 5\n", 2;
  for (int i = 1; i <= a.nodes; ++i)
    if (!a.remote.empty() && !a.remote.contains(i)) return std::cerr << "--remote ids must be 1.." << a.nodes << "\n", 2;
  a.daemon = fs::absolute(a.daemon).string();
  std::error_code ec;
  if (a.remote.empty()) fs::remove_all(a.data, ec);
  const std::string q = a.remote.empty() ? std::string("chaos") : std::format("chaos-{}-{}", a.scenario, std::time(nullptr));
  json::object result{{"scenario", a.scenario}, {"nodes", a.nodes}, {"remote", !a.remote.empty()}, {"queue", q}};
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
  else if (a.scenario == "mixed") rc = mixed_scenario(c, q, a, result);
  else if (a.scenario == "power-loss") rc = power_loss_scenario(c, q, result);
  else if (a.scenario == "bench") rc = bench_scenario(c, q, a, result);
  else if (a.scenario == "resync") rc = resync_scenario(c, q, a, result);
  else return std::cerr << "unknown scenario " << a.scenario << "\n", 2;
  result["ok"] = g_fail == 0 && rc == 0;
  std::cout << "RESULT " << json::serialize(result) << std::endl;
  if (a.remote.empty()) {
    for (int i = 1; i <= a.nodes; ++i) c.kill(i, SIGTERM);
    if (!g_fail) fs::remove_all(a.data, ec);
  }
  return g_fail ? 1 : 0;
}
