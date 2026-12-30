#include <iostream>
// Raft groups end to end: real TCP on loopback (Transport), real disk (DiskStorage),
// several nodes in one process. Covers replication, failover, restart from disk, torn
// log tails, transport authentication, snapshot catch-up and membership changes.
#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/io_context.hpp>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <future>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <thread>

#include "rstratix/common/bytes.hpp"
#include "rstratix/raft/group.hpp"
#include "rstratix/raft/storage.hpp"
#include "rstratix/raft/transport.hpp"
#include "encrypted.hpp"
#include "test.hpp"

using namespace rstratix::raft;
namespace asio = boost::asio;
using namespace std::chrono_literals;

namespace {

constexpr const char* kSecret = "raft-test-secret";
constexpr std::uint64_t kGroup = 7;

struct VecSM : StateMachine {
  mutable std::mutex mu;
  std::vector<std::string> v;
  std::atomic<int> restores{0};
  void apply(const Entry& e) override {
    std::lock_guard lk(mu);
    v.push_back(e.data);
  }
  std::string snapshot() override {
    std::lock_guard lk(mu);
    std::string s;
    rstratix::Writer w(s);
    w.varint(v.size());
    for (auto& x : v) w.str(x);
    return s;
  }
  std::chrono::milliseconds restore_time{0};
  void restore(const std::string& d) override {
    std::this_thread::sleep_for(restore_time);
    std::lock_guard lk(mu);
    v.clear();
    rstratix::Reader r(d);
    auto n = r.varint();
    for (std::uint64_t i = 0; i < n; ++i) v.push_back(r.str());
    ++restores;
  }
  std::vector<std::string> get() const {
    std::lock_guard lk(mu);
    return v;
  }
};

struct Pool {
  asio::io_context io;
  std::optional<asio::executor_work_guard<asio::io_context::executor_type>> guard{io.get_executor()};
  std::vector<std::thread> threads;
  explicit Pool(int n) {
    for (int i = 0; i < n; ++i) threads.emplace_back([this] { io.run(); });
  }
  ~Pool() {
    guard.reset();
    io.stop();
    for (auto& t : threads) t.join();
  }
};

struct TNode {
  std::unique_ptr<Transport> t;
  std::unique_ptr<VecSM> sm;
  std::unique_ptr<Group> g;
};

struct Cluster {
  rtest::TempDir tmp;
  Pool net{2}, raft{2};
  std::uint64_t compact_every = 0, compact_tail = 0;
  std::optional<std::filesystem::path> pki;            // TLS: certs node<N>.pem/.key, ca.pem
  std::map<NodeId, NodeId> cert_of;                    // node -> whose certificate it presents
  std::set<NodeId> plain;                              // nodes without TLS
  bool safe_rejoin = false;
  std::uint64_t keep_entries = 1'000'000;
  std::chrono::milliseconds restore_time{0};
  std::map<NodeId, TNode> nodes;  // destroyed before the pools

  explicit Cluster(int n, std::uint64_t every = 0, std::uint64_t tail = 0) : compact_every(every), compact_tail(tail) {
    std::vector<NodeId> ids;
    for (int i = 1; i <= n; ++i) ids.push_back(static_cast<NodeId>(i));
    start_all(ids);
  }
  Cluster(int n, std::filesystem::path p, std::map<NodeId, NodeId> certs = {}, std::set<NodeId> no_tls = {})
      : pki(std::move(p)), cert_of(std::move(certs)), plain(std::move(no_tls)) {
    std::vector<NodeId> ids;
    for (int i = 1; i <= n; ++i) ids.push_back(static_cast<NodeId>(i));
    start_all(ids);
  }

  std::string dir(NodeId id) const { return (tmp.path / std::format("n{}", id)).string(); }

  void start_transport(NodeId id) {
    auto& nd = nodes[id];
    nd.t = std::make_unique<Transport>(net.io, id, "127.0.0.1", 0, kSecret);
    if (pki && !plain.contains(id)) {
      auto c = cert_of.contains(id) ? cert_of[id] : id;
      nd.t->set_tls({(*pki / std::format("node{}.pem", c)).string(), (*pki / std::format("node{}.key", c)).string(),
                     (*pki / "ca.pem").string(), "rstratix-node-"});
    }
    nd.t->start();
  }
  void wire(NodeId id) {  // id <-> every other running node
    for (auto& [o, on] : nodes) {
      if (o == id || !on.t) continue;
      nodes[id].t->set_peer(o, on.t->address());
      on.t->set_peer(id, nodes[id].t->address());
    }
  }
  void start_group(NodeId id, std::vector<NodeId> voters) {
    auto& nd = nodes[id];
    nd.sm = std::make_unique<VecSM>();
    nd.sm->restore_time = restore_time;
    GroupOptions o;
    o.group_id = kGroup;
    o.raft.id = id;
    o.raft.voters = std::move(voters);
    o.raft.election_ticks = 10;
    o.raft.safe_rejoin = safe_rejoin;
    o.dir = dir(id);
    o.fsync = true;
    o.tick_ms = 20;
    o.compact_every = compact_every;
    o.compact_tail = compact_tail;
    o.keep_entries = keep_entries;
    nd.g = std::make_unique<Group>(raft.io.get_executor(), *nd.t, o, *nd.sm);
  }
  void start_all(const std::vector<NodeId>& ids) {
    for (auto id : ids) start_transport(id);
    for (auto id : ids) wire(id);
    for (auto id : ids) start_group(id, ids);
  }
  std::vector<NodeId> members() const {
    std::vector<NodeId> v;
    for (auto& [id, _] : nodes) v.push_back(id);
    return v;
  }
  void stop_node(NodeId id) {
    auto& nd = nodes[id];
    nd.g->stop();
    nd.g.reset();
    nd.t->stop();
    nd.t.reset();
  }
  void restart_node(NodeId id, std::vector<NodeId> voters = {}) {
    start_transport(id);
    wire(id);
    start_group(id, voters.empty() ? members() : voters);
  }

  NodeId leader() const {
    NodeId l = 0;
    std::uint64_t term = 0;
    for (auto& [id, nd] : nodes) {
      if (!nd.g) continue;
      auto s = nd.g->status();
      if (s.role == Role::leader && s.term >= term) l = id, term = s.term;
    }
    return l;
  }
  NodeId wait_leader(std::chrono::milliseconds t = 10s) {
    NodeId l = 0;
    rtest::eventually([&] { return (l = leader()) != 0; }, t);
    return l;
  }

  // Proposes `n` entries "<prefix><i>" on node `on` (all in flight at once); returns
  // how many succeeded once every callback has run.
  int propose_many(NodeId on, const std::string& prefix, int n, int first = 0) {
    std::atomic<int> ok{0}, done{0};
    for (int i = 0; i < n; ++i)
      nodes[on].g->propose(prefix + std::to_string(first + i), [&](const Result& r) {
        if (r.ok()) ++ok;
        ++done;
      });
    rtest::eventually([&] { return done.load() == n; }, 20s);
    CHECK_EQ(done.load(), n);
    return ok.load();
  }
  Result propose_sync(NodeId on, std::string data) {
    std::promise<Result> p;
    auto f = p.get_future();
    nodes[on].g->propose(std::move(data), [&](const Result& r) { p.set_value(r); });
    CHECK(f.wait_for(20s) == std::future_status::ready);
    return f.get();
  }
  Result conf_sync(NodeId on, ConfChange cc) {
    std::promise<Result> p;
    auto f = p.get_future();
    nodes[on].g->propose_conf_change(cc, [&](const Result& r) { p.set_value(r); });
    CHECK(f.wait_for(20s) == std::future_status::ready);
    return f.get();
  }

  // Every running node's state machine equals the first one and has `size` entries.
  bool converged(std::size_t size) const {
    std::optional<std::vector<std::string>> ref;
    for (auto& [id, nd] : nodes) {
      if (!nd.g) continue;
      auto v = nd.sm->get();
      if (v.size() != size) return false;
      if (!ref) ref = std::move(v);
      else if (*ref != v) return false;
    }
    return true;
  }
  bool wait_converged(std::size_t size, std::chrono::milliseconds t = 20s) {
    return rtest::eventually([&] { return converged(size); }, t);
  }
};

std::vector<std::string> seq(const std::string& prefix, int n) {
  std::vector<std::string> v;
  for (int i = 0; i < n; ++i) v.push_back(prefix + std::to_string(i));
  return v;
}

std::uint64_t jnum(const boost::json::object& o, const char* k) { return o.at(k).to_number<std::uint64_t>(); }

Entry ent(std::uint64_t term, std::uint64_t index, std::string data) { return Entry{term, index, EntryType::normal, std::move(data)}; }

}  // namespace

// ------------------------------------------------------------------ storage
TEST("raft/group storage: truncate-append, torn tail, compaction and snapshot install survive reopen") {
  rtest::TempDir d;
  auto log = d.path / "log";
  {
    auto s = DiskStorage::open(d.str(), true);
    auto init = s->load();
    CHECK(init.entries.empty());
    CHECK(init.snapshot.empty());
    Ready r;
    r.hard_state = HardState{1, 1, 0};
    for (std::uint64_t i = 1; i <= 10; ++i) r.entries.push_back(ent(1, i, "e" + std::to_string(i)));
    s->save(r);
    Ready r2;  // a new leader overwrites 8..10 with 8..9
    r2.entries = {ent(2, 8, "x8"), ent(2, 9, "x9")};
    r2.hard_state = HardState{2, 0, 7};
    s->save(r2);
    CHECK_EQ(s->last_index(), 9u);
    CHECK_EQ(s->syncs(), 2u);  // one fdatasync per save
  }
  auto check_nine = [](const InitialState& st) {
    CHECK_EQ(st.entries.size(), 9u);
    for (std::uint64_t i = 0; i < st.entries.size(); ++i) CHECK_EQ(st.entries[i].index, i + 1);
    CHECK_EQ(st.entries[6].data, "e7");
    CHECK_EQ(st.entries[7].data, "x8");
    CHECK_EQ(st.entries[8].term, 2u);
    CHECK(st.hard_state == (HardState{2, 0, 7}));
  };
  auto clean_size = std::filesystem::file_size(log);
  check_nine(DiskStorage::open(d.str(), true)->load());

  // Torn tail: a partial header + garbage after the last good record.
  {
    std::ofstream f(log, std::ios::binary | std::ios::app);
    f.write("\x40\x00\x00\x00\x12\x34\x56\x78garbage-garbage", 23);
  }
  check_nine(DiskStorage::open(d.str(), true)->load());
  CHECK_EQ(std::filesystem::file_size(log), clean_size);  // truncated back to the last good record

  // Corrupt last record (bit flip in its payload): recovery stops before it.
  {
    std::fstream f(log, std::ios::binary | std::ios::in | std::ios::out);
    f.seekp(static_cast<std::streamoff>(clean_size) - 1);
    f.put('\x7f');
  }
  {
    auto st = DiskStorage::open(d.str(), true)->load();
    CHECK_EQ(st.entries.size(), 9u);
    CHECK(st.hard_state == (HardState{1, 1, 0}));
  }
  // Rewrite the hard state, then compact.
  {
    auto s = DiskStorage::open(d.str(), true);
    s->load();
    Ready r;
    r.hard_state = HardState{2, 0, 9};
    s->save(r);
    s->compact(5, 1, {1, 2, 3}, {4}, "snap5");
    CHECK_EQ(s->first_index(), 6u);
    CHECK_EQ(s->last_index(), 9u);
  }
  {
    auto s = DiskStorage::open(d.str(), true);
    auto st = s->load();
    CHECK_EQ(st.snapshot.index, 5u);
    CHECK_EQ(st.snapshot.term, 1u);
    CHECK_EQ(st.snapshot.data, "snap5");
    CHECK_EQ(st.snapshot.voters.size(), 3u);
    CHECK(st.snapshot.learners == std::vector<NodeId>{4});
    CHECK_EQ(st.entries.size(), 4u);
    CHECK_EQ(st.entries.front().index, 6u);
    CHECK_EQ(st.entries.back().data, "x9");
    CHECK(st.hard_state == (HardState{2, 0, 9}));
    // Snapshot from a leader replaces the log.
    Ready r;
    r.snapshot = Snapshot{20, 3, {1, 2, 3}, {}, "S20"};
    r.hard_state = HardState{3, 0, 20};
    s->save(r);
    Ready r2;
    r2.entries = {ent(3, 21, "y21"), ent(3, 22, "y22")};
    s->save(r2);
  }
  {
    auto st = DiskStorage::open(d.str(), false)->load();
    CHECK_EQ(st.snapshot.index, 20u);
    CHECK_EQ(st.snapshot.data, "S20");
    CHECK_EQ(st.entries.size(), 2u);
    CHECK_EQ(st.entries.front().index, 21u);
    CHECK(st.hard_state == (HardState{3, 0, 20}));
  }
}

TEST("raft/group storage: a crash at any byte of the space written ahead loses nothing that was flushed") {
  rtest::TempDir d;
  auto log = d.path / "log";
  auto s = DiskStorage::open(d.str(), true, nullptr, rtest::maybe_crypt());
  s->load();
  auto image = [&] {
    std::ifstream f(log, std::ios::binary);
    return std::string(std::istreambuf_iterator<char>(f), {});
  };
  std::string before, after;  // the file around the last save
  std::uint64_t end = 0;
  for (std::uint64_t i = 1; i <= 40; ++i) {
    before = image();
    end = s->bytes();
    Ready r;
    r.entries = {ent(1, i, std::string(i * 97, static_cast<char>('a' + i % 26)))};
    r.hard_state = HardState{1, 1, i - 1};
    s->save(r);
  }
  after = image();
  CHECK(after.size() > s->bytes());           // space was written ahead ...
  CHECK_EQ(before.size(), after.size());      // ... and the last save did not make the file longer
  const auto written = s->bytes() - end;
  auto load = [&](const std::string& bytes) {
    rtest::TempDir copy;
    std::ofstream(copy.path / "log", std::ios::binary) << bytes;
    auto st = DiskStorage::open(copy.str(), true, nullptr, rtest::maybe_crypt())->load();
    auto again = DiskStorage::open(copy.str(), true, nullptr, rtest::maybe_crypt())->load();  // what the first one cut stays away
    CHECK_EQ(again.entries.size(), st.entries.size());
    for (std::uint64_t i = 0; i < st.entries.size(); ++i) CHECK(st.entries[i].data == std::string((i + 1) * 97, static_cast<char>('a' + (i + 1) % 26)));
    return st.entries.size();
  };
  CHECK_EQ(load(after), 40u);
  // The last save cut off after `k` bytes; or only its end reached the disk.
  for (std::uint64_t k = 0; k <= written; k += k < 24 || k + 24 > written ? 1 : 61) {
    auto torn = before;
    torn.replace(end, k, after, end, k);
    CHECK(load(torn) >= 39);
    auto late = after;
    std::fill_n(late.begin() + static_cast<std::ptrdiff_t>(end), k, '\0');
    CHECK(load(late) >= 39);
  }
  // Closed normally the file ends with the last record, and it can go on from there.
  auto size = s->bytes();
  s.reset();
  CHECK_EQ(std::filesystem::file_size(log), size);
  s = DiskStorage::open(d.str(), true, nullptr, rtest::maybe_crypt());
  CHECK_EQ(s->load().entries.size(), 40u);
  s->compact(30, 1, {1}, {}, "snap");
  Ready r;
  r.entries = {ent(2, 41, "z")};
  s->save(r);
  s.reset();
  CHECK_EQ(DiskStorage::open(d.str(), true, nullptr, rtest::maybe_crypt())->load().entries.size(), 11u);
}

// ------------------------------------------------------------------ replication
TEST("raft/group: elects a leader, replicates 1000 concurrent proposals, follower proposals get not_leader") {
  Cluster c(3);
  auto l = c.wait_leader();
  CHECK(l != 0);
  constexpr int kThreads = 4, kPer = 250;
  std::atomic<int> ok{0}, bad{0};
  std::vector<std::thread> ths;
  for (int t = 0; t < kThreads; ++t)
    ths.emplace_back([&, t] {
      for (int i = 0; i < kPer; ++i)
        c.nodes[l].g->propose(std::format("t{}-{}", t, i), [&](const Result& r) { r.ok() ? ++ok : ++bad; });
    });
  for (auto& t : ths) t.join();
  CHECK(rtest::eventually([&] { return ok + bad == kThreads * kPer; }, 20s));
  CHECK_EQ(bad.load(), 0);
  CHECK(c.wait_converged(kThreads * kPer));
  // Per-thread submission order is preserved.
  auto v = c.nodes[l].sm->get();
  for (int t = 0; t < kThreads; ++t) {
    int next = 0;
    auto pre = std::format("t{}-", t);
    for (auto& x : v)
      if (x.starts_with(pre)) CHECK_EQ(x, pre + std::to_string(next++));
    CHECK_EQ(next, kPer);
  }
  auto st = c.nodes[l].g->status();
  CHECK(st.latency_count == static_cast<std::uint64_t>(kThreads * kPer));
  CHECK(st.syncs < static_cast<std::uint64_t>(kThreads * kPer));  // batching: fewer fsyncs than entries
  CHECK_EQ(st.peers.size(), 2u);
  std::cout << std::format("    1000 proposals: avg commit latency {} us, {} fsyncs on the leader\n", st.latency_avg_us(), st.syncs);

  NodeId f = l == 1 ? 2 : 1;
  auto r = c.propose_sync(f, "nope");
  CHECK(r.status == ProposeStatus::not_leader);
  CHECK_EQ(r.leader, l);
  auto ts = c.nodes[l].t->stats();
  CHECK(jnum(ts.at("peers").as_object().at(std::to_string(f)).as_object(), "frames_sent") > 0);
}

TEST("raft/group: leader crash fails over, old leader restarts from disk and catches up") {
  Cluster c(3);
  auto l = c.wait_leader();
  CHECK(l != 0);
  CHECK_EQ(c.propose_many(l, "a", 50), 50);
  CHECK(c.wait_converged(50));

  auto t0 = std::chrono::steady_clock::now();
  c.stop_node(l);
  NodeId nl = 0;
  CHECK(rtest::eventually([&] { return (nl = c.leader()) != 0 && nl != l; }, 10s));
  auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count();
  std::cout << std::format("    failover: new leader {} after {} ms (tick 20 ms, election timeout 200-400 ms)\n", nl, ms);
  CHECK(c.nodes[nl].g->status().last_election_ms >= 0);

  CHECK_EQ(c.propose_many(nl, "b", 100), 100);  // 2 of 3 nodes keep committing
  c.restart_node(l);
  CHECK(c.wait_converged(150));
  auto want = seq("a", 50);
  for (auto& x : seq("b", 100)) want.push_back(x);
  CHECK(c.nodes[l].sm->get() == want);  // no lost committed entry, order preserved
}

TEST("raft/group: full cluster restart restores identical state machines from disk") {
  Cluster c(3);
  auto l = c.wait_leader();
  CHECK_EQ(c.propose_many(l, "k", 200), 200);
  CHECK(c.wait_converged(200));
  auto ids = c.members();
  for (auto id : ids) c.stop_node(id);
  c.start_all(ids);
  CHECK(c.wait_converged(200));  // exactly the committed entries, once each
  auto want = seq("k", 200);
  for (auto id : ids) CHECK(c.nodes[id].sm->get() == want);
  l = c.wait_leader();
  CHECK(l != 0);
  CHECK(c.propose_sync(l, "after").ok());
  CHECK(c.wait_converged(201));
}

TEST("raft/group transport: wrong secret is rejected, spoofed sender is dropped") {
  Cluster c(3);
  auto l = c.wait_leader();
  CHECK(l != 0);
  NodeId target = l == 1 ? 2 : 1;
  NodeId victim = 6 - l - target;  // the third node, impersonated
  auto term0 = c.nodes[target].g->status().term;
  Message m;
  m.type = MsgType::vote;
  m.from = victim;
  m.to = target;
  m.term = term0 + 100;
  m.index = 1'000'000;
  m.log_term = term0 + 100;

  Pool p(1);
  {
    Transport bad(p.io, victim, "127.0.0.1", 0, "wrong-secret", {{target, c.nodes[target].t->address()}});
    bad.start();
    CHECK(rtest::eventually([&] {
      bad.send(kGroup, m);
      return jnum(c.nodes[target].t->stats(), "auth_failures") >= 2;
    }, 10s));
    bad.stop();
  }
  {
    // Right secret, but the frames claim to come from another node.
    Transport spoof(p.io, 42, "127.0.0.1", 0, kSecret, {{target, c.nodes[target].t->address()}});
    spoof.start();
    CHECK(rtest::eventually([&] {
      spoof.send(kGroup, m);
      return jnum(c.nodes[target].t->stats(), "spoofed_dropped") >= 2;
    }, 10s));
    spoof.stop();
  }
  auto st = c.nodes[target].g->status();
  CHECK(st.term < term0 + 100);  // nothing reached the Raft node
  CHECK(c.propose_sync(c.wait_leader(), "still-fine").ok());
}

TEST("raft/group: a node that missed compacted entries catches up via snapshot") {
  Cluster c(3, /*compact_every=*/50, /*compact_tail=*/10);
  auto l = c.wait_leader();
  CHECK(l != 0);
  NodeId f = l == 1 ? 2 : 1;
  c.stop_node(f);
  // In rounds: a snapshot becomes the start of the log only once compact_tail further
  // entries are applied, which never happens when all 300 are applied in one go.
  for (int i = 0; i < 300; i += 20) CHECK_EQ(c.propose_many(l, "s", 20, i), 20);
  CHECK(rtest::eventually([&] { return c.nodes[l].g->status().snapshot_index >= 50; }, 10s));
  c.restart_node(f);
  if (!c.wait_converged(300)) {
    for (auto& [id, n] : c.nodes)
      if (n.g) std::cerr << "node " << id << ": " << boost::json::serialize(n.g->status().to_json()) << " sm=" << n.sm->get().size() << "\n";
    CHECK(false);
  }
  CHECK(c.nodes[f].sm->restores.load() >= 1);
  CHECK(c.nodes[f].g->status().snapshots_installed >= 1);
  CHECK(c.nodes[l].sm->get() == seq("s", 300));
  // Restart it again: it now restores from its own snapshot on disk.
  c.stop_node(f);
  c.restart_node(f);
  CHECK(c.nodes[f].sm->restores.load() >= 1);
  CHECK(c.wait_converged(300));
  l = c.wait_leader();
  CHECK_EQ(c.propose_many(l, "t", 20), 20);
  CHECK(c.wait_converged(320));
}

TEST("raft/group: a stopped group refuses without calling back under the caller's lock") {
  Cluster c(1);
  auto l = c.wait_leader();
  auto& g = *c.nodes[l].g;
  g.stop();
  int called = 0;
  CHECK(!g.try_propose("x", [&](const Result&) { ++called; }));
  CHECK_EQ(called, 0);
  g.propose("x", [&](const Result& r) { called += r.status == ProposeStatus::stopped; });
  CHECK_EQ(called, 1);
}

TEST("raft/group: add a fourth voter at runtime") {
  Cluster c(3);
  auto l = c.wait_leader();
  CHECK_EQ(c.propose_many(l, "m", 20), 20);
  // Node 4 starts knowing the cluster; the cluster learns its address from the conf change.
  c.start_transport(4);
  for (NodeId id = 1; id <= 3; ++id) c.nodes[4].t->set_peer(id, c.nodes[id].t->address());
  c.start_group(4, {1, 2, 3, 4});
  auto r = c.conf_sync(l, ConfChange{ConfChange::Op::add_voter, 4, c.nodes[4].t->address()});
  CHECK(r.ok());
  CHECK(c.wait_converged(20));
  CHECK(c.nodes[l].t->has_peer(4));
  l = c.wait_leader();
  CHECK_EQ(c.propose_many(l, "n", 10), 10);
  CHECK(c.wait_converged(30));
  CHECK_EQ(c.nodes[l].g->status().voters.size(), 4u);
}

// ------------------------------------------------------------------ TLS
namespace {
bool make_node_pki(const std::filesystem::path& d, int nodes) {
  auto run = [&](const std::string& cmd) { return std::system(("cd " + d.string() + " && " + cmd + " >/dev/null 2>&1").c_str()) == 0; };
  if (std::system("command -v openssl >/dev/null 2>&1") != 0) return false;
  if (!run("openssl req -x509 -newkey rsa:2048 -nodes -keyout ca.key -out ca.pem -days 1 -subj /CN=raft-test-ca")) return false;
  for (int i = 1; i <= nodes; ++i)
    if (!run(std::format("openssl req -newkey rsa:2048 -nodes -keyout node{0}.key -out node{0}.csr -subj /CN=rstratix-node-{0}", i)) ||
        !run(std::format("openssl x509 -req -in node{0}.csr -CA ca.pem -CAkey ca.key -CAcreateserial -out node{0}.pem -days 1", i)))
      return false;
  return true;
}
}  // namespace

TEST("raft/group transport TLS: mutual TLS cluster replicates; impersonation and plain peers are refused") {
  rtest::TempDir pki;
  if (!make_node_pki(pki.path, 3)) {
    std::cout << "        (skipped: openssl CLI not available)\n";
    return;
  }
  {
    Cluster c(3, pki.path);
    auto l = c.wait_leader();
    CHECK(l != 0);
    CHECK_EQ(c.propose_many(l, "t", 200), 200);
    CHECK(c.wait_converged(200));
    auto st = c.nodes[l].t->stats();
    CHECK(st.at("tls").as_bool());
    CHECK_EQ(jnum(st, "tls_failures"), 0u);
  }
  {
    // node 3 presents node 1's certificate: it can never join; 1 and 2 still form a majority
    Cluster c(3, pki.path, {{3, 1}});
    auto l = c.wait_leader();
    CHECK(l == 1 || l == 2);
    CHECK_EQ(c.propose_many(l, "x", 50), 50);
    std::this_thread::sleep_for(500ms);
    CHECK(c.nodes[3].sm->get().size() < 50u);
    std::uint64_t failures = 0;
    for (auto id : {1, 2, 3}) failures += jnum(c.nodes[id].t->stats(), "tls_failures");
    CHECK(failures > 0);
  }
  {
    // node 3 without TLS: refused by the others
    Cluster c(3, pki.path, {}, {3});
    auto l = c.wait_leader();
    CHECK(l == 1 || l == 2);
    CHECK_EQ(c.propose_many(l, "y", 20), 20);
    std::this_thread::sleep_for(500ms);
    CHECK(c.nodes[3].sm->get().size() < 20u);
  }
}

TEST("raft/group: a replica that lost its disk stays out of elections and is repaired from the leader") {
  Cluster c(3);
  c.safe_rejoin = true;
  auto l = c.wait_leader();
  CHECK_EQ(c.propose_many(l, "a", 300), 300);
  CHECK(c.wait_converged(300));
  NodeId lost = l == 3 ? 2 : 3;
  c.stop_node(lost);
  std::filesystem::remove_all(c.dir(lost));  // disk replaced
  CHECK_EQ(c.propose_many(c.wait_leader(), "b", 100), 100);
  c.restart_node(lost);
  CHECK(c.wait_converged(400));  // repaired: heartbeat reports its real log, leader re-probes
  CHECK_EQ(c.nodes[lost].sm->get().front(), "a0");
}

// Loading a snapshot takes longer here than the log takes to be compacted again. Without the
// leader's patience the follower would load one snapshot after the other for ever.
TEST("raft/group: a slow follower catches up while the writes go on; the kept log has a limit") {
  for (bool limited : {false, true}) {
    Cluster c(3, 50, 5);
    if (limited) c.keep_entries = 100;
    c.restore_time = 400ms;
    auto l = c.wait_leader();
    NodeId f = l == 1 ? 2 : 1;
    if (limited) {  // the options are read at the start of a node
      for (NodeId id : {1, 2, 3}) c.stop_node(id);
      for (NodeId id : {1, 2, 3}) c.restart_node(id, {1, 2, 3});
      l = c.wait_leader();
      f = l == 1 ? 2 : 1;
    }
    c.stop_node(f);
    CHECK_EQ(c.propose_many(l, "a", 300), 300);
    std::atomic<bool> stop{false};
    std::atomic<int> written{300};
    std::thread w([&] {
      while (!stop) written += c.propose_many(l, "w", 20);
    });
    std::this_thread::sleep_for(100ms);
    c.restart_node(f, {1, 2, 3});
    std::uint64_t kept = 0;
    bool caught_up = rtest::eventually([&] {
      auto s = c.nodes[l].g->status();
      kept = std::max(kept, s.applied - s.snapshot_index);
      return c.nodes[f].sm->get().size() + 200 >= static_cast<std::size_t>(written.load());
    }, limited ? 3s : 20s);
    int restores = c.nodes[f].sm->restores;
    stop = true;
    w.join();
    if (limited) {
      CHECK(kept < 1000);  // writes and the disk are not held up by a follower that is too slow
    } else {
      CHECK(caught_up);
      CHECK(restores <= 2);
    }
    CHECK(c.wait_converged(static_cast<std::size_t>(written.load())));
  }
}
