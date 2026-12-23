// Raft core: deterministic cluster simulation with crashes, partitions, message loss,
// membership changes and snapshots. Safety properties are checked after every step:
//   - election safety: at most one leader per term
//   - state machine safety: every node applies the same sequence (prefix-consistent)
//   - durability: an entry reported committed is never lost and reaches every node
#include <map>
#include <random>
#include <set>

#include "rstratix/raft/raft.hpp"
#include "test.hpp"

using namespace rstratix::raft;

namespace {

struct Disk {  // what survives a crash
  HardState hs;
  Snapshot snap;
  std::vector<Entry> log;  // entries after snap.index
};

struct SimNode {
  std::unique_ptr<Node> node;
  Disk disk;
  std::vector<std::string> applied;  // state machine: applied normal entries, by order
  std::uint64_t applied_index = 0;
  bool up = true;
};

std::string encode_sm(const std::vector<std::string>& v) {
  std::string s;
  for (auto& x : v) s += x + "\n";
  return s;
}
std::vector<std::string> decode_sm(const std::string& s) {
  std::vector<std::string> v;
  std::size_t p = 0;
  while (p < s.size()) {
    auto e = s.find('\n', p);
    v.push_back(s.substr(p, e - p));
    p = e + 1;
  }
  return v;
}

class Sim {
 public:
  explicit Sim(std::vector<NodeId> ids, std::uint64_t seed = 1, double drop = 0.0) : rng_(seed), drop_(drop) {
    for (auto id : ids) {
      nodes_[id].disk = {};
      start(id, ids);
    }
    members_ = ids;
  }

  void start(NodeId id, std::vector<NodeId> voters = {}) {
    auto& n = nodes_[id];
    Config c;
    c.id = id;
    c.voters = voters.empty() ? members_ : voters;
    if (joined_.contains(id)) c.voters.clear();  // learns the members from the leader
    c.safe_rejoin = joined_.contains(id);
    c.election_ticks = 10;
    c.seed = rng_();
    c.max_entries_per_msg = 64;
    InitialState init{n.disk.hs, n.disk.snap, n.disk.log};
    n.node = std::make_unique<Node>(c, init);
    // The state machine restarts from the snapshot; the log after it is replayed.
    n.applied = decode_sm(n.disk.snap.data);
    n.applied_index = n.disk.snap.index;
    n.up = true;
  }
  void crash(NodeId id) {
    nodes_[id].up = false;
    nodes_[id].node.reset();
  }
  void restart(NodeId id) { start(id); }
  void partition(std::set<NodeId> a) { side_ = std::move(a); }
  void heal() { side_.clear(); }
  bool connected(NodeId a, NodeId b) const {
    if (side_.empty()) return true;
    return side_.contains(a) == side_.contains(b);
  }

  // One round: tick (optionally), process every node's Ready, deliver messages.
  void step(bool tick = true) {
    for (auto& [id, n] : nodes_)
      if (n.up && tick) n.node->tick();
    for (int round = 0; round < 4; ++round) {
      for (auto& [id, n] : nodes_) {
        if (!n.up || !n.node->has_ready()) continue;
        auto r = n.node->ready();
        persist(n, r);
        for (auto& m : r.messages) net_.push_back(m);
        apply(id, n, r);
        n.node->advance(r);
      }
      deliver();
    }
    check_safety();
  }
  void run(int steps) {
    for (int i = 0; i < steps; ++i) step();
  }

  NodeId leader() const {
    NodeId l = 0;
    std::uint64_t best = 0;
    for (auto& [id, n] : nodes_)
      if (n.up && n.node->role() == Role::leader && n.node->term() >= best) l = id, best = n.node->term();
    return l;
  }
  NodeId wait_leader(int max_steps = 300) {
    for (int i = 0; i < max_steps; ++i) {
      if (auto l = leader()) return l;
      step();
    }
    return 0;
  }
  // Propose on the current leader; returns false when there is none.
  bool propose(const std::string& v) {
    auto l = leader();
    if (!l) return false;
    auto idx = nodes_[l].node->propose(v);
    if (idx) proposed_[v] = idx;
    return idx != 0;
  }
  // Every proposal seen applied anywhere is "committed": it must never be lost.
  bool converged(const std::set<NodeId>& among) const {
    std::vector<std::string> ref;
    bool first = true;
    for (auto id : among) {
      auto& n = nodes_.at(id);
      if (!n.up) continue;
      if (first) ref = n.applied, first = false;
      else if (n.applied != ref) return false;
    }
    return true;
  }
  std::map<NodeId, SimNode> nodes_;
  std::set<std::string> committed_;  // everything ever applied by any node
  std::vector<NodeId> members_;
  std::set<NodeId> joined_;  // started later, with empty disks and no list of members
  void compact(NodeId id) {
    auto& n = nodes_[id];
    if (n.applied_index <= n.disk.snap.index) return;
    Snapshot s;
    s.index = n.applied_index;
    for (auto& e : n.disk.log)
      if (e.index == s.index) s.term = e.term;
    s.data = encode_sm(n.applied);
    s.voters.assign(n.node->voters().begin(), n.node->voters().end());
    s.learners.assign(n.node->learners().begin(), n.node->learners().end());
    n.node->compact(s.index, s.data);
    std::erase_if(n.disk.log, [&](auto& e) { return e.index <= s.index; });
    n.disk.snap = s;
  }
  std::map<std::uint64_t, NodeId> leaders_by_term_;

 private:
  void persist(SimNode& n, const Ready& r) {
    if (r.snapshot) {
      n.disk.snap = *r.snapshot;
      n.disk.log.clear();
      n.applied = decode_sm(r.snapshot->data);
      n.applied_index = r.snapshot->index;
    }
    if (!r.entries.empty()) {
      auto first = r.entries.front().index;
      while (!n.disk.log.empty() && n.disk.log.back().index >= first) n.disk.log.pop_back();
      for (auto& e : r.entries) n.disk.log.push_back(e);
    }
    if (r.hard_state) n.disk.hs = *r.hard_state;
  }
  void apply(NodeId id, SimNode& n, const Ready& r) {
    for (auto& e : r.committed) {
      if (e.index <= n.applied_index) continue;
      CHECK_EQ(e.index, n.applied_index + 1);  // in order, no gaps
      n.applied_index = e.index;
      if (e.type == EntryType::normal) {
        n.applied.push_back(e.data);
        committed_.insert(e.data);
      } else if (e.type == EntryType::conf_change) {
        if (auto cc = ConfChange::decode(e.data)) n.node->apply_conf_change(*cc);
      }
    }
    (void)id;
  }
  void deliver() {
    auto batch = std::move(net_);
    net_.clear();
    std::shuffle(batch.begin(), batch.end(), rng_);  // reordering
    for (auto& m : batch) {
      if (drop_ > 0 && std::uniform_real_distribution<>(0, 1)(rng_) < drop_) continue;
      if (!connected(m.from, m.to)) continue;
      auto it = nodes_.find(m.to);
      if (it == nodes_.end() || !it->second.up) continue;
      // Round-trip through the wire format.
      std::string wire;
      m.encode(wire);
      it->second.node->step(Message::decode(wire));
    }
  }
  void check_safety() {
    for (auto& [id, n] : nodes_) {
      if (!n.up || n.node->role() != Role::leader) continue;
      auto [it, fresh] = leaders_by_term_.emplace(n.node->term(), id);
      CHECK(fresh || it->second == id);  // election safety
    }
    // State machine safety: applied sequences are prefixes of one another.
    std::vector<const std::vector<std::string>*> seqs;
    for (auto& [_, n] : nodes_) seqs.push_back(&n.applied);
    for (auto* a : seqs)
      for (auto* b : seqs) {
        auto k = std::min(a->size(), b->size());
        for (std::size_t i = 0; i < k; ++i)
          if ((*a)[i] != (*b)[i]) throw rtest::Failure("state machine safety violated at position " + std::to_string(i));
      }
  }

  std::mt19937_64 rng_;
  double drop_;
  std::vector<Message> net_;
  std::set<NodeId> side_;
  std::map<std::string, std::uint64_t> proposed_;
};

std::set<NodeId> all(const Sim& s) {
  std::set<NodeId> r;
  for (auto& [id, _] : s.nodes_) r.insert(id);
  return r;
}

bool eventually(Sim& s, const std::function<bool()>& pred, int steps = 2000) {
  for (int i = 0; i < steps; ++i) {
    if (pred()) return true;
    s.step();
  }
  return pred();
}

}  // namespace

TEST("raft/message wire format round-trips") {
  Message m;
  m.type = MsgType::append;
  m.from = 1;
  m.to = 2;
  m.term = 7;
  m.index = 41;
  m.log_term = 6;
  m.commit = 40;
  m.reject = true;
  m.reject_hint = 39;
  m.entries.push_back(Entry{7, 42, EntryType::normal, "hello"});
  m.entries.push_back(Entry{7, 43, EntryType::conf_change, ConfChange{ConfChange::Op::add_voter, 9, "10.0.0.9:7490"}.encode()});
  m.snapshot = Snapshot{30, 5, {1, 2, 3}, {4}, "sm-data"};
  std::string w;
  m.encode(w);
  auto d = Message::decode(w);
  CHECK(d.type == MsgType::append);
  CHECK_EQ(d.term, 7u);
  CHECK_EQ(d.reject_hint, 39u);
  CHECK_EQ(d.entries.size(), 2u);
  CHECK_EQ(d.entries[0].data, "hello");
  auto cc = ConfChange::decode(d.entries[1].data);
  CHECK(cc && cc->node == 9 && cc->context == "10.0.0.9:7490");
  CHECK_EQ(d.snapshot.voters.size(), 3u);
  CHECK_EQ(d.snapshot.data, "sm-data");
  CHECK(d.snapshot.learners == std::vector<NodeId>{4});
  bool threw = false;
  try {
    Message::decode(std::string_view(w).substr(0, w.size() / 2));
  } catch (const std::exception&) {
    threw = true;
  }
  CHECK(threw);
}

TEST("raft/single node: elects itself and commits") {
  Sim s({1});
  CHECK_EQ(s.wait_leader(), 1u);
  for (int i = 0; i < 10; ++i) CHECK(s.propose("v" + std::to_string(i)));
  s.run(5);
  CHECK_EQ(s.nodes_[1].applied.size(), 10u);
}

TEST("raft/three nodes: one leader, replication, identical state machines") {
  Sim s({1, 2, 3});
  auto l = s.wait_leader();
  CHECK(l != 0);
  for (int i = 0; i < 200; ++i) CHECK(s.propose("e" + std::to_string(i)));
  CHECK(eventually(s, [&] { return s.nodes_[1].applied.size() == 200 && s.converged(all(s)); }));
  // Followers know the leader; exactly one leader.
  for (auto& [id, n] : s.nodes_) CHECK_EQ(n.node->leader(), l);
}

TEST("raft/leader crash during publishing: new leader, no committed loss, old leader catches up") {
  Sim s({1, 2, 3});
  auto l1 = s.wait_leader();
  for (int i = 0; i < 50; ++i) s.propose("a" + std::to_string(i));
  s.step(false);
  s.crash(l1);  // mid-stream: some entries may be uncommitted
  auto l2 = s.wait_leader();
  CHECK(l2 != 0 && l2 != l1);
  auto before = s.committed_;
  for (int i = 0; i < 50; ++i) CHECK(s.propose("b" + std::to_string(i)));  // quorum of 2 keeps committing
  std::set<NodeId> live;
  for (auto id : {1, 2, 3})
    if (static_cast<NodeId>(id) != l1) live.insert(id);
  CHECK(eventually(s, [&] { return s.nodes_[l2].applied.size() >= 50 && s.converged(live); }));
  s.restart(l1);
  CHECK(eventually(s, [&] { return s.converged(all(s)) && s.nodes_[l1].applied.size() == s.nodes_[l2].applied.size(); }));
  for (auto& v : before) {  // everything committed before the crash survived
    auto& a = s.nodes_[l2].applied;
    CHECK(std::find(a.begin(), a.end(), v) != a.end());
  }
}

TEST("raft/network partition: minority leader steps down and cannot commit; majority continues") {
  Sim s({1, 2, 3, 4, 5});
  auto l1 = s.wait_leader();
  for (int i = 0; i < 20; ++i) s.propose("x" + std::to_string(i));
  CHECK(eventually(s, [&] { return s.converged(all(s)) && s.nodes_[l1].applied.size() == 20; }));
  // Isolate the leader with one follower (minority).
  NodeId buddy = l1 == 1 ? 2 : 1;
  s.partition({l1, buddy});
  // Writes on the old leader do not commit.
  for (int i = 0; i < 5; ++i) s.nodes_[l1].node->propose("lost" + std::to_string(i));
  // Within an election timeout the isolated leader steps down (check-quorum).
  CHECK(eventually(s, [&] { return s.nodes_[l1].node->role() != Role::leader; }, 100));
  // The majority side elects a new leader and commits.
  NodeId l2 = 0;
  CHECK(eventually(s, [&] {
    for (auto& [id, n] : s.nodes_)
      if (id != l1 && id != buddy && n.node->role() == Role::leader) l2 = id;
    return l2 != 0;
  }));
  for (int i = 0; i < 20; ++i) CHECK(s.nodes_[l2].node->propose("y" + std::to_string(i)));
  CHECK(eventually(s, [&] { return s.nodes_[l2].applied.size() == 40; }));
  for (auto& v : s.committed_) CHECK(v.rfind("lost", 0) != 0);  // nothing from the minority committed
  s.heal();
  CHECK(eventually(s, [&] { return s.converged(all(s)) && s.nodes_[l1].applied.size() == 40; }));
}

TEST("raft/pre-vote: a node returning from isolation does not disrupt the leader") {
  Sim s({1, 2, 3});
  auto l = s.wait_leader();
  auto term = s.nodes_[l].node->term();
  NodeId lonely = l == 3 ? 2 : 3;
  s.partition({lonely});
  s.run(200);  // it keeps timing out alone, but pre-vote never bumps its term
  CHECK_EQ(s.nodes_[lonely].node->term(), term);
  s.heal();
  s.run(50);
  CHECK_EQ(s.leader(), l);
  CHECK_EQ(s.nodes_[l].node->term(), term);
}

TEST("raft/follower crashes and restarts repeatedly under traffic") {
  Sim s({1, 2, 3});
  auto l = s.wait_leader();
  NodeId f = l == 1 ? 2 : 1;
  int n = 0;
  for (int round = 0; round < 10; ++round) {
    for (int i = 0; i < 20; ++i) s.propose("r" + std::to_string(n++));
    s.run(3);
    s.crash(f);
    for (int i = 0; i < 20; ++i) s.propose("r" + std::to_string(n++));
    s.run(5);
    s.restart(f);
    s.run(5);
  }
  CHECK(eventually(s, [&] { return s.converged(all(s)) && s.nodes_[f].applied.size() == static_cast<std::size_t>(n); }));
}

TEST("raft/membership: add a voter, remove a voter, removed leader steps down") {
  Sim s({1, 2, 3});
  auto l = s.wait_leader();
  for (int i = 0; i < 30; ++i) s.propose("m" + std::to_string(i));
  s.run(10);
  // Add node 4: start it with the target membership, then propose the change.
  s.members_ = {1, 2, 3, 4};
  s.start(4, {1, 2, 3, 4});
  CHECK(s.nodes_[l].node->propose_conf_change({ConfChange::Op::add_voter, 4, ""}) != 0);
  CHECK(s.nodes_[l].node->propose_conf_change({ConfChange::Op::add_voter, 5, ""}) == 0);  // one at a time
  CHECK(eventually(s, [&] { return s.nodes_[l].node->voters().size() == 4 && s.converged(all(s)) &&
                                    s.nodes_[4].applied.size() == 30; }));
  // Remove the leader itself.
  CHECK(eventually(s, [&] { return s.nodes_[l].node->propose_conf_change({ConfChange::Op::remove_voter, l, ""}) != 0; }, 50));
  CHECK(eventually(s, [&] {
    auto nl = s.leader();
    return nl != 0 && nl != l;
  }));
  auto nl = s.leader();
  for (int i = 0; i < 10; ++i) CHECK(s.nodes_[nl].node->propose("after" + std::to_string(i)));
  std::set<NodeId> rest;
  for (auto id : s.nodes_[nl].node->voters()) rest.insert(id);
  CHECK_EQ(rest.size(), 3u);
  CHECK(eventually(s, [&] { return s.converged(rest) && s.nodes_[nl].applied.size() == 40; }));
}

TEST("raft/snapshot: a follower behind the compacted log is restored from a snapshot") {
  Sim s({1, 2, 3});
  auto l = s.wait_leader();
  NodeId f = l == 1 ? 2 : 1;
  s.crash(f);
  for (int i = 0; i < 100; ++i) CHECK(s.propose("s" + std::to_string(i)));
  CHECK(eventually(s, [&] { return s.nodes_[l].applied.size() == 100; }));
  // Compact the leader's log past everything the follower has.
  auto& ln = s.nodes_[l];
  ln.node->compact(ln.applied_index, encode_sm(ln.applied));
  CHECK(ln.node->status().snapshot_index == ln.applied_index);
  s.restart(f);
  for (int i = 0; i < 10; ++i) CHECK(s.propose("t" + std::to_string(i)));
  CHECK(eventually(s, [&] { return s.converged(all(s)) && s.nodes_[f].applied.size() == 110; }));
}

TEST("raft/leadership transfer hands over to an up-to-date follower") {
  Sim s({1, 2, 3});
  auto l = s.wait_leader();
  for (int i = 0; i < 10; ++i) s.propose("p" + std::to_string(i));
  s.run(10);
  NodeId target = l == 3 ? 1 : 3;
  s.nodes_[l].node->transfer_leadership(target);
  CHECK(eventually(s, [&] { return s.leader() == target; }, 100));
  CHECK(s.propose("after-transfer"));
  CHECK(eventually(s, [&] { return s.converged(all(s)) && s.nodes_[l].applied.size() == 11; }));
}

TEST("raft/chaos: loss, reordering, partitions, crashes and restarts never violate safety") {
  for (std::uint64_t seed : {7ull, 11ull, 23ull}) {
    Sim s({1, 2, 3, 4, 5}, seed, 0.10);  // 10% of messages lost, every batch reordered
    std::mt19937_64 rng(seed);
    int proposals = 0;
    for (int t = 0; t < 1500; ++t) {
      auto r = rng() % 100;
      if (r < 40) proposals += s.propose("c" + std::to_string(proposals)) ? 1 : 0;
      else if (r == 40) {
        NodeId v = 1 + rng() % 5;
        if (s.nodes_[v].up) s.crash(v);
      } else if (r == 41) {
        for (auto& [id, n] : s.nodes_)
          if (!n.up) {
            s.restart(id);
            break;
          }
      } else if (r == 42) {
        std::set<NodeId> side{static_cast<NodeId>(1 + rng() % 5), static_cast<NodeId>(1 + rng() % 5)};
        s.partition(side);
      } else if (r == 43) {
        s.heal();
      }
      s.step();  // safety checked inside
    }
    // Recovery: everyone up, network healed, no loss.
    s.heal();
    for (auto& [id, n] : s.nodes_)
      if (!n.up) s.restart(id);
    for (int i = 0; i < 5; ++i) {
      s.wait_leader();
      s.propose("final" + std::to_string(i));
    }
    auto committed = s.committed_;
    CHECK(eventually(s, [&] {
      if (!s.converged(all(s))) return false;
      auto& a = s.nodes_[1].applied;
      std::set<std::string> have(a.begin(), a.end());
      for (auto& v : committed)
        if (!have.contains(v)) return false;
      return true;
    }, 4000));
    CHECK(proposals > 100);
  }
}

TEST("raft/regression: follower down while the in-flight window fills, then catches up") {
  // While a follower is unreachable the leader keeps pipelining appends to it until its
  // in-flight window is full; none are answered. When the follower returns, heartbeat
  // responses must reopen replication (re-probe), or it stalls forever.
  Sim s({1, 2, 3});
  auto l = s.wait_leader();
  NodeId f = l == 1 ? 2 : 1;
  for (int i = 0; i < 5; ++i) s.propose("warm" + std::to_string(i));
  CHECK(eventually(s, [&] { return s.converged(all(s)) && s.nodes_[f].applied.size() == 5; }));  // steady replication
  s.partition({f});  // messages to it are lost (not queued)
  for (int i = 0; i < 400; ++i) {
    CHECK(s.propose("w" + std::to_string(i)));
    s.step(false);
  }
  s.heal();
  CHECK(eventually(s, [&] { return s.converged(all(s)) && s.nodes_[f].applied.size() == 405; }, 500));
}

TEST("raft/learner: copies the log without a vote, and does not count towards a majority") {
  Sim s({1, 2, 3});
  auto l = s.wait_leader();
  for (int i = 0; i < 30; ++i) s.propose("m" + std::to_string(i));
  s.run(10);
  // Replacing a dead replica: writes go on while the new one is still unreachable.
  NodeId dead = l == 3 ? 2 : 3;
  s.crash(dead);
  s.joined_ = {4};
  s.start(4);
  s.run(60);  // it hears from nobody: it must not make itself a leader
  CHECK(s.nodes_[4].node->role() == Role::follower);
  CHECK_EQ(s.nodes_[4].node->term(), 0u);
  s.crash(4);
  CHECK(s.nodes_[l].node->propose_conf_change({ConfChange::Op::add_learner, 4, ""}) != 0);
  CHECK(eventually(s, [&] { return s.nodes_[l].node->learners().contains(4); }));
  for (int i = 0; i < 10; ++i) CHECK(s.propose("n" + std::to_string(i)));
  CHECK(eventually(s, [&] { return s.nodes_[l].applied.size() == 40; }));
  s.start(4);
  CHECK(eventually(s, [&] { return s.nodes_[4].applied.size() == 40; }));
  CHECK(s.nodes_[4].node->learners().contains(4) && !s.nodes_[4].node->voters().contains(4));
  s.nodes_[4].node->campaign();
  CHECK(s.nodes_[4].node->role() == Role::follower);
  s.nodes_[l].node->transfer_leadership(4);  // refused: writes are still accepted
  CHECK(s.propose("after"));
  CHECK(eventually(s, [&] { return s.nodes_[l].node->propose_conf_change({ConfChange::Op::add_voter, 4, ""}) != 0; }, 50));
  CHECK(eventually(s, [&] { return s.nodes_[4].node->voters().size() == 4 && s.nodes_[4].node->learners().empty(); }));
  CHECK(eventually(s, [&] { return s.nodes_[l].node->propose_conf_change({ConfChange::Op::remove_voter, dead, ""}) != 0; }, 50));
  CHECK(eventually(s, [&] { return s.nodes_[4].node->voters() == (std::set<NodeId>{l, 6 - l - dead, 4}); }));
  // The new replica is a full one: it takes over with the last old follower.
  s.crash(l);
  CHECK(eventually(s, [&] { return s.leader() != 0 && s.propose("end"); }));
  CHECK(eventually(s, [&] { return s.committed_.contains("end"); }));
}

TEST("raft/membership: a new leader changes nothing before it committed an entry of its term") {
  Config c;
  c.id = 1;
  c.voters = {1, 2, 3};
  c.pre_vote = false;
  Node n(c, {});
  auto pump = [&] {
    while (n.has_ready()) {
      auto r = n.ready();
      n.advance(r);
    }
  };
  n.campaign();
  Message m;
  m.type = MsgType::vote_resp;
  m.from = 2;
  m.to = 1;
  m.term = n.term();
  n.step(m);
  pump();
  CHECK(n.role() == Role::leader);
  CHECK_EQ(n.propose_conf_change({ConfChange::Op::remove_voter, 3, ""}), 0u);
  m.type = MsgType::append_resp;
  m.index = n.last_index();
  n.step(m);
  pump();
  CHECK_EQ(n.commit(), n.last_index());
  CHECK(n.propose_conf_change({ConfChange::Op::remove_voter, 3, ""}) != 0);
}

// Two disjoint majorities, or a joiner that takes itself for the whole cluster, would show
// up as two different histories: the simulation checks that after every step.
TEST("raft/membership changes under crashes, partitions and message loss keep one history") {
  int total = 0;
  for (std::uint64_t seed = 1; seed <= 60; ++seed) {
    Sim s({1, 2, 3}, seed, 0.08);
    s.joined_ = {4, 5, 6};
    std::mt19937_64 rng(seed * 7919);
    auto pick = [&](std::uint64_t n) { return rng() % n; };
    int n = 0, changes = 0;
    for (int round = 0; round < 250; ++round) {
      for (int i = 0; i < 3; ++i) s.propose("p" + std::to_string(n++));
      NodeId id = 1 + pick(6);
      bool known = s.nodes_.contains(id);
      std::size_t down = 0;
      for (auto& [_, x] : s.nodes_) down += !x.up;
      switch (pick(8)) {
        case 0:
          if (known && s.nodes_[id].up && down < 2) s.crash(id);
          break;
        case 1:
        case 2:
          if (!known && s.joined_.contains(id)) s.start(id);
          else if (known && !s.nodes_[id].up) s.restart(id);
          break;
        case 3: s.partition({id, 1 + pick(6)}); break;
        case 4: s.heal(); break;
        case 5:
          if (known && s.nodes_[id].up) s.compact(id);
          break;
        default:
          if (auto l = s.leader()) {
            auto& node = *s.nodes_[l].node;
            auto& vs = node.voters();
            auto op = node.learners().contains(id) ? ConfChange::Op::add_voter
                      : vs.contains(id)            ? ConfChange::Op::remove_voter
                                                   : ConfChange::Op::add_learner;
            if (op == ConfChange::Op::remove_voter && vs.size() <= 3) break;
            changes += node.propose_conf_change({op, id, ""}) != 0;
          }
      }
      s.run(static_cast<int>(1 + pick(12)));
    }
    s.heal();
    for (auto& [id, x] : s.nodes_)
      if (!x.up) s.restart(id);
    total += changes;
    CHECK(eventually(s, [&] { return s.leader() != 0 && s.propose("last"); }));
    CHECK(eventually(s, [&] { return s.committed_.contains("last"); }));
    auto l = s.leader();
    CHECK(eventually(s, [&] {
      if (!(l = s.leader())) return false;
      return s.converged(s.nodes_[l].node->voters());
    }));
    std::set<std::string> have(s.nodes_[l].applied.begin(), s.nodes_[l].applied.end());
    for (auto& c : s.committed_) CHECK(have.contains(c));  // nothing committed was lost
  }
  CHECK(total > 300);  // the changes did happen
}
