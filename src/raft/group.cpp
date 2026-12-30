#include "rstratix/raft/group.hpp"

#include <boost/asio/post.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/strand.hpp>
#include <future>
#include <condition_variable>
#include <map>
#include <mutex>
#include <optional>

#include "rstratix/common/bytes.hpp"
#include "rstratix/common/clock.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/raft/storage.hpp"

namespace rstratix::raft {

namespace asio = boost::asio;

const char* to_string(ProposeStatus s) {
  switch (s) {
    case ProposeStatus::ok: return "ok";
    case ProposeStatus::not_leader: return "not_leader";
    case ProposeStatus::leadership_lost: return "leadership_lost";
    case ProposeStatus::stopped: return "stopped";
    case ProposeStatus::busy: return "busy";
  }
  return "unknown";
}

boost::json::object GroupStatus::to_json() const {
  boost::json::array ps;
  for (auto& p : peers)
    ps.push_back(boost::json::object{{"id", p.id}, {"match", p.match}, {"lag", p.lag}, {"active", p.active}, {"state", p.state}});
  boost::json::array vs;
  for (auto v : voters) vs.push_back(v);
  boost::json::array ls;
  for (auto v : learners) ls.push_back(v);
  boost::json::array hist;
  for (std::size_t i = 0; i < latency_hist.size(); ++i) {
    boost::json::object b{{"count", latency_hist[i]}};
    if (i < kLatencyBucketsUs.size()) b["le_us"] = kLatencyBucketsUs[i];
    else b["le_us"] = "inf";
    hist.push_back(std::move(b));
  }
  return boost::json::object{{"group_id", group_id},
                             {"id", id},
                             {"leader", leader},
                             {"role", role_name(role)},
                             {"term", term},
                             {"commit", commit},
                             {"applied", applied},
                             {"last_index", last_index},
                             {"first_index", first_index},
                             {"snapshot_index", snapshot_index},
                             {"voters", std::move(vs)},
                             {"learners", std::move(ls)},
                             {"peers", std::move(ps)},
                             {"stopped", stopped},
                             {"elections_started", elections_started},
                             {"leader_changes", leader_changes},
                             {"last_leader_change_ms", last_leader_change_ms},
                             {"last_election_ms", last_election_ms},
                             {"proposals", proposals},
                             {"proposals_failed", proposals_failed},
                             {"pending_proposals", pending_proposals},
                             {"readies", readies},
                             {"syncs", syncs},
                             {"storage_bytes", storage_bytes},
                             {"snapshots_taken", snapshots_taken},
                             {"snapshots_installed", snapshots_installed},
                             {"commit_latency", boost::json::object{{"count", latency_count},
                                                                    {"avg_us", latency_avg_us()},
                                                                    {"max_us", latency_max_us},
                                                                    {"histogram", std::move(hist)}}}};
}

struct Group::Impl : std::enable_shared_from_this<Group::Impl> {
  Impl(asio::any_io_executor exec, Transport& t, GroupOptions o, StateMachine& s)
      : strand(asio::make_strand(exec)), transport(t), opts(std::move(o)), sm(s), timer(strand) {}

  asio::strand<asio::any_io_executor> strand;
  Transport& transport;
  GroupOptions opts;
  StateMachine& sm;
  asio::steady_timer timer;
  std::unique_ptr<DiskStorage> storage;
  std::unique_ptr<Node> node;

  // ---- strand state
  bool stopped = false;
  std::map<NodeId, std::int64_t> heard;  // since this node leads (monotonic ms)
  std::int64_t leads_since = 0;
  bool held = false, held_broken = false;  // a backup is being captured
  std::uint64_t applied = 0, applied_term = 0, snap_index = 0, replay_upto = 0;
  bool replayed = false;
  std::string snap_data;  // wrapped state at snap_index (fills outgoing snapshot messages)
  struct PendingSnap {
    std::uint64_t index, term;
    std::vector<NodeId> voters, learners;
    std::string data;
  };
  std::optional<PendingSnap> pending_snap;
  std::uint64_t size_check = 0;  // applied index at which the size of a kept log is looked at again
  struct Waiter {
    std::uint64_t term;
    Callback cb;
    std::int64_t start_us;
  };
  std::map<std::uint64_t, Waiter> waiters;
  Role last_role = Role::follower;
  NodeId last_leader = 0;
  std::uint64_t last_term = 0;
  std::int64_t leaderless_since_us = 0;
  GroupStatus metrics;  // counters only

  // ---- inbox (any thread)
  struct Prop {
    std::string data;
    EntryType type;
    Callback cb;
    std::int64_t start_us;
    std::function<bool()> admit;
  };
  std::mutex in_mu;
  std::vector<Message> in_msgs;
  std::vector<Prop> in_props;
  bool scheduled = false, closed = false;
  std::atomic<bool> stop_requested{false};

  mutable std::mutex st_mu;
  GroupStatus st;

  // ------------------------------------------------------------------ setup
  void init() {
    storage = DiskStorage::open(opts.dir, opts.fsync, sm.blocks(), opts.crypt);
    auto st0 = storage->load();
    if (!st0.snapshot.empty()) {
      restore_snapshot(st0.snapshot.data);
      snap_index = applied = st0.snapshot.index;
      applied_term = st0.snapshot.term;
      snap_data = st0.snapshot.data;
    }
    replay_upto = st0.hard_state.commit;
    node = std::make_unique<Node>(opts.raft, std::move(st0));
    last_role = node->role();
    last_leader = node->leader();
    last_term = node->term();
    leaderless_since_us = mono_us();
    metrics.group_id = opts.group_id;
    publish_status();
    transport.register_group(opts.group_id, [w = weak_from_this()](std::uint64_t, Message m) {
      if (auto s = w.lock()) s->deliver(std::move(m));
    });
    asio::post(strand, [s = shared_from_this()] {
      s->process();
      s->arm();
    });
  }

  void restore_snapshot(const std::string& wrapped) {
    std::map<NodeId, std::string> addrs;
    std::string user;
    unwrap_snapshot(wrapped, addrs, user);
    for (auto& [id, a] : addrs) {
      if (id == opts.raft.id || a.empty()) continue;
      // Never override an address learned since (restart on a new port, newer conf change).
      transport.add_peer(id, a);
    }
    sm.restore(user);
  }

  // ------------------------------------------------------------------ inbox
  void schedule_locked() {
    if (scheduled) return;
    scheduled = true;
    asio::post(strand, [s = shared_from_this()] { s->drain(); });
  }

  void deliver(Message m) {
    if (m.to != opts.raft.id) return;
    std::lock_guard lk(in_mu);
    if (closed) return;
    in_msgs.push_back(std::move(m));
    schedule_locked();
  }

  // Leaves cb untouched when the group is stopped.
  bool try_enqueue(std::string data, EntryType type, Callback& cb, std::function<bool()> admit) {
    std::lock_guard lk(in_mu);
    if (closed) return false;
    in_props.push_back(Prop{std::move(data), type, std::move(cb), mono_us(), std::move(admit)});
    schedule_locked();
    return true;
  }
  void enqueue(std::string data, EntryType type, Callback cb, std::function<bool()> admit = {}) {
    if (!try_enqueue(std::move(data), type, cb, std::move(admit))) finish(cb, Result{ProposeStatus::stopped, 0, 0, 0});
  }

  void post_op(std::function<void(Impl&)> fn) {
    asio::post(strand, [s = shared_from_this(), fn = std::move(fn)] {
      if (s->stopped) return;
      fn(*s);
      s->process();
    });
  }

  void drain() {
    std::vector<Message> msgs;
    std::vector<Prop> props;
    {
      std::lock_guard lk(in_mu);
      scheduled = false;
      msgs.swap(in_msgs);
      props.swap(in_props);
    }
    if (stopped) {
      for (auto& p : props) finish(p.cb, Result{ProposeStatus::stopped, 0, 0, 0});
      return;
    }
    for (auto& m : msgs) {
      heard[m.from] = mono_us() / 1000;
      node->step(m);
    }
    for (auto& p : props) {
      ++metrics.proposals;
      if (p.admit && !p.admit()) {
        ++metrics.proposals_failed;
        finish(p.cb, Result{ProposeStatus::busy, node->leader(), 0, 0});
        continue;
      }
      auto idx = node->propose(std::move(p.data), p.type);
      if (!idx) {
        ++metrics.proposals_failed;
        finish(p.cb, Result{node->role() == Role::leader ? ProposeStatus::busy : ProposeStatus::not_leader, node->leader(), 0, 0});
        continue;
      }
      waiters[idx] = Waiter{node->term(), std::move(p.cb), p.start_us};
    }
    process();
  }

  void arm() {
    timer.expires_after(std::chrono::milliseconds(std::max(1, opts.tick_ms)));
    timer.async_wait([s = shared_from_this()](boost::system::error_code ec) {
      if (ec || s->stopped) return;
      s->node->tick();
      s->process();
      s->arm();
    });
  }

  // ------------------------------------------------------------------ ready loop
  void process() {
    if (stopped) return;
    try {
      while (node->has_ready()) {
        auto r = node->ready();
        // Leader-to-follower messages (append, heartbeat, snapshot, timeout_now) leave
        // before the local fdatasync, so followers persist in parallel with the leader
        // (Raft thesis 10.2.1). This is safe: their responses are handled on this strand
        // only after save() returned, so the leader's own copy is durable before any
        // commit counts it. Responses and votes promise durable state: they wait.
        auto send = [&](Message& m) {
          // A node restarted from disk has the snapshot metadata but not its data.
          if (m.type == MsgType::snapshot && m.snapshot.data.empty() && m.snapshot.index == snap_index) m.snapshot.data = snap_data;
          transport.send(opts.group_id, m);
        };
        auto early = [](MsgType t) {
          return t == MsgType::append || t == MsgType::heartbeat || t == MsgType::snapshot || t == MsgType::timeout_now;
        };
        for (auto& m : r.messages)
          if (early(m.type)) send(m);
        storage->save(r);  // 1. persist (one fdatasync)
        ++metrics.readies;
        for (auto& m : r.messages)  // 2. send
          if (!early(m.type)) send(m);
        if (r.snapshot) install_snapshot(*r.snapshot);  // 3. apply
        for (auto& e : r.committed) apply_entry(e);
        node->advance(r);  // 4. advance
        note_replayed();
        check_role();
      }
      note_replayed();
      check_role();
      maybe_compact();
    } catch (const std::exception& ex) {
      log::error("raft group {} node {}: fatal: {}; stopping the group", opts.group_id, opts.raft.id, ex.what());
      transport.unregister_group(opts.group_id);
      {
        std::lock_guard lk(in_mu);
        closed = true;
      }
      do_stop();
      return;
    }
    publish_status();
  }

  void note_replayed() {
    if (replayed || applied < replay_upto) return;
    replayed = true;
    sm.on_replay_done();
  }

  void install_snapshot(const Snapshot& s) {
    restore_snapshot(s.data);
    applied = snap_index = s.index;
    applied_term = s.term;
    snap_data = s.data;
    pending_snap.reset();
    held_broken = true;
    ++metrics.snapshots_installed;
    while (!waiters.empty() && waiters.begin()->first <= s.index) {
      auto w = std::move(waiters.begin()->second);
      waiters.erase(waiters.begin());
      fail(w, ProposeStatus::leadership_lost, node->leader());
    }
  }

  void apply_entry(const Entry& e) {
    if (e.index <= applied) return;
    applied = e.index;
    applied_term = e.term;
    if (e.type == EntryType::normal) {
      sm.apply(e);
    } else if (e.type == EntryType::noop) {
      sm.on_term_start(e.term, node->role() == Role::leader && node->term() == e.term);
    } else if (e.type == EntryType::conf_change) {
      if (auto cc = ConfChange::decode(e.data)) {
        node->apply_conf_change(*cc);
        if (cc->node != opts.raft.id && opts.manage_peers) {
          if (cc->op != ConfChange::Op::remove_voter) {
            if (!cc->context.empty()) {
              // Replaying old entries after a restart must not override newer addresses.
              if (e.index <= replay_upto) transport.add_peer(cc->node, cc->context);
              else transport.set_peer(cc->node, cc->context);
            }
          } else {
            transport.remove_peer(cc->node);
          }
        }
      } else {
        log::error("raft group {}: undecodable conf change at index {}", opts.group_id, e.index);
      }
    }
    auto it = waiters.find(e.index);
    if (it == waiters.end()) return;
    auto w = std::move(it->second);
    waiters.erase(it);
    if (w.term != e.term) {
      fail(w, ProposeStatus::leadership_lost, node->leader());
      return;
    }
    auto us = static_cast<std::uint64_t>(std::max<std::int64_t>(0, mono_us() - w.start_us));
    ++metrics.latency_count;
    metrics.latency_sum_us += us;
    metrics.latency_max_us = std::max(metrics.latency_max_us, us);
    std::size_t b = 0;
    while (b < GroupStatus::kLatencyBucketsUs.size() && us > GroupStatus::kLatencyBucketsUs[b]) ++b;
    ++metrics.latency_hist[b];
    finish(w.cb, Result{ProposeStatus::ok, node->leader(), e.index, e.term});
  }

  void check_role() {
    auto role = node->role();
    auto leader = node->leader();
    auto term = node->term();
    if (role == last_role && leader == last_leader && term == last_term) return;
    if (last_role == Role::leader && role != Role::leader) {
      auto ws = std::move(waiters);
      waiters.clear();
      for (auto& [idx, w] : ws) fail(w, ProposeStatus::leadership_lost, leader);
    }
    if (role == Role::leader && last_role != Role::leader) heard.clear(), leads_since = mono_us() / 1000;
    bool campaigning = role == Role::pre_candidate || role == Role::candidate;
    bool was_campaigning = last_role == Role::pre_candidate || last_role == Role::candidate;
    if (campaigning && !was_campaigning) ++metrics.elections_started;
    if (leader == 0 && last_leader != 0) leaderless_since_us = mono_us();
    if (leader != 0 && leader != last_leader) {
      ++metrics.leader_changes;
      metrics.last_leader_change_ms = now_ms();
      if (leaderless_since_us) metrics.last_election_ms = (mono_us() - leaderless_since_us) / 1000;
      leaderless_since_us = 0;
    }
    bool notify = role != last_role || leader != last_leader;
    last_role = role;
    last_leader = leader;
    last_term = term;
    if (notify) {
      try {
        sm.on_role_change(role, leader, term);
      } catch (const std::exception& ex) {
        log::error("raft group {}: on_role_change threw: {}", opts.group_id, ex.what());
      }
    }
  }

  std::map<NodeId, std::string> address_book() const {
    std::map<NodeId, std::string> out;
    auto peers = transport.peers();
    for (auto* set : {&node->voters(), &node->learners()})
      for (auto v : *set) {
        if (v == opts.raft.id) out[v] = transport.address();
        else if (auto it = peers.find(v); it != peers.end()) out[v] = it->second;
      }
    return out;
  }

  void maybe_compact() {
    if (opts.compact_every == 0 || stopped || held) return;
    if (!pending_snap && applied >= snap_index + opts.compact_every) {
      PendingSnap ps{applied, applied_term, std::vector<NodeId>(node->voters().begin(), node->voters().end()),
                     std::vector<NodeId>(node->learners().begin(), node->learners().end()),
                     wrap_snapshot(address_book(), sm.snapshot())};
      pending_snap = std::move(ps);
      ++metrics.snapshots_taken;
    }
    if (pending_snap && applied >= pending_snap->index + opts.compact_tail) {
      if (node->needed(pending_snap->index)) {
        if (applied < size_check) return;
        if (applied - snap_index < opts.keep_entries && node->log_bytes() < opts.keep_bytes) {
          // counted again after a while: it walks the whole log
          size_check = applied + std::max<std::uint64_t>(1, std::min<std::uint64_t>(1000, opts.keep_entries / 10));
          return;
        }
        node->forget_copying();  // too long; it begins again with a newer snapshot
      }
      size_check = 0;
      auto ps = std::move(*pending_snap);
      pending_snap.reset();
      if (ps.index <= snap_index) return;
      node->compact(ps.index, ps.data, ps.voters, ps.learners);
      storage->compact(ps.index, ps.term, ps.voters, ps.learners, ps.data);
      snap_index = ps.index;
      snap_data = std::move(ps.data);
    }
  }

  // ------------------------------------------------------------------ completion
  static void finish(Callback& cb, const Result& r) {
    if (!cb) return;
    try {
      cb(r);
    } catch (const std::exception& ex) {
      log::error("raft group: proposal callback threw: {}", ex.what());
    }
  }
  void fail(Waiter& w, ProposeStatus s, NodeId leader) {
    ++metrics.proposals_failed;
    finish(w.cb, Result{s, leader, 0, 0});
  }

  void publish_status() {
    GroupStatus s = metrics;
    auto ns = node->status();
    s.group_id = opts.group_id;
    s.id = ns.id;
    s.leader = ns.leader;
    s.role = ns.role;
    s.term = ns.term;
    s.commit = ns.commit;
    s.applied = applied;
    s.last_index = ns.last_index;
    s.first_index = ns.first_index;
    s.snapshot_index = ns.snapshot_index;
    s.voters = ns.voters;
    s.learners = ns.learners;
    for (auto& p : ns.progress)
      if (p.id != ns.id) s.peers.push_back({p.id, p.match, ns.last_index > p.match ? ns.last_index - p.match : 0, p.active, p.can_vote, p.state, heard.contains(p.id) ? heard.at(p.id) : leads_since});
    s.stopped = stopped;
    s.pending_proposals = waiters.size();
    s.syncs = storage->syncs();
    s.storage_bytes = storage->bytes();
    std::lock_guard lk(st_mu);
    st = std::move(s);
  }

  // ------------------------------------------------------------------ stop
  void do_stop() {
    if (stopped) return;
    stopped = true;
    timer.cancel();
    auto ws = std::move(waiters);
    waiters.clear();
    for (auto& [idx, w] : ws) fail(w, ProposeStatus::stopped, 0);
    std::vector<Prop> props;
    {
      std::lock_guard lk(in_mu);
      props.swap(in_props);
      in_msgs.clear();
    }
    for (auto& p : props) finish(p.cb, Result{ProposeStatus::stopped, 0, 0, 0});
    publish_status();
  }

  void request_stop() {
    if (stop_requested.exchange(true)) return;
    transport.unregister_group(opts.group_id);
    {
      std::lock_guard lk(in_mu);
      closed = true;
    }
    if (strand.running_in_this_thread()) {
      do_stop();
      return;
    }
    std::promise<void> done;
    auto fut = done.get_future();
    asio::post(strand, [s = shared_from_this(), &done] {
      s->do_stop();
      done.set_value();
    });
    fut.wait();
  }
};

Group::Group(asio::any_io_executor raft_exec, Transport& transport, GroupOptions opts, StateMachine& sm)
    : impl_(std::make_shared<Impl>(std::move(raft_exec), transport, std::move(opts), sm)) {
  impl_->init();
}

Group::~Group() { stop(); }

void Group::propose(std::string data, Callback cb, std::function<bool()> admit) {
  impl_->enqueue(std::move(data), EntryType::normal, std::move(cb), std::move(admit));
}

bool Group::try_propose(std::string data, Callback cb, std::function<bool()> admit) {
  return impl_->try_enqueue(std::move(data), EntryType::normal, cb, std::move(admit));
}

void Group::propose_conf_change(const ConfChange& cc, Callback cb) {
  impl_->enqueue(cc.encode(), EntryType::conf_change, std::move(cb));
}

void Group::transfer_leadership(NodeId to) {
  impl_->post_op([to](Impl& s) { s.node->transfer_leadership(to); });
}

void Group::campaign() {
  impl_->post_op([](Impl& s) { s.node->campaign(); });
}

namespace {
// Runs `f` on the strand and waits; after `wait` it is given up and will not run any more.
template <class Strand>
bool run_on(Strand& strand, std::function<bool()> f, std::chrono::milliseconds wait) {
  struct Shared {
    std::mutex mu;
    std::condition_variable cv;
    bool done = false, given_up = false, result = false;
    std::exception_ptr error;
  };
  auto s = std::make_shared<Shared>();
  asio::post(strand, [s, f = std::move(f)] {
    std::lock_guard lk(s->mu);  // held while it runs: it is not given up in the middle
    if (s->given_up) return;
    try {
      s->result = f();
    } catch (...) {
      s->error = std::current_exception();
    }
    s->done = true;
    s->cv.notify_all();
  });
  std::unique_lock lk(s->mu);
  if (!s->cv.wait_for(lk, wait, [&] { return s->done; })) {
    s->given_up = true;
    return false;
  }
  if (s->error) std::rethrow_exception(s->error);
  return s->result;
}
}  // namespace

bool Group::hold(std::function<void(std::uint64_t)> now, std::chrono::milliseconds wait) {
  return run_on(impl_->strand, [i = impl_, now = std::move(now)] {
    if (i->stopped) return false;
    i->held = true;
    i->held_broken = false;
    now(i->applied);
    return true;
  }, wait);
}

bool Group::capture(storage::Capture& c, std::function<void()> more, std::chrono::milliseconds wait) {
  return run_on(impl_->strand, [i = impl_, &c, more = std::move(more)] {
    if (i->stopped || !i->held || i->held_broken) return false;
    i->storage->capture(c);
    if (more) more();
    return true;
  }, wait);
}

bool Group::run(std::function<void()> f, std::chrono::milliseconds wait) {
  return run_on(impl_->strand, [i = impl_, f = std::move(f)] {
    if (i->stopped) return false;
    f();
    return true;
  }, wait);
}

void Group::release() {
  impl_->post_op([](Impl& s) { s.held = false; });
}

void Group::stop() { impl_->request_stop(); }

GroupStatus Group::status() const {
  std::lock_guard lk(impl_->st_mu);
  return impl_->st;
}

std::uint64_t Group::group_id() const { return impl_->opts.group_id; }

}  // namespace rstratix::raft
