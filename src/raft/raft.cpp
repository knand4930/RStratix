#include "rstratix/raft/raft.hpp"

#include <limits>

#include <algorithm>

#include "rstratix/common/bytes.hpp"

namespace rstratix::raft {

namespace {
constexpr std::uint64_t kHasLastIndex = ~0ull;  // heartbeat_resp: index carries the follower's last index
}

const char* role_name(Role r) {
  switch (r) {
    case Role::follower: return "follower";
    case Role::pre_candidate: return "pre-candidate";
    case Role::candidate: return "candidate";
    case Role::leader: return "leader";
  }
  return "?";
}

const char* msg_name(MsgType t) {
  switch (t) {
    case MsgType::vote: return "vote";
    case MsgType::vote_resp: return "vote_resp";
    case MsgType::pre_vote: return "pre_vote";
    case MsgType::pre_vote_resp: return "pre_vote_resp";
    case MsgType::append: return "append";
    case MsgType::append_resp: return "append_resp";
    case MsgType::heartbeat: return "heartbeat";
    case MsgType::heartbeat_resp: return "heartbeat_resp";
    case MsgType::snapshot: return "snapshot";
    case MsgType::timeout_now: return "timeout_now";
  }
  return "?";
}

// ------------------------------------------------------------------ encoding
std::string ConfChange::encode() const {
  std::string b;
  Writer w(b);
  w.u8(static_cast<std::uint8_t>(op));
  w.varint(node);
  w.str(context);
  if (!voters.empty()) {  // older versions ignore what follows the context
    w.varint(voters.size());
    for (auto v : voters) w.varint(v);
    w.varint(learners.size());
    for (auto v : learners) w.varint(v);
  }
  return b;
}

std::optional<ConfChange> ConfChange::decode(std::string_view b) {
  try {
    Reader r(b);
    ConfChange c;
    auto op = r.u8();
    if (op > 2) return std::nullopt;
    c.op = static_cast<Op>(op);
    c.node = r.varint();
    c.context = r.str();
    if (r.remaining()) {
      for (auto* set : {&c.voters, &c.learners}) {
        auto n = r.varint();
        if (n > 1024) return std::nullopt;
        for (std::uint64_t i = 0; i < n; ++i) set->push_back(r.varint());
      }
    }
    return c;
  } catch (const DecodeError&) {
    return std::nullopt;
  }
}

static void encode_entry(Writer& w, const Entry& e) {
  w.varint(e.term);
  w.varint(e.index);
  w.u8(static_cast<std::uint8_t>(e.type));
  w.str(e.data);
}
static Entry decode_entry(Reader& r) {
  Entry e;
  e.term = r.varint();
  e.index = r.varint();
  auto t = r.u8();
  if (t > 2) throw DecodeError("bad raft entry type");
  e.type = static_cast<EntryType>(t);
  e.data = r.str();
  return e;
}

void Message::encode(std::string& out) const {
  Writer w(out);
  w.u8(static_cast<std::uint8_t>(type));
  w.varint(from);
  w.varint(to);
  w.varint(term);
  w.varint(index);
  w.varint(log_term);
  w.varint(commit);
  w.u8(reject ? 1 : 0);
  w.varint(reject_hint);
  w.varint(entries.size());
  for (auto& e : entries) encode_entry(w, e);
  w.varint(snapshot.index);
  if (snapshot.index) {
    w.varint(snapshot.term);
    w.varint(snapshot.voters.size());
    for (auto v : snapshot.voters) w.varint(v);
    w.str(snapshot.data);
    if (!snapshot.learners.empty()) {
      w.varint(snapshot.learners.size());
      for (auto v : snapshot.learners) w.varint(v);
    }
  }
}

Message Message::decode(std::string_view b) {
  Reader r(b);
  Message m;
  auto t = r.u8();
  if (t < 1 || t > 10) throw DecodeError("bad raft message type");
  m.type = static_cast<MsgType>(t);
  m.from = r.varint();
  m.to = r.varint();
  m.term = r.varint();
  m.index = r.varint();
  m.log_term = r.varint();
  m.commit = r.varint();
  m.reject = r.u8() != 0;
  m.reject_hint = r.varint();
  auto n = r.varint();
  if (n > (1u << 24)) throw DecodeError("too many raft entries");
  m.entries.reserve(n);
  for (std::uint64_t i = 0; i < n; ++i) m.entries.push_back(decode_entry(r));
  m.snapshot.index = r.varint();
  if (m.snapshot.index) {
    m.snapshot.term = r.varint();
    auto nv = r.varint();
    if (nv > 1024) throw DecodeError("too many voters");
    for (std::uint64_t i = 0; i < nv; ++i) m.snapshot.voters.push_back(r.varint());
    m.snapshot.data = r.str();
    if (r.remaining()) {
      auto nl = r.varint();
      if (nl > 1024) throw DecodeError("too many learners");
      for (std::uint64_t i = 0; i < nl; ++i) m.snapshot.learners.push_back(r.varint());
    }
  }
  return m;
}

// ------------------------------------------------------------------ construction
Node::Node(Config cfg, InitialState init) : id_(cfg.id), cfg_(std::move(cfg)), rng_(cfg_.seed ? cfg_.seed : cfg_.id * 0x9E3779B97F4A7C15ull) {
  term_ = init.hard_state.term;
  vote_ = init.hard_state.vote;
  snap_ = init.snapshot;  // keeps the data: a lagging follower may need this snapshot after a restart
  for (auto& e : init.entries)
    if (e.index == snap_.index + ents_.size() + 1) ents_.push_back(std::move(e));
  stable_ = last_index();
  commit_ = std::clamp(init.hard_state.commit, snap_.index, last_index());
  applied_ = snap_.index;
  if (!snap_.voters.empty()) voters_.insert(snap_.voters.begin(), snap_.voters.end());
  else voters_.insert(cfg_.voters.begin(), cfg_.voters.end());
  learners_.insert(snap_.learners.begin(), snap_.learners.end());
  // Membership changes in the log after the snapshot take effect when applied; the
  // driver re-applies committed entries (including conf changes) after a restart.
  prev_hs_ = HardState{term_, vote_, commit_};
  become_follower(term_, 0);
  recovering_ = cfg_.safe_rejoin && term_ == 0 && last_index() == 0 && (voters_.size() > 1 || !voters_.contains(id_));
}

std::uint64_t Node::term_at(std::uint64_t index) const {
  if (index == snap_.index) return snap_.term;
  if (index < snap_.index || index > last_index()) return 0;
  return entry_at(index).term;
}

bool Node::up_to_date(std::uint64_t index, std::uint64_t term) const {
  return term > last_term() || (term == last_term() && index >= last_index());
}

void Node::reset_election_timeout() {
  randomized_timeout_ = cfg_.election_ticks + static_cast<int>(rng_() % static_cast<std::uint64_t>(cfg_.election_ticks));
}

void Node::reset(std::uint64_t term) {
  if (term_ != term) {
    term_ = term;
    vote_ = 0;
  }
  leader_ = 0;
  election_elapsed_ = 0;
  heartbeat_elapsed_ = 0;
  reset_election_timeout();
  votes_.clear();
  transfer_target_ = 0;
  progress_.clear();
}

void Node::become_follower(std::uint64_t term, NodeId leader) {
  reset(term);
  role_ = Role::follower;
  leader_ = leader;
}

void Node::become_pre_candidate() {
  // Pre-vote: ask whether we *could* win before disturbing anyone's term.
  role_ = Role::pre_candidate;
  votes_.clear();
  leader_ = 0;
}

void Node::become_candidate() {
  reset(term_ + 1);
  vote_ = id_;
  role_ = Role::candidate;
}

void Node::become_leader() {
  reset(term_);
  role_ = Role::leader;
  leader_ = id_;
  for (auto* set : {&voters_, &learners_})
    for (auto v : *set) {
      Progress p;
      p.next = last_index() + 1;
      p.match = v == id_ ? stable_ : 0;
      p.recent_active = v == id_;
      progress_[v] = p;
    }
  // A conf change may be pending in the log: block new ones until it applies.
  for (auto i = std::max(applied_, snap_.index) + 1; i <= last_index(); ++i)
    if (entry_at(i).type == EntryType::conf_change) pending_conf_index_ = i;
  // Entries from earlier terms commit only through an entry of the current term.
  append_local({Entry{term_, 0, EntryType::noop, {}}});
  broadcast_append();
}

void Node::campaign() { campaign_internal(cfg_.pre_vote, false); }

void Node::campaign_internal(bool pre, bool transfer) {
  if (!promotable()) return;
  if (pre) become_pre_candidate();
  else become_candidate();
  auto term = pre ? term_ + 1 : term_;
  votes_[id_] = true;
  if (votes_.size() >= quorum()) {  // single-node cluster
    if (pre) campaign_internal(false, transfer);
    else become_leader();
    return;
  }
  for (auto v : voters_) {
    if (v == id_) continue;
    Message m;
    m.type = pre ? MsgType::pre_vote : MsgType::vote;
    m.to = v;
    m.term = term;
    m.index = last_index();
    m.log_term = last_term();
    m.commit = transfer ? 1 : 0;  // marks a leadership-transfer election (bypasses the lease check)
    send(std::move(m));
  }
}

// ------------------------------------------------------------------ proposals
std::uint64_t Node::propose(std::string data, EntryType type) {
  if (role_ != Role::leader || transfer_target_) return 0;
  if (type == EntryType::conf_change) {
    if (pending_conf_index_ > applied_) return 0;  // one membership change at a time
    // Nor before an entry of this term is committed: until then an unfinished change of an
    // earlier leader may still win, and majorities of the two memberships need not overlap.
    if (term_at(commit_) != term_) return 0;
    auto cc = ConfChange::decode(data);
    if (!cc) return 0;
    auto voters = voters_, learners = learners_;
    if (cc->op == ConfChange::Op::add_voter) {
      // A replica without the data must not count: a majority of such voters could never
      // elect a leader again.
      if (learners.contains(cc->node) && !progress_[cc->node].can_vote) return 0;
      voters.insert(cc->node);
      learners.erase(cc->node);
    } else if (cc->op == ConfChange::Op::add_learner) {
      if (voters.contains(cc->node)) return 0;  // demoting is not supported: remove it first
      learners.insert(cc->node);
    } else {
      voters.erase(cc->node);
      learners.erase(cc->node);
      if (voters.empty()) return 0;
    }
    cc->voters.assign(voters.begin(), voters.end());
    cc->learners.assign(learners.begin(), learners.end());
    data = cc->encode();
  }
  append_local({Entry{term_, 0, type, std::move(data)}});
  if (type == EntryType::conf_change) pending_conf_index_ = last_index();
  broadcast_append();
  return last_index();
}

std::uint64_t Node::propose_conf_change(const ConfChange& cc) { return propose(cc.encode(), EntryType::conf_change); }

void Node::append_local(std::vector<Entry> es) {
  for (auto& e : es) {
    e.term = term_;
    e.index = last_index() + 1;
    ents_.push_back(std::move(e));
  }
  // The leader's own match advances when the entries are persisted (advance()).
}

void Node::apply_conf_change(const ConfChange& cc) {
  if (!cc.voters.empty()) {
    voters_ = {cc.voters.begin(), cc.voters.end()};
    learners_ = {cc.learners.begin(), cc.learners.end()};
  } else if (cc.op == ConfChange::Op::add_voter) {
    voters_.insert(cc.node);
    learners_.erase(cc.node);
  } else {
    voters_.erase(cc.node);
    learners_.erase(cc.node);
  }
  if (role_ != Role::leader) return;
  if (!voters_.contains(id_)) {
    become_follower(term_, 0);  // a removed leader steps down
    return;
  }
  sync_progress();
  if (maybe_commit()) broadcast_append();
}

void Node::sync_progress() {
  std::erase_if(progress_, [&](auto& x) { return !voters_.contains(x.first) && !learners_.contains(x.first); });
  for (auto* set : {&voters_, &learners_})
    for (auto v : *set) {
      if (progress_.contains(v)) continue;
      Progress p;
      p.next = last_index() + 1;
      p.recent_active = true;  // give it an election timeout to show up
      progress_[v] = p;
      send_append(v);
    }
  if (transfer_target_ && !voters_.contains(transfer_target_)) transfer_target_ = 0;
}

void Node::transfer_leadership(NodeId to) {
  if (role_ != Role::leader || to == id_ || !voters_.contains(to)) return;
  transfer_target_ = to;
  election_elapsed_ = 0;
  auto& p = progress_[to];
  if (p.match == last_index()) {
    Message m;
    m.type = MsgType::timeout_now;
    m.to = to;
    m.term = term_;
    send(std::move(m));
  } else {
    send_append(to);
  }
}

// ------------------------------------------------------------------ timers
void Node::tick() {
  if (role_ == Role::leader) {
    ++heartbeat_elapsed_;
    ++election_elapsed_;
    // Check-quorum on every tick: step down as soon as a majority has been silent for an
    // election timeout. (Checking once per election period instead let an isolated leader
    // keep its clients waiting for up to two timeouts.) A follower votes for someone else
    // only after an election timeout without hearing from this leader, so this leader has
    // stepped down by then.
    if (cfg_.check_quorum) {
      std::size_t active = 0;
      for (auto& [id, p] : progress_) {
        if (id != id_ && p.silent_ticks < std::numeric_limits<int>::max()) ++p.silent_ticks;
        if (voters_.contains(id) && (id == id_ || p.silent_ticks < cfg_.election_ticks)) ++active;
      }
      if (active < quorum()) {
        become_follower(term_, 0);  // cannot reach a majority: stop accepting writes
        return;
      }
    }
    if (election_elapsed_ >= cfg_.election_ticks) {
      election_elapsed_ = 0;
      for (auto& [id, p] : progress_)
        if (id != id_) p.recent_active = false;
      transfer_target_ = 0;  // a transfer that did not finish within one timeout is abandoned
    }
    // A snapshot (or its acknowledgement) can be lost with a dropped connection: after
    // an election timeout without progress, fall back to probing, which re-sends it.
    for (auto& [id, p] : progress_)
      if (p.state == Progress::State::snapshot && ++p.snapshot_wait >= cfg_.election_ticks) {
        p.state = Progress::State::probe;
        p.paused = false;
        p.snapshot_wait = 0;
      }
    if (heartbeat_elapsed_ >= cfg_.heartbeat_ticks) {
      heartbeat_elapsed_ = 0;
      broadcast_heartbeat();
    }
    return;
  }
  ++election_elapsed_;
  if (recovering_ && !heard_cluster_ && ++recovering_ticks_ >= 3 * cfg_.election_ticks) recovering_ = false;  // fresh cluster
  if (promotable() && election_elapsed_ >= randomized_timeout_) {
    election_elapsed_ = 0;
    campaign();
  }
}

// ------------------------------------------------------------------ message handling
void Node::step(const Message& m) {
  // Evidence of an existing cluster: a leader's traffic, or a candidate that has log
  // entries. Candidates with empty logs are a fresh bootstrap.
  if (m.type == MsgType::append || m.type == MsgType::heartbeat || m.type == MsgType::snapshot ||
      ((m.type == MsgType::vote || m.type == MsgType::pre_vote) && m.index > 0))
    heard_cluster_ = true;
  if (m.term > term_) {
    bool pre_req = m.type == MsgType::pre_vote;
    bool pre_ok = m.type == MsgType::pre_vote_resp && !m.reject;
    if (m.type == MsgType::vote || pre_req) {
      // Lease: while we hear from a live leader, ignore candidates (unless the leader
      // itself is handing over), so a returning partitioned node cannot disrupt us.
      bool in_lease = cfg_.check_quorum && leader_ != 0 && election_elapsed_ < cfg_.election_ticks;
      if (in_lease && m.commit != 1) return;
    }
    if (pre_req || pre_ok) {
      // pre-vote traffic never changes our term
    } else if (m.type == MsgType::append || m.type == MsgType::heartbeat || m.type == MsgType::snapshot) {
      become_follower(m.term, m.from);
    } else {
      become_follower(m.term, 0);
    }
  } else if (m.term < term_) {
    if (m.type == MsgType::append || m.type == MsgType::heartbeat) {
      // A stale leader: tell it the current term so it steps down.
      Message r;
      r.type = MsgType::append_resp;
      r.to = m.from;
      r.term = term_;
      r.reject = true;
      send(std::move(r));
    } else if (m.type == MsgType::pre_vote) {
      Message r;
      r.type = MsgType::pre_vote_resp;
      r.to = m.from;
      r.term = term_;
      r.reject = true;
      send(std::move(r));
    }
    return;
  }

  switch (m.type) {
    case MsgType::vote:
    case MsgType::pre_vote: handle_vote(m); break;
    case MsgType::vote_resp:
    case MsgType::pre_vote_resp: handle_vote_resp(m); break;
    case MsgType::append:
      if (role_ != Role::follower) become_follower(m.term, m.from);
      leader_ = m.from;
      election_elapsed_ = 0;
      handle_append(m);
      if (recovering_ && commit_ >= m.commit) recovering_ = false;  // caught up with the leader
      break;
    case MsgType::heartbeat:
      if (role_ != Role::follower) become_follower(m.term, m.from);
      leader_ = m.from;
      election_elapsed_ = 0;
      handle_heartbeat(m);
      break;
    case MsgType::snapshot:
      if (role_ != Role::follower) become_follower(m.term, m.from);
      leader_ = m.from;
      election_elapsed_ = 0;
      handle_snapshot(m);
      if (recovering_ && commit_ >= m.commit && commit_ > 0) recovering_ = false;  // usually not yet: appends follow
      break;
    case MsgType::append_resp:
      if (role_ == Role::leader) handle_append_resp(m);
      break;
    case MsgType::heartbeat_resp:
      if (role_ == Role::leader)
        if (auto it = progress_.find(m.from); it != progress_.end()) {
          auto& p = it->second;
          p.recent_active = true;
          p.silent_ticks = 0;
          p.can_vote = m.commit == 1;
          p.paused = false;
          // A follower whose log is shorter than what it acknowledged (disk lost or
          // replaced) is repaired from its real position (or by a snapshot).
          if (m.log_term == kHasLastIndex && m.index < p.match) {
            p.match = m.index;
            p.next = m.index + 1;
            p.state = Progress::State::probe;
            p.inflight = 0;
          }
          // Appends sent while the follower was unreachable are lost and their slots
          // never freed: a full window with a lagging follower means re-probe from
          // its last confirmed index (or send a snapshot), otherwise it stalls forever.
          if (p.state == Progress::State::replicate && p.inflight >= cfg_.max_inflight && p.match < last_index()) {
            p.state = Progress::State::probe;
            p.next = p.match + 1;
            p.inflight = 0;
          }
          if (p.match < last_index()) send_append(m.from);
        }
      break;
    case MsgType::timeout_now:
      if (promotable()) campaign_internal(false, true);  // leadership transfer: skip pre-vote
      break;
  }
}

void Node::handle_vote(const Message& m) {
  bool pre = m.type == MsgType::pre_vote;
  bool can_vote = pre ? m.term > term_ : (vote_ == m.from || (vote_ == 0 && leader_ == 0));
  // A recovering node (empty Raft state in an existing cluster) votes only for an empty
  // candidate (fresh bootstrap): it cannot tell whether a candidate with data lacks
  // entries it acknowledged before losing its disk.
  bool grant = can_vote && (!recovering_ || m.index == 0) && up_to_date(m.index, m.log_term);
  Message r;
  r.type = pre ? MsgType::pre_vote_resp : MsgType::vote_resp;
  r.to = m.from;
  r.term = grant && pre ? m.term : term_;
  r.reject = !grant;
  if (grant && !pre) {
    vote_ = m.from;
    election_elapsed_ = 0;
  }
  send(std::move(r));
}

void Node::handle_vote_resp(const Message& m) {
  bool pre = m.type == MsgType::pre_vote_resp;
  if ((pre && role_ != Role::pre_candidate) || (!pre && role_ != Role::candidate)) return;
  if (!voters_.contains(m.from)) return;
  votes_[m.from] = !m.reject;
  std::size_t granted = 0, rejected = 0;
  for (auto& [_, g] : votes_) (g ? granted : rejected)++;
  if (granted >= quorum()) {
    if (pre) campaign_internal(false, false);
    else become_leader();
  } else if (rejected >= quorum()) {
    become_follower(term_, 0);
  }
}

bool Node::try_append(std::uint64_t prev_index, std::uint64_t prev_term, std::uint64_t commit, const std::vector<Entry>& es,
                      std::uint64_t& last_new) {
  if (term_at(prev_index) != prev_term && !(prev_index == 0 && prev_term == 0) &&
      !(prev_index < snap_.index))  // entries below our snapshot are committed: they match
    return false;
  if (prev_index > last_index()) return false;
  last_new = prev_index + es.size();
  // Find the first entry that conflicts with (or extends) our log.
  for (const auto& e : es) {
    if (e.index <= snap_.index) continue;  // already compacted (committed) here
    if (e.index <= last_index()) {
      if (term_at(e.index) == e.term) continue;
      // Conflict: an uncommitted suffix from an old leader is replaced.
      if (e.index <= commit_) return false;  // never overwrite committed entries (invariant)
      ents_.resize(e.index - snap_.index - 1);
      if (stable_ >= e.index) {
        stable_ = e.index - 1;
        truncated_from_ = truncated_from_ ? std::min(truncated_from_, e.index) : e.index;
      }
    }
    ents_.push_back(e);
  }
  commit_to(std::min(commit, last_new));
  return true;
}

void Node::handle_append(const Message& m) {
  Message r;
  r.type = MsgType::append_resp;
  r.to = m.from;
  r.term = term_;
  if (m.index < commit_) {
    r.index = commit_;  // already have everything up to our commit
    send(std::move(r));
    return;
  }
  std::uint64_t last_new = 0;
  if (try_append(m.index, m.log_term, m.commit, m.entries, last_new)) {
    r.index = last_new;
  } else {
    r.reject = true;
    r.index = m.index;
    // Fast back-tracking: the largest index <= the probe whose term is not newer than
    // the leader's prev term; the leader retries from there, skipping a whole
    // conflicting term per round trip instead of one entry.
    std::uint64_t hint = std::min(m.index, last_index());
    while (hint > snap_.index && term_at(hint) > m.log_term) --hint;
    r.reject_hint = std::max(hint, commit_);
  }
  send(std::move(r));
}

void Node::handle_append_resp(const Message& m) {
  auto it = progress_.find(m.from);
  if (it == progress_.end()) return;
  auto& p = it->second;
  p.recent_active = true;
  p.silent_ticks = 0;
  p.can_vote = m.commit == 1;
  if (m.reject) {
    if (m.term > term_) return;  // handled by the term check (we stepped down)
    // Stale rejections (for a probe we already moved past) are ignored.
    if (p.state == Progress::State::replicate && m.index <= p.match) return;
    if (p.state == Progress::State::probe && m.index != p.next - 1) return;
    // Move next back (never below match + 1) and probe.
    auto next = std::max(p.match + 1, std::min(m.reject_hint + 1, p.next > 1 ? p.next - 1 : 1));
    p.next = next;
    p.state = Progress::State::probe;
    p.paused = false;
    p.inflight = 0;
    send_append(m.from);
    return;
  }
  bool advanced = m.index > p.match;
  // The snapshot itself is acknowledged when it is stored, before it is loaded. Only an
  // entry after it shows that the follower is working again.
  if (p.copying && m.index > p.pending_snapshot) p.copying = false;
  if (advanced) {
    p.match = m.index;
    p.next = std::max(p.next, m.index + 1);
  }
  if (p.inflight > 0) --p.inflight;
  if (p.state == Progress::State::probe) p.state = Progress::State::replicate, p.inflight = 0;
  if (p.state == Progress::State::snapshot && p.match >= p.pending_snapshot) p.state = Progress::State::replicate, p.inflight = 0;
  p.paused = false;
  if (advanced && maybe_commit()) broadcast_append();
  else if (p.next <= last_index()) send_append(m.from, false);
  if (transfer_target_ == m.from && p.match == last_index()) {
    Message t;
    t.type = MsgType::timeout_now;
    t.to = m.from;
    t.term = term_;
    send(std::move(t));
  }
}

void Node::handle_heartbeat(const Message& m) {
  commit_to(std::min(m.commit, last_index()));
  Message r;
  r.type = MsgType::heartbeat_resp;
  r.to = m.from;
  r.term = term_;
  r.index = last_index();  // lets the leader notice a follower that lost its log
  r.log_term = kHasLastIndex;
  send(std::move(r));
}

void Node::handle_snapshot(const Message& m) {
  Message r;
  r.type = MsgType::append_resp;
  r.to = m.from;
  r.term = term_;
  const auto& s = m.snapshot;
  if (s.index <= commit_) {
    r.index = commit_;
    send(std::move(r));
    return;
  }
  if (term_at(s.index) == s.term && s.index <= last_index()) {
    // We already have the entry: just commit up to it and keep our suffix.
    commit_to(s.index);
    r.index = s.index;
    send(std::move(r));
    return;
  }
  // Replace the log with the snapshot.
  ents_.clear();
  snap_ = s;
  stable_ = s.index;
  commit_ = s.index;
  applied_ = s.index;
  voters_.clear();
  voters_.insert(s.voters.begin(), s.voters.end());
  learners_ = {s.learners.begin(), s.learners.end()};
  pending_install_ = s;
  r.index = s.index;
  send(std::move(r));
}

void Node::commit_to(std::uint64_t index) {
  if (index > commit_) commit_ = index;
}

bool Node::maybe_commit() {
  std::vector<std::uint64_t> matches;
  for (auto v : voters_) {
    auto it = progress_.find(v);
    matches.push_back(v == id_ ? stable_ : it == progress_.end() ? 0 : it->second.match);
  }
  if (matches.empty()) return false;
  std::sort(matches.begin(), matches.end(), std::greater<>());
  auto q = matches[quorum() - 1];
  // Only entries from the current term are committed by counting replicas (Raft §5.4.2).
  if (q > commit_ && term_at(q) == term_) {
    commit_ = q;
    return true;
  }
  return false;
}

// ------------------------------------------------------------------ sending
void Node::send(Message m) {
  m.from = id_;
  if (m.term == 0 && m.type != MsgType::pre_vote) m.term = term_;
  if (m.type == MsgType::append_resp || m.type == MsgType::heartbeat_resp) m.commit = recovering_ ? 0 : 1;
  msgs_.push_back(std::move(m));
}

void Node::send_append(NodeId to, bool allow_empty) {
  auto it = progress_.find(to);
  if (it == progress_.end() || to == id_) return;
  auto& p = it->second;
  if (p.state == Progress::State::snapshot) return;  // waiting for the snapshot to land
  if (p.state == Progress::State::probe && p.paused) return;
  if (p.state == Progress::State::replicate && p.inflight >= cfg_.max_inflight) return;
  if (p.next <= snap_.index) {
    // The follower needs entries we compacted: send the snapshot.
    Message m;
    m.type = MsgType::snapshot;
    m.to = to;
    m.snapshot = snap_;
    m.commit = commit_;  // a recovering follower stays out of elections until it reaches this
    p.state = Progress::State::snapshot;
    p.pending_snapshot = snap_.index;
    p.copying = p.copying || p.silent_ticks < cfg_.election_ticks;
    p.snapshot_wait = 0;
    send(std::move(m));
    return;
  }
  Message m;
  m.type = MsgType::append;
  m.to = to;
  m.index = p.next - 1;
  m.log_term = term_at(m.index);
  m.commit = commit_;
  std::size_t bytes = 0;
  for (auto i = p.next; i <= last_index() && m.entries.size() < cfg_.max_entries_per_msg; ++i) {
    const auto& e = entry_at(i);
    if (!m.entries.empty() && bytes + e.data.size() > cfg_.max_bytes_per_msg) break;
    bytes += e.data.size() + 16;
    m.entries.push_back(e);
  }
  if (m.entries.empty() && !allow_empty) return;
  if (p.state == Progress::State::replicate) {
    // Pipelining: optimistically advance next and keep sending.
    if (!m.entries.empty()) p.next = m.entries.back().index + 1;
    ++p.inflight;
  } else {
    p.paused = true;
  }
  send(std::move(m));
}

void Node::broadcast_append() {
  for (auto& [id, _] : progress_)
    if (id != id_) send_append(id);
}

void Node::broadcast_heartbeat() {
  for (auto& [id, p] : progress_) {
    if (id == id_) continue;
    Message m;
    m.type = MsgType::heartbeat;
    m.to = id;
    m.commit = std::min(p.match, commit_);  // never tell a follower to commit what it may not have
    send(std::move(m));
  }
}

// ------------------------------------------------------------------ ready / advance
bool Node::has_ready() const {
  if (!msgs_.empty() || pending_install_ || stable_ < last_index()) return true;
  if (HardState{term_, vote_, commit_} != prev_hs_) return true;
  return std::min(commit_, last_index()) > applied_;
}

Ready Node::ready() {
  Ready r;
  HardState hs{term_, vote_, commit_};
  if (hs != prev_hs_) r.hard_state = hs;
  if (pending_install_) r.snapshot = *pending_install_;
  auto from = std::max(stable_, snap_.index) + 1;
  if (truncated_from_) from = std::min(from, truncated_from_);
  for (auto i = std::max(from, snap_.index + 1); i <= last_index(); ++i) r.entries.push_back(entry_at(i));
  r.messages = std::move(msgs_);
  msgs_.clear();
  // Committed entries to apply. Some may be in this same Ready's `entries`: the driver
  // persists before it applies, so nothing reaches the state machine undurably.
  auto upto = std::min(commit_, last_index());
  for (auto i = applied_ + 1; i <= upto; ++i) {
    if (i <= snap_.index) continue;
    r.committed.push_back(entry_at(i));
  }
  return r;
}

void Node::advance(const Ready& r) {
  if (r.hard_state) prev_hs_ = *r.hard_state;
  if (r.snapshot) pending_install_.reset();
  truncated_from_ = 0;
  if (!r.entries.empty()) stable_ = std::max(stable_, r.entries.back().index);
  if (!r.committed.empty()) applied_ = std::max(applied_, r.committed.back().index);
  if (role_ == Role::leader) {
    if (auto it = progress_.find(id_); it != progress_.end()) it->second.match = stable_;
    if (maybe_commit()) broadcast_append();
  }
}

bool Node::needed(std::uint64_t index) const {
  if (role_ != Role::leader) return false;
  return std::ranges::any_of(progress_, [&](auto& x) {
    auto& [id, p] = x;
    return id != id_ && p.match < index && (p.copying || p.silent_ticks < cfg_.election_ticks);
  });
}

void Node::forget_copying() {
  for (auto& [_, p] : progress_) p.copying = false;
}

std::size_t Node::log_bytes() const {
  std::size_t n = 0;
  for (auto& e : ents_) n += e.data.size() + sizeof(Entry);
  return n;
}

void Node::compact(std::uint64_t index, std::string snapshot_data, const std::vector<NodeId>& voters, const std::vector<NodeId>& learners) {
  if (index <= snap_.index || index > applied_) return;
  Snapshot s;
  s.index = index;
  s.term = term_at(index);
  if (voters.empty()) {
    s.voters.assign(voters_.begin(), voters_.end());
    s.learners.assign(learners_.begin(), learners_.end());
  } else {
    s.voters = voters;
    s.learners = learners;
  }
  s.data = std::move(snapshot_data);
  ents_.erase(ents_.begin(), ents_.begin() + static_cast<std::ptrdiff_t>(index - snap_.index));
  snap_ = std::move(s);
}

Status Node::status() const {
  Status s;
  s.id = id_;
  s.leader = leader_;
  s.role = role_;
  s.term = term_;
  s.commit = commit_;
  s.applied = applied_;
  s.last_index = last_index();
  s.first_index = snap_.index + 1;
  s.snapshot_index = snap_.index;
  s.voters.assign(voters_.begin(), voters_.end());
  s.learners.assign(learners_.begin(), learners_.end());
  for (auto& [id, p] : progress_)
    s.progress.push_back({id, id == id_ ? stable_ : p.match, p.next, id == id_ || p.recent_active, id == id_ || p.can_vote,
                          p.state == Progress::State::replicate ? "replicate" : p.state == Progress::State::probe ? "probe" : "snapshot"});
  return s;
}

}  // namespace rstratix::raft
