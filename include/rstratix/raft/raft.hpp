#pragma once
// Raft consensus core (leader election, log replication, membership, snapshots).
//
// The node is a pure state machine with no I/O: the driver feeds it messages
// (step), timer ticks (tick) and client proposals (propose), then collects a Ready
// batch and must, in this order:
//   1. durably persist Ready::hard_state, Ready::snapshot and Ready::entries
//      (entries may start at or below the last persisted index: truncate from there);
//   2. send Ready::messages;
//   3. apply Ready::committed to the state machine;
//   4. call advance(ready).
// Persist-before-send is what makes an acknowledged (committed) write survive any
// minority of crashes. Several proposals are batched into one Ready, so one fsync and
// one network write cover many messages.
//
// Safety and liveness features: pre-vote (a partitioned node cannot disrupt a healthy
// leader when it returns), check-quorum (a leader that cannot reach a majority steps
// down, so a stale leader stops accepting writes within one election timeout),
// commits only of entries from the current term (no-op appended on election), one
// membership change at a time (applied when committed), snapshots for followers that
// fell behind a compacted log, leadership transfer, flow control (bounded in-flight
// appends per follower) and fast log back-tracking on conflicts.
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <string_view>
#include <vector>

namespace rstratix::raft {

using NodeId = std::uint64_t;  // 0 = none

enum class Role : std::uint8_t { follower, pre_candidate, candidate, leader };
const char* role_name(Role r);

enum class EntryType : std::uint8_t { normal = 0, conf_change = 1, noop = 2 };

struct Entry {
  std::uint64_t term = 0, index = 0;
  EntryType type = EntryType::normal;
  std::string data;
};

struct ConfChange {
  enum class Op : std::uint8_t { add_voter = 0, remove_voter = 1 };
  Op op = Op::add_voter;
  NodeId node = 0;
  std::string context;  // e.g. the node's replication address
  std::string encode() const;
  static std::optional<ConfChange> decode(std::string_view b);
};

struct HardState {
  std::uint64_t term = 0;
  NodeId vote = 0;
  std::uint64_t commit = 0;
  bool operator==(const HardState&) const = default;
};

struct Snapshot {
  std::uint64_t index = 0, term = 0;
  std::vector<NodeId> voters;
  std::string data;  // state-machine snapshot (opaque to Raft)
  bool empty() const { return index == 0; }
};

enum class MsgType : std::uint8_t {
  vote = 1, vote_resp, pre_vote, pre_vote_resp, append, append_resp, heartbeat, heartbeat_resp, snapshot, timeout_now
};
const char* msg_name(MsgType t);

struct Message {
  MsgType type = MsgType::heartbeat;
  NodeId from = 0, to = 0;
  std::uint64_t term = 0;
  std::uint64_t index = 0;     // append: prev index; resp: match/last index; vote: candidate last index
  std::uint64_t log_term = 0;  // append: prev term; vote: candidate last term
  std::uint64_t commit = 0;
  bool reject = false;
  std::uint64_t reject_hint = 0;
  std::vector<Entry> entries;
  Snapshot snapshot;
  void encode(std::string& out) const;
  static Message decode(std::string_view b);  // throws DecodeError
};

struct Config {
  NodeId id = 0;
  std::vector<NodeId> voters;  // initial membership (used only when storage has none)
  int election_ticks = 10;     // election timeout = [election_ticks, 2*election_ticks) ticks
  int heartbeat_ticks = 1;
  std::size_t max_inflight = 256;            // append messages in flight per follower
  std::size_t max_entries_per_msg = 4096;
  std::size_t max_bytes_per_msg = 1 << 20;
  bool pre_vote = true;
  bool check_quorum = true;
  std::uint64_t seed = 0;  // randomized timeouts (0 = from id)
  // Safe rejoin: a node that starts with empty Raft state (new, or its disk was lost)
  // must not vote or campaign while a cluster exists, because its empty log would let it
  // elect a leader that lacks committed entries. It recovers once a leader's appends
  // bring it to the leader's commit index; if it hears from nobody for three election
  // timeouts it treats the start as a fresh cluster bootstrap.
  bool safe_rejoin = false;
};

// What the node needs from durable storage when it (re)starts.
struct InitialState {
  HardState hard_state;
  Snapshot snapshot;          // latest snapshot metadata (data not needed)
  std::vector<Entry> entries; // persisted entries after the snapshot, in order
};

struct Ready {
  std::optional<HardState> hard_state;  // changed: persist
  std::optional<Snapshot> snapshot;     // received from the leader: install, persist
  std::vector<Entry> entries;           // append durably (truncate from entries.front().index first)
  std::vector<Message> messages;        // send after persisting
  std::vector<Entry> committed;         // apply to the state machine
  bool empty() const { return !hard_state && !snapshot && entries.empty() && messages.empty() && committed.empty(); }
};

struct Status {
  NodeId id = 0, leader = 0;
  Role role = Role::follower;
  std::uint64_t term = 0, commit = 0, applied = 0, last_index = 0, first_index = 0, snapshot_index = 0;
  std::vector<NodeId> voters;
  struct Peer {
    NodeId id;
    std::uint64_t match, next;
    bool active;
    std::string state;
  };
  std::vector<Peer> progress;  // leader only
};

class Node {
 public:
  Node(Config cfg, InitialState init);

  // Leader only. Returns the index the entry will have, or 0 when not the leader
  // (see leader()) or when a membership change is still pending.
  std::uint64_t propose(std::string data, EntryType type = EntryType::normal);
  std::uint64_t propose_conf_change(const ConfChange& cc);
  void step(const Message& m);
  void tick();
  // Hand leadership to `to` (must be an up-to-date voter); no-op otherwise.
  void transfer_leadership(NodeId to);
  // Start an election now (tests, bootstrap of a single-node cluster).
  void campaign();

  bool has_ready() const;
  Ready ready();
  void advance(const Ready& r);

  // Call after applying a committed conf-change entry.
  void apply_conf_change(const ConfChange& cc);
  // Drop log entries up to `index` (must be <= applied); `snapshot_data` is what a
  // follower that fell behind will receive (the state machine at `index`).
  void compact(std::uint64_t index, std::string snapshot_data);

  NodeId id() const { return id_; }
  NodeId leader() const { return leader_; }
  Role role() const { return role_; }
  std::uint64_t term() const { return term_; }
  std::uint64_t commit() const { return commit_; }
  std::uint64_t last_index() const { return snap_.index + ents_.size(); }
  const std::set<NodeId>& voters() const { return voters_; }
  Status status() const;

 private:
  struct Progress {
    std::uint64_t match = 0, next = 1;
    enum class State : std::uint8_t { probe, replicate, snapshot } state = State::probe;
    bool paused = false;          // probe: one message until a response
    std::size_t inflight = 0;     // replicate: messages awaiting a response
    bool recent_active = false;   // heard from within the current election period (status)
    int silent_ticks = 0;         // ticks since the last response (check-quorum)
    std::uint64_t pending_snapshot = 0;
    int snapshot_wait = 0;        // ticks spent waiting for a snapshot to be acknowledged
  };

  std::uint64_t term_at(std::uint64_t index) const;  // 0 if unknown/compacted (except snapshot index)
  std::uint64_t last_term() const { return term_at(last_index()); }
  const Entry& entry_at(std::uint64_t index) const { return ents_[index - snap_.index - 1]; }
  bool up_to_date(std::uint64_t index, std::uint64_t term) const;
  std::size_t quorum() const { return voters_.size() / 2 + 1; }

  void reset(std::uint64_t term);
  void become_follower(std::uint64_t term, NodeId leader);
  void become_pre_candidate();
  void become_candidate();
  void become_leader();
  void campaign_internal(bool pre, bool transfer);
  void reset_election_timeout();

  void append_local(std::vector<Entry> es);
  bool try_append(std::uint64_t prev_index, std::uint64_t prev_term, std::uint64_t commit, const std::vector<Entry>& es,
                  std::uint64_t& last_new);
  void commit_to(std::uint64_t index);
  bool maybe_commit();
  void send(Message m);
  void send_append(NodeId to, bool allow_empty = true);
  void broadcast_append();
  void broadcast_heartbeat();
  void handle_vote(const Message& m);
  void handle_vote_resp(const Message& m);
  void handle_append(const Message& m);
  void handle_append_resp(const Message& m);
  void handle_heartbeat(const Message& m);
  void handle_snapshot(const Message& m);
  bool promotable() const { return voters_.contains(id_) && !recovering_; }
 public:
  bool recovering() const { return recovering_; }
 private:
  bool recovering_ = false, heard_cluster_ = false;
  int recovering_ticks_ = 0;

  NodeId id_;
  Config cfg_;
  Role role_ = Role::follower;
  std::uint64_t term_ = 0;
  NodeId vote_ = 0, leader_ = 0;
  std::uint64_t commit_ = 0, applied_ = 0, stable_ = 0;
  Snapshot snap_;                       // metadata of the log's compaction point (+ data to send)
  std::deque<Entry> ents_;              // entries snap_.index+1 .. last_index()
  std::optional<Snapshot> pending_install_;
  std::set<NodeId> voters_;
  std::map<NodeId, Progress> progress_;
  std::map<NodeId, bool> votes_;
  std::uint64_t pending_conf_index_ = 0;
  NodeId transfer_target_ = 0;
  int election_elapsed_ = 0, heartbeat_elapsed_ = 0, randomized_timeout_ = 0;
  std::mt19937_64 rng_;
  std::vector<Message> msgs_;
  HardState prev_hs_;
  std::uint64_t truncated_from_ = 0;  // a persisted suffix was overwritten from this index
};

}  // namespace rstratix::raft
