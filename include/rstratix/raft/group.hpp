#pragma once
// One Raft group: raft::Node + DiskStorage + a shared Transport + a user StateMachine.
//
// Threading: every Node/storage/state-machine access runs on a strand of the executor
// given at construction (the Raft pool, separate from the network threads). Public
// methods are thread-safe and only post to that strand. StateMachine callbacks and
// proposal callbacks run on the strand: they must not block (calling stop() from them is allowed).
//
// Processing: each tick/inbound message/proposal batch drains everything queued (all
// pending proposals and messages), then loops Ready -> persist (one fdatasync) -> send
// -> apply -> advance until the node has nothing ready, so one fsync covers many
// proposals.
//
// Snapshots: the group wraps the state machine image with the peer address book
// (so a node restored from a snapshot can reach every voter). A snapshot is taken
// when `applied` has advanced `compact_every` entries beyond the previous one and the
// log is compacted up to it once `compact_tail` more entries have been applied (lagging
// followers within the tail still catch up from the log). A leader waits longer, within
// `keep_entries` and `keep_bytes`, while a follower is loading a snapshot or behind it:
// under a high write rate the log would otherwise be gone each time the copy is complete.
#include <boost/asio/any_io_executor.hpp>
#include <boost/json.hpp>
#include <array>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "rstratix/raft/raft.hpp"
#include "rstratix/raft/transport.hpp"
#include "rstratix/storage/keyring.hpp"

namespace rstratix::storage {
class Capture;
}

namespace rstratix::raft {

class BlockSink;  // raft/storage.hpp

class StateMachine {
 public:
  virtual ~StateMachine() = default;
  // Committed normal entries, in order, exactly once per process lifetime after restore.
  // Large payloads of the entries go there and not into the Raft log (nullptr: they do not).
  virtual BlockSink* blocks() { return nullptr; }
  virtual void apply(const Entry& e) = 0;
  // Serialized current state (compaction / lagging followers).
  virtual std::string snapshot() = 0;
  // Replaces the whole state with a snapshot image.
  virtual void restore(const std::string& data) = 0;
  // Called once per process, on the strand: every entry this node knew to be committed
  // when it started has been applied. What came before was history, not new commands.
  virtual void on_replay_done() {}
  // The first entry of a new leader's term is applied here: everything committed in
  // earlier terms has been applied before it. `leading`: this node is that leader, so
  // only from now on does its state cover every write acknowledged before.
  virtual void on_term_start(std::uint64_t term, bool leading) { (void)term, (void)leading; }
  virtual void on_role_change(Role role, NodeId leader, std::uint64_t term) {
    (void)role, (void)leader, (void)term;
  }
};

struct GroupOptions {
  std::uint64_t group_id = 0;
  Config raft;                       // raft.id must be the transport's node id
  std::string dir;                   // storage directory of this group
  bool fsync = true;                 // see storage.hpp for fsync=false semantics
  storage::Crypt crypt;              // whether and with what the files are encrypted
  int tick_ms = 100;                 // heartbeat every tick; election timeout = raft.election_ticks ticks
  std::uint64_t compact_every = 10000;
  std::uint64_t compact_tail = 1000;
  // The leader keeps more of the log for a follower that is catching up, up to these sizes.
  std::uint64_t keep_entries = 1'000'000;
  std::size_t keep_bytes = 256u << 20;
  // Membership changes add and remove the transport's peers. Off when several groups share
  // the transport: a node removed from one of them is still a member of others.
  bool manage_peers = true;
};

enum class ProposeStatus : std::uint8_t {
  ok = 0,
  not_leader,       // this node is not (or no longer) the leader; see Result::leader
  leadership_lost,  // leadership ended first: the entry may or may not commit
  stopped,          // the group was stopped (or storage failed)
  busy,             // leader cannot accept now (membership change pending, transfer in progress)
};
const char* to_string(ProposeStatus s);

struct Result {
  ProposeStatus status = ProposeStatus::ok;
  NodeId leader = 0;  // known leader (hint for not_leader)
  std::uint64_t index = 0, term = 0;
  bool ok() const { return status == ProposeStatus::ok; }
};

struct GroupStatus {
  std::uint64_t group_id = 0;
  NodeId id = 0, leader = 0;
  Role role = Role::follower;
  std::uint64_t term = 0, commit = 0, applied = 0, last_index = 0, first_index = 0, snapshot_index = 0;
  std::vector<NodeId> voters, learners;
  struct Peer {
    NodeId id = 0;
    std::uint64_t match = 0, lag = 0;
    bool active = false, can_vote = false;
    std::string state;
    // When this leader last heard from it, or began to lead if that was later (monotonic ms).
    std::int64_t heard_ms = 0;
  };
  std::vector<Peer> peers;  // leader only
  bool stopped = false;
  // metrics
  std::uint64_t elections_started = 0, leader_changes = 0;
  std::int64_t last_leader_change_ms = 0;   // unix ms
  std::int64_t last_election_ms = -1;       // leaderless -> leader known, ms
  std::uint64_t proposals = 0, proposals_failed = 0, pending_proposals = 0;
  std::uint64_t readies = 0, syncs = 0, storage_bytes = 0;
  std::uint64_t snapshots_taken = 0, snapshots_installed = 0;
  // commit latency (propose -> applied locally), successful proposals only
  static constexpr std::array<std::uint64_t, 10> kLatencyBucketsUs{500, 1000, 2000, 5000, 10000, 20000, 50000, 100000, 500000, 1000000};
  std::array<std::uint64_t, kLatencyBucketsUs.size() + 1> latency_hist{};  // last = overflow
  std::uint64_t latency_count = 0, latency_sum_us = 0, latency_max_us = 0;
  std::uint64_t latency_avg_us() const { return latency_count ? latency_sum_us / latency_count : 0; }
  boost::json::object to_json() const;
};

class Group {
 public:
  using Callback = std::function<void(const Result&)>;

  // Loads durable state from opts.dir (restoring the state machine from the snapshot in
  // the calling thread), registers with the transport and starts ticking.
  Group(boost::asio::any_io_executor raft_exec, Transport& transport, GroupOptions opts, StateMachine& sm);
  ~Group();  // stop()
  Group(const Group&) = delete;
  Group& operator=(const Group&) = delete;

  // cb runs once the entry is committed AND applied locally (ok), or with an error.
  // `admit`, when given, is asked on the strand right before the entry enters the log, after
  // the callbacks of every earlier proposal that failed: false refuses it (`busy`). It lets
  // a caller stop a pipeline of writes at the first one that was refused.
  void propose(std::string data, Callback cb, std::function<bool()> admit = {});
  // As propose(), for callers that hold a lock the callback takes too: a stopped group
  // returns false and never calls back, instead of calling back on this thread.
  [[nodiscard]] bool try_propose(std::string data, Callback cb, std::function<bool()> admit = {});
  // Same semantics as propose(); on apply also updates the transport peer map from cc.context.
  void propose_conf_change(const ConfChange& cc, Callback cb);
  void transfer_leadership(NodeId to);
  void campaign();
  // Fails pending proposals with `stopped`, stops ticking and detaches from the
  // transport. Blocks until done unless called on the group's strand.
  // A backup of the running group. hold(): `now` runs on the strand and is told the index
  // applied last; from then on the log is not compacted. capture(): the group's files, and
  // `more` (the state machine's) at the same moment; false when they no longer continue what
  // hold() saw, because a snapshot of the leader was installed. Both false: stopped, or busy
  // for longer than `wait`. release() ends the hold.
  bool hold(std::function<void(std::uint64_t applied)> now, std::chrono::milliseconds wait);
  bool capture(storage::Capture& c, std::function<void()> more, std::chrono::milliseconds wait);
  void release();
  bool run(std::function<void()> f, std::chrono::milliseconds wait);  // on the strand; false: stopped or busy
  void stop();

  GroupStatus status() const;
  std::uint64_t group_id() const;

  struct Impl;

 private:
  std::shared_ptr<Impl> impl_;
};

}  // namespace rstratix::raft
