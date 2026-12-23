#pragma once
#include <boost/json.hpp>
#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "rstratix/broker/errors.hpp"
#include "rstratix/broker/strategies.hpp"
#include "rstratix/storage/meta_store.hpp"

namespace rstratix {

struct GroupJoin {
  std::string group;
  std::string member_id;  // empty = new member
  std::string client_id;
  std::vector<std::string> streams;
  std::int64_t session_timeout_ms = 10'000;
  std::string assignor = "range";
  bool exclusive = false;  // Pulsar exclusive subscription: a second member is rejected
  std::uint64_t owner = 0; // connection id
};

struct GroupState {
  std::string group;
  std::string member_id;
  std::uint64_t generation = 0;
  std::vector<TopicPartition> assignment;
  std::vector<std::string> members;
};

// Server-side consumer-group coordinator (Kafka group protocol with server-side
// assignment, as in KIP-848; Pulsar exclusive/failover subscriptions via assignors).
//
// Rebalancing is cooperative: after membership changes the assignor computes a target
// assignment, but a partition is only handed to its new owner once the previous owner
// has heartbeated and released it. Members therefore never process the same partition
// concurrently, and commits are fenced by ownership (a member may commit exactly the
// partitions it currently owns).
class GroupCoordinator {
 public:
  using PartitionCountFn = std::function<std::optional<std::uint32_t>(const std::string&)>;
  GroupCoordinator(PartitionCountFn partitions, storage::MetaStore* meta);

  Result<GroupState> join(const GroupJoin& req);
  Result<GroupState> heartbeat(const std::string& group, const std::string& member_id);
  Result<void> leave(const std::string& group, const std::string& member_id);
  void remove_owner(std::uint64_t owner);

  // generation 0 skips fencing (admin tools / standalone consumers).
  Result<void> commit(const std::string& group, const std::string& stream, std::uint32_t partition,
                      std::uint64_t offset, std::uint64_t generation = 0, const std::string& member_id = {});
  // Offsets of replicated streams: the leader checks, the commit goes through Raft, and
  // every replica stores it (no journal: the stream's Raft state holds the offsets).
  Result<void> check_commit(const std::string& group, const std::string& stream, std::uint32_t partition,
                            std::uint64_t generation, const std::string& member_id) const;
  void store_offset(const std::string& group, const std::string& stream, std::uint32_t partition, std::uint64_t offset);
  struct StoredOffset {
    std::string group;
    std::uint32_t partition = 0;
    std::uint64_t offset = 0;
  };
  std::vector<StoredOffset> offsets_of(const std::string& stream) const;
  void replace_offsets(const std::string& stream, const std::vector<StoredOffset>& all);
  // Forgets a group's offsets on one stream, and the group once nothing is left of it.
  void drop_offsets(const std::string& group, const std::string& stream);
  // Leadership of `stream` moved away: its members have to join at the new leader.
  void drop_members(const std::string& stream);
  // Streams a group reads or has offsets on.
  std::vector<std::string> streams_of(const std::string& group) const;
  bool has_members(const std::string& group) const;

  std::optional<std::uint64_t> committed(const std::string& group, const std::string& stream,
                                         std::uint32_t partition) const;
  std::optional<std::uint64_t> min_committed(const std::string& stream, std::uint32_t partition) const;
  Result<void> delete_group(const std::string& group);
  void on_stream_changed(const std::string& stream);  // partitions added / stream deleted

  void expire(std::int64_t now);
  boost::json::object describe(const std::string& group) const;
  boost::json::array list() const;

  // Persistence
  void apply(const std::string& kind, const boost::json::object& v);  // journal replay
  std::vector<storage::MetaStore::Entry> snapshot() const;

 private:
  struct Member {
    std::string id, client_id;
    std::vector<std::string> streams;
    std::int64_t session_timeout_ms, last_seen;
    std::uint64_t owner;
    std::vector<TopicPartition> assignment;  // target from the assignor
    std::vector<TopicPartition> owned;       // what the member was last told it owns
  };
  struct Group {
    std::string assignor = "range";
    bool exclusive = false;
    std::uint64_t generation = 0;
    std::vector<Member> members;  // join order
    std::map<TopicPartition, std::uint64_t> offsets;
  };
  static Result<void> check_commit_locked(const Group& g, const TopicPartition& tp, std::uint64_t generation,
                                          const std::string& member_id);
  void rebalance_locked(const std::string& name, Group& g);
  // Computes the member's currently-available partitions (target minus partitions still
  // owned by someone else), records them as owned and returns the state.
  GroupState state_locked(const std::string& name, const Group& g, Member& m);

  PartitionCountFn partitions_;
  storage::MetaStore* meta_;
  mutable std::mutex mu_;
  std::map<std::string, Group> groups_;
  std::uint64_t next_member_ = 1;
};

}  // namespace rstratix
