#pragma once
#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

namespace rstratix::kafka {

// The classic Kafka consumer-group protocol: the members choose a leader, the leader
// assigns partitions, the coordinator only passes opaque metadata and assignments around.
// (RStratix's own groups assign on the server; the two kinds share the offset store, not
// their members.) Membership is in memory: after a restart members join again.
//
// Callbacks run without the lock held, on the calling thread or on the one that completed
// the round. Every join and sync gets exactly one answer.
class Groups {
 public:
  struct JoinRequest {
    std::string group, member_id, client_id, host, protocol_type;
    std::int32_t session_timeout_ms = 10'000, rebalance_timeout_ms = 60'000;
    std::vector<std::pair<std::string, std::string>> protocols;  // name, metadata; preferred first
    bool needs_known_id = false;  // JoinGroup v4+: a new member first gets its id
  };
  struct JoinResult {
    std::int16_t error = 0;
    std::int32_t generation = -1;
    std::string protocol, leader, member_id;
    std::vector<std::pair<std::string, std::string>> members;  // leader only: id, metadata
  };
  struct SyncResult {
    std::int16_t error = 0;
    std::string assignment;
  };
  using JoinCb = std::function<void(JoinResult)>;
  using SyncCb = std::function<void(SyncResult)>;

  struct Limits {
    std::int32_t min_session_ms = 1000, max_session_ms = 1'800'000;
    std::int32_t initial_delay_ms = 300;  // a new group waits this long for more members
    std::size_t max_members = 10'000;
  };
  explicit Groups(Limits l) : lim_(l) {}
  Groups() : Groups(Limits{}) {}

  void join(JoinRequest r, JoinCb cb);
  void sync(const std::string& group, std::int32_t generation, const std::string& member, std::map<std::string, std::string> assignments, SyncCb cb);
  std::int16_t heartbeat(const std::string& group, std::int32_t generation, const std::string& member);
  std::int16_t leave(const std::string& group, const std::string& member);
  // May this member (or, with generation < 0, a consumer outside the group) commit?
  std::int16_t check_commit(const std::string& group, std::int32_t generation, const std::string& member);
  void tick();       // session expiry and round deadlines; call about every 100 ms
  void drop_all();   // coordination moved away or the node stops: everyone joins again

  struct MemberInfo {
    std::string id, client_id, host, metadata, assignment;
  };
  struct Info {
    std::string group, state, protocol_type, protocol;
    std::vector<MemberInfo> members;
  };
  std::vector<Info> list(bool with_members = false) const;
  bool describe(const std::string& group, Info& out) const;
  bool erase_empty(const std::string& group);  // false = it has members

 private:
  enum class State { empty, joining, syncing, stable };
  struct Member {
    std::string id, client_id, host;
    std::int32_t session_ms, rebalance_ms;
    std::int64_t last_seen;
    std::vector<std::pair<std::string, std::string>> protocols;
    std::string assignment;
    JoinCb join;
    SyncCb sync;
  };
  struct Group {
    State state = State::empty;
    std::int32_t generation = 0;
    std::string type, protocol, leader;
    std::map<std::string, Member> members;
    std::map<std::string, std::int64_t> promised;  // ids handed out, not joined yet -> expiry
    std::int64_t deadline = 0;   // joining: latest end of the round; syncing: latest sync
    std::int64_t earliest = 0;   // joining: not before (new groups)
  };
  using Done = std::vector<std::function<void()>>;  // answers to run after unlocking
  void start_round(Group& g, std::int64_t now);
  void try_finish_round(Group& g, std::int64_t now, Done& done);
  void remove(Group& g, const std::string& member, std::int64_t now, Done& done);
  static void answer(Member& m, std::int16_t error, Done& done);

  Limits lim_;
  mutable std::mutex mu_;
  std::map<std::string, Group> groups_;
};

}  // namespace rstratix::kafka
