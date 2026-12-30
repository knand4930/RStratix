#pragma once
// Raft replication of queues and streams across the cluster's replicas.
//
// Groups:
//   group 1 (metadata)  replicates which queues and streams are replicated (create, delete).
//                       Every replica applies it by opening the resource locally and starting
//                       its own group.
//   one group per queue replicates its data: publish batches and settlements (acks,
//                       terms, expiries, dead-lettering). Every replica applies them to its
//                       own durable copy in the same order, so sequence numbers (delivery
//                       tags) agree on every node.
//
//   one group per stream replicates all its partitions: publish batches, consumer-group
//                       offsets, truncations and configuration changes. One batch is one
//                       entry, so it is stored completely or not at all, on every partition.
//
//   Every node opens every resource, but may be told to hold no copy of it (`replicas` below
//                       the number of nodes; the metadata says which nodes hold what). Its
//                       group is silent there; the leader tells these nodes once a second
//                       that it leads, and requests are answered as by any other follower.
//
//   a stream with `leaders` > 1 has that many groups. The first is the one above, for
//                       the partitions p with p % leaders == 0; the others replicate only
//                       the publishes and truncations of theirs. Leadership of the others
//                       is moved between the replicas until each has its share.
//
// The leader of a queue's group serves it: publishes are checked there (dedup, limits),
// proposed, and acknowledged once a majority has them; consumers attach there; acks are
// applied locally and acknowledged once the settlement is committed. Other replicas answer
// with not_leader and the leader's client address. After a failover the new leader
// delivers every unsettled message again, including those in flight on the old leader
// (at-least-once).
//
// Restart: the queue's local store is durable; Raft replays entries after its snapshot and
// apply skips publishes the store already holds (apply is deterministic: a publish entry
// always adds exactly its message count). A replica that fell behind the leader's
// compacted log receives a snapshot: the unsettled messages and the next sequence.
//
// Membership: the replicas come from the configuration until the first change at run time;
// from then on the metadata group holds the list. A change only records what is wanted. The
// leader of every group then moves its own group there, one step at a time: a new replica
// joins as a learner (it copies the data, without a vote), becomes a voter once it has it,
// and only when every wanted replica votes is one that is not wanted removed. Each step can
// be repeated, so a leader that fails in between is simply followed by the next one. With
// `replace_after_ms` the metadata leader makes such a change by itself: a replica that is
// dead for so long gives its place to a node that was started as a spare.
//
// Versions: the metadata group keeps the feature level that every replica has confirmed.
// What older versions do not understand is refused until the level is high enough, and a
// replica that meets an entry it does not know stops that group until it is upgraded.
//
// Streams: duplicates are decided by the leader before it proposes, against what is stored
// and what is in flight; a new leader serves only once it has applied everything committed
// before its term, so a message re-sent after a failover is recognised. A stream snapshot
// is a manifest (end offsets, group offsets, producer state, configuration); a replica
// that lacks records below those ends copies them from any other replica, in chunks.
#include <boost/json.hpp>
#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "rstratix/broker/broker.hpp"

namespace rstratix {

struct ReplicationOptions {
  std::uint64_t id = 0;
  std::string host = "127.0.0.1";
  std::uint16_t port = 7490;
  std::string secret;
  std::string tls_cert, tls_key, tls_ca, tls_cn_prefix;  // empty cert = no TLS
  std::map<std::uint64_t, std::string> peers;    // every replica's Raft address (may include self)
  std::map<std::uint64_t, std::string> clients;  // every replica's client address
  bool join = false;  // first start of a replica being added to a running cluster
  bool spare = false;  // with join: offers itself as the replacement of a dead replica
  std::uint64_t replace_after_ms = 0;  // a replica down for so long gives its place to a spare (0: never)
  std::string zone;  // where this node is (rack, building): copies are spread over zones
  std::string dir;
  int tick_ms = 100;
  int election_ticks = 10;
  bool balance_leaders = false;  // keep the leaderships of all queues and streams shared
  bool fsync = true;
  storage::Crypt crypt;    // encryption of the Raft logs
  bool write_once = true;  // large payloads: only in the files of the queue or stream, not in the Raft log too
  std::uint64_t compact_every = 20'000;  // Raft entries between snapshots
  std::uint64_t compact_tail = 2'000;
  int threads = 4;
};

// "1=host:port,2=host:port" -> {1: "host:port", 2: ...}
Result<std::map<std::uint64_t, std::string>> parse_replica_map(const std::string& s);

class Replication {
 public:
  Replication(Broker& broker, ReplicationOptions opts);
  ~Replication();
  Replication(const Replication&) = delete;
  Replication& operator=(const Replication&) = delete;

  void start();  // throws on bind failure
  void reload_tls();  // new connections between the nodes use the files as they are now; throws
  void stop();
  // The replicated part of a backup of this running node, and what belongs to this node alone
  // (Broker::capture_settled says in which order, and why). Everything that was confirmed
  // before the call is in it: this copy first catches up with the leaders. Throws when it
  // cannot, or is too far behind.
  // Returns what is not in it because other nodes hold it: "q:<queue>", "s:<stream>".
  std::vector<std::string> capture(storage::Capture& c);

  using Done = std::function<void(Result<void>)>;
  using PublishDone = std::function<void(std::vector<Result<std::uint64_t>>)>;

  bool is_replicated(const std::string& queue) const;  // queues
  // Leader of a replicated queue: is it this node, and where clients reach the leader.
  struct Leader {
    bool local = false;
    std::uint64_t id = 0;
    std::string address;  // client address, empty when unknown
    bool fresh = false;  // partition_leader(): this node has not known one since the stream was opened
  };
  Leader leader(const std::string& queue) const;
  Error not_leader(const std::string& queue) const;
  Leader stream_leader(const std::string& stream) const;
  Leader partition_leader(const std::string& stream, std::uint32_t partition) const;  // takes its writes
  std::uint32_t stream_leaders(const std::string& stream) const;  // the stream's `leaders`; 0: not replicated
  Leader metadata_leader() const;              // creates and deletes replicated resources
  std::uint64_t id() const;                    // this node
  std::vector<std::uint64_t> members(const std::string& stream) const;  // the nodes that are to hold a copy
  // Still joining, or removed: it does not know which queues and streams exist now.
  bool outside() const;
  std::map<std::uint64_t, std::string> clients() const;  // every replica -> its client address

  void create_queue(QueueConfig cfg, Done done);  // through the metadata group
  void delete_queue(const std::string& name, Done done);
  Result<void> create_stream(boost::json::object config);  // on the metadata leader; blocks
  void publish(const std::string& queue, std::vector<Message> ms, PublishDone done);
  // Replicates settlements already applied on the leader (acks); done once committed.
  void settle(const std::string& queue, std::vector<std::uint64_t> seqs, Done done);

  // -------- streams
  using StreamDone = std::function<void(Result<std::vector<PublishAck>>)>;
  bool is_replicated_stream(const std::string& stream) const;
  // Why this node cannot serve the stream's writes and consumer groups (nullopt = it leads).
  std::optional<Error> stream_refusal(const std::string& stream) const;
  // All or nothing, across the partitions of one leader. Any replica takes it: with several
  // leaders, each gets its part of the batch, and `admit` is not asked. `admit`: see raft::Group::propose; with it, a
  // message whose id is still in flight is refused instead of waiting for the outcome
  // (waiting would let later messages overtake it). `forward`: sent to the leader when this node is not it.
  void publish_stream(const std::string& stream, std::vector<Message> ms, std::optional<std::uint32_t> partition, StreamDone done,
                      std::function<bool()> admit = {}, bool forward = false);
  void commit_offset(const std::string& group, const std::string& stream, std::uint32_t partition, std::uint64_t offset,
                     std::uint64_t generation, const std::string& member, Done done);
  // Removes everything below `upto`, on every replica.
  void truncate_stream(const std::string& stream, std::uint32_t partition, std::uint64_t upto, Done done);
  // A consumer group is coordinated by the node leading its replicated streams.
  std::optional<Error> group_refusal(const std::vector<std::string>& streams) const;

  // -------- requests between services of the replicas (over the replication links)
  using Request = std::function<void(std::string request, std::function<void(std::string)> reply)>;  // on a transport thread: must not block
  enum class Service : std::uint8_t { kafka, transactions };
  void set_request_handler(Request h, Service s = Service::kafka);
  // `cb` gets the answer, or nullopt when none came in time (the request may have been
  // carried out). It runs once, on any thread.
  void ask(std::uint64_t replica, std::string request, std::chrono::milliseconds timeout, std::function<void(std::optional<std::string>)> cb,
           Service s = Service::kafka);

  // -------- transactions (node/transactions.cpp): the messages of committed transactions
  // for one queue, or for the partitions of one leader of a stream. They must come in the
  // order of the transaction log: whatever is not above the mark that the destination
  // keeps has been applied, is skipped by every replica, and is answered with kTxnApplied.
  // `log`: group of the log stream (another one if it was ever created again).
  static constexpr std::uint64_t kTxnApplied = ~0ull;
  struct TxnTarget {
    bool queue = false;
    std::string name;
    std::uint32_t group = 0;  // streams: partition % leaders
    auto operator<=>(const TxnTarget&) const = default;
  };
  struct TxnPiece {
    std::uint64_t txn = 0;
    std::uint32_t partition = 0;
    Message msg;
  };
  void apply_transactions(const TxnTarget& to, std::uint64_t log, std::uint64_t upto, std::vector<TxnPiece> pieces, StreamDone done);
  std::uint64_t stream_group(const std::string& stream) const;

  // -------- copies of another cluster's streams (node/mirror.hpp, StreamConfig::mirror).
  // Every group of the stream remembers the last promotion: what a link still had on its way
  // then is skipped by all copies alike.
  struct MirrorBatch {
    std::uint32_t partition = 0;
    std::uint64_t epoch = 0;
    std::uint64_t from = 0, to = 0;  // where the copy must end now, and where it ends afterwards
    std::vector<Message> ms;         // with their offsets, ascending, in [from, to)
  };
  // On the node that leads the stream; the leader of the partition gets it from there.
  // conflict: nothing was stored, the copy ends elsewhere or was promoted.
  void mirror_append(const std::string& stream, MirrorBatch b, Done done);
  // The position of a group, copied from the source; refused once the stream is not the copy of
  // `link` any more, so that it never replaces what a group commits after a promotion.
  void mirror_offset(const std::string& link, const std::string& group, const std::string& stream, std::uint32_t partition, std::uint64_t offset, Done done);
  Result<void> mirror_config(const StreamConfig& cfg);  // on the node that leads it; blocks
  Result<void> promote_stream(const std::string& stream);  // on any node; blocks; may be repeated
  // Links that the cluster runs, on every node: a null configuration removes one. On the
  // metadata leader; blocks.
  Result<void> put_link(const std::string& name, const boost::json::value& link);
  std::map<std::string, boost::json::object> links() const;
  // Streams that only the server writes.
  static constexpr std::string_view kTransactionsStream = "__transactions";
  static bool internal(std::string_view stream) {
    return stream == kTransactionsStream || stream == "__kafka_transactions" || stream == "__kafka_offsets";
  }
  boost::json::object status() const;
  // Raft entries the slowest live follower is behind, over the groups this node leads.
  std::uint64_t max_follower_lag() const;

  struct Impl;

 private:
  std::shared_ptr<Impl> impl_;
};

}  // namespace rstratix
