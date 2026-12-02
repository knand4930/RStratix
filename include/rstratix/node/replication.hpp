#pragma once
// Raft replication of queues across the cluster's replicas.
//
// Groups:
//   group 1 (metadata)  replicates which queues are replicated: queue.create / queue.delete.
//                       Every replica applies it by opening the queue locally and starting
//                       the queue's own group.
//   one group per queue replicates its data: publish batches and settlements (acks,
//                       terms, expiries, dead-lettering). Every replica applies them to its
//                       own durable copy in the same order, so sequence numbers (delivery
//                       tags) agree on every node.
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
#include <boost/json.hpp>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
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
  std::string dir;
  int tick_ms = 100;
  int election_ticks = 10;
  bool fsync = true;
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
  void stop();

  using Done = std::function<void(Result<void>)>;
  using PublishDone = std::function<void(std::vector<Result<std::uint64_t>>)>;

  bool is_replicated(const std::string& queue) const;
  // Leader of a replicated queue: is it this node, and where clients reach the leader.
  struct Leader {
    bool local = false;
    std::uint64_t id = 0;
    std::string address;  // client address, empty when unknown
  };
  Leader leader(const std::string& queue) const;
  Error not_leader(const std::string& queue) const;

  void create_queue(QueueConfig cfg, Done done);  // through the metadata group
  void delete_queue(const std::string& name, Done done);
  void publish(const std::string& queue, std::vector<Message> ms, PublishDone done);
  // Replicates settlements already applied on the leader (acks); done once committed.
  void settle(const std::string& queue, std::vector<std::uint64_t> seqs, Done done);

  boost::json::object status() const;

  struct Impl;

 private:
  std::shared_ptr<Impl> impl_;
};

}  // namespace rstratix
