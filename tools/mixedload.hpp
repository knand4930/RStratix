// The other half of the cluster soak (rstratix-chaostest --scenario mixed): streams with
// several leaders and tiered storage, transactions, exactly-once processing over the Kafka
// protocol, and the cache, all at once, while the caller kills nodes.
//
// Every series carries consecutive numbers, so a loss is a gap and a message stored twice is
// a repeat. The checks run all the time and need the same memory after a day as after a minute.
#pragma once
#include <atomic>
#include <boost/json.hpp>
#include <memory>
#include <string>
#include <vector>

namespace rstratix::tools {

struct MixOptions {
  struct Node {
    std::string host;
    int client_port = 0, kafka_port = 0;
  };
  std::vector<Node> nodes;
  std::string token, stamp;  // stamp: part of every name, so that runs do not meet
  bool tiered = false;       // the nodes have a tier_dir
  int rate = 200;            // stream messages per second and partition
  std::uint64_t segment_bytes = 64 << 20, tier_after_bytes = 128 << 20, retention_bytes = 1ull << 30;  // per partition
  int reread_minutes = 60;   // how often everything stored is read again from its beginning
};

class MixedLoad {
 public:
  explicit MixedLoad(MixOptions o);
  ~MixedLoad();
  // Creates the streams, queues and topics; "" or what went wrong.
  std::string setup();
  void start();
  boost::json::object counts();  // totals so far, cheap
  // Stops writing, waits until every reader has caught up, reads everything stored once more.
  // Returns what is wrong; empty = every check passed.
  std::vector<std::string> finish(boost::json::object& result);

 private:
  struct Impl;
  std::unique_ptr<Impl> p_;
};

}  // namespace rstratix::tools
