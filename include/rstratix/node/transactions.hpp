#pragma once
// Broker::publish_txn on a cluster: one atomic publish to several replicated streams and
// queues.
//
// One replicated stream (Replication::kTransactionsStream) is the transaction log, and its
// leader is the coordinator. A transaction is one record there, with all its messages: once
// that record is committed the transaction is, whoever fails afterwards.
//
// The coordinator then hands the messages to their destinations, through the leaders of
// those, for each destination in the order of the log. Every destination keeps, as part of
// its replicated state, how far in the log it has got (Replication::apply_transactions). So
// a coordinator that takes over starts at the beginning of the log, and what the previous
// one had done is skipped. When every transaction up to a point has reached all its
// destinations, the log is cut off there.
//
// The answer comes when all messages are stored, with their offsets. There is no read
// isolation: a consumer may see the first of them before the last is stored.
#include <boost/json.hpp>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "rstratix/broker/broker.hpp"
#include "rstratix/node/replication.hpp"

namespace rstratix {

class ReplicatedTransactions {
 public:
  using Acks = Result<std::vector<Broker::TxnAck>>;
  using Done = std::function<void(Acks)>;
  // Both must outlive this object.
  ReplicatedTransactions(Broker& b, Replication& r);
  ~ReplicatedTransactions();
  void stop();

  // On any replica. `done` runs once, on any thread. All destinations must be replicated.
  void publish(std::vector<Broker::TxnItem> items, Done done);
  // For the messages of exchanges. One with a single destination that this node leads needs no
  // transaction and goes straight to it, unless it could overtake an earlier one on its way
  // through the log, or has an id (the log recognises repeats that are still in flight).
  void publish_routed(std::vector<Broker::TxnItem> items, Done done);
  boost::json::object stats() const;

 private:
  using Clock = std::chrono::steady_clock;
  using Reply = std::function<void(Result<std::string>)>;  // the answer as it goes over the wire
  struct Open {  // committed, not yet stored everywhere
    std::size_t left = 0, bytes = 0;
    std::vector<Broker::TxnAck> acks;
  };
  struct Part {  // of one transaction, for one destination
    std::uint64_t txn = 0;
    std::vector<std::size_t> item;
    std::vector<Replication::TxnPiece> pieces;
    std::size_t bytes = 0;
  };
  struct Destination {
    std::deque<Part> waiting;
    bool busy = false;
    int failures = 0;
    Clock::time_point retry_at{}, missing_since{};
  };

  bool publish_direct(Broker::TxnItem& item, Done& done);  // false: both are untouched
  void publish_counted(std::vector<Broker::TxnItem> items, Done done);
  void run();
  bool lead();                 // reads the log and hands out work; false: nothing to do now
  bool read_log(Stream& s);
  bool hand_out();
  void cut_log(Stream& s);
  void forget(const std::string& why);
  void settled(const Replication::TxnTarget& to, std::uint64_t generation, std::size_t parts, Result<std::vector<PublishAck>> r);
  void finish_locked(std::uint64_t txn, std::vector<std::function<void()>>& after);
  void send(std::string record, Reply reply);    // to the coordinator, wherever it is
  void submit(std::string record, Reply reply);  // on the coordinator
  bool create_log();
  void later(std::function<void()> f);  // on the thread of this object

  Broker& b_;
  Replication& r_;
  mutable std::mutex mu_;
  std::condition_variable cv_;
  bool stopping_ = false, wake_ = false;
  std::vector<std::function<void()>> tasks_;

  bool leading_ = false;
  std::uint64_t generation_ = 0;  // of the state below: answers to an earlier one are ignored
  std::uint64_t log_ = 0, cursor_ = 0, cut_ = 0;
  std::size_t open_bytes_ = 0;
  std::map<std::uint64_t, Open> open_;
  std::map<Replication::TxnTarget, Destination> to_;
  std::map<std::uint64_t, Reply> replies_;                   // by log offset
  std::map<std::uint64_t, std::string> finished_;            // answers nobody has asked for yet
  Clock::time_point cut_at_{};
  std::uint64_t committed_ = 0;
  std::map<std::pair<bool, std::string>, std::size_t> routed_;  // messages of exchanges in the log, by destination
  std::thread thread_;
};

}  // namespace rstratix
