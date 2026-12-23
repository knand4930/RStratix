#pragma once
// Kafka transactions on a replicated cluster.
//
// One replicated stream (kTransactionsTopic) holds everything: producer epochs, the records
// and consumer offsets of open transactions, and the decisions. Its leader is the
// coordinator of all transactions. Records of an open transaction are only there, never in
// the partitions they are meant for, so no consumer can read them before the commit.
//
// The state is what a replay of that stream gives. A request is first checked against the
// state, then its record is written, and then the replay decides whether the record counts
// (`step`). Two requests that race, or a coordinator that was replaced without knowing it,
// therefore cannot disagree with the log: a record that lost is ignored by everyone.
//
//   init      a new producer epoch; ends an open transaction without a commit
//   data      records of one partition, with their sequence numbers
//   offsets   consumer offsets
//   commit    the decision. From here on the transaction will be applied, whoever fails
//   abort
//   finished  everything has reached its partition
//   state     a checkpoint, so that the stream can be cut off behind it
//
// After the decision the coordinator publishes the records to their partitions, through the
// leaders of those streams, then the offsets, and then writes `finished`. If it fails on the
// way the next coordinator does it again: the partitions recognise what they have by the
// producer's sequence numbers. That is why such streams need `producer_sequences`.
//
// A commit is answered when the records are readable. Partitions become readable one after
// the other. A producer cannot start its next transaction, and consumers of the group do not
// get offsets, until the previous transaction is finished.
#include <atomic>
#include <boost/asio.hpp>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include "rstratix/broker/broker.hpp"
#include "rstratix/kafka/protocol.hpp"
#include "rstratix/kafka/transactions.hpp"
#include "rstratix/node/replication.hpp"

namespace rstratix::kafka {

inline constexpr std::string_view kTransactionsTopic = "__kafka_transactions";

class ClusterTransactions : public std::enable_shared_from_this<ClusterTransactions> {
 public:
  template <class T>
  using awaitable = boost::asio::awaitable<T>;
  struct Hooks {
    std::function<Replication*()> replication;
    std::function<void()> create;  // makes the stream, on the node that may (blocks)
    // Offsets as records of the offsets stream.
    std::string offsets_topic;
    std::function<Message(const Broker::TxnOffset&)> offset_record;
  };
  struct Options {
    Transactions::Limits limits;
    std::uint64_t checkpoint_bytes = 64 << 20;  // of the stream, between two checkpoints
    std::int64_t expire_ms = 7 * 86'400'000ll;  // a transactional id nobody used
  };
  ClusterTransactions(boost::asio::io_context& io, Broker& b, Hooks h, Options o);

  // ---- on the coordinator; elsewhere not_coordinator
  awaitable<Transactions::Ids> init(std::string tid, std::int32_t timeout_ms);
  awaitable<std::int16_t> touch(std::string tid, std::int64_t pid, std::int16_t epoch);
  awaitable<std::int16_t> end(std::string tid, std::int64_t pid, std::int16_t epoch, bool commit);
  // Node id of the coordinator, 0 when there is none now. Creates the stream on first use.
  awaitable<std::uint64_t> coordinator();

  // ---- on any node: asks the coordinator
  awaitable<std::int16_t> add_records(std::string tid, std::string topic, std::uint32_t partition, Batch batch);
  awaitable<std::int16_t> add_offsets(std::string tid, std::int64_t pid, std::int16_t epoch, std::vector<Broker::TxnOffset> offsets);
  // none, or unstable_offset_commit while a transaction may still commit offsets of the group.
  awaitable<std::int16_t> group_settled(std::string group);

  // A request of another replica's gateway.
  void handle(std::string request, std::function<void(std::string)> reply);
  awaitable<void> tick();  // about once a second: timeouts, unfinished commits, checkpoints
  std::size_t open_count() const;

 private:
  enum class Op : std::uint8_t { init = 1, data, offsets, commit, abort, finished, state };
  struct Item {
    std::string topic;
    std::uint32_t partition = 0;
    std::vector<Message> messages;
  };
  struct Txn {
    std::int64_t pid = -1;
    std::int16_t epoch = -1;
    std::int32_t timeout_ms = 60'000;
    bool open = false, ending = false;
    std::int64_t since = 0, used = 0;  // first record of the transaction; last record at all
    std::uint64_t first = 0;           // stream offset of its first record
    std::vector<Item> items;
    std::vector<Broker::TxnOffset> offsets;
    std::size_t bytes = 0;
    std::map<std::pair<std::string, std::uint32_t>, std::int64_t> next_seq;  // of this epoch
    bool finishing = false;  // this node is applying it
  };
  struct Verdict {
    std::int16_t code = ec::none;
    bool noop = false;  // nothing to write: it has been done
  };
  // What a record means in the present state; with `at` it is applied.
  struct At {
    std::uint64_t offset;
    std::int64_t ts;
  };
  Verdict step(const std::string& tid, std::string_view record, const At* at);
  void replay_state(std::string_view record, std::uint64_t offset, std::int64_t ts);
  void clear(const std::string& tid, Txn& t);
  std::string state_record(std::uint64_t x, std::size_t index, std::size_t count, const std::vector<std::string>& tids) const;

  void forget();  // no longer the coordinator
  bool catch_up(Stream& s);
  awaitable<std::int16_t> lead();
  awaitable<std::int16_t> write(std::string tid, std::string record);
  awaitable<std::int16_t> publish(std::string topic, std::uint32_t partition, std::vector<Message> ms);
  awaitable<std::int16_t> deliver(std::string topic, std::uint32_t partition, std::vector<Message> ms);
  awaitable<bool> apply(std::string tid, std::int64_t pid, std::int16_t epoch);
  void finish(const std::string& tid);
  awaitable<void> checkpoint();
  awaitable<std::int16_t> ask(std::uint64_t node, std::string request, std::chrono::milliseconds timeout);
  awaitable<std::int16_t> at_coordinator(std::string request);
  awaitable<std::int16_t> serve(std::string request);
  std::int16_t settled(const std::string& group) const;

  boost::asio::io_context& io_;
  Broker& b_;
  Hooks h_;
  Options o_;
  mutable std::mutex mu_;
  std::map<std::string, Txn> txns_;
  std::set<std::string> live_;  // open or being applied
  std::size_t total_ = 0;
  std::uint64_t applied_ = 0;
  bool leading_ = false;
  std::map<std::uint64_t, std::int16_t> verdicts_;  // stream offset -> how the replay took it
  struct Building {  // a checkpoint being replayed
    std::uint64_t x = 0;
    std::size_t next = 0;
    std::set<std::string> tids;
    std::map<std::string, Txn> fresh;
  } building_;
  std::optional<std::uint64_t> checkpoint_;  // where the last one begins
  std::uint64_t since_checkpoint_ = 0;       // bytes replayed after it
  std::map<std::string, std::int64_t> missing_;  // topics not found when applying -> since when
  std::atomic<int> writing_{0};
  std::atomic<bool> frozen_{false};
};

}  // namespace rstratix::kafka
