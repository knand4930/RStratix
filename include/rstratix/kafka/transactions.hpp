#pragma once
#include <cstdint>
#include <filesystem>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "rstratix/broker/broker.hpp"
#include "rstratix/kafka/protocol.hpp"
#include "rstratix/storage/meta_store.hpp"

namespace rstratix::kafka {

// The sequence number of a Kafka producer, as the message id that RStratix deduplicates
// on: "k<producer id>e<epoch>:<sequence>".
std::string producer_name(std::int64_t pid, std::int16_t epoch);
std::string sequence_id(std::int64_t pid, std::int16_t epoch, std::int64_t seq);
std::int64_t new_producer_id();

// Kafka transactions, for streams of this node.
//
// Records of an open transaction are kept in memory and are not in any partition until
// the commit, which writes all of them and the consumer offsets with one durable record
// in the broker's transaction log (Broker::publish_txn). So no consumer, whatever its
// isolation level, ever reads an uncommitted record, and an abort writes nothing. The
// price: a transaction is limited in size, and its records have no offset before the
// commit (the Produce answer says -1).
//
// A transactional id and its producer epoch are on disk before they are handed out: a
// producer that takes over the id fences the previous one, also across a restart. A
// transaction that was open when the broker stopped is gone, as if it had been aborted.
class Transactions {
 public:
  struct Limits {
    std::size_t max_bytes = 64 << 20;         // per transaction
    std::size_t max_total_bytes = 512 << 20;  // all open ones
    std::int32_t max_timeout_ms = 900'000;
  };
  Transactions(Broker& b, std::filesystem::path journal, Limits l);

  struct Ids {
    std::int16_t error = 0;
    std::int64_t pid = -1;
    std::int16_t epoch = -1;
  };
  Ids init(const std::string& tid, std::int32_t timeout_ms);  // blocks on the disk
  // Opens the transaction if needed (AddPartitionsToTxn, AddOffsetsToTxn).
  std::int16_t touch(const std::string& tid, std::int64_t pid, std::int16_t epoch);
  std::int16_t add_records(const std::string& tid, const std::string& topic, std::uint32_t partition, Batch batch);
  std::int16_t add_offsets(const std::string& tid, std::int64_t pid, std::int16_t epoch, std::vector<Broker::TxnOffset> offsets);
  std::int16_t end(const std::string& tid, std::int64_t pid, std::int16_t epoch, bool commit, std::string* why);  // blocks on the disk
  void tick();  // aborts transactions past their timeout and fences their producer
  std::size_t open_count() const;
  // A transaction that is still open may commit offsets of the group.
  bool offsets_pending(const std::string& group) const;

 private:
  struct Txn {
    std::int64_t pid = -1;
    std::int16_t epoch = -1;
    std::int32_t timeout_ms = 60'000;
    bool open = false, ending = false;
    std::optional<bool> last_end;  // how the previous transaction of this epoch ended
    std::int64_t since = 0;
    std::vector<Broker::TxnItem> items;
    std::vector<Broker::TxnOffset> offsets;
    std::size_t bytes = 0;
    std::map<std::pair<std::string, std::uint32_t>, std::int64_t> next_seq;  // of this epoch
  };
  std::int16_t check(Txn* t, std::int64_t pid, std::int16_t epoch) const;
  Txn* find(const std::string& tid);
  void clear(Txn& t);
  void bump(Txn& t);
  void persist(const std::string& tid, const Txn& t);

  Broker& broker_;
  Limits lim_;
  mutable std::mutex mu_;
  std::map<std::string, Txn> txns_;
  std::size_t total_ = 0;
  storage::MetaStore journal_;
};

}  // namespace rstratix::kafka
