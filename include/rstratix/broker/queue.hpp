#pragma once
#include <span>
#include <boost/json.hpp>
#include <filesystem>
#include <functional>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <unordered_map>
#include <vector>

#include "rstratix/common/admission.hpp"
#include "rstratix/storage/sync.hpp"
#include "rstratix/broker/dedup.hpp"
#include "rstratix/broker/errors.hpp"
#include "rstratix/broker/strategies.hpp"
#include "rstratix/storage/partition_store.hpp"

namespace rstratix {

enum class Overflow { drop_head, reject_publish, reject_publish_dlx };

// A work queue with individually acknowledged messages: RabbitMQ classic/quorum queue,
// JetStream work-queue stream + durable consumer, Pulsar shared subscription.
// Every limit is optional (0 = unlimited).
struct QueueConfig {
  std::string name;
  std::string description;
  bool durable = true;           // journal messages + acks to disk
  bool lazy = false;             // durable only: keep payloads on disk, not in memory
  bool auto_delete = false;      // delete when the last consumer goes away
  std::vector<std::string> subjects;  // also capture core publishes on these filters
  std::int64_t message_ttl_ms = 0;    // per-queue TTL (messages may carry their own)
  std::int64_t expires_ms = 0;        // delete queue after this long unused
  std::uint64_t max_length = 0;
  std::uint64_t max_length_bytes = 0;
  Overflow overflow = Overflow::drop_head;
  std::string dead_letter_queue;      // DLQ target queue, or
  std::string dead_letter_exchange;   // DLX + routing key (RabbitMQ style)
  std::string dead_letter_routing_key;
  std::uint32_t max_deliveries = 0;   // then dead-letter (JetStream max_deliver / delivery-limit)
  std::int64_t ack_wait_ms = 30'000;  // redeliver if not acked in time; 0 = never
  std::string backoff = "fixed";      // retry delay policy (registered BackoffPolicy)
  boost::json::object backoff_params;
  std::uint8_t max_priority = 0;      // 0 = FIFO, else priorities 0..max_priority
  std::string dispatch = "round_robin";  // registered DispatchPolicy
  boost::json::object dispatch_params;
  std::int64_t dedup_window_ms = 0;
  std::size_t dispatch_scan_limit = 1024;  // max skipped messages per dispatch pass
  std::size_t segment_bytes = 0;
  std::string fsync;

  boost::json::object to_json() const;
  static Result<QueueConfig> from_json(const boost::json::object& o);
};

struct Delivery {
  std::string queue;
  std::uint64_t tag = 0;           // delivery tag (unique per queue)
  std::uint64_t consumer = 0;
  std::uint32_t delivery_count = 0;
  bool redelivered = false;
  Message msg;                            // set when `shared` is null (e.g. lazy queues)
  std::shared_ptr<const Message> shared;  // the queue's in-memory message: no copy per delivery
  const Message& message() const { return shared ? *shared : msg; }
};
using DeliverFn = std::function<void(Delivery)>;  // must not block

class Queue {
 public:
  using DeadLetterFn = std::function<void(const QueueConfig&, Message, const std::string& reason)>;

  static Result<std::unique_ptr<Queue>> open(QueueConfig cfg, const std::filesystem::path& dir,
                                             const storage::LogConfig& defaults);
  ~Queue();

  void set_dead_letter(DeadLetterFn fn);
  Result<std::uint64_t> publish(Message m);
  // Many messages under one lock, one store write, one dispatch; a result per message.
  std::vector<Result<std::uint64_t>> publish_batch(std::vector<Message> ms);
  // Push consumer with prefetch window (credit-based flow control). 0 = unlimited.
  // Returns 0 when the node's worker limit (max_workers) is reached.
  std::uint64_t add_consumer(std::uint64_t owner, std::uint32_t prefetch, DeliverFn fn);
  // Node-wide admission counters (tasks, workers); set once by the broker.
  void set_admission(std::shared_ptr<Admission> a);
  bool remove_consumer(std::uint64_t consumer_id);
  void remove_owner(std::uint64_t owner);
  Result<void> set_prefetch(std::uint64_t consumer_id, std::uint32_t prefetch);
  // Per-consumer statistics, including consumers removed in the last 10 minutes
  // (state "disconnected"). State: active | busy | idle | failing | disconnected.
  boost::json::array consumers_info() const;
  // Oldest ready message age in ms (0 if empty) - backlog analysis.
  std::int64_t oldest_ready_age_ms() const;
  // Pull consumption (basic.get / JetStream pull fetch); deliveries must be acked.
  std::vector<Delivery> pull(std::uint64_t owner, std::size_t max);

  Result<void> ack(std::uint64_t tag, bool multiple = false);
  // Acks many tags with one ack-journal write; unknown/settled tags are skipped.
  std::size_t ack_batch(std::span<const std::uint64_t> tags);
  // requeue=false dead-letters. delay_ms < 0 uses the backoff policy.
  Result<void> nack(std::uint64_t tag, bool requeue = true, std::int64_t delay_ms = -1);
  Result<void> term(std::uint64_t tag);          // drop without redelivery
  Result<void> in_progress(std::uint64_t tag);   // reset ack deadline

  void tick(std::int64_t now);
  std::size_t purge();
  void compact();
  void flush();
  void destroy();

  bool idle_expired(std::int64_t now) const;
  bool auto_delete_due() const;
  QueueConfig config() const;
  Result<void> update(const QueueConfig& next);
  boost::json::object info() const;
  std::size_t depth() const;  // ready + delayed

 private:
  enum class State : std::uint8_t { none, ready, delayed, inflight };
  struct Entry {
    std::uint64_t seq = 0;
    std::uint8_t prio = 0;
    State state = State::none;
    std::uint32_t deliveries = 0;
    std::int64_t expires_at = 0;
    std::size_t bytes = 0;
    std::uint64_t consumer = 0, owner = 0;
    std::int64_t delivered_at_us = 0;  // monotonic, for processing-time metrics
    std::int64_t enqueued_at = 0;      // wall ms, for backlog age
    std::multimap<std::int64_t, std::uint64_t>::iterator timer;
    std::shared_ptr<Message> msg;  // null when lazily stored
  };
  struct Consumer {
    std::uint64_t id, owner;
    std::uint32_t prefetch, in_flight = 0;
    DeliverFn fn;
    std::int64_t created_at = 0, last_delivery_at = 0, last_ack_at = 0, removed_at = 0;
    std::uint64_t delivered = 0, acked = 0, nacked = 0, timeouts = 0;
  };
  Consumer* consumer_locked(std::uint64_t id);
  void credit_ack_locked(const Entry& e, bool ok, bool timeout);
  struct Effects {
    std::vector<std::pair<DeliverFn, Delivery>> deliveries;
    std::vector<std::pair<Message, std::string>> dead;
  };

  Queue() = default;
  void recover();
  void run_effects(Effects& fx);
  void dispatch_locked(Effects& fx, std::int64_t now);
  void make_ready_locked(Entry& e);
  void make_delayed_locked(Entry& e, std::int64_t at);
  void clear_state_locked(Entry& e);
  void remove_locked(std::uint64_t seq, Effects* fx, const char* reason);
  void requeue_locked(Entry& e, Effects& fx, std::int64_t delay_ms, std::int64_t now);
  void release_consumer_slot_locked(Entry& e);
  Message load_locked(const Entry& e) const;
  std::shared_ptr<const Message> load_shared_locked(const Entry& e) const;
  void journal_remove_locked(std::uint64_t seq);
  void journal_retry_locked(const Entry& e, std::int64_t deliver_at);
  void journal_append_locked(std::string_view rec);
  static std::string retry_record(std::uint64_t seq, std::uint32_t deliveries, std::int64_t deliver_at);
  static constexpr std::uint64_t kRetryBit = 1ull << 63;
  static constexpr std::uint64_t kFloorBits = 3ull << 62;  // both top bits: compaction floor
  static constexpr std::size_t kRetryRecord = 24;
  void open_ack_journal();
  void touch() { last_activity_ = now_ms_cached(); }
  static std::int64_t now_ms_cached();

  QueueConfig cfg_;
  std::filesystem::path dir_;
  storage::LogConfig defaults_;
  std::unique_ptr<storage::PartitionStore> store_;  // null for transient queues
  int ack_fd_ = -1;
  std::shared_ptr<storage::SyncHandle> ack_sync_;
  std::shared_ptr<Admission> adm_;
  bool journal_batch_ = false;  // ack_batch: journal records collected, written once
  std::string journal_buf_;
  void flush_journal_locked();
  double proc_avg_us_ = 0;  // delivery-to-ack moving average
  std::uint64_t proc_samples_ = 0;  // group commit for the ack journal
  bool ack_dirty_ = false;
  std::int64_t last_ack_sync_ = 0;
  std::unique_ptr<BackoffPolicy> backoff_;
  std::unique_ptr<DispatchPolicy> dispatcher_;
  DedupWindow dedup_{0};
  DeadLetterFn dead_letter_;

  mutable std::mutex mu_;
  std::unordered_map<std::uint64_t, Entry> entries_;
  std::map<std::uint8_t, std::set<std::uint64_t>, std::greater<>> ready_;
  std::multimap<std::int64_t, std::uint64_t> timers_;  // delayed deliver_at / inflight deadline
  std::vector<Consumer> consumers_;
  std::deque<Consumer> removed_consumers_;
  std::map<std::string, std::uint64_t> dead_reasons_;
  std::uint64_t next_seq_ = 0, next_consumer_ = 1;
  std::size_t ready_n_ = 0, delayed_n_ = 0, inflight_n_ = 0;
  std::uint64_t bytes_ = 0;
  bool had_consumer_ = false;
  std::int64_t last_activity_ = 0;
  // counters
  std::uint64_t published_ = 0, delivered_ = 0, acked_ = 0, redelivered_ = 0, dead_lettered_ = 0,
                expired_ = 0, dropped_ = 0, duplicates_ = 0;
};

}  // namespace rstratix
