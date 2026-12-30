#pragma once
#include <span>
#include <boost/json.hpp>
#include <filesystem>
#include <functional>
#include <atomic>
#include <condition_variable>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <stop_token>
#include <string>
#include <unordered_map>
#include <vector>

#include "rstratix/common/admission.hpp"
#include "rstratix/storage/sync.hpp"
#include "rstratix/broker/adaptive_window.hpp"
#include "rstratix/broker/dedup.hpp"
#include "rstratix/broker/meter.hpp"
#include "rstratix/broker/errors.hpp"
#include "rstratix/broker/schema.hpp"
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
  // lazy only: messages indexed in memory; the rest wait on disk and are read in as the
  // window drains, so memory stays flat however deep the queue gets (0 = index all).
  // Priorities and per-message TTL apply within the window.
  std::uint64_t memory_window = 100'000;
  // Copies kept by Raft (1 = this node only). >1 needs replication enabled on the node;
  // all replicas of the cluster hold the queue, and the Raft leader serves it.
  std::uint32_t replicas = 1;
  std::string schema_subject;  // validate every job against this registry subject
  // Sharding: the queue is N independent queues ("<name>#1".."#N-1" besides "<name>"),
  // each with its own lock and store, for parallel throughput. Order holds per shard (per
  // key / message id); delivery tags carry the shard (low kShardBits bits). 1 = unsharded.
  std::uint32_t shards = 1;
  std::string shard_of;  // internal: the queue this shard belongs to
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
  std::int64_t ack_wait_ms = 30'000;  // visibility timeout: redeliver if not acked in time; 0 = never
  std::int64_t max_lease_ms = 0;      // renewals (in_progress) never extend a lease past this; 0 = no cap
  std::int64_t consumer_timeout_ms = 0;  // a consumer holding jobs without acting this long is released; 0 = off
  // Byte budget per consumer: no further jobs while its unacknowledged jobs hold this many
  // payload bytes (one job always fits). Keeps large jobs from overrunning the connection's
  // outbound buffer (max_pending_bytes, 64 MiB). 0 = count-based prefetch only.
  std::uint64_t prefetch_bytes = 16ull << 20;
  // Adaptive prefetch: how long a delivered job may wait in its consumer before the
  // consumer starts on it. The jobs in flight then follow what each consumer really
  // completes, between 1 and its prefetch, so a slow consumer does not sit on jobs that
  // others could do. 0 = the prefetch is used as it is.
  std::uint32_t prefetch_target_ms = 0;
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
  std::shared_ptr<const Message> shared;  // the message (shared with the queue: no copy per delivery)
  const Message& message() const {
    static const Message empty;
    return shared ? *shared : empty;
  }
};
using DeliverFn = std::function<void(Delivery)>;  // must not block

inline constexpr unsigned kShardBits = 6;  // up to 64 shards
inline std::uint64_t shard_tag(std::uint32_t shard, std::uint64_t seq) { return seq << kShardBits | shard; }
inline std::uint32_t tag_shard(std::uint64_t tag) { return static_cast<std::uint32_t>(tag & ((1u << kShardBits) - 1)); }
inline std::uint64_t tag_seq(std::uint64_t tag) { return tag >> kShardBits; }

class Queue {
 public:
  // What became of a dead letter that was handed over: stored (or dropped for good), waiting
  // (dead_letter_done(id) follows, on any thread), or not possible now (tried again).
  enum class DeadResult : std::uint8_t { stored, waiting, retry };
  using DeadLetterFn = std::function<DeadResult(const QueueConfig&, Message, const std::string& reason, std::uint64_t id)>;

  static Result<std::unique_ptr<Queue>> open(QueueConfig cfg, const std::filesystem::path& dir,
                                             const storage::LogConfig& defaults);
  ~Queue();

  // A job with somewhere to go (dead_letter_queue or dead_letter_exchange) stays in this
  // queue, delivered to nobody, until it is stored there.
  void set_dead_letter(DeadLetterFn fn);
  void dead_letter_done(std::uint64_t id, bool stored);
  Result<std::uint64_t> publish(Message m);
  // Many messages under one lock, one store write, one dispatch; a result per message.
  std::vector<Result<std::uint64_t>> publish_batch(std::vector<Message> ms);
  // Push consumer with prefetch window (credit-based flow control). 0 = unlimited.
  // Returns 0 when the node's worker limit (max_workers) is reached.
  std::uint64_t add_consumer(std::uint64_t owner, std::uint32_t prefetch, DeliverFn fn);
  // Node-wide admission counters (tasks, workers); set once by the broker.
  void set_admission(std::shared_ptr<Admission> a);
  // Delivery rate and memory of the tenant owning this queue; null = none.
  void set_meter(std::shared_ptr<TenantMeter> m);
  bool remove_consumer(std::uint64_t consumer_id);
  void remove_owner(std::uint64_t owner);
  // Detaches every consumer and takes back every job in flight (this copy lost the leadership).
  void release_all();
  Result<void> set_prefetch(std::uint64_t consumer_id, std::uint32_t prefetch);
  // Per-consumer statistics, including consumers removed in the last 10 minutes
  // (state "disconnected"). State: active | busy | idle | failing | disconnected.
  boost::json::array consumers_info() const;
  // Oldest ready message age in ms (0 if empty) - backlog analysis.
  std::int64_t oldest_ready_age_ms() const;
  // Pull consumption (basic.get / JetStream pull fetch); deliveries must be acked.
  std::vector<Delivery> pull(std::uint64_t owner, std::size_t max);

  // Lease operations. `owner` is the connection holding the lease (0 = no check, for
  // internal and administrative callers): only the lease owner can settle or extend.
  Result<void> ack(std::uint64_t tag, bool multiple = false, std::uint64_t owner = 0);
  // Acks many tags with one ack-journal write; unknown/settled/foreign tags are skipped.
  std::size_t ack_batch(std::span<const std::uint64_t> tags, std::uint64_t owner = 0);
  // requeue=false dead-letters. delay_ms < 0 uses the backoff policy.
  Result<void> nack(std::uint64_t tag, bool requeue = true, std::int64_t delay_ms = -1, std::uint64_t owner = 0);
  Result<void> term(std::uint64_t tag, std::uint64_t owner = 0);         // drop without redelivery
  Result<void> in_progress(std::uint64_t tag, std::uint64_t owner = 0);  // renew the lease (heartbeat)
  // Lease check without settling (replicated queues settle through Raft).
  Result<void> check_lease(std::uint64_t tag, std::uint64_t owner) const;
  // The deliveries an ack of `tag` with multiple=true covers: `tag` and every earlier one
  // in flight to the same consumer on the same connection (as ack() settles locally).
  std::vector<std::uint64_t> ack_range(std::uint64_t tag) const;

  // Cancellation. A pending job is removed; a job in flight is settled at once and its
  // worker learns it on its next renewal, ack or nack ("job cancelled"). Exactly one of
  // cancel and ack wins (both under the queue lock).
  enum class CancelOutcome : std::uint8_t { pending = 0, in_flight = 1, not_found = 2 };
  CancelOutcome cancel(std::uint64_t seq);
  // Pause / resume one consumer (no new deliveries while paused; leases continue).
  // Returns the consumer's jobs in flight (graceful drain: pause, wait for 0, cancel).
  Result<std::uint32_t> set_paused(std::uint64_t consumer_id, bool paused, std::uint64_t owner = 0);
  bool owns_consumer(std::uint64_t consumer_id, std::uint64_t owner) const;

  void tick(std::int64_t now);
  std::size_t purge();
  void compact();
  void flush();
  // For a backup: first which jobs are done, later (not under the same lock) the jobs.
  void capture_settled(storage::Capture& c) const;
  std::size_t rewrite_segments(const std::function<void(std::size_t)>& pace, std::stop_token st = {});  // as Stream::rewrite_segments
  void capture_messages(storage::Capture& c) const;
  void destroy();

  bool idle_expired(std::int64_t now) const;
  bool auto_delete_due() const;
  QueueConfig config() const;  // a copy taken under the queue lock: not for hot paths
  // Fixed at creation (update() refuses to change them): read without the queue lock.
  std::uint32_t shard_count() const { return shards_; }
  const std::string& name() const { return name_; }
  Result<void> update(const QueueConfig& next);
  Result<void> check_update(const QueueConfig& next) const;  // whether update() would take it
  boost::json::object info() const;
  std::size_t depth() const;  // ready + delayed

  // -------- replication (Raft-replicated queues; see node/replication.hpp)
  // Every node applies the same publish/settle sequence to its own copy, so sequence
  // numbers agree everywhere. Plain publish()/publish_batch() are refused on a replicated
  // queue; the leader runs prepare_replicated() and proposes, and every node then runs
  // apply_publish(). Removals decided locally (expiry, dead-lettering, drop) are reported
  // to `on_removed` so the leader can replicate them.
  using RemovedFn = std::function<void(std::vector<std::uint64_t>)>;
  struct Retry {
    std::uint64_t seq = 0;
    std::uint32_t deliveries = 0;
    std::int64_t deliver_at = 0;  // 0 = ready now
  };
  using RetryFn = std::function<void(std::vector<Retry>)>;
  // on_retry: requeues decided here (nack, ack timeout), so retry counts and delays
  // survive a failover.
  // leads: whether this copy may decide such removals now (called under the queue lock).
  // Without it the copy only applies what it is told.
  void set_replicated(RemovedFn on_removed, RetryFn on_retry = {}, std::function<bool()> leads = {});
  void set_schema_registry(std::shared_ptr<const SchemaRegistry> r) { schemas_ = std::move(r); }
  void apply_retry(const Retry& r);
  // Emptying a replicated queue. The leader's plan names what stays: jobs being worked on
  // and dead letters on their way. Until end_purge() nothing is handed out here, so that no
  // worker gets a job which the entry then removes. Every copy applies the same plan.
  struct Purge {
    std::uint64_t upto = 0;           // everything below, except ...
    std::vector<std::uint64_t> keep;  // ... these, ascending
  };
  Purge begin_purge();
  void end_purge();
  std::size_t apply_purge(const Purge& p);  // how many jobs this copy removed
  bool replicated() const;
  // Leader-side checks before proposing: dedup, max_length/max_length_bytes, TTL and
  // timestamp stamping. Returns, per message, -1 = accepted (to propose), or the result
  // to reply with (a duplicate's original sequence, or an error).
  // `committed`: messages of a transaction that has been decided; limits no longer count.
  std::vector<std::optional<Result<std::uint64_t>>> prepare_replicated(std::vector<Message>& ms, bool committed = false);
  // Stores every message unconditionally; returns the first sequence assigned.
  // at: where the payloads are already (storage::Log::write_block); empty = nowhere.
  std::uint64_t apply_publish(std::vector<Message> ms, std::span<const storage::PayloadAt> at = {});
  storage::PartitionStore* store() const { return store_.get(); }
  // Settles (removes) sequences in any state; unknown ones are ignored.
  void apply_settle(std::span<const std::uint64_t> seqs);
  std::uint64_t next_seq() const;
  // Raw stored messages from `from` (settled ones included); transaction recovery.
  std::vector<Message> read_stored(std::uint64_t from, std::size_t max) const;
  // Snapshot image: next sequence and every unsettled message (sequence order).
  std::pair<std::uint64_t, std::vector<Message>> export_state() const;
  // Replaces this copy's content with an image: keeps what matches, settles what the
  // image no longer has, appends what is missing (settled gaps as tombstones).
  void import_state(std::uint64_t next_seq, std::vector<Message> unsettled);

  // Chunked state transfer (replica resynchronisation without building the whole image).
  // A chunk describes [from, to): every unsettled sequence in it with its retry count;
  // payloads only for sequences >= have_until (the receiver stores the rest already).
  struct ChunkItem {
    std::uint64_t seq = 0;
    std::uint32_t deliveries = 0;
    std::optional<Message> msg;
  };
  struct Chunk {
    std::uint64_t to = 0;
    std::vector<ChunkItem> items;
  };
  Chunk export_range(std::uint64_t from, std::uint64_t until, std::uint64_t have_until, std::size_t max_bytes,
                     std::size_t max_items) const;
  // Applies a chunk: settles what the chunk does not list, records retry counts, appends
  // what is missing (requires from <= next_seq()).
  void import_range(std::uint64_t from, std::uint64_t to, std::vector<ChunkItem> items);
  std::uint64_t first_seq() const;  // lowest stored sequence (everything below is settled)

 private:
  enum class State : std::uint8_t { none, ready, delayed, inflight, dead };
  struct Entry {
    std::uint64_t seq = 0;
    std::uint8_t prio = 0;
    State state = State::none;
    std::uint32_t deliveries = 0;
    std::int64_t expires_at = 0;
    std::size_t bytes = 0;
    std::size_t memory = 0;            // what the entry holds in memory (approximately)
    std::uint64_t consumer = 0, owner = 0;
    std::int64_t delivered_at_us = 0;  // monotonic, for processing-time metrics
    std::int64_t lease_start = 0;      // wall ms of the current delivery (max_lease_ms)
    std::int64_t lease_deadline = 0;   // ack deadline while in flight (0 = none)
    std::int64_t enqueued_at = 0;      // wall ms, for backlog age
    std::multimap<std::int64_t, std::uint64_t>::iterator timer;
    std::shared_ptr<Message> msg;  // null when lazily stored
  };
  struct Consumer {
    std::uint64_t id, owner;
    std::uint32_t prefetch, in_flight = 0;
    std::shared_ptr<const DeliverFn> fn;  // shared: a delivery copies a pointer, not the function
    std::int64_t created_at = 0, last_delivery_at = 0, last_ack_at = 0, removed_at = 0;
    std::uint64_t delivered = 0, acked = 0, nacked = 0, timeouts = 0;
    bool paused = false;
    std::uint64_t in_flight_bytes = 0;  // payload bytes of unacknowledged jobs (prefetch_bytes)
    AdaptiveWindow window;              // prefetch_target_ms
  };
  std::uint32_t credit_locked(const Consumer& c) const;  // jobs it may hold (0 = no limit)
  Consumer* consumer_locked(std::uint64_t id);
  struct AckClock;  // one reading of the clocks for a batch of acknowledgements
  void credit_ack_locked(const Entry& e, bool ok, bool timeout, AckClock& at);
  void credit_ack_locked(const Entry& e, bool ok, bool timeout);
  struct Effects {
    std::vector<std::pair<std::shared_ptr<const DeliverFn>, Delivery>> deliveries;
    std::vector<std::pair<Message, std::string>> dead;
    std::vector<std::shared_ptr<const Message>> settled;  // freed after the lock is released
  };

  Queue() = default;
  void recover();
  void run_effects(Effects& fx);
  void report_removals();
  void deliver(Effects& fx);
  void dead_locked(Entry& e, Effects& fx, const char* reason);
  Message dead_message_locked(const Entry& e, const char* reason) const;
  // The queues whose dead letters this thread is handing over right now. An answer that comes
  // before the call returns is only noted then: sending the next ones from inside it would
  // nest once per message.
  struct Sending {
    const Queue* q;
    Effects* fx;
    Sending* outer;
  };
  static thread_local Sending* sending_;
  bool send_dead(Effects& fx);
  void settle_dead(std::span<const std::uint64_t> stored, std::span<const std::uint64_t> failed, Effects& fx);
  Result<void> check_update_locked(const QueueConfig& next) const;
  std::uint64_t skip_backlog_locked(std::uint64_t from, std::uint64_t to);
  bool decides_locked() const { return !replicated_ || (leads_ && leads_()); }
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
  void journal_range_locked(std::uint64_t from, std::uint64_t to);  // [from, to) settled
  static std::string range_record(std::uint64_t from, std::uint64_t to);
  Entry& index_locked(Message& m, std::size_t bytes, std::int64_t enqueued_at, std::int64_t now) { return index_locked(m, nullptr, bytes, enqueued_at, now); }
  // `made`: `m` in the shared form the queue keeps, when the caller has made it already.
  Entry& index_locked(Message& m, std::shared_ptr<Message> made, std::size_t bytes, std::int64_t enqueued_at, std::int64_t now);
  void refill_locked(std::int64_t now);
  bool windowed() const { return store_ && cfg_.lazy && cfg_.memory_window; }
  std::uint64_t window_limit() const { return windowed() ? cfg_.memory_window : ~0ull; }
  void journal_retry_locked(const Entry& e, std::int64_t deliver_at);
  void journal_append_locked(std::string_view rec);
  static std::string retry_record(std::uint64_t seq, std::uint32_t deliveries, std::int64_t deliver_at);
  static constexpr std::uint64_t kRetryBit = 1ull << 63;
  static constexpr std::uint64_t kFloorBits = 3ull << 62;  // both top bits: compaction floor
  static constexpr std::uint64_t kRangeBit = 1ull << 62;   // bit 62 only: settled range
  static constexpr std::size_t kRangeRecord = 20;
  static constexpr std::size_t kRetryRecord = 24;
  void open_ack_journal();
  void touch() { last_activity_ = now_ms_cached(); }
  static std::int64_t now_ms_cached();

  QueueConfig cfg_;
  std::string name_;
  std::uint32_t shards_ = 1;
  std::filesystem::path dir_;
  storage::LogConfig defaults_;
  std::unique_ptr<storage::PartitionStore> store_;  // null for transient queues
  int ack_fd_ = -1;
  std::shared_ptr<storage::SyncHandle> ack_sync_;
  std::shared_ptr<Admission> adm_;
  std::shared_ptr<TenantMeter> meter_;
  std::uint64_t memory_ = 0;  // sum of Entry::memory
  bool journal_batch_ = false;  // ack_batch: journal records collected, written once
  std::string journal_buf_;
  std::vector<std::uint64_t> journal_seqs_;  // removals of the batch
  std::uint64_t ack_pos_ = 0, ack_zeroed_ = 0;  // end of the journal's records; end of the zeros after them
  void flush_journal_locked();
  void journal_write_locked(std::string_view rec);
  void trim_journal();
  static std::string remove_record(std::uint64_t seq);
  double proc_avg_us_ = 0;  // delivery-to-ack moving average
  std::uint64_t proc_samples_ = 0;  // group commit for the ack journal
  bool ack_dirty_ = false;
  std::int64_t last_ack_sync_ = 0;
  std::unique_ptr<BackoffPolicy> backoff_;
  std::unique_ptr<DispatchPolicy> dispatcher_;
  DedupWindow dedup_{0};
  DeadLetterFn dead_letter_;
  // Jobs on their way to the dead-letter target, and those of them not handed over yet.
  // Messages that never were in the queue, or had to make room, wait in loose_ instead.
  struct Dead {
    const char* reason;
    bool sent = false;
  };
  struct Loose {
    Message msg;
    std::string reason;
    std::int64_t retry_at = 0;  // 0 = handed over
  };
  static constexpr std::uint64_t kLoose = 1ull << 63;
  static constexpr std::size_t kDeadWindow = 1'000;  // handed over at once
  std::unordered_map<std::uint64_t, Dead> dead_;
  std::deque<std::uint64_t> dead_unsent_;
  std::size_t dead_sent_ = 0;
  std::map<std::uint64_t, Loose> loose_;
  std::uint64_t loose_next_ = 0;
  std::atomic<bool> dead_work_{false};
  std::function<bool()> leads_;
  RemovedFn on_removed_;
  std::shared_ptr<const SchemaRegistry> schemas_;
  RetryFn on_retry_;
  std::vector<Retry> retries_out_;
  std::atomic<bool> replicated_{false};
  std::vector<std::uint64_t> removed_out_;  // reported to on_removed_ after the lock
  std::set<std::uint64_t> cancelled_;       // in-flight jobs cancelled (worker feedback), bounded
  std::deque<std::uint64_t> cancelled_order_;
  std::uint64_t cancelled_n_ = 0;
  int purging_ = 0;  // begin_purge() without its end_purge(): nothing is handed out
  Result<Entry*> lease_locked(std::uint64_t tag, std::uint64_t owner);

  mutable std::mutex mu_;
  std::unordered_map<std::uint64_t, Entry> entries_;
  std::map<std::uint8_t, std::set<std::uint64_t>, std::greater<>> ready_;
  std::multimap<std::int64_t, std::uint64_t> timers_;  // delayed deliver_at, and capped lease deadlines
  // Ack deadlines in time order (now + ack_wait only grows): no tree node per delivery.
  // Entries of settled or renewed leases are skipped lazily; compacted when it outgrows
  // the deliveries in flight.
  std::deque<std::pair<std::int64_t, std::uint64_t>> leases_;
  // Publishes appending to the store outside the queue lock (plain durable queues): the
  // queue lock is released during the disk write, so consumers keep running.
  bool rewriting_ = false;                // rewrite_segments() uses store_ without the lock
  std::atomic<bool> destroying_{false};
  std::uint64_t publishing_ = 0, pending_pub_n_ = 0, pending_pub_bytes_ = 0;
  std::condition_variable_any pub_cv_;
  void arm_lease_locked(Entry& e, std::int64_t deadline);
  std::vector<Consumer> consumers_;
  std::deque<Consumer> removed_consumers_;
  std::map<std::string, std::uint64_t> dead_reasons_;
  std::uint64_t next_seq_ = 0, next_consumer_ = 1;
  // Disk backlog (windowed lazy queues): store offsets >= read_pos_ are not indexed in
  // memory; backlog_n_ of them are unsettled. Below read_pos_, every offset is either in
  // entries_ or settled. skip_/skip_ranges_/pending_retry_ carry journal state for
  // backlog offsets found at recovery.
  std::uint64_t read_pos_ = 0, backlog_n_ = 0, backlog_bytes_ = 0;
  std::set<std::uint64_t> skip_;
  std::map<std::uint64_t, std::uint64_t> skip_ranges_;
  std::unordered_map<std::uint64_t, std::pair<std::uint32_t, std::int64_t>> pending_retry_;
  // Lazy read-ahead: payloads read with the one requested, waiting to be delivered.
  static constexpr std::size_t kReadahead = 256;
  mutable std::unordered_map<std::uint64_t, std::shared_ptr<const Message>> readahead_;
  std::size_t ready_n_ = 0, delayed_n_ = 0, inflight_n_ = 0;
  std::uint64_t bytes_ = 0;
  bool had_consumer_ = false;
  std::int64_t last_activity_ = 0;
  // counters
  std::uint64_t published_ = 0, delivered_ = 0, acked_ = 0, redelivered_ = 0, dead_lettered_ = 0,
                expired_ = 0, dropped_ = 0, duplicates_ = 0;
};

}  // namespace rstratix
