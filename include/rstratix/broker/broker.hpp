#pragma once
#include <atomic>
#include <boost/json.hpp>
#include <condition_variable>
#include <functional>
#include <map>
#include <optional>
#include <memory>
#include <mutex>
#include <set>
#include <shared_mutex>
#include <string>
#include <thread>
#include <vector>

#include "rstratix/cache/cache.hpp"
#include "rstratix/cache/snapshot.hpp"
#include "rstratix/common/admission.hpp"
#include "rstratix/broker/connections.hpp"
#include "rstratix/broker/consumer_group.hpp"
#include "rstratix/broker/errors.hpp"
#include "rstratix/broker/exchange.hpp"
#include "rstratix/broker/pipeline.hpp"
#include "rstratix/broker/queue.hpp"
#include "rstratix/broker/schema.hpp"
#include "rstratix/broker/tenants.hpp"
#include "rstratix/broker/stream.hpp"
#include "rstratix/broker/subscription_index.hpp"
#include "rstratix/common/config.hpp"
#include "rstratix/storage/meta_store.hpp"
#include "rstratix/storage/sync.hpp"

namespace rstratix {

struct PublishResult {
  std::size_t subscribers = 0;              // core subscribers that received it
  std::vector<PublishAck> stream_acks;      // persisted copies
  std::vector<std::pair<std::string, std::uint64_t>> queued;  // (queue, seq)
  std::vector<Error> errors;                // per-destination failures
  bool routed() const { return subscribers || !stream_acks.empty() || !queued.empty(); }
};

// The broker engine: owns every resource and implements all messaging models on a
// single routing core. Transport layers (TCP, HTTP, WebSocket) are thin adapters.
// All public methods are thread-safe.
class Broker {
 public:
  explicit Broker(Config cfg);
  ~Broker();
  Broker(const Broker&) = delete;
  Broker& operator=(const Broker&) = delete;

  // Embedded mode: spawns its own scheduler + pipeline threads. The daemon instead runs
  // the same work as supervised services through the run_* entry points below.
  void start();
  void stop();   // flushes everything; idempotent

  void run_timers(std::int64_t now_ms);        // queue timers, interval fsync
  // retention, compaction, expiry, metadata; stream compaction is skipped under resource pressure
  void run_housekeeping(std::int64_t now_ms, bool compact_streams = true, bool move_segments = true);
  void move_segments(std::int64_t now_ms, std::stop_token st);  // tiered storage; can take long
  void rewrite_segments(std::stop_token st);  // that are not encrypted or compressed as they should be; can take long
  storage::Codec codec_for(const Stream& s);  // raises the storage format when it is the first that is compressed
  const storage::Crypt& crypt() const { return crypt_; }
  bool run_pipelines_once();                   // true if any pipeline made progress
  void wait_pipeline_work(std::chrono::milliseconds max, std::stop_token st = {});
  void wake_pipelines();

  // Extension for management operations handled outside the broker (replication):
  // returns a result to use instead, or nullopt to let the broker handle the request.
  // `who` is an auth::Principal.
  using AdminExtension = std::function<std::optional<Result<boost::json::value>>(const void* who, const boost::json::object& req)>;
  void set_admin_extension(AdminExtension fn);  // the "default" slot (replication)
  // Named extensions (several subsystems), tried in name order; null removes.
  void set_admin_extension(const std::string& name, AdminExtension fn);
  std::vector<AdminExtension> admin_extensions() const;

  // -------- core subject messaging (pub/sub, request/reply, queue groups)
  Result<PublishResult> publish(Message m);
  // Many subject publishes at once: each distinct subject is matched once, every stream
  // or queue capture is appended with one batched write, then subscribers get each
  // message. Per message: subscribers reached (or the error).
  std::vector<Result<std::uint32_t>> publish_batch(std::vector<Message> ms);
  std::uint64_t subscribe(SubscriptionPtr sub);
  bool unsubscribe(std::uint64_t id);
  bool has_responders(std::string_view subject) const;

  // -------- exchanges (AMQP-style routing). Exchange "" is the default direct
  // exchange that routes to the queue named by the routing key.
  Result<PublishResult> publish_exchange(const std::string& exchange, Message m);
  // The same when a replicated queue or stream is among the targets: those get the message
  // through the transaction log, all or none, whichever nodes lead them (a single one led by
  // this node: directly); then the targets of this node follow. False, with `m` untouched and without a call of `done`: there is none,
  // use publish_exchange(). `done` runs once, on any thread.
  using ExchangeDone = std::function<void(Result<PublishResult>)>;
  bool publish_exchange_replicated(const std::string& exchange, Message& m, ExchangeDone done);
  // The same for one replicated queue, on any node; false when the queue is not one.
  bool publish_queue_replicated(const std::string& queue, Message& m, ExchangeDone done);
  bool replicates() const;  // whether this node can reach replicated queues and streams
  // A node of a cluster does not know what the cluster shares until its replication runs and has
  // read the metadata log, and no longer while it stops. Until then it must not answer for
  // the cluster: what it stored alone would be lost. Nothing is missing on a node of its own.
  enum Part : unsigned { kTransactions = 1, kMetadata = 2, kRunning = 4 };
  void await_cluster() { cluster_missing_ = kTransactions | kMetadata; }  // before anything listens
  void cluster_part(Part p, bool there) { there ? cluster_missing_ &= ~static_cast<unsigned>(p) : cluster_missing_ |= p; }
  bool cluster_ready() const { return cluster_missing_ == 0; }
  static Error cluster_not_ready() { return {Errc::unavailable, "replication is starting or stopping on this node, nothing was stored; retry"}; }
  Result<void> declare_exchange(const ExchangeConfig& cfg);
  Result<void> delete_exchange(const std::string& name);
  Result<void> bind(const std::string& exchange, const Binding& b);
  // A change of tenants or schemas (tenant.create, .update, .delete, schema.register, .delete,
  // .config), the same for a node of its own and for a cluster that shares them. No permission
  // checks. The same request on the same definitions gives the same result (`at_ms`).
  static Result<boost::json::value> change_definitions(TenantStore& tenants, SchemaRegistry& schemas, const boost::json::object& req, std::int64_t at_ms);
  static bool changes_definitions(const std::string& op, const boost::json::object& req);
  // Shared exchanges: called with what the metadata group decided, on every node. An exchange
  // of this node with the same name is set aside, and comes back when the shared one goes.
  void put_shared_exchange(const ExchangeConfig& cfg, const std::vector<Binding>& bindings);  // all of its bindings
  void bind_shared(const std::string& exchange, const Binding& b, bool add);
  void drop_shared_exchange(const std::string& name);
  Result<void> unbind(const std::string& exchange, const Binding& b);
  std::shared_ptr<Exchange> exchange(const std::string& name) const;
  std::vector<std::shared_ptr<Exchange>> exchanges() const;

  // -------- streams
  Result<void> create_stream(const StreamConfig& cfg);
  // On a replicated stream these are refused unless they come from the stream's Raft
  // group (`replicated` = true), which runs them on every replica.
  Result<void> update_stream(const StreamConfig& cfg, bool replicated = false);
  Result<void> delete_stream(const std::string& name, bool replicated = false);
  Result<void> purge_stream(const std::string& name);
  // A copy of another cluster's stream (StreamConfig::mirror) that only this node has: new
  // settings from its source, and its promotion to an ordinary stream, on disk when this
  // returns; the new epoch. Copies on several nodes: Replication.
  Result<void> update_mirror(const StreamConfig& cfg);
  Result<std::uint64_t> promote_stream(const std::string& name);
  std::shared_ptr<Stream> stream(const std::string& name) const;
  std::vector<std::shared_ptr<Stream>> streams() const;
  Result<PublishAck> publish_stream(const std::string& stream, Message m, std::optional<std::uint32_t> partition);
  Result<std::vector<Message>> fetch(const std::string& stream, std::uint32_t partition, std::uint64_t offset,
                                     std::size_t max_msgs, std::size_t max_bytes) const;
  // Long-poll support: `fn` runs once when partition end > offset. Returns waiter id.
  std::uint64_t add_waiter(const std::string& stream, std::uint32_t partition, std::uint64_t offset,
                           std::function<void()> fn);
  void cancel_waiter(std::uint64_t id);

  // -------- transactions: one atomic publish to several streams and queues.
  // All-or-nothing: every destination and limit is checked before anything is written;
  // the whole transaction is then made durable in the transaction log (fdatasync), which
  // is the commit point, and applied. After a crash, recovery re-applies whatever part
  // of a committed transaction is missing (stored records carry a transaction tag that
  // clients never see), so a committed transaction is never half applied. Consumers may
  // observe its messages before all of them are written (no read isolation).
  // On a cluster, when the destinations are replicated, the transaction goes through a
  // replicated log instead (node/transactions.hpp). Local and replicated destinations
  // cannot be mixed.
  // Concurrent transactions share the log's fdatasync (group commit). Those writing to
  // the same queue run one after another; streams need no such lock.
  struct TxnItem {
    bool queue = false;  // false = stream
    std::string name;
    std::optional<std::uint32_t> partition;  // streams: explicit partition
    Message msg;
  };
  struct TxnAck {
    std::uint32_t partition = 0;
    std::uint64_t offset = 0;  // stream offset or queue sequence
    bool duplicate = false;
  };
  // Consumer-group offsets committed with the messages (consume, transform, produce as one
  // step): stored in the same log record, so recovery restores both or neither.
  struct TxnOffset {
    std::string group, stream;
    std::uint32_t partition = 0;
    std::uint64_t offset = 0;
  };
  Result<std::vector<TxnAck>> publish_txn(std::vector<TxnItem> items, std::vector<TxnOffset> offsets = {});
  using TxnDone = std::function<void(Result<std::vector<TxnAck>>)>;
  using TxnExtension = std::function<void(std::vector<TxnItem>, TxnDone)>;
  // `routed`: for a message that an exchange routes to replicated destinations.
  void set_txn_extension(TxnExtension fn, TxnExtension routed = nullptr);  // null removes
  // The one to call, without blocking, when a destination is replicated (null: none is).
  TxnExtension txn_extension_for(const std::vector<TxnItem>& items) const;
  std::uint64_t txn_recovered() const { return txn_recovered_; }

  // -------- schema registry (JSON Schema; streams/queues opt in with schema_subject)
  SchemaRegistry& schemas() { return *schemas_; }

  // -------- tenants (namespaces "<tenant>.", quotas, fairness)
  TenantStore& tenants() { return *tenants_; }
  void refresh_tenant_usage();  // every second from run_timers
  // Deletes every queue, stream and exchange in the tenant's namespace.
  // Those of this node: replicated ones belong to the cluster.
  std::size_t purge_tenant(const std::string& tenant);

  // -------- queues
  Result<void> create_queue(const QueueConfig& cfg);
  Result<void> update_queue(const QueueConfig& cfg);
  Result<void> delete_queue(const std::string& name);
  Result<std::size_t> purge_queue(const std::string& name);
  // A replicated queue or stream that goes on on other nodes: this node's copy is removed and an
  // empty one takes its place. Settings and bindings stay.
  Result<void> empty_copy(bool stream, const std::string& name);
  std::shared_ptr<Queue> queue(const std::string& name) const;
  // Every shard of a queue (just the queue when unsharded); empty when unknown.
  std::vector<std::shared_ptr<Queue>> shards(const std::string& name) const;
  // The shard a delivery tag belongs to, and the tag inside that shard.
  std::pair<std::shared_ptr<Queue>, std::uint64_t> shard_of_tag(const std::string& name, std::uint64_t tag) const;
  // Publishing into a queue object (sharding-aware): results are delivery-tag numbers.
  Result<std::uint64_t> queue_publish(const std::shared_ptr<Queue>& q, Message m);
  std::vector<Result<std::uint64_t>> queue_publish_batch(const std::shared_ptr<Queue>& q, std::vector<Message> ms);
  std::vector<std::shared_ptr<Queue>> queues() const;
  Result<std::uint64_t> publish_queue(const std::string& queue, Message m);
  // One request, many jobs: one lock, one store write, one dispatch; a result per message.
  std::vector<Result<std::uint64_t>> publish_queue_batch(const std::string& queue, std::vector<Message> ms);

  // -------- consumer groups & pipelines
  GroupCoordinator& groups() { return *groups_; }
  ConnectionRegistry& connections() { return connections_; }
  // Node-wide admission gates and counters (set by the resource manager).
  Admission& admission() { return *admission_; }
  // The cache engine (docs/CACHE.md); independent of streams and queues.
  cache::Cache& cache() { return *cache_; }
  cache::Snapshots& cache_snapshots() { return *snapshots_; }
  std::vector<SubscriptionPtr> subscriptions() const { return subs_.all(); }
  Result<void> create_pipeline(const PipelineConfig& cfg);
  Result<void> delete_pipeline(const std::string& name);
  boost::json::array pipelines() const;

  // -------- lifecycle of client connections
  std::uint64_t new_owner_id() { return next_owner_.fetch_add(1); }
  void on_disconnect(std::uint64_t owner);

  // -------- administration
  Config config() const;
  Result<void> set_config(const std::string& key, const std::string& value);
  boost::json::object overview() const;
  boost::json::object verify();  // CRC-verify every persistent log
  void compact_metadata();
  // A backup while the node runs. What says "done" is captured first (acknowledgements,
  // offsets of consumer groups), the messages after that, the transactions last. So a message
  // that was acknowledged because its result had been published elsewhere is never in the
  // backup without that result; one in between is delivered again, as after a crash.
  struct Captured {
    struct StreamPart {
      std::shared_ptr<Stream> s;
      std::uint32_t partitions = 0;
    };
    std::vector<StreamPart> streams;  // of this node alone, not the replicated ones
    std::vector<std::shared_ptr<Queue>> queues;
  };
  Captured capture_settled(storage::Capture& c);  // transactions stay in their log from here on
  void capture_messages(storage::Capture& c, const Captured& what);
  void release_capture();
  const std::string& node_id() const { return node_id_; }

 private:
  struct PipelineState {
    PipelineConfig cfg;
    std::vector<std::unique_ptr<StreamProcessor>> chain;
    std::map<std::uint32_t, std::uint64_t> positions;
    std::uint64_t processed = 0, emitted = 0;
    std::string last_error;
  };
  struct Waiter {
    std::uint64_t id;
    std::uint64_t offset;
    std::function<void()> fn;
  };

  void replay_metadata();
  void persist(const std::string& kind, boost::json::object v);
  storage::LogConfig log_defaults() const;
  Result<void> check_tier(const StreamConfig& cfg) const;
  Result<void> open_stream_locked(const StreamConfig& cfg);
  Result<void> change_stream(const std::shared_ptr<Stream>& s, const StreamConfig& cfg, bool checked);
  Result<void> open_queue_locked(const QueueConfig& cfg);
  void wire_queue(const std::shared_ptr<Queue>& q);
  void add_capture_locked(const std::string& target, const std::vector<std::string>& filters);
  void remove_capture_locked(const std::string& target);
  Queue::DeadResult dead_letter(const std::weak_ptr<Queue>& source, const QueueConfig& from, Message m, const std::string& reason,
                                std::uint64_t id);
  // Where a message goes, each destination once, without storing anything.
  struct Route {
    std::vector<TxnItem> replicated;
    std::vector<std::pair<DestKind, std::string>> local;
  };
  Result<PublishResult> route_exchange(const std::string& exchange, Message& m, int depth,
                                       std::vector<std::string>& visited, Route* plan = nullptr);
  bool publish_planned(Route route, Message& m, ExchangeDone done);
  PublishResult store_local(const Route& route, const Message& m);
  void on_stream_append(const std::string& stream, std::uint32_t partition, std::uint64_t end);
  void tick_loop(std::stop_token st);
  void processing_loop(std::stop_token st);
  bool run_pipeline(PipelineState& p);
  std::filesystem::path stream_dir(const std::string& n) const;
  std::filesystem::path queue_dir(const std::string& n) const;

  std::string node_id_;
  std::shared_ptr<Admission> admission_ = std::make_shared<Admission>();  // outlives queues (declared first)
  std::unique_ptr<cache::Cache> cache_;
  std::unique_ptr<cache::Snapshots> snapshots_;
  void apply_cache_settings();
  std::shared_ptr<SchemaRegistry> schemas_;  // outlives streams and queues
  std::unique_ptr<TenantStore> tenants_;
  std::int64_t last_tenant_refresh_ = 0;
  std::atomic<bool> had_tenants_{false};
  std::size_t timer_round_ = 0;
  std::atomic<std::uint64_t> shard_rr_{0};
  mutable std::mutex cfg_mu_;
  Config cfg_;
  storage::Crypt crypt_;
  std::atomic<bool> format_raised_{false};  // see codec_for()
  std::map<std::pair<bool, std::string>, boost::json::object> unopened_;  // (is a queue, name): settings of what is on disk and could not be opened
  std::unique_ptr<storage::MetaStore> meta_;
  SubscriptionIndex subs_;
  SubscriptionIndex captures_;  // stream/queue subject capture

  mutable std::shared_mutex mu_;  // registries below
  std::map<std::string, std::shared_ptr<Stream>> streams_;
  std::map<std::string, std::shared_ptr<Queue>> queues_;
  // transactions
  // txn_mu_ guards the fields below for short moments only; the log is truncated when no
  // transaction is between its log record and its last applied message.
  mutable std::mutex txn_mu_;
  std::condition_variable txn_cv_;
  std::size_t txn_active_ = 0;
  bool txn_truncating_ = false;
  bool txn_hold_ = false;  // a backup is being captured: nothing leaves the log
  bool txn_offsets_ = false;  // group offsets were committed since the last truncation
  bool txn_keep_ = false;  // a committed item could not be applied: recovery needs the log
  std::map<std::string, std::shared_ptr<std::mutex>> txn_queue_mu_;
  std::unique_ptr<storage::CodedFile> txn_coded_;  // when it is encrypted
  std::shared_ptr<storage::SyncHandle> txn_sync_;
  int txn_fd_ = -1;
  std::uint64_t txn_bytes_ = 0, txn_next_ = 0, txn_recovered_ = 0;
  TxnExtension txn_ext_, routed_ext_;  // txn_mu_
  std::atomic<unsigned> cluster_missing_{0};
  std::set<std::pair<bool, std::string>> txn_touched_;  // destinations since the last truncation
  void open_txn_log();
  std::size_t recover_txns(const std::string& data);  // bytes of whole records
  void truncate_txn_log();
  mutable std::mutex ext_mu_;
  std::map<std::string, AdminExtension> admin_ext_;
  std::map<std::string, std::shared_ptr<Exchange>> exchanges_;
  std::map<std::string, std::shared_ptr<Exchange>> set_aside_;  // mu_: this node's own, hidden by a shared one
  std::map<std::string, std::uint64_t> capture_ids_;  // target -> capture subscription ids (one per filter)
  std::multimap<std::string, std::uint64_t> capture_subs_;

  std::unique_ptr<GroupCoordinator> groups_;
  ConnectionRegistry connections_;

  mutable std::mutex pipe_mu_;
  std::map<std::string, std::unique_ptr<PipelineState>> pipelines_;
  std::mutex pipe_cv_mu_;
  std::condition_variable_any pipe_cv_;
  std::atomic<bool> pipe_dirty_{false};

  std::mutex wait_mu_;
  std::map<std::pair<std::string, std::uint32_t>, std::vector<Waiter>> waiters_;
  std::map<std::uint64_t, std::pair<std::string, std::uint32_t>> waiter_index_;
  std::uint64_t next_waiter_ = 1;

  std::atomic<std::uint64_t> next_owner_{1};
  std::jthread ticker_, processor_;
  std::atomic<bool> stopped_{false};
  std::int64_t last_retention_ = 0;
  std::uint64_t collector_id_ = 0;
};

}  // namespace rstratix
