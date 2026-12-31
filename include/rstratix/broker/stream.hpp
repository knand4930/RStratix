#pragma once
#include <boost/json.hpp>
#include <atomic>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <shared_mutex>
#include <span>
#include <stop_token>
#include <string>
#include <unordered_map>
#include <vector>

#include "rstratix/broker/dedup.hpp"
#include "rstratix/broker/errors.hpp"
#include "rstratix/broker/schema.hpp"
#include "rstratix/broker/strategies.hpp"
#include "rstratix/storage/partition_store.hpp"

namespace rstratix {

enum class StreamRetention { limits, interest };

// A persistent, partitioned, replayable event log: Kafka/Redpanda topic, Pulsar
// partitioned topic, JetStream stream. All limits are per partition; 0 = unlimited.
struct StreamConfig {
  std::string name;
  std::string description;
  std::vector<std::string> subjects;  // subject filters captured from core publishes
  std::uint32_t partitions = 1;
  std::string storage = "file";       // registered storage backend
  std::uint64_t retention_bytes = 0;
  std::int64_t retention_ms = 0;
  std::uint64_t max_msgs = 0;
  std::size_t max_msg_size = 0;
  StreamRetention retention = StreamRetention::limits;
  bool compact = false;               // Kafka cleanup.policy=compact
  std::int64_t dedup_window_ms = 120'000;
  std::size_t dedup_max_entries = 0;
  // Producer sequences: a msg_id "<producer>:<number>" is a duplicate when its number is
  // not higher than the highest one stored for that producer in the same partition. No
  // time window: the state is one entry per producer and partition, kept across restarts
  // (stream.producers reports it). A producer sends its numbers in increasing order.
  bool producer_sequences = false;
  std::size_t max_producers = 10'000;  // remembered per partition; the longest idle go first
  // 1 = this node only; the cluster's replica count = every node holds a copy (Raft).
  std::uint32_t replicas = 1;
  // Replicated: how many leaders the partitions are spread over (partition p has leader
  // number p % leaders). 1 = one node leads the stream, and a batch is stored as a whole.
  // More: every node takes a share of the writes, and a batch is a whole per leader only.
  // Fixed when the stream is created.
  std::uint32_t leaders = 1;
  bool follower_reads = false;        // replicated: any replica answers fetches (may lag the leader)
  std::string partitioner = "hash";
  boost::json::object partitioner_params;
  std::size_t segment_bytes = 0;      // 0 = broker default
  // Tiered storage: sealed segments move to the node's tier_dir once they are this old, or
  // while a partition keeps more than this many bytes in data_dir. 0 = off.
  std::int64_t tier_after_ms = 0;
  std::uint64_t tier_after_bytes = 0;
  std::string compression;            // closed segments: "" = broker default (storage_compression), else off|lz4
  std::string fsync;                  // "" = broker default, else always|interval|never
  bool deny_purge = false;
  bool sealed = false;                // read-only (JetStream sealed streams)
  std::string schema_subject;         // validate every message against this registry subject
  // A copy of a stream of another cluster (node/mirror.hpp): the federation link that writes
  // it, and nobody else may. Empty = an ordinary stream. The epoch counts the promotions this
  // stream and its sources went through; it never falls, so two sides that were both active
  // since they parted are recognised.
  std::string mirror;
  std::uint64_t epoch = 0;

  bool tiered() const { return tier_after_ms > 0 || tier_after_bytes; }
  boost::json::object to_json() const;
  static Result<StreamConfig> from_json(const boost::json::object& o);
};

struct PublishAck {
  std::string stream;
  std::uint32_t partition = 0;
  std::uint64_t offset = 0;
  bool duplicate = false;
};

class Stream {
 public:
  // Replicated streams (replicas > 1): the write path of this stream's Raft group.
  struct Replicator {
    virtual ~Replicator() = default;
    // Blocks until committed on a majority (callers off the event loops).
    virtual Result<std::vector<PublishAck>> publish(std::vector<Message> ms, std::optional<std::uint32_t> partition) = 0;
    // Leader: removes everything below the given offsets on every replica.
    virtual void truncate(std::vector<std::pair<std::uint32_t, std::uint64_t>> upto) = 0;
    // Leads the stream: its configuration and consumer groups.
    virtual bool leading() const = 0;
    virtual bool leading(std::uint32_t partition) const = 0;  // takes the writes of this partition
    virtual bool held() const = 0;  // this node has a copy: with fewer copies than nodes, some have none
    // Why this replica cannot serve reads now (nullopt = it can). The node that leads the
    // stream also reads partitions that others lead, for its consumer groups.
    virtual std::optional<Error> read_refusal(std::optional<std::uint32_t> partition) const = 0;
    virtual boost::json::object describe() const = 0;  // role, leader, replicas (stream.info)
  };
  static Result<std::unique_ptr<Stream>> open(StreamConfig cfg, const std::filesystem::path& dir,
                                              const storage::LogConfig& defaults);
  ~Stream();

  Result<PublishAck> publish(Message m, std::optional<std::uint32_t> partition = std::nullopt);
  // Groups by partition and appends each group with one write.
  // `partition`: all of them go there instead of being partitioned.
  Result<std::vector<PublishAck>> publish_batch(std::vector<Message> msgs, std::optional<std::uint32_t> partition = std::nullopt);
  // A fetch from this offset waits for the object store: run it with exec::offload("tier_read").
  bool slow(std::uint32_t partition, std::uint64_t offset) const;
  Result<std::vector<Message>> fetch(std::uint32_t partition, std::uint64_t offset, std::size_t max_msgs,
                                     std::size_t max_bytes) const;
  Result<std::uint64_t> offset_for_timestamp(std::uint32_t partition, std::int64_t ts) const;

  bool captures(std::string_view subject) const;
  StreamConfig config() const;
  // Updates mutable settings (retention, limits, subjects, partition count increase).
  Result<void> update(const StreamConfig& next);
  std::uint32_t partition_count() const;
  // The partition publish() would choose for m (key / partitioner).
  std::uint32_t select_partition(const Message& m) const;
  std::uint64_t start_offset(std::uint32_t p) const;
  std::uint64_t end_offset(std::uint32_t p) const;

  void tick(std::int64_t now);
  // `interest_floor(p)` returns the lowest committed offset of all interested groups
  // (or nullopt when no group consumes the partition).
  void enforce_retention(std::int64_t now, const std::function<std::optional<std::uint64_t>(std::uint32_t)>& interest_floor);
  // Moves segments that are due to the second storage tier; returns how many.
  std::size_t move_segments(std::int64_t now, std::stop_token st = {}, storage::Codec codec = storage::Codec::none);
  // At most one closed segment of each partition that is not encrypted or not compressed as it should be (storage::Log::rewrite_segment).
  std::size_t rewrite_segments(const storage::Rewrite& what, std::stop_token st = {});
  bool changing() const { return changing_ != 0; }  // somebody waits to change or delete it
  // How its closed segments are compressed, given the node's setting.
  storage::Codec compression(const std::string& node_default) const;
  Result<void> purge(std::optional<std::uint64_t> up_to = std::nullopt);
  std::size_t compact();
  storage::VerifyReport verify() const;
  // For a backup: the partitions p < `partitions` with p % count == index.
  void capture(storage::Capture& c, std::uint32_t partitions, std::uint32_t index = 0, std::uint32_t count = 1) const;
  boost::json::object info() const;
  void destroy();
  void flush();

  // What the stream already holds: the highest number per producer and partition
  // (producer_sequences), optionally of one producer.
  struct ProducerState {
    std::string producer;
    std::uint32_t partition = 0;
    std::uint64_t sequence = 0, offset = 0;
    std::int64_t ts = 0;
  };
  std::vector<ProducerState> producers(const std::string& only = {}) const;

  // -------- a copy of another cluster's stream (StreamConfig::mirror)
  // Why this stream takes no messages from clients (nullopt = it does).
  std::optional<Error> write_refusal() const;
  // The link `link` continues its copy: messages with their offsets, ascending, inside
  // [from, to). What is not among them does not exist at the source either. `from` must be the
  // present end, and the copy of that epoch: otherwise nothing is stored (conflict).
  Result<void> mirror_append(const std::string& link, std::uint64_t epoch, std::uint32_t partition, std::uint64_t from, std::uint64_t to,
                             std::vector<Message> ms);
  // Where a message id is stored, if it is still in the deduplication window.
  std::optional<PublishAck> lookup(const std::string& msg_id) const;
  // "<producer>:<number>" -> both parts (nullopt when the id has another form).
  static std::optional<std::pair<std::string_view, std::uint64_t>> parse_sequence(std::string_view msg_id);
  // Writes counters and producer state next to the log when they changed.
  void save_state();

  // -------- replication (node/replication.cpp). Every replica applies the same entries in
  // the same order, so offsets agree everywhere; duplicates are decided by the leader
  // before it proposes.
  bool replicated() const { return replicated_; }
  void set_replicator(std::shared_ptr<Replicator> r);
  std::shared_ptr<Replicator> replicator() const;
  std::optional<Error> read_refusal(std::optional<std::uint32_t> partition = std::nullopt) const;  // nullopt = reads are served here
  // This node leads the partition, or any replica may be read: what Kafka clients expect.
  bool leads_or_follows(std::uint32_t partition) const;
  // Checks everything that could refuse the messages, stamps them and picks partitions.
  Result<std::vector<std::uint32_t>> prepare_replicated(std::vector<Message>& ms, std::optional<std::uint32_t> partition) const;
  // The stored message that makes `m` a duplicate, if any.
  std::optional<DedupWindow::Hit> stored_duplicate(const Message& m, std::uint32_t partition, std::int64_t now);
  // Appends messages of one committed entry to one partition; returns the first offset.
  // at: where the payloads are already (storage::Log::write_block); empty = nowhere.
  std::uint64_t apply_publish(std::uint32_t partition, std::span<Message> ms, std::int64_t ts, std::span<const storage::PayloadAt> at = {});
  storage::PartitionStore* store(std::uint32_t partition) const;  // lives as long as the stream
  void note_duplicates(std::uint64_t n);
  void raise_duplicates(std::uint64_t total);  // the leader's count, carried by its entries
  void apply_truncate(std::uint32_t partition, std::uint64_t upto);
  // Resynchronisation from another replica: records keep their offsets.
  void import_messages(std::uint32_t partition, std::vector<Message> ms);
  // The same for a copy of another cluster's stream: messages with their offsets, up to `to`.
  void apply_mirror(std::uint32_t partition, std::vector<Message> ms, std::uint64_t to);
  // The next offset becomes `offset`; drop_older: nothing below it is kept.
  void advance_to(std::uint32_t partition, std::uint64_t offset, bool drop_older);
  void import_producers(const std::vector<ProducerState>& ps, std::uint64_t duplicates);
  std::uint64_t duplicates() const { return duplicates_; }

  // Invoked after every successful append (partition, new end offset). Must not block.
  void set_append_hook(std::function<void(std::uint32_t, std::uint64_t)> h);
  // Schema validation (schema_subject); the registry outlives the stream.
  void set_schema_registry(std::shared_ptr<const SchemaRegistry> r) { schemas_ = std::move(r); }
  Result<void> validate(Message& m) const;

 private:
  Stream() = default;
  storage::LogConfig log_config(const StreamConfig& c) const;
  std::unique_ptr<storage::PartitionStore> open_partition(const StreamConfig& c, std::uint32_t p) const;
  Result<PublishAck> publish_locked(Message& m, std::optional<std::uint32_t> partition);
  Result<void> check_sequence_locked(const Message& m, bool explicit_partition) const;
  void rebuild_dedup();
  // Gives up the dedup claims a failed publish still holds: ids[k] is set to null once
  // that id is committed.
  struct ClaimGuard {
    DedupWindow& w;
    std::vector<const std::string*> ids;
    explicit ClaimGuard(DedupWindow& d) : w(d) {}
    ClaimGuard(const ClaimGuard&) = delete;
    ClaimGuard& operator=(const ClaimGuard&) = delete;
    ~ClaimGuard() {
      std::erase(ids, nullptr);
      if (!ids.empty()) w.release(ids);
    }
  };

  // Somebody waits to change the stream: rewrite_segments() gives up its lock.
  std::atomic<int> changing_{0};
  struct Changing {
    std::atomic<int>& n;
    explicit Changing(std::atomic<int>& x) : n(x) { ++n; }
    ~Changing() { --n; }
  };

  StreamConfig cfg_;
  std::filesystem::path dir_;
  storage::LogConfig defaults_;
  std::vector<std::unique_ptr<storage::PartitionStore>> parts_;
  std::unique_ptr<Partitioner> partitioner_;
  std::shared_ptr<const SchemaRegistry> schemas_;
  DedupWindow dedup_;
  std::uint32_t select_locked(const Message& m) const;
  // Appends one partition's messages under that partition's lock (max_msgs applied).
  std::uint64_t append_partition(std::uint32_t p, std::span<Message> msgs);
  void import_locked(std::uint32_t p, std::vector<Message>& ms);    // under the partition's append lock
  void trim_locked(std::uint32_t p);  // max_msgs; under the partition's append lock

  // Highest number stored per producer in one partition; under that partition's append lock.
  struct Producers {
    struct State {
      std::uint64_t seq = 0, offset = 0;
      std::int64_t ts = 0;
    };
    std::unordered_map<std::string, State> map;
    std::set<std::pair<std::int64_t, std::string>> by_age;
    void record(std::string_view name, State s, std::size_t max);
  };
  bool sequenced(const Message& m) const { return cfg_.producer_sequences && parse_sequence(m.msg_id).has_value(); }
  void record_producers(std::uint32_t p, std::span<const Message> ms, std::int64_t ts);
  void load_state();
  void rebuild_producers(std::uint32_t p, std::uint64_t from);
  std::vector<std::unique_ptr<Producers>> producers_;  // one per partition
  std::atomic<bool> state_dirty_{false};
  std::mutex state_mu_;  // one writer of the state file
  std::atomic<bool> replicated_{false};
  std::shared_ptr<Replicator> replicator_;  // mu_

  mutable std::shared_mutex mu_;   // protects cfg_, parts_ vector, partitioner_
  // Producers on different partitions append in parallel: each partition has its own
  // append lock. With deduplication on, a msg_id is claimed in dedup_ for the duration of
  // its append (no stream-wide lock), so only producers of the same id wait for each other.
  std::vector<std::unique_ptr<std::mutex>> part_mu_;
  mutable std::mutex select_mu_;  // partitioners need not be thread-safe (plugins)
  std::function<void(std::uint32_t, std::uint64_t)> hook_;
  std::atomic<std::uint64_t> duplicates_{0};
};

}  // namespace rstratix
