#pragma once
#include <boost/json.hpp>
#include <atomic>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <span>
#include <string>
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
  std::string partitioner = "hash";
  boost::json::object partitioner_params;
  std::size_t segment_bytes = 0;      // 0 = broker default
  std::string fsync;                  // "" = broker default, else always|interval|never
  bool deny_purge = false;
  bool sealed = false;                // read-only (JetStream sealed streams)
  std::string schema_subject;         // validate every message against this registry subject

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
  static Result<std::unique_ptr<Stream>> open(StreamConfig cfg, const std::filesystem::path& dir,
                                              const storage::LogConfig& defaults);
  ~Stream();

  Result<PublishAck> publish(Message m, std::optional<std::uint32_t> partition = std::nullopt);
  // Groups by partition and appends each group with one write.
  Result<std::vector<PublishAck>> publish_batch(std::vector<Message> msgs);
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
  Result<void> purge(std::optional<std::uint64_t> up_to = std::nullopt);
  std::size_t compact();
  storage::VerifyReport verify() const;
  boost::json::object info() const;
  void destroy();
  void flush();

  // Invoked after every successful append (partition, new end offset). Must not block.
  void set_append_hook(std::function<void(std::uint32_t, std::uint64_t)> h);
  // Schema validation (schema_subject); the registry outlives the stream.
  void set_schema_registry(std::shared_ptr<const SchemaRegistry> r) { schemas_ = std::move(r); }
  Result<void> validate(Message& m) const;

 private:
  Stream() = default;
  storage::LogConfig log_config(const StreamConfig& c) const;
  Result<PublishAck> publish_locked(Message& m, std::optional<std::uint32_t> partition);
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

  mutable std::shared_mutex mu_;   // protects cfg_, parts_ vector, partitioner_
  // Producers on different partitions append in parallel: each partition has its own
  // append lock. With deduplication on, a msg_id is claimed in dedup_ for the duration of
  // its append (no stream-wide lock), so only producers of the same id wait for each other.
  std::vector<std::unique_ptr<std::mutex>> part_mu_;
  mutable std::mutex select_mu_;  // partitioners need not be thread-safe (plugins)
  std::function<void(std::uint32_t, std::uint64_t)> hook_;
  std::atomic<std::uint64_t> published_{0}, duplicates_{0};
};

}  // namespace rstratix
