#pragma once
#include <array>
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace rstratix {

// Sliding-window message-id deduplication (JetStream Nats-Msg-Id duplicate window,
// Kafka idempotent producer). Window and capacity are both configurable; 0 = unbounded.
// Ids are spread over kShards shards by hash, each with its own lock, so producers with
// different ids rarely contend. The capacity is enforced per shard (ceil(max / kShards)
// each, oldest first within a shard), so the total stays within kShards - 1 of it.
class DedupWindow {
 public:
  struct Hit {
    std::uint32_t partition;
    std::uint64_t offset;
  };
  static constexpr std::size_t kShards = 16;
  explicit DedupWindow(std::int64_t window_ms = 120'000, std::size_t max_entries = 0) {
    configure(window_ms, max_entries);
  }
  std::optional<Hit> check(const std::string& id, std::int64_t now);
  void record(const std::string& id, std::uint32_t partition, std::uint64_t offset, std::int64_t ts);
  // Claims for appends in progress, so producers with different ids append in parallel
  // without a lock held across the append. acquire() waits while any of the ids is
  // claimed by another producer, then returns the hit of every id already stored and
  // claims the others. Ids are taken shard by shard in ascending order and a caller
  // never waits on a shard while holding a claim in a later one, so batches cannot
  // deadlock. Empty ids are skipped; ids must be distinct. Every claimed id is then
  // either recorded with commit() or given up with release(). The strings must stay
  // alive (unchanged) until then.
  void acquire(std::span<const std::string* const> ids, std::int64_t now, std::vector<std::optional<Hit>>& hits);
  struct Commit {
    const std::string* id;
    std::uint32_t partition;
    std::uint64_t offset;
  };
  void commit(std::span<const Commit> done, std::int64_t ts);
  void release(std::span<const std::string* const> ids);
  void expire(std::int64_t now);
  void configure(std::int64_t window_ms, std::size_t max_entries);
  std::size_t size() const;
  bool enabled() const { return window_ms_.load(std::memory_order_relaxed) > 0; }

 private:
  struct E {
    std::int64_t ts;
    Hit hit;
  };
  struct Shard {
    mutable std::mutex mu;
    std::condition_variable released;
    std::unordered_set<std::string_view> claimed;  // views of the claimers' strings
    std::unordered_map<std::string, E> map;
    std::deque<std::pair<std::int64_t, std::string>> order;
  };
  static std::size_t shard_of(std::string_view id);
  void expire_locked(Shard& s, std::int64_t now);
  void record_locked(Shard& s, const std::string& id, std::uint32_t partition, std::uint64_t offset, std::int64_t ts);
  std::atomic<std::int64_t> window_ms_{0};
  std::atomic<std::size_t> shard_cap_{0};  // 0 = unbounded
  std::array<Shard, kShards> shards_;
};

}  // namespace rstratix
