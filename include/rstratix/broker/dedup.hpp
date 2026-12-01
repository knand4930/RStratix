#pragma once
#include <cstdint>
#include <deque>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>

namespace rstratix {

// Sliding-window message-id deduplication (JetStream Nats-Msg-Id duplicate window,
// Kafka idempotent producer). Window and capacity are both configurable; 0 = unbounded.
class DedupWindow {
 public:
  struct Hit {
    std::uint32_t partition;
    std::uint64_t offset;
  };
  explicit DedupWindow(std::int64_t window_ms = 120'000, std::size_t max_entries = 0)
      : window_ms_(window_ms), max_entries_(max_entries) {}
  std::optional<Hit> check(const std::string& id, std::int64_t now);
  void record(const std::string& id, std::uint32_t partition, std::uint64_t offset, std::int64_t ts);
  void expire(std::int64_t now);
  void configure(std::int64_t window_ms, std::size_t max_entries);
  std::size_t size() const;
  bool enabled() const { return window_ms_ > 0; }

 private:
  void expire_locked(std::int64_t now);
  mutable std::mutex mu_;
  std::int64_t window_ms_;
  std::size_t max_entries_;
  struct E {
    std::int64_t ts;
    Hit hit;
  };
  std::unordered_map<std::string, E> map_;
  std::deque<std::pair<std::int64_t, std::string>> order_;
};

}  // namespace rstratix
