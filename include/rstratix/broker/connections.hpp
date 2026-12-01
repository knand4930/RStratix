#pragma once
#include <atomic>
#include <boost/json.hpp>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <string>

namespace rstratix {

// Live statistics of one client connection. Counters are atomics updated lock-free by
// the owning session; identity fields are set once (under the registry lock).
struct ConnectionStats {
  std::uint64_t id = 0;
  std::string channel;  // tcp | tls | ws | http
  std::string remote;
  std::int64_t connected_at = 0;
  std::atomic<std::int64_t> last_activity{0}, closed_at{0};
  std::atomic<std::uint64_t> bytes_in{0}, bytes_out{0}, frames_in{0}, frames_out{0}, subscriptions{0}, consumers{0};
  // identity (guarded by registry mutex)
  std::string principal, client_id, token_id, tenant, close_reason;
};

// Registry of open (and recently closed) connections for this node: the source of
// truth for connection counts, idle detection and "who is connected" inspection.
class ConnectionRegistry {
 public:
  std::shared_ptr<ConnectionStats> open(std::uint64_t id, std::string channel, std::string remote);
  void identify(const std::shared_ptr<ConnectionStats>& c, std::string principal, std::string client_id,
                std::string token_id, std::string tenant);
  void close(std::uint64_t id, std::string reason);
  void reject(const std::string& reason);  // refused before/at authentication
  // limit 0 = all (beware: with a million connections the listing is ~1 GB of JSON)
  boost::json::array list(bool include_closed, std::int64_t idle_after_ms, std::size_t limit = 0) const;
  std::shared_ptr<ConnectionStats> get(std::uint64_t id) const;
  struct Counts {
    std::uint64_t active = 0, idle = 0, closed_recent = 0, rejected_total = 0, opened_total = 0;
    std::map<std::string, std::uint64_t> by_tenant;
  };
  Counts counts(std::int64_t idle_after_ms) const;  // walks every connection: O(n)
  std::uint64_t active() const { return active_.load(std::memory_order_relaxed); }  // O(1)
  std::map<std::string, std::uint64_t> reject_reasons() const;

 private:
  mutable std::mutex mu_;
  std::atomic<std::uint64_t> active_{0};
  std::map<std::uint64_t, std::shared_ptr<ConnectionStats>> open_;
  std::deque<std::shared_ptr<ConnectionStats>> closed_;
  std::uint64_t rejected_ = 0, opened_ = 0;
  std::map<std::string, std::uint64_t> reject_reasons_;
};

}  // namespace rstratix
