#pragma once
// What a tenant's connections and queues share without a lock: its message rates and its
// memory. Queues hold a pointer to the meter of the tenant that owns their name.
#include <algorithm>
#include <atomic>
#include <cstdint>

#include "rstratix/common/clock.hpp"

namespace rstratix {

// A token bucket kept as one number: the time at which everything charged so far is paid
// for. Any number of threads may charge it; the total never exceeds rate * time + burst.
class RateMeter {
 public:
  // rate in units per second (0 = unlimited). A burst below 1/10 s of the rate could not
  // be used up between two rounds of the queue timer, so that is the least.
  void configure(std::uint64_t rate, std::uint64_t burst) {
    auto r = static_cast<double>(rate);
    auto b = std::max({burst ? static_cast<double>(burst) : r, r / 10, 1.0});
    burst_ns_.store(rate ? static_cast<std::int64_t>(b / r * 1e9) : 0, std::memory_order_relaxed);
    rate_.store(rate, std::memory_order_relaxed);
  }
  bool limited() const { return rate_.load(std::memory_order_relaxed) != 0; }
  // Units that can be taken now without waiting.
  std::uint64_t available() const {
    auto rate = rate_.load(std::memory_order_relaxed);
    if (!rate) return ~0ull;
    auto left = now_ns() - std::max(paid_.load(std::memory_order_relaxed), now_ns() - burst_ns_.load(std::memory_order_relaxed));
    // Half a unit of rounding: a full bucket of n units must give n.
    return left <= 0 ? 0 : static_cast<std::uint64_t>(static_cast<double>(left) * static_cast<double>(rate) / 1e9 + 1e-3);
  }
  // Charges n whatever is left; microseconds until they are paid for (0 = they fit).
  std::uint64_t charge(std::uint64_t n) {
    auto rate = rate_.load(std::memory_order_relaxed);
    if (!rate || !n) return 0;
    auto cost = static_cast<std::int64_t>(static_cast<double>(n) * 1e9 / static_cast<double>(rate));
    auto now = now_ns(), floor = now - burst_ns_.load(std::memory_order_relaxed);
    auto at = paid_.load(std::memory_order_relaxed);
    std::int64_t next;
    do next = std::max(at, floor) + cost;
    while (!paid_.compare_exchange_weak(at, next, std::memory_order_relaxed));
    return next <= now ? 0 : static_cast<std::uint64_t>((next - now) / 1000 + 1);
  }
  // Takes one unit if one is left.
  bool take() {
    auto rate = rate_.load(std::memory_order_relaxed);
    if (!rate) return true;
    auto cost = static_cast<std::int64_t>(1e9 / static_cast<double>(rate));
    auto now = now_ns(), floor = now - burst_ns_.load(std::memory_order_relaxed);
    auto at = paid_.load(std::memory_order_relaxed);
    std::int64_t next;
    do {
      next = std::max(at, floor) + cost;
      if (next > now) return false;
    } while (!paid_.compare_exchange_weak(at, next, std::memory_order_relaxed));
    return true;
  }
  // Gives back one unit taken and not used.
  void give_back() {
    if (auto rate = rate_.load(std::memory_order_relaxed))
      paid_.fetch_sub(static_cast<std::int64_t>(1e9 / static_cast<double>(rate)), std::memory_order_relaxed);
  }
  // Microseconds until everything charged so far is paid for.
  std::uint64_t debt_us() const {
    if (!limited()) return 0;
    auto d = paid_.load(std::memory_order_relaxed) - now_ns();
    return d <= 0 ? 0 : static_cast<std::uint64_t>(d / 1000 + 1);
  }

 private:
  static std::int64_t now_ns() { return mono_us() * 1000; }
  std::atomic<std::uint64_t> rate_{0};
  std::atomic<std::int64_t> burst_ns_{0};
  std::atomic<std::int64_t> paid_{0};
};

struct TenantMeter {
  RateMeter publish, delivery;
  std::atomic<std::uint64_t> memory_hard{0};  // 0 = unlimited
  std::atomic<std::int64_t> queued{0};        // bytes its queues hold in memory
  std::atomic<std::int64_t> buffered{0};      // bytes written to its connections, not yet sent
  std::atomic<std::uint64_t> delivered{0};
  std::atomic<std::uint64_t> held_back{0};    // times a delivery had to wait for the rate or the memory

  std::uint64_t memory() const {
    auto get = [](auto& a) { return static_cast<std::uint64_t>(std::max<std::int64_t>(0, a.load(std::memory_order_relaxed))); };
    return get(queued) + get(buffered);
  }
  // Deliveries stop while unsent bytes alone fill half of the quota. What the queues hold
  // does not count here: only deliveries can make that smaller.
  bool output_full() const {
    auto hard = memory_hard.load(std::memory_order_relaxed);
    return hard && static_cast<std::uint64_t>(std::max<std::int64_t>(0, buffered.load(std::memory_order_relaxed))) >= hard / 2;
  }
};

}  // namespace rstratix
