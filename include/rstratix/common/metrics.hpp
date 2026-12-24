#pragma once
#include <array>
#include <array>
#include <atomic>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

namespace rstratix::metrics {

// Monotonic counter, striped over cache lines: each thread adds to its own stripe, so
// counters bumped on every request by many I/O threads do not bounce one cache line between
// cores. value() sums the stripes (scrapes are rare).
class Counter {
 public:
  static constexpr std::size_t kStripes = 16;
  void inc(std::uint64_t n = 1) noexcept { s_[stripe()].v.fetch_add(n, std::memory_order_relaxed); }
  std::uint64_t value() const noexcept {
    std::uint64_t t = 0;
    for (auto& x : s_) t += x.v.load(std::memory_order_relaxed);
    return t;
  }

 private:
  struct alignas(64) Stripe {
    std::atomic<std::uint64_t> v{0};
  };
  std::array<Stripe, kStripes> s_{};
  static std::size_t stripe() noexcept {
    static std::atomic<std::size_t> next{0};
    thread_local std::size_t idx = next.fetch_add(1, std::memory_order_relaxed) % kStripes;
    return idx;
  }
};

class Gauge {
 public:
  void set(std::int64_t v) noexcept { v_.store(v, std::memory_order_relaxed); }
  void add(std::int64_t d) noexcept { v_.fetch_add(d, std::memory_order_relaxed); }
  std::int64_t value() const noexcept { return v_.load(std::memory_order_relaxed); }

 private:
  std::atomic<std::int64_t> v_{0};
};

// Latency histogram in microseconds (1us .. ~16s): exponential buckets, each split in four
// for quantiles that are at most 25% above the true value. bucket() and the Prometheus
// output keep the powers of two.
class Histogram {
 public:
  static constexpr std::size_t kBuckets = 24, kSlots = (kBuckets + 1) * 4;
  void observe_us(std::uint64_t us, std::uint64_t times = 1) noexcept;
  std::uint64_t count() const noexcept { return count_.load(std::memory_order_relaxed); }
  std::uint64_t sum_us() const noexcept { return sum_.load(std::memory_order_relaxed); }
  std::uint64_t bucket(std::size_t i) const noexcept {
    std::uint64_t n = 0;
    for (std::size_t k = i * 4; k < i * 4 + 4; ++k) n += b_[k].load(std::memory_order_relaxed);
    return n;
  }
  static std::uint64_t bound_us(std::size_t i) noexcept { return 1ull << i; }
  static std::size_t slot_of(std::uint64_t us) noexcept;
  static std::uint64_t slot_bound_us(std::size_t slot) noexcept;
  // Approximate quantile (upper slot bound) in microseconds.
  std::uint64_t quantile_us(double q) const noexcept;
  struct Snapshot {
    std::array<std::uint64_t, kSlots> slots{};
    std::uint64_t count = 0, sum_us = 0;
    // Statistics of the observations between `prev` and this snapshot.
    Snapshot delta(const Snapshot& prev) const;
    std::uint64_t quantile_us(double q) const;
    double mean_us() const { return count ? static_cast<double>(sum_us) / static_cast<double>(count) : 0; }
  };
  Snapshot snapshot() const noexcept;

 private:
  std::array<std::atomic<std::uint64_t>, kSlots> b_{};
  std::atomic<std::uint64_t> count_{0}, sum_{0};
};

// Process-wide registry. Metric objects are created once and never freed, so the
// returned references are stable and can be cached in hot paths.
class Registry {
 public:
  static Registry& global();
  Counter& counter(const std::string& name, const std::string& labels = {}, const std::string& help = {});
  Gauge& gauge(const std::string& name, const std::string& labels = {}, const std::string& help = {});
  Histogram& histogram(const std::string& name, const std::string& labels = {}, const std::string& help = {});
  // Gauges computed at scrape time (e.g. queue depth).
  std::uint64_t add_collector(std::function<void(std::string& out)> fn);
  void remove_collector(std::uint64_t id);
  std::string render_prometheus() const;

 private:
  struct Family {
    std::string type, help;
    std::map<std::string, std::unique_ptr<Counter>> counters;
    std::map<std::string, std::unique_ptr<Gauge>> gauges;
    std::map<std::string, std::unique_ptr<Histogram>> histograms;
  };
  mutable std::mutex mu_;
  std::map<std::string, Family> families_;
  // Held while collectors run, so that one is not running once it was removed. Apart from mu_:
  // a collector takes other locks (the cache's), whose holders may look a metric up.
  mutable std::mutex col_mu_;
  std::map<std::uint64_t, std::function<void(std::string&)>> collectors_;
  std::uint64_t next_collector_ = 1;
};

}  // namespace rstratix::metrics
