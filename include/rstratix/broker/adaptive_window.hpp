#pragma once
// How many jobs a consumer should hold (QueueConfig::prefetch_target_ms).
//
// A job waits in the consumer when the consumer holds more jobs than it works on. How many
// it works on at once is unknown, so it is measured: `rate` completions per second, and
// `base`, the shortest time from delivery to acknowledgement, which is that of a job that
// did not wait. By Little's law rate * base jobs keep the consumer busy, and
// rate * (base + target) make the last one wait for `target`.
//
// The window doubles while the jobs do not wait (as TCP's slow start does). Once per
// kProbeUs it is cut to rate * base for two rounds, so that the jobs held do not hide the
// real base time for ever.
#include <algorithm>
#include <cmath>
#include <cstdint>

namespace rstratix {

class AdaptiveWindow {
 public:
  static constexpr std::uint32_t kMax = 65'536;  // for a consumer without a prefetch
  static constexpr std::int64_t kProbeUs = 10'000'000;

  std::uint32_t limit(std::uint32_t prefetch) const { return std::min(window_, prefetch ? prefetch : kMax); }

  // The consumer got its first job, or gave up its last one: only busy time counts.
  void busy(std::int64_t now_us) { busy_since_ = now_us; }
  void idle(std::int64_t now_us) {
    if (busy_since_) busy_us_ += now_us - busy_since_;
    busy_since_ = 0;
  }

  // One job came back. Called before it leaves the consumer's jobs in flight.
  void completed(std::int64_t now_us, std::int64_t delivered_us, std::int64_t target_us, std::uint32_t prefetch) {
    auto latency = std::max<std::int64_t>(1, now_us - delivered_us);
    shortest_ = std::min(shortest_, latency);
    total_ += latency;
    ++done_;
    auto worked = busy_us_ + (busy_since_ ? now_us - busy_since_ : 0);
    // A round: as many completions as the window holds, over long enough to measure.
    if (done_ < limit(prefetch) || worked < std::max<std::int64_t>(target_us / 4, 1000)) return;
    auto rate = static_cast<double>(done_) / static_cast<double>(worked);  // per microsecond
    auto average = total_ / done_;
    if (!last_probe_) last_probe_ = now_us;
    double next;
    if (probe_ > 0) {
      if (--probe_ == 0) base_ = shortest_, last_probe_ = now_us;  // the second round held no waiting jobs
      next = probe_ ? window_ : rate * static_cast<double>(base_ + target_us);
    } else {
      base_ = std::min(base_, shortest_);
      auto full = rate * static_cast<double>(base_ + target_us);
      auto lean = std::max(1.0, std::floor(rate * static_cast<double>(base_)));
      if (now_us - last_probe_ > kProbeUs && lean < window_) next = lean, probe_ = 2;
      else next = average <= base_ + target_us / 2 ? std::max(full, 2.0 * window_) : full;
    }
    window_ = static_cast<std::uint32_t>(std::clamp(std::ceil(next - 1e-6), 1.0, static_cast<double>(prefetch ? prefetch : kMax)));
    shortest_ = kNone, total_ = 0, done_ = 0, busy_us_ = 0;
    if (busy_since_) busy_since_ = now_us;
  }

 private:
  static constexpr std::int64_t kNone = INT64_MAX / 4;
  std::uint32_t window_ = 1;
  std::uint32_t done_ = 0;
  int probe_ = 0;
  std::int64_t base_ = kNone, shortest_ = kNone, total_ = 0;
  std::int64_t busy_since_ = 0, busy_us_ = 0, last_probe_ = 0;
};

}  // namespace rstratix
