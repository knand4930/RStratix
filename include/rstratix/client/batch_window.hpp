#pragma once
// How a batching producer cuts the messages that wait into batches.
//
// Without a target: up to `max_batch` messages per batch and `max_in_flight` batches. A
// busy producer then keeps max_batch * max_in_flight messages at the broker, and each of
// them waits for all those before it, although far fewer may keep the broker just as busy.
//
// With a target (`target_ms`) the producer measures, in rounds of a few batches, the time t
// from sending a message to the reply. Part of t is the broker's own time, `base_`: the way
// there and back and the disk. The rest is spent behind other messages, and is what the
// target limits. By Little's law t grows with the messages in flight, so the window w
// becomes w * (base_ + target) / t.
//
// `base_` cannot be read from the replies. A broker that writes many batches with one disk
// flush takes as long for ten messages as for a thousand, so that a high t may be all its
// own. The producer therefore doubles the window now and then: where t stays the same, it
// was not the producer's messages that made it long, and the window goes on growing. And it
// halves the window now and then, to see whether t was shorter with less in flight.
//
// One of many producers on a busy broker changes little by either. Its window then moves
// slowly, within max_batch * max_in_flight.
//
// In both cases a batch ends at kMaxBytes: a broker with `max_payload` closes connections
// that send a frame more than 1 MiB above it.
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <utility>

#include "rstratix/common/clock.hpp"

namespace rstratix::client {

class BatchWindow {
 public:
  static constexpr std::size_t kMaxBytes = 960u << 10;

  BatchWindow(std::size_t max_batch, std::size_t max_in_flight, std::uint32_t target_ms)
      : max_batch_(std::max<std::size_t>(1, max_batch)), max_in_flight_(std::max<std::size_t>(1, max_in_flight)),
        target_us_(std::int64_t{target_ms} * 1000) {}

  // How many of `waiting` messages may leave now, as one batch.
  std::size_t next(std::size_t waiting) const {
    if (batches_ >= max_in_flight_ || !waiting) return 0;
    if (!target_us_) return std::min(waiting, max_batch_);
    const std::size_t window = limit();
    // Shares of equal size, so that one batch is on its way while another is stored.
    const auto share = std::min(max_batch_, (window + max_in_flight_ - 1) / max_in_flight_);
    if (messages_ >= window) return 0;
    const auto n = std::min({waiting, share, window - messages_});
    // Not a scrap now when a full share can leave with the next reply.
    return n < share && n < waiting ? 0 : n;
  }
  void sent(std::size_t n) {
    messages_ += n;
    ++batches_;
  }
  void done(std::size_t n, std::int64_t sent_us, std::int64_t now_us, bool ok) {
    messages_ -= n;
    --batches_;
    if (!target_us_ || !ok || sent_us < since_us_) return;
    stored_ += n;
    ++replies_;
    waited_ += static_cast<double>(n) * static_cast<double>(std::max<std::int64_t>(1, now_us - sent_us));
    if (stored_ >= window_ && replies_ >= 2 * max_in_flight_) round(now_us);
  }
  std::size_t max_batch() const { return max_batch_; }
  // Messages that may be in flight at the moment.
  std::size_t limit() const { return target_us_ ? window_ : max_batch_ * max_in_flight_; }

  // How many of the first `n` messages of `q` fit into one frame; at least 1.
  template <class Q>
  static std::size_t fit(const Q& q, std::size_t n) {
    std::size_t bytes = 0;
    for (std::size_t i = 0; i < n; ++i)
      if ((bytes += q[i].first.approx_bytes()) > kMaxBytes) return std::max<std::size_t>(1, i);
    return n;
  }

 private:
  static constexpr std::size_t kStart = 64;
  static constexpr std::int64_t kGrowUs = 1'000'000, kShrinkUs = 5'000'000;  // time between two tests, at least
  enum class Test { none, grow, shrink };

  void round(std::int64_t now_us) {
    const auto time = waited_ / static_cast<double>(stored_);
    const auto target = static_cast<double>(target_us_);
    const auto window = static_cast<double>(window_);
    const auto test = std::exchange(test_, Test::none);
    const bool free = test == Test::grow && time < kSame * before_;  // twice as many, no later
    if (!base_) base_ = time;
    if (free) base_ = std::max(base_, before_);
    base_ = std::min(base_, time);
    auto next = window * (base_ + target) / time;
    if (test == Test::grow) grow_every_us_ = free ? kGrowUs : std::min(2 * grow_every_us_, 8 * kGrowUs);
    ramp_ = ramp_ && time <= base_ + target / 2;
    if (ramp_) {
      next = 2 * window;
    } else if (now_us - shrunk_us_ > kShrinkUs) {
      next = window / 2, test_ = Test::shrink, shrunk_us_ = now_us;
    } else if (free || now_us - grown_us_ > grow_every_us_) {
      next = 2 * window, test_ = Test::grow, grown_us_ = now_us, before_ = time;
    }
    window_ = static_cast<std::size_t>(std::clamp(next, 1.0, static_cast<double>(cap())));
    // Until what was in flight before the change has been answered, t is not that of the
    // new window.
    since_us_ = now_us + static_cast<std::int64_t>(time);
    stored_ = replies_ = 0;
    waited_ = 0;
  }
  std::size_t cap() const { return max_batch_ * max_in_flight_; }

  static constexpr double kSame = 1.15;
  std::size_t max_batch_, max_in_flight_;
  std::int64_t target_us_;
  std::size_t batches_ = 0, messages_ = 0;
  std::size_t window_ = std::min(kStart, cap());
  // this round
  std::size_t stored_ = 0, replies_ = 0;
  double waited_ = 0;
  std::int64_t since_us_ = 0;
  // across rounds, in microseconds
  double base_ = 0, before_ = 0;
  Test test_ = Test::none;
  bool ramp_ = true;  // at the start: doubled until messages wait
  std::int64_t grow_every_us_ = kGrowUs;
  std::int64_t grown_us_ = 0, shrunk_us_ = 0;  // when a test began
};

// Lets messages wait for company (Kafka's linger.ms). The producer asks before each batch;
// a batch that is not full yet then leaves when the time is up. Messages that come while it
// is running leave with it, so none waits longer than `us`.
struct Linger {
  std::int64_t us = 0;     // 0: off
  std::size_t bytes = 0;   // of the messages waiting; counted while on
  bool armed = false;      // a timer is running
  bool due = false;        // the time is up: send what waits
  // May `n` of `waiting` messages stay for now? Not when a batch is full, or when more wait
  // than may leave: then waiting brings nothing.
  bool holds(std::size_t n, std::size_t waiting, std::size_t max_batch) const {
    return us && !due && n == waiting && waiting < max_batch && bytes < BatchWindow::kMaxBytes;
  }
};

}  // namespace rstratix::client
