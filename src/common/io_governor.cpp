#include "rstratix/common/io_governor.hpp"

#include <pthread.h>
#include <time.h>

#include <algorithm>
#include <atomic>
#include <boost/asio/post.hpp>
#include <condition_variable>
#include <mutex>

#include "rstratix/common/metrics.hpp"

namespace rstratix {

unsigned IoGovernorPolicy::tick(double busy, bool stuck) {
  if (since_shrink_ < (1u << 30)) ++since_shrink_;
  if (stuck || busy > r_.grow_above * active_) {
    if (active_ < max_) {
      if (since_shrink_ * r_.tick < std::chrono::seconds(1)) factor_ = std::min(factor_ * 2, 64u);
      active_ = max_;
    }
    calm_ = 0;
    return active_;
  }
  if (active_ <= std::max(r_.min, 1u) || busy >= r_.shrink_below * (active_ - 1)) {
    calm_ = 0;
    if (since_shrink_ * r_.tick > std::chrono::seconds(60)) factor_ = 1;
    return active_;
  }
  if (++calm_ >= r_.shrink_ticks * factor_) {
    --active_;
    calm_ = 0;
    since_shrink_ = 0;
  }
  return active_;
}

struct IoGovernor::State {
  std::mutex mu;
  std::condition_variable parked_cv, stop_cv;
  unsigned want = 0, parked = 0;  // threads to be parked, threads that are
  bool stop = false;
  std::atomic<unsigned> active{0};
  std::atomic<std::uint64_t> probe{0};  // the last probe that ran
};

IoGovernor::IoGovernor(boost::asio::io_context& ctx, std::vector<std::thread>& threads, IoGovernorRules r)
    : ctx_(ctx), s_(std::make_shared<State>()) {
  s_->active = static_cast<unsigned>(threads.size());
  std::vector<clockid_t> clocks;
  for (auto& t : threads) {
    clockid_t c;
    if (pthread_getcpuclockid(t.native_handle(), &c) != 0) return;  // every thread stays awake
    clocks.push_back(c);
  }
  if (clocks.size() <= std::max(r.min, 1u)) return;
  thread_ = std::thread([this, clocks = std::move(clocks), r]() mutable { run(std::move(clocks), r); });
}

void IoGovernor::stop() {
  {
    std::lock_guard lk(s_->mu);
    s_->stop = true;
    s_->want = 0;
  }
  s_->parked_cv.notify_all();
  s_->stop_cv.notify_all();
  if (thread_.joinable()) thread_.join();
}

unsigned IoGovernor::active() const { return s_->active.load(std::memory_order_relaxed); }

void IoGovernor::run(std::vector<clockid_t> clocks, IoGovernorRules r) {
  static auto& g = metrics::Registry::global().gauge("rstratix_io_threads_active", "", "Network threads that are not parked for lack of work");
  pthread_setname_np(pthread_self(), "rsx-io-governor");
  auto used = [&] {
    double s = 0;
    for (auto c : clocks) {
      timespec t{};
      if (::clock_gettime(c, &t) == 0) s += static_cast<double>(t.tv_sec) + static_cast<double>(t.tv_nsec) / 1e9;
    }
    return s;
  };
  const auto total = static_cast<unsigned>(clocks.size());
  IoGovernorPolicy policy(total, r);
  auto last = std::chrono::steady_clock::now();
  auto cpu = used();
  std::uint64_t sent = 0;
  unsigned idle = 0;
  g.set(total);
  std::unique_lock lk(s_->mu);
  for (;;) {
    s_->stop_cv.wait_for(lk, idle < 100 ? r.tick : std::max(r.tick, r.idle_tick), [&] { return s_->stop; });
    if (s_->stop) return;
    lk.unlock();
    auto now = std::chrono::steady_clock::now();
    auto c = used();
    double busy = (c - cpu) / std::max(1e-6, std::chrono::duration<double>(now - last).count());
    last = now, cpu = c;
    idle = busy < 0.01 ? idle + 1 : 0;
    auto before = policy.active();
    // With nothing parked a probe would tell nothing.
    bool stuck = before < total && s_->probe.load(std::memory_order_relaxed) < sent;
    auto want = policy.tick(busy, stuck);
    if (want < total && s_->probe.load(std::memory_order_relaxed) == sent)
      boost::asio::post(ctx_, [s = s_, n = ++sent] { s->probe.store(n, std::memory_order_relaxed); });
    if (want == before) {
      lk.lock();
      continue;
    }
    s_->active.store(want, std::memory_order_relaxed);
    g.set(want);
    lk.lock();
    auto more = total - want;
    bool park = more > s_->want;
    s_->want = more;
    if (!park) {
      s_->parked_cv.notify_all();
      continue;
    }
    lk.unlock();
    // Whichever thread runs this is parked in it: the others go on with the queue.
    boost::asio::post(ctx_, [s = s_] {
      std::unique_lock l(s->mu);
      if (s->parked >= s->want) return;
      ++s->parked;
      s->parked_cv.wait(l, [&] { return s->parked > s->want; });
      --s->parked;
    });
    lk.lock();
  }
}

}  // namespace rstratix
