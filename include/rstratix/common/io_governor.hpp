#pragma once
// Keeps no more threads of a shared io_context busy than the load needs.
//
// Threads that run one io_context wake each other for almost every message: at 20,000
// events/s, four threads cost 37 us of processor time per event, one thread 15 us, at the same
// delay. At full load all of them are needed. So threads are parked while there is little to
// do. All return within two ticks when the running ones are busy, or when a handler that was
// posted a tick ago has still not run, for example because a thread waits for a slow disk.
#include <boost/asio/io_context.hpp>
#include <chrono>
#include <ctime>
#include <memory>
#include <thread>
#include <vector>

namespace rstratix {

struct IoGovernorRules {
  std::chrono::milliseconds tick{10}, idle_tick{50};  // idle: nothing to do for 100 ticks
  unsigned min = 1;               // threads that are never parked
  double grow_above = 0.75;       // share of the running threads' time that is used: wake all
  double shrink_below = 0.80;     // one is parked when the rest would be used less than this,
  unsigned shrink_ticks = 20;     // for so many ticks; doubled, up to 64 times, each time that
                                  // proves wrong within a second
};

// What to do after a tick. Separate from the threads, so that tests can drive it.
class IoGovernorPolicy {
 public:
  IoGovernorPolicy(unsigned threads, IoGovernorRules r) : r_(r), max_(threads), active_(threads) {}
  unsigned active() const { return active_; }
  // busy: processor time used in the tick, in threads. stuck: a posted handler did not run.
  unsigned tick(double busy, bool stuck);

 private:
  IoGovernorRules r_;
  unsigned max_, active_, calm_ = 0, factor_ = 1, since_shrink_ = 1u << 30;
};

class IoGovernor {
 public:
  // `threads` run `ctx` and outlive this object or stop() is called first.
  IoGovernor(boost::asio::io_context& ctx, std::vector<std::thread>& threads, IoGovernorRules r = {});
  ~IoGovernor() { stop(); }
  IoGovernor(const IoGovernor&) = delete;
  IoGovernor& operator=(const IoGovernor&) = delete;
  void stop();  // wakes every thread; call before joining them
  unsigned active() const;

 private:
  struct State;
  void run(std::vector<clockid_t> clocks, IoGovernorRules r);
  boost::asio::io_context& ctx_;
  std::shared_ptr<State> s_;  // shared with handlers that may still be queued
  std::thread thread_;
};

}  // namespace rstratix
