#pragma once
// Admission control: the node-wide gates the resource manager (node/resources.hpp)
// sets and the data plane consults on every new connection, consumer, queued task and
// publish. Lock-free: each check is one or two relaxed atomic loads.
//
// Limits use 0 = "no limit". The resource manager writes the *effective* limits: the
// administrator's value when configured, otherwise one calculated from the machine
// (file descriptors, memory). Reservations use compare-and-swap, so a configured
// maximum is never exceeded, even by concurrent requests.
#include <atomic>
#include <cstdint>

namespace rstratix {

enum class Pressure : std::uint8_t { ok = 0, elevated = 1, critical = 2 };
inline const char* pressure_name(Pressure p) {
  return p == Pressure::critical ? "critical" : p == Pressure::elevated ? "elevated" : "ok";
}

enum class PublishGate : std::uint8_t { accept = 0, delay = 1, reject = 2 };

struct Admission {
  // effective limits (0 = none)
  std::atomic<std::uint64_t> max_connections{0};
  std::atomic<std::uint64_t> max_workers{0};  // queue consumers on this node
  std::atomic<std::uint64_t> max_tasks{0};    // messages held by queues (ready + delayed + in flight)

  // gates driven by resource pressure
  std::atomic<bool> connections_closed{false};  // refuse new connections (existing ones continue)
  std::atomic<PublishGate> publish{PublishGate::accept};
  std::atomic<std::uint32_t> publish_delay_us{0};  // backpressure per publish while delayed

  // live counts maintained by the data plane
  std::atomic<std::uint64_t> workers{0};
  std::atomic<std::uint64_t> tasks{0};

  // counters
  std::atomic<std::uint64_t> connections_rejected{0}, publishes_delayed{0}, publishes_rejected{0}, tasks_rejected{0},
      workers_rejected{0};

  bool admit_connection(std::uint64_t open) {
    auto max = max_connections.load(std::memory_order_relaxed);
    if (connections_closed.load(std::memory_order_relaxed) || (max && open >= max)) {
      connections_rejected.fetch_add(1, std::memory_order_relaxed);
      return false;
    }
    return true;
  }
  static bool reserve(std::atomic<std::uint64_t>& count, std::uint64_t max, std::uint64_t n = 1) {
    if (!max) {
      count.fetch_add(n, std::memory_order_relaxed);
      return true;
    }
    auto cur = count.load(std::memory_order_relaxed);
    do {
      if (cur + n > max) return false;
    } while (!count.compare_exchange_weak(cur, cur + n, std::memory_order_relaxed));
    return true;
  }
  static void release(std::atomic<std::uint64_t>& count, std::uint64_t n = 1) {
    auto cur = count.load(std::memory_order_relaxed);
    while (!count.compare_exchange_weak(cur, cur >= n ? cur - n : 0, std::memory_order_relaxed)) {}
  }
  bool reserve_worker() {
    if (reserve(workers, max_workers.load(std::memory_order_relaxed))) return true;
    workers_rejected.fetch_add(1, std::memory_order_relaxed);
    return false;
  }
  bool reserve_task() {
    if (reserve(tasks, max_tasks.load(std::memory_order_relaxed))) return true;
    tasks_rejected.fetch_add(1, std::memory_order_relaxed);
    return false;
  }
};

}  // namespace rstratix
