#pragma once
// Resource manager: detects what the machine (or container) provides, turns the
// administrator's limits and the detected capacity into *effective* limits, and runs a
// control loop that keeps the node within them.
//
//   detect     cores (affinity, cgroup quota), memory (RAM, cgroup limit), disk, file
//              descriptors, ports, network links, pressure-stall information (PSI)
//   limits     for each resource: the configured value (a hard upper bound that is never
//              exceeded), or an automatic value with the reason; requests that cannot be
//              met (e.g. more connections than file descriptors) carry a warning
//   control    per-dimension pressure (memory, CPU, disk, descriptors, connections,
//              network, disk latency, replica lag) with thresholds, hysteresis and a cooldown; drives the admission
//              gates (common/admission.hpp), pool growth and optional background work
//   advise     consumer-scaling recommendations per queue (Little's law + backlog drain)
//              and a capacity score that cluster peers use for distribution
//
// Nothing here creates consumers or nodes: those are separate processes. RStratix
// publishes what is needed (API, metrics) so an orchestrator can act on it.
#include <boost/json.hpp>
#include <cstdint>
#include <deque>
#include <map>
#include <mutex>
#include <string>

#include "rstratix/common/admission.hpp"
#include "rstratix/common/metrics.hpp"

namespace rstratix::node {

class Runtime;

struct Capacity {
  unsigned cores_online = 0, cores_allowed = 0;
  double cpu_quota_cores = 0;  // cgroup cpu.max (0 = none)
  std::uint64_t memory_total = 0, memory_available = 0, cgroup_memory_max = 0;
  std::uint64_t disk_total = 0, disk_available = 0;
  std::uint64_t fd_soft = 0, fd_hard = 0, nr_open = 0, file_max = 0;
  std::string port_range;
  std::uint64_t somaxconn = 0;
  struct Link {
    std::string name;
    std::int64_t speed_mbps = 0;
  };
  std::vector<Link> links;
  std::map<std::string, double> psi;  // "some avg10" per resource, when the kernel provides it
  double effective_cores() const;
  std::uint64_t effective_memory() const;
  boost::json::object to_json() const;
};

struct Limit {
  std::uint64_t value = 0;       // effective value (meaningful unless unlimited)
  bool unlimited = false;
  std::uint64_t configured = 0;  // administrator's value (0 = not configured)
  std::string source;            // configured | auto | unlimited
  std::string reason, warning;
  boost::json::object to_json() const;
};

// The value the memory pressure level is computed from (percent of the memory budget).
// It is the broker's own memory (RSS) against its budget. A host short of memory (under
// `host_low_pct` % available) raises it to at least `high_pct` (producers slowed, pool
// growth frozen), and to `critical_pct` (publishes refused) only while the broker itself
// holds at least `critical_own_pct` % of its budget: when other processes took the
// memory, refusing publishes frees nothing and only fails producers.
// Defaults: host_memory_low_pct 5, host_memory_critical_own_pct 40.
double memory_pressure_pct(double own_pct, std::uint64_t host_total, std::uint64_t host_available, double high_pct,
                           double critical_pct, double host_low_pct = 5, double critical_own_pct = 40);

// The pause per publish for the next control interval, from the current one: `base` while
// pressure is elevated; doubling up to `max` while it is critical; halving once it eases,
// so producers return gradually (0 = no pause).
std::uint32_t next_publish_delay_us(std::uint32_t current, Pressure level, std::uint32_t base, std::uint32_t max);

class ResourceManager {
 public:
  explicit ResourceManager(Runtime& rt);

  void tick();  // one control-loop iteration (resource-manager service)
  void reconfigure();  // recompute effective limits now (after a configuration change)

  boost::json::object resources() const;    // GET /api/v1/resources
  boost::json::object scaling() const;      // GET /api/v1/scaling
  boost::json::object protection() const;   // GET /api/v1/protection
  boost::json::object distribution() const; // GET /api/v1/distribution
  boost::json::object metrics() const;      // GET /api/v1/metrics/resources
  boost::json::object capacity_summary() const;  // gossiped to peers

  // Effective core budget (I/O threads and pools size themselves from it).
  unsigned core_budget() const;
  bool background_reduced() const { return background_reduced_.load(std::memory_order_relaxed); }

 private:
  struct Dim {
    Pressure level = Pressure::ok;
    double value_pct = 0, high = 0, critical = 0;
    std::int64_t changed_at = 0;
  };
  void detect_locked();
  void compute_limits_locked();
  void measure_locked(std::int64_t now);
  void update_pressure_locked(std::int64_t now);
  void apply_actions_locked(std::int64_t now);
  void advise_consumers_locked(std::int64_t now);
  void event_locked(std::int64_t now, const char* kind, std::string message);
  void set_level_locked(const char* name, Dim& d, double value, double high, double critical, bool inverted, std::int64_t now);
  Pressure overall_locked() const;
  double capacity_score_locked() const;

  Runtime& rt_;
  mutable std::mutex mu_;
  Capacity cap_;
  std::map<std::string, Limit> limits_;
  std::map<std::string, Dim> dims_;
  boost::json::object usage_;
  boost::json::array consumers_;
  std::deque<boost::json::object> history_;
  std::int64_t last_tick_ = 0, last_detect_ = 0;
  // measurement state
  std::uint64_t prev_cpu_ticks_ = 0, prev_io_r_ = 0, prev_io_w_ = 0, prev_net_in_ = 0, prev_net_out_ = 0;
  std::int64_t prev_mono_us_ = 0;
  double cpu_ewma_ = 0, sync_ewma_ms_ = 0;
  std::uint64_t prev_lag_ = 0;
  metrics::Histogram::Snapshot prev_sync_[2];
  std::uint64_t fd_base_ = 0, rss_base_ = 0;
  double per_conn_bytes_ = 6144;  // refined from measurements once enough connections exist
  std::map<std::string, std::pair<std::uint64_t, std::uint64_t>> queue_prev_;  // published, acked
  // action state
  PublishGate gate_ = PublishGate::accept;
  bool conn_closed_ = false, frozen_ = false;
  std::atomic<bool> background_reduced_{false};
};

}  // namespace rstratix::node
