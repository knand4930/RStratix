#include "rstratix/node/resources.hpp"

#include "rstratix/node/replication.hpp"

#include <sched.h>
#include <sys/resource.h>
#include <sys/statvfs.h>
#include <unistd.h>

#include <algorithm>
#include <cmath>
#include <filesystem>
#include <format>
#include <fstream>
#include <limits>
#include <sstream>

#include "rstratix/broker/broker.hpp"
#include "rstratix/common/clock.hpp"
#include "rstratix/common/exec.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/common/metrics.hpp"
#include "rstratix/node/runtime.hpp"

namespace rstratix::node {
namespace fs = std::filesystem;
namespace json = boost::json;

namespace {

std::string slurp(const std::string& p) {
  std::ifstream in(p);
  std::stringstream ss;
  ss << in.rdbuf();
  return ss.str();
}
std::uint64_t read_u64(const std::string& p) {
  std::uint64_t v = 0;
  std::ifstream in(p);
  in >> v;
  return v;
}
std::uint64_t meminfo(const std::string& text, std::string_view key) {
  auto pos = text.find(key);
  if (pos == std::string::npos) return 0;
  std::istringstream in(text.substr(pos + key.size() + 1));
  std::uint64_t kb = 0;
  in >> kb;
  return kb * 1024;
}
// cgroup v2 directory of this process ("" when not on cgroup v2).
std::string cgroup_dir() {
  std::istringstream in(slurp("/proc/self/cgroup"));
  for (std::string line; std::getline(in, line);)
    if (line.starts_with("0::")) return "/sys/fs/cgroup" + line.substr(3);
  return {};
}
std::string fmt_bytes(double b) {
  const char* u[] = {"B", "KiB", "MiB", "GiB", "TiB"};
  int i = 0;
  while (b >= 1024 && i < 4) b /= 1024, ++i;
  return std::format("{:.1f} {}", b, u[i]);
}
std::string fmt_count(std::uint64_t n) {
  auto s = std::to_string(n);
  for (int i = static_cast<int>(s.size()) - 3; i > 0; i -= 3) s.insert(static_cast<std::size_t>(i), ",");
  return s;
}
constexpr std::uint64_t kUnlimited = std::numeric_limits<std::uint64_t>::max();
bool is_unlimited(std::uint64_t v) { return v >= (kUnlimited >> 1); }  // any "unlimited" sentinel of any width

}  // namespace

double memory_pressure_pct(double own_pct, std::uint64_t host_total, std::uint64_t host_available, double high_pct,
                           double critical_pct, double host_low_pct, double critical_own_pct) {
  if (!host_total || static_cast<double>(host_available) >= static_cast<double>(host_total) * host_low_pct / 100) return own_pct;
  return std::max(own_pct, own_pct >= critical_own_pct ? critical_pct : high_pct);
}

// ------------------------------------------------------------------ Capacity
double Capacity::effective_cores() const {
  double c = cores_allowed ? cores_allowed : cores_online;
  if (cpu_quota_cores > 0) c = std::min(c, cpu_quota_cores);
  return std::max(c, 1.0);
}
std::uint64_t Capacity::effective_memory() const {
  return cgroup_memory_max ? std::min(cgroup_memory_max, memory_total) : memory_total;
}
json::object Capacity::to_json() const {
  json::array l;
  for (auto& k : links) l.push_back(json::object{{"name", k.name}, {"speed_mbps", k.speed_mbps}});
  json::object p;
  for (auto& [k, v] : psi) p[k] = v;
  return {{"cores_online", cores_online},   {"cores_allowed", cores_allowed}, {"cpu_quota_cores", cpu_quota_cores},
          {"memory_total", memory_total},   {"memory_available", memory_available}, {"cgroup_memory_max", cgroup_memory_max},
          {"disk_total", disk_total},       {"disk_available", disk_available}, {"fd_soft", fd_soft},
          {"fd_hard", fd_hard},             {"nr_open", nr_open},           {"file_max", file_max},
          {"port_range", port_range},       {"somaxconn", somaxconn},       {"net_links", std::move(l)},
          {"psi", std::move(p)}};
}

json::object Limit::to_json() const {
  json::object o{{"value", unlimited ? json::value(nullptr) : json::value(value)},
                 {"configured", configured ? json::value(configured) : json::value(nullptr)},
                 {"source", source},
                 {"reason", reason}};
  if (!warning.empty()) o["warning"] = warning;
  return o;
}

// ------------------------------------------------------------------ ResourceManager
ResourceManager::ResourceManager(Runtime& rt) : rt_(rt) {
  std::lock_guard lk(mu_);
  detect_locked();
  compute_limits_locked();
  usage_ = json::object{};
}

unsigned ResourceManager::core_budget() const {
  std::lock_guard lk(mu_);
  auto it = limits_.find("cores");
  return it == limits_.end() ? std::max(1u, static_cast<unsigned>(cap_.effective_cores()))
                             : static_cast<unsigned>(std::max<std::uint64_t>(1, it->second.value));
}

std::uint32_t next_publish_delay_us(std::uint32_t current, Pressure level, std::uint32_t base, std::uint32_t max) {
  max = std::max(max, base);
  if (level == Pressure::critical)
    return static_cast<std::uint32_t>(std::min<std::uint64_t>(max, std::max<std::uint64_t>(2ull * current, 4ull * base)));
  std::uint32_t half = current / 2;
  if (level == Pressure::elevated) return std::min(max, std::max(half, base));
  return half * 8ull < base ? 0 : half;
}

void ResourceManager::detect_locked() {
  auto c = rt_.config();
  Capacity k;
  k.cores_online = static_cast<unsigned>(std::max(1L, ::sysconf(_SC_NPROCESSORS_ONLN)));
  cpu_set_t set;
  CPU_ZERO(&set);
  if (::sched_getaffinity(0, sizeof(set), &set) == 0) k.cores_allowed = static_cast<unsigned>(CPU_COUNT(&set));
  auto cg = cgroup_dir();
  if (!cg.empty()) {
    std::istringstream cpu(slurp(cg + "/cpu.max"));
    std::string quota;
    double period = 0;
    if (cpu >> quota >> period && quota != "max" && period > 0) k.cpu_quota_cores = std::stod(quota) / period;
    auto mm = slurp(cg + "/memory.max");
    if (!mm.empty() && !mm.starts_with("max")) k.cgroup_memory_max = std::stoull(mm);
  }
  auto mi = slurp("/proc/meminfo");
  k.memory_total = meminfo(mi, "MemTotal:");
  k.memory_available = meminfo(mi, "MemAvailable:");
  struct statvfs sv {};
  if (::statvfs(c.data_dir.c_str(), &sv) == 0) {
    k.disk_total = static_cast<std::uint64_t>(sv.f_blocks) * sv.f_frsize;
    k.disk_available = static_cast<std::uint64_t>(sv.f_bavail) * sv.f_frsize;
  }
  rlimit rl{};
  if (::getrlimit(RLIMIT_NOFILE, &rl) == 0) {
    k.fd_soft = rl.rlim_cur == RLIM_INFINITY ? kUnlimited : rl.rlim_cur;
    k.fd_hard = rl.rlim_max == RLIM_INFINITY ? kUnlimited : rl.rlim_max;
  }
  k.nr_open = read_u64("/proc/sys/fs/nr_open");
  k.file_max = read_u64("/proc/sys/fs/file-max");
  {
    std::istringstream pr(slurp("/proc/sys/net/ipv4/ip_local_port_range"));
    std::uint64_t lo = 0, hi = 0;
    if (pr >> lo >> hi) k.port_range = std::format("{}-{}", lo, hi);
  }
  k.somaxconn = read_u64("/proc/sys/net/core/somaxconn");
  std::error_code ec;
  for (auto& e : fs::directory_iterator("/sys/class/net", ec)) {
    auto name = e.path().filename().string();
    if (name == "lo") continue;
    if (slurp(e.path().string() + "/operstate").starts_with("up")) {
      std::int64_t speed = 0;
      std::ifstream sp(e.path() / "speed");
      sp >> speed;
      k.links.push_back({name, speed > 0 ? speed : 0});
    }
  }
  for (auto* r : {"cpu", "memory", "io"}) {
    auto t = slurp(std::string("/proc/pressure/") + r);
    if (auto p = t.find("avg10="); p != std::string::npos) k.psi[r] = std::atof(t.c_str() + p + 6);
  }
  cap_ = std::move(k);
}

void ResourceManager::compute_limits_locked() {
  auto c = rt_.config();
  std::map<std::string, Limit> L;

  // cores
  {
    Limit l;
    auto eff = cap_.effective_cores();
    auto detected = static_cast<std::uint64_t>(std::floor(eff));
    if (c.max_cores && !is_unlimited(c.max_cores)) {
      l.configured = c.max_cores;
      l.source = "configured";
      l.value = std::min<std::uint64_t>(c.max_cores, std::max<std::uint64_t>(1, detected));
      l.reason = std::format("configured max_cores = {}", c.max_cores);
      if (c.max_cores > detected)
        l.warning = std::format("requested {} cores but only {} are available to this process (affinity/cgroup quota); using {}",
                                c.max_cores, detected, l.value);
    } else {
      l.source = "auto";
      l.value = std::max<std::uint64_t>(1, detected);
      l.reason = cap_.cpu_quota_cores > 0 ? std::format("cgroup CPU quota of {:.2f} cores", cap_.cpu_quota_cores)
                                          : std::format("{} cores available to this process", l.value);
    }
    L["cores"] = l;
  }
  // memory budget
  auto physical = cap_.effective_memory();
  {
    Limit l;
    if (c.max_memory && !is_unlimited(c.max_memory)) {
      l.configured = c.max_memory;
      l.source = "configured";
      l.value = physical ? std::min(c.max_memory, physical) : c.max_memory;
      l.reason = "configured max_memory = " + fmt_bytes(static_cast<double>(c.max_memory));
      if (physical && c.max_memory > physical)
        l.warning = std::format("requested {} but only {} exists ({}); the budget is {}", fmt_bytes(static_cast<double>(c.max_memory)),
                                fmt_bytes(static_cast<double>(physical)), cap_.cgroup_memory_max ? "cgroup limit" : "RAM",
                                fmt_bytes(static_cast<double>(l.value)));
    } else {
      l.source = "auto";
      l.value = physical * (100 - std::min<std::uint32_t>(c.memory_reserve_pct, 90)) / 100;
      l.reason = std::format("{} {} minus {}% left to the OS", fmt_bytes(static_cast<double>(physical)),
                             cap_.cgroup_memory_max ? "cgroup limit" : "RAM", c.memory_reserve_pct);
    }
    L["memory"] = l;
  }
  // connections: file descriptors are a hard limit; memory a soft one
  {
    Limit l;
    auto fds = cap_.fd_soft;
    std::uint64_t fd_cap = is_unlimited(fds) ? kUnlimited : (fds > 512 ? fds - std::max<std::uint64_t>(256, fds / 50) : fds / 2);
    std::uint64_t mem_cap = static_cast<std::uint64_t>(static_cast<double>(L["memory"].value) * 0.6 / per_conn_bytes_);
    auto configured = c.max_connections;
    if (configured && is_unlimited(configured)) {
      l.unlimited = true;
      l.source = "unlimited";
      l.reason = "max_connections = unlimited (only the operating system limits apply)";
      if (!is_unlimited(fd_cap)) l.warning = std::format("the process can still open at most ~{} sockets (RLIMIT_NOFILE {})", fmt_count(fd_cap), fmt_count(fds));
    } else if (configured) {
      l.configured = configured;
      l.source = "configured";
      l.value = std::min<std::uint64_t>(configured, fd_cap);
      l.reason = "configured max_connections = " + fmt_count(configured);
      if (configured > fd_cap)
        l.warning = std::format("requested {} but RLIMIT_NOFILE is {}: at most {} connections are possible. Raise LimitNOFILE (systemd) / ulimit -n "
                                "(and fs.nr_open) or add nodes", fmt_count(configured), fmt_count(fds), fmt_count(fd_cap));
      else if (configured > mem_cap)
        l.warning = std::format("{} connections need about {} at {:.1f} KB each, more than 60% of the memory budget ({}); "
                                "memory pressure will close admission before the limit is reached",
                                fmt_count(configured), fmt_bytes(static_cast<double>(configured) * per_conn_bytes_), per_conn_bytes_ / 1024,
                                fmt_bytes(static_cast<double>(L["memory"].value)));
    } else {
      l.source = "auto";
      l.value = std::min(fd_cap, mem_cap);
      l.reason = l.value == fd_cap
                     ? std::format("file descriptors: RLIMIT_NOFILE {} minus a reserve", fmt_count(fds))
                     : std::format("memory: 60% of the {} budget at ~{:.1f} KB per connection", fmt_bytes(static_cast<double>(L["memory"].value)),
                                   per_conn_bytes_ / 1024);
    }
    L["connections"] = l;
  }
  auto count_limit = [&](const char* name, std::uint64_t configured, const char* key, std::string auto_reason) {
    Limit l;
    if (configured && !is_unlimited(configured)) {
      l.configured = configured;
      l.source = "configured";
      l.value = configured;
      l.reason = std::format("configured {} = {}", key, fmt_count(configured));
    } else {
      l.unlimited = true;
      l.source = configured ? "unlimited" : "auto";
      l.reason = configured ? std::format("{} = unlimited", key) : std::move(auto_reason);
    }
    L[name] = l;
  };
  count_limit("workers", c.max_workers, "max_workers",
              "no fixed cap: each consumer is bounded by its connection, prefetch and the connection limit");
  count_limit("tasks", c.max_tasks, "max_tasks",
              "no fixed cap: queues refuse new messages while memory or disk pressure is critical (nothing accepted is dropped)");
  {
    Limit l;
    auto cores = static_cast<unsigned>(L["cores"].value);
    if (c.exec_blocking_threads) {
      l.configured = c.exec_blocking_threads;
      l.source = "configured";
      l.value = c.exec_blocking_threads;
      l.reason = "configured exec_blocking_threads (maximum; the pool grows and shrinks below it)";
    } else {
      l.source = "auto";
      l.value = std::clamp(cores, 2u, 32u);
      l.reason = "follows the core budget (blocking work waits on I/O); grows on demand, idle threads retire";
    }
    L["blocking_threads"] = l;
  }
  // changes are history events
  for (auto& [name, l] : L) {
    auto it = limits_.find(name);
    if (it == limits_.end() || it->second.value != l.value || it->second.unlimited != l.unlimited || it->second.source != l.source) {
      if (it != limits_.end())
        event_locked(now_ms(), "limit",
                     std::format("{}: {} ({}){}", name, l.unlimited ? std::string("unlimited") : fmt_count(l.value), l.source,
                                 l.warning.empty() ? "" : " - " + l.warning));
      if (!l.warning.empty() && (it == limits_.end() || it->second.warning != l.warning))
        log::emit(log::Level::warn, "resources", "limit cannot be fully applied", {{"limit", name}, {"detail", l.warning}});
    }
  }
  limits_ = std::move(L);

  // apply to the admission gates and pools
  auto& adm = rt_.broker().admission();
  auto lim = [&](const char* n) { return limits_[n].unlimited ? 0 : limits_[n].value; };
  // With automatic scaling off, only the administrator's own limits are enforced.
  bool autos = c.resources_auto_scaling;
  auto conn = limits_["connections"];
  adm.max_connections = conn.unlimited || (!autos && conn.source == "auto") ? 0 : conn.value;
  adm.max_workers = lim("workers");
  adm.max_tasks = lim("tasks");
  std::string e;
  if (!exec::Router::instance().configure({c.exec_blocking_threads, c.exec_compute_threads, c.exec_queue_limit, c.exec_routes,
                                           static_cast<unsigned>(limits_["cores"].value)},
                                          &e))
    log::emit(log::Level::warn, "resources", "execution routes not applied", {{"error", e}});
}

void ResourceManager::measure_locked(std::int64_t now) {
  auto mono = mono_us();
  double dt = prev_mono_us_ ? static_cast<double>(mono - prev_mono_us_) / 1e6 : 0;
  prev_mono_us_ = mono;
  auto rate = [&](std::uint64_t cur, std::uint64_t& prev) {
    double r = dt > 0 && cur >= prev && prev ? static_cast<double>(cur - prev) / dt : 0.0;
    prev = cur;
    return r;
  };
  // CPU (process), smoothed so one busy second does not flip a pressure level
  std::uint64_t ticks = 0;
  {
    auto st = slurp("/proc/self/stat");
    auto rp = st.rfind(')');
    std::istringstream in(rp == std::string::npos ? std::string() : st.substr(rp + 2));
    std::string f;
    for (int i = 0; i < 11 && in >> f; ++i) {}
    std::uint64_t ut = 0, stt = 0;
    in >> ut >> stt;
    ticks = ut + stt;
  }
  double cpu_pct = 0;
  if (dt > 0 && prev_cpu_ticks_ && ticks >= prev_cpu_ticks_)
    cpu_pct = 100.0 * static_cast<double>(ticks - prev_cpu_ticks_) / static_cast<double>(::sysconf(_SC_CLK_TCK)) / dt;
  prev_cpu_ticks_ = ticks;
  cpu_ewma_ = cpu_ewma_ == 0 ? cpu_pct : cpu_ewma_ * 0.6 + cpu_pct * 0.4;
  // memory
  std::uint64_t rss = 0;
  {
    std::istringstream sm(slurp("/proc/self/statm"));
    std::uint64_t size = 0, res = 0;
    sm >> size >> res;
    rss = res * static_cast<std::uint64_t>(::sysconf(_SC_PAGESIZE));
  }
  auto& b = rt_.broker();
  // The cache has its own limit (cache_max_memory) and evicts within it: its memory must
  // not make the broker slow or refuse publishes, so it is left out of the pressure figure.
  std::uint64_t cache_bytes = b.cache().used_memory();
  std::uint64_t own = rss > cache_bytes ? rss - cache_bytes : 0;
  auto conns = b.connections().active();
  // file descriptors: counting /proc/self/fd is O(n); with many connections estimate
  // from the connection count and the descriptors in use before them.
  std::uint64_t fds = 0;
  if (conns < 20'000) {
    std::error_code ec;
    for (auto it = fs::directory_iterator("/proc/self/fd", ec); !ec && it != fs::directory_iterator(); it.increment(ec)) ++fds;
    fd_base_ = fds > conns ? fds - conns : fds;
  } else {
    fds = fd_base_ + conns;
  }
  if (!rss_base_ || conns < 10) rss_base_ = rss;
  if (conns >= 1000 && rss > rss_base_) per_conn_bytes_ = std::clamp(static_cast<double>(rss - rss_base_) / static_cast<double>(conns), 2048.0, 262144.0);
  // I/O rates
  std::uint64_t io_r = 0, io_w = 0;
  {
    std::istringstream io(slurp("/proc/self/io"));
    for (std::string k; io >> k;) {
      std::uint64_t v = 0;
      io >> v;
      if (k == "read_bytes:") io_r = v;
      if (k == "write_bytes:") io_w = v;
    }
  }
  auto& reg = metrics::Registry::global();
  auto net_in = reg.counter("rstratix_net_bytes_in_total").value(), net_out = reg.counter("rstratix_net_bytes_out_total").value();
  // Durable writes: 90th percentile of this interval, the slower of the group-commit and
  // segment syncs, large ones per 16 MiB. A few syncs say little, so an interval with under 4 counts as quiet.
  double sync_ms = 0;
  {
    static metrics::Histogram* h[2] = {&reg.histogram("rstratix_disk_latency_seconds"), &reg.histogram("rstratix_fsync_seconds")};
    for (int i = 0; i < 2; ++i) {
      auto s = h[i]->snapshot();
      if (last_tick_)
        if (auto d = s.delta(prev_sync_[i]); d.count >= 4) sync_ms = std::max(sync_ms, static_cast<double>(d.quantile_us(0.90)) / 1000.0);
      prev_sync_[i] = s;
    }
    sync_ewma_ms_ = sync_ewma_ms_ * 0.6 + sync_ms * 0.4;
  }
  // Seen twice in a row: a node that is back from a restart catches up in much less than an
  // interval, and slowing producers for the whole cooldown would only cost throughput.
  std::uint64_t lag_now = rt_.replication() ? rt_.replication()->max_follower_lag() : 0;
  auto lag = std::min(lag_now, std::exchange(prev_lag_, lag_now));
  auto& adm = b.admission();
  auto lim = [&](const char* n) -> double {
    auto& l = limits_[n];
    return l.unlimited ? 0 : static_cast<double>(l.value);
  };
  auto pct = [](double v, double of) { return of > 0 ? 100.0 * v / of : 0.0; };
  double disk_used = cap_.disk_total ? 100.0 - pct(static_cast<double>(cap_.disk_available), static_cast<double>(cap_.disk_total)) : 0;
  usage_ = json::object{{"cpu_pct", cpu_ewma_},
                        {"cpu_pct_of_budget", pct(cpu_ewma_, 100.0 * lim("cores"))},
                        {"rss_bytes", rss},
                        {"memory_pct", pct(static_cast<double>(own), lim("memory"))},
                        {"cache_bytes", cache_bytes},
                        {"connections", conns},
                        {"connections_pct", pct(static_cast<double>(conns), lim("connections"))},
                        {"bytes_per_connection", per_conn_bytes_},
                        {"fds_used", fds},
                        {"fds_pct", pct(static_cast<double>(fds), is_unlimited(cap_.fd_soft) ? 0 : static_cast<double>(cap_.fd_soft))},
                        {"disk_used_pct", disk_used},
                        {"workers", adm.workers.load()},
                        {"tasks_pending", adm.tasks.load()},
                        {"tasks_pct", pct(static_cast<double>(adm.tasks.load()), lim("tasks"))},
                        {"net_in_bps", rate(net_in, prev_net_in_)},
                        {"net_out_bps", rate(net_out, prev_net_out_)},
                        {"disk_read_bps", rate(io_r, prev_io_r_)},
                        {"disk_write_bps", rate(io_w, prev_io_w_)},
                        {"disk_sync_ms", sync_ewma_ms_},
                        {"replica_lag", lag},
                        {"system_memory_available", cap_.memory_available}};
  (void)now;
}

void ResourceManager::set_level_locked(const char* name, Dim& d, double value, double high, double critical, bool inverted,
                                       std::int64_t now) {
  // inverted: lower is worse (free disk space)
  auto c = rt_.config();
  double hyst = c.scaling_hysteresis_pct;
  auto worse = [&](double v, double t) { return inverted ? v <= t : v >= t; };
  auto clear = [&](double v, double t) { return inverted ? v > t + hyst : v < t - hyst; };
  Pressure target = worse(value, critical) ? Pressure::critical : worse(value, high) ? Pressure::elevated : Pressure::ok;
  Pressure next = d.level;
  if (target > d.level) {
    next = target;  // escalate immediately: protection must not wait
  } else if (target < d.level && now - d.changed_at >= static_cast<std::int64_t>(c.scaling_cooldown_ms)) {
    // de-escalate one step, only once clearly below the threshold and after the cooldown
    double thr = d.level == Pressure::critical ? critical : high;
    if (clear(value, thr)) next = static_cast<Pressure>(static_cast<int>(d.level) - 1);
  }
  d.value_pct = value;
  d.high = high;
  d.critical = critical;
  if (next != d.level) {
    event_locked(now, "pressure", std::format("{} pressure {} -> {} ({:.1f}%)", name, pressure_name(d.level), pressure_name(next), value));
    log::emit(next > d.level ? log::Level::warn : log::Level::info, "resources", std::format("{} pressure {}", name, pressure_name(next)),
              {{"value_pct", std::format("{:.1f}", value)}});
    d.level = next;
    d.changed_at = now;
  }
}

void ResourceManager::update_pressure_locked(std::int64_t now) {
  auto c = rt_.config();
  auto num = [&](const char* k) { return usage_.contains(k) ? usage_.at(k).to_number<double>() : 0.0; };
  // memory: share of the budget; a host running short counts as well (memory_pressure_pct)
  double mem = memory_pressure_pct(num("memory_pct"), cap_.memory_total, cap_.memory_available, c.memory_high_pct,
                                   c.memory_critical_pct, c.host_memory_low_pct, c.host_memory_critical_own_pct);
  set_level_locked("memory", dims_["memory"], mem, c.memory_high_pct, c.memory_critical_pct, false, now);
  set_level_locked("cpu", dims_["cpu"], num("cpu_pct_of_budget"), c.cpu_high_pct, c.cpu_critical_pct, false, now);
  set_level_locked("disk", dims_["disk"], 100.0 - num("disk_used_pct"), c.disk_free_low_pct, c.disk_free_critical_pct, true, now);
  set_level_locked("fds", dims_["fds"], num("fds_pct"), c.fd_high_pct, c.fd_critical_pct, false, now);
  set_level_locked("connections", dims_["connections"], num("connections_pct"), c.connections_high_pct, 100, false, now);
  double net = 0;
  std::int64_t speed = 0;
  for (auto& l : cap_.links) speed += l.speed_mbps;
  if (speed > 0) net = 100.0 * (num("net_in_bps") + num("net_out_bps")) * 8 / (static_cast<double>(speed) * 1e6);
  set_level_locked("network", dims_["network"], net, 85, 95, false, now);
  // Rated as a share of the critical value, so hysteresis works as for the others.
  auto scaled = [&](const char* name, double value, double high, double critical) {
    if (high <= 0) value = 0, high = critical = 100;  // off
    set_level_locked(name, dims_[name], 100.0 * value / critical, 100.0 * high / critical, 100, false, now);
  };
  scaled("disk_latency", num("disk_sync_ms"), c.disk_latency_high_ms, c.disk_latency_critical_ms);
  scaled("replica_lag", num("replica_lag"), static_cast<double>(c.replica_lag_high), static_cast<double>(c.replica_lag_critical));
}

Pressure ResourceManager::overall_locked() const {
  Pressure p = Pressure::ok;
  for (auto& [_, d] : dims_) p = std::max(p, d.level);
  return p;
}

void ResourceManager::apply_actions_locked(std::int64_t now) {
  auto c = rt_.config();
  auto& adm = rt_.broker().admission();
  auto lv = [&](const char* n) { return dims_[n].level; };
  if (!c.resources_auto_scaling) {  // only the administrator's limits apply
    adm.publish = PublishGate::accept;
    adm.publish_delay_us = 0;
    adm.connections_closed = false;
    exec::Router::instance().set_growth_frozen(false);
    background_reduced_ = false;
    gate_ = PublishGate::accept, conn_closed_ = frozen_ = false;
    return;
  }
  // Publishes: refuse while memory or disk is critical (accepting would risk the data
  // already stored); slow producers down while memory, disk, CPU, disk latency
  // or replica lag is elevated, more so while one is critical, and let them return gradually.
  PublishGate g = PublishGate::accept;
  if (lv("memory") == Pressure::critical || lv("disk") == Pressure::critical) g = PublishGate::reject;
  std::uint32_t delay = 0;
  if (c.overload_policy == "backpressure") {
    Pressure p = Pressure::ok;
    for (auto n : {"memory", "disk", "cpu", "disk_latency", "replica_lag"}) p = std::max(p, lv(n));
    delay = next_publish_delay_us(adm.publish_delay_us.load(std::memory_order_relaxed), p, c.backpressure_delay_ms * 1000,
                                  c.backpressure_max_delay_ms * 1000);
    if (g == PublishGate::accept && delay) g = PublishGate::delay;
  }
  adm.publish_delay_us = delay;
  bool closed = lv("memory") == Pressure::critical || lv("fds") == Pressure::critical;
  bool frozen = lv("memory") >= Pressure::elevated || lv("cpu") == Pressure::critical;
  bool reduced = overall_locked() >= Pressure::elevated;
  if (g != gate_) {
    event_locked(now, "protection", std::format("publish gate: {}", g == PublishGate::reject ? "rejecting" : g == PublishGate::delay ? "delaying producers" : "normal"));
    gate_ = g;
  }
  if (closed != conn_closed_) {
    event_locked(now, "protection", closed ? "new connections refused (memory or descriptors critical)" : "accepting new connections again");
    conn_closed_ = closed;
  }
  if (frozen != frozen_) {
    event_locked(now, "scaling", frozen ? "worker pools: growth frozen" : "worker pools: growth allowed");
    frozen_ = frozen;
  }
  if (reduced != background_reduced_) event_locked(now, "scaling", reduced ? "optional background work reduced (stream compaction deferred)" : "background work back to normal");
  adm.publish = g;
  adm.connections_closed = closed;
  exec::Router::instance().set_growth_frozen(frozen);
  background_reduced_ = reduced;
}

void ResourceManager::advise_consumers_locked(std::int64_t now) {
  static auto& m_desired = metrics::Registry::global();
  auto c = rt_.config();
  json::array out;
  double dt = last_tick_ ? static_cast<double>(now - last_tick_) / 1000.0 : 0;
  std::map<std::string, std::pair<std::uint64_t, std::uint64_t>> next;  // published, acked
  for (auto& q : rt_.broker().queues()) {
    auto info = q->info();
    auto name = q->config().name;
    auto u = [&](const char* k) -> std::uint64_t { return info.contains(k) ? info.at(k).to_number<std::uint64_t>() : 0; };
    auto published = u("published"), acked = u("acked");
    double arrival = 0, ack = 0;
    if (auto it = queue_prev_.find(name); it != queue_prev_.end() && dt > 0) {
      arrival = static_cast<double>(published - std::min(published, it->second.first)) / dt;
      ack = static_cast<double>(acked - std::min(acked, it->second.second)) / dt;
    }
    next[name] = {published, acked};
    auto consumers = u("consumers");
    auto backlog = u("ready") + u("delayed");
    double proc_ms = info.contains("avg_processing_ms") ? info.at("avg_processing_ms").to_number<double>() : 0;
    // Little's law: concurrency needed = arrival rate x processing time; plus enough to
    // drain the backlog in ~60 s at the observed per-consumer rate.
    double needed = arrival * proc_ms / 1000.0;
    double per_consumer = consumers && ack > 0 ? ack / static_cast<double>(consumers) : (proc_ms > 0 ? 1000.0 / proc_ms : 0);
    double drain = backlog && per_consumer > 0 ? static_cast<double>(backlog) / (per_consumer * 60.0) : 0;
    std::uint64_t desired = static_cast<std::uint64_t>(std::ceil(needed + drain));
    std::string reason;
    if (backlog && desired == 0) desired = std::max<std::uint64_t>(1, consumers), reason = "backlog without processing-time data: keep at least one consumer";
    else if (desired > consumers) reason = std::format("arrival {:.1f}/s x {:.1f} ms processing + backlog {} needs ~{}", arrival, proc_ms, backlog, desired);
    else if (desired < consumers) reason = "consumers exceed demand; surplus can be released";
    else reason = "balanced";
    std::uint64_t mn = c.consumers_min, mx = c.consumers_max;
    if (desired < mn) desired = mn, reason += std::format(" (raised to consumers_min {})", mn);
    if (mx && desired > mx) desired = mx, reason += std::format(" (capped at consumers_max {})", mx);
    auto pf = u("prefetch_total");
    double util = pf ? 100.0 * static_cast<double>(u("unacked")) / static_cast<double>(pf) : (consumers ? 100.0 * static_cast<double>(u("unacked") > 0) : 0);
    m_desired.gauge("rstratix_queue_desired_consumers", "queue=\"" + name + "\"", "consumers needed to keep up (Little's law + backlog drain)")
        .set(static_cast<std::int64_t>(desired));
    out.push_back(json::object{{"queue", name},          {"consumers", consumers},   {"desired", desired},
                               {"min", mn},              {"max", mx ? json::value(mx) : json::value(nullptr)},
                               {"backlog", backlog},     {"arrival_ps", arrival},    {"ack_ps", ack},
                               {"avg_processing_ms", proc_ms}, {"utilization_pct", util}, {"reason", reason}});
  }
  queue_prev_ = std::move(next);
  consumers_ = std::move(out);
}

void ResourceManager::event_locked(std::int64_t now, const char* kind, std::string message) {
  history_.push_back(json::object{{"ts_ms", now}, {"kind", kind}, {"message", std::move(message)}});
  while (history_.size() > 200) history_.pop_front();
}

double ResourceManager::capacity_score_locked() const {
  // Remaining headroom on the most constrained dimension (0 = full, 1 = idle).
  double worst = 0;
  for (auto* k : {"cpu_pct_of_budget", "memory_pct", "connections_pct", "fds_pct"})
    if (usage_.contains(k)) worst = std::max(worst, usage_.at(k).to_number<double>());
  if (overall_locked() == Pressure::critical) worst = 100;
  return std::clamp(1.0 - worst / 100.0, 0.0, 1.0);
}

void ResourceManager::reconfigure() {
  std::lock_guard lk(mu_);
  compute_limits_locked();
}

void ResourceManager::tick() {
  std::lock_guard lk(mu_);
  auto now = now_ms();
  // Re-detect periodically: cgroup limits, RLIMIT_NOFILE and links can change at runtime.
  if (!last_detect_ || now - last_detect_ >= 5000) {
    detect_locked();
    last_detect_ = now;
  }
  compute_limits_locked();
  measure_locked(now);
  update_pressure_locked(now);
  apply_actions_locked(now);
  advise_consumers_locked(now);
  last_tick_ = now;
}

// ------------------------------------------------------------------ views
json::object ResourceManager::resources() const {
  std::lock_guard lk(mu_);
  json::object lim, pr;
  for (auto& [n, l] : limits_) lim[n] = l.to_json();
  for (auto& [n, d] : dims_) pr[n] = pressure_name(d.level);
  pr["overall"] = pressure_name(overall_locked());
  json::array h;
  for (auto& e : history_) h.push_back(e);
  return {{"auto_scaling", rt_.config().resources_auto_scaling},
          {"detected", cap_.to_json()},
          {"limits", std::move(lim)},
          {"usage", usage_},
          {"pressure", std::move(pr)},
          {"history", std::move(h)}};
}

json::object ResourceManager::metrics() const {
  std::lock_guard lk(mu_);
  json::object pr;
  for (auto& [n, d] : dims_) pr[n] = pressure_name(d.level);
  pr["overall"] = pressure_name(overall_locked());
  return {{"ts_ms", last_tick_}, {"usage", usage_}, {"pressure", std::move(pr)}};
}

json::object ResourceManager::scaling() const {
  auto c = rt_.config();
  auto ex = exec::Router::instance().stats();
  std::lock_guard lk(mu_);
  json::array dec;
  for (auto& e : history_)
    if (e.at("kind") == "scaling" || e.at("kind") == "limit") dec.push_back(e);
  return {{"auto_scaling", c.resources_auto_scaling},
          {"interval_ms", c.resource_interval_ms},
          {"cooldown_ms", c.scaling_cooldown_ms},
          {"hysteresis_pct", c.scaling_hysteresis_pct},
          {"thresholds", json::object{{"memory_high_pct", c.memory_high_pct}, {"memory_critical_pct", c.memory_critical_pct},
                                      {"cpu_high_pct", c.cpu_high_pct}, {"cpu_critical_pct", c.cpu_critical_pct},
                                      {"disk_free_low_pct", c.disk_free_low_pct}, {"disk_free_critical_pct", c.disk_free_critical_pct},
                                      {"fd_high_pct", c.fd_high_pct}, {"fd_critical_pct", c.fd_critical_pct},
                                      {"connections_high_pct", c.connections_high_pct}}},
          {"core_budget", limits_.contains("cores") ? limits_.at("cores").value : 0},
          {"io_threads", rt_.io_thread_count()},
          {"pools", ex["pools"]},
          {"consumers", consumers_},
          {"decisions", std::move(dec)}};
}

json::object ResourceManager::protection() const {
  auto c = rt_.config();
  auto& adm = rt_.broker().admission();
  std::lock_guard lk(mu_);
  json::object dims;
  for (auto& [n, d] : dims_)
    dims[n] = json::object{{"level", pressure_name(d.level)}, {"value_pct", d.value_pct}, {"high_pct", d.high}, {"critical_pct", d.critical},
                           {"since_ms", d.changed_at}};
  dims["disk"].as_object()["note"] = "value is free space; lower is worse";
  auto g = adm.publish.load();
  return {{"state", pressure_name(overall_locked())},
          {"auto_scaling", c.resources_auto_scaling},
          {"policy", c.overload_policy},
          {"dimensions", std::move(dims)},
          {"actions", json::object{{"connections", adm.connections_closed.load() ? "closed" : "open"},
                                   {"publish", g == PublishGate::reject ? "rejecting" : g == PublishGate::delay ? "delayed" : "normal"},
                                   {"publish_delay_ms", static_cast<double>(adm.publish_delay_us.load()) / 1000.0},
                                   {"background", background_reduced_ ? "reduced" : "normal"},
                                   {"blocking_pool_growth", frozen_ ? "frozen" : "allowed"}}},
          {"limits", json::object{{"max_connections", adm.max_connections.load()},
                                  {"max_workers", adm.max_workers.load()},
                                  {"max_tasks", adm.max_tasks.load()}}},
          {"counters", json::object{{"connections_rejected", adm.connections_rejected.load()},
                                    {"publishes_delayed", adm.publishes_delayed.load()},
                                    {"publishes_rejected", adm.publishes_rejected.load()},
                                    {"tasks_rejected", adm.tasks_rejected.load()},
                                    {"workers_rejected", adm.workers_rejected.load()}}}};
}

json::object ResourceManager::capacity_summary() const {
  std::lock_guard lk(mu_);
  auto conn = limits_.contains("connections") ? limits_.at("connections") : Limit{};
  return {{"score", capacity_score_locked()},
          {"pressure", pressure_name(overall_locked())},
          {"max_connections", conn.unlimited ? json::value(nullptr) : json::value(conn.value)},
          {"connections_pct", usage_.contains("connections_pct") ? usage_.at("connections_pct") : json::value(0)},
          {"cores", limits_.contains("cores") ? limits_.at("cores").value : 0}};
}

json::object ResourceManager::distribution() const {
  json::array nodes;
  auto self_id = rt_.node_id();
  for (auto& m : rt_.cluster().members()) {
    auto cap = m.node_id == self_id ? capacity_summary() : jsonu::obj(m.summary, "capacity");
    nodes.push_back(json::object{{"node_id", m.node_id},
                                 {"state", std::string(to_string(m.state))},
                                 {"self", m.node_id == self_id},
                                 {"capacity_score", cap.contains("score") ? cap.at("score") : json::value(nullptr)},
                                 {"pressure", cap.contains("pressure") ? cap.at("pressure") : json::value("unknown")},
                                 {"connections", m.summary.contains("connections") ? m.summary.at("connections") : json::value(nullptr)},
                                 {"max_connections", cap.contains("max_connections") ? cap.at("max_connections") : json::value(nullptr)},
                                 {"cpu_pct", m.summary.contains("cpu_pct") ? m.summary.at("cpu_pct") : json::value(nullptr)},
                                 {"memory_pct", m.summary.contains("memory_pct") ? m.summary.at("memory_pct") : json::value(nullptr)},
                                 {"url", m.url}});
  }
  // Highest headroom first: where new connections and work should go.
  std::stable_sort(nodes.begin(), nodes.end(), [](const json::value& a, const json::value& b) {
    auto s = [](const json::value& v) { auto& o = v.as_object(); return o.at("capacity_score").is_number() ? o.at("capacity_score").to_number<double>() : -1.0; };
    return s(a) > s(b);
  });
  std::lock_guard lk(mu_);
  return {{"nodes", std::move(nodes)},
          {"strategy", "capacity-weighted: prefer the node with the most headroom on its most constrained resource"},
          {"consumers", consumers_}};
}

}  // namespace rstratix::node
