#include "rstratix/common/clock.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/node/runtime.hpp"
#include "rstratix/ops/sysinfo.hpp"

namespace rstratix::node {

namespace {
metrics::Counter& counter(const char* n) { return metrics::Registry::global().counter(n); }
metrics::Histogram& histogram(const char* n) { return metrics::Registry::global().histogram(n); }

json::object latency_json(const metrics::Histogram::Snapshot& d) {
  return json::object{{"count", d.count},
                      {"avg_ms", d.mean_us() / 1000.0},
                      {"p50_ms", static_cast<double>(d.quantile_us(0.50)) / 1000.0},
                      {"p95_ms", static_cast<double>(d.quantile_us(0.95)) / 1000.0},
                      {"p99_ms", static_cast<double>(d.quantile_us(0.99)) / 1000.0},
                      {"p999_ms", static_cast<double>(d.quantile_us(0.999)) / 1000.0},
                      {"p9999_ms", static_cast<double>(d.quantile_us(0.9999)) / 1000.0}};
}
}  // namespace

MetricsSampler::MetricsSampler(Runtime& rt) : rt_(rt) {}

void MetricsSampler::sample() {
  auto cfg = rt_.config();
  auto now = now_ms();
  auto mono = mono_us();
  double dt = prev_.mono_us ? static_cast<double>(mono - prev_.mono_us) / 1e6 : 0;
  auto rate = [&](std::uint64_t cur, std::uint64_t prev) { return dt > 0 && cur >= prev ? static_cast<double>(cur - prev) / dt : 0.0; };

  json::object s;
  s["ts_ms"] = now;
  s["node"] = rt_.node_id();
  s["uptime_s"] = static_cast<double>(now - rt_.started_at()) / 1000.0;

  // ---- process / OS
  auto ps = ops::process_stats();
  auto sys = ops::system_stats();
  auto ticks = static_cast<double>(ops::clock_ticks_per_second());
  auto cpu_ticks = ps.utime_ticks + ps.stime_ticks;
  double cpu_pct = dt > 0 ? 100.0 * static_cast<double>(cpu_ticks - prev_.cpu_ticks) / ticks / dt : 0;
  double sys_cpu = 0;
  if (prev_.sys_total && sys.cpu_total_ticks > prev_.sys_total) {
    auto tot = static_cast<double>(sys.cpu_total_ticks - prev_.sys_total), idle = static_cast<double>(sys.cpu_idle_ticks - prev_.sys_idle);
    sys_cpu = 100.0 * (1.0 - idle / tot);
  }
  auto mem_limit = sys.cgroup_mem_limit ? std::min(sys.cgroup_mem_limit, sys.mem_total) : sys.mem_total;
  auto own = ops::memory_use().own;
  s["process"] = json::object{{"pid", ps.pid},
                              {"cpu_pct", cpu_pct},
                              {"cpu_pct_of_host", sys.cpus ? cpu_pct / sys.cpus : cpu_pct},
                              {"rss_bytes", ps.rss_bytes},
                              {"own_memory_bytes", own},
                              {"threads", ps.threads},
                              {"open_fds", ps.open_fds},
                              {"fd_limit", ps.fd_limit},
                              {"started_at", ps.start_time_ms}};
  s["system"] = json::object{{"hostname", sys.hostname},
                             {"kernel", sys.kernel},
                             {"cpus", sys.cpus},
                             {"cpu_pct", sys_cpu},
                             {"mem_total", sys.mem_total},
                             {"mem_available", sys.mem_available},
                             {"mem_used_pct", sys.mem_total ? 100.0 * static_cast<double>(sys.mem_total - sys.mem_available) / static_cast<double>(sys.mem_total) : 0.0},
                             {"cgroup_mem_limit", sys.cgroup_mem_limit},
                             {"load1", sys.load1},
                             {"load5", sys.load5},
                             {"load15", sys.load15}};
  s["memory_pct"] = mem_limit ? 100.0 * static_cast<double>(own) / static_cast<double>(mem_limit) : 0.0;
  auto disk = ops::disk_stats(cfg.data_dir);
  s["disk"] = json::object{{"path", cfg.data_dir},
                           {"total", disk.total},
                           {"available", disk.available},
                           {"used_pct", disk.used_pct()},
                           {"read_bps", rate(ps.io_read_bytes, prev_.io_r)},
                           {"write_bps", rate(ps.io_write_bytes, prev_.io_w)}};
  auto net_in = counter("rstratix_net_bytes_in_total").value(), net_out = counter("rstratix_net_bytes_out_total").value();
  s["network"] = json::object{{"in_bps", rate(net_in, prev_.net_in)}, {"out_bps", rate(net_out, prev_.net_out)},
                              {"in_total", net_in}, {"out_total", net_out}};

  // ---- message counters
  std::map<std::string, std::uint64_t> cur;
  for (auto* n : {"rstratix_messages_published_total", "rstratix_messages_consumed_total", "rstratix_core_deliveries_total",
                  "rstratix_messages_acked_total", "rstratix_messages_nacked_total", "rstratix_ack_timeouts_total",
                  "rstratix_dead_lettered_total", "rstratix_messages_expired_total", "rstratix_unroutable_total",
                  "rstratix_slow_consumers_total", "rstratix_auth_failures_total", "rstratix_connections_rejected_total"})
    cur[n] = counter(n).value();
  auto r = [&](const char* n) { return rate(cur[n], prev_.counters[n]); };
  auto consumed = cur["rstratix_messages_consumed_total"] + cur["rstratix_core_deliveries_total"];
  auto prev_consumed = prev_.counters["rstratix_messages_consumed_total"] + prev_.counters["rstratix_core_deliveries_total"];
  auto failed = cur["rstratix_dead_lettered_total"] + cur["rstratix_messages_expired_total"];
  auto prev_failed = prev_.counters["rstratix_dead_lettered_total"] + prev_.counters["rstratix_messages_expired_total"];
  s["messages"] = json::object{{"published_ps", r("rstratix_messages_published_total")},
                               {"consumed_ps", rate(consumed, prev_consumed)},
                               {"acked_ps", r("rstratix_messages_acked_total")},
                               {"nacked_ps", r("rstratix_messages_nacked_total")},
                               {"timeouts_ps", r("rstratix_ack_timeouts_total")},
                               {"failed_ps", rate(failed, prev_failed)},
                               {"unroutable_ps", r("rstratix_unroutable_total")},
                               {"auth_failures_ps", r("rstratix_auth_failures_total")},
                               {"published_total", cur["rstratix_messages_published_total"]},
                               {"consumed_total", consumed},
                               {"acked_total", cur["rstratix_messages_acked_total"]},
                               {"nacked_total", cur["rstratix_messages_nacked_total"]},
                               {"failed_total", failed},
                               {"dead_lettered_total", cur["rstratix_dead_lettered_total"]},
                               {"expired_total", cur["rstratix_messages_expired_total"]},
                               {"auth_failures_total", cur["rstratix_auth_failures_total"]},
                               {"slow_consumers_total", cur["rstratix_slow_consumers_total"]}};

  // ---- latency (window = since previous sample)
  json::object lat;
  for (auto [key, name] : {std::pair{"publish", "rstratix_publish_latency_seconds"},
                           std::pair{"delivery", "rstratix_delivery_latency_seconds"},
                           std::pair{"processing", "rstratix_processing_time_seconds"}}) {
    auto snap = histogram(name).snapshot();
    lat[key] = latency_json(snap.delta(prev_.hist[key]));
    prev_.hist[key] = snap;
  }
  s["latency"] = std::move(lat);

  // ---- connections, consumers, workers, tasks, queues
  auto& b = rt_.broker();
  auto cc = b.connections().counts(cfg.idle_connection_ms);
  s["connections"] = json::object{{"active", cc.active}, {"idle", cc.idle}, {"open", cc.active + cc.idle},
                                  {"rejected_ps", r("rstratix_connections_rejected_total")},
                                  {"closed_recent", cc.closed_recent}, {"rejected_total", cc.rejected_total},
                                  {"opened_total", cc.opened_total}};
  std::uint64_t q_depth = 0, q_unacked = 0, q_delayed = 0, q_bytes = 0, completed = 0, failed_tasks = 0, consumers_n = 0;
  std::map<std::string, std::uint64_t> wstate{{"active", 0}, {"busy", 0}, {"idle", 0}, {"failing", 0}, {"disconnected", 0}};
  std::map<std::string, std::pair<std::uint64_t, std::uint64_t>> qcounters;
  std::map<std::string, std::pair<double, double>> qrates;
  auto queues = b.queues();
  for (auto& q : queues) {
    auto i = q->info();
    auto name = jsonu::str(i["config"].as_object(), "name");
    auto ready = jsonu::num<std::uint64_t>(i, "ready"), delayed = jsonu::num<std::uint64_t>(i, "delayed");
    q_depth += ready + delayed;
    q_delayed += delayed;
    q_unacked += jsonu::num<std::uint64_t>(i, "unacked");
    q_bytes += jsonu::num<std::uint64_t>(i, "bytes");
    completed += jsonu::num<std::uint64_t>(i, "acked");
    failed_tasks += jsonu::num<std::uint64_t>(i, "dead_lettered") + jsonu::num<std::uint64_t>(i, "dropped") + jsonu::num<std::uint64_t>(i, "expired");
    auto pub = jsonu::num<std::uint64_t>(i, "published"), ack = jsonu::num<std::uint64_t>(i, "acked");
    qcounters[name] = {pub, ack};
    auto pv = prev_.queues.find(name);
    if (pv != prev_.queues.end()) qrates[name] = {rate(pub, pv->second.first), rate(ack, pv->second.second)};
    for (auto& c : q->consumers_info()) {
      wstate[jsonu::str(c.as_object(), "state")]++;
      if (jsonu::str(c.as_object(), "state") != "disconnected") ++consumers_n;
    }
  }
  s["queues"] = json::object{{"count", queues.size()}, {"depth", q_depth}, {"unacked", q_unacked}, {"delayed", q_delayed}, {"bytes", q_bytes}};
  s["tasks"] = json::object{{"pending", q_depth}, {"running", q_unacked}, {"completed", completed}, {"failed", failed_tasks}, {"delayed", q_delayed}};
  json::object workers;
  for (auto& [k, v] : wstate) workers[k] = v;
  s["workers"] = std::move(workers);
  std::uint64_t members = 0, groups = 0;
  for (auto& g : b.groups().list()) {
    ++groups;
    members += jsonu::num<std::uint64_t>(g.as_object(), "members");
  }
  s["consumers"] = json::object{{"queue_consumers", consumers_n}, {"group_members", members}, {"groups", groups},
                                {"subscriptions", b.subscriptions().size()}, {"active", wstate["active"] + wstate["busy"]},
                                {"idle", wstate["idle"]}, {"disconnected", wstate["disconnected"]}};
  std::uint64_t st_msgs = 0, st_bytes = 0, parts = 0;
  auto streams = b.streams();
  for (auto& st : streams) {
    auto i = st->info();
    st_msgs += jsonu::num<std::uint64_t>(i, "messages");
    st_bytes += jsonu::num<std::uint64_t>(i, "bytes");
    parts += st->partition_count();
  }
  s["streams"] = json::object{{"count", streams.size()}, {"partitions", parts}, {"messages", st_msgs}, {"bytes", st_bytes}};

  // ---- errors (from the structured log)
  auto ls = log::stats();
  std::uint64_t errs = 0;
  json::object by_comp;
  for (auto& [k, v] : ls.errors_by_component) errs += v, by_comp[k] = v;
  s["errors"] = json::object{{"total", errs}, {"per_s", rate(errs, prev_.errors)},
                             {"warnings_total", ls.by_level.contains("warn") ? ls.by_level.at("warn") : 0},
                             {"by_component", std::move(by_comp)}, {"log_dropped", ls.dropped}};

  // ---- services + cluster
  std::uint64_t running = 0, failed_svc = 0, stopped = 0, unhealthy = 0;
  for (auto& svc : rt_.services().list()) {
    auto st = svc->state();
    if (st == ops::ServiceState::running) ++running;
    else if (st == ops::ServiceState::failed) ++failed_svc;
    else ++stopped;
    if (st == ops::ServiceState::running && !svc->health().healthy) ++unhealthy;
  }
  s["services"] = json::object{{"running", running}, {"failed", failed_svc}, {"stopped", stopped}, {"unhealthy", unhealthy}};
  std::uint64_t alive = 0, suspect = 0, dead = 0, total = 0;
  for (auto& m : rt_.cluster().members()) {
    ++total;
    if (m.state == MemberState::alive || m.state == MemberState::draining) ++alive;
    else if (m.state == MemberState::suspect) ++suspect;
    else if (m.state == MemberState::dead) ++dead;
  }
  s["cluster"] = json::object{{"members", total}, {"alive", alive}, {"suspect", suspect}, {"dead", dead},
                              {"coordinator", rt_.cluster().coordinator()}};
  s["replication"] = json::object{{"enabled", cfg.replication_id != 0},
                                  {"note", cfg.replication_id ? "queues and streams with replicas > 1 replicate through Raft (replication.status)"
                                                              : "replication is off on this node (replication_id = 0)"}};

  std::lock_guard lk(mu_);
  prev_.mono_us = mono;
  prev_.cpu_ticks = cpu_ticks;
  prev_.sys_total = sys.cpu_total_ticks;
  prev_.sys_idle = sys.cpu_idle_ticks;
  prev_.io_r = ps.io_read_bytes;
  prev_.io_w = ps.io_write_bytes;
  prev_.net_in = net_in;
  prev_.net_out = net_out;
  prev_.counters = std::move(cur);
  prev_.queues = std::move(qcounters);
  prev_.errors = errs;
  queue_rates_ = std::move(qrates);
  if (dt == 0) return;  // first sample only establishes the baseline
  latest_ = s;
  history_.push_back(std::move(s));
  while (history_.size() > std::max<std::size_t>(1, cfg.metrics_history)) history_.pop_front();
}

json::object MetricsSampler::latest() const {
  std::lock_guard lk(mu_);
  return latest_;
}

json::array MetricsSampler::history(std::size_t max_points, std::int64_t since_ms) const {
  std::lock_guard lk(mu_);
  json::array a;
  std::vector<const json::object*> pts;
  for (auto& h : history_)
    if (!since_ms || jsonu::num<std::int64_t>(h, "ts_ms") >= since_ms) pts.push_back(&h);
  std::size_t step = max_points && pts.size() > max_points ? (pts.size() + max_points - 1) / max_points : 1;
  for (std::size_t i = 0; i < pts.size(); i += step) a.push_back(*pts[i]);
  return a;
}

std::map<std::string, std::pair<double, double>> MetricsSampler::queue_rates() const {
  std::lock_guard lk(mu_);
  return queue_rates_;
}

}  // namespace rstratix::node
