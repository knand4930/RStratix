#include <filesystem>
#include <fstream>
#include <sstream>

#include "rstratix/common/clock.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/node/runtime.hpp"
#include "rstratix/ops/sysinfo.hpp"

namespace rstratix::node {

namespace fs = std::filesystem;

namespace {

json::object check(std::string name, std::string status, std::string summary, std::string cause = {},
                   std::string fix = {}, json::value details = nullptr) {
  json::object o{{"check", std::move(name)}, {"status", std::move(status)}, {"summary", std::move(summary)}};
  if (!cause.empty()) o["root_cause"] = std::move(cause);
  if (!fix.empty()) o["recommendation"] = std::move(fix);
  if (!details.is_null()) o["details"] = std::move(details);
  return o;
}

std::string worst(const json::array& checks) {
  int w = 0;
  for (auto& c : checks) {
    auto s = jsonu::str(c.as_object(), "status");
    w = std::max(w, s == "fail" ? 2 : s == "warn" ? 1 : 0);
  }
  return w == 2 ? "fail" : w == 1 ? "warn" : "ok";
}

std::string human_bytes(double b) {
  const char* u[] = {"B", "KiB", "MiB", "GiB", "TiB"};
  int i = 0;
  while (b >= 1024 && i < 4) b /= 1024, ++i;
  return std::format("{:.1f} {}", b, u[i]);
}

}  // namespace

json::array list_crashes(const Runtime& rt) {
  json::array a;
  auto dir = fs::path(rt.config().data_dir) / "crash";
  std::error_code ec;
  for (auto& e : fs::directory_iterator(dir, ec)) {
    if (e.path().extension() != ".txt") continue;
    std::ifstream in(e.path());
    std::stringstream ss;
    ss << in.rdbuf();
    auto content = ss.str();
    auto first = content.substr(0, content.find('\n'));
    a.push_back(json::object{{"file", e.path().string()},
                             {"bytes", content.size()},
                             {"signal", first.substr(first.rfind(' ') + 1)},
                             {"modified_ms", std::chrono::duration_cast<std::chrono::milliseconds>(
                                                 std::chrono::clock_cast<std::chrono::system_clock>(fs::last_write_time(e.path(), ec)).time_since_epoch()).count()},
                             {"content", content.substr(0, 16384)}});
  }
  return a;
}

json::object run_diagnostics(Runtime& rt, const json::object& opts) {
  auto t0 = mono_us();
  auto cfg = rt.config();
  auto& b = rt.broker();
  auto latest = rt.sampler().latest();
  json::array checks;

  // ---- 1. services
  {
    json::array bad;
    for (auto& s : rt.services().list()) {
      auto h = s->health();
      if (s->state() == ops::ServiceState::disabled) continue;
      if (!h.healthy || s->state() != ops::ServiceState::running)
        bad.push_back(json::object{{"service", s->name()}, {"status", ops::to_string(s->state())}, {"detail", h.detail},
                                   {"last_error", s->last_error()}, {"restarts", s->restarts()},
                                   {"impacted_dependents", jsonu::to_array(rt.services().dependents(s->name()))}});
    }
    if (bad.empty()) checks.push_back(check("services", "ok", "all services running and healthy"));
    else {
      auto first = bad.front().as_object();
      auto summary = std::format("{} service(s) not healthy", bad.size());
      checks.push_back(check("services", "fail", summary,
                             std::format("{} is {}: {}", jsonu::str(first, "service"), jsonu::str(first, "status"),
                                         jsonu::str(first, "last_error").empty() ? jsonu::str(first, "detail") : jsonu::str(first, "last_error")),
                             "Inspect with `rstratix service inspect <name>` and `rstratix logs --service <name> --level error`; "
                             "restart with `rstratix service restart <name>`. Services that exhausted automatic restarts stay failed until restarted manually.",
                             std::move(bad)));
    }
  }

  // ---- 2. resources
  {
    auto disk = ops::disk_stats(cfg.data_dir);
    auto pct = disk.used_pct();
    auto d = json::object{{"path", cfg.data_dir}, {"total", disk.total}, {"available", disk.available}, {"used_pct", pct}};
    if (pct > 90) checks.push_back(check("disk", "fail", std::format("data volume {:.1f}% full ({} free)", pct, human_bytes(static_cast<double>(disk.available))),
                                         "streams/queues are retaining more data than the volume can hold",
                                         "Add retention limits (retention_bytes / retention_ms / max_msgs), purge unused streams, enable compaction, or grow the volume.", d));
    else if (pct > 80) checks.push_back(check("disk", "warn", std::format("data volume {:.1f}% full", pct), "disk usage trending high",
                                              "Review stream retention (`rstratix metrics storage`).", d));
    else checks.push_back(check("disk", "ok", std::format("data volume {:.1f}% used", pct), {}, {}, d));

    auto ps = ops::process_stats();
    auto sys = ops::system_stats();
    auto limit = sys.cgroup_mem_limit ? std::min(sys.cgroup_mem_limit, sys.mem_total) : sys.mem_total;
    auto own = ops::memory_use().own;  // without pages of files
    double mpct = limit ? 100.0 * static_cast<double>(own) / static_cast<double>(limit) : 0;
    double host_avail = sys.mem_total ? 100.0 * static_cast<double>(sys.mem_available) / static_cast<double>(sys.mem_total) : 100;
    auto md = json::object{{"rss", ps.rss_bytes}, {"own", own}, {"limit", limit}, {"own_pct", mpct}, {"host_available_pct", host_avail}};
    if (mpct > 90 || host_avail < 5)
      checks.push_back(check("memory", "fail", std::format("memory pressure: {} in use ({:.0f}% of limit), host {:.0f}% available", human_bytes(static_cast<double>(own)), mpct, host_avail),
                             "large in-memory queues (non-lazy) or big outbound buffers",
                             "Use `lazy=true` for large durable queues, lower max_pending_bytes, add consumers to drain backlogs, or raise the memory limit.", md));
    else if (mpct > 75) checks.push_back(check("memory", "warn", std::format("memory at {:.0f}% of limit", mpct), "memory usage trending high", "Check queue depths (`rstratix queue list`).", md));
    else checks.push_back(check("memory", "ok", std::format("{} in use ({:.0f}% of limit)", human_bytes(static_cast<double>(own)), mpct), {}, {}, md));

    double fpct = ps.fd_limit ? 100.0 * static_cast<double>(ps.open_fds) / static_cast<double>(ps.fd_limit) : 0;
    auto fd = json::object{{"open", ps.open_fds}, {"limit", ps.fd_limit}};
    if (fpct > 85) checks.push_back(check("file_descriptors", "fail", std::format("{} of {} file descriptors in use", ps.open_fds, ps.fd_limit),
                                          "too many connections or log segments for the RLIMIT_NOFILE", "Raise LimitNOFILE / ulimit -n (e.g. 1048576) or cap max_connections.", fd));
    else checks.push_back(check("file_descriptors", fpct > 60 ? "warn" : "ok", std::format("{} of {} file descriptors in use", ps.open_fds, ps.fd_limit), {}, {}, fd));

    double cpu = 0;
    if (auto* p = latest.if_contains("process"); p && p->is_object()) cpu = jsonu::num<double>(p->as_object(), "cpu_pct_of_host");
    checks.push_back(check("cpu", cpu > 90 ? "warn" : "ok", std::format("process CPU {:.1f}% of host, load {:.2f}/{:.2f}/{:.2f}", cpu, sys.load1, sys.load5, sys.load15),
                           cpu > 90 ? "the node is CPU bound" : "", cpu > 90 ? "Add io_threads/cores, use batching (PUB_BATCH), or spread load across nodes." : ""));
  }

  // ---- 3. storage integrity
  if (jsonu::boolean(opts, "verify_storage", true)) {
    auto v = b.verify();
    bool ok = jsonu::boolean(v, "ok", true);
    checks.push_back(ok ? check("storage_integrity", "ok", "all log segments pass CRC and offset-order verification", {}, {}, v)
                        : check("storage_integrity", "fail", "corrupt or inconsistent log segments found",
                                "on-disk corruption (bad disk, filesystem error, or external modification)",
                                "Restart the node to truncate corrupt tails (crash recovery), restore the affected stream from backup, and check dmesg/SMART for disk errors.", v));
  }

  // ---- 4. configuration
  {
    json::array findings;
    auto add = [&](std::string sev, std::string what, std::string fix) {
      findings.push_back(json::object{{"severity", std::move(sev)}, {"finding", std::move(what)}, {"recommendation", std::move(fix)}});
    };
    if (!rt.auth().required()) add("warn", "authentication is disabled", "Set auth_required=true (tokens) and/or auth_file.");
    if (rt.auth().required() && cfg.tls_cert.empty()) add("warn", "authentication without TLS: tokens and passwords cross the network in plaintext", "Configure tls_cert/tls_key or terminate TLS in front of the node.");
    if (cfg.fsync == FsyncPolicy::never) add("info", "fsync=never: acknowledged data can be lost on power failure", "Use fsync=interval (default) or per-stream fsync=always for critical data.");
    if (!cfg.max_pending_bytes) add("warn", "max_pending_bytes=0: a slow consumer can exhaust memory", "Set max_pending_bytes (default 64 MiB).");
    if (cfg.tick_interval_ms > 1000) add("info", "tick_interval_ms > 1s makes delays and redelivery coarse", "Use 10-100 ms.");
    if (!cfg.cluster_secret.empty() && cfg.cluster_secret.size() < 16) add("warn", "cluster_secret is shorter than 16 characters", "Use a random secret of at least 32 characters.");
    if (!rt.bootstrap_token_path().empty() && fs::exists(rt.bootstrap_token_path()))
      add("warn", "bootstrap token file still present: " + rt.bootstrap_token_path(), "Create a personal token, then revoke the bootstrap token and delete the file.");
    for (auto& t : rt.tokens().list())
      if (t.active(now_ms()) && !t.expires_at && std::find(t.roles.begin(), t.roles.end(), "super_admin") != t.roles.end())
        add("info", "super_admin token '" + t.name + "' (" + t.id + ") never expires", "Prefer expiring tokens and rotate them (`rstratix token rotate`).");
    for (auto& q : b.queues()) {
      auto c = q->config();
      if (c.durable && !c.max_deliveries && c.dead_letter_queue.empty() && c.dead_letter_exchange.empty())
        add("info", "queue '" + c.name + "' has no max_deliveries/dead-letter target: a poison message is redelivered forever",
            "Set max_deliveries and dead_letter_queue.");
    }
    for (auto& s : b.streams()) {
      auto c = s->config();
      if (c.storage == "file" && !c.retention_bytes && !c.retention_ms && !c.max_msgs && !c.compact && c.retention == StreamRetention::limits)
        add("info", "stream '" + c.name + "' has no retention limit and grows forever", "Set retention_bytes / retention_ms / max_msgs or compact.");
    }
    std::string st = "ok";
    for (auto& f : findings) {
      auto sv = jsonu::str(f.as_object(), "severity");
      if (sv == "warn") st = "warn";
    }
    auto summary = std::format("{} finding(s)", findings.size());
    checks.push_back(check("configuration", st, summary, {}, {}, std::move(findings)));
  }

  // ---- 5. queue backlog analysis
  {
    json::array rows;
    std::string status = "ok";
    auto rates = rt.sampler().queue_rates();
    for (auto& q : b.queues()) {
      auto i = q->info();
      auto name = jsonu::str(i["config"].as_object(), "name");
      auto depth = jsonu::num<std::uint64_t>(i, "ready") + jsonu::num<std::uint64_t>(i, "delayed");
      auto consumers = q->consumers_info();
      std::uint64_t live = 0, busy = 0, failing = 0;
      for (auto& c : consumers) {
        auto s = jsonu::str(c.as_object(), "state");
        if (s != "disconnected") ++live;
        if (s == "busy") ++busy;
        if (s == "failing") ++failing;
      }
      auto [pub_rate, ack_rate] = rates.contains(name) ? rates[name] : std::pair{0.0, 0.0};
      std::string cause;
      if (depth == 0) continue;
      if (!live) cause = "no consumers attached";
      else if (failing) cause = std::format("{} consumer(s) failing (nacks / ack timeouts)", failing);
      else if (busy == live) cause = "all consumers saturated at their prefetch limit";
      else if (pub_rate > ack_rate * 1.2 && pub_rate > 1) cause = std::format("publish rate {:.1f}/s exceeds ack rate {:.1f}/s", pub_rate, ack_rate);
      else cause = "draining normally";
      if (cause != "draining normally") status = "warn";
      rows.push_back(json::object{{"queue", name}, {"depth", depth}, {"unacked", i["unacked"]}, {"consumers", live},
                                  {"oldest_ready_age_ms", i["oldest_ready_age_ms"]}, {"publish_rate", pub_rate},
                                  {"ack_rate", ack_rate}, {"diagnosis", cause}});
    }
    auto summary = std::format("{} queue(s) with backlog", rows.size());
    checks.push_back(check("queue_backlog", status, summary,
                           status == "ok" ? "" : "see per-queue diagnosis",
                           status == "ok" ? "" : "Attach consumers or scale workers, raise prefetch, fix failing consumers (`rstratix consumer list`), or apply max_length.",
                           std::move(rows)));
  }

  // ---- 6. consumer lag
  {
    json::array rows;
    std::string status = "ok";
    for (auto& g : b.groups().list()) {
      auto gname = jsonu::str(g.as_object(), "group");
      auto d = b.groups().describe(gname);
      auto members = jsonu::num<std::uint64_t>(g.as_object(), "members");
      if (auto* offs = d.if_contains("offsets"); offs && offs->is_array())
        for (auto& o : offs->as_array()) {
          auto sname = jsonu::str(o.as_object(), "stream");
          auto p = jsonu::num<std::uint32_t>(o.as_object(), "partition");
          auto s = b.stream(sname);
          if (!s) continue;
          auto end = s->end_offset(p), committed = jsonu::num<std::uint64_t>(o.as_object(), "offset");
          auto lag = end > committed ? end - committed : 0;
          std::string diag = lag == 0 ? "caught up" : members == 0 ? "no active members: lag will grow" : "consuming";
          if (lag > 0 && members == 0) status = "warn";
          rows.push_back(json::object{{"group", gname}, {"stream", sname}, {"partition", p}, {"committed", committed},
                                      {"end_offset", end}, {"lag", lag}, {"members", members}, {"diagnosis", diag}});
        }
    }
    auto summary = std::format("{} group partition(s) analysed", rows.size());
    checks.push_back(check("consumer_lag", status, summary,
                           status == "ok" ? "" : "groups with lag and no members",
                           status == "ok" ? "" : "Start consumers for the group or delete abandoned groups (`rstratix group rm`).", std::move(rows)));
  }

  // ---- 7. delivery failures
  {
    json::array rows;
    std::string status = "ok";
    for (auto& q : b.queues()) {
      auto i = q->info();
      auto reasons = jsonu::obj(i, "removal_reasons");
      if (reasons.empty()) continue;
      std::string advice;
      for (auto& [k, v] : reasons) {
        std::string why(k);
        if (why == "max_deliveries") advice += "consumers repeatedly fail these messages (check consumer logs); ";
        else if (why == "expired") advice += "messages expire before being consumed (TTL too short or consumers too slow); ";
        else if (why == "maxlen") advice += "queue hit max_length and dropped/dead-lettered messages; ";
        else if (why == "rejected") advice += "consumers reject messages (nack requeue=false); ";
      }
      status = "warn";
      rows.push_back(json::object{{"queue", jsonu::str(i["config"].as_object(), "name")}, {"reasons", reasons},
                                  {"dead_lettered", i["dead_lettered"]}, {"expired", i["expired"]}, {"dropped", i["dropped"]},
                                  {"dlq", jsonu::str(i["config"].as_object(), "dead_letter_queue")}, {"analysis", advice}});
    }
    auto summary = std::format("{} queue(s) with failed deliveries", rows.size());
    checks.push_back(check("delivery_failures", status, summary, {},
                           status == "ok" ? "" : "Inspect the dead-letter queue and `rstratix logs --component delivery`.", std::move(rows)));
  }

  // ---- 8. connections
  {
    auto cc = b.connections().counts(cfg.idle_connection_ms);
    json::object reasons;
    for (auto& [k, v] : b.connections().reject_reasons()) reasons[k] = v;
    auto slow = metrics::Registry::global().counter("rstratix_slow_consumers_total").value();
    std::string status = (cc.rejected_total || slow) ? "warn" : "ok";
    checks.push_back(check("connections", status,
                           std::format("{} active, {} idle, {} rejected since start, {} slow-consumer events", cc.active, cc.idle, cc.rejected_total, slow),
                           status == "ok" ? "" : "connections were refused or disconnected for flow control",
                           status == "ok" ? "" : "Check rejection reasons: max_connections, authentication failures (`rstratix auth history --failures`), draining; slow consumers need faster processing or larger max_pending_bytes.",
                           json::object{{"reject_reasons", std::move(reasons)}, {"slow_consumer_events", slow}}));
  }

  // ---- 9. cluster consistency + connectivity
  {
    auto st = rt.cluster().status();
    json::array probes = jsonu::boolean(opts, "probe_peers", true) ? rt.cluster().probe_peers() : json::array{};
    int unreachable = 0;
    for (auto& p : probes)
      if (!jsonu::boolean(p.as_object(), "reachable")) ++unreachable;
    auto health = jsonu::str(st, "health");
    std::string status = health == "healthy" && !unreachable ? "ok" : health == "degraded" || unreachable ? "fail" : "warn";
    if (jsonu::str(st, "mode") == "standalone") status = "ok";
    checks.push_back(check("cluster", status,
                           std::format("{} mode, {} member(s), membership {}", jsonu::str(st, "mode"), jsonu::num<int>(st, "members"),
                                       jsonu::boolean(st, "membership_consistent") ? "consistent" : "inconsistent"),
                           status == "ok" ? "" : std::format("{} peer(s) unreachable; health {}", unreachable, health),
                           status == "ok" ? "" : "Check network/firewall between nodes, cluster_secret equality, clock skew (< 30 s), and `rstratix node inspect <id>` for last errors.",
                           json::object{{"status", st}, {"probes", std::move(probes)}}));
  }

  // ---- 10. threads & bottlenecks
  {
    json::array threads;
    std::string status = "ok";
    std::string cause;
    for (auto& s : rt.services().list())
      if (s->cpu_pct > 90) {
        status = "warn";
        cause = std::format("service {} uses {:.0f}% of a core: it is the bottleneck", s->name(), s->cpu_pct);
      }
    for (auto& t : ops::thread_stats()) {
      threads.push_back(json::object{{"tid", t.tid}, {"name", t.name}, {"state", std::string(1, t.state)},
                                     {"cpu_seconds", static_cast<double>(t.utime_ticks + t.stime_ticks) / ops::clock_ticks_per_second()}});
      if (t.state == 'D' && status == "ok") {
        status = "warn";
        cause = std::format("thread {} ({}) is in uninterruptible disk wait", t.tid, t.name);
      }
    }
    auto fs_snap = metrics::Registry::global().histogram("rstratix_fsync_seconds").snapshot();
    auto fsync_p99 = static_cast<double>(fs_snap.quantile_us(0.99)) / 1000.0;
    if (fs_snap.count > 10 && fsync_p99 > 50) {
      status = "warn";
      cause = std::format("fsync p99 is {:.1f} ms: the disk is slow for synchronous writes", fsync_p99);
    }
    double pub_p99 = 0;
    if (auto* l = latest.if_contains("latency"); l && l->is_object())
      if (auto* p = l->as_object().if_contains("publish"); p && p->is_object()) pub_p99 = jsonu::num<double>(p->as_object(), "p99_ms");
    auto summary = std::format("{} threads; fsync p99 {:.1f} ms; publish p99 {:.2f} ms", threads.size(), fsync_p99, pub_p99);
    checks.push_back(check("bottlenecks", status, summary,
                           cause, status == "ok" ? "" : "Use faster disks (NVMe with PLP), fsync=interval, batching, or more io_threads; inspect hot services with `rstratix service inspect`.",
                           json::object{{"threads", std::move(threads)}, {"fsync_p99_ms", fsync_p99}, {"publish_p99_ms", pub_p99}}));
  }

  // ---- 11. recent errors
  {
    log::Query q;
    q.min_level = log::Level::error;
    q.since_us = (now_ms() - 15 * 60 * 1000) * 1000;
    q.limit = 50;
    auto recs = log::query(q);
    std::map<std::string, int> by;
    json::array samples;
    for (auto& r : recs) {
      by[r.service + (r.component.empty() ? "" : "/" + r.component)]++;
      if (samples.size() < 10) {
        boost::system::error_code ec;
        samples.push_back(json::parse(r.to_json(), ec));
      }
    }
    json::object byj;
    std::string top;
    int topn = 0;
    for (auto& [k, v] : by) {
      byj[k] = v;
      if (v > topn) top = k, topn = v;
    }
    auto summary = std::format("{} error log record(s) in the last 15 minutes", recs.size());
    auto cause = recs.empty() ? std::string() : "most errors from " + top;
    checks.push_back(check("errors", recs.empty() ? "ok" : "warn", summary, cause,
                           recs.empty() ? "" : "Investigate with `rstratix logs --level error --since 15m`; follow a request with --trace-id.",
                           json::object{{"by_component", std::move(byj)}, {"samples", std::move(samples)}}));
  }

  // ---- 12. crashes / recovery
  {
    auto crashes = list_crashes(rt);
    for (auto& c : crashes) c.as_object().erase("content");
    bool unclean = rt.unclean_previous_shutdown();
    std::string status = !crashes.empty() ? "warn" : unclean ? "warn" : "ok";
    auto summary = std::format("{} crash report(s); previous shutdown {}", crashes.size(), unclean ? "was NOT clean (recovery ran)" : "was clean");
    auto cause = crashes.empty() ? (unclean ? std::string("the process was killed or lost power") : std::string()) : std::string("the process crashed (see crash reports)");
    checks.push_back(check("crash_recovery", status, summary, cause,
                           status == "ok" ? "" : "Download reports with `rstratix diagnostics crashes`; check `rstratix logs --component recovery`.",
                           std::move(crashes)));
  }

  return json::object{{"node", rt.node_id()},
                      {"generated_at", now_ms()},
                      {"duration_ms", static_cast<double>(mono_us() - t0) / 1000.0},
                      {"status", worst(checks)},
                      {"checks", std::move(checks)}};
}

json::object diagnostics_report(Runtime& rt) {
  json::object cfg;
  for (auto& [k, v] : rt.config().dump()) cfg[k] = v;
  json::array services;
  for (auto& s : rt.services().list()) services.push_back(rt.services().inspect(s->name()));
  json::array members, events;
  for (auto& m : rt.cluster().members()) members.push_back(m.to_json(now_ms()));
  for (auto& e : rt.cluster().events(200)) events.push_back(e.to_json());
  log::Query q;
  q.min_level = log::Level::warn;
  q.limit = 500;
  json::array logs;
  for (auto& r : log::query(q)) {
    boost::system::error_code ec;
    logs.push_back(json::parse(r.to_json(), ec));
  }
  json::array incidents;
  for (auto& i : rt.alerts().incidents(false, 200)) incidents.push_back(i.to_json());
  return json::object{{"report_version", 1},
                      {"generated_at", now_ms()},
                      {"node", rt.node_id()},
                      {"version", RSTRATIX_VERSION},
                      {"diagnostics", run_diagnostics(rt, json::object{{"verify_storage", true}, {"probe_peers", true}})},
                      {"config", std::move(cfg)},
                      {"services", std::move(services)},
                      {"cluster", json::object{{"status", rt.cluster().status()}, {"members", std::move(members)}, {"events", std::move(events)}}},
                      {"metrics", rt.sampler().latest()},
                      {"recent_warnings_and_errors", std::move(logs)},
                      {"incidents", std::move(incidents)},
                      {"connections", rt.broker().connections().list(true, rt.config().idle_connection_ms, 1000)},
                      {"crashes", list_crashes(rt)}};
}

}  // namespace rstratix::node
