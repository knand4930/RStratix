#include <filesystem>
#include <set>

#include "rstratix/common/exec.hpp"
#include "rstratix/auth/auth.hpp"
#include "rstratix/common/clock.hpp"
#include "rstratix/common/ids.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/net/http_client.hpp"
#include "rstratix/node/runtime.hpp"

namespace rstratix::node {

namespace fs = std::filesystem;

namespace {
int severity_rank(const std::string& s) { return s == "critical" ? 2 : s == "warning" ? 1 : 0; }
bool compare(double v, const std::string& c, double t) {
  if (c == ">") return v > t;
  if (c == ">=") return v >= t;
  if (c == "<") return v < t;
  if (c == "<=") return v <= t;
  if (c == "==") return v == t;
  if (c == "!=") return v != t;
  return false;
}
double num_at(const json::object& o, std::initializer_list<const char*> path) {
  const json::value* cur = nullptr;
  const json::object* obj = &o;
  for (auto* k : path) {
    if (!obj) return 0;
    cur = obj->if_contains(k);
    if (!cur) return 0;
    obj = cur->is_object() ? &cur->as_object() : nullptr;
  }
  return cur && cur->is_number() ? cur->to_number<double>() : 0;
}
}  // namespace

const std::vector<std::string>& AlertEngine::rule_types() {
  static const std::vector<std::string> t = {
      "node_down", "node_suspect", "service_failed", "service_down", "queue_backlog", "queue_oldest_age_ms", "consumer_lag",
      "message_failure_rate", "delivery_failure_rate", "auth_failure_rate", "disk_usage_pct", "memory_pct", "cpu_pct",
      "publish_latency_p99_ms", "delivery_latency_p99_ms", "error_rate", "cluster_inconsistent", "connections_rejected_rate"};
  return t;
}

// ------------------------------------------------------------------ json
json::object AlertRule::to_json() const {
  return json::object{{"id", id},           {"name", name},           {"type", type},
                      {"description", description}, {"comparator", comparator}, {"threshold", threshold},
                      {"for_ms", for_ms},   {"severity", severity},   {"selector", selector},
                      {"channels", jsonu::to_array(channels)},      {"escalate_after_ms", escalate_after_ms},
                      {"escalate_channels", jsonu::to_array(escalate_channels)}, {"enabled", enabled}};
}

Result<AlertRule> AlertRule::from_json(const json::object& o) {
  AlertRule r;
  r.id = jsonu::str(o, "id");
  r.name = jsonu::str(o, "name", r.id);
  r.type = jsonu::str(o, "type");
  r.description = jsonu::str(o, "description");
  r.comparator = jsonu::str(o, "comparator", ">");
  r.threshold = jsonu::num<double>(o, "threshold", 0);
  r.for_ms = jsonu::num<std::int64_t>(o, "for_ms", 0);
  r.severity = jsonu::str(o, "severity", "warning");
  r.selector = jsonu::str(o, "selector", "*");
  r.channels = jsonu::strs(o, "channels");
  r.escalate_after_ms = jsonu::num<std::int64_t>(o, "escalate_after_ms", 0);
  r.escalate_channels = jsonu::strs(o, "escalate_channels");
  r.enabled = jsonu::boolean(o, "enabled", true);
  if (r.id.empty()) return err(Errc::invalid_argument, "rule id is required");
  if (std::find(AlertEngine::rule_types().begin(), AlertEngine::rule_types().end(), r.type) == AlertEngine::rule_types().end())
    return err(Errc::invalid_argument, "unknown rule type '" + r.type + "'");
  if (r.comparator != ">" && r.comparator != ">=" && r.comparator != "<" && r.comparator != "<=" && r.comparator != "==" && r.comparator != "!=")
    return err(Errc::invalid_argument, "comparator must be one of > >= < <= == !=");
  if (r.severity != "info" && r.severity != "warning" && r.severity != "critical")
    return err(Errc::invalid_argument, "severity must be info|warning|critical");
  if (r.for_ms < 0) return err(Errc::invalid_argument, "for_ms must be >= 0");
  return r;
}

json::object AlertChannel::to_json() const {
  json::object h;
  for (auto& [k, v] : headers) h[k] = (k == "Authorization" || k == "authorization") ? "********" : v;
  return json::object{{"name", name}, {"type", type}, {"url", url}, {"headers", std::move(h)},
                      {"min_severity", min_severity}, {"enabled", enabled}};
}

Result<AlertChannel> AlertChannel::from_json(const json::object& o) {
  AlertChannel c;
  c.name = jsonu::str(o, "name");
  c.type = jsonu::str(o, "type", "webhook");
  c.url = jsonu::str(o, "url");
  for (auto& [k, v] : jsonu::obj(o, "headers"))
    if (v.is_string()) c.headers.emplace_back(std::string(k), std::string(v.as_string()));
  c.min_severity = jsonu::str(o, "min_severity", "info");
  c.enabled = jsonu::boolean(o, "enabled", true);
  if (c.name.empty()) return err(Errc::invalid_argument, "channel name is required");
  if (c.type != "webhook" && c.type != "log") return err(Errc::invalid_argument, "channel type must be webhook|log");
  if (c.type == "webhook") {
    if (auto u = net::parse_url(c.url); !u) return std::unexpected(u.error());
  }
  return c;
}

json::object Incident::to_json() const {
  return json::object{{"id", id},           {"rule_id", rule_id},       {"rule_name", rule_name}, {"type", type},
                      {"target", target},   {"severity", severity},     {"status", status},       {"value", value},
                      {"threshold", threshold}, {"message", message},   {"node", node},           {"started_at", started_at},
                      {"acked_at", acked_at},   {"acked_by", acked_by}, {"resolved_at", resolved_at},
                      {"resolved_by", resolved_by}, {"resolution", resolution}, {"updated_at", updated_at},
                      {"escalated", escalated}, {"timeline", timeline}};
}

Incident Incident::from_json(const json::object& o) {
  Incident i;
  i.id = jsonu::str(o, "id");
  i.rule_id = jsonu::str(o, "rule_id");
  i.rule_name = jsonu::str(o, "rule_name");
  i.type = jsonu::str(o, "type");
  i.target = jsonu::str(o, "target");
  i.severity = jsonu::str(o, "severity");
  i.status = jsonu::str(o, "status");
  i.value = jsonu::num<double>(o, "value");
  i.threshold = jsonu::num<double>(o, "threshold");
  i.message = jsonu::str(o, "message");
  i.node = jsonu::str(o, "node");
  i.started_at = jsonu::num<std::int64_t>(o, "started_at");
  i.acked_at = jsonu::num<std::int64_t>(o, "acked_at");
  i.acked_by = jsonu::str(o, "acked_by");
  i.resolved_at = jsonu::num<std::int64_t>(o, "resolved_at");
  i.resolved_by = jsonu::str(o, "resolved_by");
  i.resolution = jsonu::str(o, "resolution");
  i.updated_at = jsonu::num<std::int64_t>(o, "updated_at");
  i.escalated = jsonu::boolean(o, "escalated");
  if (auto* t = o.if_contains("timeline"); t && t->is_array()) i.timeline = t->as_array();
  return i;
}

// ------------------------------------------------------------------ engine
AlertEngine::AlertEngine(Runtime& rt) : rt_(rt) {
  auto dir = fs::path(rt_.config().data_dir) / "meta";
  store_ = std::make_unique<storage::MetaStore>(dir / "alerting");
  history_store_ = std::make_unique<storage::MetaStore>(dir / "incidents");
  bool seeded = false;
  for (auto& [k, v] : store_->load()) {
    if (k == "rule") {
      if (auto r = AlertRule::from_json(v)) rules_[r->id] = *r;
    } else if (k == "rule.delete") rules_.erase(jsonu::str(v, "id"));
    else if (k == "channel") {
      if (auto c = AlertChannel::from_json(v)) channels_[c->name] = *c;
    } else if (k == "channel.delete") channels_.erase(jsonu::str(v, "name"));
    else if (k == "seeded") seeded = true;
  }
  for (auto& [k, v] : history_store_->load()) {
    auto inc = Incident::from_json(v);
    if (!incidents_.contains(inc.id)) order_.push_back(inc.id);
    incidents_[inc.id] = inc;
  }
  // compact incident history (keep last 5000) and restore open incidents
  while (order_.size() > 5000) incidents_.erase(order_.front()), order_.pop_front();
  std::vector<storage::MetaStore::Entry> snap;
  for (auto& id : order_) {
    auto& i = incidents_[id];
    snap.emplace_back("incident", i.to_json());
    if (i.status != "resolved" && i.node == rt_.node_id()) open_[i.rule_id + "|" + i.target] = i.id;
  }
  history_store_->compact(snap);
  if (!seeded) seed_defaults();
}

void AlertEngine::seed_defaults() {
  auto rule = [](std::string id, std::string type, std::string cmp, double th, std::int64_t for_ms, std::string sev, std::string desc) {
    AlertRule r;
    r.id = r.name = std::move(id);
    r.type = std::move(type);
    r.comparator = std::move(cmp);
    r.threshold = th;
    r.for_ms = for_ms;
    r.severity = std::move(sev);
    r.description = std::move(desc);
    r.channels = {"log"};
    return r;
  };
  std::vector<AlertRule> d = {
      rule("node-down", "node_down", ">", 0, 0, "critical", "A cluster member stopped sending heartbeats (dead)"),
      rule("service-failed", "service_failed", ">", 0, 10'000, "critical", "A node service crashed or is unhealthy"),
      rule("disk-usage", "disk_usage_pct", ">", 85, 60'000, "warning", "Data volume above 85%"),
      rule("disk-critical", "disk_usage_pct", ">", 95, 0, "critical", "Data volume above 95%: writes will fail soon"),
      rule("memory-pressure", "memory_pct", ">", 90, 60'000, "warning", "Process memory above 90% of the limit"),
      rule("cpu-overload", "cpu_pct", ">", 90, 120'000, "warning", "Process CPU above 90% of host capacity"),
      rule("queue-backlog", "queue_backlog", ">", 10'000, 60'000, "warning", "Queue depth above 10k for 1 minute"),
      rule("consumer-lag", "consumer_lag", ">", 100'000, 120'000, "warning", "Consumer group lag above 100k messages"),
      rule("message-failures", "message_failure_rate", ">", 1, 60'000, "warning", "Messages are being dead-lettered or expiring"),
      rule("delivery-failures", "delivery_failure_rate", ">", 5, 60'000, "warning", "Consumers nack or time out frequently"),
      rule("auth-failures", "auth_failure_rate", ">", 5, 30'000, "warning", "Repeated authentication failures (possible attack)"),
      rule("publish-latency", "publish_latency_p99_ms", ">", 100, 60'000, "warning", "Broker publish p99 latency above 100 ms"),
      rule("error-rate", "error_rate", ">", 1, 60'000, "warning", "Components are logging errors"),
      rule("cluster-sync", "cluster_inconsistent", ">", 0, 60'000, "warning", "Nodes disagree about cluster membership"),
  };
  std::lock_guard lk(mu_);
  for (auto& r : d) {
    rules_[r.id] = r;
    store_->append("rule", r.to_json());
  }
  AlertChannel log_ch;
  log_ch.name = "log";
  log_ch.type = "log";
  channels_["log"] = log_ch;
  store_->append("channel", log_ch.to_json());
  store_->append("seeded", {});
}

std::vector<AlertEngine::Observation> AlertEngine::observe(const std::string& type) {
  std::vector<Observation> out;
  auto latest = rt_.sampler().latest();
  auto self = rt_.node_id();
  if (type == "node_down" || type == "node_suspect") {
    if (rt_.cluster().coordinator() != self) return out;  // evaluated once, by the coordinator
    for (auto& m : rt_.cluster().members()) {
      if (m.node_id == self || m.state == MemberState::left) continue;
      bool hit = type == "node_down" ? m.state == MemberState::dead : m.state == MemberState::suspect;
      out.push_back({m.node_id, hit ? 1.0 : 0.0, std::format("state {}, last error: {}", to_string(m.state), m.last_error)});
    }
  } else if (type == "service_failed" || type == "service_down") {
    // service_failed: crashed or unhealthy. service_down: additionally stopped (but not
    // deliberately disabled) - e.g. an operator forgot to start it again.
    for (auto& s : rt_.services().list()) {
      auto st = s->state();
      auto h = s->health();
      bool bad = st == ops::ServiceState::failed || (st == ops::ServiceState::running && !h.healthy) ||
                 (type == "service_down" && st == ops::ServiceState::stopped);
      out.push_back({s->name(), bad ? 1.0 : 0.0, std::format("{}: {}", ops::to_string(st), h.detail)});
    }
  } else if (type == "queue_backlog" || type == "queue_oldest_age_ms") {
    for (auto& q : rt_.broker().queues()) {
      auto n = q->config().name;
      double v = type == "queue_backlog" ? static_cast<double>(q->depth()) : static_cast<double>(q->oldest_ready_age_ms());
      out.push_back({n, v, std::format("{} = {}", type, v)});
    }
  } else if (type == "consumer_lag") {
    auto& b = rt_.broker();
    for (auto& g : b.groups().list()) {
      auto gname = jsonu::str(g.as_object(), "group");
      auto d = b.groups().describe(gname);
      std::map<std::string, double> lag;
      if (auto* offs = d.if_contains("offsets"); offs && offs->is_array())
        for (auto& o : offs->as_array()) {
          auto sname = jsonu::str(o.as_object(), "stream");
          auto p = jsonu::num<std::uint32_t>(o.as_object(), "partition");
          if (auto s = b.stream(sname)) {
            auto end = s->end_offset(p), committed = jsonu::num<std::uint64_t>(o.as_object(), "offset");
            lag[sname] += end > committed ? static_cast<double>(end - committed) : 0.0;
          }
        }
      for (auto& [s, l] : lag) out.push_back({gname + "/" + s, l, std::format("lag {} messages", l)});
    }
  } else {
    double v = 0;
    if (type == "message_failure_rate") v = num_at(latest, {"messages", "failed_ps"});
    else if (type == "delivery_failure_rate") v = num_at(latest, {"messages", "nacked_ps"}) + num_at(latest, {"messages", "timeouts_ps"});
    else if (type == "auth_failure_rate") v = num_at(latest, {"messages", "auth_failures_ps"});
    else if (type == "disk_usage_pct") v = num_at(latest, {"disk", "used_pct"});
    else if (type == "memory_pct") v = num_at(latest, {"memory_pct"});
    else if (type == "cpu_pct") v = num_at(latest, {"process", "cpu_pct_of_host"});
    else if (type == "publish_latency_p99_ms") v = num_at(latest, {"latency", "publish", "p99_ms"});
    else if (type == "delivery_latency_p99_ms") v = num_at(latest, {"latency", "delivery", "p99_ms"});
    else if (type == "error_rate") v = num_at(latest, {"errors", "per_s"});
    else if (type == "cluster_inconsistent") v = jsonu::boolean(rt_.cluster().status(), "membership_consistent", true) ? 0 : 1;
    else if (type == "connections_rejected_rate") v = num_at(latest, {"connections", "rejected_ps"});
    if (latest.empty() && type != "cluster_inconsistent") return out;
    out.push_back({self, v, std::format("{} = {:.2f}", type, v)});
  }
  return out;
}

void AlertEngine::evaluate() {
  auto now = now_ms();
  std::vector<AlertRule> rules;
  {
    std::lock_guard lk(mu_);
    for (auto& [_, r] : rules_)
      if (r.enabled) rules.push_back(r);
  }
  std::map<std::string, std::vector<Observation>> cache;
  struct Note {
    Incident inc;
    std::string event;
    std::vector<std::string> channels;
  };
  std::vector<Note> notes;
  for (auto& r : rules) {
    if (!cache.contains(r.type)) cache[r.type] = observe(r.type);
    std::set<std::string> seen;
    for (auto& o : cache[r.type]) {
      if (!auth::glob_match(r.selector, o.target)) continue;
      auto key = r.id + "|" + o.target;
      seen.insert(key);
      bool cond = compare(o.value, r.comparator, r.threshold);
      std::lock_guard lk(mu_);
      if (cond) {
        auto [pit, fresh] = pending_.try_emplace(key, now);
        auto open = open_.find(key);
        if (open == open_.end()) {
          if (now - pit->second < r.for_ms) continue;
          Incident inc;
          inc.id = "inc-" + random_hex(6);
          inc.rule_id = r.id;
          inc.rule_name = r.name;
          inc.type = r.type;
          inc.target = o.target;
          inc.severity = r.severity;
          inc.status = "firing";
          inc.value = o.value;
          inc.threshold = r.threshold;
          inc.node = rt_.node_id();
          inc.message = std::format("{}: {} {} {} on {} ({})", r.name, o.value, r.comparator, r.threshold, o.target, o.detail);
          inc.started_at = inc.updated_at = now;
          inc.timeline.push_back(json::object{{"ts_ms", now}, {"event", "firing"}, {"detail", o.detail}});
          incidents_[inc.id] = inc;
          order_.push_back(inc.id);
          open_[key] = inc.id;
          persist_incident(inc);
          notes.push_back({inc, "firing", r.channels});
        } else {
          auto& inc = incidents_[open->second];
          inc.value = o.value;
          if (r.escalate_after_ms && !inc.escalated && inc.status == "firing" && now - inc.started_at >= r.escalate_after_ms) {
            inc.escalated = true;
            inc.severity = "critical";
            inc.updated_at = now;
            inc.timeline.push_back(json::object{{"ts_ms", now}, {"event", "escalated"},
                                                {"detail", std::format("unacknowledged for {} ms", now - inc.started_at)}});
            persist_incident(inc);
            auto ch = r.escalate_channels.empty() ? r.channels : r.escalate_channels;
            notes.push_back({inc, "escalated", ch});
          }
        }
      } else {
        pending_.erase(key);
        if (auto open = open_.find(key); open != open_.end()) {
          auto& inc = incidents_[open->second];
          inc.status = "resolved";
          inc.resolved_at = inc.updated_at = now;
          inc.resolved_by = "auto";
          inc.resolution = "condition cleared: " + o.detail;
          inc.value = o.value;
          inc.timeline.push_back(json::object{{"ts_ms", now}, {"event", "resolved"}, {"detail", inc.resolution}});
          persist_incident(inc);
          notes.push_back({inc, "resolved", r.channels});
          open_.erase(open);
        }
      }
    }
    // targets that vanished (queue deleted, node removed...) resolve their incidents
    std::lock_guard lk(mu_);
    for (auto it = open_.begin(); it != open_.end();) {
      if (it->first.starts_with(r.id + "|") && !seen.contains(it->first) && (r.type != "node_down" && r.type != "node_suspect")) {
        auto& inc = incidents_[it->second];
        inc.status = "resolved";
        inc.resolved_at = inc.updated_at = now;
        inc.resolved_by = "auto";
        inc.resolution = "target no longer exists";
        inc.timeline.push_back(json::object{{"ts_ms", now}, {"event", "resolved"}, {"detail", inc.resolution}});
        persist_incident(inc);
        it = open_.erase(it);
      } else {
        ++it;
      }
    }
  }
  {
    std::lock_guard lk(mu_);
    while (order_.size() > 5000) {
      auto& id = order_.front();
      if (incidents_[id].status != "resolved") break;
      incidents_.erase(id);
      order_.pop_front();
    }
  }
  for (auto& n : notes) notify(n.inc, n.event, n.channels);
}

void AlertEngine::notify(const Incident& inc, const std::string& event, const std::vector<std::string>& names) {
  std::vector<AlertChannel> chans;
  {
    std::lock_guard lk(mu_);
    for (auto& n : names)
      if (auto it = channels_.find(n); it != channels_.end() && it->second.enabled) chans.push_back(it->second);
  }
  auto level = event == "resolved" ? log::Level::info : inc.severity == "critical" ? log::Level::error : log::Level::warn;
  for (auto& c : chans) {
    if (severity_rank(inc.severity) < severity_rank(c.min_severity) && event != "resolved") continue;
    if (c.type == "log") {
      log::emit(level, "alerts", std::format("[{}] {} {}", inc.severity, event, inc.message),
                {{"incident", inc.id}, {"rule", inc.rule_id}, {"target", inc.target}, {"event", event}});
      continue;
    }
    json::object payload{{"event", event}, {"cluster", rt_.config().cluster_name}, {"node", rt_.node_id()},
                         {"incident", inc.to_json()}, {"text", std::format("[RStratix {}] {} - {}", inc.severity, event, inc.message)}};
    net::HttpClientRequest req{c.url, "POST", json::serialize(payload), c.headers, std::chrono::milliseconds(5000)};
    // Delivered on the blocking pool: a slow or unreachable endpoint (up to the 5 s
    // timeout) must not delay the evaluation of other rules.
    auto deliver = [req = std::move(req), channel = c.name, incident = inc.id]() {
      auto res = net::http_fetch(req);
      if (!res || res->status >= 300)
        log::emit(log::Level::error, "alerts", "alert notification failed",
                  {{"channel", channel}, {"incident", incident}, {"error", res ? std::format("HTTP {}", res->status) : res.error().message}});
    };
    try {
      exec::Router::instance().post("webhook", std::move(deliver));
    } catch (const exec::Overloaded& e) {
      log::emit(log::Level::error, "alerts", "alert notification dropped", {{"channel", c.name}, {"incident", inc.id}, {"error", e.what()}});
    }
  }
}

void AlertEngine::persist_incident(const Incident& inc) { history_store_->append("incident", inc.to_json()); }

std::vector<AlertRule> AlertEngine::rules() const {
  std::lock_guard lk(mu_);
  std::vector<AlertRule> v;
  for (auto& [_, r] : rules_) v.push_back(r);
  return v;
}

Result<void> AlertEngine::put_rule(AlertRule r) {
  std::lock_guard lk(mu_);
  for (auto& c : r.channels)
    if (!channels_.contains(c)) return err(Errc::invalid_argument, "unknown channel " + c);
  for (auto& c : r.escalate_channels)
    if (!channels_.contains(c)) return err(Errc::invalid_argument, "unknown channel " + c);
  rules_[r.id] = r;
  store_->append("rule", r.to_json());
  return {};
}

Result<void> AlertEngine::delete_rule(const std::string& id) {
  std::lock_guard lk(mu_);
  if (!rules_.erase(id)) return err(Errc::not_found, "unknown rule " + id);
  store_->append("rule.delete", json::object{{"id", id}});
  return {};
}

std::vector<AlertChannel> AlertEngine::channels() const {
  std::lock_guard lk(mu_);
  std::vector<AlertChannel> v;
  for (auto& [_, c] : channels_) v.push_back(c);
  return v;
}

Result<void> AlertEngine::put_channel(AlertChannel c) {
  std::lock_guard lk(mu_);
  channels_[c.name] = c;
  json::object o = c.to_json();
  json::object h;
  for (auto& [k, v] : c.headers) h[k] = v;  // persist real header values
  o["headers"] = std::move(h);
  store_->append("channel", std::move(o));
  return {};
}

Result<void> AlertEngine::delete_channel(const std::string& name) {
  std::lock_guard lk(mu_);
  for (auto& [_, r] : rules_)
    if (std::find(r.channels.begin(), r.channels.end(), name) != r.channels.end())
      return err(Errc::conflict, "channel used by rule " + r.id);
  if (!channels_.erase(name)) return err(Errc::not_found, "unknown channel " + name);
  store_->append("channel.delete", json::object{{"name", name}});
  return {};
}

Result<json::object> AlertEngine::test_channel(const std::string& name) {
  AlertChannel c;
  {
    std::lock_guard lk(mu_);
    auto it = channels_.find(name);
    if (it == channels_.end()) return err(Errc::not_found, "unknown channel " + name);
    c = it->second;
  }
  Incident t;
  t.id = "test";
  t.rule_id = "test";
  t.rule_name = "notification test";
  t.severity = "info";
  t.status = "firing";
  t.node = rt_.node_id();
  t.message = "This is a test notification from RStratix";
  t.started_at = now_ms();
  if (c.type == "log") {
    notify(t, "test", {name});
    return json::object{{"ok", true}, {"channel", name}, {"type", "log"}};
  }
  json::object payload{{"event", "test"}, {"node", rt_.node_id()}, {"incident", t.to_json()}, {"text", t.message}};
  auto res = net::http_fetch({c.url, "POST", json::serialize(payload), c.headers, std::chrono::milliseconds(5000)});
  if (!res) return err(Errc::unavailable, res.error().message);
  return json::object{{"ok", res->status < 300}, {"status", res->status}, {"elapsed_ms", res->elapsed_ms}};
}

std::vector<Incident> AlertEngine::incidents(bool active_only, std::size_t limit) const {
  std::lock_guard lk(mu_);
  std::vector<Incident> v;
  for (auto it = order_.rbegin(); it != order_.rend() && v.size() < limit; ++it) {
    auto& i = incidents_.at(*it);
    if (active_only && i.status == "resolved") continue;
    v.push_back(i);
  }
  return v;
}

std::optional<Incident> AlertEngine::incident(const std::string& id) const {
  std::lock_guard lk(mu_);
  auto it = incidents_.find(id);
  if (it == incidents_.end()) return std::nullopt;
  return it->second;
}

Result<void> AlertEngine::acknowledge(const std::string& id, const std::string& by, const std::string& note) {
  std::lock_guard lk(mu_);
  auto it = incidents_.find(id);
  if (it == incidents_.end()) return err(Errc::not_found, "unknown incident " + id);
  auto& i = it->second;
  if (i.status != "firing") return err(Errc::conflict, "incident is " + i.status);
  i.status = "acknowledged";
  i.acked_at = i.updated_at = now_ms();
  i.acked_by = by;
  i.timeline.push_back(json::object{{"ts_ms", i.acked_at}, {"event", "acknowledged"}, {"by", by}, {"detail", note}});
  persist_incident(i);
  log::emit(log::Level::info, "alerts", "incident acknowledged", {{"incident", id}, {"by", by}});
  return {};
}

Result<void> AlertEngine::resolve(const std::string& id, const std::string& by, const std::string& note) {
  std::lock_guard lk(mu_);
  auto it = incidents_.find(id);
  if (it == incidents_.end()) return err(Errc::not_found, "unknown incident " + id);
  auto& i = it->second;
  if (i.status == "resolved") return {};
  i.status = "resolved";
  i.resolved_at = i.updated_at = now_ms();
  i.resolved_by = by;
  i.resolution = note.empty() ? "resolved manually" : note;
  i.timeline.push_back(json::object{{"ts_ms", i.resolved_at}, {"event", "resolved"}, {"by", by}, {"detail", i.resolution}});
  persist_incident(i);
  std::erase_if(open_, [&](auto& kv) { return kv.second == id; });
  pending_.erase(i.rule_id + "|" + i.target);
  log::emit(log::Level::info, "alerts", "incident resolved", {{"incident", id}, {"by", by}});
  return {};
}

}  // namespace rstratix::node
