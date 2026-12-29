#include "rstratix/ops/service.hpp"

#include <algorithm>
#include <format>
#include <set>

#include "rstratix/common/clock.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/ops/sysinfo.hpp"

namespace rstratix::ops {

namespace json = boost::json;

const char* to_string(ServiceState s) {
  switch (s) {
    case ServiceState::stopped: return "stopped";
    case ServiceState::starting: return "starting";
    case ServiceState::running: return "running";
    case ServiceState::stopping: return "stopping";
    case ServiceState::failed: return "failed";
    case ServiceState::disabled: return "disabled";
  }
  return "unknown";
}

// ------------------------------------------------------------------ Service
Service::Service(std::string name, std::string type, std::string description, std::vector<std::string> deps)
    : name_(std::move(name)), type_(std::move(type)), description_(std::move(description)), deps_(std::move(deps)) {}

Result<void> Service::start() {
  std::lock_guard lk(lifecycle_mu_);
  auto st = state_.load();
  if (st == ServiceState::disabled) return err(Errc::conflict, "service " + name_ + " is disabled; enable it first");
  if (st == ServiceState::running) return {};
  if (st == ServiceState::failed) {  // clean up the dead worker first
    try {
      on_stop();
    } catch (...) {
    }
  }
  state_ = ServiceState::starting;
  try {
    on_start();
  } catch (const std::exception& e) {
    state_ = ServiceState::failed;
    failed_at_ = now_ms();
    {
      std::lock_guard l(mu_);
      last_error_ = e.what();
      last_error_at_ = now_ms();
    }
    log::emit(log::Level::error, "supervisor", "service failed to start", {{"service", name_}, {"error", e.what()}});
    return err(Errc::internal, std::format("{} failed to start: {}", name_, e.what()));
  }
  started_at_ = now_ms();
  last_beat_ = now_ms();
  // The worker may have failed already: it stays failed, and the supervisor restarts it.
  if (auto was = ServiceState::starting; state_.compare_exchange_strong(was, ServiceState::running))
    log::emit(log::Level::info, "supervisor", "service started", {{"service", name_}});
  return {};
}

Result<void> Service::stop() {
  std::lock_guard lk(lifecycle_mu_);
  auto st = state_.load();
  if (st == ServiceState::stopped || st == ServiceState::disabled) return {};
  state_ = ServiceState::stopping;
  try {
    on_stop();
  } catch (const std::exception& e) {
    state_ = ServiceState::failed;
    std::lock_guard l(mu_);
    last_error_ = std::string("stop failed: ") + e.what();
    return err(Errc::internal, last_error_);
  }
  stopped_at_ = now_ms();
  state_ = ServiceState::stopped;
  log::emit(log::Level::info, "supervisor", "service stopped", {{"service", name_}});
  return {};
}

void Service::set_disabled(bool d) {
  std::lock_guard lk(lifecycle_mu_);
  if (d) state_ = ServiceState::disabled;
  else if (state_ == ServiceState::disabled) state_ = ServiceState::stopped;
}

void Service::beat() { last_beat_ = now_ms(); }

void Service::fail(const std::string& error) {
  failed_at_ = now_ms();
  {
    std::lock_guard l(mu_);
    last_error_ = error;
    last_error_at_ = now_ms();
  }
  state_ = ServiceState::failed;  // last: who sees it finds the time and the reason
}

std::string Service::last_error() const {
  std::lock_guard l(mu_);
  return last_error_;
}

Health Service::health() const {
  switch (state_.load()) {
    case ServiceState::running: return {true, "running"};
    case ServiceState::disabled: return {true, "disabled by administrator"};
    case ServiceState::failed: return {false, "failed: " + last_error()};
    case ServiceState::stopped: return {false, "stopped"};
    default: return {false, to_string(state_.load())};
  }
}

json::object Service::info() const {
  auto h = health();
  json::object o{{"name", name_},
                 {"type", type_},
                 {"description", description_},
                 {"status", to_string(state_.load())},
                 {"healthy", h.healthy},
                 {"health_detail", h.detail},
                 {"pid", ::getpid()},
                 {"started_at", started_at_.load()},
                 {"stopped_at", stopped_at_.load()},
                 {"restarts", restarts_.load()},
                 {"last_heartbeat", last_beat_.load()},
                 {"heartbeat_interval_ms", beat_interval_ms_.load()},
                 {"dependencies", jsonu::to_array(deps_)},
                 {"stoppable", stoppable()},
                 {"cpu_pct", cpu_pct},
                 {"restart_policy", restart_policy == RestartPolicy::never    ? "never"
                                    : restart_policy == RestartPolicy::always ? "always"
                                                                              : "on_failure"}};
  {
    std::lock_guard l(mu_);
    o["last_error"] = last_error_;
    o["last_error_at"] = last_error_at_;
  }
  if (!stoppable()) o["stop_note"] = stop_note();
  json::array t;
  for (auto tid : threads()) t.push_back(tid);
  o["threads"] = std::move(t);
  return o;
}

// ------------------------------------------------------------------ LoopService
LoopService::LoopService(std::string name, std::string type, std::string description, std::vector<std::string> deps,
                         std::function<std::int64_t()> interval_ms, Step step, std::int64_t grace_ms)
    : Service(std::move(name), std::move(type), std::move(description), std::move(deps)),
      interval_(std::move(interval_ms)), step_(std::move(step)), grace_ms_(grace_ms) {
  beat_interval_ms_ = interval_();
}

LoopService::~LoopService() {
  if (thread_.joinable()) {
    thread_.request_stop();
    wake_cv_.notify_all();
    thread_.join();
  }
}

void LoopService::on_start() {
  if (thread_.joinable()) thread_.join();
  beat_interval_ms_ = interval_();
  thread_ = std::jthread([this](std::stop_token st) {
    log::set_thread_service(name());
    set_thread_name("rsx-" + name());
    tid_ = current_tid();
    while (!st.stop_requested()) {
      auto t0 = mono_us();
      try {
        step_(st);
      } catch (const std::exception& e) {
        fail(e.what());
        log::emit(log::Level::error, "supervisor", "service crashed", {{"service", name()}, {"error", e.what()}});
        return;
      }
      last_step_us_ = mono_us() - t0;
      ++iterations_;
      beat();
      beat_interval_ms_ = std::max<std::int64_t>(1, interval_());
      std::unique_lock lk(wake_mu_);
      wake_cv_.wait_for(lk, st, std::chrono::milliseconds(beat_interval_ms_.load()), [&] { return woken_; });
      woken_ = false;
    }
  });
}

void LoopService::on_stop() {
  if (!thread_.joinable()) return;
  thread_.request_stop();
  wake_cv_.notify_all();
  thread_.join();
  tid_ = 0;
}

void LoopService::wake() {
  {
    std::lock_guard lk(wake_mu_);
    woken_ = true;
  }
  wake_cv_.notify_all();
}

std::vector<std::uint32_t> LoopService::threads() const {
  if (auto t = tid_.load()) return {t};
  return {};
}

Health LoopService::health() const {
  auto h = Service::health();
  if (state() != ServiceState::running) return h;
  auto age = now_ms() - last_heartbeat();
  auto limit = 3 * beat_interval_ms_.load() + grace_ms_;
  if (age > limit) return {false, std::format("no heartbeat for {} ms (limit {} ms) - worker stuck?", age, limit)};
  return {true, std::format("heartbeat {} ms ago", age)};
}

json::object LoopService::details() const {
  return json::object{{"iterations", iterations_.load()}, {"last_step_us", last_step_us_.load()}, {"interval_ms", beat_interval_ms_.load()}};
}

// ------------------------------------------------------------------ CallbackService
CallbackService::CallbackService(std::string name, std::string type, std::string description, std::vector<std::string> deps,
                                 Hooks h)
    : Service(std::move(name), std::move(type), std::move(description), std::move(deps)), h_(std::move(h)) {}

void CallbackService::on_start() {
  if (h_.start) h_.start();
}
void CallbackService::on_stop() {
  if (h_.stop) h_.stop();
}
Health CallbackService::health() const {
  auto h = Service::health();
  if (state() == ServiceState::running && h_.health) return h_.health();
  return h;
}

// ------------------------------------------------------------------ manager
json::object ServiceEvent::to_json() const {
  return json::object{{"ts_ms", ts_ms}, {"service", service}, {"event", event}, {"detail", detail}, {"actor", actor}};
}

ServiceManager::ServiceManager() = default;
ServiceManager::~ServiceManager() { stop_supervisor(); }

void ServiceManager::add(std::shared_ptr<Service> s) {
  std::lock_guard lk(mu_);
  by_name_[s->name()] = s;
  order_.push_back(std::move(s));
}

std::shared_ptr<Service> ServiceManager::get(const std::string& name) const {
  std::lock_guard lk(mu_);
  auto it = by_name_.find(name);
  return it == by_name_.end() ? nullptr : it->second;
}

std::vector<std::shared_ptr<Service>> ServiceManager::list() const {
  std::lock_guard lk(mu_);
  return order_;
}

std::vector<std::string> ServiceManager::dependents(const std::string& name) const {
  std::vector<std::string> out;
  for (auto& s : list())
    if (std::find(s->dependencies().begin(), s->dependencies().end(), name) != s->dependencies().end()) out.push_back(s->name());
  return out;
}

void ServiceManager::record(const std::string& svc, const std::string& ev, const std::string& detail, const std::string& actor) {
  std::lock_guard lk(mu_);
  events_.push_back({now_ms(), svc, ev, detail, actor});
  while (events_.size() > 1000) events_.pop_front();
}

std::vector<ServiceEvent> ServiceManager::events(std::size_t limit) const {
  std::lock_guard lk(mu_);
  std::vector<ServiceEvent> v;
  for (auto it = events_.rbegin(); it != events_.rend() && v.size() < limit; ++it) v.push_back(*it);
  std::reverse(v.begin(), v.end());
  return v;
}

Result<void> ServiceManager::start(const std::string& name, const std::string& actor) {
  auto s = get(name);
  if (!s) return err(Errc::not_found, "unknown service " + name);
  for (auto& d : s->dependencies()) {
    auto dep = get(d);
    if (dep && dep->state() != ServiceState::running)
      if (auto r = start(d, actor); !r)
        return err(Errc::conflict, std::format("cannot start {}: dependency {} failed: {}", name, d, r.error().message));
  }
  auto r = s->start();
  record(name, r ? "started" : "start_failed", r ? "" : r.error().message, actor);
  return r;
}

Result<void> ServiceManager::stop(const std::string& name, const std::string& actor, bool cascade) {
  auto s = get(name);
  if (!s) return err(Errc::not_found, "unknown service " + name);
  if (!s->stoppable() && actor != "shutdown")
    return err(Errc::conflict, std::format("service {} cannot be stopped individually: {}", name, s->stop_note()));
  std::vector<std::string> running_deps;
  for (auto& d : dependents(name))
    if (auto ds = get(d); ds && ds->state() == ServiceState::running) running_deps.push_back(d);
  if (!running_deps.empty()) {
    if (!cascade) {
      std::string list;
      for (auto& d : running_deps) list += (list.empty() ? "" : ", ") + d;
      return err(Errc::conflict, std::format("{} is required by running service(s): {} (use cascade)", name, list));
    }
    for (auto& d : running_deps)
      if (auto r = stop(d, actor, true); !r) return r;
  }
  auto r = s->stop();
  record(name, r ? "stopped" : "stop_failed", r ? "" : r.error().message, actor);
  return r;
}

Result<void> ServiceManager::restart(const std::string& name, const std::string& actor) {
  auto s = get(name);
  if (!s) return err(Errc::not_found, "unknown service " + name);
  if (!s->stoppable()) return err(Errc::conflict, std::format("service {} cannot be restarted individually: {}", name, s->stop_note()));
  std::vector<std::string> running_deps;
  for (auto& d : dependents(name))
    if (auto ds = get(d); ds && ds->state() == ServiceState::running) running_deps.push_back(d);
  if (auto r = stop(name, actor, true); !r) return r;
  s->note_restart();
  if (auto r = start(name, actor); !r) return r;
  for (auto& d : running_deps) (void)start(d, actor);
  record(name, "restarted", "", actor);
  return {};
}

Result<void> ServiceManager::set_enabled(const std::string& name, bool enabled, const std::string& actor) {
  auto s = get(name);
  if (!s) return err(Errc::not_found, "unknown service " + name);
  if (!enabled) {
    if (!s->stoppable()) return err(Errc::conflict, std::format("service {} cannot be disabled: {}", name, s->stop_note()));
    if (auto r = stop(name, actor, false); !r) return r;
    s->set_disabled(true);
  } else {
    s->set_disabled(false);
    if (auto r = start(name, actor); !r) return r;
  }
  record(name, enabled ? "enabled" : "disabled", "", actor);
  if (on_enabled_changed) on_enabled_changed(name, enabled);
  return {};
}

void ServiceManager::start_all() {
  for (auto& s : list())
    if (s->state() != ServiceState::disabled) (void)start(s->name(), "startup");
}

void ServiceManager::stop_all() {
  stop_supervisor();
  auto l = list();
  for (auto it = l.rbegin(); it != l.rend(); ++it) {
    if ((*it)->state() == ServiceState::disabled) continue;
    auto r = (*it)->stop();
    record((*it)->name(), r ? "stopped" : "stop_failed", r ? "" : r.error().message, "shutdown");
  }
}

void ServiceManager::supervise_once() {
  auto now = now_ms();
  for (auto& s : list()) {
    if (s->state() != ServiceState::failed || s->restart_policy == RestartPolicy::never) continue;
    std::size_t recent;
    {
      std::lock_guard lk(mu_);
      auto& q = recent_restarts_[s->name()];
      while (!q.empty() && now - q.front() > restart_window_ms) q.pop_front();
      recent = q.size();
    }
    if (recent >= max_restarts) continue;  // gave up; stays failed until an operator acts
    auto backoff = std::min<std::int64_t>(30'000, 500ll << std::min<std::size_t>(recent, 6));
    if (now - s->failed_at() < backoff) continue;
    log::emit(log::Level::warn, "supervisor", "restarting failed service",
              {{"service", s->name()}, {"attempt", std::to_string(recent + 1)}, {"last_error", s->last_error()}});
    s->note_restart();
    auto r = s->start();
    {
      std::lock_guard lk(mu_);
      recent_restarts_[s->name()].push_back(now);
    }
    record(s->name(), r ? "auto_restarted" : "auto_restart_failed", r ? s->last_error() : r.error().message, "supervisor");
    if (recent + 1 >= max_restarts)
      log::emit(log::Level::error, "supervisor", "service restart limit reached; manual intervention required",
                {{"service", s->name()}, {"restarts", std::to_string(recent + 1)}});
  }
  // services without their own worker loop get a heartbeat when their health check passes
  for (auto& s : list())
    if (!s->self_heartbeat() && s->state() == ServiceState::running && s->health().healthy) s->beat();
  // per-thread CPU accounting
  auto ts = thread_stats();
  auto now_us = mono_us();
  double elapsed = prev_sample_us_ ? static_cast<double>(now_us - prev_sample_us_) / 1e6 : 0;
  std::map<std::uint32_t, std::uint64_t> ticks;
  for (auto& t : ts) ticks[t.tid] = t.utime_ticks + t.stime_ticks;
  for (auto& s : list()) {
    double used = 0;
    for (auto tid : s->threads()) {
      auto cur = ticks.find(tid);
      auto prev = prev_ticks_.find(tid);
      if (cur != ticks.end() && prev != prev_ticks_.end() && cur->second >= prev->second)
        used += static_cast<double>(cur->second - prev->second);
    }
    if (elapsed > 0) s->cpu_pct = 100.0 * used / static_cast<double>(clock_ticks_per_second()) / elapsed;
  }
  prev_ticks_ = std::move(ticks);
  prev_sample_us_ = now_us;
}

void ServiceManager::start_supervisor(std::int64_t interval_ms) {
  if (supervisor_.joinable()) return;
  supervisor_ = std::jthread([this, interval_ms](std::stop_token st) {
    log::set_thread_service("supervisor");
    set_thread_name("rsx-supervisor");
    std::mutex m;
    std::condition_variable_any cv;
    while (!st.stop_requested()) {
      try {
        supervise_once();
      } catch (const std::exception& e) {
        log::error("supervisor iteration failed: {}", e.what());
      }
      std::unique_lock lk(m);
      cv.wait_for(lk, st, std::chrono::milliseconds(interval_ms), [] { return false; });
    }
  });
}

void ServiceManager::stop_supervisor() {
  if (supervisor_.joinable()) {
    supervisor_.request_stop();
    supervisor_.join();
  }
}

json::object ServiceManager::inspect(const std::string& name) const {
  auto s = get(name);
  if (!s) return {};
  auto o = s->info();
  o["config"] = s->config();
  o["details"] = s->details();
  o["dependents"] = jsonu::to_array(dependents(name));
  json::array threads;
  auto all = thread_stats();
  for (auto tid : s->threads())
    for (auto& t : all)
      if (t.tid == tid)
        threads.push_back(json::object{{"tid", t.tid}, {"name", t.name}, {"state", std::string(1, t.state)},
                                       {"cpu_seconds", static_cast<double>(t.utime_ticks + t.stime_ticks) / clock_ticks_per_second()}});
  o["threads"] = std::move(threads);
  json::array ev;
  for (auto& e : events(500))
    if (e.service == name) ev.push_back(e.to_json());
  o["events"] = std::move(ev);
  return o;
}

}  // namespace rstratix::ops
