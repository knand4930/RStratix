#pragma once
// Service supervision: every long-running component of a node (listeners, scheduler,
// housekeeping, pipelines, log collector, metrics sampler, cluster agent, alert
// engine...) is a Service with a real lifecycle, heartbeat, health check, OS thread ids
// (for per-thread CPU accounting) and a restart policy enforced by the supervisor.
#include <atomic>
#include <boost/json.hpp>
#include <condition_variable>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "rstratix/broker/errors.hpp"

namespace rstratix::ops {

enum class ServiceState { stopped, starting, running, stopping, failed, disabled };
const char* to_string(ServiceState s);

struct Health {
  bool healthy = true;
  std::string detail;
};

enum class RestartPolicy { never, on_failure, always };

class Service {
 public:
  Service(std::string name, std::string type, std::string description, std::vector<std::string> deps = {});
  virtual ~Service() = default;
  Service(const Service&) = delete;
  Service& operator=(const Service&) = delete;

  const std::string& name() const { return name_; }
  const std::string& type() const { return type_; }
  const std::vector<std::string>& dependencies() const { return deps_; }

  Result<void> start();
  Result<void> stop();
  ServiceState state() const { return state_.load(); }
  bool running() const { return state_ == ServiceState::running; }

  // Overridable behaviour
  virtual bool stoppable() const { return true; }
  virtual bool self_heartbeat() const { return false; }  // true: the worker beats itself
  virtual std::string stop_note() const { return {}; }  // why it is not stoppable
  virtual Health health() const;
  virtual boost::json::object config() const { return {}; }
  virtual boost::json::object details() const { return {}; }
  virtual std::vector<std::uint32_t> threads() const { return {}; }

  // Called by workers.
  void beat();
  void fail(const std::string& error);

  boost::json::object info() const;
  std::int64_t last_heartbeat() const { return last_beat_.load(); }
  std::int64_t heartbeat_interval_ms() const { return beat_interval_ms_; }
  std::uint32_t restarts() const { return restarts_; }
  void note_restart() { ++restarts_; }
  std::int64_t failed_at() const { return failed_at_.load(); }
  std::string last_error() const;
  void set_disabled(bool d);
  RestartPolicy restart_policy = RestartPolicy::on_failure;
  double cpu_pct = 0;  // updated by the supervisor from per-thread /proc accounting

 protected:
  virtual void on_start() = 0;  // throw to signal start failure
  virtual void on_stop() = 0;
  std::atomic<std::int64_t> beat_interval_ms_{1000};

 private:
  std::string name_, type_, description_;
  std::vector<std::string> deps_;
  std::atomic<ServiceState> state_{ServiceState::stopped};
  std::atomic<std::int64_t> started_at_{0}, stopped_at_{0}, last_beat_{0}, failed_at_{0};
  std::atomic<std::uint32_t> restarts_{0};
  mutable std::mutex mu_;
  std::string last_error_;
  std::int64_t last_error_at_ = 0;
  std::mutex lifecycle_mu_;
};

// A service backed by one dedicated thread that runs `step` every interval (or earlier
// when woken). An exception from `step` marks the service failed; the supervisor then
// applies the restart policy.
class LoopService : public Service {
 public:
  using Step = std::function<void(std::stop_token)>;
  LoopService(std::string name, std::string type, std::string description, std::vector<std::string> deps,
              std::function<std::int64_t()> interval_ms, Step step, std::int64_t grace_ms = 2000);  // unhealthy after 3 intervals + grace
  ~LoopService() override;
  void wake();
  bool self_heartbeat() const override { return true; }
  std::vector<std::uint32_t> threads() const override;
  Health health() const override;
  boost::json::object details() const override;

 protected:
  void on_start() override;
  void on_stop() override;

 private:
  std::function<std::int64_t()> interval_;
  Step step_;
  std::int64_t grace_ms_;
  std::jthread thread_;
  std::atomic<std::uint32_t> tid_{0};
  std::mutex wake_mu_;
  std::condition_variable_any wake_cv_;
  bool woken_ = false;
  std::atomic<std::uint64_t> iterations_{0};
  std::atomic<std::int64_t> last_step_us_{0};
};

// A service whose start/stop are plain callables (listeners, log collector...).
class CallbackService : public Service {
 public:
  struct Hooks {
    std::function<void()> start, stop;
    std::function<Health()> health;
    std::function<boost::json::object()> config, details;
    std::function<std::vector<std::uint32_t>()> threads;
    bool stoppable = true;
    std::string stop_note;
  };
  CallbackService(std::string name, std::string type, std::string description, std::vector<std::string> deps, Hooks h);
  bool stoppable() const override { return h_.stoppable; }
  std::string stop_note() const override { return h_.stop_note; }
  Health health() const override;
  boost::json::object config() const override { return h_.config ? h_.config() : boost::json::object{}; }
  boost::json::object details() const override { return h_.details ? h_.details() : boost::json::object{}; }
  std::vector<std::uint32_t> threads() const override { return h_.threads ? h_.threads() : std::vector<std::uint32_t>{}; }

 protected:
  void on_start() override;
  void on_stop() override;

 private:
  Hooks h_;
};

struct ServiceEvent {
  std::int64_t ts_ms;
  std::string service, event, detail, actor;
  boost::json::object to_json() const;
};

class ServiceManager {
 public:
  ServiceManager();
  ~ServiceManager();

  void add(std::shared_ptr<Service> s);
  std::shared_ptr<Service> get(const std::string& name) const;
  std::vector<std::shared_ptr<Service>> list() const;

  Result<void> start(const std::string& name, const std::string& actor = "system");
  // Stopping a service with running dependents fails unless `cascade` is set.
  Result<void> stop(const std::string& name, const std::string& actor = "system", bool cascade = false);
  Result<void> restart(const std::string& name, const std::string& actor = "system");
  Result<void> set_enabled(const std::string& name, bool enabled, const std::string& actor = "system");
  void start_all();
  void stop_all();

  // Supervisor: restarts failed services (policy + exponential backoff) and samples
  // per-thread CPU usage. Runs on its own thread once started.
  void start_supervisor(std::int64_t interval_ms = 1000);
  void stop_supervisor();
  void supervise_once();

  boost::json::object inspect(const std::string& name) const;  // info + threads + dependents
  std::vector<ServiceEvent> events(std::size_t limit = 200) const;
  std::vector<std::string> dependents(const std::string& name) const;
  std::function<void(const std::string&, bool)> on_enabled_changed;  // persistence hook
  std::uint32_t max_restarts = 10;            // within restart_window_ms, then give up
  std::int64_t restart_window_ms = 600'000;

 private:
  void record(const std::string& svc, const std::string& ev, const std::string& detail, const std::string& actor);
  mutable std::mutex mu_;
  std::vector<std::shared_ptr<Service>> order_;
  std::map<std::string, std::shared_ptr<Service>> by_name_;
  std::deque<ServiceEvent> events_;
  std::map<std::string, std::deque<std::int64_t>> recent_restarts_;
  std::map<std::uint32_t, std::uint64_t> prev_ticks_;
  std::int64_t prev_sample_us_ = 0;
  std::jthread supervisor_;
};

}  // namespace rstratix::ops
