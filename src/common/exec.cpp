#include "rstratix/common/exec.hpp"

#include <openssl/crypto.h>

#include <algorithm>
#include <condition_variable>
#include <deque>
#include <mutex>
#include <thread>
#include <unordered_map>

#include "rstratix/common/clock.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/common/metrics.hpp"
#include "rstratix/storage/sync.hpp"

namespace rstratix::exec {

std::string_view pool_name(Pool p) {
  switch (p) {
    case Pool::inline_: return "inline";
    case Pool::blocking: return "blocking";
    case Pool::compute: return "compute";
  }
  return "?";
}

std::optional<Pool> parse_pool(std::string_view s) {
  if (s == "inline") return Pool::inline_;
  if (s == "blocking") return Pool::blocking;
  if (s == "compute") return Pool::compute;
  return std::nullopt;
}

const std::vector<WorkloadInfo>& workloads() {
  static const std::vector<WorkloadInfo> w = {
      {"diagnostics", Pool::blocking, "diagnostics checks (disk, storage CRC scan, connectivity probes)"},
      {"storage_verify", Pool::blocking, "full storage CRC verification (reads every segment)"},
      {"log_query", Pool::blocking, "log search, trace/request-id lookup and statistics over log files"},
      {"log_export", Pool::blocking, "log export"},
      {"config_backup", Pool::blocking, "configuration backup and restore (file I/O, fsync)"},
      {"tier_read", Pool::blocking, "reads of messages that are in the object store (network I/O)"},
      {"webhook", Pool::blocking, "outbound alert notifications and channel tests (network I/O)"},
      {"kafka", Pool::blocking, "Kafka listener: logins, topic management, large batches"},
      {"transaction", Pool::blocking, "atomic publishes to several destinations (wait for the transaction log)"},
      {"replicated_publish", Pool::blocking, "HTTP publishes to replicated streams and queues, and acknowledgements (wait for a Raft majority)"},
      {"forward", Pool::blocking, "management calls forwarded to other cluster nodes (synchronous HTTP client)"},
  };
  return w;
}

// ------------------------------------------------------------------ Executor
// A pool with one bounded FIFO whose thread count adapts to the work: a thread is
// added when work is queued and every thread is busy (up to max_threads, unless growth
// is frozen under resource pressure); a thread that stays idle for idle_timeout exits
// (down to min_threads). Work here is coarse (milliseconds), so one queue has
// negligible contention. Every thread is joined: a retiring thread files itself as
// finished and is joined by the next submit() or by stop(), never under the lock.
class Router::Executor {
 public:
  Executor(std::string name, unsigned min_threads, unsigned max_threads, std::size_t limit)
      : name_(std::move(name)), min_(min_threads), max_(std::max(1u, max_threads)), limit_(limit) {}
  ~Executor() { stop(); }

  void set_limit(std::size_t l) {
    std::lock_guard lk(mu_);
    limit_ = l;
  }
  void set_bounds(unsigned min_threads, unsigned max_threads) {
    std::lock_guard lk(mu_);
    min_ = min_threads;
    max_ = std::max(1u, max_threads);
    cv_.notify_all();  // let surplus idle threads re-check and exit
  }
  void set_frozen(bool f) {
    std::lock_guard lk(mu_);
    frozen_ = f;
  }

  void submit(std::move_only_function<void()> fn) {
    std::vector<std::thread> reap;
    {
      std::lock_guard lk(mu_);
      take_finished_locked(reap);
      if (stop_) throw Overloaded(name_ + " pool is stopped");
      if (limit_ && q_.size() >= limit_) {
        ++rejected_;
        throw Overloaded(std::format("{} pool is saturated ({} queued, {} threads); try again later", name_, q_.size(), live_));
      }
      q_.push_back({std::move(fn), mono_us()});
      high_water_ = std::max(high_water_, q_.size());
      // grow: queued work and no idle thread (always at least one thread)
      if (live_ == 0 || (idle_ < q_.size() && live_ < max_ && !frozen_)) spawn_locked();
    }
    cv_.notify_one();
    for (auto& t : reap) t.join();  // already exiting
  }

  void stop() {
    std::vector<std::thread> all;
    {
      std::lock_guard lk(mu_);
      stop_ = true;
      for (auto& [_, t] : threads_) all.push_back(std::move(t));
      threads_.clear();
      finished_.clear();
    }
    cv_.notify_all();
    for (auto& t : all) t.join();
  }

  boost::json::object stats() const {
    std::lock_guard lk(mu_);
    auto done = completed_;
    return {{"threads", live_},
            {"min_threads", min_},
            {"max_threads", max_},
            {"idle", idle_},
            {"growth", frozen_ ? "frozen" : "allowed"},
            {"queued", q_.size()},
            {"queue_high_water", high_water_},
            {"queue_limit", limit_},
            {"running", running_},
            {"completed", done},
            {"rejected", rejected_},
            {"threads_started", started_},
            {"threads_retired", retired_},
            {"avg_wait_us", done ? wait_total_ / done : 0},
            {"max_wait_us", wait_max_},
            {"avg_run_us", done ? run_total_ / done : 0},
            {"max_run_us", run_max_}};
  }

 private:
  struct Item {
    std::move_only_function<void()> fn;
    std::int64_t enq_us;
  };
  static constexpr auto kIdleTimeout = std::chrono::seconds(30);

  void spawn_locked() {
    ++live_;
    ++started_;
    auto idx = started_;
    // The thread needs mu_ (held here) before it can finish, so it is registered first.
    threads_.emplace(idx, std::thread([this, idx] {
#ifdef __linux__
      pthread_setname_np(pthread_self(), std::format("rsx-{}-{}", name_.substr(0, 5), idx % 1000).c_str());
#endif
      log::set_thread_service("exec-" + name_);
      loop(idx);
      ::OPENSSL_thread_stop();  // frees this thread's OpenSSL state
    }));
  }

  void take_finished_locked(std::vector<std::thread>& out) {
    for (auto id : finished_)
      if (auto it = threads_.find(id); it != threads_.end()) {
        out.push_back(std::move(it->second));
        threads_.erase(it);
      }
    finished_.clear();
  }

  void loop(std::uint64_t self) {
    static auto& m_wait = metrics::Registry::global().histogram("rstratix_exec_wait_seconds", "", "time work waited for an execution-pool thread");
    std::unique_lock lk(mu_);
    for (;;) {
      ++idle_;
      bool timed_out = !cv_.wait_for(lk, kIdleTimeout, [&] { return stop_ || !q_.empty() || live_ > max_; });
      --idle_;
      if (q_.empty() && (stop_ || live_ > max_ || (timed_out && live_ > min_))) break;  // retire
      if (q_.empty()) continue;
      auto it = std::move(q_.front());
      q_.pop_front();
      ++running_;
      lk.unlock();
      auto t0 = mono_us();
      auto wait = static_cast<std::uint64_t>(t0 - it.enq_us);
      m_wait.observe_us(wait);
      try {
        it.fn();
      } catch (const std::exception& e) {
        log::error("{} pool task failed: {}", name_, e.what());
      } catch (...) {
        log::error("{} pool task failed", name_);
      }
      auto run = static_cast<std::uint64_t>(mono_us() - t0);
      lk.lock();
      --running_;
      ++completed_;
      wait_total_ += wait;
      run_total_ += run;
      wait_max_ = std::max(wait_max_, wait);
      run_max_ = std::max(run_max_, run);
    }
    --live_;
    ++retired_;
    if (!stop_) finished_.push_back(self);  // joined by the next submit() (stop() joins everything)
  }

  std::string name_;
  unsigned min_, max_;
  std::size_t limit_;
  mutable std::mutex mu_;
  std::condition_variable cv_;
  std::unordered_map<std::uint64_t, std::thread> threads_;
  std::vector<std::uint64_t> finished_;
  std::deque<Item> q_;
  bool stop_ = false, frozen_ = false;
  std::size_t live_ = 0, idle_ = 0, high_water_ = 0, running_ = 0;
  std::uint64_t completed_ = 0, rejected_ = 0, wait_total_ = 0, run_total_ = 0, wait_max_ = 0, run_max_ = 0, started_ = 0,
                retired_ = 0;
};

struct Router::WorkloadStats {
  std::atomic<std::uint64_t> count{0}, inline_count{0}, rejected{0};
};

// ------------------------------------------------------------------ Router
Router::Router() {
  for (auto& w : workloads()) routes_[w.name] = w.default_pool;
}
Router::~Router() { stop(); }

Router& Router::instance() {
  // OpenSSL first: exit handlers run in reverse order, so the pools' threads have
  // ended, and freed their OpenSSL state, before OpenSSL cleans up.
  static const int ssl = ::OPENSSL_init_crypto(OPENSSL_INIT_LOAD_CRYPTO_STRINGS | OPENSSL_INIT_LOAD_CONFIG, nullptr);
  (void)ssl;
  static Router r;
  return r;
}

void Router::begin_offload(const void* ctx) {
  std::lock_guard lk(off_mu_);
  ++offloads_[ctx];
}

void Router::end_offload(const void* ctx) {
  std::lock_guard lk(off_mu_);
  if (auto it = offloads_.find(ctx); it != offloads_.end() && --it->second == 0) {
    offloads_.erase(it);
    off_cv_.notify_all();
  }
}

bool Router::wait_offloads(const void* ctx, std::chrono::milliseconds timeout) {
  std::unique_lock lk(off_mu_);
  return off_cv_.wait_for(lk, timeout, [&] { return !offloads_.contains(ctx); });
}

namespace {
std::string_view trim_sv(std::string_view v) {
  while (!v.empty() && (v.front() == ' ' || v.front() == '\t')) v.remove_prefix(1);
  while (!v.empty() && (v.back() == ' ' || v.back() == '\t')) v.remove_suffix(1);
  return v;
}
// Parses "workload=pool, ..." (whitespace tolerated). Returns false with a message.
bool parse_routes(std::string_view routes, std::vector<std::pair<std::string, Pool>>& out, std::string* error) {
  std::size_t pos = 0;
  while (pos <= routes.size()) {
    auto end = routes.find(',', pos);
    if (end == std::string_view::npos) end = routes.size();
    auto item = trim_sv(routes.substr(pos, end - pos));
    pos = end + 1;
    if (item.empty()) continue;
    auto eq = item.find('=');
    auto w = trim_sv(item.substr(0, eq));
    auto p = eq == std::string_view::npos ? std::nullopt : parse_pool(trim_sv(item.substr(eq + 1)));
    if (!p) {
      if (error) *error = std::format("exec_routes: '{}' must be workload=inline|blocking|compute", item);
      return false;
    }
    if (std::none_of(workloads().begin(), workloads().end(), [&](auto& x) { return x.name == w; })) {
      if (error) {
        std::string names;
        for (auto& x : workloads()) names += (names.empty() ? "" : ", ") + x.name;
        *error = std::format("exec_routes: unknown workload '{}' (known: {})", w, names);
      }
      return false;
    }
    out.emplace_back(std::string(w), *p);
  }
  return true;
}
}  // namespace

bool Router::validate_routes(std::string_view routes, std::string* error) {
  std::vector<std::pair<std::string, Pool>> v;
  return parse_routes(routes, v, error);
}

bool Router::configure(const Settings& s, std::string* error) {
  std::vector<std::pair<std::string, Pool>> parsed;
  if (!parse_routes(s.routes, parsed, error)) return false;
  std::lock_guard lk(mu_);
  settings_ = s;
  if (blocking_) blocking_->set_limit(s.queue_limit), blocking_->set_bounds(bounds_locked(Pool::blocking).first, bounds_locked(Pool::blocking).second);
  if (compute_) compute_->set_limit(s.queue_limit), compute_->set_bounds(bounds_locked(Pool::compute).first, bounds_locked(Pool::compute).second);
  routes_.clear();
  for (auto& w : workloads()) routes_[w.name] = w.default_pool;
  for (auto& [w, p] : parsed) routes_[w] = p;
  return true;
}

Pool Router::route(std::string_view workload) const {
  std::lock_guard lk(mu_);
  auto it = routes_.find(workload);
  return it == routes_.end() ? Pool::inline_ : it->second;
}

// Thread bounds: an administrator's exec_*_threads is the maximum; otherwise the maximum
// follows the node's core budget (blocking work waits on I/O, so it may use more
// threads than cores). Pools always keep at least one thread once started.
std::pair<unsigned, unsigned> Router::bounds_locked(Pool p) const {
  auto cores = settings_.cores ? settings_.cores : std::max(1u, std::thread::hardware_concurrency());
  if (p == Pool::compute) return {1u, settings_.compute_threads ? settings_.compute_threads : std::clamp(cores, 1u, 64u)};
  return {1u, settings_.blocking_threads ? settings_.blocking_threads : std::clamp(cores, 2u, 32u)};
}

Router::Executor& Router::executor(Pool p) {
  std::lock_guard lk(mu_);
  auto& slot = p == Pool::compute ? compute_ : blocking_;
  if (!slot) {
    auto [mn, mx] = bounds_locked(p);
    slot = std::make_unique<Executor>(std::string(pool_name(p)), mn, mx, settings_.queue_limit);
    slot->set_frozen(frozen_);
  }
  return *slot;
}

void Router::set_growth_frozen(bool frozen) {
  std::lock_guard lk(mu_);
  frozen_ = frozen;
  if (blocking_) blocking_->set_frozen(frozen);
  if (compute_) compute_->set_frozen(frozen);
}

Router::WorkloadStats& Router::wstats(std::string_view workload) {
  std::lock_guard lk(mu_);
  auto it = wstats_.find(workload);
  if (it == wstats_.end()) it = wstats_.emplace(std::string(workload), std::make_unique<WorkloadStats>()).first;
  return *it->second;
}

void Router::post(std::string_view workload, std::move_only_function<void()> fn) {
  auto& ws = wstats(workload);
  ++ws.count;
  auto p = route(workload);
  if (p == Pool::inline_) {
    ++ws.inline_count;
    fn();
    return;
  }
  try {
    executor(p).submit(std::move(fn));
  } catch (const Overloaded&) {
    ++ws.rejected;
    throw;
  }
}

boost::json::object Router::stats() const {
  boost::json::object pools, wl;
  {
    std::lock_guard lk(mu_);
    pools["blocking"] = blocking_ ? blocking_->stats() : boost::json::object{{"threads", 0}, {"state", "not started (no work yet)"}};
    pools["compute"] = compute_ ? compute_->stats() : boost::json::object{{"threads", 0}, {"state", "not started (no work yet)"}};
    for (auto& w : workloads()) {
      auto it = routes_.find(w.name);
      boost::json::object o{{"pool", pool_name(it->second)}, {"default_pool", pool_name(w.default_pool)}, {"description", w.description}};
      if (auto s = wstats_.find(w.name); s != wstats_.end())
        o["count"] = s->second->count.load(), o["inline"] = s->second->inline_count.load(), o["rejected"] = s->second->rejected.load();
      else
        o["count"] = 0;
      wl[w.name] = std::move(o);
    }
  }
  pools["sync"] = storage::SyncService::instance().stats();
  return {{"pools", std::move(pools)}, {"workloads", std::move(wl)}};
}

void Router::stop() {
  std::unique_ptr<Executor> b, c;
  {
    std::lock_guard lk(mu_);
    b.swap(blocking_);
    c.swap(compute_);
  }
  if (b) b->stop();
  if (c) c->stop();
}

// ------------------------------------------------------------------ classification
std::string http_workload(std::string_view method, std::string_view target) {
  auto q = target.find('?');
  auto path = target.substr(0, q);
  auto query = q == std::string_view::npos ? std::string_view{} : target.substr(q + 1);
  if (!path.starts_with("/api/v1/")) return {};
  path.remove_prefix(8);
  // Calls answered by other nodes use the synchronous cluster HTTP client.
  for (std::size_t p = 0; (p = query.find("node=", p)) != std::string_view::npos; p += 5)
    if (p == 0 || query[p - 1] == '&') return "forward";
  if (path.starts_with("diagnostics")) return "diagnostics";
  if (path == "verify" || path.starts_with("storage/verify")) return "storage_verify";
  if (path.starts_with("logs")) return path.find("export") != std::string_view::npos ? "log_export" : "log_query";
  if (path.starts_with("config/backup") || path.starts_with("config/restore")) return "config_backup";
  if (path.starts_with("alerts/channels") && path.ends_with("/test")) return "webhook";
  if (path.starts_with("cluster/") && method != "GET") return "forward";
  return {};
}

std::string admin_workload(std::string_view op) {
  if (op.starts_with("diagnostics")) return "diagnostics";
  if (op == "verify" || op == "verify_storage") return "storage_verify";
  if (op == "logs.export") return "log_export";
  if (op.starts_with("logs")) return "log_query";
  if (op == "config.backup" || op == "config.restore") return "config_backup";
  if (op == "alerts.channel.test") return "webhook";
  return {};
}

}  // namespace rstratix::exec
