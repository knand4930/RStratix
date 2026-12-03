#pragma once
// Execution router: runs each class of work on the right kind of thread.
//
//   io        Boost.Asio event loops (network, protocol, routing) — never blocks
//   blocking  bounded pool for unavoidable blocking work (disk scans, file search,
//             outbound webhooks, backups) so it cannot stall an event loop
//   compute   bounded pool for CPU-heavy work (numeric kernels, CRC verification)
//   inline    run on the calling thread (cheap work, or an administrator's choice)
//   sync      group-commit fdatasync threads (storage/sync.hpp), reported here too
//
// Workloads are routed by name; administrators can re-route any workload with
// `exec_routes = workload=pool,...`. Pools scale themselves: a thread is added when
// work is queued and every thread is busy, up to a maximum (`exec_blocking_threads` /
// `exec_compute_threads`, or automatic from the node's core budget); threads idle for
// 30 s retire. Unused pools hold no threads. Growth freezes under resource pressure.
// Queues are bounded (`exec_queue_limit`): when a pool is saturated, new work is
// refused with an overload error instead of piling up.
#include <atomic>
#include <boost/asio/async_result.hpp>
#include <boost/asio/associated_executor.hpp>
#include <boost/asio/execution/context.hpp>
#include <boost/asio/query.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/json.hpp>
#include <chrono>
#include <condition_variable>
#include <exception>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

namespace rstratix::exec {

enum class Pool { inline_, blocking, compute };
std::string_view pool_name(Pool p);
std::optional<Pool> parse_pool(std::string_view s);

struct Overloaded : std::runtime_error {
  using std::runtime_error::runtime_error;
};

// Known workloads and their default pool.
struct WorkloadInfo {
  std::string name;
  Pool default_pool;
  std::string description;
};
const std::vector<WorkloadInfo>& workloads();

class Router {
 public:
  static Router& instance();

  struct Settings {
    unsigned blocking_threads = 0;  // maximum threads; 0 = automatic (from the core budget)
    unsigned compute_threads = 0;   // maximum threads; 0 = automatic (from the core budget)
    std::size_t queue_limit = 10'000;
    std::string routes;             // "workload=pool,..."
    unsigned cores = 0;             // core budget from the resource manager (0 = all)
  };
  // Validates and applies, live: thread bounds, queue limits and routes.
  bool configure(const Settings& s, std::string* error = nullptr);
  // Under resource pressure the pools stop adding threads (existing ones keep working).
  void set_growth_frozen(bool frozen);
  static bool validate_routes(std::string_view routes, std::string* error);

  Pool route(std::string_view workload) const;
  // Queues fn on the workload's pool (or runs it inline). Throws Overloaded when full.
  void post(std::string_view workload, std::move_only_function<void()> fn);
  boost::json::object stats() const;
  void stop();  // joins pool threads (process shutdown, tests)
  ~Router();

  // Offloaded work whose completion goes back to an event loop (offload() below) is
  // counted per execution context: a node stopping its event loop waits for its tasks to
  // finish before tearing down what they use and the context they post their result to.
  // false when `timeout` passed first.
  void begin_offload(const void* ctx);
  void end_offload(const void* ctx);
  bool wait_offloads(const void* ctx, std::chrono::milliseconds timeout);

 private:
  Router();
  class Executor;
  struct WorkloadStats;
  Executor& executor(Pool p);
  std::pair<unsigned, unsigned> bounds_locked(Pool p) const;
  bool frozen_ = false;
  WorkloadStats& wstats(std::string_view workload);

  mutable std::mutex mu_;
  Settings settings_;
  std::map<std::string, Pool, std::less<>> routes_;
  std::unique_ptr<Executor> blocking_, compute_;
  std::map<std::string, std::unique_ptr<WorkloadStats>, std::less<>> wstats_;
  std::mutex off_mu_;
  std::condition_variable off_cv_;
  std::map<const void*, std::size_t> offloads_;
};

namespace detail {
template <typename R>
struct Outcome {
  std::optional<R> value;
};
template <>
struct Outcome<void> {
  std::optional<bool> value;
};
}  // namespace detail

// Runs f() on the pool of `workload` and resumes the calling coroutine on its own
// executor with the result (exceptions propagate). Inline routes call f() directly.
template <typename F>
auto offload(std::string workload, F f) -> boost::asio::awaitable<std::invoke_result_t<F&>> {
  using R = std::invoke_result_t<F&>;
  if (Router::instance().route(workload) == Pool::inline_) co_return f();
  using Out = detail::Outcome<R>;
  auto out = co_await boost::asio::async_initiate<decltype(boost::asio::use_awaitable), void(std::exception_ptr, Out)>(
      [&](auto handler) {
        auto ex = boost::asio::get_associated_executor(handler);
        const void* ctx = &boost::asio::query(ex, boost::asio::execution::context);
        auto& router = Router::instance();
        router.begin_offload(ctx);
        struct Done {  // ends the count once the result is posted (or the task is dropped)
          const void* ctx;
          Done(const void* c) : ctx(c) {}
          Done(Done&& o) noexcept : ctx(std::exchange(o.ctx, nullptr)) {}
          ~Done() {
            if (ctx) Router::instance().end_offload(ctx);
          }
        };
        Done done(ctx);
        router.post(workload, [f = std::move(f), h = std::move(handler), ex, done = std::move(done)]() mutable {
          std::exception_ptr ep;
          Out o;
          try {
            if constexpr (std::is_void_v<R>) f(), o.value = true;
            else o.value.emplace(f());
          } catch (...) {
            ep = std::current_exception();
          }
          boost::asio::post(ex, [h = std::move(h), ep, o = std::move(o)]() mutable { std::move(h)(ep, std::move(o)); });
        });
      },
      boost::asio::use_awaitable);
  if constexpr (std::is_void_v<R>) co_return;
  else co_return std::move(*out.value);
}

// Which workload an HTTP management request belongs to ("" = cheap, run inline).
std::string http_workload(std::string_view method, std::string_view path);
// Same for a binary-protocol ADMIN operation name.
std::string admin_workload(std::string_view op);

}  // namespace rstratix::exec
