#pragma once
// Group commit: durable writes without blocking network threads.
//
// Writers append to the page cache under their own lock and count the write on the
// file's SyncHandle. Durability (fdatasync) happens on dedicated sync threads, outside
// every data-structure lock, and one fdatasync covers every write counted before it
// started — so N concurrent publishers to one partition share one disk flush.
//
// Callers choose how to wait:
//  - Asynchronous (network paths): open a DeferScope around the synchronous broker
//    call, take() the tickets afterwards and complete the reply from a callback or
//    `co_await async_durable(...)`. The event-loop thread never blocks on the disk.
//  - Blocking (internal callers, tests): without a DeferScope, Log::append waits for
//    its own ticket — still group-committed, never while holding the log lock.
#include <atomic>
#include <boost/asio/async_result.hpp>
#include <boost/asio/associated_executor.hpp>
#include <boost/asio/post.hpp>
#include <boost/json.hpp>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

namespace rstratix::storage {

// One durable file (a log's active segment, a queue's ack journal).
class SyncHandle {
 public:
  explicit SyncHandle(std::string name) : name_(std::move(name)) {}
  ~SyncHandle();
  SyncHandle(const SyncHandle&) = delete;
  SyncHandle& operator=(const SyncHandle&) = delete;

  // Points the handle at a file (the handle keeps its own dup). -1 detaches: the owner
  // has flushed and closed the file, so every counted write is durable.
  void set_fd(int fd);
  // Counts one completed write (call after the write, under the writer's lock).
  std::uint64_t note_write() { return written_.fetch_add(1, std::memory_order_acq_rel) + 1; }
  std::uint64_t written() const { return written_.load(std::memory_order_acquire); }
  bool durable(std::uint64_t seq) const { return durable_.load(std::memory_order_acquire) >= seq; }
  // fdatasync covering every write counted so far. Returns 0 or an errno value.
  int sync_now();
  const std::string& name() const { return name_; }

 private:
  std::string name_;
  std::mutex mu_;  // serializes set_fd and fdatasync of this file only
  int fd_ = -1;
  std::atomic<std::uint64_t> written_{0};
  std::atomic<std::uint64_t> durable_{0};
};

struct SyncTicket {
  std::shared_ptr<SyncHandle> handle;
  std::uint64_t seq = 0;
};

// Collects the tickets of durable writes made by this thread while it is alive.
class DeferScope {
 public:
  DeferScope();
  ~DeferScope();
  DeferScope(const DeferScope&) = delete;
  DeferScope& operator=(const DeferScope&) = delete;
  static DeferScope* current();
  void add(SyncTicket t) { tickets_.push_back(std::move(t)); }
  std::vector<SyncTicket> take() { return std::move(tickets_); }

 private:
  std::vector<SyncTicket> tickets_;
  DeferScope* prev_;
};

class SyncService {
 public:
  using Done = std::move_only_function<void(int err)>;
  static SyncService& instance();

  // Number of sync threads (0 = automatic). Threads start on first use.
  void configure(unsigned threads);
  // Calls done(0) once every ticket is durable, or done(errno) if a sync failed.
  // done runs on a sync thread (or inline when everything is already durable).
  void request(std::vector<SyncTicket> tickets, Done done);
  // Blocking variant. Returns 0 or errno.
  int wait(const SyncTicket& t);
  boost::json::object stats() const;
  void stop();  // joins the threads (process shutdown, tests)
  ~SyncService();

 private:
  SyncService() = default;
  struct Shard;
  struct Waiter;
  Shard& shard_for(const SyncHandle* h);
  void ensure_started();
  void run(Shard& s);
  void forget_after_fork();

  mutable std::mutex mu_;
  std::vector<std::unique_ptr<Shard>> shards_;
  unsigned configured_ = 0;
  std::atomic<std::uint64_t> requests_{0}, syncs_{0}, errors_{0}, inline_{0}, sync_us_total_{0}, sync_us_max_{0};
};

// Awaitable form: completes with 0 or errno on the caller's executor.
template <typename CompletionToken>
auto async_durable(std::vector<SyncTicket> tickets, CompletionToken&& token) {
  return boost::asio::async_initiate<CompletionToken, void(int)>(
      [](auto handler, std::vector<SyncTicket> t) {
        auto ex = boost::asio::get_associated_executor(handler);
        SyncService::instance().request(std::move(t), [h = std::move(handler), ex](int err) mutable {
          boost::asio::post(ex, [h = std::move(h), err]() mutable { std::move(h)(err); });
        });
      },
      token, std::move(tickets));
}

}  // namespace rstratix::storage
