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

// Several requests of this size are done sooner than fewer large ones on network volumes
// (AWS gp3: 512 KiB in 1.6 instead of 3.1 ms) and no later on local disks. The kernel does
// not split what was written in one call, so writes must be cut at the same boundaries.
inline constexpr std::uint64_t kSyncPiece = 64 << 10;
// While a file is being synced, what is appended meanwhile is handed to the device as soon as
// there is this much of it. The next sync then finds it half done instead of not begun.
// Only while no other file is being synced: with two or more the disk has enough to do, and
// this would only delay their flushes (4 KiB jobs: a tenth slower).
inline constexpr std::uint64_t kAheadMin = 256 << 10, kAheadMax = 16 << 20;
inline constexpr std::uint64_t kSyncPiecesMax = 1 << 20;  // above this throughput counts: left to the kernel

// How slow a flush shows the disk to be. A small one tells by its time. A large one takes long
// on a fast disk too: it counts with its time per kLatencyBytes.
inline constexpr std::uint64_t kLatencyBytes = 16 << 20;
constexpr std::uint64_t disk_latency_us(std::uint64_t us, std::uint64_t bytes) {
  return bytes <= kLatencyBytes ? us : static_cast<std::uint64_t>(static_cast<double>(us) * static_cast<double>(kLatencyBytes) / static_cast<double>(bytes));
}

// Zeros written ahead save each flush a commit of the file system's journal, but everything is
// written twice. Small flushes gain several times. Large ones gain as long as the disk has
// bandwidth to spare and lose when it is full, which depends on the disk: so a file with large
// flushes tries both, goes on with the one that took less time per byte, and tries again later.
struct ZerosRule {
  static constexpr std::uint64_t kSmall = 512 << 10;  // flushes below this: always zeros
  static constexpr std::uint64_t kSettle = 8 << 20;   // not measured after a change
  static constexpr std::uint64_t kTrial = 48 << 20, kStay = std::uint64_t{4} << 30;
  std::atomic<bool> on{true};
  void flushed(std::uint64_t bytes, std::uint64_t us);

 private:
  std::uint64_t average_ = 0, phase_ = 0, length_ = kTrial, bytes_ = 0, us_ = 0;
  double cost_[2] = {0, 0};  // time per byte without and with zeros; 0 = to be tried
};

// One durable file (a log's active segment, a queue's ack journal).
class SyncHandle {
 public:
  explicit SyncHandle(std::string name, bool ahead = false) : name_(std::move(name)), ahead_(ahead) {}
  ~SyncHandle() = default;
  SyncHandle(const SyncHandle&) = delete;
  SyncHandle& operator=(const SyncHandle&) = delete;

  // Points the handle at a file (the handle keeps its own dup). -1 detaches: the owner
  // has flushed and closed the file, so every counted write is durable.
  void set_fd(int fd);
  // Goes on with another file while the one before still has writes that are not durable:
  // every later sync covers that one first. Counts as a write, also returned.
  std::uint64_t rotate(int fd);
  // Counts one completed write (call after the write, under the writer's lock).
  std::uint64_t note_write() { return written_.fetch_add(1, std::memory_order_acq_rel) + 1; }
  // The same for an appended file that now ends at byte `end` and is synced for every group
  // of writes: lets a sync hand the new part to the device in kSyncPiece pieces.
  std::uint64_t note_write(std::uint64_t end);
  std::uint64_t written() const { return written_.load(std::memory_order_acquire); }
  bool durable(std::uint64_t seq) const { return durable_.load(std::memory_order_acquire) >= seq; }
  // fdatasync covering every write counted so far. Returns 0 or an errno value.
  int sync_now();
  // Starts writing the newest data without waiting for it. Makes nothing durable: errors, and
  // whatever is not written, are left to the next sync.
  void start_ahead();
  bool can_start_ahead();
  // For writers that do not wait for each write: counts its bytes, and says how many are
  // not known to be durable. keep_within waits, and syncs if it has to, until at most
  // `limit` are left. Returns 0 or an errno value.
  void note_bytes(std::uint64_t n) { bytes_.fetch_add(n, std::memory_order_acq_rel); }
  std::uint64_t unsynced_bytes() const { return bytes_.load(std::memory_order_acquire) - bytes_durable_.load(std::memory_order_acquire); }
  int keep_within(std::uint64_t limit);
  // Should the owner write zeros ahead of its data (fsync=always)? See ZerosRule.
  bool zeros_pay() const { return zeros_.on.load(std::memory_order_relaxed); }
  const std::string& name() const { return name_; }

 private:
  std::string name_;
  const bool ahead_;  // start_ahead is worth it for this file
  int sync_locked();  // holds sync_mu_
  struct Fd;
  std::mutex sync_mu_;  // one fdatasync at a time
  std::mutex mu_;       // files_; never held during a sync
  std::vector<std::shared_ptr<Fd>> files_;  // the current file last, before it those left by rotate()
  std::atomic<std::uint64_t> written_{0};
  std::atomic<std::uint64_t> durable_{0};
  std::atomic<std::uint64_t> bytes_{0}, bytes_durable_{0};
  ZerosRule zeros_;  // changed under sync_mu_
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
  SyncService();
  struct Queue;
  struct Waiter;
  Queue& started();
  void run(Queue& q);
  void forget_after_fork();

  mutable std::mutex mu_;
  std::unique_ptr<Queue> q_;
  unsigned configured_ = 0;
  std::atomic<unsigned> syncing_{0}, most_syncing_{0};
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
