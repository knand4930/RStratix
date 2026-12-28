#include "rstratix/storage/sync.hpp"

#include <fcntl.h>
#include <pthread.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <condition_variable>
#include <deque>
#include <iterator>
#include <system_error>
#include <thread>
#include <unordered_map>

#include "rstratix/common/clock.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/common/metrics.hpp"

namespace rstratix::storage {

// ------------------------------------------------------------------ SyncHandle
struct SyncHandle::Fd {
  int fd;
  std::uint64_t end = 0;     // guarded by mu_
  std::uint64_t synced = 0;  // guarded by sync_mu_
  std::atomic<std::uint64_t> started{0};  // handed to the device by start_ahead
  explicit Fd(int from) : fd(::fcntl(from, F_DUPFD_CLOEXEC, 0)) {
    if (fd < 0) throw std::system_error(errno, std::generic_category(), "duplicating a file descriptor");
  }
  ~Fd() { ::close(fd); }
  Fd(const Fd&) = delete;
  Fd& operator=(const Fd&) = delete;
};

std::uint64_t SyncHandle::rotate(int fd) {
  auto next = std::make_shared<Fd>(fd);
  std::lock_guard lk(mu_);
  files_.push_back(std::move(next));
  return note_write();
}

void SyncHandle::set_fd(int fd) {
  auto next = fd >= 0 ? std::make_shared<Fd>(fd) : nullptr;
  std::vector<std::shared_ptr<Fd>> old;  // closed after the lock is released, and after a sync that uses them
  std::lock_guard lk(mu_);
  old.swap(files_);
  if (next) files_.push_back(std::move(next));
  if (fd < 0) {  // detached: the owner flushed everything it wrote
    auto w = written_.load(std::memory_order_acquire);
    auto d = durable_.load(std::memory_order_acquire);
    while (d < w && !durable_.compare_exchange_weak(d, w, std::memory_order_acq_rel)) {}
  }
}

std::uint64_t SyncHandle::note_write(std::uint64_t end) {
  std::lock_guard lk(mu_);
  if (!files_.empty()) files_.back()->end = end;
  return note_write();
}

namespace {
// Starts writing [from, to) in pieces. Only a head start: errors, and whatever this did not
// write, are left to the fdatasync that follows.
void start_writing(int fd, std::uint64_t from, std::uint64_t to) {
  if (to <= from || to - from <= kSyncPiece || to - from > kSyncPiecesMax) return;
  for (auto a = from / kSyncPiece * kSyncPiece; a < to; a += kSyncPiece)
    if (::sync_file_range(fd, static_cast<off_t>(a), static_cast<off_t>(std::min(kSyncPiece, to - a)), SYNC_FILE_RANGE_WRITE) != 0) return;
}
}  // namespace

bool SyncHandle::can_start_ahead() {
  if (!ahead_) return false;
  std::lock_guard lk(mu_);
  if (files_.empty()) return false;
  auto& f = *files_.back();
  return f.end >= f.started.load(std::memory_order_relaxed) + kAheadMin;
}

void SyncHandle::start_ahead() {
  std::shared_ptr<Fd> f;
  std::uint64_t from, to;
  {
    std::lock_guard lk(mu_);
    if (files_.empty()) return;
    f = files_.back();
    from = f->started.load(std::memory_order_relaxed);
    to = f->end / kSyncPiece * kSyncPiece;  // the last piece is still being filled
    if (to < from + kAheadMin - kSyncPiece) return;
    // A file that was not started ahead before: only the newest part can be new.
    if (to - from > kAheadMax) from = to - kAheadMax;
    f->started.store(to, std::memory_order_relaxed);
  }
  for (auto a = from; a < to; a += kSyncPiece)
    if (::sync_file_range(f->fd, static_cast<off_t>(a), static_cast<off_t>(kSyncPiece), SYNC_FILE_RANGE_WRITE) != 0) return;
}

void ZerosRule::flushed(std::uint64_t bytes, std::uint64_t us) {
  average_ = (average_ * 31 + bytes) / 32;
  bool mode = on.load(std::memory_order_relaxed);
  if (average_ < kSmall) {
    phase_ = bytes_ = us_ = 0;
    length_ = kTrial;
    cost_[0] = cost_[1] = 0;
    on.store(true, std::memory_order_relaxed);
    return;
  }
  phase_ += bytes;
  if (phase_ > kSettle) bytes_ += bytes, us_ += us;
  if (phase_ < length_ || !bytes_) return;
  cost_[mode] = static_cast<double>(us_ + 1) / static_cast<double>(bytes_);
  phase_ = bytes_ = us_ = 0;
  length_ = kTrial;
  if (cost_[!mode] > 0) {  // both are known: the cheaper one stays, the other is tried again after that
    mode = cost_[1] <= cost_[0];
    cost_[!mode] = 0;
    length_ = kStay;
  } else {
    mode = !mode;
  }
  on.store(mode, std::memory_order_relaxed);
}

int SyncHandle::sync_now() {
  std::lock_guard one(sync_mu_);
  return sync_locked();
}

int SyncHandle::keep_within(std::uint64_t limit) {
  if (unsynced_bytes() <= limit) return 0;
  std::lock_guard one(sync_mu_);  // a sync under way may be enough
  return unsynced_bytes() <= limit ? 0 : sync_locked();
}

int SyncHandle::sync_locked() {
  // Every write counted up to here has completed (note_write happens after the write), and
  // its file is among files_ (read afterwards): syncing those makes all of them durable.
  auto bytes = bytes_.load(std::memory_order_acquire);
  auto upto = written_.load(std::memory_order_acquire);
  if (durable_.load(std::memory_order_acquire) >= upto) return 0;
  std::vector<std::shared_ptr<Fd>> files;
  std::vector<std::uint64_t> ends;
  {
    std::lock_guard lk(mu_);
    files = files_;
    for (auto& f : files) ends.push_back(f->end);
  }
  auto t0 = mono_us();
  for (std::size_t i = 0; i < files.size(); ++i) {  // oldest first: what is durable is always a prefix of what was written
    auto& f = *files[i];
    start_writing(f.fd, std::max(f.synced, f.started.load(std::memory_order_relaxed)), ends[i]);
    if (::fdatasync(f.fd) != 0) return errno;
    f.synced = ends[i];
  }
  if (files.size() > 1) {
    std::lock_guard lk(mu_);
    std::erase_if(files_, [&](auto& f) { return f != files.back() && std::ranges::find(files, f) != files.end(); });
  }
  auto wrote = bytes - bytes_durable_.exchange(bytes, std::memory_order_acq_rel);
  zeros_.flushed(wrote, static_cast<std::uint64_t>(mono_us() - t0));
  auto d = durable_.load(std::memory_order_acquire);
  while (d < upto && !durable_.compare_exchange_weak(d, upto, std::memory_order_acq_rel)) {}
  return 0;
}

// ------------------------------------------------------------------ DeferScope
namespace {
thread_local DeferScope* t_scope = nullptr;
}
DeferScope::DeferScope() : prev_(t_scope) { t_scope = this; }
DeferScope::~DeferScope() { t_scope = prev_; }
DeferScope* DeferScope::current() { return t_scope; }

// ------------------------------------------------------------------ SyncService
struct SyncService::Waiter {
  std::atomic<int> pending;
  std::atomic<int> err{0};
  Done done;
  void finish(int e) {
    if (e) {
      int z = 0;
      err.compare_exchange_strong(z, e);
    }
    if (pending.fetch_sub(1, std::memory_order_acq_rel) == 1) done(err.load());
  }
};

// Writes wait per file; `ready` lists the files that have waiting writes and are not being
// synced. Any free thread takes the next one. So files are synced side by side, a file by one
// thread at a time, and what arrives during its sync shares the next one (group commit).
struct SyncService::Queue {
  struct File {
    std::vector<std::pair<SyncTicket, std::shared_ptr<Waiter>>> waiting;
    bool busy = false;   // in `ready` or being synced
    bool ahead = false;  // in `ahead`
  };
  std::mutex mu;
  std::condition_variable cv;
  std::unordered_map<SyncHandle*, File> files;  // only those with waiting writes or a sync under way
  std::deque<SyncHandle*> ready;
  std::deque<std::shared_ptr<SyncHandle>> ahead;  // being synced, with enough new data to start writing it
  bool stop = false;
  std::vector<std::thread> threads;
};

SyncService& SyncService::instance() {
  static SyncService s;
  static const bool fork_handler = [] {
    // A forked child has none of the parent's sync threads: forget them (leaked, never
    // joined: they do not exist there) so the child starts its own on first use.
    // Without this a child writing with fsync=always waits forever on a dead shard.
    ::pthread_atfork(nullptr, nullptr, [] { SyncService::instance().forget_after_fork(); });
    return true;
  }();
  (void)fork_handler;
  return s;
}

void SyncService::forget_after_fork() {
  // Only the forking thread exists in the child: locks other threads held are re-created.
  new (&mu_) std::mutex();
  (void)q_.release();
}

SyncService::SyncService() = default;
SyncService::~SyncService() { stop(); }

void SyncService::configure(unsigned threads) {
  std::lock_guard lk(mu_);
  if (q_) return;  // fixed once running (a restart applies a change)
  configured_ = threads;
}

SyncService::Queue& SyncService::started() {
  std::lock_guard lk(mu_);
  if (q_) return *q_;
  // They wait for the disk, not for a processor: this is how many files are flushed at once.
  auto n = configured_ ? configured_ : std::clamp(std::thread::hardware_concurrency(), 4u, 16u);
  q_ = std::make_unique<Queue>();
  for (unsigned i = 0; i < n; ++i)
    q_->threads.emplace_back([this, q = q_.get(), i] {
      log::set_thread_service("storage-sync");
#ifdef __linux__
      pthread_setname_np(pthread_self(), ("rsx-sync-" + std::to_string(i)).c_str());
#endif
      run(*q);
    });
  return *q_;
}

void SyncService::stop() {
  std::unique_ptr<Queue> q;
  {
    std::lock_guard lk(mu_);
    q.swap(q_);
  }
  if (!q) return;
  {
    std::lock_guard lk(q->mu);
    q->stop = true;
  }
  q->cv.notify_all();
  for (auto& t : q->threads)
    if (t.joinable()) t.join();
}

void SyncService::request(std::vector<SyncTicket> tickets, Done done) {
  // Counted per write: covered by another connection's sync before this one had to ask.
  std::erase_if(tickets, [&](const SyncTicket& t) {
    if (!t.handle) return true;
    if (!t.handle->durable(t.seq)) return false;
    ++inline_;
    return true;
  });
  if (tickets.empty()) {
    done(0);
    return;
  }
  requests_ += tickets.size();
  auto w = std::make_shared<Waiter>();
  w->pending = static_cast<int>(tickets.size());
  w->done = std::move(done);
  auto& q = started();
  unsigned wake = 0;
  {
    std::lock_guard lk(q.mu);
    for (auto& t : tickets) {
      auto* h = t.handle.get();
      auto& f = q.files[h];
      if (!std::exchange(f.busy, true)) q.ready.push_back(h), ++wake;
      else if (!f.ahead && syncing_.load(std::memory_order_relaxed) == 1 && h->can_start_ahead()) f.ahead = true, q.ahead.push_back(t.handle), ++wake;
      f.waiting.emplace_back(std::move(t), w);
    }
  }
  while (wake--) q.cv.notify_one();
}

int SyncService::wait(const SyncTicket& t) {
  if (!t.handle || t.handle->durable(t.seq)) return 0;
  std::mutex m;
  std::condition_variable cv;
  bool fin = false;
  int err = 0;
  request({t}, [&](int e) {
    std::lock_guard lk(m);
    err = e;
    fin = true;
    cv.notify_one();
  });
  std::unique_lock lk(m);
  cv.wait(lk, [&] { return fin; });
  return err;
}

void SyncService::run(Queue& q) {
  static auto& m_syncs = metrics::Registry::global().counter("rstratix_group_commit_syncs_total", "", "fdatasync calls made by the group-commit sync threads");
  static auto& m_reqs = metrics::Registry::global().counter("rstratix_group_commit_requests_total", "", "durable writes completed by group commit");
  static auto& m_lat = metrics::Registry::global().histogram("rstratix_group_commit_sync_seconds", "", "group-commit fdatasync latency");
  static auto& m_disk = metrics::Registry::global().histogram(
      "rstratix_disk_latency_seconds", "", "the same per 16 MiB for larger flushes: decides whether the disk is under pressure");
  std::vector<std::pair<SyncTicket, std::shared_ptr<Waiter>>> batch, late;
  for (;;) {
    SyncHandle* h;
    {
      std::unique_lock lk(q.mu);
      q.cv.wait(lk, [&] { return q.stop || !q.ready.empty() || !q.ahead.empty(); });
      if (q.ready.empty()) {
        if (q.ahead.empty()) return;  // stopping, and nothing is waiting
        auto a = std::move(q.ahead.front());
        q.ahead.pop_front();
        if (auto it = q.files.find(a.get()); it != q.files.end()) it->second.ahead = false;
        lk.unlock();
        a->start_ahead();
        continue;
      }
      h = q.ready.front();
      q.ready.pop_front();
      batch.swap(q.files[h].waiting);
    }
    std::uint64_t last = 0;
    for (auto& [t, w] : batch) last = std::max(last, t.seq);
    int e = 0;
    if (!h->durable(last)) {
      auto bytes = h->unsynced_bytes();
      auto now = ++syncing_;
      for (auto most = most_syncing_.load(); now > most && !most_syncing_.compare_exchange_weak(most, now);) {}
      auto t0 = mono_us();
      e = h->sync_now();
      --syncing_;
      auto us = static_cast<std::uint64_t>(mono_us() - t0);
      ++syncs_;
      m_syncs.inc();
      m_lat.observe_us(us);
      m_disk.observe_us(disk_latency_us(us, bytes));
      sync_us_total_ += us;
      auto mx = sync_us_max_.load();
      while (us > mx && !sync_us_max_.compare_exchange_weak(mx, us)) {}
      if (e) {
        ++errors_;
        log::error("fdatasync of {} failed: {}", h->name(), std::strerror(e));
      }
    }
    // A write counted after the sync started needs the next one.
    std::erase_if(batch, [&](auto& b) {
      if (e || h->durable(b.first.seq)) return false;
      late.push_back(std::move(b));
      return true;
    });
    bool again;
    {
      std::lock_guard lk(q.mu);
      auto it = q.files.find(h);
      auto& waiting = it->second.waiting;
      waiting.insert(waiting.end(), std::make_move_iterator(late.begin()), std::make_move_iterator(late.end()));
      again = !waiting.empty();
      if (again) q.ready.push_back(h);  // at the end: other files first
      else q.files.erase(it);           // `h` lives as long as `batch` holds its tickets
    }
    if (again) q.cv.notify_one();
    late.clear();
    for (auto& [t, w] : batch) {
      m_reqs.inc();
      w->finish(e);
    }
    batch.clear();
  }
}

boost::json::object SyncService::stats() const {
  std::size_t threads;
  {
    std::lock_guard lk(mu_);
    threads = q_ ? q_->threads.size() : 0;
  }
  auto syncs = syncs_.load(), reqs = requests_.load();
  return {{"threads", threads},
          {"configured_threads", configured_},
          {"durable_writes", reqs},
          {"fdatasync_calls", syncs},
          {"writes_per_fdatasync", syncs ? static_cast<double>(reqs) / static_cast<double>(syncs) : 0.0},
          {"already_durable", inline_.load()},
          {"errors", errors_.load()},
          {"most_files_at_once", most_syncing_.load()},
          {"avg_sync_us", syncs ? sync_us_total_.load() / syncs : 0},
          {"max_sync_us", sync_us_max_.load()}};
}

}  // namespace rstratix::storage
