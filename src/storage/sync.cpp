#include "rstratix/storage/sync.hpp"

#include <fcntl.h>
#include <pthread.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <condition_variable>
#include <thread>
#include <unordered_map>

#include "rstratix/common/clock.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/common/metrics.hpp"

namespace rstratix::storage {

// ------------------------------------------------------------------ SyncHandle
SyncHandle::~SyncHandle() {
  if (fd_ >= 0) ::close(fd_);
}

void SyncHandle::set_fd(int fd) {
  std::lock_guard lk(mu_);
  if (fd_ >= 0) ::close(fd_);
  fd_ = fd >= 0 ? ::fcntl(fd, F_DUPFD_CLOEXEC, 0) : -1;
  if (fd < 0) {  // detached: the owner flushed everything it wrote
    auto w = written_.load(std::memory_order_acquire);
    auto d = durable_.load(std::memory_order_acquire);
    while (d < w && !durable_.compare_exchange_weak(d, w, std::memory_order_acq_rel)) {}
  }
}

int SyncHandle::sync_now() {
  std::lock_guard lk(mu_);
  // Every write counted up to here has completed (note_write happens after the write),
  // so one fdatasync makes all of them durable.
  auto upto = written_.load(std::memory_order_acquire);
  if (durable_.load(std::memory_order_acquire) >= upto) return 0;
  if (fd_ >= 0 && ::fdatasync(fd_) != 0) return errno;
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

struct SyncService::Shard {
  std::mutex mu;
  std::condition_variable cv;
  std::vector<std::pair<SyncTicket, std::shared_ptr<Waiter>>> queue;
  bool stop = false;
  std::thread thread;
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
  for (auto& sh : shards_) (void)sh.release();
  shards_.clear();
}

SyncService::~SyncService() { stop(); }

void SyncService::configure(unsigned threads) {
  std::lock_guard lk(mu_);
  if (!shards_.empty()) return;  // fixed once running (a restart applies a change)
  configured_ = threads;
}

void SyncService::ensure_started() {
  std::lock_guard lk(mu_);
  if (!shards_.empty()) return;
  auto n = configured_ ? configured_ : std::clamp(std::thread::hardware_concurrency() / 4, 1u, 4u);
  for (unsigned i = 0; i < n; ++i) {
    auto s = std::make_unique<Shard>();
    auto* sp = s.get();
    s->thread = std::thread([this, sp, i] {
      log::set_thread_service("storage-sync");
#ifdef __linux__
      pthread_setname_np(pthread_self(), ("rsx-sync-" + std::to_string(i)).c_str());
#endif
      run(*sp);
    });
    shards_.push_back(std::move(s));
  }
}

void SyncService::stop() {
  std::vector<std::unique_ptr<Shard>> shards;
  {
    std::lock_guard lk(mu_);
    shards.swap(shards_);
  }
  for (auto& s : shards) {
    {
      std::lock_guard lk(s->mu);
      s->stop = true;
    }
    s->cv.notify_all();
    if (s->thread.joinable()) s->thread.join();
  }
}

SyncService::Shard& SyncService::shard_for(const SyncHandle* h) {
  ensure_started();
  std::lock_guard lk(mu_);
  return *shards_[std::hash<const void*>{}(h) % shards_.size()];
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
  for (auto& t : tickets) {
    auto& s = shard_for(t.handle.get());
    {
      std::lock_guard lk(s.mu);
      s.queue.emplace_back(std::move(t), w);
    }
    s.cv.notify_one();
  }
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

void SyncService::run(Shard& s) {
  static auto& m_syncs = metrics::Registry::global().counter("rstratix_group_commit_syncs_total", "", "fdatasync calls made by the group-commit sync threads");
  static auto& m_reqs = metrics::Registry::global().counter("rstratix_group_commit_requests_total", "", "durable writes completed by group commit");
  static auto& m_lat = metrics::Registry::global().histogram("rstratix_group_commit_sync_seconds", "", "group-commit fdatasync latency");
  std::vector<std::pair<SyncTicket, std::shared_ptr<Waiter>>> batch;
  for (;;) {
    {
      std::unique_lock lk(s.mu);
      s.cv.wait(lk, [&] { return s.stop || !s.queue.empty(); });
      if (s.queue.empty() && s.stop) return;
      batch.swap(s.queue);
    }
    // One fdatasync per file covers every request queued for it (group commit).
    std::unordered_map<SyncHandle*, int> result;
    for (auto& [t, w] : batch) {
      auto* h = t.handle.get();
      auto it = result.find(h);
      if (it == result.end()) {
        int e = 0;
        if (!h->durable(t.seq)) {
          auto t0 = mono_us();
          e = h->sync_now();
          auto us = static_cast<std::uint64_t>(mono_us() - t0);
          ++syncs_;
          m_syncs.inc();
          m_lat.observe_us(us);
          sync_us_total_ += us;
          auto mx = sync_us_max_.load();
          while (us > mx && !sync_us_max_.compare_exchange_weak(mx, us)) {}
          if (e) {
            ++errors_;
            log::error("fdatasync of {} failed: {}", h->name(), std::strerror(e));
          }
        }
        it = result.emplace(h, e).first;
      }
      // A write counted after this file's sync started needs the next round.
      if (!it->second && !h->durable(t.seq)) {
        std::lock_guard lk(s.mu);
        s.queue.emplace_back(std::move(t), std::move(w));
        continue;
      }
      m_reqs.inc();
      w->finish(it->second);
    }
    batch.clear();
  }
}

boost::json::object SyncService::stats() const {
  std::size_t threads;
  {
    std::lock_guard lk(mu_);
    threads = shards_.size();
  }
  auto syncs = syncs_.load(), reqs = requests_.load();
  return {{"threads", threads},
          {"configured_threads", configured_},
          {"durable_writes", reqs},
          {"fdatasync_calls", syncs},
          {"writes_per_fdatasync", syncs ? static_cast<double>(reqs) / static_cast<double>(syncs) : 0.0},
          {"already_durable", inline_.load()},
          {"errors", errors_.load()},
          {"avg_sync_us", syncs ? sync_us_total_.load() / syncs : 0},
          {"max_sync_us", sync_us_max_.load()}};
}

}  // namespace rstratix::storage
