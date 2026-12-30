#pragma once
// Snapshots of the cache: one file with every key, its value and its absolute expiry, from
// which a restarted node fills its cache again. Not durability: what was written, changed or
// deleted after the last complete snapshot began is lost, or back, after a crash.
//
// The file. A header of 64 bytes, then blocks of about 1 MiB, each with a CRC-32C over its
// header and contents and its place in the file, then a block that says how many keys there
// are. Blocks hold whole records; a value of more than 64 KiB is spread over several. It is
// written under another name, flushed and renamed, so the file under the final name is always
// complete: a crash at any moment leaves the one before. One file for all shards makes that
// one step, and a node may start with another number of shards.
//
// Consistency. The writer reads the keys in small steps while clients go on writing
// (Cache::walk). Every value is one that its key had at one moment during the snapshot, a
// large collection too. Keys are read at different moments: of two keys changed together by
// MSET, EXEC, LMOVE or SMOVE, one may be from before the change and the other from after it.
// A key that exists all the time is in the snapshot, also when it is renamed meanwhile (then
// perhaps under both names).
//
// Memory. Two buffers of about 1 MiB and at most 16 MiB of names of renamed keys. A large
// value that is changed again each time it is being copied in parts is copied at once, under
// its shard's lock, and takes its own size.
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>

#include "rstratix/cache/cache.hpp"
#include "rstratix/storage/keyring.hpp"

namespace rstratix::cache {

struct SnapshotSettings {
  std::uint32_t interval_s = 0;       // a snapshot this long after the last one, if anything changed; 0 = off
  bool on_shutdown = false;           // save_last() writes one
  std::uint64_t max_mb_per_s = 200;   // writing in the background; 0 = no limit
};

struct SnapshotInfo {
  bool loading = false, saving = false;
  std::int64_t load_started_ms = 0;
  std::uint64_t load_total_bytes = 0, load_bytes = 0;
  std::uint64_t loaded_keys = 0, load_expired = 0, load_left_out = 0;  // left out: no room under the memory limit
  std::string load_error;             // why the file that was there was not used
  std::int64_t saving_since_ms = 0;
  std::int64_t last_save_ms = 0;      // end of the last complete one; before the first, of the one loaded or the start
  std::int64_t last_content_ms = 0;   // its beginning: later changes are not in it; 0 = there is none
  bool last_ok = true;
  std::string last_error;
  std::int64_t last_took_ms = -1;
  std::uint64_t last_keys = 0, last_bytes = 0, saves = 0, failures = 0;
};

class Snapshots {
 public:
  // Registers itself with the cache, and must be gone before it.
  // `crypt`: how the file is encrypted (encryption at rest).
  Snapshots(Cache& cache, std::filesystem::path file, storage::Crypt crypt = {});
  ~Snapshots();
  Snapshots(const Snapshots&) = delete;
  Snapshots& operator=(const Snapshots&) = delete;

  void configure(const SnapshotSettings& s);
  // Fills the cache from the file on a thread of its own; until then Cache::loading() is true.
  // Nothing happens without a file. A damaged one is set aside (".refused") and the cache
  // starts empty.
  void load_in_background();
  // SAVE: writes one on the calling thread. Empty, or why it failed.
  std::string save();
  // BGSAVE: begins one on the worker thread. Empty, or why not.
  std::string save_in_background();
  // Ends the thread. A snapshot that is being written or loaded is given up.
  void stop();
  // After stop(), when no client can write any more: the snapshot of a clean shutdown, if
  // configured. Skipped when nothing changed since the last one, or the loading was cut short.
  void save_last();
  // From Cache::flush(): the keys must not come back. The file is removed; a snapshot being
  // written starts again.
  void flushed();

  SnapshotInfo info() const;
  SnapshotSettings settings() const;
  std::uint64_t changes() const;  // since the content of the last snapshot
  const std::filesystem::path& file() const { return file_; }
  // Tests: called before every step that changes the disk, with its name (and "load" per block); may throw.
  void on_step(std::function<void(const char*)> f) { step_ = std::move(f); }

 private:
  struct Written {
    std::uint64_t keys = 0, bytes = 0;
  };
  void run(std::stop_token st);
  void ensure_worker();                    // mu_ held
  void load();
  void load_file(const std::function<void(void*, std::size_t)>& read, std::uint64_t size, SnapshotInfo& r, std::int64_t& created);
  std::string finish_save(bool gentle);    // saving_ is already set
  Written write(bool gentle, std::int64_t began);
  bool commit();                           // false: flushed meanwhile
  void step(const char* name) const {
    if (step_) step_(name);
  }

  Cache& cache_;
  const storage::Crypt crypt_;
  std::filesystem::path file_, tmp_, old_;
  std::function<void(const char*)> step_;
  mutable std::mutex mu_;  // never held while a shard is locked: flushed() may come from inside EXEC
  std::condition_variable_any cv_;
  SnapshotSettings cfg_;
  SnapshotInfo info_;
  bool want_save_ = false, want_load_ = false, saving_ = false, stopped_ = false;
  bool have_file_ = false, incomplete_ = false, flushed_ = false, remove_old_ = false;
  std::uint64_t saved_revision_ = 0;
  std::chrono::steady_clock::time_point last_end_;
  std::atomic<bool> cancel_{false};
  std::jthread worker_;
};

}  // namespace rstratix::cache
