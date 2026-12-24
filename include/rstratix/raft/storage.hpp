#pragma once
// Durable Raft log for one group (one directory per group).
//
// Files:
//   log       append-only records [u32 len][u32 crc32c(payload)][payload]; payload kinds:
//               entry       {term, index, type, data}
//               hard state  {term, vote, commit}        (last one wins)
//               reset       {index}                     (log now starts after `index`)
//             Overwriting a suffix (a new leader replaced uncommitted entries) is logical:
//             the new entries are appended and recovery lets a record for index i drop
//             every entry >= i. The log is therefore strictly append-only between
//             compactions, so one fdatasync makes a whole save() durable (entries and
//             hard state together) and a crash can only leave a torn tail, which load()
//             truncates. Garbage from overwritten suffixes disappears at the next compact().
//   snapshot  [u32 len][u32 crc][index, term, voters, data], replaced atomically
//             (write tmp, fdatasync, rename, fsync dir).
//
// While a node runs, the log file ends in zeros written ahead of the appends (zero_ahead in
// storage.cpp says why). load() cuts them off after a crash, and so does the destructor.
//
// Durability: with fsync=true every save() ends with exactly one fdatasync, so an
// acknowledged Raft write survives power loss of any minority. With fsync=false the
// data reaches only the page cache: a process crash loses nothing, but a simultaneous
// power loss of a majority can lose acknowledged writes (durability then comes from the
// replication quorum: one surviving replica of a committed entry suffices).
//
// Not thread-safe: the owning Group calls it from its strand only.
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "rstratix/raft/raft.hpp"

namespace rstratix::raft {

class DiskStorage {
 public:
  // Creates the directory if needed. Throws std::system_error on I/O failure.
  static std::unique_ptr<DiskStorage> open(const std::string& dir, bool fsync);
  ~DiskStorage();
  DiskStorage(const DiskStorage&) = delete;
  DiskStorage& operator=(const DiskStorage&) = delete;

  // Recovery (call once, before save()). Stops at the first torn/corrupt record and
  // truncates the file there; skips entries at or below the snapshot index. The returned
  // snapshot carries its data (the state machine image to restore).
  InitialState load();

  // Persists Ready::snapshot (the log restarts after it), Ready::entries (truncating
  // from entries.front().index) and Ready::hard_state, with one fdatasync if fsync.
  void save(const Ready& r);

  // Writes the snapshot file, then rewrites the log without entries <= index (new file,
  // fdatasync, rename, fsync dir). No-op when index <= the current snapshot index.
  void compact(std::uint64_t index, std::uint64_t term, std::vector<NodeId> voters, std::vector<NodeId> learners, std::string data);

  std::uint64_t bytes() const;       // log + snapshot file sizes
  std::uint64_t last_index() const;  // last entry index (snapshot index when the log is empty)
  std::uint64_t first_index() const; // first entry index available in the log
  const HardState& hard_state() const { return hs_; }
  const Snapshot& snapshot() const { return snap_; }  // includes data
  std::uint64_t syncs() const { return syncs_; }       // fdatasync calls made by save()
  const std::string& dir() const { return dir_; }

 private:
  DiskStorage(std::string dir, bool fsync);
  void append_reset(std::string& buf, std::uint64_t index);
  void write_snapshot(const Snapshot& s);
  void zero_ahead(std::uint64_t n);  // before an append of n bytes that will be flushed

  std::string dir_;
  bool fsync_;
  int fd_ = -1;
  bool loaded_ = false;
  std::uint64_t log_size_ = 0;
  std::uint64_t zeroed_end_ = 0;         // file bytes [log_size_, zeroed_end_) are zeros we wrote
  std::uint64_t base_ = 0;               // log entries start at base_ + 1
  std::vector<std::uint64_t> offsets_;   // file offset of entry base_ + 1 + i
  HardState hs_;
  Snapshot snap_;
  std::uint64_t snap_file_bytes_ = 0;
  std::uint64_t syncs_ = 0;
  std::string scratch_;
};

}  // namespace rstratix::raft
