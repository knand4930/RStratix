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
//             Encrypted (storage/coded_file.hpp), these are the contents of the file.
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
#include <functional>
#include <map>
#include <memory>
#include <span>
#include <string>
#include <vector>

#include "rstratix/raft/raft.hpp"
#include "rstratix/storage/log.hpp"

namespace rstratix::storage {
class Capture;
}

namespace rstratix::raft {

// Where large payloads of the entries go instead of the log: the state machine keeps them
// anyway, in files of its own, and so they are written once (storage/log.hpp, write_block).
// Used on the group's strand.
class BlockSink {
 public:
  virtual ~BlockSink() = default;
  struct Piece {
    std::uint32_t part = 0;  // which of the state machine's files
    std::size_t at = 0, len = 0;  // bytes of the entry
  };
  struct Placed {
    std::size_t at = 0;  // of the entry
    storage::PayloadAt where;
  };
  virtual std::vector<Piece> pieces(const std::string& entry) = 0;  // in order; empty: the entry stays whole
  virtual storage::Block write(std::uint32_t part, std::span<const std::string_view> payloads, std::uint64_t index) = 0;
  virtual void read(std::uint32_t part, const storage::Block& b, std::uint64_t index, std::string& out) = 0;  // throws when it is not complete
  virtual void start_flush() = 0;
  virtual void flush() = 0;
  virtual void placed(std::uint64_t index, std::vector<Placed> ps) = 0;  // for when it is applied
  virtual void dropped_from(std::uint64_t index) = 0;                    // entries replaced by a new leader's
  virtual void release(std::uint64_t upto) = 0;                          // entries that left the log
};

class DiskStorage {
 public:
  // Creates the directory if needed. Throws std::system_error on I/O failure.
  // `crypt`: how the files are encrypted. load() writes those again that are not as new files are.
  static std::unique_ptr<DiskStorage> open(const std::string& dir, bool fsync, BlockSink* sink = nullptr, storage::Crypt crypt = {});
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

  // For a backup: the files as they are now.
  void capture(storage::Capture& c) const;

  std::uint64_t bytes() const;       // log + snapshot file sizes
  std::uint64_t last_index() const;  // last entry index (snapshot index when the log is empty)
  std::uint64_t first_index() const; // first entry index available in the log
  const HardState& hard_state() const { return hs_; }
  const Snapshot& snapshot() const { return snap_; }  // includes data
  std::uint64_t syncs() const { return syncs_; }       // fdatasync calls made by save()
  const std::string& dir() const { return dir_; }

 private:
  DiskStorage(std::string dir, bool fsync, BlockSink* sink, storage::Crypt crypt);
  bool put_placed(std::string& buf, const Entry& e, const std::vector<BlockSink::Piece>& ps);
  void append_reset(std::string& buf, std::uint64_t index);
  void write_snapshot(const Snapshot& s);
  void zero_ahead(std::uint64_t n);  // before an append of n bytes that will be flushed
  // The log's contents and its file are not the same bytes when it is encrypted.
  void put(std::string_view bytes);  // at the end; counts them
  void cut(std::uint64_t size);      // only so many bytes of the contents stay
  void replace_log(const std::string& contents);  // with a new file
  storage::CodedFile::Fetch fetch() const;

  std::string dir_;
  bool fsync_;
  int fd_ = -1;
  bool loaded_ = false;
  std::uint64_t log_size_ = 0;           // of the contents
  std::uint64_t disk_ = 0;               // of the file
  std::uint64_t zeroed_end_ = 0;         // file bytes [disk_, zeroed_end_) are zeros we wrote
  storage::Crypt crypt_;
  std::unique_ptr<storage::CodedFile> coded_;  // nullptr: the file is its contents
  std::string enc_;
  std::uint64_t base_ = 0;               // log entries start at base_ + 1
  std::vector<std::uint64_t> offsets_;   // file offset of entry base_ + 1 + i
  HardState hs_;
  Snapshot snap_;
  std::uint64_t snap_file_bytes_ = 0;
  std::uint64_t syncs_ = 0;
  std::string scratch_;
  BlockSink* sink_ = nullptr;
  // Without a sink: the records of entries that have payloads elsewhere, as they are.
  std::map<std::uint64_t, std::string> placed_records_;
  friend void make_single_voter(const std::string&, NodeId, const std::function<void(Entry&)>&, const std::function<std::string(const std::string&)>&, const std::string&, const storage::Crypt&);
};

// Work on the files of a group that is not running (a backup, or a restored directory).
// The log of `file` (its first `size` bytes) with every entry passed through `edit`: the
// contents of a new file, encrypted as new files are.
std::string edit_log(const std::string& file, std::uint64_t size, const std::function<void(Entry&)>& edit, const storage::Crypt& crypt = {});
// Makes the group in `dir` one whose only voter is `self`: everything in its log counts as
// committed, `edit` sees every entry and `edit_snapshot` the snapshot's data; then come `last`
// (unless it is empty) and the change of the members.
void make_single_voter(const std::string& dir, NodeId self, const std::function<void(Entry&)>& edit,
                       const std::function<std::string(const std::string&)>& edit_snapshot, const std::string& last, const storage::Crypt& crypt = {});

// What a group stores as its snapshot: the state machine's image and the members' addresses.
std::string wrap_snapshot(const std::map<NodeId, std::string>& addrs, const std::string& user);
void unwrap_snapshot(const std::string& data, std::map<NodeId, std::string>& addrs, std::string& user);
// The same without the addresses, and the image passed through `edit`.
std::string snapshot_without_addresses(const std::string& wrapped, const std::function<std::string(std::string)>& edit);

}  // namespace rstratix::raft
