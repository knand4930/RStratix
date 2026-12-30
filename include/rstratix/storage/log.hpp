#pragma once
#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <shared_mutex>

#include "rstratix/storage/sync.hpp"
#include <span>
#include <vector>

#include "rstratix/common/config.hpp"
#include "rstratix/common/message.hpp"
#include "rstratix/storage/segment.hpp"

namespace rstratix::storage {

class Capture;

struct LogConfig {
  std::size_t segment_bytes = 256 * 1024 * 1024;
  FsyncPolicy fsync = FsyncPolicy::interval;
  std::uint32_t fsync_interval_ms = 50;
  std::uint64_t retention_bytes = 0;  // 0 = unlimited
  std::int64_t retention_ms = 0;      // 0 = unlimited
  std::size_t index_interval = 4096;
  std::size_t max_record_bytes = 0;  // 0 = unlimited
  std::size_t read_chunk_bytes = 256 * 1024;
  // fsync=always only: zeros written this far ahead of the appends (Segment::zero_ahead),
  // so each group-commit fdatasync flushes data without a file-size journal commit. 0 = off.
  std::size_t write_ahead_bytes = 4 << 20;
  // fsync=always only: new data is written while the flush before it still runs
  // (SyncHandle::start_ahead). Off for queues: their ack journal is flushed at the same time.
  bool start_ahead = true;
  // Tiered storage: sealed segments move to tier_dir (another volume) once their newest
  // record is tier_after_ms old, or while the segments kept here hold more than
  // tier_after_bytes. 0 = not by age / not by size; both 0 = nothing moves.
  std::filesystem::path tier_dir;
  std::int64_t tier_after_ms = 0;
  std::uint64_t tier_after_bytes = 0;
  Crypt crypt;  // the master keys, and whether new files are encrypted
};

// Payloads that a replicated queue or stream has written before their messages (Log::write_block).
struct Block {
  std::uint64_t segment = 0, pos = 0, len = 0;  // base offset of the file; where the payloads begin there
  std::uint32_t crc = 0;
};
struct PayloadAt {
  std::uint64_t segment = 0, pos = 0;  // pos 0: not in a block
};

// The files a log has here, held/ and the second tier left out.
struct CodingInfo {
  std::uint64_t encrypted = 0, plain = 0;  // segments
  std::uint64_t old_key = 0;               // of the encrypted ones: not with the current key
  std::uint64_t compressed = 0;
  std::uint64_t logical = 0, disk = 0;     // bytes that the compressed ones hold and take
};
inline std::atomic<bool> test_disk_full{false};  // for tests: no room for a second copy of a segment
// Which closed segments Log::rewrite_segment() writes again.
struct Rewrite {
  bool keys = true;           // those that are not encrypted as new files are
  Codec codec = Codec::none;  // those that are not compressed with it, when it saves something
  std::function<void(std::size_t)> pace;  // told the bytes just read; may wait, or throw to give up
};

struct TierInfo {
  std::uint64_t segments = 0, bytes = 0;  // on the second tier
  std::uint64_t unreachable = 0;          // of those, segments that cannot be read now
};

struct VerifyReport {
  std::uint64_t segments = 0, records = 0, bytes = 0;
  std::vector<std::string> errors;
  bool ok() const { return errors.empty(); }
};

// A partition's durable, append-only, segmented commit log (the write-ahead log of
// the platform). Thread-safe: one writer at a time, concurrent readers.
class Log {
 public:
  static std::unique_ptr<Log> open(const std::filesystem::path& dir, LogConfig cfg);
  ~Log();

  // Assigns consecutive offsets (and timestamps when zero) and appends all messages
  // with a single write. Returns the first assigned offset.
  // keep_offsets: the messages already carry their offsets (a replica copying records
  // from another one, holes left by compaction included); they must continue the log.
  // at: for each message, where write_block() put its payload already; only what is missing
  // is written then.
  std::uint64_t append(std::span<Message> msgs, bool keep_offsets = false, std::span<const PayloadAt> at = {});

  // ---- payloads written once. The Raft log of a replicated queue or stream has to keep an
  // entry on disk before it is decided, and the partition has to keep its messages after
  // that. Large payloads go into the partition's file at once, and the Raft log only says
  // where; when the entry is decided, append() writes the messages without them. A block
  // whose entry is dropped stays as unused space until retention removes the file.
  // `index`: the entry that needs the block. Until release_blocks(index) the file is kept,
  // in `held/` when retention, compaction or tiering are done with it.
  Block write_block(std::span<const std::string_view> payloads, std::uint64_t index);
  void read_block(const Block& b, std::uint64_t index, std::string& out);  // throws unless it is all there
  void start_block_flush();  // the disk may begin
  void flush_blocks();       // everything written by write_block() is on disk
  void release_blocks(std::uint64_t upto);
  // Makes `offset` the next offset to be assigned (no-op when already there): a replica
  // copying a log whose beginning or end was removed by retention.
  void advance_to(std::uint64_t offset);
  std::uint64_t append(Message& m) { return append(std::span<Message>(&m, 1)); }

  // Reads messages with offset >= from. Always returns at least one message if one
  // exists, even when it exceeds max_bytes (to guarantee progress).
  std::vector<Message> read(std::uint64_t from, std::size_t max_msgs, std::size_t max_bytes = 1 << 20) const;
  // First offset whose timestamp >= ts (Kafka ListOffsets / JetStream opt_start_time).
  std::optional<std::uint64_t> offset_for_timestamp(std::int64_t ts) const;

  std::uint64_t start_offset() const;
  std::uint64_t end_offset() const;  // next offset to be assigned
  std::uint64_t size_bytes() const;  // on disk
  std::size_t segment_count() const;

  void flush();
  // Flush if the fsync interval elapsed (called by the broker's periodic tick).
  void tick(std::int64_t now_ms);
  // Deletes whole sealed segments violating retention; returns count removed.
  std::size_t enforce_retention(std::int64_t now_ms);
  // Deletes whole segments whose records are all < offset (ack-based retention).
  std::size_t truncate_prefix(std::uint64_t offset);
  // Kafka-style key compaction of sealed segments: keeps the newest record per key.
  // Returns the number of records removed.
  std::size_t compact();
  VerifyReport verify() const;
  // For a backup: every segment, up to the last record appended. Appends wait meanwhile.
  void capture(Capture& c) const;

  // Moves at most one due segment to the second tier; true if it did. The local file is
  // deleted after its copy was read back, and after `tiered.json` durably says where it is.
  // Readers and writers go on meanwhile.
  // `codec`: a segment that is not compressed with it yet is compressed first, if that helps.
  bool move_segment(std::int64_t now_ms, Codec codec = Codec::none);
  void set_tiering(std::int64_t after_ms, std::uint64_t after_bytes);
  // Writes one closed segment again; true if there was one. Positions in it stay the same. Its
  // file is replaced in one step after the new one was forced to disk and compared. After an
  // error there is nothing to do for a minute.
  bool rewrite_segment(const Rewrite& what = {});
  CodingInfo coding_info() const;
  TierInfo tier_info() const;
  // A read from this offset asks the object store: not for an event loop.
  bool slow(std::uint64_t from) const;
  // Deletes everything, the second tier included (the log must not be used afterwards).
  void destroy();

  void set_retention(std::uint64_t bytes, std::int64_t ms);
  const std::filesystem::path& dir() const { return dir_; }

 private:
  Log() = default;
  Segment& roll_if_needed(std::size_t incoming);
  std::unique_ptr<Segment> open_segment(std::uint64_t base, bool recover = true) const {
    return Segment::open(dir_, base, recover, cfg_.index_interval, cfg_.max_record_bytes, cfg_.crypt);
  }
  std::shared_ptr<Segment> replace_file(const std::shared_ptr<Segment>& seg, Codec codec, const std::function<void(std::size_t)>& pace);
  // A full segment whose data and index are still on their way to disk while appends go on
  // in the next one. A marker file says so, for recovery after a power failure.
  struct Roll;
  std::vector<std::shared_ptr<Roll>> rolls_;
  bool rolling_locked(const Segment& s) const;
  void hold_locked(const Segment& s);  // before its file goes: an entry of the Raft log may need it
  std::filesystem::path held_file(std::uint64_t base) const { return dir_ / "held" / Segment::file_name(base, ".log"); }
  std::map<std::uint64_t, std::uint64_t> pinned_;    // file -> newest entry that needs a block of it
  std::set<std::uint64_t> held_;                     // files in held/
  std::shared_ptr<Segment> held_open_;               // the one read last
  std::vector<std::shared_ptr<Segment>> unflushed_;  // blocks were written to them since flush_blocks()
  std::set<std::uint64_t> block_dirs_;               // files whose name is on disk (flush_blocks() only)
  void finish_rolls_locked(std::size_t keep);  // seals those that are on disk; waits while more than `keep` are not
  void flush_locked();

  std::filesystem::path dir_;
  LogConfig cfg_;
  mutable std::shared_mutex mu_;
  // Shared with readers: a sealed segment is read without the lock, and may be removed or
  // moved meanwhile.
  std::map<std::uint64_t, std::shared_ptr<Segment>> segs_;
  std::mutex move_mu_;     // one move or rewrite at a time
  std::chrono::steady_clock::time_point rewrite_after_{};  // not before, after an error
  std::atomic<bool> going_{false};  // destroy() waits for it
  std::mutex tiered_mu_;   // tiered_ and its file; taken after mu_ or alone
  std::map<std::uint64_t, Segment::Moved> tiered_;
  void save_tiered_locked() const;
  // Forgets segments of the second tier and deletes their files, in this order.
  void drop_moved(const std::vector<std::shared_ptr<Segment>>& gone);
  bool read_segment(const Segment& seg, std::uint64_t from, std::size_t max_msgs, std::size_t max_bytes, std::size_t& bytes,
                    std::vector<Message>& out) const;
  std::uint64_t start_offset_ = 0;
  std::int64_t last_flush_ms_ = 0;
  bool dirty_ = false;
  std::string scratch_;
  std::shared_ptr<SyncHandle> sync_;  // group commit for the active segment
};

}  // namespace rstratix::storage
