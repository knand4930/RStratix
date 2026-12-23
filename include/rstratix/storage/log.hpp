#pragma once
#include <cstdint>
#include <filesystem>
#include <map>
#include <memory>
#include <optional>
#include <shared_mutex>

#include "rstratix/storage/sync.hpp"
#include <span>
#include <vector>

#include "rstratix/common/config.hpp"
#include "rstratix/common/message.hpp"
#include "rstratix/storage/segment.hpp"

namespace rstratix::storage {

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
  std::uint64_t append(std::span<Message> msgs, bool keep_offsets = false);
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
  std::uint64_t size_bytes() const;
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

  void set_retention(std::uint64_t bytes, std::int64_t ms);
  const std::filesystem::path& dir() const { return dir_; }

 private:
  Log() = default;
  Segment& roll_if_needed(std::size_t incoming);
  void flush_locked();

  std::filesystem::path dir_;
  LogConfig cfg_;
  mutable std::shared_mutex mu_;
  std::map<std::uint64_t, std::unique_ptr<Segment>> segs_;
  std::uint64_t start_offset_ = 0;
  std::int64_t last_flush_ms_ = 0;
  bool dirty_ = false;
  std::string scratch_;
  std::shared_ptr<SyncHandle> sync_;  // group commit for the active segment
};

}  // namespace rstratix::storage
