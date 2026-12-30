#pragma once
#include <sys/uio.h>

#include <atomic>
#include <span>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "rstratix/common/message.hpp"

namespace rstratix::storage {

// On-disk record framing:  [u32 body_len][u32 crc32c(body)][body]
// body = encode_message(...) and always begins with flags:u8, offset:varint, ts:svarint.
inline constexpr std::size_t kRecordHeader = 8;
// The two highest bits of body_len say what follows. Only replicated queues and streams
// have the last two (see Log::write_block):
//   none        a message
//   kBlockBit   payloads of messages whose records come later, one after the other
//   kPlacedBit  a message whose payload is in such a block of the same file: the body ends
//               with how far back it is and its crc32c instead of the payload
inline constexpr std::uint32_t kBlockBit = 1u << 31, kPlacedBit = 1u << 30, kLenMask = kPlacedBit - 1;
// Default upper bound used to reject corrupt length fields during recovery; override via
// LogConfig::max_record_bytes (0 = only bounded by the file size).
inline constexpr std::size_t kDefaultMaxRecord = 0;

// Called now and then by this thread while it copies a segment; may throw to give up.
inline thread_local std::function<void()> copy_progress;

struct RecordInfo {
  std::uint64_t offset;
  std::int64_t timestamp_ms;
  std::uint64_t position;
  std::uint32_t size;  // header + body
};

// Result of scanning a segment from disk.
struct ScanResult {
  std::uint64_t valid_bytes = 0;  // prefix of the file containing intact records
  bool corrupted = false;         // true if a CRC/format error (not a clean EOF) stopped the scan
  bool zero_tail = false;         // stopped at an all-zero header: space written ahead (zero_ahead)
  std::uint64_t records = 0;
};

// One append-only file of a partition log, named by its base offset. Sealed segments
// are memory-mapped read-only; the active segment is read with pread().
class Segment {
 public:
  ~Segment();
  Segment(const Segment&) = delete;
  Segment& operator=(const Segment&) = delete;

  // Opens (creating if needed). When `recover` is true the file is scanned, CRCs are
  // verified and any torn/corrupt tail is truncated away.
  static std::unique_ptr<Segment> open(const std::filesystem::path& dir, std::uint64_t base_offset,
                                       bool recover, std::size_t index_interval = 4096,
                                       std::size_t max_record = kDefaultMaxRecord);

  // A sealed segment that was moved to another volume (tiered storage). It is read with
  // pread, never mapped: a volume that disappears then gives an error, not a SIGBUS.
  struct Moved {
    std::uint64_t base = 0, size = 0, next = 0, count = 0;
    std::int64_t max_ts = 0;
    std::filesystem::path dir;
  };
  // Never fails: while the file cannot be reached, reads throw and are tried again.
  // `home` is the directory it came from: the index of a segment in an object store stays there.
  static std::unique_ptr<Segment> open_moved(const Moved& m, std::size_t max_record = kDefaultMaxRecord, const std::filesystem::path& home = {});
  // Copies this sealed segment into `dir`, durably, and reads the copy back from the
  // device: every record is checked. Throws when anything differs.
  Moved copy_to(const std::filesystem::path& dir) const;
  bool moved() const { return moved_; }
  bool in_object_store() const { return object_; }  // reads can take long: not on an event loop
  bool reachable() const;  // moved: the file is there and has its size (object store: the last read worked)

  // Appends pre-framed records (one write syscall). `infos` describe each record.
  void append(std::string_view framed, const std::vector<RecordInfo>& infos);
  // The same from pieces (pwritev; IOV_MAX pieces per call): large payloads are written
  // from where they are instead of being copied into one buffer first.
  void append(std::span<const iovec> pieces, std::size_t bytes, const std::vector<RecordInfo>& infos);
  void flush();
  // Keeps zeros written in the file up to at least `upto` (+ `chunk` when extending), so
  // appends overwrite allocated blocks and the file size changes once per chunk: an
  // fdatasync after an append then flushes data only, without a journal commit for the
  // new size (ext4: about 4.5 ms instead of 7.3 ms on this machine's NVMe). Readers never
  // see the zeros (reads stop at size_bytes()); seal() and close trim them.
  void zero_ahead(std::uint64_t upto, std::uint64_t chunk);
  // Cuts writes at kSyncPiece boundaries (SyncHandle::note_write with an end).
  void write_in_pieces(bool on) { pieces_ = on; }
  void seal();  // stop accepting writes, persist index, mmap for reads
  // The same in steps, for a log that goes on with its next segment meanwhile: no more
  // appends; data and index to disk (any thread, no lock); mapped, from here on sealed().
  void close_appends();
  void persist();
  void finish_seal();
  void remove(bool keep_index = false);  // unlinks the files; readers that still hold the segment can finish

  // Returns the file position of the last indexed record with offset <= `offset`.
  std::uint64_t lookup(std::uint64_t offset) const;
  // Read up to `len` bytes at `pos` into `out` (appends). Returns bytes read.
  std::size_t read_at(std::uint64_t pos, std::size_t len, std::string& out) const;

  ScanResult scan(std::vector<RecordInfo>* out = nullptr) const;

  std::uint64_t base_offset() const { return base_; }
  std::uint64_t next_offset() const { return next_; }
  std::uint64_t size_bytes() const { return size_; }
  std::int64_t max_timestamp() const { return max_ts_; }
  std::uint64_t record_count() const { return count_; }
  bool sealed() const { return sealed_; }
  const std::filesystem::path& path() const { return path_; }

  static std::string file_name(std::uint64_t base, const char* ext);

 private:
  Segment() = default;
  void index_record(const RecordInfo& ri);
  bool load_index();
  void write_index(const std::filesystem::path& dir) const;
  void map_file();

  std::filesystem::path dir_, path_;
  int fd_ = -1;

 public:
  int fd() const { return fd_; }  // for the group-commit sync handle (dup'ed there)

 private:
  void trim_zeros();
  std::uint64_t base_ = 0, next_ = 0, size_ = 0, count_ = 0;
  std::uint64_t zeroed_end_ = 0;  // file bytes [size_, zeroed_end_) are zeros we wrote
  std::int64_t max_ts_ = 0;
  std::size_t index_interval_ = 4096;
  std::size_t max_record_ = 0;
  std::uint64_t bytes_since_index_ = 0;
  std::vector<std::pair<std::uint64_t, std::uint64_t>> index_;  // (offset, position)
  bool pieces_ = false, closed_ = false, sealed_ = false, moved_ = false, object_ = false;
  mutable std::atomic<bool> failed_{false};  // the last read from the object store
  struct File;  // an open file of a moved segment
  std::shared_ptr<File> moved_file() const;
  mutable std::mutex file_mu_;
  mutable std::shared_ptr<File> file_;
  const char* map_ = nullptr;
  std::size_t map_len_ = 0;
};

}  // namespace rstratix::storage
