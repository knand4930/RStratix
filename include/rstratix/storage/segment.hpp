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
#include "rstratix/storage/coded_file.hpp"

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
  std::uint64_t position;  // logical, as every position here (storage/coded_file.hpp)
  std::uint32_t size;  // header + body
};

// Result of scanning a segment from disk.
struct ScanResult {
  std::uint64_t valid_bytes = 0;  // prefix of the contents containing intact records
  bool corrupted = false;         // true if a CRC/format error (not a clean EOF) stopped the scan
  bool zero_tail = false;         // stopped at an all-zero header: space written ahead (zero_ahead)
  std::uint64_t records = 0;
};

// One append-only file of a partition log, named by its base offset. Sealed segments
// are memory-mapped read-only; the active segment is read with pread().
//
// size_bytes() and all positions count what the segment holds. An encrypted file is larger:
// disk_bytes().
class Segment {
 public:
  ~Segment();
  Segment(const Segment&) = delete;
  Segment& operator=(const Segment&) = delete;

  // Opens (creating if needed). When `recover` is true the file is scanned, CRCs are
  // verified and any torn/corrupt tail is truncated away.
  static std::unique_ptr<Segment> open(const std::filesystem::path& dir, std::uint64_t base_offset,
                                       bool recover, std::size_t index_interval = 4096,
                                       std::size_t max_record = kDefaultMaxRecord, const Crypt& crypt = {});

  // A sealed segment that was moved to another volume (tiered storage). It is read with
  // pread, never mapped: a volume that disappears then gives an error, not a SIGBUS.
  struct Moved {
    std::uint64_t base = 0, size = 0, next = 0, count = 0;
    std::int64_t max_ts = 0;
    std::filesystem::path dir;
    std::uint64_t disk = 0;  // bytes of a coded file; 0: the file is what it holds
    std::string key;         // the master key it needs
  };
  // Never fails: while the file cannot be reached, reads throw and are tried again.
  // `home` is the directory it came from: the index of a segment in an object store stays there.
  static std::unique_ptr<Segment> open_moved(const Moved& m, std::size_t max_record = kDefaultMaxRecord, const std::filesystem::path& home = {},
                                             const Crypt& crypt = {});
  // A file in `held/` (Log::hold_locked), to read blocks from.
  static std::unique_ptr<Segment> open_held(const std::filesystem::path& dir, std::uint64_t base, const Crypt& crypt = {});
  // Copies this sealed segment into `dir`, durably, and reads the copy back from the
  // device: every record is checked. Throws when anything differs.
  Moved copy_to(const std::filesystem::path& dir) const;
  // `file` holds what `original` does, written by write_file(): the segment that takes its place.
  static std::unique_ptr<Segment> open_copy(const std::filesystem::path& file, const Segment& original, const Crypt& crypt);
  void renamed(const std::filesystem::path& to) { path_ = to; }
  void save_index() const { write_index(dir_); }
  // Writes a file with these logical contents, forced to disk, for a segment that is replaced:
  // encrypted as new files are, and compressed. `give` returns the next bytes, up to `len`; empty: the end.
  static void write_file(const std::filesystem::path& to, const Crypt& crypt, Codec codec, const std::function<std::string_view(std::size_t len)>& give);
  bool moved() const { return moved_; }
  bool in_object_store() const { return object_; }  // reads can take long: not on an event loop
  bool reachable() const;  // moved: the file is there and has its size (object store: the last read worked)

  // Appends pre-framed records (one write syscall). `infos` describe each record.
  void append(std::string_view framed, const std::vector<RecordInfo>& infos);
  // The same from pieces (pwritev; IOV_MAX pieces per call): large payloads are written
  // from where they are instead of being copied into one buffer first.
  void append(std::span<const iovec> pieces, std::size_t bytes, const std::vector<RecordInfo>& infos);
  void flush();
  // Keeps zeros written in the file for the next append (+ `chunk` when extending), so
  // appends overwrite allocated blocks and the file size changes once per chunk: an
  // fdatasync after an append then flushes data only, without a journal commit for the
  // new size (ext4: about 4.5 ms instead of 7.3 ms on this machine's NVMe). Readers never
  // see the zeros (reads stop at size_bytes()); seal() and close trim them.
  // `more`: logical bytes that are about to be appended.
  void zero_ahead(std::uint64_t more, std::uint64_t chunk);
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
  // Read up to `len` bytes at `pos` into `out` (appends). Returns bytes read. Throws Damaged
  // when an encrypted file does not have what was written.
  std::size_t read_at(std::uint64_t pos, std::size_t len, std::string& out) const { return read_some(pos, len, out, nullptr); }
  // The same, but `damaged` is set and the bytes before the damage are given.
  std::size_t read_some(std::uint64_t pos, std::size_t len, std::string& out, bool* damaged) const;

  ScanResult scan(std::vector<RecordInfo>* out = nullptr) const;

  std::uint64_t base_offset() const { return base_; }
  std::uint64_t next_offset() const { return next_; }
  std::uint64_t size_bytes() const { return size_; }
  std::uint64_t disk_bytes() const { return disk_; }
  bool coded() const { return coded_disk_; }
  std::string key() const;  // name of the master key it needs; "" = not encrypted
  // Encrypted with the current key, or not at all, as new files are.
  bool as_new(const Crypt& c) const;
  Codec codec() const;  // what it was compressed with
  // Whether compressing it is worth while, judged by some of its blocks. The answer is kept.
  bool shrinks(Codec codec) const;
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
  std::size_t read_disk(std::uint64_t pos, std::size_t len, std::string& out) const;  // the file as it is
  CodedFile::Fetch fetch() const;
  const CodedFile* coding() const;
  template <class Put>
  void put_coded(std::span<const iovec> pieces, const Put& put);

  std::filesystem::path dir_, path_;
  int fd_ = -1;

 public:
  int fd() const { return fd_; }  // for the group-commit sync handle (dup'ed there)

 private:
  void trim_zeros();
  std::uint64_t base_ = 0, next_ = 0, size_ = 0, count_ = 0;
  std::uint64_t disk_ = 0;        // bytes of the file; size_ unless it is coded
  std::uint64_t zeroed_end_ = 0;  // file bytes [disk_, zeroed_end_) are zeros we wrote
  Crypt crypt_;
  bool coded_disk_ = false;
  mutable std::atomic<std::uint8_t> kept_{0};  // the codec that does not make it smaller
  mutable std::mutex coded_mu_;               // a moved segment finds its frames when it is read
  mutable std::unique_ptr<CodedFile> coded_;  // of a coded file
  std::string enc_;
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

// Consecutive small reads of a segment: one read of the file, or one decryption, for many.
class SegmentWindow {
 public:
  explicit SegmentWindow(const Segment& s, std::size_t ahead = 256 << 10) : seg_(s), ahead_(ahead) {}
  // The bytes at `pos`, fewer than `len` only at the end or before damage (then damaged()).
  // Valid until the next call.
  std::string_view at(std::uint64_t pos, std::size_t len);
  bool damaged() const { return damaged_; }

 private:
  const Segment& seg_;
  std::size_t ahead_;
  std::string buf_;
  std::uint64_t from_ = 0;
  bool damaged_ = false;
};

}  // namespace rstratix::storage
