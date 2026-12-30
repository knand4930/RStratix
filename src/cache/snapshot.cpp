#include "rstratix/cache/snapshot.hpp"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <bit>
#include <cerrno>
#include <cstddef>
#include <cstring>
#include <format>
#include <limits>
#include <memory>
#include <optional>
#include <system_error>
#include <utility>
#include <vector>

#include "rstratix/cache/types.hpp"
#include "rstratix/common/clock.hpp"
#include "rstratix/common/crc32c.hpp"
#include "rstratix/common/durable_file.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/storage/coded_file.hpp"

namespace rstratix::cache {

namespace fs = std::filesystem;
using Clock = std::chrono::steady_clock;

namespace {

static_assert(std::endian::native == std::endian::little);  // numbers are written as they are

struct FileHeader {
  char magic[8];
  std::uint32_t version;
  std::uint32_t flags;
  std::int64_t created_ms;
  std::uint8_t reserved[36];
  std::uint32_t crc;  // of everything before it
};
static_assert(sizeof(FileHeader) == 64);
constexpr char kMagic[8] = {'R', 'S', 'X', 'C', 'A', 'C', 'H', 'E'};
constexpr std::uint32_t kVersion = 1;
constexpr std::uint32_t kLfu = 1;  // the ages are LFU counters

struct BlockHeader {
  std::uint32_t kind;  // kData or kEnd
  std::uint32_t crc;   // of the other fields and the contents
  std::uint64_t size;
  std::uint64_t number;  // 0, 1, 2, ...
};
static_assert(sizeof(BlockHeader) == 24);
constexpr std::uint32_t kData = 1, kEnd = 2;

// Records. kKey and kBegin: [type | kHasExpiry][age u32][expiry i64, if any][key]. kKey goes on
// with its value; after kBegin the value follows in kPart records, up to kDone, or kVoid when it
// changed on the way. A value or part: a string's bytes, or [elements u32][elements].
enum Record : std::uint8_t { kKey = 1, kBegin = 2, kPart = 3, kDone = 4, kVoid = 5 };
constexpr std::uint8_t kHasExpiry = 0x80;

constexpr std::size_t kBlock = 1u << 20;
constexpr std::size_t kLarge = 64u << 10;     // values above this are copied in parts of about this size
constexpr std::size_t kStepBytes = 64u << 10;  // copied under one lock
constexpr std::size_t kStepKeys = 64;
constexpr std::uint64_t kWriteback = 8u << 20;

std::uint32_t block_crc(const BlockHeader& h, std::string_view body) {
  auto c = crc32c(0, &h.kind, sizeof h.kind);
  c = crc32c(c, &h.size, sizeof h.size + sizeof h.number);
  return crc32c(c, body.data(), body.size());
}

template <class T>
void put(std::string& o, T v) {
  o.append(reinterpret_cast<const char*>(&v), sizeof v);
}
template <class T>
bool get(std::string_view& in, T& v) {
  if (in.size() < sizeof v) return false;
  std::memcpy(&v, in.data(), sizeof v);
  in.remove_prefix(sizeof v);
  return true;
}

void put_head(std::string& o, Record r, const Item& it) {
  put(o, static_cast<std::uint8_t>(r));
  put(o, static_cast<std::uint8_t>(static_cast<std::uint8_t>(it.type) | (it.expire_at_ms ? kHasExpiry : 0)));
  put(o, it.age);
  if (it.expire_at_ms) put(o, it.expire_at_ms);
  put_varint(o, it.key.size());
  o.append(it.key);
}
bool get_head(std::string_view& in, Item& it) {
  std::uint8_t t = 0;
  if (!get(in, t) || !get(in, it.age)) return false;
  it.expire_at_ms = 0;
  if ((t & kHasExpiry) && !get(in, it.expire_at_ms)) return false;
  t &= static_cast<std::uint8_t>(~kHasExpiry);
  it.type = static_cast<Type>(t);
  return t <= static_cast<std::uint8_t>(Type::zset) && get_bytes(in, it.key);
}

// The part of a value from `at` on; true when it was the last.
bool put_part(std::string& o, const Item& it, std::uint64_t& at, std::size_t max_bytes) {
  if (!it.obj) {
    auto v = it.value.substr(at, max_bytes);
    put_varint(o, v.size());
    o.append(v);
    at += v.size();
    return at == it.value.size();
  }
  auto where = o.size();
  std::uint32_t n = 0;
  put(o, n);
  bool last = it.obj->dump(o, at, n, max_bytes);
  std::memcpy(o.data() + where, &n, sizeof n);
  return last;
}
bool get_part(std::string_view& in, std::string& value, Obj* obj) {
  if (!obj) {
    std::string_view v;
    if (!get_bytes(in, v)) return false;
    value.append(v);
    return true;
  }
  std::uint32_t n = 0;
  return get(in, n) && obj->load(in, n);
}

[[noreturn]] void fail_io(int e, const std::string& what) { throw std::system_error(e, std::generic_category(), what); }

struct Cancelled : std::runtime_error {
  Cancelled() : std::runtime_error("given up: the node is stopping") {}
};
struct Flushed {};
// The file itself is not usable, whatever is tried.
struct Refused : std::runtime_error {
  using std::runtime_error::runtime_error;
};

struct Fd {
  int fd;
  explicit Fd(int f) : fd(f) {}
  ~Fd() {
    if (fd >= 0) ::close(fd);
  }
  Fd(const Fd&) = delete;
  Fd& operator=(const Fd&) = delete;
};

// Appends blocks to the file. No lock of the cache is held here.
class Writer {
 public:
  Writer(int fd, std::string path, std::uint64_t mb_per_s, const std::atomic<bool>& cancel, std::function<void(const char*)> step,
         std::unique_ptr<storage::CodedFile> coded)
      : fd_(fd), path_(std::move(path)), rate_(mb_per_s), cancel_(cancel), step_(std::move(step)), coded_(std::move(coded)) {
    buf_.reserve(kBlock + 2 * kStepBytes);
  }
  std::string& buf() { return buf_; }
  std::uint64_t bytes() const { return bytes_; }

  void header(std::int64_t created_ms, bool lfu) {
    FileHeader h{};
    std::memcpy(h.magic, kMagic, sizeof kMagic);
    h.version = kVersion;
    h.flags = lfu ? kLfu : 0;
    h.created_ms = created_ms;
    h.crc = crc32c(0, &h, offsetof(FileHeader, crc));
    step_("header");
    raw({reinterpret_cast<const char*>(&h), sizeof h});
  }
  void block_if_full() {
    if (buf_.size() >= kBlock) block(kData);
  }
  void end(std::uint64_t keys) {
    if (!buf_.empty()) block(kData);
    put(buf_, keys);
    block(kEnd);
    step_("flush");
    if (::fsync(fd_) != 0) fail_io(errno, "flush " + path_);
  }

 private:
  void block(std::uint32_t kind) {
    if (cancel_.load(std::memory_order_relaxed)) throw Cancelled();
    BlockHeader h{kind, 0, buf_.size(), number_++};
    h.crc = block_crc(h, buf_);
    step_("block header");
    raw({reinterpret_cast<const char*>(&h), sizeof h});
    step_("block");
    raw(buf_);
    buf_.clear();
    if (buf_.capacity() > 4 * kBlock) buf_.shrink_to_fit(), buf_.reserve(kBlock + 2 * kStepBytes);  // after a large value
    pace();
  }
  void raw(std::string_view d) {
    if (!coded_) return write_out(d);
    sealed_.clear();
    auto p = coded_->encode(d, sealed_);
    write_out(sealed_);
    coded_->commit(std::move(p));
    if (sealed_.capacity() > 4 * kBlock) sealed_ = {};
  }
  void write_out(std::string_view d) {
    bytes_ += d.size();
    while (!d.empty()) {
      auto n = ::write(fd_, d.data(), d.size());
      if (n >= 0) d.remove_prefix(static_cast<std::size_t>(n));
      else if (errno != EINTR) fail_io(errno, "write " + path_);
    }
  }
  // Has the disk keep up, so that the last flush, and those of the broker's own files
  // meanwhile, do not wait for gigabytes.
  void pace() {
    if (bytes_ - pushed_ >= kWriteback) {
      auto wait = [&](std::uint64_t from, std::uint64_t n, unsigned how) {
        if (n && ::sync_file_range(fd_, static_cast<off_t>(from), static_cast<off_t>(n), how) != 0 && (errno == EIO || errno == ENOSPC || errno == EDQUOT))
          fail_io(errno, "write " + path_);
      };
      wait(pushed_, bytes_ - pushed_, SYNC_FILE_RANGE_WRITE);
      wait(settled_, pushed_ - settled_, SYNC_FILE_RANGE_WAIT_BEFORE | SYNC_FILE_RANGE_WRITE | SYNC_FILE_RANGE_WAIT_AFTER);
      settled_ = std::exchange(pushed_, bytes_);
    }
    while (rate_) {
      auto due = began_ + std::chrono::microseconds(bytes_ / rate_);
      auto now = Clock::now();
      if (due <= now) break;
      if (cancel_.load(std::memory_order_relaxed)) throw Cancelled();
      std::this_thread::sleep_for(std::min<Clock::duration>(due - now, std::chrono::milliseconds(50)));
    }
  }

  int fd_;
  std::string path_;
  std::uint64_t rate_;
  const std::atomic<bool>& cancel_;
  std::function<void(const char*)> step_;
  std::unique_ptr<storage::CodedFile> coded_;  // encryption at rest
  std::string buf_, sealed_;
  std::uint64_t bytes_ = 0, number_ = 0, pushed_ = 0, settled_ = 0;
  Clock::time_point began_ = Clock::now();
};

// The contents of a file from the beginning to the end, whether it is encrypted or not.
class Reader {
 public:
  Reader(int fd, std::uint64_t size, const storage::Crypt& crypt, const std::string& name) : fd_(fd), size_(size) {
    std::string head(std::min<std::uint64_t>(size, storage::CodedFile::kHeader), '\0');
    at(0, head.data(), head.size());
    try {
      if (!storage::CodedFile::is_coded(head, name)) {
        as_new = !crypt.key_for_new();
        return;
      }
      coded_ = storage::CodedFile::open(head, crypt.keys.get(), name);
      if (coded_->walk(size, fetch()) != storage::CodedFile::End::clean) throw Refused("it is cut short or damaged");
    } catch (const storage::Damaged& e) {
      throw Refused(e.what());
    } catch (const storage::KeyMissing& e) {
      throw Refused(e.what());
    }
    size_ = coded_->logical();
    as_new = coded_->written_with(crypt.key_for_new().get());
  }
  std::uint64_t size() const { return size_; }  // of the contents
  void read(void* to, std::size_t n) {
    if (n > size_ - pos_) throw Refused("it is cut short");
    if (coded_) {
      buf_.clear();
      try {
        if (coded_->read(pos_, n, buf_, fetch()) != n) throw Refused("it is cut short");
      } catch (const storage::Damaged& e) {
        throw Refused(e.what());
      }
      if (n) std::memcpy(to, buf_.data(), n);
      if (buf_.capacity() > 8 * kBlock) buf_ = {};
    } else {
      at(pos_, static_cast<char*>(to), n);
    }
    pos_ += n;
  }
  bool as_new = true;  // encrypted, or not, as a new file would be

 private:
  void at(std::uint64_t pos, char* p, std::size_t n) {
    while (n) {
      auto r = ::pread(fd_, p, n, static_cast<off_t>(pos));
      if (r < 0 && errno == EINTR) continue;
      if (r < 0) fail_io(errno, "read");
      if (r == 0) throw Refused("it is cut short");
      p += r, pos += static_cast<std::uint64_t>(r), n -= static_cast<std::size_t>(r);
    }
  }
  storage::CodedFile::Fetch fetch() {
    return [this](std::uint64_t pos, std::size_t len, std::string& buf) {
      len = pos < file_size() ? static_cast<std::size_t>(std::min<std::uint64_t>(len, file_size() - pos)) : 0;
      buf.resize(len);
      at(pos, buf.data(), len);
      return std::string_view(buf);
    };
  }
  std::uint64_t file_size() const { return on_disk_; }

  int fd_;
  std::uint64_t size_, on_disk_ = size_, pos_ = 0;
  std::unique_ptr<storage::CodedFile> coded_;
  std::string buf_;
};

}  // namespace

Snapshots::Snapshots(Cache& cache, fs::path file, storage::Crypt crypt) : cache_(cache), crypt_(std::move(crypt)), file_(std::move(file)), tmp_(file_), old_(file_), last_end_(Clock::now()) {
  tmp_ += ".tmp";
  old_ += ".old";
  std::error_code ec;
  have_file_ = fs::exists(file_, ec);
  info_.last_save_ms = now_ms();
  cache_.set_snapshots(this);
}

Snapshots::~Snapshots() {
  stop();
  cache_.set_snapshots(nullptr);
}

void Snapshots::configure(const SnapshotSettings& s) {
  {
    std::lock_guard lk(mu_);
    cfg_ = s;
    if (cfg_.interval_s) ensure_worker();
  }
  cv_.notify_all();
}

SnapshotSettings Snapshots::settings() const {
  std::lock_guard lk(mu_);
  return cfg_;
}

SnapshotInfo Snapshots::info() const {
  std::lock_guard lk(mu_);
  auto i = info_;
  i.loading = cache_.loading();
  i.saving = saving_;
  return i;
}

std::uint64_t Snapshots::changes() const {
  auto now = cache_.revision();
  std::lock_guard lk(mu_);
  return now - saved_revision_;
}

// Only once there is something to do: a node without snapshots has no thread for them.
void Snapshots::ensure_worker() {
  if (stopped_ || worker_.joinable()) return;
  worker_ = std::jthread([this](std::stop_token st) {
    log::set_thread_service("cache");
    run(st);
  });
}

void Snapshots::run(std::stop_token st) {
  std::unique_lock lk(mu_);
  while (!st.stop_requested()) {
    if (want_load_) {
      want_load_ = false;
      lk.unlock();
      load();
      lk.lock();
      last_end_ = Clock::now();
      continue;
    }
    if (remove_old_ && !saving_) {
      remove_old_ = false;
      lk.unlock();
      std::error_code ec;
      fs::remove(old_, ec);
      lk.lock();
      continue;
    }
    if (want_save_) {
      want_save_ = false;
      lk.unlock();
      (void)finish_save(/*gentle=*/true);
      lk.lock();
      continue;
    }
    auto wake = [&] { return want_load_ || want_save_ || (remove_old_ && !saving_); };
    if (!cfg_.interval_s) {
      auto off = [&] { return wake() || cfg_.interval_s; };
      cv_.wait(lk, st, off);
      continue;
    }
    auto every = cfg_.interval_s;
    auto due = last_end_ + std::chrono::seconds(every);
    if (cv_.wait_until(lk, st, due, [&] { return wake() || cfg_.interval_s != every || last_end_ + std::chrono::seconds(every) != due; }) || Clock::now() < due) continue;
    last_end_ = Clock::now();
    if (saving_ || incomplete_) continue;
    lk.unlock();
    auto rev = cache_.revision();
    lk.lock();
    if (saving_ || rev == saved_revision_) continue;  // nothing changed
    saving_ = want_save_ = true;
    info_.saving_since_ms = now_ms();
  }
}

std::string Snapshots::save() {
  {
    std::lock_guard lk(mu_);
    if (saving_) return "Background save already in progress";
    if (cache_.loading()) return "the cache is loading its snapshot";
    if (stopped_) return "the node is stopping";
    saving_ = true;
    info_.saving_since_ms = now_ms();
  }
  auto e = finish_save(/*gentle=*/false);
  cv_.notify_all();
  return e;
}

std::string Snapshots::save_in_background() {
  {
    std::lock_guard lk(mu_);
    if (saving_) return "Background save already in progress";
    if (cache_.loading()) return "the cache is loading its snapshot";
    if (stopped_) return "the node is stopping";
    ensure_worker();
    saving_ = want_save_ = true;
    info_.saving_since_ms = now_ms();
  }
  cv_.notify_all();
  return {};
}

void Snapshots::flushed() {
  {
    std::lock_guard lk(mu_);
    if (saving_) flushed_ = true;
    if (!have_file_ || cache_.loading()) return;
    // Out of the way at once; a large file is deleted by the worker.
    if (::rename(file_.c_str(), old_.c_str()) != 0) {
      log::emit(log::Level::error, "cache", "the snapshot of the flushed cache cannot be removed: its keys return at the next start",
                {{"file", file_.string()}, {"error", std::strerror(errno)}});
      return;
    }
    have_file_ = false;
    info_.last_content_ms = 0;
    remove_old_ = true;
    ensure_worker();
  }
  cv_.notify_all();
}

void Snapshots::stop() {
  std::jthread t;
  {
    std::lock_guard lk(mu_);
    stopped_ = true;
    cancel_ = true;
    if (cache_.loading()) incomplete_ = true;
    t = std::move(worker_);
  }
  cv_.notify_all();
  if (t.joinable()) t.request_stop(), t.join();
  std::error_code ec;
  std::lock_guard lk(mu_);
  if (remove_old_) fs::remove(old_, ec);
  if (std::exchange(want_save_, false)) saving_ = false;  // asked for, not begun
}

void Snapshots::save_last() {
  auto rev = cache_.revision();
  {
    std::lock_guard lk(mu_);
    if (!cfg_.on_shutdown || saving_) return;
    if (incomplete_) {
      log::emit(log::Level::warn, "cache", "no snapshot at shutdown: the last one was still being loaded, and stays", {{"file", file_.string()}});
      return;
    }
    if (rev == saved_revision_) return;
    cancel_ = false;
    saving_ = true;
    info_.saving_since_ms = now_ms();
  }
  (void)finish_save(/*gentle=*/false);
}

// ---------------------------------------------------------------- writing
std::string Snapshots::finish_save(bool gentle) {
  auto t0 = Clock::now();
  std::int64_t began = 0;
  std::uint64_t rev = 0;
  std::string error;
  Written w;
  bool stopping = false;
  for (int round = 0;; ++round) {
    {
      std::lock_guard lk(mu_);
      flushed_ = false;
    }
    began = now_ms();
    rev = cache_.revision();
    try {
      w = write(gentle, began);
      break;
    } catch (const Flushed&) {
      if (round < 4) continue;
      error = "the cache was flushed again and again while it was written";
    } catch (const Cancelled& e) {
      error = e.what();
      stopping = true;
    } catch (const std::exception& e) {
      error = e.what();
    }
    std::error_code ec;
    fs::remove(tmp_, ec);
    break;
  }
  auto took = std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - t0).count();
  {
    std::lock_guard lk(mu_);
    saving_ = false;
    last_end_ = Clock::now();
    if (error.empty()) {
      info_.last_ok = true;
      info_.last_error.clear();
      info_.last_save_ms = now_ms();
      info_.last_content_ms = have_file_ ? began : 0;
      info_.last_took_ms = took;
      info_.last_keys = w.keys;
      info_.last_bytes = w.bytes;
      ++info_.saves;
      saved_revision_ = rev;
    } else if (!stopping) {
      info_.last_ok = false;
      info_.last_error = error;
      ++info_.failures;
    }
  }
  if (error.empty())
    log::emit(log::Level::info, "cache", "cache snapshot written",
              {{"file", file_.string()}, {"keys", std::to_string(w.keys)}, {"bytes", std::to_string(w.bytes)}, {"took_ms", std::to_string(took)}});
  else
    log::emit(stopping ? log::Level::info : log::Level::error, "cache", "cache snapshot not written; the one before stays", {{"file", file_.string()}, {"error", error}});
  return error;
}

Snapshots::Written Snapshots::write(bool gentle, std::int64_t began) {
  auto dir = file_.parent_path();
  fs::create_directories(dir);
  // The broker's queues and streams are on the same disk: never fill it for this.
  if (auto free = fs::space(dir).available, need = cache_.used_memory() + (64u << 20); free < need)
    throw std::runtime_error(std::format("not enough space in {}: {} bytes are free, up to {} are needed", dir.string(), free, need));
  step("create");
  Fd fd(::open(tmp_.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600));
  if (fd.fd < 0) fail_io(errno, "create " + tmp_.string());

  std::unique_ptr<storage::CodedFile> coded;
  if (auto key = crypt_.key_for_new()) coded = storage::CodedFile::create(key.get(), tmp_.string());
  Writer out(fd.fd, tmp_.string(), gentle ? settings().max_mb_per_s : 0, cancel_, [this](const char* s) { step(s); }, std::move(coded));
  bool lfu = cache_.lfu();
  out.header(began, lfu);
  std::uint64_t keys = 0;
  std::vector<std::string> large;
  struct Walk {
    Cache& c;
    explicit Walk(Cache& x) : c(x) { c.walk_begin(); }
    ~Walk() { c.walk_end(); }
  } walk(cache_);

  // Between two steps the shard, or with one lock for all of them the whole cache, belongs to
  // the clients: the lock is held for a small part of the time.
  auto pause = [&] {
    if (cancel_.load(std::memory_order_relaxed)) throw Cancelled();
    if (gentle) std::this_thread::sleep_for(std::chrono::microseconds(50));
  };
  auto one = [&](const Item& it) -> std::size_t {
    if ((it.obj ? it.obj->mem() : it.value.size()) > kLarge) {
      large.emplace_back(it.key);
      return it.key.size();
    }
    auto before = out.buf().size();
    put_head(out.buf(), kKey, it);
    std::uint64_t at = 0;
    (void)put_part(out.buf(), it, at, std::numeric_limits<std::size_t>::max());
    ++keys;
    return out.buf().size() - before;
  };
  std::size_t copied = 0, values = 0;  // since the last pause
  auto in_parts = [&](const std::string& key) {
    for (int attempt = 0;; ++attempt) {
      auto max = attempt < 3 ? kLarge : std::numeric_limits<std::size_t>::max();  // the last time in one go
      const void* pin = nullptr;
      std::uint64_t at = 0;
      for (bool first = true;; first = false) {
        auto before = out.buf().size();
        auto r = cache_.walk_value(key, pin, [&](const Item& it) {
          if (first) put_head(out.buf(), kBegin, it);
          put(out.buf(), static_cast<std::uint8_t>(kPart));
          return put_part(out.buf(), it, at, max);
        });
        if (r == Cache::Part::done) put(out.buf(), static_cast<std::uint8_t>(kDone)), ++keys;
        if (!first && (r == Cache::Part::changed || r == Cache::Part::gone)) put(out.buf(), static_cast<std::uint8_t>(kVoid));
        copied += out.buf().size() - before;
        out.block_if_full();
        if (r == Cache::Part::more || copied >= kStepBytes || ++values >= kStepKeys) pause(), copied = values = 0;
        if (r == Cache::Part::more) continue;
        if (r == Cache::Part::changed) break;
        return;
      }
    }
  };
  auto drain_large = [&] {
    for (auto& k : large) in_parts(k);
    large.clear();
  };

  for (std::size_t shard = 0; cache_.walk(shard, kStepKeys, kStepBytes, one);) {
    out.block_if_full();
    drain_large();
    pause();
  }
  // Keys that were renamed to a place the walk had passed. While these are read, some may be
  // renamed again: a round finds most of what the one before it missed. Clients that never
  // stop renaming end it by the count; their keys have been read long before.
  std::uint64_t missed = 0;
  for (int round = 0; round < 1000; ++round) {
    auto names = cache_.walk_renamed(missed);
    if (names.empty()) break;
    for (auto& n : names) in_parts(n);
    pause();
  }
  if (missed)
    log::emit(log::Level::warn, "cache", "keys renamed while the snapshot was written may be missing in it", {{"keys", std::to_string(missed)}});
  out.end(keys);
  if (!commit()) throw Flushed();
  step("sync directory");
  sync_directory(dir);
  return {keys, out.bytes()};
}

bool Snapshots::commit() {
  step("rename");
  std::lock_guard lk(mu_);  // a flush comes before this, and is seen here, or after it, and removes the file
  if (flushed_) return false;
  if (::rename(tmp_.c_str(), file_.c_str()) != 0) fail_io(errno, "rename " + tmp_.string());
  have_file_ = true;
  return true;
}

// ---------------------------------------------------------------- loading
void Snapshots::load_in_background() {
  std::error_code ec;
  fs::remove(tmp_, ec);  // of a snapshot that a crash cut short
  fs::remove(old_, ec);
  {
    std::lock_guard lk(mu_);
    if (!have_file_ || stopped_) return cache_.set_loading(false);
    cache_.set_loading(true);
    want_load_ = true;
    info_.load_started_ms = now_ms();
    ensure_worker();
  }
  cv_.notify_all();
}

void Snapshots::load() {
  auto t0 = Clock::now();
  SnapshotInfo r;
  std::int64_t created = 0;
  std::string error;
  bool refused = false, stopping = false, as_new = true;
  try {
    Fd fd(::open(file_.c_str(), O_RDONLY | O_CLOEXEC));
    if (fd.fd < 0) fail_io(errno, "open");
    struct stat st{};
    if (::fstat(fd.fd, &st) != 0) fail_io(errno, "stat");
    (void)::posix_fadvise(fd.fd, 0, 0, POSIX_FADV_SEQUENTIAL);
    Reader in(fd.fd, static_cast<std::uint64_t>(st.st_size), crypt_, file_.string());
    as_new = in.as_new;
    {
      std::lock_guard lk(mu_);
      info_.load_total_bytes = in.size();
    }
    load_file([&](void* to, std::size_t n) { in.read(to, n); }, in.size(), r, created);
    (void)::posix_fadvise(fd.fd, 0, 0, POSIX_FADV_DONTNEED);  // it is not read again
  } catch (const Refused& e) {
    error = e.what();
    refused = true;
  } catch (const Cancelled& e) {
    error = e.what();
    stopping = true;
  } catch (const std::exception& e) {
    error = e.what();
  }
  auto took = std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - t0).count();
  auto aside = file_;
  aside += ".refused";
  if (refused) {
    std::lock_guard lk(mu_);
    std::error_code ec;
    fs::rename(file_, aside, ec);
    if (!ec) have_file_ = false;
  }
  if (!error.empty()) cache_.flush();  // no part of a file that is not good as a whole
  auto rev = cache_.revision();
  {
    std::lock_guard lk(mu_);
    if (stopping) incomplete_ = true;
    info_.load_error = error;
    if (error.empty()) {
      info_.loaded_keys = r.loaded_keys;
      info_.load_expired = r.load_expired;
      info_.load_left_out = r.load_left_out;
      info_.last_save_ms = info_.last_content_ms = created;
    }
    saved_revision_ = as_new ? rev : rev - 1;  // written again when it is due: encrypted, or with the current key
  }
  if (stopping) return;  // still "loading": nobody may take the empty cache for the real one
  cache_.set_loading(false);
  if (!error.empty()) {
    log::emit(log::Level::error, "cache", refused ? "the cache snapshot is damaged or of another version and was refused: the cache starts empty" : "the cache snapshot cannot be read: the cache starts empty",
              {{"file", (refused ? aside : file_).string()}, {"error", error}});
    return;
  }
  log::emit(r.load_left_out ? log::Level::warn : log::Level::info, "cache", r.load_left_out ? "cache snapshot loaded in part: the memory limit is reached" : "cache snapshot loaded",
            {{"file", file_.string()}, {"keys", std::to_string(r.loaded_keys)}, {"expired", std::to_string(r.load_expired)},
             {"left_out", std::to_string(r.load_left_out)}, {"age_s", std::to_string((now_ms() - created) / 1000)}, {"took_ms", std::to_string(took)}});
}

void Snapshots::load_file(const std::function<void(void*, std::size_t)>& read, std::uint64_t size, SnapshotInfo& r, std::int64_t& created) {
  FileHeader fh;
  if (size < sizeof fh) throw Refused("it is cut short");
  read(&fh, sizeof fh);
  if (std::memcmp(fh.magic, kMagic, sizeof kMagic) != 0) throw Refused("it does not begin like a snapshot");
  if (crc32c(0, &fh, offsetof(FileHeader, crc)) != fh.crc) throw Refused("its header does not match its checksum");
  if (fh.version != kVersion) throw Refused(std::format("it has format {}, this version reads {}", fh.version, kVersion));
  created = fh.created_ms;
  bool lfu = fh.flags & kLfu, full = false;
  std::uint64_t left = size - sizeof fh, number = 0, keys = 0;

  // The large value that is being put together.
  std::optional<Item> open;
  std::string open_key, value;
  std::unique_ptr<Obj> obj;
  auto keep = [&](const Item& it, std::unique_ptr<Obj> o) {
    ++keys;
    if (it.expire_at_ms && it.expire_at_ms <= now_ms()) return void(++r.load_expired);
    if (!full) {
      if (auto s = cache_.restore(it, std::move(o), lfu); s == Status::ok) return void(++r.loaded_keys);
      full = true;  // over the limit and the policy allows no eviction: nothing else fits either
    }
    ++r.load_left_out;
  };

  std::string body;
  for (bool ended = false; !ended; ++number) {
    step("load");
    if (cancel_.load(std::memory_order_relaxed)) throw Cancelled();
    BlockHeader h;
    if (left < sizeof h) throw Refused("it is cut short");
    read(&h, sizeof h);
    left -= sizeof h;
    auto damaged = [&](const char* why) { return Refused(std::format("block {} at byte {} {}", number, size - left - sizeof h, why)); };
    if (h.size > left) throw damaged("is damaged or cut short");  // before memory is taken for it
    body.resize_and_overwrite(h.size, [](char*, std::size_t n) { return n; });
    read(body.data(), body.size());
    if (block_crc(h, body) != h.crc) throw damaged("does not match its checksum");
    left -= h.size;
    if (h.number != number) throw damaged("is not in its place");
    std::string_view in(body);
    if (h.kind == kEnd) {
      std::uint64_t n = 0;
      if (!get(in, n) || !in.empty() || n != keys || open || left) throw damaged("does not fit the rest of the file");
      ended = true;
      continue;
    }
    auto bad = [&] { return damaged("has contents that make no sense"); };
    if (h.kind != kData) throw bad();
    while (!in.empty()) {
      std::uint8_t op = 0;
      (void)get(in, op);
      if (op == kKey || op == kBegin) {
        Item it;
        if (open || !get_head(in, it)) throw bad();
        std::unique_ptr<Obj> o(new_obj(it.type));
        if (op == kBegin) {
          open_key = it.key;
          value.clear();
          obj = std::move(o);
          it.key = open_key;
          open = it;
          continue;
        }
        if (o) {
          if (!get_part(in, value, o.get()) || !o->size()) throw bad();
        } else if (!get_bytes(in, it.value)) {
          throw bad();
        }
        keep(it, std::move(o));
      } else if (!open) {
        throw bad();
      } else if (op == kPart) {
        if (!get_part(in, value, obj.get())) throw bad();
      } else if (op == kDone || op == kVoid) {
        if (op == kDone) {
          if (obj && !obj->size()) throw bad();
          if (!obj) open->value = value;
          keep(*open, std::move(obj));
        }
        open.reset();
        obj.reset();
        if (value.capacity() > kBlock) value = {};
      } else {
        throw bad();
      }
    }
    if (body.capacity() > 8 * kBlock) body = {};
    std::lock_guard lk(mu_);
    info_.load_bytes = size - left;
    info_.loaded_keys = r.loaded_keys;
  }
}

}  // namespace rstratix::cache
