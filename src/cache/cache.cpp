#include "rstratix/cache/cache.hpp"

#include <malloc.h>

#include <algorithm>
#include <bit>
#include <cctype>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>

#include "rstratix/cache/slab.hpp"
#include "rstratix/cache/snapshot.hpp"
#include "rstratix/cache/types.hpp"
#include "rstratix/common/clock.hpp"

namespace rstratix::cache {

namespace {

// ---------------------------------------------------------------- entries
// [Hdr 12 B][expiry int64, only with kTTL][key][value]
struct Hdr {
  std::uint32_t vlen;
  std::uint16_t klen;
  std::uint8_t type;
  std::uint8_t flags;
  std::uint32_t access;  // LRU: seconds clock; LFU: (minutes << 8) | log counter
};
static_assert(sizeof(Hdr) == 12);
constexpr std::uint8_t kTTL = 1;
constexpr std::size_t kHdr = sizeof(Hdr);
constexpr std::size_t kMaxKey = 65535;
constexpr std::uint64_t kPtrMask = (std::uint64_t{1} << 48) - 1;
constexpr std::size_t kMinCap = 16;
constexpr std::uint8_t kLfuInit = 5;

inline Hdr* hdr(char* e) { return reinterpret_cast<Hdr*>(e); }
inline std::size_t data_off(const Hdr* h) { return kHdr + ((h->flags & kTTL) ? 8 : 0); }
inline std::string_view key_of(char* e) { return {e + data_off(hdr(e)), hdr(e)->klen}; }
inline std::string_view val_of(char* e) {
  auto* h = hdr(e);
  return {e + data_off(h) + h->klen, h->vlen};
}
inline char* val_ptr(char* e) { return e + data_off(hdr(e)) + hdr(e)->klen; }
inline std::int64_t exp_of(char* e) {
  std::int64_t x = 0;
  if (hdr(e)->flags & kTTL) std::memcpy(&x, e + kHdr, 8);
  return x;
}
inline void set_exp(char* e, std::int64_t x) { std::memcpy(e + kHdr, &x, 8); }
inline std::size_t entry_size(std::size_t klen, std::size_t vlen, bool ttl) { return kHdr + (ttl ? 8 : 0) + klen + vlen; }
constexpr std::uint8_t kSlab = 2;  // the entry lives in its shard's slab (else malloc)

// Entries up to 224 bytes come from their shard's slab (rstratix/cache/slab.hpp), so a slot
// freed by an eviction on one loop is reused by the shard's next insert from any loop.
using ShardSlab = Slab<4096, 224>;

// Allocates an entry block of at least n bytes; *slab says where it came from.
inline char* entry_alloc(ShardSlab& sl, std::size_t n, bool* slab) {
  if (n <= ShardSlab::kMax) {
    *slab = true;
    return sl.alloc(n);
  }
  *slab = false;
  auto* e = static_cast<char*>(std::malloc(n));
  if (!e) throw std::bad_alloc();
  return e;
}
inline void entry_release(char* e) {
  if (reinterpret_cast<Hdr*>(e)->flags & kSlab) ShardSlab::page_of(e)->owner->release(e);
  else std::free(e);
}
// What the cache counts for an entry: a slab block's share of its page, or the allocator's
// block size.
inline std::size_t usable(char* e) {
  if (reinterpret_cast<Hdr*>(e)->flags & kSlab) return ShardSlab::block_cost(e);
  return ::malloc_usable_size(e);
}
// Bytes the entry's block can hold (for rewriting or appending in place).
inline std::size_t capacity(char* e) {
  if (reinterpret_cast<Hdr*>(e)->flags & kSlab) return ShardSlab::block_size(e);
  return ::malloc_usable_size(e);
}
inline char* ptr_of(std::uint64_t slot) { return reinterpret_cast<char*>(static_cast<std::uintptr_t>(slot & kPtrMask)); }
inline std::size_t ver_stripe(std::uint64_t h) { return (h >> 20) & 63; }
inline std::uint64_t make_slot(char* e, std::uint64_t h) { return (static_cast<std::uint64_t>(reinterpret_cast<std::uintptr_t>(e)) & kPtrMask) | (h & ~kPtrMask); }
inline bool is_dead(char* e, std::int64_t now) { return (hdr(e)->flags & kTTL) && exp_of(e) <= now; }
// Collections: the value is a pointer to the object.
inline bool is_coll(char* e) { return hdr(e)->type != static_cast<std::uint8_t>(Type::string); }
inline Obj* obj_of(char* e) {
  Obj* o;
  std::memcpy(&o, val_ptr(e), sizeof o);
  return o;
}
inline std::size_t obj_mem(char* e) { return is_coll(e) ? obj_of(e)->mem() : 0; }
inline void free_entry(char* e) {
  if (is_coll(e)) delete obj_of(e);
  entry_release(e);
}
inline std::string_view ptr_bytes(Obj* const& o) { return {reinterpret_cast<const char*>(&o), sizeof o}; }

// New entry holding key and the concatenation of the value parts.
char* make_entry(ShardSlab& sl, std::string_view key, std::string_view v1, std::string_view v2, std::int64_t exp, Type t, std::uint32_t access) {
  bool ttl = exp != 0;
  bool slab;
  char* e = entry_alloc(sl, entry_size(key.size(), v1.size() + v2.size(), ttl), &slab);
  auto* h = hdr(e);
  h->vlen = static_cast<std::uint32_t>(v1.size() + v2.size());
  h->klen = static_cast<std::uint16_t>(key.size());
  h->type = static_cast<std::uint8_t>(t);
  h->flags = static_cast<std::uint8_t>((ttl ? kTTL : 0) | (slab ? kSlab : 0));
  h->access = access;
  if (ttl) set_exp(e, exp);
  char* p = e + data_off(h);
  std::memcpy(p, key.data(), key.size());
  if (!v1.empty()) std::memcpy(p + key.size(), v1.data(), v1.size());
  if (!v2.empty()) std::memcpy(p + key.size() + v1.size(), v2.data(), v2.size());
  return e;
}

inline std::uint64_t load64(const char* p) {
  std::uint64_t v;
  std::memcpy(&v, p, 8);
  return v;
}
__extension__ typedef unsigned __int128 u128;
inline std::uint64_t mix(std::uint64_t a, std::uint64_t b) {
  auto r = static_cast<u128>(a) * b;
  return static_cast<std::uint64_t>(r) ^ static_cast<std::uint64_t>(r >> 64);
}

// Where a walk meets a key: the bits that choose its slot, the lowest first.
inline std::uint64_t walk_place(std::uint64_t h) {
  auto x = static_cast<std::uint32_t>(h);
  x = (x >> 1 & 0x55555555u) | (x & 0x55555555u) << 1;
  x = (x >> 2 & 0x33333333u) | (x & 0x33333333u) << 2;
  x = (x >> 4 & 0x0F0F0F0Fu) | (x & 0x0F0F0F0Fu) << 4;
  return std::byteswap(x);
}
constexpr std::uint64_t kWalkEnd = std::uint64_t{1} << 32;

inline std::uint64_t next_rand(std::uint64_t& s) {  // xorshift64*
  s ^= s >> 12;
  s ^= s << 25;
  s ^= s >> 27;
  return s * 0x2545F4914F6CDD1DULL;
}

// Strict integer parse (Redis rules: optional '-', no '+', no spaces, no leading zeros).
bool parse_i64(std::string_view s, std::int64_t& out) {
  if (s.empty() || s.size() > 20) return false;
  if (s.size() > 1 && (s[0] == '0' || (s[0] == '-' && s[1] == '0'))) return false;
  auto r = std::from_chars(s.data(), s.data() + s.size(), out);
  return r.ec == std::errc() && r.ptr == s.data() + s.size() && !(s == "-");
}
bool parse_ld(std::string_view s, long double& out) {
  if (s.empty() || s.size() > 5000 || std::isspace(static_cast<unsigned char>(s[0])) || std::isspace(static_cast<unsigned char>(s.back())))
    return false;
  std::string tmp(s);
  char* end = nullptr;
  errno = 0;
  out = std::strtold(tmp.c_str(), &end);
  return end == tmp.c_str() + tmp.size() && errno != ERANGE && !std::isnan(out) && !std::isinf(out);
}
std::string format_ld(long double v) {
  char buf[5600];
  int n = std::snprintf(buf, sizeof buf, "%.17Lf", v);
  std::string s(buf, static_cast<std::size_t>(std::max(0, n)));
  if (s.find('.') != std::string::npos) {
    while (!s.empty() && s.back() == '0') s.pop_back();
    if (!s.empty() && s.back() == '.') s.pop_back();
  }
  if (s == "-0") s = "0";
  return s;
}

}  // namespace

// ---------------------------------------------------------------- shards
// Shard lock: critical sections are a few hundred nanoseconds, so contenders spin (with the
// CPU pause hint) instead of sleeping in the kernel, and yield only if the holder was
// descheduled. Much faster than a futex mutex for a hot key under many connections.
inline void cpu_relax() noexcept {
#if defined(__x86_64__) || defined(__i386__)
  __builtin_ia32_pause();
#elif defined(__aarch64__)
  asm volatile("yield" ::: "memory");
#endif
}
// MULTI/EXEC: while a thread runs a transaction it holds its shards' locks for the whole
// EXEC (Cache::txn_begin) and its own nested lock()/unlock() calls on them are no-ops.
// tl_txn is that thread's token (null outside a transaction: one TLS load per lock).
thread_local const void* tl_txn = nullptr;
thread_local char tl_txn_token;

// Waits for f and sets it.
inline void spin_acquire(std::atomic<bool>& f) noexcept {
  for (unsigned spins = 0;; ++spins) {
    if (!f.exchange(true, std::memory_order_acquire)) return;
    while (f.load(std::memory_order_relaxed)) {
      if (++spins < 4096) cpu_relax();
      else std::this_thread::yield(), spins = 0;
    }
  }
}

// Single mode: one recursive lock for the whole cache. The thread that holds it (through
// Cache::Hold) passes every further lock() with one comparison and a plain counter.
struct alignas(64) Cache::Gate {
  void lock() noexcept {
    if (mine()) return void(++depth_);
    spin_acquire(f_);
    owner_.store(&tl_txn_token, std::memory_order_relaxed);
    depth_ = 1;
  }
  bool try_lock() noexcept {
    if (mine()) return ++depth_, true;
    if (f_.load(std::memory_order_relaxed) || f_.exchange(true, std::memory_order_acquire)) return false;
    owner_.store(&tl_txn_token, std::memory_order_relaxed);
    depth_ = 1;
    return true;
  }
  void unlock() noexcept {
    if (--depth_) return;
    owner_.store(nullptr, std::memory_order_relaxed);
    f_.store(false, std::memory_order_release);
  }

 private:
  // Only this thread ever writes its own token here, so a stale value is never mistaken for it.
  bool mine() const noexcept { return owner_.load(std::memory_order_relaxed) == &tl_txn_token; }
  std::atomic<bool> f_{false};
  std::atomic<const void*> owner_{nullptr};
  unsigned depth_ = 0;  // under the lock
};

class SpinLock {
 public:
  void use(Cache::Gate* g) noexcept { gate_ = g; }  // before the cache is shared
  void lock() noexcept {
    if (gate_) return gate_->lock();
    if (tl_txn && owner_.load(std::memory_order_relaxed) == tl_txn) return;
    raw_lock();
  }
  bool try_lock() noexcept {
    if (gate_) return gate_->try_lock();
    if (tl_txn && owner_.load(std::memory_order_relaxed) == tl_txn) return true;
    return !f_.load(std::memory_order_relaxed) && !f_.exchange(true, std::memory_order_acquire);
  }
  void unlock() noexcept {
    if (gate_) return gate_->unlock();
    if (tl_txn && owner_.load(std::memory_order_relaxed) == tl_txn) return;
    f_.store(false, std::memory_order_release);
  }
  void txn_acquire(const void* tok) noexcept {
    if (gate_) return gate_->lock();
    raw_lock();
    owner_.store(tok, std::memory_order_relaxed);
  }
  void txn_release() noexcept {
    if (gate_) return gate_->unlock();
    owner_.store(nullptr, std::memory_order_relaxed);
    f_.store(false, std::memory_order_release);
  }

 private:
  std::atomic<bool> f_{false};
  std::atomic<const void*> owner_{nullptr};
  Cache::Gate* gate_ = nullptr;
  void raw_lock() noexcept { spin_acquire(f_); }
};
thread_local std::vector<std::size_t> tl_txn_shards;

struct Cache::Shard {
  alignas(64) SpinLock mu;
  std::uint64_t* slots = nullptr;
  std::size_t mask = 0;
  std::size_t size = 0, ttl = 0;
  std::int64_t bytes = 0, published = 0;
  std::uint64_t hits = 0, misses = 0, writes = 0, deletes = 0, expired = 0, evicted = 0;
  std::uint64_t rng = 0;
  std::size_t index = 0;
  // Snapshots: the walk has handed out the keys whose place (walk_place) is below walk_pos.
  // pin: a large value being copied in parts (a string's entry or a collection's object);
  // whoever changes or frees it clears this.
  std::uint64_t walk_pos = 0;
  const void* pin = nullptr;
  std::uint32_t tick = 0;  // LRU: logical clock of this shard (one step per access)
  std::size_t types[5] = {};  // keys per Type
  std::uint64_t ver[64] = {};  // WATCH: write counters striped by key hash
  ShardSlab slab;  // this shard's entry blocks (destroyed after ~Shard frees the entries)

  std::size_t cap() const { return mask + 1; }
  ~Shard() {
    if (!slots) return;
    for (std::size_t i = 0; i <= mask; ++i)
      if (slots[i]) free_entry(ptr_of(slots[i]));
    std::free(slots);
  }
};

namespace {

std::uint64_t* alloc_slots(std::size_t cap) {
  auto* p = static_cast<std::uint64_t*>(std::calloc(cap, sizeof(std::uint64_t)));
  if (!p) throw std::bad_alloc();
  return p;
}

}  // namespace

std::uint64_t Cache::hash(std::string_view s) {
  const char* p = s.data();
  std::size_t n = s.size();
  std::uint64_t seed = 0x243F6A8885A308D3ULL ^ (n * 0x9E3779B97F4A7C15ULL);
  while (n >= 16) {
    seed = mix(load64(p) ^ 0xA0761D6478BD642FULL, load64(p + 8) ^ seed);
    p += 16;
    n -= 16;
  }
  std::uint64_t a = 0, b = 0;
  if (n >= 8) {
    a = load64(p);
    b = load64(p + n - 8);
  } else if (n > 0) {
    std::memcpy(&a, p, n);  // little-endian tail, zero padded
    b = static_cast<std::uint64_t>(static_cast<unsigned char>(p[n - 1])) << 8 | n;
  }
  return mix(mix(a ^ 0xE7037ED1A0B428DBULL, b ^ seed) ^ 0x8EBC6AF09C88C6E3ULL, s.size() ^ 0x589965CC75374CC3ULL);
}

bool Cache::glob(std::string_view p, std::string_view s, bool nocase) {
  auto eq = [nocase](char a, char b) {
    return nocase ? std::tolower(static_cast<unsigned char>(a)) == std::tolower(static_cast<unsigned char>(b)) : a == b;
  };
  std::size_t pi = 0, si = 0, star_p = std::string_view::npos, star_s = 0;
  while (si < s.size()) {
    if (pi < p.size()) {
      char c = p[pi];
      if (c == '*') {
        while (pi < p.size() && p[pi] == '*') ++pi;
        if (pi == p.size()) return true;
        star_p = pi;
        star_s = si;
        continue;
      }
      if (c == '?') {
        ++pi, ++si;
        continue;
      }
      if (c == '[') {
        std::size_t j = pi + 1;
        bool neg = j < p.size() && p[j] == '^';
        if (neg) ++j;
        bool match = false;
        while (j < p.size() && p[j] != ']') {
          if (p[j] == '\\' && j + 1 < p.size()) {
            match |= eq(p[j + 1], s[si]);
            j += 2;
          } else if (j + 2 < p.size() && p[j + 1] == '-' && p[j + 2] != ']') {
            char lo = p[j], hi = p[j + 2];
            if (lo > hi) std::swap(lo, hi);
            char x = s[si];
            if (nocase) lo = static_cast<char>(std::tolower(lo)), hi = static_cast<char>(std::tolower(hi)), x = static_cast<char>(std::tolower(x));
            match |= x >= lo && x <= hi;
            j += 3;
          } else {
            match |= eq(p[j], s[si]);
            ++j;
          }
        }
        if (j < p.size()) {  // closed class
          if (match != neg) {
            pi = j + 1, ++si;
            continue;
          }
        } else if (eq('[', s[si])) {  // unterminated: a literal '['
          ++pi, ++si;
          continue;
        }
      } else {
        if (c == '\\' && pi + 1 < p.size()) c = p[++pi];
        if (eq(c, s[si])) {
          ++pi, ++si;
          continue;
        }
      }
    }
    if (star_p == std::string_view::npos) return false;
    pi = star_p;
    si = ++star_s;
  }
  while (pi < p.size() && p[pi] == '*') ++pi;
  return pi == p.size();
}

std::optional<Policy> parse_policy(std::string_view s) {
  std::string v(s);
  for (auto& c : v) c = c == '_' ? '-' : static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  if (v == "noeviction") return Policy::noeviction;
  if (v == "allkeys-lru") return Policy::allkeys_lru;
  if (v == "allkeys-lfu") return Policy::allkeys_lfu;
  if (v == "allkeys-random") return Policy::allkeys_random;
  if (v == "volatile-lru") return Policy::volatile_lru;
  if (v == "volatile-lfu") return Policy::volatile_lfu;
  if (v == "volatile-random") return Policy::volatile_random;
  if (v == "volatile-ttl") return Policy::volatile_ttl;
  return std::nullopt;
}
std::string_view policy_name(Policy p) {
  switch (p) {
    case Policy::noeviction: return "noeviction";
    case Policy::allkeys_lru: return "allkeys-lru";
    case Policy::allkeys_lfu: return "allkeys-lfu";
    case Policy::allkeys_random: return "allkeys-random";
    case Policy::volatile_lru: return "volatile-lru";
    case Policy::volatile_lfu: return "volatile-lfu";
    case Policy::volatile_random: return "volatile-random";
    case Policy::volatile_ttl: return "volatile-ttl";
  }
  return "?";
}
std::string_view status_message(Status s) {
  switch (s) {
    case Status::ok: return "OK";
    case Status::not_found: return "ERR no such key";
    case Status::not_set: return "not set";
    case Status::wrong_type: return "WRONGTYPE Operation against a key holding the wrong kind of value";
    case Status::not_integer: return "ERR value is not an integer or out of range";
    case Status::not_float: return "ERR value is not a valid float";
    case Status::overflow: return "ERR increment or decrement would overflow";
    case Status::oom: return "OOM command not allowed when used memory > 'maxmemory'";
    case Status::too_large: return "ERR string exceeds maximum allowed size";
  }
  return "ERR";
}

std::string_view type_name(Type t) {
  switch (t) {
    case Type::string: return "string";
    case Type::hash: return "hash";
    case Type::list: return "list";
    case Type::set: return "set";
    case Type::zset: return "zset";
  }
  return "none";
}

Cache::Cache(unsigned shards, bool single) : gate_(single ? new Gate : nullptr) {
  if (shards == 0 && single) shards = 16;
  if (shards == 0) {
    unsigned hw = std::max(1u, std::thread::hardware_concurrency());
    shards = std::max(64u, std::bit_ceil(hw * 8));
  }
  shards = std::bit_ceil(std::clamp(shards, 1u, 65536u));
  shard_bits_ = static_cast<unsigned>(std::countr_zero(shards));
  shards_.reserve(shards);
  std::uint64_t seed = static_cast<std::uint64_t>(std::chrono::steady_clock::now().time_since_epoch().count()) | 1;
  for (unsigned i = 0; i < shards; ++i) {
    auto s = std::make_unique<Shard>();
    s->slots = alloc_slots(kMinCap);
    s->mask = kMinCap - 1;
    s->rng = next_rand(seed) | 1;
    s->index = i;
    s->mu.use(gate_.get());
    s->bytes = static_cast<std::int64_t>(kMinCap * sizeof(std::uint64_t));
    s->published = s->bytes;
    used_ += s->bytes;
    shards_.push_back(std::move(s));
  }
  clock_s_ = static_cast<std::uint32_t>(now_ms() / 1000);
}

Cache::~Cache() { stop(); }

Cache::Hold::Hold(Cache& c) : c_(c) {
  if (c_.gate_) c_.gate_->lock();
}
Cache::Hold::~Hold() {
  if (c_.gate_) c_.gate_->unlock();
}

void Cache::configure(const Settings& s) {
  std::lock_guard lk(cfg_mu_);
  cfg_ = s;
  max_memory_ = s.max_memory;
  policy_ = static_cast<std::uint8_t>(s.policy);
  max_value_ = s.max_value ? s.max_value : std::numeric_limits<std::uint32_t>::max();
  samples_ = std::max(1u, s.samples);
  lfu_log_factor_ = s.lfu_log_factor;
  lfu_decay_min_ = s.lfu_decay_minutes;
  CompactLimits::max_entries = std::max(1u, s.compact_max_entries);
  CompactLimits::max_value = s.compact_max_value;
}
Settings Cache::settings() const {
  std::lock_guard lk(cfg_mu_);
  return cfg_;
}

void Cache::start() {
  if (worker_.joinable()) return;
  worker_ = std::jthread([this](std::stop_token st) {
    while (!st.stop_requested()) {
      active_expire_cycle();
      std::uint32_t ms;
      {
        std::lock_guard lk(cfg_mu_);
        ms = std::max(10u, cfg_.expiry_interval_ms);
      }
      std::unique_lock lk(wmu_);
      wcv_.wait_for(lk, st, std::chrono::milliseconds(ms), [] { return false; });
    }
  });
}
void Cache::stop() {
  if (!worker_.joinable()) return;
  worker_.request_stop();
  wcv_.notify_all();
  worker_.join();
}

Cache::Shard& Cache::shard_of(std::uint64_t h) { return *shards_[(h >> 32) & ((std::uint64_t{1} << shard_bits_) - 1)]; }

void Cache::account(Shard& s, std::int64_t delta) {
  s.bytes += delta;
  auto diff = s.bytes - s.published;
  if (diff >= 16384 || diff <= -16384) {
    used_.fetch_add(diff, std::memory_order_relaxed);
    s.published = s.bytes;
  }
}

bool Cache::over_limit() const {
  auto max = max_memory_.load(std::memory_order_relaxed);
  return max && used_.load(std::memory_order_relaxed) > static_cast<std::int64_t>(max);
}

namespace {

// All helpers below require the shard lock.
constexpr std::size_t npos = static_cast<std::size_t>(-1);

std::size_t find_slot(Cache::Shard& s, std::string_view key, std::uint64_t h) {
  std::size_t i = h & s.mask;
  std::uint64_t tag = h & ~kPtrMask;
  for (;;) {
    auto v = s.slots[i];
    if (!v) return npos;
    if ((v & ~kPtrMask) == tag) {
      char* e = ptr_of(v);
      if (hdr(e)->klen == key.size() && std::memcmp(e + data_off(hdr(e)), key.data(), key.size()) == 0) return i;
    }
    i = (i + 1) & s.mask;
  }
}

void rehash(Cache::Shard& s, std::size_t cap) {
  auto* old = s.slots;
  std::size_t old_cap = s.cap();
  auto* n = alloc_slots(cap);
  std::size_t mask = cap - 1;
  for (std::size_t i = 0; i < old_cap; ++i) {
    auto v = old[i];
    if (!v) continue;
    auto h = Cache::hash(key_of(ptr_of(v)));
    std::size_t j = h & mask;
    while (n[j]) j = (j + 1) & mask;
    n[j] = v;
  }
  std::free(old);
  s.slots = n;
  s.mask = mask;
}

}  // namespace

static inline void unpin(Cache::Shard& s, const void* value) {
  if (s.pin == value) s.pin = nullptr;
}

// Removes slot i (frees the entry, keeps probe chains intact by backward shifting).
// keep_obj: the collection object moves to another entry (RENAME) and is not destroyed.
static void remove_at(Cache& c, Cache::Shard& s, std::size_t i, void (*acct)(Cache&, Cache::Shard&, std::int64_t), bool keep_obj = false) {
  char* e = ptr_of(s.slots[i]);
  if (hdr(e)->flags & kTTL) --s.ttl;
  --s.types[hdr(e)->type];
  ++s.ver[ver_stripe(Cache::hash(key_of(e)))];
  acct(c, s, -static_cast<std::int64_t>(usable(e) + obj_mem(e)));
  if (s.pin) unpin(s, is_coll(e) ? static_cast<const void*>(obj_of(e)) : e);
  if (keep_obj) entry_release(e);
  else free_entry(e);
  --s.size;
  s.slots[i] = 0;
  std::size_t j = i;
  for (;;) {
    j = (j + 1) & s.mask;
    auto v = s.slots[j];
    if (!v) break;
    std::size_t k = Cache::hash(key_of(ptr_of(v))) & s.mask;
    bool stays = i <= j ? (i < k && k <= j) : (i < k || k <= j);
    if (stays) continue;
    s.slots[i] = v;
    s.slots[j] = 0;
    i = j;
  }
}

// friend-free access to account(): a static trampoline
struct CacheAccess {
  static void acct(Cache& c, Cache::Shard& s, std::int64_t d) { c.account(s, d); }
};

#define RSX_ACCT CacheAccess::acct

namespace {

std::size_t insert_new(Cache& c, Cache::Shard& s, char* e, std::uint64_t h) {
  if ((s.size + 1) * 5 > s.cap() * 4) {
    std::size_t old = s.cap();
    rehash(s, old * 2);
    RSX_ACCT(c, s, static_cast<std::int64_t>((s.cap() - old) * sizeof(std::uint64_t)));
  }
  std::size_t i = h & s.mask;
  while (s.slots[i]) i = (i + 1) & s.mask;
  s.slots[i] = make_slot(e, h);
  ++s.size;
  if (hdr(e)->flags & kTTL) ++s.ttl;
  ++s.types[hdr(e)->type];
  ++s.ver[ver_stripe(h)];
  RSX_ACCT(c, s, static_cast<std::int64_t>(usable(e)));
  return i;
}

// Replaces the entry in slot i by `e` (same key), freeing the old one.
void replace_at(Cache& c, Cache::Shard& s, std::size_t i, char* e) {
  char* old = ptr_of(s.slots[i]);
  unpin(s, old);
  if (hdr(old)->flags & kTTL) --s.ttl;
  if (hdr(e)->flags & kTTL) ++s.ttl;
  RSX_ACCT(c, s, static_cast<std::int64_t>(usable(e)) - static_cast<std::int64_t>(usable(old)));
  ++s.ver[ver_stripe(Cache::hash(key_of(e)))];
  s.slots[i] = (s.slots[i] & ~kPtrMask) | (static_cast<std::uint64_t>(reinterpret_cast<std::uintptr_t>(e)) & kPtrMask);
  entry_release(old);
}

}  // namespace

// ---------------------------------------------------------------- access bookkeeping
namespace {

inline std::uint32_t lfu_now_minutes(std::uint32_t clock_s) { return (clock_s / 60) & 0xFFFF; }

std::uint8_t lfu_decayed(std::uint32_t access, std::uint32_t clock_s, std::uint32_t decay_min) {
  std::uint8_t counter = access & 0xFF;
  if (!decay_min) return counter;
  std::uint32_t ldt = access >> 8, now = lfu_now_minutes(clock_s);
  std::uint32_t elapsed = now >= ldt ? now - ldt : 65536 - ldt + now;
  std::uint32_t periods = elapsed / decay_min;
  return periods >= counter ? 0 : static_cast<std::uint8_t>(counter - periods);
}

bool is_lfu(Policy p) { return p == Policy::allkeys_lfu || p == Policy::volatile_lfu; }
bool is_volatile(Policy p) {
  return p == Policy::volatile_lru || p == Policy::volatile_lfu || p == Policy::volatile_random || p == Policy::volatile_ttl;
}

}  // namespace

// Initial access stamp for a new key. LRU stamps are the shard's logical clock: eviction
// compares keys of one shard, so recency is exact (not rounded to seconds).
static std::uint32_t initial_access(Policy p, std::uint32_t clock_s, std::uint32_t& tick) {
  return is_lfu(p) ? (lfu_now_minutes(clock_s) << 8) | kLfuInit : ++tick;
}

// Records an access (LRU stamp or probabilistic LFU increment).
static void touch_entry(char* e, Policy p, std::uint32_t clock_s, std::uint32_t log_factor, std::uint32_t decay_min, std::uint64_t& rng,
                        std::uint32_t& tick) {
  auto* h = hdr(e);
  if (!is_lfu(p)) {
    h->access = ++tick;
    return;
  }
  std::uint8_t c = lfu_decayed(h->access, clock_s, decay_min);
  if (c < 255) {
    double r = static_cast<double>(next_rand(rng) >> 11) * 0x1.0p-53;
    double base = c > kLfuInit ? c - kLfuInit : 0;
    if (r < 1.0 / (base * log_factor + 1)) ++c;
  }
  h->access = (lfu_now_minutes(clock_s) << 8) | c;
}

// ---------------------------------------------------------------- eviction
bool Cache::evict_one(Shard& s) {
  auto pol = static_cast<Policy>(policy_.load(std::memory_order_relaxed));
  bool vol = is_volatile(pol);
  if (!s.size || (vol && !s.ttl)) return false;
  auto now_s = lru_now();
  auto decay = lfu_decay_min_.load(std::memory_order_relaxed);
  std::uint32_t want = samples_.load(std::memory_order_relaxed);
  std::size_t best = npos;
  double best_score = -1;
  std::uint32_t got = 0;
  // Random starts, scanning forward to occupied slots (bounded).
  for (std::uint32_t attempt = 0; got < want && attempt < want * 8; ++attempt) {
    std::size_t i = next_rand(s.rng) & s.mask;
    for (std::size_t step = 0; step < 32 && got < want; ++step, i = (i + 1) & s.mask) {
      auto v = s.slots[i];
      if (!v) continue;
      char* e = ptr_of(v);
      if (vol && !(hdr(e)->flags & kTTL)) continue;
      ++got;
      double score;
      switch (pol) {
        case Policy::allkeys_lfu:
        case Policy::volatile_lfu: score = 255.0 - lfu_decayed(hdr(e)->access, now_s, decay); break;
        case Policy::volatile_ttl: score = -static_cast<double>(exp_of(e)); break;
        case Policy::allkeys_random:
        case Policy::volatile_random: score = 1; break;
        default: score = static_cast<double>(static_cast<std::uint32_t>(s.tick - hdr(e)->access));
      }
      if (best == npos || score > best_score) best = i, best_score = score;
      if (pol == Policy::allkeys_random || pol == Policy::volatile_random) goto done;
    }
  }
done:
  if (best == npos) return false;
  remove_at(*this, s, best, RSX_ACCT);
  ++s.evicted;
  return true;
}

// Evicts until under the limit. Returns false only when a full pass over the shards found
// nothing to evict (or the policy is noeviction): writes are then refused. Other loops keep
// writing meanwhile, so the cache can be back over the limit by the time this returns; that
// is not a reason to refuse a write while eviction is still making progress.
bool Cache::evict_until_ok(std::size_t from) {
  if (static_cast<Policy>(policy_.load(std::memory_order_relaxed)) == Policy::noeviction) return false;
  std::size_t n = shards_.size();
  // The writer's own shard first: the block freed there is reused by this very write (same
  // shard, usually the same size class), so freed slots do not pile up in other shards'
  // pages. Then the others, from a rotating start.
  std::size_t start = (from + evict_rr_.fetch_add(1, std::memory_order_relaxed)) % n;
  std::size_t idle = 0;  // consecutive shards with nothing to evict
  for (std::size_t k = 0; over_limit() && idle < n + 1; ++k) {
    auto& s = *shards_[k == 0 ? from : (start + k) % n];
    // inside a transaction this thread already holds some shards: never wait for another
    // (lock order), just skip a busy one
    std::unique_lock lk(s.mu, std::defer_lock);
    if (tl_txn) {
      if (!lk.try_lock()) {
        ++idle;
        continue;
      }
    } else {
      lk.lock();
    }
    bool any = false;
    for (int j = 0; j < 16 && over_limit(); ++j) {
      if (!evict_one(s)) break;
      any = true;
      // publish at once so over_limit() sees the freed memory
      used_.fetch_add(s.bytes - s.published, std::memory_order_relaxed);
      s.published = s.bytes;
    }
    idle = any ? 0 : idle + 1;
  }
  return idle < n + 1;
}

// Writes that may add memory call this first (as Redis does before a command): evicts
// when over the limit; OOM when nothing more can be evicted and it is still over.
#define RSX_MAKE_ROOM(h)                                    \
  do {                                                      \
    if (over_limit()) {                                     \
      if (!evict_until_ok(((h) >> 32) & (shards_.size() - 1)) && over_limit()) { \
        oom_rejections_.fetch_add(1, std::memory_order_relaxed); \
        return Status::oom;                                 \
      }                                                     \
    }                                                       \
  } while (0)

// Looks the key up; an expired key is removed (lazy expiry) and reported missing.
#define RSX_LOOKUP(s, key, h, now)                          \
  [&]() -> std::size_t {                                    \
    auto i_ = find_slot(s, key, h);                         \
    if (i_ != npos && is_dead(ptr_of(s.slots[i_]), now)) {  \
      remove_at(*this, s, i_, RSX_ACCT);                    \
      ++s.expired;                                          \
      return npos;                                          \
    }                                                       \
    return i_;                                              \
  }()

#define RSX_TOUCH(e)                                                                                                           \
  touch_entry(e, static_cast<Policy>(policy_.load(std::memory_order_relaxed)), lru_now(), lfu_log_factor_.load(std::memory_order_relaxed), \
              lfu_decay_min_.load(std::memory_order_relaxed), s.rng, s.tick)

#define RSX_NEW_ACCESS initial_access(static_cast<Policy>(policy_.load(std::memory_order_relaxed)), lru_now(), s.tick)

// ---------------------------------------------------------------- strings
bool Cache::get(std::string_view key, FnRef<void(std::string_view)> out) {
  auto h = hash(key);
  auto& s = shard_of(h);
  std::lock_guard lk(s.mu);
  auto i = find_slot(s, key, h);
  if (i != npos) {
    char* e = ptr_of(s.slots[i]);
    if ((hdr(e)->flags & kTTL) && exp_of(e) <= now_ms()) {
      remove_at(*this, s, i, RSX_ACCT);
      ++s.expired;
      i = npos;
    } else if (hdr(e)->type != static_cast<std::uint8_t>(Type::string)) {
      ++s.hits;
      return false;
    } else {
      ++s.hits;
      RSX_TOUCH(e);
      out(val_of(e));
      return true;
    }
  }
  ++s.misses;
  return false;
}

// Writes value (and expiry) for key into slot i (existing) or a new slot. Shard locked.
static void store(Cache& c, Cache::Shard& s, std::size_t i, std::string_view key, std::uint64_t h, std::string_view v1, std::string_view v2,
                  std::int64_t exp, std::uint32_t new_access) {
  bool ttl = exp != 0;
  std::size_t need = entry_size(key.size(), v1.size() + v2.size(), ttl);
  if (i != npos && is_coll(ptr_of(s.slots[i]))) {  // a string replaces a collection
    remove_at(c, s, i, RSX_ACCT);
    i = npos;
  }
  if (i != npos) {
    char* e = ptr_of(s.slots[i]);
    std::size_t have = capacity(e);
    if (have >= need && have <= need * 2 + 64) {  // rewrite in place
      unpin(s, e);
      auto* hd = hdr(e);
      bool had = hd->flags & kTTL;
      if (had != ttl) {
        std::memmove(e + kHdr + (ttl ? 8 : 0), e + kHdr + (had ? 8 : 0), hd->klen);
        hd->flags = static_cast<std::uint8_t>(ttl ? (hd->flags | kTTL) : (hd->flags & ~kTTL));
        if (ttl) ++s.ttl;
        else --s.ttl;
      }
      if (ttl) set_exp(e, exp);
      ++s.ver[ver_stripe(h)];
      hd->type = static_cast<std::uint8_t>(Type::string);
      hd->vlen = static_cast<std::uint32_t>(v1.size() + v2.size());
      char* p = val_ptr(e);
      // v1 may be the entry's own value (append in place): memmove
      if (!v1.empty() && v1.data() != p) std::memmove(p, v1.data(), v1.size());
      if (!v2.empty()) std::memcpy(p + v1.size(), v2.data(), v2.size());
      return;
    }
    char* n = make_entry(s.slab, key, v1, v2, exp, Type::string, hdr(e)->access);
    replace_at(c, s, i, n);
    return;
  }
  insert_new(c, s, make_entry(s.slab, key, v1, v2, exp, Type::string, new_access), h);
}

Status Cache::set(std::string_view key, std::string_view value, const SetOptions& o, FnRef<void(std::string_view)>* old, bool* had_old) {
  if (key.size() > kMaxKey || value.size() > max_value_.load(std::memory_order_relaxed)) return Status::too_large;
  auto h = hash(key);
  RSX_MAKE_ROOM(h);
  auto& s = shard_of(h);
  auto now = now_ms();
  std::lock_guard lk(s.mu);
  auto i = RSX_LOOKUP(s, key, h, now);
  if (had_old) *had_old = false;
  if (i != npos && old) {
    char* e = ptr_of(s.slots[i]);
    if (hdr(e)->type != static_cast<std::uint8_t>(Type::string)) return Status::wrong_type;
    (*old)(val_of(e));
    if (had_old) *had_old = true;
  }
  if ((o.nx && i != npos) || (o.xx && i == npos)) return Status::not_set;
  std::int64_t exp = o.expire_at_ms;
  if (!exp && o.keep_ttl && i != npos) exp = exp_of(ptr_of(s.slots[i]));
  ++s.writes;
  if (exp && exp <= now) {  // already expired: the key is gone
    if (i != npos) remove_at(*this, s, i, RSX_ACCT), ++s.expired;
    return Status::ok;
  }
  store(*this, s, i, key, h, value, {}, exp, RSX_NEW_ACCESS);
  return Status::ok;
}

Status Cache::incr_by(std::string_view key, std::int64_t delta, std::int64_t& result) {
  auto h = hash(key);
  if (key.size() > kMaxKey) return Status::too_large;
  RSX_MAKE_ROOM(h);
  auto& s = shard_of(h);
  std::lock_guard lk(s.mu);
  auto i = RSX_LOOKUP(s, key, h, now_ms());
  std::int64_t cur = 0, exp = 0;
  if (i != npos) {
    char* e = ptr_of(s.slots[i]);
    if (hdr(e)->type != static_cast<std::uint8_t>(Type::string)) return Status::wrong_type;
    if (!parse_i64(val_of(e), cur)) return Status::not_integer;
    exp = exp_of(e);
    RSX_TOUCH(e);
  }
  if ((delta > 0 && cur > std::numeric_limits<std::int64_t>::max() - delta) ||
      (delta < 0 && cur < std::numeric_limits<std::int64_t>::min() - delta))
    return Status::overflow;
  result = cur + delta;
  char buf[24];
  auto r = std::to_chars(buf, buf + sizeof buf, result);
  ++s.writes;
  store(*this, s, i, key, h, std::string_view(buf, static_cast<std::size_t>(r.ptr - buf)), {}, exp, RSX_NEW_ACCESS);
  return Status::ok;
}

Status Cache::incr_by_float(std::string_view key, long double delta, std::string& result) {
  auto h = hash(key);
  if (key.size() > kMaxKey) return Status::too_large;
  RSX_MAKE_ROOM(h);
  auto& s = shard_of(h);
  std::lock_guard lk(s.mu);
  auto i = RSX_LOOKUP(s, key, h, now_ms());
  long double cur = 0;
  std::int64_t exp = 0;
  if (i != npos) {
    char* e = ptr_of(s.slots[i]);
    if (hdr(e)->type != static_cast<std::uint8_t>(Type::string)) return Status::wrong_type;
    if (!parse_ld(val_of(e), cur)) return Status::not_float;
    exp = exp_of(e);
  }
  long double v = cur + delta;
  if (std::isnan(v) || std::isinf(v)) return Status::not_float;
  result = format_ld(v);
  ++s.writes;
  store(*this, s, i, key, h, result, {}, exp, RSX_NEW_ACCESS);
  return Status::ok;
}

Status Cache::append(std::string_view key, std::string_view value, std::size_t& new_len) {
  auto h = hash(key);
  if (key.size() > kMaxKey) return Status::too_large;
  RSX_MAKE_ROOM(h);
  auto& s = shard_of(h);
  std::lock_guard lk(s.mu);
  auto i = RSX_LOOKUP(s, key, h, now_ms());
  if (i == npos) {
    if (value.size() > max_value_.load(std::memory_order_relaxed)) return Status::too_large;
    store(*this, s, i, key, h, value, {}, 0, RSX_NEW_ACCESS);
    new_len = value.size();
    ++s.writes;
    return Status::ok;
  }
  char* e = ptr_of(s.slots[i]);
  if (hdr(e)->type != static_cast<std::uint8_t>(Type::string)) return Status::wrong_type;
  if (hdr(e)->vlen + value.size() > max_value_.load(std::memory_order_relaxed)) return Status::too_large;
  new_len = hdr(e)->vlen + value.size();
  std::size_t need = entry_size(key.size(), new_len, hdr(e)->flags & kTTL);
  if (capacity(e) >= need) {  // room in the block: append in place
    unpin(s, e);
    std::memcpy(val_ptr(e) + hdr(e)->vlen, value.data(), value.size());
    ++s.ver[ver_stripe(h)];
    hdr(e)->vlen = static_cast<std::uint32_t>(new_len);
  } else {
    // grow geometrically so repeated APPENDs stay amortized O(1)
    std::size_t cap = std::max(need, capacity(e) + capacity(e) / 2);
    bool slab;
    char* n = entry_alloc(s.slab, cap, &slab);
    std::size_t old_size = entry_size(key.size(), hdr(e)->vlen, hdr(e)->flags & kTTL);
    std::memcpy(n, e, old_size);
    std::memcpy(n + old_size, value.data(), value.size());
    hdr(n)->vlen = static_cast<std::uint32_t>(new_len);
    hdr(n)->flags = static_cast<std::uint8_t>((hdr(n)->flags & ~kSlab) | (slab ? kSlab : 0));
    replace_at(*this, s, i, n);
  }
  ++s.writes;
  return Status::ok;
}

Status Cache::strlen(std::string_view key, std::size_t& len) {
  auto h = hash(key);
  auto& s = shard_of(h);
  std::lock_guard lk(s.mu);
  auto i = RSX_LOOKUP(s, key, h, now_ms());
  len = 0;
  if (i == npos) return Status::ok;
  char* e = ptr_of(s.slots[i]);
  if (hdr(e)->type != static_cast<std::uint8_t>(Type::string)) return Status::wrong_type;
  len = hdr(e)->vlen;
  return Status::ok;
}

Status Cache::getrange(std::string_view key, std::int64_t start, std::int64_t end, FnRef<void(std::string_view)> out) {
  auto h = hash(key);
  auto& s = shard_of(h);
  std::lock_guard lk(s.mu);
  auto i = RSX_LOOKUP(s, key, h, now_ms());
  if (i == npos) {
    out({});
    return Status::ok;
  }
  char* e = ptr_of(s.slots[i]);
  if (hdr(e)->type != static_cast<std::uint8_t>(Type::string)) return Status::wrong_type;
  auto v = val_of(e);
  auto n = static_cast<std::int64_t>(v.size());
  if (start < 0) start = std::max<std::int64_t>(0, n + start);
  if (end < 0) end = n + end;
  if (end >= n) end = n - 1;
  if (n == 0 || start > end || start >= n) {
    out({});
    return Status::ok;
  }
  out(v.substr(static_cast<std::size_t>(start), static_cast<std::size_t>(end - start + 1)));
  return Status::ok;
}

Status Cache::setrange(std::string_view key, std::size_t offset, std::string_view value, std::size_t& new_len) {
  auto h = hash(key);
  if (key.size() > kMaxKey || offset + value.size() > max_value_.load(std::memory_order_relaxed)) return Status::too_large;
  RSX_MAKE_ROOM(h);
  auto& s = shard_of(h);
  std::lock_guard lk(s.mu);
  auto i = RSX_LOOKUP(s, key, h, now_ms());
  std::string cur;
  std::int64_t exp = 0;
  if (i != npos) {
    char* e = ptr_of(s.slots[i]);
    if (hdr(e)->type != static_cast<std::uint8_t>(Type::string)) return Status::wrong_type;
    cur = val_of(e);
    exp = exp_of(e);
  }
  if (value.empty()) {  // no change; the length is reported
    new_len = cur.size();
    return Status::ok;
  }
  if (cur.size() < offset + value.size()) cur.resize(offset + value.size(), '\0');
  std::memcpy(cur.data() + offset, value.data(), value.size());
  new_len = cur.size();
  ++s.writes;
  store(*this, s, i, key, h, cur, {}, exp, RSX_NEW_ACCESS);
  return Status::ok;
}

bool Cache::getdel(std::string_view key, FnRef<void(std::string_view)> out) {
  auto h = hash(key);
  auto& s = shard_of(h);
  std::lock_guard lk(s.mu);
  auto i = RSX_LOOKUP(s, key, h, now_ms());
  if (i == npos) {
    ++s.misses;
    return false;
  }
  char* e = ptr_of(s.slots[i]);
  if (hdr(e)->type != static_cast<std::uint8_t>(Type::string)) return false;
  out(val_of(e));
  remove_at(*this, s, i, RSX_ACCT);
  ++s.hits, ++s.deletes;
  return true;
}

bool Cache::getex(std::string_view key, std::optional<std::int64_t> expire_at_ms, bool persist_key, FnRef<void(std::string_view)> out) {
  auto h = hash(key);
  auto& s = shard_of(h);
  std::lock_guard lk(s.mu);
  auto now = now_ms();
  auto i = RSX_LOOKUP(s, key, h, now);
  if (i == npos) {
    ++s.misses;
    return false;
  }
  char* e = ptr_of(s.slots[i]);
  if (hdr(e)->type != static_cast<std::uint8_t>(Type::string)) return false;
  ++s.hits;
  RSX_TOUCH(e);
  out(val_of(e));
  if (expire_at_ms) {
    if (*expire_at_ms <= now) {
      remove_at(*this, s, i, RSX_ACCT);
      ++s.expired;
    } else if (hdr(e)->flags & kTTL) {
      set_exp(e, *expire_at_ms);
      ++s.ver[ver_stripe(h)];
    } else {
      replace_at(*this, s, i, make_entry(s.slab, key_of(e), val_of(e), {}, *expire_at_ms, Type::string, hdr(e)->access));
    }
  } else if (persist_key && (hdr(e)->flags & kTTL)) {
    replace_at(*this, s, i, make_entry(s.slab, key_of(e), val_of(e), {}, 0, Type::string, hdr(e)->access));
  }
  return true;
}

// ---------------------------------------------------------------- keys
bool Cache::del(std::string_view key) {
  auto h = hash(key);
  auto& s = shard_of(h);
  std::lock_guard lk(s.mu);
  auto i = RSX_LOOKUP(s, key, h, now_ms());
  if (i == npos) return false;
  remove_at(*this, s, i, RSX_ACCT);
  ++s.deletes;
  return true;
}

bool Cache::exists(std::string_view key) {
  auto h = hash(key);
  auto& s = shard_of(h);
  std::lock_guard lk(s.mu);
  return RSX_LOOKUP(s, key, h, now_ms()) != npos;
}

bool Cache::touch(std::string_view key) {
  auto h = hash(key);
  auto& s = shard_of(h);
  std::lock_guard lk(s.mu);
  auto i = RSX_LOOKUP(s, key, h, now_ms());
  if (i == npos) return false;
  RSX_TOUCH(ptr_of(s.slots[i]));
  return true;
}

std::optional<Type> Cache::type(std::string_view key) {
  auto h = hash(key);
  auto& s = shard_of(h);
  std::lock_guard lk(s.mu);
  auto i = RSX_LOOKUP(s, key, h, now_ms());
  if (i == npos) return std::nullopt;
  return static_cast<Type>(hdr(ptr_of(s.slots[i]))->type);
}

bool Cache::expire(std::string_view key, std::int64_t at, ExpireCond c) {
  auto h = hash(key);
  auto& s = shard_of(h);
  std::lock_guard lk(s.mu);
  auto now = now_ms();
  auto i = RSX_LOOKUP(s, key, h, now);
  if (i == npos) return false;
  char* e = ptr_of(s.slots[i]);
  std::int64_t cur = exp_of(e);  // 0 = none (infinite)
  switch (c) {
    case ExpireCond::nx: if (cur) return false; break;
    case ExpireCond::xx: if (!cur) return false; break;
    case ExpireCond::gt: if (!cur || at <= cur) return false; break;
    case ExpireCond::lt: if (cur && at >= cur) return false; break;
    case ExpireCond::always: break;
  }
  if (at <= now) {
    remove_at(*this, s, i, RSX_ACCT);
    ++s.deletes;
    return true;
  }
  if (cur) set_exp(e, at), ++s.ver[ver_stripe(h)];
  else replace_at(*this, s, i, make_entry(s.slab, key_of(e), val_of(e), {}, at, static_cast<Type>(hdr(e)->type), hdr(e)->access));
  return true;
}

bool Cache::persist(std::string_view key) {
  auto h = hash(key);
  auto& s = shard_of(h);
  std::lock_guard lk(s.mu);
  auto i = RSX_LOOKUP(s, key, h, now_ms());
  if (i == npos) return false;
  char* e = ptr_of(s.slots[i]);
  if (!(hdr(e)->flags & kTTL)) return false;
  replace_at(*this, s, i, make_entry(s.slab, key_of(e), val_of(e), {}, 0, static_cast<Type>(hdr(e)->type), hdr(e)->access));
  return true;
}

std::int64_t Cache::pttl(std::string_view key) {
  auto h = hash(key);
  auto& s = shard_of(h);
  std::lock_guard lk(s.mu);
  auto now = now_ms();
  auto i = RSX_LOOKUP(s, key, h, now);
  if (i == npos) return -2;
  auto x = exp_of(ptr_of(s.slots[i]));
  return x ? std::max<std::int64_t>(0, x - now) : -1;
}

std::int64_t Cache::expire_time(std::string_view key) {
  auto h = hash(key);
  auto& s = shard_of(h);
  std::lock_guard lk(s.mu);
  auto i = RSX_LOOKUP(s, key, h, now_ms());
  if (i == npos) return -2;
  auto x = exp_of(ptr_of(s.slots[i]));
  return x ? x : -1;
}

Status Cache::mset(const std::vector<std::pair<std::string_view, std::string_view>>& kv, bool nx, bool& done) {
  done = false;
  std::vector<std::uint64_t> hs;
  hs.reserve(kv.size());
  for (auto& [k, v] : kv) {
    if (k.size() > kMaxKey || v.size() > max_value_.load(std::memory_order_relaxed)) return Status::too_large;
    hs.push_back(hash(k));
  }
  if (!kv.empty()) RSX_MAKE_ROOM(hs[0]);
  std::vector<std::size_t> idx;
  for (auto h : hs) idx.push_back((h >> 32) & (shards_.size() - 1));
  auto order = idx;
  std::sort(order.begin(), order.end());
  order.erase(std::unique(order.begin(), order.end()), order.end());
  std::vector<std::unique_lock<SpinLock>> locks;
  locks.reserve(order.size());
  for (auto i : order) locks.emplace_back(shards_[i]->mu);
  auto now = now_ms();
  if (nx)
    for (std::size_t k = 0; k < kv.size(); ++k) {
      auto& s = *shards_[idx[k]];
      if (RSX_LOOKUP(s, kv[k].first, hs[k], now) != npos) return Status::ok;
    }
  for (std::size_t k = 0; k < kv.size(); ++k) {
    auto& s = *shards_[idx[k]];
    auto i = RSX_LOOKUP(s, kv[k].first, hs[k], now);
    ++s.writes;
    store(*this, s, i, kv[k].first, hs[k], kv[k].second, {}, 0, RSX_NEW_ACCESS);
  }
  done = true;
  return Status::ok;
}

std::optional<std::string> Cache::random_key() {
  std::uint64_t r = evict_rr_.fetch_add(0x9E3779B97F4A7C15ULL, std::memory_order_relaxed);
  auto now = now_ms();
  for (std::size_t k = 0; k < shards_.size(); ++k) {
    auto& s = *shards_[(r + k) % shards_.size()];
    std::lock_guard lk(s.mu);
    if (!s.size) continue;
    std::size_t i = next_rand(s.rng) & s.mask;
    for (std::size_t n = 0; n <= s.mask; ++n, i = (i + 1) & s.mask)
      if (s.slots[i] && !is_dead(ptr_of(s.slots[i]), now)) return std::string(key_of(ptr_of(s.slots[i])));
  }
  return std::nullopt;
}

std::uint64_t Cache::scan(std::uint64_t cursor, std::string_view pattern, std::size_t count, FnRef<void(std::string_view)> out,
                          std::optional<Type> type) {
  std::size_t shard = cursor >> 40, slot = cursor & ((std::uint64_t{1} << 40) - 1);
  std::size_t visited = 0;
  count = std::max<std::size_t>(count, 1);
  auto now = now_ms();
  bool all = pattern.empty() || pattern == "*";
  while (shard < shards_.size()) {
    auto& s = *shards_[shard];
    {
      std::lock_guard lk(s.mu);
      for (; slot <= s.mask && visited < count; ++slot) {
        auto v = s.slots[slot];
        if (!v) continue;
        ++visited;
        char* e = ptr_of(v);
        if (is_dead(e, now)) continue;
        if (type && hdr(e)->type != static_cast<std::uint8_t>(*type)) continue;
        auto k = key_of(e);
        if (all || glob(pattern, k)) out(k);
      }
      if (slot <= s.mask) return (static_cast<std::uint64_t>(shard) << 40) | slot;
    }
    ++shard;
    slot = 0;
    if (visited >= count) return shard < shards_.size() ? static_cast<std::uint64_t>(shard) << 40 : 0;
  }
  return 0;
}

std::optional<std::size_t> Cache::memory_usage(std::string_view key) {
  auto h = hash(key);
  auto& s = shard_of(h);
  std::lock_guard lk(s.mu);
  auto i = RSX_LOOKUP(s, key, h, now_ms());
  if (i == npos) return std::nullopt;
  char* e = ptr_of(s.slots[i]);
  return usable(e) + obj_mem(e) + sizeof(std::uint64_t) * 5 / 4;
}

std::uint64_t Cache::dbsize() const {
  std::uint64_t n = 0;
  for (auto& s : shards_) {
    std::lock_guard lk(s->mu);
    n += s->size;
  }
  return n;
}

void Cache::flush() {
  for (auto& sp : shards_) {
    auto& s = *sp;
    std::lock_guard lk(s.mu);
    std::int64_t freed = 0;
    for (std::size_t i = 0; i <= s.mask; ++i)
      if (s.slots[i]) {
        char* e = ptr_of(s.slots[i]);
        freed += static_cast<std::int64_t>(usable(e) + obj_mem(e));
        free_entry(e);
      }
    s.pin = nullptr;
    if (s.size)
      for (auto& v : s.ver) ++v;  // WATCH: these keys are gone
    std::size_t old = s.cap();
    std::free(s.slots);
    s.slots = alloc_slots(kMinCap);
    s.mask = kMinCap - 1;
    s.deletes += s.size;
    s.size = s.ttl = 0;
    for (auto& t : s.types) t = 0;
    account(s, -freed - static_cast<std::int64_t>((old - kMinCap) * sizeof(std::uint64_t)));
    used_.fetch_add(s.bytes - s.published, std::memory_order_relaxed);
    s.published = s.bytes;
  }
  if (snapshots_) snapshots_->flushed();
}

// ---------------------------------------------------------------- collections
Status Cache::with(std::string_view key, Type t, Access a, FnRef<void(Obj*)> fn) {
  if (key.size() > kMaxKey) return Status::too_large;
  auto h = hash(key);
  if (a != Access::read) RSX_MAKE_ROOM(h);
  auto& s = shard_of(h);
  std::lock_guard lk(s.mu);
  auto i = RSX_LOOKUP(s, key, h, now_ms());
  Obj* o = nullptr;
  if (i != npos) {
    char* e = ptr_of(s.slots[i]);
    if (hdr(e)->type != static_cast<std::uint8_t>(t)) return Status::wrong_type;
    o = obj_of(e);
    RSX_TOUCH(e);
    if (a == Access::read) ++s.hits;
  } else if (a == Access::create) {
    o = new_obj(t);
    i = insert_new(*this, s, make_entry(s.slab, key, ptr_bytes(o), {}, 0, t, RSX_NEW_ACCESS), h);
    account(s, static_cast<std::int64_t>(o->mem()));
  } else if (a == Access::read) {
    ++s.misses;
  }
  if (!o) {
    fn(nullptr);
    return Status::ok;
  }
  auto before = o->mem();
  fn(o);
  if (a != Access::read) {
    unpin(s, o);
    ++s.writes;
    ++s.ver[ver_stripe(h)];
    if ((t == Type::list || t == Type::zset) && o->size() && waiters_.load(std::memory_order_relaxed)) wake(key);
  }
  account(s, static_cast<std::int64_t>(o->mem()) - static_cast<std::int64_t>(before));
  if (o->size() == 0) {
    remove_at(*this, s, i, RSX_ACCT);
    ++s.deletes;
  }
  return Status::ok;
}

Status Cache::with_keys(std::span<KeyOp> ops, FnRef<void()> fn) {
  std::vector<std::uint64_t> hs;
  std::vector<std::size_t> sh;
  hs.reserve(ops.size());
  bool writes = false;
  for (auto& op : ops) {
    if (op.key.size() > kMaxKey) return Status::too_large;
    hs.push_back(hash(op.key));
    sh.push_back((hs.back() >> 32) & (shards_.size() - 1));
    writes |= op.access != Access::read || op.replace;
    op.obj = nullptr;
    op.wrong_type = false;
  }
  if (writes && !ops.empty()) RSX_MAKE_ROOM(hs[0]);
  auto order = sh;
  std::sort(order.begin(), order.end());
  order.erase(std::unique(order.begin(), order.end()), order.end());
  std::vector<std::unique_lock<SpinLock>> locks;
  locks.reserve(order.size());
  for (auto x : order) locks.emplace_back(shards_[x]->mu);
  auto now = now_ms();
  // 1. types (nothing is created before every key checked out)
  bool bad = false;
  for (std::size_t k = 0; k < ops.size(); ++k) {
    if (ops[k].replace) continue;
    auto& s = *shards_[sh[k]];
    auto i = RSX_LOOKUP(s, ops[k].key, hs[k], now);
    if (i == npos) continue;
    char* e = ptr_of(s.slots[i]);
    if (hdr(e)->type != static_cast<std::uint8_t>(ops[k].type)) ops[k].wrong_type = bad = true;
    else ops[k].obj = obj_of(e), RSX_TOUCH(e);
  }
  if (bad) return Status::wrong_type;
  // 2. create missing keys, detached objects for destinations
  struct Live {
    Obj* o;
    std::size_t k;
    std::size_t before;
  };
  std::vector<Live> live;
  for (std::size_t k = 0; k < ops.size(); ++k) {
    auto& s = *shards_[sh[k]];
    if (ops[k].replace) {
      ops[k].obj = new_obj(ops[k].type);
      continue;
    }
    if (!ops[k].obj && ops[k].access == Access::create) {
      // the same key may appear twice
      for (std::size_t j = 0; j < k && !ops[k].obj; ++j)
        if (!ops[j].replace && ops[j].key == ops[k].key && ops[j].obj) ops[k].obj = ops[j].obj;
      if (!ops[k].obj) {
        auto* o = new_obj(ops[k].type);
        insert_new(*this, s, make_entry(s.slab, ops[k].key, ptr_bytes(o), {}, 0, ops[k].type, RSX_NEW_ACCESS), hs[k]);
        account(s, static_cast<std::int64_t>(o->mem()));
        ops[k].obj = o;
      }
    }
    if (ops[k].obj && std::none_of(live.begin(), live.end(), [&](const Live& l) { return l.o == ops[k].obj; }))
      live.push_back({ops[k].obj, k, ops[k].obj->mem()});
  }
  fn();
  // 3. account changes, drop emptied keys, install destinations
  for (auto& l : live) {
    auto& s = *shards_[sh[l.k]];
    account(s, static_cast<std::int64_t>(l.o->mem()) - static_cast<std::int64_t>(l.before));
    if (writes) {
      unpin(s, l.o);
      ++s.writes;
      ++s.ver[ver_stripe(hs[l.k])];
      auto ty = ops[l.k].type;
      if ((ty == Type::list || ty == Type::zset) && l.o->size() && waiters_.load(std::memory_order_relaxed)) wake(ops[l.k].key);
    }
    if (l.o->size() == 0) {
      auto i = find_slot(s, ops[l.k].key, hs[l.k]);
      if (i != npos) remove_at(*this, s, i, RSX_ACCT), ++s.deletes;
    }
  }
  for (std::size_t k = 0; k < ops.size(); ++k) {
    if (!ops[k].replace) continue;
    auto& s = *shards_[sh[k]];
    auto i = find_slot(s, ops[k].key, hs[k]);
    if (i != npos) remove_at(*this, s, i, RSX_ACCT);
    Obj* o = ops[k].obj;
    ++s.writes;
    if (o->size() == 0) {
      delete o;
      ops[k].obj = nullptr;
      continue;
    }
    insert_new(*this, s, make_entry(s.slab, ops[k].key, ptr_bytes(o), {}, 0, ops[k].type, RSX_NEW_ACCESS), hs[k]);
    account(s, static_cast<std::int64_t>(o->mem()));
  }
  return Status::ok;
}

namespace {
// Locks one or two shards in index order.
struct TwoLocks {
  std::unique_lock<SpinLock> a, b;
  TwoLocks(SpinLock& x, std::size_t xi, SpinLock& y, std::size_t yi) {
    if (xi == yi) a = std::unique_lock(x);
    else if (xi < yi) a = std::unique_lock(x), b = std::unique_lock(y);
    else a = std::unique_lock(y), b = std::unique_lock(x);
  }
};
}  // namespace

Status Cache::rename(std::string_view from, std::string_view to, bool nx, bool& done) {
  done = false;
  if (to.size() > kMaxKey) return Status::too_large;
  auto hf = hash(from), ht = hash(to);
  std::size_t fi = (hf >> 32) & (shards_.size() - 1), ti = (ht >> 32) & (shards_.size() - 1);
  auto& sf = *shards_[fi];
  auto& st = *shards_[ti];
  TwoLocks lk(sf.mu, fi, st.mu, ti);
  auto now = now_ms();
  auto& s = sf;  // RSX_LOOKUP / RSX_NEW_ACCESS use `s`
  auto i = RSX_LOOKUP(sf, from, hf, now);
  if (i == npos) return Status::not_found;
  if (from == to) {
    done = !nx;
    return Status::ok;
  }
  auto j = RSX_LOOKUP(st, to, ht, now);
  if (j != npos) {
    if (nx) return Status::ok;
    remove_at(*this, st, j, RSX_ACCT);
    i = find_slot(sf, from, hf);  // the removal may have shifted `from` (same shard)
  }
  char* e = ptr_of(sf.slots[i]);
  bool coll = is_coll(e);
  std::size_t om = obj_mem(e);
  char* n = make_entry(st.slab, to, val_of(e), {}, exp_of(e), static_cast<Type>(hdr(e)->type), hdr(e)->access);
  remove_at(*this, sf, i, RSX_ACCT, /*keep_obj=*/true);
  insert_new(*this, st, n, ht);
  if (coll) account(st, static_cast<std::int64_t>(om));
  ++st.writes;
  if (walking_.load(std::memory_order_relaxed)) note_renamed(from, to, walk_place(ht) < st.walk_pos);
  (void)s;
  done = true;
  return Status::ok;
}

Status Cache::copy(std::string_view from, std::string_view to, bool replace, bool& done) {
  done = false;
  if (to.size() > kMaxKey) return Status::too_large;
  auto hf = hash(from), ht = hash(to);
  RSX_MAKE_ROOM(ht);
  std::size_t fi = (hf >> 32) & (shards_.size() - 1), ti = (ht >> 32) & (shards_.size() - 1);
  auto& sf = *shards_[fi];
  auto& st = *shards_[ti];
  TwoLocks lk(sf.mu, fi, st.mu, ti);
  auto now = now_ms();
  auto& s = st;
  auto i = RSX_LOOKUP(sf, from, hf, now);
  if (i == npos || from == to) return Status::ok;
  auto j = RSX_LOOKUP(st, to, ht, now);
  if (j != npos) {
    if (!replace) return Status::ok;
    remove_at(*this, st, j, RSX_ACCT);
    i = find_slot(sf, from, hf);
  }
  char* e = ptr_of(sf.slots[i]);
  auto t = static_cast<Type>(hdr(e)->type);
  char* n;
  Obj* o = nullptr;
  if (is_coll(e)) {
    o = obj_of(e)->clone();
    n = make_entry(st.slab, to, ptr_bytes(o), {}, exp_of(e), t, RSX_NEW_ACCESS);
  } else {
    n = make_entry(st.slab, to, val_of(e), {}, exp_of(e), t, RSX_NEW_ACCESS);
  }
  insert_new(*this, st, n, ht);
  if (o) account(st, static_cast<std::int64_t>(o->mem()));
  ++st.writes;
  done = true;
  return Status::ok;
}

std::optional<std::string> Cache::encoding(std::string_view key) {
  auto h = hash(key);
  auto& s = shard_of(h);
  std::lock_guard lk(s.mu);
  auto i = RSX_LOOKUP(s, key, h, now_ms());
  if (i == npos) return std::nullopt;
  char* e = ptr_of(s.slots[i]);
  if (is_coll(e)) return std::string(obj_of(e)->encoding());
  std::int64_t v;
  auto val = val_of(e);
  if (val.size() <= 20 && parse_i64(val, v)) return "int";
  return val.size() <= 44 ? "embstr" : "raw";
}

void Cache::txn_begin(std::span<const std::string_view> keys, bool all) {
  auto& held = tl_txn_shards;
  held.clear();
  if (all) {
    for (std::size_t i = 0; i < shards_.size(); ++i) held.push_back(i);
  } else {
    for (auto k : keys) held.push_back((hash(k) >> 32) & (shards_.size() - 1));
    std::sort(held.begin(), held.end());
    held.erase(std::unique(held.begin(), held.end()), held.end());
  }
  for (auto i : held) shards_[i]->mu.txn_acquire(&tl_txn_token);  // ascending: the global lock order
  tl_txn = &tl_txn_token;
}

void Cache::atomically(std::span<const std::string_view> keys, FnRef<void()> fn) {
  if (tl_txn) return fn();  // inside EXEC: the transaction already holds this command's keys
  txn_begin(keys, false);
  struct End {
    Cache& c;
    ~End() { c.txn_end(); }
  } end{*this};
  fn();
}

void Cache::txn_end() {
  tl_txn = nullptr;
  for (auto it = tl_txn_shards.rbegin(); it != tl_txn_shards.rend(); ++it) shards_[*it]->mu.txn_release();
  tl_txn_shards.clear();
}

std::uint64_t Cache::key_version(std::string_view key) {
  auto h = hash(key);
  auto& s = shard_of(h);
  std::lock_guard lk(s.mu);
  return s.ver[ver_stripe(h)];
}

std::uint64_t Cache::add_waiter(std::span<const std::string> keys, std::function<void()> wake_fn) {
  auto fn = std::make_shared<std::function<void()>>(std::move(wake_fn));
  std::lock_guard lk(wait_mu_);
  auto id = ++wait_seq_;
  for (auto& k : keys) wait_map_.emplace(k, std::make_pair(id, fn));
  waiters_.fetch_add(1, std::memory_order_relaxed);
  return id;
}

void Cache::remove_waiter(std::uint64_t id) {
  std::lock_guard lk(wait_mu_);
  bool any = false;
  for (auto it = wait_map_.begin(); it != wait_map_.end();)
    if (it->second.first == id) it = wait_map_.erase(it), any = true;
    else ++it;
  if (any) waiters_.fetch_sub(1, std::memory_order_relaxed);
}

void Cache::wake(std::string_view key) {
  std::vector<std::shared_ptr<std::function<void()>>> fns;
  {
    std::lock_guard lk(wait_mu_);
    auto [a, b] = wait_map_.equal_range(std::string(key));
    for (auto it = a; it != b; ++it) fns.push_back(it->second.second);
  }
  for (auto& f : fns) (*f)();  // wakers only post to their session
}

// ---------------------------------------------------------------- snapshots
static Item item_of(Cache::Shard& s, char* e, bool lfu, std::uint32_t clock_s, std::uint32_t decay_min) {
  Item it{key_of(e), exp_of(e), static_cast<Type>(hdr(e)->type), 0, {}, nullptr};
  it.age = lfu ? lfu_decayed(hdr(e)->access, clock_s, decay_min) : s.tick - hdr(e)->access;
  if (is_coll(e)) it.obj = obj_of(e);
  else it.value = val_of(e);
  return it;
}

bool Cache::lfu() const { return is_lfu(static_cast<Policy>(policy_.load(std::memory_order_relaxed))); }

void Cache::walk_begin() {
  {
    std::lock_guard lk(renamed_mu_);
    renamed_.clear();
    renamed_bytes_ = 0, renamed_missed_ = 0;
  }
  for (auto& s : shards_) {
    std::lock_guard lk(s->mu);
    s->walk_pos = 0;
    s->pin = nullptr;
  }
  walking_ = true;
}

void Cache::walk_end() {
  walking_ = false;
  for (auto& s : shards_) {
    std::lock_guard lk(s->mu);
    s->pin = nullptr;
  }
  std::lock_guard lk(renamed_mu_);
  renamed_ = {};
}

bool Cache::walk(std::size_t& shard, std::size_t max_keys, std::size_t max_bytes, FnRef<std::size_t(const Item&)> fn) {
  if (shard >= shards_.size()) return false;
  auto& s = *shards_[shard];
  auto now = now_ms();
  auto decay = lfu_decay_min_.load(std::memory_order_relaxed);
  bool by_lfu = lfu();
  std::lock_guard lk(s.mu);
  std::size_t keys = 0, bytes = 0;
  for (int buckets = 0; s.walk_pos < kWalkEnd && buckets < 512 && keys < max_keys && bytes < max_bytes; ++buckets) {
    // The keys whose first slot is `home`, except those handed out while the table was larger.
    std::size_t home = walk_place(s.walk_pos) & s.mask;
    for (std::size_t i = home; s.slots[i]; i = (i + 1) & s.mask) {
      char* e = ptr_of(s.slots[i]);
      auto h = hash(key_of(e));
      if ((h & s.mask) != home || walk_place(h) < s.walk_pos || is_dead(e, now)) continue;
      bytes += fn(item_of(s, e, by_lfu, lru_now(), decay));
      ++keys;
    }
    auto width = kWalkEnd / s.cap();
    s.walk_pos = (s.walk_pos & ~(width - 1)) + width;
  }
  if (s.walk_pos >= kWalkEnd) ++shard;
  return true;
}

// `passed`: the walk will not come to the new name any more.
void Cache::note_renamed(std::string_view from, std::string_view to, bool passed) {
  constexpr std::size_t kMax = 16u << 20;
  std::lock_guard lk(renamed_mu_);
  if (renamed_.erase(std::string(from))) renamed_bytes_ -= from.size() + 64;  // one name per key, however often it moves
  if (!passed) return;
  if (renamed_bytes_ + to.size() + 64 > kMax) return void(++renamed_missed_);
  if (renamed_.emplace(to).second) renamed_bytes_ += to.size() + 64;
}

std::vector<std::string> Cache::walk_renamed(std::uint64_t& missed) {
  std::lock_guard lk(renamed_mu_);
  std::vector<std::string> v(renamed_.begin(), renamed_.end());
  renamed_.clear();
  renamed_bytes_ = 0;
  missed = renamed_missed_;
  return v;
}

Cache::Part Cache::walk_value(std::string_view key, const void*& pin, FnRef<bool(const Item&)> fn) {
  auto h = hash(key);
  auto& s = shard_of(h);
  std::lock_guard lk(s.mu);
  if (pin && s.pin != pin) return Part::changed;
  // Found by name again: an expiry that was set meanwhile moved the entry of a collection.
  auto i = find_slot(s, key, h);
  if (i == npos || (!pin && is_dead(ptr_of(s.slots[i]), now_ms()))) return s.pin = nullptr, Part::gone;
  auto it = item_of(s, ptr_of(s.slots[i]), lfu(), lru_now(), lfu_decay_min_.load(std::memory_order_relaxed));
  if (!pin) pin = s.pin = it.obj ? static_cast<const void*>(it.obj) : ptr_of(s.slots[i]);
  if (!fn(it)) return Part::more;
  s.pin = nullptr;
  return Part::done;
}

Status Cache::restore(const Item& it, std::unique_ptr<Obj> obj, bool by_lfu) {
  if (it.key.size() > kMaxKey) return Status::too_large;
  auto h = hash(it.key);
  RSX_MAKE_ROOM(h);
  auto& s = shard_of(h);
  std::lock_guard lk(s.mu);
  if (auto i = find_slot(s, it.key, h); i != npos) remove_at(*this, s, i, RSX_ACCT);
  std::uint32_t access;
  if (by_lfu != lfu()) access = RSX_NEW_ACCESS;
  else if (by_lfu) access = (lfu_now_minutes(lru_now()) << 8) | std::min(it.age, 255u);
  else access = s.tick - it.age;  // as far behind the shard's clock as it was
  Obj* o = obj.get();
  insert_new(*this, s, make_entry(s.slab, it.key, o ? ptr_bytes(o) : it.value, {}, it.expire_at_ms, it.type, access), h);
  if (o) account(s, static_cast<std::int64_t>(o->mem()));
  (void)obj.release();
  return Status::ok;
}

std::uint64_t Cache::revision() const {
  std::uint64_t n = 0;
  for (auto& s : shards_) {
    std::lock_guard lk(s->mu);
    for (auto v : s->ver) n += v;
  }
  return n;
}

Stats Cache::stats() const {
  Stats st;
  std::int64_t bytes = 0;
  for (auto& sp : shards_) {
    std::lock_guard lk(sp->mu);
    bytes += sp->bytes;  // exact (used_ is the batched estimate used on the write path)
    st.keys += sp->size;
    st.keys_with_ttl += sp->ttl;
    for (int t = 0; t < 5; ++t) st.keys_by_type[t] += sp->types[t];
    st.hits += sp->hits;
    st.misses += sp->misses;
    st.writes += sp->writes;
    st.deletes += sp->deletes;
    st.expired += sp->expired;
    st.evicted += sp->evicted;
    st.table_slots += sp->cap();
  }
  st.used_memory = static_cast<std::uint64_t>(std::max<std::int64_t>(0, bytes));
  st.max_memory = max_memory_.load(std::memory_order_relaxed);
  st.oom_rejections = oom_rejections_.load(std::memory_order_relaxed);
  st.shards = static_cast<unsigned>(shards_.size());
  st.single = single();
  st.policy = static_cast<Policy>(policy_.load(std::memory_order_relaxed));
  return st;
}

void Cache::active_expire_cycle() {
  clock_s_.store(static_cast<std::uint32_t>(now_ms() / 1000), std::memory_order_relaxed);
  for (auto& s : shards_) expire_shard(*s, 16);
}

bool Cache::expire_slice(std::chrono::microseconds budget) {
  auto until = std::chrono::steady_clock::now() + budget;
  if (expire_at_ == 0) clock_s_.store(static_cast<std::uint32_t>(now_ms() / 1000), std::memory_order_relaxed);
  while (expire_at_ < shards_.size()) {
    expire_shard(*shards_[expire_at_++], 64);
    if (std::chrono::steady_clock::now() >= until) break;
  }
  if (expire_at_ < shards_.size()) return false;
  expire_at_ = 0;
  return true;
}

// At most rounds * 20 keys looked at; ends early when few of them are expired.
void Cache::expire_shard(Shard& s, int rounds) {
  std::lock_guard lk(s.mu);
  for (int round = 0; round < rounds && s.ttl; ++round) {
    auto now = now_ms();
    std::size_t sampled = 0, expired = 0;
    for (int attempt = 0; attempt < 20 && s.ttl; ++attempt) {
      std::size_t i = next_rand(s.rng) & s.mask;
      for (std::size_t step = 0; step < 16; ++step, i = (i + 1) & s.mask) {
        auto v = s.slots[i];
        if (!v || !(hdr(ptr_of(v))->flags & kTTL)) continue;
        ++sampled;
        if (exp_of(ptr_of(v)) <= now) {
          remove_at(*this, s, i, RSX_ACCT);
          ++s.expired, ++expired;
        }
        break;
      }
    }
    if (expired * 4 <= sampled) break;  // under a quarter expired: next shard
  }
  // shrink tables that emptied out (keeps memory proportional to the keys)
  if (s.cap() > kMinCap && s.size * 8 < s.cap()) {
    std::size_t want = std::max(kMinCap, std::bit_ceil(s.size * 2 + 1));
    if (want < s.cap()) {
      std::size_t old = s.cap();
      rehash(s, want);
      account(s, -static_cast<std::int64_t>((old - want) * sizeof(std::uint64_t)));
    }
  }
}

}  // namespace rstratix::cache
