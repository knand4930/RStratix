#pragma once
// RStratix cache engine: an in-memory key-value store with expiry and eviction, served over
// the Redis protocol (RESP2/RESP3) on the broker port and over the HTTP API. Implemented
// here from scratch; no third-party cache code.
//
// Layout. Keys are spread over independent shards (each with its own lock and hash table)
// by a 64-bit hash. A shard's table is open-addressed with linear probing and backward-shift
// deletion (no tombstones). A slot is one 64-bit word: the entry pointer in the low 48 bits
// and 16 bits of the key's hash above it, so most probes never touch the entry. An entry is
// one allocation: a 12-byte header, the 8-byte expiry only for keys that have one, the key,
// then the value.
//
// Expiry is lazy (on access) plus active: a background thread samples keys with a TTL and
// deletes the expired ones. Over the memory limit, writes evict keys chosen by sampling
// (approximated LRU / LFU / random / soonest TTL, like the policies of Redis), or are refused
// with noeviction. Memory is counted by the allocator's real block sizes.
//
// Threads. Every call is safe from any thread, in both modes:
//   shared  each shard has its own lock, so commands on different shards run in parallel.
//   single  one thread is expected to do nearly all the work. One lock (the gate) covers the
//           whole cache; that thread takes it once per batch of commands (Cache::Hold), and
//           the calls inside only count. Expired keys are removed by that thread too
//           (expire_slice), so the cache needs no thread of its own. Calls from other threads
//           (the HTTP API, TLS connections) wait for the batch to end.
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <functional>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <type_traits>
#include <utility>
#include <vector>

#include "rstratix/cache/pubsub.hpp"

namespace rstratix::cache {

// Non-owning callable reference (no allocation; the callable must outlive the call).
template <class Sig>
class FnRef;
template <class R, class... A>
class FnRef<R(A...)> {
 public:
  template <class F, class = std::enable_if_t<!std::is_same_v<std::decay_t<F>, FnRef>>>
  FnRef(F&& f) : obj_(const_cast<void*>(static_cast<const void*>(&f))), call_([](void* o, A... a) -> R {
                   return (*static_cast<std::remove_reference_t<F>*>(o))(std::forward<A>(a)...);
                 }) {}
  R operator()(A... a) const { return call_(obj_, std::forward<A>(a)...); }

 private:
  void* obj_;
  R (*call_)(void*, A...);
};

enum class Policy : std::uint8_t {
  noeviction,
  allkeys_lru,
  allkeys_lfu,
  allkeys_random,
  volatile_lru,
  volatile_lfu,
  volatile_random,
  volatile_ttl
};
std::optional<Policy> parse_policy(std::string_view s);  // "allkeys-lru", "noeviction", ...
std::string_view policy_name(Policy p);

enum class Type : std::uint8_t { string = 0, hash = 1, list = 2, set = 3, zset = 4 };
std::string_view type_name(Type t);  // "string", "hash", ...
class Obj;                           // collection value (rstratix/cache/types.hpp)

enum class Status : std::uint8_t {
  ok,
  not_found,    // the key does not exist
  not_set,      // NX / XX condition not met
  wrong_type,   // the key holds another type
  not_integer,  // value is not an integer (or out of range)
  not_float,    // value is not a valid float
  overflow,     // increment would overflow
  oom,          // over cache_max_memory with noeviction
  too_large,    // key or value larger than allowed
};
std::string_view status_message(Status s);

struct Settings {
  std::uint64_t max_memory = 0;  // bytes; 0 = unlimited
  Policy policy = Policy::allkeys_lru;
  std::uint32_t samples = 5;            // keys sampled per eviction
  std::uint32_t lfu_log_factor = 10;    // LFU counter growth (higher = slower)
  std::uint32_t lfu_decay_minutes = 1;  // LFU counter halves... decrements every N idle minutes
  std::uint64_t max_value = 512ull << 20;
  std::uint32_t expiry_interval_ms = 100;  // active expiry cycle
  std::uint32_t compact_max_entries = 128;  // collections up to this many elements stay packed
  std::uint32_t compact_max_value = 64;     // ...and elements up to this many bytes
};

struct Stats {
  std::uint64_t keys = 0, keys_with_ttl = 0;
  std::uint64_t keys_by_type[5] = {};  // indexed by Type
  std::uint64_t used_memory = 0;  // allocator bytes of entries and tables
  std::uint64_t max_memory = 0;
  std::uint64_t hits = 0, misses = 0, writes = 0, deletes = 0;
  std::uint64_t expired = 0, evicted = 0, oom_rejections = 0;
  std::uint64_t table_slots = 0;
  unsigned shards = 0;
  bool single = false;
  Policy policy = Policy::allkeys_lru;
};

struct SetOptions {
  std::int64_t expire_at_ms = 0;  // absolute (epoch ms); 0 = none
  bool nx = false, xx = false, keep_ttl = false;
};

// Access to a collection key (Cache::with).
enum class Access : std::uint8_t {
  read,    // missing key: fn gets nullptr
  write,   // as read, but may add memory (eviction runs first)
  create,  // missing key: an empty collection is created
};

// One key of a multi-key collection operation (Cache::with_keys).
struct KeyOp {
  std::string_view key;
  Type type = Type::string;
  Access access = Access::read;
  bool replace = false;  // destination of a *STORE command: a fresh object replaces any value
  Obj* obj = nullptr;    // filled in: the collection (nullptr when missing)
  bool wrong_type = false;
};

// Expiry conditions of EXPIRE (Redis 7): NX only without a TTL, XX only with one, GT / LT
// only when the new expiry is later / earlier.
enum class ExpireCond : std::uint8_t { always, nx, xx, gt, lt };

// One key as Cache::walk hands it out, for a snapshot. Valid while the key's shard is locked.
struct Item {
  std::string_view key;
  std::int64_t expire_at_ms = 0;  // absolute; 0 = none
  Type type = Type::string;
  std::uint32_t age = 0;       // LRU: accesses of the shard since the last one to this key; LFU: its counter
  std::string_view value;      // strings
  const Obj* obj = nullptr;    // collections
};
class Snapshots;  // rstratix/cache/snapshot.hpp

class Cache {
 public:
  // shards: 0 = automatic (a power of two, at least 64).
  // single: see "Threads" above; 0 shards are then 16, which only keep a table's growth short.
  explicit Cache(unsigned shards = 0, bool single = false);
  ~Cache();
  Cache(const Cache&) = delete;
  Cache& operator=(const Cache&) = delete;

  void configure(const Settings& s);
  Settings settings() const;
  void start();  // background expiry; idempotent
  void stop();   // stops the background thread; the data stays readable
  bool single() const { return gate_ != nullptr; }
  // Holds the whole cache for the calling thread (single mode; otherwise it does nothing).
  // Calls to the cache inside it are not interleaved with other threads'.
  class Hold {
   public:
    explicit Hold(Cache& c);
    ~Hold();
    Hold(const Hold&) = delete;
    Hold& operator=(const Hold&) = delete;

   private:
    Cache& c_;
  };
  // Active expiry in small steps, for an event loop that removes expired keys itself: works
  // for about `budget`, goes on where the last call stopped, true when a pass is complete.
  bool expire_slice(std::chrono::microseconds budget);

  // ---- strings. Values are handed to `out` while the key is locked: copy them out there.
  // get: false when missing (or expired).
  bool get(std::string_view key, FnRef<void(std::string_view)> out);
  // set: `old` (if given) receives the previous value (GET option). Returns ok / not_set /
  // wrong_type (only with old) / oom / too_large.
  Status set(std::string_view key, std::string_view value, const SetOptions& o = {},
             FnRef<void(std::string_view)>* old = nullptr, bool* had_old = nullptr);
  Status incr_by(std::string_view key, std::int64_t delta, std::int64_t& result);
  Status incr_by_float(std::string_view key, long double delta, std::string& result);
  Status append(std::string_view key, std::string_view value, std::size_t& new_len);
  Status strlen(std::string_view key, std::size_t& len);
  Status getrange(std::string_view key, std::int64_t start, std::int64_t end, FnRef<void(std::string_view)> out);
  Status setrange(std::string_view key, std::size_t offset, std::string_view value, std::size_t& new_len);
  // getdel / getex: the value goes to `out`; getex changes the expiry (persist or expire_at).
  bool getdel(std::string_view key, FnRef<void(std::string_view)> out);
  bool getex(std::string_view key, std::optional<std::int64_t> expire_at_ms, bool persist, FnRef<void(std::string_view)> out);

  // ---- keys
  bool del(std::string_view key);
  bool exists(std::string_view key);
  bool touch(std::string_view key);
  std::optional<Type> type(std::string_view key);
  // expire_at_ms <= now deletes the key. Returns true when the expiry was set.
  bool expire(std::string_view key, std::int64_t expire_at_ms, ExpireCond c = ExpireCond::always);
  bool persist(std::string_view key);
  // -2: no key, -1: no expiry, else remaining ms
  std::int64_t pttl(std::string_view key);
  // -2: no key, -1: no expiry, else absolute expiry (epoch ms)
  std::int64_t expire_time(std::string_view key);
  // Atomic multi-key writes (all shards involved are locked together).
  Status mset(const std::vector<std::pair<std::string_view, std::string_view>>& kv, bool nx, bool& done);
  std::optional<std::string> random_key();
  // RENAME / RENAMENX: moves the value and its expiry. not_found when `from` is missing;
  // with nx, `done` is false when `to` exists.
  Status rename(std::string_view from, std::string_view to, bool nx, bool& done);
  // COPY: duplicates the value and expiry; `done` false when `to` exists and !replace.
  Status copy(std::string_view from, std::string_view to, bool replace, bool& done);

  // ---- collections. fn runs with the key's shard locked; the object must not be kept.
  // Afterwards an emptied collection is deleted and its memory change is accounted.
  // Returns wrong_type when the key holds another type, oom when a write is refused.
  Status with(std::string_view key, Type t, Access a, FnRef<void(Obj*)> fn);
  // Several keys at once, all their shards locked (in a fixed order): ops[i].obj is set
  // before fn runs. Any op with wrong_type makes the call return wrong_type without fn.
  Status with_keys(std::span<KeyOp> ops, FnRef<void()> fn);
  // MULTI/EXEC: holds the locks of the shards of `keys` (of every shard when `all`) for
  // the calling thread until txn_end(), so the transaction's commands run with nothing
  // interleaved. Cache calls this thread makes meanwhile must only touch those keys.
  void txn_begin(std::span<const std::string_view> keys, bool all);
  void txn_end();
  // Runs fn with the shards of `keys` held, so the cache calls fn makes on those keys form
  // one atomic step (MGET, multi-key commands that read then write).
  void atomically(std::span<const std::string_view> keys, FnRef<void()> fn);
  // WATCH: a counter that changes whenever `key` is written (striped: an unrelated key
  // sharing the stripe may also change it, which only makes EXEC abort conservatively).
  std::uint64_t key_version(std::string_view key);
  // Blocking pops: `wake` is called (from the writer's thread, so it must only post work)
  // when a list or sorted set at one of `keys` receives elements. Returns an id for
  // remove_waiter.
  std::uint64_t add_waiter(std::span<const std::string> keys, std::function<void()> wake);
  void remove_waiter(std::uint64_t id);
  // Encoding of the value at key (OBJECT ENCODING), nullopt when missing.
  std::optional<std::string> encoding(std::string_view key);
  // Iteration. cursor 0 starts; the returned cursor is 0 when done. Keys present for the
  // whole iteration are returned at least once unless a table is resized meanwhile.
  std::uint64_t scan(std::uint64_t cursor, std::string_view pattern, std::size_t count, FnRef<void(std::string_view)> out,
                     std::optional<Type> type = std::nullopt);
  // Allocator bytes used by one key (MEMORY USAGE), nullopt when missing.
  std::optional<std::size_t> memory_usage(std::string_view key);
  std::uint64_t dbsize() const;
  void flush();

  // ---- snapshots (Snapshots, rstratix/cache/snapshot.hpp, is the only user; one walk at a time).
  // A walk hands out every key that exists from walk_begin() to the end exactly once, in small
  // steps between which the shards are free, whatever is written, resized or evicted meanwhile:
  // it goes through a shard in the order of the bit-reversed hash, in which a slot of any table
  // size is one contiguous piece. Nothing is recorded per write.
  void walk_begin();
  void walk_end();
  // The next few keys of shard `shard` (advanced when it is done): at most `max_keys`, or as
  // many until fn has returned `max_bytes` in total. False when every shard is done.
  bool walk(std::size_t& shard, std::size_t max_keys, std::size_t max_bytes, FnRef<std::size_t(const Item&)> fn);
  // Keys that were renamed to a place the walk had passed: they have to be read by name.
  // `missed` counts those beyond what is remembered (16 MiB of names).
  std::vector<std::string> walk_renamed(std::uint64_t& missed);
  // One large value in several steps. fn copies the next part and returns true after the last
  // one. `changed`: somebody wrote to the value between two steps, what was copied is void.
  enum class Part : std::uint8_t { gone, more, done, changed };
  Part walk_value(std::string_view key, const void*& pin, FnRef<bool(const Item&)> fn);
  // Puts a key back, replacing one of that name. `obj`: a collection's value (never empty).
  // `lfu`: what `age` means. oom: over the memory limit and nothing to evict.
  Status restore(const Item& it, std::unique_ptr<Obj> obj, bool lfu);
  bool lfu() const;
  // Changes with every write, deletion and change of an expiry.
  std::uint64_t revision() const;
  // While a snapshot is loaded the front ends answer that the cache is loading.
  bool loading() const { return loading_.load(std::memory_order_acquire); }
  void set_loading(bool on) { loading_.store(on, std::memory_order_release); }
  Snapshots* snapshots() const { return snapshots_; }  // null: this cache has none
  void set_snapshots(Snapshots* s) { snapshots_ = s; }  // before the cache is shared

  Stats stats() const;
  std::uint64_t used_memory() const { return static_cast<std::uint64_t>(std::max<std::int64_t>(0, used_.load(std::memory_order_relaxed))); }
  unsigned shard_count() const { return static_cast<unsigned>(shards_.size()); }
  std::uint64_t max_value() const { return max_value_.load(std::memory_order_relaxed); }  // lock-free (hot path)
  // One active-expiry pass over every shard (the background thread calls this).
  void active_expire_cycle();

  // Pub/Sub channels of the cache (PUBLISH / SUBSCRIBE), see pubsub.hpp.
  PubSub& pubsub() { return pubsub_; }

  static std::uint64_t hash(std::string_view s);
  static bool glob(std::string_view pattern, std::string_view s, bool nocase = false);

  struct Shard;  // opaque (src/cache/cache.cpp)
  struct Gate;

 private:
  friend struct CacheAccess;
  Shard& shard_of(std::uint64_t h);
  bool over_limit() const;
  bool evict_until_ok(std::size_t from_shard);
  bool evict_one(Shard& s);
  void account(Shard& s, std::int64_t delta);
  std::uint32_t lru_now() const { return clock_s_.load(std::memory_order_relaxed); }

  void expire_shard(Shard& s, int rounds);
  std::unique_ptr<Gate> gate_;  // single mode; declared before the shards, whose locks use it
  std::vector<std::unique_ptr<Shard>> shards_;
  std::size_t expire_at_ = 0;  // expire_slice: the next shard
  unsigned shard_bits_ = 0;
  std::atomic<std::int64_t> used_{0};
  std::atomic<std::uint32_t> clock_s_{0};
  std::atomic<std::uint64_t> evict_rr_{0};
  mutable std::mutex cfg_mu_;
  Settings cfg_;
  std::atomic<std::uint64_t> max_memory_{0};
  std::atomic<std::uint8_t> policy_{static_cast<std::uint8_t>(Policy::allkeys_lru)};
  std::atomic<std::uint64_t> max_value_{512ull << 20};
  std::atomic<std::uint32_t> samples_{5}, lfu_log_factor_{10}, lfu_decay_min_{1};
  std::atomic<std::uint64_t> oom_rejections_{0};
  std::atomic<bool> loading_{false};
  std::atomic<bool> walking_{false};
  Snapshots* snapshots_ = nullptr;
  std::mutex renamed_mu_;
  std::unordered_set<std::string> renamed_;
  std::size_t renamed_bytes_ = 0;
  std::uint64_t renamed_missed_ = 0;
  void note_renamed(std::string_view from, std::string_view to, bool passed);
  void wake(std::string_view key);
  std::atomic<std::uint32_t> waiters_{0};
  std::mutex wait_mu_;
  std::uint64_t wait_seq_ = 0;
  std::unordered_multimap<std::string, std::pair<std::uint64_t, std::shared_ptr<std::function<void()>>>> wait_map_;
  PubSub pubsub_;
  std::jthread worker_;
  std::mutex wmu_;
  std::condition_variable_any wcv_;
};

}  // namespace rstratix::cache
