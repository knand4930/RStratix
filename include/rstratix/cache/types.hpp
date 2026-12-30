#pragma once
// Collection values of the cache: hashes, lists, sets and sorted sets. A key holding a
// collection stores a pointer to one of these objects; every method runs under the key's
// shard lock (see Cache::with). Memory is tracked per object (mem()) so the cache's limit
// and eviction cover collections exactly like strings.
//
// Encodings. Small collections (at most `compact_max_entries` elements, each at most
// `compact_max_value` bytes) are one packed buffer of length-prefixed elements, scanned
// linearly: a few bytes of overhead per element. Larger hashes and sets switch to an
// open-addressing table whose fields are single allocations; lists are chains of packed
// chunks; large sorted sets add an ordered chunk index next to their member table.
#include <atomic>
#include <cstdint>
#include <deque>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "rstratix/cache/cache.hpp"

namespace rstratix::cache {

// Thresholds of the compact encodings (Cache::configure sets them; Redis defaults).
struct CompactLimits {
  static inline std::atomic<std::uint32_t> max_entries{128};
  static inline std::atomic<std::uint32_t> max_value{64};
};

class Obj {
 public:
  explicit Obj(Type t) : type_(t) {}
  virtual ~Obj() = default;
  Type type() const { return type_; }
  virtual std::size_t size() const = 0;  // elements
  virtual std::size_t mem() const = 0;   // heap bytes held (approximately the allocator's)
  virtual Obj* clone() const = 0;
  virtual std::string_view encoding() const = 0;
  // For snapshots: appends the elements from position `at` (0 = the first; an opaque number)
  // until at least `max_bytes` were written, and counts them in `n`. True when all are written.
  // Positions stay valid while the object is unchanged.
  virtual bool dump(std::string& out, std::uint64_t& at, std::uint32_t& n, std::size_t max_bytes) const = 0;
  // Adds `n` elements written by dump(), taking them off the front of `in`. False: not valid.
  virtual bool load(std::string_view& in, std::uint32_t n) = 0;

 private:
  Type type_;
};
Obj* new_obj(Type t);  // an empty collection
// Lengths in snapshots: 7 bits per byte, low ones first.
void put_varint(std::string& out, std::uint64_t n);
bool get_varint(std::string_view& in, std::uint64_t& n);
bool get_bytes(std::string_view& in, std::string_view& v);  // a length, then as many bytes

// Field -> value map (values may be absent: sets). Views returned stay valid until the
// next mutation.
class FieldMap {
 public:
  explicit FieldMap(bool values) : buf_{nullptr, 0, 0}, values_(values) {}
  ~FieldMap();
  FieldMap(const FieldMap&) = delete;
  FieldMap& operator=(const FieldMap&) = delete;

  std::size_t size() const { return n_; }
  std::size_t mem() const;
  bool compact() const { return !bits_; }
  std::optional<std::string_view> find(std::string_view k) const;
  // Inserts or overwrites; true when the field is new. if_absent: never overwrites.
  bool put(std::string_view k, std::string_view v, bool if_absent = false);
  bool erase(std::string_view k);
  void for_each(FnRef<void(std::string_view, std::string_view)> f) const;
  // i-th element in storage order (0 <= i < size()); O(1) average in the table encoding
  // via random probing, so use random() for sampling.
  std::pair<std::string_view, std::string_view> random(std::uint64_t& rng) const;
  // Cursor iteration (0 starts; returns 0 when done).
  std::uint64_t scan(std::uint64_t cursor, std::size_t count, FnRef<void(std::string_view, std::string_view)> f) const;
  // Big encoding only: the stored entry of a field (stable until the field is erased) and
  // its key / value views. Sorted sets index their members by these pointers.
  const char* entry(std::string_view k) const;
  static std::string_view entry_key(const char* e);
  static std::string_view entry_val(const char* e);
  void to_table();  // switch to the table encoding
  bool dump(std::string& out, std::uint64_t& at, std::uint32_t& n, std::size_t max_bytes) const;

 private:
  // 24 bytes, because a cache can hold millions of small collections: what only one of the two
  // encodings needs shares its place.
  struct Buf {  // compact: [len][field][len][value]..., `cap` bytes allocated
    char* p;
    std::uint32_t n, cap;
    std::string_view view() const { return {p, n}; }
  };
  struct Table {
    std::uint64_t* slots;  // 48-bit entry pointer | 16-bit hash tag
    std::size_t entry_bytes;  // allocator bytes of the entries
  };
  union {
    Buf buf_;
    Table t_;
  };
  std::uint32_t n_ = 0;
  bool values_;
  std::uint8_t bits_ = 0;  // table: log2 of its slots; 0 = compact
  std::size_t mask() const { return (std::size_t{1} << bits_) - 1; }
  void buf_resize(std::size_t cap);
  // Replaces `len` bytes at `pos` of the compact buffer.
  void buf_splice(std::size_t pos, std::size_t len, std::string_view with);
  std::size_t find_slot(std::string_view k, std::uint64_t h) const;
  void grow_if_needed();
  void rehash(std::size_t cap);
  void erase_slot(std::size_t i);
  friend class ZSetObj;
};

class HashObj final : public Obj {
 public:
  HashObj() : Obj(Type::hash), m_(true) {}
  std::size_t size() const override { return m_.size(); }
  std::size_t mem() const override { return sizeof(*this) + m_.mem(); }
  Obj* clone() const override;
  bool dump(std::string& out, std::uint64_t& at, std::uint32_t& n, std::size_t max_bytes) const override;
  bool load(std::string_view& in, std::uint32_t n) override;
  std::string_view encoding() const override { return m_.compact() ? "listpack" : "hashtable"; }
  FieldMap& map() { return m_; }
  const FieldMap& map() const { return m_; }

 private:
  FieldMap m_;
};

class SetObj final : public Obj {
 public:
  SetObj() : Obj(Type::set), m_(false) {}
  std::size_t size() const override { return m_.size(); }
  std::size_t mem() const override { return sizeof(*this) + m_.mem(); }
  Obj* clone() const override;
  bool dump(std::string& out, std::uint64_t& at, std::uint32_t& n, std::size_t max_bytes) const override;
  bool load(std::string_view& in, std::uint32_t n) override;
  std::string_view encoding() const override { return m_.compact() ? "listpack" : "hashtable"; }
  FieldMap& map() { return m_; }
  const FieldMap& map() const { return m_; }

 private:
  FieldMap m_;
};

// Doubly-ended list: a chain of packed chunks (each element is [len][bytes][len reversed],
// so chunks are walkable from both ends). Pushes and pops at either end are O(1).
class ListObj final : public Obj {
 public:
  ListObj() : Obj(Type::list) {}
  std::size_t size() const override { return n_; }
  std::size_t mem() const override { return sizeof(*this) + bytes_; }
  Obj* clone() const override;
  bool dump(std::string& out, std::uint64_t& at, std::uint32_t& n, std::size_t max_bytes) const override;
  bool load(std::string_view& in, std::uint32_t n) override;
  std::string_view encoding() const override { return chunks_.size() <= 1 ? "listpack" : "quicklist"; }

  void push_back(std::string_view v);
  void push_front(std::string_view v);
  // The popped value is handed to f before it is removed.
  bool pop_front(FnRef<void(std::string_view)> f);
  bool pop_back(FnRef<void(std::string_view)> f);
  std::optional<std::string_view> index(std::int64_t i) const;
  bool set(std::int64_t i, std::string_view v);
  // Elements start..stop (inclusive, negative from the end, clamped like LRANGE).
  void range(std::int64_t start, std::int64_t stop, FnRef<void(std::string_view)> f) const;
  void trim(std::int64_t start, std::int64_t stop);
  // count > 0: first count matches from the head; < 0: from the tail; 0: all.
  std::size_t remove(std::string_view v, std::int64_t count);
  // Inserts before / after the first pivot; false when the pivot is missing.
  bool insert(std::string_view pivot, std::string_view v, bool after);
  // Positions of matches (LPOS): rank 1 = first match from the head, -1 = from the tail.
  void positions(std::string_view v, std::int64_t rank, std::size_t count, std::size_t maxlen, FnRef<void(std::int64_t)> f) const;

 private:
  struct Chunk {
    std::string buf;  // elements live in buf[head, buf.size())
    std::uint32_t head = 0, n = 0;
  };
  std::deque<Chunk> chunks_;
  std::size_t n_ = 0, bytes_ = 0;
  std::size_t chunk_cost(const Chunk& c) const { return sizeof(Chunk) + (c.buf.capacity() > 15 ? c.buf.capacity() + 1 : 0); }
  void rebuild(std::size_t ci, std::string&& body, std::uint32_t n);  // replaces chunk ci's elements
  void drop_chunk(std::size_t ci);
  void split_if_large(std::size_t ci);
};

// Score bounds of ZRANGEBYSCORE / ZCOUNT ("(" makes a bound exclusive; -inf / +inf).
struct ScoreRange {
  double min = 0, max = 0;
  bool min_ex = false, max_ex = false;
  bool below_max(double s) const { return max_ex ? s < max : s <= max; }
  bool above_min(double s) const { return min_ex ? s > min : s >= min; }
};

class ZSetObj final : public Obj {
 public:
  ZSetObj() : Obj(Type::zset), m_(true) {}
  std::size_t size() const override { return m_.size(); }
  std::size_t mem() const override;
  Obj* clone() const override;
  bool dump(std::string& out, std::uint64_t& at, std::uint32_t& n, std::size_t max_bytes) const override;
  bool load(std::string_view& in, std::uint32_t n) override;
  std::string_view encoding() const override { return m_.compact() ? "listpack" : "skiplist"; }

  struct AddFlags {
    bool nx = false, xx = false, gt = false, lt = false, incr = false;
  };
  enum class AddResult { unchanged, added, updated, nan };
  // Adds or updates member; `score` holds the delta with incr and returns the new score.
  AddResult add(std::string_view member, double& score, const AddFlags& f);
  std::optional<double> score(std::string_view member) const;
  bool remove(std::string_view member);
  std::optional<std::size_t> rank(std::string_view member, bool rev) const;
  // Visits ranks [from, to] (inclusive, already clamped) in order or reversed.
  void range_rank(std::size_t from, std::size_t to, bool rev, FnRef<void(std::string_view, double)> f) const;
  // Rank of the first element with score >= (or >) the bound.
  std::size_t lower_rank(double score, bool exclusive) const;
  std::size_t count(const ScoreRange& r) const;
  // Removes ranks [from, to] (clamped); returns how many.
  std::size_t remove_range(std::size_t from, std::size_t to);
  std::uint64_t scan(std::uint64_t cursor, std::size_t count, FnRef<void(std::string_view, double)> f) const;
  std::pair<std::string_view, double> random(std::uint64_t& rng) const;

 private:
  struct Item {
    double score;
    const char* e;  // member entry in m_ (table encoding)
  };
  FieldMap m_;  // member -> score, 8 bytes (compact: whole numbers in fewer; sorted by score, member)
  struct Index {
    std::vector<std::vector<Item>> chunks;  // in order
    std::size_t cap = 0;                    // bytes held by them
  };
  std::unique_ptr<Index> idx_;  // table encoding only
  static bool less(double sa, std::string_view ma, double sb, std::string_view mb) {
    return sa < sb || (sa == sb && ma < mb);
  }
  void to_table();
  void idx_insert(double s, const char* e);
  void idx_erase(double s, std::string_view m);
  void recount_idx();
  // compact encoding helpers: decode the sorted packed buffer
  struct CItem {
    double s;
    std::string_view m;
  };
  std::vector<CItem> citems() const;
  void cstore(const std::vector<std::pair<double, std::string>>& items);
};

// Parses a Redis score ("1.5", "-inf", "+inf"); false on garbage or NaN.
bool parse_score(std::string_view s, double& out);
// Formats a score like Redis (shortest round-trip form; inf / -inf).
std::string format_score(double v);

}  // namespace rstratix::cache
