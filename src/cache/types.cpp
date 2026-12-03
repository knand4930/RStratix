#include "rstratix/cache/types.hpp"

#include <malloc.h>

#include <algorithm>
#include <bit>
#include <charconv>
#include <cmath>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <new>

namespace rstratix::cache {

namespace {

constexpr std::uint64_t kPtrMask = (std::uint64_t{1} << 48) - 1;
constexpr std::size_t kMinTable = 8;
constexpr std::size_t kListChunk = 8192;  // packed list chunk body (Redis: list-max-listpack-size -2)
constexpr std::size_t kZChunk = 256;      // sorted set index chunk (items)

// LEB128 lengths.
inline void put_len(std::string& b, std::size_t n) {
  while (n >= 0x80) {
    b.push_back(static_cast<char>((n & 0x7F) | 0x80));
    n >>= 7;
  }
  b.push_back(static_cast<char>(n));
}
inline std::size_t get_len(const char*& p) {
  std::size_t n = 0;
  for (int sh = 0;; sh += 7) {
    auto c = static_cast<unsigned char>(*p++);
    n |= static_cast<std::size_t>(c & 0x7F) << sh;
    if (!(c & 0x80)) return n;
  }
}
inline std::size_t len_size(std::size_t n) {
  std::size_t k = 1;
  while (n >= 0x80) n >>= 7, ++k;
  return k;
}
// Reversed length after a list element: read backwards from the element's end.
inline void put_back_len(std::string& b, std::size_t n) {
  char tmp[10];
  std::size_t k = 0;
  while (n >= 0x80) {
    tmp[k++] = static_cast<char>((n & 0x7F) | 0x80);
    n >>= 7;
  }
  tmp[k++] = static_cast<char>(n);
  for (std::size_t i = k; i-- > 0;) b.push_back(tmp[i]);
}
inline std::size_t get_back_len(const char*& q) {  // q: one past the element; moves to the backlen start
  std::size_t n = 0;
  for (int sh = 0;; sh += 7) {
    auto c = static_cast<unsigned char>(*--q);
    n |= static_cast<std::size_t>(c & 0x7F) << sh;
    if (!(c & 0x80)) return n;
  }
}
inline std::size_t elem_size(std::size_t len) { return 2 * len_size(len) + len; }
inline void put_elem(std::string& b, std::string_view v) {
  put_len(b, v.size());
  b.append(v);
  put_back_len(b, v.size());
}
inline std::size_t str_cost(const std::string& s) { return s.capacity() > 15 ? s.capacity() + 1 : 0; }

inline std::uint64_t next_rand(std::uint64_t& s) {
  s ^= s >> 12;
  s ^= s << 25;
  s ^= s >> 27;
  return s * 0x2545F4914F6CDD1DULL;
}

inline char* eptr(std::uint64_t slot) { return reinterpret_cast<char*>(static_cast<std::uintptr_t>(slot & kPtrMask)); }
inline std::uint32_t rd32(const char* p) {
  std::uint32_t v;
  std::memcpy(&v, p, 4);
  return v;
}

double rd_score(std::string_view v) {
  double d = 0;
  if (v.size() == 8) std::memcpy(&d, v.data(), 8);
  return d;
}
std::string_view score_bytes(const double& d) { return {reinterpret_cast<const char*>(&d), 8}; }

}  // namespace

// ---------------------------------------------------------------- scores
bool parse_score(std::string_view s, double& out) {
  if (s.empty() || s.size() > 256) return false;
  auto lower = [&](std::string_view w) {
    return s.size() == w.size() && std::equal(s.begin(), s.end(), w.begin(), [](char a, char b) {
             return std::tolower(static_cast<unsigned char>(a)) == b;
           });
  };
  if (lower("inf") || lower("+inf") || lower("infinity") || lower("+infinity")) return out = std::numeric_limits<double>::infinity(), true;
  if (lower("-inf") || lower("-infinity")) return out = -std::numeric_limits<double>::infinity(), true;
  if (std::isspace(static_cast<unsigned char>(s[0]))) return false;
  std::string t(s);
  char* end = nullptr;
  out = std::strtod(t.c_str(), &end);
  return end == t.c_str() + t.size() && !std::isnan(out);
}
std::string format_score(double v) {
  if (std::isinf(v)) return v > 0 ? "inf" : "-inf";
  char b[32];
  auto r = std::to_chars(b, b + sizeof b, v);
  return std::string(b, static_cast<std::size_t>(r.ptr - b));
}

// ---------------------------------------------------------------- FieldMap
FieldMap::~FieldMap() {
  if (!slots_) return;
  for (std::size_t i = 0; i <= mask_; ++i)
    if (slots_[i]) std::free(eptr(slots_[i]));
  std::free(slots_);
}

std::size_t FieldMap::mem() const {
  if (!slots_) return str_cost(buf_);
  return (mask_ + 1) * sizeof(std::uint64_t) + entry_bytes_;
}

std::string_view FieldMap::entry_key(const char* e) { return {e + 8, rd32(e)}; }
std::string_view FieldMap::entry_val(const char* e) { return {e + 8 + rd32(e), rd32(e + 4)}; }

std::size_t FieldMap::find_slot(std::string_view k, std::uint64_t h) const {
  std::size_t i = h & mask_;
  std::uint64_t tag = h & ~kPtrMask;
  for (;;) {
    auto v = slots_[i];
    if (!v) return static_cast<std::size_t>(-1);
    if ((v & ~kPtrMask) == tag) {
      const char* e = eptr(v);
      if (rd32(e) == k.size() && std::memcmp(e + 8, k.data(), k.size()) == 0) return i;
    }
    i = (i + 1) & mask_;
  }
}

void FieldMap::rehash(std::size_t cap) {
  auto* n = static_cast<std::uint64_t*>(std::calloc(cap, sizeof(std::uint64_t)));
  if (!n) throw std::bad_alloc();
  std::size_t mask = cap - 1;
  if (slots_) {
    for (std::size_t i = 0; i <= mask_; ++i) {
      auto v = slots_[i];
      if (!v) continue;
      std::size_t j = Cache::hash(entry_key(eptr(v))) & mask;
      while (n[j]) j = (j + 1) & mask;
      n[j] = v;
    }
    std::free(slots_);
  }
  slots_ = n;
  mask_ = mask;
}

void FieldMap::grow_if_needed() {
  if ((n_ + 1) * 5 > (mask_ + 1) * 4) rehash((mask_ + 1) * 2);
}

void FieldMap::to_table() {
  if (slots_) return;
  std::string old = std::move(buf_);
  buf_ = std::string();
  std::size_t cap = std::max(kMinTable, std::bit_ceil(static_cast<std::size_t>(n_) * 5 / 4 + 1));
  slots_ = nullptr;
  rehash(cap);
  std::uint32_t count = n_;
  n_ = 0;
  const char* p = old.data();
  for (std::uint32_t i = 0; i < count; ++i) {
    std::size_t kl = get_len(p);
    std::string_view k(p, kl);
    p += kl;
    std::string_view v;
    if (values_) {
      std::size_t vl = get_len(p);
      v = {p, vl};
      p += vl;
    }
    put(k, v);
  }
}

std::optional<std::string_view> FieldMap::find(std::string_view k) const {
  if (slots_) {
    auto i = find_slot(k, Cache::hash(k));
    if (i == static_cast<std::size_t>(-1)) return std::nullopt;
    return entry_val(eptr(slots_[i]));
  }
  const char* p = buf_.data();
  for (std::uint32_t i = 0; i < n_; ++i) {
    std::size_t kl = get_len(p);
    bool hit = kl == k.size() && std::memcmp(p, k.data(), kl) == 0;
    p += kl;
    std::string_view v;
    if (values_) {
      std::size_t vl = get_len(p);
      v = {p, vl};
      p += vl;
    }
    if (hit) return v;
  }
  return std::nullopt;
}

const char* FieldMap::entry(std::string_view k) const {
  if (!slots_) return nullptr;
  auto i = find_slot(k, Cache::hash(k));
  return i == static_cast<std::size_t>(-1) ? nullptr : eptr(slots_[i]);
}

bool FieldMap::put(std::string_view k, std::string_view v, bool if_absent) {
  if (!values_) v = {};
  if (!slots_) {
    // compact: look for the field
    const char* p = buf_.data();
    for (std::uint32_t i = 0; i < n_; ++i) {
      const char* start = p;
      std::size_t kl = get_len(p);
      bool hit = kl == k.size() && std::memcmp(p, k.data(), kl) == 0;
      p += kl;
      if (values_) {
        const char* vstart = p;
        std::size_t vl = get_len(p);
        p += vl;
        if (hit) {
          if (if_absent) return false;
          if (v.size() > CompactLimits::max_value.load(std::memory_order_relaxed)) break;  // convert below
          std::string enc;
          put_len(enc, v.size());
          enc.append(v);
          buf_.replace(static_cast<std::size_t>(vstart - buf_.data()), static_cast<std::size_t>(p - vstart), enc);
          return false;
        }
      } else if (hit) {
        return false;
      }
      (void)start;
    }
    bool fits = n_ + 1 <= CompactLimits::max_entries.load(std::memory_order_relaxed) &&
                k.size() <= CompactLimits::max_value.load(std::memory_order_relaxed) &&
                v.size() <= CompactLimits::max_value.load(std::memory_order_relaxed);
    if (fits) {
      put_len(buf_, k.size());
      buf_.append(k);
      if (values_) {
        put_len(buf_, v.size());
        buf_.append(v);
      }
      ++n_;
      return true;
    }
    to_table();
  }
  auto h = Cache::hash(k);
  auto i = find_slot(k, h);
  std::size_t need = 8 + k.size() + v.size();
  if (i != static_cast<std::size_t>(-1)) {
    if (if_absent) return false;
    char* e = eptr(slots_[i]);
    std::size_t have = ::malloc_usable_size(e);
    if (have >= need && have <= need * 2 + 32) {
      std::uint32_t vl = static_cast<std::uint32_t>(v.size());
      std::memcpy(e + 4, &vl, 4);
      if (!v.empty()) std::memmove(e + 8 + k.size(), v.data(), v.size());
      return false;
    }
    auto* n = static_cast<char*>(std::malloc(need));
    if (!n) throw std::bad_alloc();
    std::uint32_t kl = static_cast<std::uint32_t>(k.size()), vl = static_cast<std::uint32_t>(v.size());
    std::memcpy(n, &kl, 4);
    std::memcpy(n + 4, &vl, 4);
    std::memcpy(n + 8, k.data(), k.size());
    if (!v.empty()) std::memcpy(n + 8 + k.size(), v.data(), v.size());
    entry_bytes_ += ::malloc_usable_size(n);
    entry_bytes_ -= have;
    std::free(e);
    slots_[i] = (slots_[i] & ~kPtrMask) | (static_cast<std::uint64_t>(reinterpret_cast<std::uintptr_t>(n)) & kPtrMask);
    return false;
  }
  grow_if_needed();
  auto* n = static_cast<char*>(std::malloc(need));
  if (!n) throw std::bad_alloc();
  std::uint32_t kl = static_cast<std::uint32_t>(k.size()), vl = static_cast<std::uint32_t>(v.size());
  std::memcpy(n, &kl, 4);
  std::memcpy(n + 4, &vl, 4);
  std::memcpy(n + 8, k.data(), k.size());
  if (!v.empty()) std::memcpy(n + 8 + k.size(), v.data(), v.size());
  entry_bytes_ += ::malloc_usable_size(n);
  std::size_t j = h & mask_;
  while (slots_[j]) j = (j + 1) & mask_;
  slots_[j] = (static_cast<std::uint64_t>(reinterpret_cast<std::uintptr_t>(n)) & kPtrMask) | (h & ~kPtrMask);
  ++n_;
  return true;
}

void FieldMap::erase_slot(std::size_t i) {
  char* e = eptr(slots_[i]);
  entry_bytes_ -= ::malloc_usable_size(e);
  std::free(e);
  slots_[i] = 0;
  --n_;
  std::size_t j = i;
  for (;;) {
    j = (j + 1) & mask_;
    auto v = slots_[j];
    if (!v) break;
    std::size_t k = Cache::hash(entry_key(eptr(v))) & mask_;
    bool stays = i <= j ? (i < k && k <= j) : (i < k || k <= j);
    if (stays) continue;
    slots_[i] = v;
    slots_[j] = 0;
    i = j;
  }
  if (mask_ + 1 > kMinTable && static_cast<std::size_t>(n_) * 8 < mask_ + 1)
    rehash(std::max(kMinTable, std::bit_ceil(static_cast<std::size_t>(n_) * 2 + 1)));
}

bool FieldMap::erase(std::string_view k) {
  if (slots_) {
    auto i = find_slot(k, Cache::hash(k));
    if (i == static_cast<std::size_t>(-1)) return false;
    erase_slot(i);
    return true;
  }
  const char* p = buf_.data();
  for (std::uint32_t i = 0; i < n_; ++i) {
    const char* start = p;
    std::size_t kl = get_len(p);
    bool hit = kl == k.size() && std::memcmp(p, k.data(), kl) == 0;
    p += kl;
    if (values_) {
      std::size_t vl = get_len(p);
      p += vl;
    }
    if (hit) {
      buf_.erase(static_cast<std::size_t>(start - buf_.data()), static_cast<std::size_t>(p - start));
      --n_;
      if (buf_.capacity() > 64 && buf_.capacity() > buf_.size() * 4) buf_.shrink_to_fit();
      return true;
    }
  }
  return false;
}

void FieldMap::for_each(FnRef<void(std::string_view, std::string_view)> f) const {
  if (slots_) {
    for (std::size_t i = 0; i <= mask_; ++i)
      if (slots_[i]) f(entry_key(eptr(slots_[i])), entry_val(eptr(slots_[i])));
    return;
  }
  const char* p = buf_.data();
  for (std::uint32_t i = 0; i < n_; ++i) {
    std::size_t kl = get_len(p);
    std::string_view k(p, kl);
    p += kl;
    std::string_view v;
    if (values_) {
      std::size_t vl = get_len(p);
      v = {p, vl};
      p += vl;
    }
    f(k, v);
  }
}

std::pair<std::string_view, std::string_view> FieldMap::random(std::uint64_t& rng) const {
  if (slots_) {
    std::size_t i = next_rand(rng) & mask_;
    while (!slots_[i]) i = (i + 1) & mask_;
    return {entry_key(eptr(slots_[i])), entry_val(eptr(slots_[i]))};
  }
  std::uint32_t target = static_cast<std::uint32_t>(next_rand(rng) % n_);
  const char* p = buf_.data();
  for (std::uint32_t i = 0;; ++i) {
    std::size_t kl = get_len(p);
    std::string_view k(p, kl);
    p += kl;
    std::string_view v;
    if (values_) {
      std::size_t vl = get_len(p);
      v = {p, vl};
      p += vl;
    }
    if (i == target) return {k, v};
  }
}

std::uint64_t FieldMap::scan(std::uint64_t cursor, std::size_t count, FnRef<void(std::string_view, std::string_view)> f) const {
  if (!slots_) {
    for_each(f);
    return 0;
  }
  std::size_t i = static_cast<std::size_t>(cursor), seen = 0;
  for (; i <= mask_ && seen < count; ++i)
    if (slots_[i]) {
      f(entry_key(eptr(slots_[i])), entry_val(eptr(slots_[i])));
      ++seen;
    }
  return i > mask_ ? 0 : i;
}

Obj* HashObj::clone() const {
  auto* o = new HashObj;
  m_.for_each([&](std::string_view k, std::string_view v) { o->m_.put(k, v); });
  return o;
}
Obj* SetObj::clone() const {
  auto* o = new SetObj;
  m_.for_each([&](std::string_view k, std::string_view) { o->m_.put(k, {}); });
  return o;
}

// ---------------------------------------------------------------- ListObj
Obj* ListObj::clone() const {
  auto* o = new ListObj;
  o->chunks_ = chunks_;
  o->n_ = n_;
  o->bytes_ = 0;
  for (auto& c : o->chunks_) o->bytes_ += o->chunk_cost(c);
  return o;
}

void ListObj::drop_chunk(std::size_t ci) {
  bytes_ -= chunk_cost(chunks_[ci]);
  chunks_.erase(chunks_.begin() + static_cast<std::ptrdiff_t>(ci));
}

void ListObj::rebuild(std::size_t ci, std::string&& body, std::uint32_t n) {
  auto& c = chunks_[ci];
  bytes_ -= chunk_cost(c);
  n_ = n_ - c.n + n;
  c.buf = std::move(body);
  c.head = 0;
  c.n = n;
  if (!n) {
    bytes_ += chunk_cost(c);
    drop_chunk(ci);
    return;
  }
  bytes_ += chunk_cost(c);
}

void ListObj::split_if_large(std::size_t ci) {
  auto& c = chunks_[ci];
  if (c.buf.size() - c.head <= 2 * kListChunk || c.n < 2) return;
  // split near the middle of the body
  const char* base = c.buf.data() + c.head;
  const char* p = base;
  const char* end = c.buf.data() + c.buf.size();
  std::uint32_t k = 0;
  std::size_t half = static_cast<std::size_t>(end - base) / 2;
  while (p < end && static_cast<std::size_t>(p - base) < half) {
    std::size_t l = get_len(p);
    p += l + len_size(l);
    ++k;
  }
  if (k == 0 || k == c.n) return;
  Chunk second;
  second.buf.assign(p, end);
  second.n = c.n - k;
  std::string first(base, p);
  std::uint32_t total = c.n;
  bytes_ -= chunk_cost(c);
  c.buf = std::move(first);
  c.head = 0;
  c.n = k;
  bytes_ += chunk_cost(c);
  bytes_ += chunk_cost(second);
  chunks_.insert(chunks_.begin() + static_cast<std::ptrdiff_t>(ci) + 1, std::move(second));
  (void)total;
}

void ListObj::push_back(std::string_view v) {
  std::size_t enc = elem_size(v.size());
  if (chunks_.empty() || (chunks_.back().n && chunks_.back().buf.size() - chunks_.back().head + enc > kListChunk)) {
    chunks_.emplace_back();
    bytes_ += chunk_cost(chunks_.back());
  }
  auto& c = chunks_.back();
  bytes_ -= chunk_cost(c);
  put_elem(c.buf, v);
  ++c.n;
  ++n_;
  bytes_ += chunk_cost(c);
}

void ListObj::push_front(std::string_view v) {
  if (chunks_.empty()) return push_back(v);
  std::size_t enc = elem_size(v.size());
  auto& c = chunks_.front();
  std::size_t used = c.buf.size() - c.head;
  if (c.head >= enc) {
    std::string e;
    put_elem(e, v);
    c.head -= static_cast<std::uint32_t>(enc);
    std::memcpy(c.buf.data() + c.head, e.data(), enc);
    ++c.n;
    ++n_;
    return;
  }
  if (used + enc <= kListChunk || !c.n) {
    // rebuild with free room in front (doubling, so repeated LPUSHes stay amortized O(1))
    std::size_t slack = std::min(kListChunk > used + enc ? kListChunk - used - enc : 0, used + enc);
    std::string nb;
    nb.reserve(slack + enc + used);
    nb.append(slack, '\0');
    put_elem(nb, v);
    nb.append(c.buf, c.head, used);
    bytes_ -= chunk_cost(c);
    c.buf = std::move(nb);
    c.head = static_cast<std::uint32_t>(slack);
    ++c.n;
    ++n_;
    bytes_ += chunk_cost(c);
    return;
  }
  Chunk nc;
  std::size_t slack = enc < kListChunk ? std::min(kListChunk - enc, std::max<std::size_t>(256, enc * 8)) : 0;
  nc.buf.reserve(slack + enc);
  nc.buf.append(slack, '\0');
  put_elem(nc.buf, v);
  nc.head = static_cast<std::uint32_t>(slack);
  nc.n = 1;
  bytes_ += chunk_cost(nc);
  chunks_.push_front(std::move(nc));
  ++n_;
}

bool ListObj::pop_front(FnRef<void(std::string_view)> f) {
  if (chunks_.empty()) return false;
  auto& c = chunks_.front();
  const char* p = c.buf.data() + c.head;
  const char* start = p;
  std::size_t l = get_len(p);
  f({p, l});
  p += l;
  p += len_size(l);
  c.head += static_cast<std::uint32_t>(p - start);
  --c.n;
  --n_;
  if (!c.n) {
    drop_chunk(0);
  } else if (c.head > 1024 && c.head * 2 > c.buf.size()) {
    bytes_ -= chunk_cost(c);
    c.buf.erase(0, c.head);
    c.buf.shrink_to_fit();
    c.head = 0;
    bytes_ += chunk_cost(c);
  }
  return true;
}

bool ListObj::pop_back(FnRef<void(std::string_view)> f) {
  if (chunks_.empty()) return false;
  auto& c = chunks_.back();
  const char* q = c.buf.data() + c.buf.size();
  std::size_t l = get_back_len(q);
  const char* data = q - l;
  f({data, l});
  std::size_t start = static_cast<std::size_t>(data - c.buf.data()) - len_size(l);
  c.buf.resize(start);
  --c.n;
  --n_;
  if (!c.n) {
    drop_chunk(chunks_.size() - 1);
  } else if (c.buf.capacity() > 1024 && c.buf.capacity() > c.buf.size() * 4) {
    bytes_ -= chunk_cost(c);
    c.buf.shrink_to_fit();
    bytes_ += chunk_cost(c);
  }
  return true;
}

std::optional<std::string_view> ListObj::index(std::int64_t i) const {
  auto n = static_cast<std::int64_t>(n_);
  if (i < 0) i += n;
  if (i < 0 || i >= n) return std::nullopt;
  auto k = static_cast<std::size_t>(i);
  for (auto& c : chunks_) {
    if (k >= c.n) {
      k -= c.n;
      continue;
    }
    const char* p = c.buf.data() + c.head;
    for (;;) {
      std::size_t l = get_len(p);
      if (!k--) return std::string_view(p, l);
      p += l + len_size(l);
    }
  }
  return std::nullopt;
}

bool ListObj::set(std::int64_t i, std::string_view v) {
  auto n = static_cast<std::int64_t>(n_);
  if (i < 0) i += n;
  if (i < 0 || i >= n) return false;
  auto k = static_cast<std::size_t>(i);
  for (std::size_t ci = 0; ci < chunks_.size(); ++ci) {
    auto& c = chunks_[ci];
    if (k >= c.n) {
      k -= c.n;
      continue;
    }
    const char* base = c.buf.data() + c.head;
    const char* p = base;
    for (;; --k) {
      const char* s = p;
      std::size_t l = get_len(p);
      p += l + len_size(l);
      if (!k) {
        std::string body;
        body.reserve(c.buf.size() - c.head + v.size());
        body.append(base, s);
        put_elem(body, v);
        body.append(p, std::as_const(c.buf).data() + c.buf.size());
        rebuild(ci, std::move(body), c.n);
        split_if_large(ci);
        return true;
      }
    }
  }
  return false;
}

void ListObj::range(std::int64_t start, std::int64_t stop, FnRef<void(std::string_view)> f) const {
  auto n = static_cast<std::int64_t>(n_);
  if (start < 0) start += n;
  if (stop < 0) stop += n;
  if (start < 0) start = 0;
  if (stop >= n) stop = n - 1;
  if (start > stop || start >= n) return;
  auto skip = static_cast<std::size_t>(start);
  auto take = static_cast<std::size_t>(stop - start + 1);
  for (auto& c : chunks_) {
    if (skip >= c.n) {
      skip -= c.n;
      continue;
    }
    const char* p = c.buf.data() + c.head;
    for (std::uint32_t j = 0; j < c.n && take; ++j) {
      std::size_t l = get_len(p);
      if (skip) --skip;
      else f({p, l}), --take;
      p += l + len_size(l);
    }
    if (!take) return;
  }
}

void ListObj::trim(std::int64_t start, std::int64_t stop) {
  auto n = static_cast<std::int64_t>(n_);
  if (start < 0) start += n;
  if (stop < 0) stop += n;
  if (start < 0) start = 0;
  if (start > stop || start >= n) {
    while (!chunks_.empty()) drop_chunk(chunks_.size() - 1);
    n_ = 0;
    return;
  }
  if (stop >= n) stop = n - 1;
  auto head_drop = static_cast<std::size_t>(start);
  auto tail_drop = static_cast<std::size_t>(n - 1 - stop);
  while (head_drop && head_drop >= chunks_.front().n) {
    head_drop -= chunks_.front().n;
    n_ -= chunks_.front().n;
    drop_chunk(0);
  }
  for (; head_drop; --head_drop) pop_front([](std::string_view) {});
  while (tail_drop && tail_drop >= chunks_.back().n) {
    tail_drop -= chunks_.back().n;
    n_ -= chunks_.back().n;
    drop_chunk(chunks_.size() - 1);
  }
  for (; tail_drop; --tail_drop) pop_back([](std::string_view) {});
}

std::size_t ListObj::remove(std::string_view v, std::int64_t count) {
  std::size_t total = 0;
  if (count < 0) {
    for (auto& c : chunks_) {
      const char* p = c.buf.data() + c.head;
      for (std::uint32_t j = 0; j < c.n; ++j) {
        std::size_t l = get_len(p);
        total += std::string_view(p, l) == v;
        p += l + len_size(l);
      }
    }
  }
  // remove matches with ordinal in [lo, hi)
  std::size_t lo = 0, hi = std::numeric_limits<std::size_t>::max();
  if (count > 0) hi = static_cast<std::size_t>(count);
  if (count < 0) {
    auto want = static_cast<std::size_t>(-(count + 1)) + 1;
    lo = total > want ? total - want : 0;
  }
  std::size_t ord = 0, removed = 0;
  for (std::size_t ci = 0; ci < chunks_.size();) {
    auto& c = chunks_[ci];
    const char* p = c.buf.data() + c.head;
    const char* end = c.buf.data() + c.buf.size();
    std::string body;
    bool changed = false;
    std::uint32_t kept = 0;
    const char* copied = p;
    for (std::uint32_t j = 0; j < c.n; ++j) {
      const char* s = p;
      std::size_t l = get_len(p);
      bool hit = std::string_view(p, l) == v;
      p += l + len_size(l);
      if (hit) {
        bool drop = ord >= lo && ord < hi;
        ++ord;
        if (drop) {
          if (!changed) body.reserve(static_cast<std::size_t>(end - copied)), changed = true;
          body.append(copied, s);
          copied = p;
          ++removed;
          continue;
        }
      }
      ++kept;
    }
    if (changed) {
      body.append(copied, end);
      std::size_t before = chunks_.size();
      rebuild(ci, std::move(body), kept);
      if (chunks_.size() < before) continue;  // chunk emptied and dropped
    }
    ++ci;
    if (ord >= hi) break;
  }
  return removed;
}

bool ListObj::insert(std::string_view pivot, std::string_view v, bool after) {
  for (std::size_t ci = 0; ci < chunks_.size(); ++ci) {
    auto& c = chunks_[ci];
    const char* base = c.buf.data() + c.head;
    const char* p = base;
    for (std::uint32_t j = 0; j < c.n; ++j) {
      const char* s = p;
      std::size_t l = get_len(p);
      bool hit = std::string_view(p, l) == pivot;
      p += l + len_size(l);
      if (!hit) continue;
      const char* at = after ? p : s;
      std::string body;
      body.reserve(c.buf.size() - c.head + elem_size(v.size()));
      body.append(base, at);
      put_elem(body, v);
      body.append(at, std::as_const(c.buf).data() + c.buf.size());
      rebuild(ci, std::move(body), c.n + 1);
      split_if_large(ci);
      return true;
    }
  }
  return false;
}

void ListObj::positions(std::string_view v, std::int64_t rank, std::size_t count, std::size_t maxlen, FnRef<void(std::int64_t)> f) const {
  std::size_t found = 0, compared = 0;
  std::int64_t skip = (rank > 0 ? rank : -rank) - 1;
  if (rank > 0) {
    std::int64_t idx = 0;
    for (auto& c : chunks_) {
      const char* p = c.buf.data() + c.head;
      for (std::uint32_t j = 0; j < c.n; ++j, ++idx) {
        if (maxlen && compared++ >= maxlen) return;
        std::size_t l = get_len(p);
        if (std::string_view(p, l) == v) {
          if (skip) --skip;
          else {
            f(idx);
            if (count && ++found >= count) return;
          }
        }
        p += l + len_size(l);
      }
    }
    return;
  }
  auto idx = static_cast<std::int64_t>(n_) - 1;
  for (auto it = chunks_.rbegin(); it != chunks_.rend(); ++it) {
    const char* begin = it->buf.data() + it->head;
    const char* q = it->buf.data() + it->buf.size();
    while (q > begin) {
      if (maxlen && compared++ >= maxlen) return;
      std::size_t l = get_back_len(q);
      q -= l;
      std::string_view e(q, l);
      q -= len_size(l);
      if (e == v) {
        if (skip) --skip;
        else {
          f(idx);
          if (count && ++found >= count) return;
        }
      }
      --idx;
    }
  }
}

// ---------------------------------------------------------------- ZSetObj
std::size_t ZSetObj::mem() const {
  return sizeof(*this) + m_.mem() + idx_cap_ + idx_.capacity() * sizeof(std::vector<Item>);
}

void ZSetObj::recount_idx() {
  idx_cap_ = 0;
  for (auto& c : idx_) idx_cap_ += c.capacity() * sizeof(Item);
}

std::vector<ZSetObj::CItem> ZSetObj::citems() const {
  std::vector<CItem> v;
  v.reserve(m_.n_);
  const char* p = m_.buf_.data();
  for (std::uint32_t i = 0; i < m_.n_; ++i) {
    std::size_t kl = get_len(p);
    std::string_view k(p, kl);
    p += kl;
    std::size_t vl = get_len(p);
    v.push_back({rd_score({p, vl}), k});
    p += vl;
  }
  return v;
}

void ZSetObj::to_table() {
  auto items = citems();
  std::vector<std::pair<double, std::string>> copy;
  copy.reserve(items.size());
  for (auto& it : items) copy.emplace_back(it.s, std::string(it.m));
  m_.to_table();
  idx_.clear();
  for (auto& [s, m] : copy) {
    if (idx_.empty() || idx_.back().size() >= kZChunk / 2) idx_.emplace_back(), idx_.back().reserve(kZChunk / 2);
    idx_.back().push_back({s, m_.entry(m)});
  }
  recount_idx();
}

namespace {
inline std::string_view mem_of(const char* e) { return FieldMap::entry_key(e); }
}  // namespace

void ZSetObj::idx_insert(double s, const char* e) {
  auto m = mem_of(e);
  if (idx_.empty()) {
    idx_.emplace_back();
    idx_.back().push_back({s, e});
    recount_idx();
    return;
  }
  // first chunk whose last item is >= the new one
  auto cit = std::partition_point(idx_.begin(), idx_.end(), [&](const std::vector<Item>& c) {
    return less(c.back().score, mem_of(c.back().e), s, m);
  });
  if (cit == idx_.end()) --cit;
  auto& c = *cit;
  auto pos = std::partition_point(c.begin(), c.end(), [&](const Item& x) { return less(x.score, mem_of(x.e), s, m); });
  idx_cap_ -= c.capacity() * sizeof(Item);
  c.insert(pos, {s, e});
  idx_cap_ += c.capacity() * sizeof(Item);
  if (c.size() > kZChunk) {
    std::vector<Item> second(c.begin() + static_cast<std::ptrdiff_t>(c.size() / 2), c.end());
    c.resize(c.size() / 2);
    c.shrink_to_fit();
    idx_.insert(cit + 1, std::move(second));
    recount_idx();
  }
}

void ZSetObj::idx_erase(double s, std::string_view m) {
  auto cit = std::partition_point(idx_.begin(), idx_.end(), [&](const std::vector<Item>& c) {
    return less(c.back().score, mem_of(c.back().e), s, m);
  });
  if (cit == idx_.end()) return;
  auto& c = *cit;
  auto pos = std::partition_point(c.begin(), c.end(), [&](const Item& x) { return less(x.score, mem_of(x.e), s, m); });
  if (pos == c.end() || pos->score != s || mem_of(pos->e) != m) return;
  c.erase(pos);
  if (c.empty()) {
    idx_cap_ -= c.capacity() * sizeof(Item);
    idx_.erase(cit);
  } else if (c.capacity() > 2 * kZChunk) {
    recount_idx();
  }
}

std::optional<double> ZSetObj::score(std::string_view member) const {
  auto v = m_.find(member);
  if (!v) return std::nullopt;
  return rd_score(*v);
}

ZSetObj::AddResult ZSetObj::add(std::string_view member, double& score, const AddFlags& f) {
  auto cur = this->score(member);
  if (cur && f.nx) return AddResult::unchanged;
  if (!cur && f.xx) return AddResult::unchanged;
  double ns = score;
  if (f.incr && cur) ns = *cur + score;
  if (std::isnan(ns)) return AddResult::nan;
  if (cur) {
    if ((f.gt && ns <= *cur) || (f.lt && ns >= *cur)) {
      score = *cur;
      return AddResult::unchanged;
    }
    score = ns;
    if (ns == *cur) return AddResult::unchanged;
  }
  score = ns;
  if (m_.compact()) {
    bool fits = (cur || m_.size() + 1 <= CompactLimits::max_entries.load(std::memory_order_relaxed)) &&
                member.size() <= CompactLimits::max_value.load(std::memory_order_relaxed);
    if (fits) {
      auto items = citems();
      std::string nb;
      nb.reserve(m_.buf_.size() + member.size() + 12);
      bool placed = false;
      auto emit = [&](double s, std::string_view m) {
        put_len(nb, m.size());
        nb.append(m);
        put_len(nb, 8);
        nb.append(score_bytes(s));
      };
      for (auto& it : items) {
        if (it.m == member) continue;
        if (!placed && less(ns, member, it.s, it.m)) emit(ns, member), placed = true;
        emit(it.s, it.m);
      }
      if (!placed) emit(ns, member);
      m_.buf_ = std::move(nb);
      m_.n_ = static_cast<std::uint32_t>(items.size() + (cur ? 0 : 1));
      return cur ? AddResult::updated : AddResult::added;
    }
    to_table();
  }
  if (cur) {
    idx_erase(*cur, member);
    m_.put(member, score_bytes(ns));  // same size: updated in place, the entry stays put
  } else {
    m_.put(member, score_bytes(ns));
  }
  idx_insert(ns, m_.entry(member));
  return cur ? AddResult::updated : AddResult::added;
}

bool ZSetObj::remove(std::string_view member) {
  auto cur = score(member);
  if (!cur) return false;
  if (!m_.compact()) idx_erase(*cur, member);
  m_.erase(member);
  if (!m_.compact() && m_.size() == 0) {
    idx_.clear();
    idx_.shrink_to_fit();
    idx_cap_ = 0;
  }
  return true;
}

std::optional<std::size_t> ZSetObj::rank(std::string_view member, bool rev) const {
  auto s = score(member);
  if (!s) return std::nullopt;
  std::size_t r = 0;
  if (m_.compact()) {
    for (auto& it : citems()) {
      if (it.m == member) break;
      ++r;
    }
  } else {
    for (auto& c : idx_) {
      if (!less(c.back().score, mem_of(c.back().e), *s, member)) {
        r += static_cast<std::size_t>(std::partition_point(c.begin(), c.end(), [&](const Item& x) { return less(x.score, mem_of(x.e), *s, member); }) -
                                      c.begin());
        break;
      }
      r += c.size();
    }
  }
  return rev ? size() - 1 - r : r;
}

void ZSetObj::range_rank(std::size_t from, std::size_t to, bool rev, FnRef<void(std::string_view, double)> f) const {
  std::size_t n = size();
  if (!n || from > to || from >= n) return;
  to = std::min(to, n - 1);
  // forward ranks [a, b]
  std::size_t a = rev ? n - 1 - to : from, b = rev ? n - 1 - from : to;
  if (m_.compact()) {
    auto items = citems();
    if (!rev)
      for (std::size_t i = a; i <= b; ++i) f(items[i].m, items[i].s);
    else
      for (std::size_t i = b + 1; i-- > a;) f(items[i].m, items[i].s);
    return;
  }
  if (!rev) {
    std::size_t r = 0;
    for (auto& c : idx_) {
      if (r + c.size() <= a) {
        r += c.size();
        continue;
      }
      for (std::size_t j = a > r ? a - r : 0; j < c.size() && r + j <= b; ++j) f(mem_of(c[j].e), c[j].score);
      r += c.size();
      if (r > b) return;
    }
    return;
  }
  std::size_t r = n;  // ranks of chunks counted from the end
  for (auto it = idx_.rbegin(); it != idx_.rend(); ++it) {
    std::size_t lo = r - it->size();  // forward rank of this chunk's first item
    if (lo > b) {
      r = lo;
      continue;
    }
    std::size_t hi_j = std::min(b, r - 1) - lo;
    for (std::size_t j = hi_j + 1; j-- > 0;) {
      if (lo + j < a) return;
      f(mem_of((*it)[j].e), (*it)[j].score);
    }
    r = lo;
    if (lo <= a) return;
  }
}

std::size_t ZSetObj::lower_rank(double score, bool exclusive) const {
  auto before = [&](double s) { return exclusive ? s <= score : s < score; };
  if (m_.compact()) {
    std::size_t r = 0;
    for (auto& it : citems())
      if (before(it.s)) ++r;
      else break;
    return r;
  }
  std::size_t r = 0;
  for (auto& c : idx_) {
    if (before(c.back().score)) {
      r += c.size();
      continue;
    }
    r += static_cast<std::size_t>(std::partition_point(c.begin(), c.end(), [&](const Item& x) { return before(x.score); }) - c.begin());
    break;
  }
  return r;
}

std::size_t ZSetObj::count(const ScoreRange& r) const {
  std::size_t lo = lower_rank(r.min, r.min_ex), hi = lower_rank(r.max, !r.max_ex);
  return hi > lo ? hi - lo : 0;
}

std::size_t ZSetObj::remove_range(std::size_t from, std::size_t to) {
  std::vector<std::string> ms;
  range_rank(from, to, false, [&](std::string_view m, double) { ms.emplace_back(m); });
  for (auto& m : ms) remove(m);
  return ms.size();
}

std::uint64_t ZSetObj::scan(std::uint64_t cursor, std::size_t count, FnRef<void(std::string_view, double)> f) const {
  return m_.scan(cursor, count, [&](std::string_view k, std::string_view v) { f(k, rd_score(v)); });
}

std::pair<std::string_view, double> ZSetObj::random(std::uint64_t& rng) const {
  auto [k, v] = m_.random(rng);
  return {k, rd_score(v)};
}

Obj* ZSetObj::clone() const {
  auto* o = new ZSetObj;
  range_rank(0, size() ? size() - 1 : 0, false, [&](std::string_view m, double s) {
    double x = s;
    o->add(m, x, {});
  });
  return o;
}

}  // namespace rstratix::cache
