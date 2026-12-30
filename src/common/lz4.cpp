#include "rstratix/common/lz4.hpp"

#include <algorithm>
#include <bit>
#include <cstdint>
#include <cstring>

namespace rstratix {

namespace {
constexpr std::size_t kMinMatch = 4;
constexpr std::size_t kEndLiterals = 5;  // the format: the last 5 bytes are literals,
constexpr std::size_t kLastMatch = 12;   // and no match begins in the last 12
constexpr unsigned kHashBits = 15;
constexpr int kDepth = 24;         // earlier places that are compared
constexpr std::size_t kNice = 64;  // a match of this length is taken at once

std::uint32_t load4(const char* p) {
  std::uint32_t v;
  std::memcpy(&v, p, 4);
  return v;
}
std::uint64_t load8(const char* p) {
  std::uint64_t v;
  std::memcpy(&v, p, 8);
  return v;
}
std::uint32_t hash4(const char* p) { return load4(p) * 2654435761u >> (32 - kHashBits); }

// How far a and b are the same; b ends before `end`.
std::size_t common(const char* a, const char* b, const char* end) {
  auto* start = b;
  while (end - b >= 8) {
    if (auto x = load8(a) ^ load8(b)) {
      auto bits = std::endian::native == std::endian::little ? std::countr_zero(x) : std::countl_zero(x);
      return static_cast<std::size_t>(b - start) + static_cast<std::size_t>(bits) / 8;
    }
    a += 8, b += 8;
  }
  while (b < end && *a == *b) ++a, ++b;
  return static_cast<std::size_t>(b - start);
}
}  // namespace

struct Lz4Encoder::Tables {
  std::uint32_t head[1u << kHashBits];  // place + 1 of the last one with this hash; 0: none
  std::uint32_t prev[kMaxInput];        // the one before, by place
};

Lz4Encoder::Lz4Encoder() : t_(std::make_unique<Tables>()) {}
Lz4Encoder::~Lz4Encoder() = default;

bool Lz4Encoder::encode(std::string_view in, std::string& out, std::size_t limit) {
  if (in.empty() || in.size() > kMaxInput) return false;
  const auto start = out.size();
  const char* base = in.data();
  const char* const end = base + in.size();
  std::memset(t_->head, 0, sizeof t_->head);

  auto length = [&](std::size_t n) {  // what did not fit into the four bits of the token
    for (; n >= 255; n -= 255) out += static_cast<char>(255);
    out += static_cast<char>(n);
  };
  auto sequence = [&](const char* from, const char* to, std::size_t match, std::size_t offset) {
    auto lit = static_cast<std::size_t>(to - from);
    auto m = match ? match - kMinMatch : 0;
    out += static_cast<char>(std::min<std::size_t>(lit, 15) << 4 | std::min<std::size_t>(m, 15));
    if (lit >= 15) length(lit - 15);
    out.append(from, lit);
    if (!match) return;
    out += static_cast<char>(offset & 0xff);
    out += static_cast<char>(offset >> 8);
    if (m >= 15) length(m - 15);
  };

  struct Match {
    std::size_t len = 0, offset = 0;
  };
  std::size_t known = 0;  // places before this one are in the tables
  const std::size_t last = in.size() >= kLastMatch ? in.size() - kLastMatch : 0;  // no match begins after it
  auto insert = [&](std::size_t upto) {
    for (; known < upto; ++known) {
      auto& h = t_->head[hash4(base + known)];
      t_->prev[known] = h;
      h = static_cast<std::uint32_t>(known) + 1;
    }
  };
  // The longest match at `at` that is longer than `than`.
  auto find = [&](std::size_t at, std::size_t than) {
    Match best{than, 0};
    insert(at);
    const char* p = base + at;
    const char* stop = end - kEndLiterals;
    auto c = t_->head[hash4(p)];
    for (int depth = kDepth; c && depth; --depth, c = t_->prev[c - 1]) {
      const char* q = base + (c - 1);
      if (static_cast<std::size_t>(p - q) > 65535) break;
      if (best.len >= kMinMatch && (p + best.len >= stop || q[best.len] != p[best.len])) continue;
      if (load4(q) != load4(p)) continue;
      auto n = common(q, p, stop);
      if (n > best.len) {
        best = {n, static_cast<std::size_t>(p - q)};
        if (n >= kNice) break;
      }
    }
    return best;
  };

  std::size_t anchor = 0, at = 0;
  if (in.size() > kLastMatch)
    while (at <= last) {
      auto m = find(at, kMinMatch - 1);
      if (!m.offset) {
        // Data that does not repeat is passed over faster and faster.
        at += 1 + ((at - anchor) >> 6);
        continue;
      }
      // A longer match that begins one byte later saves more than this one.
      while (m.len < kNice && at + 1 <= last) {
        auto next = find(at + 1, m.len);
        if (!next.offset) break;
        ++at;
        m = next;
      }
      while (at > anchor && at > m.offset && base[at - 1] == base[at - 1 - m.offset]) --at, ++m.len;
      sequence(base + anchor, base + at, m.len, m.offset);
      at += m.len;
      anchor = at;
      if (at <= last) insert(at);
      if (out.size() - start > limit) {
        out.resize(start);
        return false;
      }
    }
  sequence(base + anchor, end, 0, 0);
  if (out.size() - start <= limit) return true;
  out.resize(start);
  return false;
}

bool lz4_decode(std::string_view in, char* to, std::size_t size) {
  const auto* p = reinterpret_cast<const unsigned char*>(in.data());
  const auto* const end = p + in.size();
  char* o = to;
  char* const stop = to + size;
  auto length = [&](std::size_t& n) {
    for (;;) {
      if (p == end || n > size) return false;  // longer than what is wanted: enough to refuse
      auto b = *p++;
      n += b;
      if (b != 255) return true;
    }
  };
  while (p != end) {
    const auto token = *p++;
    std::size_t lit = token >> 4;
    if (lit < 15 && end - p >= 16 && stop - o >= 16) {
      std::memcpy(o, p, 16);  // the usual case: a copy of one size, of which only `lit` bytes count
    } else {
      if (lit == 15 && !length(lit)) return false;
      if (lit > static_cast<std::size_t>(end - p) || lit > static_cast<std::size_t>(stop - o)) return false;
      if (lit) std::memcpy(o, p, lit);
    }
    p += lit, o += lit;
    if (p == end) return o == stop && (token & 15) == 0;  // the last sequence has no match
    if (end - p < 2) return false;
    const std::size_t offset = static_cast<std::size_t>(p[0]) | static_cast<std::size_t>(p[1]) << 8;
    p += 2;
    std::size_t n = token & 15;
    if (n == 15 && !length(n)) return false;
    n += kMinMatch;
    if (!offset || offset > static_cast<std::size_t>(o - to) || n > static_cast<std::size_t>(stop - o)) return false;
    const char* q = o - offset;
    if (offset >= 16 && static_cast<std::size_t>(stop - o) >= n + 16) {
      for (std::size_t i = 0; i < n; i += 16) std::memcpy(o + i, q + i, 16);
    } else if (offset >= n) {
      std::memcpy(o, q, n);
    } else {
      for (std::size_t i = 0; i < n; ++i) o[i] = q[i];
    }
    o += n;
  }
  return false;  // an empty block, or one that ends with a match
}

}  // namespace rstratix
