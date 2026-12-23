#include "rstratix/common/decompress.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <cstring>
#include <vector>

namespace rstratix {

namespace {

using u8 = std::uint8_t;
using u16 = std::uint16_t;
using u32 = std::uint32_t;
using u64 = std::uint64_t;

[[noreturn]] void bad(const char* what) { throw DecodeError(what); }

struct Out {
  std::string s;
  std::size_t max;
  explicit Out(std::size_t m) : max(m) {}
  void room(std::size_t n) const {
    if (n > max - s.size()) throw DecompressLimit("decompressed data exceeds the limit");
  }
  void raw(const char* p, std::size_t n) {
    room(n);
    s.append(p, n);
  }
  void fill(char c, std::size_t n) {
    room(n);
    s.append(n, c);
  }
  // Copies `len` bytes from `dist` back; `floor` = where this frame's window starts.
  void copy(std::size_t dist, std::size_t len, std::size_t floor = 0) {
    if (dist == 0 || dist > s.size() - floor) bad("compressed data: bad match distance");
    room(len);
    auto at = s.size();
    s.resize(at + len);
    char* d = s.data() + at;
    const char* f = d - dist;
    if (dist >= len) {
      std::memcpy(d, f, len);
    } else {
      for (std::size_t i = 0; i < len; ++i) d[i] = f[i];  // overlapping: repeats the pattern
    }
  }
};

u32 le(std::string_view s, std::size_t at, std::size_t n) {
  if (at > s.size() || n > s.size() - at) bad("compressed data: truncated");
  u32 v = 0;
  for (std::size_t i = 0; i < n; ++i) v |= static_cast<u32>(static_cast<u8>(s[at + i])) << (8 * i);
  return v;
}

// ------------------------------------------------------------------ deflate
struct BitsLsb {
  std::string_view in;
  std::size_t pos = 0;
  u64 acc = 0;
  unsigned n = 0;
  void refill() {
    while (n <= 56 && pos < in.size()) acc |= static_cast<u64>(static_cast<u8>(in[pos++])) << n, n += 8;
  }
  u32 take(unsigned k) {
    if (n < k) refill();
    if (n < k) bad("deflate: truncated");
    auto v = static_cast<u32>(acc & ((u64{1} << k) - 1));
    acc >>= k;
    n -= k;
    return v;
  }
  void align() { acc >>= n % 8, n -= n % 8; }
};

// Canonical Huffman decoding with one flat table.
struct Huff {
  static constexpr unsigned kBits = 15;
  std::vector<u16> table;  // symbol << 4 | length; 0 = no code
  unsigned bits = 0;
  void build(const u8* len, std::size_t count) {
    std::array<u32, kBits + 2> cnt{}, next{};
    bits = 1;
    for (std::size_t i = 0; i < count; ++i)
      if (len[i]) ++cnt[len[i]], bits = std::max<unsigned>(bits, len[i]);
    u32 code = 0;
    for (unsigned b = 1; b <= kBits; ++b) {
      code = (code + (b == 1 ? 0 : cnt[b - 1])) << 1;
      next[b] = code;
      if (code + cnt[b] > (1u << b)) bad("deflate: oversubscribed code");
    }
    table.assign(std::size_t{1} << bits, 0);
    for (std::size_t i = 0; i < count; ++i) {
      unsigned l = len[i];
      if (!l) continue;
      u32 c = next[l]++, rev = 0;
      for (unsigned b = 0; b < l; ++b) rev |= ((c >> b) & 1) << (l - 1 - b);
      for (u32 k = rev; k < table.size(); k += 1u << l) table[k] = static_cast<u16>(i << 4 | l);
    }
  }
  u32 read(BitsLsb& b) const {
    if (b.n < bits) b.refill();
    auto e = table[b.acc & (table.size() - 1)];
    unsigned l = e & 15;
    if (!l || l > b.n) bad("deflate: bad code");
    b.acc >>= l;
    b.n -= l;
    return e >> 4;
  }
};

void inflate(BitsLsb& b, Out& out) {
  static constexpr u16 kLen[] = {3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 15, 17, 19, 23, 27, 31, 35, 43, 51, 59, 67, 83, 99, 115, 131, 163, 195, 227, 258};
  static constexpr u8 kLenX[] = {0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5, 0};
  static constexpr u16 kDist[] = {1, 2, 3, 4, 5, 7, 9, 13, 17, 25, 33, 49, 65, 97, 129, 193, 257, 385, 513, 769, 1025, 1537, 2049, 3073, 4097, 6145, 8193, 12289, 16385, 24577};
  static constexpr u8 kDistX[] = {0, 0, 0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8, 8, 9, 9, 10, 10, 11, 11, 12, 12, 13, 13};
  const auto floor = out.s.size();
  Huff lit, dist;
  for (bool last = false; !last;) {
    last = b.take(1);
    auto type = b.take(2);
    if (type == 0) {
      b.align();
      auto n = b.take(16), inv = b.take(16);
      if ((n ^ 0xFFFF) != inv) bad("deflate: bad stored block");
      while (n && b.n) {
        out.fill(static_cast<char>(b.take(8)), 1);
        --n;
      }
      if (n > b.in.size() - b.pos) bad("deflate: truncated");
      out.raw(b.in.data() + b.pos, n);
      b.pos += n;
      continue;
    }
    if (type == 3) bad("deflate: bad block type");
    std::array<u8, 320> len{};
    std::size_t nl = 288, nd = 30;
    if (type == 1) {
      std::fill(len.begin(), len.begin() + 144, u8{8});
      std::fill(len.begin() + 144, len.begin() + 256, u8{9});
      std::fill(len.begin() + 256, len.begin() + 280, u8{7});
      std::fill(len.begin() + 280, len.begin() + 288, u8{8});
      std::fill(len.begin() + 288, len.end(), u8{5});
    } else {
      nl = b.take(5) + 257, nd = b.take(5) + 1;
      auto nc = b.take(4) + 4;
      static constexpr u8 kOrder[] = {16, 17, 18, 0, 8, 7, 9, 6, 10, 5, 11, 4, 12, 3, 13, 2, 14, 1, 15};
      std::array<u8, 19> cl{};
      for (u32 i = 0; i < nc; ++i) cl[kOrder[i]] = static_cast<u8>(b.take(3));
      Huff h;
      h.build(cl.data(), cl.size());
      if (nl > 286 || nd > 30) bad("deflate: bad code counts");
      for (std::size_t i = 0; i < nl + nd;) {
        auto s = h.read(b);
        if (s < 16) {
          len[i++] = static_cast<u8>(s);
          continue;
        }
        u8 v = 0;
        std::size_t rep;
        if (s == 16) {
          if (!i) bad("deflate: bad repeat");
          v = len[i - 1], rep = 3 + b.take(2);
        } else {
          rep = s == 17 ? 3 + b.take(3) : 11 + b.take(7);
        }
        if (rep > nl + nd - i) bad("deflate: bad repeat");
        while (rep--) len[i++] = v;
      }
    }
    lit.build(len.data(), nl);
    dist.build(len.data() + nl, nd);
    for (;;) {
      auto s = lit.read(b);
      if (s < 256) {
        out.room(1);
        out.s.push_back(static_cast<char>(s));
      } else if (s == 256) {
        break;
      } else {
        s -= 257;
        if (s >= std::size(kLen)) bad("deflate: bad length");
        auto n = kLen[s] + b.take(kLenX[s]);
        auto d = dist.read(b);
        if (d >= std::size(kDist)) bad("deflate: bad distance");
        auto off = kDist[d] + b.take(kDistX[d]);
        out.copy(off, n, floor);
      }
    }
  }
}

}  // namespace

std::string gunzip(std::string_view in, std::size_t max_out) {
  Out out(max_out);
  do {
    if (le(in, 0, 2) != 0x8b1f || le(in, 2, 1) != 8) bad("gzip: bad header");
    auto flags = le(in, 3, 1);
    std::size_t at = 10;
    if (flags & 4) at += 2 + le(in, at, 2);
    for (u32 f : {8u, 16u})
      if (flags & f) {
        while (le(in, at, 1)) ++at;
        ++at;
      }
    if (flags & 2) at += 2;
    if (at > in.size()) bad("gzip: truncated");
    BitsLsb b{in.substr(at)};
    auto from = out.s.size();
    inflate(b, out);
    b.align();
    at += b.pos - b.n / 8;
    if (le(in, at + 4, 4) != static_cast<u32>(out.s.size() - from)) bad("gzip: wrong size");
    in.remove_prefix(at + 8);
  } while (!in.empty());
  return std::move(out.s);
}

// -------------------------------------------------------------------- snappy
namespace {
void snappy_block(std::string_view in, Out& out) {
  Reader r(in);
  auto want = r.varint();
  out.room(want);
  const auto floor = out.s.size();
  std::size_t p = in.size() - r.remaining();
  while (p < in.size()) {
    u8 tag = static_cast<u8>(in[p++]);
    std::size_t len, off;
    if ((tag & 3) == 0) {
      len = tag >> 2;
      if (len >= 60) {
        auto n = len - 59;
        len = le(in, p, n);
        p += n;
      }
      ++len;
      if (len > in.size() - p) bad("snappy: truncated");
      out.raw(in.data() + p, len);
      p += len;
      continue;
    }
    if ((tag & 3) == 1) len = 4 + ((tag >> 2) & 7), off = static_cast<std::size_t>(tag >> 5) << 8 | le(in, p, 1), p += 1;
    else if ((tag & 3) == 2) len = (tag >> 2) + 1, off = le(in, p, 2), p += 2;
    else len = (tag >> 2) + 1, off = le(in, p, 4), p += 4;
    out.copy(off, len, floor);
  }
  if (out.s.size() - floor != want) bad("snappy: wrong size");
}
}  // namespace

std::string snappy_decompress(std::string_view in, std::size_t max_out) {
  static constexpr std::string_view kXerial("\x82SNAPPY\0", 8);
  Out out(max_out);
  if (!in.starts_with(kXerial)) {
    snappy_block(in, out);
    return std::move(out.s);
  }
  if (in.size() < 16) bad("snappy: truncated");
  in.remove_prefix(16);  // magic, version, compatible version
  while (!in.empty()) {
    auto n = std::byteswap(le(in, 0, 4));
    in.remove_prefix(4);
    if (n > in.size()) bad("snappy: truncated");
    snappy_block(in.substr(0, n), out);
    in.remove_prefix(n);
  }
  return std::move(out.s);
}

// ----------------------------------------------------------------------- lz4
namespace {
void lz4_block(std::string_view in, Out& out, std::size_t floor) {
  std::size_t p = 0;
  auto more = [&](std::size_t v) {
    if (v != 15) return v;
    u32 b;
    do v += b = le(in, p++, 1);
    while (b == 255);
    return v;
  };
  while (p < in.size()) {
    u8 tok = static_cast<u8>(in[p++]);
    auto lit = more(tok >> 4);
    if (lit > in.size() - p) bad("lz4: truncated");
    out.raw(in.data() + p, lit);
    p += lit;
    if (p == in.size()) return;  // the last sequence has no match
    auto off = le(in, p, 2);
    p += 2;
    auto len = more(tok & 15) + 4;
    out.copy(off, len, floor);
  }
}
}  // namespace

std::string lz4_decompress(std::string_view in, std::size_t max_out) {
  Out out(max_out);
  do {
    auto magic = le(in, 0, 4);
    if ((magic & 0xFFFFFFF0) == 0x184D2A50) {  // skippable frame
      auto n = le(in, 4, 4);
      if (n > in.size() - 8) bad("lz4: truncated");
      in.remove_prefix(8 + n);
      continue;
    }
    if (magic != 0x184D2204) bad("lz4: bad magic");
    auto flg = le(in, 4, 1);
    if (flg >> 6 != 1) bad("lz4: bad version");
    if (flg & 1) bad("lz4: dictionaries are not supported");
    std::size_t at = 6 + (flg & 8 ? 8 : 0) + 1;  // descriptor, content size, header checksum
    const auto frame = out.s.size();
    for (;;) {
      auto n = le(in, at, 4);
      at += 4;
      if (!n) break;
      bool raw = n >> 31;
      n &= 0x7FFFFFFF;
      if (n > in.size() - at) bad("lz4: truncated");
      auto block = in.substr(at, n);
      if (raw) out.raw(block.data(), block.size());
      else lz4_block(block, out, flg & 0x20 ? out.s.size() : frame);  // 0x20 = independent blocks
      at += n + (flg & 16 ? 4 : 0);
    }
    if (flg & 4) at += 4;
    if (at > in.size()) bad("lz4: truncated");
    in.remove_prefix(at);
  } while (!in.empty());
  return std::move(out.s);
}

// ---------------------------------------------------------------------- zstd
namespace {

// Bits read backwards from the end of a section: the highest set bit of the last byte
// marks the start. Reading past the beginning yields zeros and counts as overrun.
struct BitsBack {
  const u8* p = nullptr;
  std::int64_t bit = 0;  // bits left; negative = overrun
  explicit BitsBack(std::string_view s) : p(reinterpret_cast<const u8*>(s.data())) {
    if (s.empty() || !s.back()) bad("zstd: bad bitstream");
    bit = static_cast<std::int64_t>(s.size()) * 8 - std::countl_zero(static_cast<u8>(s.back())) - 1;
  }
  // The next n (<= 32) bits without consuming them.
  u32 peek(unsigned n) const {
    if (!n) return 0;
    std::int64_t lo = bit - n;
    u64 v = 0;
    auto from = std::max<std::int64_t>(lo, 0), to = std::max<std::int64_t>(bit, 0);
    if (from == to) return 0;
    auto b0 = from / 8, b1 = (to + 7) / 8;
    for (auto b = b0; b < b1; ++b) v |= static_cast<u64>(p[b]) << (8 * (b - b0));
    v >>= from % 8;
    v &= (u64{1} << (to - from)) - 1;
    return static_cast<u32>(v << (from - lo));
  }
  u32 take(unsigned n) {
    auto v = peek(n);
    bit -= n;
    return v;
  }
};

struct Fse {
  struct E {
    u8 sym;
    u8 bits;
    u16 base;
  };
  std::vector<E> t;
  unsigned log = 0;

  void rle(u8 sym) { t.assign(1, {sym, 0, 0}), log = 0; }
  void build(const std::int16_t* norm, unsigned count, unsigned lg) {
    log = lg;
    const u32 size = 1u << lg;
    t.assign(size, {});
    std::array<u16, 256> next{};
    u32 high = size;
    for (unsigned s = 0; s < count; ++s) {
      if (norm[s] == -1) t[--high].sym = static_cast<u8>(s), next[s] = 1;
      else next[s] = static_cast<u16>(norm[s]);
    }
    const u32 step = (size >> 1) + (size >> 3) + 3, mask = size - 1;
    u32 pos = 0;
    for (unsigned s = 0; s < count; ++s)
      for (int i = 0; i < norm[s]; ++i) {
        t[pos].sym = static_cast<u8>(s);
        do pos = (pos + step) & mask;
        while (pos >= high);
      }
    if (pos) bad("zstd: bad FSE table");
    for (auto& e : t) {
      u32 x = next[e.sym]++;
      e.bits = static_cast<u8>(lg - (std::bit_width(x) - 1));
      e.base = static_cast<u16>((x << e.bits) - size);
    }
  }
  // Reads a table description; returns the bytes used.
  std::size_t read(std::string_view in, unsigned max_log, unsigned max_sym) {
    std::size_t bit = 0;
    auto get = [&](unsigned n) {  // n <= 16; past the end = zeros, checked at the finish
      u32 v = 0;
      for (unsigned i = 0; i < n; ++i, ++bit)
        if (bit / 8 < in.size()) v |= ((static_cast<u8>(in[bit / 8]) >> (bit % 8)) & 1u) << i;
      return v;
    };
    auto lg = get(4) + 5;
    if (lg > max_log) bad("zstd: FSE table too large");
    std::array<std::int16_t, 256> norm{};
    std::int32_t left = (1 << lg) + 1;
    unsigned sym = 0;
    while (left > 1) {
      if (sym > max_sym) bad("zstd: too many FSE symbols");
      auto bits = static_cast<unsigned>(std::bit_width(static_cast<u32>(left)));
      u32 v = get(bits);
      u32 low = (1u << (bits - 1)) - 1, thr = (1u << bits) - 1 - static_cast<u32>(left);
      if ((v & low) < thr) v &= low, --bit;
      else if (v > low) v -= thr;
      auto prob = static_cast<std::int32_t>(v) - 1;
      left -= prob < 0 ? 1 : prob;
      norm[sym++] = static_cast<std::int16_t>(prob);
      if (prob == 0)
        for (u32 rep = 3; rep == 3;) {
          rep = get(2);
          if (sym + rep > max_sym + 1) bad("zstd: too many FSE symbols");
          sym += rep;
        }
    }
    if (left != 1 || (bit + 7) / 8 > in.size()) bad("zstd: bad FSE table");
    build(norm.data(), sym, lg);
    return (bit + 7) / 8;
  }
};

struct HufTable {
  std::vector<std::pair<u8, u8>> t;  // symbol, bits
  unsigned log = 0;

  // Reads the weights; returns the bytes used.
  std::size_t read(std::string_view in) {
    std::array<u8, 256> w{};
    std::size_t n = 0, used;
    auto h = le(in, 0, 1);
    if (h >= 128) {
      n = h - 127;
      used = 1 + (n + 1) / 2;
      for (std::size_t i = 0; i < n; ++i) {
        auto b = le(in, 1 + i / 2, 1);
        w[i] = static_cast<u8>(i % 2 ? b & 15 : b >> 4);
      }
    } else {
      used = 1 + h;
      if (!h || used > in.size()) bad("zstd: bad Huffman table");
      auto src = in.substr(1, h);
      Fse f;
      auto k = f.read(src, 6, 255);
      if (k >= src.size()) bad("zstd: bad Huffman table");
      BitsBack b(src.substr(k));
      u32 s1 = b.take(f.log), s2 = b.take(f.log);
      if (b.bit < 0) bad("zstd: bad Huffman table");
      for (;;) {
        if (n > 253) bad("zstd: bad Huffman table");
        w[n++] = f.t[s1].sym;
        s1 = f.t[s1].base + b.take(f.t[s1].bits);
        if (b.bit < 0) {
          w[n++] = f.t[s2].sym;
          break;
        }
        w[n++] = f.t[s2].sym;
        s2 = f.t[s2].base + b.take(f.t[s2].bits);
        if (b.bit < 0) {
          w[n++] = f.t[s1].sym;
          break;
        }
      }
    }
    u32 sum = 0;
    for (std::size_t i = 0; i < n; ++i) {
      if (w[i] > 12) bad("zstd: bad Huffman table");
      if (w[i]) sum += 1u << (w[i] - 1);
    }
    if (!sum) bad("zstd: bad Huffman table");
    log = static_cast<unsigned>(std::bit_width(sum));
    u32 rest = (1u << log) - sum;
    if (log > 11 || !std::has_single_bit(rest)) bad("zstd: bad Huffman table");
    w[n++] = static_cast<u8>(std::bit_width(rest));
    t.assign(std::size_t{1} << log, {});
    std::size_t at = 0;
    for (unsigned r = 1; r <= log; ++r)  // smallest weight (longest code) first
      for (std::size_t s = 0; s < n; ++s)
        if (w[s] == r)
          for (u32 i = 0; i < (1u << (r - 1)); ++i) {
            if (at >= t.size()) bad("zstd: bad Huffman table");
            t[at++] = {static_cast<u8>(s), static_cast<u8>(log + 1 - r)};
          }
    if (at != t.size()) bad("zstd: bad Huffman table");
    return used;
  }
  void decode(std::string_view in, std::string& out, std::size_t n) const {
    BitsBack b(in);
    for (; n; --n) {
      auto [s, k] = t[b.peek(log)];
      b.bit -= k;
      out.push_back(static_cast<char>(s));
    }
    if (b.bit != 0) bad("zstd: bad Huffman stream");
  }
};

constexpr std::int16_t kLlNorm[] = {4, 3, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 1, 1, 1, 2, 2, 2, 2, 2, 2, 2, 2, 2, 3, 2, 1, 1, 1, 1, 1, -1, -1, -1, -1};
constexpr std::int16_t kMlNorm[] = {1, 4, 3, 2, 2, 2, 2, 2, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
                                    1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, -1, -1, -1, -1, -1, -1, -1};
constexpr std::int16_t kOfNorm[] = {1, 1, 1, 1, 1, 1, 2, 2, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, -1, -1, -1, -1, -1};
constexpr u32 kLlBase[] = {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 18, 20, 22, 24, 28, 32, 40, 48, 64, 128, 256, 512, 1024, 2048, 4096, 8192, 16384, 32768, 65536};
constexpr u8 kLlBits[] = {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 3, 3, 4, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};
constexpr u32 kMlBase[] = {3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29,
                           30, 31, 32, 33, 34, 35, 37, 39, 41, 43, 47, 51, 59, 67, 83, 99, 131, 259, 515, 1027, 2051, 4099, 8195, 16387, 32771, 65539};
constexpr u8 kMlBits[] = {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                          0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 3, 3, 4, 4, 5, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};

struct ZstdFrame {
  HufTable huf;
  Fse ll, of, ml;
  std::array<u64, 3> rep{1, 4, 8};
  std::string lits;

  // Literals section; returns the bytes used.
  std::size_t literals(std::string_view in) {
    lits.clear();
    auto b0 = le(in, 0, 1);
    unsigned type = b0 & 3, sf = (b0 >> 2) & 3;
    std::size_t hdr, size;
    if (type < 2) {
      hdr = sf == 1 ? 2 : sf == 3 ? 3 : 1;
      size = le(in, 0, hdr) >> (hdr == 1 ? 3 : 4);
      if (size > 128 * 1024) bad("zstd: literals too large");
      if (type == 0) {
        if (size > in.size() - hdr) bad("zstd: truncated");
        lits.assign(in.substr(hdr, size));
        return hdr + size;
      }
      lits.assign(size, static_cast<char>(le(in, hdr, 1)));
      return hdr + 1;
    }
    unsigned bits = sf < 2 ? 10 : sf == 2 ? 14 : 18;
    hdr = sf < 2 ? 3 : sf == 2 ? 4 : 5;
    u64 v = le(in, 0, 4 < hdr ? 4 : hdr);
    if (hdr == 5) v |= static_cast<u64>(le(in, 4, 1)) << 32;
    size = (v >> 4) & ((u64{1} << bits) - 1);
    auto comp = static_cast<std::size_t>((v >> (4 + bits)) & ((u64{1} << bits) - 1));
    if (size > 128 * 1024 || comp > in.size() - hdr) bad("zstd: bad literals");
    auto src = in.substr(hdr, comp);
    if (type == 2) src.remove_prefix(huf.read(src));
    else if (huf.t.empty()) bad("zstd: no Huffman table to repeat");
    lits.reserve(size);
    if (sf == 0) {
      huf.decode(src, lits, size);
    } else {
      auto a = le(src, 0, 2), b = le(src, 2, 2), c = le(src, 4, 2);
      src.remove_prefix(6);
      auto each = (size + 3) / 4;
      if (std::size_t{a} + b + c > src.size() || each * 3 > size) bad("zstd: bad literals");
      huf.decode(src.substr(0, a), lits, each);
      huf.decode(src.substr(a, b), lits, each);
      huf.decode(src.substr(a + b, c), lits, each);
      huf.decode(src.substr(a + b + c), lits, size - 3 * each);
    }
    return hdr + comp;
  }

  void block(std::string_view in, Out& out, std::size_t floor) {
    in.remove_prefix(literals(in));
    auto n = le(in, 0, 1);
    std::size_t at = 1;
    if (n >= 255) n = le(in, 1, 2) + 0x7F00, at = 3;
    else if (n >= 128) n = ((n - 128) << 8) + le(in, 1, 1), at = 2;
    if (!n) {
      if (at != in.size()) bad("zstd: trailing data in a block");
      out.raw(lits.data(), lits.size());
      return;
    }
    auto modes = le(in, at++, 1);
    if (modes & 3) bad("zstd: reserved bits set");
    in.remove_prefix(at);
    auto table = [&](Fse& f, unsigned mode, const std::int16_t* norm, unsigned count, unsigned lg, unsigned max_log, unsigned max_sym) {
      if (mode == 0) f.build(norm, count, lg);
      else if (mode == 1) {
        auto s = le(in, 0, 1);
        if (s > max_sym) bad("zstd: bad symbol");
        f.rle(static_cast<u8>(s));
        in.remove_prefix(1);
      } else if (mode == 2) in.remove_prefix(f.read(in, max_log, max_sym));
      else if (f.t.empty()) bad("zstd: no table to repeat");
    };
    table(ll, modes >> 6, kLlNorm, std::size(kLlNorm), 6, 9, 35);
    table(of, (modes >> 4) & 3, kOfNorm, std::size(kOfNorm), 5, 8, 31);
    table(ml, (modes >> 2) & 3, kMlNorm, std::size(kMlNorm), 6, 9, 52);
    BitsBack b(in);
    u32 sl = b.take(ll.log), so = b.take(of.log), sm = b.take(ml.log);
    std::size_t lit = 0;
    for (u32 i = 0; i < n; ++i) {
      auto &el = ll.t[sl], &eo = of.t[so], &em = ml.t[sm];
      u64 off = (u64{1} << eo.sym) + b.take(eo.sym);
      auto mlen = kMlBase[em.sym] + b.take(kMlBits[em.sym]);
      auto llen = kLlBase[el.sym] + b.take(kLlBits[el.sym]);
      if (off > 3) {
        off -= 3;
        rep = {off, rep[0], rep[1]};
      } else {
        auto k = off - 1 + (llen == 0);
        if (k == 0) {
          off = rep[0];
        } else {
          off = k < 3 ? rep[k] : rep[0] - 1;
          if (k > 1) rep[2] = rep[1];
          rep[1] = rep[0];
          rep[0] = off;
        }
      }
      if (i + 1 < n) {
        sl = el.base + b.take(el.bits);
        sm = em.base + b.take(em.bits);
        so = eo.base + b.take(eo.bits);
      }
      if (b.bit < 0 || llen > lits.size() - lit) bad("zstd: bad sequence");
      out.raw(lits.data() + lit, llen);
      lit += llen;
      out.copy(off, mlen, floor);
    }
    if (b.bit != 0) bad("zstd: bad sequences");
    out.raw(lits.data() + lit, lits.size() - lit);
  }
};

}  // namespace

std::string zstd_decompress(std::string_view in, std::size_t max_out) {
  Out out(max_out);
  do {
    auto magic = le(in, 0, 4);
    if ((magic & 0xFFFFFFF0) == 0x184D2A50) {  // skippable frame
      auto n = le(in, 4, 4);
      if (n > in.size() - 8) bad("zstd: truncated");
      in.remove_prefix(8 + n);
      continue;
    }
    if (magic != 0xFD2FB528) bad("zstd: bad magic");
    auto fhd = le(in, 4, 1);
    if (fhd & 8) bad("zstd: reserved bits set");
    bool single = fhd & 0x20;
    std::size_t at = 5 + (single ? 0 : 1);
    static constexpr std::size_t kDict[] = {0, 1, 2, 4};
    auto dn = kDict[fhd & 3];
    if (dn && le(in, at, dn)) bad("zstd: dictionaries are not supported");
    at += dn;
    auto fcs = fhd >> 6;
    at += fcs == 0 ? (single ? 1 : 0) : std::size_t{1} << fcs;
    ZstdFrame f;
    const auto floor = out.s.size();
    for (bool last = false; !last;) {
      auto h = le(in, at, 3);
      at += 3;
      last = h & 1;
      auto type = (h >> 1) & 3;
      std::size_t n = h >> 3;
      if (type == 1) {
        out.fill(static_cast<char>(le(in, at, 1)), n);
        ++at;
        continue;
      }
      if (type == 3 || n > in.size() - at) bad("zstd: bad block");
      if (type == 0) out.raw(in.data() + at, n);
      else f.block(in.substr(at, n), out, floor);
      at += n;
    }
    if (fhd & 4) at += 4;  // content checksum
    if (at > in.size()) bad("zstd: truncated");
    in.remove_prefix(at);
  } while (!in.empty());
  return std::move(out.s);
}

}  // namespace rstratix
