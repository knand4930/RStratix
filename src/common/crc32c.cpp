// CRC-32C (Castagnoli), reflected polynomial 0x82F63B78.
//
// Implementations (see Crc32cImpl in the header):
//   sw    byte-wise table, portable fallback.
//   hw1   SSE4.2 crc32q in one dependency chain: latency-bound at ~8 bytes / 3 cycles.
//   hw3   SSE4.2 intrinsics, three independent chains over adjacent blocks (crc32q has
//         3-cycle latency but 1/cycle throughput, so 3 chains saturate the unit), merged
//         with a GF(2) "append N zero bytes" operator. Technique after Mark Adler's
//         crc32c.c (LONG = 8192, SHORT = 256 byte blocks).
//   asm3  same as hw3 but the inner 3-chain loop is the hand-written kernel in
//         crc32c_x86_64.S (rstratix_crc32c_x3). The combine step is shared C++.
//
// The combine tables are constexpr, so there is no runtime initialisation (and no
// thread-safety or static-init-order concern).
#include "rstratix/common/crc32c.hpp"

#include <array>
#include <atomic>
#include <cstdlib>
#include <cstring>
#include <iterator>

#if defined(__x86_64__)
#include <nmmintrin.h>
#endif

#if defined(__x86_64__)
extern "C" void rstratix_crc32c_x3(std::uint32_t* crc, const unsigned char* p, std::size_t len) noexcept;
#endif

namespace rstratix {
namespace {

constexpr std::uint32_t kPoly = 0x82F63B78u;

constexpr std::array<std::uint32_t, 256> make_table() {
  std::array<std::uint32_t, 256> t{};
  for (std::uint32_t i = 0; i < 256; ++i) {
    std::uint32_t c = i;
    for (int k = 0; k < 8; ++k) c = (c & 1) ? (c >> 1) ^ kPoly : (c >> 1);
    t[i] = c;
  }
  return t;
}
constexpr auto kTable = make_table();

std::uint32_t crc_sw(std::uint32_t crc, const unsigned char* p, std::size_t n) noexcept {
  crc = ~crc;
  while (n--) crc = kTable[(crc ^ *p++) & 0xFF] ^ (crc >> 8);
  return ~crc;
}

// ---- GF(2) zero-append operators ---------------------------------------------------
// A 32x32 GF(2) matrix is stored as 32 column vectors; column n is the image of bit n.
using Mat = std::array<std::uint32_t, 32>;

constexpr std::uint32_t gf2_times(const Mat& m, std::uint32_t v) {
  std::uint32_t sum = 0;
  for (int i = 0; v; ++i, v >>= 1)
    if (v & 1) sum ^= m[static_cast<std::size_t>(i)];
  return sum;
}
constexpr Mat gf2_square(const Mat& m) {
  Mat r{};
  for (std::size_t n = 0; n < 32; ++n) r[n] = gf2_times(m, m[n]);
  return r;
}
// Operator that advances an internal-form CRC over `len` zero bytes (len a power of two).
constexpr Mat zeros_op(std::size_t len) {
  Mat op{};  // one zero bit
  op[0] = kPoly;
  for (std::size_t n = 1; n < 32; ++n) op[n] = 1u << (n - 1);
  for (int i = 0; i < 3; ++i) op = gf2_square(op);  // 8 zero bits = 1 zero byte
  for (; len > 1; len >>= 1) op = gf2_square(op);
  return op;
}
// Byte-sliced table form of the operator: shift(crc) = T0[b0]^T1[b1]^T2[b2]^T3[b3].
using ShiftTable = std::array<std::array<std::uint32_t, 256>, 4>;
constexpr ShiftTable make_shift(std::size_t len) {
  const Mat op = zeros_op(len);
  ShiftTable t{};
  for (std::uint32_t n = 0; n < 256; ++n)
    for (std::size_t k = 0; k < 4; ++k) t[k][n] = gf2_times(op, n << (8 * k));
  return t;
}

constexpr std::size_t kLong = 8192;
constexpr std::size_t kShort = 256;
static_assert(kShort % 32 == 0 && kLong % 32 == 0, "asm kernel needs multiples of 32");
constexpr ShiftTable kLongShift = make_shift(kLong);
constexpr ShiftTable kShortShift = make_shift(kShort);

inline std::uint32_t shift(const ShiftTable& t, std::uint32_t crc) noexcept {
  return t[0][crc & 0xFF] ^ t[1][(crc >> 8) & 0xFF] ^ t[2][(crc >> 16) & 0xFF] ^ t[3][crc >> 24];
}

#if defined(__x86_64__)
__attribute__((target("sse4.2"))) inline std::uint64_t load64(const unsigned char* p) noexcept {
  std::uint64_t v;
  std::memcpy(&v, p, 8);
  return v;
}

// 8-byte serial loop + byte tail on an internal-form (inverted) CRC.
__attribute__((target("sse4.2"))) inline std::uint32_t serial_tail(std::uint32_t crc, const unsigned char* p,
                                                                   std::size_t n) noexcept {
  std::uint64_t c = crc;
  while (n >= 8) {
    c = _mm_crc32_u64(c, load64(p));
    p += 8;
    n -= 8;
  }
  auto c32 = static_cast<std::uint32_t>(c);
  while (n--) c32 = _mm_crc32_u8(c32, *p++);
  return c32;
}

__attribute__((target("sse4.2"), noinline)) std::uint32_t crc_hw1(std::uint32_t crc, const unsigned char* p,
                                                         std::size_t n) noexcept {
  return ~serial_tail(~crc, p, n);
}

// Intrinsics 3-chain kernel, same contract as rstratix_crc32c_x3.
__attribute__((target("sse4.2"))) inline void x3_intrin(std::uint32_t* crc, const unsigned char* p,
                                                        std::size_t len) noexcept {
  std::uint64_t a = crc[0], b = crc[1], c = crc[2];
  const unsigned char* end = p + len;
  do {
    a = _mm_crc32_u64(a, load64(p));
    b = _mm_crc32_u64(b, load64(p + len));
    c = _mm_crc32_u64(c, load64(p + 2 * len));
    p += 8;
  } while (p < end);
  crc[0] = static_cast<std::uint32_t>(a);
  crc[1] = static_cast<std::uint32_t>(b);
  crc[2] = static_cast<std::uint32_t>(c);
}

// Runs the 3-chain kernel over as many 3*blk groups as fit, combining after each.
template <bool Asm>
__attribute__((target("sse4.2"))) inline std::uint32_t x3_blocks(std::uint32_t crc, const unsigned char*& p,
                                                                 std::size_t& n, std::size_t blk,
                                                                 const ShiftTable& t) noexcept {
  while (n >= 3 * blk) {
    std::uint32_t c[3] = {crc, 0, 0};
    if constexpr (Asm) rstratix_crc32c_x3(c, p, blk);
    else x3_intrin(c, p, blk);
    // crc(A||B||C) = shift(shift(crcA) ^ crcB) ^ crcC, where crcB/crcC started from 0.
    crc = shift(t, shift(t, c[0]) ^ c[1]) ^ c[2];
    p += 3 * blk;
    n -= 3 * blk;
  }
  return crc;
}

// Large-input path (n >= 3*SHORT). Kept out of line so the small-input entry below has
// no extra prologue (callee-saved spills) compared to hw1.
template <bool Asm>
__attribute__((target("sse4.2"), noinline)) std::uint32_t crc_x3_large(std::uint32_t crc, const unsigned char* p,
                                                                       std::size_t n) noexcept {
  std::uint32_t c = ~crc;
  // Align to 8 so no crc32q load straddles a cache line in the hot loop.
  while (reinterpret_cast<std::uintptr_t>(p) & 7) {
    c = _mm_crc32_u8(c, *p++);
    --n;
  }
  c = x3_blocks<Asm>(c, p, n, kLong, kLongShift);
  c = x3_blocks<Asm>(c, p, n, kShort, kShortShift);
  return ~serial_tail(c, p, n);
}

// Dispatch by length: below 3*SHORT the 3-way path cannot run, so this is exactly hw1
// (a tail call), and small records do not regress.
template <bool Asm>
__attribute__((target("sse4.2"))) std::uint32_t crc_x3(std::uint32_t crc, const unsigned char* p,
                                                        std::size_t n) noexcept {
  if (n < 3 * kShort) [[likely]]
    return crc_hw1(crc, p, n);
  return crc_x3_large<Asm>(crc, p, n);
}

const bool kHasSse42 = __builtin_cpu_supports("sse4.2");
#endif

// ---- dispatch ------------------------------------------------------------------------
using Fn = std::uint32_t (*)(std::uint32_t, const unsigned char*, std::size_t) noexcept;

Fn fn_of(Crc32cImpl impl) noexcept {
  switch (impl) {
#if defined(__x86_64__)
    case Crc32cImpl::Hw1: return &crc_hw1;
    case Crc32cImpl::Hw3: return &crc_x3<false>;
    case Crc32cImpl::Asm3: return &crc_x3<true>;
#endif
    default: return &crc_sw;
  }
}

std::uint32_t resolve_and_call(std::uint32_t crc, const unsigned char* p, std::size_t n) noexcept;

// The selection is a single atomic byte (Auto = not yet resolved), constant-initialised,
// so crc32c() is safe to call from other static initialisers and never tears.
std::atomic<Crc32cImpl> g_impl{Crc32cImpl::Auto};

// First use: apply $RSTRATIX_CRC32C if valid, else Auto. An explicit crc32c_set_impl()
// that happened earlier wins (the CAS fails and we keep it).
Crc32cImpl resolve_once() noexcept {
  Crc32cImpl cur = g_impl.load(std::memory_order_relaxed);
  if (cur != Crc32cImpl::Auto) return cur;
  Crc32cImpl want = crc32c_auto_impl();
  if (const char* env = std::getenv("RSTRATIX_CRC32C")) {
    std::string_view s(env);
    for (auto i : {Crc32cImpl::Sw, Crc32cImpl::Hw1, Crc32cImpl::Hw3, Crc32cImpl::Asm3})
      if (s == crc32c_impl_name(i) && crc32c_impl_supported(i)) want = i;
  }
  if (g_impl.compare_exchange_strong(cur, want, std::memory_order_relaxed)) return want;
  return cur;
}

std::uint32_t resolve_and_call(std::uint32_t crc, const unsigned char* p, std::size_t n) noexcept {
  return fn_of(resolve_once())(crc, p, n);
}

constexpr Fn kDispatch[] = {
    &resolve_and_call,  // Auto (unresolved)
    &crc_sw,
#if defined(__x86_64__)
    &crc_hw1, &crc_x3<false>, &crc_x3<true>,
#else
    &crc_sw, &crc_sw, &crc_sw,
#endif
};
static_assert(static_cast<int>(Crc32cImpl::Auto) == 0 && static_cast<int>(Crc32cImpl::Sw) == 1 &&
              static_cast<int>(Crc32cImpl::Hw1) == 2 && static_cast<int>(Crc32cImpl::Hw3) == 3 &&
              static_cast<int>(Crc32cImpl::Asm3) == 4 && std::size(kDispatch) == 5);

}  // namespace

std::uint32_t crc32c(std::uint32_t crc, const void* data, std::size_t len) noexcept {
  return kDispatch[static_cast<std::size_t>(g_impl.load(std::memory_order_relaxed))](
      crc, static_cast<const unsigned char*>(data), len);
}

bool crc32c_impl_supported(Crc32cImpl impl) noexcept {
  switch (impl) {
    case Crc32cImpl::Auto:
    case Crc32cImpl::Sw: return true;
#if defined(__x86_64__)
    case Crc32cImpl::Hw1:
    case Crc32cImpl::Hw3:
    case Crc32cImpl::Asm3: return kHasSse42;
#endif
    default: return false;
  }
}

// Auto rule, from `rstratix-bench --only=crc` on an i7-12700F (see bench/bench_crc.cpp):
// asm3 and hw3 are within noise of each other at every size (both saturate the CRC
// unit at ~3x hw1 from 1 KiB up) and both are identical to hw1 below 3*SHORT = 768 B,
// where they take the serial path. On a tie we prefer the intrinsics (hw3): the
// compiler can inline and schedule it and it needs no hand-maintained code; asm3 stays
// available via crc32c_set_impl("asm3") / RSTRATIX_CRC32C=asm3.
Crc32cImpl crc32c_auto_impl() noexcept {
  if (crc32c_impl_supported(Crc32cImpl::Hw3)) return Crc32cImpl::Hw3;
  return Crc32cImpl::Sw;
}

std::uint32_t crc32c_with(Crc32cImpl impl, std::uint32_t crc, const void* data, std::size_t len) noexcept {
  if (impl == Crc32cImpl::Auto) impl = crc32c_auto_impl();
  if (!crc32c_impl_supported(impl)) impl = Crc32cImpl::Sw;
  return fn_of(impl)(crc, static_cast<const unsigned char*>(data), len);
}

const char* crc32c_impl_name(Crc32cImpl impl) noexcept {
  switch (impl) {
    case Crc32cImpl::Auto: return "auto";
    case Crc32cImpl::Sw: return "sw";
    case Crc32cImpl::Hw1: return "hw1";
    case Crc32cImpl::Hw3: return "hw3";
    case Crc32cImpl::Asm3: return "asm3";
  }
  return "?";
}

Crc32cImpl crc32c_impl() noexcept { return resolve_once(); }

const char* crc32c_impl_name() noexcept { return crc32c_impl_name(crc32c_impl()); }

bool crc32c_set_impl(Crc32cImpl impl) noexcept {
  if (!crc32c_impl_supported(impl)) return false;
  if (impl == Crc32cImpl::Auto) impl = crc32c_auto_impl();
  g_impl.store(impl, std::memory_order_relaxed);
  return true;
}

bool crc32c_set_impl(std::string_view name) noexcept {
  for (auto i : {Crc32cImpl::Auto, Crc32cImpl::Sw, Crc32cImpl::Hw1, Crc32cImpl::Hw3, Crc32cImpl::Asm3})
    if (name == crc32c_impl_name(i)) return crc32c_set_impl(i);
  return false;
}

}  // namespace rstratix
