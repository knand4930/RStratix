#include <algorithm>
#include <cstdint>
#include <random>
#include <string>
#include <vector>

#include "rstratix/common/crc32c.hpp"
#include "test.hpp"

using namespace rstratix;

namespace {

constexpr Crc32cImpl kAll[] = {Crc32cImpl::Sw, Crc32cImpl::Hw1, Crc32cImpl::Hw3, Crc32cImpl::Asm3, Crc32cImpl::Auto};

std::vector<Crc32cImpl> supported() {
  std::vector<Crc32cImpl> v;
  for (auto i : kAll)
    if (crc32c_impl_supported(i)) v.push_back(i);
  return v;
}

std::vector<unsigned char> random_bytes(std::size_t n, std::uint64_t seed) {
  std::mt19937_64 rng(seed);
  std::vector<unsigned char> b(n);
  for (auto& c : b) c = static_cast<unsigned char>(rng());
  return b;
}

// Restores the process-wide selection on scope exit.
struct ImplGuard {
  Crc32cImpl saved = crc32c_impl();
  ~ImplGuard() { crc32c_set_impl(saved); }
};

}  // namespace

TEST("crc/known vectors") {
  std::string z32(32, '\0'), f32(32, '\xff');
  for (auto i : supported()) {
    CHECK_EQ(crc32c_with(i, 0, "123456789", 9), 0xE3069283u);
    CHECK_EQ(crc32c_with(i, 0, "", 0), 0u);
    CHECK_EQ(crc32c_with(i, 0, z32.data(), 32), 0x8A9136AAu);
    CHECK_EQ(crc32c_with(i, 0, f32.data(), 32), 0x62A8AB43u);
  }
  CHECK_EQ(crc32c("123456789"), 0xE3069283u);
  CHECK_EQ(crc32c(z32), 0x8A9136AAu);
  CHECK_EQ(crc32c(f32), 0x62A8AB43u);
  // Large zero / 0xFF buffers through the 3-way paths (LONG and SHORT blocks).
  std::string bz(3 * 8192 * 2 + 3 * 256 + 13, '\0'), bf(bz.size(), '\xff');
  auto ref_z = crc32c_with(Crc32cImpl::Sw, 0, bz.data(), bz.size());
  auto ref_f = crc32c_with(Crc32cImpl::Sw, 0, bf.data(), bf.size());
  for (auto i : supported()) {
    CHECK_EQ(crc32c_with(i, 0, bz.data(), bz.size()), ref_z);
    CHECK_EQ(crc32c_with(i, 0, bf.data(), bf.size()), ref_f);
  }
}

TEST("crc/all impls match sw for lengths 0..2000") {
  auto buf = random_bytes(2000 + 16, 1);
  auto impls = supported();
  for (std::size_t len = 0; len <= 2000; ++len) {
    const unsigned char* p = buf.data() + (len % 16);
    std::uint32_t init = static_cast<std::uint32_t>(len * 2654435761u);
    auto ref0 = crc32c_with(Crc32cImpl::Sw, 0, p, len);
    auto ref1 = crc32c_with(Crc32cImpl::Sw, init, p, len);
    for (auto i : impls) {
      CHECK_EQ(crc32c_with(i, 0, p, len), ref0);
      CHECK_EQ(crc32c_with(i, init, p, len), ref1);
    }
  }
}

TEST("crc/all impls match sw for random lengths and alignments") {
  constexpr std::size_t kMax = 200 * 1024;
  auto buf = random_bytes(kMax + 16, 2);
  auto impls = supported();
  std::mt19937_64 rng(3);
  // Lengths around the block boundaries (3*256, 3*8192) plus random ones.
  std::vector<std::size_t> lens;
  for (std::size_t base : {std::size_t{768}, std::size_t{24576}, std::size_t{2 * 24576}})
    for (std::size_t d = 0; d < 20; ++d) lens.push_back(base - 10 + d);
  for (int k = 0; k < 60; ++k) lens.push_back(static_cast<std::size_t>(rng() % (kMax + 1)));
  for (std::size_t len : lens) {
    const unsigned char* p = buf.data() + rng() % 16;
    auto init = static_cast<std::uint32_t>(rng());
    auto ref = crc32c_with(Crc32cImpl::Sw, init, p, len);
    for (auto i : impls) CHECK_EQ(crc32c_with(i, init, p, len), ref);
  }
}

TEST("crc/incremental chaining") {
  auto buf = random_bytes(100'000, 4);
  std::mt19937_64 rng(5);
  for (auto i : supported()) {
    auto whole = crc32c_with(i, 0, buf.data(), buf.size());
    for (int k = 0; k < 20; ++k) {
      std::size_t cut = rng() % (buf.size() + 1);
      auto a = crc32c_with(i, 0, buf.data(), cut);
      CHECK_EQ(crc32c_with(i, a, buf.data() + cut, buf.size() - cut), whole);
    }
    // Many small pieces.
    std::uint32_t c = 0;
    for (std::size_t off = 0; off < buf.size();) {
      std::size_t n = std::min<std::size_t>(rng() % 3000, buf.size() - off);
      c = crc32c_with(i, c, buf.data() + off, n);
      off += n;
    }
    CHECK_EQ(c, whole);
  }
}

TEST("crc/set_impl roundtrip") {
  ImplGuard guard;
  CHECK(crc32c_impl() != Crc32cImpl::Auto);
  CHECK(crc32c_impl_supported(crc32c_auto_impl()));
  CHECK(crc32c_auto_impl() != Crc32cImpl::Auto);
  for (auto i : kAll) {
    std::string name = crc32c_impl_name(i);
    bool ok = crc32c_set_impl(name);
    CHECK_EQ(ok, crc32c_impl_supported(i));
    if (!ok) continue;
    auto expect = i == Crc32cImpl::Auto ? crc32c_auto_impl() : i;
    CHECK(crc32c_impl() == expect);
    CHECK_EQ(std::string(crc32c_impl_name()), std::string(crc32c_impl_name(expect)));
    CHECK_EQ(crc32c("123456789"), 0xE3069283u);
  }
  CHECK(!crc32c_set_impl("nope"));
  CHECK(!crc32c_set_impl(""));
  CHECK(crc32c_set_impl(Crc32cImpl::Sw));
  CHECK_EQ(std::string(crc32c_impl_name()), std::string("sw"));
  CHECK(!crc32c_set_impl("nope"));  // failed set leaves selection unchanged
  CHECK(crc32c_impl() == Crc32cImpl::Sw);
}
