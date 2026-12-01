// rstratix-bench --only=crc : CRC32C kernel throughput per implementation.
//
// Each cell is the best of kReps timed runs (after calibration/warmup); every run calls the public
// crc32c() (so dispatch overhead is included) enough times to last >= kMinRunSec. Calls are
// chained through the CRC value so they cannot be elided or overlapped by the compiler.
// The buffer is reused, so all sizes are cache-resident (1 MiB fits in L2).
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <string>
#include <vector>

#include "rstratix/common/crc32c.hpp"

using namespace rstratix;

namespace {

using clk = std::chrono::steady_clock;
constexpr int kReps = 15;
constexpr double kMinRunSec = 0.02;

double run(const unsigned char* p, std::size_t size, std::size_t iters, std::uint32_t& sink) {
  std::uint32_t c = sink;
  auto t0 = clk::now();
  for (std::size_t i = 0; i < iters; ++i) c = crc32c(c, p, size);
  auto t1 = clk::now();
  sink = c;
  return std::chrono::duration<double>(t1 - t0).count();
}

// Iteration count so one run of `size` bytes lasts >= kMinRunSec (doubles as warmup).
std::size_t calibrate(const unsigned char* p, std::size_t size, std::uint32_t& sink) {
  std::size_t iters = 1;
  for (;;) {
    double t = run(p, size, iters, sink);
    if (t >= kMinRunSec) return iters;
    iters = t <= 0 ? iters * 16 : std::max(iters * 2, static_cast<std::size_t>(iters * kMinRunSec / t * 1.2));
  }
}

}  // namespace

int bench_crc(int, char**) {
  const Crc32cImpl impls[] = {Crc32cImpl::Sw, Crc32cImpl::Hw1, Crc32cImpl::Hw3, Crc32cImpl::Asm3};
  const std::size_t sizes[] = {64, 256, 1024, 4096, 64 * 1024, 1024 * 1024};
  const Crc32cImpl saved = crc32c_impl();
  const Crc32cImpl autoi = crc32c_auto_impl();

  std::vector<unsigned char> buf(1024 * 1024 + 64);
  std::uint32_t x = 0x12345678;
  for (auto& b : buf) b = static_cast<unsigned char>((x = x * 1664525u + 1013904223u) >> 24);
  // 64-byte aligned start, like a freshly allocated record buffer.
  auto* p = buf.data() + ((64 - reinterpret_cast<std::uintptr_t>(buf.data()) % 64) % 64);

  std::printf("CRC32C throughput, GB/s (best of %d interleaved runs, chained calls via crc32c())\n", kReps);
  std::printf("auto -> %s   (RSTRATIX_CRC32C override; active now: %s)\n\n", crc32c_impl_name(autoi),
              crc32c_impl_name(saved));
  std::printf("%10s", "size");
  for (auto i : impls) std::printf(" %9s", crc32c_impl_name(i));
  std::printf(" %9s %8s %9s\n", "auto", "fastest", "asm3/hw3");

  std::uint32_t sink = 0;
  for (std::size_t size : sizes) {
    // Candidates: each supported impl, then "auto". Reps are interleaved round-robin so
    // frequency drift / background load hits every candidate alike; best-of-kReps each.
    constexpr std::size_t kN = std::size(impls) + 1;
    auto cand = [&](std::size_t k) { return k < std::size(impls) ? impls[k] : Crc32cImpl::Auto; };
    std::size_t iters[kN] = {};
    double best_t[kN];
    for (std::size_t k = 0; k < kN; ++k) {
      best_t[k] = 1e30;
      if (crc32c_set_impl(cand(k))) iters[k] = calibrate(p, size, sink);
    }
    for (int r = 0; r < kReps; ++r)
      for (std::size_t k = 0; k < kN; ++k)
        if (iters[k] && crc32c_set_impl(cand(k))) best_t[k] = std::min(best_t[k], run(p, size, iters[k], sink));
    double gbs[kN] = {};
    std::size_t best = 0;
    for (std::size_t k = 0; k < kN; ++k) {
      if (iters[k]) gbs[k] = static_cast<double>(size) * static_cast<double>(iters[k]) / best_t[k] / 1e9;
      if (k < std::size(impls) && gbs[k] > gbs[best]) best = k;
    }
    double auto_gbs = gbs[kN - 1];

    char label[32];
    if (size >= 1024 * 1024) std::snprintf(label, sizeof label, "%zu MiB", size >> 20);
    else if (size >= 1024) std::snprintf(label, sizeof label, "%zu KiB", size >> 10);
    else std::snprintf(label, sizeof label, "%zu B", size);
    std::printf("%10s", label);
    for (std::size_t k = 0; k < std::size(impls); ++k) {
      if (gbs[k] > 0) std::printf(" %9.2f", gbs[k]);
      else std::printf(" %9s", "n/a");
    }
    std::printf(" %9.2f %8s", auto_gbs, crc32c_impl_name(impls[best]));
    if (gbs[2] > 0 && gbs[3] > 0) std::printf(" %8.3fx", gbs[3] / gbs[2]);
    std::printf("\n");
  }
  crc32c_set_impl(saved);
  std::printf("\n(sink %08x)\n", sink);
  return 0;
}
