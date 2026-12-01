#pragma once
#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>

namespace rstratix {

// CRC-32C (Castagnoli), the checksum used by Kafka/Redpanda record batches.
// Runtime-dispatched: SSE4.2 hardware kernels when available, table fallback otherwise.
std::uint32_t crc32c(std::uint32_t crc, const void* data, std::size_t len) noexcept;
inline std::uint32_t crc32c(std::string_view s) noexcept { return crc32c(0, s.data(), s.size()); }

// ---- implementation selection / introspection (benchmarks, tests, diagnostics) ----
//   Sw   portable byte-wise table
//   Hw1  SSE4.2 crc32q, one serial dependency chain
//   Hw3  SSE4.2 intrinsics, three interleaved chains + GF(2) shift combine
//   Asm3 hand-written x86-64 assembly 3-chain kernel + the same combine
//   Auto the fastest supported one on this machine (see crc32c.cpp for the rule)
enum class Crc32cImpl : std::uint8_t { Auto, Sw, Hw1, Hw3, Asm3 };

// True if `impl` can run on this CPU (Auto and Sw always can).
bool crc32c_impl_supported(Crc32cImpl impl) noexcept;
// What Auto resolves to on this machine (never Auto).
Crc32cImpl crc32c_auto_impl() noexcept;
// Computes with a specific implementation; an unsupported one falls back to Sw.
std::uint32_t crc32c_with(Crc32cImpl impl, std::uint32_t crc, const void* data, std::size_t len) noexcept;

// Name of an implementation ("auto", "sw", "hw1", "hw3", "asm3").
const char* crc32c_impl_name(Crc32cImpl impl) noexcept;
// Name of the implementation crc32c() currently uses (never "auto").
const char* crc32c_impl_name() noexcept;
// The implementation crc32c() currently uses (never Auto).
Crc32cImpl crc32c_impl() noexcept;

// Selects the implementation used by crc32c() process-wide. Returns false (and leaves
// the selection unchanged) if the name is unknown or unsupported on this CPU.
// The initial selection is Auto, or $RSTRATIX_CRC32C (sw|hw1|hw3|asm3|auto) if set and valid.
bool crc32c_set_impl(Crc32cImpl impl) noexcept;
bool crc32c_set_impl(std::string_view name) noexcept;

}  // namespace rstratix
