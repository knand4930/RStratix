#pragma once
#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>

namespace rstratix {

// CRC-32C (Castagnoli), the checksum used by Kafka/Redpanda record batches.
// Uses the SSE4.2 instruction when available at runtime, table fallback otherwise.
std::uint32_t crc32c(std::uint32_t crc, const void* data, std::size_t len) noexcept;
inline std::uint32_t crc32c(std::string_view s) noexcept { return crc32c(0, s.data(), s.size()); }

}  // namespace rstratix
