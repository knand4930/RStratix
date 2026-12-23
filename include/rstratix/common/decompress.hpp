#pragma once
#include <cstddef>
#include <string>
#include <string_view>

#include "rstratix/common/bytes.hpp"

namespace rstratix {

// Native decoders for the compression formats clients send (no external library). Input
// is untrusted: every read and copy is bounds-checked, malformed data throws DecodeError,
// and output beyond `max_out` throws DecompressLimit before it is allocated. Content
// checksums inside the formats are not verified: callers check their own CRC over the
// compressed bytes. Dictionaries are not supported.
struct DecompressLimit : DecodeError {
  using DecodeError::DecodeError;
};

std::string gunzip(std::string_view in, std::size_t max_out);              // RFC 1952 / 1951, several members
std::string snappy_decompress(std::string_view in, std::size_t max_out);   // raw block, or the xerial stream framing
std::string lz4_decompress(std::string_view in, std::size_t max_out);      // LZ4 frame format
std::string zstd_decompress(std::string_view in, std::size_t max_out);     // RFC 8878, several frames

}  // namespace rstratix
