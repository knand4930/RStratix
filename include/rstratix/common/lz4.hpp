#pragma once
// The LZ4 block format, written and read by our own code. Blocks of up to 64 KiB that depend on
// nothing before them; what holds them stores the length and a checksum of their contents.
#include <cstddef>
#include <memory>
#include <string>
#include <string_view>

namespace rstratix {

class Lz4Encoder {
 public:
  static constexpr std::size_t kMaxInput = 64 << 10;
  Lz4Encoder();
  ~Lz4Encoder();
  // Appends the block to `out`. false, and nothing is appended: it would have more than `limit`
  // bytes, or the input is empty or larger than kMaxInput.
  bool encode(std::string_view in, std::string& out, std::size_t limit);

 private:
  struct Tables;
  std::unique_ptr<Tables> t_;
};

// Decodes a block that holds exactly `size` bytes. false: it is not one. Never reads beyond
// `in` or writes beyond `to[size]`, whatever the input is.
bool lz4_decode(std::string_view in, char* to, std::size_t size);

}  // namespace rstratix
