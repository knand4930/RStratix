#pragma once
#include <bit>
#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

namespace rstratix {

struct DecodeError : std::runtime_error {
  using std::runtime_error::runtime_error;
};

// Little-endian append-only encoder over a std::string buffer (reused across calls
// by callers to avoid allocations on hot paths).
class Writer {
 public:
  explicit Writer(std::string& buf) : b_(buf) {}
  template <class T>
  void fixed(T v) {
    static_assert(std::is_integral_v<T>);
    if constexpr (std::endian::native == std::endian::big) v = std::byteswap(v);
    char tmp[sizeof(T)];
    std::memcpy(tmp, &v, sizeof(T));
    b_.append(tmp, sizeof(T));
  }
  void u8(std::uint8_t v) { b_.push_back(static_cast<char>(v)); }
  void varint(std::uint64_t v) {
    if (v < 0x80) {  // most lengths and flags: one byte
      b_.push_back(static_cast<char>(v));
      return;
    }
    char tmp[10];  // encode on the stack, append once
    std::size_t n = 0;
    while (v >= 0x80) {
      tmp[n++] = static_cast<char>((v & 0x7F) | 0x80);
      v >>= 7;
    }
    tmp[n++] = static_cast<char>(v);
    b_.append(tmp, n);
  }
  void svarint(std::int64_t v) { varint((static_cast<std::uint64_t>(v) << 1) ^ static_cast<std::uint64_t>(v >> 63)); }
  void str(std::string_view s) {
    varint(s.size());
    b_.append(s);
  }
  void raw(std::string_view s) { b_.append(s); }
  std::size_t size() const { return b_.size(); }
  std::string& buffer() { return b_; }

 private:
  std::string& b_;
};

class Reader {
 public:
  explicit Reader(std::string_view d) : d_(d) {}
  template <class T>
  T fixed() {
    need(sizeof(T));
    T v;
    std::memcpy(&v, d_.data() + p_, sizeof(T));
    p_ += sizeof(T);
    if constexpr (std::endian::native == std::endian::big) v = std::byteswap(v);
    return v;
  }
  std::uint8_t u8() { return fixed<std::uint8_t>(); }
  std::uint64_t varint() {
    std::uint64_t v = 0;
    for (int shift = 0; shift < 64; shift += 7) {
      need(1);
      auto c = static_cast<std::uint8_t>(d_[p_++]);
      v |= static_cast<std::uint64_t>(c & 0x7F) << shift;
      if (!(c & 0x80)) return v;
    }
    throw DecodeError("varint overflow");
  }
  std::int64_t svarint() {
    auto u = varint();
    return static_cast<std::int64_t>((u >> 1) ^ (~(u & 1) + 1));
  }
  std::string_view str_view() {
    auto n = varint();
    need(n);
    auto s = d_.substr(p_, n);
    p_ += n;
    return s;
  }
  std::string str() { return std::string(str_view()); }
  std::string_view rest() { return d_.substr(std::exchange(p_, d_.size())); }
  bool empty() const { return p_ >= d_.size(); }
  std::size_t remaining() const { return d_.size() - p_; }

 private:
  void need(std::size_t n) const {
    if (d_.size() - p_ < n) throw DecodeError("truncated input");
  }
  std::string_view d_;
  std::size_t p_ = 0;
};

}  // namespace rstratix
