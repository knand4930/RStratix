#pragma once
#include <cstdint>
#include <random>
#include <string>
#include <string_view>

namespace rstratix {

// Non-cryptographic random hex ids (request / trace / span ids).
inline std::string random_hex(std::size_t bytes) {
  thread_local std::mt19937_64 rng{std::random_device{}() ^ (static_cast<std::uint64_t>(std::random_device{}()) << 32)};
  static const char* k = "0123456789abcdef";
  std::string s;
  s.reserve(bytes * 2);
  for (std::size_t i = 0; i < bytes; ++i) {
    auto b = static_cast<unsigned>(rng() & 0xff);
    s.push_back(k[b >> 4]);
    s.push_back(k[b & 15]);
  }
  return s;
}

// W3C traceparent "00-<32 hex trace id>-<16 hex parent id>-<flags>"; returns trace id or "".
inline std::string trace_id_from_traceparent(std::string_view tp) {
  if (tp.size() < 55 || tp[2] != '-' || tp[35] != '-') return {};
  auto id = tp.substr(3, 32);
  for (char c : id)
    if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) return {};
  return std::string(id);
}
inline std::string make_traceparent(const std::string& trace_id) { return "00-" + trace_id + "-" + random_hex(8) + "-01"; }

}  // namespace rstratix
