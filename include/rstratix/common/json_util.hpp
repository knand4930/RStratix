#pragma once
#include <boost/json.hpp>
#include <cstdint>
#include <string>
#include <vector>

namespace rstratix::jsonu {

namespace json = boost::json;

inline std::string str(const json::object& o, const char* k, std::string def = {}) {
  if (auto* v = o.if_contains(k); v && v->is_string()) return std::string(v->as_string());
  return def;
}
// Numbers and booleans also accept their string forms, because REST query parameters
// (?limit=50&all=true) arrive as strings.
template <class T = std::int64_t>
T num(const json::object& o, const char* k, T def = {}) {
  if (auto* v = o.if_contains(k)) {
    if (v->is_int64()) return static_cast<T>(v->as_int64());
    if (v->is_uint64()) return static_cast<T>(v->as_uint64());
    if (v->is_double()) return static_cast<T>(v->as_double());
    if (v->is_string()) {
      auto s = std::string(v->as_string());
      try {
        std::size_t used = 0;
        double d = std::stod(s, &used);
        if (used == s.size() && !s.empty()) return static_cast<T>(d);
      } catch (...) {
      }
    }
  }
  return def;
}
inline bool boolean(const json::object& o, const char* k, bool def = false) {
  if (auto* v = o.if_contains(k)) {
    if (v->is_bool()) return v->as_bool();
    if (v->is_string()) {
      auto s = v->as_string();
      if (s == "true" || s == "1" || s == "yes") return true;
      if (s == "false" || s == "0" || s == "no") return false;
    }
  }
  return def;
}
inline json::object obj(const json::object& o, const char* k) {
  if (auto* v = o.if_contains(k); v && v->is_object()) return v->as_object();
  return {};
}
inline std::vector<std::string> strs(const json::object& o, const char* k) {
  std::vector<std::string> out;
  if (auto* v = o.if_contains(k); v && v->is_array())
    for (auto& e : v->as_array())
      if (e.is_string()) out.emplace_back(e.as_string());
  return out;
}
inline json::array to_array(const std::vector<std::string>& v) {
  json::array a;
  for (auto& s : v) a.emplace_back(s);
  return a;
}

}  // namespace rstratix::jsonu
