#include "rstratix/broker/subject.hpp"

#include <charconv>

namespace rstratix {

std::vector<std::string_view> tokenize(std::string_view s) {
  std::vector<std::string_view> out;
  std::size_t start = 0;
  for (;;) {
    auto p = s.find('.', start);
    out.push_back(s.substr(start, p == std::string_view::npos ? std::string_view::npos : p - start));
    if (p == std::string_view::npos) break;
    start = p + 1;
  }
  return out;
}

namespace {
bool bad_char(char c) { return c == ' ' || c == '\t' || c == '\r' || c == '\n' || c == '\0'; }
}  // namespace

bool valid_subject(std::string_view s) {
  if (s.empty()) return false;
  for (auto t : tokenize(s)) {
    if (t.empty() || t == "*" || t == ">" || t == "#") return false;
    for (char c : t)
      if (bad_char(c)) return false;
  }
  return true;
}

bool valid_filter(std::string_view f) {
  if (f.empty()) return false;
  auto toks = tokenize(f);
  for (std::size_t i = 0; i < toks.size(); ++i) {
    auto t = toks[i];
    if (t.empty()) return false;
    if (t == ">" && i + 1 != toks.size()) return false;
    for (char c : t)
      if (bad_char(c)) return false;
  }
  return true;
}

bool is_literal(std::string_view f) {
  for (auto t : tokenize(f))
    if (t == "*" || t == ">" || t == "#") return false;
  return true;
}

namespace {
bool match(const std::vector<std::string_view>& f, std::size_t fi, const std::vector<std::string_view>& s,
           std::size_t si) {
  while (fi < f.size()) {
    auto t = f[fi];
    if (t == ">") return si < s.size();
    if (t == "#") {
      if (fi + 1 == f.size()) return true;
      for (std::size_t k = si; k <= s.size(); ++k)
        if (match(f, fi + 1, s, k)) return true;
      return false;
    }
    if (si >= s.size()) return false;
    if (t != "*" && t != s[si]) return false;
    ++fi;
    ++si;
  }
  return si == s.size();
}
}  // namespace

bool subject_matches(std::string_view filter, std::string_view subject) {
  if (filter == subject) return true;
  return match(tokenize(filter), 0, tokenize(subject), 0);
}

std::string map_subject(std::string_view src, std::string_view dest, std::string_view subject) {
  auto f = tokenize(src), s = tokenize(subject);
  if (!match(f, 0, s, 0)) return {};
  std::vector<std::string> wild;  // captured tokens for each wildcard, in order
  for (std::size_t i = 0; i < f.size(); ++i) {
    if (f[i] == "*") wild.emplace_back(s[i]);
    else if (f[i] == ">") {
      std::string rest;
      for (std::size_t k = i; k < s.size(); ++k) rest += (k > i ? "." : "") + std::string(s[k]);
      wild.push_back(rest);
    }
  }
  std::string out;
  std::size_t p = 0;
  while (p < dest.size()) {
    auto open = dest.find("{{", p);
    if (open == std::string_view::npos) {
      out += dest.substr(p);
      break;
    }
    out += dest.substr(p, open - p);
    auto close = dest.find("}}", open);
    if (close == std::string_view::npos) return {};
    auto expr = dest.substr(open + 2, close - open - 2);
    while (!expr.empty() && expr.front() == ' ') expr.remove_prefix(1);
    while (!expr.empty() && expr.back() == ' ') expr.remove_suffix(1);
    if (!expr.starts_with("wildcard(") || !expr.ends_with(")")) return {};
    auto num = expr.substr(9, expr.size() - 10);
    std::size_t idx = 0;
    auto [ptr, ec] = std::from_chars(num.data(), num.data() + num.size(), idx);
    if (ec != std::errc{} || idx == 0 || idx > wild.size()) return {};
    out += wild[idx - 1];
    p = close + 2;
  }
  return out;
}

}  // namespace rstratix
