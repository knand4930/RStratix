#pragma once
// Minimal self-contained test harness (no external dependency).
#include <chrono>
#include <filesystem>
#include <format>
#include <functional>
#include <iostream>
#include <random>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace rtest {

struct Failure : std::runtime_error {
  using std::runtime_error::runtime_error;
};

struct Case {
  const char* name;
  std::function<void()> fn;
};
inline std::vector<Case>& registry() {
  static std::vector<Case> r;
  return r;
}
struct Reg {
  Reg(const char* n, std::function<void()> f) { registry().push_back({n, std::move(f)}); }
};

template <class A, class B>
void check_eq(const A& a, const B& b, const char* ea, const char* eb, const char* file, int line) {
  if (!(a == b)) {
    std::ostringstream os;
    os << file << ":" << line << ": CHECK_EQ(" << ea << ", " << eb << ") failed";
    if constexpr (requires(std::ostream& o) { o << a; o << b; }) os << ": " << a << " != " << b;
    throw Failure(os.str());
  }
}

// Unique temp directory removed on scope exit.
struct TempDir {
  std::filesystem::path path;
  TempDir() {
    std::random_device rd;
    path = std::filesystem::temp_directory_path() / std::format("rstratix-test-{:x}{:x}", rd(), rd());
    std::filesystem::create_directories(path);
  }
  ~TempDir() {
    std::error_code ec;
    std::filesystem::remove_all(path, ec);
  }
  std::string str() const { return path.string(); }
};

// Polls `pred` until true or timeout.
inline bool eventually(const std::function<bool()>& pred, std::chrono::milliseconds timeout = std::chrono::seconds(5)) {
  auto end = std::chrono::steady_clock::now() + timeout;
  while (std::chrono::steady_clock::now() < end) {
    if (pred()) return true;
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  return pred();
}

}  // namespace rtest

#define RT_CAT2(a, b) a##b
#define RT_CAT(a, b) RT_CAT2(a, b)
#define TEST(name)                                                    \
  static void RT_CAT(test_fn_, __LINE__)();                           \
  static rtest::Reg RT_CAT(test_reg_, __LINE__)(name, RT_CAT(test_fn_, __LINE__)); \
  static void RT_CAT(test_fn_, __LINE__)()
#define CHECK(cond) \
  do { if (!(cond)) throw rtest::Failure(std::format("{}:{}: CHECK({}) failed", __FILE__, __LINE__, #cond)); } while (0)
#define CHECK_EQ(a, b) rtest::check_eq((a), (b), #a, #b, __FILE__, __LINE__)
namespace rtest {
template <class R>
auto unwrap(R&& r, const char* expr, const char* file, int line) {
  if (!r) throw Failure(std::format("{}:{}: {} failed: {}", file, line, expr, r.error().message));
  using V = typename std::remove_cvref_t<R>::value_type;
  if constexpr (std::is_void_v<V>) return;
  else return V(std::move(*r));
}
}  // namespace rtest
#define REQUIRE_OK(expr) rtest::unwrap((expr), #expr, __FILE__, __LINE__)
