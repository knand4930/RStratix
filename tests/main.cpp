#include <cstring>

#include "rstratix/common/log.hpp"
#include "test.hpp"

int main(int argc, char** argv) {
  bool verbose = std::getenv("RSTRATIX_TEST_LOG");
  rstratix::log::set_level(verbose ? rstratix::log::Level::debug : rstratix::log::Level::error);
  rstratix::log::set_audit(verbose);
  int passed = 0, failed = 0;
  std::vector<std::string> failures;
  for (auto& c : rtest::registry()) {
    if (argc > 1 && !std::strstr(c.name, argv[1])) continue;
    auto t0 = std::chrono::steady_clock::now();
    try {
      c.fn();
      auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count();
      std::cout << "  ok    " << c.name << " (" << ms << " ms)\n";
      ++passed;
    } catch (const std::exception& e) {
      std::cout << "  FAIL  " << c.name << "\n        " << e.what() << "\n";
      failures.push_back(c.name);
      ++failed;
    }
  }
  std::cout << "\n" << passed << " passed, " << failed << " failed\n";
  for (auto& f : failures) std::cout << "  failed: " << f << "\n";
  return failed ? 1 : 0;
}
