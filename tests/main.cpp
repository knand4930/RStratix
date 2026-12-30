// rstratix_tests [filter] [--shard=i/n]   (i = 0..n-1; the shards can run at the same time)
#include <sys/resource.h>

#include <cstdio>
#include <cstring>

#include "rstratix/common/log.hpp"
#include "test.hpp"

int main(int argc, char** argv) {
  // As rstratixd does. A test with several nodes and small segments came close to 1,024 files.
  if (rlimit l{}; ::getrlimit(RLIMIT_NOFILE, &l) == 0) l.rlim_cur = l.rlim_max, (void)::setrlimit(RLIMIT_NOFILE, &l);
  bool verbose = std::getenv("RSTRATIX_TEST_LOG");
  rstratix::log::set_level(verbose ? rstratix::log::Level::debug : rstratix::log::Level::error);
  rstratix::log::set_audit(verbose);
  int passed = 0, failed = 0;
  const char* filter = nullptr;
  unsigned shard = 0, shards = 1, at = 0;
  for (int i = 1; i < argc; ++i) {
    if (std::strncmp(argv[i], "--shard=", 8) != 0) filter = argv[i];
    else if (std::sscanf(argv[i] + 8, "%u/%u", &shard, &shards) != 2 || shard >= shards) {
      std::cerr << "bad " << argv[i] << " (want --shard=i/n with i < n)\n";
      return 2;
    }
  }
  std::vector<std::string> failures;
  for (auto& c : rtest::registry()) {
    if (filter && !std::strstr(c.name, filter)) continue;
    if (at++ % shards != shard) continue;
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
