#pragma once
// RSTRATIX_TEST_ENCRYPT=1: the suites that store something run with encryption at rest, so that
// all of them are tests of it as well.
#include <cstdlib>
#include <filesystem>
#include <fstream>

#include "rstratix/common/config.hpp"
#include "rstratix/storage/keyring.hpp"
#include "test.hpp"

namespace rtest {

inline void write_keys(const std::filesystem::path& file, const std::vector<std::string>& keys) {
  auto tmp = file.string() + ".new";
  {
    std::ofstream out(tmp);
    std::filesystem::permissions(tmp, std::filesystem::perms::owner_read | std::filesystem::perms::owner_write);
    for (auto& k : keys) out << k << "\n";
  }
  std::filesystem::rename(tmp, file);
}

// "" unless the variable is set.
inline const std::string& key_file() {
  static TempDir dir;
  static const std::string file = [] {
    if (!std::getenv("RSTRATIX_TEST_ENCRYPT")) return std::string();
    write_keys(dir.path / "keys", {std::string(64, 'a')});
    return (dir.path / "keys").string();
  }();
  return file;
}
inline void maybe_encrypt(rstratix::Config& c) { c.encryption_key_file = key_file(); }
inline rstratix::storage::Crypt maybe_crypt() { return {rstratix::storage::Keyring::open(key_file()), true}; }

}  // namespace rtest
