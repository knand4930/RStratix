#pragma once
// RSTRATIX_TEST_ENCRYPT=1: the suites that store something run with encryption at rest, so that
// all of them are tests of it as well. RSTRATIX_TEST_COMPRESS=1: complete nodes have small
// segments and compress them as soon as they are closed.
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
inline void maybe_encrypt(rstratix::Config& c) {
  c.encryption_key_file = key_file();
  if (!std::getenv("RSTRATIX_TEST_COMPRESS")) return;
  c.storage_compression = "lz4";
  c.storage_rewrite_mb_per_s = 0;
  c.segment_bytes = 64 << 10;
  c.retention_check_ms = 50;
}
inline rstratix::storage::Crypt maybe_crypt() { return {rstratix::storage::Keyring::open(key_file()), true}; }

}  // namespace rtest
