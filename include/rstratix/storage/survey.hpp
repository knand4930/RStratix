#pragma once
// What the files of a data directory need to be read: looked up in their first bytes, without
// opening a log. For the check before a node touches anything, and for the operator.
#include <cstdint>
#include <filesystem>
#include <map>
#include <string>
#include <vector>

#include "rstratix/storage/keyring.hpp"

namespace rstratix::storage {

struct Survey {
  struct Files {
    std::uint64_t files = 0, bytes = 0;
  };
  std::map<std::string, Files> keys;  // by name of the master key
  Files plain;                        // not encrypted
  std::vector<std::string> damaged;   // the first bytes are neither one nor the other
};
// Segments (those on the second tier too), Raft logs and snapshots, the transaction log, the snapshot of the cache. A
// node may run on it.
Survey survey(const std::filesystem::path& data_dir);
// Throws when a file needs a key that is not in `keys` (nullptr: none), naming all of them.
void require_keys(const std::filesystem::path& data_dir, const Keyring* keys);

// Older versions must not open the directory from now on: raises the number in FORMAT.
inline constexpr int kFormatCoded = 4;
void raise_format(const std::filesystem::path& data_dir, int version);

}  // namespace rstratix::storage
