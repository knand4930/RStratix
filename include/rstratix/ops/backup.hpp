#pragma once
// Checksummed backup and restore of a stopped node's data directory.
//
// A backup is a directory: data/ holds a copy of every file, MANIFEST lists them with size
// and CRC-32C, one JSON object per line, and ends with a line that covers the lines before
// it. The manifest is written last, so an interrupted backup has none and is never taken
// for a complete one.
//
// The node must be stopped: its files are only consistent with each other then. Both
// create and restore take the data directory's lock, so a running node refuses them.
// A restore that did not finish leaves a marker that keeps a node from starting on it.
#include <cstdint>
#include <filesystem>
#include <string>
#include <vector>

#include "rstratix/broker/errors.hpp"

namespace rstratix::ops {

inline constexpr const char* kRestoreMarker = ".restore-incomplete";

struct BackupInfo {
  std::uint64_t files = 0, bytes = 0;
  std::int64_t created_ms = 0;
  std::string version;      // of the RStratix that wrote it
  bool clean = true;        // false: the node had not shut down cleanly (it recovers on start)
  bool replicated = false;  // holds Raft state: restore every replica of the set together
};

// `dest` must not exist or be empty. Logs, crash reports and lock files are left out.
Result<BackupInfo> create_backup(const std::filesystem::path& data_dir, const std::filesystem::path& dest);
// Re-reads every file. `problems` receives each missing, changed or unexpected file.
Result<BackupInfo> verify_backup(const std::filesystem::path& backup, std::vector<std::string>* problems = nullptr);
// `data_dir` must not exist or be empty. Checksums are checked while copying.
Result<BackupInfo> restore_backup(const std::filesystem::path& backup, const std::filesystem::path& data_dir);

}  // namespace rstratix::ops
