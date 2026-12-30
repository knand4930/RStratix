#pragma once
// Checksummed backup and restore of a stopped node's data directory.
//
// A backup is a directory: data/ holds a copy of every file, MANIFEST lists them with size
// and CRC-32C, one JSON object per line, and ends with a line that covers the lines before
// it. The manifest is written last, so an interrupted backup has none and is never taken
// for a complete one.
//
// create_backup() needs a stopped node: its files are only consistent with each other then.
// Both it and restore take the data directory's lock, so a running node refuses them. A
// running node backs itself up with write_backup() (node/online_backup.hpp).
// A restore that did not finish leaves a marker that keeps a node from starting on it.
#include <cstdint>
#include <filesystem>
#include <functional>
#include <string>
#include <vector>

#include "rstratix/broker/errors.hpp"
#include "rstratix/storage/capture.hpp"
#include "rstratix/storage/keyring.hpp"

namespace rstratix::ops {

inline constexpr const char* kRestoreMarker = ".restore-incomplete";
inline constexpr const char* kStageDir = ".backup";  // links of a backup that is being taken

struct BackupInfo {
  std::uint64_t files = 0, bytes = 0;
  std::int64_t created_ms = 0;
  std::string version;      // of the RStratix that wrote it
  bool clean = true;        // false: the node had not shut down cleanly (it recovers on start)
  bool replicated = false;  // holds Raft state: restore every replica of the set together
  bool online = false;      // taken while the node ran: of a cluster, it restores as a new one only
  std::uint64_t shared_bytes = 0;  // of `bytes`, linked to an earlier backup (known when it is made)
  std::uint64_t replica = 0;  // the replica it was taken from (online backups)
  std::vector<std::string> elsewhere;  // replicated "q:<queue>" and "s:<stream>" that this replica had no copy of
  std::vector<std::string> keys;  // names of the master keys that its files are encrypted with: they are not in the backup
};

// `dest` must not exist or be empty. Logs, crash reports and lock files are left out.
Result<BackupInfo> create_backup(const std::filesystem::path& data_dir, const std::filesystem::path& dest);
// What a running node captured (storage/capture.hpp). `progress` is told the bytes written so
// far and may wait; when it returns false the backup is given up and `dest` removed.
// `previous`: a complete backup on the same file system, or empty. A segment that it holds
// with the same path, size and checksum is linked instead of written again.
Result<BackupInfo> write_backup(const storage::Capture& c, const std::filesystem::path& dest, BackupInfo info,
                                const std::function<bool(std::uint64_t)>& progress, const std::filesystem::path& previous = {});
// Re-reads every file. `problems` receives each missing, changed or unexpected file.
Result<BackupInfo> verify_backup(const std::filesystem::path& backup, std::vector<std::string>* problems = nullptr);
// `data_dir` must not exist or be empty. Checksums are checked while copying. `finish` works
// on the restored directory before a node may start on it.
Result<BackupInfo> restore_backup(const std::filesystem::path& backup, const std::filesystem::path& data_dir,
                                  const std::function<void(const BackupInfo&)>& finish = nullptr);
Result<BackupInfo> read_backup_info(const std::filesystem::path& backup);  // the manifest only

// Turns the restored replication directory of replica `self` into a cluster of one, with all
// data. The other replicas are added to it as to any cluster (docs/REPLICATION.md). For the
// `finish` of restore_backup(). Throws.
// `without`: resources that the backup does not hold (BackupInfo::elsewhere); the new cluster
// does not know them. `crypt`: the keys, when the backup is of an encrypted node.
void make_new_cluster(const std::filesystem::path& raft_dir, std::uint64_t self, const std::vector<std::string>& without = {}, const storage::Crypt& crypt = {});

}  // namespace rstratix::ops
