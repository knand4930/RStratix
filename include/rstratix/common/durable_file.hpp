#pragma once
// Small state files that must survive a power failure. A plain ofstream leaves the
// content in the page cache: after a power cut the name exists and the file is empty.
#include <filesystem>
#include <string_view>
#include <sys/types.h>

namespace rstratix {

// Forces the names in `dir` to disk (created, renamed and removed entries).
void sync_directory(const std::filesystem::path& dir);

// Replaces `path` as one step: temporary file, fsync, rename, fsync of the directory.
// After a power failure the file holds the old content or the new one, never a part.
// `mode` applies from the start, so a secret is at no moment readable by others.
// Throws std::system_error; the previous file is then unchanged unless only the last
// directory sync failed. sync=false skips both syncs (the rename stays atomic).
void write_durable(const std::filesystem::path& path, std::string_view data, mode_t mode = 0644, bool sync = true);

}  // namespace rstratix
