#pragma once
// The files of a running node as they are at one moment, for a backup.
//
// Every file is hard-linked into a stage directory next to the data, and the bytes that count
// are noted: files here only grow at their end or are replaced as a whole (write, rename), so
// the linked file keeps those bytes whatever the node does next, a deletion included. That
// takes microseconds per file. The owner of a file calls this under its own lock; the bytes
// are copied afterwards, without any lock.
#include <cstdint>
#include <filesystem>
#include <map>
#include <mutex>
#include <optional>
#include <string>

namespace rstratix::storage {

class Capture {
 public:
  struct Item {
    std::filesystem::path from;
    std::uint64_t size = 0;
    bool moved = false;  // a segment on the second storage tier: retention may delete it meanwhile
  };
  // `stage` must be empty and on the same file system as `data_dir`.
  Capture(std::filesystem::path data_dir, std::filesystem::path stage);

  // `file` is below data_dir. `size`: the bytes that count; the rest is space written ahead.
  // A file that was captured before is replaced by its present state.
  void file(const std::filesystem::path& file, std::optional<std::uint64_t> size = std::nullopt);
  bool file_if_exists(const std::filesystem::path& file);
  // A segment that is somewhere else; in the backup it stands at `file`.
  void moved(const std::filesystem::path& file, const std::filesystem::path& from, std::uint64_t size);
  // Other contents than the file has.
  void replace(const std::filesystem::path& file, const std::string& contents);

  const std::filesystem::path& data_dir() const { return data_dir_; }
  // By path relative to data_dir.
  std::map<std::string, Item> items() const;
  std::optional<Item> find(const std::filesystem::path& file) const;

 private:
  std::string rel(const std::filesystem::path& file) const;
  std::filesystem::path next();
  std::filesystem::path data_dir_, stage_;
  mutable std::mutex mu_;
  std::map<std::string, Item> items_;
  std::uint64_t n_ = 0;
};

}  // namespace rstratix::storage
