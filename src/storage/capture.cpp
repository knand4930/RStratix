#include "rstratix/storage/capture.hpp"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <fstream>
#include <stdexcept>
#include <system_error>

namespace rstratix::storage {

namespace fs = std::filesystem;

Capture::Capture(fs::path data_dir, fs::path stage) : data_dir_(std::move(data_dir)), stage_(std::move(stage)) {}

std::string Capture::rel(const fs::path& file) const {
  auto r = file.lexically_relative(data_dir_).generic_string();
  if (r.empty() || r.starts_with("..")) throw std::invalid_argument("backup: " + file.string() + " is outside the data directory");
  return r;
}

fs::path Capture::next() {
  std::lock_guard lk(mu_);
  return stage_ / std::to_string(++n_);
}

void Capture::file(const fs::path& file, std::optional<std::uint64_t> size) {
  auto to = next();
  if (::linkat(AT_FDCWD, file.c_str(), AT_FDCWD, to.c_str(), AT_SYMLINK_FOLLOW) != 0) {
    int e = errno;
    // No hard links here, or too many of them: the copy is made at once, under the owner's lock.
    if (e != EPERM && e != EXDEV && e != EMLINK && e != EOPNOTSUPP) throw std::system_error(e, std::generic_category(), "backup: link " + file.string());
    fs::copy_file(file, to);
  }
  struct stat st {};
  if (::stat(to.c_str(), &st) != 0) throw std::system_error(errno, std::generic_category(), "backup: stat " + to.string());
  auto have = static_cast<std::uint64_t>(st.st_size);
  if (size && *size > have) throw std::runtime_error("backup: " + file.string() + " is shorter than its contents");
  auto r = rel(file);
  std::lock_guard lk(mu_);
  auto& it = items_[r];
  std::error_code ec;
  if (!it.from.empty() && !it.moved) fs::remove(it.from, ec);
  it = Item{to, size.value_or(have), false};
}

bool Capture::file_if_exists(const fs::path& f) {
  try {
    file(f);
    return true;
  } catch (const std::system_error& e) {
    if (e.code() == std::errc::no_such_file_or_directory) return false;
    throw;
  }
}

void Capture::moved(const fs::path& file, const fs::path& from, std::uint64_t size) {
  auto r = rel(file);
  std::lock_guard lk(mu_);
  items_[r] = Item{from, size, true};
}

void Capture::replace(const fs::path& file, const std::string& contents) {
  auto to = next();
  {
    std::ofstream out(to, std::ios::binary);
    out.write(contents.data(), static_cast<std::streamsize>(contents.size()));
    out.close();
    if (!out) throw std::runtime_error("backup: cannot write " + to.string());
  }
  auto r = rel(file);
  std::lock_guard lk(mu_);
  auto& it = items_[r];
  std::error_code ec;
  if (!it.from.empty() && !it.moved) fs::remove(it.from, ec);
  it = Item{to, contents.size(), false};
}

std::map<std::string, Capture::Item> Capture::items() const {
  std::lock_guard lk(mu_);
  return items_;
}

std::optional<Capture::Item> Capture::find(const fs::path& file) const {
  auto r = rel(file);
  std::lock_guard lk(mu_);
  auto it = items_.find(r);
  return it == items_.end() ? std::nullopt : std::optional(it->second);
}

}  // namespace rstratix::storage
