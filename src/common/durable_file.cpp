#include "rstratix/common/durable_file.hpp"

#include <cerrno>
#include <system_error>

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

namespace rstratix {
namespace {
[[noreturn]] void fail(int e, const std::string& what) { throw std::system_error(e, std::generic_category(), what); }
}  // namespace

void sync_directory(const std::filesystem::path& dir) {
  auto name = dir.empty() ? std::filesystem::path(".") : dir;
  int fd = ::open(name.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  if (fd < 0) fail(errno, "open directory " + name.string());
  int e = ::fsync(fd) == 0 ? 0 : errno;
  ::close(fd);
  if (e) fail(e, "fsync directory " + name.string());
}

void write_durable(const std::filesystem::path& path, std::string_view data, mode_t mode, bool sync) {
  auto tmp = path;
  tmp += ".tmp";
  // A leftover of an interrupted write may have other permissions: start with a new file.
  if (::unlink(tmp.c_str()) != 0 && errno != ENOENT) fail(errno, "replace " + tmp.string());
  int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, mode);
  if (fd < 0) fail(errno, "create " + tmp.string());
  int e = 0;
  while (!data.empty() && !e) {
    auto n = ::write(fd, data.data(), data.size());
    if (n >= 0) data.remove_prefix(static_cast<std::size_t>(n));
    else if (errno != EINTR) e = errno;
  }
  if (!e && sync && ::fsync(fd) != 0) e = errno;
  if (::close(fd) != 0 && !e) e = errno;
  if (!e && ::rename(tmp.c_str(), path.c_str()) != 0) e = errno;
  if (e) {
    ::unlink(tmp.c_str());
    fail(e, "write " + path.string());
  }
  if (sync) sync_directory(path.parent_path());
}

}  // namespace rstratix
