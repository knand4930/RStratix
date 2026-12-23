#include "rstratix/storage/meta_store.hpp"

#include <fcntl.h>
#include <unistd.h>

#include <system_error>

#include "rstratix/common/bytes.hpp"
#include "rstratix/common/crc32c.hpp"
#include "rstratix/common/log.hpp"

namespace rstratix::storage {

namespace json = boost::json;

namespace {
std::string frame(const std::string& kind, json::object v) {
  json::object o;
  o["k"] = kind;
  o["v"] = std::move(v);
  auto body = json::serialize(o);
  std::string out;
  Writer w(out);
  w.fixed(static_cast<std::uint32_t>(body.size()));
  w.fixed(crc32c(body));
  w.raw(body);
  return out;
}
void write_all(int fd, const std::string& s) {
  const char* p = s.data();
  std::size_t n = s.size();
  while (n) {
    auto w = ::write(fd, p, n);
    if (w < 0) {
      if (errno == EINTR) continue;
      throw std::system_error(errno, std::generic_category(), "metastore write");
    }
    p += w;
    n -= static_cast<std::size_t>(w);
  }
}
}  // namespace

MetaStore::MetaStore(std::filesystem::path file, bool sync) : file_(std::move(file)), sync_(sync) {
  std::filesystem::create_directories(file_.parent_path());
}

MetaStore::~MetaStore() {
  if (fd_ >= 0) ::close(fd_);
}

void MetaStore::open_for_append() {
  if (fd_ >= 0) ::close(fd_);
  fd_ = ::open(file_.c_str(), O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
  if (fd_ < 0) throw std::system_error(errno, std::generic_category(), "open " + file_.string());
}

std::vector<MetaStore::Entry> MetaStore::load() {
  std::lock_guard lk(mu_);
  std::vector<Entry> out;
  std::string data;
  if (int fd = ::open(file_.c_str(), O_RDONLY | O_CLOEXEC); fd >= 0) {
    char buf[1 << 16];
    for (ssize_t r; (r = ::read(fd, buf, sizeof buf)) > 0;) data.append(buf, static_cast<std::size_t>(r));
    ::close(fd);
  }
  std::size_t pos = 0;
  while (pos + 8 <= data.size()) {
    Reader h(std::string_view(data).substr(pos, 8));
    auto len = h.fixed<std::uint32_t>();
    auto crc = h.fixed<std::uint32_t>();
    if (pos + 8 + len > data.size()) break;
    auto body = std::string_view(data).substr(pos + 8, len);
    if (crc32c(body) != crc) break;
    boost::system::error_code ec;
    auto v = json::parse(body, ec);
    if (ec || !v.is_object()) break;
    auto& o = v.as_object();
    auto* k = o.if_contains("k");
    auto* val = o.if_contains("v");
    if (!k || !k->is_string() || !val || !val->is_object()) break;
    out.emplace_back(std::string(k->as_string()), val->as_object());
    pos += 8 + len;
  }
  if (pos != data.size()) {
    log::emit(log::Level::warn, "storage", "metadata journal recovery: discarding torn/corrupt tail",
              {{"file", file_.string()}, {"bytes", std::to_string(data.size() - pos)}});
    if (::truncate(file_.c_str(), static_cast<off_t>(pos)) != 0)
      throw std::system_error(errno, std::generic_category(), "truncate " + file_.string());
  }
  since_compact_ = out.size();
  open_for_append();
  return out;
}

void MetaStore::append(const std::string& kind, json::object value) {
  auto rec = frame(kind, std::move(value));
  std::lock_guard lk(mu_);
  if (fd_ < 0) open_for_append();
  write_all(fd_, rec);
  if (sync_) ::fdatasync(fd_);
  ++since_compact_;
}

void MetaStore::sync() {
  std::lock_guard lk(mu_);
  if (!sync_ && fd_ >= 0 && ::fdatasync(fd_) != 0) throw std::runtime_error("metadata journal: fdatasync failed");
}

void MetaStore::compact(const std::vector<Entry>& snapshot) {
  std::string all;
  for (auto& [k, v] : snapshot) all += frame(k, v);
  auto tmp = file_;
  tmp += ".tmp";
  std::lock_guard lk(mu_);
  int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
  if (fd < 0) throw std::system_error(errno, std::generic_category(), "open " + tmp.string());
  write_all(fd, all);
  ::fdatasync(fd);
  ::close(fd);
  std::filesystem::rename(tmp, file_);
  if (int dfd = ::open(file_.parent_path().c_str(), O_RDONLY | O_DIRECTORY); dfd >= 0) {
    ::fsync(dfd);
    ::close(dfd);
  }
  since_compact_ = snapshot.size();
  open_for_append();
}

}  // namespace rstratix::storage
