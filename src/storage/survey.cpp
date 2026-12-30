#include "rstratix/storage/survey.hpp"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <boost/json.hpp>
#include <format>
#include <fstream>
#include <mutex>
#include <stdexcept>

#include "rstratix/common/durable_file.hpp"
#include "rstratix/storage/coded_file.hpp"

namespace rstratix::storage {

namespace fs = std::filesystem;
namespace json = boost::json;

namespace {
void look(const fs::path& file, Survey& s) {
  int fd = ::open(file.c_str(), O_RDONLY | O_CLOEXEC);
  if (fd < 0) return;  // removed meanwhile
  std::string head(CodedFile::kHeader, '\0');
  struct stat st {};
  auto n = ::fstat(fd, &st) == 0 ? ::pread(fd, head.data(), head.size(), 0) : -1;
  ::close(fd);
  if (n <= 0) return;
  head.resize(static_cast<std::size_t>(n));
  if (CodedFile::cut_short(head)) return;
  std::string key;
  try {
    if (CodedFile::is_coded(head, file.string())) key = CodedFile::key_of(head);
  } catch (const Damaged&) {
    s.damaged.push_back(file.string());
    return;
  }
  auto& f = key.empty() ? s.plain : s.keys[key];
  ++f.files, f.bytes += static_cast<std::uint64_t>(st.st_size);
}

void look_tiered(const fs::path& file, Survey& s) {
  std::ifstream in(file);
  std::string body((std::istreambuf_iterator<char>(in)), {});
  boost::system::error_code ec;
  auto v = json::parse(body, ec);
  if (ec || !v.is_object()) return;  // Log::open() reports it
  auto* list = v.as_object().if_contains("segments");
  if (!list || !list->is_array()) return;
  for (auto& x : list->get_array()) {
    auto* o = x.if_object();
    if (!o) continue;
    auto* key = o->if_contains("key");
    auto* bytes = o->if_contains(o->contains("disk") ? "disk" : "size");
    auto& f = key && key->is_string() ? s.keys[std::string(key->get_string())] : s.plain;
    ++f.files, f.bytes += bytes && bytes->is_number() ? bytes->to_number<std::uint64_t>() : 0;
  }
}
}  // namespace

Survey survey(const fs::path& data_dir) {
  Survey s;
  std::error_code ec;
  for (auto* top : {"streams", "queues", "raft"}) {
    bool raft = std::string_view(top) == "raft";
    for (auto it = fs::recursive_directory_iterator(data_dir / top, fs::directory_options::follow_directory_symlink, ec); !ec && it != fs::recursive_directory_iterator(); it.increment(ec)) {
      auto name = it->path().filename().string();
      if (raft ? name == "log" || name == "snapshot" : name.ends_with(".log") || name.ends_with(".log.lost")) look(it->path(), s);
      else if (name == "tiered.json") look_tiered(it->path(), s);
    }
  }
  look(data_dir / "meta" / "txn.wal", s);
  look(data_dir / "cache" / "snapshot.rsc", s);
  return s;
}

void require_keys(const fs::path& data_dir, const Keyring* keys) {
  std::string missing;
  std::uint64_t files = 0;
  for (auto& [name, f] : survey(data_dir).keys)
    if (!keys || !keys->has(name)) missing += (missing.empty() ? "" : ", ") + name, files += f.files;
  if (missing.empty()) return;
  throw std::runtime_error(std::format("{} files in {} are encrypted with a key that is not here ({}): {}. Nothing was changed.", files, data_dir.string(), missing,
                                       keys ? "add it to " + keys->file() + ", below the current one" : "set encryption_key_file to a file that holds it"));
}

void raise_format(const fs::path& data_dir, int version) {
  static std::mutex mu;
  std::lock_guard lk(mu);
  auto file = data_dir / "FORMAT";
  std::string name;
  int have = 0;
  if (std::ifstream in(file); in) in >> name >> have;
  if (have < version) write_durable(file, std::format("rstratix-storage {}\n", version));
}

}  // namespace rstratix::storage
