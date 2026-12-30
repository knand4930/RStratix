#include "rstratix/ops/backup.hpp"

#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <boost/json.hpp>
#include <cerrno>
#include <cstring>
#include <format>
#include <fstream>
#include <map>
#include <set>

#include "rstratix/common/clock.hpp"
#include "rstratix/common/crc32c.hpp"
#include "rstratix/common/durable_file.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/storage/coded_file.hpp"
#include "rstratix/storage/object_store.hpp"
#include "rstratix/storage/segment.hpp"

namespace rstratix::ops {

namespace fs = std::filesystem;
namespace json = boost::json;

namespace {

struct Fd {
  int fd = -1;
  explicit Fd(int f) : fd(f) {}
  ~Fd() {
    if (fd >= 0) ::close(fd);
  }
  Fd(const Fd&) = delete;
  Fd& operator=(const Fd&) = delete;
};

struct Fail {
  Error e;
};
[[noreturn]] void fail(Errc c, std::string m) { throw Fail{{c, std::move(m)}}; }
[[noreturn]] void fail_io(const std::string& what) {
  int e = errno;
  fail(e == ENOENT ? Errc::not_found : Errc::internal, what + ": " + std::strerror(e));
}

struct Entry {
  std::string path;
  bool dir = false;
  std::uint64_t size = 0;
  std::uint32_t crc = 0;
  unsigned mode = 0600;
};

struct Manifest {
  BackupInfo info;
  std::vector<Entry> entries;
};

struct Copied {
  std::uint64_t bytes = 0;
  std::uint32_t crc = 0;
  std::string head;  // the first bytes: they say which key the file needs
  void add(const char* p, std::size_t n) {
    crc = crc32c(crc, p, n);
    bytes += n;
    if (head.size() < storage::CodedFile::kHeader) head.append(p, std::min(n, storage::CodedFile::kHeader - head.size()));
  }
};

// The files that messages are in; others may begin with any bytes.
bool may_be_encrypted(const std::string& rel) {
  auto name = rel.substr(rel.rfind('/') + 1);
  return ((rel.starts_with("streams/") || rel.starts_with("queues/")) && (name.ends_with(".log") || name.ends_with(".log.lost"))) ||
         (rel.starts_with("raft/") && (name == "log" || name == "snapshot")) || rel == "meta/txn.wal";
}

// A line of the manifest.
std::string file_line(const std::string& rel, unsigned mode, const Copied& c, BackupInfo& info) {
  json::object o{{"path", rel}, {"mode", mode}, {"type", "file"}, {"size", c.bytes}, {"crc32c", c.crc}};
  std::string key;
  try {
    if (may_be_encrypted(rel) && storage::CodedFile::is_coded(c.head, rel)) key = storage::CodedFile::key_of(c.head);
  } catch (const storage::Damaged&) {  // copied as it is
  }
  if (!key.empty()) {
    o["key"] = key;
    if (std::ranges::find(info.keys, key) == info.keys.end()) info.keys.push_back(key);
  }
  ++info.files, info.bytes += c.bytes;
  return json::serialize(o) + "\n";
}

// Reads `from`, and writes what it read to `to` (durably) unless `to` is empty.
using Progress = std::function<void(std::uint64_t)>;  // bytes just written
Copied stream_file(const fs::path& from, const fs::path& to, unsigned mode, std::uint64_t limit = UINT64_MAX, const Progress& progress = nullptr) {
  Fd in(::open(from.c_str(), O_RDONLY | O_CLOEXEC));
  if (in.fd < 0) fail_io("cannot read " + from.string());
  ::posix_fadvise(in.fd, 0, 0, POSIX_FADV_SEQUENTIAL);
  Fd out(to.empty() ? -1 : ::open(to.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600));
  if (!to.empty() && out.fd < 0) fail_io("cannot create " + to.string());
  std::vector<char> buf(1 << 20);
  Copied c;
  while (c.bytes < limit) {
    auto n = ::read(in.fd, buf.data(), static_cast<std::size_t>(std::min<std::uint64_t>(buf.size(), limit - c.bytes)));
    if (n < 0 && errno == EINTR) continue;
    if (n < 0) fail_io("cannot read " + from.string());
    if (n == 0) break;
    c.add(buf.data(), static_cast<std::size_t>(n));
    for (ssize_t off = 0; out.fd >= 0 && off < n;) {
      auto w = ::write(out.fd, buf.data() + off, static_cast<std::size_t>(n - off));
      if (w < 0 && errno == EINTR) continue;
      if (w < 0) fail_io("cannot write " + to.string());
      off += w;
    }
    if (progress) progress(static_cast<std::uint64_t>(n));
  }
  if (out.fd >= 0 && (::fchmod(out.fd, mode & 0777) != 0 || ::fsync(out.fd) != 0)) fail_io("cannot write " + to.string());
  return c;
}

Copied download(const fs::path& object, std::uint64_t size, const fs::path& to, const Progress& progress = nullptr) {
  Fd out(::open(to.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600));
  if (out.fd < 0) fail_io("cannot create " + to.string());
  Copied c;
  while (c.bytes < size) {
    auto part = storage::ObjectStore::instance().get(object, c.bytes, std::min<std::uint64_t>(storage::ObjectStore::kPart, size - c.bytes));
    c.add(part.data(), part.size());
    for (std::size_t off = 0; off < part.size();) {
      auto w = ::write(out.fd, part.data() + off, part.size() - off);
      if (w < 0 && errno == EINTR) continue;
      if (w < 0) fail_io("cannot write " + to.string());
      off += static_cast<std::size_t>(w);
    }
    if (progress) progress(part.size());
  }
  if (::fchmod(out.fd, 0644) != 0 || ::fsync(out.fd) != 0) fail_io("cannot write " + to.string());
  return c;
}

void sync_dir(const fs::path& d) {
  Fd f(::open(d.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
  if (f.fd < 0 || ::fsync(f.fd) != 0) fail_io("cannot sync " + d.string());
}

// What a node recreates or what only describes the machine it ran on. The snapshot of the cache
// too: next to a database that went on, values from the day of the backup would be wrong.
bool excluded(const std::string& rel) {
  auto top = rel.substr(0, rel.find('/'));
  return top == ".lock" || top == ".running" || top == ".write-probe" || top == "TIER-OWNER" || top == "crash" || top == "logs" || top == "cache" || top == kRestoreMarker || top == kStageDir;
}

bool safe_relative(const std::string& p) {
  if (p.empty() || p.front() == '/' || p.find('\0') != p.npos) return false;
  for (auto& part : fs::path(p))
    if (part == ".." || part == "." || part.empty()) return false;
  return true;
}

void require_empty(const fs::path& d, const char* what) {
  std::error_code ec;
  if (!fs::exists(fs::symlink_status(d, ec))) return;
  if (!fs::is_directory(d)) fail(Errc::invalid_argument, d.string() + " is not a directory");
  if (fs::exists(d / kRestoreMarker))
    fail(Errc::invalid_argument, d.string() + " holds a restore that did not finish: remove it and restore again");
  if (!fs::is_empty(d)) fail(Errc::already_exists, std::format("{} {} is not empty", what, d.string()));
}

int lock_dir(const fs::path& d) {
  int fd = ::open((d / ".lock").c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0600);
  if (fd < 0) fail_io("cannot open " + (d / ".lock").string());
  if (::flock(fd, LOCK_EX | LOCK_NB) != 0) {
    ::close(fd);
    fail(Errc::unavailable, "a node is running on " + d.string() + ": stop it first");
  }
  return fd;
}

bool inside(const fs::path& child, const fs::path& parent) {
  auto c = fs::weakly_canonical(child), p = fs::weakly_canonical(parent);
  return std::mismatch(p.begin(), p.end(), c.begin(), c.end()).first == p.end();
}

Manifest read_manifest(const fs::path& backup) {
  std::ifstream in(backup / "MANIFEST", std::ios::binary);
  if (!in) fail(Errc::not_found, backup.string() + " has no MANIFEST: not a backup, or one that did not finish");
  Manifest m;
  std::uint32_t crc = 0;
  bool ended = false, first = true;
  std::set<std::string> seen;
  for (std::string line; std::getline(in, line);) {
    boost::system::error_code ec;
    auto v = json::parse(line, ec);
    if (ec || !v.is_object() || ended) fail(Errc::invalid_argument, "the manifest is damaged");
    auto& o = v.as_object();
    if (o.contains("end")) {
      if (jsonu::num<std::uint32_t>(o, "crc32c", 0) != crc || jsonu::num<std::uint64_t>(o, "end", 0) != m.entries.size())
        fail(Errc::invalid_argument, "the manifest does not match its checksum");
      ended = true;
      continue;
    }
    line += '\n';
    crc = crc32c(crc, line.data(), line.size());
    if (first) {
      if (jsonu::str(o, "backup") != "rstratix") fail(Errc::invalid_argument, "not an RStratix backup");
      if (jsonu::num<int>(o, "format", 0) != 1) fail(Errc::invalid_argument, "this backup was written by a newer RStratix");
      m.info.created_ms = jsonu::num<std::int64_t>(o, "created_ms", 0);
      m.info.version = jsonu::str(o, "version");
      m.info.clean = o.contains("clean") && o.at("clean") == true;
      m.info.online = o.contains("online") && o.at("online") == true;
      m.info.replica = jsonu::num<std::uint64_t>(o, "replica", 0);
      if (auto* a = o.if_contains("elsewhere"); a && a->is_array())
        for (auto& x : a->get_array())
          if (x.is_string()) m.info.elsewhere.emplace_back(x.get_string());
      first = false;
      continue;
    }
    Entry e{jsonu::str(o, "path"), jsonu::str(o, "type") == "dir", jsonu::num<std::uint64_t>(o, "size", 0),
            jsonu::num<std::uint32_t>(o, "crc32c", 0), jsonu::num<unsigned>(o, "mode", 0600)};
    if (!safe_relative(e.path) || !seen.insert(e.path).second) fail(Errc::invalid_argument, "the manifest names an unsafe or repeated path: " + e.path);
    if (!e.dir) ++m.info.files, m.info.bytes += e.size;
    if (e.path == "raft") m.info.replicated = true;
    if (auto key = jsonu::str(o, "key"); !key.empty() && std::ranges::find(m.info.keys, key) == m.info.keys.end()) m.info.keys.push_back(key);
    m.entries.push_back(std::move(e));
  }
  if (!ended) fail(Errc::invalid_argument, "the manifest is cut short");
  return m;
}

// Ends a backup: directories to disk, then the manifest.
void finish_backup(const fs::path& dest, std::string text, std::size_t entries, const std::vector<fs::path>& dirs) {
  text += json::serialize(json::object{{"end", entries}, {"crc32c", crc32c(text)}}) + "\n";
  for (auto& d : dirs) sync_dir(d);
  auto tmp = dest / "MANIFEST.tmp";
  {
    Fd out(::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600));
    if (out.fd < 0) fail_io("cannot create " + tmp.string());
    for (std::size_t off = 0; off < text.size();) {
      auto w = ::write(out.fd, text.data() + off, text.size() - off);
      if (w < 0 && errno == EINTR) continue;
      if (w < 0) fail_io("cannot write " + tmp.string());
      off += static_cast<std::size_t>(w);
    }
    if (::fsync(out.fd) != 0) fail_io("cannot write " + tmp.string());
  }
  fs::rename(tmp, dest / "MANIFEST");
  sync_dir(dest);
}

template <class F>
Result<BackupInfo> guarded(F&& f) {
  try {
    return f();
  } catch (const Fail& x) {
    return std::unexpected(x.e);
  } catch (const std::exception& x) {
    return std::unexpected(Error{Errc::internal, x.what()});
  }
}

}  // namespace

Result<BackupInfo> create_backup(const fs::path& data_dir, const fs::path& dest) {
  return guarded([&] {
    if (!fs::exists(data_dir / "FORMAT")) fail(Errc::not_found, data_dir.string() + " is not an RStratix data directory");
    if (fs::exists(data_dir / kRestoreMarker)) fail(Errc::invalid_argument, data_dir.string() + " holds a restore that did not finish");
    if (inside(dest, data_dir)) fail(Errc::invalid_argument, "the backup cannot be inside the data directory");
    require_empty(dest, "backup directory");
    Fd lock(lock_dir(data_dir));
    // It holds everything the node knows, password verifiers included: owner only.
    fs::create_directories(dest);
    if (::chmod(dest.c_str(), 0700) != 0) fail_io("cannot restrict " + dest.string());
    fs::create_directory(dest / "data");

    std::vector<fs::path> found;
    // Segments on a second volume (tiered.json, see storage/log.hpp) go into the backup as
    // ordinary segments: a restored node has all of them in data_dir.
    std::map<fs::path, fs::path> elsewhere;
    std::map<fs::path, std::uint64_t> sizes;  // of those in an object store
    for (auto it = fs::recursive_directory_iterator(data_dir, fs::directory_options::follow_directory_symlink); it != fs::recursive_directory_iterator(); ++it) {
      auto rel = it->path().lexically_relative(data_dir).generic_string();
      if (excluded(rel)) {
        if (it->is_directory()) it.disable_recursion_pending();
        continue;
      }
      if (it->path().filename() == "tiered.json" && rel.starts_with("streams/")) {
        std::ifstream in(it->path());
        std::string body((std::istreambuf_iterator<char>(in)), {});
        auto tiered = json::parse(body);  // named: before GCC 15 a temporary is gone when the loop starts
        for (auto& x : tiered.as_object().at("segments").as_array()) {
          auto& o = x.as_object();
          auto file = storage::Segment::file_name(o.at("base").to_number<std::uint64_t>(), ".log");
          auto& from = elsewhere[fs::path(rel).parent_path() / file] = fs::path(std::string(o.at("dir").as_string())) / file;
          if (storage::ObjectStore::is(from)) sizes[fs::path(rel).parent_path() / file] = o.at(o.contains("disk") ? "disk" : "size").to_number<std::uint64_t>();
        }
        continue;
      }
      found.emplace_back(rel);
    }
    std::erase_if(found, [&](auto& f) { return elsewhere.contains(f); });  // left by an interrupted move
    for (auto& [rel, _] : elsewhere) found.push_back(rel);
    std::ranges::sort(found);  // a directory comes before what it holds

    BackupInfo info;
    info.created_ms = now_ms();
    info.version = RSTRATIX_VERSION;
    info.clean = !fs::exists(data_dir / ".running");
    std::string text = json::serialize(json::object{{"backup", "rstratix"}, {"format", 1}, {"version", info.version},
                                                    {"created_ms", info.created_ms}, {"clean", info.clean}}) + "\n";
    std::vector<fs::path> dirs{dest / "data"};
    for (auto& rel : found) {
      auto other = elsewhere.find(rel);
      auto from = other == elsewhere.end() ? data_dir / rel : other->second, to = dest / "data" / rel;
      if (auto far = sizes.find(rel); far != sizes.end()) {
        auto c = download(from, far->second, to);
        text += file_line(rel.generic_string(), 0644, c, info);
        continue;
      }
      struct stat st{};
      if (::stat(from.c_str(), &st) != 0) fail_io("cannot read " + from.string());
      json::object o{{"path", rel.generic_string()}, {"mode", st.st_mode & 0777}};
      if (S_ISDIR(st.st_mode)) {
        fs::create_directory(to);
        dirs.push_back(to);
        o["type"] = "dir";
        if (rel == "raft") info.replicated = true;
      } else if (S_ISREG(st.st_mode)) {
        auto c = stream_file(from, to, st.st_mode);
        text += file_line(rel.generic_string(), st.st_mode & 0777, c, info);
        continue;
      } else {
        fail(Errc::invalid_argument, from.string() + " is neither a file nor a directory");
      }
      text += json::serialize(o) + "\n";
    }
    finish_backup(dest, text, found.size(), dirs);
    return Result<BackupInfo>(info);
  });
}

Result<BackupInfo> write_backup(const storage::Capture& c, const fs::path& dest, BackupInfo info, const std::function<bool(std::uint64_t)>& progress, const fs::path& previous) {
  return guarded([&] {
    if (inside(dest, c.data_dir())) fail(Errc::invalid_argument, "the backup cannot be inside the data directory");
    require_empty(dest, "backup directory");
    fs::create_directories(dest);
    if (::chmod(dest.c_str(), 0700) != 0) fail_io("cannot restrict " + dest.string());
    fs::create_directory(dest / "data");
    struct Remove {  // half a backup is of no use to anybody
      const fs::path& d;
      bool on = true;
      ~Remove() {
        std::error_code ec;
        if (on) fs::remove_all(d, ec);
      }
    } remove{dest};
    std::uint64_t written = 0;
    auto step = [&](std::uint64_t n) {
      written += n;
      if (progress && !progress(written)) fail(Errc::unavailable, "the backup was stopped");
    };
    std::map<std::string, Entry> had;
    if (!previous.empty())
      for (auto& e : read_manifest(previous).entries)
        if (!e.dir && e.path.ends_with(".log") && e.size) had.emplace(e.path, e);
    auto items = c.items();
    std::map<std::string, std::string> lines;  // by path: a directory comes before what it holds
    std::vector<fs::path> dirs{dest / "data"};
    auto directory = [&](const fs::path& rel) {
      fs::path at;
      for (auto& part : rel) {
        at /= part;
        auto [it, fresh] = lines.try_emplace(at.generic_string());
        if (!fresh) continue;
        struct stat st {};
        if (::stat((c.data_dir() / at).c_str(), &st) != 0) st.st_mode = 0755;  // deleted meanwhile
        fs::create_directory(dest / "data" / at);
        dirs.push_back(dest / "data" / at);
        it->second = json::serialize(json::object{{"path", at.generic_string()}, {"mode", st.st_mode & 0777}, {"type", "dir"}}) + "\n";
        if (at == "raft") info.replicated = true;
      }
    };
    auto copy = [&](const std::string& rel, const storage::Capture::Item& it) {
      directory(fs::path(rel).parent_path());
      auto to = dest / "data" / rel;
      unsigned mode = 0644;
      if (struct stat st {}; !it.moved && ::stat(it.from.c_str(), &st) == 0) mode = st.st_mode & 0777;
      if (auto old = had.find(rel); old != had.end() && !it.moved && old->second.size == it.size) {
        auto here = stream_file(it.from, {}, 0, it.size, step);
        auto there = previous / "data" / rel;
        struct stat st {};
        if (here.crc == old->second.crc && ::stat(there.c_str(), &st) == 0 && static_cast<std::uint64_t>(st.st_size) == it.size && ::link(there.c_str(), to.c_str()) == 0) {
          lines[rel] = file_line(rel, mode, here, info);
          info.shared_bytes += here.bytes;
          return;
        }
      }
      auto got = it.moved && storage::ObjectStore::is(it.from) ? download(it.from, it.size, to, step) : stream_file(it.from, to, mode, it.size, step);
      if (got.bytes != it.size) fail(Errc::internal, std::format("{}: {} bytes instead of {}", rel, got.bytes, it.size));
      lines[rel] = file_line(rel, mode, got, info);
    };
    // Segments on the second storage tier are not held by a link. When retention deletes one
    // meanwhile, the stream begins after it, as it does on the node; so does the backup.
    std::map<fs::path, std::vector<std::string>> moved;
    for (auto& [rel, it] : items)
      if (it.moved) moved[fs::path(rel).parent_path()].push_back(rel);
    for (auto& [dir, rels] : moved) {
      std::ranges::sort(rels, std::greater{});  // the newest first
      for (auto& rel : rels) {
        auto& from = items.at(rel).from;
        bool failed = false;
        std::string why;
        try {
          copy(rel, items.at(rel));
        } catch (const Fail& x) {
          failed = true, why = x.e.message;
        } catch (const std::exception& x) {
          failed = true, why = x.what();
        }
        if (!failed) continue;
        // Asked again, so that a store that is only away is not taken for a deleted segment (throws).
        bool there = storage::ObjectStore::is(from) ? storage::ObjectStore::instance().get(from).has_value() : fs::exists(from) || !fs::exists(from.parent_path());
        if (there) fail(Errc::internal, why);
        std::error_code ec;
        fs::remove(dest / "data" / rel, ec);
        break;
      }
    }
    for (auto& [rel, it] : items)
      if (!it.moved) copy(rel, it);
    info.created_ms = info.created_ms ? info.created_ms : now_ms();
    info.version = RSTRATIX_VERSION;
    info.online = true;
    json::object head{{"backup", "rstratix"}, {"format", 1}, {"version", info.version}, {"created_ms", info.created_ms}, {"clean", info.clean}, {"online", true}};
    if (info.replica) head["replica"] = info.replica;
    if (!info.elsewhere.empty()) head["elsewhere"] = json::array(info.elsewhere.begin(), info.elsewhere.end());
    auto text = json::serialize(head) + "\n";
    for (auto& [_, line] : lines) text += line;
    finish_backup(dest, std::move(text), lines.size(), dirs);
    remove.on = false;
    return Result<BackupInfo>(info);
  });
}

Result<BackupInfo> read_backup_info(const fs::path& backup) {
  return guarded([&] { return Result<BackupInfo>(read_manifest(backup).info); });
}

Result<BackupInfo> verify_backup(const fs::path& backup, std::vector<std::string>* problems) {
  return guarded([&] {
    auto m = read_manifest(backup);
    std::vector<std::string> bad;
    std::set<std::string> listed;
    for (auto& e : m.entries) {
      listed.insert(e.path);
      auto p = backup / "data" / e.path;
      if (e.dir) {
        if (!fs::is_directory(p)) bad.push_back(e.path + ": directory is missing");
        continue;
      }
      if (!fs::is_regular_file(p)) {
        bad.push_back(e.path + ": file is missing");
        continue;
      }
      try {
        auto c = stream_file(p, {}, 0);
        if (c.bytes != e.size) bad.push_back(std::format("{}: {} bytes instead of {}", e.path, c.bytes, e.size));
        else if (c.crc != e.crc) bad.push_back(e.path + ": checksum mismatch");
      } catch (const Fail& x) {
        bad.push_back(e.path + ": " + x.e.message);
      }
    }
    std::error_code ec;
    for (auto& f : fs::recursive_directory_iterator(backup / "data", ec))
      if (auto rel = f.path().lexically_relative(backup / "data").generic_string(); !listed.contains(rel)) bad.push_back(rel + ": not in the manifest");
    if (problems) *problems = bad;
    if (!bad.empty()) fail(Errc::invalid_argument, std::format("{} problem(s), first: {}", bad.size(), bad.front()));
    return Result<BackupInfo>(m.info);
  });
}

Result<BackupInfo> restore_backup(const fs::path& backup, const fs::path& data_dir, const std::function<void(const BackupInfo&)>& finish) {
  return guarded([&] {
    auto m = read_manifest(backup);
    if (inside(data_dir, backup)) fail(Errc::invalid_argument, "the data directory cannot be inside the backup");
    if (m.info.online && m.info.replicated && !finish)
      fail(Errc::invalid_argument, "this backup is one replica of a running cluster; it restores as a new cluster only: add --new-cluster, then let the other nodes join (docs/OPERATIONS.md)");
    require_empty(data_dir, "data directory");
    fs::create_directories(data_dir);
    Fd lock(lock_dir(data_dir));
    auto marker = data_dir / kRestoreMarker;
    write_durable(marker, "restoring from " + backup.string() + "\n");
    std::vector<const Entry*> dirs;
    for (auto& e : m.entries) {
      auto to = data_dir / e.path;
      if (e.dir) {
        fs::create_directory(to);
        dirs.push_back(&e);
        continue;
      }
      auto c = stream_file(backup / "data" / e.path, to, e.mode);
      if (c.bytes != e.size || c.crc != e.crc) fail(Errc::invalid_argument, e.path + " does not match the manifest: nothing was started; remove " + data_dir.string() + " and use another backup");
    }
    for (auto* e : dirs) {
      sync_dir(data_dir / e->path);
      if (::chmod((data_dir / e->path).c_str(), e->mode & 0777) != 0) fail_io("cannot set permissions of " + e->path);
    }
    if (finish) finish(m.info);
    sync_dir(data_dir);
    fs::remove(marker);
    sync_dir(data_dir);
    return Result<BackupInfo>(m.info);
  });
}

}  // namespace rstratix::ops
