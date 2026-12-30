#include "rstratix/node/online_backup.hpp"

#include <sys/stat.h>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <ctime>
#include <format>

#include "rstratix/common/clock.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/ops/backup.hpp"
#include "rstratix/storage/capture.hpp"

namespace rstratix::node {

namespace fs = std::filesystem;
namespace json = boost::json;
using namespace std::chrono_literals;

namespace {
bool good_name(const std::string& n) {
  return !n.empty() && n.size() <= 100 && n.front() != '.' &&
         std::ranges::all_of(n, [](unsigned char c) { return std::isalnum(c) || c == '-' || c == '_' || c == '.'; });
}

// The latest complete backup in the directory.
fs::path previous(const fs::path& dir) {
  fs::path best;
  std::int64_t at = -1;
  std::error_code ec;
  for (auto& e : fs::directory_iterator(dir, ec))
    if (auto i = fs::exists(e.path() / "MANIFEST", ec) ? ops::read_backup_info(e.path()) : err(Errc::not_found, ""); i && i->created_ms > at) at = i->created_ms, best = e.path();
  return best;
}

// What belongs to neither a queue, a stream nor a Raft group: small files, replaced as a
// whole or, the journals, only appended to (a record cut short is dropped at the start).
void capture_rest(storage::Capture& c) {
  auto& root = c.data_dir();
  for (auto& top : fs::directory_iterator(root)) {
    auto name = top.path().filename().string();
    if (name.starts_with('.') || name == "TIER-OWNER" || name == "logs" || name == "crash" || name == "cache" || name == "streams" || name == "queues") continue;
    if (top.is_regular_file()) {
      if (!name.ends_with(".tmp")) c.file_if_exists(top.path());
      continue;
    }
    if (!top.is_directory()) continue;
    std::error_code ec;
    for (auto it = fs::recursive_directory_iterator(top.path(), ec); it != fs::recursive_directory_iterator(); it.increment(ec)) {
      if (ec) throw std::system_error(ec, "backup: " + top.path().string());
      if (it->is_directory(ec)) {
        if (name == "raft") it.disable_recursion_pending();  // the groups are captured already
        continue;
      }
      if (!it->is_regular_file(ec) || it->path().extension() == ".tmp") continue;
      if (name == "meta" && (it->path().filename() == "journal" || it->path().filename() == "txn.wal") && it->path().parent_path() == top.path()) continue;
      c.file_if_exists(it->path());
    }
  }
}
}  // namespace

void OnlineBackup::clean(const fs::path& data_dir) {
  std::error_code ec;
  fs::remove_all(data_dir / ops::kStageDir, ec);
}

Result<json::object> OnlineBackup::start(std::string name, const std::string& actor) {
  auto cfg = broker_.config();
  if (cfg.backup_dir.empty())
    return err(Errc::invalid_argument, "set backup_dir first: the directory on this server that backups are written to");
  if (name.empty()) {
    auto t = static_cast<std::time_t>(now_ms() / 1000);
    std::tm tm{};
    ::gmtime_r(&t, &tm);
    char buf[32];
    std::strftime(buf, sizeof buf, "%Y%m%dT%H%M%SZ", &tm);
    name = buf;
  }
  if (!good_name(name)) return err(Errc::invalid_argument, "a backup's name has letters, digits, '-', '_' and '.', at most 100");
  auto dest = fs::path(cfg.backup_dir) / name;
  std::error_code ec;
  if (fs::exists(dest, ec)) return err(Errc::already_exists, "there is already a backup " + name);
  std::lock_guard lk(mu_);
  if (running_) return err(Errc::conflict, "a backup is running already: " + std::string(state_.at("name").as_string()));
  if (thread_.joinable()) thread_.join();
  running_ = true;
  state_ = json::object{{"state", "capturing"}, {"name", name}, {"path", dest.string()}, {"started_ms", now_ms()}, {"by", actor}};
  thread_ = std::jthread([this, dest, actor](std::stop_token st) { run(st, dest, actor); });
  return state_;
}

void OnlineBackup::run(std::stop_token st, fs::path dest, std::string actor) {
  auto set = [&](json::object more) {
    std::lock_guard lk(mu_);
    for (auto& kv : more) state_[kv.key()] = kv.value();
  };
  auto cfg = broker_.config();
  fs::path data = cfg.data_dir;
  auto began = std::chrono::steady_clock::now();
  auto ms = [&] { return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - began).count(); };
  Result<ops::BackupInfo> result;
  try {
    fs::create_directories(cfg.backup_dir);
    clean(data);
    fs::create_directory(data / ops::kStageDir);
    if (::chmod((data / ops::kStageDir).c_str(), 0700) != 0) throw std::system_error(errno, std::generic_category(), "backup: chmod");
    ops::BackupInfo info;
    info.created_ms = now_ms();
    storage::Capture c(data, data / ops::kStageDir);
    if (repl_) {
      info.replica = repl_->id();
      info.elsewhere = repl_->capture(c);
      if (!info.elsewhere.empty()) set({{"elsewhere", json::array(info.elsewhere.begin(), info.elsewhere.end())}});
    } else {
      struct Release {
        Broker& b;
        ~Release() { b.release_capture(); }
      } release{broker_};
      auto what = broker_.capture_settled(c);
      broker_.capture_messages(c, what);
    }
    capture_rest(c);
    std::uint64_t total = 0;
    auto items = c.items();
    for (auto& [_, it] : items) total += it.size;
    set({{"state", "copying"}, {"captured_ms", ms()}, {"files", items.size()}, {"bytes_total", total}, {"bytes", 0}});
    if (auto space = fs::space(cfg.backup_dir); space.available < total + (64u << 20))
      throw std::runtime_error(std::format("not enough space in {}: {} bytes are free, the backup needs {}", cfg.backup_dir, space.available, total));
    std::mutex m;
    std::condition_variable_any cv;
    auto t0 = std::chrono::steady_clock::now();
    std::uint64_t last = 0;
    auto before = previous(cfg.backup_dir);
    result = ops::write_backup(c, dest, info, [&](std::uint64_t bytes) {
      if (st.stop_requested()) return false;
      if (bytes - last >= (16u << 20)) last = bytes, set({{"bytes", bytes}});
      if (auto limit = broker_.config().backup_max_mb_per_s) {
        auto due = t0 + std::chrono::microseconds(static_cast<std::int64_t>(static_cast<double>(bytes) / static_cast<double>(limit)));
        std::unique_lock lk(m);
        if (due > std::chrono::steady_clock::now()) cv.wait_until(lk, st, due, [] { return false; });
      }
      return !st.stop_requested();
    }, before);
  } catch (const std::exception& e) {
    result = std::unexpected(Error{Errc::internal, e.what()});
  }
  clean(data);
  log::emit(result ? log::Level::info : log::Level::error, "backup", result ? "backup finished" : "backup failed",
            {{"path", dest.string()}, {"took_ms", std::to_string(ms())}, {"error", result ? "" : result.error().message}});
  log::audit(actor, "backup.create", dest.string(), result.has_value());
  std::lock_guard lk(mu_);
  state_["took_ms"] = ms();
  state_["state"] = result ? "done" : "failed";
  if (result) state_["bytes"] = result->bytes, state_["files"] = result->files, state_["bytes_shared"] = result->shared_bytes;
  if (result && !result->keys.empty()) state_["keys"] = json::array(result->keys.begin(), result->keys.end());
  if (!result) state_["error"] = result.error().message;
  running_ = false;
}

json::object OnlineBackup::status() const {
  std::lock_guard lk(mu_);
  return state_;
}

Result<json::array> OnlineBackup::list() const {
  auto dir = broker_.config().backup_dir;
  json::array out;
  if (dir.empty()) return out;
  std::vector<fs::path> found;
  std::error_code ec;
  for (auto& e : fs::directory_iterator(dir, ec))
    if (e.is_directory(ec) && fs::exists(e.path() / "MANIFEST", ec)) found.push_back(e.path());
  std::ranges::sort(found);
  for (auto& p : found) {
    json::object o{{"name", p.filename().string()}, {"path", p.string()}};
    if (auto i = ops::read_backup_info(p); i) {
      o["created_ms"] = i->created_ms, o["files"] = i->files, o["bytes"] = i->bytes, o["version"] = i->version;
      o["replicated"] = i->replicated, o["online"] = i->online;
      if (!i->keys.empty()) o["keys"] = json::array(i->keys.begin(), i->keys.end());
      if (!i->elsewhere.empty()) o["elsewhere"] = json::array(i->elsewhere.begin(), i->elsewhere.end());
    } else {
      o["error"] = i.error().message;
    }
    out.push_back(std::move(o));
  }
  return out;
}

void OnlineBackup::stop() {
  std::jthread t;
  {
    std::lock_guard lk(mu_);
    t = std::move(thread_);
  }
  if (!t.joinable()) return;
  t.request_stop();
  t.join();
}

}  // namespace rstratix::node
