#include "rstratix/common/log.hpp"

#include <sys/syscall.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <boost/json.hpp>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <limits>
#include <deque>
#include <filesystem>
#include <fstream>
#include <mutex>
#include <thread>

namespace rstratix::log {

namespace json = boost::json;
namespace fs = std::filesystem;

void enforce_retention_locked();  // caller holds the file lock (defined below)

namespace {

constexpr const char* kNames[] = {"trace", "debug", "info", "warn", "error", "off"};

struct State {
  std::atomic<Level> level{Level::info};
  std::atomic<bool> audit{true};
  std::atomic<std::uint64_t> seq{0};

  std::mutex opt_mu;
  Options opts;

  std::mutex ring_mu;
  std::deque<Record> ring;

  std::mutex sub_mu;
  std::map<std::uint64_t, std::function<void(const Record&)>> subs;
  std::uint64_t next_sub = 1;
  std::atomic<bool> has_subs{false};

  std::mutex stat_mu;
  Stats st;

  // async file sink
  std::mutex q_mu;
  std::condition_variable q_cv;
  std::vector<std::string> q;  // serialized JSON lines
  std::size_t q_bytes = 0;
  bool draining = false;  // the writer holds a batch taken from q (under q_mu)
  std::thread writer;
  std::atomic<bool> writer_on{false}, writer_stop{false};
  std::mutex file_mu;  // guards file/file_size; order: q_mu -> file_mu -> opt_mu
  std::FILE* file = nullptr;
  std::size_t file_size = 0;
  std::int64_t file_start_us = 0;  // when the open file was started (from its name)
  std::mutex stderr_mu;
};

State& S() {
  static State* s = new State();  // intentionally leaked: usable during static destruction
  return *s;
}

thread_local Context t_ctx;

std::uint32_t gettid_cached() {
  thread_local std::uint32_t tid = static_cast<std::uint32_t>(::syscall(SYS_gettid));
  return tid;
}

std::int64_t now_us() {
  using namespace std::chrono;
  return duration_cast<microseconds>(system_clock::now().time_since_epoch()).count();
}

std::string iso(std::int64_t us) {
  auto tp = std::chrono::sys_time<std::chrono::microseconds>(std::chrono::microseconds(us));
  return std::format("{:%FT%T}Z", std::chrono::floor<std::chrono::milliseconds>(tp));
}

// Caller holds file_mu.
fs::path new_file_path(const std::string& dir) {
  auto now = std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());
  // Zero-padded number: names sort chronologically even with several rotations per second.
  // It grows with every file: the record sequence alone stands still while a burst that was
  // queued at once is written, and the "new" file would be the full one again.
  static std::uint64_t last = 0;
  std::error_code ec;
  for (last = std::max(last + 1, S().seq.load());; ++last) {
    auto p = fs::path(dir) / std::format("rstratix-{:%Y%m%dT%H%M%S}-{:016}.jsonl", now, last);
    if (!fs::exists(p, ec)) return p;
  }
}

// Start time encoded in a log file name (rstratix-YYYYmmddTHHMMSS-…), 0 if unparsable.
std::int64_t file_start_us(const fs::path& p) {
  int Y, M, D, h, m, s;
  if (std::sscanf(p.filename().c_str(), "rstratix-%4d%2d%2dT%2d%2d%2d", &Y, &M, &D, &h, &m, &s) != 6) return 0;
  std::chrono::sys_seconds t = std::chrono::sys_days(std::chrono::year(Y) / M / D) + std::chrono::hours(h) + std::chrono::minutes(m) +
                               std::chrono::seconds(s);
  return std::chrono::duration_cast<std::chrono::microseconds>(t.time_since_epoch()).count();
}

// Age-based rotation interval: retention/12, between 1 minute and 1 hour (0 = size only).
std::int64_t rotate_after_us(const Options& o) {
  if (o.retention_ms <= 0) return 0;
  return std::clamp<std::int64_t>(o.retention_ms / 12, 60'000, 3'600'000) * 1000;
}

std::vector<fs::path> log_files(const std::string& dir) {
  std::vector<fs::path> v;
  std::error_code ec;
  for (auto& e : fs::directory_iterator(dir, ec))
    if (e.path().extension() == ".jsonl" && e.path().filename().string().starts_with("rstratix-")) v.push_back(e.path());
  std::sort(v.begin(), v.end());  // names sort chronologically
  return v;
}

void open_file_locked(const Options& o) {
  if (S().file) return;
  std::error_code ec;
  fs::create_directories(o.dir, ec);
  auto files = log_files(o.dir);
  fs::path p;
  auto rot = rotate_after_us(o);
  if (!files.empty() && fs::file_size(files.back(), ec) < o.file_max_bytes && (!rot || now_us() - file_start_us(files.back()) < rot))
    p = files.back();
  else p = new_file_path(o.dir);
  S().file = std::fopen(p.c_str(), "ae");
  S().file_size = S().file ? static_cast<std::size_t>(fs::file_size(p, ec)) : 0;
  S().file_start_us = file_start_us(p);
  if (!S().file_start_us) S().file_start_us = now_us();
}

void drain(std::vector<std::string>& batch) {
  std::lock_guard fl(S().file_mu);
  Options o;
  {
    std::lock_guard lk(S().opt_mu);
    o = S().opts;
  }
  if (o.dir.empty()) return;
  open_file_locked(o);
  auto rot = rotate_after_us(o);
  for (auto& line : batch) {
    if (!S().file) return;
    bool full = S().file_size + line.size() > o.file_max_bytes && S().file_size > 0;
    bool aged = rot && S().file_size > 0 && now_us() - S().file_start_us >= rot;
    if (full || aged) {
      std::fclose(S().file);
      S().file = nullptr;
      S().file = std::fopen(new_file_path(o.dir).c_str(), "ae");
      S().file_size = 0;
      S().file_start_us = now_us();
      enforce_retention_locked();
      if (!S().file) return;
    }
    std::fwrite(line.data(), 1, line.size(), S().file);
    S().file_size += line.size();
  }
  std::fflush(S().file);
}

void writer_loop() {
  std::vector<std::string> batch;
  for (;;) {
    {
      std::unique_lock lk(S().q_mu);
      S().q_cv.wait_for(lk, std::chrono::milliseconds(200), [] { return !S().q.empty() || S().writer_stop; });
      batch.swap(S().q);
      S().q_bytes = 0;
      S().draining = !batch.empty();
      if (batch.empty() && S().writer_stop) break;
    }
    drain(batch);
    batch.clear();
    {
      std::lock_guard lk(S().q_mu);
      S().draining = false;
    }
  }
  std::lock_guard fl(S().file_mu);
  if (S().file) {
    std::fflush(S().file);
    std::fclose(S().file);
    S().file = nullptr;
  }
}

}  // namespace

// ------------------------------------------------------------------ record JSON
std::string Record::to_json() const {
  json::object o;
  o["seq"] = seq;
  o["ts"] = iso(ts_us);
  o["ts_us"] = ts_us;
  o["level"] = kNames[static_cast<int>(level)];
  o["node"] = node;
  o["service"] = service;
  if (!component.empty()) o["component"] = component;
  o["tid"] = tid;
  o["msg"] = message;
  if (!trace_id.empty()) o["trace_id"] = trace_id;
  if (!request_id.empty()) o["request_id"] = request_id;
  if (!fields.empty()) {
    json::object f;
    for (auto& [k, v] : fields) f[k] = v;
    o["fields"] = std::move(f);
  }
  return json::serialize(o);
}

bool Record::from_json(std::string_view line, Record& r) {
  boost::system::error_code ec;
  auto v = json::parse(line, ec);
  if (ec || !v.is_object()) return false;
  auto& o = v.as_object();
  auto str = [&](const char* k) {
    auto* x = o.if_contains(k);
    return x && x->is_string() ? std::string(x->as_string()) : std::string();
  };
  auto num = [&](const char* k) -> std::int64_t {
    auto* x = o.if_contains(k);
    return x && x->is_number() ? x->to_number<std::int64_t>() : 0;
  };
  r.seq = static_cast<std::uint64_t>(num("seq"));
  r.ts_us = num("ts_us");
  r.level = parse_level(str("level"));
  r.node = str("node");
  r.service = str("service");
  r.component = str("component");
  r.message = str("msg");
  r.trace_id = str("trace_id");
  r.request_id = str("request_id");
  r.tid = static_cast<std::uint32_t>(num("tid"));
  r.fields.clear();
  if (auto* f = o.if_contains("fields"); f && f->is_object())
    for (auto& [k, x] : f->as_object()) r.fields.emplace_back(std::string(k), x.is_string() ? std::string(x.as_string()) : json::serialize(x));
  return true;
}

// ------------------------------------------------------------------ config
// Continue record sequence numbers after a restart, so history in the files is never
// mistaken for records already held in the in-memory ring.
static void resume_seq(const std::string& dir) {
  auto files = log_files(dir);
  if (files.empty()) return;
  std::ifstream in(files.back());
  std::string line, last;
  while (std::getline(in, line))
    if (!line.empty()) last = line;
  Record r;
  if (Record::from_json(last, r) && r.seq > S().seq.load()) S().seq.store(r.seq);
}

void configure(const Options& o) {
  bool dir_changed;
  {
    std::lock_guard lk(S().opt_mu);
    dir_changed = o.dir != S().opts.dir;
    S().opts = o;
  }
  if (dir_changed && !o.dir.empty()) resume_seq(o.dir);
  // Lock order everywhere is q_mu -> opt_mu; never hold opt_mu while taking q_mu.
  if (dir_changed) {
    std::lock_guard ql(S().file_mu);
    if (S().file) {
      std::fclose(S().file);
      S().file = nullptr;
    }
  }
}
Options options() {
  std::lock_guard lk(S().opt_mu);
  return S().opts;
}
void set_level(Level l) noexcept { S().level.store(l, std::memory_order_relaxed); }
Level level() noexcept { return S().level.load(std::memory_order_relaxed); }
Level parse_level(std::string_view s) noexcept {
  if (s == "trace") return Level::trace;
  if (s == "debug") return Level::debug;
  if (s == "warn" || s == "warning") return Level::warn;
  if (s == "error") return Level::error;
  if (s == "off") return Level::off;
  return Level::info;
}
const char* level_name(Level l) noexcept { return kNames[static_cast<int>(l)]; }
void set_audit(bool enabled) noexcept { S().audit.store(enabled, std::memory_order_relaxed); }

Context& context() { return t_ctx; }
void set_thread_service(std::string service) { t_ctx.service = std::move(service); }

Scope::Scope(std::string_view component, std::string_view trace_id, std::string_view request_id) : saved_(t_ctx) {
  if (!component.empty()) t_ctx.component = component;
  if (!trace_id.empty()) t_ctx.trace_id = trace_id;
  if (!request_id.empty()) t_ctx.request_id = request_id;
}
Scope::~Scope() { t_ctx = std::move(saved_); }

// ------------------------------------------------------------------ emit
void emit(Level l, std::string_view component, std::string_view message, Fields fields) {
  auto& s = S();
  Record r;
  r.seq = s.seq.fetch_add(1, std::memory_order_relaxed) + 1;
  r.ts_us = now_us();
  r.level = l;
  {
    std::lock_guard lk(s.opt_mu);
    r.node = s.opts.node;
  }
  r.service = t_ctx.service;
  r.component = component.empty() ? t_ctx.component : std::string(component);
  r.message = message;
  r.trace_id = t_ctx.trace_id;
  r.request_id = t_ctx.request_id;
  r.tid = gettid_cached();
  r.fields = std::move(fields);

  Options o;
  {
    std::lock_guard lk(s.opt_mu);
    o = s.opts;
  }
  {
    std::lock_guard lk(s.stat_mu);
    s.st.by_level[kNames[static_cast<int>(l)]]++;
    auto key = r.component.empty() ? r.service : r.service + "/" + r.component;
    if (l == Level::error) s.st.errors_by_component[key]++;
    if (l == Level::warn) s.st.warnings_by_component[key]++;
  }
  std::string line = r.to_json() + "\n";
  if (o.stderr_enabled) {
    std::string out;
    if (o.stderr_json) out = line;
    else {
      out = std::format("{} {:5} [{}{}{}] {}", iso(r.ts_us), kNames[static_cast<int>(l)], r.service,
                        r.component.empty() ? "" : "/", r.component, r.message);
      for (auto& [k, v] : r.fields) out += std::format(" {}={}", k, v);
      if (!r.trace_id.empty()) out += " trace_id=" + r.trace_id;
      out += "\n";
    }
    std::lock_guard lk(s.stderr_mu);
    std::fwrite(out.data(), 1, out.size(), stderr);
  }
  if (!o.dir.empty()) {
    std::lock_guard lk(s.q_mu);
    if (s.q_bytes > (64u << 20)) {  // writer stalled: shed load instead of growing without bound
      std::lock_guard sl(s.stat_mu);
      s.st.dropped++;
    } else {
      s.q_bytes += line.size();
      s.q.push_back(std::move(line));
      if (!s.writer_on) drain(s.q), s.q.clear(), s.q_bytes = 0;  // synchronous before writer starts
      else s.q_cv.notify_one();
    }
  }
  if (s.has_subs.load(std::memory_order_relaxed)) {
    std::vector<std::function<void(const Record&)>> fns;
    {
      std::lock_guard lk(s.sub_mu);
      for (auto& [_, f] : s.subs) fns.push_back(f);
    }
    for (auto& f : fns) f(r);
  }
  std::lock_guard lk(s.ring_mu);
  s.ring.push_back(std::move(r));
  while (s.ring.size() > o.ring_capacity) s.ring.pop_front();
}

void write(Level l, std::string_view msg) { emit(l, {}, msg); }

void audit(std::string_view principal, std::string_view action, std::string_view target, bool allowed, Fields extra) {
  if (!S().audit.load(std::memory_order_relaxed)) return;
  Fields f{{"principal", std::string(principal)}, {"action", std::string(action)}, {"target", std::string(target)},
           {"result", allowed ? "allow" : "deny"}};
  for (auto& e : extra) f.push_back(std::move(e));
  emit(allowed ? Level::info : Level::warn, "audit", std::format("{} {} {}", principal, action, allowed ? "allowed" : "denied"),
       std::move(f));
}

// ------------------------------------------------------------------ query
bool matches(const Record& r, const Query& q) {
  if (r.level < q.min_level) return false;
  if (q.after_seq && r.seq <= q.after_seq) return false;
  if (q.since_us && r.ts_us < q.since_us) return false;
  if (q.until_us && r.ts_us > q.until_us) return false;
  if (!q.service.empty() && r.service != q.service) {
    // also: records *about* the service (supervisor lifecycle events carry fields.service),
    // and data-plane components for "broker" (its work runs on I/O and worker threads)
    bool about = false;
    for (auto& [k, v] : r.fields)
      if (k == "service" && v == q.service) about = true;
    static const char* dataplane[] = {"broker", "queue", "stream", "storage", "delivery", "recovery", "pipeline", "flow-control", "protocol"};
    if (q.service == "broker")
      for (auto* c : dataplane)
        if (r.component == c) about = true;
    if (!about) return false;
  }
  if (!q.node.empty() && r.node != q.node) return false;
  if (!q.component.empty() && r.component != q.component) return false;
  if (!q.trace_id.empty() && r.trace_id != q.trace_id) return false;
  if (!q.request_id.empty() && r.request_id != q.request_id) return false;
  if (!q.search.empty()) {
    auto icontains = [&](const std::string& hay) {
      return std::search(hay.begin(), hay.end(), q.search.begin(), q.search.end(), [](char a, char b) {
               return std::tolower(static_cast<unsigned char>(a)) == std::tolower(static_cast<unsigned char>(b));
             }) != hay.end();
    };
    bool hit = icontains(r.message) || icontains(r.component);
    for (auto& [k, v] : r.fields) hit = hit || icontains(v);
    if (!hit) return false;
  }
  return true;
}

std::vector<Record> query(const Query& q0) {
  // Records past the retention period are never returned, even before cleanup removes them.
  Query q = q0;
  if (auto o = options(); o.retention_ms > 0) q.since_us = std::max(q.since_us, now_us() - o.retention_ms * 1000);
  std::vector<Record> out;
  std::uint64_t oldest_ring_seq = 0;
  {
    std::lock_guard lk(S().ring_mu);
    if (!S().ring.empty()) oldest_ring_seq = S().ring.front().seq;
    for (auto it = S().ring.rbegin(); it != S().ring.rend() && out.size() < q.limit; ++it)
      if (matches(*it, q)) out.push_back(*it);
  }
  // Older history lives in the rotated files: scan newest file first.
  auto opts = options();
  // The ring holds everything newer than oldest_ring_seq; only older records need the files.
  bool ring_covers = oldest_ring_seq == 0 || (q.after_seq && q.after_seq >= oldest_ring_seq);
  if (q.include_files && out.size() < q.limit && !opts.dir.empty() && !ring_covers) {
    flush();
    auto files = log_files(opts.dir);
    for (auto f = files.rbegin(); f != files.rend() && out.size() < q.limit; ++f) {
      std::error_code ec;
      if (q.since_us) {
        auto mt = fs::last_write_time(*f, ec);
        auto mt_us = std::chrono::duration_cast<std::chrono::microseconds>(
                         std::chrono::clock_cast<std::chrono::system_clock>(mt).time_since_epoch()).count();
        if (!ec && mt_us < q.since_us) break;
      }
      std::ifstream in(*f);
      std::vector<Record> file_hits;
      std::string line;
      Record r;
      while (std::getline(in, line))
        if (Record::from_json(line, r) && (!oldest_ring_seq || r.seq < oldest_ring_seq) && matches(r, q)) file_hits.push_back(r);
      for (auto it = file_hits.rbegin(); it != file_hits.rend() && out.size() < q.limit; ++it) out.push_back(*it);
    }
  }
  std::reverse(out.begin(), out.end());
  return out;
}

std::uint64_t last_seq() noexcept { return S().seq.load(); }

std::uint64_t subscribe(std::function<void(const Record&)> fn) {
  std::lock_guard lk(S().sub_mu);
  auto id = S().next_sub++;
  S().subs[id] = std::move(fn);
  S().has_subs = true;
  return id;
}

void unsubscribe(std::uint64_t id) {
  std::lock_guard lk(S().sub_mu);
  S().subs.erase(id);
  S().has_subs = !S().subs.empty();
}

Stats stats() {
  Stats s;
  {
    std::lock_guard lk(S().stat_mu);
    s = S().st;
  }
  auto o = options();
  if (!o.dir.empty()) {
    std::error_code ec;
    for (auto& f : log_files(o.dir)) {
      s.files++;
      s.file_bytes += fs::file_size(f, ec);
    }
  }
  return s;
}

// ------------------------------------------------------------------ writer
void start_writer() {
  if (S().writer_on.exchange(true)) return;
  S().writer_stop = false;
  S().writer = std::thread([] {
    set_thread_service("log-collector");
    writer_loop();
  });
}

void stop_writer() {
  if (!S().writer_on.load()) return;
  {
    std::lock_guard lk(S().q_mu);
    S().writer_stop = true;
  }
  S().q_cv.notify_all();
  if (S().writer.joinable()) S().writer.join();
  S().writer_on = false;
}

bool writer_running() { return S().writer_on.load(); }

void flush() {
  if (!S().writer_on) return;
  for (int i = 0; i < 200; ++i) {  // wait up to ~1s for the queue to drain and be written
    {
      std::lock_guard lk(S().q_mu);
      if (S().q.empty() && !S().draining) break;
    }
    S().q_cv.notify_one();
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
}

// Caller holds file_mu. Removes in-memory records and whole files older than the
// retention period, and the oldest files beyond max_files. A file is expired when its
// last write (its newest record) is older than the cutoff. The open file is never
// removed while it is being written: only when nothing was written to it for the whole
// retention period (then every record in it has expired), after closing it.
void enforce_retention_locked() {
  auto o = options();
  auto cutoff_us = o.retention_ms > 0 ? now_us() - o.retention_ms * 1000 : 0;
  if (cutoff_us) {
    std::lock_guard lk(S().ring_mu);
    while (!S().ring.empty() && S().ring.front().ts_us < cutoff_us) S().ring.pop_front();
  }
  if (o.dir.empty()) return;
  auto files = log_files(o.dir);
  std::error_code ec;
  auto mtime_us = [&](const fs::path& f) -> std::int64_t {
    std::error_code e;
    auto mt = fs::last_write_time(f, e);
    if (e) return std::numeric_limits<std::int64_t>::max();
    return std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::clock_cast<std::chrono::system_clock>(mt).time_since_epoch()).count();
  };
  for (std::size_t i = 0; i < files.size(); ++i) {  // oldest first
    bool newest = i + 1 == files.size();
    bool too_many = !newest && o.max_files && files.size() - i > o.max_files;
    bool too_old = cutoff_us && mtime_us(files[i]) < cutoff_us;
    if (!too_many && !too_old) break;
    if (newest && S().file) {
      std::fflush(S().file);
      if (mtime_us(files[i]) >= cutoff_us) break;  // written meanwhile: still active
      std::fclose(S().file);
      S().file = nullptr;
      S().file_size = 0;
    }
    fs::remove(files[i], ec);
  }
}

void enforce_retention() {
  std::lock_guard fl(S().file_mu);
  enforce_retention_locked();
}

}  // namespace rstratix::log
