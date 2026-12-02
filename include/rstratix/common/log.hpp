#pragma once
// Structured, centralized logging.
//
// Every record carries node, service, component, thread id, optional trace/request ids
// and key/value fields. Records go to (1) an in-memory ring buffer used for fast queries
// and live streaming, (2) an asynchronous rotating JSONL file sink (historical queries,
// export, retention), and (3) stderr (text or JSON). Writing never blocks on disk: the
// file sink is drained by a background writer ("log-collector" service).
#include <cstdint>
#include <format>
#include <functional>
#include <map>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace rstratix::log {

enum class Level { trace = 0, debug, info, warn, error, off };
using Fields = std::vector<std::pair<std::string, std::string>>;

struct Record {
  std::uint64_t seq = 0;
  std::int64_t ts_us = 0;  // unix epoch microseconds
  Level level = Level::info;
  std::string node, service, component, message;
  std::string trace_id, request_id;
  std::uint32_t tid = 0;
  Fields fields;
  std::string to_json() const;
  static bool from_json(std::string_view line, Record& out);
};

struct Options {
  std::string node = "node-1";
  std::string dir;                  // empty = no file sink
  std::size_t file_max_bytes = 64ull << 20;
  std::size_t max_files = 20;
  // Log files and records older than this are deleted (0 = keep forever). The active file
  // also rotates after retention/12 (1 min to 1 h), so expired records always sit in
  // closed files that can be removed whole.
  std::int64_t retention_ms = 3ll * 3600 * 1000;
  std::size_t ring_capacity = 50'000;
  bool stderr_enabled = true;
  bool stderr_json = false;
};

void configure(const Options& o);
Options options();
void set_level(Level l) noexcept;
Level level() noexcept;
Level parse_level(std::string_view s) noexcept;
const char* level_name(Level l) noexcept;

// ---- thread-local context (service = owning service, component = subsystem)
struct Context {
  std::string service = "main", component, trace_id, request_id;
};
Context& context();
void set_thread_service(std::string service);
// Sets trace/request ids (and optionally component) for the current scope.
class Scope {
 public:
  Scope(std::string_view component, std::string_view trace_id = {}, std::string_view request_id = {});
  ~Scope();
  Scope(const Scope&) = delete;
  Scope& operator=(const Scope&) = delete;

 private:
  Context saved_;
};

// ---- emitting
void emit(Level l, std::string_view component, std::string_view message, Fields fields = {});
void write(Level l, std::string_view msg);  // uses the thread context component

template <class... A>
void trace(std::format_string<A...> f, A&&... a) {
  if (level() <= Level::trace) write(Level::trace, std::format(f, std::forward<A>(a)...));
}
template <class... A>
void debug(std::format_string<A...> f, A&&... a) {
  if (level() <= Level::debug) write(Level::debug, std::format(f, std::forward<A>(a)...));
}
template <class... A>
void info(std::format_string<A...> f, A&&... a) {
  if (level() <= Level::info) write(Level::info, std::format(f, std::forward<A>(a)...));
}
template <class... A>
void warn(std::format_string<A...> f, A&&... a) {
  if (level() <= Level::warn) write(Level::warn, std::format(f, std::forward<A>(a)...));
}
template <class... A>
void error(std::format_string<A...> f, A&&... a) {
  if (level() <= Level::error) write(Level::error, std::format(f, std::forward<A>(a)...));
}

// Security audit trail (component "audit"); independent of the log level.
void set_audit(bool enabled) noexcept;
void audit(std::string_view principal, std::string_view action, std::string_view target, bool allowed,
           Fields extra = {});

// ---- querying
struct Query {
  std::string service, node, component, search, trace_id, request_id;
  Level min_level = Level::trace;
  std::int64_t since_us = 0, until_us = 0;  // 0 = unbounded
  std::uint64_t after_seq = 0;              // only records with seq > after_seq (follow mode)
  std::size_t limit = 200;
  bool include_files = true;                // also scan rotated files (historical)
};
// Newest-last ordering; returns at most `limit` most recent matching records.
std::vector<Record> query(const Query& q);
bool matches(const Record& r, const Query& q);
std::uint64_t last_seq() noexcept;

// Live tail. Callbacks run on the emitting thread and must not block.
std::uint64_t subscribe(std::function<void(const Record&)> fn);
void unsubscribe(std::uint64_t id);

// Counts of records by level and by component at warn/error (for metrics & diagnostics).
struct Stats {
  std::map<std::string, std::uint64_t> by_level;
  std::map<std::string, std::uint64_t> errors_by_component;
  std::map<std::string, std::uint64_t> warnings_by_component;
  std::uint64_t dropped = 0, file_bytes = 0, files = 0;
};
Stats stats();

// File sink lifecycle (driven by the log-collector service; safe to call repeatedly).
void start_writer();
void stop_writer();   // flushes
bool writer_running();
void flush();
void enforce_retention();

}  // namespace rstratix::log
