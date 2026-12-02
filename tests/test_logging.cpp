#include "rstratix/common/log.hpp"
#include "test.hpp"
#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <thread>

using namespace rstratix;

namespace {
struct LogDir {
  rtest::TempDir d;
  log::Options saved = log::options();
  explicit LogDir(std::size_t max_bytes = 64 << 20, std::size_t ring = 1000) {
    log::Options o = saved;
    o.dir = d.str();
    o.node = "test-node";
    o.stderr_enabled = false;
    o.file_max_bytes = max_bytes;
    o.ring_capacity = ring;
    o.max_files = 3;
    log::configure(o);
    log::set_level(log::Level::trace);
  }
  ~LogDir() {
    log::stop_writer();
    log::configure(saved);
    log::set_level(log::Level::error);
  }
};
}  // namespace

TEST("logging/structured records, filters, trace scope") {
  LogDir ld;
  log::set_thread_service("unit-test");
  {
    log::Scope s("component-a", "trace-123", "req-9");
    log::emit(log::Level::error, {}, "connection timeout to peer", {{"peer", "10.0.0.2"}});
  }
  log::emit(log::Level::info, "component-b", "unrelated");
  log::Query q;
  q.service = "unit-test";
  q.search = "TIMEOUT";
  auto r = log::query(q);
  CHECK_EQ(r.size(), 1u);
  CHECK_EQ(r[0].component, "component-a");
  CHECK_EQ(r[0].trace_id, "trace-123");
  CHECK_EQ(r[0].request_id, "req-9");
  CHECK_EQ(r[0].node, "test-node");
  CHECK_EQ(r[0].fields.at(0).second, "10.0.0.2");
  q = {};
  q.trace_id = "trace-123";
  CHECK_EQ(log::query(q).size(), 1u);
  q = {};
  q.min_level = log::Level::error;
  q.service = "unit-test";
  CHECK_EQ(log::query(q).size(), 1u);
  q = {};
  q.search = "10.0.0.2";  // search covers field values
  CHECK_EQ(log::query(q).size(), 1u);
  auto seq = log::last_seq();
  log::emit(log::Level::info, "x", "after");
  q = {};
  q.after_seq = seq;
  CHECK_EQ(log::query(q).size(), 1u);
  log::Record parsed;
  CHECK(log::Record::from_json(r[0].to_json(), parsed));
  CHECK_EQ(parsed.message, r[0].message);
  CHECK(log::stats().errors_by_component.contains("unit-test/component-a"));
}

TEST("logging/async file sink, rotation, historical query beyond the ring") {
  LogDir ld(16384, 50);  // small files (3 kept) and a tiny ring: history must come from files
  log::start_writer();
  log::set_thread_service("rotation");
  for (int i = 0; i < 400; ++i) log::emit(log::Level::info, "bulk", "message number " + std::to_string(i));
  log::flush();
  auto st = log::stats();
  CHECK(st.files >= 2);
  CHECK(st.files <= 3);  // max_files retention on rotation
  log::Query q;
  q.service = "rotation";
  q.search = "message number 330";
  auto r = log::query(q);  // older than the 50-record ring
  CHECK_EQ(r.size(), 1u);
  q.search = "";
  q.limit = 1000;
  auto all = log::query(q);
  CHECK(all.size() > 50);
  for (std::size_t i = 1; i < all.size(); ++i) CHECK(all[i].seq > all[i - 1].seq);  // oldest first, no duplicates
  std::atomic<int> got{0};
  auto id = log::subscribe([&](const log::Record& rec) {
    if (rec.component == "live") ++got;
  });
  log::emit(log::Level::warn, "live", "tail me");
  log::unsubscribe(id);
  log::emit(log::Level::warn, "live", "not delivered");
  CHECK_EQ(got.load(), 1);
}

TEST("logging/default retention is 3 hours") {
  CHECK_EQ(log::Options{}.retention_ms, 3ll * 3600 * 1000);
}

namespace {
std::size_t jsonl_files(const std::string& dir) {
  std::size_t n = 0;
  for (auto& e : std::filesystem::directory_iterator(dir))
    if (e.path().extension() == ".jsonl") ++n;
  return n;
}
void age_file(const std::filesystem::path& p, std::chrono::seconds by) {
  std::filesystem::last_write_time(p, std::filesystem::file_time_type::clock::now() - by);
}
}  // namespace

TEST("logging/time-based retention: expired records hidden, expired files removed, active file kept") {
  LogDir ld;
  auto o = log::options();
  o.retention_ms = 1000;
  log::configure(o);
  log::start_writer();
  log::set_thread_service("retention");
  for (int i = 0; i < 5; ++i) log::emit(log::Level::info, "old", "expired " + std::to_string(i));
  log::flush();
  // a file left over from long ago (e.g. before a restart)
  auto stale = std::filesystem::path(ld.d.str()) / "rstratix-20200101T000000-0000000000000001.jsonl";
  { std::ofstream(stale) << log::Record{}.to_json() << "\n"; }
  age_file(stale, std::chrono::hours(24 * 365));
  std::this_thread::sleep_for(std::chrono::milliseconds(1300));
  log::emit(log::Level::info, "new", "fresh");
  log::flush();
  log::Query q;
  q.service = "retention";
  q.limit = 100;
  auto r = log::query(q);  // past the retention period: never returned, even before cleanup
  CHECK_EQ(r.size(), 1u);
  CHECK_EQ(r[0].message, "fresh");
  log::enforce_retention();
  CHECK(!std::filesystem::exists(stale));
  CHECK_EQ(jsonl_files(ld.d.str()), 1u);  // the active file stays: it was just written
  q.include_files = false;                // the in-memory records were pruned too
  CHECK_EQ(log::query(q).size(), 1u);
}

TEST("logging/an idle active file whose records all expired is closed and removed") {
  LogDir ld;
  auto o = log::options();
  o.retention_ms = 60'000;
  log::configure(o);
  log::start_writer();
  log::emit(log::Level::info, "idle", "written once");
  log::flush();
  CHECK_EQ(jsonl_files(ld.d.str()), 1u);
  for (auto& e : std::filesystem::directory_iterator(ld.d.str())) age_file(e.path(), std::chrono::minutes(5));
  log::enforce_retention();
  CHECK_EQ(jsonl_files(ld.d.str()), 0u);
  log::emit(log::Level::info, "idle", "after cleanup");  // logging continues in a new file
  log::flush();
  CHECK_EQ(jsonl_files(ld.d.str()), 1u);
}
