#include "rstratix/common/log.hpp"
#include "test.hpp"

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
