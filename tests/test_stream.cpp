#include "rstratix/broker/stream.hpp"
#include "rstratix/common/clock.hpp"
#include <map>
#include <set>

#include "test.hpp"

using namespace rstratix;

namespace {
storage::LogConfig lc() {
  storage::LogConfig c;
  c.fsync = FsyncPolicy::never;
  c.segment_bytes = 64 * 1024;
  return c;
}
Message m(std::string p, std::string key = {}) {
  Message x;
  x.subject = "orders.created";
  x.payload = std::move(p);
  x.key = std::move(key);
  return x;
}
}  // namespace

TEST("stream/key partitioning is stable and ordered") {
  rtest::TempDir d;
  StreamConfig c;
  c.name = "orders";
  c.partitions = 8;
  auto s = REQUIRE_OK(Stream::open(c, d.path, lc()));
  std::map<std::string, std::uint32_t> where;
  for (int i = 0; i < 200; ++i) {
    auto key = "customer-" + std::to_string(i % 10);
    auto a = REQUIRE_OK(s->publish(m(std::to_string(i), key)));
    if (where.contains(key)) CHECK_EQ(where[key], a.partition);
    where[key] = a.partition;
  }
  std::set<std::uint32_t> used;
  for (auto& [_, p] : where) used.insert(p);
  CHECK(used.size() > 2);
  // per-key order within its partition
  auto p = where["customer-3"];
  auto msgs = REQUIRE_OK(s->fetch(p, 0, 1000, 1 << 20));
  int last = -1;
  for (auto& x : msgs)
    if (x.key == "customer-3") {
      CHECK(std::stoi(x.payload) > last);
      last = std::stoi(x.payload);
    }
}

TEST("stream/deduplication survives restart") {
  rtest::TempDir d;
  StreamConfig c;
  c.name = "payments";
  c.dedup_window_ms = 60'000;
  {
    auto s = REQUIRE_OK(Stream::open(c, d.path, lc()));
    auto x = m("pay");
    x.msg_id = "txn-1";
    auto a = REQUIRE_OK(s->publish(x));
    auto b = REQUIRE_OK(s->publish(x));
    CHECK(!a.duplicate);
    CHECK(b.duplicate);
    CHECK_EQ(a.offset, b.offset);
    s->flush();
  }
  auto s = REQUIRE_OK(Stream::open(c, d.path, lc()));
  auto x = m("pay");
  x.msg_id = "txn-1";
  CHECK(REQUIRE_OK(s->publish(x)).duplicate);
  CHECK_EQ(s->end_offset(0), 1u);
}

TEST("stream/batch publish, limits, sealed, purge") {
  rtest::TempDir d;
  StreamConfig c;
  c.name = "batch";
  c.partitions = 2;
  c.partitioner = "round_robin";
  c.max_msgs = 10;
  c.max_msg_size = 100;
  auto s = REQUIRE_OK(Stream::open(c, d.path, lc()));
  std::vector<Message> batch;
  for (int i = 0; i < 50; ++i) batch.push_back(m(std::to_string(i)));
  auto acks = REQUIRE_OK(s->publish_batch(batch));
  CHECK_EQ(acks.size(), 50u);
  CHECK_EQ(s->end_offset(0) + s->end_offset(1), 50u);
  CHECK(s->end_offset(0) - s->start_offset(0) <= 10);
  auto big = s->publish(m(std::string(200, 'x')));
  CHECK(!big);
  CHECK(big.error().code == Errc::limit_exceeded);
  REQUIRE_OK(s->purge());
  CHECK_EQ(s->start_offset(0), s->end_offset(0));
  auto next = c;
  next.sealed = true;
  REQUIRE_OK(s->update(next));
  CHECK(!s->publish(m("no")));
}

TEST("stream/partition increase and validation") {
  rtest::TempDir d;
  StreamConfig c;
  c.name = "grow";
  auto s = REQUIRE_OK(Stream::open(c, d.path, lc()));
  auto next = s->config();
  next.partitions = 4;
  REQUIRE_OK(s->update(next));
  CHECK_EQ(s->partition_count(), 4u);
  next.partitions = 2;
  CHECK(!s->update(next));
  CHECK(!StreamConfig::from_json({{"name", "bad name"}}));
  CHECK(!StreamConfig::from_json({{"name", "x"}, {"subjects", boost::json::array{"a.>.b"}}}));
  CHECK(StreamConfig::from_json({{"name", "x"}, {"partitions", 3}})->partitions == 3);
}

TEST("stream/memory storage") {
  rtest::TempDir d;
  StreamConfig c;
  c.name = "ephemeral";
  c.storage = "memory";
  auto s = REQUIRE_OK(Stream::open(c, d.path, lc()));
  for (int i = 0; i < 10; ++i) REQUIRE_OK(s->publish(m("x")));
  CHECK_EQ(REQUIRE_OK(s->fetch(0, 0, 100, 1 << 20)).size(), 10u);
  CHECK(!boost::json::value_to<bool>(s->info()["persistent"]));
}
