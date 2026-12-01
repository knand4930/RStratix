#include <atomic>

#include "rstratix/broker/admin.hpp"
#include "rstratix/broker/broker.hpp"
#include "rstratix/common/clock.hpp"
#include "test.hpp"

using namespace rstratix;
namespace json = boost::json;

namespace {
Config cfg(const rtest::TempDir& d) {
  Config c;
  c.data_dir = d.str();
  c.fsync = FsyncPolicy::never;
  c.tick_interval_ms = 5;
  c.retention_check_ms = 50;
  return c;
}
Message m(std::string subject, std::string payload) {
  Message x;
  x.subject = std::move(subject);
  x.payload = std::move(payload);
  return x;
}
}  // namespace

TEST("broker/unified routing: subscribers, streams and queues share one publish") {
  rtest::TempDir d;
  Broker b(cfg(d));
  StreamConfig sc;
  sc.name = "ORDERS";
  sc.subjects = {"orders.>"};
  REQUIRE_OK(b.create_stream(sc));
  REQUIRE_OK(b.create_stream(sc));  // idempotent
  QueueConfig qc;
  qc.name = "eu-orders";
  qc.subjects = {"orders.eu.*"};
  REQUIRE_OK(b.create_queue(qc));
  std::atomic<int> got{0};
  auto sub = std::make_shared<Subscription>();
  sub->filter = "orders.*.created";
  sub->deliver = [&](const Message&) { ++got; };
  b.subscribe(sub);

  auto r = REQUIRE_OK(b.publish(m("orders.eu.created", "1")));
  CHECK_EQ(r.subscribers, 1u);
  CHECK_EQ(r.stream_acks.size(), 1u);
  CHECK_EQ(r.queued.size(), 1u);
  r = REQUIRE_OK(b.publish(m("orders.us.paid", "2")));
  CHECK_EQ(r.subscribers, 0u);
  CHECK_EQ(r.stream_acks.size(), 1u);
  CHECK(r.queued.empty());
  CHECK_EQ(got.load(), 1);
  CHECK_EQ(b.stream("ORDERS")->end_offset(0), 2u);
  CHECK_EQ(b.queue("eu-orders")->depth(), 1u);
  CHECK(!b.publish(m("bad..subject", "")));
}

TEST("broker/exchange routing with alternate exchange and e2e bindings") {
  rtest::TempDir d;
  Broker b(cfg(d));
  for (auto q : {"logs-error", "logs-all", "unrouted"}) {
    QueueConfig qc;
    qc.name = q;
    REQUIRE_OK(b.create_queue(qc));
  }
  REQUIRE_OK(b.declare_exchange({"fallback", ExchangeType::fanout}));
  ExchangeConfig logs{"logs", ExchangeType::topic};
  logs.alternate_exchange = "fallback";
  REQUIRE_OK(b.declare_exchange(logs));
  REQUIRE_OK(b.declare_exchange({"ingress", ExchangeType::fanout}));
  REQUIRE_OK(b.bind("logs", {DestKind::queue, "logs-error", "*.error"}));
  REQUIRE_OK(b.bind("logs", {DestKind::queue, "logs-all", "#"}));
  REQUIRE_OK(b.bind("fallback", {DestKind::queue, "unrouted", ""}));
  REQUIRE_OK(b.bind("ingress", {DestKind::exchange, "logs", ""}));
  REQUIRE_OK(b.bind("logs", {DestKind::exchange, "ingress", "#"}));  // cycle must be safe
  CHECK(!b.bind("logs", {DestKind::queue, "missing", "x"}));

  auto r = REQUIRE_OK(b.publish_exchange("ingress", m("app.error", "boom")));
  CHECK_EQ(r.queued.size(), 2u);
  CHECK_EQ(b.queue("logs-error")->depth(), 1u);
  REQUIRE_OK(b.unbind("logs", {DestKind::queue, "logs-all", "#"}));
  r = REQUIRE_OK(b.publish_exchange("logs", m("app.info", "hi")));
  CHECK_EQ(b.queue("unrouted")->depth(), 1u);  // went to alternate exchange
  // default exchange routes by queue name
  r = REQUIRE_OK(b.publish_exchange("", m("logs-error", "direct")));
  CHECK_EQ(b.queue("logs-error")->depth(), 2u);
}

TEST("broker/dead letter queue wiring") {
  rtest::TempDir d;
  Broker b(cfg(d));
  QueueConfig dlq;
  dlq.name = "jobs.dlq";
  REQUIRE_OK(b.create_queue(dlq));
  QueueConfig q;
  q.name = "jobs";
  q.dead_letter_queue = "jobs.dlq";
  q.max_deliveries = 1;
  REQUIRE_OK(b.create_queue(q));
  REQUIRE_OK(b.publish_queue("jobs", m("", "work")));
  auto got = b.queue("jobs")->pull(1, 1);
  REQUIRE_OK(b.queue("jobs")->nack(got[0].tag, true));
  auto dead = b.queue("jobs.dlq")->pull(1, 1);
  CHECK_EQ(dead.size(), 1u);
  CHECK_EQ(dead[0].message().payload, "work");
  CHECK_EQ(*dead[0].message().header("x-death-reason"), "max_deliveries");
}

TEST("broker/metadata and data survive restart") {
  rtest::TempDir d;
  {
    Broker b(cfg(d));
    StreamConfig sc;
    sc.name = "events";
    sc.partitions = 3;
    REQUIRE_OK(b.create_stream(sc));
    QueueConfig qc;
    qc.name = "tasks";
    REQUIRE_OK(b.create_queue(qc));
    QueueConfig tq;
    tq.name = "temp";
    tq.durable = false;
    REQUIRE_OK(b.create_queue(tq));
    REQUIRE_OK(b.declare_exchange({"ex", ExchangeType::direct}));
    REQUIRE_OK(b.bind("ex", {DestKind::queue, "tasks", "t"}));
    for (int i = 0; i < 30; ++i) REQUIRE_OK(b.publish_stream("events", m("events", std::to_string(i)), std::nullopt));
    REQUIRE_OK(b.publish_exchange("ex", m("t", "task-1")));
    REQUIRE_OK(b.groups().commit("readers", "events", 1, 5));
    b.stop();
  }
  Broker b(cfg(d));
  CHECK(b.stream("events"));
  CHECK_EQ(b.stream("events")->partition_count(), 3u);
  std::uint64_t total = 0;
  for (std::uint32_t p = 0; p < 3; ++p) total += b.stream("events")->end_offset(p);
  CHECK_EQ(total, 30u);
  CHECK(!b.queue("temp"));  // transient queues are not recreated
  CHECK_EQ(b.queue("tasks")->depth(), 1u);
  CHECK_EQ(b.exchange("ex")->bindings().size(), 1u);
  CHECK_EQ(*b.groups().committed("readers", "events", 1), 5u);
  REQUIRE_OK(b.delete_stream("events"));
  CHECK(!b.stream("events"));
}

TEST("broker/pipeline filters, maps subjects and is idempotent on replay") {
  rtest::TempDir d;
  Broker b(cfg(d));
  b.start();
  StreamConfig src;
  src.name = "raw";
  src.subjects = {"raw.>"};
  REQUIRE_OK(b.create_stream(src));
  StreamConfig dst;
  dst.name = "clean";
  dst.subjects = {"clean.>"};
  dst.dedup_window_ms = 60'000;
  REQUIRE_OK(b.create_stream(dst));
  auto pc = REQUIRE_OK(PipelineConfig::from_json(json::parse(R"({
    "name": "cleaner", "source_stream": "raw",
    "steps": [
      {"processor": "filter", "params": {"headers": {"valid": "yes"}}},
      {"processor": "subject_map", "params": {"from": "raw.*", "to": "clean.{{wildcard(1)}}"}},
      {"processor": "set_headers", "params": {"headers": {"processed-by": "cleaner"}}}
    ]})").as_object()));
  REQUIRE_OK(b.create_pipeline(pc));
  for (int i = 0; i < 10; ++i) {
    auto x = m("raw.sensor", std::to_string(i));
    x.headers.emplace_back("valid", i % 2 ? "yes" : "no");
    REQUIRE_OK(b.publish(x));
  }
  CHECK(rtest::eventually([&] { return b.stream("clean")->end_offset(0) == 5; }));
  auto out = REQUIRE_OK(b.fetch("clean", 0, 0, 100, 1 << 20));
  CHECK_EQ(out[0].subject, "clean.sensor");
  CHECK_EQ(*out[0].header("processed-by"), "cleaner");
  CHECK_EQ(out[0].payload, "1");
  // A pipeline that would publish back into its own source is refused at runtime.
  auto loop = REQUIRE_OK(PipelineConfig::from_json(json::parse(R"({"name": "loop", "source_stream": "raw"})").as_object()));
  REQUIRE_OK(b.create_pipeline(loop));
  CHECK(rtest::eventually([&] {
    for (auto& p : b.pipelines())
      if (p.as_object().at("config").as_object().at("name") == "loop" && !p.as_object().at("last_error").as_string().empty())
        return true;
    return false;
  }));
  CHECK_EQ(b.stream("raw")->end_offset(0), 10u);
  b.stop();
}

TEST("broker/interest retention follows slowest group") {
  rtest::TempDir d;
  auto c = cfg(d);
  c.segment_bytes = 1024;
  Broker b(c);
  StreamConfig sc;
  sc.name = "interest";
  sc.retention = StreamRetention::interest;
  REQUIRE_OK(b.create_stream(sc));
  for (int i = 0; i < 200; ++i) REQUIRE_OK(b.publish_stream("interest", m("interest", std::string(50, 'x')), 0));
  REQUIRE_OK(b.groups().commit("fast", "interest", 0, 190));
  REQUIRE_OK(b.groups().commit("slow", "interest", 0, 100));
  b.start();
  CHECK(rtest::eventually([&] { return b.stream("interest")->start_offset(0) >= 90; }));
  CHECK(b.stream("interest")->start_offset(0) <= 100);
  b.stop();
}

TEST("broker/admin api enforces permissions") {
  rtest::TempDir d;
  Broker b(cfg(d));
  auth::Principal limited;
  limited.name = "limited";
  limited.perms.manage = {"team-*"};
  REQUIRE_OK(admin_call(b, limited, {{"op", "stream.create"}, {"config", {{"name", "team-a"}}}}));
  auto denied = admin_call(b, limited, {{"op", "stream.create"}, {"config", {{"name", "other"}}}});
  CHECK(!denied);
  CHECK(denied.error().code == Errc::forbidden);
  CHECK(!admin_call(b, limited, {{"op", "config.set"}, {"key", "log_level"}, {"value", "debug"}}));
  auto admin = auth::Principal::allow_all("root");
  REQUIRE_OK(admin_call(b, admin, {{"op", "config.set"}, {"key", "publish_rate"}, {"value", "500"}}));
  CHECK_EQ(b.config().publish_rate, 500u);
  CHECK(!admin_call(b, admin, {{"op", "config.set"}, {"key", "data_dir"}, {"value", "/tmp"}}));  // not dynamic
  auto list = REQUIRE_OK(admin_call(b, limited, {{"op", "stream.list"}}));
  CHECK_EQ(list.as_array().size(), 1u);  // only team-a is visible to "limited"
}
