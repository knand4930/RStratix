// Federation links between two real in-process brokers (TCP on loopback).
#include <thread>

#include "fixture.hpp"
#include "rstratix/node/federation.hpp"

using namespace rstratix;
using namespace std::chrono_literals;

namespace {
FederationLink link(std::string name, const TestServer& remote, std::string src, std::string dst) {
  FederationLink l;
  l.name = std::move(name);
  l.port = remote.tcp_port();
  l.source = std::move(src);
  l.destination = std::move(dst);
  l.batch = 100;
  return l;
}
std::uint64_t total(Broker& b, const std::string& s) {
  auto st = b.stream(s);
  std::uint64_t n = 0;
  for (std::uint32_t p = 0; p < st->partition_count(); ++p) n += st->end_offset(p) - st->start_offset(p);
  return n;
}
void stream(Broker& b, const std::string& name, int parts) {
  StreamConfig c;
  c.name = name;
  c.partitions = static_cast<std::uint32_t>(parts);
  REQUIRE_OK(b.create_stream(c));
}
Message msg(std::string subject, std::string payload, std::string key = {}) {
  Message m;
  m.subject = std::move(subject);
  m.payload = std::move(payload);
  m.key = std::move(key);
  return m;
}
}  // namespace

TEST("federation/stream mirror: history then live, partitions kept, exact resume after restart") {
  TestServer a, b;
  stream(*a.broker, "orders", 3);
  stream(*b.broker, "orders-mirror", 3);
  for (int i = 0; i < 300; ++i) REQUIRE_OK(a.broker->publish_stream("orders", msg("orders", "h" + std::to_string(i), "k" + std::to_string(i % 17)), std::nullopt));
  auto file = b.dir.path / "federation.json";
  {
    Federation f(*b.broker, file, "node-b");
    f.start();
    REQUIRE_OK(f.create(link("mirror", a, "orders", "orders-mirror")));
    CHECK(rtest::eventually([&] { return total(*b.broker, "orders-mirror") == 300; }, 10s));
    for (int i = 0; i < 200; ++i) REQUIRE_OK(a.broker->publish_stream("orders", msg("orders", "l" + std::to_string(i), "k" + std::to_string(i % 5)), std::nullopt));
    CHECK(rtest::eventually([&] { return total(*b.broker, "orders-mirror") == 500; }, 10s));
    auto st = f.status();
    CHECK_EQ(st.size(), 1u);
    CHECK_EQ(st[0].as_object().at("state").as_string(), "running");
    CHECK_EQ(st[0].as_object().at("forwarded").to_number<std::uint64_t>(), 500u);
  }
  // same partition, same order: remote partition p == local partition p
  for (std::uint32_t p = 0; p < 3; ++p) {
    auto r = REQUIRE_OK(a.broker->fetch("orders", p, 0, 1000, 1 << 24));
    auto l = REQUIRE_OK(b.broker->fetch("orders-mirror", p, 0, 1000, 1 << 24));
    CHECK_EQ(r.size(), l.size());
    bool same = r.size() == l.size();
    for (std::size_t i = 0; same && i < r.size(); ++i) same = r[i].payload == l[i].payload;
    CHECK(same);
  }
  // more data while the link is down; it resumes from the local data, no duplicates
  for (int i = 0; i < 100; ++i) REQUIRE_OK(a.broker->publish_stream("orders", msg("orders", "d" + std::to_string(i)), std::nullopt));
  std::filesystem::remove(file);  // even without saved positions
  Federation f2(*b.broker, file, "node-b");
  f2.start();
  REQUIRE_OK(f2.create(link("mirror", a, "orders", "orders-mirror")));
  CHECK(rtest::eventually([&] { return total(*b.broker, "orders-mirror") == 600; }, 10s));
  std::this_thread::sleep_for(300ms);
  CHECK_EQ(total(*b.broker, "orders-mirror"), 600u);
}

TEST("federation: subject filter, links in both directions do not loop") {
  TestServer a([](Config& c) { c.node_id = "node-a"; }), b([](Config& c) { c.node_id = "node-b"; });
  stream(*a.broker, "events", 1);
  stream(*b.broker, "events", 1);
  Federation fa(*a.broker, a.dir.path / "fed.json", "node-a");
  Federation fb(*b.broker, b.dir.path / "fed.json", "node-b");
  fa.start();
  fb.start();
  auto ab = link("from-a", a, "events", "events");
  ab.subjects = {"events.eu.>"};
  REQUIRE_OK(fb.create(ab));                                // a -> b (EU only)
  REQUIRE_OK(fa.create(link("from-b", b, "events", "events")));  // b -> a (everything)
  for (int i = 0; i < 50; ++i) REQUIRE_OK(a.broker->publish_stream("events", msg("events.eu.click", "eu" + std::to_string(i)), std::nullopt));
  for (int i = 0; i < 30; ++i) REQUIRE_OK(a.broker->publish_stream("events", msg("events.us.click", "us" + std::to_string(i)), std::nullopt));
  for (int i = 0; i < 20; ++i) REQUIRE_OK(b.broker->publish_stream("events", msg("events.b.local", "b" + std::to_string(i)), std::nullopt));
  // b: its 20 + 50 EU from a; a: its 80 + 20 from b; the EU copies never travel back
  CHECK(rtest::eventually([&] { return total(*b.broker, "events") == 70 && total(*a.broker, "events") == 100; }, 10s));
  std::this_thread::sleep_for(500ms);
  CHECK_EQ(total(*b.broker, "events"), 70u);
  CHECK_EQ(total(*a.broker, "events"), 100u);
  std::uint64_t loops = 0, filtered = 0;
  for (auto& s : fa.status()) loops += s.as_object().at("loops_prevented").to_number<std::uint64_t>();
  for (auto& s : fb.status()) filtered += s.as_object().at("filtered").to_number<std::uint64_t>();
  CHECK_EQ(loops, 50u);  // the 50 EU messages b received came back to a's link and were dropped
  CHECK_EQ(filtered, 50u);  // 30 US + the 20 that came from b (not EU)
}

TEST("federation/queue shovel: remote jobs move once, acked remotely only after the local write") {
  TestServer a, b;
  QueueConfig qa;
  qa.name = "jobs";
  REQUIRE_OK(a.broker->create_queue(qa));
  QueueConfig qb;
  qb.name = "jobs-local";
  qb.max_length = 150;
  qb.overflow = Overflow::reject_publish;
  REQUIRE_OK(b.broker->create_queue(qb));
  for (int i = 0; i < 400; ++i) REQUIRE_OK(a.broker->publish_queue("jobs", msg("jobs", "j" + std::to_string(i))));
  Federation f(*b.broker, b.dir.path / "fed.json", "node-b");
  f.start();
  auto l = link("shovel", a, "jobs", "jobs-local");
  l.source_queue = l.dest_queue = true;
  REQUIRE_OK(f.create(l));
  // the local queue fills to its limit; the link blocks and the rest stays on the remote
  CHECK(rtest::eventually([&] { return b.broker->queue("jobs-local")->depth() == 150; }, 10s));
  std::this_thread::sleep_for(300ms);
  CHECK_EQ(b.broker->queue("jobs-local")->depth(), 150u);
  auto remote = a.broker->queue("jobs")->info();
  CHECK_EQ(remote.at("ready").to_number<std::uint64_t>() + remote.at("unacked").to_number<std::uint64_t>(), 250u);
  // drain locally: the link continues until everything moved exactly once
  std::set<std::string> seen;
  std::size_t dup = 0;
  CHECK(rtest::eventually([&] {
    for (auto& d : b.broker->queue("jobs-local")->pull(1, 100)) {
      if (!seen.insert(d.message().payload).second) ++dup;
      (void)b.broker->queue("jobs-local")->ack(d.tag);
    }
    return seen.size() == 400;
  }, 15s));
  CHECK_EQ(dup, 0u);
  CHECK(rtest::eventually([&] { return a.broker->queue("jobs")->depth() == 0; }, 5s));
}

TEST("federation: an unreachable remote is retried with backoff and reported") {
  TestServer b;
  stream(*b.broker, "dst", 1);
  Federation f(*b.broker, b.dir.path / "fed.json", "node-b");
  f.start();
  FederationLink l;
  l.name = "dead";
  l.port = 1;  // nothing listens here
  l.source = "src";
  l.destination = "dst";
  REQUIRE_OK(f.create(l));
  CHECK(rtest::eventually([&] {
    auto s = f.status()[0].as_object();
    return s.at("failures").to_number<std::uint64_t>() >= 2 && s.at("state").as_string() != "running";
  }, 10s));
  CHECK(!f.status()[0].as_object().at("last_error").as_string().empty());
  REQUIRE_OK(f.remove("dead"));  // stops promptly while backing off
  CHECK_EQ(f.status().size(), 0u);
}
