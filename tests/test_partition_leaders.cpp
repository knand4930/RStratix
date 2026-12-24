// Streams whose partitions are led by several nodes (`leaders` > 1): three complete nodes
// in one process.
#include <map>
#include <set>

#include "rstratix/node/replication.hpp"
#include "rstratix/node/runtime.hpp"
#include "test.hpp"
#include "trio_fixture.hpp"

using namespace rstratix;
using namespace std::chrono_literals;
namespace json = boost::json;
using trio::Trio;

namespace {

Message msg(std::string id, std::string payload, std::string key = {}) {
  Message m;
  m.msg_id = std::move(id);
  m.payload = std::move(payload);
  m.key = std::move(key);
  return m;
}
json::object create(const std::string& name, int partitions, int leaders) {
  return {{"op", "stream.create"}, {"config", json::object{{"name", name}, {"partitions", partitions}, {"replicas", 3}, {"leaders", leaders}}}};
}
// Node that takes the writes of a partition, -1 while there is none.
int leads(Trio& t, const std::string& name, std::uint32_t p) {
  for (int i = 0; i < 3; ++i)
    if (auto s = t.stream(i, name))
      if (auto r = s->replicator(); r && r->leading(p)) return i;
  return -1;
}
bool spread(Trio& t, const std::string& name, std::uint32_t partitions) {
  return rtest::eventually([&] {
    std::map<int, int> n;
    for (std::uint32_t p = 0; p < partitions; ++p) ++n[leads(t, name, p)];
    if (n.contains(-1) || n.size() != 3) return false;
    int lo = 1000, hi = 0;
    for (auto [_, k] : n) lo = std::min(lo, k), hi = std::max(hi, k);
    return hi - lo <= 1;
  }, 60s);
}
std::map<std::string, int> stored(Trio& t, int node, const std::string& name) {
  std::map<std::string, int> seen;
  auto s = t.stream(node, name);
  for (std::uint32_t p = 0; p < s->partition_count(); ++p)
    for (auto& m : REQUIRE_OK(s->fetch(p, 0, 1'000'000, 1 << 30))) ++seen[m.msg_id];
  return seen;
}

}  // namespace

TEST("partition leaders/every node leads a share, takes any publish and gives the same offsets") {
  Trio t;
  auto c = t.client();
  REQUIRE_OK(c->admin(create("orders", 6, 6)));
  CHECK(spread(t, "orders", 6));
  std::map<std::string, std::pair<std::uint32_t, std::uint64_t>> where;
  for (int n = 0; n < 3; ++n) {
    auto d = t.direct(n);  // whoever is asked
    std::vector<Message> batch;
    for (int i = 0; i < 60; ++i) batch.push_back(msg(std::format("{}-{}", n, i), std::to_string(i), std::format("k{}", i % 17)));
    auto acks = REQUIRE_OK(d->publish_batch("orders", batch));
    CHECK_EQ(acks.size(), 60u);
    for (int i = 0; i < 60; ++i) {
      CHECK(!acks[i].duplicate);
      where[batch[i].msg_id] = {acks[i].partition, acks[i].offset};
    }
    auto again = REQUIRE_OK(d->publish_batch("orders", batch));
    for (int i = 0; i < 60; ++i) {
      CHECK(again[i].duplicate);
      CHECK(where[batch[i].msg_id] == std::pair(again[i].partition, again[i].offset));
    }
  }
  CHECK(t.converged("orders"));
  auto s = t.stream(0, "orders");
  std::size_t total = 0;
  for (std::uint32_t p = 0; p < 6; ++p)
    for (auto& m : REQUIRE_OK(s->fetch(p, 0, 1000, 1 << 20))) {
      ++total;
      CHECK(where[m.msg_id] == std::pair(p, m.offset));
    }
  CHECK_EQ(total, 180u);
  // an id without a key goes to the same partition through every node
  auto one = REQUIRE_OK(t.direct(0)->publish_stream("orders", msg("lonely", "x"))).streams.at(0);
  for (int n = 0; n < 3; ++n) {
    auto a = REQUIRE_OK(t.direct(n)->publish_stream("orders", msg("lonely", "x"))).streams.at(0);
    CHECK(a.duplicate && a.partition == one.partition && a.offset == one.offset);
  }
  auto info = REQUIRE_OK(t.direct(t.leader("orders"))->admin({{"op", "stream.info"}, {"name", "orders"}}));
  CHECK_EQ(info.at("replication").at("partition_leaders").as_array().size(), 6u);
  CHECK(!c->admin({{"op", "stream.update"}, {"config", json::object{{"name", "orders"}, {"partitions", 6}, {"leaders", 2}}}}));
}

TEST("partition leaders/ordered publishing: nothing after a refused publish is stored") {
  Trio t;
  auto c = t.client();
  REQUIRE_OK(c->admin(create("orders", 4, 4)));
  CHECK(spread(t, "orders", 4));
  client::Options o;
  o.port = static_cast<std::uint16_t>(t.port(0, 0));
  o.ordered_publish = true;
  auto d = REQUIRE_OK(client::Client::connect(o));
  for (int i = 0; i < 40; ++i) REQUIRE_OK(d->publish_stream("orders", msg(std::format("a-{}", i), "x", std::to_string(i))));
  CHECK(!d->publish_stream("orders", msg("bad", "x"), 99u));
  auto e = d->publish_stream("orders", msg("late", "x"));
  CHECK(!e && e.error().message.find("publish_halted") != std::string::npos);
}

TEST("partition leaders/a consumer group reads every partition at the stream's leader") {
  Trio t;
  auto c = t.client();
  REQUIRE_OK(c->admin(create("orders", 6, 3)));
  CHECK(spread(t, "orders", 3));
  std::vector<Message> batch;
  for (int i = 0; i < 300; ++i) batch.push_back(msg(std::format("m-{}", i), "x", std::to_string(i)));
  REQUIRE_OK(c->publish_batch("orders", batch));
  client::GroupConsumerOptions g;
  g.group = "billing";
  g.streams = {"orders"};
  g.wait_ms = 50;
  std::mutex mu;
  std::map<std::string, int> seen;
  std::jthread w([&](std::stop_token st) {
    (void)c->run_group_consumer(g, [&](const Message& m, std::uint32_t) {
      std::lock_guard lk(mu);
      ++seen[m.msg_id];
      return true;
    }, st);
  });
  auto count = [&] {
    std::lock_guard lk(mu);
    return seen.size();
  };
  CHECK(rtest::eventually([&] { return count() == 300; }, 20s));
  t.stop(t.leader("orders"));  // the coordinator, and the leader of a third of the partitions
  for (int i = 300; i < 400; ++i) REQUIRE_OK(c->publish_stream("orders", msg(std::format("m-{}", i), "x", std::to_string(i))));
  CHECK(rtest::eventually([&] { return count() == 400; }, 40s));
}

TEST("partition leaders/nodes stop under load: nothing lost or doubled, leadership is shared again") {
  Trio t(200);  // snapshots happen on the way
  auto c = t.client();
  REQUIRE_OK(c->admin(create("orders", 6, 6)));
  CHECK(spread(t, "orders", 6));
  std::atomic<bool> stop{false};
  std::vector<std::set<std::string>> acked(3);
  std::vector<std::thread> producers;
  for (int w = 0; w < 3; ++w)
    producers.emplace_back([&, w] {
      auto cc = t.client();
      for (int i = 0; !stop; ++i) {
        std::vector<Message> b;
        for (int k = 0; k < 8; ++k) b.push_back(msg(std::format("w{}-{}-{}", w, i, k), "x", std::to_string(i * 8 + k)));
        if (cc->publish_batch("orders", b))
          for (auto& m : b) acked[w].insert(m.msg_id);
      }
    });
  for (int n = 0; n < 3; ++n) {
    std::this_thread::sleep_for(500ms);
    t.stop(n);
    std::this_thread::sleep_for(1500ms);
    t.start(n);
    CHECK(rtest::eventually([&] {
      for (std::uint32_t p = 0; p < 6; ++p)
        if (leads(t, "orders", p) < 0) return false;
      return true;
    }, 20s));
    std::this_thread::sleep_for(500ms);
  }
  stop = true;
  for (auto& p : producers) p.join();
  CHECK(t.converged("orders"));
  auto seen = stored(t, 0, "orders");
  std::size_t n = 0;
  for (auto& s : acked)
    for (auto& id : s) {
      ++n;
      if (seen[id] != 1) CHECK_EQ(id + ":" + std::to_string(seen[id]), id + ":1");
    }
  CHECK(n > 200);
  for (auto& [id, k] : seen)
    if (k > 1) CHECK_EQ(id, "stored once");
  CHECK(spread(t, "orders", 6));
}

TEST("partition leaders/an empty node copies every partition; purge, new partitions and delete reach all") {
  Trio t(50);
  auto c = t.client();
  REQUIRE_OK(c->admin(create("orders", 3, 3)));
  CHECK(spread(t, "orders", 3));
  for (int i = 0; i < 400; ++i) REQUIRE_OK(c->publish_stream("orders", msg(std::format("m-{}", i), std::string(100, 'x'), std::to_string(i))));
  int f = (t.leader("orders") + 1) % 3;
  t.stop(f);
  std::filesystem::remove_all(t.dirs[f].path);
  std::filesystem::create_directories(t.dirs[f].path);
  REQUIRE_OK(c->admin({{"op", "stream.update"}, {"config", json::object{{"name", "orders"}, {"partitions", 7}}}}));
  for (int i = 400; i < 700; ++i) REQUIRE_OK(c->publish_stream("orders", msg(std::format("m-{}", i), "y", std::to_string(i))));
  t.start(f);
  CHECK(rtest::eventually([&] { return t.stream(f, "orders") && t.stream(f, "orders")->partition_count() == 7; }, 20s));
  CHECK(t.converged("orders"));
  t.stop(f);
  t.start(f);
  CHECK(t.converged("orders"));
  CHECK_EQ(stored(t, f, "orders").size(), 700u);
  CHECK(spread(t, "orders", 3));
  REQUIRE_OK(c->admin({{"op", "stream.purge"}, {"name", "orders"}}));
  for (int i = 0; i < 3; ++i)
    CHECK(rtest::eventually([&] {
      auto s = t.stream(i, "orders");
      for (std::uint32_t p = 0; p < 7; ++p)
        if (s->start_offset(p) != s->end_offset(p)) return false;
      return true;
    }));
  REQUIRE_OK(c->publish_stream("orders", msg("after", "x")));
  REQUIRE_OK(c->admin({{"op", "stream.delete"}, {"name", "orders"}}));
  for (int i = 0; i < 3; ++i) CHECK(rtest::eventually([&] { return !t.stream(i, "orders"); }));
  REQUIRE_OK(c->admin(create("orders", 3, 3)));
  REQUIRE_OK(c->publish_stream("orders", msg("fresh", "x")));
}
