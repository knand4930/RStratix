// Broker::publish_txn across replicated streams and queues: three complete nodes in one
// process.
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
void resources(client::ClusterClient& c) {
  REQUIRE_OK(c.admin({{"op", "stream.create"}, {"config", json::object{{"name", "a"}, {"partitions", 3}, {"replicas", 3}, {"leaders", 3}}}}));
  REQUIRE_OK(c.admin({{"op", "stream.create"}, {"config", json::object{{"name", "b"}, {"replicas", 3}}}}));
  REQUIRE_OK(c.admin({{"op", "queue.create"}, {"config", json::object{{"name", "q"}, {"replicas", 3}, {"dedup_window_ms", 600'000}, {"max_length", 100'000}}}}));
}
std::vector<client::Client::TxnItem> txn(const std::string& id) {
  return {{false, "a", -1, msg(id, "1", id)}, {false, "a", -1, msg(id + "x", "2", id + "x")}, {false, "b", -1, msg(id, "3")}, {true, "q", -1, msg(id, "4")}};
}
std::map<std::string, int> stored(Trio& t, int node, const std::string& name) {
  std::map<std::string, int> seen;
  auto s = t.stream(node, name);
  for (std::uint32_t p = 0; p < s->partition_count(); ++p)
    for (auto& m : REQUIRE_OK(s->fetch(p, 0, 1'000'000, 1 << 30))) ++seen[m.msg_id];
  return seen;
}
std::map<std::string, int> jobs(Trio& t, int node) {
  std::map<std::string, int> seen;
  for (auto& m : t.rt[node]->broker().queue("q")->export_state().second) ++seen[m.msg_id];
  return seen;
}

}  // namespace

TEST("cluster transactions/streams and queues, through any node: all with their offsets, or none") {
  Trio t;
  auto c = t.client();
  resources(*c);
  Result<std::vector<client::Client::TxnAck>> first = err(Errc::unavailable, "");
  CHECK(rtest::eventually([&] { return (first = c->publish_txn(txn("first"))).has_value(); }));  // every node has to hear of them first
  auto acks = REQUIRE_OK(std::move(first));
  CHECK_EQ(acks.size(), 4u);
  for (int n = 0; n < 3; ++n) {
    auto d = t.direct(n);
    for (int i = 0; i < 20; ++i) {
      auto id = std::format("{}-{}", n, i);
      auto r = d->publish_txn(txn(id));
      if (!r) r = d->publish_txn(txn(id));  // this node may not have heard of the coordinator yet
      auto got = REQUIRE_OK(r);
      for (auto& a : got) CHECK(!a.duplicate);
      auto s = t.stream(n, "a");
      CHECK(rtest::eventually([&] {
        auto m = s->fetch(got[0].partition, got[0].offset, 1, 1 << 20);
        return m && !m->empty() && m->front().msg_id == id;
      }));
    }
  }
  auto again = REQUIRE_OK(c->publish_txn(txn("1-7")));
  for (auto& a : again) CHECK(a.duplicate);
  // refused as a whole
  CHECK(!c->publish_txn({{false, "a", -1, msg("n1", "x")}, {true, "nobody", -1, msg("n1", "x")}}));
  CHECK(!c->publish_txn({{false, "a", 9, msg("n2", "x")}, {false, "b", -1, msg("n2", "x")}}));
  REQUIRE_OK(t.direct(0)->admin({{"op", "stream.create"}, {"config", json::object{{"name", "here"}}}}));
  auto mixed = t.direct(0)->publish_txn({{false, "a", -1, msg("n3", "x")}, {false, "here", -1, msg("n3", "x")}});
  CHECK(!mixed && mixed.error().message.find("not both") != std::string::npos);
  CHECK(!t.direct(0)->publish_stream("__transactions", msg("x", "forged")));
  CHECK(t.converged("a"));
  CHECK(t.converged("b"));
  CHECK_EQ(stored(t, 0, "a").size(), 122u);
  CHECK_EQ(stored(t, 0, "b").size(), 61u);
  for (int n = 0; n < 3; ++n) CHECK(rtest::eventually([&] { return jobs(t, n).size() == 61; }));
  CHECK(rtest::eventually([&] {  // the log is cut behind what has been stored
    auto s = t.stream(t.leader("__transactions"), "__transactions");
    return s->start_offset(0) == s->end_offset(0) && s->end_offset(0) >= 61;
  }, 10s));
}

TEST("cluster transactions/a full queue refuses the whole transaction") {
  Trio t;
  auto c = t.client();
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", json::object{{"name", "b"}, {"replicas", 3}}}}));
  REQUIRE_OK(c->admin({{"op", "queue.create"}, {"config", json::object{{"name", "q"}, {"replicas", 3}, {"max_length", 2}}}}));
  for (int i = 0; i < 2; ++i) REQUIRE_OK(c->publish_txn({{false, "b", -1, msg(std::to_string(i), "x")}, {true, "q", -1, msg({}, "x")}}));
  CHECK(rtest::eventually([&] {
    for (int n = 0; n < 3; ++n)
      if (t.rt[n]->broker().queue("q")->depth() != 2) return false;
    return true;
  }));
  CHECK(!c->publish_txn({{false, "b", -1, msg("2", "x")}, {true, "q", -1, msg({}, "x")}}));
  CHECK(t.converged("b"));
  CHECK_EQ(stored(t, 0, "b").size(), 2u);
}

TEST("cluster transactions/nodes stop under load: every transaction everywhere once, or nowhere") {
  Trio t(100);  // snapshots happen on the way
  auto c = t.client();
  resources(*c);
  CHECK(rtest::eventually([&] { return c->publish_txn(txn("first")).has_value(); }));  // every node has to hear of them first
  std::atomic<bool> stop{false};
  std::vector<std::set<std::string>> acked(4);
  std::vector<std::thread> producers;
  for (int w = 0; w < 4; ++w)
    producers.emplace_back([&, w] {
      auto cc = t.client();
      for (int i = 0; !stop; ++i) {
        auto id = std::format("w{}-{}", w, i);
        if (cc->publish_txn(txn(id))) acked[w].insert(id);
      }
    });
  for (int round = 0; round < 4; ++round) {
    std::this_thread::sleep_for(700ms);
    int n = round % 2 ? t.leader("a") : t.leader("__transactions");
    t.stop(n);
    std::this_thread::sleep_for(1500ms);
    t.start(n);
    std::this_thread::sleep_for(700ms);
  }
  stop = true;
  for (auto& p : producers) p.join();
  CHECK(rtest::eventually([&] {
    auto l = t.leader("__transactions");
    auto s = l < 0 ? nullptr : t.stream(l, "__transactions");
    return s && s->start_offset(0) == s->end_offset(0);
  }, 30s));
  CHECK(t.converged("a"));
  CHECK(t.converged("b"));
  auto a = stored(t, 0, "a"), b = stored(t, 0, "b");
  std::size_t total = 0;
  for (auto& s : acked)
    for (auto& id : s) {
      ++total;
      if (!b.contains(id)) CHECK_EQ(id, "stored");
    }
  CHECK(total > 100);
  CHECK_EQ(a.size(), 2 * b.size());
  for (auto& [id, k] : b)
    if (k != 1 || a[id] != 1 || a[id + "x"] != 1) CHECK_EQ(id, "stored once at each destination");
  for (int n = 0; n < 3; ++n) {
    CHECK(rtest::eventually([&] { return jobs(t, n).size() == b.size(); }));
    for (auto& [id, k] : jobs(t, n))
      if (k != 1 || !b.contains(id)) CHECK_EQ(id, "one job per transaction");
  }
}

// A dead letter leaves its queue only when the dead-letter queue has it, and a copy that does
// not lead decides nothing.
TEST("cluster dead letters/rejected, expired and routed jobs reach a replicated dead-letter queue") {
  Trio t;
  auto c = t.client();
  auto create = [&](json::object cfg) {
    cfg["replicas"] = 3;
    REQUIRE_OK(c->admin({{"op", "queue.create"}, {"config", std::move(cfg)}}));
  };
  create({{"name", "q"}});  // the dead letters: jobs() reads it
  create({{"name", "work"}, {"dead_letter_queue", "q"}, {"max_deliveries", 1}});
  create({{"name", "timed"}, {"dead_letter_queue", "q"}, {"message_ttl_ms", 300}});
  create({{"name", "routed"}, {"dead_letter_exchange", "dlx"}, {"dead_letter_routing_key", "k"}});
  for (int i = 0; i < 3; ++i) {
    CHECK(rtest::eventually([&] { return t.rt[i]->broker().queue("routed") != nullptr; }));
    auto d = t.direct(i);  // exchanges belong to a node
    REQUIRE_OK(d->admin({{"op", "exchange.declare"}, {"config", {{"name", "dlx"}, {"type", "direct"}}}}));
    REQUIRE_OK(d->admin({{"op", "bind"}, {"exchange", "dlx"}, {"binding", {{"destination", "q"}, {"key", "k"}}}}));
  }
  constexpr int kEach = 40;
  std::set<std::string> want;
  auto fill = [&](const std::string& queue, int round) {
    for (int i = 0; i < kEach; ++i) {
      auto id = std::format("{}-{}-{}", queue, round, i);
      REQUIRE_OK(c->publish_queue(queue, msg(id, "x")));
      want.insert(id);
    }
  };
  auto refuse = [&](const std::string& queue) {  // on the leader, by hand
    CHECK(rtest::eventually([&] {
      for (int i = 0; i < 3; ++i) {
        if (!t.rt[i]) continue;
        auto d = t.direct(i);
        if (auto got = d->get(queue, 100))
          for (auto& g : *got) (void)d->nack(queue, g.tag, false);
      }
      for (int i = 0; i < 3; ++i)
        if (t.rt[i] && t.rt[i]->broker().queue(queue)->export_state().second.size()) return false;
      return true;
    }, 20s));
  };
  auto all_there = [&] {
    for (int i = 0; i < 3; ++i) {
      if (!t.rt[i]) continue;
      CHECK(rtest::eventually([&] { return jobs(t, i).size() >= want.size(); }, 20s));
      auto have = jobs(t, i);
      CHECK_EQ(have.size(), want.size());
      for (auto& [id, n] : have)
        if (n != 1 || !want.contains(id)) CHECK_EQ(id, "one dead letter per job");
      for (auto name : {"work", "timed", "routed"})
        CHECK(rtest::eventually([&] { return t.rt[i]->broker().queue(name)->export_state().second.empty(); }, 20s));
    }
  };
  for (auto q : {"work", "timed", "routed"}) fill(q, 0);
  refuse("work");
  refuse("routed");
  all_there();
  // one node stops while jobs expire: the leader of either queue may have been there
  for (int n = 0; n < 3; ++n) {
    fill("timed", n + 1);
    t.stop(n);
    all_there();
    t.start(n);
    all_there();
  }
}

TEST("cluster/a node that stopped has no file of its data directory open") {
  auto open_files = [] {
    std::multiset<std::string> out;
    std::error_code ec;
    for (auto& e : std::filesystem::directory_iterator("/proc/self/fd"))
      if (auto f = std::filesystem::read_symlink(e.path(), ec).string(); f.contains("rstratix-test-") && !f.contains("/logs/")) out.insert(f);  // the log is the process's
    return out;
  };
  auto before = open_files();
  {
    Trio t;
    CHECK(open_files().size() > before.size());
  }
  std::string left;
  for (auto& f : open_files())
    if (!before.contains(f)) left += f + "; ";
  CHECK_EQ(left, "");
}
