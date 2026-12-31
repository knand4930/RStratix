// Changing and emptying replicated queues: three complete nodes in one process.
#include <algorithm>
#include <atomic>
#include <functional>
#include <map>
#include <set>
#include <thread>

#include "rstratix/node/replication.hpp"
#include "rstratix/node/runtime.hpp"
#include "test.hpp"
#include "trio_fixture.hpp"

using namespace rstratix;
using namespace std::chrono_literals;
namespace json = boost::json;
using trio::Trio;

namespace {

Message msg(std::string payload) {
  Message m;
  m.payload = std::move(payload);
  return m;
}
json::object config(json::object more = {}) {
  json::object c{{"name", "q"}, {"replicas", 3}, {"ack_wait_ms", 60'000}};
  for (auto& [k, v] : more) c[k] = v;
  return c;
}
json::object request(const char* op, json::object more = {}) { return {{"op", op}, {"config", config(std::move(more))}}; }
std::shared_ptr<Queue> queue(Trio& t, int i) { return t.rt[i] ? t.rt[i]->broker().queue("q") : nullptr; }
std::multiset<std::string> jobs(Trio& t, int i) {
  std::multiset<std::string> out;
  if (auto q = queue(t, i))
    for (auto& m : q->export_state().second) out.insert(m.payload);
  return out;
}
bool all_hold(Trio& t, const std::multiset<std::string>& want) {
  return rtest::eventually([&] {
    for (int i = 0; i < 3; ++i)
      if (t.rt[i] && jobs(t, i) != want) return false;
    return true;
  }, 20s);
}
bool all_have_limit(Trio& t, std::uint64_t n) {
  return rtest::eventually([&] {
    for (int i = 0; i < 3; ++i)
      if (t.rt[i] && (!queue(t, i) || queue(t, i)->config().max_length != n)) return false;
    return true;
  }, 20s);
}
int leader(Trio& t) {
  int l = -1;
  CHECK(rtest::eventually([&] {
    for (int i = 0; i < 3; ++i) {
      if (!t.rt[i] || !queue(t, i)) continue;
      auto info = t.direct(i)->admin({{"op", "queue.info"}, {"name", "q"}});
      if (!info) continue;
      auto* r = info->as_object().if_contains("replication");  // not there while the queue is being opened
      if (r && r->at("role").as_string() == "leader") return l = i, true;
    }
    return false;
  }, 20s));
  return l;
}

}  // namespace

TEST("replicated queue/purge: every copy, jobs being worked on stay, also after a failover") {
  Trio t;
  auto c = t.client();
  REQUIRE_OK(c->admin(request("queue.create", {{"lazy", true}, {"memory_window", 20}})));
  for (int i = 0; i < 100; ++i) REQUIRE_OK(c->publish_queue("q", msg(std::to_string(i))));
  auto l = leader(t);
  auto worker = t.direct(l);
  auto held = REQUIRE_OK(worker->get("q", 3));
  CHECK_EQ(held.size(), 3u);
  std::multiset<std::string> stay;
  for (auto& d : held) stay.insert(d.msg.payload);
  auto r = REQUIRE_OK(c->admin({{"op", "queue.purge"}, {"name", "q"}}));
  CHECK_EQ(r.at("purged").to_number<int>(), 97);
  CHECK(all_hold(t, stay));
  REQUIRE_OK(c->publish_queue("q", msg("after")));
  REQUIRE_OK(worker->ack("q", held[0].tag, false, true));  // the worker did not lose its jobs
  stay.erase(held[0].msg.payload);
  stay.insert("after");
  CHECK(all_hold(t, stay));
  // a follower says who leads
  auto no = t.direct((l + 1) % 3)->admin({{"op", "queue.purge"}, {"name", "q"}});
  CHECK(!no && no.error().message.find("not_leader") != std::string::npos);
  // the next leader hands out what stayed, and nothing that was removed
  worker.reset();
  t.stop(l);
  std::multiset<std::string> got;
  auto next = t.direct(leader(t));
  CHECK(rtest::eventually([&] {
    if (auto ds = next->get("q", 10))
      for (auto& d : *ds) got.insert(d.msg.payload);
    return got.size() >= 3;
  }, 20s));
  CHECK(got == stay);
  t.start(l);
  CHECK(all_hold(t, stay));
}

TEST("replicated queue/purge under load: copies stay the same and no worker loses its job") {
  Trio t(200);  // snapshots in between
  auto c = t.client();
  REQUIRE_OK(c->admin(request("queue.create")));
  std::atomic<bool> stop{false};
  std::atomic<int> sent{0}, done{0}, lost{0};
  auto l = leader(t);
  std::vector<std::jthread> ts;
  for (int k = 0; k < 2; ++k)
    ts.emplace_back([&, k] {
      auto p = t.direct(l);
      for (int i = 0; !stop; ++i)
        if (p->publish_queue("q", msg(std::format("{}-{}", k, i)))) ++sent;
    });
  ts.emplace_back([&] {
    auto w = t.direct(l);
    while (!stop) {
      auto ds = w->get("q", 5);
      if (!ds) continue;
      for (auto& d : *ds) {
        if (auto r = w->ack("q", d.tag, false, true)) {
          ++done;
        } else {
          ++lost;
          std::printf("    not acknowledged: %s\n", r.error().message.c_str());
        }
      }
    }
  });
  std::size_t purged = 0;
  for (int i = 0; i < 30; ++i) {
    std::this_thread::sleep_for(20ms);
    purged += REQUIRE_OK(c->admin({{"op", "queue.purge"}, {"name", "q"}})).at("purged").to_number<std::size_t>();
  }
  stop = true;
  ts.clear();
  CHECK_EQ(lost.load(), 0);
  CHECK(done > 0);
  auto left = jobs(t, l);
  CHECK_EQ(static_cast<std::size_t>(sent.load()), purged + static_cast<std::size_t>(done.load()) + left.size());  // each job had one end
  CHECK(all_hold(t, left));
}

TEST("replicated queue/update: every copy, a node that was down, a restart, and refusals") {
  Trio t(5);  // the metadata log is compacted at once: the node that was down gets a snapshot
  auto c = t.client();
  REQUIRE_OK(c->admin(request("queue.create", {{"max_length", 100}})));
  for (int i = 0; i < 3; ++i) REQUIRE_OK(c->publish_queue("q", msg(std::to_string(i))));
  CHECK(all_have_limit(t, 100));
  REQUIRE_OK(c->admin(request("queue.update", {{"max_length", 3}})));
  CHECK(all_have_limit(t, 3));
  auto full = c->publish_queue("q", msg("x"));
  CHECK(!full && full.error().message.find("full") != std::string::npos);
  // what cannot change is refused, and nothing changes
  CHECK(!c->admin(request("queue.update", {{"max_length", 9}, {"max_priority", 5}})));
  CHECK(!c->admin(request("queue.update", {{"max_length", 9}, {"replicas", 1}})));
  CHECK(!c->admin(request("queue.update", {{"max_length", 9}, {"dispatch", "nonsense"}})));
  CHECK(all_have_limit(t, 3));
  auto down = (leader(t) + 1) % 3;
  t.stop(down);
  for (int i = 10; i < 30; ++i) REQUIRE_OK(c->admin(request("queue.update", {{"max_length", i}})));
  CHECK(rtest::eventually([&] { return c->publish_queue("q", msg("y")).has_value(); }));
  t.start(down);
  CHECK(all_have_limit(t, 29));
  for (int i = 0; i < 3; ++i) t.stop(i);
  for (int i = 0; i < 3; ++i) t.start(i);
  CHECK(all_have_limit(t, 29));
  // deleted and created again: the old settings do not come back
  CHECK(rtest::eventually([&] { return c->admin({{"op", "queue.delete"}, {"name", "q"}}).has_value(); }, 20s));
  REQUIRE_OK(c->admin(request("queue.create", {{"max_length", 7}})));
  CHECK(all_have_limit(t, 7));
}

TEST("replicated exchange/every target from every node, or none; local targets follow") {
  Trio t;
  auto c = t.client();
  REQUIRE_OK(c->admin(request("queue.create", {{"max_length", 1'000}})));
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "log"}, {"partitions", 2}, {"replicas", 3}}}}));
  for (int i = 0; i < 3; ++i) {
    CHECK(rtest::eventually([&] { return queue(t, i) && t.stream(i, "log") && t.stream(i, "log")->replicator(); }));
    auto d = t.direct(i);
    REQUIRE_OK(d->admin({{"op", "queue.create"}, {"config", {{"name", "here"}}}}));
    REQUIRE_OK(d->admin({{"op", "exchange.declare"}, {"config", {{"name", "ex"}, {"type", "topic"}}}}));
    REQUIRE_OK(d->admin({{"op", "exchange.declare"}, {"config", {{"name", "inner"}, {"type", "fanout"}}}}));
    REQUIRE_OK(d->admin({{"op", "bind"}, {"exchange", "ex"}, {"binding", {{"destination", "q"}, {"key", "order.#"}}}}));
    REQUIRE_OK(d->admin({{"op", "bind"}, {"exchange", "ex"}, {"binding", {{"kind", "exchange"}, {"destination", "inner"}, {"key", "order.new"}}}}));
    REQUIRE_OK(d->admin({{"op", "bind"}, {"exchange", "inner"}, {"binding", {{"kind", "stream"}, {"destination", "log"}}}}));
    REQUIRE_OK(d->admin({{"op", "bind"}, {"exchange", "inner"}, {"binding", {{"destination", "here"}}}}));
  }
  auto routed = [](std::string key, std::string payload) {
    auto m = msg(std::move(payload));
    m.subject = std::move(key);
    return m;
  };
  std::multiset<std::string> want, logged;
  for (int i = 0; i < 3; ++i) {
    auto d = t.direct(i);
    for (int k = 0; k < 20; ++k) {
      auto id = std::format("{}-{}", i, k);
      auto r = REQUIRE_OK(d->publish_exchange("ex", routed(k % 2 ? "order.new" : "order.old", id)));
      CHECK_EQ(r.queued.size(), k % 2 ? 2u : 1u);  // q, and the queue of this node
      CHECK_EQ(r.streams.size(), k % 2 ? 1u : 0u);
      want.insert(id);
      if (k % 2) logged.insert(id);
    }
    CHECK_EQ(t.rt[i]->broker().queue("here")->depth(), 10u);
    auto none = REQUIRE_OK(d->publish_exchange("ex", routed("other", "x")));  // nobody wants it
    CHECK(none.queued.empty() && none.streams.empty());
    REQUIRE_OK(d->publish_exchange("", routed("q", std::format("default-{}", i))));  // the default exchange
    want.insert(std::format("default-{}", i));
  }
  CHECK(all_hold(t, want));
  auto in_log = [&](int i) {
    std::multiset<std::string> out;
    for (std::uint32_t p = 0; p < 2; ++p)
      for (auto& m : REQUIRE_OK(t.stream(i, "log")->fetch(p, 0, 10'000, 64 << 20))) out.insert(m.payload);
    return out;
  };
  CHECK(rtest::eventually([&] { return in_log(0) == logged && in_log(1) == logged && in_log(2) == logged; }));

  // the queue is full: neither the stream nor the queue of this node gets the message
  REQUIRE_OK(c->admin(request("queue.update", {{"max_length", 1}})));
  CHECK(all_have_limit(t, 1));
  CHECK(!t.direct(0)->publish_exchange("ex", routed("order.new", "refused")));
  CHECK(all_hold(t, want));
  CHECK(in_log(0) == logged);
  CHECK_EQ(t.rt[0]->broker().queue("here")->depth(), 10u);
  REQUIRE_OK(c->admin(request("queue.update", {{"max_length", 100'000}})));
  CHECK(all_have_limit(t, 100'000));

  // each node stops once while messages go through another one: what was confirmed is there
  for (int down = 0; down < 3; ++down) {
    auto via = (down + 1) % 3;
    std::atomic<bool> stop{false};
    std::vector<std::string> confirmed;
    std::jthread sender([&] {
      auto d = t.direct(via);
      for (int k = 0; !stop; ++k) {
        auto id = std::format("s{}-{}", down, k);
        auto m = routed("order.new", id);
        m.msg_id = id;
        if (d->publish_exchange("ex", std::move(m))) confirmed.push_back(id);
      }
    });
    std::this_thread::sleep_for(200ms);
    t.stop(down);
    std::this_thread::sleep_for(1500ms);
    stop = true;
    sender.join();
    t.start(down);
    CHECK(!confirmed.empty());
    CHECK(rtest::eventually([&] {
      for (int i = 0; i < 3; ++i) {
        auto have = jobs(t, i), lg = in_log(i);
        for (auto& id : confirmed)
          if (have.count(id) != 1 || lg.count(id) != 1) return false;
      }
      return jobs(t, 0) == jobs(t, 1) && jobs(t, 1) == jobs(t, 2);
    }, 20s));
  }
}

TEST("replicated queue/rebalance: every node leads about as many, then nothing moves") {
  Trio t;
  auto c = t.client();
  constexpr int kQueues = 12;
  for (int i = 0; i < kQueues; ++i) REQUIRE_OK(c->admin({{"op", "queue.create"}, {"config", {{"name", std::format("b{}", i)}, {"replicas", 3}}}}));
  auto led = [&](bool streams = true) {  // by each node, as the first node sees it; the server has streams of its own
    std::map<std::uint64_t, int> n{{1, 0}, {2, 0}, {3, 0}};
    auto st = t.direct(0)->admin({{"op", "replication.status"}});
    if (!st) return n;
    for (auto& [_, g] : st->at("queues").as_object()) ++n[g.at("leader").to_number<std::uint64_t>()];
    if (streams)
      for (auto& [_, g] : st->at("streams").as_object()) ++n[g.at("leader").to_number<std::uint64_t>()];
    return n;
  };
  auto total = [&](int node) { return led(false)[static_cast<std::uint64_t>(node)]; };
  // one node leads all of them
  CHECK(rtest::eventually([&] {
    for (int i = 0; i < kQueues; ++i)
      for (int k = 0; k < 3; ++k) (void)t.direct(k)->admin({{"op", "replication.transfer"}, {"name", std::format("b{}", i)}, {"to", 1}});
    std::this_thread::sleep_for(200ms);
    return total(1) == kQueues;
  }, 20s));
  std::this_thread::sleep_for(4s);
  CHECK_EQ(total(1), kQueues);  // nothing moves unless it is asked for
  REQUIRE_OK(t.direct(1)->admin({{"op", "replicas.rebalance"}}));  // through any node
  auto even = [&] {
    auto n = led();
    return n[0] == 0 && std::max({n[1], n[2], n[3]}) - std::min({n[1], n[2], n[3]}) <= 1;
  };
  CHECK(rtest::eventually(even, 40s));
  auto settled = led();
  std::this_thread::sleep_for(5s);
  CHECK(led() == settled);
  for (int i = 0; i < kQueues; ++i) REQUIRE_OK(c->publish_queue(std::format("b{}", i), msg("still works")));
}

TEST("replicated exchange/alternate exchanges and two ways to one queue: each target once") {
  Trio t;
  auto c = t.client();
  REQUIRE_OK(c->admin(request("queue.create", {{"dedup_window_ms", 60'000}})));
  REQUIRE_OK(c->admin({{"op", "queue.create"}, {"config", {{"name", "work"}, {"replicas", 3}, {"max_deliveries", 1}, {"dead_letter_exchange", "twice"}}}}));
  for (int i = 0; i < 3; ++i) {
    CHECK(rtest::eventually([&] { return queue(t, i) && t.rt[i]->broker().queue("work"); }));
    auto d = t.direct(i);
    auto declare = [&](const char* name, const char* alternate = "") {
      REQUIRE_OK(d->admin({{"op", "exchange.declare"}, {"config", {{"name", name}, {"type", "fanout"}, {"alternate_exchange", alternate}}}}));
    };
    auto bind = [&](const char* from, const char* kind, const char* to) {
      REQUIRE_OK(d->admin({{"op", "bind"}, {"exchange", from}, {"binding", {{"kind", kind}, {"destination", to}}}}));
    };
    for (auto n : {"here", "spare"}) REQUIRE_OK(d->admin({{"op", "queue.create"}, {"config", {{"name", n}}}}));
    declare("fallback");  // a replicated queue and one of this node
    bind("fallback", "queue", "q");
    bind("fallback", "queue", "here");
    declare("empty", "fallback");  // nothing bound: everything takes the alternate
    declare("last");
    bind("last", "queue", "spare");
    declare("a", "last");  // leads somewhere, so its alternate gets nothing
    declare("b", "last");
    bind("a", "queue", "q");
    bind("b", "queue", "q");
    declare("twice");
    bind("twice", "exchange", "a");
    bind("twice", "exchange", "b");
    bind("twice", "queue", "here");
  }
  auto d = t.direct(0);
  auto here = [&] { return t.rt[0]->broker().queue("here")->depth(); };
  auto send = [&](const char* exchange, const char* id) {
    auto m = msg(id);
    m.msg_id = id;
    return REQUIRE_OK(d->publish_exchange(exchange, m));
  };
  CHECK_EQ(send("empty", "1").queued.size(), 2u);
  CHECK_EQ(here(), 1u);
  CHECK_EQ(send("twice", "2").queued.size(), 2u);
  CHECK_EQ(here(), 2u);
  CHECK(all_hold(t, {"1", "2"}));
  // the same for a dead letter: it arrives, once
  auto job = msg("3");
  job.msg_id = "3";
  REQUIRE_OK(c->publish_queue("work", job));
  CHECK(rtest::eventually([&] {
    for (int i = 0; i < 3; ++i)
      if (auto got = t.direct(i)->get("work", 1))
        for (auto& g : *got) (void)t.direct(i)->nack("work", g.tag, false);
    return t.rt[0]->broker().queue("work")->export_state().second.empty();
  }, 10s));
  CHECK(all_hold(t, {"1", "2", "3"}));
  for (int i = 0; i < 3; ++i) CHECK_EQ(t.rt[i]->broker().queue("spare")->depth(), 0u);
}

TEST("replicated exchange/one target: straight to its leader, in order, stored once while the leader moves") {
  Trio t;
  auto c = t.client();
  REQUIRE_OK(c->admin(request("queue.create")));
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "log"}, {"partitions", 1}, {"replicas", 3}}}}));
  for (int i = 0; i < 3; ++i) {
    CHECK(rtest::eventually([&] { return queue(t, i) && t.stream(i, "log") && t.stream(i, "log")->replicator(); }));
    auto d = t.direct(i);
    REQUIRE_OK(d->admin({{"op", "exchange.declare"}, {"config", {{"name", "ex"}, {"type", "topic"}}}}));
    REQUIRE_OK(d->admin({{"op", "bind"}, {"exchange", "ex"}, {"binding", {{"destination", "q"}, {"key", "#"}}}}));
    REQUIRE_OK(d->admin({{"op", "bind"}, {"exchange", "ex"}, {"binding", {{"kind", "stream"}, {"destination", "log"}, {"key", "both"}}}}));
  }
  std::string transactions(Replication::kTransactionsStream);
  auto l = leader(t);
  auto d = t.direct(l);
  std::multiset<std::string> want;
  auto send = [&](client::Client& to, std::string id) {
    auto m = msg(id);
    m.subject = "one";
    auto r = to.publish_exchange("ex", std::move(m));
    if (r) want.insert(std::move(id));
    return r;
  };
  for (int k = 0; k < 20; ++k) CHECK_EQ(REQUIRE_OK(send(*d, std::format("a{}", k))).queued.size(), 1u);
  CHECK(!t.stream(l, transactions));  // no transaction was needed
  REQUIRE_OK(send(*t.direct((l + 1) % 3), "from another node"));
  CHECK(all_hold(t, want));

  // without waiting for answers, every third to both targets: the queue keeps the order
  constexpr int kMany = 600;
  struct Answers {  // a late one still finds it
    std::vector<std::uint64_t> at = std::vector<std::uint64_t>(kMany, 0);
    std::atomic<int> n{0};
  };
  auto a = std::make_shared<Answers>();
  for (int k = 0; k < kMany; ++k) {
    auto m = msg(std::format("b{}", k));
    m.subject = k % 3 ? "one" : "both";
    want.insert(m.payload);
    CHECK(t.rt[l]->broker().publish_exchange_replicated("ex", m, [a, k](Result<PublishResult> r) {
      if (r && !r->queued.empty()) a->at[k] = r->queued.front().second;
      ++a->n;
    }));
  }
  CHECK(rtest::eventually([&] { return a->n == kMany; }, 30s));
  CHECK(std::ranges::adjacent_find(a->at, std::greater_equal<>{}) == a->at.end());
  CHECK(all_hold(t, want));

  // the leadership moves again and again: confirmed messages are there, none is there twice
  std::atomic<bool> stop{false};
  std::jthread mover([&] {
    for (int k = 1; !stop; ++k) {
      (void)c->admin({{"op", "replication.transfer"}, {"name", "q"}, {"to", (l + k) % 3 + 1}});
      std::this_thread::sleep_for(150ms);
    }
  });
  int unknown = 0;
  auto end = std::chrono::steady_clock::now() + 3s;
  for (int k = 0; std::chrono::steady_clock::now() < end; ++k)
    if (auto r = send(*d, std::format("c{}", k)); !r) ++unknown;
  stop = true;
  mover.join();
  CHECK(rtest::eventually([&] {
    auto x = jobs(t, 0);
    return x.size() >= want.size() && x == jobs(t, 1) && x == jobs(t, 2);
  }, 20s));
  auto have = jobs(t, 0);
  for (auto& id : have) CHECK_EQ(have.count(id), 1u);
  CHECK(std::ranges::includes(have, want));
  CHECK(have.size() <= want.size() + unknown);
}

TEST("replicated exchange/shared: declared once, the same on every node, after a snapshot, a restart and a failover") {
  Trio t(5);  // the metadata log is compacted at once: a node that was down gets a snapshot
  auto c = t.client();
  auto declare = [&](const char* name, json::object more = {}) {
    json::object x{{"name", name}, {"type", "topic"}, {"shared", true}};
    for (auto& [k, v] : more) x[k] = v;
    return c->admin({{"op", "exchange.declare"}, {"config", x}});
  };
  auto bind = [&](const char* op, const char* from, const char* kind, const char* to, const char* key = "#") {
    return c->admin({{"op", op}, {"exchange", from}, {"binding", {{"kind", kind}, {"destination", to}, {"key", key}}}});
  };
  auto bindings = [&](int i, const char* name) {
    auto x = t.rt[i] ? t.rt[i]->broker().exchange(name) : nullptr;
    return x && x->config().shared ? static_cast<int>(x->bindings().size()) : -1;
  };
  auto everywhere = [&](const char* name, int n) {
    return rtest::eventually([&] {
      for (int i = 0; i < 3; ++i)
        if (t.rt[i] && bindings(i, name) != n) return false;
      return true;
    }, 20s);
  };
  auto send = [&](int via, const char* key, std::string id) {
    auto m = msg(std::move(id));
    m.subject = key;
    return t.direct(via)->publish_exchange("orders", std::move(m));
  };
  REQUIRE_OK(c->admin(request("queue.create")));
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "log"}, {"partitions", 1}, {"replicas", 3}}}}));
  // node 2 has an exchange of that name already: it is set aside, not lost
  auto own = t.direct(1);
  REQUIRE_OK(own->admin({{"op", "queue.create"}, {"config", {{"name", "mine"}}}}));
  REQUIRE_OK(own->admin({{"op", "exchange.declare"}, {"config", {{"name", "spare"}, {"type", "fanout"}}}}));
  REQUIRE_OK(own->admin({{"op", "bind"}, {"exchange", "spare"}, {"binding", {{"destination", "mine"}}}}));

  REQUIRE_OK(declare("inner"));
  REQUIRE_OK(declare("orders", {{"alternate_exchange", "inner"}}));
  REQUIRE_OK(declare("orders", {{"alternate_exchange", "inner"}, {"shared", false}}));  // once more, as programs do
  CHECK(!declare("orders", {{"type", "fanout"}}));
  CHECK(!declare("x", {{"alternate_exchange", "nowhere"}}));
  CHECK(!declare("x", {{"auto_delete", true}}));
  REQUIRE_OK(bind("bind", "orders", "queue", "q", "order.#"));
  REQUIRE_OK(bind("bind", "orders", "queue", "q", "order.#"));
  REQUIRE_OK(bind("bind", "orders", "exchange", "inner", "order.new"));
  REQUIRE_OK(bind("bind", "inner", "stream", "log"));
  CHECK(!bind("bind", "orders", "queue", "mine"));  // only one node has it
  CHECK(!bind("bind", "orders", "queue", "nobody"));
  CHECK(!bind("unbind", "orders", "queue", "q", "other"));
  CHECK(everywhere("orders", 2));
  CHECK(everywhere("inner", 1));
  std::multiset<std::string> want;
  for (int i = 0; i < 3; ++i) {
    auto r = REQUIRE_OK(send(i, "order.new", std::format("n{}", i)));
    CHECK_EQ(r.queued.size(), 1u);
    CHECK_EQ(r.streams.size(), 1u);
    auto other = REQUIRE_OK(send(i, "bill", "z"));  // the alternate exchange
    CHECK_EQ(other.streams.size(), 1u);
    want.insert(std::format("n{}", i));
  }
  CHECK(all_hold(t, want));

  // changes while a node is down reach it with the snapshot
  t.stop(1);
  own.reset();
  CHECK(rtest::eventually([&] { return declare("spare").has_value(); }, 20s));
  REQUIRE_OK(bind("bind", "spare", "queue", "q"));
  REQUIRE_OK(bind("unbind", "orders", "exchange", "inner", "order.new"));
  for (int k = 0; k < 10; ++k) REQUIRE_OK(bind("bind", "orders", "queue", "q", std::format("k{}", k).c_str()));
  t.start(1);
  CHECK(everywhere("orders", 11));
  CHECK(everywhere("spare", 1));
  REQUIRE_OK(c->admin({{"op", "exchange.delete"}, {"name", "spare"}}));
  CHECK(rtest::eventually([&] {
    auto x = t.rt[1]->broker().exchange("spare");
    return x && !x->config().shared && x->bindings().size() == 1 && !t.rt[0]->broker().exchange("spare");
  }, 20s));

  // all nodes stop: the definitions are there again
  for (int i = 0; i < 3; ++i) t.stop(i);
  for (int i = 0; i < 3; ++i) t.start(i);
  CHECK(everywhere("orders", 11));
  CHECK(everywhere("inner", 1));
  CHECK(rtest::eventually([&] { return send(1, "order.old", "again").has_value(); }, 20s));

  // a deleted queue takes its bindings along, on every node
  c = t.client();
  CHECK(rtest::eventually([&] { return c->admin({{"op", "queue.delete"}, {"name", "q"}}).has_value(); }, 20s));
  CHECK(everywhere("orders", 0));
}

TEST("replicated queue/lag: a node that is back does not count as missing the whole log") {
  Trio t;
  auto c = t.client();
  REQUIRE_OK(c->admin(request("queue.create")));
  constexpr int kJobs = 4'000;
  {
    auto p = t.direct(leader(t));
    std::atomic<int> open{0}, bad{0};
    auto prod = p->queue_producer("q", 1, 64);  // an entry each
    for (int i = 0; i < kJobs; ++i) {
      ++open;
      prod->publish(msg(std::to_string(i)), [&](Result<std::uint64_t> r) {
        if (!r) ++bad;
        --open;
      });
    }
    CHECK(rtest::eventually([&] { return open == 0; }, 30s));
    CHECK_EQ(bad.load(), 0);
  }
  for (int round = 0; round < 4; ++round) {
    auto l = leader(t);
    t.stop(l);
    auto next = leader(t);
    std::atomic<bool> stop{false};
    std::uint64_t worst = 0;
    std::jthread watch([&] {
      while (!stop) worst = std::max(worst, t.rt[next]->http()->replication()->max_follower_lag());
    });
    t.start(l);
    std::this_thread::sleep_for(1500ms);
    stop = true;
    watch.join();
    CHECK(worst < 1'000);  // it missed a few entries
  }
}
