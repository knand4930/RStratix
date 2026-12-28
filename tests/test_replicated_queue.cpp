// Changing and emptying replicated queues: three complete nodes in one process.
#include <atomic>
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
      if (info && info->at("replication").at("role").as_string() == "leader") return l = i, true;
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
      for (auto& d : *ds) w->ack("q", d.tag, false, true) ? ++done : ++lost;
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
