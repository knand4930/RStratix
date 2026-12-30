// Tenants and schemas shared by a cluster (definitions.share): three complete nodes in one process.
#include <atomic>
#include <filesystem>
#include <map>
#include <mutex>
#include <thread>

#include "rstratix/broker/schema.hpp"
#include "rstratix/broker/tenants.hpp"
#include "rstratix/node/runtime.hpp"
#include "test.hpp"
#include "trio_fixture.hpp"

using namespace rstratix;
using namespace std::chrono_literals;
namespace json = boost::json;
using trio::Trio;

namespace {
json::object tenant(const char* op, const char* name, std::uint64_t queues = 5) {
  return {{"op", op}, {"name", name}, {"quotas", {{"queues", queues}}}};
}
json::object schema(const std::string& subject, const std::string& field) {
  return {{"op", "schema.register"}, {"subject", subject}, {"schema", {{"type", "object"}, {"properties", {{field, {{"type", "string"}}}}}}}};
}
json::object all_of(Trio& t, int i) {
  auto& b = t.rt[i]->broker();
  return {{"tenants", b.tenants().definitions()}, {"schemas", b.schemas().definitions()}};
}
bool same(Trio& t) {
  return rtest::eventually([&] {
    std::optional<json::object> first;
    for (int i = 0; i < 3; ++i) {
      if (!t.rt[i]) continue;
      auto x = all_of(t, i);
      if (!first) first = x;
      else if (*first != x) return false;
    }
    return true;
  }, 20s);
}
json::object request_queue() { return {{"op", "queue.create"}, {"config", {{"name", "q"}, {"replicas", 3}}}}; }
bool share(client::ClusterClient& c) {
  return rtest::eventually([&] { return c.admin({{"op", "definitions.share"}}).has_value(); }, 20s);
}
// A new node changes nothing before it has heard from the cluster.
void in_touch(Trio& t) {
  for (int i = 0; i < 3; ++i)
    CHECK(rtest::eventually([&] {
      auto r = t.direct(i)->admin({{"op", "schema.delete"}, {"subject", "none"}});
      return r || r.error().code != Errc::unavailable;
    }, 20s));
}
}  // namespace

TEST("shared definitions/different ones are refused, equal and separate ones are put together") {
  Trio t;
  auto c = t.client();
  in_touch(t);
  std::vector<std::unique_ptr<client::Client>> d;
  for (int i = 0; i < 3; ++i) d.push_back(t.direct(i));
  // the same tenant on all nodes with one of them different; schemas that got the same id
  for (int i = 0; i < 3; ++i) REQUIRE_OK(d[i]->admin(tenant("tenant.create", "acme", i == 2 ? 9 : 5)));
  REQUIRE_OK(d[1]->admin(tenant("tenant.create", "only-here")));
  REQUIRE_OK(d[0]->admin(schema("orders", "a")));
  REQUIRE_OK(d[1]->admin(schema("bills", "b")));
  Result<json::value> r = err(Errc::unavailable, "");
  CHECK(rtest::eventually([&] {
    r = c->admin({{"op", "definitions.share"}});
    return !r && r.error().code == Errc::conflict;
  }, 20s));
  CHECK(r.error().message.find("acme") != std::string::npos);
  CHECK(r.error().message.find("schema id 1") != std::string::npos);
  for (int i = 0; i < 3; ++i) CHECK(!d[i]->admin({{"op", "definitions.info"}})->as_object().at("shared").as_bool());
  CHECK(t.rt[1]->broker().tenants().exists("only-here"));  // nothing was changed
  // made equal: accepted, and what only one node had reaches all
  REQUIRE_OK(d[2]->admin(tenant("tenant.update", "acme", 5)));
  REQUIRE_OK(d[1]->admin({{"op", "schema.delete"}, {"subject", "bills"}}));
  REQUIRE_OK(d[1]->admin({{"op", "schema.delete"}, {"subject", "bills"}, {"permanent", true}}));
  CHECK(share(*c));
  CHECK(same(t));
  for (int i = 0; i < 3; ++i) {
    CHECK(t.rt[i]->broker().tenants().exists("only-here"));
    CHECK_EQ(REQUIRE_OK(t.rt[i]->broker().schemas().by_id(1)).subject, "orders");
  }
}

TEST("shared definitions/force takes those of one node, and the others keep a copy of theirs") {
  Trio t;
  auto c = t.client();
  in_touch(t);
  for (int i = 0; i < 3; ++i) {
    REQUIRE_OK(t.direct(i)->admin(tenant("tenant.create", "acme", 1 + i)));
    REQUIRE_OK(t.direct(i)->admin(schema(std::format("s{}", i), "x")));
  }
  CHECK(rtest::eventually([&] { return c->admin({{"op", "definitions.share"}, {"force", true}}).has_value(); }, 20s));
  CHECK(same(t));
  int kept = 0;
  for (int i = 0; i < 3; ++i)
    for (auto& f : std::filesystem::recursive_directory_iterator(t.rt[i]->config().data_dir))
      if (f.path().filename() == "definitions-before-sharing.json") ++kept;
  CHECK_EQ(kept, 2);
  auto id = REQUIRE_OK(c->admin(schema("new", "y"))).at("id").to_number<std::uint64_t>();
  CHECK_EQ(id, 2u);  // above every id that any node had given out
}

TEST("shared definitions/1,000 schemas through all nodes: one id, one schema, also after a restart") {
  Trio t(50);
  auto c = t.client();
  CHECK(share(*c));
  std::mutex mu;
  std::map<std::uint64_t, std::string> got;
  std::atomic<int> failed{0}, twice{0};
  {
    std::vector<std::jthread> ts;
    for (int k = 0; k < 4; ++k)
      ts.emplace_back([&, k] {
        client::ClusterOptions o;
        o.endpoints = {t.client_addr(k % 3)};  // finds the leader from there
        auto x = client::ClusterClient::connect(o);
        if (!x) return void(++failed);
        for (int i = 0; i < 250; ++i) {
          auto subject = std::format("s{}-{}", k, i);
          auto r = (*x)->admin(schema(subject, "f"));
          if (!r) {
            ++failed;
            continue;
          }
          std::lock_guard lk(mu);
          auto [it, fresh] = got.emplace(r->as_object().at("id").to_number<std::uint64_t>(), subject);
          if (!fresh) ++twice;
        }
      });
  }
  CHECK_EQ(failed.load(), 0);
  CHECK_EQ(twice.load(), 0);
  CHECK_EQ(got.size(), 1000u);
  auto check = [&] {
    CHECK(same(t));
    for (int i = 0; i < 3; ++i)
      for (auto& [id, subject] : got) CHECK_EQ(REQUIRE_OK(t.rt[i]->broker().schemas().by_id(id)).subject, subject);
  };
  check();
  // a known schema is answered by every node, the leader or not
  for (int i = 0; i < 3; ++i) REQUIRE_OK(t.direct(i)->admin(schema("s0-0", "f")));
  // the policy holds for everybody; a request that makes no sense harms nobody
  auto breaking = schema("s0-0", "f");
  breaking["schema"] = json::object{{"type", "string"}};
  auto no = c->admin(breaking);
  CHECK(!no && no.error().code == Errc::conflict);
  CHECK(!c->admin({{"op", "schema.delete"}, {"subject", "s0-0"}, {"version", "nonsense"}}));
  for (int i = 0; i < 3; ++i) t.stop(i);
  for (int i = 0; i < 3; ++i) t.start(i);
  CHECK(rtest::eventually([&] {
    for (int i = 0; i < 3; ++i)
      if (t.rt[i]->broker().schemas().subjects().size() != 1000) return false;
    return true;
  }, 20s));
  check();
}

TEST("shared definitions/schemas registered on another node while sharing begins are not lost") {
  for (int round = 0; round < 5; ++round) {
    Trio t;
    auto c = t.client();
    REQUIRE_OK(c->admin(request_queue()));  // the metadata has a leader
    in_touch(t);
    std::map<std::string, std::uint64_t> got;
    std::atomic<bool> stop{false};
    std::jthread w([&] {
      auto d = t.direct(round % 3);
      for (int i = 0; !stop; ++i) {
        auto subject = std::format("s{}", i);
        if (auto r = d->admin(schema(subject, "f"))) got[subject] = r->as_object().at("id").to_number<std::uint64_t>();
      }
    });
    std::this_thread::sleep_for(50ms);
    CHECK(share(*c));
    std::this_thread::sleep_for(100ms);
    stop = true;
    w.join();
    CHECK(!got.empty());
    CHECK(same(t));
    for (auto& [subject, id] : got) CHECK_EQ(REQUIRE_OK(t.rt[0]->broker().schemas().by_id(id)).subject, subject);
  }
}

TEST("shared definitions/tenants: changes reach a node that was down, a purge removes what is replicated") {
  Trio t(5);
  auto c = t.client();
  CHECK(share(*c));
  REQUIRE_OK(c->admin(tenant("tenant.create", "acme")));
  CHECK(!c->admin(tenant("tenant.create", "acme")));
  CHECK(same(t));
  for (int i = 0; i < 3; ++i) CHECK(REQUIRE_OK(t.rt[i]->broker().tenants().confines("acme")));  // every node confines its logins
  REQUIRE_OK(c->admin({{"op", "queue.create"}, {"config", {{"name", "acme.jobs"}, {"replicas", 3}}}}));
  REQUIRE_OK(c->admin({{"op", "queue.create"}, {"config", {{"name", "other"}, {"replicas", 3}}}}));
  t.stop(2);
  CHECK(rtest::eventually([&] { return c->admin(tenant("tenant.update", "acme", 77)).has_value(); }, 20s));
  for (int i = 0; i < 10; ++i) REQUIRE_OK(c->admin(tenant("tenant.create", std::format("t{}", i).c_str())));
  t.start(2);
  CHECK(rtest::eventually([&] { return t.rt[2]->broker().tenants().names().size() == 11; }, 20s));
  CHECK(same(t));
  CHECK_EQ(t.rt[2]->broker().tenants().quotas("acme")->queues.hard, 77u);
  CHECK(rtest::eventually([&] { return t.rt[2]->broker().queue("acme.jobs") != nullptr; }, 20s));
  auto gone = REQUIRE_OK(c->admin({{"op", "tenant.delete"}, {"name", "acme"}, {"purge", true}}));
  CHECK_EQ(gone.at("purged_resources").to_number<int>(), 1);
  CHECK(same(t));
  CHECK(rtest::eventually([&] {
    for (int i = 0; i < 3; ++i)
      if (t.rt[i]->broker().queue("acme.jobs") || !t.rt[i]->broker().queue("other") || t.rt[i]->broker().tenants().exists("acme")) return false;
    return true;
  }, 20s));
  for (int i = 0; i < 3; ++i) CHECK(!t.rt[i]->broker().tenants().confines("acme"));  // its tokens do not become free
}

// The handler could hold the last reference to its own connection and wait for its own thread.
TEST("cluster client/closed while its handlers publish: every handler returns first") {
  Trio t(50);
  auto c = t.client();
  REQUIRE_OK(c->admin(request_queue()));
  REQUIRE_OK(c->admin({{"op", "queue.create"}, {"config", {{"name", "out"}, {"replicas", 3}}}}));
  CHECK(rtest::eventually([&] {  // a client may reach any node
    for (auto& r : t.rt)
      if (r && (!r->broker().queue("q") || !r->broker().queue("out"))) return false;
    return true;
  }, 20s));
  std::atomic<bool> stop{false};
  std::jthread feed([&](std::stop_token st) {  // also ends when a check fails, instead of hanging
    while (!stop && !st.stop_requested()) (void)c->publish_queue("q", Message{.payload = "x"});
  });
  std::atomic<int> handled{0};
  for (int round = 0; round < 40; ++round) {
    auto w = t.client();
    std::atomic<bool> gone{false};
    std::atomic<int> late{0};
    REQUIRE_OK(w->consume("q", 16, [&, p = w.get()](client::Delivery d, client::Client& on) {
      if (gone) ++late;
      if (p->publish_queue("out", Message{.payload = "y"})) (void)on.ack("q", d.tag);
      if (gone) ++late;
      ++handled;
    }));
    auto from = handled.load();
    CHECK(rtest::eventually([&] { return handled > from + round % 5; }, 10s));
    w->close();
    gone = true;
    w.reset();
    CHECK_EQ(late.load(), 0);
  }
  stop = true;
}
