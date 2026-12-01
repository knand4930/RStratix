#include <map>
#include <set>

#include "rstratix/broker/exchange.hpp"
#include "test.hpp"

using namespace rstratix;

namespace {
Binding qb(std::string dest, std::string key = {}, Headers args = {}, bool all = true) {
  Binding b;
  b.kind = DestKind::queue;
  b.destination = std::move(dest);
  b.key = std::move(key);
  b.args = std::move(args);
  b.match_all = all;
  return b;
}
std::set<std::string> route(Exchange& e, std::string rk, Headers h = {}) {
  std::vector<Binding> out;
  e.route(rk, h, out);
  std::set<std::string> s;
  for (auto& b : out) s.insert(b.destination);
  return s;
}
}  // namespace

TEST("exchange/direct topic fanout") {
  Exchange direct({"d", ExchangeType::direct});
  REQUIRE_OK(direct.bind(qb("q1", "info")));
  REQUIRE_OK(direct.bind(qb("q2", "error")));
  CHECK(route(direct, "info") == std::set<std::string>{"q1"});
  CHECK(route(direct, "debug").empty());

  Exchange topic({"t", ExchangeType::topic});
  REQUIRE_OK(topic.bind(qb("eu", "orders.eu.*")));
  REQUIRE_OK(topic.bind(qb("all", "orders.#")));
  REQUIRE_OK(topic.bind(qb("nats", "orders.>")));
  CHECK((route(topic, "orders.eu.created") == std::set<std::string>{"eu", "all", "nats"}));
  CHECK((route(topic, "orders") == std::set<std::string>{"all"}));
  CHECK(!topic.bind(qb("bad", "a.>.b")));

  Exchange fan({"f", ExchangeType::fanout});
  REQUIRE_OK(fan.bind(qb("a")));
  REQUIRE_OK(fan.bind(qb("b")));
  REQUIRE_OK(fan.bind(qb("b")));  // idempotent
  CHECK_EQ(fan.bindings().size(), 2u);
  CHECK_EQ(route(fan, "anything").size(), 2u);
  CHECK(fan.unbind(qb("a")));
  CHECK_EQ(fan.remove_destination(DestKind::queue, "b"), 1u);
  CHECK(fan.empty());
}

TEST("exchange/headers all and any") {
  Exchange h({"h", ExchangeType::headers});
  REQUIRE_OK(h.bind(qb("all", "", {{"format", "pdf"}, {"type", "report"}}, true)));
  REQUIRE_OK(h.bind(qb("any", "", {{"format", "pdf"}, {"type", "log"}}, false)));
  REQUIRE_OK(h.bind(qb("present", "", {{"urgent", ""}}, true)));
  CHECK((route(h, "", {{"format", "pdf"}, {"type", "report"}}) == std::set<std::string>{"all", "any"}));
  CHECK((route(h, "", {{"type", "log"}}) == std::set<std::string>{"any"}));
  CHECK((route(h, "", {{"urgent", "yes"}}) == std::set<std::string>{"present"}));
}

TEST("exchange/consistent hash is stable and weighted") {
  Exchange c({"c", ExchangeType::consistent_hash});
  REQUIRE_OK(c.bind(qb("a", "1")));
  REQUIRE_OK(c.bind(qb("b", "3")));
  CHECK(!c.bind(qb("z", "0")));
  std::map<std::string, int> counts;
  for (int i = 0; i < 4000; ++i) {
    auto r = route(c, "key-" + std::to_string(i));
    CHECK_EQ(r.size(), 1u);
    counts[*r.begin()]++;
    CHECK(route(c, "key-" + std::to_string(i)) == r);  // deterministic
  }
  CHECK(counts["b"] > counts["a"] * 2);  // ~3x weight
}
