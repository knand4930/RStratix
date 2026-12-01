#include "rstratix/broker/consumer_group.hpp"
#include "rstratix/common/clock.hpp"
#include <set>

#include "test.hpp"

using namespace rstratix;

namespace {
GroupJoin join(std::string member = {}, std::string assignor = "range") {
  GroupJoin j;
  j.group = "g";
  j.member_id = std::move(member);
  j.client_id = "c";
  j.streams = {"orders"};
  j.assignor = std::move(assignor);
  j.session_timeout_ms = 100;
  return j;
}
GroupCoordinator make(rtest::TempDir& d, std::unique_ptr<storage::MetaStore>& meta) {
  meta = std::make_unique<storage::MetaStore>(d.path / "meta");
  meta->load();
  return GroupCoordinator([](const std::string& s) -> std::optional<std::uint32_t> {
    if (s == "orders") return 6;
    return std::nullopt;
  }, meta.get());
}
}  // namespace

TEST("groups/assignors") {
  register_builtin_strategies();
  std::vector<GroupMemberInfo> m{{"a", {}}, {"b", {}}, {"c", {}}, {"d", {}}};
  std::vector<TopicPartition> all;
  for (std::uint32_t p = 0; p < 6; ++p) all.push_back({"s", p});
  for (auto name : {"range", "round_robin", "sticky"}) {
    auto a = Assignors::instance().create(name)->assign(m, all);
    std::size_t total = 0, mx = 0, mn = 99;
    std::set<TopicPartition> seen;
    for (auto& [_, v] : a) {
      total += v.size();
      mx = std::max(mx, v.size());
      mn = std::min(mn, v.size());
      for (auto& tp : v) CHECK(seen.insert(tp).second);  // no partition twice
    }
    CHECK_EQ(total, 6u);
    CHECK(mx - mn <= 1);  // balanced
  }
  auto fo = Assignors::instance().create("failover")->assign(m, all);
  CHECK_EQ(fo["a"].size(), 6u);
  CHECK(fo["b"].empty());
  // sticky keeps prior ownership when a member joins
  std::vector<GroupMemberInfo> prev{{"a", {{"s", 0}, {"s", 1}, {"s", 2}}}, {"b", {{"s", 3}, {"s", 4}, {"s", 5}}}, {"c", {}}};
  auto st = Assignors::instance().create("sticky")->assign(prev, all);
  CHECK_EQ(st["a"].size(), 2u);
  CHECK(st["a"][0] == (TopicPartition{"s", 0}));
  CHECK_EQ(st["c"].size(), 2u);
}

TEST("groups/cooperative rebalance, ownership fencing, expiry") {
  rtest::TempDir d;
  std::unique_ptr<storage::MetaStore> meta;
  auto g = make(d, meta);
  auto a = REQUIRE_OK(g.join(join()));
  CHECK_EQ(a.assignment.size(), 6u);
  auto b = REQUIRE_OK(g.join(join()));
  CHECK(b.generation > a.generation);
  CHECK(b.assignment.empty());  // a still owns everything until it releases
  // a can still commit what it owns while unaware of the rebalance
  REQUIRE_OK(g.commit("g", "orders", 5, 50, a.generation, a.member_id));
  auto ha = REQUIRE_OK(g.heartbeat("g", a.member_id));  // a learns its new target, releases the rest
  CHECK_EQ(ha.assignment.size(), 3u);
  auto hb = REQUIRE_OK(g.heartbeat("g", b.member_id));
  CHECK_EQ(hb.assignment.size(), 3u);
  std::set<TopicPartition> all;
  for (auto& tp : ha.assignment) all.insert(tp);
  for (auto& tp : hb.assignment) all.insert(tp);
  CHECK_EQ(all.size(), 6u);
  // a no longer owns b's partitions: commits there are fenced
  CHECK(!g.commit("g", "orders", hb.assignment[0].partition, 5, ha.generation, a.member_id));
  REQUIRE_OK(g.commit("g", "orders", ha.assignment[0].partition, 10, ha.generation, a.member_id));
  CHECK_EQ(*g.committed("g", "orders", ha.assignment[0].partition), 10u);
  CHECK(!g.join([] { auto j = join(); j.streams = {"missing"}; return j; }()));
  // session expiry: b stops heart-beating
  std::this_thread::sleep_for(std::chrono::milliseconds(60));
  REQUIRE_OK(g.heartbeat("g", a.member_id));
  std::this_thread::sleep_for(std::chrono::milliseconds(60));
  g.expire(now_ms());
  auto after = REQUIRE_OK(g.heartbeat("g", a.member_id));
  CHECK_EQ(after.assignment.size(), 6u);
  CHECK(!g.heartbeat("g", b.member_id));
}

TEST("groups/exclusive subscription and offset persistence") {
  rtest::TempDir d;
  {
    std::unique_ptr<storage::MetaStore> meta;
    auto g = make(d, meta);
    auto j = join();
    j.exclusive = true;
    REQUIRE_OK(g.join(j));
    auto second = g.join(j);
    CHECK(!second);
    CHECK(second.error().code == Errc::conflict);
    REQUIRE_OK(g.commit("g", "orders", 2, 77));
  }
  auto meta = std::make_unique<storage::MetaStore>(d.path / "meta");
  GroupCoordinator g([](const std::string&) -> std::optional<std::uint32_t> { return 6; }, meta.get());
  for (auto& [k, v] : meta->load()) g.apply(k, v);
  CHECK_EQ(*g.committed("g", "orders", 2), 77u);
  CHECK_EQ(*g.min_committed("orders", 2), 77u);
}
