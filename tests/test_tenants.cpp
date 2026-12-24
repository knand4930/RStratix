// Multi-tenancy: namespace confinement, quotas (hard and soft), per-tenant fairness.
#include <fstream>
#include <thread>

#include "fixture.hpp"
#include "rstratix/broker/admin.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/net/http_client.hpp"

using namespace rstratix;
using namespace std::chrono_literals;
namespace json = boost::json;

namespace {
auth::Principal tenant_admin(std::string tenant) {
  auto p = auth::Principal::allow_all(tenant + "-admin");  // every permission ...
  p.tenant = std::move(tenant);                            // ... confined to the namespace
  p.confined = true;                                       // (registered tenant, set at login)
  return p;
}
}  // namespace

TEST("tenants/confinement: a tenant principal stays in its namespace whatever its roles grant") {
  auto a = tenant_admin("acme");
  CHECK(a.can_manage("acme.orders"));
  CHECK(a.can_consume("acme.orders"));
  CHECK(!a.can_manage("globex.orders"));
  CHECK(!a.can_consume("orders"));
  CHECK(!a.can_manage("acme"));        // the bare tenant name is not inside the namespace
  CHECK(!a.can_manage("acmex.orders"));  // prefix must end at the dot
  CHECK(a.can_publish("acme.events.eu"));
  CHECK(!a.can_publish("events.eu"));
  CHECK(!a.can_subscribe(">"));
  CHECK(!a.can_subscribe("_INBOX.>"));    // would expose every tenant's replies
  CHECK(!a.can_subscribe("_INBOX.*"));
  CHECK(a.can_subscribe("_INBOX.k3j4.>"));  // its own reply inbox
  CHECK(a.can_publish("_INBOX.k3j4.7"));    // answering a request
  CHECK(!a.is_admin());
  CHECK(!a.has(auth::cap::config_write));
  CHECK(!a.has(auth::cap::messaging_read));
}

TEST("tenants/admin: lifecycle, resource quotas, listings, cross-tenant refusal, purge") {
  rtest::TempDir d;
  Config c;
  c.data_dir = d.str();
  c.fsync = FsyncPolicy::never;
  Broker b(c);
  auto root = auth::Principal::allow_all("root");
  auto acme = tenant_admin("acme"), globex = tenant_admin("globex");
  auto call = [&](const auth::Principal& who, json::object req) { return admin_call(b, who, req); };
  CHECK(!call(acme, {{"op", "tenant.create"}, {"name", "evil"}}));  // tenants cannot create tenants
  REQUIRE_OK(call(root, {{"op", "tenant.create"}, {"name", "acme"}, {"quotas", {{"queues", {{"soft", 1}, {"hard", 2}}}, {"streams", 1}}}}));
  REQUIRE_OK(call(root, {{"op", "tenant.create"}, {"name", "globex"}}));
  CHECK(!call(root, {{"op", "tenant.create"}, {"name", "Bad Name"}}));
  REQUIRE_OK(call(acme, {{"op", "queue.create"}, {"config", {{"name", "acme.q1"}}}}));
  REQUIRE_OK(call(acme, {{"op", "queue.create"}, {"config", {{"name", "acme.q2"}}}}));
  auto third = call(acme, {{"op", "queue.create"}, {"config", {{"name", "acme.q3"}}}});
  CHECK(!third && third.error().code == Errc::limit_exceeded);
  // the quota counts the namespace, whoever creates in it
  CHECK(!call(root, {{"op", "queue.create"}, {"config", {{"name", "acme.q3"}}}}));
  REQUIRE_OK(call(acme, {{"op", "stream.create"}, {"config", {{"name", "acme.s1"}}}}));
  CHECK(!call(acme, {{"op", "stream.create"}, {"config", {{"name", "acme.s2"}}}}));
  // another tenant's resources: not visible, not reachable
  REQUIRE_OK(call(globex, {{"op", "queue.create"}, {"config", {{"name", "globex.jobs"}}}}));
  CHECK(!call(acme, {{"op", "queue.create"}, {"config", {{"name", "globex.x"}}}}));
  CHECK(!call(acme, {{"op", "queue.info"}, {"name", "globex.jobs"}}));
  CHECK(!call(acme, {{"op", "queue.delete"}, {"name", "globex.jobs"}}));
  CHECK(!call(acme, {{"op", "queue.purge"}, {"name", "globex.jobs"}}));
  auto list = REQUIRE_OK(call(acme, {{"op", "queue.list"}}));
  for (auto& q : list.as_array()) CHECK(jsonu::str(q.as_object().at("config").as_object(), "name").starts_with("acme."));
  CHECK(!call(acme, {{"op", "config.get"}}));
  CHECK(!call(acme, {{"op", "tenant.info"}, {"name", "globex"}}));
  REQUIRE_OK(call(acme, {{"op", "tenant.info"}, {"name", "acme"}}));  // its own
  b.refresh_tenant_usage();
  auto info = REQUIRE_OK(call(root, {{"op", "tenant.info"}, {"name", "acme"}}));
  CHECK_EQ(info.as_object().at("usage").as_object().at("queues").to_number<std::uint64_t>(), 2u);
  CHECK(info.as_object().at("usage").as_object().at("soft_exceeded").to_number<std::uint64_t>() >= 1u);
  // deletion with purge removes the namespace's resources, not the others'
  auto del = REQUIRE_OK(call(root, {{"op", "tenant.delete"}, {"name", "acme"}, {"purge", true}}));
  CHECK_EQ(del.as_object().at("purged_resources").to_number<std::uint64_t>(), 3u);
  CHECK(!b.queue("acme.q1") && !b.stream("acme.s1"));
  CHECK(b.queue("globex.jobs") != nullptr);
  b.stop();
}

TEST("tenants/network: connection and message-size quotas, storage limit, rate fairness between tenants") {
  rtest::TempDir pw;
  auto authfile = pw.path / "auth.json";
  {
    auto h = auth::hash_secret("pw", 1000);
    std::ofstream f(authfile);
    f << R"({"roles":{"all":{"publish":[">"],"subscribe":[">"],"consume":["*"],"manage":["*"]}},"users":[)"
      << R"({"name":"acme-app","password":")" << h << R"(","roles":["all"],"tenant":"acme"},)"
      << R"({"name":"globex-app","password":")" << h << R"(","roles":["all"],"tenant":"globex"},)"
      << R"({"name":"root","password":")" << h << R"(","roles":["all"],"permissions":{"admin":true}}]})";
  }
  TestServer s([&](Config& c) { c.auth_file = authfile.string(); });
  auto login = [&](const char* user) {
    client::Options o;
    o.user = user;
    o.password = "pw";
    o.port = s.tcp_port();
    return client::Client::connect(o);
  };
  auto root = REQUIRE_OK(login("root"));
  REQUIRE_OK(root->admin({{"op", "tenant.create"}, {"name", "acme"},
                          {"quotas", {{"connections", 2}, {"message_bytes", 100}, {"storage_bytes", 10000}, {"publish_rate", 100}, {"publish_burst", 100}}}}));
  REQUIRE_OK(root->admin({{"op", "tenant.create"}, {"name", "globex"}}));
  auto a1 = REQUIRE_OK(login("acme-app"));
  auto a2 = REQUIRE_OK(login("acme-app"));
  auto a3 = login("acme-app");
  CHECK(!a3.has_value());  // third connection over the hard limit
  CHECK(!a3 && a3.error().message.find("connections quota") != std::string::npos);
  auto g = REQUIRE_OK(login("globex-app"));
  REQUIRE_OK(a1->admin({{"op", "queue.create"}, {"config", {{"name", "acme.jobs"}}}}));
  REQUIRE_OK(g->admin({{"op", "queue.create"}, {"config", {{"name", "globex.jobs"}}}}));
  // cross-tenant data access over the wire
  CHECK(!a1->get("globex.jobs", 1).has_value());
  Message small, big;
  small.payload = std::string(50, 'x');
  big.payload = std::string(200, 'x');
  CHECK(!a1->publish_queue("acme.jobs", big).has_value());  // message_bytes
  CHECK(!a1->publish_queue("globex.jobs", small).has_value());
  // fairness: acme is limited to 100 msg/s, far below what even a sanitizer build on
  // a busy machine reaches, and globex is not slowed by it
  std::atomic<bool> acme_done{false};
  std::chrono::steady_clock::time_point acme_end;
  auto start = std::chrono::steady_clock::now();
  std::thread acme_load([&] {
    for (int i = 0; i < 300; ++i) (void)a1->publish_queue("acme.jobs", small);
    acme_end = std::chrono::steady_clock::now();
    acme_done = true;
  });
  auto gstart = std::chrono::steady_clock::now();
  for (int i = 0; i < 300; ++i) REQUIRE_OK(g->publish_queue("globex.jobs", small));
  auto globex_s = std::chrono::duration<double>(std::chrono::steady_clock::now() - gstart).count();
  acme_load.join();
  auto acme_s = std::chrono::duration<double>(acme_end - start).count();
  CHECK(acme_s >= 1.8);         // 300 at 100/s with a burst of 100
  CHECK(globex_s < acme_s / 2);  // the other tenant ran at full speed meanwhile
  // storage: once usage is refreshed, publishes beyond 10 kB are refused
  s.broker->refresh_tenant_usage();
  auto over = a1->publish_queue("acme.jobs", small);
  CHECK(!over.has_value() && over.error().message.find("storage_bytes") != std::string::npos);
  REQUIRE_OK(g->publish_queue("globex.jobs", small));  // unaffected
  // a closed connection frees its slot
  a2.reset();
  CHECK(rtest::eventually([&] { return login("acme-app").has_value(); }, 5s));
}

TEST("tenants/rate meter: the total never passes rate x time + burst, whoever charges it") {
  rstratix::RateMeter m;
  CHECK_EQ(m.available(), ~std::uint64_t{0});  // unlimited until configured
  CHECK(m.take());
  m.configure(1000, 100);
  CHECK_EQ(m.available(), std::uint64_t{100});
  CHECK_EQ(m.charge(100), std::uint64_t{0});
  CHECK(m.charge(500) > 400'000);  // half a second of debt
  CHECK(!m.take());
  CHECK(m.debt_us() > 400'000);
  m.configure(5000, 500);
  rstratix::RateMeter n;
  n.configure(5000, 500);
  std::atomic<int> got{0};
  auto start = std::chrono::steady_clock::now();
  std::vector<std::thread> ts;
  for (int i = 0; i < 4; ++i)
    ts.emplace_back([&] {
      while (std::chrono::steady_clock::now() - start < 400ms)
        if (n.take()) ++got;
        else std::this_thread::sleep_for(1ms);
    });
  for (auto& t : ts) t.join();
  auto s = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
  CHECK(got <= static_cast<int>(500 + 5000 * s) + 1);
  CHECK(got >= 500 + 1000);  // 2,500 on an idle machine
}

TEST("tenants/delivery rate and memory: queues, streams and pulls of a tenant share them; others do not") {
  rtest::TempDir pw;
  auto authfile = pw.path / "auth.json";
  {
    auto h = auth::hash_secret("pw", 1000);
    std::ofstream f(authfile);
    f << R"({"roles":{"all":{"publish":[">"],"subscribe":[">"],"consume":["*"],"manage":["*"]}},"users":[)"
      << R"({"name":"acme-app","password":")" << h << R"(","roles":["all"],"tenant":"acme"},)"
      << R"({"name":"root","password":")" << h << R"(","roles":["all"],"permissions":{"admin":true}}]})";
  }
  TestServer s([&](Config& c) { c.auth_file = authfile.string(); });
  auto login = [&](const char* user) {
    client::Options o;
    o.user = user;
    o.password = "pw";
    o.port = s.tcp_port();
    return client::Client::connect(o);
  };
  auto root = REQUIRE_OK(login("root"));
  auto quotas = [&](boost::json::object q) { return root->admin({{"op", "tenant.update"}, {"name", "acme"}, {"quotas", std::move(q)}}); };
  REQUIRE_OK(root->admin({{"op", "tenant.create"}, {"name", "acme"}}));
  auto a = REQUIRE_OK(login("acme-app"));
  for (auto q : {"acme.one", "acme.two", "other"}) REQUIRE_OK(root->admin({{"op", "queue.create"}, {"config", {{"name", q}}}}));
  REQUIRE_OK(root->admin({{"op", "stream.create"}, {"config", {{"name", "acme.log"}, {"partitions", 1}}}}));
  auto fill = [&](const char* q, int n) {
    std::vector<Message> ms(static_cast<std::size_t>(n));
    for (auto& m : ms) m.payload = std::string(100, 'x');
    for (auto& r : REQUIRE_OK(root->publish_queue_batch(q, ms))) CHECK(r.has_value());
  };
  for (auto q : {"acme.one", "acme.two", "other"}) fill(q, 1000);
  for (int i = 0; i < 300; ++i) REQUIRE_OK(root->publish_stream("acme.log", Message{}));

  // 500/s with a burst of 100: two queues with a consumer each together get no more.
  REQUIRE_OK(quotas({{"delivery_rate", 500}, {"delivery_burst", 100}}));
  std::atomic<int> one{0}, two{0}, other{0};
  auto start = std::chrono::steady_clock::now();
  auto c1 = REQUIRE_OK(a->consume("acme.one", 0, [&](client::Delivery) { ++one; }));
  auto c2 = REQUIRE_OK(a->consume("acme.two", 0, [&](client::Delivery) { ++two; }));
  REQUIRE_OK(root->consume("other", 0, [&](client::Delivery) { ++other; }));
  CHECK(rtest::eventually([&] { return other == 1000; }, 5s));  // no tenant: not slowed
  std::this_thread::sleep_for(1s);
  int got = one + two;
  auto el = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
  CHECK(got <= static_cast<int>(100 + 500 * el) + 1);
  CHECK(got >= 300);
  CHECK(one > 0 && two > 0);
  REQUIRE_OK(a->cancel("acme.one", c1));
  REQUIRE_OK(a->cancel("acme.two", c2));

  // A stream's readers draw on the same rate: the fetch waits and still answers.
  start = std::chrono::steady_clock::now();
  std::uint64_t at = 0;
  while (at < 300) {
    auto ms = REQUIRE_OK(a->fetch("acme.log", 0, at, 1000));
    CHECK(!ms.empty());
    if (ms.empty()) break;
    at = ms.back().offset + 1;
  }
  CHECK(std::chrono::steady_clock::now() - start > 250ms);  // 300 messages, at most 100 of them saved up
  auto info = REQUIRE_OK(root->admin({{"op", "tenant.info"}, {"name", "acme"}}));
  auto use = info.at("usage").as_object();
  CHECK(use.at("delivered").to_number<std::int64_t>() >= 300 + 300);
  CHECK(use.at("deliveries_held_back").to_number<std::int64_t>() > 0);
  CHECK(use.at("memory_bytes").to_number<std::int64_t>() > 2000 * 100);  // 2,000 jobs are still queued

  // Memory: publishing to a queue is refused above the quota, and works again below it.
  REQUIRE_OK(quotas({{"memory_bytes", 400'000}}));
  Message m;
  m.payload = std::string(100, 'x');
  auto refused = a->publish_queue("acme.one", m);
  CHECK(!refused.has_value() && refused.error().message.find("memory_bytes") != std::string::npos);
  REQUIRE_OK(a->publish_stream("acme.log", m));  // a stream is not kept in memory
  REQUIRE_OK(root->admin({{"op", "queue.purge"}, {"name", "acme.one"}}));
  REQUIRE_OK(root->admin({{"op", "queue.purge"}, {"name", "acme.two"}}));
  REQUIRE_OK(a->publish_queue("acme.one", m));
  // Nothing is left behind in the count once the queues are gone.
  REQUIRE_OK(root->admin({{"op", "queue.delete"}, {"name", "acme.one"}}));
  REQUIRE_OK(root->admin({{"op", "queue.delete"}, {"name", "acme.two"}}));
  CHECK(rtest::eventually([&] {
    auto i = root->admin({{"op", "tenant.info"}, {"name", "acme"}});
    return i && i->at("usage").at("memory_bytes").to_number<std::int64_t>() < 1000;  // the reply being written
  }, 5s));
}

// The tenant of a token may be registered on another node only: that must not free it.
TEST("tenants/a tenant this node does not know: refused on a cluster and once tenants are in use") {
  rtest::TempDir d;
  auto file = (d.path / "tenants.json").string();
  using Unknown = TenantStore::Unknown;
  {
    TenantStore t(file);
    CHECK(!REQUIRE_OK(t.confines("")));
    CHECK(!REQUIRE_OK(t.confines("acme")));  // no tenants anywhere: a label for statistics
    REQUIRE_OK(t.create("acme", {}));
    CHECK(REQUIRE_OK(t.confines("acme")));
    CHECK(!REQUIRE_OK(t.confines("")));
    CHECK(!t.confines("globex"));
    REQUIRE_OK(t.remove("acme"));
    CHECK(!t.confines("acme"));  // deleted: its tokens do not become free
  }
  CHECK(!TenantStore(file).confines("acme"));  // nor by a restart
  CHECK(!REQUIRE_OK(TenantStore(file, Unknown::label).confines("acme")));
  CHECK(!TenantStore((d.path / "none.json").string(), Unknown::refuse).confines("acme"));

  auto authfile = d.path / "auth.json";
  {
    auto h = auth::hash_secret("pw", 1000);
    std::ofstream f(authfile);
    f << R"({"roles":{"all":{"publish":[">"],"subscribe":[">"],"consume":["*"],"manage":["*"]}},"users":[)"
      << R"({"name":"acme-app","password":")" << h << R"(","roles":["all"],"tenant":"acme"},)"
      << R"({"name":"root","password":")" << h << R"(","roles":["all"],"permissions":{"admin":true}}]})";
  }
  for (bool cluster : {true, false}) {
    TestServer s([&](Config& c) {
      c.auth_file = authfile.string();
      if (cluster) c.cluster_secret = "test-secret-0123456789";
    });
    auto login = [&](const char* user) {
      client::Options o;
      o.user = user;
      o.password = "pw";
      o.port = s.tcp_port();
      return client::Client::connect(o);
    };
    CHECK_EQ(login("acme-app").has_value(), !cluster);
    auto web = [&] {
      net::HttpClientRequest r{std::format("http://127.0.0.1:{}/api/v1/queues", s.http_port()), "GET", "", {}};
      r.headers.emplace_back("Authorization", "Basic YWNtZS1hcHA6cHc=");  // acme-app:pw
      return REQUIRE_OK(net::http_fetch(r)).status;
    };
    CHECK_EQ(web() == 401, cluster);
    auto root = REQUIRE_OK(login("root"));
    REQUIRE_OK(root->admin({{"op", "tenant.create"}, {"name", "acme"}}));
    auto a = REQUIRE_OK(login("acme-app"));
    CHECK(web() != 401);
    REQUIRE_OK(a->admin({{"op", "queue.create"}, {"config", {{"name", "acme.q"}}}}));
    CHECK(!a->admin({{"op", "queue.create"}, {"config", {{"name", "other"}}}}));
  }
}
