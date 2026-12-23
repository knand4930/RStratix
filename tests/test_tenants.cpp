// Multi-tenancy: namespace confinement, quotas (hard and soft), per-tenant fairness.
#include <fstream>
#include <thread>

#include "fixture.hpp"
#include "rstratix/broker/admin.hpp"
#include "rstratix/common/json_util.hpp"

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
