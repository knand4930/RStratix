#include <fstream>

#include "rstratix/auth/auth.hpp"
#include "test.hpp"

using namespace rstratix;
using namespace rstratix::auth;

TEST("auth/glob and secret hashing") {
  CHECK(glob_match("orders-*", "orders-eu"));
  CHECK(glob_match("*", "anything"));
  CHECK(!glob_match("orders-*", "payments"));
  CHECK(glob_match("a?c", "abc"));
  auto h = hash_secret("s3cret", 1000);
  CHECK(h.starts_with("pbkdf2-sha256$1000$"));
  CHECK(verify_secret("s3cret", h));
  CHECK(!verify_secret("wrong", h));
  CHECK(!verify_secret("s3cret", "garbage"));
  CHECK(hash_secret("x", 1000) != hash_secret("x", 1000));  // salted
}

TEST("auth/file provider roles and deny rules") {
  register_builtin_auth_providers();
  rtest::TempDir d;
  auto file = d.path / "auth.json";
  {
    std::ofstream f(file);
    f << boost::json::serialize(boost::json::object{
        {"roles", {{"admin", {{"admin", true}}},
                   {"orders", {{"publish", {"orders.>"}}, {"subscribe", {"orders.>", "_INBOX.>"}},
                               {"consume", {"orders-*"}}, {"deny_publish", {"orders.internal.>"}}}}}},
        {"users", {{{"name", "alice"}, {"password", hash_secret("pw", 1000)}, {"roles", {"admin"}}},
                   {{"name", "svc"}, {"token", hash_secret("tok", 1000)}, {"roles", {"orders"}}, {"tenant", "acme"}},
                   {{"name", "mtls"}, {"tls_subject", "CN=client1"}, {"roles", {"orders"}}}}}});
  }
  auto p = AuthProviders::instance().create("file", {{"file", file.string()}});
  CHECK(p->required());
  auto alice = REQUIRE_OK(p->authenticate({"alice", "pw", "", ""}));
  CHECK(alice.is_admin());
  CHECK(!p->authenticate({"alice", "nope", "", ""}));
  auto svc = REQUIRE_OK(p->authenticate({"", "", "tok", ""}));
  CHECK_EQ(svc.name, "svc");
  CHECK_EQ(svc.tenant, "acme");
  CHECK(svc.can_publish("orders.eu.created"));
  CHECK(!svc.can_publish("orders.internal.audit"));
  CHECK(!svc.can_publish("payments.x"));
  CHECK(svc.can_consume("orders-workers"));
  CHECK(!svc.can_manage("orders-workers"));
  CHECK_EQ(REQUIRE_OK(p->authenticate({"", "", "", "CN=client1"})).name, "mtls");
  CHECK(!p->authenticate({}));  // anonymous not configured
}
