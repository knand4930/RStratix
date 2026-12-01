#include "rstratix/auth/token_store.hpp"
#include "rstratix/common/clock.hpp"
#include "node_fixture.hpp"

using namespace rstratix;
using namespace rstratix::auth;
namespace json = boost::json;

TEST("tokens/create authenticate revoke expire") {
  rtest::TempDir d;
  TokenStore ts(d.path / "sec", "n1", "prod");
  auto t = REQUIRE_OK(ts.create({"ci", "", "", {"read_only"}, {}, {}, {}, 0}, "admin"));
  CHECK(t.token.starts_with("rsx_" + t.record.id + "_"));
  auto p = REQUIRE_OK(ts.authenticate(t.token, "10.0.0.1", "http"));
  CHECK_EQ(p.name, "ci");
  CHECK_EQ(p.token_id, t.record.id);
  CHECK(p.has(cap::metrics_read));
  CHECK(!p.has(cap::service_control));
  CHECK(!p.has(cap::token_manage));
  CHECK_EQ(ts.get(t.record.id)->use_count, 1u);
  CHECK_EQ(ts.get(t.record.id)->last_ip, "10.0.0.1");
  // wrong secret, malformed, unknown
  auto bad = t.token;
  bad.back() = bad.back() == 'A' ? 'B' : 'A';
  CHECK(!ts.authenticate(bad, "x", "http"));
  CHECK(!ts.authenticate("rsx_nope", "x", "http"));
  CHECK(!ts.authenticate("rsx_0000000000000000_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "x", "http"));
  REQUIRE_OK(ts.revoke(t.record.id, "admin"));
  CHECK(!ts.authenticate(t.token, "x", "http"));
  CHECK(!ts.is_active(t.record.id));
  CHECK(!ts.remove("missing", "admin"));
  REQUIRE_OK(ts.remove(t.record.id, "admin"));
  // expiry
  auto e = REQUIRE_OK(ts.create({"short", "", "", {"read_only"}, {}, {}, {}, 50}, "admin"));
  REQUIRE_OK(ts.authenticate(e.token, "x", "http"));
  std::this_thread::sleep_for(std::chrono::milliseconds(80));
  CHECK(!ts.authenticate(e.token, "x", "http"));
  CHECK_EQ(ts.get(e.record.id)->status(now_ms()), "expired");
  // history records both successes and failures with reasons
  auto fails = ts.history(100, true);
  CHECK(fails.size() >= 5);
  bool saw_revoked = false;
  for (auto& f : fails) saw_revoked |= f.reason == "revoked";
  CHECK(saw_revoked);
  CHECK(!ts.create({"x", "", "", {}, {}, {}, {}, 0}, "a"));             // no role
  CHECK(!ts.create({"x", "", "", {"nope"}, {}, {}, {}, 0}, "a"));       // unknown role
  CHECK(!ts.create({"x", "", "", {"read_only"}, {}, {}, {"300.1.2.3/8"}, 0}, "a"));  // bad CIDR
}

TEST("tokens/secret never stored, survives restart, rotation with grace") {
  rtest::TempDir d;
  std::string token, rotated;
  std::string id, rotated_id;
  {
    TokenStore ts(d.path / "sec", "n1", "prod");
    auto t = REQUIRE_OK(ts.create({"ops", "", "", {"operations"}, {}, {}, {}, 0}, "admin"));
    token = t.token;
    id = t.record.id;
    auto r = REQUIRE_OK(ts.rotate(id, "admin", 60'000));
    rotated = r.token;
    rotated_id = r.record.id;
    CHECK_EQ(r.record.rotated_from, id);
    CHECK(ts.authenticate(token, "x", "http").has_value());  // still valid during grace
  }
  auto secret = token.substr(token.find('_', 4) + 1);
  auto on_disk = slurp_dir(d.path);
  CHECK(on_disk.find(secret) == std::string::npos);
  CHECK(on_disk.find(rotated.substr(rotated.find('_', 4) + 1)) == std::string::npos);
  TokenStore ts(d.path / "sec", "n1", "prod");
  REQUIRE_OK(ts.authenticate(rotated, "x", "http"));
  REQUIRE_OK(ts.authenticate(token, "x", "http"));
  CHECK(ts.get(id)->expires_at > 0);
  // rotation without grace revokes immediately
  auto r2 = REQUIRE_OK(ts.rotate(rotated_id, "admin"));
  CHECK(!ts.authenticate(rotated, "x", "http"));
  REQUIRE_OK(ts.authenticate(r2.token, "x", "http"));
}

TEST("tokens/ip allowlist and cluster scope") {
  rtest::TempDir d;
  TokenStore ts(d.path / "sec", "n1", "prod");
  auto t = REQUIRE_OK(ts.create({"lan", "", "", {"read_only"}, {}, {}, {"10.1.0.0/16", "192.168.5.7"}, 0}, "a"));
  CHECK(ts.authenticate(t.token, "10.1.200.3", "http").has_value());
  CHECK(ts.authenticate(t.token, "192.168.5.7", "http").has_value());
  CHECK(ts.authenticate(t.token, "::ffff:10.1.0.9", "http").has_value());
  CHECK(!ts.authenticate(t.token, "10.2.0.1", "http"));
  CHECK(!ts.authenticate(t.token, "?", "http"));
  auto other = REQUIRE_OK(ts.create({"staging-only", "", "", {"read_only"}, {"staging"}, {}, {}, 0}, "a"));
  CHECK(!ts.authenticate(other.token, "1.1.1.1", "http"));  // this store is cluster "prod"
  auto scoped = REQUIRE_OK(ts.create({"node2", "", "", {"node_admin"}, {}, {"n2"}, {}, 0}, "a"));
  auto p = REQUIRE_OK(ts.authenticate(scoped.token, "1.1.1.1", "http"));
  CHECK(!p.can_access_node("n1"));
  CHECK(p.can_access_node("n2"));
}

TEST("tokens/custom roles and replication merge (last writer wins)") {
  rtest::TempDir a, b;
  TokenStore A(a.path / "sec", "a", "c"), B(b.path / "sec", "b", "c");
  RoleRecord r;
  r.name = "deployer";
  r.perms.capabilities = {"service.*", "logs.read"};
  REQUIRE_OK(A.put_role(r));
  RoleRecord bad;
  bad.name = "x";
  bad.perms.capabilities = {"not.a.cap"};
  CHECK(!A.put_role(bad));
  CHECK(!A.put_role([] { RoleRecord s; s.name = "super_admin"; return s; }()));
  auto t = REQUIRE_OK(A.create({"deploy-bot", "", "", {"deployer"}, {}, {}, {}, 0}, "admin"));
  CHECK_EQ(B.merge(A.export_since(0)), 2u);
  auto p = REQUIRE_OK(B.authenticate(t.token, "x", "http"));
  CHECK(p.has(cap::service_control));
  CHECK(p.has(cap::service_read));
  CHECK(!p.has(cap::config_write));
  REQUIRE_OK(B.revoke(t.record.id, "admin"));
  CHECK_EQ(A.merge(B.export_since(0)), 1u);  // newer revocation wins
  CHECK(!A.authenticate(t.token, "x", "http"));
  CHECK_EQ(A.merge(B.export_since(0)), 0u);  // idempotent
  REQUIRE_OK(A.delete_role("deployer"));  // allowed: its only token is revoked
  CHECK(!A.delete_role("deployer"));
  CHECK(!A.delete_role("read_only"));      // built-in
}
