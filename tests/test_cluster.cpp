#include "node_fixture.hpp"

using namespace rstratix;
namespace json = boost::json;
using namespace std::chrono_literals;

namespace {
const char* kSecret = "test-cluster-secret-0123456789abcdef";
auto cluster_cfg(std::string seeds) {
  return [seeds](Config& c) {
    c.cluster_secret = kSecret;
    c.cluster_seeds = seeds;
    c.auth_required = true;
  };
}
int alive_members(TestNode& n, const std::string& tok) {
  auto [st, v] = n.api("GET", "/api/v1/nodes", tok);
  if (st != 200) return -1;
  int alive = 0;
  for (auto& m : v.as_array())
    if (m.as_object().at("state") == "alive") ++alive;
  return alive;
}
std::string tok_of(const json::value& v) { return std::string(v.as_object().at("token").as_string()); }
}  // namespace

TEST("cluster/membership, coordinator, token replication, forwarding, drain, failure detection, removal") {
  TestNode n1(cluster_cfg(""), "node-1");
  TestNode n2(cluster_cfg(n1.url()), "node-2");
  auto n3 = std::make_unique<TestNode>(cluster_cfg(n1.url()), "node-3");
  auto t1 = n1.bootstrap_token();

  // node-3 learns about node-2 only indirectly (via node-1's member digest)
  CHECK(rtest::eventually([&] { return alive_members(n1, t1) == 3; }, 10s));
  auto ops = n1.api("POST", "/api/v1/tokens", t1, {{"name", "ops"}, {"roles", {"cluster_admin"}}});
  CHECK_EQ(ops.first, 200u);
  auto ops_t = tok_of(ops.second);
  // token created on node-1 authenticates on node-3 after gossip
  CHECK(rtest::eventually([&] { return n3->api("GET", "/api/v1/whoami", ops_t).first == 200u; }, 10s));
  CHECK(rtest::eventually([&] { return alive_members(*n3, ops_t) == 3 && alive_members(n2, ops_t) == 3; }, 10s));
  for (auto* n : {&n1, &n2, n3.get()}) {
    auto [st, v] = n->api("GET", "/api/v1/cluster", ops_t);
    CHECK_EQ(v.as_object().at("coordinator").as_string(), "node-1");
  }

  // forwarding: node-1 serves node-2's real service list
  auto [fs, fwd] = n1.api("GET", "/api/v1/services?node=node-2", ops_t);
  CHECK_EQ(fs, 200u);
  CHECK_EQ(fwd.as_array().at(0).as_object().at("node").as_string(), "node-2");
  auto [ns, node2] = n1.api("GET", "/api/v1/nodes/node-2", ops_t);
  CHECK_EQ(ns, 200u);
  CHECK_EQ(node2.as_object().at("node_id").as_string(), "node-2");
  CHECK_EQ(n1.api("GET", "/api/v1/nodes/node-9", ops_t).first, 404u);

  // node-scoped token: may manage node-2 through node-1, nothing else
  auto scoped = tok_of(n1.api("POST", "/api/v1/tokens", t1, {{"name", "n2"}, {"roles", {"node_admin"}}, {"nodes", {"node-2"}}}).second);
  CHECK(rtest::eventually([&] { return n2.api("GET", "/api/v1/whoami", scoped).first == 200u; }, 10s));
  CHECK_EQ(n1.api("GET", "/api/v1/services?node=node-2", scoped).first, 200u);
  CHECK_EQ(n1.api("GET", "/api/v1/services", scoped).first, 403u);
  CHECK_EQ(n1.api("GET", "/api/v1/services?node=node-3", scoped).first, 403u);

  // remote drain
  CHECK_EQ(n1.api("POST", "/api/v1/nodes/node-2/drain", ops_t).first, 200u);
  CHECK(n2.rt->draining());
  CHECK(rtest::eventually([&] {
    auto nodes = n1.api("GET", "/api/v1/nodes", ops_t);  // named: the loop must not outlive it
    for (auto& m : nodes.second.as_array())
      if (m.as_object().at("node_id") == "node-2") return m.as_object().at("state") == "draining";
    return false;
  }, 5s));
  CHECK_EQ(n1.api("POST", "/api/v1/nodes/node-2/undrain", ops_t).first, 200u);
  CHECK(!n2.rt->draining());

  // cluster-wide logs query fans out to every alive node
  auto [lsx, logs] = n1.api("GET", "/api/v1/logs?node=all&limit=50", ops_t);
  CHECK_EQ(lsx, 200u);
  CHECK(logs.as_object().at("node_errors").as_array().empty());

  // revocation on node-2 propagates to node-1
  auto viewer = n2.api("POST", "/api/v1/tokens", ops_t, {{"name", "viewer"}, {"roles", {"read_only"}}});
  auto viewer_t = tok_of(viewer.second);
  auto viewer_id = std::string(viewer.second.as_object().at("id").as_string());
  CHECK(rtest::eventually([&] { return n1.api("GET", "/api/v1/whoami", viewer_t).first == 200u; }, 10s));
  CHECK_EQ(n2.api("POST", "/api/v1/tokens/" + viewer_id + "/revoke", ops_t).first, 200u);
  CHECK(rtest::eventually([&] { return n1.api("GET", "/api/v1/whoami", viewer_t).first == 401u; }, 10s));

  // internal RPC requires the HMAC signature
  rstratix::net::HttpClientRequest forged{n1.url() + "/internal/v1/gossip", "POST", R"({"cluster":"rstratix"})",
                                          {{"X-RStratix-Timestamp", "1"}, {"X-RStratix-Signature", "00"}}};
  CHECK_EQ(rstratix::net::http_fetch(forged)->status, 401u);

  // failure detection: node-3 goes away -> dead -> node-down incident on the coordinator
  n3.reset();
  CHECK(rtest::eventually([&] {
    auto nodes = n1.api("GET", "/api/v1/nodes", ops_t);  // named: the loop must not outlive it
    for (auto& m : nodes.second.as_array())
      if (m.as_object().at("node_id") == "node-3") return m.as_object().at("state") == "dead";
    return false;
  }, 10s));
  CHECK(rtest::eventually([&] {
    return json::serialize(n1.api("GET", "/api/v1/alerts", ops_t).second).find("node-3") != std::string::npos;
  }, 10s));
  auto events = json::serialize(n1.api("GET", "/api/v1/cluster/events", ops_t).second);
  CHECK(events.find("dead") != std::string::npos);
  CHECK(events.find("joined") != std::string::npos);
  // forwarding to a dead node fails with an actionable error
  auto [ds, dead] = n1.api("GET", "/api/v1/services?node=node-3", ops_t);
  CHECK_EQ(ds, 503u);
  CHECK(json::serialize(dead).find("unreachable") != std::string::npos);

  // removal
  CHECK_EQ(n1.api("POST", "/api/v1/nodes/node-3/remove", ops_t).first, 200u);
  CHECK_EQ(n1.api("POST", "/api/v1/nodes/node-1/remove", ops_t).first, 409u);  // cannot remove itself
  bool removed = false;
  auto nodes = n1.api("GET", "/api/v1/nodes", ops_t);  // named: the loop must not outlive it
  for (auto& m : nodes.second.as_array())
    if (m.as_object().at("node_id") == "node-3") removed = m.as_object().at("state") == "removed";
  CHECK(removed);
  // the node-down incident resolves? (node removed -> rule only tracks members) ; diagnostics still runs
  CHECK_EQ(n1.api("GET", "/api/v1/diagnostics?verify_storage=false&probe_peers=true", ops_t).first, 200u);
}

TEST("cluster/a tenant stays confined when a node passes its call on to another") {
  TestNode n1(cluster_cfg(""), "node-1");
  TestNode n2(cluster_cfg(n1.url()), "node-2");
  auto root = n1.bootstrap_token();
  for (auto* n : {&n1, &n2}) REQUIRE_OK(n->rt->broker().tenants().create("acme", {}));
  auto made = n1.api("POST", "/api/v1/tokens", root, {{"name", "acme"}, {"roles", {"super_admin"}}, {"tenant", "acme"}});
  CHECK_EQ(made.first, 200u);
  auto acme = tok_of(made.second);
  CHECK(rtest::eventually([&] { return n1.api("GET", "/api/v1/services?node=node-2", root).first == 200u; }, 10s));
  CHECK_EQ(n1.api("GET", "/api/v1/services", acme).first, 403u);
  CHECK_EQ(n1.api("GET", "/api/v1/services?node=node-2", acme).first, 403u);
  CHECK_EQ(n1.api("POST", "/api/v1/nodes/node-2/drain", acme).first, 403u);
  CHECK(!n2.rt->draining());
}
