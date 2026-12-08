// Control plane end to end: token login, RBAC, privilege escalation, revocation of live
// sessions, secrets never logged, services, logs by request id, metrics, diagnostics,
// alerts with a real webhook receiver, and the rstratix CLI binary.
#include <boost/asio.hpp>
#include <cstdio>
#include <mutex>

#include "fixture.hpp"
#include "node_fixture.hpp"
#include "rstratix/client/client.hpp"

using namespace rstratix;
namespace json = boost::json;
using namespace std::chrono_literals;

namespace {
std::string tok(const json::value& v) { return std::string(v.as_object().at("token").as_string()); }

// Minimal HTTP receiver for alert webhooks.
struct WebhookSink {
  asio::io_context io;
  asio::ip::tcp::acceptor acc{io, {asio::ip::make_address("127.0.0.1"), 0}};
  std::thread th;
  std::mutex mu;
  std::vector<std::string> bodies;
  WebhookSink() {
    th = std::thread([this] {
      for (;;) {
        asio::ip::tcp::socket s(io);
        boost::system::error_code ec;
        acc.accept(s, ec);
        if (ec || stop) return;
        std::string data;
        char buf[8192];
        std::size_t want = std::string::npos;
        while (true) {
          auto n = s.read_some(asio::buffer(buf), ec);
          if (ec) break;
          data.append(buf, n);
          auto hdr_end = data.find("\r\n\r\n");
          if (hdr_end != std::string::npos && want == std::string::npos) {
            auto cl = data.find("Content-Length: ");
            if (cl == std::string::npos) cl = data.find("content-length: ");
            want = hdr_end + 4 + (cl == std::string::npos ? 0 : std::stoul(data.substr(cl + 16)));
          }
          if (want != std::string::npos && data.size() >= want) break;
        }
        {
          std::lock_guard lk(mu);
          bodies.push_back(data.substr(data.find("\r\n\r\n") + 4));
        }
        std::string resp = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok";
        asio::write(s, asio::buffer(resp), ec);
      }
    });
  }
  ~WebhookSink() {
    stop = true;
    boost::system::error_code ec;
    asio::ip::tcp::socket poke(io);  // a blocking accept() is not interrupted by close(): wake it
    poke.connect(acc.local_endpoint(), ec);
    th.join();
  }
  std::atomic<bool> stop{false};
  std::string url() const { return "http://127.0.0.1:" + std::to_string(acc.local_endpoint().port()) + "/hook"; }
  std::size_t count() {
    std::lock_guard lk(mu);
    return bodies.size();
  }
  std::string all() {
    std::lock_guard lk(mu);
    std::string s;
    for (auto& b : bodies) s += b + "\n";
    return s;
  }
};
}  // namespace

TEST("control-plane/bootstrap token, login, RBAC, no privilege escalation") {
  TestNode n([](Config& c) { c.auth_required = true; });
  auto boot = n.bootstrap_token();
  CHECK(boot.starts_with("rsx_"));
  CHECK_EQ(n.api("GET", "/api/v1/services").first, 401u);
  CHECK_EQ(n.api("GET", "/api/v1/services", "rsx_0000000000000000_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx").first, 401u);
  auto [st, who] = n.api("GET", "/api/v1/whoami", boot);
  CHECK_EQ(st, 200u);
  CHECK_EQ(who.as_object().at("name").as_string(), "bootstrap");

  // read_only: can read services, cannot control them, cannot read tokens
  auto ro = n.api("POST", "/api/v1/tokens", boot, {{"name", "viewer"}, {"roles", {"read_only"}}, {"ttl", "1h"}});
  CHECK_EQ(ro.first, 200u);
  auto viewer = tok(ro.second);
  CHECK_EQ(n.api("GET", "/api/v1/services", viewer).first, 200u);
  CHECK_EQ(n.api("POST", "/api/v1/services/scheduler/restart", viewer).first, 403u);
  CHECK_EQ(n.api("GET", "/api/v1/tokens", viewer).first, 403u);
  CHECK_EQ(n.api("PUT", "/api/v1/config/log_level", viewer, {{"value", "warn"}}).first, 403u);

  // operations: may control services, may NOT mint super_admin / cluster_admin tokens
  auto ops_t = tok(n.api("POST", "/api/v1/tokens", boot, {{"name", "ops"}, {"roles", {"operations"}}}).second);
  CHECK_EQ(n.api("POST", "/api/v1/services/scheduler/restart", ops_t).first, 200u);
  CHECK_EQ(n.api("POST", "/api/v1/tokens", ops_t, {{"name", "x"}, {"roles", {"super_admin"}}}).first, 403u);
  // cluster_admin can create tokens but not with super_admin
  auto ca = tok(n.api("POST", "/api/v1/tokens", boot, {{"name", "ca"}, {"roles", {"cluster_admin"}}}).second);
  CHECK_EQ(n.api("POST", "/api/v1/tokens", ca, {{"name", "x"}, {"roles", {"super_admin"}}}).first, 403u);
  CHECK_EQ(n.api("POST", "/api/v1/tokens", ca, {{"name", "y"}, {"roles", {"read_only"}}}).first, 200u);
  CHECK_EQ(n.api("POST", "/api/v1/roles", ca, {{"name", "r"}}).first, 403u);  // role.manage is super_admin only

  // token listing never contains secrets
  auto [ls, list] = n.api("GET", "/api/v1/tokens?all=true", boot);
  CHECK_EQ(ls, 200u);
  auto listing = json::serialize(list);
  CHECK(listing.find(viewer.substr(viewer.find('_', 4) + 1)) == std::string::npos);
  CHECK(listing.find("\"hash\"") == std::string::npos);

  // node scope: token limited to another node is refused here
  auto scoped = tok(n.api("POST", "/api/v1/tokens", boot, {{"name", "n2only"}, {"roles", {"node_admin"}}, {"nodes", {"node-2"}}}).second);
  CHECK_EQ(n.api("GET", "/api/v1/services", scoped).first, 403u);
  // ip restriction
  auto ipt = tok(n.api("POST", "/api/v1/tokens", boot, {{"name", "ip"}, {"roles", {"read_only"}}, {"ip_allow", {"10.9.9.9/32"}}}).second);
  CHECK_EQ(n.api("GET", "/api/v1/services", ipt).first, 401u);

  // unauthorized attempts are visible in auth history
  auto [hs, hist] = n.api("GET", "/api/v1/auth/history?failures=true", boot);
  CHECK_EQ(hs, 200u);
  CHECK(json::serialize(hist).find("ip not allowed") != std::string::npos);
  n.rt->stop();
  // secrets never reach logs or disk
  auto disk = slurp_dir(n.dir.path);
  for (auto& t : {viewer, ops_t, ca, scoped})
    CHECK(disk.find(t.substr(t.find('_', 4) + 1)) == std::string::npos);
}

TEST("control-plane/revocation closes live sessions within seconds") {
  TestNode n([](Config& c) { c.auth_required = true; });
  auto boot = n.bootstrap_token();
  auto issued = n.api("POST", "/api/v1/tokens", boot, {{"name", "app"}, {"roles", {"cluster_admin"}}}).second;
  auto app = tok(issued);
  client::Options o;
  o.port = n.rt->tcp_port();
  o.token = app;
  auto c = REQUIRE_OK(client::Client::connect(o));
  REQUIRE_OK(c->flush());
  auto id = std::string(issued.as_object().at("id").as_string());
  auto [st, res] = n.api("POST", "/api/v1/tokens/" + id + "/revoke", boot);
  CHECK_EQ(st, 200u);
  CHECK(rtest::eventually([&] { return !c->connected(); }, 3s));
  CHECK(!client::Client::connect(o));
  CHECK_EQ(n.api("GET", "/api/v1/whoami", app).first, 401u);
}

namespace {
// One request with optional cookie / session header; returns (status, body, set-cookie).
struct Web {
  unsigned status;
  json::value body;
  std::string set_cookie;
};
Web web(const TestNode& n, const std::string& method, const std::string& path, const std::string& cookie, bool session_header = true,
        const json::object& body = {}) {
  net::HttpClientRequest req{n.url() + path, method, body.empty() ? std::string() : json::serialize(body), {}};
  if (!body.empty()) req.headers.emplace_back("Content-Type", "application/json");
  if (!cookie.empty()) req.headers.emplace_back("Cookie", cookie);
  if (session_header) req.headers.emplace_back("X-RStratix-Session", "1");
  auto r = net::http_fetch(req);
  if (!r) throw rtest::Failure("http " + path + ": " + r.error().message);
  boost::system::error_code ec;
  auto v = json::parse(r->body, ec);
  return {r->status, ec ? json::value(r->body) : v, r->headers["set-cookie"]};
}
std::string cookie_of(const std::string& set_cookie) { return set_cookie.substr(0, set_cookie.find(';')); }
}  // namespace

TEST("control-plane/dashboard sign-in sessions: cookie, revocation, sign-out, CSRF") {
  TestNode n([](Config& c) { c.auth_required = true; });
  auto boot = n.bootstrap_token();
  CHECK_EQ(web(n, "POST", "/api/v1/session", "", true, {{"token", "rsx_0000000000000000_nope"}}).status, 401u);

  auto in = web(n, "POST", "/api/v1/session", "", true, {{"token", boot}});
  CHECK_EQ(in.status, 200u);
  auto name = "rstratix_session_" + std::to_string(n.rt->http_port()) + "=";
  CHECK(in.set_cookie.starts_with(name));
  CHECK(in.set_cookie.find("HttpOnly") != std::string::npos);
  CHECK(in.set_cookie.find("SameSite=Strict") != std::string::npos);
  CHECK(in.set_cookie.find("Max-Age") == std::string::npos);  // not "remember": ends with the browser
  CHECK(in.set_cookie.find(boot) == std::string::npos);       // the token never goes to the browser
  auto cookie = cookie_of(in.set_cookie);

  auto who = web(n, "GET", "/api/v1/whoami", cookie);
  CHECK_EQ(who.status, 200u);
  CHECK_EQ(who.body.as_object().at("name").as_string(), "bootstrap");
  CHECK_EQ(web(n, "GET", "/api/v1/session", cookie).status, 200u);
  // a cookie alone (as on a request forged by another site) is not a credential
  CHECK_EQ(web(n, "GET", "/api/v1/whoami", cookie, false).status, 401u);
  CHECK_EQ(web(n, "POST", "/api/v1/tokens", cookie, false, {{"name", "csrf"}, {"roles", {"super_admin"}}}).status, 401u);
  // an unknown session id is refused
  CHECK_EQ(web(n, "GET", "/api/v1/whoami", name + std::string(64, 'a')).status, 401u);

  auto list = web(n, "GET", "/api/v1/auth/web-sessions", cookie);
  CHECK_EQ(list.status, 200u);
  CHECK_EQ(list.body.as_array().size(), 1u);
  CHECK(list.body.as_array()[0].as_object().at("current").as_bool());

  // a session of a token that is revoked ends at once
  auto issued = n.api("POST", "/api/v1/tokens", boot, {{"name", "ops"}, {"roles", {"read_only"}}}).second;
  auto ops = web(n, "POST", "/api/v1/session", "", true, {{"token", tok(issued)}, {"remember", true}});
  CHECK_EQ(ops.status, 200u);
  CHECK(ops.set_cookie.find("Max-Age=") != std::string::npos);
  auto ops_cookie = cookie_of(ops.set_cookie);
  CHECK_EQ(web(n, "GET", "/api/v1/whoami", ops_cookie).status, 200u);
  CHECK_EQ(web(n, "GET", "/api/v1/auth/web-sessions", cookie).body.as_array().size(), 2u);
  CHECK_EQ(n.api("POST", "/api/v1/tokens/" + std::string(issued.as_object().at("id").as_string()) + "/revoke", boot).first, 200u);
  CHECK_EQ(web(n, "GET", "/api/v1/whoami", ops_cookie).status, 401u);
  CHECK_EQ(web(n, "GET", "/api/v1/auth/web-sessions", cookie).body.as_array().size(), 1u);

  // an administrator ends another session
  auto other = cookie_of(web(n, "POST", "/api/v1/session", "", true, {{"token", boot}}).set_cookie);
  std::string other_id;
  auto sessions = web(n, "GET", "/api/v1/auth/web-sessions", cookie);  // named: the loop must not outlive it
  for (auto& w : sessions.body.as_array())
    if (!w.as_object().at("current").as_bool()) other_id = std::string(w.as_object().at("id").as_string());
  CHECK(!other_id.empty());
  CHECK_EQ(web(n, "DELETE", "/api/v1/auth/web-sessions/" + other_id, cookie).status, 200u);
  CHECK_EQ(web(n, "GET", "/api/v1/whoami", other).status, 401u);

  // sign-out clears the cookie and ends the session
  auto out = web(n, "DELETE", "/api/v1/session", cookie);
  CHECK_EQ(out.status, 200u);
  CHECK(out.set_cookie.find("Max-Age=0") != std::string::npos);
  CHECK_EQ(web(n, "GET", "/api/v1/whoami", cookie).status, 401u);
}

TEST("control-plane/dashboard sessions end after session_idle_ms without a request") {
  TestNode n([](Config& c) {
    c.auth_required = true;
    c.session_idle_ms = 400;
  });
  auto cookie = cookie_of(web(n, "POST", "/api/v1/session", "", true, {{"token", n.bootstrap_token()}}).set_cookie);
  for (int i = 0; i < 4; ++i) {  // in use: stays signed in past the idle limit
    std::this_thread::sleep_for(150ms);
    CHECK_EQ(web(n, "GET", "/api/v1/whoami", cookie).status, 200u);
  }
  std::this_thread::sleep_for(600ms);
  CHECK_EQ(web(n, "GET", "/api/v1/whoami", cookie).status, 401u);
}

TEST("control-plane/services, logs by request id, metrics, diagnostics, config") {
  TestNode n;
  // real service states and control
  auto [s1, svcs] = n.api("GET", "/api/v1/services");
  CHECK_EQ(s1, 200u);
  CHECK(svcs.as_array().size() >= 11);
  for (auto& s : svcs.as_array())  // cluster-agent is lazy: disabled on a standalone node
    CHECK(s.as_object().at("status") == "running" || (s.as_object().at("name") == "cluster-agent" && s.as_object().at("status") == "disabled"));
  CHECK_EQ(n.api("POST", "/api/v1/services/broker/stop").first, 409u);  // not stoppable
  std::string rid;
  CHECK_EQ(n.api("POST", "/api/v1/services/tcp-listener/stop", {}, {}, &rid).first, 200u);
  client::Options o;
  o.port = n.rt->tcp_port();
  CHECK(!client::Client::connect(o));  // really stopped accepting
  CHECK_EQ(n.api("POST", "/api/v1/services/tcp-listener/start").first, 200u);
  REQUIRE_OK(client::Client::connect(o));
  // the audit line for the stop carries the HTTP request id
  auto [ls, logs] = n.api("GET", "/api/v1/logs?request_id=" + rid);
  CHECK_EQ(ls, 200u);
  auto recs = json::serialize(logs);
  CHECK(recs.find("service.stop") != std::string::npos);
  CHECK(recs.find("tcp-listener") != std::string::npos);
  // logs about a service
  auto [l2, svc_logs] = n.api("GET", "/api/v1/logs?service=tcp-listener&search=service%20stopped");
  CHECK(svc_logs.as_object().at("records").as_array().size() >= 1);
  // inspect a worker: real thread ids and heartbeats
  auto [i1, insp] = n.api("GET", "/api/v1/services/scheduler");
  CHECK_EQ(insp.as_object().at("threads").as_array().size(), 1u);
  CHECK(insp.as_object().at("healthy").as_bool());
  // metrics come from instrumentation
  auto c = REQUIRE_OK(client::Client::connect(o));
  REQUIRE_OK(c->admin({{"op", "queue.create"}, {"config", {{"name", "work"}}}}));
  for (int i = 0; i < 50; ++i) REQUIRE_OK(c->publish_queue("work", [] { Message m; m.payload = "x"; return m; }()));
  CHECK(rtest::eventually([&] {
    auto v = n.api("GET", "/api/v1/metrics/overview").second.as_object();
    return v.contains("tasks") && v["tasks"].as_object()["pending"].to_number<int>() == 50;
  }));
  auto [hs, hist] = n.api("GET", "/api/v1/metrics/history?points=10");
  CHECK(!hist.as_array().empty());
  // diagnostics with root causes: a queue with backlog and no consumers
  auto [ds, diag] = n.api("GET", "/api/v1/diagnostics?verify_storage=true&probe_peers=false");
  CHECK_EQ(ds, 200u);
  auto dj = json::serialize(diag);
  CHECK(dj.find("no consumers attached") != std::string::npos);
  CHECK(dj.find("storage_integrity") != std::string::npos);
  // runtime config change
  CHECK_EQ(n.api("PUT", "/api/v1/config/publish_rate", {}, {{"value", "1000"}}).first, 200u);
  CHECK_EQ(n.rt->config().publish_rate, 1000u);
  CHECK_EQ(n.api("PUT", "/api/v1/config/data_dir", {}, {{"value", "/x"}}).first, 400u);
  // consumers / partitions / topics views
  CHECK_EQ(n.api("GET", "/api/v1/consumers").first, 200u);
  CHECK_EQ(n.api("GET", "/api/v1/partitions").first, 200u);
  CHECK_EQ(n.api("GET", "/api/v1/connections").first, 200u);
}

TEST("control-plane/alert fires on a failed service, notifies webhook, resolves") {
  WebhookSink sink;
  TestNode n;
  CHECK_EQ(n.api("POST", "/api/v1/alerts/channels", {}, {{"name", "hook"}, {"type", "webhook"}, {"url", sink.url()}}).first, 200u);
  CHECK_EQ(n.api("POST", "/api/v1/alerts/channels/hook/test").first, 200u);
  CHECK(rtest::eventually([&] { return sink.count() >= 1; }));
  auto rule = json::object{{"id", "svc-down"}, {"type", "service_down"}, {"comparator", ">"}, {"threshold", 0},
                           {"for_ms", 0}, {"severity", "critical"}, {"selector", "housekeeping"}, {"channels", {"hook", "log"}}};
  CHECK_EQ(n.api("POST", "/api/v1/alerts/rules", {}, rule).first, 200u);
  CHECK_EQ(n.api("POST", "/api/v1/services/housekeeping/stop").first, 200u);  // stopped = unhealthy
  json::value active;
  CHECK(rtest::eventually([&] {
    active = n.api("GET", "/api/v1/alerts").second;
    for (auto& i : active.as_array())
      if (i.as_object().at("rule_id") == "svc-down") return true;
    return false;
  }, 5s));
  CHECK(rtest::eventually([&] { return sink.all().find("svc-down") != std::string::npos; }));
  std::string inc_id;
  for (auto& i : active.as_array())
    if (i.as_object().at("rule_id") == "svc-down") inc_id = std::string(i.as_object().at("id").as_string());
  CHECK_EQ(n.api("POST", "/api/v1/alerts/" + inc_id + "/ack", {}, {{"note", "looking"}}).first, 200u);
  CHECK_EQ(n.api("POST", "/api/v1/services/housekeeping/start").first, 200u);
  CHECK(rtest::eventually([&] {
    auto v = n.api("GET", "/api/v1/alerts/" + inc_id).second.as_object();
    return v["status"] == "resolved";
  }, 5s));
  auto detail = n.api("GET", "/api/v1/alerts/" + inc_id).second.as_object();
  auto tl = json::serialize(detail["timeline"]);
  CHECK(tl.find("firing") != std::string::npos);
  CHECK(tl.find("acknowledged") != std::string::npos);
  CHECK(tl.find("resolved") != std::string::npos);
  CHECK(sink.all().find("\"resolved\"") != std::string::npos);
}

TEST("control-plane/rstratix CLI: login with pasted token, whoami, service list, logs") {
  TestNode n([](Config& c) { c.auth_required = true; });
  rtest::TempDir home;
  auto boot = n.bootstrap_token();
  auto run = [&](const std::string& args, const std::string& input = {}) {
    auto cmd = std::format("cd {} && RSTRATIX_CONFIG_DIR={} {} {} 2>&1", home.str(), (home.path / "cfg").string(), RSTRATIX_CLI_PATH, args);
    if (!input.empty()) cmd = std::format("printf '%s\\n' '{}' | sh -c '{}'", input, cmd);
    std::string out;
    FILE* p = ::popen(cmd.c_str(), "r");
    char buf[4096];
    while (auto k = std::fread(buf, 1, sizeof buf, p)) out.append(buf, k);
    int rc = ::pclose(p);
    return std::pair{WEXITSTATUS(rc), out};
  };
  auto [rc0, o0] = run("--server " + n.url() + " service list");
  CHECK(rc0 != 0);
  CHECK(o0.find("login") != std::string::npos);
  auto [rc1, o1] = run("login --server " + n.url() + " --token -", boot);
  CHECK_EQ(rc1, 0);
  CHECK(o1.find("Logged in") != std::string::npos);
  CHECK(o1.find(boot) == std::string::npos);  // never echoes the token
  auto creds = slurp_dir(home.path / "cfg");
  CHECK(creds.find(boot) != std::string::npos);
  CHECK((std::filesystem::status(home.path / "cfg" / "credentials.json").permissions() & std::filesystem::perms::others_read) == std::filesystem::perms::none);
  auto [rc2, o2] = run("whoami");
  CHECK_EQ(rc2, 0);
  CHECK(o2.find("super_admin") != std::string::npos);
  auto [rc3, o3] = run("service list");
  CHECK_EQ(rc3, 0);
  CHECK(o3.find("tcp-listener") != std::string::npos);
  CHECK(o3.find("running") != std::string::npos);
  auto [rc5, o5] = run("token create --name ci --role read_only --ttl 1h");
  CHECK_EQ(rc5, 0);
  CHECK(o5.find("rsx_") != std::string::npos);
  auto [rc4, o4] = run("logs --component audit --tail 5 -o json");  // token.create was audited
  CHECK_EQ(rc4, 0);
  CHECK(o4.find("\"audit\"") != std::string::npos);
  CHECK(o4.find(boot) == std::string::npos);
  auto [rc6, o6] = run("node list");
  CHECK_EQ(rc6, 0);
  CHECK(o6.find("node-1") != std::string::npos);
  auto [rc7, o7] = run("health");
  CHECK(o7.find("storage_integrity") == std::string::npos);  // health skips the slow verify
  CHECK(o7.find("services") != std::string::npos);
  auto [rc8, o8] = run("logout --revoke");
  CHECK_EQ(rc8, 0);
  CHECK_EQ(n.api("GET", "/api/v1/whoami", boot).first, 401u);
}
