// Queues over HTTP and WebSocket, and federation, on three nodes: the same rules as over TCP.
#include <boost/asio.hpp>
#include <boost/beast.hpp>
#include <boost/beast/websocket.hpp>
#include <set>
#include <thread>

#include "fixture.hpp"
#include "rstratix/net/http_client.hpp"
#include "trio_fixture.hpp"

using namespace rstratix;
using namespace std::chrono_literals;
namespace json = boost::json;
namespace beast = boost::beast;
using trio::Trio;

namespace {

struct Reply {
  unsigned status = 0;
  json::object body;
};
Reply call(std::uint16_t port, const std::string& method, const std::string& path, const std::string& body = {},
           std::vector<std::pair<std::string, std::string>> headers = {}) {
  net::HttpClientRequest r;
  r.url = std::format("http://127.0.0.1:{}/api/v1{}", port, path);
  r.method = method;
  r.body = body;
  r.headers = std::move(headers);
  if (r.headers.empty() || r.headers.front().first != "Content-Type") r.headers.emplace_back("Content-Type", "text/plain");
  r.timeout = 25s;
  auto x = REQUIRE_OK(net::http_fetch(r));
  auto v = json::parse(x.body);
  return {x.status, v.is_object() ? v.as_object() : json::object{}};
}
std::string text(const json::object& o, const char* k) { return std::string(o.at(k).as_string()); }
std::multiset<std::string> jobs(Trio& t, int i) {
  std::multiset<std::string> out;
  if (auto q = t.rt[i]->broker().queue("q"))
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
int leader(Trio& t) {
  int l = -1;
  CHECK(rtest::eventually([&] {
    for (int i = 0; i < 3; ++i)
      if (t.rt[i])
        if (auto* R = t.rt[i]->http()->replication(); R && R->leader("q").local) return l = i, true;
    return false;
  }, 20s));
  return l;
}
void create(Trio& t, json::object more = {}) {
  json::object c{{"name", "q"}, {"replicas", 3}, {"ack_wait_ms", 60'000}};
  for (auto& [k, v] : more) c[k] = v;
  REQUIRE_OK(t.client()->admin({{"op", "queue.create"}, {"config", c}}));
  CHECK(rtest::eventually([&] {
    for (int i = 0; i < 3; ++i)
      if (auto* R = t.rt[i]->http()->replication(); !t.rt[i]->broker().queue("q") || !R->leader("q").id) return false;
    return true;
  }, 20s));
}

struct Ws {
  asio::io_context io;
  beast::websocket::stream<beast::tcp_stream> ws{io};
  explicit Ws(std::uint16_t port) {
    beast::get_lowest_layer(ws).connect(asio::ip::tcp::endpoint(asio::ip::make_address("127.0.0.1"), port));
    ws.handshake("localhost", "/ws");
  }
  void send(json::object o) { ws.write(asio::buffer(json::serialize(o))); }
  json::object recv() {  // fails the test instead of waiting for ever
    beast::flat_buffer b;
    boost::system::error_code out = asio::error::would_block;
    beast::get_lowest_layer(ws).expires_after(25s);
    ws.async_read(b, [&](boost::system::error_code ec, std::size_t) { out = ec; });
    io.restart();
    io.run();
    beast::get_lowest_layer(ws).expires_never();
    if (out) return json::object{{"type", "none: " + out.message()}};
    return json::parse(beast::buffers_to_string(b.data())).as_object();
  }
};

}  // namespace

TEST("http/replicated queue: published on every node, read and settled on the leader, also after a failover") {
  Trio t;
  create(t);
  std::multiset<std::string> want;
  std::set<std::uint64_t> seqs;
  for (int k = 0; k < 5; ++k)
    for (int i = 0; i < 3; ++i) {
      auto job = std::format("{}-{}", k, i);
      auto r = call(t.rt[i]->http_port(), "POST", "/queues/q/messages", json::serialize(json::object{{"data", job}, {"subject", "other"}}),
                    {{"Content-Type", "application/json"}});
      CHECK_EQ(r.status, 200u);
      seqs.insert(r.body.at("seq").to_number<std::uint64_t>());
      want.insert(job);
    }
  CHECK_EQ(seqs.size(), 15u);
  CHECK(all_hold(t, want));

  auto l = leader(t);
  auto lead = t.rt[l]->http_port(), other = t.rt[(l + 1) % 3]->http_port();
  for (const char* path : {"/", "/x", "/api", "/api/v1", "/api/v1/queues", "/api/v1/queues/q", "/api/v1/queues/q/ack", "/api/v1/queues//messages"}) {
    net::HttpClientRequest r;  // short and incomplete paths
    r.url = std::format("http://127.0.0.1:{}{}", lead, path);
    r.method = "POST";
    r.body = "x";
    CHECK(REQUIRE_OK(net::http_fetch(r)).status < 500);
  }
  // another copy hands out nothing and settles nothing
  auto no = call(other, "GET", "/queues/q/messages?max=5");
  CHECK_EQ(no.status, 503u);
  CHECK(text(no.body, "message").find("not_leader") != std::string::npos);

  auto got = call(lead, "GET", "/queues/q/messages?max=9").body.at("messages").as_array();
  CHECK_EQ(got.size(), 9u);
  auto tag = [&](std::size_t i) { return got[i].as_object().at("tag").to_number<std::uint64_t>(); };
  auto data = [&](std::size_t i) { return text(got[i].as_object(), "data"); };
  CHECK_EQ(call(other, "POST", std::format("/queues/q/ack/{}", tag(0))).status, 503u);
  CHECK(all_hold(t, want));
  CHECK_EQ(call(lead, "POST", std::format("/queues/q/ack/{}", tag(0))).status, 200u);
  CHECK_EQ(call(lead, "POST", std::format("/queues/q/ack/{}", tag(0))).status, 404u);  // settled already
  CHECK_EQ(call(lead, "POST", std::format("/queues/q/ack/{}?multiple=true", tag(3))).status, 200u);
  CHECK_EQ(call(lead, "POST", std::format("/queues/q/term/{}", tag(4))).status, 200u);
  for (std::size_t i = 0; i <= 4; ++i) want.erase(data(i));
  {
    auto w = t.direct(l);  // the same over TCP
    auto d = REQUIRE_OK(w->get("q", 1));
    REQUIRE_OK(w->term("q", d.at(0).tag));
    want.erase(d.at(0).msg.payload);
  }
  CHECK(all_hold(t, want));  // an acknowledgement counts on every copy
  CHECK_EQ(call(lead, "POST", std::format("/queues/q/nack/{}?delay_ms=0", tag(5))).status, 200u);

  t.stop(l);
  auto next = t.rt[leader(t)]->http_port();
  std::multiset<std::string> rest;
  CHECK(rtest::eventually([&] {
    auto r = call(next, "GET", "/queues/q/messages?max=20");
    if (r.status == 200)
      for (auto& m : r.body.at("messages").as_array()) rest.insert(text(m.as_object(), "data"));
    return rest.size() >= want.size();
  }, 20s));
  CHECK(rest == want);  // nothing that was settled comes back
}

TEST("http/replicated queue: a repeated id is stored once, a full queue refuses, many at once") {
  Trio t;
  create(t, {{"dedup_window_ms", 60'000}, {"max_length", 41}, {"overflow", "reject_publish"}});
  for (int k = 0; k < 6; ++k) CHECK_EQ(call(t.rt[k % 3]->http_port(), "POST", "/queues/q/messages", "once", {{"X-RStratix-Msg-Id", "a"}}).status, 200u);
  CHECK(all_hold(t, {"once"}));
  std::atomic<int> ok{0};
  {
    std::vector<std::jthread> ts;
    for (int w = 0; w < 8; ++w)
      ts.emplace_back([&, w] {
        for (int k = 0; k < 5; ++k) ok += call(t.rt[w % 3]->http_port(), "POST", "/queues/q/messages", std::format("{}/{}", w, k)).status == 200;
      });
  }
  CHECK_EQ(ok.load(), 40);
  CHECK(rtest::eventually([&] { return jobs(t, 0).size() == 41 && jobs(t, 1).size() == 41 && jobs(t, 2).size() == 41; }, 20s));
  for (int i = 0; i < 3; ++i) CHECK_EQ(call(t.rt[i]->http_port(), "POST", "/queues/q/messages", "more").status, 429u);
}

TEST("websocket/replicated queue: the leader serves it, acknowledgements reach every copy, a consumer hears of a new leader") {
  Trio t;
  create(t);
  auto c = t.client();
  std::multiset<std::string> want;
  for (int i = 0; i < 4; ++i) {
    Message m;
    m.payload = std::to_string(i);
    REQUIRE_OK(c->publish_queue("q", m));
    want.insert(m.payload);
  }
  auto l = leader(t);
  {
    Ws f(t.rt[(l + 1) % 3]->http_port());
    f.send({{"op", "consume"}, {"queue", "q"}, {"id", 1}});
    auto r = f.recv();
    CHECK_EQ(text(r, "type"), "error");
    CHECK(text(r, "message").find("not_leader") != std::string::npos);
  }
  Ws w(t.rt[l]->http_port());
  w.send({{"op", "consume"}, {"queue", "q"}, {"prefetch", 4}, {"id", 1}});
  std::vector<std::pair<std::uint64_t, std::string>> held;
  for (int i = 0; i < 5; ++i) {
    auto r = w.recv();
    if (text(r, "type") == "deliver") held.emplace_back(r.at("tag").to_number<std::uint64_t>(), text(r, "data"));
  }
  CHECK_EQ(held.size(), 4u);
  if (held.size() < 4) return;
  w.send({{"op", "ack"}, {"queue", "q"}, {"tag", held[0].first}, {"id", "x"}});
  auto r = w.recv();
  CHECK_EQ(text(r, "type"), "ok");
  CHECK_EQ(text(r, "id"), "x");
  want.erase(held[0].second);
  CHECK(all_hold(t, want));
  // the leadership goes to another node while this one stays up
  auto* R = t.rt[l]->http()->replication();
  REQUIRE_OK(t.direct(l)->admin({{"op", "replication.transfer"}, {"name", "q"}, {"to", (l + 1) % 3 + 1}}));
  r = w.recv();
  CHECK_EQ(text(r, "type"), "canceled");
  CHECK_EQ(text(r, "queue"), "q");
  CHECK(!R->leader("q").local);
  CHECK(all_hold(t, want));
}

TEST("http, websocket/sharded queue: jobs of every shard are read and settled") {
  TestServer s;
  QueueConfig q;
  q.name = "sh";
  q.shards = 4;
  REQUIRE_OK(s.broker->create_queue(q));
  auto fill = [&] {
    for (int i = 0; i < 40; ++i) CHECK_EQ(call(s.http_port(), "POST", "/queues/sh/messages", std::to_string(i), {{"X-RStratix-Key", std::to_string(i)}}).status, 200u);
  };
  auto depth = [&] {
    std::size_t n = 0;
    for (auto& x : s.broker->shards("sh")) n += x->info().at("ready").to_number<std::size_t>() + x->info().at("unacked").to_number<std::size_t>();
    return n;
  };
  fill();
  std::set<std::string> seen;
  for (int i = 0; i < 20 && seen.size() < 40; ++i) {
    auto r = call(s.http_port(), "GET", "/queues/sh/messages?max=7");
    for (auto& m : r.body.at("messages").as_array()) {
      seen.insert(text(m.as_object(), "data"));
      CHECK_EQ(call(s.http_port(), "POST", std::format("/queues/sh/ack/{}", m.as_object().at("tag").to_number<std::uint64_t>())).status, 200u);
    }
  }
  CHECK_EQ(seen.size(), 40u);
  CHECK_EQ(depth(), 0u);
  fill();
  seen.clear();
  Ws w(s.http_port());
  w.send({{"op", "consume"}, {"queue", "sh"}, {"prefetch", 3}});
  for (int i = 0; i < 200 && (seen.size() < 40 || depth()); ++i) {
    auto r = w.recv();
    if (text(r, "type").starts_with("none")) break;
    if (text(r, "type") != "deliver") continue;
    CHECK_EQ(text(r, "queue"), "sh");
    seen.insert(text(r, "data"));
    w.send({{"op", "ack"}, {"queue", "sh"}, {"tag", r.at("tag")}});
  }
  CHECK_EQ(seen.size(), 40u);
  CHECK(rtest::eventually([&] { return depth() == 0; }, 5s));
}

TEST("federation/into a replicated queue: from any node, while it is full and while its leader changes") {
  TestServer far;
  QueueConfig jobsq;
  jobsq.name = "jobs";
  REQUIRE_OK(far.broker->create_queue(jobsq));
  StreamConfig sc;
  sc.name = "events";
  REQUIRE_OK(far.broker->create_stream(sc));
  Trio t;
  create(t, {{"max_length", 300}, {"overflow", "reject_publish"}, {"dedup_window_ms", 600'000}});
  auto l = leader(t);
  auto here = (l + 1) % 3;  // not the leader
  for (int i = 0; i < 700; ++i) {
    Message m;
    m.payload = "j" + std::to_string(i);
    REQUIRE_OK(far.broker->publish_queue("jobs", m));
  }
  for (int i = 0; i < 300; ++i) {
    Message m;
    m.payload = "s" + std::to_string(i);
    REQUIRE_OK(far.broker->publish_stream("events", m, std::nullopt));
  }
  auto add = [&](const char* name, const char* kind, const char* source) {
    REQUIRE_OK(t.direct(here)->admin({{"op", "federation.create"},
                                      {"config", {{"name", name}, {"port", far.tcp_port()}, {"source_kind", kind}, {"source", source},
                                                  {"destination_kind", "queue"}, {"destination", "q"}, {"batch", 200}}}}));
  };
  add("shovel", "queue", "jobs");
  // Full: what does not fit stays on the other side. A node that does not lead judges by its
  // own copy, which can be a moment behind, so the limit may be passed by a little.
  auto left = [&] {
    auto info = far.broker->queue("jobs")->info();
    return info.at("ready").to_number<std::size_t>() + info.at("unacked").to_number<std::size_t>();
  };
  CHECK(rtest::eventually([&] { return jobs(t, here).size() >= 300; }, 20s));
  std::size_t held = 0;
  CHECK(rtest::eventually([&] {  // it stands still
    auto before = std::exchange(held, jobs(t, here).size());
    std::this_thread::sleep_for(300ms);
    return before == held && held + left() == 700;
  }, 20s));
  CHECK(held >= 300 && held < 500);
  add("source", "stream", "events");

  std::multiset<std::string> seen;
  std::atomic<bool> stop{false};
  std::mutex mu;
  std::jthread worker([&] {
    while (!stop)
      for (int i = 0; i < 3 && !stop; ++i) {
        auto port = i == l ? 0 : t.rt[i]->http_port();  // `l` is stopped below
        if (!port) {
          std::this_thread::sleep_for(5ms);
          continue;
        }
        auto r = call(port, "GET", "/queues/q/messages?max=50");
        if (r.status != 200) continue;
        for (auto& m : r.body.at("messages").as_array())
          if (call(port, "POST", std::format("/queues/q/ack/{}", m.as_object().at("tag").to_number<std::uint64_t>())).status == 200) {
            std::lock_guard lk(mu);
            seen.insert(text(m.as_object(), "data"));
          }
      }
  });
  t.stop(l);
  CHECK(rtest::eventually([&] {
    std::lock_guard lk(mu);
    return std::set<std::string>(seen.begin(), seen.end()).size() == 1000;
  }, 60s));
  stop = true;
  worker.join();
  CHECK_EQ(seen.size(), 1000u);  // each once: the ids are recognised
  CHECK(rtest::eventually([&] { return far.broker->queue("jobs")->depth() == 0; }, 10s));
}
