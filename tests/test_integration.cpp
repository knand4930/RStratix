// End-to-end tests: real broker + TCP/HTTP/WebSocket listeners on ephemeral ports.
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/websocket.hpp>
#include <fstream>
#include <map>
#include <mutex>
#include <set>

#include "fixture.hpp"

using namespace rstratix;
namespace beast = boost::beast;
namespace json = boost::json;
using namespace std::chrono_literals;

namespace {

std::pair<unsigned, std::string> http_req(std::uint16_t port, boost::beast::http::verb verb, const std::string& target,
                                          const std::string& body = {}, const std::string& token = {},
                                          const std::string& content_type = "application/json") {
  asio::io_context io;
  beast::tcp_stream s(io);
  s.connect(asio::ip::tcp::endpoint(asio::ip::make_address("127.0.0.1"), port));
  beast::http::request<beast::http::string_body> req{verb, target, 11};
  req.set(beast::http::field::host, "localhost");
  if (!token.empty()) req.set(beast::http::field::authorization, "Bearer " + token);
  if (!body.empty()) {
    req.set(beast::http::field::content_type, content_type);
    req.body() = body;
  }
  req.prepare_payload();
  beast::http::write(s, req);
  beast::flat_buffer buf;
  beast::http::response<beast::http::string_body> res;
  beast::http::read(s, buf, res);
  return {res.result_int(), res.body()};
}

Message msg(std::string subject, std::string payload) {
  Message m;
  m.subject = std::move(subject);
  m.payload = std::move(payload);
  return m;
}

}  // namespace

TEST("integration/pub-sub, queue groups, request-reply, no responders") {
  TestServer srv;
  auto pub = srv.client();
  auto sub = srv.client();
  std::mutex mu;
  std::vector<std::string> got;
  REQUIRE_OK(sub->subscribe("greet.*", [&](Message m) {
    std::lock_guard lk(mu);
    got.push_back(m.payload);
  }));
  std::atomic<int> w1{0}, w2{0};
  REQUIRE_OK(sub->subscribe("work", [&](Message) { ++w1; }, "pool"));
  REQUIRE_OK(pub->subscribe("work", [&](Message) { ++w2; }, "pool"));
  REQUIRE_OK(sub->flush());
  auto ack = REQUIRE_OK(pub->publish(msg("greet.world", "hello")));
  CHECK_EQ(ack.subscribers, 1u);
  for (int i = 0; i < 100; ++i) REQUIRE_OK(pub->publish_async(msg("work", "x")));
  REQUIRE_OK(pub->flush());
  CHECK(rtest::eventually([&] { return w1 + w2 == 100; }));
  CHECK(w1 > 10 && w2 > 10);  // load-balanced, each message to one member
  CHECK(rtest::eventually([&] {
    std::lock_guard lk(mu);
    return got.size() == 1 && got[0] == "hello";
  }));

  auto* sp = sub.get();
  REQUIRE_OK(sub->subscribe("svc.time", [sp](Message m) {
    (void)sp->publish_async(msg(m.reply_to, "pong:" + m.payload));
  }));
  REQUIRE_OK(sub->flush());
  auto reply = REQUIRE_OK(pub->request("svc.time", "ping", 2s));
  CHECK_EQ(reply.payload, "pong:ping");
  auto none = pub->request("svc.nobody", "x", 2s);
  CHECK(!none);
  CHECK(none.error().code == Errc::no_responders);
}

TEST("integration/streams: publish, batch, fetch, long-poll, offsets") {
  TestServer srv;
  auto c = srv.client();
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "events"}, {"subjects", {"events.>"}}, {"partitions", 2}}}}));
  auto a = REQUIRE_OK(c->publish(msg("events.a", "via-subject")));
  CHECK_EQ(a.streams.size(), 1u);
  auto k = msg("events", "keyed");
  k.key = "user-1";
  auto ka = REQUIRE_OK(c->publish_stream("events", k));
  std::vector<Message> batch;
  for (int i = 0; i < 100; ++i) {
    auto m = msg("events.batch", std::to_string(i));
    m.key = "user-1";
    batch.push_back(m);
  }
  auto acks = REQUIRE_OK(c->publish_batch("events", batch));
  CHECK_EQ(acks.size(), 100u);
  for (auto& x : acks) CHECK_EQ(x.partition, ka.streams[0].partition);
  auto p = ka.streams[0].partition;
  auto msgs = REQUIRE_OK(c->fetch("events", p, 0, 1000));
  CHECK(msgs.size() >= 101);
  auto offs = REQUIRE_OK(c->offsets("events", p, -2));
  CHECK_EQ(offs.partitions, 2u);
  // long-poll: fetch at the end blocks until a new message arrives
  auto c2 = srv.client();
  std::thread later([&] {
    std::this_thread::sleep_for(150ms);
    auto m = msg("events", "late");
    m.key = "user-1";
    (void)c2->publish_stream("events", m);
  });
  auto t0 = std::chrono::steady_clock::now();
  auto waited = REQUIRE_OK(c->fetch("events", p, offs.end, 10, 1 << 20, 3000));
  auto took = std::chrono::steady_clock::now() - t0;
  later.join();
  CHECK_EQ(waited.size(), 1u);
  CHECK_EQ(waited[0].payload, "late");
  CHECK(took >= 100ms && took < 2500ms);
  auto empty = REQUIRE_OK(c->fetch("events", p, offs.end + 1, 10, 1 << 20, 100));
  CHECK(empty.empty());
}

TEST("integration/large frames: read in place across reads, stored and fetched intact") {
  // Frames of >= 64 KiB still incomplete after a read are read straight into the frame
  // buffer; sizes chosen not to align with read chunks, several frames back to back.
  TestServer srv;
  auto c = srv.client();
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "big"}, {"subjects", {"big"}}}}}));
  std::vector<std::string> sent;
  std::vector<Message> batch;
  for (std::size_t n : {65'537ul, 70'001ul, 3ul, 1'048'573ul, 200'003ul, 4'000'037ul}) {
    std::string p(n, '\0');
    for (std::size_t k = 0; k < n; ++k) p[k] = static_cast<char>(k * 31 + n);
    sent.push_back(p);
    batch.push_back(msg("big", std::move(p)));
  }
  for (std::size_t i = 0; i < 3; ++i) REQUIRE_OK(c->publish_stream("big", batch[i]));
  auto acks = REQUIRE_OK(c->publish_batch("big", std::vector<Message>(batch.begin() + 3, batch.end())));
  CHECK_EQ(acks.size(), 3u);
  std::vector<Message> got;
  for (std::uint64_t off = 0; got.size() < sent.size();) {
    auto part = REQUIRE_OK(c->fetch("big", 0, off, 10, 8 << 20));
    if (part.empty()) break;
    off = part.back().offset + 1;
    for (auto& m : part) got.push_back(std::move(m));
  }
  CHECK_EQ(got.size(), sent.size());
  for (std::size_t i = 0; i < got.size() && i < sent.size(); ++i) CHECK(got[i].payload == sent[i]);
}

TEST("integration/large deliveries by reference: subscribers and workers get every byte in order") {
  // Payloads >= 64 KiB go to subscribers as one shared message (moved when nothing
  // captures it) and are written from it with gathered writes, between small frames.
  TestServer srv;
  auto pub = srv.client();
  REQUIRE_OK(pub->admin({{"op", "stream.create"}, {"config", {{"name", "cap"}, {"subjects", {"big.cap"}}}}}));
  REQUIRE_OK(pub->admin({{"op", "queue.create"}, {"config", {{"name", "bigq"}}}}));
  auto make = [](std::size_t n, int seed) {
    std::string p(n, '\0');
    for (std::size_t k = 0; k < n; ++k) p[k] = static_cast<char>(k * 13 + seed);
    return p;
  };
  std::vector<std::string> want;
  for (int i = 0; i < 24; ++i) want.push_back(make(i % 3 == 0 ? 17 : (i % 3 == 1 ? 65'536 + i : 1'200'000 + i), i));
  std::vector<std::unique_ptr<client::Client>> subs;
  std::mutex mu;
  std::map<std::pair<int, std::string>, std::vector<std::string>> got;  // (subscriber, subject) -> payloads
  for (int s = 0; s < 3; ++s) {
    subs.push_back(srv.client());
    for (auto subj : {"big.plain", "big.cap"})
      REQUIRE_OK(subs.back()->subscribe(subj, [&, s, subj = std::string(subj)](Message m) {
        std::lock_guard lk(mu);
        got[{s, subj}].push_back(std::move(m.payload));
      }));
    REQUIRE_OK(subs.back()->flush());
  }
  auto prod = pub->event_producer(8, 2);  // batches mixing small and large messages
  std::vector<std::future<Result<std::uint32_t>>> acks;
  for (auto subj : {"big.plain", "big.cap"})
    for (auto& p : want) acks.push_back(prod->publish(msg(subj, p)));
  for (auto& f : acks) CHECK(f.get().has_value());
  CHECK(rtest::eventually([&] {
    std::lock_guard lk(mu);
    for (auto& [_, v] : got)
      if (v.size() < want.size()) return false;
    return got.size() == 6;
  }, std::chrono::seconds(20)));
  {
    std::lock_guard lk(mu);
    for (auto& [k, v] : got) {
      CHECK_EQ(v.size(), want.size());
      for (std::size_t i = 0; i < v.size() && i < want.size(); ++i) CHECK(v[i] == want[i]);
    }
  }
  // the captured copies are intact in the stream too
  auto stored = REQUIRE_OK(pub->fetch("cap", 0, 0, 100, 64 << 20));
  CHECK_EQ(stored.size(), want.size());
  for (std::size_t i = 0; i < stored.size() && i < want.size(); ++i) CHECK(stored[i].payload == want[i]);
  // queue workers: deliveries written from the queue's shared message
  for (auto& p : want) REQUIRE_OK(pub->publish_queue("bigq", msg("bigq", p)));
  auto w = srv.client();
  std::vector<std::string> jobs;
  REQUIRE_OK(w->consume("bigq", 4, [&](client::Delivery d) {
    std::lock_guard lk(mu);
    jobs.push_back(d.msg.payload);
    (void)w->ack("bigq", d.tag);  // not waiting: never blocks the delivery thread
  }));
  CHECK(rtest::eventually([&] {
    std::lock_guard lk(mu);
    return jobs.size() >= want.size();
  }, std::chrono::seconds(20)));
  std::lock_guard lk(mu);
  CHECK_EQ(jobs.size(), want.size());
  for (std::size_t i = 0; i < jobs.size() && i < want.size(); ++i) CHECK(jobs[i] == want[i]);
}

TEST("integration/queues: push consumers, nack redelivery, pull, priorities") {
  TestServer srv;
  auto c = srv.client();
  REQUIRE_OK(c->admin({{"op", "queue.create"}, {"config", {{"name", "tasks"}, {"max_priority", 5}, {"ack_wait_ms", 5000}}}}));
  std::mutex mu;
  std::vector<client::Delivery> seen;
  auto* cp = c.get();
  REQUIRE_OK(c->consume("tasks", 10, [&, cp](client::Delivery d) {
    {
      std::lock_guard lk(mu);
      seen.push_back(d);
    }
    if (d.msg.payload == "retry-me" && d.delivery_count == 1) (void)cp->nack("tasks", d.tag, true, 0);
    else (void)cp->ack("tasks", d.tag);
  }));
  for (int i = 0; i < 20; ++i) REQUIRE_OK(c->publish_queue("tasks", msg("", "t" + std::to_string(i))));
  REQUIRE_OK(c->publish_queue("tasks", msg("", "retry-me")));
  CHECK(rtest::eventually([&] {
    std::lock_guard lk(mu);
    return seen.size() == 22;
  }));
  {
    std::lock_guard lk(mu);
    int retries = 0;
    for (auto& d : seen)
      if (d.msg.payload == "retry-me") ++retries, CHECK_EQ(d.delivery_count, static_cast<std::uint32_t>(retries));
    CHECK_EQ(retries, 2);
  }
  CHECK(rtest::eventually([&] {
    auto info = REQUIRE_OK(c->admin({{"op", "queue.info"}, {"name", "tasks"}}));
    return info.as_object().at("unacked").to_number<std::uint64_t>() == 0 &&
           info.as_object().at("acked").to_number<std::uint64_t>() == 21;
  }));

  REQUIRE_OK(c->admin({{"op", "queue.create"}, {"config", {{"name", "pull"}, {"max_priority", 9}}}}));
  for (int p : {1, 9, 5}) {
    auto m = msg("", "p" + std::to_string(p));
    m.priority = static_cast<std::uint8_t>(p);
    REQUIRE_OK(c->publish_queue("pull", m));
  }
  auto got = REQUIRE_OK(c->get("pull", 3));
  CHECK_EQ(got.size(), 3u);
  CHECK_EQ(got[0].msg.payload, "p9");
  CHECK_EQ(got[2].msg.payload, "p1");
  for (auto& d : got) REQUIRE_OK(c->ack("pull", d.tag, false, true));
  CHECK(!c->ack("pull", got[0].tag, false, true));
}

TEST("integration/consumer group rebalances and commits") {
  TestServer srv;
  auto admin = srv.client();
  REQUIRE_OK(admin->admin({{"op", "stream.create"}, {"config", {{"name", "clicks"}, {"partitions", 4}}}}));
  std::vector<Message> batch;
  for (int i = 0; i < 400; ++i) {
    auto m = msg("clicks", std::to_string(i));
    m.key = "k" + std::to_string(i);
    batch.push_back(m);
  }
  REQUIRE_OK(admin->publish_batch("clicks", batch));

  std::mutex mu;
  std::set<std::string> seen;
  std::atomic<int> dupes{0};
  auto run = [&](std::stop_token st) {
    auto c = srv.client();
    client::GroupConsumerOptions o;
    o.group = "analytics";
    o.streams = {"clicks"};
    o.wait_ms = 50;
    o.session_timeout_ms = 3000;
    (void)c->run_group_consumer(o, [&](const Message& m, std::uint32_t) {
      std::lock_guard lk(mu);
      if (!seen.insert(m.payload).second) ++dupes;
      return true;
    }, st);
  };
  std::jthread a(run), b(run);
  CHECK(rtest::eventually([&] {
    std::lock_guard lk(mu);
    return seen.size() == 400;
  }, 15s));
  a.request_stop();
  b.request_stop();
  a.join();
  b.join();
  auto desc = REQUIRE_OK(admin->admin({{"op", "group.describe"}, {"group", "analytics"}}));
  std::uint64_t committed = 0;
  for (auto& o : desc.as_object().at("offsets").as_array()) committed += o.as_object().at("offset").to_number<std::uint64_t>();
  CHECK_EQ(committed, 400u);
  CHECK_EQ(dupes.load(), 0);  // cooperative rebalancing: no partition is ever read twice
}

TEST("integration/a slow handler keeps its place in the group and nothing is repeated") {
  TestServer srv;
  auto admin = srv.client();
  REQUIRE_OK(admin->admin({{"op", "stream.create"}, {"config", {{"name", "slow"}, {"partitions", 2}}}}));
  std::vector<Message> batch;
  for (int i = 0; i < 40; ++i) {
    Message m;
    m.subject = "slow";
    m.key = "k" + std::to_string(i);
    m.payload = std::to_string(i);
    batch.push_back(std::move(m));
  }
  REQUIRE_OK(admin->publish_batch("slow", batch));
  std::mutex mu;
  std::vector<std::string> seen;
  std::set<std::string> distinct;
  std::atomic<bool> fail{true};
  auto run = [&](std::stop_token st) {
    auto c = srv.client();
    client::GroupConsumerOptions o;
    o.group = "g";
    o.streams = {"slow"};
    o.wait_ms = 50;
    o.session_timeout_ms = 400;
    while (!st.stop_requested()) {
      try {
        (void)c->run_group_consumer(o, [&](const Message& m, std::uint32_t) {
          // One message takes longer than the session, a batch many times as long.
          std::this_thread::sleep_for(m.payload == "7" ? 1500ms : 60ms);
          if (m.payload == "20" && fail.exchange(false)) throw std::runtime_error("once");
          std::lock_guard lk(mu);
          seen.push_back(m.payload);
          distinct.insert(m.payload);
          return true;
        }, st);
      } catch (const std::runtime_error&) {
      }
    }
  };
  std::jthread a(run);
  std::this_thread::sleep_for(300ms);
  std::jthread b(run);  // joins while the first one works
  CHECK(rtest::eventually([&] {
    std::lock_guard lk(mu);
    return distinct.size() == 40;
  }, 20s));
  a.request_stop();
  b.request_stop();
  a.join();
  b.join();
  CHECK_EQ(seen.size(), 40u);
}

TEST("integration/authentication and authorization over TCP and HTTP") {
  rtest::TempDir authdir;
  auto file = authdir.path / "auth.json";
  {
    std::ofstream f(file);
    f << json::serialize(json::object{
        {"roles", {{"admin", {{"admin", true}}}, {"pub", {{"publish", {"allowed.>"}}, {"subscribe", {"_INBOX.>"}}}}}},
        {"users", {{{"name", "root"}, {"token", auth::hash_secret("root-token", 1000)}, {"roles", {"admin"}}},
                   {{"name", "app"}, {"password", auth::hash_secret("app-pw", 1000)}, {"roles", {"pub"}}}}}});
  }
  TestServer srv([&](Config& c) { c.auth_file = file.string(); });
  client::Options o;
  o.port = srv.tcp_port();
  auto anon = client::Client::connect(o);
  CHECK(!anon);
  CHECK(anon.error().code == Errc::unauthenticated);
  o.user = "app";
  o.password = "wrong";
  CHECK(!client::Client::connect(o));
  o.password = "app-pw";
  auto app = REQUIRE_OK(client::Client::connect(o));
  REQUIRE_OK(app->publish(msg("allowed.x", "ok")));
  auto denied = app->publish(msg("secret.x", "no"));
  CHECK(!denied);
  CHECK(denied.error().code == Errc::forbidden);
  CHECK(!app->admin({{"op", "stream.create"}, {"config", {{"name", "x"}}}}));

  CHECK_EQ(http_req(srv.http_port(), beast::http::verb::get, "/api/v1/streams").first, 401u);
  CHECK_EQ(http_req(srv.http_port(), beast::http::verb::get, "/api/v1/streams", {}, "bad").first, 401u);
  CHECK_EQ(http_req(srv.http_port(), beast::http::verb::get, "/api/v1/streams", {}, "root-token").first, 200u);
  CHECK_EQ(http_req(srv.http_port(), beast::http::verb::get, "/healthz").first, 200u);  // probes stay open
}

TEST("integration/http management api, publish and websocket gateway") {
  TestServer srv;
  auto port = srv.http_port();
  using beast::http::verb;
  auto [st, body] = http_req(port, verb::post, "/api/v1/streams", R"({"name":"web","subjects":["web.>"]})");
  CHECK_EQ(st, 200u);
  CHECK_EQ(http_req(port, verb::post, "/api/v1/publish/web.page", "raw-body", {}, "text/plain").first, 200u);
  auto [st2, body2] = http_req(port, verb::post, "/api/v1/streams/web/messages", R"({"data":"json-body","headers":{"h":"v"}})");
  CHECK_EQ(st2, 200u);
  auto [st3, msgs] = http_req(port, verb::get, "/api/v1/streams/web/messages?offset=0&max=10");
  CHECK_EQ(st3, 200u);
  auto arr = json::parse(msgs).as_object().at("messages").as_array();
  CHECK_EQ(arr.size(), 2u);
  CHECK_EQ(arr[0].as_object().at("data").as_string(), "raw-body");
  CHECK_EQ(arr[1].as_object().at("headers").as_object().at("h").as_string(), "v");
  CHECK_EQ(http_req(port, verb::get, "/api/v1/streams/nope").first, 404u);
  CHECK_EQ(http_req(port, verb::post, "/api/v1/streams", R"({"name":"bad name"})").first, 400u);
  CHECK_EQ(http_req(port, verb::put, "/api/v1/config/log_level", R"({"value":"warn"})").first, 200u);
  auto [mst, metrics] = http_req(port, verb::get, "/metrics");
  CHECK_EQ(mst, 200u);
  CHECK(metrics.find("rstratix_messages_published_total") != std::string::npos);
  CHECK(metrics.find("rstratix_stream_messages{stream=\"web\"} 2") != std::string::npos);
  auto [dst, html] = http_req(port, verb::get, "/");
  CHECK_EQ(dst, 200u);
  CHECK(html.find("<title>") != std::string::npos && html.find("RStratix") != std::string::npos);

  // WebSocket: subscribe, receive a message published over TCP, and publish back.
  asio::io_context io;
  beast::websocket::stream<beast::tcp_stream> ws(io);
  beast::get_lowest_layer(ws).connect(asio::ip::tcp::endpoint(asio::ip::make_address("127.0.0.1"), port));
  ws.handshake("localhost", "/ws");
  auto send = [&](json::object o) { ws.write(asio::buffer(json::serialize(o))); };
  auto recv = [&] {
    beast::flat_buffer b;
    ws.read(b);
    return json::parse(beast::buffers_to_string(b.data())).as_object();
  };
  send({{"op", "sub"}, {"subject", "chat.>"}, {"sid", 7}, {"id", 1}});
  CHECK_EQ(recv().at("type").as_string(), "ok");
  auto c = srv.client();
  REQUIRE_OK(c->publish(msg("chat.room1", "hi from tcp")));
  auto m = recv();
  CHECK_EQ(m.at("type").as_string(), "msg");
  CHECK_EQ(m.at("sid").as_int64(), 7);
  CHECK_EQ(m.at("data").as_string(), "hi from tcp");
  send({{"op", "pub"}, {"subject", "chat.room2"}, {"data", "hi from ws"}, {"id", 2}});
  bool acked = false, echoed = false;
  for (int i = 0; i < 2; ++i) {
    auto r = recv();
    if (r.at("type") == "ok") acked = true;
    if (r.at("type") == "msg" && r.at("data") == "hi from ws") echoed = true;
  }
  CHECK(acked && echoed);
  ws.close(beast::websocket::close_code::normal);
}

TEST("integration/rate limiting applies backpressure") {
  TestServer srv([](Config& c) {
    c.publish_rate = 200;
    c.publish_burst = 10;
  });
  auto c = srv.client();
  auto t0 = std::chrono::steady_clock::now();
  for (int i = 0; i < 60; ++i) REQUIRE_OK(c->publish(msg("rl.x", "x")));
  auto took = std::chrono::steady_clock::now() - t0;
  CHECK(took >= 200ms);  // (60-10)/200 s = 250 ms
}

TEST("integration/client batching: queue batch, adaptive producer, ack batcher, batched delivery") {
  TestServer s;
  auto c = s.client();
  REQUIRE_OK(c->admin({{"op", "queue.create"}, {"config", {{"name", "bq"}, {"max_length", 1000}, {"overflow", "reject_publish"}}}}));
  // explicit batch: a result per message, overflow refused per message
  std::vector<Message> ms;
  for (int i = 0; i < 5; ++i) {
    Message m;
    m.payload = "b" + std::to_string(i);
    ms.push_back(m);
  }
  auto r = REQUIRE_OK(c->publish_queue_batch("bq", ms));
  CHECK_EQ(r.size(), 5u);
  for (auto& x : r) CHECK(x.has_value());
  // adaptive producer from several threads: every publish completes with a sequence
  auto prod = c->queue_producer("bq", 200, 2);
  std::atomic<int> ok{0}, bad{0};
  std::vector<std::thread> ts;
  for (int t = 0; t < 4; ++t)
    ts.emplace_back([&, t] {
      std::vector<std::future<Result<std::uint64_t>>> fs;
      for (int i = 0; i < 200; ++i) {
        Message m;
        m.payload = std::format("p{}-{}", t, i);
        fs.push_back(prod->publish(std::move(m)));
      }
      for (auto& f : fs) (f.get() ? ok : bad)++;
    });
  for (auto& t : ts) t.join();
  CHECK_EQ(ok.load(), 800);
  CHECK_EQ(bad.load(), 0);
  // adaptive stream producer: offsets are unique and the stream holds every message
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "bs"}, {"partitions", 1}}}}));
  auto sp = c->stream_producer("bs", 100, 2);
  std::vector<std::future<Result<client::Client::StreamProducer::Ack>>> sfs;
  for (int i = 0; i < 500; ++i) {
    Message m;
    m.payload = "s" + std::to_string(i);
    sfs.push_back(sp->publish(std::move(m)));
  }
  std::set<std::uint64_t> offsets;
  for (auto& f : sfs)
    if (auto a = f.get()) offsets.insert(a->offset);
  CHECK_EQ(offsets.size(), 500u);
  auto fetched = REQUIRE_OK(c->fetch("bs", 0, 0, 1000, 1 << 20, 0));
  CHECK_EQ(fetched.size(), 500u);
  if (fetched.size() == 500u) CHECK_EQ(fetched[499].payload, "s499");  // order kept across batches
  // the queue is now full (805 + 195 more allowed); a batch beyond the limit is refused per message
  std::vector<Message> over(200);
  for (auto& m : over) m.payload = "x";
  auto r2 = REQUIRE_OK(c->publish_queue_batch("bq", over));
  int refused = 0;
  for (auto& x : r2) refused += !x.has_value();
  CHECK_EQ(refused, 5);
  // consume everything with batched delivery hand-off and batched acks
  auto w = s.client();
  auto acker = w->ack_batcher("bq", 64);
  std::mutex mu;
  std::set<std::uint64_t> tags;
  std::atomic<int> got{0};
  REQUIRE_OK(w->consume("bq", 300, [&](client::Delivery d) {
    {
      std::lock_guard lk(mu);
      CHECK(tags.insert(d.tag).second);  // no duplicates
    }
    acker->ack(d.tag);
    ++got;
  }));
  CHECK(rtest::eventually([&] { return got.load() == 1000; }));
  CHECK(rtest::eventually([&] {
    auto info = c->admin({{"op", "queue.info"}, {"name", "bq"}});
    return info && info->as_object().at("ready").to_number<std::uint64_t>() == 0 &&
           info->as_object().at("unacked").to_number<std::uint64_t>() == 0;
  }));  // every batched ack landed
}

TEST("integration/linger: messages wait for company, full batches do not, none is forgotten") {
  using namespace std::chrono_literals;
  TestServer s;
  auto c = s.client();
  REQUIRE_OK(c->admin({{"op", "queue.create"}, {"config", {{"name", "lq"}}}}));
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "ls"}, {"subjects", {"l.>"}}, {"partitions", 1}}}}));
  auto msg = [](std::string p) {
    Message m;
    m.subject = "l.x";
    m.payload = std::move(p);
    return m;
  };
  auto ms = [](auto since) { return std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - since).count(); };
  {
    auto p = c->queue_producer("lq", 10, 4);
    p->linger(300ms);
    auto t0 = std::chrono::steady_clock::now();
    auto one = p->publish(msg("alone"));
    auto two = p->publish(msg("with it"));
    REQUIRE_OK(one.get());
    CHECK(ms(t0) >= 290);
    CHECK_EQ(REQUIRE_OK(two.get()), 1u);  // in order, in one batch
    t0 = std::chrono::steady_clock::now();
    std::vector<std::future<Result<std::uint64_t>>> fs;
    for (int i = 0; i < 20; ++i) fs.push_back(p->publish(msg("full")));
    for (auto& f : fs) REQUIRE_OK(f.get());
    CHECK(ms(t0) < 290);  // two full batches
  }
  {  // a dropped producer still sends
    auto p = c->stream_producer("ls", 100, 4);
    p->linger(50ms);
    auto f = p->publish(msg("stream"));
    p.reset();
    CHECK_EQ(REQUIRE_OK(f.get()).offset, 0u);
    auto e = c->event_producer(100, 4);
    e->linger(50ms);
    REQUIRE_OK(e->publish(msg("event")).get());
    CHECK_EQ(REQUIRE_OK(c->fetch("ls", 0, 0, 10, 1 << 20, 0)).size(), 2u);
  }
  {  // many threads, rates that do not fill batches: every publish is confirmed once
    auto p = c->queue_producer("lq", 50, 2);
    p->linger(1ms);
    std::atomic<int> ok{0};
    std::vector<std::thread> ts;
    for (int t = 0; t < 4; ++t)
      ts.emplace_back([&] {
        for (int i = 0; i < 500; ++i) {
          p->publish(msg("m"), [&](Result<std::uint64_t> r) { ok += r.has_value(); });
          if (i % 20 == 0) std::this_thread::sleep_for(1ms);
        }
      });
    for (auto& t : ts) t.join();
    CHECK(rtest::eventually([&] { return ok.load() == 2000; }));
  }
  {
    auto w = s.client();
    auto acker = w->ack_batcher("lq", 64);
    acker->linger(20ms);
    REQUIRE_OK(w->consume("lq", 300, [&](client::Delivery d) { acker->ack(d.tag); }));
    CHECK(rtest::eventually([&] {
      auto info = c->admin({{"op", "queue.info"}, {"name", "lq"}});
      return info && info->as_object().at("ready").to_number<std::uint64_t>() == 0 &&
             info->as_object().at("unacked").to_number<std::uint64_t>() == 0;
    }));
  }
  {  // closed while a message waits: refused at once, not after the hour
    auto c2 = s.client();
    auto p = c2->queue_producer("lq", 100, 4);
    p->linger(std::chrono::hours(1));
    auto f = p->publish(msg("never sent"));
    c2->close();
    CHECK(f.wait_for(5s) == std::future_status::ready);
    CHECK(!f.get().has_value());
    CHECK(!p->publish(msg("after")).get().has_value());
  }
}

TEST("integration/transactions: client publishes to a stream and a queue atomically") {
  TestServer s;
  auto c = s.client();
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "tx-s"}, {"partitions", 1}}}}));
  REQUIRE_OK(c->admin({{"op", "queue.create"}, {"config", {{"name", "tx-q"}}}}));
  std::vector<client::Client::TxnItem> items(2);
  items[0].name = "tx-s";
  items[0].msg.payload = "event";
  items[1].queue = true;
  items[1].name = "tx-q";
  items[1].msg.payload = "job";
  auto acks = REQUIRE_OK(c->publish_txn(items));
  CHECK_EQ(acks.size(), 2u);
  items[1].name = "missing";
  CHECK(!c->publish_txn(items).has_value());  // refused as a whole
  auto ev = REQUIRE_OK(c->fetch("tx-s", 0, 0, 10, 1 << 20, 0));
  CHECK_EQ(ev.size(), 1u);
  auto jobs = REQUIRE_OK(c->get("tx-q", 10));
  CHECK_EQ(jobs.size(), 1u);
}

TEST("integration/job leases over the wire: foreign acks refused, cancel_job, graceful drain") {
  TestServer s;
  auto a = s.client(), b = s.client();
  REQUIRE_OK(a->admin({{"op", "queue.create"}, {"config", {{"name", "jl"}, {"ack_wait_ms", 30000}}}}));
  Message m1;
  m1.payload = "job-1";
  REQUIRE_OK(a->publish_queue("jl", m1));
  auto got = REQUIRE_OK(a->get("jl", 1));
  CHECK_EQ(got.size(), 1u);
  auto stolen = b->ack("jl", got[0].tag, false, /*wait=*/true);
  CHECK(!stolen.has_value());  // another connection's lease
  REQUIRE_OK(a->ack("jl", got[0].tag, false, true));
  // cancel a pending job and an unknown one
  Message m2;
  m2.payload = "job-2";
  auto seq = REQUIRE_OK(a->publish_queue("jl", m2));
  CHECK_EQ(REQUIRE_OK(a->cancel_job("jl", seq)), 0);
  CHECK_EQ(REQUIRE_OK(a->cancel_job("jl", seq)), 2);
  // graceful drain: the consumer finishes what it holds, then leaves
  std::atomic<int> handled{0};
  std::mutex mu;
  std::vector<std::uint64_t> held;
  auto cid = REQUIRE_OK(a->consume("jl", 2, [&](client::Delivery d) {
    std::lock_guard lk(mu);
    held.push_back(d.tag);
  }));
  for (int i = 0; i < 4; ++i) {
    Message m;
    m.payload = "w" + std::to_string(i);
    REQUIRE_OK(a->publish_queue("jl", m));
  }
  rtest::eventually([&] {
    std::lock_guard lk(mu);
    return held.size() == 2;
  });
  std::thread worker([&] {
    std::this_thread::sleep_for(100ms);
    std::lock_guard lk(mu);
    for (auto t : held) (void)a->ack("jl", t, false, true), ++handled;
  });
  REQUIRE_OK(a->drain_consumer("jl", cid, 5s));
  worker.join();
  CHECK_EQ(handled.load(), 2);
  auto info = REQUIRE_OK(a->admin({{"op", "queue.info"}, {"name", "jl"}}));
  CHECK_EQ(info.as_object().at("ready").to_number<std::uint64_t>(), 2u);  // the rest wait for others
  CHECK_EQ(info.as_object().at("unacked").to_number<std::uint64_t>(), 0u);
}

TEST("integration/sharded queue: routing by key, per-key order, exactly once, aggregate info, restart") {
  auto dir = std::make_shared<rtest::TempDir>();
  auto run = [&](bool first) {
    TestServer s([&](Config& c) { c.data_dir = dir->str(); });
    auto c = s.client();
    if (first) {
      REQUIRE_OK(c->admin({{"op", "queue.create"}, {"config", {{"name", "sq"}, {"shards", 4}, {"ack_wait_ms", 30000}}}}));
      CHECK(!c->admin({{"op", "queue.create"}, {"config", {{"name", "bad#1"}}}}).has_value());  // '#' is reserved
      auto prod = c->queue_producer("sq", 200, 2);
      std::vector<std::future<Result<std::uint64_t>>> fs;
      for (int i = 0; i < 1000; ++i) {
        Message m;
        m.payload = std::format("j{}", i);
        if (i % 2 == 0) m.key = "k" + std::to_string(i % 10);  // half keyed
        fs.push_back(prod->publish(std::move(m)));
      }
      std::set<std::uint32_t> shards_used;
      for (auto& f : fs) shards_used.insert(tag_shard(REQUIRE_OK(f.get())));
      CHECK_EQ(shards_used.size(), 4u);
    }
    auto info = REQUIRE_OK(c->admin({{"op", "queue.info"}, {"name", "sq"}})).as_object();
    CHECK_EQ(info.at("shards").to_number<std::uint64_t>(), 4u);
    // second run: 1000 - 500 consumed - 1 acked - 1 cancelled in the first run
    const std::size_t target = first ? 500 : 498;
    CHECK_EQ(info.at("ready").to_number<std::uint64_t>(), first ? 1000u : 498u);
    auto list = REQUIRE_OK(c->admin({{"op", "queue.list"}})).as_array();
    CHECK_EQ(list.size(), 1u);  // shards are not listed separately
    // one consumer drains half: keyed messages arrive in order per key (a key always maps to
    // the same shard; with competing consumers, processing order is not the queue order)
    std::mutex mu;
    std::map<std::string, std::vector<int>> per_key;
    std::set<std::string> seen;
    std::size_t dups = 0, got = 0;
    std::vector<std::unique_ptr<client::Client>> ws;
    std::vector<std::shared_ptr<client::Client::AckBatcher>> ackers;
    for (int w = 0; w < 1; ++w) {
      auto cl = s.client();
      auto acker = cl->ack_batcher("sq", 64);
      REQUIRE_OK(cl->consume("sq", 50, [&, acker, target](client::Delivery d) {
        std::lock_guard lk(mu);
        if (got >= target) return;  // leave the rest for after the restart (unacked: redelivered)
        ++got;
        if (!seen.insert(d.msg.payload).second) ++dups;
        if (!d.msg.key.empty()) per_key[d.msg.key].push_back(std::stoi(d.msg.payload.substr(1)));
        acker->ack(d.tag);
      }));
      ackers.push_back(acker);
      ws.push_back(std::move(cl));
    }
    bool drained = rtest::eventually([&] {
      std::lock_guard lk(mu);
      return got >= target;
    }, 10s);
    CHECK(drained);
    std::this_thread::sleep_for(300ms);
    CHECK_EQ(dups, 0u);
    for (auto& [k, v] : per_key) CHECK(std::is_sorted(v.begin(), v.end()));
    ws.clear();  // consumers gone: their unacked jobs are requeued
    if (!first) {
      auto left = REQUIRE_OK(c->admin({{"op", "queue.info"}, {"name", "sq"}})).as_object();
      CHECK_EQ(left.at("ready").to_number<std::uint64_t>() + left.at("unacked").to_number<std::uint64_t>(), 0u);
    }
    // get, cancel by tag, and a foreign ack across shards
    if (first) {
      auto g = REQUIRE_OK(c->get("sq", 3));
      CHECK_EQ(g.size(), 3u);
      auto other = s.client();
      CHECK(!other->ack("sq", g[0].tag, false, true).has_value());
      REQUIRE_OK(c->ack("sq", g[0].tag, false, true));
      CHECK_EQ(REQUIRE_OK(c->cancel_job("sq", g[1].tag)), 1);
    }
  };
  run(true);
  run(false);  // after a restart: the shards come back with their data
}

TEST("integration/client: connect to an unreachable host ends within connect_timeout") {
  // 192.0.2.0/24 (TEST-NET-1) is never routed: SYNs vanish or the route is refused at once.
  client::Options o;
  o.host = "192.0.2.1";
  o.port = 7420;
  o.connect_timeout = std::chrono::milliseconds(700);
  auto t0 = std::chrono::steady_clock::now();
  auto c = client::Client::connect(o);
  auto took = std::chrono::steady_clock::now() - t0;
  CHECK(!c);
  CHECK(took < std::chrono::milliseconds(2500));
}

TEST("integration/closing a client delivers the acks it has sent without waiting") {
  TestServer srv;
  auto c = srv.client();
  REQUIRE_OK(c->admin({{"op", "queue.create"}, {"config", {{"name", "q"}}}}));
  Message m;
  m.payload = "job";
  for (int round = 0; round < 50; ++round) {
    for (int i = 0; i < 40; ++i) REQUIRE_OK(c->publish_queue("q", m));
    auto w = srv.client();
    auto got = REQUIRE_OK(w->get("q", 40));
    CHECK_EQ(got.size(), 40u);
    for (auto& d : got) REQUIRE_OK(w->ack("q", d.tag));
    w.reset();
    CHECK(rtest::eventually([&] {
      auto i = srv.broker->queue("q")->info();
      return i["unacked"].to_number<int>() == 0;
    }));
    CHECK_EQ(srv.broker->queue("q")->depth(), 0u);
  }
}
