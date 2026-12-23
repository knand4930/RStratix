// Connectors: a file into a stream exactly once, a stream to an HTTP receiver that fails.
#include <boost/asio.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <fstream>
#include <mutex>

#include "fixture.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/connect/connector.hpp"
#include "trio_fixture.hpp"

using namespace rstratix;
using namespace rstratix::connect;
using namespace std::chrono_literals;
namespace json = boost::json;
namespace bhttp = boost::beast::http;

namespace {

// Answers every request with the status that `answer` gives.
class Receiver {
 public:
  struct Got {
    std::string id, key, body;
  };
  explicit Receiver(std::function<unsigned(const Got&)> answer) : answer_(std::move(answer)), acc_(io_, {boost::asio::ip::make_address("127.0.0.1"), 0}) {
    accept();
    for (int i = 0; i < 2; ++i) threads_.emplace_back([this] { io_.run(); });
  }
  ~Receiver() {
    io_.stop();
    for (auto& t : threads_) t.join();
  }
  std::string url() const { return std::format("http://127.0.0.1:{}/in", acc_.local_endpoint().port()); }
  std::vector<Got> accepted() {
    std::lock_guard lk(mu_);
    return ok_;
  }

 private:
  void accept() {
    acc_.async_accept([this](boost::system::error_code e, boost::asio::ip::tcp::socket s) {
      if (e) return;
      boost::system::error_code ec;
      boost::beast::flat_buffer buf;
      bhttp::request<bhttp::string_body> rq;
      bhttp::read(s, buf, rq, ec);
      if (!ec) {
        Got g{std::string(rq["Idempotency-Key"]), std::string(rq["X-Message-Key"]), rq.body()};
        std::lock_guard lk(mu_);
        auto st = answer_(g);
        if (st >= 200 && st < 300) ok_.push_back(g);
        if (st) {
          bhttp::response<bhttp::string_body> rs{static_cast<bhttp::status>(st), 11};
          rs.prepare_payload();
          bhttp::write(s, rs, ec);
        }  // 0: hangs up without an answer
      }
      accept();
    });
  }
  std::function<unsigned(const Got&)> answer_;
  boost::asio::io_context io_;
  boost::asio::ip::tcp::acceptor acc_;
  std::mutex mu_;
  std::vector<Got> ok_;
  std::vector<std::thread> threads_;
};

ConnectorConfig config(const json::object& o) { return REQUIRE_OK(ConnectorConfig::from_json(o)); }
client::ClusterOptions at(const TestServer& s) {
  client::ClusterOptions o;
  o.endpoints = {std::format("127.0.0.1:{}", s.tcp_port())};
  return o;
}
std::vector<std::string> payloads(Stream& s) {
  std::vector<std::string> v;
  for (std::uint32_t p = 0; p < s.partition_count(); ++p)
    for (auto& m : REQUIRE_OK(s.fetch(p, 0, 1'000'000, 256 << 20))) v.push_back(m.payload);
  return v;
}

}  // namespace

TEST("connect/file source: every line once, in order, however often it is interrupted") {
  TestServer s;
  auto c = s.client();
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "lines"}, {"partitions", 3}, {"producer_sequences", true}}}}));
  auto file = s.dir.path / "in.log";
  std::ofstream out(file);
  std::vector<std::string> want;
  auto cfg = config({{"name", "f"}, {"type", "source:file"}, {"stream", "lines"}, {"batch", 7}, {"settings", {{"path", file.string()}}}});
  std::mt19937 rng(7);
  for (int round = 0; round < 40; ++round) {
    for (int i = 0; i < 50; ++i) {
      want.push_back(std::format("line {} {}", want.size(), std::string(rng() % 200, 'x')));
      out << want.back() << (i % 5 ? "\n" : "\r\n");
      if (i % 9 == 0) out << "\n";  // empty lines are skipped
    }
    out.flush();
    Runner r(at(s), {cfg});
    std::this_thread::sleep_for(std::chrono::milliseconds(rng() % 12));
  }
  out << "not finished yet";
  out.flush();
  Runner r(at(s), {cfg});
  auto stream = s.broker->stream("lines");
  CHECK(rtest::eventually([&] { return payloads(*stream).size() >= want.size(); }, 20s));
  std::this_thread::sleep_for(300ms);
  CHECK(payloads(*stream) == want);
  out << ", now it is\n";
  out.flush();
  CHECK(rtest::eventually([&] { return payloads(*stream).back() == "not finished yet, now it is"; }));
  // A file that was cut is an error, not a new beginning.
  std::filesystem::resize_file(file, 10);
  CHECK(rtest::eventually([&] {
    auto st = r.status();
    return st[0].as_object()["state"] == "failing" && jsonu::str(st[0].as_object(), "error").contains("cut or replaced");
  }));
  CHECK_EQ(payloads(*stream).size(), want.size() + 1);
}

TEST("connect/http sink: failures are repeated, refusals set aside, nothing is lost") {
  TestServer s;
  auto c = s.client();
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "ev"}, {"partitions", 4}}}}));
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "dead"}}}}));
  for (int i = 0; i < 400; ++i) {
    Message m;
    m.key = "k" + std::to_string(i);
    m.payload = i % 50 == 3 ? "bad " + std::to_string(i) : "good " + std::to_string(i);
    REQUIRE_OK(c->publish_stream("ev", m));
  }
  std::mt19937 rng(3);
  Receiver rx([&](const Receiver::Got& g) -> unsigned {
    if (g.body.starts_with("bad")) return 422;
    switch (rng() % 6) {
      case 0: return 503;
      case 1: return 0;
      default: return 204;
    }
  });
  auto cfg = config({{"name", "h"}, {"type", "sink:http"}, {"stream", "ev"}, {"tasks", 2}, {"batch", 10}, {"retry_min_ms", 1}, {"retry_max_ms", 5},
                     {"dead_letter_stream", "dead"}, {"settings", {{"url", rx.url()}, {"timeout_ms", 2000}}}});
  std::set<std::string> ids;
  auto complete = [&] {
    ids.clear();
    for (auto& g : rx.accepted()) {
      ids.insert(g.id);
      CHECK_EQ("good " + g.key.substr(1), g.body);
    }
    return ids.size() == 392;
  };
  for (int i = 0; i < 5; ++i) {  // stopped in the middle
    Runner r(at(s), {cfg});
    std::this_thread::sleep_for(100ms);
  }
  Runner r(at(s), {cfg});
  CHECK(rtest::eventually(complete, 60s));
  CHECK(rtest::eventually([&] { return payloads(*s.broker->stream("dead")).size() == 8; }, 20s));
  auto dead = REQUIRE_OK(s.broker->stream("dead")->fetch(0, 0, 100, 1 << 20));
  CHECK(dead[0].header("x-connect-source") != nullptr);
  CHECK_EQ(*dead[0].header("x-connect-error"), "HTTP status 422");
}

TEST("connect/sink without a dead letter stream stops at a refused message") {
  TestServer s;
  auto c = s.client();
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "ev"}}}}));
  for (auto p : {"a", "bad", "b"}) {
    Message m;
    m.payload = p;
    REQUIRE_OK(c->publish_stream("ev", m));
  }
  std::atomic<bool> repaired{false};
  Receiver rx([&](const Receiver::Got& g) -> unsigned { return g.body == "bad" && !repaired ? 400 : 200; });
  Runner r(at(s), {config({{"name", "h"}, {"type", "sink:http"}, {"stream", "ev"}, {"retry_min_ms", 20}, {"retry_max_ms", 50}, {"settings", {{"url", rx.url()}}}})});
  CHECK(rtest::eventually([&] { return jsonu::str(r.status()[0].as_object(), "error").contains("ev/0/1 was refused"); }));
  for (auto& g : rx.accepted()) CHECK(g.body != "b");
  repaired = true;
  CHECK(rtest::eventually([&] {
    auto got = rx.accepted();
    return !got.empty() && got.back().body == "b";
  }, 30s));
}

TEST("connect/file source on a cluster goes on after the leader is lost") {
  trio::Trio t;
  auto c = t.client();
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "lines"}, {"replicas", 3}, {"producer_sequences", true}}}}));
  int l = t.leader("lines");
  auto file = t.dirs[4].path / "in.log";
  std::ofstream out(file);
  std::vector<std::string> want;
  auto write = [&](int n) {
    for (int i = 0; i < n; ++i) out << want.emplace_back("l" + std::to_string(want.size())) << "\n";
    out.flush();
  };
  client::ClusterOptions o;
  for (int i = 0; i < 3; ++i) o.endpoints.push_back(t.client_addr(i));
  o.client.request_timeout = 3s;
  Runner r(o, {config({{"name", "f"}, {"type", "source:file"}, {"stream", "lines"}, {"batch", 20}, {"settings", {{"path", file.string()}}}})});
  write(2000);
  std::this_thread::sleep_for(50ms);
  t.stop(l);
  write(1000);
  int n = t.leader("lines");
  CHECK(rtest::eventually([&] { return payloads(*t.stream(n, "lines")).size() >= want.size(); }, 40s));
  CHECK(payloads(*t.stream(n, "lines")) == want);
}

TEST("connect/configuration mistakes are found before anything runs") {
  auto bad = [](const json::object& o) { return !ConnectorConfig::from_json(o); };
  CHECK(bad({{"type", "source:file"}, {"stream", "s"}}));
  CHECK(bad({{"name", "a:b"}, {"type", "source:file"}, {"stream", "s"}}));
  CHECK(bad({{"name", "a"}, {"type", "file"}, {"stream", "s"}}));
  CHECK(bad({{"name", "a"}, {"type", "source:file"}, {"stream", "s"}, {"strem", 1}}));
  auto refused = [](const json::object& o) {
    try {
      Runner::check({config(o)});
      return false;
    } catch (const std::exception&) {
      return true;
    }
  };
  CHECK(refused({{"name", "a"}, {"type", "source:nothing"}, {"stream", "s"}}));
  CHECK(refused({{"name", "a"}, {"type", "source:file"}, {"stream", "s"}}));
  CHECK(refused({{"name", "a"}, {"type", "sink:http"}, {"stream", "s"}, {"settings", {{"url", "nonsense"}}}}));
  CHECK(refused({{"name", "a"}, {"type", "sink:http"}, {"stream", "s"}, {"settings", {{"url", "http://h/"}, {"headers", {{"X", "a\r\nb: c"}}}}}}));
}

namespace {
json::object create(const std::string& name, int partitions, json::object more = {}) {
  more["name"] = name;
  more["partitions"] = partitions;
  return {{"op", "stream.create"}, {"config", more}};
}
Message event(const std::string& key, std::int64_t t, std::int64_t amount) {
  Message m;
  m.key = key;
  m.payload = json::serialize(json::object{{"at", t}, {"amount", amount}});
  return m;
}
// Orders of 20 keys whose times go up and down a little.
struct Orders {
  std::mt19937 rng{11};
  std::map<std::string, std::int64_t> count, sum;  // by "key@window"
  std::int64_t t = 1'700'000'000'000;
  std::vector<Message> next(int n) {
    std::vector<Message> v;
    for (int i = 0; i < n; ++i) {
      t += rng() % 20;
      auto at = t - static_cast<std::int64_t>(rng() % 500);
      auto key = "k" + std::to_string(rng() % 20);
      auto amount = static_cast<std::int64_t>(rng() % 1000);
      auto w = std::format("{}@{}", key, at / 1000 * 1000);
      ++count[w];
      sum[w] += amount;
      v.push_back(event(key, at, amount));
    }
    return v;
  }
  // Closes every window: one message far in the future for every partition.
  std::vector<Message> end() {
    std::vector<Message> v;
    for (int i = 0; i < 64; ++i) v.push_back(event("end" + std::to_string(i), t + 1'000'000, 0));
    return v;
  }
};
// The results, each of which must be there once.
std::map<std::string, std::pair<std::int64_t, std::int64_t>> results(Stream& s, std::size_t* repeated = nullptr) {
  std::map<std::string, std::pair<std::int64_t, std::int64_t>> r;
  for (auto& p : payloads(s)) {
    auto o = json::parse(p).as_object();
    auto k = std::format("{}@{}", jsonu::str(o, "key"), jsonu::num(o, "start"));
    if (!r.emplace(k, std::pair{jsonu::num(o, "count"), jsonu::num(o, "sum_amount")}).second && repeated) ++*repeated;
  }
  return r;
}
json::object window(json::object more = {}) {
  json::object o{{"name", "w"}, {"type", "process:window"}, {"inputs", {"orders"}}, {"stream", "sums"}, {"time_field", "at"}, {"grace_ms", 600}, {"retry_min_ms", 5}, {"retry_max_ms", 50},
                 {"settings", {{"size_ms", 1000}, {"aggregates", {{{"op", "count"}}, {{"op", "sum"}, {"field", "amount"}}}}}}};
  for (auto& kv : more) o[kv.key()] = kv.value();
  return o;
}
void check_results(const Orders& in, Stream& out) {
  std::size_t repeated = 0;
  auto r = results(out, &repeated);
  CHECK_EQ(repeated, 0u);
  CHECK_EQ(r.size(), in.count.size());
  for (auto& [k, n] : in.count) CHECK(r[k] == std::pair(n, in.sum.at(k)));
}
}  // namespace

TEST("connect/windows equal a batch computation, however often the program is interrupted") {
  TestServer s;
  auto c = s.client();
  REQUIRE_OK(c->admin(create("orders", 3)));
  REQUIRE_OK(c->admin(create("sums", 2, {{"producer_sequences", true}})));
  // Small segments, so that the state is compacted while it is used.
  REQUIRE_OK(c->admin(create("state", 3, {{"producer_sequences", true}, {"compact", true}, {"segment_bytes", 32 << 10}})));
  auto cfg = config(window({{"batch", 2}, {"state_stream", "state"}, {"tasks", 2}}));
  Orders in;
  std::mt19937 rng(5);
  for (int round = 0; round < 60; ++round) {
    REQUIRE_OK(c->publish_batch("orders", in.next(300)));
    Runner a(at(s), {cfg});
    std::this_thread::sleep_for(std::chrono::milliseconds(rng() % 60));
    if (round % 4 == 0) {  // a second program by mistake
      Runner b(at(s), {cfg});
      std::this_thread::sleep_for(std::chrono::milliseconds(rng() % 60));
    }
    s.broker->stream("state")->compact();
  }
  REQUIRE_OK(c->publish_batch("orders", in.end()));
  Runner a(at(s), {cfg}), b(at(s), {cfg});
  auto out = s.broker->stream("sums");
  CHECK(rtest::eventually([&] { return results(*out).size() >= in.count.size(); }, 60s));
  std::this_thread::sleep_for(200ms);
  a.stop();
  b.stop();
  check_results(in, *out);
  // More was written than 1,000 steps per partition: the state came from snapshots.
  auto st = s.broker->stream("state");
  st->compact();
  bool snapshot = false;
  for (auto& m : REQUIRE_OK(st->fetch(0, 0, 1'000'000, 256 << 20))) snapshot |= m.key.starts_with("snapshot/");
  CHECK(snapshot);
  CHECK(REQUIRE_OK(st->fetch(0, 0, 1, 1 << 20)).front().offset > 0);
}

TEST("connect/windows on a cluster go on after leaders are lost") {
  trio::Trio t;
  auto c = t.client();
  REQUIRE_OK(c->admin(create("orders", 2, {{"replicas", 3}})));
  REQUIRE_OK(c->admin(create("sums", 2, {{"replicas", 3}, {"producer_sequences", true}})));
  client::ClusterOptions o;
  for (int i = 0; i < 3; ++i) o.endpoints.push_back(t.client_addr(i));
  o.client.request_timeout = 3s;
  Orders in;
  Runner r(o, {config(window({{"batch", 50}}))});
  for (int k = 0; k < 3; ++k) {
    for (int i = 0; i < 5; ++i) REQUIRE_OK(c->publish_batch("orders", in.next(300)));
    int l = t.leader(k == 1 ? "sums" : "orders");
    t.stop(l);
    for (int i = 0; i < 5; ++i) REQUIRE_OK(c->publish_batch("orders", in.next(300)));
    t.start(l);
    t.leader("orders");
  }
  REQUIRE_OK(c->publish_batch("orders", in.end()));
  auto done = [&] { return results(*t.stream(t.leader("sums"), "sums")).size() >= in.count.size(); };
  CHECK(rtest::eventually(done, 60s));
  std::this_thread::sleep_for(300ms);
  check_results(in, *t.stream(t.leader("sums"), "sums"));
}

TEST("connect/late messages, overlapping windows and aggregates") {
  TestServer s;
  auto c = s.client();
  REQUIRE_OK(c->admin(create("in", 1)));
  REQUIRE_OK(c->admin(create("out", 1, {{"producer_sequences", true}})));
  Runner r(at(s), {config({{"name", "w"}, {"type", "process:window"}, {"inputs", {"in"}}, {"stream", "out"}, {"time_field", "at"},
                           {"settings", {{"size_ms", 100}, {"advance_ms", 50}, {"aggregates", {{{"op", "min"}, {"field", "amount"}}, {{"op", "max"}, {"field", "amount"}},
                                                                                             {{"op", "avg"}, {"field", "amount"}, {"as", "mean"}}, {{"op", "count"}}}}}}})});
  Message bad;
  bad.key = "a";
  bad.payload = "no json";
  std::vector<Message> ms{event("a", 110, 4), event("a", 140, -1), bad, event("a", 160, 6), event("a", 500, 0), event("a", 120, 100)};
  REQUIRE_OK(c->publish_batch("in", ms));
  auto out = s.broker->stream("out");
  auto stat = [&](const char* k) { return jsonu::num(r.status()[0].as_object(), k); };
  CHECK(rtest::eventually([&] { return stat("records") == 6; }));
  auto got = payloads(*out);
  CHECK_EQ(got.size(), 3u);
  CHECK_EQ(got[0], R"({"key":"a","start":50,"end":150,"min_amount":-1,"max_amount":4,"mean":1.5E0,"count":2})");
  CHECK_EQ(got[1], R"({"key":"a","start":100,"end":200,"min_amount":-1,"max_amount":6,"mean":3,"count":3})");
  CHECK_EQ(got[2], R"({"key":"a","start":150,"end":250,"min_amount":6,"max_amount":6,"mean":6,"count":1})");
  CHECK_EQ(stat("late"), 1);
  CHECK_EQ(stat("skipped"), 1);
}

TEST("connect/joins equal a batch computation, however often the program is interrupted") {
  TestServer s;
  auto c = s.client();
  for (auto n : {"l", "r"}) REQUIRE_OK(c->admin(create(n, 2)));
  REQUIRE_OK(c->admin(create("out", 2, {{"producer_sequences", true}})));
  auto cfg = config({{"name", "j"}, {"type", "process:join"}, {"inputs", {"l", "r"}}, {"stream", "out"}, {"time_field", "at"}, {"grace_ms", 300}, {"batch", 20},
                     {"settings", {{"within_ms", 200}, {"type", "left"}}}});
  std::mt19937 rng(9);
  std::vector<std::tuple<std::string, std::int64_t, std::int64_t>> all[2];
  std::int64_t t = 1'000'000, id = 0;
  for (int round = 0; round < 30; ++round) {
    for (int side = 0; side < 2; ++side) {
      std::vector<Message> ms;
      for (int i = 0; i < 60; ++i) {
        auto at = t + static_cast<std::int64_t>(rng() % 1000);
        // In order within 300 ms.
        at = t + i * 16 + static_cast<std::int64_t>(rng() % 250);
        auto key = "k" + std::to_string(rng() % 10);
        all[side].emplace_back(key, at, ++id);
        ms.push_back(event(key, at, id));
      }
      REQUIRE_OK(c->publish_batch(side ? "r" : "l", ms));
    }
    t += 1000;
    Runner a(at(s), {cfg});
    std::this_thread::sleep_for(std::chrono::milliseconds(rng() % 50));
  }
  std::multiset<std::string> want;
  for (auto& [k, lt, l] : all[0]) {
    bool any = false;
    for (auto& [k2, rt, r] : all[1])
      if (k == k2 && std::abs(lt - rt) <= 200) {
        want.insert(std::format("{} {}", l, r));
        any = true;
      }
    if (!any) want.insert(std::format("{} -", l));
  }
  for (auto n : {"l", "r"}) {
    std::vector<Message> ms;
    for (int i = 0; i < 40; ++i) ms.push_back(event("end" + std::to_string(i), t + 100'000, 0));
    REQUIRE_OK(c->publish_batch(n, ms));
  }
  auto have = [&] {
    std::multiset<std::string> got;
    for (auto& p : payloads(*s.broker->stream("out"))) {
      auto o = json::parse(p).as_object();
      if (jsonu::str(o, "key").starts_with("end")) continue;
      auto l = jsonu::num(o.at("left").as_object(), "amount");
      got.insert(o.at("right").is_null() ? std::format("{} -", l) : std::format("{} {}", l, jsonu::num(o.at("right").as_object(), "amount")));
    }
    return got;
  };
  Runner a(at(s), {cfg});
  CHECK(rtest::eventually([&] { return have().size() >= want.size(); }, 30s));
  std::this_thread::sleep_for(200ms);
  CHECK(have() == want);
  CHECK(std::ranges::any_of(want, [](auto& w) { return w.ends_with("-"); }));
  CHECK_EQ(jsonu::num(a.status()[0].as_object(), "late"), 0);
}

TEST("connect/look-ups use the newest value of the table") {
  TestServer s;
  auto c = s.client();
  for (auto n : {"orders", "customers"}) REQUIRE_OK(c->admin(create(n, 2)));
  REQUIRE_OK(c->admin(create("out", 2, {{"producer_sequences", true}})));
  auto put = [&](const char* stream, const std::string& key, const std::string& payload) {
    Message m;
    m.key = key;
    m.payload = payload;
    REQUIRE_OK(c->publish_stream(stream, m));
    std::this_thread::sleep_for(2ms);  // another publish time
  };
  put("customers", "7", R"({"name":"Ada"})");
  put("orders", "7", "1");
  put("orders", "8", "2");
  put("customers", "7", R"({"name":"Bea"})");
  put("orders", "7", "3");
  put("customers", "7", "");
  put("orders", "7", "4");
  Runner r(at(s), {config({{"name", "x"}, {"type", "process:lookup"}, {"inputs", {"orders", "customers"}}, {"stream", "out"}})});
  CHECK(rtest::eventually([&] { return payloads(*s.broker->stream("out")).size() == 4; }));
  std::set<std::string> got;
  for (auto& p : payloads(*s.broker->stream("out"))) got.insert(p);
  std::set<std::string> want{R"({"key":"7","left":1,"right":{"name":"Ada"}})", R"({"key":"8","left":2,"right":null})",
                                     R"({"key":"7","left":3,"right":{"name":"Bea"}})", R"({"key":"7","left":4,"right":null})"};
  CHECK(got == want);
}

TEST("connect/a processor stops instead of losing messages or state") {
  TestServer s;
  auto c = s.client();
  REQUIRE_OK(c->admin(create("in", 1)));
  REQUIRE_OK(c->admin(create("two", 2)));
  REQUIRE_OK(c->admin(create("out", 1, {{"producer_sequences", true}})));
  REQUIRE_OK(c->admin(create("plain", 1)));
  auto w = [](json::object more) {
    json::object o{{"name", "w"}, {"type", "process:window"}, {"inputs", {"in"}}, {"stream", "out"}, {"retry_min_ms", 10}, {"settings", {{"size_ms", 1000}}}};
    for (auto& kv : more) o[kv.key()] = kv.value();
    return config(o);
  };
  auto fails = [&](const ConnectorConfig& cfg, const char* why) {
    Runner r(at(s), {cfg});
    return rtest::eventually([&] { return jsonu::str(r.status()[0].as_object(), "error").contains(why); }, 5s);
  };
  CHECK(fails(w({{"stream", "plain"}}), "needs producer_sequences"));
  CHECK(fails(w({{"state_stream", "two"}}), "needs 1 partition(s)"));
  CHECK(fails(config({{"name", "j"}, {"type", "process:join"}, {"inputs", {"in", "two"}}, {"stream", "out"}, {"settings", {{"within_ms", 1}}}}), "different numbers of partitions"));
  std::vector<Message> ms;
  for (int i = 0; i < 10; ++i) ms.push_back(event("k" + std::to_string(i), 0, 1));
  REQUIRE_OK(c->publish_batch("in", ms));
  CHECK(fails(w({{"name", "small"}, {"max_state_bytes", 200}}), "larger than max_state_bytes"));
  {
    Runner r(at(s), {w({})});
    CHECK(rtest::eventually([&] { return jsonu::num(r.status()[0].as_object(), "records") == 10; }));
  }
  REQUIRE_OK(c->admin({{"op", "stream.delete"}, {"name", "in"}}));
  REQUIRE_OK(c->admin(create("in", 1)));
  CHECK(fails(w({}), "deleted and created again"));
}
