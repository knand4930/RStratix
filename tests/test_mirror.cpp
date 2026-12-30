// Federation links in mirror mode: standby copies on one node and on a cluster of three, the
// loss of the source, promotion, and what is refused afterwards.
#include <sys/resource.h>

#include <atomic>
#include <cstdlib>
#include <set>
#include <thread>

#include "fixture.hpp"
#include "rstratix/common/clock.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/common/metrics.hpp"
#include "rstratix/net/http_client.hpp"
#include "rstratix/node/federation.hpp"
#include "rstratix/node/mirror.hpp"
#include "trio_fixture.hpp"

using namespace rstratix;
using namespace std::chrono_literals;
namespace json = boost::json;
using trio::Trio;

namespace {

// A node of its own with the part that answers and runs links.
struct Site : TestServer {
  std::unique_ptr<Federation> fed;
  explicit Site(std::string id, std::function<void(Config&)> tweak = {})
      : TestServer([&](Config& c) {
          c.node_id = id;
          c.retention_check_ms = 200;
          if (tweak) tweak(c);
        }) {
    fed = std::make_unique<Federation>(*broker, std::filesystem::path(cfg.data_dir) / "meta" / "federation.json", id);
    fed->start();
  }
  ~Site() { fed.reset(); }
  std::shared_ptr<Stream> stream(const std::string& n) { return broker->stream(n); }
};

FederationLink link_to(int port, std::string source = "*", std::string name = "dr") {
  json::object o{{"name", name}, {"mode", "mirror"}, {"port", port}, {"source", source}, {"poll_ms", 20}};
  return REQUIRE_OK(FederationLink::from_json(o));
}
StreamConfig config(const std::string& name, std::uint32_t parts = 1) {
  StreamConfig c;
  c.name = name;
  c.partitions = parts;
  return c;
}
Message msg(std::string payload, std::string key = {}, std::string id = {}) {
  Message m;
  m.payload = std::move(payload);
  m.key = std::move(key);
  m.msg_id = std::move(id);
  return m;
}
void fill(Broker& b, const std::string& s, int n, const std::string& tag, std::optional<std::uint32_t> p = {}) {
  for (int i = 0; i < n; ++i) {
    auto m = msg(tag + std::to_string(i), "k" + std::to_string(i % 7), tag + "-" + std::to_string(i));
    m.headers.emplace_back("n", std::to_string(i));
    REQUIRE_OK(b.publish_stream(s, m, p));
  }
}
std::string text_of(const Message& m) {
  std::string s = std::format("{}|{}|{}|{}|{}|{}", m.offset, m.timestamp_ms, m.subject, m.key, m.msg_id, m.payload);
  for (auto& [k, v] : m.headers) s += "|" + k + "=" + v;
  return s;
}
std::vector<std::string> contents(Stream& s, std::uint32_t p) {
  std::vector<std::string> out;
  for (auto& m : REQUIRE_OK(s.fetch(p, 0, 1'000'000, 1 << 30))) out.push_back(text_of(m));
  return out;
}
// The same messages at the same offsets, the same begin and end.
bool equal(const std::shared_ptr<Stream>& a, const std::shared_ptr<Stream>& b) {
  if (!a || !b || a->partition_count() != b->partition_count()) return false;
  for (std::uint32_t p = 0; p < a->partition_count(); ++p)
    if (a->start_offset(p) != b->start_offset(p) || a->end_offset(p) != b->end_offset(p) || contents(*a, p) != contents(*b, p)) return false;
  return true;
}
bool becomes_equal(const std::function<std::shared_ptr<Stream>()>& a, const std::function<std::shared_ptr<Stream>()>& b, std::chrono::seconds t = 20s) {
  return rtest::eventually([&] { return equal(a(), b()); }, t);
}
json::object link_status(const json::array& all, const std::string& name = "dr") {
  for (auto& x : all)
    if (jsonu::str(x.as_object(), "name") == name) return x.as_object();
  return {};
}
json::object stream_status(const json::object& link, const std::string& stream) {
  if (auto* a = link.if_contains("streams"))
    for (auto& x : a->as_array())
      if (jsonu::str(x.as_object(), "stream") == stream) return x.as_object();
  return {};
}
bool shows(Federation& f, const std::string& stream, const std::string& state, const std::string& part = {}, const std::string& link = "dr") {
  auto ok = rtest::eventually([&] {
    auto s = stream_status(link_status(f.status(), link), stream);
    return jsonu::str(s, "state") == state && jsonu::str(s, "error").find(part) != std::string::npos;
  }, 15s);
  if (!ok) std::cerr << json::serialize(f.status()) << "\n";
  return ok;
}
void refused(const Error& e) {
  CHECK_EQ(errc_name(e.code), std::string("rejected"));
  CHECK(e.message.find("read-only copy") != std::string::npos);
}

}  // namespace

TEST("mirror/pattern matching") {
  CHECK(Mirror::selects("*", "a"));
  CHECK(Mirror::selects("*", "a.b"));
  CHECK(Mirror::selects("orders.*", "orders.eu"));
  CHECK(Mirror::selects("*.eu", "orders.eu"));
  CHECK(Mirror::selects("o*s", "os"));
  CHECK(Mirror::selects("a*b*c", "axxbyyc"));
  CHECK(!Mirror::selects("a*b*c", "axxbyy"));
  CHECK(!Mirror::selects("orders.*", "orders"));
  CHECK(!Mirror::selects("orders", "orders2"));
  for (auto* bad : {R"({"name":"x","mode":"mirror","source":"a*","destination":"b"})", R"({"name":"x","mode":"mirror","source":"a","source_kind":"queue"})",
                    R"({"name":"x","mode":"mirror","source":"a","subjects":["b"]})", R"({"name":"x","mode":"mirror","source":"a","start":"latest"})",
                    R"({"name":"x","mode":"copy","source":"a","destination":"b"})", R"({"name":"x","mode":"mirror","source":"__transactions"})"})
    CHECK(!FederationLink::from_json(json::parse(bad).as_object()));
}

TEST("mirror/equal offsets: history, trimmed beginning, holes, live data, settings, new partitions") {
  Site a("a"), b("b");
  auto c = config("orders", 3);
  c.max_msgs = 1000;
  c.description = "first";
  REQUIRE_OK(a.broker->create_stream(c));
  fill(*a.broker, "orders", 300, "h");
  auto src = a.stream("orders");
  src->apply_truncate(0, src->end_offset(0) - 5);  // retention: the copy begins later
  src->apply_truncate(1, src->end_offset(1));      // everything is gone, the offsets go on
  src->advance_to(2, src->end_offset(2) + 40, false);  // compacted away up to the end
  REQUIRE_OK(b.fed->create(link_to(a.tcp_port(), "orders")));
  auto A = [&] { return a.stream("orders"); };
  auto B = [&] { return b.stream("orders"); };
  CHECK(becomes_equal(A, B));
  CHECK(B()->start_offset(1) > 0);
  CHECK_EQ(B()->config().description, "first");
  // live, with holes in between
  for (int round = 0; round < 5; ++round) {
    fill(*a.broker, "orders", 60, "l" + std::to_string(round));
    src->advance_to(static_cast<std::uint32_t>(round % 3), src->end_offset(static_cast<std::uint32_t>(round % 3)) + 3, false);
  }
  CHECK(becomes_equal(A, B));
  // settings follow, partitions are added
  c.description = "second";
  c.partitions = 5;
  c.retention_ms = 3'600'000;
  REQUIRE_OK(a.broker->update_stream(c));
  fill(*a.broker, "orders", 200, "m");
  CHECK(becomes_equal(A, B));
  CHECK_EQ(B()->config().description, "second");
  CHECK_EQ(B()->config().retention_ms, 3'600'000);
  CHECK_EQ(B()->config().mirror, "dr");
  // trimmed while the link is running
  src->apply_truncate(0, src->end_offset(0) - 2);
  CHECK(becomes_equal(A, B));
  // the link is stopped and started: it goes on where the copy ends
  b.fed.reset();
  fill(*a.broker, "orders", 100, "n");
  b.fed = std::make_unique<Federation>(*b.broker, std::filesystem::path(b.cfg.data_dir) / "meta" / "federation.json", "b");
  b.fed->start();
  CHECK(becomes_equal(A, B));
  auto st = link_status(b.fed->status());
  CHECK_EQ(jsonu::str(st, "state"), "running");
  CHECK(rtest::eventually([&] {
    auto s = stream_status(link_status(b.fed->status()), "orders");
    return jsonu::num<std::uint64_t>(s, "lag", 9) == 0 && jsonu::num<std::int64_t>(s, "lag_ms", 99'999) < 5'000;
  }, 10s));
  auto metrics = metrics::Registry::global().render_prometheus();
  CHECK(metrics.find("rstratix_federation_stream_lag{link=\"dr\",stream=\"orders\"} 0") != std::string::npos);
  CHECK(metrics.find("rstratix_federation_lag_seconds{link=\"dr\"} ") != std::string::npos);
}

TEST("mirror/a compacted stream: the last message of every key at its offset") {
  Site a("a"), b("b");
  auto c = config("state");
  c.compact = true;
  c.segment_bytes = 4096;
  REQUIRE_OK(a.broker->create_stream(c));
  for (int i = 0; i < 2000; ++i) REQUIRE_OK(a.broker->publish_stream("state", msg("v" + std::to_string(i), "k" + std::to_string(i % 11)), {}));
  auto src = a.stream("state");
  src->compact();
  CHECK(contents(*src, 0).size() < 2000);
  REQUIRE_OK(b.fed->create(link_to(a.tcp_port(), "state")));
  CHECK(rtest::eventually([&] { return b.stream("state") && b.stream("state")->end_offset(0) == 2000; }, 20s));
  for (int i = 2000; i < 3000; ++i) REQUIRE_OK(a.broker->publish_stream("state", msg("v" + std::to_string(i), "k" + std::to_string(i % 11)), {}));
  auto dst = b.stream("state");
  CHECK(rtest::eventually([&] { return dst->end_offset(0) == 3000; }, 20s));
  // Each side compacts at its own time; what both have is the same, and nothing current is missing.
  std::map<std::uint64_t, std::string> theirs;
  std::map<std::string, std::uint64_t> last;
  for (auto& m : REQUIRE_OK(src->fetch(0, 0, 100'000, 1 << 30))) theirs[m.offset] = text_of(m), last[m.key] = m.offset;
  std::map<std::string, std::uint64_t> mine;
  for (auto& m : REQUIRE_OK(dst->fetch(0, 0, 100'000, 1 << 30))) {
    if (auto it = theirs.find(m.offset); it != theirs.end()) CHECK_EQ(it->second, text_of(m));
    mine[m.key] = m.offset;
  }
  CHECK(mine == last);
  CHECK_EQ(last.size(), 11u);
}

TEST("mirror/nobody else writes to a copy; it can be read") {
  Site a("a"), b("b");
  auto c = config("orders", 2);
  c.subjects = {"orders.>"};
  REQUIRE_OK(a.broker->create_stream(c));
  fill(*a.broker, "orders", 50, "x");
  REQUIRE_OK(b.fed->create(link_to(a.tcp_port())));
  CHECK(becomes_equal([&] { return a.stream("orders"); }, [&] { return b.stream("orders"); }));
  auto cl = b.client();
  auto no = [](const auto& r) {
    CHECK(!r);
    refused(r.error());
  };
  no(cl->publish_stream("orders", msg("1")));
  no(cl->publish_batch("orders", {msg("1"), msg("2")}));
  no(b.broker->publish_stream("orders", msg("1"), 1));
  std::vector<client::Client::TxnItem> items(1);
  items[0].name = "orders";
  items[0].msg = msg("1");
  {
    auto r = cl->publish_txn(items);
    CHECK(!r && r.error().message.find("read-only copy") != std::string::npos);
  }
  auto m = msg("1");
  m.subject = "orders.eu";
  auto captured = b.broker->publish(m);
  CHECK(!captured);
  refused(captured.error());
  CHECK(!b.broker->publish_batch({m}).front());
  net::HttpClientRequest r;
  r.url = std::format("http://127.0.0.1:{}/api/v1/streams/orders/messages", b.http_port());
  r.method = "POST";
  r.body = R"({"payload":"hello"})";
  auto h = REQUIRE_OK(net::http_fetch(r));
  CHECK(h.status >= 400);
  CHECK(h.body.find("read-only copy") != std::string::npos);
  no(b.broker->purge_stream("orders"));
  CHECK(!b.broker->update_stream(config("orders", 4)));
  CHECK(!cl->admin({{"op", "stream.update"}, {"config", {{"name", "orders"}, {"partitions", 4}}}}));
  // reads and groups of its own work
  std::set<std::string> got;
  client::GroupConsumerOptions g;
  g.group = "report";
  g.streams = {"orders"};
  g.wait_ms = 50;
  REQUIRE_OK(cl->run_group_consumer(g, [&](const Message& x, std::uint32_t) { return got.insert(x.payload).second && got.size() < 50; }));
  CHECK_EQ(got.size(), 50u);
  CHECK(equal(a.stream("orders"), b.stream("orders")));
  // A program that creates its streams at each start finds them as they are.
  c.replicas = 1;
  REQUIRE_OK(b.broker->create_stream(c));
  REQUIRE_OK(b.fed->promote("orders"));
  REQUIRE_OK(b.broker->create_stream(c));
  CHECK_EQ(REQUIRE_OK(cl->publish_stream("orders", msg("mine", "k1"))).streams.size(), 1u);
  CHECK_EQ(REQUIRE_OK(b.broker->publish(m)).stream_acks.size(), 1u);
  c.description = "now mine";
  REQUIRE_OK(b.broker->update_stream(c));
  CHECK_EQ(b.stream("orders")->config().epoch, 1u);
}

TEST("mirror/several streams: a pattern, new ones, one that cannot be copied, one promoted alone") {
  Site a("a"), b("b");
  for (auto* n : {"orders.eu", "orders.us", "other", "__internal"}) {
    REQUIRE_OK(a.broker->create_stream(config(n)));
    fill(*a.broker, n, 20, n);
  }
  auto mem = config("orders.mem");
  mem.storage = "memory";
  REQUIRE_OK(a.broker->create_stream(mem));
  REQUIRE_OK(b.broker->create_stream(config("orders.own")));
  REQUIRE_OK(a.broker->create_stream(config("orders.own")));
  REQUIRE_OK(b.fed->create(link_to(a.tcp_port(), "orders.*")));
  for (std::string n : {"orders.eu", "orders.us"}) CHECK(becomes_equal([&] { return a.stream(n); }, [&] { return b.stream(n); }));
  CHECK(!b.stream("other"));
  CHECK(shows(*b.fed, "orders.mem", "failed", "memory"));
  CHECK(shows(*b.fed, "orders.own", "refused", "not a copy"));
  REQUIRE_OK(a.broker->create_stream(config("orders.asia", 2)));
  fill(*a.broker, "orders.asia", 30, "asia");
  CHECK(becomes_equal([&] { return a.stream("orders.asia"); }, [&] { return b.stream("orders.asia"); }));
  // One is promoted: the link goes on with the others and leaves this one alone.
  auto r = REQUIRE_OK(b.fed->promote("orders.eu"));
  CHECK_EQ(r.at("promoted").as_array().size(), 1u);
  CHECK_EQ(jsonu::num<int>(r.at("promoted").as_array()[0].as_object(), "epoch"), 1);
  CHECK(shows(*b.fed, "orders.eu", "promoted"));
  fill(*a.broker, "orders.eu", 5, "late");
  fill(*a.broker, "orders.us", 5, "late");
  CHECK(becomes_equal([&] { return a.stream("orders.us"); }, [&] { return b.stream("orders.us"); }));
  CHECK_EQ(b.stream("orders.eu")->end_offset(0), 20u);
  REQUIRE_OK(b.broker->publish_stream("orders.eu", msg("mine"), {}));
  // again: nothing changes
  auto again = REQUIRE_OK(b.fed->promote("orders.eu"));
  CHECK_EQ(again.at("already").as_array().size(), 1u);
  CHECK_EQ(b.stream("orders.eu")->config().epoch, 1u);
  CHECK(!b.fed->promote("orders.own"));
  CHECK(!b.fed->promote("nothing"));
  CHECK(!b.fed->promote("", "nolink"));
}

TEST("mirror/the source is lost under load: the loss is within the reported lag, groups skip nothing") {
  auto a = std::make_unique<Site>("a");
  Site b("b");
  REQUIRE_OK(a->broker->create_stream(config("orders", 4)));
  REQUIRE_OK(b.fed->create(link_to(a->tcp_port())));
  struct Sent {
    std::int64_t before, after;  // the message was stored between these times
  };
  std::map<std::string, Sent> acked;
  std::set<std::string> handled;
  std::atomic<bool> stop{false};
  std::thread producer([&, c = std::shared_ptr(a->client())] {
    for (int i = 0; !stop; ++i) {
      auto id = "m" + std::to_string(i);
      auto t0 = now_ms();
      if (!c->publish_stream("orders", msg(id, "k" + std::to_string(i % 50), id))) return;
      acked[id] = {t0, now_ms()};
    }
  });
  std::stop_source done;
  std::thread consumer([&, c = std::shared_ptr(a->client())] {
    client::GroupConsumerOptions g;
    g.group = "billing";
    g.streams = {"orders"};
    g.max_batch = 20;
    g.wait_ms = 20;
    (void)c->run_group_consumer(g, [&](const Message& m, std::uint32_t) { return handled.insert(m.payload).second || true; }, done.get_token());
  });
  std::this_thread::sleep_for(3s);
  a.reset();  // with clients in the middle of their work
  stop = true;
  done.request_stop();
  producer.join();
  consumer.join();
  CHECK(acked.size() > 200);
  CHECK(handled.size() > 100);
  CHECK(rtest::eventually([&] { return jsonu::str(link_status(b.fed->status()), "state") == "retrying"; }, 15s));
  std::this_thread::sleep_for(300ms);
  auto r = REQUIRE_OK(b.fed->promote(""));
  auto& p = r.at("promoted").as_array();
  CHECK_EQ(p.size(), 1u);
  auto lag = p[0].at("lag").to_number<std::uint64_t>();
  auto synced = p[0].at("synced_at_ms").to_number<std::int64_t>(), seen = p[0].at("seen_at_ms").to_number<std::int64_t>();
  CHECK(synced > 0);
  CHECK(p[0].at("lag_ms").to_number<std::int64_t>() >= 0);

  auto s = b.stream("orders");
  std::set<std::string> here;
  std::map<std::string, std::pair<std::uint32_t, std::uint64_t>> at;
  for (std::uint32_t q = 0; q < 4; ++q)
    for (auto& m : REQUIRE_OK(s->fetch(q, 0, 1'000'000, 1 << 30))) here.insert(m.payload), at[m.payload] = {q, m.offset};
  // 1. In time: everything stored before synced_at is here.  2. In messages: beyond the lag
  // only what was stored after the source had been seen for the last time.
  std::uint64_t lost = 0, unseen = 0;
  for (auto& [id, t] : acked) {
    if (here.contains(id)) continue;
    ++lost;
    CHECK(t.after >= synced);
    if (t.after >= seen) ++unseen;
  }
  std::cout << std::format("    acknowledged {}, copied {}, lost {}, reported lag {} messages and {} after the last look\n", acked.size(), here.size(), lost, lag, unseen);
  CHECK(lost <= lag + unseen);
  // 3. The group goes on: what is here was handled before, or comes now.
  auto cl = b.client();
  for (int i = 0; i < 50; ++i) REQUIRE_OK(cl->publish_stream("orders", msg("new" + std::to_string(i), "k" + std::to_string(i))));
  auto positions = b.broker->groups().offsets_of("orders");
  CHECK(!positions.empty());
  std::set<std::string> now;
  client::GroupConsumerOptions g;
  g.group = "billing";
  g.streams = {"orders"};
  g.wait_ms = 50;
  std::stop_source quit;
  std::thread end([&] {
    rtest::eventually([&] {
      std::uint64_t left = 0;
      for (std::uint32_t q = 0; q < 4; ++q) left += s->end_offset(q) - b.broker->groups().committed("billing", "orders", q).value_or(0);
      return left == 0;
    }, 15s);
    quit.request_stop();
  });
  (void)cl->run_group_consumer(g, [&](const Message& m, std::uint32_t) { return now.insert(m.payload).second || true; }, quit.get_token());
  end.join();
  for (auto& id : here) CHECK(handled.contains(id) || now.contains(id));
  for (int i = 0; i < 50; ++i) CHECK(now.contains("new" + std::to_string(i)));
}

TEST("mirror/positions of groups follow the source, never beyond the copy") {
  Site a("a"), b("b");
  REQUIRE_OK(a.broker->create_stream(config("orders", 2)));
  fill(*a.broker, "orders", 100, "x", 0);
  fill(*a.broker, "orders", 10, "y", 1);
  REQUIRE_OK(a.broker->groups().commit("g", "orders", 0, 60));
  REQUIRE_OK(a.broker->groups().commit("g", "orders", 1, 5'000));  // beyond the end: a mistake of a client
  REQUIRE_OK(a.broker->groups().commit("other", "elsewhere", 0, 3));
  REQUIRE_OK(b.fed->create(link_to(a.tcp_port())));
  auto at = [&](const std::string& g, std::uint32_t p) { return b.broker->groups().committed(g, "orders", p); };
  CHECK(rtest::eventually([&] { return at("g", 0) == 60u && at("g", 1) == 10u; }, 15s));
  REQUIRE_OK(a.broker->groups().commit("g", "orders", 0, 20));  // it was set back there
  CHECK(rtest::eventually([&] { return at("g", 0) == 20u; }, 15s));
  // while data and positions move, a position is never ahead
  std::atomic<bool> stop{false};
  std::jthread load([&] {
    for (std::uint64_t i = 100; !stop; ++i) {
      REQUIRE_OK(a.broker->publish_stream("orders", msg("z" + std::to_string(i)), 0));
      REQUIRE_OK(a.broker->groups().commit("g", "orders", 0, i + 1));
    }
  });
  for (auto end = std::chrono::steady_clock::now() + 3s; std::chrono::steady_clock::now() < end;) {
    auto pos = at("g", 0);
    CHECK(pos && *pos <= b.stream("orders")->end_offset(0));
    std::this_thread::sleep_for(1ms);
  }
  stop = true;
  load.join();
  auto want = a.broker->groups().committed("g", "orders", 0);
  CHECK(rtest::eventually([&] { return at("g", 0) == want; }, 15s));
  CHECK(!b.broker->groups().committed("other", "elsewhere", 0));
  // After the promotion the groups here are on their own.
  REQUIRE_OK(b.fed->promote("orders"));
  REQUIRE_OK(b.broker->groups().commit("g", "orders", 0, 7));
  std::this_thread::sleep_for(1500ms);
  CHECK_EQ(at("g", 0).value_or(0), 7u);
}

TEST("mirror/two active sides never mix: the old source comes back, a copy of a copy, a stream made anew") {
  rtest::TempDir disk;
  auto keep = [&](Config& c) { c.data_dir = disk.str(); };
  auto a = std::make_unique<Site>("a", keep);
  Site b("b"), c("c");
  REQUIRE_OK(a->broker->create_stream(config("orders")));
  fill(*a->broker, "orders", 100, "x");
  REQUIRE_OK(b.fed->create(link_to(a->tcp_port())));
  CHECK(becomes_equal([&] { return a->stream("orders"); }, [&] { return b.stream("orders"); }));
  REQUIRE_OK(c.fed->create(link_to(b.tcp_port())));
  CHECK(becomes_equal([&] { return b.stream("orders"); }, [&] { return c.stream("orders"); }));
  a.reset();
  CHECK_EQ(REQUIRE_OK(b.fed->promote("")).at("promoted").as_array().size(), 1u);
  CHECK_EQ(jsonu::str(link_status(b.fed->status()), "state"), "promoted");
  fill(*b.broker, "orders", 10, "b-side");

  // The copy of the copy: its source was promoted since.
  CHECK(shows(*c.fed, "orders", "refused", "promoted since"));
  CHECK_EQ(c.stream("orders")->end_offset(0), 100u);

  // The old source is back, with clients that did not notice.
  a = std::make_unique<Site>("a", keep);
  fill(*a->broker, "orders", 30, "a-side");
  REQUIRE_OK(b.fed->create(link_to(a->tcp_port(), "*", "again")));
  std::this_thread::sleep_for(1s);
  CHECK(shows(*b.fed, "orders", "promoted", "", "again"));
  CHECK_EQ(b.stream("orders")->end_offset(0), 110u);
  // It cannot follow the new side with the messages it has.
  REQUIRE_OK(a->fed->create(link_to(b.tcp_port(), "orders", "back")));
  CHECK(shows(*a->fed, "orders", "refused", "not a copy", "back"));
  CHECK_EQ(a->stream("orders")->end_offset(0), 130u);
  // Emptied, it does; and going back is a promotion with a higher epoch.
  REQUIRE_OK(a->broker->delete_stream("orders"));
  CHECK(becomes_equal([&] { return b.stream("orders"); }, [&] { return a->stream("orders"); }));
  CHECK_EQ(a->stream("orders")->config().epoch, 1u);
  REQUIRE_OK(a->fed->promote("", "back"));
  CHECK_EQ(a->stream("orders")->config().epoch, 2u);

  // It is all still so after a restart.
  a.reset();
  a = std::make_unique<Site>("a", keep);
  CHECK_EQ(a->stream("orders")->config().epoch, 2u);
  CHECK(a->stream("orders")->config().mirror.empty());
  CHECK_EQ(jsonu::str(link_status(a->fed->status(), "back"), "state"), "promoted");
  REQUIRE_OK(a->broker->publish_stream("orders", msg("on"), {}));

  // A source that was deleted and made anew, and has more messages than the copy by now.
  REQUIRE_OK(a->broker->create_stream(config("fresh")));
  fill(*a->broker, "fresh", 20, "one");
  Site d("d");
  REQUIRE_OK(d.fed->create(link_to(a->tcp_port(), "fresh")));
  CHECK(becomes_equal([&] { return a->stream("fresh"); }, [&] { return d.stream("fresh"); }));
  a.reset();
  a = std::make_unique<Site>("a", [&](Config& x) { keep(x); });
  REQUIRE_OK(a->broker->delete_stream("fresh"));
  REQUIRE_OK(a->broker->create_stream(config("fresh")));
  fill(*a->broker, "fresh", 50, "two");
  REQUIRE_OK(d.fed->remove("dr"));
  REQUIRE_OK(d.fed->create(link_to(a->tcp_port(), "fresh")));
  CHECK(shows(*d.fed, "fresh", "refused", "another message at offset 19"));
  CHECK_EQ(d.stream("fresh")->end_offset(0), 20u);
  // or fewer
  REQUIRE_OK(a->broker->delete_stream("fresh"));
  REQUIRE_OK(a->broker->create_stream(config("fresh")));
  CHECK(shows(*d.fed, "fresh", "refused", "ends at 0 at the source"));
}

TEST("mirror/100 streams are promoted in less than a minute, on one node") {
  Site a("a"), b("b");
  for (int i = 0; i < 100; ++i) {
    auto n = std::format("s{}", i);
    REQUIRE_OK(a.broker->create_stream(config(n)));
    fill(*a.broker, n, 5, n);
    REQUIRE_OK(a.broker->groups().commit("g", n, 0, 3));
  }
  REQUIRE_OK(b.fed->create(link_to(a.tcp_port())));
  CHECK(rtest::eventually([&] {
    for (int i = 0; i < 100; ++i)
      if (b.broker->groups().committed("g", std::format("s{}", i), 0) != 3u) return false;
    return true;
  }, 60s));
  auto t0 = std::chrono::steady_clock::now();
  auto r = REQUIRE_OK(b.fed->promote(""));
  auto took = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0);
  std::cout << std::format("    100 streams on one node: {} ms\n", took.count());
  CHECK_EQ(r.at("promoted").as_array().size(), 100u);
  CHECK(r.at("failed").as_array().empty());
  CHECK(took < 60s);
  for (int i = 0; i < 100; ++i) REQUIRE_OK(b.broker->publish_stream(std::format("s{}", i), msg("x"), {}));
}

// ------------------------------------------------------------------ copies on a cluster
namespace {
json::object cluster_link(int port, const std::string& source = "*") {
  return {{"op", "federation.create"}, {"config", {{"name", "dr"}, {"mode", "mirror"}, {"port", port}, {"source", source}, {"poll_ms", 20}}}};
}
json::object status_on(Trio& t, int i) { return link_status(REQUIRE_OK(t.direct(i)->admin({{"op", "federation.status"}})).as_array()); }
bool level_agreed(Trio& t) {
  return rtest::eventually([&] {
    for (int i = 0; i < 3; ++i)
      if (jsonu::num<int>(REQUIRE_OK(t.direct(i)->admin({{"op", "replicas.list"}})).as_object(), "feature_level") < 4) return false;
    return true;
  }, 20s);
}
bool copied_everywhere(Trio& t, const std::string& n, const std::function<std::shared_ptr<Stream>()>& src, std::chrono::seconds wait = 30s) {
  for (int i = 0; i < 3; ++i)
    if (t.rt[i] && !becomes_equal(src, [&] { return t.stream(i, n); }, wait)) {
      std::cerr << "node " << i << ": " << json::serialize(status_on(t, i)) << "\n";
      return false;
    }
  return true;
}
}  // namespace

TEST("mirror/cluster: the copy on three nodes goes on when its leader moves, stops or starts again; promotion") {
  Site a("a");
  Trio t(60);  // snapshots early: they carry the copies too
  CHECK(level_agreed(t));
  REQUIRE_OK(a.broker->create_stream(config("orders", 3)));
  fill(*a.broker, "orders", 200, "h");
  auto src = a.stream("orders");
  src->apply_truncate(0, src->end_offset(0) - 5);
  src->advance_to(1, src->end_offset(1) + 25, false);
  auto c = t.client();
  REQUIRE_OK(c->admin(cluster_link(a.tcp_port())));
  auto A = [&] { return a.stream("orders"); };
  CHECK(copied_everywhere(t, "orders", A));
  {
    auto no = c->publish_stream("orders", msg("1"));
    CHECK(!no);
    refused(no.error());
    CHECK(!c->admin({{"op", "stream.purge"}, {"name", "orders"}}));
    CHECK(!c->admin({{"op", "stream.update"}, {"config", {{"name", "orders"}, {"partitions", 8}, {"replicas", 3}}}}));
    std::vector<client::Client::TxnItem> items(1);
    items[0].name = "orders";
    items[0].msg = msg("1");
    CHECK(!c->publish_txn(items));
  }
  std::atomic<bool> stop{false};
  std::atomic<int> sent{0};
  std::jthread load([&] {
    for (int i = 0; !stop; ++i, ++sent) {
      REQUIRE_OK(a.broker->publish_stream("orders", msg("l" + std::to_string(i), "k" + std::to_string(i % 20), "l-" + std::to_string(i)), {}));
      if (i % 50 == 0) (void)a.broker->groups().commit("g", "orders", 0, src->end_offset(0));
      std::this_thread::sleep_for(1ms);
    }
  });
  std::this_thread::sleep_for(500ms);
  auto l = t.leader("orders");
  (void)c->admin({{"op", "replication.transfer"}, {"kind", "stream"}, {"name", "orders"}, {"to", (l + 1) % 3 + 1}});
  std::this_thread::sleep_for(1s);
  l = t.leader("orders");
  t.stop(l);  // the node that copies
  auto before = src->end_offset(2);
  CHECK(rtest::eventually([&] { auto s = t.stream((l + 1) % 3, "orders"); return s && s->end_offset(2) > before; }, 30s));
  t.start(l);
  std::this_thread::sleep_for(500ms);
  auto cfg = src->config();
  cfg.partitions = 4;
  cfg.description = "wider";
  REQUIRE_OK(a.broker->update_stream(cfg));
  std::this_thread::sleep_for(1s);
  l = t.leader("orders");
  t.stop(l);
  std::filesystem::remove_all(t.dirs[l].path);  // comes back with an empty disk
  std::filesystem::create_directories(t.dirs[l].path);
  t.start(l);
  std::this_thread::sleep_for(1s);
  stop = true;
  load.join();
  CHECK(sent > 500);
  CHECK(copied_everywhere(t, "orders", A, 60s));
  CHECK_EQ(t.stream(0, "orders")->config().description, "wider");
  CHECK_EQ(t.stream(0, "orders")->partition_count(), 4u);
  auto want = a.broker->groups().committed("g", "orders", 0);
  CHECK(rtest::eventually([&] {
    for (int i = 0; i < 3; ++i)
      if (t.rt[i]->broker().groups().committed("g", "orders", 0) != want) return false;
    return true;
  }, 15s));
  for (int i = 0; i < 3; ++i)  // each node sees the lag
    CHECK(rtest::eventually([&] { auto s = stream_status(status_on(t, i), "orders"); return jsonu::num<int>(s, "lag", 9) == 0 && jsonu::num<std::int64_t>(s, "lag_ms", 99'999) < 5'000; }, 10s));

  // promoted through any node
  auto r = REQUIRE_OK(c->admin({{"op", "federation.promote"}, {"all", true}})).as_object();
  CHECK_EQ(r.at("promoted").as_array().size(), 1u);
  CHECK(r.at("failed").as_array().empty());
  auto end = src->end_offset(0);
  fill(*a.broker, "orders", 20, "too-late");
  auto ack = REQUIRE_OK(c->publish_stream("orders", msg("mine"), 0));
  CHECK_EQ(ack.streams.at(0).offset, end);
  CHECK(REQUIRE_OK(c->publish_stream("orders", msg("again", "k1", "l-" + std::to_string(sent - 1)), 0)).streams.at(0).duplicate);  // ids of copied messages are known
  std::this_thread::sleep_for(1s);
  CHECK(t.converged("orders"));
  // and after all nodes were stopped
  for (int i = 0; i < 3; ++i) t.stop(i);
  for (int i = 0; i < 3; ++i) t.start(i);
  t.leader("orders");
  for (int i = 0; i < 3; ++i) {
    CHECK(rtest::eventually([&] { auto s = t.stream(i, "orders"); return s && s->config().epoch == 1 && s->config().mirror.empty(); }, 20s));
    CHECK(rtest::eventually([&] { return jsonu::str(status_on(t, i), "state") == "promoted"; }, 20s));
  }
  auto c2 = t.client();
  REQUIRE_OK(c2->publish_stream("orders", msg("more"), 0));
  CHECK(t.converged("orders"));
}

TEST("mirror/cluster to cluster: several leaders, the source loses a node, groups of both kinds") {
  Trio a, b;
  CHECK(level_agreed(a) && level_agreed(b));
  auto ca = a.client();
  auto cb = b.client();
  REQUIRE_OK(ca->admin({{"op", "stream.create"}, {"config", {{"name", "wide"}, {"partitions", 6}, {"replicas", 3}, {"leaders", 3}}}}));
  REQUIRE_OK(ca->admin({{"op", "stream.create"}, {"config", {{"name", "orders"}, {"partitions", 1}, {"replicas", 3}}}}));
  for (int i = 0; i < 300; ++i) {
    REQUIRE_OK(ca->publish_stream("wide", msg("w" + std::to_string(i), "k" + std::to_string(i))));
    REQUIRE_OK(ca->publish_stream("orders", msg("o" + std::to_string(i))));
  }
  auto l = a.leader("orders");
  int entry = (l + 1) % 3;  // the address in the link; the others are found
  REQUIRE_OK(cb->admin(cluster_link(a.port(entry, 0))));
  auto from = [&](const std::string& n) {
    return [&, n] { return a.stream(a.leader(n), n); };
  };
  auto same = [&](const std::string& n) {  // the source's copies may lag behind their leaders for a moment
    CHECK(a.converged(n));
    return copied_everywhere(b, n, from(n), 40s);
  };
  CHECK(same("wide"));
  CHECK(same("orders"));
  CHECK_EQ(b.stream(0, "wide")->config().leaders, 3u);
  // positions: a native group, and a Kafka client's
  REQUIRE_OK(ca->admin({{"op", "group.reset_offset"}, {"group", "native"}, {"stream", "orders"}, {"partition", 0}, {"offset", 120}}));
  auto kafka_store = [](Trio& t) { return t.stream(t.leader(KafkaPositions::kStream), KafkaPositions::kStream); };
  auto put = [&](std::uint64_t off) {
    auto k = a.leader(KafkaPositions::kStream);
    std::vector<Message> one{KafkaPositions::record({"orders", "kafka-app", 0}, off)};
    std::promise<bool> done;
    a.rt[k]->replication()->publish_stream(KafkaPositions::kStream, std::move(one), 0u, [&](Result<std::vector<PublishAck>> r) { done.set_value(r.has_value()); });
    CHECK(done.get_future().get());
  };
  put(77);
  auto kafka_at = [&] {
    KafkaPositions k;
    std::lock_guard lk(k.mu);
    auto& m = k.refresh(kafka_store(b));
    auto it = m.find({"orders", "kafka-app", 0});
    return it == m.end() ? std::uint64_t{0} : it->second;
  };
  CHECK(rtest::eventually([&] { return b.rt[0]->broker().groups().committed("native", "orders", 0) == 120u && kafka_at() == 77; }, 20s));
  // the source loses the node that leads, which is not the one named in the link
  a.stop(l);
  for (int i = 0; i < 200; ++i) {
    REQUIRE_OK(ca->publish_stream("wide", msg("x" + std::to_string(i), "k" + std::to_string(i))));
    REQUIRE_OK(ca->publish_stream("orders", msg("y" + std::to_string(i))));
  }
  put(100'000);  // clamped
  CHECK(same("wide"));
  CHECK(same("orders"));
  CHECK(rtest::eventually([&] { return kafka_at() == b.stream(0, "orders")->end_offset(0); }, 20s));
  a.start(l);
  // the target loses a node as well, then takes over one stream and later the rest
  auto k = b.leader("wide");
  b.stop(k);
  for (int i = 0; i < 100; ++i) REQUIRE_OK(ca->publish_stream("wide", msg("z" + std::to_string(i), "k" + std::to_string(i))));
  CHECK(same("wide"));
  auto one = REQUIRE_OK(b.direct((k + 1) % 3)->admin({{"op", "federation.promote"}, {"stream", "wide"}})).as_object();
  CHECK_EQ(one.at("promoted").as_array().size(), 1u);
  CHECK(rtest::eventually([&] { return cb->publish_stream("wide", msg("mine", "k")).has_value(); }, 10s));
  REQUIRE_OK(ca->publish_stream("orders", msg("still copied")));
  CHECK(same("orders"));
  b.start(k);
  REQUIRE_OK(cb->admin({{"op", "federation.promote"}, {"link", "dr"}}));
  CHECK(rtest::eventually([&] { return cb->publish_stream("orders", msg("mine")).has_value(); }, 10s));
  CHECK(b.converged("wide") && b.converged("orders"));
}

TEST("mirror/cluster: copies on two of three nodes; positions of groups are right whoever keeps them") {
  Site a("a");
  Trio t;
  CHECK(level_agreed(t));
  const int n = 6;  // two copies each: every node is without one of some stream, the one that keeps the positions too
  for (int i = 0; i < n; ++i) {
    REQUIRE_OK(a.broker->create_stream(config(std::format("s{}", i))));
    fill(*a.broker, std::format("s{}", i), 50, "h");
  }
  auto commit = [&](std::uint64_t at) {
    for (int i = 0; i < n; ++i) REQUIRE_OK(a.broker->groups().commit("g", std::format("s{}", i), 0, at));
  };
  commit(20);
  auto c = t.client();
  auto req = cluster_link(a.tcp_port());
  req["config"].as_object()["replicas"] = 2;
  REQUIRE_OK(c->admin(req));
  auto right = [&](std::uint64_t end, std::uint64_t at) {
    return rtest::eventually([&] {
      std::set<int> without;
      for (int i = 0; i < n; ++i) {
        auto name = std::format("s{}", i);
        int copies = 0;
        for (int k = 0; k < 3; ++k) {
          auto s = t.stream(k, name);
          if (!s || !s->replicator()) return false;
          if (!s->replicator()->held()) {
            without.insert(k);
            continue;
          }
          ++copies;
          if (s->end_offset(0) != end || t.rt[k]->broker().groups().committed("g", name, 0) != at) return false;
        }
        if (copies != 2) return false;
      }
      if (without.size() != 3) return false;
      KafkaPositions k;
      std::lock_guard lk(k.mu);
      auto& m = k.refresh(t.stream(t.leader(KafkaPositions::kStream), KafkaPositions::kStream));
      for (int i = 0; i < n; ++i)
        if (auto it = m.find({std::format("s{}", i), "g", 0}); it == m.end() || it->second != at) return false;
      return true;
    }, 30s);
  };
  CHECK(right(50, 20));
  for (int k = 0; k < 3; ++k) {
    auto st = status_on(t, k);
    int elsewhere = 0;
    for (auto& x : st.at("streams").as_array()) {
      auto& s = x.as_object();
      bool none = s.at("state") == "elsewhere";
      elsewhere += none;
      CHECK_EQ(s.contains("lag"), !none);
      CHECK(none || s.at("state") == "copying");
    }
    CHECK(elsewhere > 0 && elsewhere < n);
    CHECK_EQ(st.at("lag").to_number<int>(), 0);
  }
  for (int i = 0; i < n; ++i) fill(*a.broker, std::format("s{}", i), 30, "m");
  commit(70);
  CHECK(right(80, 70));
  std::this_thread::sleep_for(2500ms);  // two rounds more: nobody without a copy sets them back
  CHECK(right(80, 70));
  // Promoted through any node, also one that lacks some of them.
  auto r = REQUIRE_OK(c->admin({{"op", "federation.promote"}, {"all", true}})).as_object();
  CHECK_EQ(r.at("promoted").as_array().size(), static_cast<std::size_t>(n));
  for (int i = 0; i < n; ++i)
    CHECK(rtest::eventually([&] { return c->publish_stream(std::format("s{}", i), msg("mine")).has_value(); }, 10s));
}

TEST("mirror/cluster: 100 streams are promoted in less than a minute") {
  rlimit files{};  // three nodes with 100 replicated streams in one process
  getrlimit(RLIMIT_NOFILE, &files);
  files.rlim_cur = files.rlim_max;
  setrlimit(RLIMIT_NOFILE, &files);
  Site a("a");
  Trio t;
  CHECK(level_agreed(t));
  for (int i = 0; i < 100; ++i) {
    auto n = std::format("s{}", i);
    REQUIRE_OK(a.broker->create_stream(config(n)));
    fill(*a.broker, n, 5, n);
  }
  auto c = t.client();
  REQUIRE_OK(c->admin(cluster_link(a.tcp_port())));
  CHECK(rtest::eventually([&] {
    for (int i = 0; i < 100; ++i)
      for (int k = 0; k < 3; ++k)
        if (auto s = t.stream(k, std::format("s{}", i)); !s || s->end_offset(0) != 5) return false;
    return true;
  }, 180s));
  client::Options o;
  o.port = static_cast<std::uint16_t>(t.port(0, 0));
  o.request_timeout = 120s;
  auto t0 = std::chrono::steady_clock::now();
  json::object r;
  CHECK(rtest::eventually([&] {  // the first answer may name the leader of the metadata
    for (int i = 0; i < 3; ++i) {
      o.port = static_cast<std::uint16_t>(t.port(i, 0));
      if (auto x = REQUIRE_OK(client::Client::connect(o))->admin({{"op", "federation.promote"}, {"all", true}})) return r = x->as_object(), true;
    }
    return false;
  }, 60s));
  auto took = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0);
  std::cout << std::format("    100 streams on three nodes: {} ms\n", took.count());
  CHECK_EQ(r.at("promoted").as_array().size(), 100u);
  CHECK(took < 60s);
  for (int i = 0; i < 100; ++i) REQUIRE_OK(c->publish_stream(std::format("s{}", i), msg("x")));
}

TEST("mirror/cluster: refused until every node understands it; a link for this node only") {
  Site a("a");
  REQUIRE_OK(a.broker->create_stream(config("orders")));
  fill(*a.broker, "orders", 10, "x");
  ::setenv("RSTRATIX_TEST_FEATURE_LEVEL", "3", 1);
  {
    struct Unset {
      ~Unset() { ::unsetenv("RSTRATIX_TEST_FEATURE_LEVEL"); }
    } unset;
    Trio t;
    t.client();
    auto no = t.client()->admin(cluster_link(a.tcp_port()));
    CHECK(!no);
    CHECK(no.error().message.find("feature level 4") != std::string::npos);
  }
  Trio t;
  CHECK(level_agreed(t));
  auto req = cluster_link(a.tcp_port());
  req["config"].as_object()["replicas"] = 1;
  REQUIRE_OK(t.direct(1)->admin(req));
  CHECK(becomes_equal([&] { return a.stream("orders"); }, [&] { return t.stream(1, "orders"); }));
  CHECK(!t.stream(0, "orders"));
  CHECK(status_on(t, 0).empty());
  REQUIRE_OK(t.direct(1)->admin({{"op", "federation.promote"}, {"stream", "orders"}}));
  REQUIRE_OK(t.direct(1)->publish_stream("orders", msg("mine")));
  REQUIRE_OK(t.direct(1)->admin({{"op", "federation.delete"}, {"name", "dr"}}));
  // a link of the cluster can be removed again; the copies stay read-only
  REQUIRE_OK(t.direct(1)->admin({{"op", "stream.delete"}, {"name", "orders"}}));
  auto c = t.client();
  REQUIRE_OK(c->admin(cluster_link(a.tcp_port())));
  CHECK(copied_everywhere(t, "orders", [&] { return a.stream("orders"); }));
  REQUIRE_OK(c->admin({{"op", "federation.delete"}, {"name", "dr"}}));
  for (int i = 0; i < 3; ++i) CHECK(rtest::eventually([&] { return status_on(t, i).empty(); }, 10s));
  CHECK(!c->publish_stream("orders", msg("1")));
  REQUIRE_OK(c->admin({{"op", "federation.promote"}, {"stream", "orders"}}));
  REQUIRE_OK(c->publish_stream("orders", msg("1")));
}
