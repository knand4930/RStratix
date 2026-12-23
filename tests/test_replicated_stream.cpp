// Three complete nodes in one process, replicating streams (and queues) with Raft; the
// client side uses ClusterClient.
#include <boost/asio.hpp>

#include <array>
#include <random>
#include <set>

#include "rstratix/client/cluster_client.hpp"
#include "rstratix/node/replication.hpp"
#include "rstratix/node/runtime.hpp"
#include "test.hpp"

using namespace rstratix;
using namespace std::chrono_literals;
namespace json = boost::json;
namespace asio = boost::asio;

namespace {

// Below the range the kernel gives to outgoing connections, and starting at a random place:
// a port must still be free when a stopped node comes back on it, also when several test
// processes run at once.
std::vector<int> free_ports(int n) {
  asio::io_context io;
  std::vector<int> out;
  std::random_device rd;
  for (int p = 20000 + static_cast<int>(rd() % 12000); static_cast<int>(out.size()) < n; p = p >= 32000 ? 20000 : p + 1) {
    asio::ip::tcp::acceptor a(io);
    boost::system::error_code ec;
    a.open(asio::ip::tcp::v4(), ec);
    a.bind({asio::ip::make_address("127.0.0.1"), static_cast<std::uint16_t>(p)}, ec);
    if (!ec) out.push_back(p);
  }
  return out;
}

struct Trio {
  std::array<rtest::TempDir, 3> dirs;
  std::array<std::unique_ptr<node::Runtime>, 3> rt;
  std::vector<int> ports = free_ports(6);
  std::uint32_t snapshot_every;

  explicit Trio(std::uint32_t every = 10'000) : snapshot_every(every) {
    for (int i = 0; i < 3; ++i) start(i);
  }
  ~Trio() {
    for (int i = 0; i < 3; ++i) stop(i);
  }
  std::string client_addr(int i) const { return std::format("127.0.0.1:{}", ports[i]); }
  void start(int i) {
    Config c;
    c.node_id = std::format("n{}", i + 1);
    c.data_dir = dirs[i].str();
    c.tcp_host = c.http_host = "127.0.0.1";
    c.tcp_port = static_cast<std::uint16_t>(ports[i]);
    c.http_port = 0;
    c.io_threads = 2;
    c.fsync = FsyncPolicy::never;
    c.tick_interval_ms = 5;
    c.crash_dumps = false;
    c.log_stderr = std::getenv("RSTRATIX_TEST_LOG") != nullptr;
    c.auth_required = false;
    c.cluster_secret = "test-secret-0123456789";
    c.replication_id = i + 1;
    c.replication_port = static_cast<std::uint16_t>(ports[3 + i]);
    for (int k = 0; k < 3; ++k) {
      c.replication_peers += std::format("{}{}=127.0.0.1:{}", k ? "," : "", k + 1, ports[3 + k]);
      c.replication_clients += std::format("{}{}=127.0.0.1:{}", k ? "," : "", k + 1, ports[k]);
    }
    c.replication_tick_ms = 20;
    c.replication_election_ticks = 10;
    c.replication_fsync = false;
    c.replication_snapshot_every = snapshot_every;
    rt[i] = std::make_unique<node::Runtime>(c);
    rt[i]->start();
  }
  void stop(int i) {
    if (rt[i]) rt[i]->stop();
    rt[i].reset();
  }
  std::shared_ptr<Stream> stream(int i, const std::string& name) { return rt[i] ? rt[i]->broker().stream(name) : nullptr; }
  int leader(const std::string& name) {
    int l = -1;
    CHECK(rtest::eventually([&] {
      for (int i = 0; i < 3; ++i)
        if (auto s = stream(i, name))
          if (auto r = s->replicator(); r && r->leading()) return l = i, true;
      return false;
    }, 20s));
    return l;
  }
  std::unique_ptr<client::ClusterClient> client() {
    client::ClusterOptions o;
    for (int i = 0; i < 3; ++i) o.endpoints.push_back(client_addr(i));
    o.client.connect_timeout = 1s;
    o.client.request_timeout = 3s;
    return REQUIRE_OK(client::ClusterClient::connect(o));
  }
  std::unique_ptr<client::Client> direct(int i) {
    client::Options o;
    o.port = static_cast<std::uint16_t>(ports[i]);
    return REQUIRE_OK(client::Client::connect(o));
  }
  // Same offsets, ids and payloads everywhere.
  bool converged(const std::string& name) {
    return rtest::eventually([&] {
      std::vector<std::string> sums;
      for (int i = 0; i < 3; ++i) {
        if (!rt[i]) continue;
        auto s = stream(i, name);
        if (!s) return false;
        std::string sum;
        for (std::uint32_t p = 0; p < s->partition_count(); ++p) {
          sum += std::format("[{}:{}]", s->start_offset(p), s->end_offset(p));
          auto ms = s->fetch(p, s->start_offset(p), 100'000, 64 << 20);
          if (!ms) return false;
          for (auto& m : *ms) sum += std::format("{}/{}/{};", m.offset, m.msg_id, m.payload);
        }
        sums.push_back(sum);
      }
      for (auto& x : sums)
        if (x != sums.front()) return false;
      return true;
    }, 20s);
  }
};

Message msg(std::string id, std::string payload, std::string key = {}) {
  Message m;
  m.msg_id = std::move(id);
  m.payload = std::move(payload);
  m.key = std::move(key);
  return m;
}
json::object create(const std::string& name, int partitions = 1) {
  return {{"op", "stream.create"}, {"config", json::object{{"name", name}, {"partitions", partitions}, {"replicas", 3}}}};
}

}  // namespace

TEST("replicated stream/publish, dedup, reads at the leader, identical copies") {
  Trio t;
  auto c = t.client();
  REQUIRE_OK(c->admin(create("orders", 3)));
  for (int i = 0; i < 60; ++i) REQUIRE_OK(c->publish_stream("orders", msg(std::format("a-{}", i), std::to_string(i), std::format("k{}", i % 7))));
  auto again = REQUIRE_OK(c->publish_stream("orders", msg("a-5", "5", "k5")));
  CHECK(again.streams.at(0).duplicate);
  std::vector<Message> batch;
  for (int i = 0; i < 30; ++i) batch.push_back(msg(std::format("b-{}", i % 25), "b", std::format("k{}", i % 7)));  // 5 repeats inside
  auto acks = REQUIRE_OK(c->publish_batch("orders", batch));
  int dups = 0;
  for (auto& a : acks) dups += a.duplicate;
  CHECK_EQ(dups, 5);
  CHECK(t.converged("orders"));
  auto l = t.leader("orders");
  std::uint64_t total = 0;
  for (std::uint32_t p = 0; p < 3; ++p) total += t.stream(l, "orders")->end_offset(p);
  CHECK_EQ(total, 85u);
  for (int i = 0; i < 3; ++i) CHECK(rtest::eventually([&] { return t.stream(i, "orders")->duplicates() >= 1; }));
  // a follower names the leader instead of serving stale data
  auto f = t.direct((l + 1) % 3);
  auto no = f->fetch("orders", 0, 0);
  CHECK(!no && no.error().message.find("at " + t.client_addr(l)) != std::string::npos);
  auto info = REQUIRE_OK(t.direct(l)->admin({{"op", "stream.info"}, {"name", "orders"}}));
  CHECK_EQ(json::value_to<std::string>(info.at("replication").at("role")), "leader");
}

TEST("replicated stream/leader stops: nothing acknowledged is lost, repeats are still recognised") {
  Trio t;
  auto c = t.client();
  REQUIRE_OK(c->admin(create("orders", 2)));
  std::atomic<bool> stop{false};
  std::set<int> acked;
  std::thread producer([&] {
    for (int i = 0; !stop; ++i)
      if (c->publish_stream("orders", msg(std::format("m-{}", i), std::to_string(i), std::to_string(i % 5)))) acked.insert(i);
  });
  std::this_thread::sleep_for(300ms);
  auto l = t.leader("orders");
  t.stop(l);
  std::this_thread::sleep_for(2500ms);
  stop = true;
  producer.join();
  auto n = static_cast<int>(acked.size());
  CHECK(n > 50);
  auto l2 = t.leader("orders");
  CHECK(l2 != l);
  // sent again after the failover: every one is a duplicate
  for (int i = 0; i < std::min(n, 200); i += 7)
    CHECK(REQUIRE_OK(c->publish_stream("orders", msg(std::format("m-{}", i), "again", std::to_string(i % 5)))).streams.at(0).duplicate);
  std::map<std::string, int> seen;
  for (std::uint32_t p = 0; p < 2; ++p)
    for (auto& m : REQUIRE_OK(t.stream(l2, "orders")->fetch(p, 0, 1'000'000, 1 << 30))) ++seen[m.msg_id];
  for (int i : acked) CHECK_EQ(seen[std::format("m-{}", i)], 1);
  for (auto& [_, k] : seen) CHECK_EQ(k, 1);
  t.start(l);  // it catches up from the log
  CHECK(t.converged("orders"));
}

TEST("replicated stream/a node with an empty disk copies the stream from a snapshot") {
  Trio t(50);  // snapshot and compact early
  auto c = t.client();
  REQUIRE_OK(c->admin(create("orders", 2)));
  for (int i = 0; i < 300; ++i) REQUIRE_OK(c->publish_stream("orders", msg(std::format("m-{}", i), std::string(200, 'x'), std::to_string(i % 9))));
  auto l = t.leader("orders");
  auto f = (l + 1) % 3;
  t.stop(f);
  std::filesystem::remove_all(t.dirs[f].path);
  std::filesystem::create_directories(t.dirs[f].path);
  for (int i = 300; i < 600; ++i) REQUIRE_OK(c->publish_stream("orders", msg(std::format("m-{}", i), "y", std::to_string(i % 9))));
  t.start(f);
  CHECK(t.converged("orders"));
  // restart from its own snapshot: nothing is doubled
  t.stop(f);
  t.start(f);
  CHECK(t.converged("orders"));
  // it can lead, and knows the ids it copied
  // (a transfer is given up when the target does not catch up in time: asked again)
  CHECK(rtest::eventually([&] {
    (void)c->admin({{"op", "replication.transfer"}, {"kind", "stream"}, {"name", "orders"}, {"to", f + 1}});
    return rtest::eventually([&] { return t.leader("orders") == f; }, 1s);
  }, 20s));
  CHECK(REQUIRE_OK(c->publish_stream("orders", msg("m-10", "z", "1"))).streams.at(0).duplicate);
}

TEST("replicated stream/group offsets, purge, update and delete reach every copy") {
  Trio t;
  auto c = t.client();
  REQUIRE_OK(c->admin(create("orders")));
  for (int i = 0; i < 40; ++i) REQUIRE_OK(c->publish_stream("orders", msg({}, std::to_string(i))));
  client::GroupConsumerOptions g;
  g.group = "billing";
  g.streams = {"orders"};
  g.max_batch = 10;
  g.wait_ms = 50;
  int next = 0;
  // the leader changes while the group reads: it goes on where it had committed
  std::jthread mover([&] {
    std::this_thread::sleep_for(100ms);
    auto l = t.leader("orders");
    (void)c->admin({{"op", "replication.transfer"}, {"kind", "stream"}, {"name", "orders"}, {"to", (l + 1) % 3 + 1}});
  });
  std::set<int> got;
  REQUIRE_OK(c->run_group_consumer(g, [&](const Message& m, std::uint32_t) {
    got.insert(std::stoi(m.payload));
    next = std::max(next, std::stoi(m.payload) + 1);
    std::this_thread::sleep_for(10ms);
    return next < 40;
  }));
  mover.join();
  CHECK_EQ(got.size(), 40u);
  for (int i = 0; i < 3; ++i)
    CHECK(rtest::eventually([&] { return t.rt[i]->broker().groups().committed("billing", "orders", 0) == std::optional<std::uint64_t>(40); }));
  REQUIRE_OK(c->admin({{"op", "group.reset_offset"}, {"group", "billing"}, {"stream", "orders"}, {"partition", 0}, {"to", "earliest"}}));
  for (int i = 0; i < 3; ++i)
    CHECK(rtest::eventually([&] { return t.rt[i]->broker().groups().committed("billing", "orders", 0) == std::optional<std::uint64_t>(0); }));
  auto cfg = create("orders").at("config").as_object();
  cfg["partitions"] = 4;
  REQUIRE_OK(c->admin({{"op", "stream.update"}, {"name", "orders"}, {"config", cfg}}));
  REQUIRE_OK(c->admin({{"op", "stream.purge"}, {"name", "orders"}}));
  for (int i = 0; i < 3; ++i)
    CHECK(rtest::eventually([&] { return t.stream(i, "orders")->partition_count() == 4 && t.stream(i, "orders")->start_offset(0) == 40; }));
  // deleted while one node is down, and created again: the old copy must not come back
  auto down = (t.leader("orders") + 1) % 3;
  t.stop(down);
  REQUIRE_OK(c->admin({{"op", "stream.delete"}, {"name", "orders"}}));
  REQUIRE_OK(c->admin(create("orders")));
  REQUIRE_OK(c->publish_stream("orders", msg("new", "new")));
  t.start(down);
  CHECK(rtest::eventually([&] { auto s = t.stream(down, "orders"); return s && s->replicator() && s->end_offset(0) == 1; }, 20s));
  CHECK(t.converged("orders"));
}

TEST("replicated stream/what is not supported is refused with a reason") {
  Trio t;
  auto c = t.client();
  auto two = create("x");
  two["config"].as_object()["replicas"] = 2;
  CHECK(!c->admin(two));
  auto mem = create("x");
  mem["config"].as_object()["storage"] = "memory";
  CHECK(!c->admin(mem));
  REQUIRE_OK(c->admin(create("orders")));
  auto l = t.direct(t.leader("orders"));
  Message m;
  m.payload = "p";
  CHECK(!l->publish_txn({{false, "orders", -1, m}}));
  // without a majority a write fails instead of being acknowledged
  auto lead = t.leader("orders");
  auto d = t.direct(lead);
  t.stop((lead + 1) % 3);
  t.stop((lead + 2) % 3);
  auto r = d->publish_stream("orders", m);
  CHECK(!r && r.error().code == Errc::unavailable);
}

TEST("replicated stream/a node stops while publishes are pouring in") {
  Trio t;
  auto c = t.client();
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", json::object{{"name", "busy"}, {"partitions", 2}, {"replicas", 3}}}}));
  // Straight into the leader's stream, as the server's request threads do.
  for (int round = 0; round < 3; ++round) {
    int l = t.leader("busy");
    CHECK(l >= 0);
    std::atomic<bool> stop{false};
    std::vector<std::thread> writers;
    for (int w = 0; w < 6; ++w)
      writers.emplace_back([&, s = t.stream(l, "busy"), w] {
        for (int i = 0; !stop; ++i) (void)s->publish(msg(std::format("{}-{}-{}", round, w, i), "x"));
      });
    std::this_thread::sleep_for(50ms);
    auto t0 = std::chrono::steady_clock::now();
    // stops replication with writers inside, as in the server
    t.rt[l]->replication()->stop();
    CHECK(std::chrono::steady_clock::now() - t0 < 10s);
    stop = true;
    for (auto& w : writers) w.join();
    t.stop(l);
    t.start(l);
  }
}

TEST("cluster client/queue consumers and subscriptions survive a failover") {
  Trio t;
  auto c = t.client();
  REQUIRE_OK(c->admin({{"op", "queue.create"}, {"config", json::object{{"name", "jobs"}, {"replicas", 3}, {"dedup_window_ms", 60000}}}}));
  std::mutex mu;
  std::set<std::string> done;
  REQUIRE_OK(c->consume("jobs", 10, [&](client::Delivery d, client::Client& on) {
    // Counted when delivered: an ack may be recorded and its confirmation lost with the
    // leader, and then the job rightly does not come again.
    (void)on.ack("jobs", d.tag, false, true);
    std::lock_guard lk(mu);
    done.insert(d.msg.payload);
  }));
  for (int i = 0; i < 50; ++i) REQUIRE_OK(c->publish_queue("jobs", msg(std::format("j-{}", i), std::to_string(i))));
  int l = -1;
  for (int i = 0; i < 3; ++i)
    if (t.rt[i]->replication()->leader("jobs").local) l = i;
  CHECK(l >= 0);
  t.stop(l);
  for (int i = 50; i < 100; ++i) REQUIRE_OK(c->publish_queue("jobs", msg(std::format("j-{}", i), std::to_string(i))));
  CHECK(rtest::eventually([&] {
    std::lock_guard lk(mu);
    return done.size() == 100;
  }, 20s));
  // whoever leads now: everything is settled
  CHECK(rtest::eventually([&] {
    for (int i = 0; i < 3; ++i)
      if (t.rt[i] && t.rt[i]->replication()->leader("jobs").local) return t.rt[i]->broker().queue("jobs")->depth() == 0;
    return false;
  }, 20s));
}
