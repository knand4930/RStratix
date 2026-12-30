// Queues and streams with fewer copies than the cluster has nodes: every node serves requests
// for all of them, copies are spread over zones, move while in use, and leave nothing behind.
#include <sys/resource.h>

#include <atomic>
#include <map>
#include <set>
#include <thread>

#include "rstratix/common/json_util.hpp"
#include "rstratix/node/online_backup.hpp"
#include "rstratix/ops/backup.hpp"
#include "trio_fixture.hpp"

using namespace trio;
namespace json = boost::json;
namespace fs = std::filesystem;

namespace {
Message msg(const std::string& id, const std::string& payload = "x") {
  Message m;
  m.msg_id = id;
  m.key = id;
  m.payload = payload;
  return m;
}

struct Six : Trio {
  int nodes;
  static std::uint32_t files(std::uint32_t every) {  // six nodes in one process need more than the usual 1,024
    rlimit l{};
    if (::getrlimit(RLIMIT_NOFILE, &l) == 0) l.rlim_cur = l.rlim_max, (void)::setrlimit(RLIMIT_NOFILE, &l);
    return every;
  }
  explicit Six(int n = 6, std::uint32_t every = 200, std::function<void(Config&, int)> tw = {})
      : Trio(files(every), [tw](Config& c, int i) {
          c.replication_zone = std::string(1, static_cast<char>('a' + i / 2));  // two nodes in each of a, b, c
          if (tw) tw(c, i);
        }), nodes(n) {
    for (int i = 3; i < n; ++i) {
      start(i);
      REQUIRE_OK(admin({{"op", "replicas.add"}, {"id", i + 1}, {"raft", raft_addr(i)}, {"client", client_addr(i)}}));
    }
    CHECK(finished(static_cast<std::size_t>(n)));
    CHECK(rtest::eventually([&] {  // the zones are known everywhere
      for (int i = 0; i < n; ++i) {
        auto l = list(i);
        for (auto& r : l["replicas"].as_array())
          if (!r.as_object().contains("zone")) return false;
      }
      return true;
    }, 20s));
  }
  Result<json::value> admin(const json::object& req) { return client()->admin(req); }
  json::object list(int i) { return REQUIRE_OK(direct(i)->admin({{"op", "replicas.list"}})).as_object(); }
  bool finished(std::size_t n, int on = -1) {
    json::object last;
    bool ok = rtest::eventually([&] {
      for (int i = 0; i < kMax; ++i) {
        if (!rt[i] || (on >= 0 && i != on)) continue;
        try {
          last = list(i);
        } catch (const std::exception&) {
          return false;
        }
        if (!last["finished"].as_bool() || last["replicas"].as_array().size() != n) return false;
      }
      return true;
    }, 60s);
    if (!ok) std::cout << "    " << json::serialize(last) << "\n";
    return ok;
  }
  // Numbers (from 0) of the nodes that are to hold it.
  std::set<int> on(bool stream, const std::string& name) {
    std::set<int> out;
    int i = 0;
    while (!rt[i]) ++i;
    json::object r;
    CHECK(rtest::eventually([&] {  // not there while a copy is replaced by an empty one
      auto info = REQUIRE_OK(direct(i)->admin({{"op", stream ? "stream.info" : "queue.info"}, {"name", name}})).as_object();
      if (auto* x = info.if_contains("replication")) r = x->as_object();
      return !r.empty();
    }, 5s));
    for (auto& x : r[stream ? "replicas" : "members"].as_array()) out.insert(x.to_number<int>() - 1);
    return out;
  }
  std::set<int> holders(const std::string& name) {  // who really has data of the stream
    std::set<int> out;
    for (int i = 0; i < kMax; ++i)
      if (auto s = stream(i, name)) {
        std::uint64_t n = 0;
        for (std::uint32_t p = 0; p < s->partition_count(); ++p) n += s->end_offset(p);
        if (n) out.insert(i);
      }
    return out;
  }
  bool settled(const std::string& name) {
    return rtest::eventually([&] { return holders(name) == on(true, name); }, 40s);
  }
  std::set<std::string> ids(int i, const std::string& name) {
    std::set<std::string> out;
    auto s = stream(i, name);
    for (std::uint32_t p = 0; s && p < s->partition_count(); ++p)
      for (auto& m : REQUIRE_OK(s->fetch(p, 0, 1'000'000, 256 << 20))) CHECK(out.insert(std::format("{}/{}/{}", p, m.offset, m.msg_id)).second);
    return out;
  }
  std::unique_ptr<client::ClusterClient> through(int i) {
    client::ClusterOptions o;
    o.endpoints = {client_addr(i)};
    o.client.connect_timeout = 1s;
    o.client.request_timeout = 5s;
    return REQUIRE_OK(client::ClusterClient::connect(o));
  }
  void place(const std::string& kind, const std::string& name, const std::set<int>& to) {
    json::array ids;
    for (int i : to) ids.push_back(i + 1);
    REQUIRE_OK(admin({{"op", "replicas.place"}, {"kind", kind}, {"name", name}, {"nodes", ids}}));
  }
};
std::set<char> zones(const std::set<int>& nodes) {
  std::set<char> out;
  for (int i : nodes) out.insert(static_cast<char>('a' + i / 2));
  return out;
}

// Publishes to "s" and "q" until stopped.
struct Load {
  std::unique_ptr<client::ClusterClient> c;
  std::set<std::string> events, jobs;
  std::atomic<bool> stop{false};
  std::atomic<int> done{0};
  std::int64_t longest_ms = 0;
  std::thread t;
  explicit Load(Six& s) : c(s.client()) {
    t = std::thread([this] {
      for (int i = 0; !stop; ++i) {
        auto t0 = mono_us();
        auto id = std::format("m{}", i);
        if (c->publish_stream("s", msg(id, std::string(i % 10 ? 100 : 5000, 's')))) events.insert(id), ++done;
        if (c->publish_queue("q", msg("j" + id))) jobs.insert("j" + id);
        longest_ms = std::max(longest_ms, (mono_us() - t0) / 1000);
        std::this_thread::sleep_for(1ms);
      }
    });
  }
  bool goes_on(std::chrono::seconds t = 20s) {
    return rtest::eventually([&, from = done.load()] { return done > from + 50; }, t);
  }
  void finish() {
    stop = true;
    if (t.joinable()) t.join();
  }
  ~Load() { finish(); }
};
// Everything confirmed is on every copy, and the queue gives out all of its jobs.
void check(Six& t, Load& l) {
  auto on = t.on(true, "s");
  std::optional<std::set<std::string>> first;
  for (int i : on) {
    if (!t.rt[i]) continue;
    CHECK(rtest::eventually([&] {
      auto have = t.ids(i, "s");
      std::set<std::string> ids;
      for (auto& x : have) ids.insert(x.substr(x.rfind('/') + 1));
      for (auto& x : l.events)
        if (!ids.contains(x)) return false;
      return !first || have == *first;
    }, 20s));
    if (!first) first = t.ids(i, "s");
  }
  std::mutex mu;
  std::set<std::string> got;
  auto c = t.client();
  auto sub = REQUIRE_OK(c->consume("q", 500, [&](client::Delivery d, client::Client& on) {
    on.ack("q", d.tag);
    std::lock_guard lk(mu);
    got.insert(d.msg.msg_id);
  }));
  CHECK(rtest::eventually([&] {
    std::lock_guard lk(mu);
    for (auto& x : l.jobs)
      if (!got.contains(x)) return false;
    return true;
  }, 30s));
  (void)c->cancel(sub);
  c->close();
}
}  // namespace

TEST("placement/six nodes, three copies in three zones: every node takes every request, others store nothing") {
  Six t;
  auto c = t.client();
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "s"}, {"partitions", 3}, {"leaders", 3}, {"replicas", 3}, {"follower_reads", true}, {"dedup_window_ms", 60'000}}}}));
  REQUIRE_OK(c->admin({{"op", "queue.create"}, {"config", {{"name", "q"}, {"replicas", 3}}}}));
  std::map<int, int> held;
  for (int k = 0; k < 20; ++k) {
    auto name = std::format("q{}", k);
    REQUIRE_OK(c->admin({{"op", "queue.create"}, {"config", {{"name", name}, {"replicas", 3}}}}));
    CHECK(rtest::eventually([&] { return t.rt[0]->broker().queue(name) != nullptr; }, 5s));
    auto on = t.on(false, name);
    CHECK_EQ(on.size(), 3u);
    CHECK_EQ(zones(on).size(), 3u);
    for (int i : on) ++held[i];
  }
  for (auto& [i, n] : held) CHECK(n >= 8 && n <= 12);  // ten each, a little more for those without "s"
  CHECK_EQ(zones(t.on(true, "s")).size(), 3u);
  REQUIRE_OK(c->admin({{"op", "exchange.declare"}, {"config", {{"name", "x"}, {"type", "fanout"}, {"shared", true}}}}));
  REQUIRE_OK(c->admin({{"op", "bind"}, {"exchange", "x"}, {"binding", {{"kind", "queue"}, {"destination", "q"}}}}));
  std::set<std::string> events, jobs;
  for (int i = 0; i < t.nodes; ++i) {  // each node alone is known to its client
    auto cl = t.through(i);
    for (int k = 0; k < 20; ++k) {
      auto id = std::format("{}-{}", i, k);
      REQUIRE_OK(cl->publish_stream("s", msg(id)));
      REQUIRE_OK(cl->publish_queue("q", msg("j" + id)));
      events.insert(id), jobs.insert("j" + id);
    }
    std::vector<client::Client::TxnItem> items;
    items.push_back({false, "s", -1, msg(std::format("t{}", i))});
    items.push_back({true, "q", -1, msg(std::format("jt{}", i))});
    REQUIRE_OK(cl->publish_txn(items));
    events.insert(std::format("t{}", i)), jobs.insert(std::format("jt{}", i));
    // The settings are the same everywhere, and it says whether it holds a copy.
    auto info = REQUIRE_OK(t.direct(i)->admin({{"op", "stream.info"}, {"name", "s"}})).as_object()["replication"].as_object();
    CHECK_EQ(info["held"].as_bool(), t.on(true, "s").contains(i));
  }
  CHECK(t.settled("s"));
  for (int i : t.on(true, "s"))
    CHECK(rtest::eventually([&] {
      std::set<std::string> ids;
      for (auto& x : t.ids(i, "s")) ids.insert(x.substr(x.rfind('/') + 1));
      return ids == events;
    }, 10s));
  // Read through a node without a copy, by a client that knows only that one.
  for (int i = 0; i < t.nodes; ++i) {
    if (t.on(true, "s").contains(i)) continue;
    auto r = t.direct(i)->fetch("s", 0, 0, 10);
    CHECK(!r.has_value());
    CHECK(r.error().message.starts_with("not_leader"));
    CHECK(r.error().message.find("127.0.0.1:") != std::string::npos);
    auto g = t.direct(i)->get("q", 10);
    if (!t.on(false, "q").contains(i)) CHECK(!g.has_value() && g.error().message.starts_with("not_leader"));
  }
  // New partitions reach the nodes that hold nothing of it as well.
  auto cfg = REQUIRE_OK(c->admin({{"op", "stream.info"}, {"name", "s"}})).as_object()["config"].as_object();
  cfg["partitions"] = 6;
  REQUIRE_OK(c->admin({{"op", "stream.update"}, {"config", cfg}}));
  CHECK(rtest::eventually([&] {
    for (int i = 0; i < t.nodes; ++i)
      if (t.stream(i, "s")->partition_count() != 6) return false;
    return true;
  }, 10s));
  // Everything stops and starts: the empty ones stay empty and know the leaders again.
  for (int i = 0; i < t.nodes; ++i) t.stop(i);
  for (int i = 0; i < t.nodes; ++i) t.start(i);
  for (int i = 0; i < t.nodes; ++i) {
    auto cl = t.through(i);
    auto id = std::format("again{}", i);
    REQUIRE_OK(cl->publish_stream("s", msg(id)));
    REQUIRE_OK(cl->publish_queue("q", msg("j" + id)));
    jobs.insert("j" + id);
  }
  CHECK(t.settled("s"));
  std::mutex mu;
  std::map<std::string, int> got;
  int other = 0;
  while (t.on(false, "q").contains(other)) ++other;
  auto cl = t.through(other);
  auto sub = REQUIRE_OK(cl->consume("q", 100, [&](client::Delivery d, client::Client& on) {
    on.ack("q", d.tag);
    std::lock_guard lk(mu);
    ++got[d.msg.msg_id];
  }));
  CHECK(rtest::eventually([&] {
    std::lock_guard lk(mu);
    return got.size() == jobs.size();
  }, 20s));
  (void)cl->cancel(sub);
  cl->close();
  c->close();
}

TEST("placement/a whole zone stops: nothing confirmed is lost and writes go on") {
  Six t;
  auto c = t.client();
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "s"}, {"partitions", 3}, {"leaders", 3}, {"replicas", 3}}}}));
  REQUIRE_OK(c->admin({{"op", "queue.create"}, {"config", {{"name", "q"}, {"replicas", 3}}}}));
  Load l(t);
  CHECK(l.goes_on());
  for (int zone = 0; zone < 3; ++zone) {
    std::thread a([&] { t.stop(zone * 2); }), b([&] { t.stop(zone * 2 + 1); });
    a.join(), b.join();
    CHECK(l.goes_on(30s));
    t.start(zone * 2), t.start(zone * 2 + 1);
    CHECK(t.finished(6));
    CHECK(l.goes_on(30s));
  }
  l.finish();
  std::cout << std::format("    {} events and {} jobs confirmed, the longest wait {} ms\n", l.events.size(), l.jobs.size(), l.longest_ms);
  check(t, l);
  c->close();
}

TEST("placement/copies move to other nodes and back under load; what they left is removed") {
  Six t;
  auto c = t.client();
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "s"}, {"partitions", 2}, {"leaders", 2}, {"replicas", 3}}}, {"nodes", {1, 2, 3}}}));
  REQUIRE_OK(c->admin({{"op", "queue.create"}, {"config", {{"name", "q"}, {"replicas", 3}}}, {"nodes", {1, 2, 3}}}));
  // A binding of this node only, to the queue: it stays when the copy goes.
  REQUIRE_OK(t.direct(0)->admin({{"op", "exchange.declare"}, {"config", {{"name", "own"}, {"type", "fanout"}}}}));
  REQUIRE_OK(t.direct(0)->admin({{"op", "bind"}, {"exchange", "own"}, {"binding", {{"kind", "queue"}, {"destination", "q"}}}}));
  Load l(t);
  CHECK(l.goes_on());
  auto step = [&](const std::set<int>& to) {
    t.place("stream", "s", to);
    t.place("queue", "q", to);
    CHECK(t.finished(6));
    CHECK(t.settled("s"));
    CHECK(l.goes_on());
    CHECK_EQ(t.on(true, "s"), to);
    CHECK_EQ(t.on(false, "q"), to);
    for (int i = 0; i < 6; ++i) {
      CHECK(rtest::eventually([&] {
        auto info = REQUIRE_OK(t.direct(i)->admin({{"op", "queue.info"}, {"name", "q"}})).as_object();
        if (!info.contains("replication")) return false;  // just now replaced by an empty one
        return info["replication"].as_object()["held"].as_bool() == to.contains(i) && (info["next_seq"].to_number<std::uint64_t>() > 0) == to.contains(i);
      }, 20s));
    }
    CHECK(rtest::eventually([&] {  // the settings say how many there are
      auto r = REQUIRE_OK(c->admin({{"op", "stream.info"}, {"name", "s"}})).as_object()["config"].as_object()["replicas"].to_number<std::size_t>();
      auto q = REQUIRE_OK(c->admin({{"op", "queue.info"}, {"name", "q"}})).as_object()["config"].as_object()["replicas"].to_number<std::size_t>();
      return r == to.size() && q == to.size();
    }, 20s));
  };
  step({3, 4, 5});
  t.stop(0);  // an empty one starts again
  t.start(0);
  CHECK(t.finished(6));
  CHECK_EQ(t.rt[0]->broker().exchange("own")->bindings().size(), 1u);
  step({0, 1, 2});  // back where it was: they start from nothing
  CHECK_EQ(t.rt[0]->broker().exchange("own")->bindings().size(), 1u);
  step({0, 1, 2, 3, 4});
  step({2, 5});
  REQUIRE_OK(t.admin({{"op", "replicas.place"}, {"kind", "queue"}, {"name", "q"}, {"replicas", 3}}));
  REQUIRE_OK(t.admin({{"op", "replicas.place"}, {"kind", "stream"}, {"name", "s"}, {"all", true}}));
  CHECK(t.finished(6));
  CHECK_EQ(t.on(false, "q").size(), 3u);
  CHECK(t.on(false, "q").contains(2) && t.on(false, "q").contains(5));
  CHECK_EQ(t.on(true, "s").size(), 6u);
  l.finish();
  std::cout << std::format("    {} events and {} jobs confirmed, the longest wait {} ms\n", l.events.size(), l.jobs.size(), l.longest_ms);
  check(t, l);
  c->close();
}

TEST("placement/a node leaves the cluster: another one takes over its copies") {
  Six t(5);
  auto c = t.client();
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "s"}, {"partitions", 3}, {"replicas", 3}}}}));
  REQUIRE_OK(c->admin({{"op", "queue.create"}, {"config", {{"name", "q"}, {"replicas", 3}}}}));
  Load l(t);
  CHECK(l.goes_on());
  auto s = t.on(true, "s"), q = t.on(false, "q");
  int out = -1;
  for (int i : s)
    if (q.contains(i)) out = i;
  if (out < 0) out = *s.begin();
  t.stop(out);  // dead, not only unwanted
  CHECK(l.goes_on(30s));
  REQUIRE_OK(t.admin({{"op", "replicas.remove"}, {"id", out + 1}}));
  CHECK(t.finished(4));
  auto s2 = t.on(true, "s"), q2 = t.on(false, "q");
  CHECK_EQ(s2.size(), 3u);
  CHECK_EQ(q2.size(), 3u);
  CHECK(!s2.contains(out) && !q2.contains(out));
  for (int i : s)
    if (i != out) CHECK(s2.contains(i));  // nothing moved without need
  CHECK(l.goes_on(30s));
  l.finish();
  check(t, l);
  c->close();
}

TEST("placement/twice as many nodes, half as much on each disk") {
  auto per_node = [](Trio& t, client::ClusterClient& c) {
    for (int k = 0; k < 12; ++k) {
      auto name = std::format("s{}", k);
      REQUIRE_OK(c.admin({{"op", "stream.create"}, {"config", {{"name", name}, {"replicas", 3}}}}));
      for (int b = 0; b < 16; ++b) {
        std::vector<Message> ms;
        for (int i = 0; i < 64; ++i) ms.push_back(msg(std::format("{}-{}", b, i), std::string(4096, static_cast<char>('a' + i % 26))));
        REQUIRE_OK(c.publish_batch(name, std::move(ms)));
      }
    }
    // The followers have it too, and stopping writes what is still in memory.
    CHECK(rtest::eventually([&] {
      std::uint64_t all = 0;
      for (int k = 0; k < 12; ++k)
        for (int i = 0; i < Trio::kMax; ++i)
          if (auto s = t.stream(i, std::format("s{}", k))) all += s->end_offset(0);
      return all == 12ull * 16 * 64 * 3;
    }, 30s));
    c.close();
    std::uint64_t bytes = 0, nodes = 0;
    for (int i = 0; i < Trio::kMax; ++i) {
      if (!t.rt[i]) continue;
      t.stop(i);
      ++nodes;
      for (auto& f : fs::recursive_directory_iterator(t.dirs[i].str()))
        if (f.is_regular_file()) bytes += f.file_size();
    }
    return static_cast<double>(bytes) / static_cast<double>(nodes);
  };
  double three, six;
  {
    Trio t;
    three = per_node(t, *t.client());
  }
  {
    Six t(6, 10'000);
    six = per_node(t, *t.client());
  }
  std::cout << std::format("    bytes per node: {:.1f} MB of three, {:.1f} MB of six\n", three / 1e6, six / 1e6);
  CHECK(six > three * 0.5 * 0.85 && six < three * 0.5 * 1.15);
}

TEST("placement/what is refused, and the backup of a node that does not hold everything") {
  rtest::TempDir out;
  Six t(4, 200, [&](Config& c, int i) { c.backup_dir = out.str() + "/b" + std::to_string(i); });
  auto c = t.client();
  auto create = [&](int replicas, json::array nodes = {}) {
    json::object req{{"op", "queue.create"}, {"config", {{"name", "bad"}, {"replicas", replicas}}}};
    if (!nodes.empty()) req["nodes"] = nodes;
    return c->admin(req);
  };
  CHECK(!create(5).has_value());
  CHECK(!create(3, {1, 2}).has_value());
  CHECK(!create(3, {1, 2, 2}).has_value());
  CHECK(!create(2, {1, 9}).has_value());
  CHECK(!c->admin({{"op", "replicas.place"}, {"kind", "queue"}, {"name", "none"}, {"replicas", 2}}).has_value());
  REQUIRE_OK(c->admin({{"op", "queue.create"}, {"config", {{"name", "here"}, {"replicas", 2}}}, {"nodes", {1, 2}}}));
  REQUIRE_OK(c->admin({{"op", "queue.create"}, {"config", {{"name", "there"}, {"replicas", 2}}}, {"nodes", {3, 4}}}));
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "far"}, {"replicas", 2}}}, {"nodes", {3, 4}}}));
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "both"}, {"replicas", 2}}}, {"nodes", {1, 3}}}));
  CHECK(!c->admin({{"op", "replicas.place"}, {"kind", "queue"}, {"name", "here"}, {"replicas", 1}}).has_value());
  CHECK(!c->admin({{"op", "queue.update"}, {"name", "here"}, {"config", {{"replicas", 3}}}}).has_value());
  for (int i = 0; i < 50; ++i) {
    REQUIRE_OK(c->publish_queue("here", msg(std::format("h{}", i))));
    REQUIRE_OK(c->publish_queue("there", msg(std::format("t{}", i))));
    REQUIRE_OK(c->publish_stream("far", msg(std::format("f{}", i))));
    REQUIRE_OK(c->publish_stream("both", msg(std::format("b{}", i))));
  }
  REQUIRE_OK(t.direct(0)->admin({{"op", "backup.create"}, {"name", "x"}}));
  json::object st;
  CHECK(rtest::eventually([&] {
    st = REQUIRE_OK(t.direct(0)->admin({{"op", "backup.status"}})).as_object();
    return st["state"] == "done" || st["state"] == "failed";
  }, 40s));
  if (st["state"] != "done") throw rtest::Failure(json::serialize(st));
  std::set<std::string> missing;
  for (auto& x : st["elsewhere"].as_array()) missing.insert(std::string(x.as_string()));
  CHECK(missing == (std::set<std::string>{"q:there", "s:far"}));
  auto to = fs::path(out.str()) / "new";
  auto info = REQUIRE_OK(ops::restore_backup(fs::path(out.str()) / "b0" / "x", to,
                                             [&](const ops::BackupInfo& x) { ops::make_new_cluster(to / "raft", x.replica, x.elsewhere, rtest::maybe_crypt()); }));
  CHECK_EQ(info.elsewhere.size(), 2u);
  std::vector<asio::ip::udp::socket> reserved;
  auto ports = free_ports(2, &reserved);
  Config n;
  rtest::maybe_encrypt(n);
  n.node_id = "new";
  n.data_dir = to.string();
  n.tcp_host = n.http_host = "127.0.0.1";
  n.tcp_port = static_cast<std::uint16_t>(ports[0]);
  n.http_port = 0;
  n.io_threads = 2;
  n.crash_dumps = n.log_stderr = n.auth_required = false;
  n.cluster_secret = "test-secret-0123456789";
  n.replication_id = 1;
  n.replication_port = static_cast<std::uint16_t>(ports[1]);
  n.replication_tick_ms = 20;
  n.replication_peers = std::format("1=127.0.0.1:{}", ports[1]);
  n.replication_clients = std::format("1=127.0.0.1:{}", ports[0]);
  node::Runtime rt(n);
  rt.start();
  CHECK(rtest::eventually([&] { return rt.replication()->leader("here").local && rt.replication()->stream_leader("both").local; }, 20s));
  CHECK_EQ(rt.broker().stream("both")->end_offset(0), 50u);
  CHECK_EQ(rt.broker().queue("here")->next_seq(), 50u);
  CHECK(!rt.broker().queue("there") && !rt.broker().stream("far"));
  rt.stop();
  c->close();
}
