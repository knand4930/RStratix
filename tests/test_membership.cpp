// Replicas added and removed while the cluster serves: nothing acknowledged is lost, every
// copy ends up equal, and the new members carry the cluster on their own.
#include <atomic>
#include <limits>
#include <set>
#include <thread>

#include "rstratix/common/json_util.hpp"
#include "trio_fixture.hpp"

using namespace trio;
namespace json = boost::json;

namespace {
Message msg(const std::string& id, const std::string& payload) {
  Message m;
  m.msg_id = id;
  m.key = id;
  m.payload = payload;
  return m;
}

struct Cluster : Trio {
  using Trio::Trio;
  Result<json::value> change(const json::object& req) { return client()->admin(req); }
  Result<json::value> add(int i) {
    return change({{"op", "replicas.add"}, {"id", i + 1}, {"raft", raft_addr(i)}, {"client", client_addr(i)}});
  }
  Result<json::value> remove(int i) { return change({{"op", "replicas.remove"}, {"id", i + 1}}); }
  // A leader that has not heard from the others yet, on a busy machine or just elected, refuses: try again.
  Result<json::value> take_out(int i) {
    auto r = remove(i);
    for (int k = 0; k < 100 && !r && r.error().code == Errc::conflict; ++k) {
      std::this_thread::sleep_for(100ms);
      r = remove(i);
    }
    return r;
  }
  json::object info(int i) { return REQUIRE_OK(direct(i)->admin({{"op", "replicas.list"}})).as_object(); }
  // `on`: a node that stays. Finished, and exactly these replicas.
  bool finished(int on, std::set<int> want, std::chrono::seconds t = 40s) {
    json::object last;
    bool ok = rtest::eventually([&] {
      try {
        last = info(on);
      } catch (const std::exception&) {
        return false;
      }
      std::set<int> have;
      for (auto& r : last["replicas"].as_array()) have.insert(static_cast<int>(r.as_object().at("id").to_number<int>()) - 1);
      return last["finished"].as_bool() && have == want;
    }, t);
    if (!ok) std::cout << "    " << json::serialize(last) << "\n";
    return ok;
  }
  std::set<std::string> ids(int i, const std::string& name) {
    std::set<std::string> out;
    auto s = stream(i, name);
    for (std::uint32_t p = 0; s && p < s->partition_count(); ++p)
      for (auto& m : REQUIRE_OK(s->fetch(p, 0, 1'000'000, 256 << 20))) out.insert(m.msg_id);
    return out;
  }
  int metadata_leader() {
    for (int i = 0; i < kMax; ++i)
      if (rt[i] && rt[i]->replication()->metadata_leader().local) return i;
    return -1;
  }
};

// Publishes to stream "s" and queue "q" until stopped; keeps what was acknowledged.
struct Load {
  std::unique_ptr<client::ClusterClient> c;
  std::set<std::string> acked;
  std::uint64_t queued = 0;
  std::int64_t longest_ms = 0;  // the longest time a publish took, retries included
  std::atomic<bool> stop{false};
  std::atomic<int> done{0};  // the size of `acked`, while it grows
  std::thread t;
  explicit Load(Cluster& cl, std::string prefix) : c(cl.client()) {
    t = std::thread([this, prefix] {
      for (int i = 0; !stop; ++i) {
        auto id = std::format("{}-{}", prefix, i);
        auto t0 = std::chrono::steady_clock::now();
        if (c->publish_stream("s", msg(id, std::string(100, 'x')))) acked.insert(id), ++done;
        if (i % 5 == 0) queued += c->publish_queue("q", msg("q" + id, "job")).has_value();
        longest_ms = std::max<std::int64_t>(longest_ms, std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count());
        std::this_thread::sleep_for(1ms);
      }
    });
  }
  void finish() {
    stop = true;
    if (t.joinable()) t.join();
  }
  ~Load() { finish(); }
};

void create(Cluster& t) {
  auto c = t.client();
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "s"}, {"partitions", 3}, {"replicas", 3}}}}));
  REQUIRE_OK(c->admin({{"op", "queue.create"}, {"config", {{"name", "q"}, {"durable", true}, {"replicas", 3}}}}));
  for (int b = 0; b < 10; ++b) {
    std::vector<Message> ms;
    for (int i = 0; i < 200; ++i) ms.push_back(msg(std::format("old-{}-{}", b, i), std::string(300, 'o')));
    REQUIRE_OK(c->publish_batch("s", ms));
  }
}
void check_all(Cluster& t, int on, const Load& l) {
  auto have = t.ids(on, "s");
  std::size_t missing = 0;
  for (auto& id : l.acked) missing += !have.contains(id);
  for (int b = 0; b < 10; ++b)
    for (int i = 0; i < 200; ++i) missing += !have.contains(std::format("old-{}-{}", b, i));
  CHECK_EQ(missing, 0u);
}
}  // namespace

TEST("membership/grow to four and shrink to three under load; the new replica carries on alone") {
  Cluster t(200);  // snapshots often: the new replica cannot get everything from the log
  create(t);
  Load l(t, "a");
  std::this_thread::sleep_for(300ms);
  t.start(3);
  REQUIRE_OK(t.add(3));
  REQUIRE_OK(t.add(3));  // repeating the request changes nothing
  CHECK(t.finished(3, {0, 1, 2, 3}));
  // Programs that create what they need at every start go on working.
  REQUIRE_OK(t.change({{"op", "stream.create"}, {"config", {{"name", "s"}, {"partitions", 3}, {"replicas", 3}}}}));
  REQUIRE_OK(t.change({{"op", "queue.create"}, {"config", {{"name", "q"}, {"durable", true}, {"replicas", 3}}}}));
  int out = t.metadata_leader();  // the hardest one to remove
  CHECK(out >= 0 && out < 3);
  REQUIRE_OK(t.take_out(out));
  std::set<int> rest{0, 1, 2, 3};
  rest.erase(out);
  CHECK(t.finished(3, rest));
  t.stop(out);
  std::this_thread::sleep_for(300ms);
  CHECK(rtest::eventually([&, from = l.done.load()] { return l.done > 50 && l.done > from + 10; }, 20s));  // writes go on
  l.finish();
  std::cout << std::format("    {} publishes acknowledged during the changes, the slowest after {} ms\n", l.acked.size(), l.longest_ms);
  CHECK(l.longest_ms < 5000);
  CHECK(t.converged("s"));
  for (int i : rest) check_all(t, i, l);
  // A stream made now lives on the new set, and one of its three members may fail.
  auto c = t.client();
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "late"}, {"replicas", 3}}}}));
  rest.erase(3);
  int down = *rest.begin();
  t.stop(down);
  REQUIRE_OK(c->publish_stream("late", msg("x", "x")));
  REQUIRE_OK(c->publish_stream("s", msg("y", "y")));
  // Everything restarts, with the configuration files as they were in the beginning.
  int other = *rest.rbegin();
  t.stop(3);
  t.stop(other);
  for (int i : {3, other, down}) t.start(i);
  c = t.client();
  REQUIRE_OK(c->publish_stream("s", msg("z", "z")));
  CHECK(t.finished(3, {3, other, down}));
  CHECK(t.converged("s"));
  CHECK(t.converged("late"));
  std::uint64_t jobs = 0;
  for (int i : {3, other, down}) CHECK(rtest::eventually([&] { return (jobs = t.rt[i]->broker().queue("q")->next_seq()) >= l.queued; }));
}

TEST("membership/a dead machine is replaced: writes go on, then another one may fail") {
  Cluster t(200);
  create(t);
  t.stop(2);
  Load l(t, "b");
  REQUIRE_OK(t.add(3));  // nobody answers there yet: it must not count
  std::this_thread::sleep_for(500ms);
  auto before = t.client();
  REQUIRE_OK(before->publish_stream("s", msg("while-joining", "x")));
  t.start(3);
  REQUIRE_OK(t.take_out(2));
  CHECK(t.finished(0, {0, 1, 3}));
  int lead = t.leader("s");
  int victim = lead == 3 ? 0 : lead;
  t.stop(victim);
  std::this_thread::sleep_for(500ms);
  REQUIRE_OK(t.client()->publish_stream("s", msg("after", "x")));
  l.finish();
  CHECK(t.converged("s"));
  check_all(t, 3, l);
  // The old machine comes back with its old data: it is not a member, and disturbs nobody.
  t.start(2);
  std::this_thread::sleep_for(700ms);
  REQUIRE_OK(t.client()->publish_stream("s", msg("still", "x")));
  CHECK(t.ids(3, "s").contains("still"));
}

TEST("membership/leaders fail in the middle of a change; it is finished by the next ones") {
  Cluster t(200);
  create(t);
  Load l(t, "c");
  t.start(3);
  REQUIRE_OK(t.add(3));
  for (int round = 0; round < 3; ++round) {
    std::this_thread::sleep_for(150ms * round);
    int m = t.metadata_leader();
    if (m < 0 || m == 3) m = round;
    t.stop(m);
    std::this_thread::sleep_for(400ms);
    t.start(m);
    CHECK(rtest::eventually([&] { return t.metadata_leader() >= 0; }, 10s));
  }
  CHECK(t.finished(3, {0, 1, 2, 3}));
  REQUIRE_OK(t.take_out(0));
  int lead = t.leader("s");
  if (lead != 0) {
    t.stop(lead);
    std::this_thread::sleep_for(400ms);
    t.start(lead);
  }
  CHECK(t.finished(3, {1, 2, 3}));
  t.stop(0);
  l.finish();
  CHECK(t.converged("s"));
  for (int i : {1, 2, 3}) check_all(t, i, l);
}

TEST("membership/requests that would harm the cluster are refused; a join can be cancelled") {
  Cluster t;
  create(t);
  auto refused = [](const Result<json::value>& r, Errc c) { return !r.has_value() && r.error().code == c; };
  CHECK(refused(t.change({{"op", "replicas.add"}, {"id", 0}, {"raft", "h:1"}, {"client", "h:2"}}), Errc::invalid_argument));
  for (auto* bad : {"nonsense", "h:", ":1", "h:0", "h:65536", "h:1x", "h:1,3=x:2", ""})
    CHECK(refused(t.change({{"op", "replicas.add"}, {"id", 4}, {"raft", bad}, {"client", "h:2"}}), Errc::invalid_argument));
  CHECK(refused(t.change({{"op", "replicas.add"}, {"id", 4}, {"raft", t.raft_addr(0)}, {"client", "h:2"}}), Errc::conflict));
  CHECK(refused(t.change({{"op", "replicas.add"}, {"id", 2}, {"raft", "h:1"}, {"client", "h:2"}}), Errc::already_exists));
  CHECK(refused(t.remove(4), Errc::not_found));
  // Node 4 never comes up: it is taken off the list again, and the cluster is as before.
  REQUIRE_OK(t.add(3));
  CHECK(!t.info(0)["finished"].as_bool());
  REQUIRE_OK(t.client()->publish_stream("s", msg("during", "x")));
  REQUIRE_OK(t.take_out(3));
  CHECK(t.finished(0, {0, 1, 2}));
  // With one replica down, removing a live one would leave no majority of the rest.
  t.stop(2);
  int live = t.metadata_leader();
  CHECK(rtest::eventually([&] {  // the leader has noticed that node 3 is gone
    if ((live = t.metadata_leader()) < 0) return false;
    auto rs = t.info(live)["replicas"].as_array();
    for (auto& r : rs)
      if (r.as_object().at("id").to_number<int>() == 3) return r.as_object().contains("up") && !r.as_object().at("up").as_bool();
    return false;
  }, 10s));
  CHECK(refused(t.remove(live == 0 ? 1 : 0), Errc::conflict));
  REQUIRE_OK(t.remove(2));  // the dead one may go
  CHECK(t.finished(live, {0, 1}));
  CHECK(refused(t.remove(live), Errc::invalid_argument));  // two must remain
  REQUIRE_OK(t.client()->publish_stream("s", msg("end", "x")));
}

TEST("membership/a client goes on after the only node it was given has been replaced") {
  Cluster t;
  create(t);
  client::ClusterOptions o;
  o.endpoints = {t.client_addr(0)};
  o.refresh = 200ms;
  auto c = REQUIRE_OK(client::ClusterClient::connect(o));
  auto knows = [&](int i) { return std::ranges::contains(c->endpoints(), t.client_addr(i)); };
  CHECK(rtest::eventually([&] { return knows(1) && knows(2); }, 10s));
  t.start(3);
  REQUIRE_OK(t.add(3));
  REQUIRE_OK(t.take_out(1));
  CHECK(t.finished(3, {0, 2, 3}));
  CHECK(rtest::eventually([&] { return knows(3) && !knows(1); }, 10s));
  t.stop(1);
  t.stop(0);
  REQUIRE_OK(c->publish_stream("s", msg("x", "x")));
  REQUIRE_OK(c->publish_queue("q", msg("y", "y")));
}

TEST("membership/a node that is behind in everything learns the new replicas before it copies from them") {
  Cluster t(200);
  create(t);
  auto c = t.client();
  auto jobs = [&](int from, int n) {
    for (int i = from; i < from + n; ++i) REQUIRE_OK(c->publish_queue("q", msg(std::format("j{}", i), "x")));
  };
  auto same = [&](int a, int b) {
    return rtest::eventually([&] {
      auto x = t.rt[a]->broker().queue("q"), y = t.rt[b]->broker().queue("q");
      return x && y && x->next_seq() == y->next_seq() && x->depth() == y->depth();
    }, 20s);
  };
  t.stop(2);
  // It gets the queue as a snapshot that names its source, once the log it misses is gone.
  // The leader keeps the log for a while for a replica that it has just heard from.
  auto log_of = [&](const char* k) {  // of the one that is behind: the leader is one of the two
    auto least = std::numeric_limits<std::uint64_t>::max();
    for (int i : {0, 1}) {
      auto st = REQUIRE_OK(t.direct(i)->admin({{"op", "replication.status"}})).as_object();
      least = std::min(least, st["queues"].as_object()["q"].as_object()[k].to_number<std::uint64_t>());
    }
    return least;
  };
  REQUIRE_OK(c->publish_queue("q", msg("first", "x")));
  const auto had = log_of("last_index");  // node 3 has no more than this
  int n = 0;
  CHECK(rtest::eventually([&] {
    jobs(n, 100);
    n += 100;
    return log_of("snapshot_index") > had;
  }, 30s));
  t.start(2);
  CHECK(same(0, 2));
  t.stop(2);
  // As if it had been killed before that copy was complete.
  int markers = 0;
  for (auto& f : std::filesystem::recursive_directory_iterator(t.dirs[2].path))
    if (f.path().filename() == "copied") ++markers, std::filesystem::remove(f.path());
  CHECK_EQ(markers, 1);
  // Meanwhile both machines it knows are replaced.
  for (int i : {3, 4}) {
    t.start(i);
    REQUIRE_OK(t.add(i));
  }
  CHECK(rtest::eventually([&] { return t.info(3)["pending"].to_number<int>() == 0; }, 30s));
  for (int i : {0, 1}) {
    REQUIRE_OK(t.remove(i));
    CHECK(t.finished(3, i == 0 ? std::set<int>{1, 2, 3, 4} : std::set<int>{2, 3, 4}));
    t.stop(i);
  }
  c = t.client();
  jobs(n, 50);
  t.start(2);
  CHECK(same(3, 2));
  CHECK(t.finished(2, {2, 3, 4}));
  t.stop(2);  // and it stops
}

namespace {
json::object replica(const json::object& info, int i) {
  for (auto& r : info.at("replicas").as_array())
    if (r.as_object().at("id").to_number<int>() == i + 1) return r.as_object();
  return {};
}
std::uint64_t num(const json::object& o, const char* k) { return o.at(k).to_number<std::uint64_t>(); }
// While it exists, nodes that are started pose as an older version.
struct Older {
  explicit Older(int level) { ::setenv("RSTRATIX_TEST_FEATURE_LEVEL", std::to_string(level).c_str(), 1); }
  ~Older() { ::unsetenv("RSTRATIX_TEST_FEATURE_LEVEL"); }
};
}  // namespace

TEST("membership/a dead replica is replaced by a spare without a command; one that comes back in time is not") {
  Cluster t(200, [](Config& c, int i) {
    c.replication_replace_after_ms = 8'000;
    c.replication_spare = i >= 3;
  });
  create(t);
  t.start(3);
  auto spares = [&] {
    int m = t.metadata_leader();
    return m < 0 ? std::size_t{0} : t.info(m)["spares"].as_array().size();
  };
  CHECK(rtest::eventually([&] { return spares() == 1; }, 10s));
  Load l(t, "auto");
  // Down for a while, again and again: together longer than the limit, never at once.
  for (int k = 0; k < 4; ++k) {
    t.stop(2);
    std::this_thread::sleep_for(2500ms);
    t.start(2);
    auto from = std::chrono::steady_clock::now();
    CHECK(rtest::eventually([&] { int m = t.metadata_leader(); return m >= 0 && t.finished(m, {0, 1, 2}) && (m == 2 || replica(t.info(m), 2).at("up").as_bool()); }, 20s));
    std::printf("    up again %lld ms after its start\n", static_cast<long long>(std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - from).count()));
  }
  CHECK_EQ(num(t.info(0), "changes"), 0u);
  // For good, and it is the leader of the metadata if possible: the next one counts from zero.
  int dead = std::max(0, t.metadata_leader());
  std::set<int> rest{0, 1, 2, 3};
  rest.erase(dead);
  t.stop(dead);
  CHECK(t.finished(3, rest, 60s));
  CHECK(rtest::eventually([&, from = l.done.load()] { return l.done > from + 10; }, 20s));
  l.finish();
  CHECK(t.converged("s"));
  for (int i : rest) check_all(t, i, l);
  // The old machine comes back with its old data. It does not offer itself, and is not used.
  t.start(dead);
  std::this_thread::sleep_for(1500ms);
  CHECK_EQ(spares(), 0u);
  REQUIRE_OK(t.client()->publish_stream("s", msg("still", "x")));
  CHECK(t.finished(3, rest));
}

TEST("membership/without a spare, or with two replicas down, nothing is replaced") {
  Cluster t(200, [](Config& c, int i) {
    c.replication_replace_after_ms = 1'000;
    c.replication_spare = i >= 3;
  });
  create(t);
  t.stop(2);
  std::this_thread::sleep_for(2500ms);
  int m = -1;
  CHECK(rtest::eventually([&] { return (m = t.metadata_leader()) >= 0; }, 10s));
  auto info = t.info(m);
  CHECK_EQ(num(info, "changes"), 0u);
  CHECK(num(replica(info, 2), "down_ms") > 1'000);
  // Without a majority nobody may decide anything, spare or not.
  t.stop(m);
  t.start(3);
  std::this_thread::sleep_for(3000ms);
  int left = m == 0 ? 1 : 0;
  CHECK_EQ(num(t.info(left), "changes"), 0u);
  t.start(m);
  CHECK(t.finished(3, {0, 1, 3}, 60s));  // now it can
}

TEST("membership/the feature level rises when every replica has it, and guards the cluster from then on") {
  auto level = [](Cluster& t, int i) { return num(t.info(i), "feature_level"); };
  std::unique_ptr<Cluster> t;
  {
    Older two(2);
    t = std::make_unique<Cluster>();
  }
  create(*t);
  auto supported = [&] { return num(t->info(0), "supported_level"); };
  CHECK_EQ(supported(), 2u);
  // Changes of level 2 work as before: everybody who is up has confirmed it.
  REQUIRE_OK(t->client()->admin({{"op", "queue.update"}, {"config", {{"name", "q"}, {"durable", true}, {"max_length", 5000}, {"replicas", 3}}}}));
  std::this_thread::sleep_for(1200ms);
  // An upgrade, one node after the other: the level stays until the last one has it.
  for (int i = 0; i < 3; ++i) {
    CHECK(rtest::eventually([&] { return t->metadata_leader() >= 0; }, 10s));
    t->stop(i);
    t->start(i);
    if (i < 2) {
      std::this_thread::sleep_for(1500ms);
      CHECK(level(*t, i) < 3);
    }
  }
  const auto now = supported();
  CHECK(now >= 3);
  CHECK(rtest::eventually([&] { return level(*t, 0) == now && level(*t, 1) == now && level(*t, 2) == now; }, 15s));
  // Also across a restart, and with one down: it has confirmed it.
  t->stop(2);
  REQUIRE_OK(t->client()->admin({{"op", "queue.update"}, {"config", {{"name", "q"}, {"durable", true}, {"max_length", 6000}, {"replicas", 3}}}}));
  // An older version on its data: it stops instead of skipping, and disturbs nobody.
  {
    Older two(2);
    try {
      t->start(2);
    } catch (const std::exception& e) {
      CHECK(std::string(e.what()).contains("feature level"));  // when a snapshot has the level
      t->rt[2].reset();
    }
  }
  REQUIRE_OK(t->client()->publish_queue("q", msg("with-an-old-one", "x")));
  std::this_thread::sleep_for(500ms);
  if (t->rt[2]) CHECK_EQ(t->rt[2]->broker().queue("q") ? t->rt[2]->broker().queue("q")->config().max_length : 0u, 5000u);
  t->stop(2);
  // The right version again: it has everything.
  t->start(2);
  CHECK(rtest::eventually([&] {
    auto q = t->rt[2]->broker().queue("q");
    return q && q->config().max_length == 6000u && q->next_seq() == t->rt[0]->broker().queue("q")->next_seq();
  }, 20s));
  // A node of an older version cannot join.
  {
    Older two(2);
    t->start(3);
  }
  REQUIRE_OK(t->add(3));
  std::this_thread::sleep_for(2500ms);
  CHECK(replica(t->info(0), 3).at("copying").to_number<int>() == 0);
  CHECK(!t->info(0)["finished"].as_bool());
  t->stop(3);
  t->start(3);
  CHECK(t->finished(0, {0, 1, 2, 3}));
}
