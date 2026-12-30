// Backup of a running node: what it holds after a restore is what a crash at some moment
// during the backup would have left, and everything that was confirmed before it began.
#include <atomic>
#include <fstream>
#include <set>
#include <thread>

#include "node_fixture.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/ops/backup.hpp"
#include "trio_fixture.hpp"

using namespace trio;
namespace fs = std::filesystem;
namespace json = boost::json;

namespace {
Message msg(const std::string& id, std::size_t bytes = 200) {
  Message m;
  m.msg_id = id;
  m.key = id;
  m.payload = id + ":" + std::string(bytes, 'x');
  return m;
}

// The calls of either client.
struct Calls {
  std::function<Result<std::uint64_t>(const std::string&, Message)> job;
  std::function<Result<std::vector<client::Client::TxnAck>>(std::vector<client::Client::TxnItem>)> txn;
  std::function<bool(std::uint64_t)> commit;  // of group "g" on stream "a"
  std::function<void(std::function<void(client::Delivery, client::Client&)>)> work;  // on queue "jobs"
};
Calls calls(client::Client& c) {
  return {[&](const std::string& q, Message m) { return c.publish_queue(q, std::move(m)); },
          [&](auto items) { return c.publish_txn(std::move(items)); }, [&](std::uint64_t o) { return c.commit("g", "a", 0, o).has_value(); },
          [&](auto h) { REQUIRE_OK(c.consume("jobs", 16, [&c, h](client::Delivery d) { h(std::move(d), c); })); }};
}
Calls calls(client::ClusterClient& c) {
  return {[&](const std::string& q, Message m) { return c.publish_queue(q, std::move(m)); },
          [&](auto items) { return c.publish_txn(std::move(items)); },
          [&](std::uint64_t o) { 
            return c.with<json::value>("a", true, [o](client::Client& x) -> Result<json::value> {
                      if (auto r = x.commit("g", "a", 0, o); !r) return std::unexpected(r.error());
                      return json::value(true);
                    }, 5s).has_value();
           },
          [&](auto h) { REQUIRE_OK(c.consume("jobs", 16, h)); }};
}

// Until stopped: jobs, whose worker publishes a result and only then acknowledges; one
// transaction over two streams and a queue; an output message, and only then the offset.
struct Work {
  std::mutex mu;
  std::set<std::string> jobs, txns;  // confirmed
  std::string refused;               // the last publish that was refused, and how many were
  int refusals = 0;
  std::atomic<int> done{0};
  std::atomic<bool> stop{false};
  std::thread a, b;
  explicit Work(Calls c, Calls w) {
    w.work([w](client::Delivery d, client::Client& on) {
      if (w.job("results", msg("r-" + d.msg.msg_id))) (void)on.ack("jobs", d.tag);
      else (void)on.nack("jobs", d.tag);
    });
    a = std::thread([this, c] {
      for (int i = 0; !stop; ++i) {
        auto id = "job-" + std::to_string(i);
        if (auto r = c.job("jobs", msg(id)); !r) {
          std::lock_guard lk(mu);
          refused = r.error().message;
          ++refusals;
          continue;
        }
        std::lock_guard lk(mu);
        jobs.insert(id);
        ++done;
      }
    });
    b = std::thread([this, c] {
      for (int i = 0; !stop; ++i) {
        auto id = "txn-" + std::to_string(i);
        auto r = c.txn({{false, "a", 0, msg(id)}, {false, "b", -1, msg(id)}, {true, "t", -1, msg(id)}});
        if (!r) continue;
        {
          std::lock_guard lk(mu);
          txns.insert(id);
        }
        auto off = r->front().offset;
        if (c.job("out", msg("o-" + std::to_string(off)))) c.commit(off + 1);
      }
    });
  }
  std::pair<std::set<std::string>, std::set<std::string>> confirmed() {
    std::lock_guard lk(mu);
    return {jobs, txns};
  }
  void finish() {
    stop = true;
    if (a.joinable()) a.join();
    if (b.joinable()) b.join();
  }
  ~Work() { finish(); }
};

void create(const std::function<Result<json::value>(const json::object&)>& admin, int replicas) {
  for (auto* s : {"a", "b"})
    REQUIRE_OK(admin({{"op", "stream.create"}, {"config", {{"name", s}, {"partitions", s[0] == 'a' ? 1 : 3}, {"replicas", replicas}}}}));
  for (auto* q : {"jobs", "results", "t", "out"})
    REQUIRE_OK(admin({{"op", "queue.create"}, {"config", {{"name", q}, {"durable", true}, {"replicas", replicas}}}}));
}

json::object backup(node::Runtime& rt, const std::string& name) {
  auto ask = [&](const char* op) {
    client::Options o;
    o.port = rt.tcp_port();
    auto c = REQUIRE_OK(client::Client::connect(o));
    return REQUIRE_OK(c->admin({{"op", op}, {"name", name}})).as_object();
  };
  ask("backup.create");
  json::object st;
  CHECK(rtest::eventually([&] { st = ask("backup.status"); return st["state"] == "done" || st["state"] == "failed"; }, 60s));
  if (st["state"] != "done") throw rtest::Failure("backup: " + json::serialize(st));
  CHECK(!fs::exists(fs::path(rt.config().data_dir) / ops::kStageDir));
  return st;
}

std::set<std::string> in_stream(node::Runtime& rt, const std::string& name) {
  std::set<std::string> out;
  auto s = rt.broker().stream(name);
  if (!s) throw rtest::Failure("no stream " + name);
  for (std::uint32_t p = 0; p < s->partition_count(); ++p) {
    auto next = s->start_offset(p);
    while (next < s->end_offset(p)) {
      auto ms = REQUIRE_OK(s->fetch(p, next, 10'000, 16 << 20));
      if (ms.empty()) break;
      for (auto& m : ms) {
        CHECK_EQ(m.offset, next++);  // no gap
        out.insert(m.msg_id);
      }
    }
    CHECK_EQ(next, s->end_offset(p));
  }
  return out;
}
// Jobs that are still to be done.
std::set<std::string> in_queue(client::Client& c, const std::string& name) {
  std::set<std::string> out;
  // Each queue is a group of its own and elects its leader by itself after a start.
  CHECK(rtest::eventually([&] {
    auto i = c.admin({{"op", "queue.info"}, {"name", name}});
    auto* r = i ? i->as_object().if_contains("replication") : nullptr;
    return i && (!r || r->as_object().at("role").as_string() == "leader");
  }, 20s));
  for (;;) {
    auto ds = REQUIRE_OK(c.get(name, 500));
    if (ds.empty()) return out;
    for (auto& d : ds) out.insert(d.msg.msg_id);
  }
}
std::size_t missing(const std::set<std::string>& want, const std::set<std::string>& have) {
  std::size_t n = 0;
  for (auto& x : want) n += !have.contains(x);
  return n;
}

void check(node::Runtime& rt, const std::set<std::string>& jobs, const std::set<std::string>& txns) {
  client::Options o;
  o.port = rt.tcp_port();
  auto c = REQUIRE_OK(client::Client::connect(o));
  CHECK(rtest::eventually([&] { return c->publish_queue("results", msg("probe")).has_value(); }, 20s));
  auto open = in_queue(*c, "jobs"), results = in_queue(*c, "results"), out = in_queue(*c, "out");
  std::size_t lost = 0;
  for (auto& j : jobs) lost += !open.contains(j) && !results.contains("r-" + j);
  CHECK_EQ(lost, 0u);
  // Every transaction as a whole, or not at all; one that was under way is completed after the start.
  std::set<std::string> a, b, t;
  bool whole = rtest::eventually([&] {
    t.merge(in_queue(*c, "t"));
    a = in_stream(rt, "a"), b = in_stream(rt, "b");
    return a == b && a == t;
  }, 10s);
  if (!whole) std::printf("    a %zu, b %zu, t %zu; of a not in b %zu, not in t %zu; of t not in a %zu\n", a.size(), b.size(), t.size(), missing(a, b), missing(a, t), missing(t, a));
  CHECK(whole);
  CHECK_EQ(missing(txns, a), 0u);
  auto at = REQUIRE_OK(c->committed("g", "a", 0)).value_or(0);
  std::size_t skipped = 0;
  for (std::uint64_t i = 0; i < at; ++i) skipped += !out.contains("o-" + std::to_string(i));
  CHECK_EQ(skipped, 0u);
  std::printf("    restored: %zu of %zu jobs still open, %zu transactions (%zu confirmed before), offset %llu\n", open.size(), jobs.size(), a.size(), txns.size(),
              static_cast<unsigned long long>(at));
}
}  // namespace

TEST("online backup/one node under load: nothing confirmed before is missing, nothing is done without its result") {
  rtest::TempDir out;
  TestNode n([&](Config& c) {
    c.auth_required = false;
    c.backup_dir = out.str() + "/backups";
    c.segment_bytes = 64 << 10;  // segments come and go meanwhile
  });
  client::Options o;
  o.port = n.rt->tcp_port();
  auto c = REQUIRE_OK(client::Client::connect(o)), w = REQUIRE_OK(client::Client::connect(o));
  create([&](const json::object& r) { return c->admin(r); }, 1);
  Work load(calls(*c), calls(*w));
  struct Taken {
    std::string name;
    std::set<std::string> jobs, txns;
  };
  std::vector<Taken> all;
  for (int k = 0; k < 5; ++k) {
    std::this_thread::sleep_for(400ms);
    auto [jobs, txns] = load.confirmed();
    auto name = "b" + std::to_string(k);
    auto st = backup(*n.rt, name);
    std::printf("    %s: %lld files, %lld bytes, captured in %lld ms, done in %lld ms\n", name.c_str(), static_cast<long long>(st["files"].to_number<std::int64_t>()),
                static_cast<long long>(st["bytes"].to_number<std::int64_t>()), static_cast<long long>(st["captured_ms"].to_number<std::int64_t>()),
                static_cast<long long>(st["took_ms"].to_number<std::int64_t>()));
    all.push_back({name, std::move(jobs), std::move(txns)});
  }
  load.finish();
  // Nothing new since: the segments are those of the one before.
  backup(*n.rt, "c0");
  auto again = backup(*n.rt, "c1");
  auto bytes = again["bytes"].to_number<std::uint64_t>(), shared = again["bytes_shared"].to_number<std::uint64_t>();
  std::printf("    of %llu bytes, %llu are shared with the backup before\n", static_cast<unsigned long long>(bytes), static_cast<unsigned long long>(shared));
  CHECK(shared > bytes / 2);
  fs::remove_all(fs::path(out.str()) / "backups" / "c0");  // each one is complete by itself
  REQUIRE_OK(ops::verify_backup(fs::path(out.str()) / "backups" / "c1"));
  CHECK(all.back().jobs.size() > 100);
  CHECK_EQ(REQUIRE_OK(c->admin({{"op", "backup.list"}})).as_array().size(), 6u);
  for (auto& t : all) {
    auto from = fs::path(out.str()) / "backups" / t.name, to = fs::path(out.str()) / ("r-" + t.name);
    REQUIRE_OK(ops::verify_backup(from));
    auto info = REQUIRE_OK(ops::restore_backup(from, to));
    CHECK(info.online);
    CHECK(!info.replicated);
    TestNode r([&](Config& c) { c.auth_required = false, c.data_dir = to.string(); }, "restored");
    check(*r.rt, t.jobs, t.txns);
  }
}

TEST("online backup/one replica of a busy cluster restores as a new cluster, which grows again") {
  rtest::TempDir out;
  Trio t(300, [&](Config& c, int i) {
    c.backup_dir = out.str() + "/backups-" + std::to_string(i);
    c.segment_bytes = 64 << 10;
  });
  auto c = t.client(), w = t.client();
  create([&](const json::object& r) { return c->admin(r); }, 3);
  Work load(calls(*c), calls(*w));
  std::vector<std::pair<std::set<std::string>, std::set<std::string>>> had;
  for (int i = 0; i < 3; ++i) {
    CHECK(rtest::eventually([&, from = load.done.load()] { return load.done > from + 200; }, 20s));
    had.push_back(load.confirmed());
    auto st = backup(*t.rt[i], "b");
    std::printf("    node %d: captured in %lld ms\n", i + 1, static_cast<long long>(st["captured_ms"].to_number<std::int64_t>()));
  }
  // The old cluster goes on all the while: the new one must not meet it.
  for (int i = 0; i < 3; ++i) {
    auto from = fs::path(out.str()) / ("backups-" + std::to_string(i)) / "b", to = fs::path(out.str()) / ("new-" + std::to_string(i));
    REQUIRE_OK(ops::verify_backup(from));
    auto plain = ops::restore_backup(from, to);
    CHECK(!plain.has_value());  // as one of the old replicas it would be behind what it once confirmed
    CHECK(!fs::exists(to / "FORMAT"));
    auto info = REQUIRE_OK(ops::restore_backup(from, to, [&](const ops::BackupInfo& x) { ops::make_new_cluster(to / "raft", x.replica, {}, rtest::maybe_crypt()); }));
    CHECK(info.replicated);
    CHECK_EQ(info.replica, static_cast<std::uint64_t>(i + 1));
    std::vector<asio::ip::udp::socket> reserved;
    auto ports = free_ports(6, &reserved);
    auto start = [&](int id, int k, const std::string& dir) {
      Config c;
      rtest::maybe_encrypt(c);
      c.node_id = std::format("new{}", id);
      c.data_dir = dir;
      c.tcp_host = c.http_host = "127.0.0.1";
      c.tcp_port = static_cast<std::uint16_t>(ports[k]);
      c.http_port = 0;
      c.io_threads = 2;
      c.fsync = FsyncPolicy::never;
      c.tick_interval_ms = 5;
      c.crash_dumps = false;
      c.log_stderr = false;
      c.auth_required = false;
      c.cluster_secret = "test-secret-0123456789";
      c.replication_id = id;
      c.replication_port = static_cast<std::uint16_t>(ports[3 + k]);
      c.replication_join = k > 0;
      c.replication_tick_ms = 20;
      c.replication_fsync = false;
      c.replication_snapshot_every = 300;
      c.replication_peers = std::format("{}=127.0.0.1:{}", id, ports[3 + k]);
      c.replication_clients = std::format("{}=127.0.0.1:{}", id, ports[k]);
      if (k) c.replication_peers += std::format(",{}=127.0.0.1:{}", i + 1, ports[3]), c.replication_clients += std::format(",{}=127.0.0.1:{}", i + 1, ports[0]);
      auto rt = std::make_unique<node::Runtime>(c);
      rt->start();
      return rt;
    };
    auto r = start(i + 1, 0, to.string());
    CHECK(rtest::eventually([&] { return r->replication()->metadata_leader().local && r->broker().queue("jobs") && r->broker().stream("b"); }, 20s));
    check(*r, had[i].first, had[i].second);
    client::Options o;
    o.port = r->tcp_port();
    auto rc = REQUIRE_OK(client::Client::connect(o));
    auto list = [&] { return REQUIRE_OK(rc->admin({{"op", "replicas.list"}})).as_object(); };
    CHECK_EQ(list()["replicas"].as_array().size(), 1u);
    if (i != 1) continue;
    // Two more nodes: one under a number of the old cluster, one under a new number.
    rtest::TempDir d1, d2;
    auto r1 = start(1, 1, d1.str()), r2 = start(7, 2, d2.str());
    for (auto [id, k] : {std::pair{1, 1}, std::pair{7, 2}})
      REQUIRE_OK(rc->admin({{"op", "replicas.add"}, {"id", id}, {"raft", std::format("127.0.0.1:{}", ports[3 + k])}, {"client", std::format("127.0.0.1:{}", ports[k])}}));
    CHECK(rtest::eventually([&] { auto l = list(); return l["finished"].as_bool() && l["replicas"].as_array().size() == 3; }, 40s));
    auto a = in_stream(*r, "a");
    CHECK(rtest::eventually([&] { return in_stream(*r1, "a") == a && in_stream(*r2, "a") == a; }, 20s));
    r2->stop();
    r1->stop();
    r->stop();
  }
  auto before = load.done.load();
  if (!rtest::eventually([&] { return load.done > before + 100; }, 20s)) {
    std::lock_guard lk(load.mu);
    std::printf("    the old cluster: %d jobs then, %d now; %d refused, the last: %s\n", before, load.done.load(), load.refusals, load.refused.c_str());
    for (int i = 0; i < 3; ++i) std::printf("    %s\n", json::serialize(REQUIRE_OK(t.direct(i)->admin({{"op", "replication.status"}}))).substr(0, 6000).c_str());
    CHECK(false);
  }
  load.finish();
  auto old = REQUIRE_OK(t.direct(0)->admin({{"op", "replicas.list"}})).as_object();
  CHECK_EQ(old["changes"].to_number<int>(), 0);
  CHECK_EQ(old["replicas"].as_array().size(), 3u);
  CHECK(t.converged("a"));  // the held transaction log was given back, and so on
}

TEST("online backup/refusals, a stop in the middle, and what a crash left") {
  rtest::TempDir out;
  TestNode n([&](Config& c) { c.auth_required = false; });
  client::Options o;
  o.port = n.rt->tcp_port();
  auto c = REQUIRE_OK(client::Client::connect(o));
  auto start = [&](const std::string& name) { return c->admin({{"op", "backup.create"}, {"name", name}}); };
  auto r = start("x");
  CHECK(!r.has_value() && r.error().message.contains("backup_dir"));
  REQUIRE_OK(n.rt->broker().set_config("backup_dir", out.str()));
  for (auto* bad : {"../x", "a/b", ".hidden", "a b"}) CHECK(!start(bad).has_value());
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "s"}}}}));
  for (int i = 0; i < 40; ++i) REQUIRE_OK(c->publish_stream("s", msg("m" + std::to_string(i), 200'000)));
  REQUIRE_OK(n.rt->broker().set_config("backup_max_mb_per_s", "1"));  // 8 MB: takes eight seconds
  REQUIRE_OK(start("slow"));
  CHECK(rtest::eventually([&] { return REQUIRE_OK(c->admin({{"op", "backup.status"}})).as_object()["state"] == "copying"; }, 5s));
  auto second = start("other");
  CHECK(!second.has_value() && second.error().code == Errc::conflict);
  auto t0 = std::chrono::steady_clock::now();
  auto dir = n.dir.str();
  n.rt->stop();
  CHECK(std::chrono::steady_clock::now() - t0 < 5s);
  CHECK(!fs::exists(fs::path(out.str()) / "slow"));  // no half backup
  n.rt.reset();
  // Killed in the middle of one: the links would keep deleted segments on the disk.
  fs::create_directories(fs::path(dir) / ops::kStageDir);
  std::ofstream(fs::path(dir) / ops::kStageDir / "1") << "left";
  n.cfg.backup_dir = out.str();
  n.rt = std::make_unique<node::Runtime>(n.cfg);
  n.rt->start();
  CHECK(!fs::exists(fs::path(dir) / ops::kStageDir));
  backup(*n.rt, "good");
  o.port = n.rt->tcp_port();
  c = REQUIRE_OK(client::Client::connect(o));
  CHECK(!start("good").has_value());  // never overwrites one
}
