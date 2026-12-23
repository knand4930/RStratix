// Backup and restore of a node's data directory: a restored node serves the same data;
// damage, interruption and a running node are detected.
#include <fstream>

#include "node_fixture.hpp"
#include "rstratix/client/client.hpp"
#include "rstratix/ops/backup.hpp"
#include "test.hpp"

using namespace rstratix;
namespace fs = std::filesystem;
namespace json = boost::json;
using namespace std::chrono_literals;

namespace {
std::unique_ptr<client::Client> connect(node::Runtime& rt) {
  client::Options o;
  o.port = rt.tcp_port();
  auto c = client::Client::connect(o);
  if (!c) throw rtest::Failure("connect: " + c.error().message);
  return std::move(*c);
}
void flip_last_byte(const fs::path& p) {
  std::fstream f(p, std::ios::in | std::ios::out | std::ios::binary);
  f.seekg(-1, std::ios::end);
  char c = static_cast<char>(f.get());
  f.seekp(-1, std::ios::end);
  f.put(static_cast<char>(c ^ 1));
}
fs::path biggest_file(const fs::path& dir) {
  fs::path best;
  std::uintmax_t size = 0;
  for (auto& e : fs::recursive_directory_iterator(dir))
    if (e.is_regular_file() && e.file_size() > size) size = e.file_size(), best = e.path();
  return best;
}
}  // namespace

TEST("backup/restored node serves the same streams and queues; damage is found") {
  rtest::TempDir out;
  auto backup = fs::path(out.str()) / "b1", restored = fs::path(out.str()) / "restored";
  TestNode n([](Config& c) { c.auth_required = false; });
  {
    auto c = connect(*n.rt);
    REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "s"}, {"partitions", 2}}}}));
    REQUIRE_OK(c->admin({{"op", "queue.create"}, {"config", {{"name", "q"}, {"durable", true}}}}));
    for (int i = 0; i < 200; ++i) {
      Message m;
      m.key = "k" + std::to_string(i % 7);
      m.payload = "payload-" + std::to_string(i);
      REQUIRE_OK(c->publish_stream("s", m));
      REQUIRE_OK(c->publish_queue("q", m));
    }
  }
  auto busy = ops::create_backup(n.dir.str(), backup);  // the node is running
  CHECK(!busy.has_value());
  if (!busy) CHECK(busy.error().code == Errc::unavailable);
  n.rt->stop();
  n.rt.reset();

  CHECK(!ops::create_backup(n.dir.str(), fs::path(n.dir.str()) / "inside").has_value());
  auto info = REQUIRE_OK(ops::create_backup(n.dir.str(), backup));
  CHECK(info.clean);
  CHECK(!info.replicated);
  CHECK(info.files > 3);
  CHECK((fs::status(backup).permissions() & (fs::perms::group_all | fs::perms::others_all)) == fs::perms::none);
  CHECK_EQ(REQUIRE_OK(ops::verify_backup(backup)).bytes, info.bytes);
  CHECK(!ops::create_backup(n.dir.str(), backup).has_value());  // never overwrites a backup

  CHECK_EQ(REQUIRE_OK(ops::restore_backup(backup, restored)).files, info.files);
  CHECK(!ops::restore_backup(backup, restored).has_value());  // nor a data directory
  {
    auto cfg = n.cfg;
    cfg.data_dir = restored.string();
    node::Runtime rt(cfg);
    rt.start();
    {
      auto c = connect(rt);
      std::set<std::string> got;
      for (std::uint32_t p = 0; p < 2; ++p)
        for (auto& m : REQUIRE_OK(c->fetch("s", p, 0, 1000))) got.insert(m.payload);
      CHECK_EQ(got.size(), 200u);
      CHECK_EQ(REQUIRE_OK(c->get("q", 1000)).size(), 200u);
    }
    rt.stop();
  }

  // one flipped bit: verify names the file, and a restore refuses it and leaves a marker
  auto victim = biggest_file(backup / "data");
  flip_last_byte(victim);
  std::vector<std::string> problems;
  CHECK(!ops::verify_backup(backup, &problems).has_value());
  CHECK_EQ(problems.size(), 1u);
  if (!problems.empty()) CHECK(problems[0].starts_with(victim.lexically_relative(backup / "data").generic_string()));
  auto half = fs::path(out.str()) / "half";
  CHECK(!ops::restore_backup(backup, half).has_value());
  auto cfg = n.cfg;
  cfg.data_dir = half.string();
  bool refused = false;
  try {
    node::Runtime rt(cfg);
    rt.start();
    rt.stop();
  } catch (const std::exception& e) {
    refused = std::string(e.what()).find("did not finish") != std::string::npos;
  }
  CHECK(refused);
  flip_last_byte(victim);
  REQUIRE_OK(ops::verify_backup(backup));

  // a missing and an unexpected file
  fs::rename(victim, victim.string() + ".x");
  CHECK(!ops::verify_backup(backup, &problems).has_value());
  CHECK_EQ(problems.size(), 2u);
  fs::rename(victim.string() + ".x", victim);

  // the manifest: changed, cut short, absent, naming a path outside
  std::string text;
  {
    std::ifstream in(backup / "MANIFEST");
    std::stringstream ss;
    ss << in.rdbuf();
    text = ss.str();
  }
  auto with = [&](const std::string& t) {
    std::ofstream(backup / "MANIFEST", std::ios::trunc) << t;
    return ops::verify_backup(backup).has_value();
  };
  CHECK(with(text));
  auto changed = text;
  changed[changed.find("\"size\":") + 7] ^= 1;
  CHECK(!with(changed));
  CHECK(!with(text.substr(0, text.rfind("{\"end\""))));
  auto escape = text;
  escape.replace(escape.find("\"path\":\"") + 8, 1, "../");
  CHECK(!with(escape));
  fs::remove(backup / "MANIFEST");
  CHECK(!ops::verify_backup(backup).has_value());
}

TEST("backup/segments on a second volume are part of the backup; two nodes cannot share the volume") {
  rtest::TempDir d;
  auto conf = [&](Config& c) {
    c.data_dir = (d.path / "node").string();
    c.tier_dir = (d.path / "tier").string();
    c.retention_check_ms = 100;
  };
  boost::json::value before;
  auto read_all = [](TestNode& n) {
    std::string all;
    auto s = n.rt->broker().stream("log");
    for (std::uint64_t at = 0; at < s->end_offset(0);) {
      auto ms = s->fetch(0, at, 500, 1 << 20);
      if (!ms || ms->empty()) break;
      for (auto& m : *ms) all += m.payload.substr(0, 5) + ",";
      at = ms->back().offset + 1;
    }
    return all;
  };
  std::string want;
  {
    TestNode n(conf);
    auto& b = n.rt->broker();
    StreamConfig sc;
    sc.name = "log";
    sc.segment_bytes = 8192;
    sc.tier_after_bytes = 10'000;
    CHECK(b.create_stream(sc).has_value());
    for (int i = 0; i < 500; ++i) {
      Message m;
      m.payload = std::format("{:05}", i) + std::string(200, 'x');
      CHECK(b.publish_stream("log", std::move(m), std::nullopt).has_value());
    }
    CHECK(rtest::eventually([&] { return b.stream("log")->info().contains("tiered_bytes"); }, 5s));
    want = read_all(n);
    CHECK_EQ(want.size(), std::size_t{500 * 6});
    bool refused = false;
    try {
      TestNode other([&](Config& c) { c.tier_dir = (d.path / "tier").string(); });
    } catch (const std::exception& e) {
      refused = std::string(e.what()).find("tier_dir") != std::string::npos;
    }
    CHECK(refused);
  }
  CHECK(ops::create_backup(d.path / "node", d.path / "backup").has_value());
  CHECK(ops::verify_backup(d.path / "backup", nullptr).has_value());
  CHECK(ops::restore_backup(d.path / "backup", d.path / "restored").has_value());
  fs::remove_all(d.path / "tier");
  TestNode r([&](Config& c) { c.data_dir = (d.path / "restored").string(); });
  CHECK(read_all(r) == want);
  // Without a second volume a stream cannot ask for one.
  StreamConfig sc;
  sc.name = "other";
  sc.tier_after_ms = 1000;
  CHECK(!r.rt->broker().create_stream(sc).has_value());
}
