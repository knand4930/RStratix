// Native installation & lifecycle: data-dir lock, storage format guard, conf.d drop-ins,
// config reload, lightweight profiles, rstratixd --check-config, and the CLI install /
// component / uninstall flow in a temporary prefix (no root, no systemd).
#include <cstdio>
#include <fstream>

#include "rstratix/common/durable_file.hpp"
#include "node_fixture.hpp"

using namespace rstratix;
namespace json = boost::json;
namespace fs = std::filesystem;

namespace {
std::pair<int, std::string> sh(const std::string& cmd) {
  std::string out;
  FILE* p = ::popen((cmd + " 2>&1").c_str(), "r");
  char buf[4096];
  while (auto k = std::fread(buf, 1, sizeof buf, p)) out.append(buf, k);
  int rc = ::pclose(p);
  return {WEXITSTATUS(rc), out};
}
std::string daemon_path() { return (fs::path(RSTRATIX_CLI_PATH).parent_path() / "rstratixd").string(); }
}  // namespace

TEST("install/data_dir lock prevents a second node; storage format guard") {
  rtest::TempDir d;
  {
    TestNode a([&](Config& c) { c.data_dir = d.str(); });
    bool threw = false;
    try {
      Config c = a.cfg;
      rstratix::node::Runtime second(c);
    } catch (const std::exception& e) {
      threw = std::string(e.what()).find("already using data_dir") != std::string::npos;
    }
    CHECK(threw);
  }
  std::ofstream(d.path / "FORMAT") << "rstratix-storage 99\n";  // written by a "future" version
  bool refused = false;
  try {
    Config c;
    c.data_dir = d.str();
    c.tcp_port = c.http_port = 0;
    c.log_stderr = false;
    rstratix::node::Runtime rt(c);
  } catch (const std::exception& e) {
    refused = std::string(e.what()).find("storage format 99") != std::string::npos;
  }
  CHECK(refused);
}

TEST("install/a FORMAT file left empty by a power failure is written again") {
  rtest::TempDir d;
  std::ofstream(d.path / "FORMAT").flush();
  { TestNode a([&](Config& c) { c.data_dir = d.str(); }); }
  std::ifstream in(d.path / "FORMAT");
  std::string name;
  int version = 0;
  in >> name >> version;
  CHECK_EQ(name, std::string("rstratix-storage"));
  CHECK_EQ(version, rtest::key_file().empty() ? 1 : 4);
}

TEST("install/state files are replaced as one step, with their mode from the start") {
  rtest::TempDir d;
  auto f = d.path / "state";
  auto read = [&] {
    std::ifstream in(f);
    return std::string((std::istreambuf_iterator<char>(in)), {});
  };
  std::ofstream(d.path / "state.tmp") << "left by an interrupted write, readable by everyone";
  rstratix::write_durable(f, "one", 0600);
  CHECK_EQ(read(), std::string("one"));
  CHECK_EQ(static_cast<int>(fs::status(f).permissions()) & 0777, 0600);
  rstratix::write_durable(f, std::string(300'000, 'x'), 0600);
  CHECK_EQ(read().size(), std::size_t{300'000});
  CHECK(!fs::exists(d.path / "state.tmp"));
  // A failed write reports it and leaves the previous content alone.
  fs::create_directories(d.path / "state.tmp" / "in the way");
  bool threw = false;
  try {
    rstratix::write_durable(f, "two");
  } catch (const std::system_error&) {
    threw = true;
  }
  CHECK(threw);
  CHECK_EQ(read().size(), std::size_t{300'000});
}

TEST("install/conf.d drop-ins, reload applies dynamic keys, minimal profile footprint") {
  rtest::TempDir etc;
  fs::create_directories(etc.path / "conf.d");
  std::ofstream(etc.path / "rstratix.conf") << "profile = minimal\npublish_rate = 100\n";
  std::ofstream(etc.path / "conf.d" / "50-monitoring.conf") << "monitoring_enabled = true\nalerts_enabled = true\n";
  Config c;
  std::string cf = "--config=" + (etc.path / "rstratix.conf").string();
  const char* argv[] = {"x", cf.c_str()};
  CHECK(!Config::load(c, 2, argv));
  CHECK_EQ(c.profile, "minimal");
  CHECK_EQ(c.config_dir, (etc.path / "conf.d").string());  // picked up automatically
  CHECK(c.listener("monitoring").enabled);                  // from the drop-in
  CHECK(!c.listener("dashboard").enabled);                  // minimal profile
  CHECK(c.alerts_enabled);
  CHECK(!c.pipelines_enabled);
  CHECK_EQ(c.io_threads, 2u);
  TestNode n([&](Config& x) {
    auto dir = x.data_dir;
    x = c;
    x.data_dir = dir;
    x.tcp_port = x.http_port = 0;
    x.log_stderr = false;
    x.crash_dumps = false;
  });
  std::set<std::string> running;
  for (auto& s : n.rt->services().list())
    if (s->state() == ops::ServiceState::running) running.insert(s->name());
  CHECK(!running.contains("pipeline-worker"));
  CHECK(!running.contains("cluster-agent"));
  CHECK(running.contains("alert-engine"));
  CHECK(n.rt->listener_for("dashboard") == nullptr);
  CHECK_EQ(n.api("GET", "/").first, 404u);  // dashboard not served
  // edit the file and reload: dynamic key applies, listener change needs a restart
  std::ofstream(etc.path / "rstratix.conf") << "profile = minimal\npublish_rate = 250\ntcp_port = 4999\n";
  auto [st, rel] = n.api("POST", "/api/v1/config/reload");
  CHECK_EQ(st, 200u);
  CHECK_EQ(n.rt->config().publish_rate, 250u);
  CHECK(json::serialize(rel).find("tcp_port") != std::string::npos);  // restart_required
  // broken file: reload refused, running config untouched
  std::ofstream(etc.path / "rstratix.conf") << "profile = minimal\npublish_rate = lots\n";
  CHECK_EQ(n.api("POST", "/api/v1/config/reload").first, 400u);
  CHECK_EQ(n.rt->config().publish_rate, 250u);
}

TEST("install/rstratixd --check-config") {
  rtest::TempDir etc;
  std::ofstream(etc.path / "ok.conf") << "profile = standard\n";
  std::ofstream(etc.path / "bad.conf") << "http_host = 0.0.0.0\n";
  auto [rc1, o1] = sh(daemon_path() + " --config=" + (etc.path / "ok.conf").string() + " --check-config");
  CHECK_EQ(rc1, 0);
  CHECK(o1.find("configuration OK") != std::string::npos);
  auto [rc2, o2] = sh(daemon_path() + " --config=" + (etc.path / "bad.conf").string() + " --check-config");
  CHECK_EQ(rc2, 2);
  CHECK(o2.find("auth_management=none") != std::string::npos);
}

TEST("install/CLI install, components, uninstall levels (prefix, no systemd)") {
  rtest::TempDir prefix, home;
  auto cli = std::format("RSTRATIX_CONFIG_DIR={} {}", (home.path / "cli").string(), RSTRATIX_CLI_PATH);
  auto P = prefix.str();
  auto [rc0, o0] = sh(cli + " install --prefix " + P + " --profile minimal --no-systemd --dry-run");
  CHECK_EQ(rc0, 0);
  CHECK(o0.find("dry run") != std::string::npos);
  CHECK(!fs::exists(prefix.path / "etc/rstratix/rstratix.conf"));
  auto [rc1, o1] = sh(cli + " install --prefix " + P + " --profile minimal --component dashboard --no-systemd --tcp-port 0 --http-port 0");
  CHECK_EQ(rc1, 0);
  CHECK(fs::exists(prefix.path / "bin/rstratixd"));
  CHECK(fs::exists(prefix.path / "etc/rstratix/conf.d/50-dashboard.conf"));
  CHECK(fs::exists(prefix.path / "etc/rstratix/install.json"));
  // the installed daemon accepts the installed configuration
  auto [rcc, oc] = sh(P + "/bin/rstratixd --config=" + P + "/etc/rstratix/rstratix.conf --check-config");
  CHECK_EQ(rcc, 0);
  auto [rc2, o2] = sh(cli + " component install logging --prefix " + P);
  CHECK_EQ(rc2, 0);
  auto [rc3, o3] = sh(cli + " component list --prefix " + P);
  CHECK(o3.find("logging") != std::string::npos);
  CHECK(o3.find("rstratix component") != std::string::npos);
  CHECK(o3.find("configured per queue") != std::string::npos);  // replication: per queue, not an installable component
  auto [rc4, o4] = sh(cli + " component install replication --prefix " + P);
  CHECK(rc4 != 0);
  auto [rc5, o5] = sh(cli + " component remove dashboard --prefix " + P + " --yes");
  CHECK_EQ(rc5, 0);
  CHECK(!fs::exists(prefix.path / "etc/rstratix/conf.d/50-dashboard.conf"));
  // default uninstall preserves data + config
  fs::create_directories(prefix.path / "var/lib/rstratix/streams");
  std::ofstream(prefix.path / "var/lib/rstratix/streams/keep") << "data";
  auto [rc6, o6] = sh(cli + " uninstall --prefix " + P + " --yes");
  CHECK_EQ(rc6, 0);
  CHECK(o6.find("Preserved") != std::string::npos);
  CHECK(!fs::exists(prefix.path / "bin/rstratixd"));
  CHECK(fs::exists(prefix.path / "var/lib/rstratix/streams/keep"));
  CHECK(fs::exists(prefix.path / "etc/rstratix/rstratix.conf"));
  // refusing without confirmation in non-interactive mode
  auto [rc7, o7] = sh(cli + " uninstall --prefix " + P + " --purge </dev/null");
  CHECK(rc7 != 0);
  CHECK(fs::exists(prefix.path / "var/lib/rstratix/streams/keep"));
  auto [rc8, o8] = sh(cli + " uninstall --prefix " + P + " --purge --yes");
  CHECK_EQ(rc8, 0);
  CHECK(o8.find("ALL MESSAGE DATA") != std::string::npos);
  CHECK(!fs::exists(prefix.path / "var/lib/rstratix"));
}
