#pragma once
// Helpers for tests that run complete RStratix nodes (control plane included).
#include <boost/json.hpp>
#include <filesystem>
#include <fstream>
#include <functional>
#include <sstream>

#include "encrypted.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/net/http_client.hpp"
#include "rstratix/node/runtime.hpp"
#include "test.hpp"

struct TestNode {
  rtest::TempDir dir;
  std::unique_ptr<rstratix::node::Runtime> rt;
  rstratix::Config cfg;

  explicit TestNode(std::function<void(rstratix::Config&)> tweak = {}, std::string node_id = "node-1") {
    cfg.node_id = std::move(node_id);
    cfg.data_dir = dir.str();
    cfg.tcp_host = "127.0.0.1";
    cfg.http_host = "127.0.0.1";
    cfg.tcp_port = 0;
    cfg.http_port = 0;
    cfg.io_threads = 3;
    cfg.fsync = rstratix::FsyncPolicy::never;
    cfg.tick_interval_ms = 5;
    cfg.crash_dumps = false;
    cfg.log_stderr = false;
    cfg.log_level = "debug";
    cfg.metrics_interval_ms = 100;
    cfg.alert_interval_ms = 100;
    cfg.heartbeat_interval_ms = 100;
    cfg.suspect_after_ms = 600;
    cfg.dead_after_ms = 1200;
    cfg.retention_check_ms = 200;
    if (auto* m = std::getenv("RSTRATIX_TEST_CACHE")) cfg.cache_threading = m;  // the cache suites run in each mode
    rtest::maybe_encrypt(cfg);
    if (tweak) tweak(cfg);
    rt = std::make_unique<rstratix::node::Runtime>(cfg);
    rt->start();
  }
  ~TestNode() {
    if (rt) rt->stop();
  }
  std::string url() const { return "http://127.0.0.1:" + std::to_string(rt->http_port()); }
  std::string bootstrap_token() const {
    std::ifstream in(rt->bootstrap_token_path());
    std::string t;
    std::getline(in, t);
    return t;
  }
  // Calls the REST API; returns (status, parsed json or string)
  std::pair<unsigned, boost::json::value> api(const std::string& method, const std::string& path, const std::string& token = {},
                                              const boost::json::object& body = {}, std::string* request_id = nullptr) const {
    rstratix::net::HttpClientRequest req{url() + path, method, body.empty() ? std::string() : boost::json::serialize(body), {}};
    if (!token.empty()) req.headers.emplace_back("Authorization", "Bearer " + token);
    auto r = rstratix::net::http_fetch(req);
    if (!r) throw rtest::Failure("http " + path + ": " + r.error().message);
    if (request_id) *request_id = r->headers["x-request-id"];
    boost::system::error_code ec;
    auto v = boost::json::parse(r->body, ec);
    return {r->status, ec ? boost::json::value(r->body) : v};
  }
};

inline std::string slurp_dir(const std::filesystem::path& dir) {
  std::string all;
  std::error_code ec;
  for (auto& e : std::filesystem::recursive_directory_iterator(dir, ec)) {
    if (!e.is_regular_file()) continue;
    std::ifstream in(e.path(), std::ios::binary);
    std::stringstream ss;
    ss << in.rdbuf();
    all += ss.str();
  }
  return all;
}
