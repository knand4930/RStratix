#pragma once
#include <boost/asio.hpp>
#include <boost/asio/ssl.hpp>
#include <functional>
#include <thread>

#include "encrypted.hpp"
#include "rstratix/auth/auth.hpp"
#include "rstratix/broker/broker.hpp"
#include "rstratix/client/client.hpp"
#include "rstratix/common/exec.hpp"
#include "rstratix/http/http_server.hpp"
#include "rstratix/net/tcp_server.hpp"
#include "test.hpp"

namespace asio = boost::asio;

// A complete in-process RStratix node on ephemeral ports.
struct TestServer {
  rtest::TempDir dir;
  rstratix::Config cfg;
  std::unique_ptr<rstratix::auth::AuthProvider> auth;
  std::unique_ptr<rstratix::Broker> broker;
  asio::io_context io{4};
  std::unique_ptr<rstratix::net::TcpServer> tcp;
  std::unique_ptr<rstratix::http::HttpServer> http;
  std::vector<std::thread> threads;
  std::shared_ptr<asio::ssl::context> tls;

  explicit TestServer(std::function<void(rstratix::Config&)> tweak = {}, std::shared_ptr<asio::ssl::context> tls_ctx = nullptr)
      : tls(std::move(tls_ctx)) {
    cfg.data_dir = dir.str();
    cfg.fsync = rstratix::FsyncPolicy::never;
    cfg.tick_interval_ms = 5;
    if (auto* m = std::getenv("RSTRATIX_TEST_CACHE")) cfg.cache_threading = m;
    rtest::maybe_encrypt(cfg);
    if (tweak) tweak(cfg);
    rstratix::auth::register_builtin_auth_providers();
    auth = rstratix::auth::AuthProviders::instance().create(cfg.auth_file.empty() ? "none" : "file",
                                                            boost::json::object{{"file", cfg.auth_file}});
    broker = std::make_unique<rstratix::Broker>(cfg);
    broker->start();
    tcp = std::make_unique<rstratix::net::TcpServer>(io, *broker, *auth, tls);
    tcp->start("127.0.0.1", 0);
    http = std::make_unique<rstratix::http::HttpServer>(io, *broker, *auth);
    http->start("127.0.0.1", 0);
    for (int i = 0; i < 4; ++i) threads.emplace_back([this] { io.run(); });
  }
  ~TestServer() {
    tcp->stop();
    http->stop();
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    io.stop();
    for (auto& t : threads) t.join();
    rstratix::exec::Router::instance().wait_offloads(&static_cast<asio::execution_context&>(io), std::chrono::seconds(60));
    tcp.reset();
    http.reset();
    broker->stop();
  }
  std::uint16_t tcp_port() const { return tcp->port(); }
  std::uint16_t http_port() const { return http->port(); }
  std::unique_ptr<rstratix::client::Client> client(rstratix::client::Options o = {}) {
    o.port = tcp_port();
    auto c = rstratix::client::Client::connect(o);
    if (!c) throw rtest::Failure("client connect failed: " + c.error().message);
    return std::move(*c);
  }
};
