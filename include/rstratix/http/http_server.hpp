#pragma once
#include <atomic>
#include <boost/asio.hpp>
#include <boost/asio/ssl.hpp>
#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <memory>
#include <string>

#include "rstratix/auth/auth.hpp"
#include "rstratix/broker/admin.hpp"
#include "rstratix/broker/broker.hpp"

namespace rstratix {
class Replication;
}

namespace rstratix::http {

namespace asio = boost::asio;

const std::string& dashboard_html();  // built-in page (src/http/dashboard.cpp)

struct ApiRequest {
  std::string method, path;
  std::vector<std::string> parts;  // decoded path segments
  std::map<std::string, std::string> query;
  std::map<std::string, std::string> headers;  // lower-case names
  std::string body;
  AdminContext ctx;
  std::string q(const std::string& k, std::string def = {}) const {
    auto it = query.find(k);
    return it == query.end() ? def : it->second;
  }
};
struct ApiReply {
  unsigned status = 200;
  std::string body;
  std::string content_type = "application/json";
  std::vector<std::pair<std::string, std::string>> headers;
};
using Authenticate = std::function<std::pair<auth::Principal, bool>()>;
// Extension point for additional routes (control plane, internal cluster RPC). Returns
// nullopt to fall through to the built-in routes.
using ApiHandler = std::function<std::optional<ApiReply>(const ApiRequest&, const Authenticate&)>;
using AdminHandler = std::function<Result<boost::json::value>(const auth::Principal&, const boost::json::object&, const AdminContext&)>;

// HTTP/1.1 + WebSocket listener (Boost.Beast, C++20 coroutines):
//   /healthz /readyz /metrics      probes + Prometheus exposition
//   /api/v1/...                    REST management + publish/consume API
//   /ws                            JSON WebSocket gateway (pub/sub, queues, fetch)
//   /                              web dashboard
class HttpServer {
 public:
  HttpServer(asio::io_context& io, Broker& broker, auth::AuthProvider& auth,
             std::shared_ptr<asio::ssl::context> tls = nullptr);
  ~HttpServer();
  void start(const std::string& host, std::uint16_t port);
  void stop();
  std::uint16_t port() const { return port_; }
  // Extra readiness condition (e.g. TCP listener up). Defaults to always ready.
  void set_ready_check(std::function<bool()> fn) { ready_ = std::move(fn); }
  void set_api_handler(ApiHandler h) { api_ = std::move(h); }
  void set_dashboard_provider(std::function<std::string()> fn) { dashboard_ = std::move(fn); }
  std::string dashboard_page() const { return dashboard_ ? dashboard_() : dashboard_html(); }
  void set_admin_handler(AdminHandler h) { admin_ = std::move(h); }
  const ApiHandler& api_handler() const { return api_; }
  Result<boost::json::value> admin(const auth::Principal& p, const boost::json::object& req, const AdminContext& ctx);
  bool running() const { return running_; }
  void restart();
  void set_principal_validator(std::function<bool(const auth::Principal&)> fn) { validator_ = std::move(fn); }
  bool principal_still_valid(const auth::Principal& p) const;

  // Surfaces served by this listener (empty = all) and per-surface auth policy.
  void set_surfaces(std::set<std::string> s) {
    std::lock_guard lk(cfg_mu_);
    surfaces_ = std::move(s);
  }
  bool serves(const std::string& surface) const;
  using PolicyFn = std::function<auth::AuthPolicy(const std::string& surface)>;
  void set_policy(PolicyFn fn) { policy_ = std::move(fn); }
  auth::AuthPolicy policy(const std::string& surface) const;
  void set_allowlist(std::vector<std::string> cidrs) {
    std::lock_guard lk(cfg_mu_);
    allow_ = std::move(cidrs);
  }
  std::vector<std::string> allowlist() const;

  // Replicated queues are read and settled through it, on their leader. nullptr: not running.
  void set_replication(Replication* r) { repl_.store(r); }
  Replication* replication() const { return repl_.load(std::memory_order_relaxed); }

  Broker& broker() { return broker_; }
  auth::AuthProvider& auth() { return auth_; }
  bool ready() const { return running_ && (!ready_ || ready_()); }

 private:
  asio::awaitable<void> accept_loop(std::shared_ptr<asio::ip::tcp::acceptor> acc);
  asio::io_context& io_;
  Broker& broker_;
  auth::AuthProvider& auth_;
  std::shared_ptr<asio::ssl::context> tls_;
  std::shared_ptr<asio::ip::tcp::acceptor> acceptor_;
  std::mutex mu_;
  std::uint16_t port_ = 0;
  std::string host_;
  std::function<bool()> ready_;
  ApiHandler api_;
  std::function<std::string()> dashboard_;
  AdminHandler admin_;
  std::function<bool(const auth::Principal&)> validator_;
  mutable std::mutex cfg_mu_;
  std::set<std::string> surfaces_;
  std::vector<std::string> allow_;
  PolicyFn policy_;
  std::atomic<bool> stopping_{false}, running_{false};
  std::atomic<Replication*> repl_{nullptr};
};

const std::string& dashboard_html();

}  // namespace rstratix::http
