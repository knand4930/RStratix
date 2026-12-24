#pragma once
#include <limits>
#include <atomic>
#include <boost/asio.hpp>
#include <boost/asio/ssl.hpp>
#include <functional>
#include <set>
#include <vector>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>

#include "rstratix/kafka/gateway.hpp"
#include "rstratix/net/quic.hpp"
#include "rstratix/auth/auth.hpp"
#include "rstratix/broker/admin.hpp"
#include "rstratix/broker/broker.hpp"

namespace rstratix {
class Replication;
}

namespace rstratix::net {

class UdpServer;

namespace asio = boost::asio;

class SessionBase;

// Runtime-tunable limits cached in atomics (refreshed from the broker config every
// second) so the per-message hot path never takes the config mutex.
struct ServerLimits {
  std::atomic<std::size_t> max_payload{0}, max_pending{0}, max_connections{0}, max_subscriptions{0};
  std::atomic<std::uint64_t> publish_rate{0}, publish_burst{0};
  std::atomic<std::size_t> zero_copy_min{64 * 1024};
  std::atomic<std::uint64_t> subscriber_backpressure_ms{2000};
  std::atomic<bool> drop_slow{false}, nodelay{true};
  std::atomic<std::size_t> sndbuf{0}, rcvbuf{0}, read_buffer{64 * 1024};
  void refresh(const Config& c);
};

// Binary-protocol listener (plain TCP or TLS/mTLS) built on Asio C++20 coroutines.
// Each connection runs on its own strand; outbound frames are coalesced into a single
// buffer and written with one syscall per wake-up.
class TcpServer {
 public:
  TcpServer(asio::io_context& io, Broker& broker, auth::AuthProvider& auth,
            std::shared_ptr<asio::ssl::context> tls = nullptr);
  ~TcpServer();
  // Binds and starts accepting. Port 0 picks an ephemeral port (see port()).
  // Restartable: stop() then start() (or restart()) rebinds the same port.
  void start(const std::string& host, std::uint16_t port, int backlog = 4096);
  void stop(bool close_sessions = true);
  void restart();
  bool running() const { return running_; }
  std::uint16_t port() const { return port_; }
  std::int64_t started_at() const { return started_at_; }
  std::size_t connections() const;
  // Draining: new connections are refused with an `unavailable` error; existing ones stay.
  void set_draining(bool d) { draining_ = d; }
  bool draining() const { return draining_; }
  // Validator for already-authenticated sessions (token revocation/expiry), checked every second.
  void set_principal_validator(std::function<bool(const auth::Principal&)> fn) { validator_ = std::move(fn); }
  // Security revision (tokens, users, roles, policies). Without one, sessions are
  // re-validated every second; with one, only when it changes or a token expires.
  void set_revision_provider(std::function<std::uint64_t()> fn) { revision_ = std::move(fn); }
  void note_expiry(std::int64_t at_ms) {
    auto cur = next_expiry_.load();
    while (at_ms < cur && !next_expiry_.compare_exchange_weak(cur, at_ms)) {}
  }
  bool principal_valid(const auth::Principal& p) const;
  std::size_t close_where(const std::function<bool(std::uint64_t)>& pred, const std::string& reason);
  using AdminHandler = std::function<Result<boost::json::value>(const auth::Principal&, const boost::json::object&, const AdminContext&)>;
  void set_admin_handler(AdminHandler h) { admin_ = std::move(h); }
  // Replicated queues are served through Raft (node/replication.hpp); null = none.
  void set_replication(Replication* r) { repl_.store(r); }
  Replication* replication() const { return repl_.load(std::memory_order_relaxed); }
  Result<boost::json::value> admin(const auth::Principal& p, const boost::json::object& req, const AdminContext& ctx);

  // Authentication policy per operation class (broker, producer, consumer, task, management).
  using PolicyFn = std::function<auth::AuthPolicy(const std::string& surface)>;
  void set_policy(PolicyFn fn) {
    policy_ = std::move(fn);
    local_epoch_.fetch_add(1);
  }
  auth::AuthPolicy policy(const std::string& surface) const;
  // Hot path: sessions keep a snapshot of the per-class policies and listener classes
  // and re-read it only when the generation changes (policy or security change), so
  // a frame costs one atomic comparison instead of a locked map lookup and copies.
  struct PolicySet {
    std::map<std::string, auth::AuthPolicy, std::less<>> by_class;
    std::set<std::string, std::less<>> classes;
    const auth::AuthPolicy& policy(std::string_view cls) const;
    bool serves(std::string_view cls) const { return classes.empty() || classes.contains(cls) || cls == "management"; }
  };
  std::uint64_t policy_generation() const { return local_epoch_.load(std::memory_order_relaxed) + (revision_ ? revision_() : 0); }
  std::shared_ptr<const PolicySet> policy_set() const;
  // Restrict which operation classes this listener serves (empty = all); used for a
  // dedicated task-distribution listener.
  void set_classes(std::set<std::string> c) {
    std::lock_guard lk(mu_);
    classes_ = std::move(c);
    local_epoch_.fetch_add(1);
  }
  bool serves(const std::string& cls) const;
  bool address_allowed(const std::string& ip) const;
  void set_allowlist(std::vector<std::string> cidrs) {
    std::lock_guard lk(mu_);
    allow_ = std::move(cidrs);
  }

  // Further transports of this listener, started and stopped with it: QUIC (same protocol
  // and sessions over UDP, encrypted) and plain UDP datagrams (publish only). Same host,
  // allowlist and policies. Call before start(); start() throws when one cannot listen.
  void set_quic(QuicServerOptions o) { quic_cfg_ = std::move(o); }
  void set_udp(std::uint16_t port) { udp_cfg_ = port; }
  // Kafka clients, on a TCP port of their own (kafka/gateway.hpp).
  void set_kafka(kafka::GatewayOptions o) { kafka_cfg_ = std::move(o); }
  std::uint16_t kafka_port() const;
  std::uint16_t quic_port() const;  // 0 = not listening
  std::uint16_t udp_port() const;

  // internal (used by sessions)
  Broker& broker() { return broker_; }
  auth::AuthProvider& auth() { return auth_; }
  ServerLimits& limits() { return limits_; }
  void register_session(std::uint64_t id, std::weak_ptr<SessionBase> s);
  void unregister_session(std::uint64_t id);
  // Why a new connection is refused now (nullopt = admitted).
  std::optional<std::string> refuse_connection();

  // Cache connections (Redis protocol) are moved off the shared broker I/O pool onto
  // dedicated event loops, one single-threaded io_context per thread ("thread per core",
  // no shared scheduler queue). The loops start with the first cache connection.
  // cache_threading decides how many there are:
  //   single  one, which also removes expired keys (the cache has no other thread then)
  //   multi   cache_io_threads (0 = the node's core budget), connections spread evenly
  //   auto    one at first; twice as many whenever the running ones are over 70 % busy (up
  //           to the same number), half as many after 5 s in which half would be under
  //           35 % busy. Connections move at their next request.
  void set_core_budget(std::function<unsigned()> fn) { core_budget_ = std::move(fn); }
  // Use the loops of another listener of this node instead of own ones.
  void share_cache_loops(TcpServer* with) { loops_of_ = with; }
  // Where cache connection number `slot` (cache_slot()) belongs; null executor when the
  // loops are off. `create` starts the first loops.
  struct CacheHome {
    asio::any_io_executor ex;
    unsigned loop = 0;
    std::uint64_t epoch = 0;
  };
  CacheHome cache_home(std::uint64_t slot, bool create);
  std::uint64_t cache_slot() { return cache_loops().loop_rr_.fetch_add(1, std::memory_order_relaxed); }
  // Changes whenever cache_home() may answer differently.
  std::uint64_t cache_epoch() { return cache_loops().loop_epoch_.load(std::memory_order_relaxed); }
  // auto: spreads the connections over n loops now (at most the node's number); the load
  // decides again from there. Tests use it to move connections at chosen moments.
  void set_cache_loops(unsigned n);
  // Loops in use now (auto: those that connections are spread over).
  unsigned cache_loops_active() const { return cache_loops().active_.load(std::memory_order_relaxed); }
  // Stops and joins the cache loops (node shutdown, after the broker I/O pool stopped).
  void stop_cache_loops();
  unsigned cache_loop_count() const;

 private:
  asio::awaitable<void> accept_loop(std::shared_ptr<asio::ip::tcp::acceptor> acc);
  asio::awaitable<void> refresh_loop();

  void accept_quic(std::shared_ptr<quic::Pipe> p);

  asio::io_context& io_;
  Broker& broker_;
  auth::AuthProvider& auth_;
  std::shared_ptr<asio::ssl::context> tls_;
  std::shared_ptr<asio::ip::tcp::acceptor> acceptor_;
  std::optional<QuicServerOptions> quic_cfg_;
  std::optional<std::uint16_t> udp_cfg_;
  std::optional<kafka::GatewayOptions> kafka_cfg_;
  std::uint16_t quic_port_ = 0, udp_port_ = 0, kafka_port_ = 0;  // last bound
  std::shared_ptr<QuicServer> quic_;  // all under mu_
  std::shared_ptr<UdpServer> udp_;
  std::shared_ptr<kafka::Gateway> kafka_;
  asio::steady_timer refresh_timer_;
  std::uint16_t port_ = 0;
  std::string host_;
  int backlog_ = 4096;
  std::atomic<bool> running_{false}, draining_{false}, refresh_started_{false}, shutdown_{false};
  std::atomic<std::int64_t> started_at_{0};
  std::function<bool(const auth::Principal&)> validator_;
  std::function<std::uint64_t()> revision_;
  std::uint64_t last_revision_ = 0, blind_rev_ = 0;
  std::atomic<std::int64_t> next_expiry_{std::numeric_limits<std::int64_t>::max()};
  AdminHandler admin_;
  std::atomic<Replication*> repl_{nullptr};
  PolicyFn policy_;
  std::atomic<std::uint64_t> local_epoch_{1};
  mutable std::mutex pol_mu_;
  mutable std::shared_ptr<const PolicySet> pol_cache_;
  mutable std::uint64_t pol_cache_gen_ = 0;
  std::set<std::string> classes_;
  std::vector<std::string> allow_;
  ServerLimits limits_;
  mutable std::mutex mu_;
  std::map<std::uint64_t, std::weak_ptr<SessionBase>> sessions_;

  struct CacheLoop {
    asio::io_context ctx{1};
    asio::executor_work_guard<asio::io_context::executor_type> work{ctx.get_executor()};
    asio::steady_timer tick{ctx}, expiry{ctx};  // first loop only
    std::thread thread;
    double cpu_s = 0;  // thread CPU time at the last tick
  };
  TcpServer& cache_loops() { return loops_of_ ? *loops_of_ : *this; }
  const TcpServer& cache_loops() const { return loops_of_ ? *loops_of_ : *this; }
  void add_loops_locked(unsigned upto);
  void set_active_locked(unsigned n, const char* why);
  void watch_load(CacheLoop& first);   // auto: every 100 ms
  void remove_expired(CacheLoop& first);  // single
  TcpServer* loops_of_ = nullptr;
  std::function<unsigned()> core_budget_;
  mutable std::mutex loops_mu_;
  std::vector<std::unique_ptr<CacheLoop>> loops_;
  std::atomic<unsigned> active_{0};  // written under loops_mu_; INFO reads it without
  unsigned max_loops_ = 0;
  unsigned busy_ticks_ = 0, idle_ticks_ = 0;
  std::chrono::steady_clock::time_point last_tick_{};
  std::atomic<std::uint64_t> loop_rr_{0}, loop_epoch_{1};
};

// Builds a TLS server context from PEM files; verify_client enables mutual TLS.
std::shared_ptr<asio::ssl::context> make_server_tls(const std::string& cert, const std::string& key,
                                                   const std::string& ca, bool verify_client);
// Reads the files of such a context again. New handshakes use what is read; open connections
// are not touched. Throws when the files are not usable: then the old ones stay in use.
void reload_server_tls(asio::ssl::context& ctx);
std::int64_t tls_expiry(asio::ssl::context& ctx);  // of the certificate in use, seconds since 1970
std::string peer_subject(SSL* ssl);

}  // namespace rstratix::net
