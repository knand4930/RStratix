#pragma once
// A complete RStratix node: broker (data plane) + control plane (security, services,
// logging, metrics, cluster membership, alerting, diagnostics) + listeners. Used by
// rstratixd and by integration tests (several Runtimes can live in one process).
#include <atomic>
#include <boost/asio.hpp>
#include <boost/json.hpp>
#include <condition_variable>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <thread>
#include <vector>

#include "rstratix/auth/token_store.hpp"
#include "rstratix/broker/admin.hpp"
#include "rstratix/broker/broker.hpp"
#include "rstratix/node/federation.hpp"
#include "rstratix/node/online_backup.hpp"
#include "rstratix/node/replication.hpp"
#include "rstratix/node/transactions.hpp"
#include "rstratix/common/config.hpp"
#include "rstratix/common/io_governor.hpp"
#include "rstratix/common/metrics.hpp"
#include "rstratix/http/http_server.hpp"
#include "rstratix/net/tcp_server.hpp"
#include "rstratix/ops/service.hpp"
#include "rstratix/storage/keyring.hpp"

namespace rstratix::node {

namespace json = boost::json;
namespace asio = boost::asio;
class ResourceManager;
class Runtime;

// ------------------------------------------------------------------ metrics
// Samples real runtime instrumentation (process/OS counters from /proc, broker
// counters, histograms, registries) into a bounded history used by the dashboard, CLI,
// alerting and diagnostics.
class MetricsSampler {
 public:
  explicit MetricsSampler(Runtime& rt);
  void sample();
  json::object latest() const;
  json::array history(std::size_t max_points, std::int64_t since_ms = 0) const;
  // per-queue rates (msgs/s) from the last two samples: published, acked
  std::map<std::string, std::pair<double, double>> queue_rates() const;

 private:
  Runtime& rt_;
  mutable std::mutex mu_;
  std::deque<json::object> history_;
  json::object latest_;
  struct Prev {
    std::int64_t mono_us = 0;
    std::uint64_t cpu_ticks = 0, sys_total = 0, sys_idle = 0, io_r = 0, io_w = 0, net_in = 0, net_out = 0;
    std::map<std::string, std::uint64_t> counters;
    std::map<std::string, metrics::Histogram::Snapshot> hist;
    std::map<std::string, std::pair<std::uint64_t, std::uint64_t>> queues;  // published, acked
    std::uint64_t errors = 0;
  } prev_;
  std::map<std::string, std::pair<double, double>> queue_rates_;
};

// ------------------------------------------------------------------ cluster
enum class MemberState { alive, suspect, dead, draining, left };
const char* to_string(MemberState s);

struct Member {
  std::string node_id, url, version, cluster;
  std::int64_t incarnation = 0;      // process start time (ms); a restart = new incarnation
  std::int64_t last_heartbeat = 0;   // local receive time (ms)
  std::int64_t joined_at = 0;
  MemberState state = MemberState::suspect;
  bool draining = false;
  json::object summary;              // latest stats reported by the node
  std::string view_hash;             // hash of its membership view (consistency check)
  double rtt_ms = 0;
  std::string last_error;
  json::object to_json(std::int64_t now) const;
};

struct ClusterEvent {
  std::int64_t ts_ms;
  std::string node_id, event, detail;
  json::object to_json() const;
};

// Gossip-style membership over the HTTP listener (/internal/v1/gossip), authenticated
// with HMAC-SHA256 over a shared cluster secret. Detects alive/suspect/dead nodes,
// elects a coordinator (lowest alive node id), replicates the token/role store
// (last-writer-wins), and forwards management calls to other nodes.
class ClusterAgent {
 public:
  explicit ClusterAgent(Runtime& rt);
  bool enabled() const;
  void tick();  // one heartbeat round (cluster-agent service step)
  // Handles an inbound gossip message; returns the response body.
  Result<json::object> on_gossip(const json::object& msg);
  // Forward a management call to another node (signed). `who` travels with it.
  Result<json::value> forward(const std::string& node_id, const auth::Principal& who, const json::object& req,
                              const AdminContext& ctx);
  Result<json::value> on_forwarded(const json::object& msg);
  bool verify_signature(const std::string& path, const std::string& body, const std::string& ts, const std::string& sig,
                        std::string& error) const;
  std::pair<std::string, std::string> sign(const std::string& path, const std::string& body) const;  // ts, sig

  std::vector<Member> members() const;  // includes self
  std::optional<Member> member(const std::string& node_id) const;
  std::string coordinator() const;
  std::vector<ClusterEvent> events(std::size_t limit) const;
  Result<void> remove(const std::string& node_id, const std::string& by);
  std::string self_url() const;
  json::object status() const;
  std::string view_hash() const;
  // Connectivity test to every peer: TCP + HTTP round trip.
  json::array probe_peers();

 private:
  Member self_member() const;
  void event(const std::string& node, const std::string& ev, const std::string& detail);
  void update_states(std::int64_t now);
  void apply_member_digest(const json::object& d);
  void persist_peers();
  Runtime& rt_;
  mutable std::mutex mu_;
  std::map<std::string, Member> members_;               // excluding self
  std::map<std::string, std::int64_t> removed_;         // node id -> removed incarnation
  std::deque<ClusterEvent> events_;
  std::string coordinator_;
  std::map<std::string, bool> pending_security_;  // peers (by node id) that need our security records
  std::unique_ptr<storage::MetaStore> store_;     // known peers + removals (survive restarts)
  std::int64_t incarnation_;
};

// ------------------------------------------------------------------ alerting
struct AlertRule {
  std::string id, name, type, description;
  std::string comparator = ">";  // > >= < <= == !=
  double threshold = 0;
  std::int64_t for_ms = 0;
  std::string severity = "warning";  // info | warning | critical
  std::string selector = "*";        // glob over the rule's targets (queue, node, service...)
  std::vector<std::string> channels;
  std::int64_t escalate_after_ms = 0;
  std::vector<std::string> escalate_channels;
  bool enabled = true;
  json::object to_json() const;
  static Result<AlertRule> from_json(const json::object& o);
};

struct AlertChannel {
  std::string name, type = "webhook";  // webhook | log
  std::string url;
  std::vector<std::pair<std::string, std::string>> headers;
  std::string min_severity = "info";
  bool enabled = true;
  json::object to_json() const;
  static Result<AlertChannel> from_json(const json::object& o);
};

struct Incident {
  std::string id, rule_id, rule_name, type, target, severity, status;  // status: firing | acknowledged | resolved
  double value = 0, threshold = 0;
  std::string message, node;
  std::int64_t started_at = 0, acked_at = 0, resolved_at = 0, updated_at = 0;
  std::string acked_by, resolved_by, resolution;
  bool escalated = false;
  json::array timeline;
  json::object to_json() const;
  static Incident from_json(const json::object& o);
};

// Evaluates rules against live metrics/state, tracks incident lifecycle (pending ->
// firing -> acknowledged -> resolved), notifies channels (webhook/log) and escalates.
class AlertEngine {
 public:
  explicit AlertEngine(Runtime& rt);
  void evaluate();  // alert-engine service step
  std::vector<AlertRule> rules() const;
  Result<void> put_rule(AlertRule r);
  Result<void> delete_rule(const std::string& id);
  std::vector<AlertChannel> channels() const;
  Result<void> put_channel(AlertChannel c);
  Result<void> delete_channel(const std::string& name);
  Result<json::object> test_channel(const std::string& name);
  std::vector<Incident> incidents(bool active_only, std::size_t limit) const;
  std::optional<Incident> incident(const std::string& id) const;
  Result<void> acknowledge(const std::string& id, const std::string& by, const std::string& note);
  Result<void> resolve(const std::string& id, const std::string& by, const std::string& note);
  static const std::vector<std::string>& rule_types();

 private:
  struct Observation {
    std::string target;
    double value;
    std::string detail;
  };
  std::vector<Observation> observe(const std::string& type);
  void notify(const Incident& inc, const std::string& event, const std::vector<std::string>& channels);
  void persist_incident(const Incident& inc);
  void seed_defaults();
  Runtime& rt_;
  mutable std::mutex mu_;
  std::unique_ptr<storage::MetaStore> store_, history_store_;
  std::map<std::string, AlertRule> rules_;
  std::map<std::string, AlertChannel> channels_;
  std::map<std::string, std::int64_t> pending_;   // rule|target -> condition first seen
  std::map<std::string, std::string> open_;       // rule|target -> incident id
  std::map<std::string, Incident> incidents_;     // all known (bounded)
  std::deque<std::string> order_;
};

// ------------------------------------------------------------------ diagnostics
json::object run_diagnostics(Runtime& rt, const json::object& options);
json::object diagnostics_report(Runtime& rt);
json::array list_crashes(const Runtime& rt);

// ------------------------------------------------------------------ runtime
class Runtime {
 public:
  explicit Runtime(Config cfg);
  ~Runtime();
  Runtime(const Runtime&) = delete;
  Runtime& operator=(const Runtime&) = delete;

  void start();
  void stop();
  bool stopped() const { return stopped_; }
  void request_shutdown();
  void wait_for_shutdown();

  Broker& broker() { return *broker_; }
  Replication* replication() { return repl_.get(); }  // null = off
  ops::ServiceManager& services() { return services_; }
  auth::TokenStore& tokens() { return *tokens_; }
  auth::CompositeAuth& auth() { return *auth_; }
  MetricsSampler& sampler() { return *sampler_; }
  ResourceManager& resources() { return *resources_; }
  unsigned io_thread_count() const { return io_thread_count_; }
  ClusterAgent& cluster() { return *cluster_; }
  AlertEngine& alerts() { return *alerts_; }
  net::TcpServer* tcp() { return tcp_.get(); }
  http::HttpServer* http() { return http_; }
  Config config() const;
  const std::string& node_id() const { return node_id_; }
  std::uint16_t tcp_port() const;
  std::uint16_t http_port() const;
  std::int64_t started_at() const { return started_at_; }
  bool unclean_previous_shutdown() const { return unclean_; }
  const std::string& bootstrap_token_path() const { return bootstrap_path_; }

  bool draining() const { return draining_; }
  // Installed by the daemon: performs a graceful process shutdown (node.shutdown op).
  void set_shutdown_hook(std::function<void()> fn) { shutdown_hook_ = std::move(fn); }
  void set_draining(bool d);

  // The management API. Every surface (HTTP REST, WebSocket, binary ADMIN op, CLI,
  // dashboard, cluster forwarding) ends up here. Authorization + audit happen here.
  Result<json::value> call(const auth::Principal& who, const json::object& req, const AdminContext& ctx);
  std::optional<http::ApiReply> handle_api(const http::ApiRequest& req, const http::Authenticate& authenticate);
  Result<void> set_config(const std::string& key, const std::string& value, const std::string& actor);

  std::vector<std::uint32_t> io_thread_ids() const;

  // Listeners actually configured on this node (one per distinct host:port).
  struct Listener {
    std::string service, protocol;  // protocol: http | tcp
    std::vector<std::string> surfaces;
    ListenerConfig cfg;
    bool tls = false;
    http::HttpServer* http = nullptr;
    net::TcpServer* tcp = nullptr;
    std::uint16_t port() const;
    bool running() const;
  };
  const std::vector<Listener>& listeners() const { return listeners_; }
  const Listener* listener_for(const std::string& surface) const;
  std::string url_for(const std::string& surface) const;
  auth::AuthPolicy policy(const std::string& surface) const;
  // Maps friendly names (broker, task-distribution, management, dashboard, monitoring,
  // logging, websocket) to node services.
  std::vector<std::string> resolve_services(const std::string& name) const;

  // Runtime configuration persistence (overrides survive restarts), history, backups.
  json::array config_history(std::size_t limit) const;
  json::object config_overrides() const;
  Result<void> reset_config(const std::string& key, const std::string& actor);
  Result<json::object> backup_config(const std::string& actor);
  json::array config_backups() const;
  Result<json::object> restore_config(const std::string& name, const std::string& actor);
  // Re-reads config_file + config_dir: applies changed dynamic keys, reports the rest.
  Result<json::object> reload_config(const std::string& actor);
  Result<void> reload_tls(const std::string& actor);  // reads the certificate files again
  Result<void> reload_keys(const std::string& actor);  // reads encryption_key_file again
  json::object encryption_status() const;
  static constexpr int kStorageFormat = 4;  // 2 = 1 with segments on a second volume (tier_dir), 3 = 2 with blocks (replication_write_once), 4 = 3 with coded files (encryption_key_file)

 private:
  void build_services();
  void build_listeners();
  void refresh_policies();
  void apply_logging_config();
  void apply_exec_config();
  std::atomic<std::uint64_t> security_epoch_{0};  // bumped by reloads and policy changes (session re-validation)
  void install_crash_handler();
  void make_bootstrap_token();
  Result<json::value> call_local(const auth::Principal& who, const json::object& req, const AdminContext& ctx);

  mutable std::mutex cfg_mu_;
  Config cfg_;
  std::string node_id_;
  std::int64_t started_at_;
  bool unclean_ = false;
  std::string bootstrap_path_;
  std::shared_ptr<storage::Keyring> keys_;
  std::unique_ptr<Broker> broker_;
  std::unique_ptr<ReplicatedTransactions> txns_;  // outlives repl_, which may still answer it
  std::unique_ptr<Replication> repl_;  // Raft-replicated queues (replication_id != 0)
  std::unique_ptr<OnlineBackup> backup_;
  std::unique_ptr<Federation> federation_;  // links pulling remote streams/queues
  std::shared_ptr<auth::TokenStore> tokens_;
  std::unique_ptr<auth::CompositeAuth> auth_;
  std::shared_ptr<asio::ssl::context> tls_;
  asio::io_context io_;
  std::optional<asio::executor_work_guard<asio::io_context::executor_type>> work_;
  std::vector<std::thread> io_threads_;
  std::unique_ptr<IoGovernor> io_governor_;  // parks some of them at low load
  mutable std::mutex io_mu_;
  std::vector<std::uint32_t> io_tids_;
  std::unique_ptr<net::TcpServer> tcp_, task_tcp_;
  http::HttpServer* http_ = nullptr;        // non-owning: the listener serving "management" (or the first HTTP listener)
  std::vector<std::unique_ptr<http::HttpServer>> http_servers_;
  std::vector<Listener> listeners_;
  Config base_cfg_;                         // configuration before persisted runtime overrides
  mutable std::shared_mutex pol_mu_;
  std::map<std::string, auth::AuthPolicy> policies_;
  ops::ServiceManager services_;
  std::unique_ptr<storage::MetaStore> node_meta_;
  std::unique_ptr<MetricsSampler> sampler_;
  std::unique_ptr<ResourceManager> resources_;
  unsigned io_thread_count_ = 0;
  std::uint64_t trim_floor_ = 0;  // housekeeping: own memory after the last heap trim
  std::unique_ptr<ClusterAgent> cluster_;
  std::unique_ptr<AlertEngine> alerts_;
  std::atomic<bool> draining_{false}, stopped_{false}, started_{false};
  bool trace_owner_ = false;  // this node configured the process-wide trace exporter
  std::mutex shutdown_mu_;
  std::condition_variable shutdown_cv_;
  bool shutdown_requested_ = false;
  std::function<void()> shutdown_hook_;
  struct LockFd {  // also given back when the constructor throws
    int fd = -1;
    ~LockFd() { release(); }
    void release();
    LockFd& operator=(int f) { return fd = f, *this; }
    operator int() const { return fd; }
  };
  LockFd lock_fd_, tier_lock_fd_;
  void lock_data_dir();
  void claim_object_store();
};

}  // namespace rstratix::node
