#pragma once
#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <vector>

namespace rstratix {

enum class FsyncPolicy { always, interval, never };

// Network surfaces. HTTP surfaces sharing a host:port are served by one listener;
// different ports give fully separate listeners (e.g. a dedicated management server).
inline const std::vector<std::string>& http_surfaces() {
  static const std::vector<std::string> v = {"management", "dashboard", "monitoring", "logging", "websocket", "internal"};
  return v;
}
// Authentication surfaces (HTTP surfaces + binary-protocol operation classes).
inline const std::vector<std::string>& auth_surfaces() {
  static const std::vector<std::string> v = {"management", "dashboard", "monitoring", "logging", "websocket",
                                             "broker", "producer", "consumer", "task"};
  return v;
}

struct ListenerConfig {
  bool enabled = true;
  std::string host;         // empty = inherit (http_host / tcp_host)
  std::uint16_t port = 0;   // 0 = inherit (http_port / tcp_port); task: own port required
  std::string allow;        // comma list of IPs/CIDRs allowed to connect (empty = any)
  bool tls = true;          // use the node TLS certificate when configured
  std::size_t max_connections = 0;
};

struct ConfigReport {
  std::vector<std::string> errors, warnings;
  bool ok() const { return errors.empty(); }
};

// Broker configuration. Every limit uses 0 to mean "unlimited" unless noted.
// Sources, lowest to highest precedence:
//   defaults -> config file (key = value) -> RSTRATIX_* environment -> --key=value flags
// and, for keys marked dynamic, PUT /api/v1/config at runtime.
struct Config {
  // identity / networking
  std::string node_id = "node-1";
  std::string region;  // geo identity (e.g. "eu-west"); shown to peers and federation links
  std::string data_dir = "./data";
  // Backups of the running node (rstratix backup start) go here; empty = off. Best another disk.
  std::string backup_dir;
  std::uint64_t backup_max_mb_per_s = 200;  // how fast they are copied; 0 = no limit
  std::string encryption_key_file;   // master keys for the stored data, one per line, the first for new files; "" = off
  bool encryption_new_files = true;  // false: the keys only read what is encrypted
  bool encryption_rewrite = false;   // closed segments that are not as new files are get written again
  std::string storage_compression = "off";  // closed segments of streams without a setting: off | lz4
  std::uint32_t storage_rewrite_mb_per_s = 50;  // the most that is read for it
  std::string tier_dir;  // second volume for old stream segments (tiered storage), or s3://bucket/prefix; empty = none
  std::string tier_s3_endpoint;          // "" = Amazon S3 in tier_s3_region
  std::string tier_s3_region = "us-east-1";
  std::string tier_s3_credentials_file;  // "" = AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN
  std::string tier_s3_ca_file;           // "" = the system's
  std::size_t tier_cache_bytes = 256 << 20;  // memory for blocks read from the object store
  std::string tcp_host = "127.0.0.1";  // secure default: expose explicitly
  std::uint16_t tcp_port = 7420;
  std::uint16_t quic_port = 0;  // UDP port for the binary protocol over QUIC (0 = off; needs tls_cert)
  std::uint16_t udp_port = 0;   // UDP port for publish-only datagrams, not encrypted (0 = off)
  std::uint16_t kafka_port = 0;  // TCP port for Kafka clients (0 = off)
  std::string kafka_advertised;  // address told to Kafka clients: host:port, or 1=host:port,2=...
  std::uint32_t kafka_auto_create_partitions = 0;  // topics created on first use get this many (0 = never)
  std::uint32_t kafka_topic_replicas = 0;          // copies of topics created by Kafka clients (0: on every node)
  std::uint32_t kafka_topic_leaders = 1;           // `leaders` of replicated topics created by Kafka clients
  std::size_t kafka_max_txn_bytes = 64 << 20;      // largest open Kafka transaction (held in memory)
  std::string http_host = "127.0.0.1";
  std::uint16_t http_port = 7480;
  bool http_enabled = true;
  bool tcp_enabled = true;
  bool dashboard_enabled = true;
  int listen_backlog = 4096;
  bool tcp_nodelay = true;
  std::size_t socket_send_buffer = 0;  // 0 = OS default
  std::size_t socket_recv_buffer = 0;  // 0 = OS default
  std::size_t read_buffer_bytes = 64 * 1024;

  // threading / resources
  unsigned io_threads_min = 1;   // the other I/O threads are parked while there is little to do; 0 = never
  unsigned io_threads = 0;       // 0 = automatic: min(cores, 4), a quarter of the cores above 16, between 2 and 8
  std::string cpu_affinity;      // e.g. "0-7" or "0,2,4"; empty = OS scheduling
  // execution router (common/exec.hpp) and group commit (storage/sync.hpp)
  unsigned exec_blocking_threads = 0;        // 0 = automatic (cores/4, 2..4)
  unsigned exec_compute_threads = 0;         // 0 = automatic (cores/2, 1..8)
  std::uint64_t exec_queue_limit = 10'000;   // queued items per pool; 0 = unlimited
  std::string exec_routes;                   // overrides: workload=inline|blocking|compute,...
  unsigned sync_threads = 0;                 // group-commit fdatasync threads; 0 = automatic (cores, 4..16; they wait for the disk)
  std::string compute_engine = "auto";       // numeric kernels: auto | cpp | fortran (auto = benchmark-chosen per kernel)
  std::string crc32c_impl = "auto";          // CRC32C kernel: auto | sw | hw1 | hw3 | asm3
  std::uint32_t tick_interval_ms = 10;  // timer wheel for delays/redelivery/fsync

  // limits / overload protection
  // Resource limits (node/resources.hpp): 0 = calculate automatically from the machine;
  // a value set by the administrator is a hard upper bound; "unlimited" = no limit.
  bool resources_auto_scaling = true;        // control loop: pools, gates, background work
  unsigned max_cores = 0;                    // CPU cores this node may use (threads, pools)
  std::uint64_t max_memory = 0;              // memory budget (bytes; accepts "4GB")
  std::size_t max_connections = 0;           // node-wide client connections (TCP + WebSocket)
  std::uint64_t max_workers = 0;             // queue consumers on this node
  std::uint64_t max_tasks = 0;               // messages held by queues on this node
  std::uint32_t resource_interval_ms = 1000; // control-loop period
  std::uint32_t scaling_cooldown_ms = 10'000;  // minimum time between scaling/protection changes
  std::uint32_t scaling_hysteresis_pct = 5;  // a level clears only this far below its threshold
  std::uint32_t memory_reserve_pct = 15;     // automatic memory budget leaves this share to the OS
  std::uint32_t memory_high_pct = 80, memory_critical_pct = 92;  // of the memory budget
  // A host with less than host_memory_low_pct % available raises memory pressure to
  // elevated; to critical only while the broker holds host_memory_critical_own_pct % of its
  // own budget (memory other processes hold never makes it refuse publishes).
  std::uint32_t host_memory_low_pct = 5, host_memory_critical_own_pct = 40;
  std::uint32_t cpu_high_pct = 85, cpu_critical_pct = 97;        // of the CPU budget (cores)
  std::uint32_t disk_free_low_pct = 10, disk_free_critical_pct = 3;  // free space on the data volume
  std::uint32_t fd_high_pct = 85, fd_critical_pct = 95;          // of RLIMIT_NOFILE
  std::uint32_t connections_high_pct = 90;   // of the effective connection limit
  std::string overload_policy = "backpressure";  // backpressure (delay, then refuse) | reject (refuse only when critical)
  std::uint32_t backpressure_delay_ms = 5;   // pause per publish while memory/disk/CPU pressure is elevated
  // While pressure is critical the pause doubles every control interval up to this; once
  // pressure is over it halves until it is gone, so producers do not all return at once.
  std::uint32_t backpressure_max_delay_ms = 100;
  // Durable writes taking this long (90th percentile, smoothed) count as disk pressure:
  // producers are slowed, never refused. 0 = off.
  std::uint32_t disk_latency_high_ms = 250, disk_latency_critical_ms = 1000;
  // Raft entries the slowest live follower is behind, over the groups this node leads:
  // producers are slowed so that it can catch up from the log. 0 = off.
  std::uint64_t replica_lag_high = 10'000, replica_lag_critical = 50'000;
  std::uint32_t consumers_min = 0, consumers_max = 0;  // bounds for consumer-scaling recommendations (0 = none)
  std::size_t max_payload = 0;
  std::size_t max_pending_bytes = 64 * 1024 * 1024;  // per-connection outbound buffer; slow-consumer guard
  // Payloads of at least this size are read straight into their frame and shared with
  // subscribers and workers instead of copied per connection (0 = always copy).
  std::size_t zero_copy_min_bytes = 64 * 1024;
  // A subscriber whose outbound buffer passes half of max_pending_bytes slows the publishers
  // feeding it: they wait up to this long for it to drain to a quarter before reading on.
  // A subscriber that does not drain in time is no longer waited for (it overflows and the
  // slow_consumer_policy applies). 0 = off: publishers are never slowed by subscribers.
  std::uint64_t subscriber_backpressure_ms = 2000;
  std::string slow_consumer_policy = "disconnect";   // disconnect | drop

  // Cache (Redis-protocol key-value store on the broker port and the HTTP API; docs/CACHE.md)
  bool cache_enabled = true;
  std::uint64_t cache_max_memory = 0;                // bytes; 0 = a quarter of the memory budget (max_memory, else RAM)
  std::string cache_eviction_policy = "allkeys-lru";  // noeviction | allkeys-lru | allkeys-lfu | allkeys-random | volatile-*
  std::string cache_threading = "auto";              // auto | single | multi
  std::uint32_t cache_shards = 0;                    // 0 = automatic (8 per core, at least 64; single: 16)
  std::uint32_t cache_io_threads = 0;                // event loops for cache connections, at most (0 = core budget)
  std::uint64_t cache_max_value_bytes = 512ull << 20;
  std::uint32_t cache_eviction_samples = 5;          // keys compared per eviction (more = closer to exact LRU/LFU)
  std::uint32_t cache_lfu_log_factor = 10;
  std::uint32_t cache_lfu_decay_minutes = 1;
  std::uint32_t cache_compact_max_entries = 128;      // collections this small stay packed
  std::uint32_t cache_compact_max_value_bytes = 64;   // ...while every element is this short
  std::uint32_t cache_expiry_interval_ms = 100;      // active expiry cycle
  std::uint32_t cache_snapshot_interval_s = 0;       // seconds between snapshots of the cache in data_dir; 0 = none
  bool cache_snapshot_on_shutdown = false;           // one more when the node stops cleanly
  bool cache_snapshot_load = true;                   // fill the cache from the snapshot at start, if there is one
  std::uint64_t cache_snapshot_max_mb_per_s = 200;   // how fast it is written; 0 = no limit
  std::uint64_t publish_rate = 0;                    // msgs/sec per connection
  std::uint64_t publish_burst = 0;                   // token bucket burst; 0 = publish_rate
  std::uint64_t max_streams = 0, max_queues = 0, max_exchanges = 0, max_subscriptions = 0;

  // storage defaults (each stream/queue may override)
  std::size_t segment_bytes = 256 * 1024 * 1024;
  std::size_t index_interval_bytes = 4096;
  std::size_t max_record_bytes = 0;
  std::size_t read_chunk_bytes = 256 * 1024;
  // fsync=always: zeros written this far ahead of appends, so each fdatasync flushes data
  // without a file-size journal commit (0 = off).
  std::size_t fsync_write_ahead_bytes = 4 * 1024 * 1024;
  FsyncPolicy fsync = FsyncPolicy::interval;
  std::uint32_t fsync_interval_ms = 50;
  std::uint32_t retention_check_ms = 30'000;

  // security
  std::string auth_file;    // users/roles; empty = authentication disabled
  std::string auth_provider = "file";  // name of a registered AuthProvider plugin
  std::string tls_cert, tls_key, tls_ca;
  bool tls_verify_client = false;
  std::string plugin_dir;   // shared objects loaded at startup (see docs/PLUGINS.md)

  std::string log_level = "info";
  bool audit_log = true;

  // per-surface listeners and authentication policies
  std::map<std::string, ListenerConfig> listeners;   // keys: http surfaces + "task"
  std::map<std::string, std::string> auth_modes;      // surface -> inherit|required|optional|none
  std::map<std::string, std::string> auth_methods;    // surface -> "token,password,mtls" (empty = all)
  bool allow_unauthenticated_exposure = false;        // permit auth=none on non-loopback, unrestricted listeners
  bool task_enabled = false;                          // dedicated task-distribution listener (task_host/task_port)
  std::uint32_t auth_lockout_failures = 5;
  std::int64_t auth_lockout_ms = 300'000;
  std::uint32_t password_memory_kib = 19456;
  std::uint32_t password_iterations = 2;
  std::string trace_endpoint;  // OTLP/HTTP collector for trace spans, e.g. http://127.0.0.1:4318/v1/traces (empty = off)
  std::string trace_headers;   // extra headers of its requests: name=value,name=value (secret)
  std::string trace_ca;        // CA bundle for an https collector (empty = the system's)
  std::uint32_t trace_sample_per_million = 10'000;  // requests that start a new trace when they carry none
  std::uint32_t auth_scram_iterations = 0;  // keep SCRAM verifiers for users with this many rounds (0 = off)
  // login with JWT access tokens of an OpenID Connect / OAuth 2 issuer (auth/oidc.hpp)
  std::string oidc_issuer;                          // empty = off
  std::string oidc_audience;                        // comma list; a token must be for one of them
  std::string oidc_algorithms = "RS256,ES256";
  std::string oidc_jwks_file;                       // keys from a file instead of the issuer
  std::string oidc_ca;                              // CA bundle for the issuer (empty = the system's)
  std::string oidc_name_claim = "sub", oidc_roles_claim = "roles", oidc_tenant_claim;
  bool oidc_tenant_optional = false;                // a token without the tenant claim: accept, in no tenant
  std::string oidc_role_map;                        // claim value=role,...
  std::string oidc_default_role;                    // empty = a token without a role is refused
  std::int64_t oidc_clock_skew_ms = 30'000;
  std::int64_t oidc_refresh_ms = 300'000;           // read the keys again this often
  std::int64_t oidc_cache_ms = 24ll * 3600 * 1000;  // use them this long while the issuer is offline
  std::int64_t oidc_kid_refresh_ms = 10'000;        // at most one extra read per this time for unknown key ids
  std::string profile = "standalone";  // minimal | standard | full | standalone | cluster | production | management | custom
  std::string enabled_services;                       // comma list: start only these services (empty = all)

  // centralized logging (log_dir empty = <data_dir>/logs)
  std::string log_dir;
  std::size_t log_file_max_bytes = 64ull << 20;
  std::size_t log_max_files = 20;
  std::int64_t log_retention_ms = 3ll * 3600 * 1000;  // 3 hours
  std::size_t log_ring_capacity = 50'000;
  bool log_stderr = true;
  bool log_json = false;
  bool log_files = true;
  bool alerts_enabled = true;
  bool pipelines_enabled = true;                   // false: stderr / journald only (no file sink, no duplicate logs)
  std::string dashboard_file;              // serve the dashboard from this file (installed by the core package)
  // Browser sessions (dashboard sign-in): an HttpOnly cookie names a session kept in memory.
  std::int64_t session_ttl_ms = 24ll * 3600 * 1000;  // a session ends this long after sign-in
  std::int64_t session_idle_ms = 2ll * 3600 * 1000;  // ... or after this long without a request
  std::size_t session_max = 10'000;                  // sessions kept per node (oldest unused ended first)
  bool session_cookie_secure = false;                // Secure cookie also without TLS (TLS proxy in front)
  std::string config_file, config_dir;     // where this configuration was loaded from (for reload)

  // authentication bootstrap
  std::string unknown_tenant = "auto";  // a login whose tenant is not registered here: auto | refuse | label
  bool auth_required = false;   // require credentials even without an auth_file
  bool bootstrap_token = true;  // when auth is required and no admin exists, write a one-time super_admin token file
  std::size_t auth_history_size = 10'000;

  // observability / control plane
  std::uint32_t metrics_interval_ms = 2000;
  std::size_t metrics_history = 900;       // samples kept for charts (900 x 2s = 30 min)
  std::uint32_t alert_interval_ms = 5000;
  std::int64_t idle_connection_ms = 60'000;
  bool crash_dumps = true;
  std::string disabled_services;           // comma list, applied at startup

  // cluster membership
  std::string cluster_name = "rstratix";
  std::string cluster_secret;              // shared HMAC secret; empty = standalone node
  std::string cluster_seeds;               // comma list of peer HTTP URLs (http://host:7480)
  std::string advertise_url;               // how peers reach this node; default http://<hostname>:<http_port>
  std::uint32_t heartbeat_interval_ms = 1000;
  std::uint32_t suspect_after_ms = 5000;
  std::uint32_t dead_after_ms = 15000;
  std::uint32_t cluster_rpc_timeout_ms = 5000;
  std::string cluster_tls_ca;              // CA for https peers

  // replication (Raft): replicated queues (queue config "replicas": 3). Off when
  // replication_id is 0. Every node lists every replica: id=host:port of its Raft
  // listener, and id=host:port of its client listener (for leader redirects).
  std::uint64_t replication_id = 0;
  std::string replication_host;            // empty = tcp_host
  std::uint16_t replication_port = 7490;
  std::string replication_peers;           // "1=10.0.0.1:7490,2=10.0.0.2:7490,3=10.0.0.3:7490"
  std::string replication_clients;         // "1=10.0.0.1:7420,2=..." (where clients reach each node)
  // First start of a replica that is added to a running cluster: it waits to be admitted
  // (`rsxctl replicas add`) instead of forming a cluster with replication_peers.
  bool replication_join = false;
  // A fresh node that waits to take the place of a dead replica (implies replication_join),
  // and how long a replica must be down for that (0: never by itself).
  bool replication_spare = false;
  std::uint64_t replication_replace_after_ms = 0;
  std::uint32_t replication_tick_ms = 100;
  std::uint32_t replication_election_ticks = 10;
  std::string replication_zone;              // where this node is; copies are spread over zones
  bool replication_balance_leaders = false;  // move leaderships by itself until every node leads about as many
  bool replication_fsync = true;           // fdatasync the Raft log before acknowledging
  bool replication_write_once = true;      // large payloads are written once per node, not also into the Raft log
  // TLS between replicas (recommended off loopback): certificates signed by the cluster
  // CA; with a CN prefix, node N's certificate must have CN "<prefix>N".
  std::string replication_tls_cert, replication_tls_key, replication_tls_ca;
  std::string replication_tls_cn_prefix;
  std::uint64_t replication_snapshot_every = 20'000;  // Raft entries between snapshots (manifests)

  // Parse argv; returns error string on failure. `--config=path` loads a file first.
  static std::optional<std::string> load(Config& out, int argc, const char* const* argv);
  // Apply a single key; returns false if unknown or invalid.
  // Flat key for a dotted alias such as concurrency.max_connections (else the key itself).
  static std::string canonical_key(const std::string& key);
  bool set(const std::string& key, const std::string& value);
  std::optional<std::string> get(const std::string& key) const;
  std::map<std::string, std::string> dump() const;
  // Keys that may be changed at runtime through the management API.
  static bool is_dynamic(const std::string& key);
  struct KeyInfo {
    std::string name, description;
    bool dynamic;
  };
  static const std::vector<KeyInfo>& keys();

  ListenerConfig listener(const std::string& surface) const;   // with inheritance resolved
  std::string auth_mode(const std::string& surface) const;     // resolved: required|optional|none
  std::vector<std::string> auth_method_list(const std::string& surface) const;
  bool auth_default_required() const { return auth_required || !auth_file.empty(); }
  // Validates addresses, ports, listener conflicts, TLS and exposure rules.
  ConfigReport validate() const;
  // Applies a deployment profile's starting values (every value stays overridable).
  static bool apply_profile(Config& c, const std::string& name);
  static const std::vector<std::string>& profiles();
  // Renders as a key = value file (secrets included; caller controls file permissions).
  std::string to_file() const;
};

std::vector<std::string> split(const std::string& s, char sep);
std::string trim(std::string s);
// Parses "0-3,6,8-9" into a CPU list.
std::vector<int> parse_cpu_list(const std::string& s);

}  // namespace rstratix
