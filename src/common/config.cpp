#include <type_traits>
#include <map>
#include <limits>
#include <cstring>
#include "rstratix/common/config.hpp"

#include <algorithm>
#include <cctype>
#include <charconv>
#include <cstdlib>
#include <format>
#include <fstream>
#include <filesystem>
#include <functional>

extern char** environ;

namespace rstratix {

std::vector<std::string> split(const std::string& s, char sep) {
  std::vector<std::string> out;
  std::size_t start = 0;
  for (;;) {
    auto pos = s.find(sep, start);
    out.push_back(s.substr(start, pos - start));
    if (pos == std::string::npos) break;
    start = pos + 1;
  }
  return out;
}

std::string trim(std::string s) {
  auto ws = [](unsigned char c) { return std::isspace(c); };
  s.erase(s.begin(), std::find_if_not(s.begin(), s.end(), ws));
  s.erase(std::find_if_not(s.rbegin(), s.rend(), ws).base(), s.end());
  return s;
}

namespace {

template <class T>
bool parse_num(const std::string& raw, T& out) {
  // "auto" / "null" / "" = 0 (calculate automatically, or the key's documented meaning of
  // 0); "unlimited" = the largest value; sizes accept binary units with a B suffix:
  // KB/MB/GB/TB (= KiB/MiB/GiB/TiB, 1024-based like systemd).
  std::string v;
  for (char ch : raw)
    if (ch != ' ' && ch != '\t' && ch != '_') v += ch;
  std::string lower;
  for (char ch : v) lower += static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
  if (lower.empty() || lower == "auto" || lower == "null" || lower == "none" || lower == "~") return out = 0, true;
  if (lower == "unlimited" || lower == "max") return out = std::numeric_limits<T>::max(), true;
  std::uint64_t mult = 1;
  for (auto [suf, m] : std::initializer_list<std::pair<const char*, std::uint64_t>>{
           {"kib", 1ull << 10}, {"mib", 1ull << 20}, {"gib", 1ull << 30}, {"tib", 1ull << 40},
           {"kb", 1ull << 10}, {"mb", 1ull << 20}, {"gb", 1ull << 30}, {"tb", 1ull << 40}, {"b", 1}})
    if (lower.size() > std::strlen(suf) && lower.ends_with(suf)) {
      mult = m;
      v.resize(v.size() - std::strlen(suf));
      break;
    }
  if constexpr (std::is_signed_v<T>) {
    if (!v.empty() && v[0] == '-') {
      long long neg = 0;
      auto [p, ec] = std::from_chars(v.data(), v.data() + v.size(), neg);
      if (ec != std::errc{} || p != v.data() + v.size() || mult != 1 || neg < static_cast<long long>(std::numeric_limits<T>::min())) return false;
      out = static_cast<T>(neg);
      return true;
    }
  }
  std::uint64_t n = 0;
  auto [p, ec] = std::from_chars(v.data(), v.data() + v.size(), n);
  if (ec != std::errc{} || p != v.data() + v.size()) return false;
  if (mult > 1 && n > std::numeric_limits<std::uint64_t>::max() / mult) return false;
  n *= mult;
  if (n > static_cast<std::uint64_t>(std::numeric_limits<T>::max())) return false;
  out = static_cast<T>(n);
  return true;
}
bool parse_bool(const std::string& v, bool& out) {
  if (v == "true" || v == "1" || v == "yes" || v == "on") return out = true, true;
  if (v == "false" || v == "0" || v == "no" || v == "off") return out = false, true;
  return false;
}

struct Field {
  Config::KeyInfo info;
  std::function<bool(Config&, const std::string&)> set;
  std::function<std::string(const Config&)> get;
};

template <class T>
Field num(const char* n, T Config::*m, bool dyn, const char* d) {
  return {{n, d, dyn},
          [m](Config& c, const std::string& v) { return parse_num(v, c.*m); },
          [m](const Config& c) { return std::to_string(c.*m); }};
}
Field str(const char* n, std::string Config::*m, bool dyn, const char* d) {
  return {{n, d, dyn}, [m](Config& c, const std::string& v) { return c.*m = v, true; },
          [m](const Config& c) { return c.*m; }};
}
Field boolean(const char* n, bool Config::*m, bool dyn, const char* d) {
  return {{n, d, dyn}, [m](Config& c, const std::string& v) { return parse_bool(v, c.*m); },
          [m](const Config& c) { return std::string(c.*m ? "true" : "false"); }};
}

std::vector<Field> surface_fields();

const std::vector<Field>& fields() {
  static const std::vector<Field> f = [] {
  std::vector<Field> f = {
      str("node_id", &Config::node_id, false, "unique node name"),
      str("region", &Config::region, false, "region / site name of this node (geo replication, federation)"),
      str("data_dir", &Config::data_dir, false, "root directory for logs and metadata"),
      str("backup_dir", &Config::backup_dir, true, "directory that backups of the running node are written to (rstratix backup start); empty = off"),
      num("backup_max_mb_per_s", &Config::backup_max_mb_per_s, true, "how fast a running node copies its files into a backup, MB/s; 0 = no limit"),
      str("encryption_key_file", &Config::encryption_key_file, false, "encrypt stored data: file with the master keys, 64 hexadecimal digits per line, the first for new files (chmod 600); read again by config reload; empty = off"),
      boolean("encryption_new_files", &Config::encryption_new_files, false, "encrypt new files; false: the keys of encryption_key_file only read older ones (to turn encryption off)"),
      boolean("encryption_rewrite", &Config::encryption_rewrite, true, "write closed segments again that are not encrypted with the current key (after turning encryption on or off, or a new key)"),
      str("storage_compression", &Config::storage_compression, true, "off | lz4: compress closed segments of streams that do not set `compression` themselves"),
      num("storage_rewrite_mb_per_s", &Config::storage_rewrite_mb_per_s, true, "how fast closed segments are read to compress or encrypt them, MB/s; 0 = no limit"),
      str("tier_dir", &Config::tier_dir, false, "directory on a second, larger volume for old stream segments (tiered storage), or s3://bucket/prefix; empty = none"),
      str("tier_s3_endpoint", &Config::tier_s3_endpoint, false, "https://host[:port] of the S3-compatible store of tier_dir; empty = Amazon S3 in tier_s3_region"),
      str("tier_s3_region", &Config::tier_s3_region, false, "region of the object store"),
      str("tier_s3_credentials_file", &Config::tier_s3_credentials_file, false, "file with aws_access_key_id = ... and aws_secret_access_key = ...; empty = the AWS_* environment"),
      str("tier_s3_ca_file", &Config::tier_s3_ca_file, false, "CA bundle for the object store; empty = the system's"),
      num("tier_cache_bytes", &Config::tier_cache_bytes, false, "memory for blocks read from the object store"),
      str("tcp_host", &Config::tcp_host, false, "binary protocol listen address"),
      num("tcp_port", &Config::tcp_port, false, "binary protocol port"),
      num("quic_port", &Config::quic_port, false, "UDP port serving the binary protocol over QUIC on tcp_host (0 = off; needs tls_cert and OpenSSL 3.5)"),
      num("udp_port", &Config::udp_port, false, "UDP port for publish-only datagrams on tcp_host, not encrypted (0 = off)"),
      num("kafka_port", &Config::kafka_port, false, "TCP port for Kafka clients on tcp_host, TLS like the broker listener (0 = off)"),
      str("kafka_advertised", &Config::kafka_advertised, false, "address given to Kafka clients: host:port, in a cluster 1=host:port,2=... (empty = automatic)"),
      num("kafka_auto_create_partitions", &Config::kafka_auto_create_partitions, false, "partitions of topics created on first use by Kafka clients (0 = do not create)"),
      num("kafka_topic_replicas", &Config::kafka_topic_replicas, false, "in a cluster: copies of a topic whose creator names no replication factor, and of topics created by their first use (0 = one on every node)"),
      num("kafka_topic_leaders", &Config::kafka_topic_leaders, false, "in a cluster: nodes that share the partitions of a topic created by Kafka clients, at most its partitions (1 = one leads them all)"),
      num("kafka_max_txn_bytes", &Config::kafka_max_txn_bytes, false, "largest open Kafka transaction, held in memory until its commit"),
      boolean("tcp_enabled", &Config::tcp_enabled, false, "enable binary protocol listener"),
      str("http_host", &Config::http_host, false, "HTTP/WebSocket listen address"),
      num("http_port", &Config::http_port, false, "HTTP/WebSocket port"),
      boolean("http_enabled", &Config::http_enabled, false, "enable HTTP management/WebSocket listener"),
      num("listen_backlog", &Config::listen_backlog, false, "accept backlog"),
      boolean("tcp_nodelay", &Config::tcp_nodelay, true, "disable Nagle on client sockets"),
      num("socket_send_buffer", &Config::socket_send_buffer, true, "SO_SNDBUF bytes (0 = OS default)"),
      num("socket_recv_buffer", &Config::socket_recv_buffer, true, "SO_RCVBUF bytes (0 = OS default)"),
      num("read_buffer_bytes", &Config::read_buffer_bytes, true, "initial per-connection read buffer"),
      num("io_threads", &Config::io_threads, false, "I/O threads (0 = automatic: min(cores, 4), cores / 4 above 16; 2..8)"),
      num("io_threads_min", &Config::io_threads_min, false, "I/O threads kept awake at low load; the others are parked until needed (0 = never park)"),
      str("cpu_affinity", &Config::cpu_affinity, false, "pin I/O threads to CPUs, e.g. 0-7"),
      num("exec_blocking_threads", &Config::exec_blocking_threads, false, "threads for blocking work: disk scans, log search, webhooks, forwarding (0 = auto)"),
      num("exec_compute_threads", &Config::exec_compute_threads, false, "threads for CPU-heavy work: numeric kernels (0 = auto)"),
      num("exec_queue_limit", &Config::exec_queue_limit, true, "queued items per execution pool before new work is refused (0 = unlimited)"),
      str("exec_routes", &Config::exec_routes, true, "workload routing overrides, e.g. log_query=inline,aggregate=blocking (see `rstratix exec`)"),
      num("sync_threads", &Config::sync_threads, false, "group-commit fdatasync threads for fsync=always/interval (0 = auto)"),
      str("compute_engine", &Config::compute_engine, true, "numeric kernels: auto|cpp|fortran (auto = fastest measured per kernel)"),
      str("crc32c_impl", &Config::crc32c_impl, true, "CRC32C kernel: auto|sw|hw1|hw3|asm3 (auto = fastest measured)"),
      num("tick_interval_ms", &Config::tick_interval_ms, false, "scheduler tick for delays/redelivery"),
      boolean("resources_auto_scaling", &Config::resources_auto_scaling, true, "automatic resource management: pools, admission gates, background work"),
      num("max_cores", &Config::max_cores, true, "CPU cores this node may use (auto = detected cores / cgroup quota)"),
      num("max_memory", &Config::max_memory, true, "memory budget, e.g. 4GB (auto = RAM or cgroup limit minus memory_reserve_pct)"),
      num("max_connections", &Config::max_connections, true, "node-wide client connections (auto = what file descriptors and memory allow; unlimited = no cap)"),
      num("max_workers", &Config::max_workers, true, "queue consumers on this node (auto = no fixed cap, protected by memory pressure)"),
      num("max_tasks", &Config::max_tasks, true, "messages held by queues on this node (auto = no fixed cap, protected by memory/disk pressure)"),
      num("resource_interval_ms", &Config::resource_interval_ms, true, "resource manager control-loop period"),
      num("scaling_cooldown_ms", &Config::scaling_cooldown_ms, true, "minimum time between scaling or protection changes"),
      num("scaling_hysteresis_pct", &Config::scaling_hysteresis_pct, true, "a pressure level clears only this many points below its threshold"),
      num("memory_reserve_pct", &Config::memory_reserve_pct, true, "share of RAM the automatic memory budget leaves to the OS"),
      num("memory_high_pct", &Config::memory_high_pct, true, "memory pressure: elevated at this % of the memory budget"),
      num("memory_critical_pct", &Config::memory_critical_pct, true, "memory pressure: critical at this % of the memory budget"),
      num("host_memory_low_pct", &Config::host_memory_low_pct, true, "host available memory below this %: memory pressure at least elevated (producers slowed)"),
      num("host_memory_critical_own_pct", &Config::host_memory_critical_own_pct, true, "a host short of memory makes pressure critical (publishes refused) only while the broker holds this % of its own budget"),
      num("cpu_high_pct", &Config::cpu_high_pct, true, "CPU pressure: elevated at this % of the core budget"),
      num("cpu_critical_pct", &Config::cpu_critical_pct, true, "CPU pressure: critical at this % of the core budget"),
      num("disk_free_low_pct", &Config::disk_free_low_pct, true, "disk pressure: elevated when free space falls to this %"),
      num("disk_free_critical_pct", &Config::disk_free_critical_pct, true, "disk pressure: critical when free space falls to this %"),
      num("fd_high_pct", &Config::fd_high_pct, true, "descriptor pressure: elevated at this % of RLIMIT_NOFILE"),
      num("fd_critical_pct", &Config::fd_critical_pct, true, "descriptor pressure: critical at this % of RLIMIT_NOFILE"),
      num("connections_high_pct", &Config::connections_high_pct, true, "connection pressure: elevated at this % of the effective limit"),
      str("overload_policy", &Config::overload_policy, true, "backpressure (delay producers, refuse when critical) | reject (refuse only when critical)"),
      num("backpressure_delay_ms", &Config::backpressure_delay_ms, true, "pause per publish while pressure is elevated"),
      num("backpressure_max_delay_ms", &Config::backpressure_max_delay_ms, true, "under critical pressure the pause per publish doubles every interval up to this; it halves once pressure is over"),
      num("disk_latency_high_ms", &Config::disk_latency_high_ms, true, "disk latency pressure: elevated when durable writes take this long (p90, smoothed; 0 = off)"),
      num("disk_latency_critical_ms", &Config::disk_latency_critical_ms, true, "disk latency pressure: critical when durable writes take this long"),
      num("replica_lag_high", &Config::replica_lag_high, true, "replica lag pressure: elevated when a live follower is this many Raft entries behind (0 = off)"),
      num("replica_lag_critical", &Config::replica_lag_critical, true, "replica lag pressure: critical when a live follower is this many Raft entries behind"),
      num("consumers_min", &Config::consumers_min, true, "lower bound for consumer-scaling recommendations"),
      num("consumers_max", &Config::consumers_max, true, "upper bound for consumer-scaling recommendations (0 = partitions / no bound)"),
      num("max_payload", &Config::max_payload, true, "max message payload bytes (0 = unlimited)"),
      num("max_pending_bytes", &Config::max_pending_bytes, true, "per-connection outbound buffer (0 = unlimited)"),
      num("zero_copy_min_bytes", &Config::zero_copy_min_bytes, true, "payloads this large are read in place and shared with subscribers/workers, not copied (0 = always copy)"),
      str("slow_consumer_policy", &Config::slow_consumer_policy, true, "disconnect | drop when max_pending_bytes is hit"),
      boolean("cache_enabled", &Config::cache_enabled, false, "serve the cache: Redis protocol on the broker port and /api/v1/cache"),
      num("cache_max_memory", &Config::cache_max_memory, true, "cache memory limit, e.g. 2GB (0 = a quarter of max_memory, or of RAM)"),
      str("cache_eviction_policy", &Config::cache_eviction_policy, true, "over cache_max_memory: noeviction (refuse writes) | allkeys-lru | allkeys-lfu | allkeys-random | volatile-lru | volatile-lfu | volatile-random | volatile-ttl"),
      {{"cache_threading", "auto (one event loop, more while it is busy) | single (one thread, no locks between commands) | multi (cache_io_threads event loops)", false},
       [](Config& c, const std::string& v) {
         if (v != "auto" && v != "single" && v != "multi") return false;
         c.cache_threading = v;
         return true;
       },
       [](const Config& c) { return c.cache_threading; }},
      num("cache_shards", &Config::cache_shards, false, "cache shards, each with its own table and, unless cache_threading is single, its own lock (0 = 8 per core, at least 64; single: 16)"),
      num("cache_io_threads", &Config::cache_io_threads, false, "event loops serving cache (Redis protocol) connections, one thread each: the number with cache_threading=multi, the most with auto (0 = the node's core budget); started with the first cache connection"),
      num("cache_max_value_bytes", &Config::cache_max_value_bytes, true, "largest cache value (default 512 MiB)"),
      num("cache_eviction_samples", &Config::cache_eviction_samples, true, "keys compared per eviction (more = closer to exact LRU / LFU, slower writes when full)"),
      num("cache_lfu_log_factor", &Config::cache_lfu_log_factor, true, "LFU counter growth: higher = more accesses needed to count as frequent"),
      num("cache_lfu_decay_minutes", &Config::cache_lfu_decay_minutes, true, "LFU counters decrease by one per this many idle minutes"),
      num("cache_compact_max_entries", &Config::cache_compact_max_entries, true, "hashes, lists, sets and sorted sets up to this many elements use the packed encoding"),
      num("cache_compact_max_value_bytes", &Config::cache_compact_max_value_bytes, true, "...and only while every element is at most this many bytes"),
      num("cache_expiry_interval_ms", &Config::cache_expiry_interval_ms, true, "how often expired cache keys are removed without being accessed"),
      num("cache_snapshot_interval_s", &Config::cache_snapshot_interval_s, true, "seconds between snapshots of the cache to data_dir, from which a restarted node fills it (0 = off); later changes are lost in a crash"),
      boolean("cache_snapshot_on_shutdown", &Config::cache_snapshot_on_shutdown, true, "write a snapshot of the cache when the node stops cleanly (a large cache makes the stop take longer)"),
      boolean("cache_snapshot_load", &Config::cache_snapshot_load, false, "fill the cache from its snapshot at start, if there is one (false = start empty)"),
      num("cache_snapshot_max_mb_per_s", &Config::cache_snapshot_max_mb_per_s, true, "how fast a snapshot of the cache is written while the node runs, MB/s; 0 = no limit"),
      num("subscriber_backpressure_ms", &Config::subscriber_backpressure_ms, true, "publishers wait up to this long for a subscriber over half of max_pending_bytes to drain before reading on (0 = off: slow subscribers never slow publishers)"),
      num("publish_rate", &Config::publish_rate, true, "per-connection msgs/sec (0 = unlimited)"),
      num("publish_burst", &Config::publish_burst, true, "rate limiter burst (0 = publish_rate)"),
      num("max_streams", &Config::max_streams, true, "0 = unlimited"),
      num("max_queues", &Config::max_queues, true, "0 = unlimited"),
      num("max_exchanges", &Config::max_exchanges, true, "0 = unlimited"),
      num("max_subscriptions", &Config::max_subscriptions, true, "per connection, 0 = unlimited"),
      num("segment_bytes", &Config::segment_bytes, true, "default log segment size for new streams/queues"),
      num("index_interval_bytes", &Config::index_interval_bytes, true, "sparse index density"),
      num("max_record_bytes", &Config::max_record_bytes, true, "max stored record (0 = unlimited)"),
      num("read_chunk_bytes", &Config::read_chunk_bytes, true, "storage read-ahead chunk"),
      num("fsync_write_ahead_bytes", &Config::fsync_write_ahead_bytes, true, "fsync=always: zeros written this far ahead of appends for faster fdatasync (0 = off)"),
      {{"fsync", "always | interval | never", true},
       [](Config& c, const std::string& v) {
         if (v == "always") c.fsync = FsyncPolicy::always;
         else if (v == "interval") c.fsync = FsyncPolicy::interval;
         else if (v == "never") c.fsync = FsyncPolicy::never;
         else return false;
         return true;
       },
       [](const Config& c) {
         return std::string(c.fsync == FsyncPolicy::always ? "always" : c.fsync == FsyncPolicy::interval ? "interval" : "never");
       }},
      num("fsync_interval_ms", &Config::fsync_interval_ms, true, "fsync period with fsync=interval"),
      num("retention_check_ms", &Config::retention_check_ms, true, "retention enforcement period"),
      str("auth_file", &Config::auth_file, false, "users/roles file; empty disables auth"),
      str("auth_provider", &Config::auth_provider, false, "registered AuthProvider name"),
      str("tls_cert", &Config::tls_cert, false, "PEM certificate chain for TLS"),
      str("tls_key", &Config::tls_key, false, "PEM private key"),
      str("tls_ca", &Config::tls_ca, false, "CA bundle for verifying client certs (mTLS)"),
      boolean("tls_verify_client", &Config::tls_verify_client, false, "require client certificates (mTLS)"),
      str("plugin_dir", &Config::plugin_dir, false, "directory of plugin shared objects"),
      str("log_level", &Config::log_level, true, "trace|debug|info|warn|error|off"),
      boolean("audit_log", &Config::audit_log, true, "emit AUDIT lines for security events"),
      str("log_dir", &Config::log_dir, false, "structured log directory (default <data_dir>/logs)"),
      num("log_file_max_bytes", &Config::log_file_max_bytes, true, "rotate log files at this size"),
      num("log_max_files", &Config::log_max_files, true, "rotated log files kept (0 = unlimited)"),
      num("log_retention_ms", &Config::log_retention_ms, true, "delete log files and records older than this, checked continuously (default 3 h = 10800000; 0 = never)"),
      num("log_ring_capacity", &Config::log_ring_capacity, true, "records kept in memory for fast queries / live tail"),
      boolean("log_stderr", &Config::log_stderr, true, "also write logs to stderr"),
      boolean("log_json", &Config::log_json, true, "stderr format: JSON lines instead of text"),
      boolean("alerts_enabled", &Config::alerts_enabled, false, "run the alert engine (rule evaluation, notifications)"),
      boolean("pipelines_enabled", &Config::pipelines_enabled, false, "run the stream-processing pipeline worker"),
      boolean("log_files", &Config::log_files, true, "write the structured log store under log_dir (false: stderr/journald only)"),
      str("dashboard_file", &Config::dashboard_file, true, "serve the dashboard from this HTML file instead of the built-in page"),
      num("session_ttl_ms", &Config::session_ttl_ms, true, "dashboard sign-in sessions end this long after sign-in (default 24 h = 86400000)"),
      num("session_idle_ms", &Config::session_idle_ms, true, "dashboard sign-in sessions end after this long without a request (default 2 h = 7200000; 0 = no idle limit)"),
      num("session_max", &Config::session_max, true, "dashboard sign-in sessions kept per node; the least recently used ends first (0 = unlimited)"),
      boolean("session_cookie_secure", &Config::session_cookie_secure, true, "mark the session cookie Secure also on plain-HTTP listeners (set when a TLS proxy is in front)"),
      {{"unknown_tenant", "a login whose tenant is not registered on this node: refuse | label (not confined, limited by its roles only) | auto (refuse on a cluster member and where tenants are or were in use)", false},
       [](Config& c, const std::string& v) {
         if (v != "auto" && v != "refuse" && v != "label") return false;
         c.unknown_tenant = v;
         return true;
       },
       [](const Config& c) { return c.unknown_tenant; }},
      boolean("auth_required", &Config::auth_required, false, "require credentials even without auth_file (token-only security)"),
      boolean("bootstrap_token", &Config::bootstrap_token, false, "create a one-time super_admin token file when auth is required and none exists"),
      num("auth_history_size", &Config::auth_history_size, true, "authentication events kept in memory"),
      num("metrics_interval_ms", &Config::metrics_interval_ms, true, "metrics sampling period"),
      num("metrics_history", &Config::metrics_history, true, "metric samples kept for charts"),
      num("alert_interval_ms", &Config::alert_interval_ms, true, "alert rule evaluation period"),
      num("idle_connection_ms", &Config::idle_connection_ms, true, "connections without traffic this long count as idle"),
      boolean("crash_dumps", &Config::crash_dumps, false, "write a backtrace to <data_dir>/crash on fatal signals"),
      str("disabled_services", &Config::disabled_services, false, "comma list of services not started at boot"),
      str("cluster_name", &Config::cluster_name, false, "cluster identifier (token cluster scope)"),
      str("cluster_secret", &Config::cluster_secret, false, "shared secret for node-to-node HMAC; empty = standalone"),
      str("cluster_seeds", &Config::cluster_seeds, true, "comma list of peer URLs, e.g. http://node-2:7480"),
      str("advertise_url", &Config::advertise_url, false, "URL peers use to reach this node"),
      num("heartbeat_interval_ms", &Config::heartbeat_interval_ms, true, "cluster heartbeat period"),
      num("suspect_after_ms", &Config::suspect_after_ms, true, "mark a node suspect after this long without heartbeat"),
      num("dead_after_ms", &Config::dead_after_ms, true, "mark a node dead after this long without heartbeat"),
      num("cluster_rpc_timeout_ms", &Config::cluster_rpc_timeout_ms, true, "timeout for node-to-node calls"),
      str("cluster_tls_ca", &Config::cluster_tls_ca, false, "CA bundle for https peer URLs"),
      num("replication_id", &Config::replication_id, false, "this node's Raft id (1..); 0 = replication off"),
      str("replication_host", &Config::replication_host, false, "Raft listener address (default tcp_host)"),
      num("replication_port", &Config::replication_port, false, "Raft listener port"),
      str("replication_peers", &Config::replication_peers, false, "every replica's Raft address: 1=host:7490,2=host:7490,..."),
      str("replication_clients", &Config::replication_clients, false, "every replica's client address for leader redirects: 1=host:7420,..."),
      boolean("replication_join", &Config::replication_join, false, "this node joins a running cluster: it waits for `rsxctl replicas add` (matters at its first start only)"),
      boolean("replication_spare", &Config::replication_spare, false, "this fresh node offers to take the place of a dead replica (implies replication_join)"),
      num("replication_replace_after_ms", &Config::replication_replace_after_ms, false, "a replica that is down for so long is replaced by a spare node, if there is one; 0 = only by command"),
      num("replication_tick_ms", &Config::replication_tick_ms, false, "Raft heartbeat period"),
      boolean("replication_balance_leaders", &Config::replication_balance_leaders, false, "move the leaderships of queues and streams until every node leads about as many; a move interrupts the consumers attached to that leader (rsxctl replicas rebalance does it once)"),
      str("replication_zone", &Config::replication_zone, false, "where this node is (rack, building, availability zone): queues and streams with fewer replicas than nodes spread their copies over the zones"),
      num("replication_election_ticks", &Config::replication_election_ticks, false, "election timeout in ticks"),
      boolean("replication_fsync", &Config::replication_fsync, false, "fdatasync the Raft log before acknowledging writes"),
      boolean("replication_write_once", &Config::replication_write_once, false, "write large payloads once per node instead of also into the Raft log"),
      str("replication_tls_cert", &Config::replication_tls_cert, false, "this node's certificate for Raft TLS (PEM chain)"),
      str("replication_tls_key", &Config::replication_tls_key, false, "private key for replication_tls_cert"),
      str("replication_tls_ca", &Config::replication_tls_ca, false, "cluster CA that signs every node's certificate"),
      num("replication_snapshot_every", &Config::replication_snapshot_every, false, "Raft entries between snapshots; lagging replicas behind the compacted log resynchronise in chunks"),
      str("replication_tls_cn_prefix", &Config::replication_tls_cn_prefix, false, "require CN <prefix><replication_id> on node certificates, e.g. rstratix-node-"),
      boolean("allow_unauthenticated_exposure", &Config::allow_unauthenticated_exposure, false,
              "permit auth=none/optional on listeners bound to non-loopback addresses without an allowlist"),
      boolean("task_enabled", &Config::task_enabled, false, "run a dedicated task-distribution listener (task_host/task_port)"),
      num("auth_lockout_failures", &Config::auth_lockout_failures, true, "lock a user after this many failed passwords (0 = never)"),
      num("auth_lockout_ms", &Config::auth_lockout_ms, true, "how long a locked user stays locked"),
      num("password_memory_kib", &Config::password_memory_kib, true, "Argon2id memory cost for new password hashes"),
      num("password_iterations", &Config::password_iterations, true, "Argon2id time cost for new password hashes"),
      num("auth_scram_iterations", &Config::auth_scram_iterations, false, "SCRAM-SHA-256/512 logins for Kafka clients: rounds of the stored verifiers, 4096 or more (0 = off)"),
      str("oidc_issuer", &Config::oidc_issuer, false, "accept JWT access tokens of this OpenID Connect issuer (its URL, exactly as in the tokens; empty = off)"),
      str("oidc_audience", &Config::oidc_audience, false, "audiences that stand for this server: comma list, a token must have one of them"),
      str("oidc_algorithms", &Config::oidc_algorithms, false, "accepted signature algorithms: RS256, ES256 or both"),
      str("oidc_jwks_file", &Config::oidc_jwks_file, false, "read the issuer's public keys from this JWKS file instead of from the issuer"),
      str("oidc_ca", &Config::oidc_ca, false, "CA bundle for the https connection to the issuer (empty = system)"),
      str("oidc_name_claim", &Config::oidc_name_claim, false, "claim with the user's name; choose one that users cannot change themselves"),
      str("oidc_roles_claim", &Config::oidc_roles_claim, false, "claim with the roles: an array or words in one string; a path such as realm_access.roles is possible"),
      str("oidc_tenant_claim", &Config::oidc_tenant_claim, false, "claim with the tenant; tokens without it are refused (empty = no tenants from tokens)"),
      boolean("oidc_tenant_optional", &Config::oidc_tenant_optional, false, "accept tokens without oidc_tenant_claim: these users belong to no tenant and are not confined"),
      str("oidc_role_map", &Config::oidc_role_map, false, "claim value=role,...: only these values give roles (empty = the values are role names)"),
      str("oidc_default_role", &Config::oidc_default_role, false, "role of a token that gives none (empty = refused)"),
      num("oidc_clock_skew_ms", &Config::oidc_clock_skew_ms, false, "tolerated difference between the issuer's clock and ours, at most 5 minutes"),
      num("oidc_refresh_ms", &Config::oidc_refresh_ms, false, "how often the issuer's keys are read again"),
      num("oidc_cache_ms", &Config::oidc_cache_ms, false, "how long the keys stay in use while the issuer does not answer"),
      num("oidc_kid_refresh_ms", &Config::oidc_kid_refresh_ms, false, "a token with an unknown key id has the keys read early, at most once per this time"),
      str("trace_endpoint", &Config::trace_endpoint, false, "OTLP/HTTP collector for trace spans, e.g. http://127.0.0.1:4318/v1/traces (empty = off)"),
      str("trace_headers", &Config::trace_headers, false, "extra request headers for the trace collector: name=value,name=value"),
      str("trace_ca", &Config::trace_ca, false, "CA bundle for an https trace collector (empty = system)"),
      num("trace_sample_per_million", &Config::trace_sample_per_million, false, "of a million requests without a trace context, how many start a trace"),
      str("profile", &Config::profile, false, "deployment profile applied first: standalone|cluster|production|management|custom"),
      str("enabled_services", &Config::enabled_services, false, "comma list of services to start (empty = all)"),
  };
  auto extra = surface_fields();
  f.insert(f.end(), extra.begin(), extra.end());
  return f;
  }();
  return f;
}

std::vector<Field> surface_fields() {
  std::vector<Field> f;
  auto listener_names = http_surfaces();
  listener_names.push_back("task");
  listener_names.push_back("broker");
  for (auto& sname : listener_names) {
    std::string n = sname;
    f.push_back({{n + "_enabled", "enable the " + n + " surface", false},
                 [n](Config& c, const std::string& v) {
                   if (!parse_bool(v, c.listeners[n].enabled)) return false;
                   if (n == "dashboard") c.dashboard_enabled = c.listeners[n].enabled;  // one key for both
                   return true;
                 },
                 [n](const Config& c) { auto it = c.listeners.find(n); return std::string(it == c.listeners.end() || it->second.enabled ? "true" : "false"); }});
    f.push_back({{n + "_host", "bind address for " + n + " (empty = inherit)", false},
                 [n](Config& c, const std::string& v) { return c.listeners[n].host = v, true; },
                 [n](const Config& c) { auto it = c.listeners.find(n); return it == c.listeners.end() ? std::string() : it->second.host; }});
    f.push_back({{n + "_port", "port for " + n + " (0 = inherit / shared)", false},
                 [n](Config& c, const std::string& v) { return parse_num(v, c.listeners[n].port); },
                 [n](const Config& c) { auto it = c.listeners.find(n); return std::to_string(it == c.listeners.end() ? 0 : it->second.port); }});
    f.push_back({{n + "_allow", "comma list of IPs/CIDRs allowed to connect to " + n, true},
                 [n](Config& c, const std::string& v) { return c.listeners[n].allow = v, true; },
                 [n](const Config& c) { auto it = c.listeners.find(n); return it == c.listeners.end() ? std::string() : it->second.allow; }});
    f.push_back({{n + "_tls", "use TLS on the " + n + " listener when a certificate is configured", false},
                 [n](Config& c, const std::string& v) { return parse_bool(v, c.listeners[n].tls); },
                 [n](const Config& c) { auto it = c.listeners.find(n); return std::string(it == c.listeners.end() || it->second.tls ? "true" : "false"); }});
  }
  for (auto& sname : auth_surfaces()) {
    std::string n = sname;
    f.push_back({{"auth_" + n, "authentication for " + n + ": inherit|required|optional|none", true},
                 [n](Config& c, const std::string& v) {
                   if (v != "inherit" && v != "required" && v != "optional" && v != "none") return false;
                   return c.auth_modes[n] = v, true;
                 },
                 [n](const Config& c) {
                   auto it = c.auth_modes.find(n);
                   return it == c.auth_modes.end() ? std::string("inherit") : it->second;
                 }});
    f.push_back({{"auth_methods_" + n, "allowed methods for " + n + ": token,password,mtls (empty = all)", true},
                 [n](Config& c, const std::string& v) {
                   for (auto& m : split(v, ','))
                     if (auto t = trim(m); !t.empty() && t != "token" && t != "password" && t != "mtls") return false;
                   return c.auth_methods[n] = v, true;
                 },
                 [n](const Config& c) {
                   auto it = c.auth_methods.find(n);
                   return it == c.auth_methods.end() ? std::string() : it->second;
                 }});
  }
  return f;
}

// Dotted names mirror the structured (YAML-style) layout of the resource settings.
const std::map<std::string, std::string>& aliases() {
  static const std::map<std::string, std::string> a = {
      {"resources.auto_scaling", "resources_auto_scaling"},
      {"scaling.enabled", "resources_auto_scaling"},
      {"distribution.auto_scale", "resources_auto_scaling"},
      {"resources.distribution.auto_scale", "resources_auto_scaling"},
      {"resources.cpu.max_cores", "max_cores"},
      {"cpu.max_cores", "max_cores"},
      {"resources.memory.max_memory", "max_memory"},
      {"memory.max_memory", "max_memory"},
      {"resources.concurrency.max_connections", "max_connections"},
      {"concurrency.max_connections", "max_connections"},
      {"resources.networking.max_connections_per_node", "max_connections"},
      {"networking.max_connections_per_node", "max_connections"},
      {"resources.concurrency.max_workers", "max_workers"},
      {"concurrency.max_workers", "max_workers"},
      {"resources.concurrency.max_tasks", "max_tasks"},
      {"concurrency.max_tasks", "max_tasks"},
  };
  return a;
}

const Field* find(const std::string& key) {
  auto k = key;
  if (auto it = aliases().find(k); it != aliases().end()) k = it->second;
  for (auto& f : fields())
    if (f.info.name == k) return &f;
  return nullptr;
}

}  // namespace

std::string Config::canonical_key(const std::string& key) {
  auto it = aliases().find(key);
  return it == aliases().end() ? key : it->second;
}

bool Config::set(const std::string& key, const std::string& v) {
  auto f = find(key);
  return f && f->set(*this, v);
}

std::optional<std::string> Config::get(const std::string& key) const {
  auto f = find(key);
  if (!f) return std::nullopt;
  return f->get(*this);
}

bool Config::is_dynamic(const std::string& key) {
  auto f = find(key);
  return f && f->info.dynamic;
}

const std::vector<Config::KeyInfo>& Config::keys() {
  static const std::vector<KeyInfo> k = [] {
    std::vector<KeyInfo> v;
    for (auto& f : fields()) v.push_back(f.info);
    return v;
  }();
  return k;
}

std::map<std::string, std::string> Config::dump() const {
  std::map<std::string, std::string> m;
  for (auto& f : fields()) m[f.info.name] = f.get(*this);
  m.erase("tls_key");
  if (!cluster_secret.empty()) m["cluster_secret"] = "********";
  if (!trace_headers.empty()) m["trace_headers"] = "********";
  return m;
}

std::vector<int> parse_cpu_list(const std::string& s) {
  std::vector<int> out;
  for (auto& part : split(s, ',')) {
    auto p = trim(part);
    if (p.empty()) continue;
    auto dash = p.find('-');
    int a = 0, b = 0;
    if (dash == std::string::npos) {
      if (parse_num(p, a)) out.push_back(a);
    } else if (parse_num(p.substr(0, dash), a) && parse_num(p.substr(dash + 1), b)) {
      for (int i = a; i <= b; ++i) out.push_back(i);
    }
  }
  return out;
}

std::optional<std::string> Config::load(Config& out, int argc, const char* const* argv) {
  std::vector<std::pair<std::string, std::string>> flags;
  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    if (!a.starts_with("--")) return "unexpected argument: " + a;
    auto eq = a.find('=');
    if (eq == std::string::npos) return "flags must be --key=value: " + a;
    auto k = a.substr(2, eq - 2);
    std::replace(k.begin(), k.end(), '-', '_');
    flags.emplace_back(k, a.substr(eq + 1));
  }
  // A profile (flag, env or config-file key) provides starting values; everything else overrides it.
  std::string profile;
  for (auto& [k, v] : flags)
    if (k == "profile") profile = v;
  if (auto* e = std::getenv("RSTRATIX_PROFILE"); e && profile.empty()) profile = e;
  if (profile.empty())
    for (auto& [k, v] : flags)
      if (k == "config") {
        std::ifstream pin(v);
        for (std::string line; std::getline(pin, line);) {
          auto t = trim(line);
          if (t.starts_with("profile")) {
            auto eq = t.find('=');
            if (eq != std::string::npos && trim(t.substr(0, eq)) == "profile") profile = trim(t.substr(eq + 1));
          }
        }
      }
  if (!profile.empty() && !apply_profile(out, profile)) return "unknown profile '" + profile + "' (standalone|cluster|production|management|custom)";
  auto read_file = [&](const std::string& v) -> std::optional<std::string> {
    std::ifstream in(v);
    if (!in) return "cannot open config file " + v;
    std::string line;
    int n = 0;
    while (std::getline(in, line)) {
      ++n;
      line = trim(line);
      if (line.empty() || line[0] == '#') continue;
      auto eq = line.find('=');
      if (eq == std::string::npos) return std::format("{}:{}: expected key = value", v, n);
      auto key = trim(line.substr(0, eq)), val = trim(line.substr(eq + 1));
      if (key == "profile") continue;  // applied first
      if (!out.set(key, val)) return std::format("{}:{}: invalid setting {}", v, n, key);
    }
    return std::nullopt;
  };
  for (auto& [k, v] : flags) {
    if (k == "config_dir") out.config_dir = v;
    if (k != "config") continue;
    out.config_file = v;
    if (out.config_dir.empty()) {  // <dir of config>/conf.d is picked up automatically
      auto d = std::filesystem::path(v).parent_path() / "conf.d";
      if (std::filesystem::is_directory(d)) out.config_dir = d.string();
    }
    if (auto e = read_file(v)) return e;
  }
  // drop-ins: <config_dir>/*.conf in name order (packages / components add files here)
  if (!out.config_dir.empty()) {
    std::vector<std::string> drop;
    std::error_code ec;
    for (auto& e : std::filesystem::directory_iterator(out.config_dir, ec))
      if (e.path().extension() == ".conf") drop.push_back(e.path().string());
    std::sort(drop.begin(), drop.end());
    for (auto& f : drop)
      if (auto e = read_file(f)) return e;
  }
  for (char** e = environ; e && *e; ++e) {
    std::string kv = *e;
    if (!kv.starts_with("RSTRATIX_")) continue;
    auto eq = kv.find('=');
    auto key = kv.substr(9, eq - 9);
    std::transform(key.begin(), key.end(), key.begin(), [](unsigned char c) { return std::tolower(c); });
    if (!find(key)) continue;  // ignore unrelated RSTRATIX_* variables
    if (!out.set(key, kv.substr(eq + 1))) return "invalid environment setting " + kv.substr(0, eq);
  }
  for (auto& [k, v] : flags) {
    if (k == "config" || k == "config_dir" || k == "profile") continue;
    if (!out.set(k, v)) return "invalid flag --" + k;
  }
  return std::nullopt;
}

}  // namespace rstratix
