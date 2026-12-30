#include <random>
#include <cstdio>
#include "rstratix/storage/object_store.hpp"
#include "rstratix/storage/survey.hpp"
#include "rstratix/node/resources.hpp"
#include "rstratix/compute/engine.hpp"
#include "rstratix/common/crc32c.hpp"
#include "rstratix/common/exec.hpp"
#include "rstratix/storage/sync.hpp"
#include "rstratix/node/runtime.hpp"

#include <dlfcn.h>
#include <execinfo.h>
#include <malloc.h>
#include <sys/file.h>
#include <sys/syscall.h>
#include <sys/resource.h>
#include <fcntl.h>
#include <signal.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cstring>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <set>

#include "rstratix/common/clock.hpp"
#include "rstratix/common/metrics.hpp"
#include "rstratix/common/durable_file.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/ops/sysinfo.hpp"
#include "rstratix/ops/backup.hpp"
#include "rstratix/ops/trace.hpp"
#include "rstratix/plugin.hpp"

namespace rstratix::node {
namespace {
auto& m_tls_expiry = metrics::Registry::global().gauge("rstratix_tls_certificate_expiry_seconds", "", "End of the listeners' certificate, in seconds since 1970 (0 = no TLS)");
// Resident set size from /proc/self/statm (one small read; no allocator walk).
std::uint64_t current_rss_bytes() {
  std::FILE* f = std::fopen("/proc/self/statm", "r");
  if (!f) return 0;
  unsigned long size = 0, resident = 0;
  int n = std::fscanf(f, "%lu %lu", &size, &resident);
  std::fclose(f);
  return n == 2 ? static_cast<std::uint64_t>(resident) * static_cast<std::uint64_t>(::sysconf(_SC_PAGESIZE)) : 0;
}
}  // namespace


namespace fs = std::filesystem;

namespace {

// Rejects every non-token credential: used when auth is required without a users file.
class DenyAuth final : public auth::AuthProvider {
 public:
  Result<auth::Principal> authenticate(const auth::Credentials&) override {
    return err(Errc::unauthenticated, "credentials required (use an access token)");
  }
  bool required() const override { return true; }
};

// Neither auth_required nor a users file: whoever comes may do everything, unless a surface has
// a policy of its own. Then only valid tokens and accounts (which are looked at before this) count
// on that surface, and on the open ones a caller gets what an anonymous one gets there, no more:
// the same login may be used for another class of operations.
class OpenAuth final : public auth::AuthProvider {
 public:
  explicit OpenAuth(std::function<std::string(const std::string&)> mode) : mode_(std::move(mode)) {}
  Result<auth::Principal> authenticate(const auth::Credentials& c) override {
    auto none = [&](const std::string& s) { return mode_(s) == "none"; };
    if (std::ranges::all_of(auth_surfaces(), none)) return auth::Principal::allow_all(c.user.empty() ? "anonymous" : c.user);
    static const std::vector<std::string> classes{"broker", "producer", "consumer", "task"};
    if (c.surface == "broker" ? std::ranges::all_of(classes, none) : none(c.surface)) return auth::surface_principal(c.surface);
    return err(Errc::unauthenticated, "invalid credentials");
  }
  bool required() const override {
    return std::ranges::any_of(auth_surfaces(), [&](const std::string& s) { return mode_(s) == "required"; });
  }

 private:
  std::function<std::string(const std::string&)> mode_;
};

// ---- crash handler (async-signal-safe: only open/write/backtrace_symbols_fd/raise)
char g_crash_path[1024];
volatile sig_atomic_t g_crash_installed = 0;

void write_str(int fd, const char* s) {
  auto n = std::strlen(s);
  while (n) {
    auto w = ::write(fd, s, n);
    if (w <= 0) return;
    s += w;
    n -= static_cast<std::size_t>(w);
  }
}

void crash_handler(int sig) {
  int fd = ::open(g_crash_path, O_CREAT | O_WRONLY | O_APPEND | O_CLOEXEC, 0600);
  if (fd >= 0) {
    write_str(fd, "RStratix fatal signal: ");
    write_str(fd, sig == SIGSEGV ? "SIGSEGV" : sig == SIGBUS ? "SIGBUS" : sig == SIGFPE ? "SIGFPE" : sig == SIGILL ? "SIGILL" : "SIGABRT");
    write_str(fd, "\nbacktrace:\n");
    void* frames[64];
    int n = ::backtrace(frames, 64);
    ::backtrace_symbols_fd(frames, n, fd);
    ::close(fd);
  }
  ::signal(sig, SIG_DFL);
  ::raise(sig);
}

}  // namespace

std::vector<std::string>& loaded_plugins() {
  static std::vector<std::string> v;
  return v;
}

// Loads every *.so in plugin_dir once per process (before any resource is opened).
static void load_plugins(const Config& cfg) {
  if (cfg.plugin_dir.empty()) return;
  static std::mutex mu;
  std::lock_guard lk(mu);
  PluginHost host;
  host.node_id = cfg.node_id.c_str();
  host.data_dir = cfg.data_dir.c_str();
  std::error_code ec;
  std::vector<fs::path> files;
  for (auto& e : fs::directory_iterator(cfg.plugin_dir, ec))
    if (e.path().extension() == ".so") files.push_back(e.path());
  if (ec) throw std::runtime_error("plugin_dir " + cfg.plugin_dir + ": " + ec.message());
  std::sort(files.begin(), files.end());
  for (auto& f : files) {
    if (std::find(loaded_plugins().begin(), loaded_plugins().end(), f.string()) != loaded_plugins().end()) continue;
    void* h = ::dlopen(f.c_str(), RTLD_NOW | RTLD_GLOBAL);
    if (!h) throw std::runtime_error(std::format("plugin {}: {}", f.string(), ::dlerror()));
    auto init = reinterpret_cast<rstratix_plugin_init_fn>(::dlsym(h, "rstratix_plugin_init"));
    if (!init) throw std::runtime_error("plugin " + f.string() + ": missing rstratix_plugin_init");
    if (int rc = init(&host); rc != 0) throw std::runtime_error(std::format("plugin {}: init returned {}", f.string(), rc));
    loaded_plugins().push_back(f.string());
    log::emit(log::Level::info, "plugins", "plugin loaded", {{"file", f.filename().string()}});
  }
}

// ================================================================== construction
Runtime::Runtime(Config cfg) : cfg_(std::move(cfg)), node_id_(cfg_.node_id), started_at_(now_ms()) {
  fs::create_directories(cfg_.data_dir);
  lock_data_dir();
  // Runtime changes made through the management API persist as overrides.
  base_cfg_ = cfg_;
  node_meta_ = std::make_unique<storage::MetaStore>(fs::path(cfg_.data_dir) / "meta" / "node");
  std::vector<std::string> override_errors;
  for (auto& [k, v] : node_meta_->load()) {
    auto key = jsonu::str(v, "key");
    if (k == "config" && !cfg_.set(key, jsonu::str(v, "value"))) override_errors.push_back(key);
    else if (k == "config.reset") cfg_.set(key, base_cfg_.get(key).value_or(""));
  }
  apply_logging_config();
  apply_exec_config();
  log::set_thread_service("main");
  for (auto& k : override_errors) log::emit(log::Level::warn, "config", "ignored invalid persisted override", {{"key", k}});
  auto report = cfg_.validate();
  for (auto& w : report.warnings) log::emit(log::Level::warn, "config", w);
  if (!report.ok()) {
    std::string all;
    for (auto& e : report.errors) {
      log::emit(log::Level::error, "config", e);
      all += "\n  - " + e;
    }
    throw std::runtime_error("invalid configuration:" + all);
  }

  // Unclean shutdown detection: the marker exists only while a node is running.
  auto marker = fs::path(cfg_.data_dir) / ".running";
  unclean_ = fs::exists(marker);
  { std::ofstream(marker) << ::getpid() << "\n"; }
  if (unclean_)
    log::emit(log::Level::warn, "recovery", "previous run did not shut down cleanly; storage recovery runs while opening logs",
              {{"data_dir", cfg_.data_dir}});
  if (cfg_.crash_dumps) install_crash_handler();
  for (auto& c : list_crashes(*this))
    log::emit(log::Level::error, "recovery", "crash report from a previous run found",
              {{"file", jsonu::str(c.as_object(), "file")}, {"signal", jsonu::str(c.as_object(), "signal")}});

  register_builtin_strategies();
  register_builtin_processors();
  auth::register_builtin_auth_providers();
  load_plugins(cfg_);
  broker_ = std::make_unique<Broker>(cfg_);

  tokens_ = std::make_shared<auth::TokenStore>(fs::path(cfg_.data_dir) / "meta" / "security", node_id_, cfg_.cluster_name);
  tokens_->set_history_capacity(cfg_.auth_history_size);
  auth::register_builtin_auth_providers();
  std::unique_ptr<auth::AuthProvider> base;
  if (!cfg_.auth_file.empty() || cfg_.auth_provider != "file") {
    auto provider = cfg_.auth_provider;
    base = auth::AuthProviders::instance().create(provider, json::object{{"file", cfg_.auth_file}});
    if (!base) throw std::runtime_error("unknown auth_provider " + provider);
  } else if (cfg_.auth_required) {
    base = std::make_unique<DenyAuth>();
  } else {
    base = std::make_unique<OpenAuth>([this](const std::string& s) { return policy(s).mode; });
  }
  auth_ = std::make_unique<auth::CompositeAuth>(std::move(base), tokens_, cfg_.auth_required);
  if (!cfg_.oidc_issuer.empty()) {
    auto oidc = std::make_unique<auth::OidcAuth>(auth::OidcOptions::from(cfg_), [t = tokens_](const std::string& role) { return t->resolve_role(role); });
    oidc->wait_first(std::chrono::seconds(3));  // so that the first logins find the keys
    auth_->set_oidc(std::move(oidc));
  }
  if (cfg_.auth_mode("management") != "required")
    log::emit(log::Level::warn, "auth", "management API authentication is " + cfg_.auth_mode("management") +
                                            ": anyone who can reach it can administer this node (set auth_required=true or auth_management=required)");
  make_bootstrap_token();

  if (!cfg_.tls_cert.empty()) {
    tls_ = net::make_server_tls(cfg_.tls_cert, cfg_.tls_key, cfg_.tls_ca, cfg_.tls_verify_client);
    m_tls_expiry.set(net::tls_expiry(*tls_));
  }

  tokens_->set_lockout({cfg_.auth_lockout_failures, cfg_.auth_lockout_ms});
  tokens_->set_password_params({cfg_.password_memory_kib, cfg_.password_iterations, 1});
  tokens_->set_scram(cfg_.auth_scram_iterations);
  trace_owner_ = !cfg_.trace_endpoint.empty();
  if (trace_owner_)
    trace::configure({cfg_.trace_endpoint, cfg_.trace_headers, cfg_.trace_ca, cfg_.trace_sample_per_million / 1e6, cfg_.node_id, RSTRATIX_VERSION});
  refresh_policies();
  build_listeners();
  sampler_ = std::make_unique<MetricsSampler>(*this);
  resources_ = std::make_unique<ResourceManager>(*this);
  cluster_ = std::make_unique<ClusterAgent>(*this);
  alerts_ = std::make_unique<AlertEngine>(*this);
  build_services();
}

Runtime::~Runtime() {
  stop();
}

void Runtime::LockFd::release() {
  if (fd >= 0) ::close(fd);  // releases the flock
  fd = -1;
}

// One node per data directory (prevents duplicate instances corrupting the logs), and a
// storage format guard so an older binary never opens data written by a newer one.
void Runtime::lock_data_dir() {
  auto lock = fs::path(cfg_.data_dir) / ".lock";
  lock_fd_ = ::open(lock.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0600);
  if (lock_fd_ < 0) throw std::runtime_error("cannot open " + lock.string() + ": " + std::strerror(errno));
  if (::flock(lock_fd_, LOCK_EX | LOCK_NB) != 0) {
    std::ifstream in(fs::path(cfg_.data_dir) / ".running");
    std::string pid;
    std::getline(in, pid);
    ::close(lock_fd_);
    lock_fd_ = -1;
    throw std::runtime_error("another RStratix node is already using data_dir " + cfg_.data_dir + (pid.empty() ? "" : " (pid " + pid + ")"));
  }
  if (fs::exists(fs::path(cfg_.data_dir) / ops::kRestoreMarker))
    throw std::runtime_error("data_dir " + cfg_.data_dir + " holds a restore that did not finish: remove it and run `rstratix backup restore` again");
  auto fmt = fs::path(cfg_.data_dir) / "FORMAT";
  // Up to 0.15 this file was not forced to disk: a power failure in the first seconds of
  // a new node left it empty. Those versions knew one format only, so it is known.
  std::error_code size_ec;
  bool empty = fs::file_size(fmt, size_ec) == 0 && !size_ec;
  if (empty)
    log::emit(log::Level::warn, "recovery", "FORMAT is empty after a power failure during the first start; written again", {{"data_dir", cfg_.data_dir}});
  // An older binary knows nothing of segments on a second volume and would skip them, and it
  // would cut a file at the first payload that was written before its message.
  int version = 0, wanted = cfg_.replication_id && cfg_.replication_write_once ? 3 : cfg_.tier_dir.empty() ? 1 : 2;
  if (!empty && fs::exists(fmt)) {
    std::ifstream in(fmt);
    std::string name;
    in >> name >> version;
    if (name != "rstratix-storage" || version <= 0) throw std::runtime_error("unrecognised FORMAT file in " + cfg_.data_dir);
    if (version > kStorageFormat)
      throw std::runtime_error(std::format("data_dir {} uses storage format {} but this binary supports up to {}: upgrade RStratix "
                                           "or restore the pre-upgrade backup", cfg_.data_dir, version, kStorageFormat));
  }
  // Before anything is changed: with the wrong keys nothing here could be read, and what
  // recovery cannot read it cuts off.
  keys_ = storage::Keyring::open(cfg_.encryption_key_file);
  if (version >= storage::kFormatCoded) storage::require_keys(cfg_.data_dir, keys_.get());
  if (keys_ && cfg_.encryption_new_files) wanted = storage::kFormatCoded;
  OnlineBackup::clean(cfg_.data_dir);
  if (version < wanted) write_durable(fmt, std::format("rstratix-storage {}\n", wanted));
  if (cfg_.tier_dir.empty()) return;
  if (storage::ObjectStore::is(cfg_.tier_dir)) return claim_object_store();
  // The second volume belongs to one node, like data_dir.
  fs::create_directories(cfg_.tier_dir);
  auto tl = fs::path(cfg_.tier_dir) / ".lock";
  tier_lock_fd_ = ::open(tl.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0600);
  if (tier_lock_fd_ < 0) throw std::runtime_error("cannot open " + tl.string() + ": " + std::strerror(errno));
  if (::flock(tier_lock_fd_, LOCK_EX | LOCK_NB) != 0) {
    ::close(tier_lock_fd_);
    tier_lock_fd_ = -1;
    throw std::runtime_error("another RStratix node is already using tier_dir " + cfg_.tier_dir + ": every node needs its own");
  }
}

// Two nodes with the same prefix would overwrite each other's segments. The first one leaves
// its mark there; the mark's twin in data_dir spares later starts the question, so that a
// node also starts while the store is away.
void Runtime::claim_object_store() {
  if (!cfg_.tier_dir.starts_with("s3://") || cfg_.tier_dir.size() == 5 || cfg_.tier_dir[5] == '/' || cfg_.tier_dir.ends_with('/'))
    throw std::runtime_error("tier_dir must be a directory or s3://bucket/prefix, without a slash at the end");
  auto& store = storage::ObjectStore::instance();
  store.configure({cfg_.tier_s3_endpoint, cfg_.tier_s3_region, cfg_.tier_s3_credentials_file, cfg_.tier_s3_ca_file, cfg_.tier_cache_bytes});
  auto mark = fs::path(cfg_.data_dir) / "TIER-OWNER";
  std::string id, where;
  if (std::ifstream in(mark); in) in >> id >> where;
  if (id.empty()) {
    std::random_device rd;
    for (int i = 0; i < 4; ++i) id += std::format("{:08x}", rd());
  }
  if (where == cfg_.tier_dir) return;
  auto there = fs::path(cfg_.tier_dir) / "RSTRATIX-OWNER";
  try {
    if (auto have = store.get(there); !have) store.put(there, id);
    else if (*have != id) throw std::runtime_error("another RStratix node uses it, or used it: every node needs a prefix of its own");
    if (auto back = store.get(there); !back || *back != id) throw std::runtime_error("another RStratix node took it at the same moment");
  } catch (const std::exception& e) {
    throw std::runtime_error("tier_dir " + cfg_.tier_dir + ": " + e.what());
  }
  write_durable(mark, id + " " + cfg_.tier_dir + "\n");
}

// Execution pools and group commit are process-wide (one node per process in
// production). Thread counts apply to pools that have not started yet (restart to
// change them); routes and queue limits apply immediately.
void Runtime::apply_exec_config() {
  auto c = config();
  std::string e;
  if (!exec::Router::instance().configure({c.exec_blocking_threads, c.exec_compute_threads, c.exec_queue_limit, c.exec_routes}, &e))
    log::emit(log::Level::warn, "config", "execution routes not applied", {{"error", e}});
  storage::SyncService::instance().configure(c.sync_threads);
  if (!compute::set_engine(c.compute_engine)) log::emit(log::Level::warn, "config", "compute_engine not applied", {{"value", c.compute_engine}});
  if (!crc32c_set_impl(c.crc32c_impl)) log::emit(log::Level::warn, "config", "crc32c_impl not applied", {{"value", c.crc32c_impl}});
}

void Runtime::apply_logging_config() {
  Config c = config();
  log::Options o;
  o.node = c.node_id;
  o.dir = !c.log_files ? std::string() : c.log_dir.empty() ? (fs::path(c.data_dir) / "logs").string() : c.log_dir;
  o.file_max_bytes = c.log_file_max_bytes;
  o.max_files = c.log_max_files;
  o.retention_ms = c.log_retention_ms;
  o.ring_capacity = c.log_ring_capacity;
  o.stderr_enabled = c.log_stderr;
  o.stderr_json = c.log_json;
  log::configure(o);
  log::set_level(log::parse_level(c.log_level));
  log::set_audit(c.audit_log);
}

void Runtime::install_crash_handler() {
  auto dir = fs::path(cfg_.data_dir) / "crash";
  fs::create_directories(dir);
  auto p = (dir / std::format("crash-{}-{}.txt", started_at_, ::getpid())).string();
  std::snprintf(g_crash_path, sizeof g_crash_path, "%s", p.c_str());
  if (!g_crash_installed) {
    for (int s : {SIGSEGV, SIGBUS, SIGFPE, SIGILL, SIGABRT}) ::signal(s, crash_handler);
    g_crash_installed = 1;
  }
}

void Runtime::make_bootstrap_token() {
  bool any_required = false;
  for (auto& s : auth_surfaces()) any_required |= cfg_.auth_mode(s) == "required";
  if (!any_required || !cfg_.bootstrap_token || !cfg_.auth_file.empty()) return;
  for (auto& t : tokens_->list())
    if (t.active(now_ms()) && std::find(t.roles.begin(), t.roles.end(), "super_admin") != t.roles.end()) return;
  auto issued = tokens_->create({"bootstrap", "initial administrator token - rotate or revoke after first login", "",
                                 {"super_admin"}, {}, {}, {}, 24ll * 3600 * 1000},
                                "system");
  if (!issued) return;
  bootstrap_path_ = (fs::path(cfg_.data_dir) / "bootstrap.token").string();
  write_durable(bootstrap_path_, issued->token + "\n", 0600);
  // The token itself is never logged; only where to find it.
  log::emit(log::Level::warn, "auth", "created one-time super_admin bootstrap token (valid 24h); read it from the file, log in, then revoke it",
            {{"file", bootstrap_path_}, {"token_id", issued->record.id}});
}

Config Runtime::config() const {
  std::lock_guard lk(cfg_mu_);
  return cfg_;
}

std::uint16_t Runtime::tcp_port() const { return tcp_ ? tcp_->port() : 0; }
std::uint16_t Runtime::http_port() const { return http_ ? http_->port() : 0; }

std::vector<std::uint32_t> Runtime::io_thread_ids() const {
  std::lock_guard lk(io_mu_);
  return io_tids_;
}

void Runtime::set_draining(bool d) {
  draining_ = d;
  if (tcp_) tcp_->set_draining(d);
  log::emit(log::Level::warn, "cluster", d ? "node is draining: new connections refused, readiness reports 503"
                                           : "node drain cancelled: accepting connections");
}

Result<void> Runtime::set_config(const std::string& key_in, const std::string& value, const std::string& actor) {
  auto key = Config::canonical_key(key_in);  // dotted aliases (concurrency.max_connections) -> flat key
  // validate the resulting configuration as a whole before applying anything
  Config next = config();
  auto old = next.get(key).value_or("");
  if (!Config::is_dynamic(key)) return err(Errc::invalid_argument, key + " is not a dynamic setting (change the config file and restart, or use config.restore)");
  if (!next.set(key, value)) return err(Errc::invalid_argument, "invalid value for " + key);
  auto report = next.validate();
  if (!report.ok()) return err(Errc::invalid_argument, "rejected: " + report.errors.front());
  if (auto r = broker_->set_config(key, value); !r) return r;
  {
    std::lock_guard lk(cfg_mu_);
    cfg_.set(key, value);
  }
  node_meta_->append("config", json::object{{"key", key}, {"value", value}, {"old", old}, {"by", actor}, {"ts_ms", now_ms()}});
  if (key.starts_with("auth_")) refresh_policies();
  if (key == "auth_lockout_failures" || key == "auth_lockout_ms") tokens_->set_lockout({config().auth_lockout_failures, config().auth_lockout_ms});
  if (key.starts_with("password_")) tokens_->set_password_params({config().password_memory_kib, config().password_iterations, 1});
  for (auto& l : listeners_)
    for (auto& sf : l.surfaces)
      if (key == sf + "_allow") {
        std::vector<std::string> cidrs;
        for (auto& c : split(config().listener(sf).allow, ',')) if (!trim(c).empty()) cidrs.push_back(trim(c));
        if (l.http) l.http->set_allowlist(cidrs);
        if (l.tcp) l.tcp->set_allowlist(cidrs);
      }
  if (key.starts_with("log_") || key == "audit_log") apply_logging_config();
  if (key.starts_with("exec_") || key == "compute_engine" || key == "crc32c_impl") apply_exec_config();
  if (key.starts_with("max_") || key.starts_with("resources_") || key == "memory_reserve_pct" || key.starts_with("exec_")) resources_->reconfigure();
  if (key == "auth_history_size") tokens_->set_history_capacity(config().auth_history_size);
  log::audit(actor, "config.set", key, true, {{"value", value}});
  return {};
}

// ================================================================== listeners & policies
void Runtime::refresh_policies() {
  ++security_epoch_;  // open sessions are re-checked against the new policies
  auto c = config();
  std::map<std::string, auth::AuthPolicy> m;
  for (auto& s : auth_surfaces()) m[s] = auth::AuthPolicy{c.auth_mode(s), c.auth_method_list(s)};
  std::unique_lock lk(pol_mu_);
  policies_ = std::move(m);
}

auth::AuthPolicy Runtime::policy(const std::string& surface) const {
  std::shared_lock lk(pol_mu_);
  if (auto it = policies_.find(surface); it != policies_.end()) return it->second;
  return auth::AuthPolicy{"required", {"token", "password", "mtls"}};
}

std::uint16_t Runtime::Listener::port() const { return http ? http->port() : tcp ? tcp->port() : 0; }
bool Runtime::Listener::running() const { return http ? http->running() : tcp ? tcp->running() : false; }

const Runtime::Listener* Runtime::listener_for(const std::string& surface) const {
  for (auto& l : listeners_)
    if (std::find(l.surfaces.begin(), l.surfaces.end(), surface) != l.surfaces.end()) return &l;
  return nullptr;
}

std::string Runtime::url_for(const std::string& surface) const {
  auto* l = listener_for(surface);
  if (!l) return {};
  auto host = l->cfg.host;
  if (host == "0.0.0.0" || host == "::" || host.empty()) host = "127.0.0.1";
  if (host.find(':') != std::string::npos) host = "[" + host + "]";
  return std::format("{}://{}:{}", l->protocol == "tcp" ? (l->tls ? "tls" : "tcp") : (l->tls ? "https" : "http"), host, l->port());
}

void Runtime::build_listeners() {
  auto admin = [this](const auth::Principal& p, const json::object& r, const AdminContext& c) { return call(p, r, c); };
  auto valid = [this](const auth::Principal& p) { return auth_->still_valid(p); };
  auto pol = [this](const std::string& s) { return policy(s); };
  auto cidrs = [](const std::string& csv) {
    std::vector<std::string> v;
    for (auto& c : split(csv, ','))
      if (!trim(c).empty()) v.push_back(trim(c));
    return v;
  };
  auto setup_tcp = [&](net::TcpServer& t, const ListenerConfig& lc) {
    t.set_admin_handler(admin);
    t.set_principal_validator(valid);
    t.set_revision_provider([this] { return static_cast<std::uint64_t>(tokens_->revision()) + security_epoch_.load(); });
    t.set_policy(pol);
    t.set_allowlist(cidrs(lc.allow));
    t.set_core_budget([this] { return resources_ ? resources_->core_budget() : 0u; });
  };
  // The TCP servers always exist (accessors / tests); they only listen when enabled.
  auto blc = cfg_.listener("broker");
  tcp_ = std::make_unique<net::TcpServer>(io_, *broker_, *auth_, blc.tls ? tls_ : nullptr);
  setup_tcp(*tcp_, blc);
  if (cfg_.quic_port) {
    net::QuicServerOptions q;
    q.port = cfg_.quic_port;
    q.cert = cfg_.tls_cert;
    q.key = cfg_.tls_key;
    q.ca = cfg_.tls_ca;
    q.verify_client = cfg_.tls_verify_client;
    tcp_->set_quic(std::move(q));
  }
  if (cfg_.udp_port) tcp_->set_udp(cfg_.udp_port);
  if (cfg_.kafka_port)
    tcp_->set_kafka({.port = cfg_.kafka_port, .advertised = cfg_.kafka_advertised,
                     .auto_create_partitions = cfg_.kafka_auto_create_partitions, .max_txn_bytes = cfg_.kafka_max_txn_bytes, .topic_leaders = cfg_.kafka_topic_leaders, .topic_replicas = cfg_.kafka_topic_replicas});
  federation_ = std::make_unique<Federation>(*broker_, fs::path(cfg_.data_dir) / "meta" / "federation.json", node_id_);
  if (cfg_.replication_id) {
    if (cfg_.cluster_secret.empty()) throw std::runtime_error("replication needs cluster_secret (authenticates the Raft transport)");
    auto peers = parse_replica_map(cfg_.replication_peers);
    if (!peers) throw std::runtime_error("replication_peers: " + peers.error().message);
    auto clients = parse_replica_map(cfg_.replication_clients);
    if (!clients) throw std::runtime_error("replication_clients: " + clients.error().message);
    if (!peers->contains(cfg_.replication_id)) throw std::runtime_error("replication_peers must list this node's replication_id");
    ReplicationOptions ro;
    ro.id = cfg_.replication_id;
    ro.host = cfg_.replication_host.empty() ? cfg_.tcp_host : cfg_.replication_host;
    ro.port = cfg_.replication_port;
    ro.secret = cfg_.cluster_secret;
    ro.peers = std::move(*peers);
    ro.clients = std::move(*clients);
    ro.dir = (fs::path(cfg_.data_dir) / "raft").string();
    ro.join = cfg_.replication_join || cfg_.replication_spare;
    ro.spare = cfg_.replication_spare;
    ro.replace_after_ms = cfg_.replication_replace_after_ms;
    ro.tick_ms = static_cast<int>(cfg_.replication_tick_ms);
    ro.election_ticks = static_cast<int>(cfg_.replication_election_ticks);
    ro.balance_leaders = cfg_.replication_balance_leaders;
    ro.zone = cfg_.replication_zone;
    ro.fsync = cfg_.replication_fsync;
    ro.write_once = cfg_.replication_write_once;
    ro.crypt = broker_->crypt();
    ro.tls_cert = cfg_.replication_tls_cert;
    ro.tls_key = cfg_.replication_tls_key;
    ro.tls_ca = cfg_.replication_tls_ca;
    ro.tls_cn_prefix = cfg_.replication_tls_cn_prefix;
    ro.compact_every = std::max<std::uint64_t>(10, cfg_.replication_snapshot_every);
    ro.compact_tail = std::max<std::uint64_t>(2, ro.compact_every / 10);
    if (!ro.tls_cert.empty() && (ro.tls_key.empty() || ro.tls_ca.empty()))
      throw std::runtime_error("replication TLS needs replication_tls_cert, replication_tls_key and replication_tls_ca");
    repl_ = std::make_unique<Replication>(*broker_, std::move(ro));
    broker_->await_cluster();
    tcp_->set_replication(repl_.get());
  }
  backup_ = std::make_unique<OnlineBackup>(*broker_, repl_.get());
  if (blc.enabled) listeners_.push_back({"tcp-listener", "tcp", {"broker"}, blc, blc.tls && tls_, nullptr, tcp_.get()});
  if (cfg_.task_enabled) {
    auto tlc = cfg_.listener("task");
    task_tcp_ = std::make_unique<net::TcpServer>(io_, *broker_, *auth_, tlc.tls ? tls_ : nullptr);
    setup_tcp(*task_tcp_, tlc);
    task_tcp_->set_classes({"task"});
    task_tcp_->share_cache_loops(tcp_.get());
    listeners_.push_back({"task-listener", "tcp", {"task"}, tlc, tlc.tls && tls_, nullptr, task_tcp_.get()});
  }
  // HTTP surfaces grouped by host:port; each group is one listener (and one service).
  std::vector<std::pair<ListenerConfig, std::vector<std::string>>> groups;
  for (auto& s : http_surfaces()) {
    auto lc = cfg_.listener(s);
    if (!lc.enabled) continue;
    auto it = std::find_if(groups.begin(), groups.end(), [&](auto& g) { return g.first.host == lc.host && g.first.port == lc.port; });
    if (it == groups.end()) groups.push_back({lc, {s}});
    else it->second.push_back(s);
  }
  for (auto& [lc, surfaces] : groups) {
    auto srv = std::make_unique<http::HttpServer>(io_, *broker_, *auth_, lc.tls ? tls_ : nullptr);
    srv->set_admin_handler(admin);
    srv->set_principal_validator(valid);
    srv->set_policy(pol);
    srv->set_replication(repl_.get());
    srv->set_api_handler([this](const http::ApiRequest& r, const http::Authenticate& a) { return handle_api(r, a); });
    srv->set_ready_check([this] { return !draining_ && (!cfg_.tcp_enabled || tcp_->running()); });
    srv->set_surfaces({surfaces.begin(), surfaces.end()});
    srv->set_dashboard_provider([this]() -> std::string {
      auto f = config().dashboard_file;
      if (f.empty()) return http::dashboard_html();
      std::ifstream in(f);
      std::stringstream ss;
      ss << in.rdbuf();
      return in ? ss.str() : http::dashboard_html();
    });
    srv->set_allowlist(cidrs(lc.allow));
    std::string name;
    if (surfaces.size() == http_surfaces().size()) name = "http-listener";
    else {
      for (auto& s : surfaces) name += (name.empty() ? "" : "+") + s;
      name += "-listener";
    }
    listeners_.push_back({name, "http", surfaces, lc, lc.tls && tls_, srv.get(), nullptr});
    // primary HTTP server: the one serving "management", else the first HTTP listener
    bool has_mgmt = std::find(surfaces.begin(), surfaces.end(), "management") != surfaces.end();
    if (!http_ || has_mgmt) http_ = srv.get();
    http_servers_.push_back(std::move(srv));
  }
}

std::vector<std::string> Runtime::resolve_services(const std::string& name) const {
  auto listener_service = [&](const std::string& surface) -> std::vector<std::string> {
    if (auto* l = listener_for(surface)) return {l->service};
    return {};
  };
  if (name == "broker") {
    auto v = listener_service("broker");
    v.insert(v.end(), {"scheduler", "housekeeping", "pipeline-worker"});
    if (services_.get("tiering")) v.push_back("tiering");
    return v;
  }
  if (name == "task-distribution" || name == "task") {
    auto v = listener_service("task");
    if (v.empty()) v = listener_service("broker");
    v.push_back("scheduler");
    return v;
  }
  for (auto* s : {"management", "dashboard", "monitoring", "logging", "websocket", "internal"})
    if (name == s) return listener_service(s);
  if (name == "alerts" || name == "alerting") return {"alert-engine"};
  if (name == "cluster") return {"cluster-agent"};
  if (name == "metrics") return {"metrics-sampler"};
  if (services_.get(name)) return {name};
  return {};
}

// ================================================================== config persistence
json::array Runtime::config_history(std::size_t limit) const {
  storage::MetaStore reader(fs::path(config().data_dir) / "meta" / "node");
  json::array a;
  for (auto& [k, v] : reader.load())
    if (k == "config" || k == "config.reset") {
      auto o = v;
      o["action"] = k == "config" ? "set" : "reset";
      a.push_back(std::move(o));
    }
  if (a.size() > limit) a.erase(a.begin(), a.begin() + static_cast<std::ptrdiff_t>(a.size() - limit));
  return a;
}

json::object Runtime::config_overrides() const {
  json::object o;
  for (auto& e : config_history(1'000'000)) {
    auto& eo = e.as_object();
    auto key = jsonu::str(eo, "key");
    if (jsonu::str(eo, "action") == "reset") o.erase(key);
    else o[key] = eo.at("value");
  }
  return o;
}

Result<void> Runtime::reset_config(const std::string& key, const std::string& actor) {
  if (!config_overrides().contains(key)) return err(Errc::not_found, "no runtime override for " + key);
  auto base = base_cfg_.get(key).value_or("");
  if (Config::is_dynamic(key)) {
    if (auto r = broker_->set_config(key, base); !r) return r;
    std::lock_guard lk(cfg_mu_);
    cfg_.set(key, base);
  }
  node_meta_->append("config.reset", json::object{{"key", key}, {"value", base}, {"by", actor}, {"ts_ms", now_ms()}});
  if (key.starts_with("auth_")) refresh_policies();
  log::audit(actor, "config.reset", key, true);
  return {};
}

Result<json::object> Runtime::backup_config(const std::string& actor) {
  auto dir = fs::path(config().data_dir) / "config-backups";
  fs::create_directories(dir);
  auto name = std::format("config-{}.conf", now_ms());
  auto path = dir / name;
  try {
    write_durable(path, config().to_file(), 0600);  // may contain secrets
  } catch (const std::exception& e) {
    return err(Errc::internal, e.what());
  }
  log::audit(actor, "config.backup", name, true);
  return json::object{{"name", name}, {"path", path.string()}};
}

json::array Runtime::config_backups() const {
  json::array a;
  std::error_code ec;
  std::vector<fs::path> files;
  for (auto& e : fs::directory_iterator(fs::path(config().data_dir) / "config-backups", ec))
    if (e.path().extension() == ".conf") files.push_back(e.path());
  std::sort(files.begin(), files.end());
  for (auto& f : files) a.push_back(json::object{{"name", f.filename().string()}, {"bytes", fs::file_size(f, ec)}});
  return a;
}

Result<json::object> Runtime::restore_config(const std::string& name, const std::string& actor) {
  if (name.find('/') != std::string::npos || name.find("..") != std::string::npos) return err(Errc::invalid_argument, "invalid backup name");
  auto path = fs::path(config().data_dir) / "config-backups" / name;
  std::ifstream in(path);
  if (!in) return err(Errc::not_found, "unknown backup " + name);
  Config next = base_cfg_;
  std::vector<std::pair<std::string, std::string>> kvs;
  for (std::string line; std::getline(in, line);) {
    line = trim(line);
    if (line.empty() || line[0] == '#') continue;
    auto eq = line.find('=');
    if (eq == std::string::npos) continue;
    auto k = trim(line.substr(0, eq)), v = trim(line.substr(eq + 1));
    if (!next.set(k, v)) return err(Errc::invalid_argument, "backup contains invalid setting " + k);
    kvs.emplace_back(k, v);
  }
  auto report = next.validate();
  if (!report.ok()) return err(Errc::invalid_argument, "backup does not validate: " + report.errors.front());
  json::array applied, restart;
  auto current = config();
  for (auto& [k, v] : kvs) {
    if (current.get(k) == v) continue;
    if (Config::is_dynamic(k)) {
      if (auto r = set_config(k, v, actor); r) applied.push_back(json::string(k));
    } else {
      node_meta_->append("config", json::object{{"key", k}, {"value", v}, {"old", current.get(k).value_or("")}, {"by", actor}, {"ts_ms", now_ms()}});
      restart.push_back(json::string(k));
    }
  }
  log::audit(actor, "config.restore", name, true);
  return json::object{{"applied", std::move(applied)}, {"restart_required", std::move(restart)}};
}

Result<void> Runtime::reload_tls(const std::string& actor) {
  try {
    if (tls_) {
      net::reload_server_tls(*tls_);
      m_tls_expiry.set(net::tls_expiry(*tls_));
    }
    if (repl_) repl_->reload_tls();
  } catch (const std::exception& e) {
    log::emit(log::Level::error, "security", "TLS certificates not reloaded, the previous ones stay in use", {{"error", e.what()}});
    log::audit(actor, "tls.reload", {}, false);
    return err(Errc::invalid_argument, std::string("TLS certificates not reloaded, the previous ones stay in use: ") + e.what());
  }
  log::audit(actor, "tls.reload", {}, true);
  return {};
}

Result<void> Runtime::reload_keys(const std::string& actor) {
  if (!keys_) return {};
  try {
    // A key that is missing from the file would be missed at the next start only: said now.
    auto next = storage::Keyring::names_in(keys_->file());
    std::string gone;
    for (auto& [name, f] : storage::survey(config().data_dir).keys)
      if (std::ranges::find(next, name) == next.end()) gone += (gone.empty() ? "" : ", ") + name;
    if (!gone.empty()) throw std::runtime_error("the file no longer has a key that stored data needs: " + gone);
    keys_->reload();
  } catch (const std::exception& e) {
    log::emit(log::Level::error, "security", "encryption keys not reloaded, the previous ones stay in use", {{"error", e.what()}});
    log::audit(actor, "encryption.reload", {}, false);
    return err(Errc::invalid_argument, std::string("encryption keys not reloaded, the previous ones stay in use: ") + e.what());
  }
  log::audit(actor, "encryption.reload", keys_->names().front(), true);
  return {};
}

json::object Runtime::encryption_status() const {
  auto cfg = config();
  auto s = storage::survey(cfg.data_dir);
  json::object o{{"enabled", keys_ != nullptr && cfg.encryption_new_files}, {"rewrite", cfg.encryption_rewrite}};
  auto listed = keys_ ? keys_->names() : std::vector<std::string>{};
  if (!listed.empty()) o["current_key"] = listed.front();
  json::array keys;
  for (auto& n : listed) {
    auto f = s.keys[n];
    keys.push_back(json::object{{"key", n}, {"current", n == listed.front()}, {"files", f.files}, {"bytes", f.bytes}});
  }
  for (auto& [n, f] : s.keys)
    if (std::ranges::find(listed, n) == listed.end()) keys.push_back(json::object{{"key", n}, {"current", false}, {"files", f.files}, {"bytes", f.bytes}, {"missing", true}});
  o["keys"] = std::move(keys);
  o["not_encrypted"] = json::object{{"files", s.plain.files}, {"bytes", s.plain.bytes}};
  if (!s.damaged.empty()) o["damaged"] = json::array(s.damaged.begin(), s.damaged.end());
  return o;
}

Result<json::object> Runtime::reload_config(const std::string& actor) {
  auto cur = config();
  if (auto r = reload_keys(actor); !r) return std::unexpected(r.error());
  if (!cur.tls_cert.empty() || !cur.replication_tls_cert.empty()) {
    if (auto r = reload_tls(actor); !r) return std::unexpected(r.error());
    if (cur.config_file.empty() && cur.config_dir.empty()) {
      if (auto r = auth_->reload(); !r) log::emit(log::Level::warn, "auth", "auth file reload failed", {{"error", r.error().message}});
      ++security_epoch_;
      return json::object{{"applied", json::array{"TLS certificates"}}, {"restart_required", json::array{}}};
    }
  }
  if (cur.config_file.empty() && cur.config_dir.empty() && keys_) return json::object{{"applied", json::array{"encryption keys"}}, {"restart_required", json::array{}}};
  if (cur.config_file.empty() && cur.config_dir.empty())
    return err(Errc::conflict, "this node was not started with --config: nothing to reload (use config.set for runtime changes)");
  std::vector<std::string> argv_s{"rstratixd"};
  if (!cur.config_file.empty()) argv_s.push_back("--config=" + cur.config_file);
  if (!cur.config_dir.empty()) argv_s.push_back("--config_dir=" + cur.config_dir);
  std::vector<const char*> argv;
  for (auto& x : argv_s) argv.push_back(x.c_str());
  Config next;
  if (auto e = Config::load(next, static_cast<int>(argv.size()), argv.data())) return err(Errc::invalid_argument, *e);
  auto report = next.validate();
  if (!report.ok()) return err(Errc::invalid_argument, "reloaded configuration is invalid: " + report.errors.front());
  json::array applied, restart;
  for (auto& k : Config::keys()) {
    auto nv = next.get(k.name), bv = base_cfg_.get(k.name);
    if (nv == bv || !nv) continue;
    base_cfg_.set(k.name, *nv);
    if (config_overrides().contains(k.name)) continue;  // an explicit runtime override still wins
    if (k.dynamic) {
      if (broker_->set_config(k.name, *nv)) {
        std::lock_guard lk(cfg_mu_);
        cfg_.set(k.name, *nv);
      }
      applied.push_back(json::string(k.name));
    } else {
      restart.push_back(json::string(k.name));
    }
  }
  apply_logging_config();
  apply_exec_config();
  if (resources_) resources_->reconfigure();
  refresh_policies();
  if (auto r = auth_->reload(); !r) log::emit(log::Level::warn, "auth", "auth file reload failed", {{"error", r.error().message}});
  ++security_epoch_;
  log::audit(actor, "config.reload", cur.config_file, true, {{"applied", std::to_string(applied.size())}, {"restart_required", std::to_string(restart.size())}});
  return json::object{{"applied", std::move(applied)}, {"restart_required", std::move(restart)}};
}

// ================================================================== services
void Runtime::build_services() {
  using ops::CallbackService;
  using ops::LoopService;
  auto cfgv = [this] { return config(); };

  CallbackService::Hooks logh;
  logh.start = [] { log::start_writer(); };
  logh.stop = [] { log::stop_writer(); };
  logh.details = [] {
    auto s = log::stats();
    json::object o{{"files", s.files}, {"file_bytes", s.file_bytes}, {"dropped", s.dropped}, {"last_seq", log::last_seq()}};
    o["dir"] = log::options().dir;
    return o;
  };
  logh.config = [cfgv] {
    auto c = cfgv();
    return json::object{{"log_dir", c.log_dir}, {"log_file_max_bytes", c.log_file_max_bytes}, {"log_max_files", c.log_max_files},
                        {"log_retention_ms", c.log_retention_ms}, {"log_level", c.log_level}};
  };
  logh.stop_note = "stopping it buffers logs in memory only";
  services_.add(std::make_shared<CallbackService>("log-collector", "logging", "Asynchronous structured log writer (rotation, retention)",
                                                  std::vector<std::string>{}, logh));

  CallbackService::Hooks ioh;
  ioh.start = [this] {
    // io_threads = 0: up to 4 threads, then a quarter of the node's core budget, at most 8
    // (connections are multiplexed; threads never scale with them). Measured on 4 cores:
    // 4 threads carried 4 producers -> 4 subscribers at 683k msg/s against 435k with 2
    // (the old budget / 4 rule), single-producer rates unchanged. On 20 cores, 4 threads
    // gave the same job throughput as 20 with 2.7x less CPU (contention on the scheduler).
    auto budget = resources_->core_budget();
    auto n = config().io_threads ? config().io_threads : std::clamp(std::max(std::min(budget, 4u), budget / 4), 2u, 8u);
    io_thread_count_ = n;
    auto cpus = parse_cpu_list(config().cpu_affinity);
    work_.emplace(asio::make_work_guard(io_));
    io_.restart();
    for (unsigned i = 0; i < n; ++i)
      io_threads_.emplace_back([this, i, cpus] {
        log::set_thread_service("io-pool");
        ops::set_thread_name("rsx-io-" + std::to_string(i));
        if (!cpus.empty()) {
          cpu_set_t set;
          CPU_ZERO(&set);
          CPU_SET(cpus[i % cpus.size()], &set);
          pthread_setaffinity_np(pthread_self(), sizeof set, &set);
        }
        {
          std::lock_guard lk(io_mu_);
          io_tids_.push_back(ops::current_tid());
        }
        io_.run();
      });
    if (auto min = config().io_threads_min) io_governor_ = std::make_unique<IoGovernor>(io_, io_threads_, IoGovernorRules{.min = min});
  };
  ioh.stop = [this] {
    work_.reset();
    io_.stop();
    io_governor_.reset();
    for (auto& t : io_threads_)
      if (t.joinable()) t.join();
    io_threads_.clear();
    // cache connections run on their own event loops: stop those too
    if (tcp_) tcp_->stop_cache_loops();
    if (task_tcp_) task_tcp_->stop_cache_loops();
    // management work still running on the blocking / compute pools uses this node and
    // posts its result to io_: let it finish before anything is torn down
    if (!exec::Router::instance().wait_offloads(&static_cast<asio::execution_context&>(io_), std::chrono::seconds(60)))
      log::warn("io shutdown: offloaded management work still running after 60 s");
    std::lock_guard lk(io_mu_);
    io_tids_.clear();
  };
  ioh.threads = [this] { return io_thread_ids(); };
  ioh.stoppable = false;
  ioh.stop_note = "the I/O pool serves every listener; restart the node instead";
  ioh.details = [this] { return json::object{{"threads", io_thread_ids().size()}}; };
  services_.add(std::make_shared<CallbackService>("io-pool", "network", "Asio I/O threads running all connection coroutines",
                                                  std::vector<std::string>{}, ioh));

  CallbackService::Hooks bh;
  bh.stop = [this] { broker_->stop(); };
  bh.stoppable = false;
  bh.stop_note = "the broker core owns all data; stop the node (SIGTERM) for a clean shutdown";
  bh.health = [this] {
    auto c = config();
    auto d = ops::disk_stats(c.data_dir);
    auto probe = fs::path(c.data_dir) / ".write-probe";
    bool writable = static_cast<bool>(std::ofstream(probe) << "ok");
    std::error_code ec;
    fs::remove(probe, ec);
    if (!writable) return ops::Health{false, "data_dir is not writable: " + c.data_dir};
    if (d.total && d.available < d.total / 100) return ops::Health{false, std::format("disk almost full ({:.1f}% used)", d.used_pct())};
    return ops::Health{true, std::format("data_dir writable, disk {:.1f}% used", d.used_pct())};
  };
  bh.details = [this] {
    return json::object{{"streams", broker_->streams().size()}, {"queues", broker_->queues().size()},
                        {"exchanges", broker_->exchanges().size()}, {"subscriptions", broker_->subscriptions().size()}};
  };
  bh.config = [cfgv] {
    auto c = cfgv();
    return json::object{{"data_dir", c.data_dir}, {"fsync", c.get("fsync").value_or("")}, {"segment_bytes", c.segment_bytes},
                        {"max_payload", c.max_payload}};
  };
  services_.add(std::make_shared<CallbackService>("broker", "core", "Routing core, streams, queues, exchanges, groups (data plane)",
                                                  std::vector<std::string>{}, bh));

  services_.add(std::make_shared<LoopService>(
      "scheduler", "worker", "Queue timers: delayed delivery, ack-wait redelivery, TTL; interval fsync",
      std::vector<std::string>{"broker"}, [cfgv] { return static_cast<std::int64_t>(std::max<std::uint32_t>(1, cfgv().tick_interval_ms)); },
      [this](std::stop_token) { broker_->run_timers(now_ms()); }));
  services_.add(std::make_shared<LoopService>(
      "housekeeping", "worker", "Retention, compaction, queue/group expiry, metadata + log retention, token usage persistence",
      std::vector<std::string>{"broker"}, [cfgv] { return static_cast<std::int64_t>(std::max<std::uint32_t>(100, cfgv().retention_check_ms)); },
      [this](std::stop_token) {
        broker_->run_housekeeping(now_ms(), /*compact_streams=*/!resources_->background_reduced(), /*move_segments=*/false);
        tokens_->persist_usage();
        log::enforce_retention();
#if defined(__GLIBC__)
        // Return freed heap (e.g. after a connection or backlog spike) to the OS, but only
        // when there is a lot to return: malloc_trim walks every arena under allocator
        // locks and can stall message threads for milliseconds, which showed up as
        // occasional p99.9 latency spikes when it ran unconditionally every 30 s.
        auto rss = current_rss_bytes();
        if (!trim_floor_rss_) trim_floor_rss_ = rss;
        if (rss > trim_floor_rss_ + (64ull << 20)) {
          ::malloc_trim(0);
          trim_floor_rss_ = current_rss_bytes();
        } else if (rss < trim_floor_rss_) {
          trim_floor_rss_ = rss;
        }
#endif
      }));
  if (!cfg_.tier_dir.empty()) {
    // Apart from the housekeeping: a large segment or a slow store takes minutes.
    auto mover = std::make_shared<std::weak_ptr<LoopService>>();
    auto tiering = std::make_shared<LoopService>(
        "tiering", "worker", "Moves old stream segments to the second storage tier",
        std::vector<std::string>{"broker"}, [cfgv] { return static_cast<std::int64_t>(std::max<std::uint32_t>(100, cfgv().retention_check_ms)); },
        [this, mover](std::stop_token st) {
          storage::copy_progress = [mover, st] {
            if (st.stop_requested()) throw std::runtime_error("the node is stopping");
            if (auto s = mover->lock()) s->beat();
          };
          broker_->move_segments(now_ms(), st);
        },
        /*grace_ms=*/120'000);
    *mover = tiering;
    services_.add(tiering);
  }
  {
    auto self = std::make_shared<std::weak_ptr<LoopService>>();
    auto rewriter = std::make_shared<LoopService>(
        "segment-rewriter", "worker", "Compresses closed segments, and encrypts those that are not as the settings say",
        std::vector<std::string>{"broker"}, [cfgv] { return static_cast<std::int64_t>(std::max<std::uint32_t>(100, cfgv().retention_check_ms)); },
        [this, self](std::stop_token st) {
          storage::copy_progress = [self] {
            if (auto s = self->lock()) s->beat();
          };
          // Behind everything that somebody waits for.
          static thread_local bool nice = ::setpriority(PRIO_PROCESS, static_cast<id_t>(::syscall(SYS_gettid)), 10) == 0;
          (void)nice;
          broker_->rewrite_segments(st);
        },
        /*grace_ms=*/120'000);
    *self = rewriter;
    services_.add(rewriter);
  }
  services_.add(std::make_shared<LoopService>(
      "resource-manager", "worker", "Resource detection, effective limits, pressure control loop, admission gates, consumer-scaling advice",
      std::vector<std::string>{"broker"}, [cfgv] { return static_cast<std::int64_t>(std::max<std::uint32_t>(50, cfgv().resource_interval_ms)); },
      [this](std::stop_token) { resources_->tick(); }));
  services_.add(std::make_shared<LoopService>(
      "pipeline-worker", "worker", "Stream processing pipelines", std::vector<std::string>{"broker"}, [] { return std::int64_t{1}; },
      [this](std::stop_token st) {
        broker_->wait_pipeline_work(std::chrono::milliseconds(200), st);
        while (!st.stop_requested() && broker_->run_pipelines_once()) {
        }
      }));

  for (auto& l : listeners_) {
    CallbackService::Hooks h;
    auto* L = &l;
    if (l.tcp) {
      h.start = [this, L] { L->tcp->start(L->cfg.host, L->tcp->port() ? L->tcp->port() : L->cfg.port, config().listen_backlog); };
      h.stop = [L] { L->tcp->stop(true); };
      h.health = [L] {
        if (!L->tcp->running()) return ops::Health{false, "not accepting"};
        return ops::Health{true, std::format("listening on {}:{}{}", L->cfg.host, L->tcp->port(), L->tcp->draining() ? " (draining)" : "")};
      };
      h.details = [this, L] {
        return json::object{{"port", L->tcp->port()}, {"host", L->cfg.host}, {"connections", L->tcp->connections()},
                            {"draining", L->tcp->draining()}, {"tls", L->tls}, {"quic_port", L->tcp->quic_port()}, {"udp_port", L->tcp->udp_port()}, {"kafka_port", L->tcp->kafka_port()}, {"surfaces", jsonu::to_array(L->surfaces)},
                            {"allow", L->cfg.allow}, {"url", url_for(L->surfaces.front())}};
      };
    } else {
      h.start = [L] { L->http->start(L->cfg.host, L->http->port() ? L->http->port() : L->cfg.port); };
      h.stop = [L] { L->http->stop(); };
      h.health = [L] {
        if (!L->http->running()) return ops::Health{false, "not accepting"};
        return ops::Health{true, std::format("listening on {}:{}", L->cfg.host, L->http->port())};
      };
      h.details = [this, L] {
        return json::object{{"port", L->http->port()}, {"host", L->cfg.host}, {"tls", L->tls}, {"surfaces", jsonu::to_array(L->surfaces)},
                            {"allow", L->cfg.allow}, {"url", url_for(L->surfaces.front())}};
      };
      if (std::find(l.surfaces.begin(), l.surfaces.end(), "management") != l.surfaces.end())
        h.stop_note = "stopping it closes the management API for new connections";
    }
    h.config = [this, L] {
      json::object o{{"host", L->cfg.host}, {"port", L->cfg.port}, {"allow", L->cfg.allow}, {"tls", L->tls}};
      json::object auth;
      for (auto& sf : L->surfaces) {
        std::vector<std::string> classes{sf};
        if (sf == "broker") classes = {"broker", "producer", "consumer", "task", "management"};
        for (auto& c : classes)
          if (c != "internal") {
            auto p = policy(c);
            auth[c] = json::object{{"mode", p.mode}, {"methods", jsonu::to_array(p.methods)}};
          }
      }
      o["auth"] = std::move(auth);
      return o;
    };
    std::string desc = l.protocol == "tcp" ? (l.surfaces.front() == "task" ? "Dedicated task-distribution listener (binary protocol, task operations only)"
                                                                          : "Binary protocol listener (producers, consumers, tasks, SDK, CLI messaging)")
                                           : "HTTP listener for: " + [&] { std::string a; for (auto& s2 : l.surfaces) a += (a.empty() ? "" : ", ") + s2; return a; }();
    services_.add(std::make_shared<CallbackService>(l.service, "network", desc, std::vector<std::string>{"io-pool", "broker"}, h));
  }

  services_.add(std::make_shared<LoopService>(
      "metrics-sampler", "observability", "Samples process, OS and broker metrics into history",
      std::vector<std::string>{"broker"}, [cfgv] { return static_cast<std::int64_t>(std::max<std::uint32_t>(100, cfgv().metrics_interval_ms)); },
      [this](std::stop_token) { sampler_->sample(); }));
  auto* internal = listener_for("internal");
  services_.add(std::make_shared<LoopService>(
      "cluster-agent", "cluster", "Membership heartbeats, failure detection, token replication",
      internal ? std::vector<std::string>{internal->service} : std::vector<std::string>{}, [cfgv] { return static_cast<std::int64_t>(std::max<std::uint32_t>(50, cfgv().heartbeat_interval_ms)); },
      [this](std::stop_token) { cluster_->tick(); }));
  services_.add(std::make_shared<LoopService>(
      "alert-engine", "observability", "Evaluates alert rules, manages incidents, sends notifications",
      std::vector<std::string>{"metrics-sampler"}, [cfgv] { return static_cast<std::int64_t>(std::max<std::uint32_t>(100, cfgv().alert_interval_ms)); },
      [this](std::stop_token) { alerts_->evaluate(); }));

  if (!internal || cfg_.cluster_secret.empty()) services_.get("cluster-agent")->set_disabled(true);  // lazy: only in a cluster
  if (!cfg_.alerts_enabled) services_.get("alert-engine")->set_disabled(true);
  if (!cfg_.pipelines_enabled) services_.get("pipeline-worker")->set_disabled(true);
  // enabled_services: start only the named services (aliases allowed); core infrastructure always runs
  if (!trim(cfg_.enabled_services).empty()) {
    std::set<std::string> keep{"log-collector", "io-pool", "broker", "metrics-sampler"};
    for (auto& n : split(cfg_.enabled_services, ','))
      for (auto& r : resolve_services(trim(n))) keep.insert(r);
    for (auto& svc : services_.list())
      if (!keep.contains(svc->name()) && svc->stoppable()) svc->set_disabled(true);
  }
  // persisted enable/disable decisions + config list
  std::map<std::string, bool> enabled;
  for (auto& [k, v] : node_meta_->load())
    if (k == "service") enabled[jsonu::str(v, "name")] = jsonu::boolean(v, "enabled", true);
  for (auto& n : split(cfg_.disabled_services, ','))
    if (!trim(n).empty()) enabled[trim(n)] = false;
  for (auto& [n, e] : enabled)
    if (auto s = services_.get(n); s && s->stoppable()) s->set_disabled(!e);
  services_.on_enabled_changed = [this](const std::string& n, bool e) { node_meta_->append("service", json::object{{"name", n}, {"enabled", e}}); };
}

// ================================================================== lifecycle
void Runtime::start() {
  if (started_.exchange(true)) return;
  services_.start_all();
  if (repl_) {
    repl_->start();  // after the broker opened its queues
    txns_ = std::make_unique<ReplicatedTransactions>(*broker_, *repl_);
    broker_->set_txn_extension([this](std::vector<Broker::TxnItem> items, Broker::TxnDone done) { txns_->publish(std::move(items), std::move(done)); },
                               [this](std::vector<Broker::TxnItem> items, Broker::TxnDone done) { txns_->publish_routed(std::move(items), std::move(done)); });
    broker_->cluster_part(Broker::kTransactions, true);
    // Its own copy of the metadata log is read in a moment; no other node is needed for that.
    for (int i = 0; i < 3000 && !broker_->cluster_ready(); ++i) std::this_thread::sleep_for(std::chrono::milliseconds(10));
    if (!broker_->cluster_ready()) log::emit(log::Level::error, "node", "the cluster's metadata cannot be read: this node refuses changes and replicated work", {});
  }
  if (repl_) federation_->set_replication(repl_.get());
  federation_->start();
  services_.start_supervisor(1000);
  log::emit(log::Level::info, "node", "node started",
            {{"node_id", node_id_}, {"tcp_port", std::to_string(tcp_port())}, {"http_port", std::to_string(http_port())},
             {"cluster", cluster_->enabled() ? config().cluster_name : "standalone"}});
}

void Runtime::stop() {
  if (stopped_.exchange(true)) return;
  if (started_) {
    log::emit(log::Level::info, "node", "graceful shutdown started");
    set_draining(true);
    if (backup_) backup_->stop();
    federation_->stop();  // its threads write through what is stopped next
    if (repl_) broker_->cluster_part(Broker::kRunning, false);
    if (tcp_) tcp_->set_replication(nullptr);
    for (auto& h : http_servers_) h->set_replication(nullptr);
    broker_->set_txn_extension(nullptr);
    if (txns_) txns_->stop();
    if (repl_) repl_->stop();
    services_.stop_all();
  } else {
    broker_->stop();
  }
  if (trace_owner_) trace::shutdown();  // sends what is queued
  tokens_->persist_usage();
  std::error_code ec;
  fs::remove(fs::path(config().data_dir) / ".running", ec);
  // Last: no client is left, everything the broker owns is on disk, and if the system loses
  // patience with a large cache, the node has still stopped cleanly.
  broker_->cache_snapshots().save_last();
  log::emit(log::Level::info, "node", "node stopped cleanly");
  log::flush();
}

void Runtime::request_shutdown() {
  {
    std::lock_guard lk(shutdown_mu_);
    shutdown_requested_ = true;
  }
  shutdown_cv_.notify_all();
}

void Runtime::wait_for_shutdown() {
  std::unique_lock lk(shutdown_mu_);
  shutdown_cv_.wait(lk, [&] { return shutdown_requested_; });
}

}  // namespace rstratix::node
