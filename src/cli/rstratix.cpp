// rstratix - administration CLI for RStratix clusters.
//
// Uses exactly the same HTTP management API as the web dashboard. Authenticate once
// with an access token generated in the dashboard (Access -> Generate token):
//
//     rstratix login --server https://node-1:7480 --token -      (paste token, Enter)
//
// The token is stored in ~/.config/rstratix/credentials.json (mode 0600) and never
// printed again.
#include <fcntl.h>
#include <sys/stat.h>
#include <termios.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <boost/json.hpp>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <set>
#include <sstream>
#include <thread>

#include "rstratix/ops/backup.hpp"
#include "rstratix/storage/keyring.hpp"
#include "rstratix/storage/object_store.hpp"
#include "rstratix/storage/survey.hpp"
#include "rstratix/common/ids.hpp"
#include "rstratix/common/config.hpp"
#include "rstratix/auth/token_store.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/net/http_client.hpp"

using namespace rstratix;
namespace json = boost::json;
namespace fs = std::filesystem;

namespace {

std::atomic<bool> g_stop{false};
bool g_color = ::isatty(1);

// ------------------------------------------------------------------ args
struct Args {
  std::vector<std::string> pos;
  std::multimap<std::string, std::string> flags;
  bool has(const std::string& k) const { return flags.contains(k); }
  std::string get(const std::string& k, std::string def = {}) const {
    auto it = flags.find(k);
    return it == flags.end() ? def : it->second;
  }
  std::vector<std::string> all(const std::string& k) const {
    std::vector<std::string> v;
    auto [b, e] = flags.equal_range(k);
    for (auto it = b; it != e; ++it) v.push_back(it->second);
    return v;
  }
};

const std::set<std::string> kBool = {"follow", "f", "all", "failures", "cascade", "insecure", "json", "help", "revoke", "no-verify", "wide",
                                     "download", "yes", "dry-run", "enable", "start", "no-systemd", "purge", "services", "config", "logs",
                                     "check", "stable", "rollback", "history", "deep", "force", "optional", "password-stdin"};

Args parse(int argc, char** argv) {
  Args a;
  for (int i = 1; i < argc; ++i) {
    std::string s = argv[i];
    if (s == "-o" && i + 1 < argc) {
      a.flags.emplace("output", argv[++i]);
      continue;
    }
    if (s == "-f") {
      a.flags.emplace("follow", "true");
      continue;
    }
    if (s.starts_with("--")) {
      auto eq = s.find('=');
      auto k = s.substr(2, eq == std::string::npos ? std::string::npos : eq - 2);
      if (eq != std::string::npos) a.flags.emplace(k, s.substr(eq + 1));
      else if (kBool.contains(k) || i + 1 >= argc || std::string_view(argv[i + 1]).starts_with("--")) a.flags.emplace(k, "true");
      else a.flags.emplace(k, argv[++i]);
    } else {
      a.pos.push_back(s);
    }
  }
  return a;
}

[[noreturn]] void die(const std::string& m, int code = 1) {
  std::cerr << (g_color ? "\033[31merror:\033[0m " : "error: ") << m << "\n";
  std::exit(code);
}

// ------------------------------------------------------------------ credentials
fs::path config_dir() {
  if (auto* x = std::getenv("RSTRATIX_CONFIG_DIR")) return x;
  if (auto* x = std::getenv("XDG_CONFIG_HOME")) return fs::path(x) / "rstratix";
  if (auto* h = std::getenv("HOME")) return fs::path(h) / ".config" / "rstratix";
  return ".rstratix";
}
fs::path cred_file() { return config_dir() / "credentials.json"; }

json::object load_creds() {
  std::ifstream in(cred_file());
  if (!in) return json::object{{"current", "default"}, {"profiles", json::object{}}};
  struct stat st {};
  if (::stat(cred_file().c_str(), &st) == 0 && (st.st_mode & 077))
    std::cerr << "warning: " << cred_file().string() << " is readable by other users; run: chmod 600 " << cred_file().string() << "\n";
  std::stringstream ss;
  ss << in.rdbuf();
  boost::system::error_code ec;
  auto v = json::parse(ss.str(), ec);
  if (ec || !v.is_object()) die("corrupt credentials file " + cred_file().string());
  return v.as_object();
}

void save_creds(const json::object& c) {
  fs::create_directories(config_dir());
  ::chmod(config_dir().c_str(), 0700);
  auto tmp = cred_file();
  tmp += ".tmp";
  {
    // create with 0600 before writing any secret
    int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0600);
    if (fd < 0) die("cannot write " + tmp.string());
    auto s = json::serialize(c);
    if (::write(fd, s.data(), s.size()) != static_cast<ssize_t>(s.size())) die("write failed");
    ::fsync(fd);
    ::close(fd);
  }
  fs::rename(tmp, cred_file());
}

struct Profile {
  std::string name, server, token, ca;
  std::string user, password;  // HTTP Basic (username/password accounts)
  bool insecure = false;
};

Profile profile(const Args& a) {
  auto creds = load_creds();
  Profile p;
  p.name = a.get("context", a.get("profile-name", std::getenv("RSTRATIX_CONTEXT") ? std::getenv("RSTRATIX_CONTEXT") : jsonu::str(creds, "current", "default")));
  auto prof = jsonu::obj(jsonu::obj(creds, "profiles"), p.name.c_str());
  p.server = jsonu::str(prof, "server", "http://127.0.0.1:7480");
  p.token = jsonu::str(prof, "token");
  p.ca = jsonu::str(prof, "ca");
  p.insecure = jsonu::boolean(prof, "insecure");
  if (auto* e = std::getenv("RSTRATIX_URL")) p.server = e;
  if (auto* e = std::getenv("RSTRATIX_TOKEN")) p.token = e;
  if (a.has("server")) p.server = a.get("server");
  if (a.has("ca")) p.ca = a.get("ca");
  if (a.has("insecure")) p.insecure = true;
  while (p.server.ends_with("/")) p.server.pop_back();
  return p;
}

// ------------------------------------------------------------------ http
struct Api {
  Profile p;
  std::string node;
  json::value call(const std::string& method, std::string path, const json::object& body = {}, bool allow_error = false) {
    if (!node.empty() && path.find("node=") == std::string::npos) path += (path.find('?') == std::string::npos ? "?" : "&") + std::string("node=") + node;
    auto rid = random_hex(8);
    net::HttpClientRequest req{p.server + path, method, body.empty() ? std::string() : json::serialize(body),
                               {{"X-Request-Id", rid}, {"Accept", "application/json"}},
                               std::chrono::milliseconds(30000), p.ca, !p.insecure};
    if (!p.token.empty()) req.headers.emplace_back("Authorization", "Bearer " + p.token);
    else if (!p.user.empty()) {
      static const char* k = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
      std::string in = p.user + ":" + p.password, out;
      std::uint32_t buf = 0;
      int bits = 0;
      for (unsigned char ch : in) {
        buf = (buf << 8) | ch;
        bits += 8;
        while (bits >= 6) out.push_back(k[(buf >> (bits -= 6)) & 63]);
      }
      if (bits) out.push_back(k[(buf << (6 - bits)) & 63]);
      while (out.size() % 4) out.push_back('=');
      req.headers.emplace_back("Authorization", "Basic " + out);
    }
    auto r = net::http_fetch(req);
    if (!r) die(r.error().message + "\n  (is the server URL right? current: " + p.server + ")");
    boost::system::error_code ec;
    auto v = json::parse(r->body, ec);
    if (r->status >= 400) {
      if (allow_error) return v;
      std::string msg = !ec && v.is_object() ? jsonu::str(v.as_object(), "message") : r->body.substr(0, 300);
      std::string hint;
      if (r->status == 401) hint = "\n  hint: log in with `rstratix login --token <token>` (generate one in the dashboard under Access)";
      if (r->status == 403) hint = "\n  hint: your token's roles or scope do not allow this; see `rstratix whoami`";
      die(std::format("{} (HTTP {}, request id {}){}", msg, r->status, rid, hint));
    }
    if (ec) return json::value(r->body);
    return v;
  }
};

// ------------------------------------------------------------------ output
std::string fmt_time(std::int64_t ms) {
  if (ms <= 0) return "-";
  auto tp = std::chrono::system_clock::time_point(std::chrono::milliseconds(ms));
  auto t = std::chrono::system_clock::to_time_t(tp);
  std::tm tm{};
  ::localtime_r(&t, &tm);
  char buf[32];
  std::strftime(buf, sizeof buf, "%Y-%m-%d %H:%M:%S", &tm);
  return buf;
}
std::string fmt_age(std::int64_t ms) {
  if (ms < 0) return "-";
  if (ms < 1000) return std::to_string(ms) + "ms";
  if (ms < 60'000) return std::format("{:.1f}s", ms / 1000.0);
  if (ms < 3'600'000) return std::format("{}m", ms / 60'000);
  if (ms < 86'400'000) return std::format("{}h{}m", ms / 3'600'000, (ms / 60'000) % 60);
  return std::format("{}d{}h", ms / 86'400'000, (ms / 3'600'000) % 24);
}
std::string fmt_bytes(double b) {
  const char* u[] = {"B", "KiB", "MiB", "GiB", "TiB"};
  int i = 0;
  while (b >= 1024 && i < 4) b /= 1024, ++i;
  return i ? std::format("{:.1f}{}", b, u[i]) : std::format("{:.0f}B", b);
}
std::string scalar(const json::value& v) {
  if (v.is_string()) return std::string(v.as_string());
  if (v.is_bool()) return v.as_bool() ? "yes" : "no";
  if (v.is_double()) return std::format("{:.2f}", v.as_double());
  if (v.is_null()) return "-";
  if (v.is_array()) {
    std::string s;
    for (auto& e : v.as_array()) s += (s.empty() ? "" : ",") + scalar(e);
    return s.empty() ? "-" : s;
  }
  if (v.is_object()) return json::serialize(v);
  return json::serialize(v);
}
const json::value* at(const json::object& o, const std::string& path) {
  const json::object* cur = &o;
  const json::value* v = nullptr;
  std::size_t start = 0;
  for (;;) {
    auto dot = path.find('.', start);
    auto key = path.substr(start, dot - start);
    v = cur->if_contains(key);
    if (!v || dot == std::string::npos) return v;
    if (!v->is_object()) return nullptr;
    cur = &v->as_object();
    start = dot + 1;
  }
}

struct Col {
  std::string header, path;
  std::function<std::string(const json::value&, const json::object&)> fmt = nullptr;
};

void pretty(const json::value& v, std::ostream& os, int indent = 0) {
  auto pad = std::string(indent, ' ');
  if (v.is_object()) {
    auto& o = v.as_object();
    if (o.empty()) return void(os << "{}");
    os << "{\n";
    std::size_t i = 0;
    for (auto& [k, x] : o) {
      os << pad << "  " << json::serialize(json::value(k)) << ": ";
      pretty(x, os, indent + 2);
      os << (++i < o.size() ? ",\n" : "\n");
    }
    os << pad << "}";
  } else if (v.is_array()) {
    auto& a = v.as_array();
    if (a.empty()) return void(os << "[]");
    os << "[\n";
    for (std::size_t i = 0; i < a.size(); ++i) {
      os << pad << "  ";
      pretty(a[i], os, indent + 2);
      os << (i + 1 < a.size() ? ",\n" : "\n");
    }
    os << pad << "]";
  } else os << json::serialize(v);
}

bool want_json(const Args& a) { return a.get("output") == "json" || a.has("json"); }

void print_json(const json::value& v) {
  pretty(v, std::cout);
  std::cout << "\n";
}

void table(const json::value& rows, const std::vector<Col>& cols, const Args& a, const std::string& empty = "(none)") {
  if (want_json(a)) return print_json(rows);
  if (!rows.is_array() || rows.as_array().empty()) {
    std::cout << empty << "\n";
    return;
  }
  std::vector<std::vector<std::string>> cells;
  std::vector<std::size_t> w;
  for (auto& c : cols) w.push_back(c.header.size());
  for (auto& r : rows.as_array()) {
    if (!r.is_object()) continue;
    std::vector<std::string> line;
    for (std::size_t i = 0; i < cols.size(); ++i) {
      auto* v = at(r.as_object(), cols[i].path);
      json::value nil;
      auto s = cols[i].fmt ? cols[i].fmt(v ? *v : nil, r.as_object()) : (v ? scalar(*v) : "-");
      if (!a.has("wide") && s.size() > 60) s = s.substr(0, 57) + "...";
      w[i] = std::max(w[i], s.size());
      line.push_back(std::move(s));
    }
    cells.push_back(std::move(line));
  }
  auto row = [&](const std::vector<std::string>& l, bool hdr) {
    std::string out;
    for (std::size_t i = 0; i < l.size(); ++i) out += std::format("{:<{}}", l[i], w[i] + 2);
    while (!out.empty() && out.back() == ' ') out.pop_back();
    std::cout << (hdr && g_color ? "\033[1m" : "") << out << (hdr && g_color ? "\033[0m" : "") << "\n";
  };
  std::vector<std::string> hdr;
  for (auto& c : cols) hdr.push_back(c.header);
  row(hdr, true);
  for (auto& l : cells) row(l, false);
}

void kv(const json::value& v, const Args& a, std::initializer_list<std::pair<const char*, const char*>> fields = {}) {
  if (want_json(a) || !v.is_object() || fields.size() == 0) return print_json(v);
  std::size_t w = 0;
  for (auto& [label, _] : fields) w = std::max(w, std::string_view(label).size());
  for (auto& [label, path] : fields) {
    auto* x = at(v.as_object(), path);
    std::cout << std::format("{:<{}}  {}\n", label, w, x ? scalar(*x) : "-");
  }
}

std::string state_color(const std::string& s) {
  if (!g_color) return s;
  if (s == "running" || s == "alive" || s == "active" || s == "ok" || s == "healthy" || s == "resolved") return "\033[32m" + s + "\033[0m";
  if (s == "failed" || s == "dead" || s == "fail" || s == "critical" || s == "firing" || s == "revoked" || s == "degraded") return "\033[31m" + s + "\033[0m";
  if (s == "suspect" || s == "warn" || s == "warning" || s == "draining" || s == "stopped" || s == "acknowledged" || s == "expired") return "\033[33m" + s + "\033[0m";
  return s;
}
auto colored = [](const json::value& v, const json::object&) { return state_color(scalar(v)); };
auto time_col = [](const json::value& v, const json::object&) { return v.is_number() ? fmt_time(v.to_number<std::int64_t>()) : std::string("-"); };
auto age_col = [](const json::value& v, const json::object&) { return v.is_number() ? fmt_age(v.to_number<std::int64_t>()) : std::string("-"); };
auto bytes_col = [](const json::value& v, const json::object&) { return v.is_number() ? fmt_bytes(v.to_number<double>()) : std::string("-"); };
auto pct_col = [](const json::value& v, const json::object&) { return v.is_number() ? std::format("{:.1f}%", v.to_number<double>()) : std::string("-"); };
auto rate_col = [](const json::value& v, const json::object&) { return v.is_number() ? std::format("{:.1f}/s", v.to_number<double>()) : std::string("-"); };
auto ms_col = [](const json::value& v, const json::object&) { return v.is_number() ? std::format("{:.2f}ms", v.to_number<double>()) : std::string("-"); };

std::string read_secret(const std::string& prompt) {
  std::cerr << prompt;
  termios old{};
  bool tty = ::isatty(0) && ::tcgetattr(0, &old) == 0;
  if (tty) {
    auto noecho = old;
    noecho.c_lflag &= ~static_cast<tcflag_t>(ECHO);
    ::tcsetattr(0, TCSANOW, &noecho);
  }
  std::string s;
  std::getline(std::cin, s);
  if (tty) {
    ::tcsetattr(0, TCSANOW, &old);
    std::cerr << "\n";
  }
  while (!s.empty() && (s.back() == '\r' || s.back() == ' ')) s.pop_back();
  while (!s.empty() && s.front() == ' ') s.erase(s.begin());
  return s;
}

std::string q(const std::string& s) {  // URL-encode a query value
  std::string o;
  for (unsigned char c : s) {
    if (std::isalnum(c) || c == '-' || c == '_' || c == '.' || c == '~') o.push_back(static_cast<char>(c));
    else o += std::format("%{:02X}", c);
  }
  return o;
}

void usage() {
  std::cout << R"(rstratix - RStratix administration CLI

Authentication
  login --token <TOKEN|->  [--server URL] [--profile NAME] [--ca FILE] [--insecure]
  logout [--revoke]        whoami          context list | context use NAME

Cluster & nodes
  cluster list | status | inspect | health | members | events
  node list | inspect ID | status ID | health | drain ID | undrain ID | remove ID

Services (per node; add --node ID to target another node)
  service list | health | events | status NAME | inspect NAME
  service start|stop|restart|enable|disable|recover NAME [--cascade]

Messaging
  queue list | inspect NAME        stream list | inspect NAME
  topic list | inspect NAME        partition list [--stream S] | inspect STREAM-N
  consumer list | inspect ID       connection list | close ID
  group list | describe NAME

Resources & scaling (automatic unless you set limits; `config set KEY auto|unlimited|VALUE`)
  resources                        detected capacity, effective limits (+ why), usage, pressure
  scaling status | enable | disable  control loop, worker pools, consumer-scaling advice, decisions
  concurrency status               connections / workers / tasks vs limits, threads
  workers status                   queue consumers vs limit and recommended counts
  distribution status              cluster nodes by capacity (where new work should go)
  protection status                pressure per dimension, admission gates, rejection counters
  connections list                 open connections (first 1000; ?limit=N via the API)
  e.g. rstratix config set concurrency.max_connections 200000 | resources.memory.max_memory 4GB | max_tasks auto
Metrics & health
  metrics overview | throughput | latency | consumers | storage | replication | errors | tasks | connections | exec
  health                           (diagnostics summary for the node)

Logs
  logs [SERVICE] [--service S] [--node ID|all] [--component C] [--level L] [--since 1h] [--until 5m]
       [--search TEXT] [--trace-id ID] [--request-id ID] [--tail N] [--follow] [-o json]
  logs export --file FILE [filters]

Security
  token create --name N --role R [--role R2] [--ttl 30d] [--node ID] [--cluster C] [--ip CIDR] [--tenant T]
  token list [--all] | inspect ID | revoke ID | rotate ID [--grace 1h] | delete ID
  role list | create NAME --cap C [--cap C2] [--publish P] [--consume G] [--manage G] | delete NAME
  auth history [--failures] [--principal NAME] | sessions

Alerts & diagnostics
  alerts list [--all] | history | inspect ID | ack ID [--note TEXT] | resolve ID [--note TEXT]
  alerts rules | rule-set --json '{...}' | rule-delete ID
  alerts channels | channel-add NAME --url URL [--type webhook|log] [--min-severity S] | channel-test NAME | channel-delete NAME
  diagnostics [run] [--no-verify] | report [--file F] | crashes | connectivity

Configuration
  config get [KEY] | set KEY VALUE | validate        plugins        version

Tokens & users
  generate --token [--name N] [--role admin|readonly|operations|...] [--ttl 30d] [--choice 1-4]
  auth status | methods | configure | enable SURFACE [--methods token,password,mtls] | disable SURFACE [--optional]
  auth token list|inspect|revoke|rotate ...   (same as `token ...`)
  auth user add USER [--role R] [--service S] [--password-stdin] | list | inspect USER
  auth user permissions USER [--role R] [--cap C] [--service S] | passwd USER | disable USER | enable USER | delete USER

Server configuration (local file; default ./rstratix.conf or $RSTRATIX_CONFIG)
  config                     interactive editor (validate, back up, save)
  config init --profile standalone|cluster|production|management|custom [--file F] [--force]
  config file get [KEY] | set KEY VALUE | unset KEY | validate | backup | restore BACKUP   [--file F]
  config history | overrides | reset KEY | backup | backups | restore NAME    (running node)

Data backup (every file is checksummed)
  backup start [NAME] [--wait]                        of the running node, into its backup_dir
  backup status | list                                how it goes; what is in backup_dir
  backup create DIR [--data-dir D | --file CONF]      of a stopped node: copy the data directory
  backup verify DIR                                   re-read and check every file
  backup restore DIR [--data-dir D | --file CONF]     into an empty data directory
                 [--new-cluster [--replica-id N]]     one replica's backup becomes a new cluster of one

Encryption of stored data (docs/OPERATIONS.md)
  encryption new-key FILE         put a new master key into the file, before those it has
  encryption status               which keys the stored files need, and what is not encrypted

Lifecycle
  start [SERVICE...] [--file F]   start the local node (or start services on a running node)
  stop                            graceful shutdown of the node      dashboard open | url

Global flags: --context NAME  --server URL  --node ID  -o json|table  --wide
Environment:  RSTRATIX_URL  RSTRATIX_TOKEN  RSTRATIX_CONTEXT  RSTRATIX_CONFIG_DIR  RSTRATIX_CONFIG
)";
}

// ------------------------------------------------------------------ logs
void print_log(const json::object& r) {
  auto lvl = jsonu::str(r, "level");
  std::string lv = lvl;
  if (g_color) {
    if (lvl == "error") lv = "\033[31m" + lvl + "\033[0m";
    else if (lvl == "warn") lv = "\033[33m" + lvl + "\033[0m";
    else if (lvl == "debug" || lvl == "trace") lv = "\033[2m" + lvl + "\033[0m";
  }
  auto ts = jsonu::num<std::int64_t>(r, "ts_us");
  auto t = fmt_time(ts / 1000) + std::format(".{:03}", (ts / 1000) % 1000);
  std::string src = jsonu::str(r, "service") + (jsonu::str(r, "component").empty() ? "" : "/" + jsonu::str(r, "component"));
  std::string line = std::format("{} {:<5} {} {} {}", t, lv, jsonu::str(r, "node"), src, jsonu::str(r, "msg"));
  for (auto& [k, v] : jsonu::obj(r, "fields")) line += std::format(" {}={}", std::string(k), scalar(v));
  if (auto tr = jsonu::str(r, "trace_id"); !tr.empty()) line += (g_color ? " \033[2mtrace=" : " trace=") + tr + (g_color ? "\033[0m" : "");
  if (auto rq = jsonu::str(r, "request_id"); !rq.empty()) line += (g_color ? " \033[2mreq=" : " req=") + rq + (g_color ? "\033[0m" : "");
  std::cout << line << "\n";
}

std::string log_query(const Args& a, const std::string& svc) {
  std::string qs;
  auto add = [&](const char* k, const std::string& v) {
    if (!v.empty()) qs += std::format("{}{}={}", qs.empty() ? "?" : "&", k, q(v));
  };
  add("service", svc);
  add("component", a.get("component"));
  add("level", a.get("level"));
  add("since", a.get("since"));
  add("until", a.get("until"));
  add("search", a.get("search"));
  add("trace_id", a.get("trace-id"));
  add("request_id", a.get("request-id"));
  add("limit", a.get("tail", a.get("limit", "200")));
  return qs;
}

int cmd_logs(Api& api, const Args& a) {
  std::string svc = a.get("service");
  if (a.pos.size() > 1 && a.pos[1] != "export") svc = a.pos[1];
  if (a.pos.size() > 1 && a.pos[1] == "export") {
    auto file = a.get("file", "rstratix-logs.jsonl");
    auto qs = log_query(a, svc);
    auto v = api.call("GET", "/api/v1/logs/export" + qs);
    std::ofstream out(file);
    if (v.is_string()) out << v.as_string();
    else
      for (auto& r : v.as_object()["records"].as_array()) out << json::serialize(r) << "\n";
    std::cout << "wrote " << file << "\n";
    return 0;
  }
  auto target = a.get("node");
  std::map<std::string, std::uint64_t> seq;  // per node follow cursor
  auto fetch = [&](const std::string& node, const std::string& extra) {
    Api local = api;
    local.node = node;
    return local.call("GET", "/api/v1/logs" + log_query(a, svc) + extra);
  };
  auto first = fetch(target, "");
  auto& o = first.as_object();
  for (auto& r : o["records"].as_array()) want_json(a) ? (std::cout << json::serialize(r) << "\n", void()) : print_log(r.as_object());
  if (auto* ne = o.if_contains("node_errors"); ne && ne->is_array())
    for (auto& e : ne->as_array()) std::cerr << "warning: node " << jsonu::str(e.as_object(), "node") << ": " << jsonu::str(e.as_object(), "error") << "\n";
  if (!a.has("follow")) return 0;
  // Follow: poll each node with its own sequence cursor.
  std::vector<std::string> nodes;
  if (target == "all") {
    auto all = api.call("GET", "/api/v1/nodes");  // named: a member of a temporary dies before the loop body
    for (auto& n : all.as_array())
      if (jsonu::str(n.as_object(), "state") == "alive" || jsonu::str(n.as_object(), "state") == "draining") nodes.push_back(jsonu::str(n.as_object(), "node_id"));
  } else {
    nodes.push_back(target);
  }
  for (auto& n : nodes) seq[n] = 0;
  if (nodes.size() == 1) seq[nodes[0]] = jsonu::num<std::uint64_t>(o, "last_seq");
  else
    for (auto& n : nodes) seq[n] = jsonu::num<std::uint64_t>(fetch(n, "&limit=1&history=false").as_object(), "last_seq");
  while (!g_stop) {
    std::this_thread::sleep_for(std::chrono::milliseconds(700));
    for (auto& n : nodes) {
      auto v = fetch(n, std::format("&after_seq={}&history=false&limit=5000", seq[n]));
      auto& vo = v.as_object();
      for (auto& r : vo["records"].as_array()) want_json(a) ? (std::cout << json::serialize(r) << "\n", void()) : print_log(r.as_object());
      seq[n] = std::max(seq[n], jsonu::num<std::uint64_t>(vo, "last_seq"));
      std::cout.flush();
    }
  }
  return 0;
}

#ifdef __APPLE__
#define OPENER "open"
#else
#define OPENER "xdg-open"
#endif
#include "rstratix_ext.inc"
#include "rstratix_system.inc"

}  // namespace

int main(int argc, char** argv) {
  std::signal(SIGINT, [](int) { g_stop = true; });
  if (argc == 2 && (std::string_view(argv[1]) == "--version" || std::string_view(argv[1]) == "-V")) {
    std::cout << "rstratix " << RSTRATIX_VERSION << "\n";
    return 0;
  }
  auto a = parse(argc, argv);
  if (a.pos.empty() || a.has("help")) return usage(), a.pos.empty() ? 1 : 0;
  if (a.get("output") == "json") g_color = false;
  auto cmd = a.pos[0];
  auto sub = a.pos.size() > 1 ? a.pos[1] : std::string();
  auto arg = [&](std::size_t i, const char* what) -> std::string {
    if (a.pos.size() <= i) die(std::string("missing argument: ") + what + " (see rstratix --help)");
    return a.pos[i];
  };

  if (cmd == "generate") return cmd_generate(a);
  if (cmd == "config" && (sub.empty() || sub == "edit") && a.pos.size() <= 2 && !a.has("output")) return cmd_config_interactive(a);
  if (cmd == "config" && sub == "file") return cmd_config_file(a);
  if (cmd == "config" && sub == "init") return cmd_config_init(a);
  if (cmd == "install") return cmd_install(a);
  if (cmd == "uninstall") return cmd_uninstall(a);
  if (cmd == "component") return cmd_component(a);
  if (cmd == "backup" && sub != "start" && sub != "status" && sub != "list") return cmd_backup(a);
  if (cmd == "encryption" && sub == "new-key") return cmd_new_key(a);
  if (cmd == "update" || cmd == "upgrade") return cmd_update(a);
  if (cmd == "config" && sub == "show") {
    Args b = a;
    b.pos = {"config", "file", "get"};
    return cmd_config_file(b);
  }
  if (cmd == "config" && sub == "validate" && (a.has("file") || fs::exists(config_file_path(a)))) {
    Args b = a;
    b.pos = {"config", "file", "validate"};
    return cmd_config_file(b);
  }
  if (cmd == "version-cli") {
    std::cout << "rstratix CLI " << RSTRATIX_VERSION << "\n";
    return 0;
  }
  if (cmd == "context") {
    auto creds = load_creds();
    if (sub == "use") {
      creds["current"] = arg(2, "profile");
      save_creds(creds);
      std::cout << "current profile: " << a.pos[2] << "\n";
      return 0;
    }
    json::array rows;
    for (auto& [n, p] : jsonu::obj(creds, "profiles")) {
      auto po = p.as_object();
      rows.push_back(json::object{{"profile", std::string(n)}, {"current", std::string(n) == jsonu::str(creds, "current") ? "*" : ""},
                                  {"server", po["server"]}, {"principal", po["principal"]}, {"cluster", po["cluster"]},
                                  {"logged_in", po.contains("token") && !jsonu::str(po, "token").empty()}});
    }
    table(rows, {{"", "current"}, {"PROFILE", "profile"}, {"SERVER", "server"}, {"PRINCIPAL", "principal"}, {"CLUSTER", "cluster"}, {"LOGGED IN", "logged_in"}}, a);
    return 0;
  }
  if (cmd == "login") {
    auto p = profile(a);
    std::string tok = a.get("token");
    if (tok.empty() || tok == "-" || tok == "true") tok = read_secret("Paste access token: ");
    if (!tok.starts_with("rsx_") && !tok.starts_with("eyJ")) die("that does not look like an access token (expected rsx_..., or a JWT of the identity provider)");
    if (a.has("token") && a.get("token") != "-" && a.get("token") != "true")
      std::cerr << "note: tokens passed on the command line can end up in shell history; prefer `--token -`\n";
    p.token = tok;
    Api api{p, ""};
    auto who = api.call("GET", "/api/v1/whoami").as_object();
    auto creds = load_creds();
    auto profs = jsonu::obj(creds, "profiles");
    profs[p.name] = json::object{{"server", p.server},
                                 {"token", tok},
                                 {"ca", p.ca},
                                 {"insecure", p.insecure},
                                 {"principal", jsonu::str(who, "name")},
                                 {"token_id", jsonu::str(who, "token_id")},
                                 {"cluster", jsonu::str(who, "cluster")},
                                 {"logged_in_at", std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count()}};
    creds["profiles"] = std::move(profs);
    creds["current"] = p.name;
    save_creds(creds);
    std::cout << std::format("Logged in to {} (cluster {}, node {}) as {} [{}]\nToken {} stored in {} (mode 0600).\n", p.server,
                             jsonu::str(who, "cluster"), jsonu::str(who, "node_id"), jsonu::str(who, "name"),
                             scalar(who["roles"]), jsonu::str(who, "token_id").empty() ? "of the identity provider" : "rsx_" + jsonu::str(who, "token_id") + "_…",
                             cred_file().string());
    return 0;
  }
  if (cmd == "logout") {
    auto p = profile(a);
    if (a.has("revoke") && !p.token.empty()) {
      Api api{p, ""};
      auto who = api.call("GET", "/api/v1/whoami").as_object();
      auto id = jsonu::str(who, "token_id");
      if (!id.empty()) api.call("POST", "/api/v1/tokens/" + id + "/revoke");
      std::cout << (id.empty() ? "this token was not issued by RStratix: revoke it at the identity provider\n" : "token revoked on the server\n");
    }
    auto creds = load_creds();
    auto profs = jsonu::obj(creds, "profiles");
    if (auto* pr = profs.if_contains(p.name); pr && pr->is_object()) pr->as_object()["token"] = "";
    creds["profiles"] = std::move(profs);
    save_creds(creds);
    std::cout << "logged out of profile " << p.name << "\n";
    return 0;
  }

  Api api{profile(a), a.get("node")};
  auto& node_flag = api.node;

  if (cmd == "auth" && sub == "token") {  // `auth token X` == `token X`
    std::vector<char*> argv2;
    static std::vector<std::string> keep;
    keep.clear();
    keep.push_back(argv[0]);
    keep.push_back("token");
    for (std::size_t i = 2; i < a.pos.size(); ++i) keep.push_back(a.pos[i]);
    for (auto& [k, v] : a.flags) keep.push_back("--" + k + "=" + v);
    for (auto& k : keep) argv2.push_back(k.data());
    return main(static_cast<int>(argv2.size()), argv2.data());
  }
  if (cmd == "auth" && sub != "history" && sub != "sessions") return cmd_auth(api, a);
  if (cmd == "dashboard") return cmd_dashboard(api, a);
  if (cmd == "start" || cmd == "stop" || cmd == "restart" || cmd == "enable" || cmd == "disable" || cmd == "reload")
    return cmd_lifecycle(cmd, api, a);
  if (cmd == "status") return cmd_status(api, a);
  if (cmd == "version") return cmd_version(api, a);
  if (cmd == "recover") return cmd_recover(api, a);
  if (cmd == "logs") {  // structured log store when enabled, journald otherwise
    auto probe = api.call("GET", "/api/v1/logs?limit=1&history=false", {}, true);
    if (!(probe.is_object() && probe.as_object().contains("records")) && find_unit(a).exists) return cmd_journal_logs(a);
  }
  if (cmd == "config" && (sub == "history" || sub == "overrides" || sub == "backups")) {
    auto v = api.call("GET", "/api/v1/config/" + sub);
    if (sub == "history") return table(v, {{"TIME", "ts_ms", time_col}, {"ACTION", "action"}, {"KEY", "key"}, {"VALUE", "value"}, {"OLD", "old"}, {"BY", "by"}}, a), 0;
    if (sub == "backups") return table(v, {{"BACKUP", "name"}, {"BYTES", "bytes"}}, a, "(no backups)"), 0;
    return print_json(v), 0;
  }
  if (cmd == "encryption" && sub == "status") {
    auto v = api.call("GET", "/api/v1/encryption");
    if (a.get("output") == "json") return print_json(v), 0;
    auto& o = v.as_object();
    auto plain = jsonu::obj(o, "not_encrypted");
    std::cout << "new files are " << (o["enabled"] == true ? "encrypted" : "not encrypted") << "; files written before are " << (o["rewrite"] == true ? "written again (encryption_rewrite)" : "left as they are") << "\n"
              << "not encrypted: " << jsonu::num<std::uint64_t>(plain, "files") << " files, " << jsonu::num<std::uint64_t>(plain, "bytes") << " bytes\n";
    return table(o["keys"], {{"KEY", "key"}, {"CURRENT", "current"}, {"FILES", "files"}, {"BYTES", "bytes"}, {"MISSING", "missing"}}, a, "(no keys)"), 0;
  }
  if (cmd == "backup") {
    if (sub == "list")
      return table(api.call("GET", "/api/v1/backups"), {{"BACKUP", "name"}, {"CREATED", "created_ms", time_col}, {"FILES", "files"}, {"BYTES", "bytes"}, {"VERSION", "version"}, {"PROBLEM", "error"}}, a, "(no backups)"), 0;
    auto v = sub == "start" ? api.call("POST", "/api/v1/backups", json::object{{"name", a.pos.size() > 2 ? a.pos[2] : ""}}) : api.call("GET", "/api/v1/backups/status");
    while (a.has("wait") && (v.as_object()["state"] == "capturing" || v.as_object()["state"] == "copying")) {
      std::this_thread::sleep_for(std::chrono::milliseconds(500));
      v = api.call("GET", "/api/v1/backups/status");
    }
    print_json(v);
    return v.as_object()["state"] == "failed" ? 1 : 0;
  }
  if (cmd == "config" && sub == "reset") return api.call("DELETE", "/api/v1/config/overrides/" + arg(2, "key")), std::cout << "override removed\n", 0;
  if (cmd == "config" && sub == "backup") return print_json(api.call("POST", "/api/v1/config/backup")), 0;
  if (cmd == "config" && sub == "restore") return print_json(api.call("POST", "/api/v1/config/restore", json::object{{"name", arg(2, "backup name")}})), 0;
  if (cmd == "whoami") {
    auto v = api.call("GET", "/api/v1/whoami");
    kv(v, a, {{"Principal", "name"}, {"Roles", "roles"}, {"Method", "method"}, {"Token", "token_id"}, {"Tenant", "tenant"},
              {"Cluster", "cluster"}, {"Node", "node_id"}, {"Node scope", "nodes"}, {"Cluster scope", "clusters"},
              {"Capabilities", "capabilities"}, {"Auth required", "auth_required"}});
    return 0;
  }

  // ---------------------------------------------------------------- cluster
  if (cmd == "cluster") {
    if (sub == "list") {
      auto v = api.call("GET", "/api/v1/cluster");
      table(json::array{v}, {{"CLUSTER", "cluster_name"}, {"MODE", "mode"}, {"HEALTH", "health", colored}, {"MEMBERS", "members"},
                             {"COORDINATOR", "coordinator"}, {"CONSISTENT", "membership_consistent"}}, a);
      return 0;
    }
    if (sub == "status" || sub == "health" || sub.empty()) {
      auto v = api.call("GET", "/api/v1/cluster");
      kv(v, a, {{"Cluster", "cluster_name"}, {"Mode", "mode"}, {"Health", "health"}, {"Members", "members"}, {"States", "states"},
                {"Coordinator", "coordinator"}, {"This node", "self"}, {"Membership consistent", "membership_consistent"},
                {"Replication", "replication"}});
      if (sub == "health" && !want_json(a))
        table(api.call("GET", "/api/v1/nodes/health"), {{"NODE", "node_id"}, {"STATE", "state", colored}, {"HEALTHY", "healthy"},
                                                          {"FAILED SVCS", "services_failed"}, {"CPU", "cpu_pct", pct_col},
                                                          {"MEM", "memory_pct", pct_col}, {"DISK", "disk_used_pct", pct_col},
                                                          {"HEARTBEAT", "heartbeat_age_ms", age_col}}, a);
      return 0;
    }
    if (sub == "inspect") return print_json(api.call("GET", "/api/v1/cluster/inspect")), 0;
    if (sub == "members") {
      table(api.call("GET", "/api/v1/cluster/members"),
            {{"NODE", "node_id"}, {"STATE", "state", colored}, {"ROLE", "role"}, {"URL", "url"}, {"VERSION", "version"},
             {"UPTIME", "summary.uptime_s", [](const json::value& v, const json::object&) { return v.is_number() ? fmt_age(static_cast<std::int64_t>(v.to_number<double>() * 1000)) : std::string("-"); }},
             {"HEARTBEAT", "heartbeat_age_ms", age_col}, {"RTT", "rtt_ms", ms_col}}, a);
      return 0;
    }
    if (sub == "events") {
      table(api.call("GET", "/api/v1/cluster/events?limit=" + a.get("limit", "100")),
            {{"TIME", "ts_ms", time_col}, {"NODE", "node_id"}, {"EVENT", "event", colored}, {"DETAIL", "detail"}}, a);
      return 0;
    }
  }

  // ---------------------------------------------------------------- nodes
  if (cmd == "node") {
    if (sub == "list" || sub.empty()) {
      table(api.call("GET", "/api/v1/nodes"),
            {{"NODE", "node_id"}, {"STATE", "state", colored}, {"ROLE", "role"}, {"HOST", "summary.hostname"}, {"URL", "url"},
             {"CPU", "summary.cpu_pct", pct_col}, {"MEM", "summary.memory_pct", pct_col}, {"DISK", "summary.disk_used_pct", pct_col},
             {"CONNS", "summary.connections"}, {"IN/S", "summary.published_ps", rate_col}, {"HEARTBEAT", "heartbeat_age_ms", age_col}}, a);
      return 0;
    }
    if (sub == "health") {
      table(api.call("GET", "/api/v1/nodes/health"), {{"NODE", "node_id"}, {"STATE", "state", colored}, {"HEALTHY", "healthy"},
                                                        {"FAILED SVCS", "services_failed"}, {"CPU", "cpu_pct", pct_col},
                                                        {"MEM", "memory_pct", pct_col}, {"DISK", "disk_used_pct", pct_col},
                                                        {"HEARTBEAT", "heartbeat_age_ms", age_col}, {"LAST ERROR", "last_error"}}, a);
      return 0;
    }
    auto id = arg(2, "node id");
    if (sub == "inspect" || sub == "status") {
      node_flag = id;
      auto v = api.call("GET", "/api/v1/nodes/" + id);
      if (sub == "inspect" && want_json(a)) return print_json(v), 0;
      kv(v, a, {{"Node", "node_id"}, {"State", "state"}, {"Role", "role"}, {"Host", "hostname"}, {"PID", "pid"}, {"URL", "url"},
                {"Version", "version"}, {"Started", "started_at"}, {"Uptime (s)", "uptime_s"}, {"Draining", "draining"},
                {"Unclean previous shutdown", "unclean_previous_shutdown"}, {"CPUs", "cpus"}, {"RSS bytes", "rss_bytes"},
                {"Threads", "threads"}, {"Open FDs", "open_fds"}, {"FD limit", "fd_limit"}, {"Disk used %", "disk_used_pct"},
                {"Load", "load"}, {"TCP port", "tcp_port"}, {"HTTP port", "http_port"}, {"Services", "services"}});
      return 0;
    }
    if (sub == "drain" || sub == "undrain") {
      node_flag = id;
      auto v = api.call("POST", "/api/v1/nodes/" + id + "/" + sub);
      std::cout << "node " << id << (sub == "drain" ? " is draining (new connections refused, readiness 503)\n" : " accepts connections again\n");
      return 0;
    }
    if (sub == "remove") {
      if (!a.has("yes")) {
        std::cerr << "Remove node " << id << " from the cluster? Peers will ignore it until it restarts. [y/N] ";
        std::string ans;
        std::getline(std::cin, ans);
        if (ans != "y" && ans != "Y") return 1;
      }
      api.call("POST", "/api/v1/nodes/" + id + "/remove");
      std::cout << "node " << id << " removed\n";
      return 0;
    }
  }

  // ---------------------------------------------------------------- services
  if (cmd == "service") {
    if (sub == "list" || sub.empty()) {
      table(api.call("GET", "/api/v1/services"),
            {{"SERVICE", "name"}, {"TYPE", "type"}, {"STATUS", "status", colored}, {"HEALTHY", "healthy"}, {"NODE", "node"},
             {"PID", "pid"}, {"THREADS", "threads", [](const json::value& v, const json::object&) { return v.is_array() ? std::to_string(v.as_array().size()) : std::string("-"); }},
             {"CPU", "cpu_pct", pct_col}, {"RESTARTS", "restarts"}, {"STARTED", "started_at", time_col},
             {"HEARTBEAT", "last_heartbeat", [](const json::value& v, const json::object&) {
                if (!v.is_number() || v.to_number<std::int64_t>() == 0) return std::string("-");
                return fmt_age(std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count() - v.to_number<std::int64_t>()) + " ago";
              }},
             {"LAST ERROR", "last_error"}}, a);
      return 0;
    }
    if (sub == "health") {
      table(api.call("GET", "/api/v1/services/health"), {{"SERVICE", "name"}, {"NODE", "node"}, {"STATUS", "status", colored}, {"HEALTHY", "healthy"}, {"DETAIL", "detail"}}, a);
      return 0;
    }
    if (sub == "events") {
      table(api.call("GET", "/api/v1/services/events"), {{"TIME", "ts_ms", time_col}, {"SERVICE", "service"}, {"EVENT", "event", colored}, {"BY", "actor"}, {"DETAIL", "detail"}}, a);
      return 0;
    }
    auto name = arg(2, "service name");
    if (sub == "inspect") return print_json(api.call("GET", "/api/v1/services/" + name)), 0;
    if (sub == "status") {
      auto v = api.call("GET", "/api/v1/services/" + name);
      kv(v, a, {{"Service", "name"}, {"Type", "type"}, {"Node", "node"}, {"Status", "status"}, {"Healthy", "healthy"},
                {"Health", "health_detail"}, {"PID", "pid"}, {"Threads", "threads"}, {"CPU %", "cpu_pct"}, {"Restarts", "restarts"},
                {"Restart policy", "restart_policy"}, {"Started", "started_at"}, {"Stopped", "stopped_at"},
                {"Last heartbeat", "last_heartbeat"}, {"Last error", "last_error"}, {"Dependencies", "dependencies"},
                {"Dependents", "dependents"}, {"Config", "config"}, {"Details", "details"}});
      return 0;
    }
    if (sub == "start" || sub == "stop" || sub == "restart" || sub == "enable" || sub == "disable" || sub == "recover") {
      auto v = api.call("POST", "/api/v1/services/" + name + "/" + sub + (a.has("cascade") ? "?cascade=true" : ""));
      std::cout << std::format("{}: {} -> {}\n", name, sub, jsonu::str(v.as_object(), "status"));
      return 0;
    }
  }

  // ---------------------------------------------------------------- messaging
  if (cmd == "queue") {
    if (sub == "list" || sub.empty()) {
      table(api.call("GET", "/api/v1/queues"),
            {{"QUEUE", "config.name"}, {"DURABLE", "config.durable"}, {"READY", "ready"}, {"DELAYED", "delayed"}, {"UNACKED", "unacked"},
             {"CONSUMERS", "consumers"}, {"PUBLISHED", "published"}, {"ACKED", "acked"}, {"REDELIVERED", "redelivered"},
             {"DEAD", "dead_lettered"}, {"OLDEST", "oldest_ready_age_ms", age_col}, {"DLQ", "config.dead_letter_queue"}}, a);
      return 0;
    }
    if (sub == "inspect") return print_json(api.call("GET", "/api/v1/queues/" + arg(2, "queue") + "?inspect=true")), 0;
  }
  if (cmd == "stream") {
    if (sub == "list" || sub.empty()) {
      table(api.call("GET", "/api/v1/streams"),
            {{"STREAM", "config.name"}, {"SUBJECTS", "config.subjects"}, {"PARTITIONS", "partitions", [](const json::value& v, const json::object&) { return v.is_array() ? std::to_string(v.as_array().size()) : std::string("-"); }},
             {"STORAGE", "config.storage"}, {"MESSAGES", "messages"}, {"SIZE", "bytes", bytes_col}, {"RETENTION", "config.retention"},
             {"PUBLISHED", "published"}}, a);
      return 0;
    }
    if (sub == "inspect") return print_json(api.call("GET", "/api/v1/streams/" + arg(2, "stream"))), 0;
  }
  if (cmd == "topic") {
    if (sub == "list" || sub.empty()) {
      table(api.call("GET", "/api/v1/topics"),
            {{"TOPIC", "name"}, {"PARTITIONS", "partitions"}, {"REPLICATION", "replication_factor"}, {"MESSAGES", "messages"},
             {"SIZE", "bytes", bytes_col}, {"RETENTION", "retention"}, {"COMPACT", "compact"}, {"SUBJECTS", "subjects"}}, a);
      return 0;
    }
    if (sub == "inspect") return print_json(api.call("GET", "/api/v1/topics/" + arg(2, "topic"))), 0;
  }
  if (cmd == "partition") {
    if (sub == "list" || sub.empty()) {
      table(api.call("GET", "/api/v1/partitions" + (a.has("stream") ? "?stream=" + q(a.get("stream")) : std::string())),
            {{"PARTITION", "id"}, {"LEADER", "leader"}, {"REPLICAS", "replicas"}, {"ISR", "in_sync_replicas"}, {"START", "start_offset"},
             {"END", "end_offset"}, {"MESSAGES", "messages"}, {"SIZE", "bytes", bytes_col},
             {"GROUP LAG", "consumer_groups", [](const json::value& v, const json::object&) {
                std::string s;
                if (v.is_array())
                  for (auto& g : v.as_array()) s += (s.empty() ? "" : ",") + jsonu::str(g.as_object(), "group") + "=" + std::to_string(jsonu::num<std::uint64_t>(g.as_object(), "lag"));
                return s.empty() ? std::string("-") : s;
              }}}, a);
      return 0;
    }
    if (sub == "inspect") return print_json(api.call("GET", "/api/v1/partitions/" + arg(2, "partition id (stream-N)"))), 0;
  }
  if (cmd == "consumer") {
    if (sub == "list" || sub.empty()) {
      table(api.call("GET", "/api/v1/consumers"),
            {{"ID", "id"}, {"KIND", "kind"}, {"STATE", "state", colored}, {"QUEUE/GROUP/SUBJECT", "queue",
                [](const json::value& v, const json::object& r) {
                  if (v.is_string()) return std::string(v.as_string());
                  if (auto g = jsonu::str(r, "group"); !g.empty()) return g;
                  return jsonu::str(r, "subject");
                }},
             {"CONN", "connection_id"}, {"REMOTE", "remote"}, {"PRINCIPAL", "principal"}, {"IN-FLIGHT", "in_flight"},
             {"PREFETCH", "prefetch"}, {"DELIVERED", "delivered"}, {"ACKED", "acked"}, {"NACKED", "nacked"}, {"TIMEOUTS", "timeouts"}}, a);
      return 0;
    }
    if (sub == "inspect") return print_json(api.call("GET", "/api/v1/consumers/" + q(arg(2, "consumer id")))), 0;
  }
  // ------------------------------------------------ resources, scaling, protection
  if (cmd == "resources" || cmd == "scaling" || cmd == "concurrency" || cmd == "workers" || cmd == "distribution" || cmd == "protection") {
    auto pct_col = [](const json::value& v, const json::object&) { return v.is_number() ? std::format("{:.1f}%", v.to_number<double>()) : std::string("-"); };
    auto lim_col = [](const json::value& v, const json::object&) { return v.is_null() ? std::string("unlimited") : scalar(v); };
    auto limits_table = [&](const json::object& lim) {
      json::array rows;
      for (auto& [n, l] : lim) {
        auto r = l.as_object();
        r["name"] = n;
        rows.push_back(std::move(r));
      }
      table(rows, {{"LIMIT", "name"}, {"EFFECTIVE", "value", lim_col}, {"SOURCE", "source"}, {"CONFIGURED", "configured"}, {"REASON", "reason"},
                   {"WARNING", "warning"}}, a);
    };
    if (cmd == "scaling" && (sub == "enable" || sub == "disable")) {
      auto v = api.call("PUT", "/api/v1/config/resources_auto_scaling", json::object{{"value", sub == "enable" ? "true" : "false"}});
      std::cout << "automatic resource management " << (sub == "enable" ? "enabled" : "disabled")
                << (sub == "disable" ? " (only limits you configured are enforced; pressure is still reported)" : "") << "\n";
      return 0;
    }
    if (!sub.empty() && sub != "status" && sub != "list") die("usage: rstratix " + cmd + (cmd == "scaling" ? " status|enable|disable" : " [status]"));
    if (cmd == "resources") {
      auto v = api.call("GET", "/api/v1/resources");
      if (want_json(a)) return print_json(v), 0;
      auto& o = v.as_object();
      std::cout << "Detected capacity\n";
      kv(o["detected"], a, {{"Cores online / allowed", "cores_online"}, {"Cores allowed", "cores_allowed"}, {"CPU quota (cores)", "cpu_quota_cores"},
                            {"Memory total", "memory_total"}, {"Memory available", "memory_available"}, {"cgroup memory max", "cgroup_memory_max"},
                            {"Disk total", "disk_total"}, {"Disk available", "disk_available"}, {"File descriptors (soft)", "fd_soft"},
                            {"File descriptors (hard)", "fd_hard"}, {"fs.nr_open", "nr_open"}, {"Ephemeral ports", "port_range"}, {"somaxconn", "somaxconn"}});
      std::cout << "\nEffective limits (automatic scaling: " << scalar(o["auto_scaling"]) << ")\n";
      limits_table(o["limits"].as_object());
      std::cout << "\nUsage\n";
      kv(o["usage"], a, {{"CPU % (of one core)", "cpu_pct"}, {"CPU % of core budget", "cpu_pct_of_budget"}, {"RSS bytes", "rss_bytes"},
                         {"Memory % of budget", "memory_pct"}, {"Connections", "connections"}, {"Connections % of limit", "connections_pct"},
                         {"Bytes per connection", "bytes_per_connection"}, {"File descriptors", "fds_used"}, {"Disk used %", "disk_used_pct"},
                         {"Workers (consumers)", "workers"}, {"Tasks pending", "tasks_pending"}, {"Net in B/s", "net_in_bps"}, {"Net out B/s", "net_out_bps"}});
      std::cout << "\nPressure\n";
      kv(o["pressure"], a, {{"Overall", "overall"}, {"Memory", "memory"}, {"CPU", "cpu"}, {"Disk", "disk"}, {"File descriptors", "fds"},
                            {"Connections", "connections"}, {"Network", "network"}, {"Disk latency", "disk_latency"}, {"Replica lag", "replica_lag"}});
      return 0;
    }
    if (cmd == "scaling") {
      auto v = api.call("GET", "/api/v1/scaling");
      if (want_json(a)) return print_json(v), 0;
      auto& o = v.as_object();
      kv(v, a, {{"Automatic scaling", "auto_scaling"}, {"Control interval ms", "interval_ms"}, {"Cooldown ms", "cooldown_ms"},
                {"Hysteresis %", "hysteresis_pct"}, {"Core budget", "core_budget"}, {"I/O threads", "io_threads"}});
      json::array pools;
      for (auto& [n, p] : o["pools"].as_object()) {
        auto r = p.as_object();
        r["pool"] = n;
        pools.push_back(std::move(r));
      }
      std::cout << "\n";
      table(pools, {{"POOL", "pool"}, {"THREADS", "threads"}, {"MIN", "min_threads"}, {"MAX", "max_threads"}, {"GROWTH", "growth"},
                    {"QUEUED", "queued"}, {"RUNNING", "running"}, {"COMPLETED", "completed"}, {"REJECTED", "rejected"}}, a);
      std::cout << "\nConsumer scaling (recommendations for your workers; also metric rstratix_queue_desired_consumers)\n";
      table(o["consumers"], {{"QUEUE", "queue"}, {"CONSUMERS", "consumers"}, {"DESIRED", "desired"}, {"BACKLOG", "backlog"},
                             {"IN/s", "arrival_ps"}, {"ACK/s", "ack_ps"}, {"PROC ms", "avg_processing_ms"}, {"UTIL", "utilization_pct", pct_col},
                             {"REASON", "reason"}}, a, "(no queues)");
      std::cout << "\nRecent decisions\n";
      table(o["decisions"], {{"TIME", "ts_ms", time_col}, {"KIND", "kind"}, {"MESSAGE", "message"}}, a, "(none)");
      return 0;
    }
    if (cmd == "concurrency") {
      auto v = api.call("GET", "/api/v1/concurrency");
      if (want_json(a)) return print_json(v), 0;
      kv(v, a, {{"Automatic scaling", "auto_scaling"}, {"Connections active", "connections.active"}, {"Connections limit", "connections.limit.value"},
                {"  source", "connections.limit.source"}, {"  reason", "connections.limit.reason"}, {"  warning", "connections.limit.warning"},
                {"Bytes per connection", "connections.bytes_per_connection"}, {"Workers active", "workers.active"},
                {"Workers limit", "workers.limit.value"}, {"Tasks pending", "tasks.pending"}, {"Tasks limit", "tasks.limit.value"},
                {"Core budget", "cores.value"}, {"I/O threads", "io_threads"}, {"Blocking threads (max)", "blocking_threads.value"},
                {"Pressure", "pressure.overall"}});
      return 0;
    }
    if (cmd == "workers") {
      auto v = api.call("GET", "/api/v1/workers");
      if (want_json(a)) return print_json(v), 0;
      kv(v, a, {{"Workers (queue consumers)", "workers"}, {"Limit", "limit.value"}, {"Source", "limit.source"}, {"Reason", "limit.reason"}});
      std::cout << "\n";
      table(v.as_object()["consumers"], {{"QUEUE", "queue"}, {"CONSUMERS", "consumers"}, {"DESIRED", "desired"}, {"BACKLOG", "backlog"},
                                         {"UTIL", "utilization_pct", pct_col}, {"REASON", "reason"}}, a, "(no queues)");
      return 0;
    }
    if (cmd == "distribution") {
      auto v = api.call("GET", "/api/v1/distribution");
      if (want_json(a)) return print_json(v), 0;
      table(v.as_object()["nodes"], {{"NODE", "node_id"}, {"STATE", "state", colored}, {"SELF", "self"}, {"CAPACITY", "capacity_score"},
                                     {"PRESSURE", "pressure", colored}, {"CONNECTIONS", "connections"}, {"MAX CONN", "max_connections", lim_col},
                                     {"CPU %", "cpu_pct", pct_col}, {"MEM %", "memory_pct", pct_col}}, a);
      std::cout << "\nstrategy: " << scalar(v.as_object()["strategy"]) << "\n";
      return 0;
    }
    auto v = api.call("GET", "/api/v1/protection");  // protection
    if (want_json(a)) return print_json(v), 0;
    auto& o = v.as_object();
    kv(v, a, {{"State", "state"}, {"Policy", "policy"}, {"New connections", "actions.connections"}, {"Publishing", "actions.publish"},
              {"Publish delay ms", "actions.publish_delay_ms"}, {"Background work", "actions.background"}, {"Pool growth", "actions.blocking_pool_growth"},
              {"Connections rejected", "counters.connections_rejected"}, {"Publishes delayed", "counters.publishes_delayed"},
              {"Publishes rejected", "counters.publishes_rejected"}, {"Tasks rejected", "counters.tasks_rejected"},
              {"Workers rejected", "counters.workers_rejected"}});
    json::array dims;
    for (auto& [n, d] : o["dimensions"].as_object()) {
      auto r = d.as_object();
      r["dimension"] = n;
      dims.push_back(std::move(r));
    }
    std::cout << "\n";
    table(dims, {{"DIMENSION", "dimension"}, {"LEVEL", "level", colored}, {"VALUE", "value_pct", pct_col}, {"ELEVATED AT", "high_pct", pct_col},
                 {"CRITICAL AT", "critical_pct", pct_col}, {"NOTE", "note"}}, a);
    return 0;
  }
  if (cmd == "connection" || cmd == "connections") {
    if (sub == "list" || sub.empty()) {
      table(api.call("GET", "/api/v1/connections"),
            {{"ID", "id"}, {"STATE", "state", colored}, {"CHANNEL", "channel"}, {"REMOTE", "remote"}, {"PRINCIPAL", "principal"},
             {"CLIENT", "client_id"}, {"SINCE", "connected_at", time_col}, {"IN", "bytes_in", bytes_col}, {"OUT", "bytes_out", bytes_col},
             {"SUBS", "subscriptions"}, {"CLOSE REASON", "close_reason"}}, a);
      return 0;
    }
    if (sub == "close") {
      api.call("DELETE", "/api/v1/connections/" + arg(2, "connection id"));
      std::cout << "connection closed\n";
      return 0;
    }
  }
  if (cmd == "group") {
    if (sub == "list" || sub.empty()) return table(api.call("GET", "/api/v1/groups"), {{"GROUP", "group"}, {"MEMBERS", "members"}, {"GENERATION", "generation"}}, a), 0;
    if (sub == "describe") return print_json(api.call("GET", "/api/v1/groups/" + arg(2, "group"))), 0;
  }

  // ---------------------------------------------------------------- metrics & health
  if (cmd == "metrics") {
    auto view = sub.empty() ? std::string("overview") : sub;
    auto v = api.call("GET", "/api/v1/metrics/" + view);
    if (want_json(a)) return print_json(v), 0;
    auto& o = v.as_object();
    if (view == "overview") {
      kv(v, a, {{"Node", "node"}, {"Uptime (s)", "uptime_s"}, {"CPU % (process)", "process.cpu_pct"}, {"RSS bytes", "process.rss_bytes"},
                {"Memory % of limit", "memory_pct"}, {"Disk used %", "disk.used_pct"}, {"Published/s", "messages.published_ps"},
                {"Consumed/s", "messages.consumed_ps"}, {"Acked/s", "messages.acked_ps"}, {"Failed/s", "messages.failed_ps"},
                {"Publish p99 ms", "latency.publish.p99_ms"}, {"Delivery p99 ms", "latency.delivery.p99_ms"},
                {"Connections open", "connections.open"}, {"Connections rejected", "connections.rejected_total"},
                {"Queue depth", "queues.depth"}, {"Unacked", "queues.unacked"}, {"Tasks pending/running/completed/failed", "tasks"},
                {"Workers", "workers"}, {"Streams", "streams"}, {"Errors total", "errors.total"}, {"Services", "services"},
                {"Cluster", "cluster"}});
    } else if (view == "latency") {
      json::array rows;
      for (auto* k : {"publish", "delivery", "processing"})
        if (auto* x = o.if_contains("latency"); x && x->as_object().contains(k)) {
          auto r = x->as_object().at(k).as_object();
          r["metric"] = k;
          rows.push_back(r);
        }
      if (auto* f = o.if_contains("fsync")) {
        auto r = f->as_object();
        r["metric"] = "fsync (lifetime)";
        rows.push_back(r);
      }
      table(rows, {{"METRIC", "metric"}, {"COUNT", "count"}, {"AVG", "avg_ms", ms_col}, {"P50", "p50_ms", ms_col}, {"P95", "p95_ms", ms_col}, {"P99", "p99_ms", ms_col}, {"P99.9", "p999_ms", ms_col}, {"P99.99", "p9999_ms", ms_col}}, a);
    } else if (view == "exec") {
      json::array pools, wls;
      for (auto& [name, p] : o["pools"].as_object()) {
        auto r = p.as_object();
        r["pool"] = name;
        pools.push_back(std::move(r));
      }
      table(pools, {{"POOL", "pool"}, {"THREADS", "threads"}, {"QUEUED", "queued"}, {"RUNNING", "running"}, {"COMPLETED", "completed"},
                    {"REJECTED", "rejected"}, {"AVG WAIT us", "avg_wait_us"}, {"AVG RUN us", "avg_run_us"}, {"WRITES/FSYNC", "writes_per_fdatasync"},
                    {"AVG FSYNC us", "avg_sync_us"}}, a);
      for (auto& [name, w] : o["workloads"].as_object()) {
        auto r = w.as_object();
        r["workload"] = name;
        wls.push_back(std::move(r));
      }
      std::cout << "\n";
      table(wls, {{"WORKLOAD", "workload"}, {"POOL", "pool"}, {"DEFAULT", "default_pool"}, {"COUNT", "count"}, {"REJECTED", "rejected"},
                  {"DESCRIPTION", "description"}}, a);
      if (auto* c = o.if_contains("compute")) std::cout << "\ncompute engine: " << json::serialize(*c) << "\n";
    } else if (view == "consumers") {
      kv(v, a, {{"Consumers", "consumers"}, {"Workers", "workers"}, {"Tasks", "tasks"}});
      table(o["group_lag"], {{"GROUP", "group"}, {"STREAM", "stream"}, {"PARTITION", "partition"}, {"LAG", "lag"}}, a, "(no consumer groups)");
    } else if (view == "storage") {
      kv(v, a, {{"Data volume", "disk.path"}, {"Disk used %", "disk.used_pct"}, {"Disk available", "disk.available"},
                {"Read B/s", "disk.read_bps"}, {"Write B/s", "disk.write_bps"}, {"Log files bytes", "log_files_bytes"}});
      table(o["per_stream"], {{"STREAM", "stream"}, {"STORAGE", "storage"}, {"PARTITIONS", "partitions"}, {"MESSAGES", "messages"},
                              {"SIZE", "bytes", bytes_col}, {"RETENTION BYTES", "retention_bytes"}, {"RETENTION", "retention_ms", age_col}}, a, "(no streams)");
    } else {
      print_json(v);
    }
    return 0;
  }
  if (cmd == "health" || cmd == "diagnostics") {
    if (cmd == "diagnostics" && sub == "report") {
      auto v = api.call("GET", "/api/v1/diagnostics/report");
      auto file = a.get("file", "rstratix-diagnostics.json");
      std::ofstream(file) << json::serialize(v);
      std::cout << "diagnostic report written to " << file << "\n";
      return 0;
    }
    if (cmd == "diagnostics" && sub == "crashes") {
      table(api.call("GET", "/api/v1/diagnostics/crashes"), {{"FILE", "file"}, {"SIGNAL", "signal"}, {"WHEN", "modified_ms", time_col}, {"BYTES", "bytes"}}, a, "(no crash reports)");
      return 0;
    }
    if (cmd == "diagnostics" && sub == "connectivity") {
      table(api.call("GET", "/api/v1/diagnostics/connectivity"), {{"NODE", "node_id"}, {"URL", "url"}, {"STATE", "state", colored}, {"REACHABLE", "reachable"}, {"RTT", "rtt_ms", ms_col}, {"ERROR", "error"}}, a, "(no peers)");
      return 0;
    }
    bool verify = (cmd == "diagnostics" && !a.has("no-verify")) || a.has("deep");
    auto v = api.call("GET", std::string("/api/v1/diagnostics?verify_storage=") + (verify ? "true" : "false") + "&probe_peers=true");
    if (want_json(a)) return print_json(v), 0;
    auto& o = v.as_object();
    std::cout << std::format("Node {}: {}  ({:.0f} ms)\n\n", jsonu::str(o, "node"), state_color(jsonu::str(o, "status")), jsonu::num<double>(o, "duration_ms"));
    for (auto& c : o["checks"].as_array()) {
      auto& co = c.as_object();
      auto st = jsonu::str(co, "status");
      std::cout << std::format("  {:<8} {:<20} {}\n", state_color(st), jsonu::str(co, "check"), jsonu::str(co, "summary"));
      if (st != "ok") {
        if (auto rc = jsonu::str(co, "root_cause"); !rc.empty()) std::cout << "           cause: " << rc << "\n";
        if (auto fx = jsonu::str(co, "recommendation"); !fx.empty()) std::cout << "           fix:   " << fx << "\n";
      }
    }
    return jsonu::str(o, "status") == "fail" ? 2 : 0;
  }

  // ---------------------------------------------------------------- logs
  if (cmd == "logs") return cmd_logs(api, a);

  // ---------------------------------------------------------------- tokens / roles / auth
  if (cmd == "token") {
    if (sub == "list" || sub.empty()) {
      table(api.call("GET", std::string("/api/v1/tokens") + (a.has("all") ? "?all=true" : "")),
            {{"ID", "id"}, {"NAME", "name"}, {"STATUS", "status", colored}, {"ROLES", "roles"}, {"NODES", "nodes"}, {"IPS", "ip_allow"},
             {"CREATED", "created_at", time_col}, {"EXPIRES", "expires_at", time_col}, {"LAST USED", "last_used_at", time_col},
             {"USES", "use_count"}, {"BY", "created_by"}}, a);
      return 0;
    }
    if (sub == "create") {
      json::object body{{"name", a.get("name")}, {"description", a.get("description")}, {"roles", jsonu::to_array(a.all("role"))},
                        {"nodes", jsonu::to_array(a.all("node-scope"))}, {"clusters", jsonu::to_array(a.all("cluster"))},
                        {"ip_allow", jsonu::to_array(a.all("ip"))}, {"tenant", a.get("tenant")}, {"ttl", a.get("ttl")}};
      Api plain = api;
      plain.node.clear();
      auto v = plain.call("POST", "/api/v1/tokens", body);
      if (want_json(a)) return print_json(v), 0;
      auto& o = v.as_object();
      std::cout << std::format("Created token {} ({}) roles={} expires={}\n\n  {}\n\n{}\n", jsonu::str(o, "id"), jsonu::str(o, "name"),
                               scalar(o["roles"]), fmt_time(jsonu::num<std::int64_t>(o, "expires_at")), jsonu::str(o, "token"),
                               "Copy it now: it cannot be shown again. Use it with `rstratix login --token -`.");
      return 0;
    }
    auto id = arg(2, "token id");
    if (sub == "inspect") return kv(api.call("GET", "/api/v1/tokens/" + id), a, {{"ID", "id"}, {"Name", "name"}, {"Status", "status"}, {"Roles", "roles"}, {"Description", "description"}, {"Clusters", "clusters"}, {"Nodes", "nodes"}, {"IP allow", "ip_allow"}, {"Tenant", "tenant"}, {"Created", "created_at"}, {"Created by", "created_by"}, {"Expires", "expires_at"}, {"Revoked", "revoked_at"}, {"Revoked by", "revoked_by"}, {"Rotated from", "rotated_from"}, {"Last used", "last_used_at"}, {"Last IP", "last_ip"}, {"Uses", "use_count"}}), 0;
    if (sub == "revoke") {
      auto v = api.call("POST", "/api/v1/tokens/" + id + "/revoke");
      std::cout << std::format("token {} revoked ({} live session(s) closed)\n", id, jsonu::num<int>(v.as_object(), "sessions_closed"));
      return 0;
    }
    if (sub == "delete") return api.call("DELETE", "/api/v1/tokens/" + id), std::cout << "token record deleted\n", 0;
    if (sub == "rotate") {
      std::int64_t grace = 0;
      if (auto g = a.get("grace"); !g.empty()) {
        auto n = std::stoll(g);
        grace = g.ends_with("h") ? n * 3'600'000 : g.ends_with("m") ? n * 60'000 : g.ends_with("s") ? n * 1000 : n;
      }
      auto v = api.call("POST", "/api/v1/tokens/" + id + "/rotate", json::object{{"grace_ms", grace}});
      auto& o = v.as_object();
      std::cout << std::format("Rotated {} -> {}{}\n\n  {}\n\nCopy it now: it cannot be shown again.\n", id, jsonu::str(o, "id"),
                               grace ? std::format(" (old token valid for {} more)", fmt_age(grace)) : std::string(" (old token revoked)"), jsonu::str(o, "token"));
      return 0;
    }
  }
  if (cmd == "role") {
    if (sub == "list" || sub.empty()) {
      table(api.call("GET", "/api/v1/roles"), {{"ROLE", "name"}, {"BUILTIN", "builtin"}, {"ADMIN", "permissions.admin"},
                                                {"CAPABILITIES", "permissions.capabilities"}, {"DESCRIPTION", "description"}}, a);
      return 0;
    }
    if (sub == "create") {
      json::object perms{{"capabilities", jsonu::to_array(a.all("cap"))}, {"publish", jsonu::to_array(a.all("publish"))},
                         {"subscribe", jsonu::to_array(a.all("subscribe"))}, {"consume", jsonu::to_array(a.all("consume"))},
                         {"manage", jsonu::to_array(a.all("manage"))}};
      api.call("POST", "/api/v1/roles", json::object{{"name", arg(2, "role name")}, {"description", a.get("description")}, {"permissions", perms}});
      std::cout << "role " << a.pos[2] << " saved\n";
      return 0;
    }
    if (sub == "delete") return api.call("DELETE", "/api/v1/roles/" + arg(2, "role")), std::cout << "role deleted\n", 0;
  }
  if (cmd == "auth") {
    if (sub == "history") {
      std::string qs = "?limit=" + a.get("limit", "100");
      if (a.has("failures")) qs += "&failures=true";
      if (a.has("principal")) qs += "&principal=" + q(a.get("principal"));
      table(api.call("GET", "/api/v1/auth/history" + qs),
            {{"TIME", "ts_ms", time_col}, {"RESULT", "success", [](const json::value& v, const json::object&) { return state_color(v.is_bool() && v.as_bool() ? "ok" : "fail"); }},
             {"PRINCIPAL", "principal"}, {"METHOD", "method"}, {"TOKEN", "token_id"}, {"IP", "ip"}, {"CHANNEL", "channel"}, {"REASON", "reason"}}, a);
      return 0;
    }
    if (sub == "sessions") {
      table(api.call("GET", "/api/v1/auth/sessions"),
            {{"CONN", "id"}, {"PRINCIPAL", "principal"}, {"TOKEN", "token_id"}, {"CHANNEL", "channel"}, {"REMOTE", "remote"},
             {"SINCE", "connected_at", time_col}, {"STATE", "state", colored}}, a);
      return 0;
    }
  }

  // ---------------------------------------------------------------- alerts
  if (cmd == "alerts") {
    std::vector<Col> inc_cols = {{"ID", "id"}, {"SEVERITY", "severity", colored}, {"STATUS", "status", colored}, {"RULE", "rule_name"},
                                 {"TARGET", "target"}, {"NODE", "node"}, {"VALUE", "value"}, {"STARTED", "started_at", time_col},
                                 {"ACKED BY", "acked_by"}, {"RESOLVED", "resolved_at", time_col}};
    if (sub == "list" || sub.empty()) return table(api.call("GET", std::string("/api/v1/alerts") + (a.has("all") ? "?all=true" : "")), inc_cols, a, "(no active incidents)"), 0;
    if (sub == "history") return table(api.call("GET", "/api/v1/alerts/history?limit=" + a.get("limit", "100")), inc_cols, a), 0;
    if (sub == "rules") {
      auto v = api.call("GET", "/api/v1/alerts/rules");
      table(v.as_object()["rules"], {{"ID", "id"}, {"TYPE", "type"}, {"CONDITION", "comparator", [](const json::value& v, const json::object& r) {
                                        return scalar(v) + " " + scalar(r.at("threshold")) + " for " + fmt_age(jsonu::num<std::int64_t>(r, "for_ms"));
                                      }},
                                      {"SEVERITY", "severity", colored}, {"SELECTOR", "selector"}, {"CHANNELS", "channels"}, {"ENABLED", "enabled"}}, a);
      return 0;
    }
    if (sub == "rule-set") {
      boost::system::error_code ec;
      auto j = json::parse(a.get("json"), ec);
      if (ec || !j.is_object()) die("--json must be a rule object");
      api.call("POST", "/api/v1/alerts/rules", j.as_object());
      std::cout << "rule saved\n";
      return 0;
    }
    if (sub == "rule-delete") return api.call("DELETE", "/api/v1/alerts/rules/" + arg(2, "rule id")), std::cout << "rule deleted\n", 0;
    if (sub == "channels") return table(api.call("GET", "/api/v1/alerts/channels"), {{"CHANNEL", "name"}, {"TYPE", "type"}, {"URL", "url"}, {"MIN SEVERITY", "min_severity"}, {"ENABLED", "enabled"}}, a), 0;
    if (sub == "channel-add") {
      json::object c{{"name", arg(2, "channel name")}, {"type", a.get("type", "webhook")}, {"url", a.get("url")}, {"min_severity", a.get("min-severity", "info")}};
      json::object h;
      for (auto& kvp : a.all("header")) {
        auto eq = kvp.find('=');
        if (eq != std::string::npos) h[kvp.substr(0, eq)] = kvp.substr(eq + 1);
      }
      c["headers"] = std::move(h);
      api.call("POST", "/api/v1/alerts/channels", c);
      std::cout << "channel saved\n";
      return 0;
    }
    if (sub == "channel-test") return print_json(api.call("POST", "/api/v1/alerts/channels/" + arg(2, "channel") + "/test")), 0;
    if (sub == "channel-delete") return api.call("DELETE", "/api/v1/alerts/channels/" + arg(2, "channel")), std::cout << "channel deleted\n", 0;
    auto id = arg(2, "incident id");
    if (sub == "inspect") return print_json(api.call("GET", "/api/v1/alerts/" + id)), 0;
    if (sub == "ack" || sub == "resolve") {
      api.call("POST", "/api/v1/alerts/" + id + "/" + sub, json::object{{"note", a.get("note")}});
      std::cout << "incident " << id << (sub == "ack" ? " acknowledged\n" : " resolved\n");
      return 0;
    }
  }

  // ---------------------------------------------------------------- config / plugins
  if (cmd == "config") {
    if (sub == "get" || sub.empty()) {
      auto v = api.call("GET", "/api/v1/config");
      auto& o = v.as_object();
      if (a.pos.size() > 2) {
        auto key = a.pos[2];
        auto& vals = o["values"].as_object();
        if (!vals.contains(key)) die("unknown key " + key);
        std::cout << scalar(vals[key]) << "\n";
        return 0;
      }
      if (want_json(a)) return print_json(v), 0;
      json::array rows;
      for (auto& k : o["keys"].as_array()) {
        auto ko = k.as_object();
        ko["value"] = o["values"].as_object().contains(jsonu::str(ko, "name")) ? o["values"].as_object()[jsonu::str(ko, "name")] : json::value("-");
        rows.push_back(ko);
      }
      table(rows, {{"KEY", "name"}, {"VALUE", "value"}, {"RUNTIME", "dynamic", [](const json::value& v, const json::object&) { return v.is_bool() && v.as_bool() ? std::string("yes") : std::string("restart"); }}, {"DESCRIPTION", "description"}}, a);
      return 0;
    }
    if (sub == "set") {
      auto v = api.call("PUT", "/api/v1/config/" + arg(2, "key"), json::object{{"value", arg(3, "value")}});
      std::cout << std::format("{} = {}\n", a.pos[2], scalar(v.as_object().contains("value") ? v.as_object()["value"] : json::value(a.pos[3])));
      // Resource limits: show what is actually in effect, and why (a request may exceed
      // what the machine allows, e.g. more connections than file descriptors).
      static const std::map<std::string, std::string> limit_of = {
          {"max_connections", "connections"}, {"max_workers", "workers"}, {"max_tasks", "tasks"}, {"max_cores", "cores"},
          {"max_memory", "memory"}, {"exec_blocking_threads", "blocking_threads"}};
      auto key = a.pos[2];
      if (auto d = key.rfind('.'); d != std::string::npos) key = key.substr(d + 1);
      if (key == "max_connections_per_node") key = "max_connections";
      if (auto it = limit_of.find(key); it != limit_of.end()) {
        auto r = api.call("GET", "/api/v1/resources");
        if (auto* l = at(r.as_object(), "limits." + it->second); l && l->is_object()) {
          auto& lo = l->as_object();
          std::cout << std::format("effective {}: {} ({}) - {}\n", it->second, lo.at("value").is_null() ? std::string("unlimited") : scalar(lo.at("value")),
                                   jsonu::str(lo, "source"), jsonu::str(lo, "reason"));
          if (auto w = jsonu::str(lo, "warning"); !w.empty()) std::cout << "warning: " << w << "\n";
        }
      }
      return 0;
    }
    if (sub == "validate") {
      auto v = api.call("GET", "/api/v1/config/validate");
      if (want_json(a)) return print_json(v), 0;
      table(v.as_object()["details"], {{"SEVERITY", "severity", colored}, {"FINDING", "finding"}, {"RECOMMENDATION", "recommendation"}}, a, "configuration OK");
      return 0;
    }
  }
  if (cmd == "plugins") return print_json(api.call("GET", "/api/v1/plugins")), 0;

  usage();
  return 1;
}
