#include "rstratix/cache/resp.hpp"

#include <algorithm>
#include <charconv>
#include <cmath>
#include <cstring>
#include <unordered_map>

#include "rstratix/common/clock.hpp"

namespace rstratix::cache {

// ---------------------------------------------------------------- replies
namespace reply {
namespace {
void num(std::string& o, std::int64_t v) {
  char b[24];
  auto r = std::to_chars(b, b + sizeof b, v);
  o.append(b, static_cast<std::size_t>(r.ptr - b));
}
}  // namespace
void simple(std::string& o, std::string_view s) {
  o.push_back('+');
  o.append(s);
  o.append("\r\n");
}
void error(std::string& o, std::string_view s) {
  o.push_back('-');
  o.append(s);
  o.append("\r\n");
}
void integer(std::string& o, std::int64_t v) {
  o.push_back(':');
  num(o, v);
  o.append("\r\n");
}
void bulk(std::string& o, std::string_view s) {
  o.push_back('$');
  num(o, static_cast<std::int64_t>(s.size()));
  o.append("\r\n");
  o.append(s);
  o.append("\r\n");
}
void null(std::string& o, int proto) { o.append(proto >= 3 ? "_\r\n" : "$-1\r\n"); }
void array(std::string& o, std::size_t n) {
  o.push_back('*');
  num(o, static_cast<std::int64_t>(n));
  o.append("\r\n");
}
void map(std::string& o, std::size_t n, int proto) {
  o.push_back(proto >= 3 ? '%' : '*');
  num(o, static_cast<std::int64_t>(proto >= 3 ? n : n * 2));
  o.append("\r\n");
}
void dbl(std::string& o, double v, int proto) {
  char b[64];
  auto r = std::to_chars(b, b + sizeof b, v);
  std::string_view s(b, static_cast<std::size_t>(r.ptr - b));
  if (proto >= 3) {
    o.push_back(',');
    o.append(s);
    o.append("\r\n");
  } else {
    bulk(o, s);
  }
}
}  // namespace reply

// ---------------------------------------------------------------- parser
namespace {

bool parse_len(std::string_view s, std::int64_t& v) {
  auto r = std::from_chars(s.data(), s.data() + s.size(), v);
  return r.ec == std::errc() && r.ptr == s.data() + s.size();
}

// Splits an inline command line like Redis (spaces, "double quotes" with escapes, 'single').
bool split_inline(std::string_view line, std::vector<std::string_view>& argv, std::string& storage) {
  // quoted arguments may need unescaping: build them in `storage` (reserved so views stay valid)
  storage.clear();
  storage.reserve(line.size());
  std::size_t i = 0;
  while (true) {
    while (i < line.size() && (line[i] == ' ' || line[i] == '\t')) ++i;
    if (i >= line.size()) return true;
    if (line[i] == '"' || line[i] == '\'') {
      char q = line[i++];
      auto start = storage.size();
      bool closed = false;
      while (i < line.size()) {
        char c = line[i];
        if (q == '"' && c == '\\' && i + 1 < line.size()) {
          char n = line[i + 1];
          if (n == 'x' && i + 3 < line.size() && std::isxdigit(static_cast<unsigned char>(line[i + 2])) &&
              std::isxdigit(static_cast<unsigned char>(line[i + 3]))) {
            unsigned v = 0;
            std::from_chars(line.data() + i + 2, line.data() + i + 4, v, 16);
            storage.push_back(static_cast<char>(v));
            i += 4;
            continue;
          }
          storage.push_back(n == 'n' ? '\n' : n == 'r' ? '\r' : n == 't' ? '\t' : n == 'b' ? '\b' : n == 'a' ? '\a' : n);
          i += 2;
          continue;
        }
        if (q == '\'' && c == '\\' && i + 1 < line.size() && line[i + 1] == '\'') {
          storage.push_back('\'');
          i += 2;
          continue;
        }
        if (c == q) {
          closed = true;
          ++i;
          break;
        }
        storage.push_back(c);
        ++i;
      }
      if (!closed || (i < line.size() && line[i] != ' ' && line[i] != '\t')) return false;
      argv.emplace_back(storage.data() + start, storage.size() - start);
    } else {
      auto start = i;
      while (i < line.size() && line[i] != ' ' && line[i] != '\t') ++i;
      argv.push_back(line.substr(start, i - start));
    }
  }
}

thread_local std::string t_inline_storage;

}  // namespace

Parse parse_command(std::string_view in, std::vector<std::string_view>& argv, std::size_t& used, std::string& error, const ParseLimits& lim) {
  argv.clear();
  used = 0;
  if (in.empty()) return Parse::incomplete;
  if (in[0] == '*') {
    auto e = in.find("\r\n");
    if (e == std::string_view::npos) {
      if (in.size() > 64) return error = "Protocol error: invalid multibulk length", Parse::error;
      return Parse::incomplete;
    }
    std::int64_t n = 0;
    if (!parse_len(in.substr(1, e - 1), n) || n > static_cast<std::int64_t>(lim.max_args))
      return error = "Protocol error: invalid multibulk length", Parse::error;
    std::size_t pos = e + 2;
    if (n <= 0) {
      used = pos;
      return Parse::ok;  // empty command: ignored
    }
    argv.reserve(static_cast<std::size_t>(std::min<std::int64_t>(n, 1024)));
    for (std::int64_t k = 0; k < n; ++k) {
      if (pos >= in.size()) return Parse::incomplete;
      if (in[pos] != '$') return error = std::string("Protocol error: expected '$', got '") + in[pos] + "'", Parse::error;
      auto le = in.find("\r\n", pos);
      if (le == std::string_view::npos) {
        if (in.size() - pos > 32) return error = "Protocol error: invalid bulk length", Parse::error;
        return Parse::incomplete;
      }
      std::int64_t len = 0;
      if (!parse_len(in.substr(pos + 1, le - pos - 1), len) || len < 0 || static_cast<std::uint64_t>(len) > lim.max_bulk)
        return error = "Protocol error: invalid bulk length", Parse::error;
      std::size_t d = le + 2;
      if (in.size() < d + static_cast<std::size_t>(len) + 2) return Parse::incomplete;
      if (in[d + static_cast<std::size_t>(len)] != '\r' || in[d + static_cast<std::size_t>(len) + 1] != '\n')
        return error = "Protocol error: invalid bulk format", Parse::error;
      argv.push_back(in.substr(d, static_cast<std::size_t>(len)));
      pos = d + static_cast<std::size_t>(len) + 2;
    }
    used = pos;
    return Parse::ok;
  }
  auto nl = in.find('\n');
  if (nl == std::string_view::npos) {
    if (in.size() > lim.max_inline) return error = "Protocol error: too big inline request", Parse::error;
    return Parse::incomplete;
  }
  auto line = in.substr(0, nl);
  if (!line.empty() && line.back() == '\r') line.remove_suffix(1);
  if (!split_inline(line, argv, t_inline_storage)) return error = "Protocol error: unbalanced quotes in request", Parse::error;
  if (argv.size() > lim.max_args) return error = "Protocol error: invalid multibulk length", Parse::error;
  used = nl + 1;
  return Parse::ok;
}

std::string_view lower_name(std::string_view s, char (&buf)[32]) {
  auto n = std::min(s.size(), sizeof buf);
  for (std::size_t i = 0; i < n; ++i) buf[i] = static_cast<char>(std::tolower(static_cast<unsigned char>(s[i])));
  return {buf, s.size() <= sizeof buf ? n : 0};
}

// ---------------------------------------------------------------- commands
namespace {
enum Flag : std::uint8_t { F_READ = 1, F_WRITE = 2, F_ADMIN = 4, F_NOAUTH = 8, F_KEYLESS = 16 };
using Args = std::span<const std::string_view>;
}  // namespace

struct RespImpl;
struct RespSession::Command {
  int arity;  // > 0 exact, < 0 at least -arity (command name included)
  std::uint8_t flags;
  int first_key, last_key, step;  // key positions (last -1 = all remaining); 0 = none
  void (*fn)(RespSession&, Args, std::string&);
};

namespace {

bool ieq(std::string_view a, std::string_view b) {
  return a.size() == b.size() && std::equal(a.begin(), a.end(), b.begin(), [](char x, char y) {
           return std::tolower(static_cast<unsigned char>(x)) == std::tolower(static_cast<unsigned char>(y));
         });
}
bool to_i64(std::string_view s, std::int64_t& v) {
  if (s.empty() || s.size() > 20 || s[0] == '+') return false;
  auto r = std::from_chars(s.data(), s.data() + s.size(), v);
  return r.ec == std::errc() && r.ptr == s.data() + s.size();
}
bool to_ld(std::string_view s, long double& v) {
  if (s.empty() || s.size() > 256 || std::isspace(static_cast<unsigned char>(s[0]))) return false;
  std::string t(s);
  char* e = nullptr;
  v = std::strtold(t.c_str(), &e);
  return e == t.c_str() + t.size() && !std::isnan(v);
}
void wrong_args(std::string& o, std::string_view name) {
  std::string m = "ERR wrong number of arguments for '";
  for (char c : name) m.push_back(static_cast<char>(std::tolower(static_cast<unsigned char>(c))));
  m += "' command";
  reply::error(o, m);
}
void syntax(std::string& o) { reply::error(o, "ERR syntax error"); }
void not_int(std::string& o) { reply::error(o, "ERR value is not an integer or out of range"); }
void status_err(std::string& o, Status s) { reply::error(o, status_message(s)); }

std::string fmt_bytes_human(std::uint64_t b) {
  char buf[32];
  if (b >= (1ull << 30)) std::snprintf(buf, sizeof buf, "%.2fG", static_cast<double>(b) / (1ull << 30));
  else if (b >= (1ull << 20)) std::snprintf(buf, sizeof buf, "%.2fM", static_cast<double>(b) / (1ull << 20));
  else if (b >= 1024) std::snprintf(buf, sizeof buf, "%.2fK", static_cast<double>(b) / 1024);
  else std::snprintf(buf, sizeof buf, "%lluB", static_cast<unsigned long long>(b));
  return buf;
}

// Parses SET / GETEX expiry options at argv[i]; returns false on a syntax error.
struct ExpOpt {
  std::int64_t at = 0;
  bool keepttl = false, persist = false, any = false;
};
bool parse_exp_opt(Args a, std::size_t& i, ExpOpt& x, bool allow_keepttl, bool allow_persist, std::string& err) {
  auto k = a[i];
  auto take = [&](std::int64_t mul, bool absolute) {
    if (x.any || i + 1 >= a.size()) return err = "ERR syntax error", false;
    std::int64_t v = 0;
    if (!to_i64(a[i + 1], v)) return err = "ERR value is not an integer or out of range", false;
    if (v <= 0 || v > std::numeric_limits<std::int64_t>::max() / 1000)
      return err = "ERR invalid expire time in '" + std::string(allow_keepttl ? "set" : "getex") + "' command", false;
    x.at = absolute ? v * mul : now_ms() + v * mul;
    x.any = true;
    ++i;
    return true;
  };
  if (ieq(k, "ex")) return take(1000, false);
  if (ieq(k, "px")) return take(1, false);
  if (ieq(k, "exat")) return take(1000, true);
  if (ieq(k, "pxat")) return take(1, true);
  if (allow_keepttl && ieq(k, "keepttl")) {
    if (x.any) return err = "ERR syntax error", false;
    x.keepttl = x.any = true;
    return true;
  }
  if (allow_persist && ieq(k, "persist")) {
    if (x.any) return err = "ERR syntax error", false;
    x.persist = x.any = true;
    return true;
  }
  return err = "ERR syntax error", false;
}

}  // namespace

struct RespImpl {
  using S = RespSession;

  // ---- connection
  static void ping(S& s, Args a, std::string& o) {
    if (a.size() > 2) return wrong_args(o, a[0]);
    if (a.size() == 2) reply::bulk(o, a[1]);
    else reply::simple(o, "PONG");
    (void)s;
  }
  static void echo(S&, Args a, std::string& o) { reply::bulk(o, a[1]); }
  static void quit(S&, Args, std::string& o) { reply::simple(o, "OK"); }
  static bool do_auth(S& s, const std::string& user, const std::string& pass, std::string& o) {
    std::string err;
    if (!s.h_.authenticate) {
      reply::error(o, "ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?");
      return false;
    }
    auto p = s.h_.authenticate(user, pass, err);
    if (!p) {
      reply::error(o, "WRONGPASS invalid username-password pair or user is disabled.");
      return false;
    }
    s.principal_ = std::move(*p);
    s.authed_ = s.via_auth_ = true;
    return true;
  }
  static void auth(S& s, Args a, std::string& o) {
    if (a.size() != 2 && a.size() != 3) return wrong_args(o, a[0]);
    std::string user = a.size() == 3 ? std::string(a[1]) : std::string(), pass(a.back());
    if (user == "default") user.clear();
    if (do_auth(s, user, pass, o)) reply::simple(o, "OK");
  }
  static void hello(S& s, Args a, std::string& o) {
    int ver = s.proto_;
    std::size_t i = 1;
    if (a.size() > 1) {
      std::int64_t v = 0;
      if (!to_i64(a[1], v)) return reply::error(o, "ERR Protocol version is not an integer or out of range");
      if (v != 2 && v != 3) return reply::error(o, "NOPROTO unsupported protocol version");
      ver = static_cast<int>(v);
      i = 2;
    }
    for (; i < a.size(); ++i) {
      if (ieq(a[i], "auth") && i + 2 < a.size()) {
        std::string user(a[i + 1]), pass(a[i + 2]);
        if (user == "default") user.clear();
        if (!do_auth(s, user, pass, o)) return;
        i += 2;
      } else if (ieq(a[i], "setname") && i + 1 < a.size()) {
        s.name_ = a[++i];
      } else {
        return reply::error(o, "ERR Syntax error in HELLO option '" + std::string(a[i]) + "'");
      }
    }
    if (s.auth_required_ && !s.authed_) return reply::error(o, "NOAUTH HELLO must be called with the client already authenticated, otherwise the HELLO <proto> AUTH <user> <pass> option can be used to authenticate the client and select the RESP protocol version at the same time");
    s.proto_ = ver;
    reply::map(o, 7, ver);
    reply::bulk(o, "server");
    reply::bulk(o, "rstratix");
    reply::bulk(o, "version");
    reply::bulk(o, RSTRATIX_VERSION);
    reply::bulk(o, "proto");
    reply::integer(o, ver);
    reply::bulk(o, "id");
    reply::integer(o, static_cast<std::int64_t>(s.h_.client_id));
    reply::bulk(o, "mode");
    reply::bulk(o, "standalone");
    reply::bulk(o, "role");
    reply::bulk(o, "master");
    reply::bulk(o, "modules");
    reply::array(o, 0);
  }
  static void select(S&, Args a, std::string& o) {
    std::int64_t db = 0;
    if (!to_i64(a[1], db)) return not_int(o);
    if (db != 0) return reply::error(o, "ERR DB index is out of range (the RStratix cache has one database, 0)");
    reply::simple(o, "OK");
  }
  static void reset(S& s, Args, std::string& o) {
    s.proto_ = 2;
    s.name_.clear();
    if (s.auth_required_) s.authed_ = false;
    reply::simple(o, "RESET");
  }
  static void client(S& s, Args a, std::string& o) {
    if (a.size() < 2) return wrong_args(o, a[0]);
    auto sub = a[1];
    if (ieq(sub, "id")) return reply::integer(o, static_cast<std::int64_t>(s.h_.client_id));
    if (ieq(sub, "setname") && a.size() == 3) {
      if (a[2].find_first_of(" \n") != std::string_view::npos) return reply::error(o, "ERR Client names cannot contain spaces, newlines or special characters.");
      s.name_ = a[2];
      return reply::simple(o, "OK");
    }
    if (ieq(sub, "getname")) return s.name_.empty() ? reply::null(o, s.proto_) : reply::bulk(o, s.name_);
    if (ieq(sub, "setinfo") || ieq(sub, "no-evict") || ieq(sub, "no-touch")) return reply::simple(o, "OK");
    if (ieq(sub, "info") || ieq(sub, "list")) {  // LIST: this connection only (others are in the dashboard)
      return reply::bulk(o, "id=" + std::to_string(s.h_.client_id) + " addr=" + s.h_.peer + " name=" + s.name_ +
                                " age=" + std::to_string((now_ms() - s.created_ms_) / 1000) + " db=0 resp=" + std::to_string(s.proto_) +
                                " user=" + s.principal_.name + "\n");
    }
    reply::error(o, "ERR unknown subcommand '" + std::string(sub) + "'. Try CLIENT HELP.");
  }
  static void command(S&, Args a, std::string& o) {
    if (a.size() >= 2 && ieq(a[1], "count")) return reply::integer(o, static_cast<std::int64_t>(table().size()));
    if (a.size() >= 2 && ieq(a[1], "docs")) return reply::array(o, 0);
    reply::array(o, 0);
  }
  static void time(S&, Args, std::string& o) {
    auto us = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
    reply::array(o, 2);
    reply::bulk(o, std::to_string(us / 1'000'000));
    reply::bulk(o, std::to_string(us % 1'000'000));
  }

  // ---- server
  static void info(S& s, Args a, std::string& o) {
    std::string sec = a.size() > 1 ? std::string(a[1]) : "default";
    for (auto& ch : sec) ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
    bool all = sec == "default" || sec == "all" || sec == "everything";
    auto st = s.c_.stats();
    std::string r;
    if (all || sec == "server") r += "# Server\r\n" + (s.h_.info_server ? s.h_.info_server() : std::string()) + "\r\n";
    if (all || sec == "clients") r += "# Clients\r\n" + (s.h_.info_clients ? s.h_.info_clients() : std::string()) + "\r\n";
    if (all || sec == "memory") {
      r += "# Memory\r\nused_memory:" + std::to_string(st.used_memory) + "\r\nused_memory_human:" + fmt_bytes_human(st.used_memory) +
           "\r\nmaxmemory:" + std::to_string(st.max_memory) + "\r\nmaxmemory_human:" + fmt_bytes_human(st.max_memory) +
           "\r\nmaxmemory_policy:" + std::string(policy_name(st.policy)) + "\r\nmem_allocator:" +
#ifdef RSTRATIX_JEMALLOC
           "jemalloc"
#else
           "libc"
#endif
           "\r\n\r\n";
    }
    if (all || sec == "stats") {
      r += "# Stats\r\nkeyspace_hits:" + std::to_string(st.hits) + "\r\nkeyspace_misses:" + std::to_string(st.misses) +
           "\r\nexpired_keys:" + std::to_string(st.expired) + "\r\nevicted_keys:" + std::to_string(st.evicted) +
           "\r\ntotal_writes:" + std::to_string(st.writes) + "\r\noom_rejections:" + std::to_string(st.oom_rejections) + "\r\n\r\n";
    }
    if (all || sec == "keyspace") {
      r += "# Keyspace\r\n";
      if (st.keys) r += "db0:keys=" + std::to_string(st.keys) + ",expires=" + std::to_string(st.keys_with_ttl) + ",avg_ttl=0\r\n";
    }
    reply::bulk(o, r);
  }
  static void dbsize(S& s, Args, std::string& o) { reply::integer(o, static_cast<std::int64_t>(s.c_.dbsize())); }
  static void flushall(S& s, Args a, std::string& o) {
    if (a.size() > 2 || (a.size() == 2 && !ieq(a[1], "async") && !ieq(a[1], "sync"))) return syntax(o);
    s.c_.flush();
    reply::simple(o, "OK");
  }
  static void config(S& s, Args a, std::string& o) {
    if (a.size() < 2) return wrong_args(o, a[0]);
    if (ieq(a[1], "get")) {
      if (a.size() < 3) return wrong_args(o, "config|get");
      auto st = s.c_.stats();
      std::vector<std::pair<std::string, std::string>> kv = {{"maxmemory", std::to_string(st.max_memory)},
                                                             {"maxmemory-policy", std::string(policy_name(st.policy))},
                                                             {"maxmemory-samples", std::to_string(s.c_.settings().samples)},
                                                             {"databases", "1"},
                                                             {"save", ""},
                                                             {"appendonly", "no"}};
      std::vector<std::pair<std::string, std::string>> out;
      for (std::size_t i = 2; i < a.size(); ++i)
        for (auto& [k, v] : kv)
          if (Cache::glob(a[i], k, true) && std::none_of(out.begin(), out.end(), [&](auto& x) { return x.first == k; })) out.emplace_back(k, v);
      reply::map(o, out.size(), s.proto_);
      for (auto& [k, v] : out) reply::bulk(o, k), reply::bulk(o, v);
      return;
    }
    if (ieq(a[1], "set")) {
      if (!s.principal_.is_admin() && !s.principal_.has("cache.admin")) return reply::error(o, "NOPERM this user has no permissions to run the 'config|set' command");
      if (a.size() < 4 || a.size() % 2) return wrong_args(o, "config|set");
      for (std::size_t i = 2; i + 1 < a.size(); i += 2) {
        std::string k(a[i]), v(a[i + 1]), err;
        for (auto& ch : k) ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
        if (k != "maxmemory" && k != "maxmemory-policy" && k != "maxmemory-samples")
          return reply::error(o, "ERR Unknown option or number of arguments for CONFIG SET - '" + k + "'");
        if (!s.h_.config_set || !s.h_.config_set(k, v, err)) return reply::error(o, "ERR CONFIG SET failed (possibly related to argument '" + k + "') - " + err);
      }
      return reply::simple(o, "OK");
    }
    if (ieq(a[1], "resetstat")) return reply::simple(o, "OK");
    reply::error(o, "ERR unknown subcommand '" + std::string(a[1]) + "'. Try CONFIG HELP.");
  }
  static void memory(S& s, Args a, std::string& o) {
    if (a.size() >= 3 && ieq(a[1], "usage")) {
      auto u = s.c_.memory_usage(a[2]);
      return u ? reply::integer(o, static_cast<std::int64_t>(*u)) : reply::null(o, s.proto_);
    }
    reply::error(o, "ERR unknown subcommand '" + std::string(a.size() > 1 ? a[1] : "") + "'. Try MEMORY HELP.");
  }
  static void persistence(S&, Args, std::string& o) {
    reply::error(o, "ERR the RStratix cache keeps data in memory only (use a stream for durable data)");
  }

  // ---- strings
  static void get(S& s, Args a, std::string& o) {
    if (!s.c_.get(a[1], [&](std::string_view v) { reply::bulk(o, v); })) {
      if (auto t = s.c_.type(a[1]); t && *t != Type::string) return status_err(o, Status::wrong_type);
      reply::null(o, s.proto_);
    }
  }
  static void set(S& s, Args a, std::string& o) {
    SetOptions so;
    bool want_get = false;
    ExpOpt x;
    std::string err;
    for (std::size_t i = 3; i < a.size(); ++i) {
      if (ieq(a[i], "nx") && !so.xx) so.nx = true;
      else if (ieq(a[i], "xx") && !so.nx) so.xx = true;
      else if (ieq(a[i], "get")) want_get = true;
      else if (!parse_exp_opt(a, i, x, true, false, err)) return reply::error(o, err);
    }
    so.expire_at_ms = x.keepttl ? 0 : x.at;
    so.keep_ttl = x.keepttl;
    std::string old;
    bool had = false;
    auto keep = [&](std::string_view v) { old.assign(v); };
    FnRef<void(std::string_view)> cb = keep;
    auto r = s.c_.set(a[1], a[2], so, want_get ? &cb : nullptr, &had);
    if (r == Status::not_set) return want_get && had ? reply::bulk(o, old) : reply::null(o, s.proto_);
    if (r != Status::ok) return status_err(o, r);
    if (want_get) return had ? reply::bulk(o, old) : reply::null(o, s.proto_);
    reply::simple(o, "OK");
  }
  static void setnx(S& s, Args a, std::string& o) {
    auto r = s.c_.set(a[1], a[2], {.nx = true});
    if (r == Status::ok) return reply::integer(o, 1);
    if (r == Status::not_set) return reply::integer(o, 0);
    status_err(o, r);
  }
  static void setex_common(S& s, Args a, std::string& o, std::int64_t mul) {
    std::int64_t v = 0;
    if (!to_i64(a[2], v)) return not_int(o);
    if (v <= 0 || v > std::numeric_limits<std::int64_t>::max() / 1000) {
      std::string n(a[0]);
      for (auto& ch : n) ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
      return reply::error(o, "ERR invalid expire time in '" + n + "' command");
    }
    auto r = s.c_.set(a[1], a[3], {.expire_at_ms = now_ms() + v * mul});
    if (r != Status::ok) return status_err(o, r);
    reply::simple(o, "OK");
  }
  static void setex(S& s, Args a, std::string& o) { setex_common(s, a, o, 1000); }
  static void psetex(S& s, Args a, std::string& o) { setex_common(s, a, o, 1); }
  static void getset(S& s, Args a, std::string& o) {
    std::string old;
    bool had = false;
    auto keep = [&](std::string_view v) { old.assign(v); };
    FnRef<void(std::string_view)> cb = keep;
    auto r = s.c_.set(a[1], a[2], {}, &cb, &had);
    if (r != Status::ok) return status_err(o, r);
    had ? reply::bulk(o, old) : reply::null(o, s.proto_);
  }
  static void getdel(S& s, Args a, std::string& o) {
    if (!s.c_.getdel(a[1], [&](std::string_view v) { reply::bulk(o, v); })) {
      if (auto t = s.c_.type(a[1]); t && *t != Type::string) return status_err(o, Status::wrong_type);
      reply::null(o, s.proto_);
    }
  }
  static void getex(S& s, Args a, std::string& o) {
    ExpOpt x;
    std::string err;
    for (std::size_t i = 2; i < a.size(); ++i)
      if (!parse_exp_opt(a, i, x, false, true, err)) return reply::error(o, err);
    std::optional<std::int64_t> at;
    if (x.any && !x.persist) at = x.at;
    if (!s.c_.getex(a[1], at, x.persist, [&](std::string_view v) { reply::bulk(o, v); })) reply::null(o, s.proto_);
  }
  static void mget(S& s, Args a, std::string& o) {
    reply::array(o, a.size() - 1);
    for (std::size_t i = 1; i < a.size(); ++i)
      if (!s.c_.get(a[i], [&](std::string_view v) { reply::bulk(o, v); })) reply::null(o, s.proto_);
  }
  static void mset_common(S& s, Args a, std::string& o, bool nx) {
    if (a.size() < 3 || a.size() % 2 == 0) return wrong_args(o, a[0]);
    std::vector<std::pair<std::string_view, std::string_view>> kv;
    kv.reserve(a.size() / 2);
    for (std::size_t i = 1; i + 1 < a.size(); i += 2) kv.emplace_back(a[i], a[i + 1]);
    bool done = false;
    auto r = s.c_.mset(kv, nx, done);
    if (r != Status::ok) return status_err(o, r);
    if (nx) return reply::integer(o, done ? 1 : 0);
    reply::simple(o, "OK");
  }
  static void mset(S& s, Args a, std::string& o) { mset_common(s, a, o, false); }
  static void msetnx(S& s, Args a, std::string& o) { mset_common(s, a, o, true); }
  static void append(S& s, Args a, std::string& o) {
    std::size_t n = 0;
    auto r = s.c_.append(a[1], a[2], n);
    if (r != Status::ok) return status_err(o, r);
    reply::integer(o, static_cast<std::int64_t>(n));
  }
  static void strlen(S& s, Args a, std::string& o) {
    std::size_t n = 0;
    auto r = s.c_.strlen(a[1], n);
    if (r != Status::ok) return status_err(o, r);
    reply::integer(o, static_cast<std::int64_t>(n));
  }
  static void incr_common(S& s, Args a, std::string& o, std::int64_t delta) {
    std::int64_t r = 0;
    auto st = s.c_.incr_by(a[1], delta, r);
    if (st != Status::ok) return status_err(o, st);
    reply::integer(o, r);
  }
  static void incr(S& s, Args a, std::string& o) { incr_common(s, a, o, 1); }
  static void decr(S& s, Args a, std::string& o) { incr_common(s, a, o, -1); }
  static void incrby(S& s, Args a, std::string& o) {
    std::int64_t d = 0;
    if (!to_i64(a[2], d)) return not_int(o);
    incr_common(s, a, o, d);
  }
  static void decrby(S& s, Args a, std::string& o) {
    std::int64_t d = 0;
    if (!to_i64(a[2], d) || d == std::numeric_limits<std::int64_t>::min()) return not_int(o);
    incr_common(s, a, o, -d);
  }
  static void incrbyfloat(S& s, Args a, std::string& o) {
    long double d = 0;
    if (!to_ld(a[2], d) || std::isinf(d)) return reply::error(o, "ERR value is not a valid float");
    std::string r;
    auto st = s.c_.incr_by_float(a[1], d, r);
    if (st == Status::not_float) return reply::error(o, "ERR value is not a valid float");
    if (st != Status::ok) return status_err(o, st);
    reply::bulk(o, r);
  }
  static void getrange(S& s, Args a, std::string& o) {
    std::int64_t b = 0, e = 0;
    if (!to_i64(a[2], b) || !to_i64(a[3], e)) return not_int(o);
    auto st = s.c_.getrange(a[1], b, e, [&](std::string_view v) { reply::bulk(o, v); });
    if (st != Status::ok) status_err(o, st);
  }
  static void setrange(S& s, Args a, std::string& o) {
    std::int64_t off = 0;
    if (!to_i64(a[2], off)) return not_int(o);
    if (off < 0) return reply::error(o, "ERR offset is out of range");
    std::size_t n = 0;
    auto st = s.c_.setrange(a[1], static_cast<std::size_t>(off), a[3], n);
    if (st != Status::ok) return status_err(o, st);
    reply::integer(o, static_cast<std::int64_t>(n));
  }

  // ---- keys
  static void del(S& s, Args a, std::string& o) {
    std::int64_t n = 0;
    for (std::size_t i = 1; i < a.size(); ++i) n += s.c_.del(a[i]);
    reply::integer(o, n);
  }
  static void exists(S& s, Args a, std::string& o) {
    std::int64_t n = 0;
    for (std::size_t i = 1; i < a.size(); ++i) n += s.c_.exists(a[i]);
    reply::integer(o, n);
  }
  static void touch(S& s, Args a, std::string& o) {
    std::int64_t n = 0;
    for (std::size_t i = 1; i < a.size(); ++i) n += s.c_.touch(a[i]);
    reply::integer(o, n);
  }
  static void type(S& s, Args a, std::string& o) {
    auto t = s.c_.type(a[1]);
    reply::simple(o, !t ? "none" : "string");
  }
  static void expire_common(S& s, Args a, std::string& o, std::int64_t mul, bool absolute) {
    std::int64_t v = 0;
    if (!to_i64(a[2], v)) return not_int(o);
    ExpireCond c = ExpireCond::always;
    for (std::size_t i = 3; i < a.size(); ++i) {
      ExpireCond n;
      if (ieq(a[i], "nx")) n = ExpireCond::nx;
      else if (ieq(a[i], "xx")) n = ExpireCond::xx;
      else if (ieq(a[i], "gt")) n = ExpireCond::gt;
      else if (ieq(a[i], "lt")) n = ExpireCond::lt;
      else return reply::error(o, "ERR Unsupported option " + std::string(a[i]));
      if (c != ExpireCond::always && c != n) return reply::error(o, "ERR NX and XX, GT or LT options at the same time are not compatible");
      c = n;
    }
    if ((v > 0 && v > std::numeric_limits<std::int64_t>::max() / mul) || (v < 0 && v < std::numeric_limits<std::int64_t>::min() / mul))
      return reply::error(o, "ERR invalid expire time in '" + std::string(a[0]) + "' command");
    std::int64_t at = absolute ? v * mul : now_ms() + v * mul;
    reply::integer(o, s.c_.expire(a[1], at, c) ? 1 : 0);
  }
  static void expire(S& s, Args a, std::string& o) { expire_common(s, a, o, 1000, false); }
  static void pexpire(S& s, Args a, std::string& o) { expire_common(s, a, o, 1, false); }
  static void expireat(S& s, Args a, std::string& o) { expire_common(s, a, o, 1000, true); }
  static void pexpireat(S& s, Args a, std::string& o) { expire_common(s, a, o, 1, true); }
  static void ttl(S& s, Args a, std::string& o) {
    auto t = s.c_.pttl(a[1]);
    reply::integer(o, t < 0 ? t : (t + 500) / 1000);
  }
  static void pttl(S& s, Args a, std::string& o) { reply::integer(o, s.c_.pttl(a[1])); }
  static void expiretime(S& s, Args a, std::string& o) {
    auto t = s.c_.expire_time(a[1]);
    reply::integer(o, t < 0 ? t : t / 1000);
  }
  static void pexpiretime(S& s, Args a, std::string& o) { reply::integer(o, s.c_.expire_time(a[1])); }
  static void persist(S& s, Args a, std::string& o) { reply::integer(o, s.c_.persist(a[1]) ? 1 : 0); }
  static std::string ns(S& s) { return s.principal_.confined ? s.principal_.tenant + "." : std::string(); }
  static void keys(S& s, Args a, std::string& o) {
    std::vector<std::string> out;
    auto pre = ns(s);
    std::uint64_t cur = 0;
    do cur = s.c_.scan(cur, a[1], 4096, [&](std::string_view k) {
           if (pre.empty() || k.starts_with(pre)) out.emplace_back(k);
         });
    while (cur);
    reply::array(o, out.size());
    for (auto& k : out) reply::bulk(o, k);
  }
  static void scan(S& s, Args a, std::string& o) {
    std::uint64_t cur = 0;
    {
      auto r = std::from_chars(a[1].data(), a[1].data() + a[1].size(), cur);
      if (r.ec != std::errc() || r.ptr != a[1].data() + a[1].size()) return reply::error(o, "ERR invalid cursor");
    }
    std::string_view pattern = "*";
    std::int64_t count = 10;
    std::optional<Type> type;
    bool none = false;
    for (std::size_t i = 2; i < a.size(); ++i) {
      if (ieq(a[i], "match") && i + 1 < a.size()) pattern = a[++i];
      else if (ieq(a[i], "count") && i + 1 < a.size()) {
        if (!to_i64(a[++i], count)) return not_int(o);
        if (count < 1) return syntax(o);
      } else if (ieq(a[i], "type") && i + 1 < a.size()) {
        if (ieq(a[++i], "string")) type = Type::string;
        else none = true;  // no keys of other types
      } else return syntax(o);
    }
    std::vector<std::string> out;
    auto pre = ns(s);
    std::uint64_t next = none ? 0 : s.c_.scan(cur, pattern, static_cast<std::size_t>(count), [&](std::string_view k) {
      if (pre.empty() || k.starts_with(pre)) out.emplace_back(k);
    }, type);
    reply::array(o, 2);
    reply::bulk(o, std::to_string(next));
    reply::array(o, out.size());
    for (auto& k : out) reply::bulk(o, k);
  }
  static void randomkey(S& s, Args, std::string& o) {
    auto k = s.c_.random_key();
    k ? reply::bulk(o, *k) : reply::null(o, s.proto_);
  }

  // ---- table
  static const std::unordered_map<std::string_view, RespSession::Command>& table() {
    using C = RespSession::Command;
    static const std::unordered_map<std::string_view, C> t = {
        {"ping", {-1, F_NOAUTH | F_KEYLESS, 0, 0, 0, &ping}},
        {"echo", {2, F_KEYLESS, 0, 0, 0, &echo}},
        {"quit", {-1, F_NOAUTH | F_KEYLESS, 0, 0, 0, &quit}},
        {"auth", {-2, F_NOAUTH | F_KEYLESS, 0, 0, 0, &auth}},
        {"hello", {-1, F_NOAUTH | F_KEYLESS, 0, 0, 0, &hello}},
        {"select", {2, F_KEYLESS, 0, 0, 0, &select}},
        {"reset", {1, F_NOAUTH | F_KEYLESS, 0, 0, 0, &reset}},
        {"client", {-2, F_KEYLESS, 0, 0, 0, &client}},
        {"command", {-1, F_KEYLESS, 0, 0, 0, &command}},
        {"time", {1, F_KEYLESS, 0, 0, 0, &time}},
        {"info", {-1, F_KEYLESS, 0, 0, 0, &info}},
        {"dbsize", {1, F_READ | F_KEYLESS, 0, 0, 0, &dbsize}},
        {"flushall", {-1, F_ADMIN | F_KEYLESS, 0, 0, 0, &flushall}},
        {"flushdb", {-1, F_ADMIN | F_KEYLESS, 0, 0, 0, &flushall}},
        {"config", {-2, F_KEYLESS, 0, 0, 0, &config}},
        {"memory", {-2, F_READ, 2, 2, 1, &memory}},
        {"save", {-1, F_ADMIN | F_KEYLESS, 0, 0, 0, &persistence}},
        {"bgsave", {-1, F_ADMIN | F_KEYLESS, 0, 0, 0, &persistence}},
        {"bgrewriteaof", {1, F_ADMIN | F_KEYLESS, 0, 0, 0, &persistence}},
        {"get", {2, F_READ, 1, 1, 1, &get}},
        {"set", {-3, F_WRITE, 1, 1, 1, &set}},
        {"setnx", {3, F_WRITE, 1, 1, 1, &setnx}},
        {"setex", {4, F_WRITE, 1, 1, 1, &setex}},
        {"psetex", {4, F_WRITE, 1, 1, 1, &psetex}},
        {"getset", {3, F_WRITE, 1, 1, 1, &getset}},
        {"getdel", {2, F_WRITE, 1, 1, 1, &getdel}},
        {"getex", {-2, F_WRITE, 1, 1, 1, &getex}},
        {"mget", {-2, F_READ, 1, -1, 1, &mget}},
        {"mset", {-3, F_WRITE, 1, -1, 2, &mset}},
        {"msetnx", {-3, F_WRITE, 1, -1, 2, &msetnx}},
        {"append", {3, F_WRITE, 1, 1, 1, &append}},
        {"strlen", {2, F_READ, 1, 1, 1, &strlen}},
        {"incr", {2, F_WRITE, 1, 1, 1, &incr}},
        {"decr", {2, F_WRITE, 1, 1, 1, &decr}},
        {"incrby", {3, F_WRITE, 1, 1, 1, &incrby}},
        {"decrby", {3, F_WRITE, 1, 1, 1, &decrby}},
        {"incrbyfloat", {3, F_WRITE, 1, 1, 1, &incrbyfloat}},
        {"getrange", {4, F_READ, 1, 1, 1, &getrange}},
        {"substr", {4, F_READ, 1, 1, 1, &getrange}},
        {"setrange", {4, F_WRITE, 1, 1, 1, &setrange}},
        {"del", {-2, F_WRITE, 1, -1, 1, &del}},
        {"unlink", {-2, F_WRITE, 1, -1, 1, &del}},
        {"exists", {-2, F_READ, 1, -1, 1, &exists}},
        {"touch", {-2, F_READ, 1, -1, 1, &touch}},
        {"type", {2, F_READ, 1, 1, 1, &type}},
        {"expire", {-3, F_WRITE, 1, 1, 1, &expire}},
        {"pexpire", {-3, F_WRITE, 1, 1, 1, &pexpire}},
        {"expireat", {-3, F_WRITE, 1, 1, 1, &expireat}},
        {"pexpireat", {-3, F_WRITE, 1, 1, 1, &pexpireat}},
        {"ttl", {2, F_READ, 1, 1, 1, &ttl}},
        {"pttl", {2, F_READ, 1, 1, 1, &pttl}},
        {"expiretime", {2, F_READ, 1, 1, 1, &expiretime}},
        {"pexpiretime", {2, F_READ, 1, 1, 1, &pexpiretime}},
        {"persist", {2, F_WRITE, 1, 1, 1, &persist}},
        {"keys", {2, F_READ | F_KEYLESS, 0, 0, 0, &keys}},
        {"scan", {-2, F_READ | F_KEYLESS, 0, 0, 0, &scan}},
        {"randomkey", {1, F_READ | F_KEYLESS, 0, 0, 0, &randomkey}},
    };
    return t;
  }
};

RespSession::RespSession(Cache& cache, Hooks hooks, bool auth_required, auth::Principal anonymous)
    : c_(cache), h_(std::move(hooks)), auth_required_(auth_required), authed_(!auth_required), principal_(std::move(anonymous)),
      created_ms_(now_ms()) {}

bool RespSession::execute(std::span<const std::string_view> argv, std::string& out) {
  if (argv.empty()) return true;
  ++commands_;
  char buf[32];
  auto name = lower_name(argv[0], buf);
  auto& t = RespImpl::table();
  auto it = name.empty() ? t.end() : t.find(name);
  if (it == t.end()) {
    std::string m = "ERR unknown command '" + std::string(argv[0].substr(0, 128)) + "', with args beginning with: ";
    for (std::size_t i = 1; i < argv.size() && i < 8; ++i) m += "'" + std::string(argv[i].substr(0, 64)) + "' ";
    reply::error(out, m);
    return true;
  }
  auto& cmd = it->second;
  if (!authed_ && !(cmd.flags & F_NOAUTH)) {
    reply::error(out, "NOAUTH Authentication required.");
    return true;
  }
  auto n = static_cast<int>(argv.size());
  if ((cmd.arity > 0 && n != cmd.arity) || (cmd.arity < 0 && n < -cmd.arity)) {
    wrong_args(out, argv[0]);
    return true;
  }
  // permissions: an open node (no authentication) allows everything
  if ((auth_required_ || via_auth_) && !principal_.is_admin()) {
    const auto& p = principal_;
    const char* need = (cmd.flags & F_ADMIN) ? "cache.admin" : (cmd.flags & F_WRITE) ? "cache.write" : (cmd.flags & F_READ) ? "cache.read" : nullptr;
    if (need) {
      bool ok;
      if (p.confined) {
        // tenants: their own namespace "<tenant>." only; no administrative commands
        ok = !(cmd.flags & F_ADMIN) && !(name == "dbsize" || name == "randomkey");
        if (ok && cmd.first_key > 0) {
          auto pre = p.tenant + ".";
          int last = cmd.last_key < 0 ? n - 1 : std::min(cmd.last_key, n - 1);
          for (int i = cmd.first_key; i <= last && ok; i += cmd.step) ok = argv[static_cast<std::size_t>(i)].starts_with(pre);
        }
      } else {
        ok = p.has(need) || ((cmd.flags & F_READ) && p.has("cache.write") && !(cmd.flags & F_ADMIN));
      }
      if (!ok) {
        reply::error(out, "NOPERM User " + p.name + " has no permissions to run the '" + std::string(name) + "' command" +
                              (p.confined ? " (tenant keys must start with '" + p.tenant + ".')" : " (needs " + std::string(need) + ")"));
        return true;
      }
    }
  }
  cmd.fn(*this, argv, out);
  return name != "quit";
}

}  // namespace rstratix::cache
