#include "rstratix/cache/resp.hpp"

#include <algorithm>
#include <charconv>
#include <bit>
#include <cmath>
#include <cstring>
#include <set>
#include <unordered_map>
#include <unordered_set>

#include "rstratix/cache/algo.hpp"
#include "rstratix/cache/snapshot.hpp"
#include "rstratix/cache/types.hpp"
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
void push(std::string& o, std::size_t n, int proto) {
  o.push_back(proto >= 3 ? '>' : '*');
  num(o, static_cast<std::int64_t>(n));
  o.append("\r\n");
}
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
enum Flag : std::uint8_t { F_READ = 1, F_WRITE = 2, F_ADMIN = 4, F_NOAUTH = 8, F_KEYLESS = 16, F_TXN = 32 /* runs inside MULTI */ };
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

// A session's Pub/Sub subscriptions. deliver() runs on publishers' threads; the name sets
// are only used on the session's own thread.
struct RespSession::SubSink final : PubSub::Sink {
  std::function<void(std::string&&)> push;
  std::atomic<int> proto{2};
  std::set<std::string, std::less<>> names[3];  // indexed by PubSub::Kind
  void deliver(PubSub::Kind k, std::string_view pattern, std::string_view channel, std::string_view message) override {
    std::string f;
    f.reserve(channel.size() + message.size() + pattern.size() + 48);
    int p = proto.load(std::memory_order_relaxed);
    if (k == PubSub::Kind::pattern) {
      reply::push(f, 4, p);
      reply::bulk(f, "pmessage");
      reply::bulk(f, pattern);
    } else {
      reply::push(f, 3, p);
      reply::bulk(f, k == PubSub::Kind::shard ? "smessage" : "message");
    }
    reply::bulk(f, channel);
    reply::bulk(f, message);
    push(std::move(f));
  }
};

struct RespImpl {
  using S = RespSession;

  // ---- connection
  static void ping(S& s, Args a, std::string& o) {
    if (a.size() > 2) return wrong_args(o, a[0]);
    if (s.proto_ < 3 && (s.subscriptions(false) || s.subscriptions(true))) {  // subscribed: ["pong", message]
      reply::array(o, 2);
      reply::bulk(o, "pong");
      reply::bulk(o, a.size() == 2 ? a[1] : std::string_view());
      return;
    }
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
    s.cache_caps();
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
    if (s.sink_) s.sink_->proto.store(ver, std::memory_order_relaxed);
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
    s.unsubscribe_all();
    s.in_multi_ = s.multi_error_ = false;
    s.queued_.clear();
    s.watched_.clear();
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
    if (all || sec == "persistence") r += info_persistence(s);
    if (all || sec == "stats") {
      r += "# Stats\r\nkeyspace_hits:" + std::to_string(st.hits) + "\r\nkeyspace_misses:" + std::to_string(st.misses) +
           "\r\nexpired_keys:" + std::to_string(st.expired) + "\r\nevicted_keys:" + std::to_string(st.evicted) +
           "\r\ntotal_writes:" + std::to_string(st.writes) + "\r\noom_rejections:" + std::to_string(st.oom_rejections) +
           "\r\npubsub_channels:" + std::to_string(s.c_.pubsub().channel_count(false)) +
           "\r\npubsub_patterns:" + std::to_string(s.c_.pubsub().patterns()) +
           "\r\npubsubshard_channels:" + std::to_string(s.c_.pubsub().channel_count(true)) +
           "\r\npubsub_messages_published:" + std::to_string(s.c_.pubsub().published()) + "\r\n\r\n";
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
  static std::string save_points(S& s) {
    auto every = s.c_.snapshots() ? s.c_.snapshots()->settings().interval_s : 0;
    return every ? std::to_string(every) + " 1" : "";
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
                                                             {"save", save_points(s)},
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
  static void bgrewriteaof(S&, Args, std::string& o) {
    reply::error(o, "ERR the RStratix cache has no append-only file (BGSAVE writes a snapshot; use a stream for durable data)");
  }
  static Snapshots* snapshots(S& s, std::string& o) {
    if (!s.c_.snapshots()) reply::error(o, "ERR this cache has no snapshots");
    return s.c_.snapshots();
  }
  // On this connection's thread, as in Redis: the other clients it serves wait.
  static void save(S& s, Args, std::string& o) {
    auto* p = snapshots(s, o);
    if (!p) return;
    auto e = p->save();
    e.empty() ? reply::simple(o, "OK") : reply::error(o, "ERR " + e);
  }
  static void bgsave(S& s, Args a, std::string& o) {
    if (a.size() > 2 || (a.size() == 2 && !ieq(a[1], "schedule"))) return syntax(o);
    auto* p = snapshots(s, o);
    if (!p) return;
    auto e = p->save_in_background();
    e.empty() ? reply::simple(o, "Background saving started") : reply::error(o, "ERR " + e);
  }
  static void lastsave(S& s, Args, std::string& o) {
    if (auto* p = snapshots(s, o)) reply::integer(o, p->info().last_save_ms / 1000);
  }
  // The fields of Redis that monitoring tools read; the names are its own (rdb = snapshot).
  static std::string info_persistence(S& s) {
    std::string r = "# Persistence\r\n";
    auto add = [&](const char* k, auto v) {
      r += k;
      r += ':';
      if constexpr (std::is_integral_v<decltype(v)>) r += std::to_string(v);
      else r += v;
      r += "\r\n";
    };
    SnapshotInfo i;
    auto now = now_ms();
    if (auto* p = s.c_.snapshots()) i = p->info();
    add("loading", i.loading ? 1 : 0);
    add("async_loading", 0);
    add("rdb_changes_since_last_save", s.c_.snapshots() ? s.c_.snapshots()->changes() : 0);
    add("rdb_bgsave_in_progress", i.saving ? 1 : 0);
    add("rdb_last_save_time", i.last_save_ms / 1000);
    add("rdb_last_bgsave_status", i.last_ok ? "ok" : "err");
    add("rdb_last_bgsave_time_sec", i.last_took_ms < 0 ? -1 : i.last_took_ms / 1000);
    add("rdb_current_bgsave_time_sec", i.saving ? std::max<std::int64_t>(0, now - i.saving_since_ms) / 1000 : -1);
    add("rdb_saves", i.saves);
    add("rdb_last_load_keys_expired", i.load_expired);
    add("rdb_last_load_keys_loaded", i.loaded_keys);
    add("aof_enabled", 0);
    add("aof_rewrite_in_progress", 0);
    add("aof_rewrite_scheduled", 0);
    add("aof_last_rewrite_time_sec", -1);
    add("aof_current_rewrite_time_sec", -1);
    add("aof_last_bgrewrite_status", "ok");
    add("aof_last_write_status", "ok");
    if (i.loading) {
      auto total = std::max<std::uint64_t>(1, i.load_total_bytes);
      add("loading_start_time", i.load_started_ms / 1000);
      add("loading_total_bytes", i.load_total_bytes);
      add("loading_loaded_bytes", i.load_bytes);
      add("loading_loaded_perc", std::to_string(i.load_bytes * 100 / total) + ".00");
      auto spent = std::max<std::int64_t>(0, now - i.load_started_ms);
      add("loading_eta_seconds", i.load_bytes ? static_cast<std::int64_t>(static_cast<double>(spent) * static_cast<double>(i.load_total_bytes - i.load_bytes) / static_cast<double>(i.load_bytes) / 1000) : 1);
    }
    return r + "\r\n";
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
    auto one = [&](std::string_view k) {
      if (!s.c_.get(k, [&](std::string_view v) { reply::bulk(o, v); })) reply::null(o, s.proto_);
    };
    if (a.size() == 2) return one(a[1]);
    s.c_.atomically(a.subspan(1), [&] {  // one consistent snapshot of all the keys, as in Redis
      for (std::size_t i = 1; i < a.size(); ++i) one(a[i]);
    });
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
    reply::simple(o, !t ? "none" : type_name(*t));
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
        auto w = a[++i];
        if (ieq(w, "string")) type = Type::string;
        else if (ieq(w, "hash")) type = Type::hash;
        else if (ieq(w, "list")) type = Type::list;
        else if (ieq(w, "set")) type = Type::set;
        else if (ieq(w, "zset")) type = Type::zset;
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

  // ---- collections: shared helpers
  static std::uint64_t& rng() {
    thread_local std::uint64_t r = static_cast<std::uint64_t>(now_ms()) * 0x9E3779B97F4A7C15ULL | 1;
    return r;
  }
  static std::uint64_t rnd() {
    auto& x = rng();
    x ^= x >> 12;
    x ^= x << 25;
    x ^= x >> 27;
    return x * 0x2545F4914F6CDD1DULL;
  }
  // LRANGE-style index normalization; false when the range is empty.
  static bool norm_range(std::int64_t& start, std::int64_t& stop, std::int64_t n) {
    if (start < 0) start += n;
    if (stop < 0) stop += n;
    if (start < 0) start = 0;
    if (stop >= n) stop = n - 1;
    return n > 0 && start <= stop && start < n;
  }
  static void score_reply(S& s, std::string& o, double v) {
    if (s.proto_ >= 3) return reply::dbl(o, v, 3);
    reply::bulk(o, format_score(v));
  }
  // Picks `count` distinct random indexes of [0, n) (count < n).
  static std::vector<std::size_t> distinct_sample(std::size_t n, std::size_t count) {
    std::vector<std::size_t> idx;
    if (count * 4 <= n) {
      std::unordered_set<std::size_t> seen;
      while (idx.size() < count) {
        auto r = static_cast<std::size_t>(rnd() % n);
        if (seen.insert(r).second) idx.push_back(r);
      }
      return idx;
    }
    idx.resize(n);
    for (std::size_t i = 0; i < n; ++i) idx[i] = i;
    for (std::size_t i = 0; i < count; ++i) std::swap(idx[i], idx[i + static_cast<std::size_t>(rnd() % (n - i))]);
    idx.resize(count);
    return idx;
  }
  static bool parse_scan_opts(Args a, std::size_t from, std::string_view& pattern, std::int64_t& count, bool* novalues, std::string& o) {
    for (std::size_t i = from; i < a.size(); ++i) {
      if (ieq(a[i], "match") && i + 1 < a.size()) pattern = a[++i];
      else if (ieq(a[i], "count") && i + 1 < a.size()) {
        if (!to_i64(a[++i], count)) return not_int(o), false;
        if (count < 1) return syntax(o), false;
      } else if (novalues && ieq(a[i], "novalues")) *novalues = true;
      else return syntax(o), false;
    }
    return true;
  }
  static bool parse_cursor(std::string_view c, std::uint64_t& cur, std::string& o) {
    auto r = std::from_chars(c.data(), c.data() + c.size(), cur);
    if (r.ec != std::errc() || r.ptr != c.data() + c.size()) return reply::error(o, "ERR invalid cursor"), false;
    return true;
  }
  static void st_err(std::string& o, Status st) {
    if (st != Status::ok) status_err(o, st);
  }

  // ---- hashes
  static void hset_common(S& s, Args a, std::string& o, bool mset) {
    if (a.size() < 4 || a.size() % 2) return wrong_args(o, a[0]);
    std::int64_t added = 0;
    auto st = s.c_.with(a[1], Type::hash, Access::create, [&](Obj* x) {
      auto& m = static_cast<HashObj*>(x)->map();
      for (std::size_t i = 2; i + 1 < a.size(); i += 2) added += m.put(a[i], a[i + 1]);
    });
    if (st != Status::ok) return status_err(o, st);
    mset ? reply::simple(o, "OK") : reply::integer(o, added);
  }
  static void hset(S& s, Args a, std::string& o) { hset_common(s, a, o, false); }
  static void hmset(S& s, Args a, std::string& o) { hset_common(s, a, o, true); }
  static void hsetnx(S& s, Args a, std::string& o) {
    bool added = false;
    auto st = s.c_.with(a[1], Type::hash, Access::create, [&](Obj* x) { added = static_cast<HashObj*>(x)->map().put(a[2], a[3], true); });
    if (st != Status::ok) return status_err(o, st);
    reply::integer(o, added);
  }
  static void hget(S& s, Args a, std::string& o) {
    st_err(o, s.c_.with(a[1], Type::hash, Access::read, [&](Obj* x) {
      std::optional<std::string_view> v;
      if (x) v = static_cast<HashObj*>(x)->map().find(a[2]);
      v ? reply::bulk(o, *v) : reply::null(o, s.proto_);
    }));
  }
  static void hmget(S& s, Args a, std::string& o) {
    st_err(o, s.c_.with(a[1], Type::hash, Access::read, [&](Obj* x) {
      reply::array(o, a.size() - 2);
      for (std::size_t i = 2; i < a.size(); ++i) {
        std::optional<std::string_view> v;
        if (x) v = static_cast<HashObj*>(x)->map().find(a[i]);
        v ? reply::bulk(o, *v) : reply::null(o, s.proto_);
      }
    }));
  }
  static void hdel(S& s, Args a, std::string& o) {
    std::int64_t n = 0;
    auto st = s.c_.with(a[1], Type::hash, Access::write, [&](Obj* x) {
      if (x)
        for (std::size_t i = 2; i < a.size(); ++i) n += static_cast<HashObj*>(x)->map().erase(a[i]);
    });
    if (st != Status::ok) return status_err(o, st);
    reply::integer(o, n);
  }
  static void hlen(S& s, Args a, std::string& o) {
    st_err(o, s.c_.with(a[1], Type::hash, Access::read, [&](Obj* x) { reply::integer(o, x ? static_cast<std::int64_t>(x->size()) : 0); }));
  }
  static void hstrlen(S& s, Args a, std::string& o) {
    st_err(o, s.c_.with(a[1], Type::hash, Access::read, [&](Obj* x) {
      std::optional<std::string_view> v;
      if (x) v = static_cast<HashObj*>(x)->map().find(a[2]);
      reply::integer(o, v ? static_cast<std::int64_t>(v->size()) : 0);
    }));
  }
  static void hexists(S& s, Args a, std::string& o) {
    st_err(o, s.c_.with(a[1], Type::hash, Access::read, [&](Obj* x) { reply::integer(o, x && static_cast<HashObj*>(x)->map().find(a[2]) ? 1 : 0); }));
  }
  static void hgetall_common(S& s, Args a, std::string& o, int what) {  // 0 all, 1 keys, 2 values
    st_err(o, s.c_.with(a[1], Type::hash, Access::read, [&](Obj* x) {
      std::size_t n = x ? x->size() : 0;
      if (what == 0) reply::map(o, n, s.proto_);
      else reply::array(o, n);
      if (!x) return;
      static_cast<HashObj*>(x)->map().for_each([&](std::string_view k, std::string_view v) {
        if (what != 2) reply::bulk(o, k);
        if (what != 1) reply::bulk(o, v);
      });
    }));
  }
  static void hgetall(S& s, Args a, std::string& o) { hgetall_common(s, a, o, 0); }
  static void hkeys(S& s, Args a, std::string& o) { hgetall_common(s, a, o, 1); }
  static void hvals(S& s, Args a, std::string& o) { hgetall_common(s, a, o, 2); }
  static void hincrby(S& s, Args a, std::string& o) {
    std::int64_t d = 0, r = 0;
    if (!to_i64(a[3], d)) return not_int(o);
    std::string err;
    auto st = s.c_.with(a[1], Type::hash, Access::create, [&](Obj* x) {
      auto& m = static_cast<HashObj*>(x)->map();
      std::int64_t cur = 0;
      if (auto v = m.find(a[2]); v && !to_i64(*v, cur)) return void(err = "ERR hash value is not an integer");
      if ((d > 0 && cur > std::numeric_limits<std::int64_t>::max() - d) || (d < 0 && cur < std::numeric_limits<std::int64_t>::min() - d))
        return void(err = "ERR increment or decrement would overflow");
      r = cur + d;
      char b[24];
      auto e = std::to_chars(b, b + sizeof b, r);
      m.put(a[2], std::string_view(b, static_cast<std::size_t>(e.ptr - b)));
    });
    if (st != Status::ok) return status_err(o, st);
    if (!err.empty()) return reply::error(o, err);
    reply::integer(o, r);
  }
  static void hincrbyfloat(S& s, Args a, std::string& o) {
    long double d = 0;
    if (!to_ld(a[3], d) || std::isinf(d)) return reply::error(o, "ERR value is not a valid float");
    std::string err, res;
    auto st = s.c_.with(a[1], Type::hash, Access::create, [&](Obj* x) {
      auto& m = static_cast<HashObj*>(x)->map();
      long double cur = 0;
      if (auto v = m.find(a[2]); v && !to_ld(*v, cur)) return void(err = "ERR hash value is not a float");
      long double r = cur + d;
      if (std::isnan(r) || std::isinf(r)) return void(err = "ERR increment would produce NaN or Infinity");
      char b[64];
      int n = std::snprintf(b, sizeof b, "%.17Lg", r);
      res.assign(b, static_cast<std::size_t>(std::max(0, n)));
      m.put(a[2], res);
    });
    if (st != Status::ok) return status_err(o, st);
    if (!err.empty()) return reply::error(o, err);
    reply::bulk(o, res);
  }
  static void hrandfield(S& s, Args a, std::string& o) {
    std::int64_t count = 1;
    bool with_count = a.size() >= 3, withvalues = false;
    if (with_count && !to_i64(a[2], count)) return not_int(o);
    if (a.size() == 4) {
      if (!ieq(a[3], "withvalues")) return syntax(o);
      withvalues = true;
    } else if (a.size() > 4) return syntax(o);
    st_err(o, s.c_.with(a[1], Type::hash, Access::read, [&](Obj* x) {
      if (!x) return with_count ? reply::array(o, 0) : reply::null(o, s.proto_);
      auto& m = static_cast<HashObj*>(x)->map();
      auto& r = rng();
      if (!with_count) return reply::bulk(o, m.random(r).first);
      auto emit = [&](std::string_view k, std::string_view v) {
        if (withvalues && s.proto_ >= 3) reply::array(o, 2);
        reply::bulk(o, k);
        if (withvalues) reply::bulk(o, v);
      };
      std::size_t per = withvalues && s.proto_ < 3 ? 2 : 1;
      if (count < 0) {
        auto n = static_cast<std::size_t>(-count);
        reply::array(o, n * per);
        for (std::size_t i = 0; i < n; ++i) {
          auto [k, v] = m.random(r);
          emit(k, v);
        }
        return;
      }
      std::vector<std::pair<std::string_view, std::string_view>> all;
      all.reserve(m.size());
      m.for_each([&](std::string_view k, std::string_view v) { all.emplace_back(k, v); });
      auto n = std::min(static_cast<std::size_t>(count), all.size());
      auto idx = n == all.size() ? std::vector<std::size_t>() : distinct_sample(all.size(), n);
      reply::array(o, n * per);
      if (idx.empty())
        for (auto& [k, v] : all) emit(k, v);
      else
        for (auto i : idx) emit(all[i].first, all[i].second);
    }));
  }
  static void hscan(S& s, Args a, std::string& o) {
    std::uint64_t cur = 0;
    if (!parse_cursor(a[2], cur, o)) return;
    std::string_view pattern = "*";
    std::int64_t count = 10;
    bool novalues = false;
    if (!parse_scan_opts(a, 3, pattern, count, &novalues, o)) return;
    std::vector<std::pair<std::string, std::string>> out;
    std::uint64_t next = 0;
    auto st = s.c_.with(a[1], Type::hash, Access::read, [&](Obj* x) {
      if (!x) return;
      next = static_cast<HashObj*>(x)->map().scan(cur, static_cast<std::size_t>(count), [&](std::string_view k, std::string_view v) {
        if (pattern == "*" || Cache::glob(pattern, k)) out.emplace_back(k, novalues ? std::string() : std::string(v));
      });
    });
    if (st != Status::ok) return status_err(o, st);
    reply::array(o, 2);
    reply::bulk(o, std::to_string(next));
    reply::array(o, out.size() * (novalues ? 1 : 2));
    for (auto& [k, v] : out) {
      reply::bulk(o, k);
      if (!novalues) reply::bulk(o, v);
    }
  }

  // ---- lists
  static void push_common(S& s, Args a, std::string& o, bool front, bool only_existing) {
    std::int64_t len = 0;
    auto st = s.c_.with(a[1], Type::list, only_existing ? Access::write : Access::create, [&](Obj* x) {
      if (!x) return;
      auto* l = static_cast<ListObj*>(x);
      for (std::size_t i = 2; i < a.size(); ++i) front ? l->push_front(a[i]) : l->push_back(a[i]);
      len = static_cast<std::int64_t>(l->size());
    });
    if (st != Status::ok) return status_err(o, st);
    reply::integer(o, len);
  }
  static void lpush(S& s, Args a, std::string& o) { push_common(s, a, o, true, false); }
  static void rpush(S& s, Args a, std::string& o) { push_common(s, a, o, false, false); }
  static void lpushx(S& s, Args a, std::string& o) { push_common(s, a, o, true, true); }
  static void rpushx(S& s, Args a, std::string& o) { push_common(s, a, o, false, true); }
  static void pop_common(S& s, Args a, std::string& o, bool front) {
    if (a.size() > 3) return wrong_args(o, a[0]);
    std::int64_t count = -1;
    if (a.size() == 3) {
      if (!to_i64(a[2], count) || count < 0) return reply::error(o, "ERR value is out of range, must be positive");
    }
    st_err(o, s.c_.with(a[1], Type::list, Access::write, [&](Obj* x) {
      if (!x) return count < 0 ? reply::null(o, s.proto_) : (s.proto_ >= 3 ? reply::null(o, 3) : void(o.append("*-1\r\n")));
      auto* l = static_cast<ListObj*>(x);
      auto emit = [&](std::string_view v) { reply::bulk(o, v); };
      if (count < 0) return void(front ? l->pop_front(emit) : l->pop_back(emit));
      auto n = std::min(static_cast<std::size_t>(count), l->size());
      reply::array(o, n);
      for (std::size_t i = 0; i < n; ++i) front ? l->pop_front(emit) : l->pop_back(emit);
    }));
  }
  static void lpop(S& s, Args a, std::string& o) { pop_common(s, a, o, true); }
  static void rpop(S& s, Args a, std::string& o) { pop_common(s, a, o, false); }
  static void llen(S& s, Args a, std::string& o) {
    st_err(o, s.c_.with(a[1], Type::list, Access::read, [&](Obj* x) { reply::integer(o, x ? static_cast<std::int64_t>(x->size()) : 0); }));
  }
  static void lindex(S& s, Args a, std::string& o) {
    std::int64_t i = 0;
    if (!to_i64(a[2], i)) return not_int(o);
    st_err(o, s.c_.with(a[1], Type::list, Access::read, [&](Obj* x) {
      std::optional<std::string_view> v;
      if (x) v = static_cast<ListObj*>(x)->index(i);
      v ? reply::bulk(o, *v) : reply::null(o, s.proto_);
    }));
  }
  static void lset(S& s, Args a, std::string& o) {
    std::int64_t i = 0;
    if (!to_i64(a[2], i)) return not_int(o);
    st_err(o, s.c_.with(a[1], Type::list, Access::write, [&](Obj* x) {
      if (!x) return reply::error(o, "ERR no such key");
      if (!static_cast<ListObj*>(x)->set(i, a[3])) return reply::error(o, "ERR index out of range");
      reply::simple(o, "OK");
    }));
  }
  static void lrange(S& s, Args a, std::string& o) {
    std::int64_t b = 0, e = 0;
    if (!to_i64(a[2], b) || !to_i64(a[3], e)) return not_int(o);
    st_err(o, s.c_.with(a[1], Type::list, Access::read, [&](Obj* x) {
      if (!x) return reply::array(o, 0);
      auto* l = static_cast<ListObj*>(x);
      std::int64_t b2 = b, e2 = e;
      if (!norm_range(b2, e2, static_cast<std::int64_t>(l->size()))) return reply::array(o, 0);
      reply::array(o, static_cast<std::size_t>(e2 - b2 + 1));
      l->range(b2, e2, [&](std::string_view v) { reply::bulk(o, v); });
    }));
  }
  static void ltrim(S& s, Args a, std::string& o) {
    std::int64_t b = 0, e = 0;
    if (!to_i64(a[2], b) || !to_i64(a[3], e)) return not_int(o);
    st_err(o, s.c_.with(a[1], Type::list, Access::write, [&](Obj* x) {
      if (x) static_cast<ListObj*>(x)->trim(b, e);
      reply::simple(o, "OK");
    }));
  }
  static void lrem(S& s, Args a, std::string& o) {
    std::int64_t c = 0;
    if (!to_i64(a[2], c)) return not_int(o);
    st_err(o, s.c_.with(a[1], Type::list, Access::write, [&](Obj* x) {
      reply::integer(o, x ? static_cast<std::int64_t>(static_cast<ListObj*>(x)->remove(a[3], c)) : 0);
    }));
  }
  static void linsert(S& s, Args a, std::string& o) {
    bool after;
    if (ieq(a[2], "after")) after = true;
    else if (ieq(a[2], "before")) after = false;
    else return syntax(o);
    st_err(o, s.c_.with(a[1], Type::list, Access::write, [&](Obj* x) {
      if (!x) return reply::integer(o, 0);
      auto* l = static_cast<ListObj*>(x);
      if (!l->insert(a[3], a[4], after)) return reply::integer(o, -1);
      reply::integer(o, static_cast<std::int64_t>(l->size()));
    }));
  }
  static void lpos(S& s, Args a, std::string& o) {
    std::int64_t rank = 1, count = -1, maxlen = 0;
    for (std::size_t i = 3; i < a.size(); ++i) {
      std::int64_t v = 0;
      if (i + 1 >= a.size()) return syntax(o);
      if (!to_i64(a[i + 1], v)) return not_int(o);
      if (ieq(a[i], "rank")) {
        if (v == 0 || v == std::numeric_limits<std::int64_t>::min())
          return reply::error(o, "ERR RANK can't be zero: use 1 to start from the first match, 2 from the second ... or use negative to start from the end of the list");
        rank = v;
      } else if (ieq(a[i], "count")) {
        if (v < 0) return reply::error(o, "ERR COUNT can't be negative");
        count = v;
      } else if (ieq(a[i], "maxlen")) {
        if (v < 0) return reply::error(o, "ERR MAXLEN can't be negative");
        maxlen = v;
      } else return syntax(o);
      ++i;
    }
    st_err(o, s.c_.with(a[1], Type::list, Access::read, [&](Obj* x) {
      std::vector<std::int64_t> hits;
      if (x)
        static_cast<ListObj*>(x)->positions(a[2], rank, count < 0 ? 1 : static_cast<std::size_t>(count), static_cast<std::size_t>(maxlen),
                                            [&](std::int64_t p) { hits.push_back(p); });
      if (count < 0) return hits.empty() ? reply::null(o, s.proto_) : reply::integer(o, hits[0]);
      reply::array(o, hits.size());
      for (auto h : hits) reply::integer(o, h);
    }));
  }
  static void move_common(S& s, std::string_view src, std::string_view dst, bool from_left, bool to_left, std::string& o) {
    KeyOp ops[2] = {{src, Type::list, Access::write}, {dst, Type::list, Access::create}};
    bool moved = false;
    auto st = s.c_.with_keys(ops, [&] {
      auto* from = static_cast<ListObj*>(ops[0].obj);
      if (!from || !from->size()) return reply::null(o, s.proto_);
      auto* to = static_cast<ListObj*>(ops[1].obj);
      std::string v;
      auto take = [&](std::string_view x) { v.assign(x); };
      from_left ? from->pop_front(take) : from->pop_back(take);
      to_left ? to->push_front(v) : to->push_back(v);
      moved = true;
      reply::bulk(o, v);
    });
    if (st != Status::ok) status_err(o, st);
    (void)moved;
  }
  static bool side(std::string_view w, bool& left) {
    if (ieq(w, "left")) return left = true, true;
    if (ieq(w, "right")) return left = false, true;
    return false;
  }
  static void lmove(S& s, Args a, std::string& o) {
    bool fl, tl;
    if (!side(a[3], fl) || !side(a[4], tl)) return syntax(o);
    move_common(s, a[1], a[2], fl, tl, o);
  }
  static void rpoplpush(S& s, Args a, std::string& o) { move_common(s, a[1], a[2], false, true, o); }

  // ---- sets
  static void sadd(S& s, Args a, std::string& o) {
    std::int64_t n = 0;
    auto st = s.c_.with(a[1], Type::set, Access::create, [&](Obj* x) {
      auto& m = static_cast<SetObj*>(x)->map();
      for (std::size_t i = 2; i < a.size(); ++i) n += m.put(a[i], {});
    });
    if (st != Status::ok) return status_err(o, st);
    reply::integer(o, n);
  }
  static void srem(S& s, Args a, std::string& o) {
    std::int64_t n = 0;
    auto st = s.c_.with(a[1], Type::set, Access::write, [&](Obj* x) {
      if (x)
        for (std::size_t i = 2; i < a.size(); ++i) n += static_cast<SetObj*>(x)->map().erase(a[i]);
    });
    if (st != Status::ok) return status_err(o, st);
    reply::integer(o, n);
  }
  static void sismember(S& s, Args a, std::string& o) {
    st_err(o, s.c_.with(a[1], Type::set, Access::read, [&](Obj* x) { reply::integer(o, x && static_cast<SetObj*>(x)->map().find(a[2]) ? 1 : 0); }));
  }
  static void smismember(S& s, Args a, std::string& o) {
    st_err(o, s.c_.with(a[1], Type::set, Access::read, [&](Obj* x) {
      reply::array(o, a.size() - 2);
      for (std::size_t i = 2; i < a.size(); ++i) reply::integer(o, x && static_cast<SetObj*>(x)->map().find(a[i]) ? 1 : 0);
    }));
  }
  static void smembers(S& s, Args a, std::string& o) {
    st_err(o, s.c_.with(a[1], Type::set, Access::read, [&](Obj* x) {
      std::size_t n = x ? x->size() : 0;
      if (s.proto_ >= 3) o.append("~" + std::to_string(n) + "\r\n");
      else reply::array(o, n);
      if (x) static_cast<SetObj*>(x)->map().for_each([&](std::string_view k, std::string_view) { reply::bulk(o, k); });
    }));
  }
  static void scard(S& s, Args a, std::string& o) {
    st_err(o, s.c_.with(a[1], Type::set, Access::read, [&](Obj* x) { reply::integer(o, x ? static_cast<std::int64_t>(x->size()) : 0); }));
  }
  static void srand_common(S& s, Args a, std::string& o, bool pop) {
    if (a.size() > 3) return wrong_args(o, a[0]);
    std::int64_t count = 1;
    bool with_count = a.size() == 3;
    if (with_count && !to_i64(a[2], count)) return not_int(o);
    if (pop && count < 0) return reply::error(o, "ERR value is out of range, must be positive");
    st_err(o, s.c_.with(a[1], Type::set, pop ? Access::write : Access::read, [&](Obj* x) {
      if (!x) return with_count ? reply::array(o, 0) : reply::null(o, s.proto_);
      auto& m = static_cast<SetObj*>(x)->map();
      auto& r = rng();
      if (!with_count) {
        std::string k(m.random(r).first);
        reply::bulk(o, k);
        if (pop) m.erase(k);
        return;
      }
      if (count < 0) {
        auto n = static_cast<std::size_t>(-count);
        reply::array(o, n);
        for (std::size_t i = 0; i < n; ++i) reply::bulk(o, m.random(r).first);
        return;
      }
      std::vector<std::string> pick;
      auto n = std::min(static_cast<std::size_t>(count), m.size());
      if (n == m.size()) {
        m.for_each([&](std::string_view k, std::string_view) { pick.emplace_back(k); });
      } else {
        std::vector<std::string_view> all;
        all.reserve(m.size());
        m.for_each([&](std::string_view k, std::string_view) { all.push_back(k); });
        for (auto i : distinct_sample(all.size(), n)) pick.emplace_back(all[i]);
      }
      reply::array(o, pick.size());
      for (auto& k : pick) reply::bulk(o, k);
      if (pop)
        for (auto& k : pick) m.erase(k);
    }));
  }
  static void spop(S& s, Args a, std::string& o) { srand_common(s, a, o, true); }
  static void srandmember(S& s, Args a, std::string& o) { srand_common(s, a, o, false); }
  static void smove(S& s, Args a, std::string& o) {
    KeyOp ops[2] = {{a[1], Type::set, Access::write}, {a[2], Type::set, Access::create}};
    std::int64_t moved = 0;
    auto st = s.c_.with_keys(ops, [&] {
      auto* from = static_cast<SetObj*>(ops[0].obj);
      if (!from || !from->map().find(a[3])) return;
      moved = 1;
      if (ops[0].obj == ops[1].obj) return;
      from->map().erase(a[3]);
      static_cast<SetObj*>(ops[1].obj)->map().put(a[3], {});
    });
    if (st != Status::ok) return status_err(o, st);
    reply::integer(o, moved);
  }
  // SINTER / SUNION / SDIFF (op 0 / 1 / 2), optionally stored at dest.
  static void setop(S& s, Args a, std::string& o, int op, bool store, std::size_t limit = 0, std::size_t first = 1, std::size_t nkeys = 0) {
    std::vector<KeyOp> ops;
    if (store) ops.push_back({a[1], Type::set, Access::write, true});
    std::size_t from = store ? 2 : first, to = nkeys ? first + nkeys : a.size();
    for (std::size_t i = from; i < to; ++i) ops.push_back({a[i], Type::set, Access::read});
    std::vector<std::string_view> result;
    std::size_t stored = 0;
    auto st = s.c_.with_keys(ops, [&] {
      std::size_t b = store ? 1 : 0;
      std::vector<const FieldMap*> sets;
      for (std::size_t i = b; i < ops.size(); ++i) sets.push_back(ops[i].obj ? &static_cast<SetObj*>(ops[i].obj)->map() : nullptr);
      if (op == 0) {
        if (std::any_of(sets.begin(), sets.end(), [](auto* p) { return !p; })) return;
        auto small = *std::min_element(sets.begin(), sets.end(), [](auto* x, auto* y) { return x->size() < y->size(); });
        small->for_each([&](std::string_view k, std::string_view) {
          if (limit && result.size() >= limit) return;
          for (auto* p : sets)
            if (p != small && !p->find(k)) return;
          result.push_back(k);
        });
      } else if (op == 1) {
        std::unordered_set<std::string_view> seen;
        for (auto* p : sets)
          if (p) p->for_each([&](std::string_view k, std::string_view) {
              if (seen.insert(k).second) result.push_back(k);
            });
      } else {
        if (!sets[0]) return;
        sets[0]->for_each([&](std::string_view k, std::string_view) {
          for (std::size_t i = 1; i < sets.size(); ++i)
            if (sets[i] && sets[i]->find(k)) return;
          result.push_back(k);
        });
      }
      if (store) {
        auto& d = static_cast<SetObj*>(ops[0].obj)->map();
        for (auto k : result) d.put(k, {});
        stored = d.size();
      } else if (nkeys) {
        reply::integer(o, static_cast<std::int64_t>(result.size()));
      } else {
        if (s.proto_ >= 3) o.append("~" + std::to_string(result.size()) + "\r\n");
        else reply::array(o, result.size());
        for (auto k : result) reply::bulk(o, k);
      }
    });
    if (st != Status::ok) return status_err(o, st);
    if (store) reply::integer(o, static_cast<std::int64_t>(stored));
  }
  static void sinter(S& s, Args a, std::string& o) {
    auto before = o.size();
    setop(s, a, o, 0, false);
    if (o.size() == before) s.proto_ >= 3 ? void(o.append("~0\r\n")) : reply::array(o, 0);  // a source was missing
  }
  static void sunion(S& s, Args a, std::string& o) { setop(s, a, o, 1, false); }
  static void sdiff(S& s, Args a, std::string& o) {
    auto before = o.size();
    setop(s, a, o, 2, false);
    if (o.size() == before) s.proto_ >= 3 ? void(o.append("~0\r\n")) : reply::array(o, 0);
  }
  static void sinterstore(S& s, Args a, std::string& o) { setop(s, a, o, 0, true); }
  static void sunionstore(S& s, Args a, std::string& o) { setop(s, a, o, 1, true); }
  static void sdiffstore(S& s, Args a, std::string& o) { setop(s, a, o, 2, true); }
  static void sintercard(S& s, Args a, std::string& o) {
    std::int64_t nk = 0, limit = 0;
    if (!to_i64(a[1], nk) || nk <= 0) return reply::error(o, "ERR numkeys should be greater than 0");
    if (static_cast<std::size_t>(nk) + 2 > a.size()) return reply::error(o, "ERR Number of keys can't be greater than number of args");
    std::size_t rest = 2 + static_cast<std::size_t>(nk);
    if (rest < a.size()) {
      if (rest + 2 != a.size() || !ieq(a[rest], "limit") || !to_i64(a[rest + 1], limit) || limit < 0)
        return reply::error(o, "ERR LIMIT can't be negative");
    }
    auto before = o.size();
    setop(s, a, o, 0, false, static_cast<std::size_t>(limit), 2, static_cast<std::size_t>(nk));
    if (o.size() == before) reply::integer(o, 0);
  }
  static void sscan(S& s, Args a, std::string& o) {
    std::uint64_t cur = 0;
    if (!parse_cursor(a[2], cur, o)) return;
    std::string_view pattern = "*";
    std::int64_t count = 10;
    if (!parse_scan_opts(a, 3, pattern, count, nullptr, o)) return;
    std::vector<std::string> out;
    std::uint64_t next = 0;
    auto st = s.c_.with(a[1], Type::set, Access::read, [&](Obj* x) {
      if (!x) return;
      next = static_cast<SetObj*>(x)->map().scan(cur, static_cast<std::size_t>(count), [&](std::string_view k, std::string_view) {
        if (pattern == "*" || Cache::glob(pattern, k)) out.emplace_back(k);
      });
    });
    if (st != Status::ok) return status_err(o, st);
    reply::array(o, 2);
    reply::bulk(o, std::to_string(next));
    reply::array(o, out.size());
    for (auto& k : out) reply::bulk(o, k);
  }

  // ---- sorted sets
  static void zadd_common(S& s, Args a, std::string& o, bool zincrby) {
    ZSetObj::AddFlags f;
    bool ch = false;
    std::size_t i = 2;
    if (zincrby) f.incr = true;
    else
      for (; i < a.size(); ++i) {
        if (ieq(a[i], "nx")) f.nx = true;
        else if (ieq(a[i], "xx")) f.xx = true;
        else if (ieq(a[i], "gt")) f.gt = true;
        else if (ieq(a[i], "lt")) f.lt = true;
        else if (ieq(a[i], "ch")) ch = true;
        else if (ieq(a[i], "incr")) f.incr = true;
        else break;
      }
    if (i >= a.size() || (a.size() - i) % 2) return syntax(o);
    if (f.nx && f.xx) return reply::error(o, "ERR XX and NX options at the same time are not compatible");
    if ((f.gt && f.lt) || (f.nx && (f.gt || f.lt))) return reply::error(o, "ERR GT, LT, and/or NX options at the same time are not compatible");
    if (f.incr && a.size() - i != 2) return reply::error(o, "ERR INCR option supports a single increment-element pair");
    std::vector<double> scores;
    for (std::size_t k = i; k < a.size(); k += 2) {
      double d;
      if (!parse_score(a[k], d)) return reply::error(o, "ERR value is not a valid float");
      scores.push_back(d);
    }
    std::int64_t added = 0, changed = 0;
    bool nan = false, skipped = false;
    double last = 0;
    auto st = s.c_.with(a[1], Type::zset, f.xx ? Access::write : Access::create, [&](Obj* x) {
      if (!x) return void(skipped = true);
      auto* z = static_cast<ZSetObj*>(x);
      for (std::size_t k = i, j = 0; k < a.size(); k += 2, ++j) {
        double sc = scores[j];
        auto r = z->add(a[k + 1], sc, f);
        if (r == ZSetObj::AddResult::nan) return void(nan = true);
        if (r == ZSetObj::AddResult::added) ++added, ++changed;
        else if (r == ZSetObj::AddResult::updated) ++changed;
        else if (f.incr) skipped = !z->score(a[k + 1]) || (f.nx || f.gt || f.lt);
        last = sc;
      }
    });
    if (st != Status::ok) return status_err(o, st);
    if (nan) return reply::error(o, "ERR resulting score is not a number (NaN)");
    if (f.incr) return (skipped && !changed) ? reply::null(o, s.proto_) : score_reply(s, o, last);
    reply::integer(o, ch ? changed : added);
  }
  static void zadd(S& s, Args a, std::string& o) { zadd_common(s, a, o, false); }
  static void zincrby(S& s, Args a, std::string& o) { zadd_common(s, a, o, true); }
  static void zscore(S& s, Args a, std::string& o) {
    st_err(o, s.c_.with(a[1], Type::zset, Access::read, [&](Obj* x) {
      std::optional<double> v;
      if (x) v = static_cast<ZSetObj*>(x)->score(a[2]);
      v ? score_reply(s, o, *v) : reply::null(o, s.proto_);
    }));
  }
  static void zmscore(S& s, Args a, std::string& o) {
    st_err(o, s.c_.with(a[1], Type::zset, Access::read, [&](Obj* x) {
      reply::array(o, a.size() - 2);
      for (std::size_t i = 2; i < a.size(); ++i) {
        std::optional<double> v;
        if (x) v = static_cast<ZSetObj*>(x)->score(a[i]);
        v ? score_reply(s, o, *v) : reply::null(o, s.proto_);
      }
    }));
  }
  static void zrem(S& s, Args a, std::string& o) {
    std::int64_t n = 0;
    auto st = s.c_.with(a[1], Type::zset, Access::write, [&](Obj* x) {
      if (x)
        for (std::size_t i = 2; i < a.size(); ++i) n += static_cast<ZSetObj*>(x)->remove(a[i]);
    });
    if (st != Status::ok) return status_err(o, st);
    reply::integer(o, n);
  }
  static void zcard(S& s, Args a, std::string& o) {
    st_err(o, s.c_.with(a[1], Type::zset, Access::read, [&](Obj* x) { reply::integer(o, x ? static_cast<std::int64_t>(x->size()) : 0); }));
  }
  static bool parse_bound(std::string_view w, double& v, bool& ex) {
    ex = !w.empty() && w[0] == '(';
    if (ex) w.remove_prefix(1);
    return parse_score(w, v);
  }
  static bool parse_srange(std::string_view mn, std::string_view mx, ScoreRange& r, std::string& o) {
    if (!parse_bound(mn, r.min, r.min_ex) || !parse_bound(mx, r.max, r.max_ex)) return reply::error(o, "ERR min or max is not a float"), false;
    return true;
  }
  static void zcount(S& s, Args a, std::string& o) {
    ScoreRange r;
    if (!parse_srange(a[2], a[3], r, o)) return;
    st_err(o, s.c_.with(a[1], Type::zset, Access::read, [&](Obj* x) { reply::integer(o, x ? static_cast<std::int64_t>(static_cast<ZSetObj*>(x)->count(r)) : 0); }));
  }
  static void zrank_common(S& s, Args a, std::string& o, bool rev) {
    bool withscore = false;
    if (a.size() == 4) {
      if (!ieq(a[3], "withscore")) return syntax(o);
      withscore = true;
    } else if (a.size() > 4) return wrong_args(o, a[0]);
    st_err(o, s.c_.with(a[1], Type::zset, Access::read, [&](Obj* x) {
      std::optional<std::size_t> r;
      if (x) r = static_cast<ZSetObj*>(x)->rank(a[2], rev);
      if (!r) return reply::null(o, s.proto_);
      if (!withscore) return reply::integer(o, static_cast<std::int64_t>(*r));
      reply::array(o, 2);
      reply::integer(o, static_cast<std::int64_t>(*r));
      score_reply(s, o, *static_cast<ZSetObj*>(x)->score(a[2]));
    }));
  }
  static void zrank(S& s, Args a, std::string& o) { zrank_common(s, a, o, false); }
  static void zrevrank(S& s, Args a, std::string& o) { zrank_common(s, a, o, true); }
  // Emits member / score pairs; RESP3 nests [member, score].
  struct ZEmit {
    S& s;
    std::string& o;
    bool withscores;
    std::vector<std::pair<std::string_view, double>> items;
    void add(std::string_view m, double v) { items.emplace_back(m, v); }
    void flush() {
      bool nest = withscores && s.proto_ >= 3;
      reply::array(o, items.size() * (withscores && !nest ? 2 : 1));
      for (auto& [m, v] : items) {
        if (nest) reply::array(o, 2);
        reply::bulk(o, m);
        if (withscores) score_reply(s, o, v);
      }
    }
  };
  // ZRANGE family. by_score: start/stop are score bounds (max first with rev).
  // Lexicographic bounds of ZRANGEBYLEX & co.: "-", "+", "[member" (inclusive), "(member".
  struct LexBound {
    int kind = 0;  // -1: -inf, 1: +inf, 0: value
    bool ex = false;
    std::string_view v;
  };
  static bool parse_lex(std::string_view w, LexBound& b) {
    if (w == "-") return b.kind = -1, true;
    if (w == "+") return b.kind = 1, true;
    if (w.empty() || (w[0] != '[' && w[0] != '(')) return false;
    b.kind = 0, b.ex = w[0] == '(', b.v = w.substr(1);
    return true;
  }
  struct LexRange {
    LexBound min, max;
    bool in(std::string_view m) const {
      bool lo = min.kind == -1 || (min.kind == 0 && (min.ex ? m > min.v : m >= min.v));
      bool hi = max.kind == 1 || (max.kind == 0 && (max.ex ? m < max.v : m <= max.v));
      return lo && hi;
    }
  };
  static bool parse_lrange(std::string_view mn, std::string_view mx, LexRange& r, std::string& o) {
    if (!parse_lex(mn, r.min) || !parse_lex(mx, r.max)) return reply::error(o, "ERR min or max not valid string range item"), false;
    return true;
  }
  using ZItems = std::vector<std::pair<std::string, double>>;
  // ZRANGE family. mode 0: start/stop are ranks; 1: score bounds; 2: lexicographic bounds
  // (max first with rev). With `collect` the result goes there instead of a reply.
  static void zrange_impl(S& s, std::string_view key, std::string_view start, std::string_view stop, int mode, bool rev, bool withscores,
                          std::int64_t off, std::int64_t cnt, std::string& o, ZItems* collect = nullptr) {
    std::int64_t b = 0, e = 0;
    ScoreRange r;
    LexRange lr;
    if (mode == 1) {
      if (!parse_srange(rev ? stop : start, rev ? start : stop, r, o)) return;
    } else if (mode == 2) {
      if (!parse_lrange(rev ? stop : start, rev ? start : stop, lr, o)) return;
    } else if (!to_i64(start, b) || !to_i64(stop, e)) {
      return not_int(o);
    }
    st_err(o, s.c_.with(key, Type::zset, Access::read, [&](Obj* x) {
      ZEmit em{s, o, withscores, {}};
      auto done = [&] {
        if (!collect) return em.flush();
        for (auto& [m, v] : em.items) collect->emplace_back(std::string(m), v);
      };
      if (!x) return done();
      auto* z = static_cast<ZSetObj*>(x);
      auto n = static_cast<std::int64_t>(z->size());
      auto add = [&](std::string_view m, double v) { em.add(m, v); };
      if (mode == 0) {
        if (norm_range(b, e, n)) z->range_rank(static_cast<std::size_t>(b), static_cast<std::size_t>(e), rev, add);
        return done();
      }
      if (off < 0) return done();
      if (mode == 2) {  // members in rank order (lexicographic when the scores are equal)
        std::int64_t skip = off;
        z->range_rank(0, static_cast<std::size_t>(n - 1), rev, [&](std::string_view m, double v) {
          if (!lr.in(m) || (cnt >= 0 && static_cast<std::int64_t>(em.items.size()) >= cnt)) return;
          if (skip > 0) return void(--skip);
          em.add(m, v);
        });
        return done();
      }
      auto lo = static_cast<std::int64_t>(z->lower_rank(r.min, r.min_ex));
      auto hi = static_cast<std::int64_t>(z->lower_rank(r.max, !r.max_ex)) - 1;  // forward ranks [lo, hi]
      if (lo > hi) return done();
      std::int64_t from, to;
      if (!rev) from = lo + off, to = hi;
      else from = (n - 1 - hi) + off, to = n - 1 - lo;  // reversed ranks
      if (cnt >= 0) to = std::min(to, from + cnt - 1);
      if (from <= to) z->range_rank(static_cast<std::size_t>(from), static_cast<std::size_t>(to), rev, add);
      done();
    }));
  }
  // ZRANGE / ZRANGESTORE options after the bounds (from index i).
  struct ZRangeOpts {
    int mode = 0;
    bool rev = false, withscores = false, limit = false;
    std::int64_t off = 0, cnt = -1;
  };
  static bool parse_zrange_opts(Args a, std::size_t i, ZRangeOpts& z, bool allow_withscores, std::string& o) {
    for (; i < a.size(); ++i) {
      if (ieq(a[i], "byscore")) z.mode = 1;
      else if (ieq(a[i], "bylex")) z.mode = 2;
      else if (ieq(a[i], "rev")) z.rev = true;
      else if (allow_withscores && ieq(a[i], "withscores")) z.withscores = true;
      else if (ieq(a[i], "limit") && i + 2 < a.size()) {
        if (!to_i64(a[i + 1], z.off) || !to_i64(a[i + 2], z.cnt)) return not_int(o), false;
        z.limit = true;
        i += 2;
      } else return syntax(o), false;
    }
    if (z.limit && z.mode == 0)
      return reply::error(o, "ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX"), false;
    if (z.withscores && z.mode == 2) return reply::error(o, "ERR syntax error, WITHSCORES not supported in combination with BYLEX"), false;
    return true;
  }
  static void zrange(S& s, Args a, std::string& o) {
    ZRangeOpts z;
    if (!parse_zrange_opts(a, 4, z, true, o)) return;
    zrange_impl(s, a[1], a[2], a[3], z.mode, z.rev, z.withscores, z.off, z.cnt, o);
  }
  // Replaces dst with a sorted set of `items` (deletes it when there are none).
  static Status store_zset(S& s, std::string_view dst, const ZItems& items) {
    s.c_.del(dst);
    if (items.empty()) return Status::ok;
    return s.c_.with(dst, Type::zset, Access::create, [&](Obj* x) {
      auto* z = static_cast<ZSetObj*>(x);
      for (auto& [m, v] : items) {
        double sc = v;
        z->add(m, sc, {});
      }
    });
  }
  static void zrangestore(S& s, Args a, std::string& o) {
    ZRangeOpts z;
    if (!parse_zrange_opts(a, 5, z, false, o)) return;
    std::string_view keys[] = {a[1], a[2]};
    s.c_.atomically(keys, [&] {
      ZItems items;
      auto before = o.size();
      zrange_impl(s, a[2], a[3], a[4], z.mode, z.rev, false, z.off, z.cnt, o, &items);
      if (o.size() != before) return;  // error reply
      if (auto st = store_zset(s, a[1], items); st != Status::ok) return status_err(o, st);
      reply::integer(o, static_cast<std::int64_t>(items.size()));
    });
  }
  static void zrangebylex_common(S& s, Args a, std::string& o, bool rev) {
    std::int64_t off = 0, cnt = -1;
    if (a.size() == 7 && ieq(a[4], "limit")) {
      if (!to_i64(a[5], off) || !to_i64(a[6], cnt)) return not_int(o);
    } else if (a.size() != 4) {
      return syntax(o);
    }
    zrange_impl(s, a[1], a[2], a[3], 2, rev, false, off, cnt, o);
  }
  static void zrangebylex(S& s, Args a, std::string& o) { zrangebylex_common(s, a, o, false); }
  static void zrevrangebylex(S& s, Args a, std::string& o) { zrangebylex_common(s, a, o, true); }
  static void zlexcount(S& s, Args a, std::string& o) {
    LexRange r;
    if (!parse_lrange(a[2], a[3], r, o)) return;
    st_err(o, s.c_.with(a[1], Type::zset, Access::read, [&](Obj* x) {
      std::int64_t n = 0;
      if (x && x->size())
        static_cast<ZSetObj*>(x)->range_rank(0, x->size() - 1, false, [&](std::string_view m, double) { n += r.in(m); });
      reply::integer(o, n);
    }));
  }
  static void zremrangebylex(S& s, Args a, std::string& o) {
    LexRange r;
    if (!parse_lrange(a[2], a[3], r, o)) return;
    st_err(o, s.c_.with(a[1], Type::zset, Access::write, [&](Obj* x) {
      std::vector<std::string> gone;
      if (x && x->size()) {
        auto* z = static_cast<ZSetObj*>(x);
        z->range_rank(0, x->size() - 1, false, [&](std::string_view m, double) {
          if (r.in(m)) gone.emplace_back(m);
        });
        for (auto& m : gone) z->remove(m);
      }
      reply::integer(o, static_cast<std::int64_t>(gone.size()));
    }));
  }

  // ---- ZUNION / ZINTER / ZDIFF (and *STORE), ZINTERCARD. Sources may be sets (score 1).
  // Reads one source into `out`; false (reply written) on a wrong type.
  static bool zsource(S& s, std::string_view k, double w, std::unordered_map<std::string, double>& out, bool& exists, std::string& o) {
    exists = false;
    auto t = s.c_.type(k);
    if (!t) return true;
    if (*t == Type::set) {
      exists = true;
      s.c_.with(k, Type::set, Access::read, [&](Obj* x) {
        if (x) static_cast<SetObj*>(x)->map().for_each([&](std::string_view m, std::string_view) { out.emplace(std::string(m), w); });
      });
      return true;
    }
    if (*t != Type::zset) return status_err(o, Status::wrong_type), false;
    exists = true;
    s.c_.with(k, Type::zset, Access::read, [&](Obj* x) {
      if (x && x->size())
        static_cast<ZSetObj*>(x)->range_rank(0, x->size() - 1, false, [&](std::string_view m, double v) {
          double sc = v * w;
          out.emplace(std::string(m), std::isnan(sc) ? 0.0 : sc);
        });
    });
    return true;
  }
  // op 0 union, 1 inter, 2 diff, 3 intercard. `at` is the index of numkeys.
  static void zsetop(S& s, Args a, std::string& o, int op, bool store) {
    std::size_t at = store ? 2 : 1;
    std::int64_t nk = 0;
    if (!to_i64(a[at], nk)) return not_int(o);
    if (nk <= 0) {
      std::string n(a[0]);
      for (auto& ch : n) ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
      return reply::error(o, "ERR at least 1 input key is needed for '" + n + "' command");
    }
    if (at + 1 + static_cast<std::size_t>(nk) > a.size()) return syntax(o);
    auto keys = a.subspan(at + 1, static_cast<std::size_t>(nk));
    std::vector<double> weights(keys.size(), 1.0);
    int agg = 0;  // sum, min, max
    bool withscores = false;
    std::int64_t limit = 0;
    for (std::size_t i = at + 1 + keys.size(); i < a.size(); ++i) {
      if (op < 2 && ieq(a[i], "weights") && i + keys.size() < a.size()) {
        for (std::size_t j = 0; j < keys.size(); ++j)
          if (!parse_score(a[i + 1 + j], weights[j])) return reply::error(o, "ERR weight value is not a float");
        i += keys.size();
      } else if (op < 2 && ieq(a[i], "aggregate") && i + 1 < a.size()) {
        ++i;
        if (ieq(a[i], "sum")) agg = 0;
        else if (ieq(a[i], "min")) agg = 1;
        else if (ieq(a[i], "max")) agg = 2;
        else return syntax(o);
      } else if (!store && op != 3 && ieq(a[i], "withscores")) {
        withscores = true;
      } else if (op == 3 && ieq(a[i], "limit") && i + 1 < a.size()) {
        if (!to_i64(a[++i], limit) || limit < 0) return reply::error(o, "ERR LIMIT can't be negative");
      } else {
        return syntax(o);
      }
    }
    std::vector<std::string_view> lock(keys.begin(), keys.end());
    if (store) lock.push_back(a[1]);
    s.c_.atomically(lock, [&] {
      std::unordered_map<std::string, double> acc;
      auto combine = [&](double& cur, double v) {
        if (agg == 1) cur = std::min(cur, v);
        else if (agg == 2) cur = std::max(cur, v);
        else {
          cur += v;
          if (std::isnan(cur)) cur = 0;  // inf + -inf
        }
      };
      for (std::size_t j = 0; j < keys.size(); ++j) {
        std::unordered_map<std::string, double> src;
        bool exists = false;
        if (!zsource(s, keys[j], op >= 2 ? 1.0 : weights[j], src, exists, o)) return;
        if (j == 0) {
          acc = std::move(src);  // ZDIFF: weight 1, so the first set keeps its own scores
          continue;
        }
        if (op == 0) {
          for (auto& [m, v] : src) {
            auto [it, fresh] = acc.emplace(m, v);
            if (!fresh) combine(it->second, v);
          }
        } else if (op == 1 || op == 3) {
          for (auto it = acc.begin(); it != acc.end();) {
            auto f = src.find(it->first);
            if (f == src.end()) it = acc.erase(it);
            else combine(it->second, f->second), ++it;
          }
        } else {
          for (auto& [m, v] : src) acc.erase(m);
        }
      }
      if (op == 3) {
        auto n = static_cast<std::int64_t>(acc.size());
        return reply::integer(o, limit ? std::min(n, limit) : n);
      }
      ZItems items(acc.begin(), acc.end());
      std::sort(items.begin(), items.end(), [](auto& x, auto& y) { return x.second < y.second || (x.second == y.second && x.first < y.first); });
      if (store) {
        if (auto st = store_zset(s, a[1], items); st != Status::ok) return status_err(o, st);
        return reply::integer(o, static_cast<std::int64_t>(items.size()));
      }
      ZEmit em{s, o, withscores, {}};
      for (auto& [m, v] : items) em.add(m, v);
      em.flush();
    });
  }
  static void zunion(S& s, Args a, std::string& o) { zsetop(s, a, o, 0, false); }
  static void zinter(S& s, Args a, std::string& o) { zsetop(s, a, o, 1, false); }
  static void zdiff(S& s, Args a, std::string& o) { zsetop(s, a, o, 2, false); }
  static void zunionstore(S& s, Args a, std::string& o) { zsetop(s, a, o, 0, true); }
  static void zinterstore(S& s, Args a, std::string& o) { zsetop(s, a, o, 1, true); }
  static void zdiffstore(S& s, Args a, std::string& o) { zsetop(s, a, o, 2, true); }
  static void zintercard(S& s, Args a, std::string& o) { zsetop(s, a, o, 3, false); }
  static void zrevrange(S& s, Args a, std::string& o) {
    bool ws = a.size() == 5 && ieq(a[4], "withscores");
    if (a.size() > 5 || (a.size() == 5 && !ws)) return syntax(o);
    zrange_impl(s, a[1], a[2], a[3], false, true, ws, 0, -1, o);
  }
  static void zrangebyscore_common(S& s, Args a, std::string& o, bool rev) {
    bool ws = false;
    std::int64_t off = 0, cnt = -1;
    for (std::size_t i = 4; i < a.size(); ++i) {
      if (ieq(a[i], "withscores")) ws = true;
      else if (ieq(a[i], "limit") && i + 2 < a.size()) {
        if (!to_i64(a[i + 1], off) || !to_i64(a[i + 2], cnt)) return not_int(o);
        i += 2;
      } else return syntax(o);
    }
    zrange_impl(s, a[1], a[2], a[3], true, rev, ws, off, cnt, o);
  }
  static void zrangebyscore(S& s, Args a, std::string& o) { zrangebyscore_common(s, a, o, false); }
  static void zrevrangebyscore(S& s, Args a, std::string& o) { zrangebyscore_common(s, a, o, true); }
  static void zpop_common(S& s, Args a, std::string& o, bool max) {
    if (a.size() > 3) return wrong_args(o, a[0]);
    std::int64_t count = 1;
    bool with_count = a.size() == 3;
    if (with_count && (!to_i64(a[2], count) || count < 0)) return reply::error(o, "ERR value is out of range, must be positive");
    st_err(o, s.c_.with(a[1], Type::zset, Access::write, [&](Obj* x) {
      std::vector<std::pair<std::string, double>> got;
      if (x && count > 0) {
        auto* z = static_cast<ZSetObj*>(x);
        z->range_rank(0, static_cast<std::size_t>(count - 1), max, [&](std::string_view m, double v) { got.emplace_back(m, v); });
        for (auto& g : got) z->remove(g.first);
      }
      bool nest = with_count && s.proto_ >= 3;
      reply::array(o, nest ? got.size() : got.size() * 2);
      for (auto& [m, v] : got) {
        if (nest) reply::array(o, 2);
        reply::bulk(o, m);
        score_reply(s, o, v);
      }
    }));
  }
  static void zpopmin(S& s, Args a, std::string& o) { zpop_common(s, a, o, false); }
  static void zpopmax(S& s, Args a, std::string& o) { zpop_common(s, a, o, true); }
  static void zremrangebyrank(S& s, Args a, std::string& o) {
    std::int64_t b = 0, e = 0;
    if (!to_i64(a[2], b) || !to_i64(a[3], e)) return not_int(o);
    st_err(o, s.c_.with(a[1], Type::zset, Access::write, [&](Obj* x) {
      std::size_t n = 0;
      if (x) {
        auto* z = static_cast<ZSetObj*>(x);
        if (norm_range(b, e, static_cast<std::int64_t>(z->size()))) n = z->remove_range(static_cast<std::size_t>(b), static_cast<std::size_t>(e));
      }
      reply::integer(o, static_cast<std::int64_t>(n));
    }));
  }
  static void zremrangebyscore(S& s, Args a, std::string& o) {
    ScoreRange r;
    if (!parse_srange(a[2], a[3], r, o)) return;
    st_err(o, s.c_.with(a[1], Type::zset, Access::write, [&](Obj* x) {
      std::size_t n = 0;
      if (x) {
        auto* z = static_cast<ZSetObj*>(x);
        auto lo = z->lower_rank(r.min, r.min_ex), hi = z->lower_rank(r.max, !r.max_ex);
        if (hi > lo) n = z->remove_range(lo, hi - 1);
      }
      reply::integer(o, static_cast<std::int64_t>(n));
    }));
  }
  static void zrandmember(S& s, Args a, std::string& o) {
    std::int64_t count = 1;
    bool with_count = a.size() >= 3, ws = false;
    if (with_count && !to_i64(a[2], count)) return not_int(o);
    if (a.size() == 4) {
      if (!ieq(a[3], "withscores")) return syntax(o);
      ws = true;
    } else if (a.size() > 4) return syntax(o);
    st_err(o, s.c_.with(a[1], Type::zset, Access::read, [&](Obj* x) {
      if (!x) return with_count ? reply::array(o, 0) : reply::null(o, s.proto_);
      auto* z = static_cast<ZSetObj*>(x);
      auto& r = rng();
      if (!with_count) return reply::bulk(o, z->random(r).first);
      ZEmit em{s, o, ws, {}};
      if (count < 0) {
        for (std::int64_t i = 0; i < -count; ++i) {
          auto [m, v] = z->random(r);
          em.add(m, v);
        }
        return em.flush();
      }
      std::vector<std::pair<std::string_view, double>> all;
      z->range_rank(0, z->size() - 1, false, [&](std::string_view m, double v) { all.emplace_back(m, v); });
      auto n = std::min(static_cast<std::size_t>(count), all.size());
      if (n == all.size())
        for (auto& [m, v] : all) em.add(m, v);
      else
        for (auto i : distinct_sample(all.size(), n)) em.add(all[i].first, all[i].second);
      em.flush();
    }));
  }
  static void zscan(S& s, Args a, std::string& o) {
    std::uint64_t cur = 0;
    if (!parse_cursor(a[2], cur, o)) return;
    std::string_view pattern = "*";
    std::int64_t count = 10;
    if (!parse_scan_opts(a, 3, pattern, count, nullptr, o)) return;
    std::vector<std::pair<std::string, double>> out;
    std::uint64_t next = 0;
    auto st = s.c_.with(a[1], Type::zset, Access::read, [&](Obj* x) {
      if (!x) return;
      next = static_cast<ZSetObj*>(x)->scan(cur, static_cast<std::size_t>(count), [&](std::string_view k, double v) {
        if (pattern == "*" || Cache::glob(pattern, k)) out.emplace_back(k, v);
      });
    });
    if (st != Status::ok) return status_err(o, st);
    reply::array(o, 2);
    reply::bulk(o, std::to_string(next));
    reply::array(o, out.size() * 2);
    for (auto& [k, v] : out) reply::bulk(o, k), reply::bulk(o, format_score(v));
  }

  // ---- keys (multi-type)
  static void rename_common(S& s, Args a, std::string& o, bool nx) {
    bool done = false;
    auto st = s.c_.rename(a[1], a[2], nx, done);
    if (st == Status::not_found) return reply::error(o, "ERR no such key");
    if (st != Status::ok) return status_err(o, st);
    nx ? reply::integer(o, done ? 1 : 0) : reply::simple(o, "OK");
  }
  static void rename(S& s, Args a, std::string& o) { rename_common(s, a, o, false); }
  static void renamenx(S& s, Args a, std::string& o) { rename_common(s, a, o, true); }
  static void copy(S& s, Args a, std::string& o) {
    bool replace = false;
    for (std::size_t i = 3; i < a.size(); ++i) {
      if (ieq(a[i], "replace")) replace = true;
      else if (ieq(a[i], "db") && i + 1 < a.size()) {
        if (a[++i] != "0") return reply::error(o, "ERR DB index is out of range (the RStratix cache has one database, 0)");
      } else return syntax(o);
    }
    if (a[1] == a[2]) return reply::error(o, "ERR source and destination objects are the same");
    bool done = false;
    auto st = s.c_.copy(a[1], a[2], replace, done);
    if (st != Status::ok) return status_err(o, st);
    reply::integer(o, done ? 1 : 0);
  }
  static void object(S& s, Args a, std::string& o) {
    if (a.size() == 3 && ieq(a[1], "encoding")) {
      auto e = s.c_.encoding(a[2]);
      return e ? reply::bulk(o, *e) : reply::null(o, s.proto_);
    }
    if (a.size() == 2 && ieq(a[1], "help")) {
      reply::array(o, 1);
      return reply::simple(o, "OBJECT ENCODING <key>");
    }
    reply::error(o, "ERR unknown subcommand '" + std::string(a.size() > 1 ? a[1] : "") + "'. Try OBJECT HELP.");
  }


  // ---- transactions. Queued commands run back to back on EXEC; WATCH makes EXEC fail
  // (null reply) when a watched key was written after WATCH.
  static void multi(S& s, Args, std::string& o) {
    if (s.in_multi_) return reply::error(o, "ERR MULTI calls can not be nested");
    s.in_multi_ = true;
    s.multi_error_ = false;
    s.queued_.clear();
    reply::simple(o, "OK");
  }
  static void discard(S& s, Args, std::string& o) {
    if (!s.in_multi_) return reply::error(o, "ERR DISCARD without MULTI");
    s.in_multi_ = s.multi_error_ = false;
    s.queued_.clear();
    s.watched_.clear();
    reply::simple(o, "OK");
  }
  static void exec(S& s, Args, std::string& o) {
    if (!s.in_multi_) return reply::error(o, "ERR EXEC without MULTI");
    auto q = std::move(s.queued_);
    bool aborted = s.multi_error_;
    auto watched = std::move(s.watched_);
    s.queued_.clear();
    s.watched_.clear();
    s.in_multi_ = s.multi_error_ = false;
    if (aborted) return reply::error(o, "EXECABORT Transaction discarded because of previous errors.");
    // Atomic, as in Redis: hold the shards of every key the transaction (and WATCH) names
    // while checking the watched keys and running the commands, so no other client's
    // command lands in between. A command touching the whole keyspace locks every shard.
    std::vector<std::string_view> keys, argv;
    bool all = false;
    for (auto& [k, v] : watched) keys.push_back(k);
    for (auto& cmd : q) {
      argv.assign(cmd.begin(), cmd.end());
      char buf[32];
      auto it = table().find(lower_name(argv[0], buf));
      if (it == table().end()) continue;
      if (!command_keys(it->second, it->first, argv, keys) && touches_keyspace(it->second, it->first)) all = true;
    }
    struct Txn {
      Cache& c;
      bool& in_exec;
      Txn(Cache& cc, bool& ie, std::span<const std::string_view> k, bool a) : c(cc), in_exec(ie) { c.txn_begin(k, a), in_exec = true; }
      ~Txn() { in_exec = false, c.txn_end(); }
    } txn(s.c_, s.in_exec_, keys, all);
    for (auto& [k, v] : watched)
      if (s.c_.key_version(k) != v) return s.proto_ >= 3 ? reply::null(o, 3) : void(o.append("*-1\r\n"));
    reply::array(o, q.size());
    for (auto& cmd : q) {
      argv.assign(cmd.begin(), cmd.end());
      s.execute(argv, o);
    }
  }
  static void watch(S& s, Args a, std::string& o) {
    if (s.in_multi_) return reply::error(o, "ERR WATCH inside MULTI is not allowed");
    for (std::size_t i = 1; i < a.size(); ++i) s.watched_.emplace_back(std::string(a[i]), s.c_.key_version(a[i]));
    reply::simple(o, "OK");
  }
  static void unwatch(S& s, Args, std::string& o) {
    s.watched_.clear();
    reply::simple(o, "OK");
  }

  // ---- blocking pops. Nothing available: no reply, the session waits (see blocked()).
  static bool parse_timeout(std::string_view w, std::int64_t& deadline, std::string& o) {
    double t = 0;
    if (!parse_score(w, t) || std::isinf(t)) return reply::error(o, "ERR timeout is not a float or out of range"), false;
    if (t < 0) return reply::error(o, "ERR timeout is negative"), false;
    deadline = t == 0 ? 0 : now_ms() + static_cast<std::int64_t>(t * 1000.0 + 0.5);
    return true;
  }
  static void block_on(S& s, std::vector<std::string> keys, std::int64_t deadline, std::string& o) {
    if (s.in_exec_ || s.in_multi_) return s.proto_ >= 3 ? reply::null(o, 3) : void(o.append("*-1\r\n"));  // never blocks in a transaction
    if (deadline && now_ms() >= deadline) return s.proto_ >= 3 ? reply::null(o, 3) : void(o.append("*-1\r\n"));
    s.blocked_ = true;
    s.blocked_keys_ = std::move(keys);
    s.block_deadline_ = deadline;
  }
  static void bpop_common(S& s, Args a, std::string& o, bool left) {
    std::int64_t deadline = 0;
    if (!s.block_retry_ && !parse_timeout(a.back(), deadline, o)) return;
    if (s.block_retry_) deadline = s.block_deadline_;
    for (std::size_t i = 1; i + 1 < a.size(); ++i) {
      bool done = false;
      auto st = s.c_.with(a[i], Type::list, Access::write, [&](Obj* x) {
        if (!x) return;
        auto* l = static_cast<ListObj*>(x);
        auto emit = [&](std::string_view v) {
          reply::array(o, 2);
          reply::bulk(o, a[i]);
          reply::bulk(o, v);
        };
        done = left ? l->pop_front(emit) : l->pop_back(emit);
      });
      if (st != Status::ok) return status_err(o, st);
      if (done) return void(s.blocked_ = false);
    }
    block_on(s, std::vector<std::string>(a.begin() + 1, a.end() - 1), deadline, o);
  }
  static void blpop(S& s, Args a, std::string& o) { bpop_common(s, a, o, true); }
  static void brpop(S& s, Args a, std::string& o) { bpop_common(s, a, o, false); }
  static void bmove_common(S& s, std::string_view src, std::string_view dst, bool fl, bool tl, std::string_view timeout, std::string& o) {
    std::int64_t deadline = 0;
    if (!s.block_retry_ && !parse_timeout(timeout, deadline, o)) return;
    if (s.block_retry_) deadline = s.block_deadline_;
    auto before = o.size();
    move_common(s, src, dst, fl, tl, o);
    bool empty = o.size() > before && (o.compare(before, std::string::npos, "$-1\r\n") == 0 || o.compare(before, std::string::npos, "_\r\n") == 0);
    if (!empty) return void(s.blocked_ = false);
    o.resize(before);
    block_on(s, {std::string(src)}, deadline, o);
  }
  static void blmove(S& s, Args a, std::string& o) {
    bool fl, tl;
    if (!side(a[3], fl) || !side(a[4], tl)) return syntax(o);
    bmove_common(s, a[1], a[2], fl, tl, a[5], o);
  }
  static void brpoplpush(S& s, Args a, std::string& o) { bmove_common(s, a[1], a[2], false, true, a[3], o); }
  static void bzpop_common(S& s, Args a, std::string& o, bool max) {
    std::int64_t deadline = 0;
    if (!s.block_retry_ && !parse_timeout(a.back(), deadline, o)) return;
    if (s.block_retry_) deadline = s.block_deadline_;
    for (std::size_t i = 1; i + 1 < a.size(); ++i) {
      bool done = false;
      auto st = s.c_.with(a[i], Type::zset, Access::write, [&](Obj* x) {
        if (!x || !x->size()) return;
        auto* z = static_cast<ZSetObj*>(x);
        std::string m;
        double sc = 0;
        z->range_rank(0, 0, max, [&](std::string_view mm, double v) { m.assign(mm), sc = v; });
        z->remove(m);
        reply::array(o, 3);
        reply::bulk(o, a[i]);
        reply::bulk(o, m);
        score_reply(s, o, sc);
        done = true;
      });
      if (st != Status::ok) return status_err(o, st);
      if (done) return void(s.blocked_ = false);
    }
    block_on(s, std::vector<std::string>(a.begin() + 1, a.end() - 1), deadline, o);
  }
  static void bzpopmin(S& s, Args a, std::string& o) { bzpop_common(s, a, o, false); }
  static void bzpopmax(S& s, Args a, std::string& o) { bzpop_common(s, a, o, true); }
  // ---- LMPOP / ZMPOP: numkeys at a[at], then keys, LEFT|RIGHT (MIN|MAX), [COUNT n].
  struct MPop {
    std::vector<std::string_view> keys;
    bool first = true;  // LEFT / MIN
    std::int64_t count = 1;
  };
  static bool parse_mpop(Args a, std::size_t at, bool zset, MPop& m, std::string& o) {
    std::int64_t nk = 0;
    if (!to_i64(a[at], nk) || nk <= 0) return reply::error(o, "ERR numkeys should be greater than 0"), false;
    std::size_t i = at + 1 + static_cast<std::size_t>(nk);
    if (i >= a.size()) return syntax(o), false;
    m.keys.assign(a.begin() + static_cast<std::ptrdiff_t>(at + 1), a.begin() + static_cast<std::ptrdiff_t>(i));
    if (ieq(a[i], zset ? "min" : "left")) m.first = true;
    else if (ieq(a[i], zset ? "max" : "right")) m.first = false;
    else return syntax(o), false;
    ++i;
    if (i + 2 == a.size() && ieq(a[i], "count")) {
      if (!to_i64(a[i + 1], m.count) || m.count <= 0) return reply::error(o, "ERR count should be greater than 0"), false;
    } else if (i != a.size()) {
      return syntax(o), false;
    }
    return true;
  }
  // Pops from the first non-empty key; false when all are empty (nothing written).
  static bool mpop_run(S& s, const MPop& m, bool zset, std::string& o) {
    for (auto k : m.keys) {
      bool done = false;
      auto st = s.c_.with(k, zset ? Type::zset : Type::list, Access::write, [&](Obj* x) {
        if (!x || !x->size()) return;
        done = true;
        reply::array(o, 2);
        reply::bulk(o, k);
        if (!zset) {
          auto* l = static_cast<ListObj*>(x);
          auto n = std::min<std::size_t>(static_cast<std::size_t>(m.count), l->size());
          reply::array(o, n);
          for (std::size_t j = 0; j < n; ++j) {
            auto emit = [&](std::string_view v) { reply::bulk(o, v); };
            m.first ? l->pop_front(emit) : l->pop_back(emit);
          }
          return;
        }
        auto* z = static_cast<ZSetObj*>(x);
        ZItems got;
        z->range_rank(0, std::min<std::size_t>(static_cast<std::size_t>(m.count), z->size()) - 1, !m.first,
                      [&](std::string_view mm, double v) { got.emplace_back(std::string(mm), v); });
        for (auto& g : got) z->remove(g.first);
        reply::array(o, got.size());
        for (auto& [mm, v] : got) {
          reply::array(o, 2);
          reply::bulk(o, mm);
          score_reply(s, o, v);
        }
      });
      if (st != Status::ok) return status_err(o, st), true;
      if (done) return true;
    }
    return false;
  }
  static void mpop_null(S& s, std::string& o) { s.proto_ >= 3 ? reply::null(o, 3) : void(o.append("*-1\r\n")); }
  static void lmpop(S& s, Args a, std::string& o) {
    MPop m;
    if (parse_mpop(a, 1, false, m, o) && !mpop_run(s, m, false, o)) mpop_null(s, o);
  }
  static void zmpop(S& s, Args a, std::string& o) {
    MPop m;
    if (parse_mpop(a, 1, true, m, o) && !mpop_run(s, m, true, o)) mpop_null(s, o);
  }
  static void bmpop_common(S& s, Args a, std::string& o, bool zset) {
    std::int64_t deadline = 0;
    if (!s.block_retry_ && !parse_timeout(a[1], deadline, o)) return;
    if (s.block_retry_) deadline = s.block_deadline_;
    MPop m;
    if (!parse_mpop(a, 2, zset, m, o)) return;
    if (mpop_run(s, m, zset, o)) return void(s.blocked_ = false);
    block_on(s, std::vector<std::string>(m.keys.begin(), m.keys.end()), deadline, o);
  }
  static void blmpop(S& s, Args a, std::string& o) { bmpop_common(s, a, o, false); }
  static void bzmpop(S& s, Args a, std::string& o) { bmpop_common(s, a, o, true); }

  // ---- bitmaps (strings addressed bit by bit; bit 0 is the most significant of byte 0)
  static bool parse_bit_offset(std::string_view w, std::uint64_t& off, std::string& o) {
    std::int64_t v = 0;
    if (!to_i64(w, v) || v < 0 || v >= (std::int64_t{1} << 32))
      return reply::error(o, "ERR bit offset is not an integer or out of range"), false;
    off = static_cast<std::uint64_t>(v);
    return true;
  }
  static void setbit(S& s, Args a, std::string& o) {
    std::uint64_t off = 0;
    if (!parse_bit_offset(a[2], off, o)) return;
    if (a[3] != "0" && a[3] != "1") return reply::error(o, "ERR bit is not an integer or out of range");
    bool on = a[3] == "1";
    auto byte_at = static_cast<std::int64_t>(off >> 3);
    unsigned mask = 0x80u >> (off & 7);
    std::string_view key = a[1];
    s.c_.atomically({&key, 1}, [&] {  // read-modify-write of one byte
      unsigned char cur = 0;
      auto st = s.c_.getrange(key, byte_at, byte_at, [&](std::string_view v) {
        if (!v.empty()) cur = static_cast<unsigned char>(v[0]);
      });
      if (st != Status::ok) return status_err(o, st);
      bool old = cur & mask;
      char nb = static_cast<char>(on ? (cur | mask) : (cur & ~mask));
      std::size_t n = 0;
      st = s.c_.setrange(key, static_cast<std::size_t>(byte_at), {&nb, 1}, n);
      if (st != Status::ok) return status_err(o, st);
      reply::integer(o, old);
    });
  }
  static void getbit(S& s, Args a, std::string& o) {
    std::uint64_t off = 0;
    if (!parse_bit_offset(a[2], off, o)) return;
    auto byte_at = static_cast<std::int64_t>(off >> 3);
    unsigned char cur = 0;
    auto st = s.c_.getrange(a[1], byte_at, byte_at, [&](std::string_view v) {
      if (!v.empty()) cur = static_cast<unsigned char>(v[0]);
    });
    if (st != Status::ok) return status_err(o, st);
    reply::integer(o, (cur & (0x80u >> (off & 7))) ? 1 : 0);
  }
  static bool bit_at(std::string_view v, std::int64_t i) { return static_cast<unsigned char>(v[static_cast<std::size_t>(i >> 3)]) & (0x80u >> (i & 7)); }
  // [start, end] range options of BITCOUNT / BITPOS from a[i] on, as bit indexes of v.
  static bool bit_range(Args a, std::size_t i, std::string_view v, std::int64_t& sb, std::int64_t& eb, bool& end_given, std::string& o) {
    auto len = static_cast<std::int64_t>(v.size());
    std::int64_t st = 0, en = -1;
    bool bits = false;
    end_given = false;
    if (i < a.size() && !to_i64(a[i], st)) return not_int(o), false;
    if (i + 1 < a.size()) {
      if (!to_i64(a[i + 1], en)) return not_int(o), false;
      end_given = true;
    }
    if (i + 2 < a.size()) {
      if (ieq(a[i + 2], "bit")) bits = true;
      else if (!ieq(a[i + 2], "byte")) return syntax(o), false;
    }
    if (i + 3 < a.size()) return syntax(o), false;
    auto total = bits ? len * 8 : len;
    if (st < 0) st = std::max<std::int64_t>(0, st + total);
    if (en < 0) en = std::max<std::int64_t>(-1, en + total);
    if (en >= total) en = total - 1;
    sb = bits ? st : st * 8;
    eb = bits ? en : en * 8 + 7;
    return true;
  }
  static void bitcount(S& s, Args a, std::string& o) {
    if (a.size() == 3) return syntax(o);
    std::string v;
    auto st = s.c_.getrange(a[1], 0, -1, [&](std::string_view x) { v.assign(x); });
    if (st != Status::ok) return status_err(o, st);
    std::int64_t sb = 0, eb = 0;
    bool eg = false;
    if (!bit_range(a, 2, v, sb, eb, eg, o)) return;
    std::int64_t n = 0;
    for (std::int64_t i = sb; i <= eb;) {
      if ((i & 7) == 0 && i + 7 <= eb) {
        n += std::popcount(static_cast<unsigned char>(v[static_cast<std::size_t>(i >> 3)]));
        i += 8;
      } else {
        n += bit_at(v, i), ++i;
      }
    }
    reply::integer(o, n);
  }
  static void bitpos(S& s, Args a, std::string& o) {
    if (a[2] != "0" && a[2] != "1") return reply::error(o, "ERR The bit argument must be 1 or 0.");
    bool want = a[2] == "1";
    std::string v;
    auto st = s.c_.getrange(a[1], 0, -1, [&](std::string_view x) { v.assign(x); });
    if (st != Status::ok) return status_err(o, st);
    std::int64_t sb = 0, eb = 0;
    bool end_given = false;
    if (!bit_range(a, 3, v, sb, eb, end_given, o)) return;
    if (v.empty()) return reply::integer(o, want ? -1 : 0);
    if (sb > eb) return reply::integer(o, -1);
    for (std::int64_t i = sb; i <= eb;) {
      if ((i & 7) == 0 && i + 7 <= eb && static_cast<unsigned char>(v[static_cast<std::size_t>(i >> 3)]) == (want ? 0x00 : 0xFF)) {
        i += 8;
        continue;
      }
      if (bit_at(v, i) == want) return reply::integer(o, i);
      ++i;
    }
    // looking for a clear bit with no explicit end: the first bit past the string is clear
    reply::integer(o, !want && !end_given ? eb + 1 : -1);
  }

  static void unsupported(S&, Args a, std::string& o) {
    std::string n(a[0]);
    for (auto& ch : n) ch = static_cast<char>(std::toupper(static_cast<unsigned char>(ch)));
    reply::error(o, "ERR " + n + " is not supported by the RStratix cache (see docs/CACHE-GUIDE.md, \"What is not supported\")");
  }

  // Key arguments of a command, appended to `keys`; false when the table cannot tell
  // (keyless commands).
  // ---- Pub/Sub
  static bool allowed_subscribed(std::string_view n) {
    return n == "subscribe" || n == "psubscribe" || n == "ssubscribe" || n == "unsubscribe" || n == "punsubscribe" ||
           n == "sunsubscribe" || n == "ping" || n == "quit" || n == "reset";
  }
  static const char* sub_word(PubSub::Kind k, bool sub) {
    switch (k) {
      case PubSub::Kind::channel: return sub ? "subscribe" : "unsubscribe";
      case PubSub::Kind::pattern: return sub ? "psubscribe" : "punsubscribe";
      case PubSub::Kind::shard: return sub ? "ssubscribe" : "sunsubscribe";
    }
    return "";
  }
  static void sub_reply(S& s, std::string& o, PubSub::Kind k, bool sub, std::optional<std::string_view> name) {
    reply::push(o, 3, s.proto_);
    reply::bulk(o, sub_word(k, sub));
    if (name) reply::bulk(o, *name);
    else reply::null(o, s.proto_);
    reply::integer(o, static_cast<std::int64_t>(s.subscriptions(k == PubSub::Kind::shard)));
  }
  static void do_subscribe(S& s, Args a, std::string& o, PubSub::Kind k) {
    if (!s.h_.push) return reply::error(o, "ERR Pub/Sub is not available on this connection");
    if (s.in_exec_) return reply::error(o, "ERR " + std::string(sub_word(k, true)) + " is not allowed inside a transaction");
    if (!s.sink_) {
      s.sink_ = std::make_unique<RespSession::SubSink>();
      s.sink_->push = s.h_.push;
    }
    s.sink_->proto.store(s.proto_, std::memory_order_relaxed);
    auto& names = s.sink_->names[static_cast<int>(k)];
    for (std::size_t i = 1; i < a.size(); ++i) {
      if (names.emplace(a[i]).second) s.c_.pubsub().subscribe(k, a[i], s.sink_.get());
      sub_reply(s, o, k, true, a[i]);
    }
  }
  static void do_unsubscribe(S& s, Args a, std::string& o, PubSub::Kind k) {
    auto* names = s.sink_ ? &s.sink_->names[static_cast<int>(k)] : nullptr;
    if (a.size() == 1) {  // all of this kind
      if (!names || names->empty()) return sub_reply(s, o, k, false, std::nullopt);
      std::vector<std::string> all(names->begin(), names->end());
      for (auto& n : all) {
        s.c_.pubsub().unsubscribe(k, n, s.sink_.get());
        names->erase(n);
        sub_reply(s, o, k, false, n);
      }
      return;
    }
    for (std::size_t i = 1; i < a.size(); ++i) {
      if (names) {
        if (auto it = names->find(a[i]); it != names->end()) {
          s.c_.pubsub().unsubscribe(k, a[i], s.sink_.get());
          names->erase(it);
        }
      }
      sub_reply(s, o, k, false, a[i]);
    }
  }
  static void subscribe(S& s, Args a, std::string& o) { do_subscribe(s, a, o, PubSub::Kind::channel); }
  static void psubscribe(S& s, Args a, std::string& o) { do_subscribe(s, a, o, PubSub::Kind::pattern); }
  static void ssubscribe(S& s, Args a, std::string& o) { do_subscribe(s, a, o, PubSub::Kind::shard); }
  static void unsubscribe(S& s, Args a, std::string& o) { do_unsubscribe(s, a, o, PubSub::Kind::channel); }
  static void punsubscribe(S& s, Args a, std::string& o) { do_unsubscribe(s, a, o, PubSub::Kind::pattern); }
  static void sunsubscribe(S& s, Args a, std::string& o) { do_unsubscribe(s, a, o, PubSub::Kind::shard); }
  static void publish(S& s, Args a, std::string& o) { reply::integer(o, static_cast<std::int64_t>(s.c_.pubsub().publish(false, a[1], a[2]))); }
  static void spublish(S& s, Args a, std::string& o) { reply::integer(o, static_cast<std::int64_t>(s.c_.pubsub().publish(true, a[1], a[2]))); }
  static void pubsub(S& s, Args a, std::string& o) {
    auto& ps = s.c_.pubsub();
    // a tenant sees only its own channels
    std::string pre = s.principal_.confined ? s.principal_.tenant + "." : std::string();
    auto sub = a[1];
    bool shard = ieq(sub, "shardchannels") || ieq(sub, "shardnumsub");
    if (ieq(sub, "channels") || ieq(sub, "shardchannels")) {
      if (a.size() > 3) return wrong_args(o, "pubsub|" + std::string(sub));
      std::vector<std::string> names;
      ps.channels(shard, a.size() == 3 ? a[2] : std::string_view(), [&](std::string_view n) {
        if (n.starts_with(pre)) names.emplace_back(n);
      });
      reply::array(o, names.size());
      for (auto& n : names) reply::bulk(o, n);
    } else if (ieq(sub, "numsub") || ieq(sub, "shardnumsub")) {
      reply::map(o, a.size() - 2, s.proto_);
      for (std::size_t i = 2; i < a.size(); ++i) {
        reply::bulk(o, a[i]);
        reply::integer(o, a[i].starts_with(pre) ? static_cast<std::int64_t>(ps.subscribers(shard, a[i])) : 0);
      }
    } else if (ieq(sub, "numpat")) {
      reply::integer(o, pre.empty() ? static_cast<std::int64_t>(ps.patterns()) : 0);
    } else {
      reply::error(o, "ERR unknown subcommand '" + std::string(sub.substr(0, 64)) + "'. Try PUBSUB HELP.");
    }
  }

  // ---- HyperLogLog
  static constexpr std::string_view kNotHll = "WRONGTYPE Key is not a valid HyperLogLog string value.";
  // Reads a string key: false and an error reply when it holds another type.
  static bool read_string(S& s, std::string_view key, std::string& v, bool& exists, std::string& o) {
    auto t = s.c_.type(key);
    exists = t.has_value();
    if (t && *t != Type::string) return status_err(o, Status::wrong_type), false;
    v.clear();
    if (exists) s.c_.get(key, [&](std::string_view x) { v.assign(x); });
    return true;
  }
  static void pfadd(S& s, Args a, std::string& o) {
    std::string_view key = a[1];
    s.c_.atomically({&key, 1}, [&] {
      std::string v;
      bool exists = false;
      if (!read_string(s, key, v, exists, o)) return;
      bool rewrite = !exists;
      if (!exists) v = algo::hll_empty();
      else if (!algo::hll_valid(v)) return reply::error(o, kNotHll);
      else if (v[4] != 0) rewrite = true, algo::hll_to_dense(v);  // sparse (written by Redis): store dense
      std::size_t lo = v.size(), hi = 0;
      bool changed = false;
      for (std::size_t i = 2; i < a.size(); ++i) changed |= algo::hll_add(v, a[i], lo, hi);
      Status st = Status::ok;
      std::size_t n = 0;
      if (rewrite) st = exists ? s.c_.setrange(key, 0, v, n) : s.c_.set(key, v);
      else if (changed) st = s.c_.setrange(key, lo, std::string_view(v).substr(lo, hi - lo + 1), n);
      if (st != Status::ok) return status_err(o, st);
      reply::integer(o, changed || !exists ? 1 : 0);
    });
  }
  static void pfcount(S& s, Args a, std::string& o) {
    auto keys = a.subspan(1);
    s.c_.atomically(keys, [&] {
      std::vector<std::uint8_t> regs(algo::kHllRegisters);
      for (auto key : keys) {
        std::string v;
        bool exists = false;
        if (!read_string(s, key, v, exists, o)) return;
        if (!exists) continue;
        std::uint64_t card = 0;
        if (keys.size() == 1 && algo::hll_valid(v) && algo::hll_cached(v, card)) return reply::integer(o, static_cast<std::int64_t>(card));
        if (!algo::hll_registers(v, regs.data(), true)) return reply::error(o, kNotHll);
        if (keys.size() == 1 && v.size() == algo::kHllDenseBytes && v[4] == 0) {
          // one dense key: store the estimate in its header, so the next PFCOUNT before a
          // change reads it instead of summing 16,384 registers (as Redis does)
          auto card = algo::hll_count(regs.data());
          std::string b(8, '\0');
          for (int i = 0; i < 8; ++i) b[static_cast<std::size_t>(i)] = static_cast<char>((card >> (8 * i)) & 0xff);
          std::size_t n = 0;
          s.c_.setrange(key, 8, b, n);
          return reply::integer(o, static_cast<std::int64_t>(card));
        }
      }
      reply::integer(o, static_cast<std::int64_t>(algo::hll_count(regs.data())));
    });
  }
  static void pfmerge(S& s, Args a, std::string& o) {
    auto keys = a.subspan(1);
    s.c_.atomically(keys, [&] {
      std::vector<std::uint8_t> regs(algo::kHllRegisters);
      bool dest_exists = false;
      for (std::size_t i = 0; i < keys.size(); ++i) {
        std::string v;
        bool exists = false;
        if (!read_string(s, keys[i], v, exists, o)) return;
        if (i == 0) dest_exists = exists;
        if (exists && !algo::hll_registers(v, regs.data(), true)) return reply::error(o, kNotHll);
      }
      auto d = algo::hll_dense(regs.data());
      std::size_t n = 0;
      // in place keeps the destination's expiry, as Redis does
      auto st = dest_exists ? s.c_.setrange(keys[0], 0, d, n) : s.c_.set(keys[0], d);
      if (st != Status::ok) return status_err(o, st);
      reply::simple(o, "OK");
    });
  }

  // ---- BITOP / BITFIELD
  static void bitop(S& s, Args a, std::string& o) {
    enum Op { AND, OR, XOR, NOT, DIFF, DIFF1, ANDOR, ONE } op;
    auto w = a[1];
    if (ieq(w, "and")) op = AND;
    else if (ieq(w, "or")) op = OR;
    else if (ieq(w, "xor")) op = XOR;
    else if (ieq(w, "not")) op = NOT;
    else if (ieq(w, "diff")) op = DIFF;
    else if (ieq(w, "diff1")) op = DIFF1;
    else if (ieq(w, "andor")) op = ANDOR;
    else if (ieq(w, "one")) op = ONE;
    else return syntax(o);
    auto srcs = a.subspan(3);
    if (op == NOT && srcs.size() != 1) return reply::error(o, "ERR BITOP NOT must be called with a single source key.");
    if ((op == DIFF || op == DIFF1 || op == ANDOR) && srcs.size() < 2)
      return reply::error(o, "ERR BITOP " + std::string(op == DIFF ? "DIFF" : op == DIFF1 ? "DIFF1" : "ANDOR") +
                                 " must be called with at least two source keys.");
    s.c_.atomically(a.subspan(2), [&] {
      std::vector<std::string> v(srcs.size());
      std::size_t len = 0;
      for (std::size_t i = 0; i < srcs.size(); ++i) {
        bool exists = false;
        if (!read_string(s, srcs[i], v[i], exists, o)) return;
        len = std::max(len, v[i].size());
      }
      std::string r(len, '\0');
      auto at = [&](std::size_t k, std::size_t i) -> unsigned { return i < v[k].size() ? static_cast<unsigned char>(v[k][i]) : 0u; };
      for (std::size_t i = 0; i < len; ++i) {
        unsigned x = at(0, i), rest = 0, once = 0, twice = 0;
        for (std::size_t k = 1; k < v.size(); ++k) rest |= at(k, i);
        for (std::size_t k = 0; k < v.size(); ++k) twice |= once & at(k, i), once |= at(k, i);
        unsigned res = 0;
        switch (op) {
          case AND:
            res = 0xff;
            for (std::size_t k = 0; k < v.size(); ++k) res &= at(k, i);
            break;
          case OR: res = x | rest; break;
          case XOR:
            for (std::size_t k = 0; k < v.size(); ++k) res ^= at(k, i);
            break;
          case NOT: res = ~x & 0xff; break;
          case DIFF: res = x & ~rest & 0xff; break;
          case DIFF1: res = ~x & rest & 0xff; break;
          case ANDOR: res = x & rest; break;
          case ONE: res = once & ~twice & 0xff; break;
        }
        r[i] = static_cast<char>(res);
      }
      if (len == 0) {
        s.c_.del(a[2]);
        return reply::integer(o, 0);
      }
      auto st = s.c_.set(a[2], r);
      if (st != Status::ok) return status_err(o, st);
      reply::integer(o, static_cast<std::int64_t>(len));
    });
  }
  struct BfOp {
    enum Kind { get, set, incrby } kind;
    algo::BitType t;
    std::uint64_t off;
    std::int64_t arg = 0;
    algo::Overflow ov;
  };
  static void bitfield_impl(S& s, Args a, std::string& o, bool ro) {
    std::vector<BfOp> ops;
    auto ov = algo::Overflow::wrap;
    std::uint64_t max_bits = s.c_.max_value() * 8;
    for (std::size_t i = 2; i < a.size();) {
      auto w = a[i];
      if (ieq(w, "overflow")) {
        if (ro) return reply::error(o, "ERR BITFIELD_RO only supports the GET subcommand");
        if (i + 1 >= a.size()) return syntax(o);
        if (ieq(a[i + 1], "wrap")) ov = algo::Overflow::wrap;
        else if (ieq(a[i + 1], "sat")) ov = algo::Overflow::sat;
        else if (ieq(a[i + 1], "fail")) ov = algo::Overflow::fail;
        else return reply::error(o, "ERR Invalid OVERFLOW type specified");
        i += 2;
        continue;
      }
      BfOp op{};
      if (ieq(w, "get")) op.kind = BfOp::get;
      else if (ieq(w, "set")) op.kind = BfOp::set;
      else if (ieq(w, "incrby")) op.kind = BfOp::incrby;
      else return syntax(o);
      if (ro && op.kind != BfOp::get) return reply::error(o, "ERR BITFIELD_RO only supports the GET subcommand");
      std::size_t need = op.kind == BfOp::get ? 3 : 4;
      if (i + need > a.size()) return syntax(o);
      if (!algo::parse_bit_type(a[i + 1], op.t))
        return reply::error(o, "ERR Invalid bitfield type. Use something like i16 u8. Note that u64 is not supported but i64 is.");
      auto offs = a[i + 2];
      bool mul = !offs.empty() && offs[0] == '#';
      std::int64_t off = 0;
      if (!to_i64(mul ? offs.substr(1) : offs, off) || off < 0) return reply::error(o, "ERR bit offset is not an integer or out of range");
      auto bits = static_cast<std::uint64_t>(off) * (mul ? op.t.bits : 1);
      if (bits + op.t.bits > max_bits) return reply::error(o, "ERR bit offset is not an integer or out of range");
      op.off = bits;
      if (op.kind != BfOp::get && !to_i64(a[i + 3], op.arg)) return not_int(o);
      op.ov = ov;
      ops.push_back(op);
      i += need;
    }
    std::string_view key = a[1];
    s.c_.atomically({&key, 1}, [&] {
      std::string v;
      bool exists = false;
      if (!read_string(s, key, v, exists, o)) return;
      std::size_t lo = std::string::npos, hi = 0;
      std::string r;
      reply::array(r, ops.size());
      for (auto& op : ops) {
        auto old = algo::bf_get(v, op.off, op.t);
        if (op.kind == BfOp::get) {
          reply::integer(r, old);
          continue;
        }
        algo::i128 want = op.kind == BfOp::set ? static_cast<algo::i128>(op.arg) : static_cast<algo::i128>(old) + op.arg;
        std::int64_t nv = 0;
        if (!algo::bf_fit(want, op.t, op.ov, nv)) {
          reply::null(r, s.proto_);
          continue;
        }
        algo::bf_set(v, op.off, op.t, nv);
        lo = std::min<std::size_t>(lo, op.off >> 3);
        hi = std::max<std::size_t>(hi, (op.off + op.t.bits - 1) >> 3);
        reply::integer(r, op.kind == BfOp::set ? old : nv);
      }
      if (lo != std::string::npos) {
        std::size_t n = 0;
        auto st = s.c_.setrange(key, lo, std::string_view(v).substr(lo, hi - lo + 1), n);
        if (st != Status::ok) return status_err(o, st);
      }
      o += r;
    });
  }
  static void bitfield(S& s, Args a, std::string& o) { bitfield_impl(s, a, o, false); }
  static void bitfield_ro(S& s, Args a, std::string& o) { bitfield_impl(s, a, o, true); }

  // ---- geo (positions are sorted-set members scored by their 52-bit geohash)
  static bool parse_lonlat(std::string_view x, std::string_view y, algo::GeoPoint& p, std::string& o) {
    double lon = 0, lat = 0;
    if (!parse_score(x, lon) || !parse_score(y, lat)) return reply::error(o, "ERR value is not a valid float"), false;
    if (!algo::geo_valid(lon, lat)) {
      char b[128];
      std::snprintf(b, sizeof b, "ERR invalid longitude,latitude pair %f,%f", lon, lat);
      return reply::error(o, b), false;
    }
    p = {lon, lat};
    return true;
  }
  static void geo_coord(S& s, std::string& o, algo::GeoPoint p) {
    reply::array(o, 2);
    reply::dbl(o, p.lon, s.proto_);
    reply::dbl(o, p.lat, s.proto_);
  }
  static void geo_dist(S& s, std::string& o, double d) {
    char b[64];
    std::snprintf(b, sizeof b, "%.4f", d);
    if (s.proto_ >= 3) reply::dbl(o, std::strtod(b, nullptr), 3);
    else reply::bulk(o, b);
  }
  static void geoadd(S& s, Args a, std::string& o) {
    ZSetObj::AddFlags f;
    bool ch = false;
    std::size_t i = 2;
    for (; i < a.size(); ++i) {
      if (ieq(a[i], "nx")) f.nx = true;
      else if (ieq(a[i], "xx")) f.xx = true;
      else if (ieq(a[i], "ch")) ch = true;
      else break;
    }
    if (f.nx && f.xx) return reply::error(o, "ERR XX and NX options at the same time are not compatible");
    if (i >= a.size() || (a.size() - i) % 3 != 0) return syntax(o);
    std::vector<std::pair<double, std::string_view>> items;
    for (; i < a.size(); i += 3) {
      algo::GeoPoint p;
      if (!parse_lonlat(a[i], a[i + 1], p, o)) return;
      items.emplace_back(static_cast<double>(algo::geo_encode(p.lon, p.lat)), a[i + 2]);
    }
    std::int64_t n = 0;
    auto st = s.c_.with(a[1], Type::zset, Access::create, [&](Obj* obj) {
      auto* z = static_cast<ZSetObj*>(obj);
      for (auto& [score, member] : items) {
        double sc = score;
        auto r = z->add(member, sc, f);
        if (r == ZSetObj::AddResult::added || (ch && r == ZSetObj::AddResult::updated)) ++n;
      }
    });
    if (st != Status::ok) return status_err(o, st);
    reply::integer(o, n);
  }
  static void geopos(S& s, Args a, std::string& o) {
    std::string r;
    auto st = s.c_.with(a[1], Type::zset, Access::read, [&](Obj* obj) {
      auto* z = static_cast<ZSetObj*>(obj);
      reply::array(r, a.size() - 2);
      for (std::size_t i = 2; i < a.size(); ++i) {
        auto sc = z ? z->score(a[i]) : std::nullopt;
        if (!sc) s.proto_ >= 3 ? reply::null(r, 3) : void(r.append("*-1\r\n"));
        else geo_coord(s, r, algo::geo_decode(static_cast<std::uint64_t>(*sc)));
      }
    });
    if (st != Status::ok) return status_err(o, st);
    o += r;
  }
  static void geohash(S& s, Args a, std::string& o) {
    std::string r;
    auto st = s.c_.with(a[1], Type::zset, Access::read, [&](Obj* obj) {
      auto* z = static_cast<ZSetObj*>(obj);
      reply::array(r, a.size() - 2);
      for (std::size_t i = 2; i < a.size(); ++i) {
        auto sc = z ? z->score(a[i]) : std::nullopt;
        if (!sc) reply::null(r, s.proto_);
        else reply::bulk(r, algo::geo_hash_string(static_cast<std::uint64_t>(*sc)));
      }
    });
    if (st != Status::ok) return status_err(o, st);
    o += r;
  }
  static void geodist(S& s, Args a, std::string& o) {
    if (a.size() > 5) return syntax(o);
    double unit = a.size() == 5 ? algo::geo_unit(a[4]) : 1;
    if (unit == 0) return reply::error(o, "ERR unsupported unit provided. please use M, KM, FT, MI");
    std::optional<double> s1, s2;
    auto st = s.c_.with(a[1], Type::zset, Access::read, [&](Obj* obj) {
      if (!obj) return;
      auto* z = static_cast<ZSetObj*>(obj);
      s1 = z->score(a[2]);
      s2 = z->score(a[3]);
    });
    if (st != Status::ok) return status_err(o, st);
    if (!s1 || !s2) return reply::null(o, s.proto_);
    geo_dist(s, o, algo::geo_distance(algo::geo_decode(static_cast<std::uint64_t>(*s1)), algo::geo_decode(static_cast<std::uint64_t>(*s2))) / unit);
  }
  struct GeoQuery {
    bool from_member = false, from_lonlat = false, by_radius = false, by_box = false;
    std::string_view member;
    algo::GeoPoint c;
    double radius = 0, width = 0, height = 0, unit = 1;
    int sort = 0;  // 1 asc, 2 desc
    std::int64_t count = 0;
    bool any = false, withcoord = false, withdist = false, withhash = false, storedist = false;
    std::string_view store;
  };
  struct GeoHit {
    std::string member;
    double dist;
    std::uint64_t bits;
    algo::GeoPoint p;
  };
  // Options after the centre and shape (shared by GEOSEARCH and GEORADIUS*).
  static bool geo_options(Args a, std::size_t i, GeoQuery& q, bool allow_store, bool search, std::string& o) {
    for (; i < a.size(); ++i) {
      auto w = a[i];
      if (ieq(w, "withcoord")) q.withcoord = true;
      else if (ieq(w, "withdist")) q.withdist = true;
      else if (ieq(w, "withhash")) q.withhash = true;
      else if (ieq(w, "asc")) q.sort = 1;
      else if (ieq(w, "desc")) q.sort = 2;
      else if (ieq(w, "any")) q.any = true;
      else if (ieq(w, "count") && i + 1 < a.size()) {
        if (!to_i64(a[++i], q.count)) return not_int(o), false;
        if (q.count <= 0) return reply::error(o, "ERR COUNT must be > 0"), false;
      } else if (search && ieq(w, "frommember") && i + 1 < a.size()) {
        if (q.from_member || q.from_lonlat) return reply::error(o, "ERR exactly one of FROMMEMBER or FROMLONLAT can be specified for geosearch"), false;
        q.from_member = true, q.member = a[++i];
      } else if (search && ieq(w, "fromlonlat") && i + 2 < a.size()) {
        if (q.from_member || q.from_lonlat) return reply::error(o, "ERR exactly one of FROMMEMBER or FROMLONLAT can be specified for geosearch"), false;
        if (!parse_lonlat(a[i + 1], a[i + 2], q.c, o)) return false;
        q.from_lonlat = true, i += 2;
      } else if (search && ieq(w, "byradius") && i + 2 < a.size()) {
        if (q.by_radius || q.by_box) return reply::error(o, "ERR exactly one of BYRADIUS and BYBOX can be specified for geosearch"), false;
        if (!parse_score(a[i + 1], q.radius) || q.radius < 0) return reply::error(o, "ERR radius cannot be negative"), false;
        if ((q.unit = algo::geo_unit(a[i + 2])) == 0) return reply::error(o, "ERR unsupported unit provided. please use M, KM, FT, MI"), false;
        q.by_radius = true, i += 2;
      } else if (search && ieq(w, "bybox") && i + 3 < a.size()) {
        if (q.by_radius || q.by_box) return reply::error(o, "ERR exactly one of BYRADIUS and BYBOX can be specified for geosearch"), false;
        if (!parse_score(a[i + 1], q.width) || !parse_score(a[i + 2], q.height) || q.width < 0 || q.height < 0)
          return reply::error(o, "ERR height or width cannot be negative"), false;
        if ((q.unit = algo::geo_unit(a[i + 3])) == 0) return reply::error(o, "ERR unsupported unit provided. please use M, KM, FT, MI"), false;
        q.by_box = true, i += 3;
      } else if (search && allow_store && ieq(w, "storedist")) {
        q.storedist = true;
      } else if (!search && allow_store && (ieq(w, "store") || ieq(w, "storedist")) && i + 1 < a.size()) {
        q.storedist = ieq(w, "storedist");
        q.store = a[++i];
      } else {
        return syntax(o), false;
      }
    }
    if (search && !(q.from_member || q.from_lonlat))
      return reply::error(o, "ERR exactly one of FROMMEMBER or FROMLONLAT can be specified for geosearch"), false;
    if (search && !(q.by_radius || q.by_box))
      return reply::error(o, "ERR exactly one of BYRADIUS and BYBOX can be specified for geosearch"), false;
    if (q.any && !q.count) return reply::error(o, "ERR the ANY argument requires COUNT argument"), false;
    bool storing = !q.store.empty() || (search && allow_store);
    if (storing && (q.withcoord || q.withdist || q.withhash))
      return reply::error(o, std::string("ERR ") + (search ? "WITHDIST, WITHHASH and WITHCOORD options are not compatible with GEOSEARCHSTORE" :
                                                             "STORE option in GEORADIUS is not compatible with WITHDIST, WITHHASH and WITHCOORD options")),
             false;
    return true;
  }
  // Members of z inside the query's area. False (and an error reply) when FROMMEMBER is missing.
  static bool geo_find(ZSetObj* z, GeoQuery& q, std::vector<GeoHit>& hits, std::string& o) {
    if (!z) return true;
    if (q.from_member) {
      auto sc = z->score(q.member);
      if (!sc) return reply::error(o, "ERR could not decode requested zset member"), false;
      q.c = algo::geo_decode(static_cast<std::uint64_t>(*sc));
    }
    double r = q.radius * q.unit, w = q.width * q.unit, h = q.height * q.unit;
    double half_w = q.by_box ? w / 2 : r, half_h = q.by_box ? h / 2 : r;
    auto visit = [&](std::string_view m, double score) {
      auto bits = static_cast<std::uint64_t>(score);
      auto p = algo::geo_decode(bits);
      double d = 0;
      if (q.by_box) {
        if (!algo::geo_in_box(q.c, p, w, h, d)) return;
      } else if ((d = algo::geo_distance(q.c, p)) > r) {
        return;
      }
      hits.push_back({std::string(m), d, bits, p});
    };
    std::vector<std::pair<std::uint64_t, std::uint64_t>> ranges;
    if (z->size() > 64 && algo::geo_ranges(q.c, half_w, half_h, ranges)) {
      for (auto& [lo, hi] : ranges) {
        auto from = z->lower_rank(static_cast<double>(lo), false), to = z->lower_rank(static_cast<double>(hi), false);
        if (from < to) z->range_rank(from, to - 1, false, visit);
      }
    } else if (z->size()) {
      z->range_rank(0, z->size() - 1, false, visit);
    }
    if (q.sort || (q.count && !q.any))
      std::stable_sort(hits.begin(), hits.end(), [&](const GeoHit& x, const GeoHit& y) { return q.sort == 2 ? x.dist > y.dist : x.dist < y.dist; });
    if (q.count && hits.size() > static_cast<std::size_t>(q.count)) hits.resize(static_cast<std::size_t>(q.count));
    return true;
  }
  static void geo_reply(S& s, const GeoQuery& q, const std::vector<GeoHit>& hits, std::string& o) {
    reply::array(o, hits.size());
    std::size_t extra = (q.withdist ? 1 : 0) + (q.withhash ? 1 : 0) + (q.withcoord ? 1 : 0);
    for (auto& h : hits) {
      if (!extra) {
        reply::bulk(o, h.member);
        continue;
      }
      reply::array(o, 1 + extra);
      reply::bulk(o, h.member);
      if (q.withdist) geo_dist(s, o, h.dist / q.unit);
      if (q.withhash) reply::integer(o, static_cast<std::int64_t>(h.bits));
      if (q.withcoord) geo_coord(s, o, h.p);
    }
  }
  // Runs a query against src; with q.store set (or store_to), writes the hits to that key.
  static void geo_run(S& s, std::string_view src, GeoQuery& q, std::string_view store_to, std::string& o) {
    std::string_view keys[2] = {src, store_to};
    s.c_.atomically({keys, store_to.empty() ? 1u : 2u}, [&] {
      std::vector<GeoHit> hits;
      bool ok = true;
      auto st = s.c_.with(src, Type::zset, Access::read, [&](Obj* obj) { ok = geo_find(static_cast<ZSetObj*>(obj), q, hits, o); });
      if (st != Status::ok) return status_err(o, st);
      if (!ok) return;
      if (store_to.empty()) return geo_reply(s, q, hits, o);
      s.c_.del(store_to);
      if (!hits.empty()) {
        st = s.c_.with(store_to, Type::zset, Access::create, [&](Obj* obj) {
          auto* z = static_cast<ZSetObj*>(obj);
          for (auto& h : hits) {
            double sc = q.storedist ? h.dist / q.unit : static_cast<double>(h.bits);
            z->add(h.member, sc, {});
          }
        });
        if (st != Status::ok) return status_err(o, st);
      }
      reply::integer(o, static_cast<std::int64_t>(hits.size()));
    });
  }
  static void geosearch(S& s, Args a, std::string& o) {
    GeoQuery q;
    if (!geo_options(a, 2, q, false, true, o)) return;
    geo_run(s, a[1], q, {}, o);
  }
  static void geosearchstore(S& s, Args a, std::string& o) {
    GeoQuery q;
    if (!geo_options(a, 3, q, true, true, o)) return;
    geo_run(s, a[2], q, a[1], o);
  }
  // GEORADIUS key lon lat radius unit ... / GEORADIUSBYMEMBER key member radius unit ...
  static void georadius_impl(S& s, Args a, std::string& o, bool by_member, bool ro) {
    GeoQuery q;
    std::size_t i = 2;
    if (by_member) {
      q.from_member = true, q.member = a[i++];
    } else {
      if (!parse_lonlat(a[2], a[3], q.c, o)) return;
      q.from_lonlat = true, i = 4;
    }
    if (i + 1 >= a.size()) return syntax(o);
    if (!parse_score(a[i], q.radius) || q.radius < 0) return reply::error(o, "ERR radius cannot be negative");
    if ((q.unit = algo::geo_unit(a[i + 1])) == 0) return reply::error(o, "ERR unsupported unit provided. please use M, KM, FT, MI");
    q.by_radius = true;
    if (!geo_options(a, i + 2, q, !ro, false, o)) return;
    geo_run(s, a[1], q, q.store, o);
  }
  static void georadius(S& s, Args a, std::string& o) { georadius_impl(s, a, o, false, false); }
  static void georadius_ro(S& s, Args a, std::string& o) { georadius_impl(s, a, o, false, true); }
  static void georadiusbymember(S& s, Args a, std::string& o) { georadius_impl(s, a, o, true, false); }
  static void georadiusbymember_ro(S& s, Args a, std::string& o) { georadius_impl(s, a, o, true, true); }

  // ---- SORT
  struct SortSpec {
    std::string_view by;  // empty: sort by the elements
    bool nosort = false, desc = false, alpha = false;
    std::int64_t offset = 0, count = -1;
    std::vector<std::string_view> gets;
    std::string_view store;
  };
  static bool parse_sort(Args a, SortSpec& sp, bool ro, std::string& o) {
    for (std::size_t i = 2; i < a.size(); ++i) {
      auto w = a[i];
      if (ieq(w, "asc")) sp.desc = false;
      else if (ieq(w, "desc")) sp.desc = true;
      else if (ieq(w, "alpha")) sp.alpha = true;
      else if (ieq(w, "limit") && i + 2 < a.size()) {
        if (!to_i64(a[i + 1], sp.offset) || !to_i64(a[i + 2], sp.count)) return not_int(o), false;
        i += 2;
      } else if (ieq(w, "by") && i + 1 < a.size()) {
        sp.by = a[++i];
        sp.nosort = sp.by.find('*') == std::string_view::npos;
      } else if (ieq(w, "get") && i + 1 < a.size()) {
        sp.gets.push_back(a[++i]);
      } else if (!ro && ieq(w, "store") && i + 1 < a.size()) {
        sp.store = a[++i];
      } else {
        return syntax(o), false;
      }
    }
    return true;
  }
  // Value of a BY / GET pattern for an element: "*" replaced by it, "key->field" reads a
  // hash field. nullopt when the key or field is missing.
  static std::optional<std::string> sort_lookup(S& s, std::string_view pat, std::string_view el) {
    if (pat == "#") return std::string(el);
    auto star = pat.find('*');
    if (star == std::string_view::npos) return std::nullopt;
    std::string_view field;
    auto arrow = pat.find("->", star + 1);
    std::string_view kp = pat;
    if (arrow != std::string_view::npos && arrow + 2 < pat.size()) kp = pat.substr(0, arrow), field = pat.substr(arrow + 2);
    std::string key = std::string(kp.substr(0, star)) + std::string(el) + std::string(kp.substr(star + 1));
    std::optional<std::string> r;
    if (field.empty()) {
      s.c_.get(key, [&](std::string_view v) { r.emplace(v); });
    } else {
      s.c_.with(key, Type::hash, Access::read, [&](Obj* obj) {
        if (!obj) return;
        if (auto v = static_cast<HashObj*>(obj)->map().find(field)) r.emplace(*v);
      });
    }
    return r;
  }
  static void sort_impl(S& s, Args a, std::string& o, bool ro) {
    SortSpec sp;
    if (!parse_sort(a, sp, ro, o)) return;
    std::vector<std::string> els;
    bool zset = false;
    auto t = s.c_.type(a[1]);
    if (t == Type::string) return status_err(o, Status::wrong_type);
    if (t) {
      auto st = s.c_.with(a[1], *t, Access::read, [&](Obj* obj) {
        if (!obj) return;
        switch (*t) {
          case Type::list: static_cast<ListObj*>(obj)->range(0, -1, [&](std::string_view v) { els.emplace_back(v); }); break;
          case Type::set: static_cast<SetObj*>(obj)->map().for_each([&](std::string_view k, std::string_view) { els.emplace_back(k); }); break;
          case Type::zset: {
            auto* z = static_cast<ZSetObj*>(obj);
            zset = true;
            if (z->size()) z->range_rank(0, z->size() - 1, false, [&](std::string_view m, double) { els.emplace_back(m); });
            break;
          }
          default: break;
        }
      });
      if (st != Status::ok) return status_err(o, st);
    }
    // a set has no order: without sorting, Redis still sorts it so results are stable
    bool sorting = !sp.nosort || (t == Type::set && !sp.store.empty());
    if (sorting) {
      struct Item {
        std::size_t i;
        double num = 0;
        std::string key;
      };
      std::vector<Item> items(els.size());
      for (std::size_t k = 0; k < els.size(); ++k) {
        items[k].i = k;
        std::optional<std::string> v;
        if (sp.by.empty() || sp.nosort) v = els[k];
        else v = sort_lookup(s, sp.by, els[k]);
        if (sp.alpha) {
          items[k].key = v.value_or("");
        } else if (v) {
          if (!parse_score(*v, items[k].num) || std::isnan(items[k].num))
            return reply::error(o, "ERR One or more scores can't be converted into double");
        }
      }
      std::stable_sort(items.begin(), items.end(), [&](const Item& x, const Item& y) {
        int c = sp.alpha ? x.key.compare(y.key) : (x.num < y.num ? -1 : x.num > y.num ? 1 : 0);
        if (c == 0 && !sp.alpha) c = els[x.i].compare(els[y.i]);
        return sp.desc ? c > 0 : c < 0;
      });
      std::vector<std::string> sorted;
      sorted.reserve(els.size());
      for (auto& it : items) sorted.push_back(std::move(els[it.i]));
      els = std::move(sorted);
    } else if (sp.desc && zset) {
      std::reverse(els.begin(), els.end());
    }
    // LIMIT
    auto n = static_cast<std::int64_t>(els.size());
    std::int64_t start = std::clamp<std::int64_t>(sp.offset, 0, n);
    std::int64_t len = sp.count < 0 ? n - start : std::min(sp.count, n - start);
    std::vector<std::optional<std::string>> out;
    for (std::int64_t k = start; k < start + len; ++k) {
      auto& el = els[static_cast<std::size_t>(k)];
      if (sp.gets.empty()) out.emplace_back(el);
      else
        for (auto g : sp.gets) out.push_back(sort_lookup(s, g, el));
    }
    if (sp.store.empty()) {
      reply::array(o, out.size());
      for (auto& v : out) v ? reply::bulk(o, *v) : reply::null(o, s.proto_);
      return;
    }
    std::string_view dest = sp.store;
    s.c_.atomically({&dest, 1}, [&] {
      s.c_.del(dest);
      if (!out.empty()) {
        auto st = s.c_.with(dest, Type::list, Access::create, [&](Obj* obj) {
          for (auto& v : out) static_cast<ListObj*>(obj)->push_back(v ? std::string_view(*v) : std::string_view());
        });
        if (st != Status::ok) return status_err(o, st);
      }
      reply::integer(o, static_cast<std::int64_t>(out.size()));
    });
  }
  static void sort(S& s, Args a, std::string& o) { sort_impl(s, a, o, false); }
  static void sort_ro(S& s, Args a, std::string& o) { sort_impl(s, a, o, true); }

  // ---- LCS
  static void lcs(S& s, Args a, std::string& o) {
    bool want_len = false, want_idx = false, withlen = false;
    std::int64_t minlen = 0;
    for (std::size_t i = 3; i < a.size(); ++i) {
      if (ieq(a[i], "len")) want_len = true;
      else if (ieq(a[i], "idx")) want_idx = true;
      else if (ieq(a[i], "withmatchlen")) withlen = true;
      else if (ieq(a[i], "minmatchlen") && i + 1 < a.size()) {
        if (!to_i64(a[++i], minlen)) return not_int(o);
        if (minlen < 0) minlen = 0;
      } else {
        return syntax(o);
      }
    }
    if (want_len && want_idx) return reply::error(o, "ERR If you want both the length and indexes, please just use IDX.");
    std::string x, y;
    bool ex = false;
    std::string_view keys[2] = {a[1], a[2]};
    bool ok = true;
    s.c_.atomically(keys, [&] {
      for (int k = 0; k < 2 && ok; ++k) {
        auto t = s.c_.type(keys[k]);
        if (t && *t != Type::string) {
          reply::error(o, "WRONGTYPE The specified keys must contain string values");
          ok = false;
          return;
        }
        if (!read_string(s, keys[k], k ? y : x, ex, o)) ok = false;
      }
    });
    if (!ok) return;
    std::size_t n = x.size(), m = y.size();
    if (static_cast<double>(n + 1) * static_cast<double>(m + 1) * sizeof(std::uint32_t) > static_cast<double>(s.c_.max_value()))
      return reply::error(o, "ERR Insufficient memory, transient memory for LCS exceeds the largest value allowed (cache_max_value_bytes)");
    std::vector<std::uint32_t> dp((n + 1) * (m + 1), 0);
    auto at = [&](std::size_t i, std::size_t j) -> std::uint32_t& { return dp[i * (m + 1) + j]; };
    for (std::size_t i = 1; i <= n; ++i)
      for (std::size_t j = 1; j <= m; ++j)
        at(i, j) = x[i - 1] == y[j - 1] ? at(i - 1, j - 1) + 1 : std::max(at(i - 1, j), at(i, j - 1));
    std::uint32_t total = at(n, m);
    if (want_len) return reply::integer(o, total);
    std::string res(total, '\0');
    std::size_t idx = total;
    struct Match {
      std::size_t a0, a1, b0, b1;
    };
    std::vector<Match> matches;
    std::size_t i = n, j = m, as = n, ae = 0, bs = 0, be = 0;
    while (i > 0 && j > 0) {
      bool emit = false;
      if (x[i - 1] == y[j - 1]) {
        res[--idx] = x[i - 1];
        if (as == n) as = ae = i - 1, bs = be = j - 1;
        else if (as == i && bs == j) --as, --bs;
        else emit = true;
        if (as == 0 || bs == 0) emit = true;
        --i, --j;
      } else {
        if (at(i - 1, j) > at(i, j - 1)) --i;
        else --j;
        if (as != n) emit = true;
      }
      if (emit) {
        std::size_t len = ae - as + 1;
        if (minlen == 0 || len >= static_cast<std::size_t>(minlen)) matches.push_back({as, ae, bs, be});
        as = n;
      }
    }
    if (!want_idx) return reply::bulk(o, res);
    reply::map(o, 2, s.proto_);
    reply::bulk(o, "matches");
    reply::array(o, matches.size());
    for (auto& mt : matches) {
      reply::array(o, withlen ? 3 : 2);
      reply::array(o, 2);
      reply::integer(o, static_cast<std::int64_t>(mt.a0));
      reply::integer(o, static_cast<std::int64_t>(mt.a1));
      reply::array(o, 2);
      reply::integer(o, static_cast<std::int64_t>(mt.b0));
      reply::integer(o, static_cast<std::int64_t>(mt.b1));
      if (withlen) reply::integer(o, static_cast<std::int64_t>(mt.a1 - mt.a0 + 1));
    }
    reply::bulk(o, "len");
    reply::integer(o, total);
  }

  static bool command_keys(const RespSession::Command& cmd, std::string_view name, Args a, std::vector<std::string_view>& keys) {
    auto n = static_cast<int>(a.size());
    // keys in option positions: SORT (STORE, and BY / GET patterns, which name other keys:
    // reported so a tenant's patterns must stay in its namespace, and false so EXEC locks
    // every shard), GEORADIUS* STORE / STOREDIST
    if (name == "sort" || name == "sort_ro") {
      if (n > 1) keys.push_back(a[1]);
      bool lookups = false;
      for (int i = 2; i + 1 < n; ++i) {
        if (ieq(a[static_cast<std::size_t>(i)], "store")) keys.push_back(a[static_cast<std::size_t>(++i)]);
        else if (ieq(a[static_cast<std::size_t>(i)], "by") || ieq(a[static_cast<std::size_t>(i)], "get")) {
          auto pat = a[static_cast<std::size_t>(++i)];
          if (pat != "#" && pat.find('*') != std::string_view::npos) keys.push_back(pat), lookups = true;
        } else if (ieq(a[static_cast<std::size_t>(i)], "limit")) {
          i += 2;
        }
      }
      return !lookups;
    }
    if (name == "georadius" || name == "georadiusbymember") {
      if (n > 1) keys.push_back(a[1]);
      for (int i = 2; i + 1 < n; ++i)
        if (ieq(a[static_cast<std::size_t>(i)], "store") || ieq(a[static_cast<std::size_t>(i)], "storedist")) keys.push_back(a[static_cast<std::size_t>(++i)]);
      return true;
    }
    // commands whose keys follow a numkeys argument (at index `at`; some also have a
    // destination key at index 1)
    struct NumKeys {
      std::string_view name;
      int at;
      bool dest;
    };
    static constexpr NumKeys kNumKeys[] = {
        {"sintercard", 1, false}, {"zunion", 1, false},     {"zinter", 1, false},      {"zdiff", 1, false},
        {"zintercard", 1, false}, {"lmpop", 1, false},      {"zmpop", 1, false},       {"blmpop", 2, false},
        {"bzmpop", 2, false},     {"zunionstore", 2, true}, {"zinterstore", 2, true}, {"zdiffstore", 2, true},
    };
    for (auto& e : kNumKeys) {
      if (name != e.name) continue;
      if (e.dest && n > 1) keys.push_back(a[1]);
      std::int64_t nk = 0;
      if (n <= e.at || !to_i64(a[static_cast<std::size_t>(e.at)], nk) || nk <= 0) return true;  // refused by the command itself
      for (std::int64_t i = e.at + 1; i < n && i <= e.at + nk; ++i) keys.push_back(a[static_cast<std::size_t>(i)]);
      return true;
    }
    if (cmd.first_key <= 0) return false;
    int last = cmd.last_key < 0 ? n + cmd.last_key : std::min(cmd.last_key, n - 1);  // -1 = last argument, -2 = all but the last
    for (int i = cmd.first_key; i <= last; i += cmd.step) keys.push_back(a[static_cast<std::size_t>(i)]);
    return true;
  }
  // Keyless commands that read or change the keyspace or the cache as a whole.
  static bool touches_keyspace(const RespSession::Command& cmd, std::string_view name) {
    return (cmd.flags & (F_READ | F_WRITE | F_ADMIN)) || name == "info" || name == "config" || name == "memory" || name == "object";
  }

  // Not answered while a snapshot is loaded. PING neither, as in Redis: it is how clients and
  // probes ask whether the cache is ready.
  static bool needs_data(const RespSession::Command& cmd, std::string_view name) {
    if (name == "ping") return true;
    return (cmd.flags & (F_READ | F_WRITE | F_ADMIN)) && name != "lastsave" && !name.ends_with("subscribe") && !name.ends_with("publish") && name != "pubsub";
  }

  // ---- table
  static const std::unordered_map<std::string_view, RespSession::Command>& table() {
    using C = RespSession::Command;
    static const std::unordered_map<std::string_view, C> t = {
        {"ping", {-1, F_NOAUTH | F_KEYLESS, 0, 0, 0, &ping}},
        {"echo", {2, F_KEYLESS, 0, 0, 0, &echo}},
        // Pub/Sub (channel names are checked like keys for tenants)
        {"subscribe", {-2, F_READ, 1, -1, 1, &subscribe}},
        {"psubscribe", {-2, F_READ, 1, -1, 1, &psubscribe}},
        {"ssubscribe", {-2, F_READ, 1, -1, 1, &ssubscribe}},
        {"unsubscribe", {-1, F_KEYLESS, 0, 0, 0, &unsubscribe}},
        {"punsubscribe", {-1, F_KEYLESS, 0, 0, 0, &punsubscribe}},
        {"sunsubscribe", {-1, F_KEYLESS, 0, 0, 0, &sunsubscribe}},
        {"publish", {3, F_WRITE, 1, 1, 1, &publish}},
        {"spublish", {3, F_WRITE, 1, 1, 1, &spublish}},
        {"pubsub", {-2, F_READ | F_KEYLESS, 0, 0, 0, &pubsub}},
        // HyperLogLog
        {"pfadd", {-2, F_WRITE, 1, 1, 1, &pfadd}},
        {"pfcount", {-2, F_READ, 1, -1, 1, &pfcount}},
        {"pfmerge", {-2, F_WRITE, 1, -1, 1, &pfmerge}},
        // bit operations
        {"bitop", {-4, F_WRITE, 2, -1, 1, &bitop}},
        {"bitfield", {-2, F_WRITE, 1, 1, 1, &bitfield}},
        {"bitfield_ro", {-2, F_READ, 1, 1, 1, &bitfield_ro}},
        // geo
        {"geoadd", {-5, F_WRITE, 1, 1, 1, &geoadd}},
        {"geopos", {-2, F_READ, 1, 1, 1, &geopos}},
        {"geohash", {-2, F_READ, 1, 1, 1, &geohash}},
        {"geodist", {-4, F_READ, 1, 1, 1, &geodist}},
        {"geosearch", {-7, F_READ, 1, 1, 1, &geosearch}},
        {"geosearchstore", {-8, F_WRITE, 1, 2, 1, &geosearchstore}},
        {"georadius", {-6, F_WRITE, 1, 1, 1, &georadius}},
        {"georadius_ro", {-6, F_READ, 1, 1, 1, &georadius_ro}},
        {"georadiusbymember", {-5, F_WRITE, 1, 1, 1, &georadiusbymember}},
        {"georadiusbymember_ro", {-5, F_READ, 1, 1, 1, &georadiusbymember_ro}},
        // SORT, LCS
        {"sort", {-2, F_WRITE, 1, 1, 1, &sort}},
        {"sort_ro", {-2, F_READ, 1, 1, 1, &sort_ro}},
        {"lcs", {-3, F_READ, 1, 2, 1, &lcs}},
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
        {"save", {1, F_ADMIN | F_KEYLESS, 0, 0, 0, &save}},
        {"bgsave", {-1, F_ADMIN | F_KEYLESS, 0, 0, 0, &bgsave}},
        {"lastsave", {1, F_ADMIN | F_KEYLESS, 0, 0, 0, &lastsave}},
        {"bgrewriteaof", {1, F_ADMIN | F_KEYLESS, 0, 0, 0, &bgrewriteaof}},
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
        {"rename", {3, F_WRITE, 1, 2, 1, &rename}},
        {"renamenx", {3, F_WRITE, 1, 2, 1, &renamenx}},
        {"copy", {-3, F_WRITE, 1, 2, 1, &copy}},
        {"object", {-2, F_READ, 2, 2, 1, &object}},
        // hashes
        {"hset", {-4, F_WRITE, 1, 1, 1, &hset}},
        {"hmset", {-4, F_WRITE, 1, 1, 1, &hmset}},
        {"hsetnx", {4, F_WRITE, 1, 1, 1, &hsetnx}},
        {"hget", {3, F_READ, 1, 1, 1, &hget}},
        {"hmget", {-3, F_READ, 1, 1, 1, &hmget}},
        {"hdel", {-3, F_WRITE, 1, 1, 1, &hdel}},
        {"hlen", {2, F_READ, 1, 1, 1, &hlen}},
        {"hstrlen", {3, F_READ, 1, 1, 1, &hstrlen}},
        {"hexists", {3, F_READ, 1, 1, 1, &hexists}},
        {"hgetall", {2, F_READ, 1, 1, 1, &hgetall}},
        {"hkeys", {2, F_READ, 1, 1, 1, &hkeys}},
        {"hvals", {2, F_READ, 1, 1, 1, &hvals}},
        {"hincrby", {4, F_WRITE, 1, 1, 1, &hincrby}},
        {"hincrbyfloat", {4, F_WRITE, 1, 1, 1, &hincrbyfloat}},
        {"hrandfield", {-2, F_READ, 1, 1, 1, &hrandfield}},
        {"hscan", {-3, F_READ, 1, 1, 1, &hscan}},
        // lists
        {"lpush", {-3, F_WRITE, 1, 1, 1, &lpush}},
        {"rpush", {-3, F_WRITE, 1, 1, 1, &rpush}},
        {"lpushx", {-3, F_WRITE, 1, 1, 1, &lpushx}},
        {"rpushx", {-3, F_WRITE, 1, 1, 1, &rpushx}},
        {"lpop", {-2, F_WRITE, 1, 1, 1, &lpop}},
        {"rpop", {-2, F_WRITE, 1, 1, 1, &rpop}},
        {"llen", {2, F_READ, 1, 1, 1, &llen}},
        {"lindex", {3, F_READ, 1, 1, 1, &lindex}},
        {"lset", {4, F_WRITE, 1, 1, 1, &lset}},
        {"lrange", {4, F_READ, 1, 1, 1, &lrange}},
        {"ltrim", {4, F_WRITE, 1, 1, 1, &ltrim}},
        {"lrem", {4, F_WRITE, 1, 1, 1, &lrem}},
        {"linsert", {5, F_WRITE, 1, 1, 1, &linsert}},
        {"lpos", {-3, F_READ, 1, 1, 1, &lpos}},
        {"lmove", {5, F_WRITE, 1, 2, 1, &lmove}},
        {"rpoplpush", {3, F_WRITE, 1, 2, 1, &rpoplpush}},
        // sets
        {"sadd", {-3, F_WRITE, 1, 1, 1, &sadd}},
        {"srem", {-3, F_WRITE, 1, 1, 1, &srem}},
        {"sismember", {3, F_READ, 1, 1, 1, &sismember}},
        {"smismember", {-3, F_READ, 1, 1, 1, &smismember}},
        {"smembers", {2, F_READ, 1, 1, 1, &smembers}},
        {"scard", {2, F_READ, 1, 1, 1, &scard}},
        {"spop", {-2, F_WRITE, 1, 1, 1, &spop}},
        {"srandmember", {-2, F_READ, 1, 1, 1, &srandmember}},
        {"smove", {4, F_WRITE, 1, 2, 1, &smove}},
        {"sinter", {-2, F_READ, 1, -1, 1, &sinter}},
        {"sunion", {-2, F_READ, 1, -1, 1, &sunion}},
        {"sdiff", {-2, F_READ, 1, -1, 1, &sdiff}},
        {"sinterstore", {-3, F_WRITE, 1, -1, 1, &sinterstore}},
        {"sunionstore", {-3, F_WRITE, 1, -1, 1, &sunionstore}},
        {"sdiffstore", {-3, F_WRITE, 1, -1, 1, &sdiffstore}},
        {"sintercard", {-3, F_READ, 0, 0, 0, &sintercard}},
        {"sscan", {-3, F_READ, 1, 1, 1, &sscan}},
        // sorted sets
        {"zadd", {-4, F_WRITE, 1, 1, 1, &zadd}},
        {"zincrby", {4, F_WRITE, 1, 1, 1, &zincrby}},
        {"zscore", {3, F_READ, 1, 1, 1, &zscore}},
        {"zmscore", {-3, F_READ, 1, 1, 1, &zmscore}},
        {"zrem", {-3, F_WRITE, 1, 1, 1, &zrem}},
        {"zcard", {2, F_READ, 1, 1, 1, &zcard}},
        {"zcount", {4, F_READ, 1, 1, 1, &zcount}},
        {"zrank", {-3, F_READ, 1, 1, 1, &zrank}},
        {"zrevrank", {-3, F_READ, 1, 1, 1, &zrevrank}},
        {"zrange", {-4, F_READ, 1, 1, 1, &zrange}},
        {"zrevrange", {-4, F_READ, 1, 1, 1, &zrevrange}},
        {"zrangebyscore", {-4, F_READ, 1, 1, 1, &zrangebyscore}},
        {"zrevrangebyscore", {-4, F_READ, 1, 1, 1, &zrevrangebyscore}},
        {"zpopmin", {-2, F_WRITE, 1, 1, 1, &zpopmin}},
        {"zpopmax", {-2, F_WRITE, 1, 1, 1, &zpopmax}},
        {"zremrangebyrank", {4, F_WRITE, 1, 1, 1, &zremrangebyrank}},
        {"zremrangebyscore", {4, F_WRITE, 1, 1, 1, &zremrangebyscore}},
        {"zrandmember", {-2, F_READ, 1, 1, 1, &zrandmember}},
        {"zscan", {-3, F_READ, 1, 1, 1, &zscan}},
        // transactions
        {"multi", {1, F_KEYLESS | F_TXN, 0, 0, 0, &multi}},
        {"exec", {1, F_KEYLESS | F_TXN, 0, 0, 0, &exec}},
        {"discard", {1, F_KEYLESS | F_TXN, 0, 0, 0, &discard}},
        {"watch", {-2, F_READ | F_TXN, 1, -1, 1, &watch}},
        {"unwatch", {1, F_KEYLESS | F_TXN, 0, 0, 0, &unwatch}},
        // blocking pops
        {"blpop", {-3, F_WRITE, 1, -2, 1, &blpop}},
        {"brpop", {-3, F_WRITE, 1, -2, 1, &brpop}},
        {"blmove", {6, F_WRITE, 1, 2, 1, &blmove}},
        {"brpoplpush", {4, F_WRITE, 1, 2, 1, &brpoplpush}},
        {"bzpopmin", {-3, F_WRITE, 1, -2, 1, &bzpopmin}},
        {"bzpopmax", {-3, F_WRITE, 1, -2, 1, &bzpopmax}},
        {"blmpop", {-5, F_WRITE, 0, 0, 0, &blmpop}},
        {"bzmpop", {-5, F_WRITE, 0, 0, 0, &bzmpop}},
        // multi-key pops, sorted-set algebra, lexicographic ranges
        {"lmpop", {-4, F_WRITE, 0, 0, 0, &lmpop}},
        {"zmpop", {-4, F_WRITE, 0, 0, 0, &zmpop}},
        {"zunion", {-3, F_READ, 0, 0, 0, &zunion}},
        {"zinter", {-3, F_READ, 0, 0, 0, &zinter}},
        {"zdiff", {-3, F_READ, 0, 0, 0, &zdiff}},
        {"zintercard", {-3, F_READ, 0, 0, 0, &zintercard}},
        {"zunionstore", {-4, F_WRITE, 0, 0, 0, &zunionstore}},
        {"zinterstore", {-4, F_WRITE, 0, 0, 0, &zinterstore}},
        {"zdiffstore", {-4, F_WRITE, 0, 0, 0, &zdiffstore}},
        {"zrangestore", {-5, F_WRITE, 1, 2, 1, &zrangestore}},
        {"zrangebylex", {-4, F_READ, 1, 1, 1, &zrangebylex}},
        {"zrevrangebylex", {-4, F_READ, 1, 1, 1, &zrevrangebylex}},
        {"zlexcount", {4, F_READ, 1, 1, 1, &zlexcount}},
        {"zremrangebylex", {4, F_WRITE, 1, 1, 1, &zremrangebylex}},
        // bitmaps
        {"setbit", {4, F_WRITE, 1, 1, 1, &setbit}},
        {"getbit", {3, F_READ, 1, 1, 1, &getbit}},
        {"bitcount", {-2, F_READ, 1, 1, 1, &bitcount}},
        {"bitpos", {-3, F_READ, 1, 1, 1, &bitpos}},
        // explicit errors for commands that are not implemented
        {"eval", {-1, F_KEYLESS, 0, 0, 0, &unsupported}},
        {"evalsha", {-1, F_KEYLESS, 0, 0, 0, &unsupported}},
        {"script", {-1, F_KEYLESS, 0, 0, 0, &unsupported}},
        {"function", {-1, F_KEYLESS, 0, 0, 0, &unsupported}},
        {"fcall", {-1, F_KEYLESS, 0, 0, 0, &unsupported}},
        {"dump", {-1, F_KEYLESS, 0, 0, 0, &unsupported}},
        {"restore", {-1, F_KEYLESS, 0, 0, 0, &unsupported}},
        {"move", {-1, F_KEYLESS, 0, 0, 0, &unsupported}},
        {"swapdb", {-1, F_KEYLESS, 0, 0, 0, &unsupported}},
    };
    return t;
  }
};

RespSession::RespSession(Cache& cache, Hooks hooks, bool auth_required, auth::Principal anonymous)
    : c_(cache), h_(std::move(hooks)), auth_required_(auth_required), authed_(!auth_required), principal_(std::move(anonymous)),
      created_ms_(now_ms()) {
  cache_caps();
}

RespSession::~RespSession() { unsubscribe_all(); }

void RespSession::set_hooks(Hooks h) {
  h_ = std::move(h);
  if (sink_) sink_->push = h_.push;  // kept from an earlier subscription
}

std::size_t RespSession::subscriptions(bool shard) const {
  if (!sink_) return 0;
  return shard ? sink_->names[2].size() : sink_->names[0].size() + sink_->names[1].size();
}

void RespSession::unsubscribe_all() {
  if (!sink_) return;
  for (int k = 0; k < 3; ++k) {
    for (auto& n : sink_->names[k]) c_.pubsub().unsubscribe(static_cast<PubSub::Kind>(k), n, sink_.get());
    sink_->names[k].clear();
  }
}

void RespSession::cache_caps() {
  const auto& p = principal_;
  caps_ = static_cast<std::uint8_t>((p.is_admin() ? kAdmin : 0) | (p.has("cache.read") ? kCapRead : 0) |
                                    (p.has("cache.write") ? kCapWrite : 0) | (p.has("cache.admin") ? kCapAdmin : 0));
}

bool RespSession::execute(std::span<const std::string_view> argv, std::string& out) {
  if (argv.empty()) return true;
  block_retry_ = blocked_;  // the transport re-runs a blocked command: keep its deadline
  blocked_ = false;
  bool queued = false;
  auto before = out.size();
  bool keep = dispatch(argv, out, queued);
  // inside MULTI, a command refused before it could be queued aborts the transaction
  if (in_multi_ && !queued && out.size() > before && out[before] == '-') {
    char buf[32];
    auto n = lower_name(argv[0], buf);
    if (n != "multi" && n != "watch") multi_error_ = true;
  }
  return keep;
}

void RespSession::block_timeout(std::string& out) {
  blocked_ = false;
  if (proto_ >= 3) out.append("_\r\n");
  else out.append("*-1\r\n");
}

bool RespSession::dispatch(std::span<const std::string_view> argv, std::string& out, bool& queued) {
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
  if ((auth_required_ || via_auth_) && !(caps_ & kAdmin)) {
    const auto& p = principal_;
    const char* need = (cmd.flags & F_ADMIN) ? "cache.admin" : (cmd.flags & F_WRITE) ? "cache.write" : (cmd.flags & F_READ) ? "cache.read" : nullptr;
    if (need) {
      bool ok;
      if (p.confined) {
        // tenants: their own namespace "<tenant>." only; no administrative commands
        ok = !(cmd.flags & F_ADMIN) && !(name == "dbsize" || name == "randomkey");
        if (ok) {
          auto pre = p.tenant + ".";
          std::vector<std::string_view> keys;
          RespImpl::command_keys(cmd, name, argv, keys);
          for (auto k : keys) ok = ok && k.starts_with(pre);
        }
      } else {
        auto bit = (cmd.flags & F_ADMIN) ? kCapAdmin : (cmd.flags & F_WRITE) ? kCapWrite : kCapRead;
        ok = (caps_ & bit) || ((cmd.flags & F_READ) && (caps_ & kCapWrite) && !(cmd.flags & F_ADMIN));
      }
      if (!ok) {
        reply::error(out, "NOPERM User " + p.name + " has no permissions to run the '" + std::string(name) + "' command" +
                              (p.confined ? " (tenant keys must start with '" + p.tenant + ".')" : " (needs " + std::string(need) + ")"));
        return true;
      }
    }
  }
  if (c_.loading() && RespImpl::needs_data(cmd, name)) {
    reply::error(out, "LOADING the cache is loading its snapshot");  // clients know the code, and try again
    return true;
  }
  // RESP2 subscribers may only manage subscriptions (RESP3 can run any command)
  if (proto_ < 3 && sink_ && (subscriptions(false) || subscriptions(true)) && !RespImpl::allowed_subscribed(name)) {
    reply::error(out, "ERR Can't execute '" + std::string(name) +
                          "': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context");
    return true;
  }
  if (in_multi_ && (name == "save" || name == "subscribe" || name == "psubscribe" || name == "ssubscribe")) {
    reply::error(out, "ERR Command not allowed inside a transaction");  // aborts it, as in Redis
    return true;
  }
  if (in_multi_ && !(cmd.flags & F_TXN)) {  // queued until EXEC
    queued_.emplace_back(argv.begin(), argv.end());
    queued = true;
    reply::simple(out, "QUEUED");
    return true;
  }
  cmd.fn(*this, argv, out);
  return name != "quit";
}

}  // namespace rstratix::cache
