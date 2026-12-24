// rstratix-cachebench: load generator for the RStratix cache (Redis protocol on the broker
// port). It is built to saturate a multi-threaded server: every client thread runs its own
// epoll loop over many non-blocking connections, each connection keeps `pipeline` requests
// in flight, and runs are time-bounded.
//
//   rstratix-cachebench --port 7420 --threads 8 --conns 50 --pipeline 1 --seconds 10
//                       --ratio 1:10 --keys 1000000 --value 64 [--auth TOKEN] [--server-pid N]
//
// --conns is per thread. --workload picks the commands (default kv: SET and GET, --ratio
// SET:GET); the others exercise one data type over --keys keys:
//   lpush, list (LPUSH / RPOP), sadd, set (SADD / SPOP), hset, hash (HSET / HGET),
//   zadd, zset (ZADD / ZPOPMIN), lrange (LRANGE 0 99 of 100-element lists), incr.
// --prefill writes every key once before the run (lrange: 100 elements per list). Null
// replies (missing keys, empty pops) are counted: for kv the GET hit rate is reported,
// which shows how well an eviction policy keeps the requested keys.
// --hot P makes P% of requests go to 1% of the keys (skewed load). --server-pid reports the
// server's CPU seconds during the measured window (/proc/<pid>/stat), and CPU µs per request.
// --rate N sends N requests per second in total instead of as many as possible: latency at a
// given load. The client threads then poll without sleeping, so give each its own CPU. A
// request that is late because its connection was still waiting counts from its due time.
// Latency is per request: the time from sending a batch to receiving the reply that completes
// it. Prints a human summary and one RESULT {json} line.
#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;

struct Opts {
  std::string host = "127.0.0.1";
  int port = 7420;
  int threads = 4, conns = 50, pipeline = 1;
  double seconds = 10, warmup = 1;
  int set_ratio = 1, get_ratio = 10;
  std::string workload = "kv";
  std::uint64_t keys = 1000000;
  std::size_t value = 64;
  std::string auth, prefix = "key:";
  bool prefill = false;
  int hot = 0;  // percent of requests to the hottest 1% of keys
  int server_pid = 0;
  double rate = 0;  // requests per second over all threads; 0 = as fast as possible
};

// Log-scale latency histogram: 64 sub-buckets per power of two of nanoseconds (~1% error).
struct Hist {
  static constexpr int kSub = 64, kExp = 40;
  std::vector<std::uint64_t> b = std::vector<std::uint64_t>(kSub * kExp, 0);
  std::uint64_t n = 0;
  void add(std::uint64_t ns, std::uint64_t count) {
    if (ns < 1) ns = 1;
    int e = 63 - __builtin_clzll(ns);
    int sub = e >= 6 ? static_cast<int>((ns >> (e - 6)) & (kSub - 1)) : static_cast<int>((ns << (6 - e)) & (kSub - 1));
    int i = std::min(e, kExp - 1) * kSub + sub;
    b[i] += count;
    n += count;
  }
  void merge(const Hist& o) {
    for (std::size_t i = 0; i < b.size(); ++i) b[i] += o.b[i];
    n += o.n;
  }
  double quantile_us(double q) const {
    if (!n) return 0;
    auto want = static_cast<std::uint64_t>(std::ceil(q * static_cast<double>(n)));
    std::uint64_t acc = 0;
    for (std::size_t i = 0; i < b.size(); ++i) {
      acc += b[i];
      if (acc >= want) {
        int e = static_cast<int>(i) / kSub, sub = static_cast<int>(i) % kSub;
        double v = std::ldexp(1.0 + (sub + 0.5) / kSub, e);
        return v / 1000.0;
      }
    }
    return 0;
  }
};

std::uint64_t rnd(std::uint64_t& s) {  // xorshift64*
  s ^= s >> 12;
  s ^= s << 25;
  s ^= s >> 27;
  return s * 0x2545F4914F6CDD1DULL;
}

// Counts complete replies at the front of buf (simple, error, integer, bulk, null, RESP3
// scalars, and arrays of those). Returns bytes consumed; `replies` gets the count.
std::size_t count_replies(const char* p, std::size_t n, int max, int& replies, int& errors, int* nulls = nullptr) {
  std::size_t off = 0;
  replies = 0;
  auto line_end = [&](std::size_t from) -> std::size_t {
    auto* q = static_cast<const char*>(std::memchr(p + from, '\n', n - from));
    return q ? static_cast<std::size_t>(q - p) : std::string::npos;
  };
  // returns bytes of one value starting at `at`, or 0 when incomplete
  auto one = [&](auto&& self, std::size_t at, int depth) -> std::size_t {
    if (at >= n || depth > 8) return 0;
    auto le = line_end(at);
    if (le == std::string::npos) return 0;
    char t = p[at];
    long long len = 0;
    if (t == '$' || t == '*' || t == '%' || t == '~' || t == '=' || t == '!') len = std::atoll(p + at + 1);
    std::size_t hdr = le + 1 - at;
    if (depth == 0 && nulls && (t == '_' || ((t == '$' || t == '*') && len < 0))) ++*nulls;
    if (t == '$' || t == '=' || t == '!') {
      if (len < 0) return hdr;
      std::size_t total = hdr + static_cast<std::size_t>(len) + 2;
      return at + total <= n ? total : 0;
    }
    if (t == '*' || t == '~' || t == '%') {
      if (len < 0) return hdr;
      std::size_t items = static_cast<std::size_t>(len) * (t == '%' ? 2 : 1), used = hdr;
      for (std::size_t i = 0; i < items; ++i) {
        auto u = self(self, at + used, depth + 1);
        if (!u) return 0;
        used += u;
      }
      return used;
    }
    if (t == '-') ++errors;
    return hdr;  // + - : _ , # ( and inline
  };
  while (replies < max) {
    auto u = one(one, off, 0);
    if (!u) break;
    off += u;
    ++replies;
  }
  return off;
}

void append_cmd(std::string& out, std::initializer_list<std::string_view> args) {
  out += '*';
  out += std::to_string(args.size());
  out += "\r\n";
  for (auto s : args) {
    out += '$';
    out += std::to_string(s.size());
    out += "\r\n";
    out.append(s);
    out += "\r\n";
  }
}

int connect_to(const Opts& o) {
  addrinfo hints{}, *res = nullptr;
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_STREAM;
  if (getaddrinfo(o.host.c_str(), std::to_string(o.port).c_str(), &hints, &res) != 0 || !res) return -1;
  int fd = ::socket(res->ai_family, SOCK_STREAM, 0);
  if (fd < 0 || ::connect(fd, res->ai_addr, res->ai_addrlen) != 0) {
    if (fd >= 0) ::close(fd);
    freeaddrinfo(res);
    return -1;
  }
  freeaddrinfo(res);
  int one = 1;
  setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
  return fd;
}

// Blocking request/reply on a fresh connection (AUTH, prefill).
bool roundtrip(int fd, const std::string& req, int want, int* errs = nullptr) {
  std::size_t sent = 0;
  while (sent < req.size()) {
    auto w = ::send(fd, req.data() + sent, req.size() - sent, MSG_NOSIGNAL);
    if (w <= 0) return false;
    sent += static_cast<std::size_t>(w);
  }
  std::string in;
  char buf[65536];
  int got = 0, e = 0;
  while (got < want) {
    auto r = ::recv(fd, buf, sizeof buf, 0);
    if (r <= 0) return false;
    in.append(buf, static_cast<std::size_t>(r));
    int c = 0;
    auto used = count_replies(in.data(), in.size(), want - got, c, e);
    got += c;
    in.erase(0, used);
  }
  if (errs) *errs += e;
  return true;
}

struct Conn {
  int fd = -1;
  std::string out, in;
  std::size_t out_off = 0;
  int pending = 0;
  Clock::time_point sent_at;
};

struct ThreadResult {
  Hist hist;
  std::uint64_t ops = 0, gets = 0, sets = 0, errors = 0, nulls = 0;
  bool failed = false;
  std::string error;
};

std::atomic<int> g_phase{0};  // 0 warm-up, 1 measuring, 2 stop

void client_thread(const Opts& o, int tid, ThreadResult& r) {
  int ep = epoll_create1(0);
  std::vector<Conn> cs(static_cast<std::size_t>(o.conns));
  std::uint64_t seed = 0x9E3779B97F4A7C15ULL * static_cast<std::uint64_t>(tid + 1) + 12345;
  std::string value(o.value, 'x');
  for (std::size_t i = 0; i < value.size(); ++i) value[i] = static_cast<char>('a' + (i % 26));
  std::string key, num_buf, mem_buf;
  int total_ratio = o.set_ratio + o.get_ratio;
  std::uint64_t hot_keys = std::max<std::uint64_t>(1, o.keys / 100);
  auto fill = [&](Conn& c) {
    c.out.clear();
    c.out_off = 0;
    for (int k = 0; k < o.pipeline; ++k) {
      std::uint64_t id = (o.hot && static_cast<int>(rnd(seed) % 100) < o.hot) ? rnd(seed) % hot_keys : rnd(seed) % o.keys;
      key.assign(o.prefix);
      key += std::to_string(id);
      bool set = true;
      auto num = [&](std::uint64_t mod) {
        num_buf = std::to_string(rnd(seed) % mod);
        return std::string_view(num_buf);
      };
      auto mem = [&](std::uint64_t mod) {
        mem_buf = "m" + std::to_string(rnd(seed) % mod);
        return std::string_view(mem_buf);
      };
      bool half = rnd(seed) & 1;
      const auto& w = o.workload;
      if (w == "kv") {
        set = static_cast<int>(rnd(seed) % static_cast<std::uint64_t>(total_ratio)) < o.set_ratio;
        if (set) append_cmd(c.out, {"SET", key, value});
        else append_cmd(c.out, {"GET", key});
      } else if (w == "lpush") append_cmd(c.out, {"LPUSH", key, value});
      else if (w == "list") half ? append_cmd(c.out, {"LPUSH", key, value}) : append_cmd(c.out, {"RPOP", key});
      else if (w == "sadd") append_cmd(c.out, {"SADD", key, mem(1000000)});
      else if (w == "set") half ? append_cmd(c.out, {"SADD", key, mem(1000000)}) : append_cmd(c.out, {"SPOP", key});
      else if (w == "hset") append_cmd(c.out, {"HSET", key, mem(1000), value});
      else if (w == "hash") half ? append_cmd(c.out, {"HSET", key, mem(1000), value}) : append_cmd(c.out, {"HGET", key, mem(1000)});
      else if (w == "zadd") {
        auto sc = std::string(num(1000000));
        append_cmd(c.out, {"ZADD", key, sc, mem(1000000)});
      } else if (w == "zset") {
        auto sc = std::string(num(1000000));
        half ? append_cmd(c.out, {"ZADD", key, sc, mem(1000000)}) : append_cmd(c.out, {"ZPOPMIN", key});
      } else if (w == "lrange") append_cmd(c.out, {"LRANGE", key, "0", "99"}), set = false;
      else if (w == "incr") append_cmd(c.out, {"INCR", key});
      if (g_phase.load(std::memory_order_relaxed) == 1) (set ? r.sets : r.gets)++;
    }
    c.pending = o.pipeline;
    c.sent_at = Clock::now();
  };
  auto flush = [&](Conn& c) -> bool {
    while (c.out_off < c.out.size()) {
      auto w = ::send(c.fd, c.out.data() + c.out_off, c.out.size() - c.out_off, MSG_NOSIGNAL | MSG_DONTWAIT);
      if (w < 0) return errno == EAGAIN || errno == EWOULDBLOCK;
      c.out_off += static_cast<std::size_t>(w);
    }
    return true;
  };
  for (std::size_t i = 0; i < cs.size(); ++i) {
    auto& c = cs[i];
    c.fd = connect_to(o);
    if (c.fd < 0) {
      r.failed = true;
      r.error = "connect failed";
      return;
    }
    if (!o.auth.empty()) {
      std::string a;
      append_cmd(a, {"AUTH", o.auth});
      int e = 0;
      if (!roundtrip(c.fd, a, 1, &e) || e) {
        r.failed = true;
        r.error = "AUTH failed";
        return;
      }
    }
    fcntl(c.fd, F_SETFL, fcntl(c.fd, F_GETFL) | O_NONBLOCK);
    epoll_event ev{};
    ev.events = EPOLLIN;
    ev.data.u64 = i;
    epoll_ctl(ep, EPOLL_CTL_ADD, c.fd, &ev);
  }
  std::vector<std::size_t> ready;  // --rate: connections waiting for their turn
  std::size_t next_ready = 0;
  auto gap = std::chrono::nanoseconds(o.rate ? static_cast<std::int64_t>(1e9 * o.threads * o.pipeline / o.rate) : 0);
  auto due = Clock::now() + gap * tid / std::max(1, o.threads);
  for (auto& c : cs) {
    if (o.rate) {
      ready.push_back(static_cast<std::size_t>(&c - cs.data()));
      continue;
    }
    fill(c);
    flush(c);
  }
  std::vector<epoll_event> evs(256);
  char buf[1 << 16];
  while (g_phase.load(std::memory_order_relaxed) != 2) {
    int n = epoll_wait(ep, evs.data(), static_cast<int>(evs.size()), o.rate ? 0 : 100);
    for (int k = 0; k < n; ++k) {
      auto& c = cs[evs[static_cast<std::size_t>(k)].data.u64];
      for (;;) {
        auto rd = ::recv(c.fd, buf, sizeof buf, MSG_DONTWAIT);
        if (rd == 0 || (rd < 0 && errno != EAGAIN && errno != EWOULDBLOCK)) {
          r.failed = true;
          r.error = "connection closed by server";
          g_phase = 2;
          break;
        }
        if (rd < 0) break;
        c.in.append(buf, static_cast<std::size_t>(rd));
        if (static_cast<std::size_t>(rd) < sizeof buf) break;
      }
      int done = 0, errs = 0, nulls = 0;
      auto used = count_replies(c.in.data(), c.in.size(), c.pending, done, errs, &nulls);
      c.in.erase(0, used);
      c.pending -= done;
      if (g_phase.load(std::memory_order_relaxed) == 1) r.errors += static_cast<std::uint64_t>(errs), r.nulls += static_cast<std::uint64_t>(nulls);
      if (c.pending == 0) {
        if (g_phase.load(std::memory_order_relaxed) == 1) {
          auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - c.sent_at).count();
          r.hist.add(static_cast<std::uint64_t>(ns), static_cast<std::uint64_t>(o.pipeline));
          r.ops += static_cast<std::uint64_t>(o.pipeline);
        }
        if (!o.rate) fill(c);
        else ready.push_back(static_cast<std::size_t>(&c - cs.data()));
      }
      if (c.out_off < c.out.size()) flush(c);
    }
    while (o.rate && next_ready < ready.size() && Clock::now() >= due) {
      auto& c = cs[ready[next_ready++]];
      fill(c);
      c.sent_at = due;
      due += gap;
      flush(c);
    }
    if (next_ready == ready.size()) ready.clear(), next_ready = 0;
  }
  for (auto& c : cs) ::close(c.fd);
  ::close(ep);
}

double proc_cpu_s(int pid) {
  if (!pid) return 0;
  std::ifstream f("/proc/" + std::to_string(pid) + "/stat");
  std::string s((std::istreambuf_iterator<char>(f)), {});
  auto p = s.rfind(')');
  if (p == std::string::npos) return 0;
  std::istringstream is(s.substr(p + 2));
  std::string tok;
  std::uint64_t ut = 0, st = 0;
  for (int i = 3; i <= 15 && is >> tok; ++i) {
    if (i == 14) ut = std::stoull(tok);
    if (i == 15) st = std::stoull(tok);
  }
  return static_cast<double>(ut + st) / static_cast<double>(sysconf(_SC_CLK_TCK));
}

void usage() {
  std::puts(
      "usage: rstratix-cachebench [--host H] [--port P] [--threads T] [--conns C per thread] [--pipeline N]\n"
      "                           [--seconds S] [--warmup S] [--rate OPS] [--ratio SET:GET] [--keys K] [--value BYTES]\n"
      "                           [--hot PCT] [--prefill] [--auth TOKEN] [--prefix STR] [--server-pid PID]\n"
      "                           [--workload kv|lpush|list|sadd|set|hset|hash|zadd|zset|lrange|incr]");
}

}  // namespace

int main(int argc, char** argv) {
  Opts o;
  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    auto val = [&]() -> std::string {
      if (i + 1 >= argc) {
        std::fprintf(stderr, "%s needs a value\n", a.c_str());
        std::exit(2);
      }
      return argv[++i];
    };
    if (a == "--host") o.host = val();
    else if (a == "--port") o.port = std::stoi(val());
    else if (a == "--threads") o.threads = std::stoi(val());
    else if (a == "--conns") o.conns = std::stoi(val());
    else if (a == "--pipeline") o.pipeline = std::max(1, std::stoi(val()));
    else if (a == "--seconds") o.seconds = std::stod(val());
    else if (a == "--warmup") o.warmup = std::stod(val());
    else if (a == "--ratio") {
      auto v = val();
      auto c = v.find(':');
      if (c == std::string::npos) return usage(), 2;
      o.set_ratio = std::stoi(v.substr(0, c));
      o.get_ratio = std::stoi(v.substr(c + 1));
      if (o.set_ratio + o.get_ratio <= 0) return usage(), 2;
    } else if (a == "--keys") o.keys = std::max<std::uint64_t>(1, std::stoull(val()));
    else if (a == "--value") o.value = std::stoull(val());
    else if (a == "--hot") o.hot = std::clamp(std::stoi(val()), 0, 100);
    else if (a == "--prefill") o.prefill = true;
    else if (a == "--workload") {
      o.workload = val();
      static const char* known[] = {"kv", "lpush", "list", "sadd", "set", "hset", "hash", "zadd", "zset", "lrange", "incr"};
      if (std::find_if(std::begin(known), std::end(known), [&](const char* k) { return o.workload == k; }) == std::end(known))
        return std::fprintf(stderr, "unknown workload %s\n", o.workload.c_str()), usage(), 2;
    }
    else if (a == "--rate") o.rate = std::stod(val());
    else if (a == "--auth") o.auth = val();
    else if (a == "--prefix") o.prefix = val();
    else if (a == "--server-pid") o.server_pid = std::stoi(val());
    else if (a == "--help" || a == "-h") return usage(), 0;
    else {
      std::fprintf(stderr, "unknown option %s\n", a.c_str());
      return usage(), 2;
    }
  }
  if (o.prefill && o.workload != "kv" && o.workload != "lrange") o.prefill = false;  // collections start empty
  if (o.prefill) {  // pipelined SET of every key (lrange: RPUSH 100 elements), in chunks
    int fd = connect_to(o);
    if (fd < 0) return std::fprintf(stderr, "connect failed\n"), 1;
    if (!o.auth.empty()) {
      std::string a;
      append_cmd(a, {"AUTH", o.auth});
      if (!roundtrip(fd, a, 1)) return std::fprintf(stderr, "AUTH failed\n"), 1;
    }
    std::string value(o.value, 'v'), req;
    for (std::uint64_t k = 0; k < o.keys;) {
      req.clear();
      int batch = 0;
      for (; batch < 1000 && k < o.keys; ++batch, ++k) {
        auto key = o.prefix + std::to_string(k);
        if (o.workload == "lrange") {
          for (int e = 0; e < 100; ++e) append_cmd(req, {"RPUSH", key, value});
          batch += 99;
        } else {
          append_cmd(req, {"SET", key, value});
        }
      }
      if (!roundtrip(fd, req, batch)) return std::fprintf(stderr, "prefill failed\n"), 1;
    }
    ::close(fd);
  }
  std::vector<ThreadResult> res(static_cast<std::size_t>(o.threads));
  std::vector<std::thread> ts;
  for (int t = 0; t < o.threads; ++t) ts.emplace_back(client_thread, std::cref(o), t, std::ref(res[static_cast<std::size_t>(t)]));
  std::this_thread::sleep_for(std::chrono::duration<double>(o.warmup));
  double cpu0 = proc_cpu_s(o.server_pid);
  auto t0 = Clock::now();
  g_phase = 1;
  std::this_thread::sleep_for(std::chrono::duration<double>(o.seconds));
  g_phase = 2;
  double secs = std::chrono::duration<double>(Clock::now() - t0).count();
  double cpu1 = proc_cpu_s(o.server_pid);
  for (auto& t : ts) t.join();
  ThreadResult all;
  for (auto& r : res) {
    all.hist.merge(r.hist);
    all.ops += r.ops, all.gets += r.gets, all.sets += r.sets, all.errors += r.errors, all.nulls += r.nulls;
    if (r.failed && !all.failed) all.failed = true, all.error = r.error;
  }
  double ops = static_cast<double>(all.ops) / secs;
  double cpu = cpu1 - cpu0;
  double hit = o.workload == "kv" && all.gets ? 100.0 * (1.0 - static_cast<double>(all.nulls) / static_cast<double>(all.gets)) : -1;
  std::printf("%d threads x %d conns, pipeline %d, workload %s, SET:GET %d:%d, %llu keys, %zu-byte values%s\n", o.threads, o.conns,
              o.pipeline, o.workload.c_str(), o.set_ratio, o.get_ratio, static_cast<unsigned long long>(o.keys), o.value,
              o.hot ? ", skewed" : "");
  if (hit >= 0) std::printf("  GET hit rate %.2f %%\n", hit);
  std::printf("  %.0f ops/s   p50 %.3f ms   p99 %.3f ms   p99.9 %.3f ms   p99.99 %.3f ms   errors %llu%s\n", ops, all.hist.quantile_us(0.5) / 1000,
              all.hist.quantile_us(0.99) / 1000, all.hist.quantile_us(0.999) / 1000, all.hist.quantile_us(0.9999) / 1000, static_cast<unsigned long long>(all.errors),
              all.failed ? ("   FAILED: " + all.error).c_str() : "");
  if (o.server_pid)
    std::printf("  server CPU %.2f s (%.2f cores), %.2f us per request\n", cpu, cpu / secs, all.ops ? cpu * 1e6 / static_cast<double>(all.ops) : 0);
  std::printf(
      "RESULT {\"workload\":\"%s\",\"nulls\":%llu,\"get_hit_pct\":%.3f,\"threads\":%d,\"conns_per_thread\":%d,\"pipeline\":%d,\"set\":%d,\"get\":%d,\"keys\":%llu,\"value\":%zu,\"hot\":%d,"
      "\"seconds\":%.3f,\"ops\":%llu,\"ops_per_s\":%.0f,\"p50_ms\":%.4f,\"p99_ms\":%.4f,\"p999_ms\":%.4f,\"p9999_ms\":%.4f,\"errors\":%llu,"
      "\"server_cpu_s\":%.3f,\"server_cores\":%.3f,\"server_us_per_op\":%.4f,\"ok\":%s}\n",
      o.workload.c_str(), static_cast<unsigned long long>(all.nulls), hit, o.threads, o.conns, o.pipeline, o.set_ratio, o.get_ratio,
      static_cast<unsigned long long>(o.keys), o.value, o.hot, secs,
      static_cast<unsigned long long>(all.ops), ops, all.hist.quantile_us(0.5) / 1000, all.hist.quantile_us(0.99) / 1000,
      all.hist.quantile_us(0.999) / 1000, all.hist.quantile_us(0.9999) / 1000, static_cast<unsigned long long>(all.errors), cpu, cpu / secs,
      all.ops ? cpu * 1e6 / static_cast<double>(all.ops) : 0, all.failed || all.errors ? "false" : "true");
  return all.failed ? 1 : 0;
}
