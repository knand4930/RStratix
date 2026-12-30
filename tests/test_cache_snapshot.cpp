// Snapshots of the cache (docs/CACHE.md#snapshots): what comes back after a restart, and what
// is left after a crash, a damaged file or a snapshot in the middle of heavy writes.
#include <arpa/inet.h>
#include <netinet/in.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <fstream>
#include <map>
#include <random>
#include <set>
#include <thread>

#include "encrypted.hpp"
#include "node_fixture.hpp"
#include "rstratix/cache/algo.hpp"
#include "rstratix/cache/resp.hpp"
#include "rstratix/cache/snapshot.hpp"
#include "rstratix/cache/types.hpp"
#include "rstratix/common/clock.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/ops/backup.hpp"
#include "rstratix/storage/coded_file.hpp"

using namespace rstratix;
using namespace rstratix::cache;
using namespace std::chrono_literals;
namespace fs = std::filesystem;
namespace json = boost::json;

namespace {

using Contents = std::map<std::string, std::string>;

// Every key with its type, encoding, expiry and elements. Hashes and sets are sorted.
Contents contents(Cache& c, bool with_encoding = true) {
  std::vector<std::string> keys;
  std::uint64_t cur = 0;
  do cur = c.scan(cur, "*", 1000, [&](std::string_view k) { keys.emplace_back(k); });
  while (cur);
  Contents out;
  for (auto& k : keys) {
    auto t = c.type(k);
    if (!t) continue;
    std::string v(type_name(*t));
    if (with_encoding) v += "|" + c.encoding(k).value_or("?");
    v += "|" + std::to_string(c.expire_time(k)) + "|";
    auto add = [&](std::string_view x) { v += std::to_string(x.size()) + ":", v += x; };
    if (*t == Type::string) {
      c.get(k, add);
    } else {
      c.with(k, *t, Access::read, [&](Obj* o) {
        if (!o) return;
        std::multimap<std::string, std::string> sorted;
        auto keep = [&](std::string_view f, std::string_view x) { sorted.emplace(f, x); };
        if (*t == Type::hash) static_cast<HashObj*>(o)->map().for_each(keep);
        if (*t == Type::set) static_cast<SetObj*>(o)->map().for_each(keep);
        for (auto& [f, x] : sorted) add(f), add(x);
        if (*t == Type::list) static_cast<ListObj*>(o)->range(0, -1, add);
        if (*t == Type::zset)
          static_cast<ZSetObj*>(o)->range_rank(0, o->size() - 1, false, [&](std::string_view m, double s) {
            add(m), add({reinterpret_cast<const char*>(&s), 8});  // to the bit: -0, the smallest numbers, inf
          });
      });
    }
    out[k] = std::move(v);
  }
  return out;
}

void same(const Contents& a, const Contents& b) {
  CHECK_EQ(a.size(), b.size());
  for (auto& [k, v] : a) {
    auto it = b.find(k);
    if (it == b.end()) throw rtest::Failure("missing key " + k.substr(0, 60));
    if (it->second != v) throw rtest::Failure("key " + k.substr(0, 60) + " differs: " + v.substr(0, 90) + " / " + it->second.substr(0, 90));
  }
}

// A cache with its snapshots, as a node has them.
struct Store {
  Cache c;
  Snapshots s;
  Store(const fs::path& file, bool single, unsigned shards = 4, const storage::Crypt& crypt = rtest::maybe_crypt()) : c(shards, single), s(c, file, crypt) {}
  void load() {
    s.load_in_background();
    CHECK(rtest::eventually([&] { return !c.loading(); }, 60s));
  }
};

void hset(Cache& c, std::string_view k, std::string_view f, std::string_view v) {
  CHECK(c.with(k, Type::hash, Access::create, [&](Obj* o) { static_cast<HashObj*>(o)->map().put(f, v); }) == Status::ok);
}
void sadd(Cache& c, std::string_view k, std::string_view m) {
  CHECK(c.with(k, Type::set, Access::create, [&](Obj* o) { static_cast<SetObj*>(o)->map().put(m, {}); }) == Status::ok);
}
void push(Cache& c, std::string_view k, std::string_view v, bool front = false) {
  CHECK(c.with(k, Type::list, Access::create, [&](Obj* o) {
          auto* l = static_cast<ListObj*>(o);
          front ? l->push_front(v) : l->push_back(v);
        }) == Status::ok);
}
void zadd(Cache& c, std::string_view k, std::string_view m, double s) {
  CHECK(c.with(k, Type::zset, Access::create, [&](Obj* o) { static_cast<ZSetObj*>(o)->add(m, s, {}); }) == Status::ok);
}

std::string bytes(std::mt19937& g, std::size_t n) {
  std::string s(n, '\0');
  for (auto& ch : s) ch = static_cast<char>(g());
  return s;
}

// Something of every type and encoding.
void fill(Cache& c) {
  std::mt19937 g(7);
  CHECK(c.set("int", "-42") == Status::ok);
  CHECK(c.set("empty", "") == Status::ok);
  CHECK(c.set("", "the empty key") == Status::ok);
  CHECK(c.set("raw", std::string(300, 'r')) == Status::ok);
  CHECK(c.set(bytes(g, 70), bytes(g, 5000)) == Status::ok);
  CHECK(c.set("long string", bytes(g, 1'500'000)) == Status::ok);  // in parts, more than a block
  CHECK(c.set(std::string(65535, 'K'), "the longest key") == Status::ok);
  for (int n : {1, 100, 129, 20'000}) {  // packed up to 128, then a table, then one that is copied in parts
    auto suffix = std::to_string(n);
    for (int i = 0; i < n; ++i) {
      auto x = std::to_string(i);
      hset(c, "hash" + suffix, "f" + x, i % 7 ? bytes(g, i % 40) : "");
      sadd(c, "set" + suffix, i % 2 ? x : bytes(g, 12));
      push(c, "list" + suffix, bytes(g, static_cast<std::size_t>(i % 30)), i % 3 == 0);
      zadd(c, "zset" + suffix, "m" + x, i % 5 ? static_cast<double>(i % 17) : i / 7.0);
    }
  }
  hset(c, "hash of a long value", std::string("a\0b", 3), bytes(g, 200'000));
  push(c, "list of a long value", bytes(g, 200'000));
  push(c, "list of a long value", "");
  sadd(c, "set of a long member", bytes(g, 100));
  for (double d : {0.0, -0.0, 1e308, -1e-308, 5e-324, std::numeric_limits<double>::infinity(), -std::numeric_limits<double>::infinity(), 9007199254740993.0, 0.1})
    zadd(c, "scores", "s" + std::to_string(d) + std::to_string(std::signbit(d)), d);
  auto at = now_ms() + 3'600'000;
  CHECK(c.expire("int", at));
  CHECK(c.expire("long string", at + 1));
  CHECK(c.expire("hash100", at + 2));
  CHECK(c.expire("zset20000", at + 3));
}

std::string read_file(const fs::path& p) {
  std::ifstream in(p, std::ios::binary);
  return {std::istreambuf_iterator<char>(in), {}};
}
void write_file(const fs::path& p, std::string_view d) {
  fs::create_directories(p.parent_path());
  std::ofstream(p, std::ios::binary | std::ios::trunc) << d;
}

const bool kModes[] = {false, true};

// A small Redis client on a blocking socket. Errors are answers that begin with '-'.
struct Redis {
  int fd = -1;
  std::string buf;
  explicit Redis(std::uint16_t port) {
    fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_port = htons(port);
    a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    if (::connect(fd, reinterpret_cast<sockaddr*>(&a), sizeof a) != 0) ::close(std::exchange(fd, -1));
  }
  ~Redis() {
    if (fd >= 0) ::close(fd);
  }
  Redis(const Redis&) = delete;
  bool more() {
    char t[65536];
    auto n = ::recv(fd, t, sizeof t, 0);
    if (n > 0) buf.append(t, static_cast<std::size_t>(n));
    return n > 0;
  }
  std::string take(std::size_t n) {
    while (buf.size() < n)
      if (!more()) throw rtest::Failure("the server closed the connection");
    auto s = buf.substr(0, n);
    buf.erase(0, n);
    return s;
  }
  // Status and error lines as they are; a bulk string's contents; ":n" as n; "" for null.
  std::string reply() {
    std::size_t p;
    while ((p = buf.find("\r\n")) == buf.npos)
      if (!more()) throw rtest::Failure("the server closed the connection");
    auto line = take(p + 2).substr(0, p);
    if (line[0] == '+' || line[0] == ':') return line.substr(1);
    if (line[0] == '$') {
      auto n = std::stoll(line.substr(1));
      return n < 0 ? "" : take(static_cast<std::size_t>(n) + 2).substr(0, static_cast<std::size_t>(n));
    }
    if (line[0] == '*' || line[0] == '%') {
      std::string all;
      for (auto n = std::stoll(line.substr(1)) * (line[0] == '%' ? 2 : 1); n > 0; --n) all += reply() + (n > 1 ? "," : "");
      return all;
    }
    return line;
  }
  void send(const std::vector<std::string>& a) {
    std::string o = "*" + std::to_string(a.size()) + "\r\n";
    for (auto& x : a) o += "$" + std::to_string(x.size()) + "\r\n" + x + "\r\n";
    for (std::size_t off = 0; off < o.size();) {
      auto n = ::send(fd, o.data() + off, o.size() - off, MSG_NOSIGNAL);
      if (n <= 0) throw rtest::Failure("send failed");
      off += static_cast<std::size_t>(n);
    }
  }
  std::string operator()(std::vector<std::string> a) {
    send(a);
    return reply();
  }
  std::string info(const std::string& field) {
    auto all = (*this)({"INFO", "persistence"});
    auto p = all.find("\r\n" + field + ":");
    if (p == all.npos) return "?";
    p += field.size() + 3;
    return all.substr(p, all.find("\r\n", p) - p);
  }
  bool ready() {
    return rtest::eventually([&] { return (*this)({"PING"}) == "PONG"; }, 30s);
  }
};

}  // namespace

TEST("cache-snapshot/every type, encoding, expiry and binary data come back") {
  for (bool single : kModes) {
    rtest::TempDir d;
    auto file = d.path / "cache" / "snapshot.rsc";
    Contents before;
    {
      Store a(file, single);
      fill(a.c);
      before = contents(a.c);
      CHECK(before.size() > 25);
      for (auto* e : {"listpack", "hashtable", "quicklist", "skiplist", "embstr", "raw", "int"})  // all are in it
        CHECK(std::ranges::any_of(before, [&](auto& kv) { return kv.second.find(std::string("|") + e + "|") != std::string::npos; }));
      CHECK_EQ(a.s.save(), std::string());
      CHECK_EQ(a.s.info().last_keys, before.size());
      CHECK_EQ(a.s.info().last_bytes, fs::file_size(file));
      CHECK_EQ(fs::status(file).permissions(), fs::perms::owner_read | fs::perms::owner_write);
      CHECK_EQ(a.s.save_in_background(), std::string());  // the same with pauses, over the first
      CHECK(rtest::eventually([&] { return a.s.info().saves == 2; }, 60s));
      same(before, contents(a.c));  // and the cache is as before
    }
    Store b(file, !single, 32);  // another mode and number of shards
    b.load();
    CHECK_EQ(b.s.info().load_error, std::string());
    CHECK_EQ(b.s.info().loaded_keys, before.size());
    same(before, contents(b.c));
    // What was loaded can be changed like anything else, and counts as much as it did.
    hset(b.c, "hash100", "new", "x");
    zadd(b.c, "zset20000", "new", -1);
    push(b.c, "list129", "new", true);
    CHECK(b.c.stats().used_memory > 2'000'000);
    b.c.set_snapshots(nullptr);
    b.c.flush();
    CHECK_EQ(b.c.stats().keys, 0u);
    CHECK_EQ(b.c.stats().used_memory, 32u * 16 * 8);  // nothing is left but the empty tables
    b.c.set_snapshots(&b.s);
  }
}

TEST("cache-snapshot/HyperLogLog, bit fields and geo positions come back through their commands") {
  for (bool single : kModes) {
    rtest::TempDir d;
    auto run = [](Cache& c, std::vector<std::string_view> a) {
      RespSession s(c, {}, false, auth::Principal::allow_all("t"));
      std::string o;
      s.execute(a, o);
      return o;
    };
    std::vector<std::vector<std::string_view>> ask = {{"PFCOUNT", "hll"}, {"BITFIELD", "bits", "GET", "u7", "100"}, {"BITCOUNT", "bits"},
                                                      {"GEODIST", "geo", "Palermo", "Catania"}, {"GEOPOS", "geo", "Palermo"}, {"PFCOUNT", "hll", "missing"}};
    std::vector<std::string> before;
    {
      Store a(d.path / "s", single);
      for (int i = 0; i < 5000; ++i) run(a.c, {"PFADD", "hll", std::to_string(i)});
      run(a.c, {"BITFIELD", "bits", "SET", "u7", "100", "93"});
      run(a.c, {"GEOADD", "geo", "13.361389", "38.115556", "Palermo", "15.087269", "37.502669", "Catania"});
      for (auto& q : ask) before.push_back(run(a.c, q));
      CHECK_EQ(a.s.save(), std::string());
    }
    Store b(d.path / "s", single);
    b.load();
    for (std::size_t i = 0; i < ask.size(); ++i) CHECK_EQ(run(b.c, ask[i]), before[i]);
    CHECK(before[3].find("166274") != std::string::npos);
  }
}

TEST("cache-snapshot/random contents, several times over") {
  std::mt19937 g(11);
  for (int round = 0; round < 12; ++round) {
    rtest::TempDir d;
    Contents before;
    {
      Store a(d.path / "s", round % 2, 1u << (round % 5));
      for (int i = 0; i < 3000; ++i) {
        auto k = "k" + std::to_string(g() % 400);
        auto len = g() % 50 ? g() % 100 : g() % 100'000;
        auto t = static_cast<Type>(std::hash<std::string>{}(k) % 5);
        if (t == Type::string) CHECK(a.c.set(k, bytes(g, len)) == Status::ok);
        if (t == Type::hash) hset(a.c, k, bytes(g, g() % 20), bytes(g, len));
        if (t == Type::set) sadd(a.c, k, bytes(g, len));
        if (t == Type::list) push(a.c, k, bytes(g, len), g() % 2);
        if (t == Type::zset) zadd(a.c, k, bytes(g, len % 200), static_cast<double>(static_cast<int>(g())) / (1 + g() % 3));
        if (g() % 20 == 0) a.c.del("k" + std::to_string(g() % 400));
        if (g() % 20 == 0) a.c.expire(k, now_ms() + 100'000 + g() % 1000);
      }
      before = contents(a.c, false);
      CHECK_EQ(a.s.save(), std::string());
    }
    Store b(d.path / "s", g() % 2);
    b.load();
    same(before, contents(b.c, false));
  }
}

TEST("cache-snapshot/expiry is absolute: keys go on expiring while the node is down") {
  for (bool single : kModes) {
    rtest::TempDir d;
    auto at = now_ms() + 60'000;
    {
      Store a(d.path / "s", single);
      for (int i = 0; i < 100; ++i) CHECK(a.c.set("short" + std::to_string(i), "v", {.expire_at_ms = now_ms() + 400}) == Status::ok);
      hset(a.c, "short hash", "f", "v");
      CHECK(a.c.expire("short hash", now_ms() + 400));
      CHECK(a.c.set("long", "v", {.expire_at_ms = at}) == Status::ok);
      CHECK(a.c.set("ever", "v") == Status::ok);
      CHECK_EQ(a.s.save(), std::string());
      CHECK_EQ(a.s.info().last_keys, 103u);
    }
    std::this_thread::sleep_for(500ms);
    Store b(d.path / "s", single);
    b.load();
    CHECK_EQ(b.c.dbsize(), 2u);
    CHECK_EQ(b.s.info().load_expired, 101u);
    CHECK_EQ(b.c.expire_time("long"), at);
    CHECK_EQ(b.c.pttl("ever"), -1);
    CHECK_EQ(b.c.stats().keys_with_ttl, 1u);
  }
}

TEST("cache-snapshot/a stop at any write step leaves the snapshot before or the new one") {
  for (bool single : kModes) {
    rtest::TempDir d;
    auto dir = d.path / "live";
    Contents old_one, new_one;
    std::vector<std::pair<std::string, fs::path>> stops;
    {
      Store a(dir / "s", single);
      fill(a.c);
      old_one = contents(a.c);
      CHECK_EQ(a.s.save(), std::string());
      for (int i = 0; i < 30'000; ++i) CHECK(a.c.set("more" + std::to_string(i), std::string(100, 'm')) == Status::ok);
      CHECK(a.c.set("int", "43") == Status::ok);
      new_one = contents(a.c);
      // What a SIGKILL would leave is what is in the directory at that moment.
      a.s.on_step([&](const char* step) {
        auto to = d.path / ("stop" + std::to_string(stops.size()));
        fs::copy(dir, to);
        stops.emplace_back(step, to);
      });
      CHECK_EQ(a.s.save(), std::string());
      a.s.on_step({});
      fs::copy(dir, d.path / "end");
      stops.emplace_back("end", d.path / "end");
    }
    CHECK(stops.size() > 12);  // create, header, two per block, flush, rename, directory
    int olds = 0, news = 0;
    for (auto& [step, at] : stops) {
      Store b(at / "s", single);
      b.load();
      CHECK_EQ(b.s.info().load_error, std::string());
      bool renamed = step == "sync directory" || step == "end";
      same(renamed ? new_one : old_one, contents(b.c));
      ++(renamed ? news : olds);
      CHECK(!fs::exists(at / "s.tmp"));  // what the crash left is cleared away
      CHECK_EQ(b.s.save(), std::string());  // and does not disturb the next one
    }
    CHECK_EQ(news, 2);
    CHECK(olds > 10);
  }
}

TEST("cache-snapshot/a write that fails at any step keeps the snapshot before, and says so") {
  rtest::TempDir d;
  Store a(d.path / "s", false);
  fill(a.c);
  auto before = contents(a.c);
  CHECK_EQ(a.s.save(), std::string());
  auto good = read_file(d.path / "s");
  CHECK(a.c.set("another", "x") == Status::ok);
  int steps = 0;
  for (int fail_at = 0;; ++fail_at) {
    int n = 0;
    a.s.on_step([&](const char* step) {
      if (std::string_view(step) != "sync directory" && n++ == fail_at) throw std::system_error(ENOSPC, std::generic_category(), step);
    });
    auto e = a.s.save();
    a.s.on_step({});
    if (e.empty()) break;
    ++steps;
    CHECK(e.find("No space left") != std::string::npos);
    CHECK(read_file(d.path / "s") == good);
    CHECK(!fs::exists(d.path / "s.tmp"));
    CHECK(!a.s.info().last_ok);
    CHECK_EQ(a.s.info().failures, static_cast<std::uint64_t>(steps));
    CHECK(!a.s.info().saving);
  }
  CHECK(steps > 6);
  CHECK(a.s.info().last_ok);
  CHECK(read_file(d.path / "s") != good);
}

TEST("cache-snapshot/a damaged file is refused at any byte, and the cache starts empty") {
  rtest::TempDir d;
  auto file = d.path / "s";
  {
    Store a(file, false, 1);
    CHECK(a.c.set("a", "1", {.expire_at_ms = now_ms() + 1'000'000}) == Status::ok);
    CHECK(a.c.set("b", std::string(50, 'b')) == Status::ok);
    hset(a.c, "h", "f", "v");
    push(a.c, "l", "x");
    zadd(a.c, "z", "m", 1.5);
    CHECK_EQ(a.s.save(), std::string());
  }
  auto good = read_file(file);
  CHECK(good.size() < (rtest::key_file().empty() ? 400u : 1000u));
  auto refused = [&](const std::string& bad, const std::string& what) {
    write_file(file, bad);
    fs::remove(d.path / "s.refused");
    Store b(file, false, 1);
    b.load();
    if (b.c.dbsize() || b.s.info().load_error.empty()) throw rtest::Failure("not refused: " + what);
    CHECK(!fs::exists(file));
    CHECK(read_file(d.path / "s.refused") == bad);  // kept for whoever wants to look
    CHECK(b.c.set("works", "1") == Status::ok);
  };
  for (std::size_t i = 0; i < good.size(); ++i)
    for (int bit : {0, 7}) {
      auto bad = good;
      bad[i] = static_cast<char>(bad[i] ^ (1 << bit));
      refused(bad, "bit " + std::to_string(bit) + " of byte " + std::to_string(i));
    }
  for (std::size_t n = 0; n < good.size(); ++n) refused(good.substr(0, n), "cut to " + std::to_string(n));
  refused(good + "x", "one byte more");
  refused(good + good, "twice");
  write_file(file, good);
  Store b(file, false, 1);
  b.load();
  CHECK_EQ(b.c.dbsize(), 5u);
}

TEST("cache-snapshot/encryption: nothing readable on disk, a new key, a missing key, on and off again") {
  rtest::TempDir d;
  auto file = d.path / "s";
  auto k1 = storage::Keyring::new_key(), k2 = storage::Keyring::new_key();
  auto keys = [](std::vector<std::string> v) { return storage::Crypt{storage::Keyring::of(v), true}; };
  auto coded = [&] { return storage::CodedFile::is_coded(read_file(file).substr(0, 128), "s"); };
  // Loads the file, checks it, and saves at the "shutdown" only if there is a reason to.
  auto pass = [&](const storage::Crypt& crypt, std::uint64_t reasons) {
    Store b(file, false, 2, crypt);
    b.load();
    CHECK_EQ(b.s.info().load_error, std::string());
    CHECK_EQ(b.c.dbsize(), 2u);
    std::size_t large = 0;
    CHECK(b.c.get("large", [&](std::string_view v) { large = v.size(); }));
    CHECK_EQ(large, 3'000'000u);
    CHECK_EQ(b.s.changes(), reasons);
    b.s.configure({.on_shutdown = true});
    b.s.stop();
    b.s.save_last();
  };
  {
    Store a(file, false, 2, {});
    CHECK(a.c.set("name-to-find", "value-to-find") == Status::ok);
    CHECK(a.c.set("large", std::string(3'000'000, 'L')) == Status::ok);
    CHECK_EQ(a.s.save(), std::string());
  }
  CHECK(read_file(file).contains("value-to-find"));
  pass({}, 0);
  pass(keys({k1}), 1);  // turned on: written again although nothing changed
  auto on_disk = read_file(file);
  CHECK(coded());
  for (auto* s : {"name-to-find", "value-to-find", "LLLLLLLL"}) CHECK(!on_disk.contains(s));
  pass(keys({k1}), 0);
  pass(keys({k2, k1}), 1);
  pass(keys({k2}), 0);  // the old key is not needed any more
  {
    Store b(file, false, 2, keys({k1}));
    b.load();
    CHECK_EQ(b.c.dbsize(), 0u);
    CHECK(!b.s.info().load_error.empty());
    CHECK(fs::exists(d.path / "s.refused"));  // for whoever finds the key
  }
  fs::rename(d.path / "s.refused", file);
  auto off = keys({k2});
  off.write = false;
  pass(off, 1);
  CHECK(!coded());
  pass({}, 0);
}

TEST("cache-snapshot/damage behind the first blocks takes back what was loaded already") {
  rtest::TempDir d;
  auto file = d.path / "s";
  {
    Store a(file, false);
    for (int i = 0; i < 40'000; ++i) CHECK(a.c.set("k" + std::to_string(i), std::string(100, 'v')) == Status::ok);
    CHECK_EQ(a.s.save(), std::string());
  }
  auto good = read_file(file);
  CHECK(good.size() > 4'000'000);
  std::mt19937 g(3);
  for (int i = 0; i < 20; ++i) {
    auto bad = good;
    if (i == 0 && rtest::key_file().empty()) {  // two whole blocks exchanged: each is fine by itself
      std::uint64_t n1 = 0, n2 = 0;
      std::memcpy(&n1, good.data() + 64 + 8, 8);
      auto second = 64 + 24 + n1;
      std::memcpy(&n2, good.data() + second + 8, 8);
      bad = good.substr(0, 64) + good.substr(second, 24 + n2) + good.substr(64, 24 + n1) + good.substr(second + 24 + n2);
    } else {
      auto at = good.size() / 2 + g() % (good.size() / 2);
      bad[at] = static_cast<char>(bad[at] ^ (1 + g() % 255));
    }
    write_file(file, bad);
    Store b(file, i % 2);
    b.load();
    CHECK(!b.s.info().load_error.empty());
    CHECK_EQ(b.c.dbsize(), 0u);
    CHECK_EQ(b.c.stats().used_memory, b.c.shard_count() * 16u * 8);
  }
}

TEST("cache-snapshot/during heavy writes every value is one that its key had during the snapshot") {
  for (bool single : kModes) {
    rtest::TempDir d;
    constexpr int kKeys = 2000, kStill = 20'000, kFields = 6000, kMoving = 200;
    struct Range {
      std::uint64_t lo, hi;
    };
    std::vector<Range> allowed(kKeys);
    Range hash_allowed{}, text_allowed{};
    int moved = 0;
    {
      Store a(d.path / "s", single, 8);
      auto still = [&](int i) { return "still" + std::to_string(i); };
      for (int i = 0; i < kStill; ++i) CHECK(a.c.set(still(i), std::to_string(i * 7)) == Status::ok);
      for (int i = 0; i < kMoving; ++i) CHECK(a.c.set("moving" + std::to_string(i) + ":0", std::to_string(i)) == Status::ok);
      // One key's number only grows: begun and done bound what it can be at any moment.
      std::vector<std::atomic<std::uint64_t>> begun(kKeys), done(kKeys);
      std::atomic<std::uint64_t> h_begun{0}, h_done{0}, t_begun{0}, t_done{0};
      std::atomic<bool> stop{false};
      std::atomic<std::uint64_t> writes{0};
      std::vector<std::thread> ts;
      auto value = [](int k, std::uint64_t n) { return std::to_string(k) + ":" + std::to_string(n) + ":" + std::string(n % 90, 'x'); };
      for (int i = 0; i < kKeys; ++i) CHECK(a.c.set("w" + std::to_string(i), value(i, 0)) == Status::ok);
      auto all_fields = [&](std::uint64_t n) {
        CHECK(a.c.with("large hash", Type::hash, Access::create, [&](Obj* o) {
                for (int f = 0; f < kFields; ++f) static_cast<HashObj*>(o)->map().put("field" + std::to_string(f), std::to_string(n));
              }) == Status::ok);
      };
      auto text = [](std::uint64_t n) { return std::string(300'000 + n % 1000, static_cast<char>('a' + n % 26)) + ":" + std::to_string(n); };
      all_fields(0);
      CHECK(a.c.set("large text", text(0)) == Status::ok);
      for (int t = 0; t < 2; ++t)
        ts.emplace_back([&, t] {  // each key has one writer
          for (std::uint64_t n = 1; !stop; ++n)
            for (int i = t; i < kKeys; i += 2) {
              begun[static_cast<std::size_t>(i)] = n;
              if (a.c.set("w" + std::to_string(i), value(i, n)) != Status::ok) std::abort();
              done[static_cast<std::size_t>(i)] = n;
              ++writes;
            }
        });
      ts.emplace_back([&] {  // tables grow and shrink, slots move
        for (int round = 0; !stop; ++round) {
          for (int i = 0; i < 30'000 && !stop; ++i) (void)a.c.set("churn" + std::to_string(i), "x");
          for (int i = 0; i < 30'000 && !stop; ++i) a.c.del("churn" + std::to_string(i));
          a.c.active_expire_cycle();
        }
      });
      ts.emplace_back([&] {  // large values, now and then and then all the time
        for (std::uint64_t n = 1; !stop; ++n) {
          h_begun = n, all_fields(n), h_done = n;
          t_begun = n;
          if (a.c.set("large text", text(n)) != Status::ok) std::abort();
          t_done = n;
          if (n % 8 < 4) std::this_thread::sleep_for(3ms);
        }
      });
      ts.emplace_back([&] {  // values that only change their names
        bool ok = false;
        for (int n = 0; !stop; ++n)
          for (int i = 0; i < kMoving; ++i)
            if (a.c.rename("moving" + std::to_string(i) + ":" + std::to_string(n), "moving" + std::to_string(i) + ":" + std::to_string(n + 1), false, ok) != Status::ok) std::abort();
      });
      for (int round = 0; round < 6; ++round) {
        std::this_thread::sleep_for(50ms);
        for (std::size_t i = 0; i < kKeys; ++i) allowed[i].lo = done[i];
        hash_allowed.lo = h_done, text_allowed.lo = t_done;
        auto w0 = writes.load();
        if (round % 2) {
          CHECK_EQ(a.s.save(), std::string());
        } else {
          auto saves = a.s.info().saves;
          CHECK_EQ(a.s.save_in_background(), std::string());
          CHECK(rtest::eventually([&] { return a.s.info().saves > saves; }, 120s));
        }
        CHECK(writes.load() > w0);  // the writers were not shut out
        for (std::size_t i = 0; i < kKeys; ++i) allowed[i].hi = begun[i];
        hash_allowed.hi = h_begun, text_allowed.hi = t_begun;

        Store b(d.path / "s", single);
        fs::copy_file(d.path / "s", d.path / "copy", fs::copy_options::overwrite_existing);
        b.load();
        CHECK_EQ(b.s.info().load_error, std::string());
        std::string v;
        auto get = [&](const std::string& k) { return b.c.get(k, [&](std::string_view x) { v = x; }); };
        for (int i = 0; i < kStill; ++i)
          if (!get(still(i)) || v != std::to_string(i * 7)) throw rtest::Failure("a key nobody touched is missing or wrong: " + still(i));
        for (int i = 0; i < kKeys; ++i) {
          CHECK(get("w" + std::to_string(i)));
          auto n = std::stoull(v.substr(v.find(':') + 1));
          CHECK_EQ(v, value(i, n));
          auto& r = allowed[static_cast<std::size_t>(i)];
          if (n < r.lo || n > r.hi) throw rtest::Failure(std::format("key {} has {}, it had {} to {}", i, n, r.lo, r.hi));
        }
        CHECK(get("large text"));
        auto n = std::stoull(v.substr(v.find(':') + 1));
        CHECK(v == text(n));
        CHECK(n >= text_allowed.lo && n <= text_allowed.hi);
        std::set<std::string> seen;
        std::size_t fields = 0;
        b.c.with("large hash", Type::hash, Access::read, [&](Obj* o) {
          if (o) fields = o->size(), static_cast<HashObj*>(o)->map().for_each([&](std::string_view, std::string_view x) { seen.emplace(x); });
        });
        CHECK_EQ(fields, static_cast<std::size_t>(kFields));
        CHECK_EQ(seen.size(), 1u);  // all fields from one moment
        CHECK(std::stoull(*seen.begin()) >= hash_allowed.lo && std::stoull(*seen.begin()) <= hash_allowed.hi);
        std::set<std::string> values;
        std::uint64_t cur = 0;
        std::vector<std::string> names;
        do cur = b.c.scan(cur, "moving*", 1000, [&](std::string_view k) { names.emplace_back(k); });
        while (cur);
        for (auto& k : names) {
          CHECK(get(k));
          values.insert(v);
        }
        CHECK_EQ(values.size(), static_cast<std::size_t>(kMoving));  // renamed all the time, never lost
        ++moved;
      }
      stop = true;
      for (auto& t : ts) t.join();
    }
    CHECK_EQ(moved, 6);
  }
}

TEST("cache-snapshot/loading keeps to the memory limit and the eviction policy") {
  for (bool single : kModes) {
    rtest::TempDir d;
    constexpr int kN = 20'000;
    auto key = [](int i) { return "k" + std::to_string(i); };
    Settings big;
    big.max_memory = 1 << 30;
    auto make = [&](Policy p, bool ttl) {
      Store a(d.path / "s", single);
      auto s = big;
      s.policy = p;
      a.c.configure(s);
      for (int i = 0; i < kN; ++i)
        CHECK(a.c.set(key(i), std::string(200, 'v'), {.expire_at_ms = ttl && i % 2 ? now_ms() + 1'000'000 : 0}) == Status::ok);
      for (int round = 0; round < 3; ++round)
        for (int i = 0; i < kN / 10; ++i) a.c.get(key(i), [](std::string_view) {});  // the oldest are the ones in use
      CHECK_EQ(a.s.save(), std::string());
      return a.c.used_memory();
    };
    auto load = [&](Policy p, std::uint64_t limit, auto check) {
      Store b(d.path / "s", single);
      auto s = big;
      s.policy = p;
      s.max_memory = limit;
      s.samples = 10;
      b.c.configure(s);
      b.load();
      CHECK(b.c.stats().used_memory <= limit + 200'000);
      CHECK(b.c.dbsize() > kN / 4);
      check(b);
    };
    auto hot = [&](Store& b) {
      int n = 0;
      for (int i = 0; i < kN / 10; ++i) n += b.c.exists(key(i));
      return n * 100 / (kN / 10);
    };
    auto used = make(Policy::allkeys_lru, false);
    load(Policy::allkeys_lru, used / 2, [&](Store& b) {
      CHECK(b.c.stats().evicted > 0);
      CHECK_EQ(b.s.info().load_left_out, 0u);
      CHECK(hot(b) > 90);  // how recently a key was used is in the snapshot
    });
    load(Policy::noeviction, used / 2, [&](Store& b) {
      CHECK_EQ(b.c.stats().evicted, 0u);
      CHECK_EQ(b.s.info().load_left_out + b.s.info().loaded_keys, static_cast<std::uint64_t>(kN));
      CHECK(b.s.info().load_left_out > 0);
      CHECK_EQ(b.c.dbsize(), b.s.info().loaded_keys);
    });
    used = make(Policy::allkeys_lfu, false);
    load(Policy::allkeys_lfu, used / 2, [&](Store& b) { CHECK(hot(b) > 60); });
    used = make(Policy::volatile_lru, true);
    load(Policy::volatile_lru, used * 3 / 4, [&](Store& b) {
      for (int i = 0; i < kN; i += 2) CHECK(b.c.exists(key(i)));  // only keys with an expiry may go
      CHECK(b.c.stats().evicted > 0);
    });
  }
}

TEST("cache-snapshot/FLUSHALL: the keys do not come back, whenever it comes") {
  for (bool single : kModes) {
    rtest::TempDir d;
    Store a(d.path / "s", single);
    fill(a.c);
    CHECK_EQ(a.s.save(), std::string());
    auto v = a.c.key_version("int");
    a.c.flush();
    CHECK(a.c.key_version("int") != v);  // a WATCH on it fails
    CHECK(!fs::exists(d.path / "s"));
    CHECK(rtest::eventually([&] { return !fs::exists(d.path / "s.old"); }));
    CHECK_EQ(a.s.info().last_content_ms, 0);
    fill(a.c);
    int blocks = 0, begun = 0;
    a.s.on_step([&](const char* step) {
      begun += std::string_view(step) == "create";
      if (std::string_view(step) != "block" || ++blocks != 2) return;
      a.c.flush();
      CHECK(a.c.set("after", "1") == Status::ok);
    });
    CHECK_EQ(a.s.save(), std::string());
    a.s.on_step({});
    CHECK_EQ(begun, 2);  // it started again
    Store b(d.path / "s", single);
    b.load();
    CHECK_EQ(b.c.dbsize(), 1u);
    CHECK(b.c.exists("after"));
  }
}

TEST("cache-snapshot/while loading, clients are told so; a stop then keeps the file") {
  rtest::TempDir d;
  {
    Store a(d.path / "s", false);
    for (int i = 0; i < 40'000; ++i) CHECK(a.c.set("k" + std::to_string(i), std::string(100, 'v')) == Status::ok);
    CHECK_EQ(a.s.save(), std::string());
  }
  auto good = read_file(d.path / "s");
  {
    Store b(d.path / "s", false);
    b.s.configure({.on_shutdown = true});
    std::atomic<bool> go{false};
    int blocks = 0;
    b.s.on_step([&](const char*) {
      if (++blocks == 3)
        while (!go) std::this_thread::sleep_for(1ms);
    });
    b.s.load_in_background();
    CHECK(rtest::eventually([&] { return b.s.info().load_bytes > 1'000'000; }));
    RespSession s(b.c, {}, false, auth::Principal::allow_all("t"));
    auto run = [&](std::vector<std::string_view> a) {
      std::string o;
      s.execute(a, o);
      return o;
    };
    for (auto* c : {"PING", "DBSIZE", "SAVE", "BGSAVE", "FLUSHALL", "RANDOMKEY"}) CHECK(run({c}).starts_with("-LOADING "));
    CHECK(run({"GET", "k1"}).starts_with("-LOADING "));
    CHECK(run({"SET", "k1", "x"}).starts_with("-LOADING "));
    CHECK_EQ(run({"MULTI"}), std::string("+OK\r\n"));
    CHECK(run({"GET", "k1"}).starts_with("-LOADING "));
    CHECK(run({"EXEC"}).starts_with("-EXECABORT"));
    CHECK(run({"INFO", "persistence"}).find("\r\nloading:1\r\n") != std::string::npos);
    CHECK(run({"INFO", "persistence"}).find("\r\nloading_loaded_perc:") != std::string::npos);
    CHECK_EQ(run({"SELECT", "0"}), std::string("+OK\r\n"));
    CHECK_EQ(run({"PUBLISH", "ch", "m"}), std::string(":0\r\n"));  // channels need no data
    std::jthread later([&] { std::this_thread::sleep_for(50ms), go = true; });
    b.s.stop();
    b.s.save_last();  // must not replace the file with the part that was loaded
  }
  CHECK(read_file(d.path / "s") == good);
  Store b(d.path / "s", false);
  b.load();
  CHECK_EQ(b.c.dbsize(), 40'000u);
}

TEST("cache-snapshot/node: by default nothing is written; commands, permissions, INFO") {
  TestNode n;
  Redis r(n.rt->tcp_port());
  CHECK_EQ(r({"SET", "a", "1"}), std::string("OK"));
  auto started = std::stoll(r({"LASTSAVE"}));
  CHECK(std::llabs(started - now_ms() / 1000) <= 5);
  CHECK_EQ(r({"CONFIG", "GET", "save"}), std::string("save,"));
  CHECK_EQ(r.info("rdb_last_bgsave_time_sec"), std::string("-1"));
  CHECK(r.info("rdb_changes_since_last_save") != "0");
  n.rt->stop();
  CHECK(!fs::exists(n.dir.path / "cache"));
  n.rt.reset();

  n.rt = std::make_unique<node::Runtime>(n.cfg);
  n.rt->start();
  Redis q(n.rt->tcp_port());
  CHECK_EQ(q({"DBSIZE"}), std::string("0"));
  CHECK_EQ(q({"SET", "a", "1"}), std::string("OK"));
  CHECK_EQ(q({"SAVE"}), std::string("OK"));
  CHECK(fs::exists(n.dir.path / "cache" / "snapshot.rsc"));
  CHECK_EQ(q.info("rdb_changes_since_last_save"), std::string("0"));
  CHECK_EQ(q.info("rdb_last_bgsave_status"), std::string("ok"));
  CHECK_EQ(q.info("rdb_saves"), std::string("1"));
  std::this_thread::sleep_for(1100ms);
  auto last = std::stoll(q({"LASTSAVE"}));
  CHECK_EQ(q({"BGSAVE"}), std::string("Background saving started"));
  CHECK(rtest::eventually([&] { return std::stoll(q({"LASTSAVE"})) > last; }));  // how clients wait for it
  CHECK_EQ(q({"BGSAVE", "SCHEDULE"}), std::string("Background saving started"));
  CHECK(rtest::eventually([&] { return q.info("rdb_bgsave_in_progress") == "0"; }));
  CHECK(q({"BGSAVE", "now"}).starts_with("-ERR syntax"));
  CHECK(q({"SAVE", "now"}).starts_with("-ERR wrong number"));
  CHECK(q({"BGREWRITEAOF"}).starts_with("-ERR "));
  CHECK_EQ(q({"MULTI"}), std::string("OK"));
  CHECK(q({"SAVE"}).starts_with("-ERR Command not allowed"));
  CHECK(q({"EXEC"}).starts_with("-EXECABORT"));
  CHECK_EQ(q({"MULTI"}), std::string("OK"));
  CHECK_EQ(q({"BGSAVE"}), std::string("QUEUED"));
  CHECK_EQ(q({"EXEC"}), std::string("Background saving started"));
  auto [st, v] = n.api("GET", "/api/v1/cache", n.bootstrap_token());
  CHECK_EQ(st, 200u);
  CHECK(v.as_object().at("snapshot").as_object().at("ok").as_bool());
  auto [ms, m] = n.api("GET", "/metrics", n.bootstrap_token());
  CHECK_EQ(ms, 200u);
  CHECK(std::string_view(m.as_string()).find("rstratix_cache_snapshots_total") != std::string_view::npos);
}

TEST("cache-snapshot/node: SAVE, BGSAVE and LASTSAVE need cache.admin") {
  rtest::TempDir d;
  Store a(d.path / "s", false);
  auto with_caps = [&](std::vector<std::string> caps) {
    auth::Principal p;
    p.name = "x";
    p.perms.capabilities = {caps.begin(), caps.end()};
    return p;
  };
  for (auto* c : {"SAVE", "BGSAVE", "LASTSAVE", "BGREWRITEAOF"}) {
    std::vector<std::string_view> argv{c};
    std::string o;
    RespSession plain(a.c, {}, false, auth::Principal::allow_all("t"));
    (void)plain;
    RespSession::Hooks h;
    h.authenticate = [&](const std::string&, const std::string& pw, std::string&) -> std::optional<auth::Principal> {
      return with_caps(pw == "admin" ? std::vector<std::string>{"cache.admin"} : std::vector<std::string>{"cache.read", "cache.write"});
    };
    RespSession s(a.c, h, true, {});
    s.execute(argv, o);
    CHECK(o.starts_with("-NOAUTH"));
    std::vector<std::string_view> auth{"AUTH", "app"};
    s.execute(auth, o);
    o.clear();
    s.execute(argv, o);
    CHECK(o.starts_with("-NOPERM"));
    auth[1] = "admin";
    s.execute(auth, o);
    o.clear();
    s.execute(argv, o);
    CHECK(!o.starts_with("-NOPERM"));
    CHECK(rtest::eventually([&] { return !a.s.info().saving; }));
  }
  CHECK_EQ(a.s.info().saves, 2u);
}

TEST("cache-snapshot/node: a clean restart brings back every key that has not expired") {
  for (auto* mode : {"single", "multi", "auto"}) {
    TestNode n([&](Config& c) {
      c.cache_threading = mode;
      c.cache_snapshot_on_shutdown = true;
    });
    Contents before;
    {
      Redis r(n.rt->tcp_port());
      CHECK(r.ready());
      fill(n.rt->broker().cache());
      CHECK_EQ(r({"SET", "gone soon", "1", "PX", "300"}), std::string("OK"));
      CHECK_EQ(r({"RPUSH", "from a client", "a", "b"}), std::string("2"));
      before = contents(n.rt->broker().cache());
      before.erase("gone soon");
    }
    n.rt->stop();
    CHECK(fs::exists(n.dir.path / "cache" / "snapshot.rsc"));
    n.rt.reset();
    std::this_thread::sleep_for(350ms);
    n.rt = std::make_unique<node::Runtime>(n.cfg);
    n.rt->start();
    CHECK(!n.rt->unclean_previous_shutdown());
    Redis r(n.rt->tcp_port());
    CHECK(r.ready());
    same(before, contents(n.rt->broker().cache()));
    CHECK_EQ(r({"LRANGE", "from a client", "0", "-1"}), std::string("a,b"));
    CHECK_EQ(r.info("rdb_last_load_keys_loaded"), std::to_string(before.size()));
    auto written = fs::last_write_time(n.dir.path / "cache" / "snapshot.rsc");
    n.rt->stop();  // nothing changed: nothing to write
    CHECK(fs::last_write_time(n.dir.path / "cache" / "snapshot.rsc") == written);
    n.rt.reset();
    auto cfg = n.cfg;
    cfg.cache_snapshot_load = false;
    n.rt = std::make_unique<node::Runtime>(cfg);
    n.rt->start();
    CHECK_EQ(Redis(n.rt->tcp_port())({"DBSIZE"}), std::string("0"));
  }
}

TEST("cache-snapshot/node: the timer writes one when something changed; settings at runtime") {
  TestNode n;
  Redis r(n.rt->tcp_port());
  auto file = n.dir.path / "cache" / "snapshot.rsc";
  CHECK_EQ(r({"SET", "a", "1"}), std::string("OK"));
  std::this_thread::sleep_for(1200ms);
  CHECK(!fs::exists(file));
  CHECK(n.rt->set_config("cache_snapshot_interval_s", "1", "test").has_value());
  CHECK_EQ(r({"CONFIG", "GET", "save"}), std::string("save,1 1"));
  CHECK(rtest::eventually([&] { return r.info("rdb_saves") == "1"; }));
  std::this_thread::sleep_for(2500ms);
  CHECK_EQ(r.info("rdb_saves"), std::string("1"));  // nothing changed
  CHECK_EQ(r({"EXPIRE", "a", "1000"}), std::string("1"));  // an expiry is a change too
  CHECK(rtest::eventually([&] { return r.info("rdb_saves") == "2"; }));
  CHECK(n.rt->set_config("cache_snapshot_interval_s", "0", "test").has_value());
  CHECK_EQ(r({"SET", "a", "2"}), std::string("OK"));
  std::this_thread::sleep_for(1500ms);
  CHECK_EQ(r.info("rdb_saves"), std::string("2"));
  CHECK(n.rt->set_config("cache_snapshot_on_shutdown", "true", "test").has_value());
  n.rt->stop();
  n.rt.reset();
  n.rt = std::make_unique<node::Runtime>(n.cfg);
  n.rt->start();
  Redis q(n.rt->tcp_port());
  CHECK(q.ready());
  CHECK_EQ(q({"GET", "a"}), std::string("2"));
}

TEST("cache-snapshot/node: a damaged file does not keep the node from starting") {
  TestNode n;
  auto file = n.dir.path / "cache" / "snapshot.rsc";
  {
    Redis r(n.rt->tcp_port());
    CHECK_EQ(r({"SET", "a", "1"}), std::string("OK"));
    CHECK_EQ(r({"SAVE"}), std::string("OK"));
  }
  n.rt->stop();
  n.rt.reset();
  auto bad = read_file(file);
  bad[bad.size() / 2] ^= 4;
  write_file(file, bad);
  n.rt = std::make_unique<node::Runtime>(n.cfg);
  n.rt->start();
  Redis r(n.rt->tcp_port());
  CHECK(r.ready());
  CHECK_EQ(r({"DBSIZE"}), std::string("0"));
  CHECK(!fs::exists(file));
  auto [st, v] = n.api("GET", "/api/v1/cache", n.bootstrap_token());
  CHECK_EQ(st, 200u);
  CHECK(std::string_view(v.at("snapshot").at("load_error").as_string()).find(rtest::key_file().empty() ? "checksum" : "damaged") != std::string_view::npos);
  rstratix::log::flush();
  CHECK(slurp_dir(n.dir.path / "logs").find("the cache snapshot is damaged") != std::string::npos);
}

TEST("cache-snapshot/backups leave the snapshot out, of a stopped and of a running node") {
  rtest::TempDir to;
  TestNode n([&](Config& c) { c.backup_dir = to.str(); });
  {
    Redis r(n.rt->tcp_port());
    CHECK_EQ(r({"SET", "a", "1"}), std::string("OK"));
    CHECK_EQ(r({"SAVE"}), std::string("OK"));
  }
  node::OnlineBackup b(n.rt->broker(), nullptr);
  CHECK(b.start("online", "test").has_value());
  CHECK(rtest::eventually([&] { auto s = b.status(); return s.contains("state") && s.at("state") == "done"; }, 30s));
  b.stop();
  n.rt->stop();
  n.rt.reset();
  REQUIRE_OK(ops::create_backup(n.dir.path, to.path / "offline"));
  for (auto* name : {"online", "offline"}) {
    CHECK(fs::exists(to.path / name / "data" / "meta"));
    CHECK(!fs::exists(to.path / name / "data" / "cache"));
  }
}

// ---------------------------------------------------------------- SIGKILL
namespace {
struct Daemon {
  pid_t pid = -1;
  std::uint16_t port;
  Daemon(const fs::path& dir, std::uint16_t p, const std::string& mode) : port(p) {
    auto exe = (fs::path(RSTRATIX_CLI_PATH).parent_path() / "rstratixd").string();
    std::vector<std::string> a = {exe, "--data_dir=" + dir.string(), "--tcp_host=127.0.0.1", "--tcp_port=" + std::to_string(p), "--http_enabled=false",
                                  "--auth_required=false", "--log_stderr=false", "--cache_threading=" + mode, "--cache_snapshot_max_mb_per_s=12"};
    std::vector<char*> argv;
    for (auto& x : a) argv.push_back(x.data());
    argv.push_back(nullptr);
    pid = ::fork();
    if (pid == 0) {
      ::execv(exe.c_str(), argv.data());
      ::_exit(127);
    }
  }
  void kill(int sig = SIGKILL) {
    if (pid <= 0) return;
    ::kill(pid, sig);
    ::waitpid(std::exchange(pid, -1), nullptr, 0);
  }
  ~Daemon() { kill(); }
  std::unique_ptr<Redis> client() {
    for (int i = 0; i < 2000; ++i) {
      auto r = std::make_unique<Redis>(port);
      if (r->fd >= 0) {
        CHECK(r->ready());
        return r;
      }
      std::this_thread::sleep_for(10ms);
    }
    throw rtest::Failure("rstratixd does not answer");
  }
};
std::uint16_t free_port() {
  int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  sockaddr_in a{};
  a.sin_family = AF_INET;
  a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  ::bind(fd, reinterpret_cast<sockaddr*>(&a), sizeof a);
  socklen_t n = sizeof a;
  ::getsockname(fd, reinterpret_cast<sockaddr*>(&a), &n);
  ::close(fd);
  return ntohs(a.sin_port);
}
}  // namespace

TEST("cache-snapshot/SIGKILL during a snapshot: the last complete one is loaded") {
  for (auto* mode : {"single", "multi"}) {
    rtest::TempDir d;
    auto port = free_port();
    constexpr int kKeys = 3000;
    auto set_all = [&](Redis& r, int gen) {
      for (int i = 0; i < kKeys; ++i) r.send({"SET", "k" + std::to_string(i), std::to_string(gen) + std::string(2000, 'v')});
      for (int i = 0; i < kKeys; ++i) CHECK_EQ(r.reply(), std::string("OK"));
    };
    int gen = 1, cut_short = 0;
    {
      Daemon n(d.path, port, mode);
      auto r = n.client();
      set_all(*r, gen);
      CHECK_EQ((*r)({"SAVE"}), std::string("OK"));
      n.kill();
    }
    for (int wait : {0, 20, 120, 250, 400, 5000}) {  // about half a second is needed at 12 MB/s
      Daemon n(d.path, port, mode);
      auto r = n.client();
      CHECK_EQ((*r)({"DBSIZE"}), std::to_string(kKeys));
      for (int i = 0; i < kKeys; ++i) r->send({"GETRANGE", "k" + std::to_string(i), "0", std::to_string(std::to_string(gen).size() - 1)});
      for (int i = 0; i < kKeys; ++i) CHECK_EQ(r->reply(), std::to_string(gen));
      set_all(*r, gen + 1);
      CHECK_EQ((*r)({"BGSAVE"}), std::string("Background saving started"));
      auto end = std::chrono::steady_clock::now() + std::chrono::milliseconds(wait);
      bool done = false;
      while (!(done = r->info("rdb_saves") == "1") && std::chrono::steady_clock::now() < end) std::this_thread::sleep_for(2ms);
      n.kill();
      if (!done) CHECK(!fs::exists(d.path / "cache" / "snapshot.rsc.refused"));
      bool tmp = fs::exists(d.path / "cache" / "snapshot.rsc.tmp");
      cut_short += tmp;
      if (done) ++gen;
      else if (!tmp) {  // killed before it began, or just after the end: ask the file
        Store s(d.path / "cache" / "snapshot.rsc", false);
        s.load();
        std::string v;
        CHECK(s.c.get("k0", [&](std::string_view x) { v = x; }));
        if (v.starts_with(std::to_string(gen + 1))) ++gen;
      }
    }
    CHECK(cut_short >= 2);
    CHECK(gen >= 2);
    Daemon n(d.path, port, mode);  // and the one that was completed
    auto r = n.client();
    CHECK((*r)({"GET", "k7"}).starts_with(std::to_string(gen) + "v"));
  }
}
