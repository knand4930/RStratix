// Cache front ends: the RESP parser, RESP on the broker port next to the binary protocol,
// authentication and capabilities, and the HTTP cache API.
#include <boost/json.hpp>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <map>
#include <random>
#include <set>
#include <thread>

#include "fixture.hpp"
#include "node_fixture.hpp"
#include "rstratix/cache/resp.hpp"

using namespace rstratix;
using namespace std::chrono_literals;
namespace json = boost::json;

namespace {

// A decoded RESP reply.
struct Reply {
  char type = 0;  // + - : $ * _ (null), or RESP3 types
  std::string str;
  std::int64_t num = 0;
  std::vector<Reply> elems;
  bool is_null() const { return type == '_' || ((type == '$' || type == '*') && num < 0); }
};

// Synchronous RESP client over a raw socket.
struct RespConn {
  asio::io_context io;
  asio::ip::tcp::socket s{io};
  std::string buf;
  explicit RespConn(std::uint16_t port) {
    s.connect({asio::ip::make_address("127.0.0.1"), port});
    s.set_option(asio::ip::tcp::no_delay(true));
  }
  static std::string encode(std::initializer_list<std::string_view> args) {
    std::string o = "*" + std::to_string(args.size()) + "\r\n";
    for (auto a : args) {
      o += "$" + std::to_string(a.size()) + "\r\n";
      o.append(a);
      o += "\r\n";
    }
    return o;
  }
  void send_raw(std::string_view b) { asio::write(s, asio::buffer(b)); }
  void send(std::initializer_list<std::string_view> args) { send_raw(encode(args)); }
  void fill() {
    char tmp[65536];
    auto n = s.read_some(asio::buffer(tmp));
    buf.append(tmp, n);
  }
  std::string line() {
    for (;;) {
      auto p = buf.find("\r\n");
      if (p != std::string::npos) {
        auto l = buf.substr(0, p);
        buf.erase(0, p + 2);
        return l;
      }
      fill();
    }
  }
  Reply read() {
    auto l = line();
    Reply r;
    r.type = l.at(0);
    auto rest = l.substr(1);
    switch (r.type) {
      case '+':
      case '-':
        r.str = rest;
        break;
      case ':':
        r.num = std::stoll(rest);
        break;
      case '_':
        break;
      case '$':
      case '=': {
        r.num = std::stoll(rest);
        if (r.num < 0) break;
        auto n = static_cast<std::size_t>(r.num);
        while (buf.size() < n + 2) fill();
        r.str = buf.substr(0, n);
        buf.erase(0, n + 2);
        break;
      }
      case '*':
      case '%':
      case '~':
      case '>': {
        r.num = std::stoll(rest);
        auto n = r.num < 0 ? 0 : static_cast<std::size_t>(r.num) * (r.type == '%' ? 2 : 1);
        for (std::size_t i = 0; i < n; ++i) r.elems.push_back(read());
        break;
      }
      default:
        r.str = rest;
    }
    return r;
  }
  Reply cmd(std::initializer_list<std::string_view> args) {
    send(args);
    return read();
  }
  bool closed_by_peer(std::chrono::milliseconds timeout = 3s) {
    s.non_blocking(true);
    auto end = std::chrono::steady_clock::now() + timeout;
    char tmp[65536];
    while (std::chrono::steady_clock::now() < end) {
      boost::system::error_code ec;
      s.read_some(asio::buffer(tmp), ec);
      if (ec == asio::error::eof || ec == asio::error::connection_reset) return true;
      if (ec && ec != asio::error::would_block) return true;
      std::this_thread::sleep_for(5ms);
    }
    return false;
  }
};

std::string tok_of(const json::value& v) { return std::string(v.as_object().at("token").as_string()); }

}  // namespace

TEST("cache-resp/parser: multi-bulk, inline with quotes, incomplete input, errors, limits") {
  std::vector<std::string_view> argv;
  std::size_t used = 0;
  std::string err;
  cache::ParseLimits lim;
  std::string in = "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nhe\r\nl\r\n*1\r\n$4\r\nPING\r\n";
  CHECK(cache::parse_command(in, argv, used, err, lim) == cache::Parse::ok);
  CHECK_EQ(argv.size(), 3u);
  CHECK_EQ(std::string(argv[2]), std::string("he\r\nl"));  // binary-safe
  auto rest = std::string_view(in).substr(used);
  CHECK(cache::parse_command(rest, argv, used, err, lim) == cache::Parse::ok);
  CHECK_EQ(std::string(argv[0]), std::string("PING"));
  // every proper prefix is incomplete, never an error
  std::string one = "*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n";
  for (std::size_t i = 0; i < one.size(); ++i)
    CHECK(cache::parse_command(std::string_view(one).substr(0, i), argv, used, err, lim) == cache::Parse::incomplete);
  // inline commands, with quotes and escapes
  CHECK(cache::parse_command("set k \"a b\\n\" 'c d'\r\n", argv, used, err, lim) == cache::Parse::ok);
  CHECK_EQ(argv.size(), 4u);
  CHECK_EQ(std::string(argv[2]), std::string("a b\n"));
  CHECK_EQ(std::string(argv[3]), std::string("c d"));
  CHECK(cache::parse_command("PING\n", argv, used, err, lim) == cache::Parse::ok);
  CHECK_EQ(used, 5u);
  // malformed
  CHECK(cache::parse_command("*x\r\n", argv, used, err, lim) == cache::Parse::error);
  CHECK(cache::parse_command("*1\r\n:5\r\n", argv, used, err, lim) == cache::Parse::error);
  CHECK(cache::parse_command("*1\r\n$3\r\nabcX\r\n", argv, used, err, lim) == cache::Parse::error);
  // before AUTH: small limits
  CHECK(cache::parse_command("*1\r\n$100000\r\n", argv, used, err, cache::kPreAuthLimits) == cache::Parse::error);
  CHECK(cache::parse_command("*100\r\n", argv, used, err, cache::kPreAuthLimits) == cache::Parse::error);
  CHECK(cache::parse_command("*1\r\n$100000\r\n", argv, used, err, lim) == cache::Parse::incomplete);
}

TEST("cache-resp/RESP and the binary protocol share the broker port") {
  TestServer srv;
  RespConn r(srv.tcp_port());
  CHECK_EQ(r.cmd({"PING"}).str, std::string("PONG"));
  CHECK_EQ(r.cmd({"SET", "greeting", "hello"}).str, std::string("OK"));
  CHECK_EQ(r.cmd({"GET", "greeting"}).str, std::string("hello"));
  CHECK(r.cmd({"GET", "missing"}).is_null());
  CHECK_EQ(r.cmd({"INCRBY", "n", "41"}).num, 41);
  CHECK_EQ(r.cmd({"INCR", "n"}).num, 42);
  CHECK_EQ(r.cmd({"GET", "n"}).str, std::string("42"));
  CHECK(r.cmd({"INCR", "greeting"}).type == '-');
  CHECK_EQ(r.cmd({"SET", "t", "v", "PX", "60000"}).str, std::string("OK"));
  auto ttl = r.cmd({"PTTL", "t"}).num;
  CHECK(ttl > 50000 && ttl <= 60000);
  CHECK_EQ(r.cmd({"DEL", "t", "nope"}).num, 1);
  CHECK(r.cmd({"NOSUCHCOMMAND"}).str.starts_with("ERR unknown command"));
  // inline command (telnet style)
  r.send_raw("EXISTS greeting\r\n");
  CHECK_EQ(r.read().num, 1);
  // RESP3
  auto hello = r.cmd({"HELLO", "3"});
  CHECK(hello.type == '%');
  CHECK(r.cmd({"GET", "missing"}).type == '_');

  // the binary protocol on the same port is unaffected
  auto c = srv.client();
  StreamConfig sc;
  sc.name = "events";
  CHECK(srv.broker->create_stream(sc).has_value());
  Message m;
  m.subject = "events";
  m.payload = "x";
  CHECK(c->publish_stream("events", m).has_value());
  CHECK_EQ(srv.broker->cache().dbsize(), 2u);
  CHECK(srv.broker->cache().get("greeting", [](std::string_view) {}));
}

TEST("cache-resp/pipelining, large values, slow readers and QUIT") {
  TestServer srv;
  RespConn r(srv.tcp_port());
  // 1000 pipelined commands in one write, answered in order
  std::string batch;
  for (int i = 0; i < 1000; ++i) batch += RespConn::encode({"INCR", "ctr"});
  r.send_raw(batch);
  for (int i = 1; i <= 1000; ++i) CHECK_EQ(r.read().num, i);
  // a 5 MB value, sent in pieces
  std::string big(5u << 20, 'z');
  for (std::size_t i = 0; i < big.size(); i += 4099) big[i] = static_cast<char>('a' + i % 26);
  auto enc = RespConn::encode({"SET", "big", big});
  for (std::size_t off = 0; off < enc.size(); off += 700000) r.send_raw(std::string_view(enc).substr(off, 700000));
  CHECK_EQ(r.read().str, std::string("OK"));
  CHECK(r.cmd({"GET", "big"}).str == big);
  CHECK_EQ(r.cmd({"STRLEN", "big"}).num, static_cast<std::int64_t>(big.size()));
  // 60 pipelined 5 MB reads (300 MB of replies) while the client reads late: the server
  // pauses reading instead of buffering everything, and every reply arrives intact
  std::string gets;
  for (int i = 0; i < 60; ++i) gets += RespConn::encode({"GET", "big"});
  std::thread writer([&] { asio::write(r.s, asio::buffer(gets)); });
  std::this_thread::sleep_for(300ms);
  for (int i = 0; i < 60; ++i) {
    auto x = r.read();
    CHECK(x.str.size() == big.size() && x.str == big);
  }
  writer.join();
  CHECK_EQ(r.cmd({"PING", "still here"}).str, std::string("still here"));
  CHECK_EQ(r.cmd({"QUIT"}).str, std::string("OK"));
  CHECK(r.closed_by_peer());
  // a protocol error closes the connection after the error reply
  RespConn bad(srv.tcp_port());
  bad.send_raw("*1\r\n$x\r\n");
  CHECK(bad.read().type == '-');
  CHECK(bad.closed_by_peer());
}

// The reader waits without asking the kernel again, so it must notice by itself when data and a
// hang-up arrive together, and data that arrives between its last read and the wait.
TEST("cache-resp/a client that sends and hangs up at once is answered and closed") {
  TestNode n;
  for (int i = 0; i < 300; ++i) {
    RespConn c(n.rt->tcp_port());
    if (i % 2) {  // the connection is on its cache loop already
      c.send({"PING"});
      CHECK_EQ(c.read().str, "PONG");
    }
    c.send({"PING"});
    c.s.shutdown(asio::ip::tcp::socket::shutdown_send);
    CHECK_EQ(c.read().str, "PONG");
    char b;
    boost::system::error_code ec;
    timeval tv{5, 0};
    ::setsockopt(c.s.native_handle(), SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
    auto got = ::recv(c.s.native_handle(), &b, 1, 0);
    CHECK_EQ(got, 0);  // closed by the server, not timed out
    if (got != 0) break;
  }
  // Pieces of requests at every moment: none may be left unread.
  RespConn c(n.rt->tcp_port());
  auto req = RespConn::encode({"PING"});
  for (int i = 0; i < 3000; ++i) {
    auto cut = static_cast<std::size_t>(i) % (req.size() - 1) + 1;
    c.send_raw(std::string_view(req).substr(0, cut));
    if (i % 3 == 0) std::this_thread::sleep_for(std::chrono::microseconds(i % 50));
    c.send_raw(std::string_view(req).substr(cut));
    if (c.read().str != "PONG") {
      CHECK(false);
      break;
    }
  }
}

TEST("cache-resp/transactions (MULTI, EXEC, DISCARD, WATCH) and blocking pops") {
  TestServer srv;
  RespConn a(srv.tcp_port()), b(srv.tcp_port());
  // MULTI queues, EXEC runs everything in order
  CHECK_EQ(a.cmd({"MULTI"}).str, std::string("OK"));
  CHECK_EQ(a.cmd({"SET", "t", "1"}).str, std::string("QUEUED"));
  CHECK_EQ(a.cmd({"INCR", "t"}).str, std::string("QUEUED"));
  auto ex = a.cmd({"EXEC"});
  CHECK(ex.type == '*' && ex.elems.size() == 2 && ex.elems[1].num == 2);
  // DISCARD drops the queue
  a.cmd({"MULTI"});
  a.cmd({"SET", "t", "99"});
  CHECK_EQ(a.cmd({"DISCARD"}).str, std::string("OK"));
  CHECK_EQ(a.cmd({"GET", "t"}).str, std::string("2"));
  // an error before EXEC aborts the transaction
  a.cmd({"MULTI"});
  CHECK(a.cmd({"SET", "t"}).type == '-');
  a.cmd({"SET", "t", "5"});
  CHECK(a.cmd({"EXEC"}).str.starts_with("EXECABORT"));
  CHECK_EQ(a.cmd({"GET", "t"}).str, std::string("2"));
  CHECK(a.cmd({"EXEC"}).type == '-');  // EXEC without MULTI
  // WATCH: another client's write aborts EXEC (null reply), an untouched key lets it run
  a.cmd({"WATCH", "t"});
  b.cmd({"SET", "t", "7"});
  a.cmd({"MULTI"});
  a.cmd({"SET", "t", "8"});
  CHECK(a.cmd({"EXEC"}).is_null());
  CHECK_EQ(a.cmd({"GET", "t"}).str, std::string("7"));
  a.cmd({"WATCH", "t"});
  a.cmd({"MULTI"});
  a.cmd({"SET", "t", "8"});
  CHECK(a.cmd({"EXEC"}).elems.size() == 1);
  CHECK_EQ(a.cmd({"GET", "t"}).str, std::string("8"));

  // BLPOP with data returns at once; on an empty key it times out with a null array
  b.cmd({"RPUSH", "q", "x"});
  auto r = a.cmd({"BLPOP", "q", "1"});
  CHECK(r.elems.size() == 2 && r.elems[0].str == "q" && r.elems[1].str == "x");
  auto t0 = std::chrono::steady_clock::now();
  CHECK(a.cmd({"BLPOP", "q", "0.2"}).is_null());
  CHECK(std::chrono::steady_clock::now() - t0 >= 180ms);
  // a push from another client wakes the waiter; pipelined commands behind it wait their turn
  a.send_raw(RespConn::encode({"BRPOP", "none", "q", "5"}) + RespConn::encode({"PING"}));
  std::this_thread::sleep_for(100ms);
  CHECK_EQ(b.cmd({"LPUSH", "q", "y"}).num, 1);
  r = a.read();
  CHECK(r.elems.size() == 2 && r.elems[1].str == "y");
  CHECK_EQ(a.read().str, std::string("PONG"));
  CHECK_EQ(b.cmd({"LLEN", "q"}).num, 0);
  // BLMOVE and BZPOPMIN
  a.send({"BLMOVE", "src", "dst", "LEFT", "RIGHT", "5"});
  std::this_thread::sleep_for(50ms);
  b.cmd({"RPUSH", "src", "v"});
  CHECK_EQ(a.read().str, std::string("v"));
  CHECK_EQ(b.cmd({"LINDEX", "dst", "0"}).str, std::string("v"));
  a.send({"BZPOPMIN", "z", "5"});
  std::this_thread::sleep_for(50ms);
  b.cmd({"ZADD", "z", "3", "m"});
  r = a.read();
  CHECK(r.elems.size() == 3 && r.elems[1].str == "m");
  // a client that hangs up while blocked leaves later pushes alone
  {
    RespConn c(srv.tcp_port());
    c.send({"BLPOP", "q2", "0"});
    std::this_thread::sleep_for(50ms);
  }
  std::this_thread::sleep_for(150ms);
  b.cmd({"RPUSH", "q2", "keep"});
  CHECK_EQ(b.cmd({"LLEN", "q2"}).num, 1);
  // blocking commands never block inside a transaction
  a.cmd({"MULTI"});
  a.cmd({"BLPOP", "empty", "0"});
  ex = a.cmd({"EXEC"});
  CHECK(ex.elems.size() == 1 && ex.elems[0].is_null());
  // bad timeouts
  CHECK(a.cmd({"BLPOP", "q", "-1"}).type == '-');
  CHECK(a.cmd({"BLPOP", "q", "abc"}).type == '-');
  // unsupported commands say so
  CHECK(a.cmd({"EVAL", "return 1", "0"}).str.find("not supported") != std::string::npos);
}

TEST("cache-resp/EXEC is atomic: no lost WATCH updates, no half-applied transaction seen") {
  TestServer srv;
  // optimistic increments from 4 clients: every successful EXEC counts exactly once
  constexpr int kClients = 4, kEach = 150;
  std::atomic<int> retries{0};
  std::vector<std::thread> ts;
  for (int c = 0; c < kClients; ++c)
    ts.emplace_back([&] {
      RespConn r(srv.tcp_port());
      for (int i = 0; i < kEach;) {
        r.cmd({"WATCH", "ctr"});
        auto v = r.cmd({"GET", "ctr"});
        auto next = std::to_string((v.is_null() ? 0 : std::stoll(v.str)) + 1);
        r.cmd({"MULTI"});
        r.cmd({"SET", "ctr", next});
        if (r.cmd({"EXEC"}).is_null()) ++retries;
        else ++i;
      }
    });
  // meanwhile a transaction moves 1 between two keys 300 times; a reader must always see
  // a + b == 100
  RespConn init(srv.tcp_port());
  init.cmd({"MSET", "a", "100", "b", "0"});
  std::atomic<bool> stop{false};
  std::atomic<int> torn{0}, reads{0};
  std::thread reader([&] {
    RespConn r(srv.tcp_port());
    while (!stop) {
      auto m = r.cmd({"MGET", "a", "b"});
      if (std::stoll(m.elems[0].str) + std::stoll(m.elems[1].str) != 100) ++torn;
      ++reads;
    }
  });
  {
    RespConn w(srv.tcp_port());
    for (int i = 0; i < 300; ++i) {
      bool back = (i / 50) % 2;
      w.cmd({"MULTI"});
      w.cmd({back ? "INCR" : "DECR", "a"});
      w.cmd({"PING"});
      w.cmd({back ? "DECR" : "INCR", "b"});
      CHECK(w.cmd({"EXEC"}).elems.size() == 3);
    }
  }
  for (auto& t : ts) t.join();
  stop = true;
  reader.join();
  CHECK_EQ(init.cmd({"GET", "ctr"}).str, std::to_string(kClients * kEach));
  CHECK_EQ(torn.load(), 0);
  CHECK(reads.load() > 0);
  // a whole-keyspace command inside a transaction (locks every shard) still works
  init.cmd({"MULTI"});
  init.cmd({"SET", "x", "1"});
  init.cmd({"DBSIZE"});
  init.cmd({"INFO", "keyspace"});
  auto ex = init.cmd({"EXEC"});
  CHECK(ex.elems.size() == 3 && ex.elems[1].num >= 4);
}

TEST("cache-resp/cache_enabled = false answers RESP with an error and closes") {
  TestServer srv([](Config& c) { c.cache_enabled = false; });
  RespConn r(srv.tcp_port());
  auto x = r.cmd({"PING"});
  CHECK(x.type == '-');
  CHECK(x.str.find("disabled") != std::string::npos);
  CHECK(r.closed_by_peer());
  auto c = srv.client();  // binary clients still connect
  CHECK(srv.broker->create_stream([] { StreamConfig sc; sc.name = "s"; return sc; }()).has_value());
  Message m;
  m.subject = "s";
  m.payload = "x";
  CHECK(c->publish_stream("s", m).has_value());
}

TEST("cache-resp/authentication: NOAUTH, AUTH tokens, capabilities and roles") {
  TestNode n([](Config& c) { c.auth_required = true; });
  auto boot = n.bootstrap_token();
  auto cc = tok_of(n.api("POST", "/api/v1/tokens", boot, {{"name", "app"}, {"roles", {"cache_client"}}}).second);
  auto ro = tok_of(n.api("POST", "/api/v1/tokens", boot, {{"name", "viewer"}, {"roles", {"read_only"}}}).second);

  RespConn r(n.rt->tcp_port());
  CHECK(r.cmd({"GET", "k"}).str.starts_with("NOAUTH"));
  CHECK(r.cmd({"AUTH", "wrong-token"}).str.starts_with("WRONGPASS"));
  CHECK_EQ(r.cmd({"AUTH", cc}).str, std::string("OK"));
  CHECK_EQ(r.cmd({"SET", "k", "v"}).str, std::string("OK"));
  CHECK_EQ(r.cmd({"GET", "k"}).str, std::string("v"));
  CHECK(r.cmd({"FLUSHALL"}).str.starts_with("NOPERM"));  // cache.admin needed
  CHECK(r.cmd({"CONFIG", "SET", "maxmemory", "1mb"}).str.starts_with("NOPERM"));

  RespConn v(n.rt->tcp_port());
  CHECK_EQ(v.cmd({"AUTH", ro}).str, std::string("OK"));
  CHECK(v.cmd({"GET", "k"}).str.starts_with("NOPERM"));  // read_only has no cache capability

  RespConn a(n.rt->tcp_port());
  auto h = a.cmd({"HELLO", "3", "AUTH", "default", boot});
  CHECK(h.type == '%');
  CHECK_EQ(a.cmd({"CONFIG", "SET", "maxmemory", "64mb"}).str, std::string("OK"));
  CHECK_EQ(n.rt->broker().config().cache_max_memory, 64ull << 20);
  CHECK_EQ(a.cmd({"FLUSHALL"}).str, std::string("OK"));
  CHECK_EQ(a.cmd({"DBSIZE"}).num, 0);

  // a tenant-confined token only reaches "<tenant>." keys, also through numkeys commands
  CHECK(n.rt->broker().tenants().create("acme", {}).has_value());
  auto ten = tok_of(n.api("POST", "/api/v1/tokens", boot, {{"name", "acme-cache"}, {"roles", {"cache_client"}}, {"tenant", "acme"}}).second);
  RespConn t(n.rt->tcp_port());
  CHECK_EQ(t.cmd({"AUTH", ten}).str, std::string("OK"));
  a.cmd({"SADD", "other.s", "x"});
  a.cmd({"ZADD", "other.z", "1", "x"});
  CHECK_EQ(t.cmd({"SADD", "acme.s", "x"}).num, 1);
  CHECK_EQ(t.cmd({"SINTERCARD", "1", "acme.s"}).num, 1);
  CHECK(t.cmd({"SINTERCARD", "2", "acme.s", "other.s"}).str.starts_with("NOPERM"));
  CHECK(t.cmd({"ZUNIONSTORE", "acme.d", "1", "other.z"}).str.starts_with("NOPERM"));
  CHECK(t.cmd({"ZUNIONSTORE", "other.d", "1", "acme.s"}).str.starts_with("NOPERM"));
  CHECK(t.cmd({"LMPOP", "1", "other.l", "LEFT"}).str.starts_with("NOPERM"));
  CHECK(t.cmd({"MGET", "acme.k", "other.k"}).str.starts_with("NOPERM"));
}

TEST("cache-resp/sorted-set algebra, lex ranges, multi-key pops and bitmaps") {
  TestServer srv;
  RespConn r(srv.tcp_port()), b(srv.tcp_port());
  r.cmd({"ZADD", "z1", "1", "a", "2", "b", "3", "c"});
  r.cmd({"ZADD", "z2", "10", "b", "20", "c", "30", "d"});
  r.cmd({"SADD", "s", "c", "d"});
  auto u = r.cmd({"ZUNION", "3", "z1", "z2", "s", "WEIGHTS", "1", "2", "100", "WITHSCORES"});
  CHECK(u.elems.size() == 8 && u.elems[0].str == "a" && u.elems[6].str == "d" && u.elems[7].str == "160");
  CHECK_EQ(r.cmd({"ZINTERSTORE", "dst", "2", "z1", "z2", "AGGREGATE", "MAX"}).num, 2);
  CHECK_EQ(r.cmd({"ZSCORE", "dst", "c"}).str, std::string("20"));
  CHECK_EQ(r.cmd({"ZDIFFSTORE", "dst", "2", "z1", "z2"}).num, 1);  // replaces dst
  CHECK_EQ(r.cmd({"ZCARD", "dst"}).num, 1);
  CHECK_EQ(r.cmd({"ZINTERCARD", "2", "z1", "s"}).num, 1);
  CHECK(r.cmd({"ZUNION", "2", "z1", "k-str"}).type == '*');  // a missing key is empty
  r.cmd({"SET", "k-str", "x"});
  CHECK(r.cmd({"ZUNION", "2", "z1", "k-str"}).str.starts_with("WRONGTYPE"));
  // lexicographic ranges
  r.cmd({"ZADD", "lex", "0", "a", "0", "b", "0", "c", "0", "d"});
  auto lx = r.cmd({"ZRANGEBYLEX", "lex", "(a", "[c"});
  CHECK(lx.elems.size() == 2 && lx.elems[0].str == "b");
  CHECK_EQ(r.cmd({"ZLEXCOUNT", "lex", "-", "+"}).num, 4);
  CHECK(r.cmd({"ZRANGE", "lex", "+", "-", "BYLEX", "REV", "LIMIT", "0", "1"}).elems.at(0).str == "d");
  CHECK_EQ(r.cmd({"ZRANGESTORE", "lx2", "lex", "[b", "+", "BYLEX"}).num, 3);
  CHECK_EQ(r.cmd({"ZREMRANGEBYLEX", "lex", "-", "[b"}).num, 2);
  CHECK(r.cmd({"ZRANGEBYLEX", "lex", "a", "+"}).type == '-');
  // LMPOP / ZMPOP and their blocking forms
  r.cmd({"RPUSH", "l", "1", "2", "3"});
  auto lm = r.cmd({"LMPOP", "2", "none", "l", "RIGHT", "COUNT", "2"});
  CHECK(lm.elems.size() == 2 && lm.elems[0].str == "l" && lm.elems[1].elems.size() == 2 && lm.elems[1].elems[0].str == "3");
  CHECK(r.cmd({"LMPOP", "1", "none", "LEFT"}).is_null());
  auto zm = r.cmd({"ZMPOP", "1", "z1", "MAX"});
  CHECK(zm.elems.size() == 2 && zm.elems[1].elems.at(0).elems.at(0).str == "c");
  r.send({"BLMPOP", "5", "2", "q1", "q2", "LEFT"});
  std::this_thread::sleep_for(50ms);
  b.cmd({"RPUSH", "q2", "job"});
  auto bm = r.read();
  CHECK(bm.elems.size() == 2 && bm.elems[0].str == "q2" && bm.elems[1].elems.at(0).str == "job");
  CHECK(r.cmd({"BZMPOP", "0.05", "1", "zq", "MIN"}).is_null());
  // bitmaps
  CHECK_EQ(r.cmd({"SETBIT", "bits", "7", "1"}).num, 0);
  CHECK_EQ(r.cmd({"SETBIT", "bits", "7", "1"}).num, 1);
  r.cmd({"SETBIT", "bits", "20", "1"});
  CHECK_EQ(r.cmd({"GETBIT", "bits", "7"}).num, 1);
  CHECK_EQ(r.cmd({"GETBIT", "bits", "6"}).num, 0);
  CHECK_EQ(r.cmd({"STRLEN", "bits"}).num, 3);
  CHECK_EQ(r.cmd({"BITCOUNT", "bits"}).num, 2);
  CHECK_EQ(r.cmd({"BITCOUNT", "bits", "8", "23", "BIT"}).num, 1);
  CHECK_EQ(r.cmd({"BITPOS", "bits", "1"}).num, 7);
  CHECK_EQ(r.cmd({"BITPOS", "bits", "1", "1"}).num, 20);
  CHECK(r.cmd({"SETBIT", "z2", "1", "1"}).str.starts_with("WRONGTYPE"));
  // SETBIT is atomic: 4 clients setting distinct bits of one key lose none
  std::vector<std::thread> ts;
  for (int c = 0; c < 4; ++c)
    ts.emplace_back([&, c] {
      RespConn w(srv.tcp_port());
      for (int i = c; i < 2000; i += 4) w.cmd({"SETBIT", "many", std::to_string(i), "1"});
    });
  for (auto& t : ts) t.join();
  CHECK_EQ(r.cmd({"BITCOUNT", "many"}).num, 2000);
  // numkeys commands inside a transaction lock their keys too
  r.cmd({"MULTI"});
  r.cmd({"ZUNIONSTORE", "u", "2", "z1", "z2"});
  r.cmd({"ZCARD", "u"});
  auto ex = r.cmd({"EXEC"});
  CHECK(ex.elems.size() == 2 && ex.elems[0].num == ex.elems[1].num && ex.elems[1].num == 4);
}

TEST("cache-resp/HTTP cache API: keys, TTL, scan, stats, flush and capabilities") {
  TestNode n([](Config& c) { c.auth_required = true; });
  auto boot = n.bootstrap_token();
  auto cc = tok_of(n.api("POST", "/api/v1/tokens", boot, {{"name", "app"}, {"roles", {"cache_client"}}}).second);
  auto ro = tok_of(n.api("POST", "/api/v1/tokens", boot, {{"name", "viewer"}, {"roles", {"read_only"}}}).second);

  CHECK_EQ(n.api("GET", "/api/v1/cache").first, 401u);
  CHECK_EQ(n.api("GET", "/api/v1/cache", ro).first, 403u);
  CHECK_EQ(n.api("PUT", "/api/v1/cache/keys/user/42", cc, {{"value", "alice"}, {"ttl_ms", 60000}}).first, 200u);
  auto [s, v] = n.api("GET", "/api/v1/cache/keys/user/42", cc);
  CHECK_EQ(s, 200u);
  CHECK_EQ(std::string(v.as_object().at("value").as_string()), std::string("alice"));
  auto ttl = v.as_object().at("ttl_ms").to_number<std::int64_t>();
  CHECK(ttl > 50000 && ttl <= 60000);
  // nx on an existing key: 409
  CHECK_EQ(n.api("PUT", "/api/v1/cache/keys/user/42", cc, {{"value", "bob"}, {"nx", true}}).first, 409u);
  // the same key is visible over RESP
  RespConn r(n.rt->tcp_port());
  CHECK_EQ(r.cmd({"AUTH", cc}).str, std::string("OK"));
  CHECK_EQ(r.cmd({"GET", "user/42"}).str, std::string("alice"));
  CHECK_EQ(r.cmd({"SET", "bin", std::string("\xff\x00\x01", 3)}).str, std::string("OK"));
  auto [bs, bv] = n.api("GET", "/api/v1/cache/keys/bin", cc);
  CHECK_EQ(bs, 200u);
  CHECK(bv.as_object().contains("value_base64"));
  for (int i = 0; i < 30; ++i) CHECK_EQ(r.cmd({"SET", "scan:" + std::to_string(i), "x"}).str, std::string("OK"));
  std::set<std::string> seen;
  std::string cursor = "0";
  do {
    auto [ks, kv] = n.api("GET", "/api/v1/cache/keys?match=scan:*&count=7&cursor=" + cursor, cc);
    CHECK_EQ(ks, 200u);
    for (auto& k : kv.as_object().at("keys").as_array()) seen.insert(std::string(k.as_string()));
    cursor = std::string(kv.as_object().at("cursor").as_string());
  } while (cursor != "0");
  CHECK_EQ(seen.size(), 30u);
  auto [ss, st] = n.api("GET", "/api/v1/cache", cc);
  CHECK_EQ(ss, 200u);
  CHECK_EQ(st.as_object().at("keys").to_number<std::uint64_t>(), 32u);
  CHECK(st.as_object().at("hits").to_number<std::uint64_t>() >= 2u);
  CHECK_EQ(n.api("DELETE", "/api/v1/cache/keys/user/42", cc).first, 200u);
  CHECK_EQ(n.api("GET", "/api/v1/cache/keys/user/42", cc).first, 404u);
  CHECK_EQ(n.api("POST", "/api/v1/cache/flush", cc).first, 403u);  // cache.admin
  CHECK_EQ(n.api("POST", "/api/v1/cache/flush", boot).first, 200u);
  CHECK_EQ(r.cmd({"DBSIZE"}).num, 0);
}

TEST("cache-resp/cache connections move to their own event loops") {
  TestNode n([](Config& c) {
    c.auth_required = true;
    c.cache_threading = "multi";
    c.cache_io_threads = 3;
  });
  auto* tcp = n.rt->tcp();
  CHECK_EQ(tcp->cache_loop_count(), 0u);  // nothing started until a cache client arrives
  auto boot = n.bootstrap_token();
  auto made = n.api("POST", "/api/v1/tokens", boot, {{"name", "app"}, {"roles", {"cache_client"}}});
  auto app = tok_of(made.second);
  auto app_id = std::string(made.second.as_object().at("id").as_string());
  auto& conns = n.rt->broker().connections();
  auto before = conns.active();

  // several clients, spread over the loops; each keeps its connection entry
  std::vector<std::unique_ptr<RespConn>> cs;
  for (int i = 0; i < 6; ++i) {
    cs.push_back(std::make_unique<RespConn>(n.rt->tcp_port()));
    CHECK_EQ(cs.back()->cmd({"AUTH", app}).str, std::string("OK"));
    CHECK_EQ(cs.back()->cmd({"SET", "k" + std::to_string(i), "v"}).str, std::string("OK"));
  }
  CHECK_EQ(tcp->cache_loop_count(), 3u);
  CHECK_EQ(conns.active(), before + 6);
  CHECK_EQ(tcp->connections(), 6u);
  std::size_t resp_entries = 0;
  for (auto& c : conns.list(false, 0))
    if (c.as_object().contains("client_id") && c.as_object().at("client_id") == "resp") ++resp_entries;
  CHECK_EQ(resp_entries, 6u);

  // a pipeline sent in the same packet as the first command survives the move
  {
    RespConn p(n.rt->tcp_port());
    p.send_raw(RespConn::encode({"AUTH", app}) + RespConn::encode({"SET", "p", "1"}) + RespConn::encode({"INCR", "p"}) +
               RespConn::encode({"GET", "p"}));
    CHECK_EQ(p.read().str, std::string("OK"));
    CHECK_EQ(p.read().str, std::string("OK"));
    CHECK_EQ(p.read().num, 2);
    CHECK_EQ(p.read().str, std::string("2"));
  }
  CHECK(rtest::eventually([&] { return tcp->connections() == 6u; }));

  // a blocking pop on one loop is woken by a push from another
  std::thread waiter([&] {
    auto r = cs[0]->cmd({"BLPOP", "jobs", "5"});
    CHECK(r.type == '*' && r.elems.size() == 2 && r.elems[1].str == "j1");
  });
  std::this_thread::sleep_for(100ms);
  CHECK_EQ(cs[1]->cmd({"RPUSH", "jobs", "j1"}).num, 1);
  waiter.join();

  // the binary protocol on the same port stays on the broker pool and works
  CHECK(n.rt->broker().cache().get("k3", [](std::string_view) {}));

  // revoking the token closes the moved sessions
  CHECK_EQ(n.api("POST", "/api/v1/tokens/" + app_id + "/revoke", boot).first, 200u);
  CHECK(cs[2]->closed_by_peer(5s));
  CHECK(rtest::eventually([&] { return tcp->connections() == 0u; }, 5s));
  CHECK(rtest::eventually([&] { return conns.active() == before; }, 5s));

  // a node stop joins the loops
  n.rt->stop();
  CHECK_EQ(tcp->cache_loop_count(), 0u);
}

TEST("cache-resp/HyperLogLog, geo, BITOP and BITFIELD, SORT and LCS") {
  TestServer srv;
  RespConn r(srv.tcp_port());
  // HyperLogLog
  CHECK_EQ(r.cmd({"PFADD", "h", "a", "b", "c"}).num, 1);
  CHECK_EQ(r.cmd({"PFADD", "h", "a"}).num, 0);
  CHECK_EQ(r.cmd({"PFADD", "empty"}).num, 1);  // creates the key
  CHECK_EQ(r.cmd({"PFCOUNT", "h"}).num, 3);
  CHECK_EQ(r.cmd({"GETRANGE", "h", "8", "15"}).str, std::string("\x03\0\0\0\0\0\0\0", 8));  // estimate cached
  CHECK_EQ(r.cmd({"PFCOUNT", "h"}).num, 3);
  CHECK_EQ(r.cmd({"PFADD", "h", "d"}).num, 1);  // marks the cached estimate stale
  CHECK_EQ(r.cmd({"PFCOUNT", "h"}).num, 4);
  r.cmd({"PFADD", "h3", "a", "b", "c"});
  r.cmd({"PFADD", "h2", "c", "d"});
  CHECK_EQ(r.cmd({"PFCOUNT", "h3", "h2", "missing"}).num, 4);
  CHECK_EQ(r.cmd({"PFMERGE", "hm", "h3", "h2"}).str, std::string("OK"));
  CHECK_EQ(r.cmd({"PFCOUNT", "hm"}).num, 4);
  CHECK_EQ(r.cmd({"STRLEN", "hm"}).num, 12304);  // dense, readable by Redis tools
  r.cmd({"SET", "plain", "not an hll"});
  CHECK(r.cmd({"PFADD", "plain", "x"}).str.starts_with("WRONGTYPE"));
  r.cmd({"LPUSH", "lst", "x"});
  CHECK(r.cmd({"PFCOUNT", "lst"}).str.starts_with("WRONGTYPE"));
  // geo
  CHECK_EQ(r.cmd({"GEOADD", "geo", "13.361389", "38.115556", "Palermo", "15.087269", "37.502669", "Catania"}).num, 2);
  CHECK_EQ(r.cmd({"GEOADD", "geo", "NX", "0", "0", "Palermo"}).num, 0);
  CHECK(r.cmd({"GEOADD", "geo", "0", "86", "x"}).type == '-');
  CHECK_EQ(r.cmd({"GEODIST", "geo", "Palermo", "Catania", "km"}).str, std::string("166.2742"));
  CHECK(r.cmd({"GEODIST", "geo", "Palermo", "nowhere"}).is_null());
  auto gh = r.cmd({"GEOHASH", "geo", "Palermo", "Catania", "nowhere"});
  CHECK(gh.elems.size() == 3 && gh.elems[0].str == "sqc8b49rny0" && gh.elems[1].str == "sqdtr74hyu0" && gh.elems[2].is_null());
  auto gp = r.cmd({"GEOPOS", "geo", "Palermo", "nowhere"});
  CHECK(gp.elems.size() == 2 && gp.elems[0].elems.at(0).str.starts_with("13.36138") && gp.elems[1].is_null());
  auto gr = r.cmd({"GEORADIUS", "geo", "15", "37", "200", "km", "WITHDIST", "ASC"});
  CHECK(gr.elems.size() == 2 && gr.elems[0].elems.at(0).str == "Catania" && gr.elems[0].elems.at(1).str == "56.4413");
  CHECK_EQ(r.cmd({"GEORADIUS", "geo", "15", "37", "100", "km"}).elems.size(), 1u);
  auto gs = r.cmd({"GEOSEARCH", "geo", "FROMMEMBER", "Palermo", "BYBOX", "400", "400", "km", "DESC", "COUNT", "1"});
  CHECK(gs.elems.size() == 1 && gs.elems[0].str == "Catania");
  CHECK_EQ(r.cmd({"GEOSEARCHSTORE", "gd", "geo", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "STOREDIST"}).num, 2);
  CHECK(r.cmd({"ZSCORE", "gd", "Catania"}).str.starts_with("56.44"));
  CHECK(r.cmd({"GEOSEARCH", "geo", "FROMLONLAT", "15", "37"}).type == '-');  // BYRADIUS or BYBOX required
  // many members: the cell search finds the same members as a scan would
  for (int i = 0; i < 500; ++i)
    r.cmd({"GEOADD", "grid", std::to_string(-1.0 + (i % 25) * 0.1), std::to_string(50.0 + (i / 25) * 0.1), "p" + std::to_string(i)});
  CHECK_EQ(r.cmd({"GEOSEARCH", "grid", "FROMLONLAT", "0.2", "51", "BYBOX", "1000", "1000", "km", "COUNT", "1000"}).elems.size(), 500u);
  auto near = r.cmd({"GEOSEARCH", "grid", "FROMLONLAT", "0.2", "51", "BYRADIUS", "5", "km"});  // neighbours are ~7 km apart
  CHECK_EQ(near.elems.size(), 1u);
  // BITOP / BITFIELD
  r.cmd({"SET", "k1", "foobar"});
  r.cmd({"SET", "k2", "abcdef"});
  CHECK_EQ(r.cmd({"BITOP", "AND", "dk", "k1", "k2"}).num, 6);
  CHECK_EQ(r.cmd({"GET", "dk"}).str, std::string("`bc`ab"));
  CHECK_EQ(r.cmd({"BITOP", "NOT", "dn", "k1"}).num, 6);
  CHECK(r.cmd({"BITOP", "NOT", "dn", "k1", "k2"}).type == '-');
  CHECK_EQ(r.cmd({"BITOP", "OR", "none", "nokey"}).num, 0);
  CHECK_EQ(r.cmd({"EXISTS", "none"}).num, 0);
  auto bf = r.cmd({"BITFIELD", "bf", "INCRBY", "u2", "100", "1", "OVERFLOW", "SAT", "INCRBY", "u2", "102", "5", "GET", "u2", "102"});
  CHECK(bf.elems.size() == 3 && bf.elems[0].num == 1 && bf.elems[1].num == 3 && bf.elems[2].num == 3);
  auto bf2 = r.cmd({"BITFIELD", "bf", "SET", "i8", "#1", "-100", "OVERFLOW", "FAIL", "INCRBY", "i8", "#1", "-100", "GET", "i8", "8"});
  CHECK(bf2.elems.size() == 3 && bf2.elems[0].num == 0 && bf2.elems[1].is_null() && bf2.elems[2].num == -100);
  CHECK(r.cmd({"BITFIELD_RO", "bf", "SET", "u8", "0", "1"}).type == '-');
  CHECK_EQ(r.cmd({"BITFIELD_RO", "bf", "GET", "i8", "#1"}).elems.at(0).num, -100);
  // SORT
  r.cmd({"RPUSH", "l", "3", "1", "2"});
  auto so = r.cmd({"SORT", "l"});
  CHECK(so.elems.size() == 3 && so.elems[0].str == "1" && so.elems[2].str == "3");
  r.cmd({"MSET", "w_1", "30", "w_2", "10", "w_3", "20", "o_1", "one", "o_2", "two"});
  r.cmd({"HSET", "hh_3", "f", "three"});
  auto sb = r.cmd({"SORT", "l", "BY", "w_*", "GET", "o_*", "GET", "hh_*->f", "GET", "#"});
  CHECK(sb.elems.size() == 9 && sb.elems[0].str == "two" && sb.elems[1].is_null() && sb.elems[4].str == "three" && sb.elems[8].str == "1");
  CHECK_EQ(r.cmd({"SORT", "l", "DESC", "LIMIT", "0", "2", "STORE", "ls"}).num, 2);
  CHECK_EQ(r.cmd({"LINDEX", "ls", "0"}).str, std::string("3"));
  r.cmd({"SADD", "words", "b", "c", "a"});
  CHECK(r.cmd({"SORT", "words"}).type == '-');  // not numbers
  CHECK_EQ(r.cmd({"SORT_RO", "words", "ALPHA"}).elems.at(0).str, std::string("a"));
  CHECK(r.cmd({"SORT_RO", "words", "ALPHA", "STORE", "x"}).type == '-');
  // LCS
  r.cmd({"MSET", "ka", "ohmytext", "kb", "mynewtext"});
  CHECK_EQ(r.cmd({"LCS", "ka", "kb"}).str, std::string("mytext"));
  CHECK_EQ(r.cmd({"LCS", "ka", "kb", "LEN"}).num, 6);
  auto lc = r.cmd({"LCS", "ka", "kb", "IDX", "MINMATCHLEN", "4", "WITHMATCHLEN"});
  CHECK(lc.elems.size() == 4 && lc.elems[1].elems.size() == 1 && lc.elems[1].elems[0].elems.at(2).num == 4 && lc.elems[3].num == 6);
  // inside a transaction
  r.cmd({"MULTI"});
  r.cmd({"PFADD", "th", "x"});
  r.cmd({"SORT", "l", "BY", "w_*"});
  auto ex = r.cmd({"EXEC"});
  CHECK(ex.elems.size() == 2 && ex.elems[0].num == 1 && ex.elems[1].elems.size() == 3);
}

TEST("cache-resp/Pub/Sub: channels, patterns, shard channels, RESP3 pushes, slow and vanishing subscribers") {
  TestServer srv;
  RespConn sub(srv.tcp_port()), psub(srv.tcp_port()), pub(srv.tcp_port());
  auto s1 = sub.cmd({"SUBSCRIBE", "news", "sport"});
  CHECK(s1.elems.size() == 3 && s1.elems[0].str == "subscribe" && s1.elems[2].num == 1);
  CHECK_EQ(sub.read().elems.at(2).num, 2);
  CHECK(sub.cmd({"GET", "k"}).str.starts_with("ERR Can't execute"));
  auto pg = sub.cmd({"PING"});
  CHECK(pg.elems.size() == 2 && pg.elems[0].str == "pong");
  CHECK_EQ(psub.cmd({"PSUBSCRIBE", "n*"}).elems.at(2).num, 1);
  CHECK_EQ(pub.cmd({"PUBLISH", "news", "hello"}).num, 2);
  CHECK_EQ(pub.cmd({"PUBLISH", "weather", "x"}).num, 0);
  auto m = sub.read();
  CHECK(m.elems.size() == 3 && m.elems[0].str == "message" && m.elems[1].str == "news" && m.elems[2].str == "hello");
  auto pm = psub.read();
  CHECK(pm.elems.size() == 4 && pm.elems[0].str == "pmessage" && pm.elems[1].str == "n*" && pm.elems[2].str == "news");
  auto ch = pub.cmd({"PUBSUB", "CHANNELS"});
  CHECK_EQ(ch.elems.size(), 2u);
  auto ns = pub.cmd({"PUBSUB", "NUMSUB", "news", "nope"});
  CHECK(ns.elems.size() == 4 && ns.elems[1].num == 1 && ns.elems[3].num == 0);
  CHECK_EQ(pub.cmd({"PUBSUB", "NUMPAT"}).num, 1);
  // shard channels are separate from plain channels
  RespConn ssub(srv.tcp_port());
  ssub.cmd({"SSUBSCRIBE", "news"});
  CHECK_EQ(pub.cmd({"SPUBLISH", "news", "s"}).num, 1);
  CHECK(ssub.read().elems.at(0).str == "smessage");
  CHECK_EQ(pub.cmd({"PUBSUB", "SHARDNUMSUB", "news"}).elems.at(1).num, 1);
  // unsubscribing from everything leaves subscribed mode
  auto u = sub.cmd({"UNSUBSCRIBE"});
  CHECK(u.elems.at(0).str == "unsubscribe");
  CHECK_EQ(sub.read().elems.at(2).num, 0);
  CHECK(sub.cmd({"SET", "k", "v"}).str == "OK");
  CHECK_EQ(pub.cmd({"PUBLISH", "news", "again"}).num, 1);  // only the pattern now
  psub.read();
  // RESP3: pushes, and any command may run while subscribed
  RespConn r3(srv.tcp_port());
  CHECK(r3.cmd({"HELLO", "3"}).type == '%');
  auto s3 = r3.cmd({"SUBSCRIBE", "c3"});
  CHECK(s3.type == '>' || s3.type == '*');
  CHECK_EQ(r3.cmd({"GET", "k"}).str, std::string("v"));
  pub.cmd({"PUBLISH", "c3", "p"});
  auto p3 = r3.read();
  CHECK(p3.elems.size() == 3 && p3.elems[2].str == "p");
  CHECK(r3.cmd({"MULTI"}).str == "OK");
  CHECK(r3.cmd({"SUBSCRIBE", "x"}).type == '-');  // not inside a transaction
  r3.cmd({"DISCARD"});
  // two sessions publishing to each other at the same time (no lock-order deadlock), and
  // subscribers that disconnect while messages are on their way
  std::atomic<bool> stop{false};
  std::vector<std::thread> ts;
  for (int c = 0; c < 2; ++c)
    ts.emplace_back([&, c] {
      RespConn x(srv.tcp_port());
      x.cmd({"HELLO", "3"});
      x.cmd({"SUBSCRIBE", c ? "ping-a" : "ping-b"});
      for (int i = 0; i < 2000; ++i) {
        x.send({"PUBLISH", c ? "ping-b" : "ping-a", std::to_string(i)});
        // read until this command's integer reply, skipping pushes
        while (x.read().type != ':') {}
      }
    });
  ts.emplace_back([&] {
    while (!stop.load()) {
      RespConn v(srv.tcp_port());
      v.cmd({"SUBSCRIBE", "ping-a", "ping-b"});
      v.read();
    }
  });
  for (int i = 0; i < 2; ++i) ts[static_cast<std::size_t>(i)].join();
  stop = true;
  ts[2].join();
  // a subscriber that never reads is disconnected once max_pending_bytes is exceeded
  RespConn slow(srv.tcp_port());
  slow.cmd({"SUBSCRIBE", "flood"});
  std::string big(64 << 10, 'x');
  bool gone = false;
  for (int i = 0; i < 20000 && !gone; ++i) gone = pub.cmd({"PUBLISH", "flood", big}).num == 0 && i > 0;
  CHECK(gone);
  CHECK(slow.closed_by_peer());
}

TEST("cache-resp/Pub/Sub and SORT stay inside a tenant's namespace") {
  TestNode n([](Config& c) { c.auth_required = true; });
  auto boot = n.bootstrap_token();
  CHECK(n.rt->broker().tenants().create("acme", {}).has_value());
  auto ten = tok_of(n.api("POST", "/api/v1/tokens", boot, {{"name", "acme-cache"}, {"roles", {"cache_client"}}, {"tenant", "acme"}}).second);
  RespConn a(n.rt->tcp_port()), t(n.rt->tcp_port());
  CHECK_EQ(a.cmd({"AUTH", boot}).str, std::string("OK"));
  CHECK_EQ(t.cmd({"AUTH", ten}).str, std::string("OK"));
  CHECK(t.cmd({"SUBSCRIBE", "other.ch"}).str.starts_with("NOPERM"));
  CHECK(t.cmd({"PUBLISH", "other.ch", "x"}).str.starts_with("NOPERM"));
  CHECK_EQ(t.cmd({"PUBLISH", "acme.ch", "x"}).num, 0);
  a.cmd({"SUBSCRIBE", "other.ch"});
  RespConn t2(n.rt->tcp_port());
  t2.cmd({"AUTH", ten});
  auto ch = t2.cmd({"PUBSUB", "CHANNELS"});
  CHECK(ch.elems.empty());  // other tenants' channels are not listed
  t.cmd({"RPUSH", "acme.l", "1", "2"});
  CHECK_EQ(t.cmd({"SORT", "acme.l", "BY", "acme.w_*"}).elems.size(), 2u);
  CHECK(t.cmd({"SORT", "acme.l", "BY", "other.w_*"}).str.starts_with("NOPERM"));
  CHECK(t.cmd({"SORT", "acme.l", "GET", "other.o_*"}).str.starts_with("NOPERM"));
  CHECK(t.cmd({"SORT", "acme.l", "STORE", "other.d"}).str.starts_with("NOPERM"));
}

// ---------------------------------------------------------------- threading modes
namespace {

// Everything a client can see of one command, as text (nested replies included).
std::string show(const Reply& r) {
  std::string o(1, r.type);
  if (r.is_null()) return "null";
  if (r.elems.empty() && !std::strchr("*%~>", r.type)) return o + (r.type == ':' ? std::to_string(r.num) : r.str);
  o += "[";
  for (auto& e : r.elems) o += show(e) + " ";
  return o + "]";
}

const char* const kModes[] = {"single", "multi", "auto"};

}  // namespace

TEST("cache-resp/modes: every kind of command answers the same in each threading mode") {
  std::vector<std::vector<std::string>> script = {
      {"SET", "s", "1"}, {"INCRBY", "s", "41"}, {"GET", "s"}, {"APPEND", "s", "x"}, {"INCR", "s"}, {"GETRANGE", "s", "0", "1"}, {"SETRANGE", "s", "5", "zz"},
      {"MSET", "a", "1", "b", "2", "c", "3"}, {"MGET", "a", "b", "nope", "c"}, {"MSETNX", "a", "9", "d", "9"}, {"EXISTS", "a", "b", "d"},
      {"SET", "t", "v", "EX", "100"}, {"TTL", "t"}, {"PERSIST", "t"}, {"TTL", "t"}, {"EXPIRE", "t", "0"}, {"GET", "t"},
      {"RPUSH", "l", "1", "2", "3", "4"}, {"LRANGE", "l", "0", "-1"}, {"LPOP", "l", "2"}, {"LMOVE", "l", "l2", "LEFT", "RIGHT"}, {"LINSERT", "l", "BEFORE", "4", "x"}, {"LLEN", "l"},
      {"HSET", "h", "f", "1", "g", "2"}, {"HINCRBY", "h", "f", "5"}, {"HGET", "h", "f"}, {"HDEL", "h", "g"}, {"HLEN", "h"}, {"HGET", "s", "f"},
      {"SADD", "x1", "a", "b", "c"}, {"SADD", "x2", "b", "c", "d"}, {"SINTERCARD", "2", "x1", "x2"}, {"SINTERSTORE", "x3", "x1", "x2"}, {"SCARD", "x3"}, {"SISMEMBER", "x3", "a"},
      {"ZADD", "z", "1", "a", "2", "b", "3", "c"}, {"ZRANGE", "z", "0", "-1", "WITHSCORES"}, {"ZINCRBY", "z", "5", "a"}, {"ZRANK", "z", "a"}, {"ZPOPMIN", "z"}, {"ZRANGESTORE", "z2", "z", "0", "-1"}, {"ZCARD", "z2"},
      {"RENAME", "a", "a2"}, {"COPY", "a2", "a3"}, {"GET", "a3"}, {"TYPE", "z"}, {"OBJECT", "ENCODING", "h"}, {"DEL", "a2", "a3", "none"},
      {"SETBIT", "bits", "7", "1"}, {"BITCOUNT", "bits"}, {"PFADD", "hll", "a", "b"}, {"PFCOUNT", "hll"}, {"GEOADD", "geo", "13.361389", "38.115556", "p"}, {"GEOHASH", "geo", "p"},
      {"MULTI"}, {"SET", "m", "1"}, {"INCR", "m"}, {"LPUSH", "m", "x"}, {"MGET", "m", "b"}, {"EXEC"}, {"MULTI"}, {"NOSUCH"}, {"EXEC"}, {"MULTI"}, {"SET", "m", "7"}, {"DISCARD"}, {"GET", "m"},
      {"BLPOP", "l", "1"}, {"BLPOP", "empty", "0.01"}, {"PUBLISH", "ch", "nobody"}, {"GET"}, {"DBSIZE"}, {"FLUSHALL"}, {"DBSIZE"}, {"NOSUCH", "x"}};
  std::vector<std::string> want;
  for (auto* mode : kModes)
    for (int proto : {2, 3}) {
      TestNode n([&](Config& c) { c.auth_required = false, c.cache_threading = mode; });
      RespConn r(n.rt->tcp_port());
      r.cmd({"HELLO", proto == 3 ? "3" : "2"});
      std::vector<std::string> got;
      std::string all;  // the same script again as one pipeline
      for (auto& c : script) {
        std::string raw = "*" + std::to_string(c.size()) + "\r\n";
        for (auto& a : c) raw += "$" + std::to_string(a.size()) + "\r\n" + a + "\r\n";
        r.send_raw(raw);
        got.push_back(show(r.read()));
        all += raw;
      }
      r.send_raw(all);
      for (std::size_t i = 0; i < script.size(); ++i) {
        auto again = show(r.read());
        if (again != got[i]) throw rtest::Failure(std::string(mode) + ": pipelined " + script[i][0] + " answered " + again + ", alone " + got[i]);
      }
      static std::map<int, std::vector<std::string>> first;
      if (!first.contains(proto)) first[proto] = got;
      for (std::size_t i = 0; i < script.size(); ++i)
        if (got[i] != first[proto][i])
          throw rtest::Failure(std::string(mode) + ": " + script[i][0] + " answered " + got[i] + " instead of " + first[proto][i]);
      auto info = r.cmd({"INFO", "server"}).str;
      CHECK(info.find(std::string("cache_threading:") + mode + "\r\n") != std::string::npos);
    }
}

TEST("cache-resp/modes: transfers, eviction and other threads at once keep every invariant") {
  for (auto* mode : kModes) {
    TestNode n([&](Config& c) {
      c.auth_required = false, c.cache_threading = mode, c.cache_io_threads = std::string_view(mode) == "single" ? 0 : 4;
      c.cache_max_memory = 24 << 20, c.cache_eviction_policy = "volatile-lru";  // accounts have no expiry: only the filler is evicted
    });
    auto port = n.rt->tcp_port();
    constexpr int kAccounts = 16, kStart = 1000;
    {
      RespConn r(port);
      for (int i = 0; i < kAccounts; ++i) r.cmd({"SET", "acc" + std::to_string(i), std::to_string(kStart)});
    }
    std::atomic<bool> stop{false};
    std::atomic<int> torn{0}, sums{0}, bad{0}, popped{0}, pushed{0};
    std::vector<std::thread> ts;
    auto run = [&](auto fn) {
      ts.emplace_back([&, fn] {
        try {
          fn();
        } catch (const std::exception&) {
          ++bad;
        }
      });
    };
    for (int t = 0; t < 4; ++t)  // transfers in MULTI / EXEC, one packet each
      run([&, t] {
        RespConn r(port);
        std::minstd_rand rng(static_cast<unsigned>(t + 1));
        while (!stop) {
          auto a = "acc" + std::to_string(rng() % kAccounts), b = "acc" + std::to_string(rng() % kAccounts), v = std::to_string(rng() % 50);
          r.send_raw(RespConn::encode({"MULTI"}) + RespConn::encode({"DECRBY", a, v}) + RespConn::encode({"INCRBY", b, v}) + RespConn::encode({"EXEC"}));
          for (int i = 0; i < 3; ++i) r.read();
          if (r.read().elems.size() != 2) ++bad;
        }
      });
    for (int t = 0; t < 2; ++t)  // readers: no half transfer is ever visible
      run([&] {
        RespConn r(port);
        std::string q = "*" + std::to_string(kAccounts + 1) + "\r\n$4\r\nMGET\r\n";
        for (int i = 0; i < kAccounts; ++i) {
          auto k = "acc" + std::to_string(i);
          q += "$" + std::to_string(k.size()) + "\r\n" + k + "\r\n";
        }
        while (!stop) {
          r.send_raw(q);
          auto m = r.read();
          long long s = 0;
          for (auto& e : m.elems) s += e.is_null() ? -1000000 : std::stoll(e.str);
          if (s != 1LL * kAccounts * kStart) ++torn;
          ++sums;
        }
      });
    for (int t = 0; t < 2; ++t)  // filler over the memory limit: evictions all the time
      run([&, t] {
        RespConn r(port);
        std::string v(4000, 'f');
        for (int i = 0; !stop; ++i)
          if (r.cmd({"SET", "fill" + std::to_string(t) + "-" + std::to_string(i % 20000), v, "PX", i % 2 ? "100000" : "50"}).type != '+') ++bad;
      });
    run([&] {  // blocking pops woken by pushes from another connection
      RespConn r(port);
      while (!stop)
        if (!r.cmd({"BLPOP", "jobs", "0.05"}).is_null()) ++popped;
    });
    run([&] {
      RespConn r(port);
      while (!stop) r.cmd({"RPUSH", "jobs", "j"}), ++pushed, std::this_thread::sleep_for(2ms);
    });
    run([&] {  // threads outside the cache's own loops: the HTTP API and the metrics page
      while (!stop) {
        if (n.api("PUT", "/api/v1/cache/keys/web", {}, {{"value", "1"}, {"ttl_ms", 1000}}).first != 200) ++bad;
        if (n.api("GET", "/api/v1/cache", {}).first != 200 || n.api("GET", "/metrics", {}).first != 200) ++bad;
      }
    });
    if (std::string_view(mode) == "auto")  // connections move between loops all the while
      run([&] {
        for (unsigned i = 0; !stop; ++i) n.rt->tcp()->set_cache_loops(1u << (i % 3)), std::this_thread::sleep_for(20ms);
      });
    std::this_thread::sleep_for(1500ms);
    CHECK(rtest::eventually([&] { return n.rt->broker().cache().stats().evicted > 0; }, 60s));  // a race detector is slow
    stop = true;
    for (auto& t : ts) t.join();
    CHECK_EQ(bad.load(), 0);
    CHECK_EQ(torn.load(), 0);
    CHECK(sums.load() > 50);
    auto st = n.rt->broker().cache().stats();
    CHECK(st.evicted > 0);
    CHECK(st.used_memory < (28ull << 20));
    RespConn r(port);
    long long left = r.cmd({"LLEN", "jobs"}).num;
    CHECK_EQ(popped.load() + left, static_cast<long long>(pushed.load()));
  }
}

TEST("cache-resp/modes: single uses one thread, which also removes expired keys") {
  auto threads = [] {
    std::multiset<std::string> names;
    for (auto& t : std::filesystem::directory_iterator("/proc/self/task")) {
      std::ifstream f(t.path() / "comm");
      std::string s;
      std::getline(f, s);
      if (s.starts_with("rsx-cache")) names.insert(s);
    }
    return names.size();
  };
  // A joined thread may stay listed for a moment.
  CHECK(rtest::eventually([&] { return threads() == 0; }));
  TestNode n([](Config& c) { c.auth_required = false, c.cache_threading = "single", c.cache_expiry_interval_ms = 20; });
  auto& cache = n.rt->broker().cache();
  CHECK(cache.single());
  CHECK_EQ(cache.shard_count(), 16u);
  // before the first client: the cache removes expired keys by itself
  cache.set("early", "1", {.expire_at_ms = now_ms() + 30});
  CHECK(rtest::eventually([&] { return cache.stats().keys == 0; }, 3s));
  std::vector<std::unique_ptr<RespConn>> cs;
  for (int i = 0; i < 5; ++i) cs.push_back(std::make_unique<RespConn>(n.rt->tcp_port())), cs.back()->cmd({"PING"});
  CHECK_EQ(n.rt->tcp()->cache_loop_count(), 1u);
  CHECK_EQ(threads(), 1u);
  std::string all;
  for (int i = 0; i < 20000; ++i) all += RespConn::encode({"SET", "e" + std::to_string(i), "v", "PX", "100"});
  cs[0]->send_raw(all);
  for (int i = 0; i < 20000; ++i) cs[0]->read();
  CHECK_EQ(cs[1]->cmd({"SET", "stays", "1"}).type, '+');
  CHECK(rtest::eventually([&] { return cache.stats().keys == 1; }, 5s));  // nobody asked for them
  // a calling thread that holds the cache keeps the others out until it is done
  std::atomic<bool> done{false};
  std::thread other;
  {
    cache::Cache::Hold h(cache);
    other = std::thread([&] { cs[2]->cmd({"SET", "late", "1"}), done = true; });
    std::this_thread::sleep_for(50ms);
    CHECK(!done);
    CHECK(!cache.exists("late"));
  }
  other.join();
  CHECK(cache.exists("late"));
  n.rt->stop();
  CHECK(rtest::eventually([&] { return threads() == 0; }));
}

TEST("cache-resp/modes: auto moves connections between loops and keeps their state") {
  TestNode n([](Config& c) { c.auth_required = true, c.cache_threading = "auto", c.cache_io_threads = 4; });
  auto* tcp = n.rt->tcp();
  auto boot = n.bootstrap_token();
  auto made = n.api("POST", "/api/v1/tokens", boot, {{"name", "app"}, {"roles", {"cache_client"}}});
  auto app = tok_of(made.second);
  std::vector<std::unique_ptr<RespConn>> cs;
  for (int i = 0; i < 8; ++i) {
    cs.push_back(std::make_unique<RespConn>(n.rt->tcp_port()));
    CHECK_EQ(cs.back()->cmd({"HELLO", "3", "AUTH", "default", app}).type, '%');
  }
  CHECK_EQ(tcp->cache_loops_active(), 1u);
  auto all = [&](std::string_view v) {  // two rounds: a connection moves after a reply
    for (int k = 0; k < 2; ++k)
      for (auto& c : cs) {
        CHECK_EQ(c->cmd({"SET", "k", v}).str, std::string("OK"));
        CHECK_EQ(c->cmd({"GET", "k"}).str, std::string(v));
      }
  };
  all("one");
  // state that must survive: a transaction being queued, WATCH, the client's name, RESP3
  cs[1]->cmd({"CLIENT", "SETNAME", "worker"});
  cs[1]->cmd({"MULTI"});
  CHECK_EQ(cs[1]->cmd({"SET", "q", "1"}).str, std::string("QUEUED"));
  cs[2]->cmd({"WATCH", "w"});
  tcp->set_cache_loops(4);
  CHECK_EQ(tcp->cache_loops_active(), 4u);
  CHECK_EQ(cs[1]->cmd({"INCR", "q"}).str, std::string("QUEUED"));
  CHECK_EQ(cs[1]->cmd({"INCR", "q"}).str, std::string("QUEUED"));
  CHECK_EQ(cs[1]->cmd({"EXEC"}).elems.back().num, 3);
  CHECK_EQ(cs[1]->cmd({"CLIENT", "GETNAME"}).str, std::string("worker"));
  CHECK_EQ(cs[1]->cmd({"GET", "none"}).type, '_');
  cs[2]->cmd({"PING"});
  cs[3]->cmd({"SET", "w", "changed"});
  cs[2]->cmd({"MULTI"});
  cs[2]->cmd({"SET", "w", "mine"});
  CHECK(cs[2]->cmd({"EXEC"}).is_null());
  all("four");
  // a subscriber stays where it is and misses nothing; after it unsubscribed it moves, and a
  // later subscription works from its new loop
  cs[5]->cmd({"SUBSCRIBE", "ch"});
  for (unsigned l : {1u, 2u, 4u}) {
    tcp->set_cache_loops(l);
    cs[5]->cmd({"PING"});
    CHECK_EQ(cs[4]->cmd({"PUBLISH", "ch", std::to_string(l)}).num, 1);
    CHECK_EQ(cs[5]->read().elems.at(2).str, std::to_string(l));
  }
  cs[5]->cmd({"UNSUBSCRIBE", "ch"});
  tcp->set_cache_loops(1);
  all("back");
  cs[5]->cmd({"SUBSCRIBE", "ch"});
  CHECK_EQ(cs[4]->cmd({"PUBLISH", "ch", "again"}).num, 1);
  CHECK_EQ(cs[5]->read().elems.at(2).str, std::string("again"));
  CHECK_EQ(tcp->connections(), 8u);
  // moved connections are still closed when their token is revoked
  tcp->set_cache_loops(4);
  auto id = std::string(made.second.as_object().at("id").as_string());
  CHECK_EQ(n.api("POST", "/api/v1/tokens/" + id + "/revoke", boot).first, 200u);
  for (auto& c : cs) CHECK(c->closed_by_peer(5s));
  CHECK(rtest::eventually([&] { return tcp->connections() == 0u; }, 5s));
}

TEST("cache-resp/fairness: a client that never pauses does not keep the thread from the others") {
  TestNode n([](Config& c) { c.auth_required = false, c.cache_threading = "multi", c.cache_io_threads = 1; });
  RespConn other(n.rt->tcp_port());
  other.cmd({"SET", "k", std::string(16 << 10, 'x')});
  std::atomic<bool> stop{false};
  RespConn greedy(n.rt->tcp_port());
  std::thread reads([&] {
    char buf[8192];
    boost::system::error_code ec;
    while (!ec) greedy.s.read_some(asio::buffer(buf), ec);
  });
  std::thread writes([&] {
    std::string batch, one = RespConn::encode({"BITCOUNT", "k"});
    for (int i = 0; i < 100; ++i) batch += one;  // small writes: there is always a next one
    while (!stop) greedy.send_raw(batch);
  });
  std::this_thread::sleep_for(300ms);
  int answers = 0;
  std::thread asks([&] {
    for (; answers < 5; ++answers) other.cmd({"PING"});
  });
  auto start = std::chrono::steady_clock::now();
  std::this_thread::sleep_for(100ms);
  std::jthread limit([&](std::stop_token st) {  // without its turn the other one waits until this
    for (int i = 0; i < 100 && !st.stop_requested(); ++i) std::this_thread::sleep_for(100ms);
    stop = true;
  });
  asks.join();
  auto took = std::chrono::steady_clock::now() - start;
  limit.request_stop();
  limit.join();
  writes.join();
  greedy.s.shutdown(asio::ip::tcp::socket::shutdown_both);
  reads.join();
  CHECK(took < 9s);
}

TEST("cache-resp/modes: auto adds loops under load and gives them up again") {
#ifdef __SANITIZE_THREAD__
  return;  // the clients take most of the processors then, and the loop is never busy
#endif
  TestNode n([](Config& c) { c.auth_required = false, c.cache_threading = "auto", c.cache_io_threads = 2; });
  auto* tcp = n.rt->tcp();
  std::atomic<bool> stop{false};
  std::vector<std::thread> ts;
  // Much work for the server and little for the clients: on a small machine they would
  // otherwise take the processor time that has to show up as load of the loop.
  RespConn(n.rt->tcp_port()).cmd({"SET", "k", std::string(16 << 10, 'x')});
  std::string batch, one = RespConn::encode({"BITCOUNT", "k"});
  for (int i = 0; i < 100; ++i) batch += one;
  for (int t = 0; t < 4; ++t)
    ts.emplace_back([&] {
      RespConn r(n.rt->tcp_port());
      char buf[8192];
      std::thread rd([&] {
        boost::system::error_code ec;
        while (!ec) r.s.read_some(asio::buffer(buf), ec);
      });
      while (!stop) r.send_raw(batch);
      r.s.shutdown(asio::ip::tcp::socket::shutdown_both);
      rd.join();
    });
  bool grew = rtest::eventually([&] { return tcp->cache_loops_active() == 2u; }, 20s);
  stop = true;
  for (auto& t : ts) t.join();
  CHECK(grew);
  CHECK(rtest::eventually([&] { return tcp->cache_loops_active() == 1u; }, 15s));
}
