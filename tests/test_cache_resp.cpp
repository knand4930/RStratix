// Cache front ends: the RESP parser, RESP on the broker port next to the binary protocol,
// authentication and capabilities, and the HTTP cache API.
#include <boost/json.hpp>
#include <set>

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
      case '~': {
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
