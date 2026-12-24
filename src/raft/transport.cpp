#include "rstratix/raft/transport.hpp"

#include <openssl/crypto.h>
#include <openssl/hmac.h>

#include <atomic>
#include <boost/asio/as_tuple.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/connect.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/experimental/awaitable_operators.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/asio/write.hpp>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <boost/asio/ssl.hpp>
#include <openssl/x509.h>
#include <chrono>
#include <cstring>
#include <mutex>
#include <set>
#include <thread>

#include "rstratix/common/bytes.hpp"
#include "rstratix/common/clock.hpp"
#include "rstratix/common/log.hpp"

namespace rstratix::raft {

namespace asio = boost::asio;
using tcp = asio::ip::tcp;
using namespace std::chrono_literals;

namespace {

constexpr std::uint32_t kHelloMagic = 0x48525352;  // "RSRH" little endian
constexpr std::int64_t kClockWindowMs = 30'000;
constexpr std::size_t kMacLen = 32;
constexpr auto kTuple = asio::as_tuple(asio::use_awaitable);
// Reconnect backoff cap. A replica has a handful of peers, so retrying often is cheap,
// and after a partition heals the link comes back within this time.
constexpr auto kMaxBackoff = std::chrono::milliseconds(500);

// Dead-link detection. A partition that drops packets leaves a TCP connection open:
// writes keep succeeding into the send buffer while the kernel retransmits with
// exponential backoff, and Linux gives up only after about 15 minutes. Once the network
// heals, traffic resumes only at the next retransmission, seconds later. So:
//  - outbound: TCP_USER_TIMEOUT closes a connection whose data stays unacknowledged for
//    2 s (heartbeats flow every tick, so a live link always acknowledges), and the
//    writer reconnects with a fresh SYN;
//  - both directions: keepalive probes after 2 s of silence close a dead connection
//    within about 4 s, so stale inbound connections do not linger.
void set_link_options(asio::ip::tcp::socket& s, bool outbound) {
  boost::system::error_code ec;
  s.set_option(asio::ip::tcp::no_delay(true), ec);
  s.set_option(asio::socket_base::keep_alive(true), ec);
  int fd = s.native_handle();
  int idle = 2, intvl = 1, cnt = 2;
  ::setsockopt(fd, IPPROTO_TCP, TCP_KEEPIDLE, &idle, sizeof idle);
  ::setsockopt(fd, IPPROTO_TCP, TCP_KEEPINTVL, &intvl, sizeof intvl);
  ::setsockopt(fd, IPPROTO_TCP, TCP_KEEPCNT, &cnt, sizeof cnt);
#ifdef TCP_USER_TIMEOUT
  if (outbound) {
    unsigned int user_timeout_ms = 2000;
    ::setsockopt(fd, IPPROTO_TCP, TCP_USER_TIMEOUT, &user_timeout_ms, sizeof user_timeout_ms);
  }
#endif
}

using Strand = asio::strand<asio::io_context::executor_type>;
namespace ssl = asio::ssl;
using TlsStream = ssl::stream<tcp::socket&>;

std::string peer_common_name(TlsStream& t) {
  X509* cert = SSL_get1_peer_certificate(t.native_handle());
  if (!cert) return {};
  char buf[256] = {};
  X509_NAME_get_text_by_NID(X509_get_subject_name(cert), NID_commonName, buf, sizeof buf - 1);
  X509_free(cert);
  return buf;
}

// Socket I/O through TLS when the connection has it.
template <class Buf>
asio::awaitable<std::tuple<boost::system::error_code, std::size_t>> io_write(tcp::socket& sock, TlsStream* tls, const Buf& b) {
  if (tls) co_return co_await asio::async_write(*tls, b, kTuple);
  co_return co_await asio::async_write(sock, b, kTuple);
}
template <class Buf>
asio::awaitable<std::tuple<boost::system::error_code, std::size_t>> io_read_some(tcp::socket& sock, TlsStream* tls, const Buf& b) {
  if (tls) co_return co_await tls->async_read_some(b, kTuple);
  co_return co_await sock.async_read_some(b, kTuple);
}

std::string hello_mac(const std::string& secret, NodeId from, NodeId to, std::int64_t ms) {
  std::string msg = "rstratix-raft-hello";
  Writer w(msg);
  w.fixed<std::uint64_t>(from);
  w.fixed<std::uint64_t>(to);
  w.fixed<std::int64_t>(ms);
  unsigned char md[EVP_MAX_MD_SIZE];
  unsigned int n = 0;
  HMAC(EVP_sha256(), secret.data(), static_cast<int>(secret.size()), reinterpret_cast<const unsigned char*>(msg.data()), msg.size(), md,
       &n);
  return std::string(reinterpret_cast<const char*>(md), n);
}

void put_len(std::string& frame, std::size_t at) {
  auto len = static_cast<std::uint32_t>(frame.size() - at - 4);
  std::string h;
  Writer(h).fixed<std::uint32_t>(len);
  frame.replace(at, 4, h);
}

bool split_addr(const std::string& addr, std::string& host, std::string& port) {
  auto c = addr.rfind(':');
  if (c == std::string::npos || c == 0 || c + 1 >= addr.size()) return false;
  host = addr.substr(0, c);
  port = addr.substr(c + 1);
  if (host.size() >= 2 && host.front() == '[' && host.back() == ']') host = host.substr(1, host.size() - 2);
  return true;
}

struct ActiveGuard {
  std::atomic<int>& n;
  explicit ActiveGuard(std::atomic<int>& a) : n(a) { n.fetch_add(1); }
  ~ActiveGuard() { n.fetch_sub(1); }
};

}  // namespace

struct PeerConn {
  PeerConn(asio::io_context& io, NodeId i, std::string a) : id(i), addr(std::move(a)), strand(asio::make_strand(io)), sock(strand), wake(strand) {}
  NodeId id;
  // guarded by mu
  std::mutex mu;
  std::string addr;
  std::string out;
  std::size_t out_frames = 0;
  bool waiting = false, removed = false;
  // strand only
  Strand strand;
  tcp::socket sock;
  std::unique_ptr<TlsStream> tls;
  asio::steady_timer wake;
  // stats
  std::atomic<bool> connected{false};
  std::atomic<std::uint64_t> bytes_sent{0}, frames_sent{0}, reconnects{0}, dropped{0}, connect_failures{0};
};

struct InConn {
  explicit InConn(tcp::socket s) : sock(std::move(s)), timer(sock.get_executor()) {}
  tcp::socket sock;
  std::unique_ptr<TlsStream> tls;
  asio::steady_timer timer;
  NodeId peer = 0;
};

struct InStats {
  std::uint64_t bytes = 0, frames = 0, connections = 0;
};

struct Transport::Impl : std::enable_shared_from_this<Transport::Impl> {
  Impl(asio::io_context& i, NodeId s, std::string h, std::uint16_t p, std::string sec)
      : io(i), self(s), host(std::move(h)), port(p), secret(std::move(sec)), acceptor(asio::make_strand(i)) {}

  asio::io_context& io;
  NodeId self;
  std::string host;
  std::atomic<std::uint16_t> port;
  std::string secret;
  tcp::acceptor acceptor;
  // TLS (optional): mutual certificate verification against the cluster CA; with a
  // name prefix, a node's certificate CN must be <prefix><id> (per-node identity).
  std::shared_ptr<ssl::context> tls_client, tls_server;  // tls_mu: replaced by a reload
  mutable std::mutex tls_mu;
  std::shared_ptr<ssl::context> tls(bool server) const {
    std::lock_guard lk(tls_mu);
    return server ? tls_server : tls_client;
  }
  std::string tls_cn_prefix;
  std::atomic<std::uint64_t> tls_failures{0};

  mutable std::mutex mu;
  std::map<NodeId, std::shared_ptr<PeerConn>> peers;
  std::map<std::uint64_t, std::shared_ptr<Handler>> groups;
  std::shared_ptr<Handler> fallback;
  std::shared_ptr<RawHandler> raw;
  std::set<std::shared_ptr<InConn>> inbound;
  std::map<NodeId, InStats> in_stats;
  bool started = false;

  std::atomic<bool> stopped{false};
  std::atomic<int> active{0};
  std::atomic<std::uint64_t> auth_failures{0}, spoofed{0}, unknown_peer{0}, decode_errors{0};

  // ------------------------------------------------------------------ outbound
  void spawn_peer(const std::shared_ptr<PeerConn>& p) {
    asio::co_spawn(p->strand, run_peer(shared_from_this(), p), asio::detached);
  }

  static void kick(const std::shared_ptr<PeerConn>& p) {
    asio::post(p->strand, [p] { p->wake.cancel(); });
  }
  static void close_peer(const std::shared_ptr<PeerConn>& p) {
    asio::post(p->strand, [p] {
      p->wake.cancel();
      boost::system::error_code ec;
      p->sock.close(ec);
    });
  }

  // Waits until data is queued; false when stopped/removed.
  static asio::awaitable<bool> wait_for_data(std::shared_ptr<Impl> self, std::shared_ptr<PeerConn> p) {
    for (;;) {
      {
        std::lock_guard lk(p->mu);
        if (self->stopped || p->removed) co_return false;
        if (!p->out.empty()) co_return true;
        p->waiting = true;
      }
      p->wake.expires_at(asio::steady_timer::time_point::max());
      co_await p->wake.async_wait(kTuple);
    }
  }

  static asio::awaitable<void> sleep(std::shared_ptr<PeerConn> p, std::chrono::milliseconds d) {
    p->wake.expires_after(d);
    co_await p->wake.async_wait(kTuple);
  }

  static void drop_queue(PeerConn& p) {
    std::lock_guard lk(p.mu);
    if (p.out_frames) p.dropped += p.out_frames;
    p.out.clear();
    p.out_frames = 0;
  }

  static asio::awaitable<bool> connect(std::shared_ptr<PeerConn> p, std::string addr) {
    using namespace asio::experimental::awaitable_operators;
    std::string h, port;
    if (!split_addr(addr, h, port)) co_return false;
    tcp::resolver resolver(p->strand);
    boost::system::error_code rec;
    auto eps = co_await resolver.async_resolve(h, port, asio::redirect_error(asio::use_awaitable, rec));
    if (rec || eps.empty()) co_return false;
    boost::system::error_code ec;
    p->sock.close(ec);
    asio::steady_timer timeout(p->strand);
    timeout.expires_after(2s);
    auto r = co_await (asio::async_connect(p->sock, eps, kTuple) || timeout.async_wait(kTuple));
    if (r.index() != 0) co_return false;
    auto& [cec, ep] = std::get<0>(r);
    (void)ep;
    if (cec) co_return false;
    set_link_options(p->sock, /*outbound=*/true);
    p->tls.reset();
    co_return true;
  }

  // TLS client handshake on a connected peer socket (verifies the peer's certificate).
  static asio::awaitable<bool> tls_connect(std::shared_ptr<Impl> self, std::shared_ptr<PeerConn> p) {
    using namespace asio::experimental::awaitable_operators;
    auto ctx = self->tls(false);
    if (!ctx) co_return true;
    p->tls = std::make_unique<TlsStream>(p->sock, *ctx);
    asio::steady_timer timeout(p->strand);
    timeout.expires_after(5s);
    auto r = co_await (p->tls->async_handshake(ssl::stream_base::client, kTuple) || timeout.async_wait(kTuple));
    if (r.index() != 0 || std::get<0>(std::get<0>(r))) {
      ++self->tls_failures;
      co_return false;
    }
    if (!self->tls_cn_prefix.empty()) {
      auto want = self->tls_cn_prefix + std::to_string(p->id);
      if (peer_common_name(*p->tls) != want) {
        ++self->tls_failures;
        log::warn("raft transport {}: peer {} presented a certificate for '{}', expected '{}'", self->self, p->id, peer_common_name(*p->tls), want);
        co_return false;
      }
    }
    co_return true;
  }

  static asio::awaitable<void> run_peer(std::shared_ptr<Impl> self, std::shared_ptr<PeerConn> p) {
    ActiveGuard guard(self->active);
    auto backoff = 100ms;
    std::string buf;
    while (co_await wait_for_data(self, p)) {
      std::string addr;
      {
        std::lock_guard lk(p->mu);
        addr = p->addr;
      }
      if (!co_await connect(p, addr) || !co_await tls_connect(self, p)) {
        ++p->connect_failures;
        drop_queue(*p);
        co_await sleep(p, backoff);
        backoff = std::min<std::chrono::milliseconds>(backoff * 2, kMaxBackoff);
        continue;
      }
      // Hello.
      auto ms = now_ms();
      std::string hello(4, '\0');
      Writer w(hello);
      w.fixed<std::uint32_t>(kHelloMagic);
      w.fixed<std::uint64_t>(self->self);
      w.fixed<std::uint64_t>(p->id);
      w.fixed<std::int64_t>(ms);
      w.raw(hello_mac(self->secret, self->self, p->id, ms));
      put_len(hello, 0);
      auto [hec, hn] = co_await io_write(p->sock, p->tls.get(), asio::buffer(hello));
      (void)hn;
      if (!hec) {
        p->connected = true;
        backoff = 100ms;
        while (co_await wait_for_data(self, p)) {
          std::size_t frames = 0;
          {
            std::lock_guard lk(p->mu);
            buf.swap(p->out);
            frames = p->out_frames;
            p->out_frames = 0;
          }
          auto [ec, n] = co_await io_write(p->sock, p->tls.get(), asio::buffer(buf));
          buf.clear();
          if (buf.capacity() > (4u << 20)) std::string().swap(buf);
          if (ec) {
            p->dropped += frames;
            break;
          }
          p->bytes_sent += n;
          p->frames_sent += frames;
        }
      }
      p->connected = false;
      boost::system::error_code ec;
      p->sock.close(ec);
      drop_queue(*p);
      if (self->stopped || p->removed) break;
      ++p->reconnects;
      co_await sleep(p, backoff);
      backoff = std::min<std::chrono::milliseconds>(backoff * 2, kMaxBackoff);
    }
    p->connected = false;
    boost::system::error_code ec;
    p->sock.close(ec);
  }

  // ------------------------------------------------------------------ inbound
  static asio::awaitable<void> accept_loop(std::shared_ptr<Impl> self) {
    ActiveGuard guard(self->active);
    for (;;) {
      boost::system::error_code ec;
      tcp::socket sock(asio::make_strand(self->io));
      co_await self->acceptor.async_accept(sock, asio::redirect_error(asio::use_awaitable, ec));
      if (self->stopped) break;
      if (ec) {
        if (ec == asio::error::operation_aborted || !self->acceptor.is_open()) break;
        continue;
      }
      set_link_options(sock, /*outbound=*/false);
      auto c = std::make_shared<InConn>(std::move(sock));
      {
        std::lock_guard lk(self->mu);
        if (self->stopped) break;
        self->inbound.insert(c);
      }
      asio::co_spawn(c->sock.get_executor(), run_inbound(self, c), asio::detached);
    }
  }

  bool verify_hello(std::string_view payload, NodeId& from) {
    try {
      if (payload.size() != 4 + 8 + 8 + 8 + kMacLen) return false;
      Reader r(payload);
      if (r.fixed<std::uint32_t>() != kHelloMagic) return false;
      from = r.fixed<std::uint64_t>();
      auto to = r.fixed<std::uint64_t>();
      auto ms = r.fixed<std::int64_t>();
      auto mac = payload.substr(payload.size() - kMacLen);
      auto want = hello_mac(secret, from, to, ms);
      if (want.size() != kMacLen || CRYPTO_memcmp(want.data(), mac.data(), kMacLen) != 0) return false;
      if (to != self || from == 0) return false;
      auto skew = now_ms() - ms;
      return skew <= kClockWindowMs && skew >= -kClockWindowMs;
    } catch (const DecodeError&) {
      return false;
    }
  }

  std::shared_ptr<Handler> handler_for(std::uint64_t group) {
    std::lock_guard lk(mu);
    if (auto it = groups.find(group); it != groups.end()) return it->second;
    return fallback;
  }

  static asio::awaitable<void> run_inbound(std::shared_ptr<Impl> self, std::shared_ptr<InConn> c) {
    ActiveGuard guard(self->active);
    // Unauthenticated connections get 5 s to present a valid hello.
    c->timer.expires_after(5s);
    c->timer.async_wait([c](boost::system::error_code ec) {
      if (!ec && c->peer == 0) {
        boost::system::error_code e;
        c->sock.close(e);
      }
    });
    bool ok = true;
    if (auto ctx = self->tls(true)) {
      c->tls = std::make_unique<TlsStream>(c->sock, *ctx);
      auto [hec] = co_await c->tls->async_handshake(ssl::stream_base::server, kTuple);
      if (hec) {
        ++self->tls_failures;
        ok = false;
      }
    }
    std::string rbuf(ok ? 256 * 1024 : 0, '\0');
    std::size_t have = 0;
    while (ok && !self->stopped) {
      if (have == rbuf.size()) rbuf.resize(rbuf.size() * 2);
      auto [ec, n] = co_await io_read_some(c->sock, c->tls.get(), asio::buffer(rbuf.data() + have, rbuf.size() - have));
      if (ec) break;
      have += n;
      std::size_t pos = 0;
      while (have - pos >= 4) {
        std::uint32_t len;
        std::memcpy(&len, rbuf.data() + pos, 4);
        if constexpr (std::endian::native == std::endian::big) len = std::byteswap(len);
        if (len > kMaxFrameBytes) {
          ok = false;
          break;
        }
        if (have - pos - 4 < len) {
          if (rbuf.size() < 4 + std::size_t{len}) rbuf.resize(4 + std::size_t{len});
          break;
        }
        std::string_view payload(rbuf.data() + pos + 4, len);
        pos += 4 + len;
        if (c->peer == 0) {
          NodeId from = 0;
          if (!self->verify_hello(payload, from)) {
            ++self->auth_failures;
            log::warn("raft transport {}: rejected connection (bad hello)", self->self);
            ok = false;
            break;
          }
          if (c->tls && !self->tls_cn_prefix.empty() && peer_common_name(*c->tls) != self->tls_cn_prefix + std::to_string(from)) {
            ++self->tls_failures;
            log::warn("raft transport {}: node {} connected with a certificate for '{}'", self->self, from, peer_common_name(*c->tls));
            ok = false;
            break;
          }
          c->peer = from;
          c->timer.cancel();
          std::lock_guard lk(self->mu);
          ++self->in_stats[from].connections;
          continue;
        }
        if (!self->handle_frame(*c, payload)) {
          ok = false;
          break;
        }
      }
      if (pos > 0) {
        std::memmove(rbuf.data(), rbuf.data() + pos, have - pos);
        have -= pos;
      }
      if (have == 0 && rbuf.size() > (4u << 20)) {
        rbuf.resize(256 * 1024);
        rbuf.shrink_to_fit();
      }
    }
    boost::system::error_code ec;
    c->sock.close(ec);
    c->timer.cancel();
    std::lock_guard lk(self->mu);
    self->inbound.erase(c);
  }

  bool handle_frame(InConn& c, std::string_view payload) {
    if (payload.size() < 8) return false;
    std::uint64_t group;
    Message m;
    try {
      Reader r(payload.substr(0, 8));
      group = r.fixed<std::uint64_t>();
      if (group & kRawChannel) {  // side channel: opaque bytes from an authenticated peer
        std::shared_ptr<RawHandler> h;
        {
          std::lock_guard lk(mu);
          auto& st = in_stats[c.peer];
          st.bytes += payload.size() + 4;
          ++st.frames;
          h = raw;
        }
        if (h && *h) (*h)(c.peer, group & ~kRawChannel, payload.substr(8));
        return true;
      }
      m = Message::decode(payload.substr(8));
    } catch (const std::exception&) {
      ++decode_errors;
      return false;
    }
    {
      std::lock_guard lk(mu);
      auto& st = in_stats[c.peer];
      st.bytes += payload.size() + 4;
      ++st.frames;
    }
    if (m.from != c.peer) {
      ++spoofed;
      return true;
    }
    if (auto h = handler_for(group); h && *h) (*h)(group, std::move(m));
    return true;
  }
};

// ------------------------------------------------------------------ public API
Transport::Transport(asio::io_context& io, NodeId self, std::string host, std::uint16_t port, std::string secret,
                     std::map<NodeId, std::string> peers)
    : impl_(std::make_shared<Impl>(io, self, std::move(host), port, std::move(secret))) {
  for (auto& [id, addr] : peers)
    if (id != self) impl_->peers[id] = std::make_shared<PeerConn>(io, id, addr);
}

Transport::~Transport() { stop(); }

void Transport::set_tls(const TlsOptions& o) {
  auto make = [&](ssl::context::method m, bool server) {
    auto ctx = std::make_shared<ssl::context>(m);
    ctx->set_options(ssl::context::default_workarounds | ssl::context::no_sslv2 | ssl::context::no_sslv3 | ssl::context::no_tlsv1 |
                     ssl::context::no_tlsv1_1);
    ctx->use_certificate_chain_file(o.cert);
    ctx->use_private_key_file(o.key, ssl::context::pem);
    ctx->load_verify_file(o.ca);
    ctx->set_verify_mode(server ? ssl::verify_peer | ssl::verify_fail_if_no_peer_cert : ssl::verify_peer);
    return ctx;
  };
  auto client = make(ssl::context::tls_client, false), server = make(ssl::context::tls_server, true);
  std::lock_guard lk(impl_->tls_mu);
  if (!impl_->tls_server) impl_->tls_cn_prefix = o.node_cn_prefix;  // read without the lock later on
  impl_->tls_client = std::move(client);
  impl_->tls_server = std::move(server);
}

void Transport::start() {
  auto& im = *impl_;
  std::lock_guard lk(im.mu);
  if (im.started || im.stopped) return;
  auto addr = asio::ip::make_address(im.host.empty() ? "0.0.0.0" : im.host);
  tcp::endpoint ep(addr, im.port);
  im.acceptor.open(ep.protocol());
  im.acceptor.set_option(tcp::acceptor::reuse_address(true));
  im.acceptor.bind(ep);
  im.acceptor.listen();
  im.port = im.acceptor.local_endpoint().port();
  im.started = true;
  asio::co_spawn(im.acceptor.get_executor(), Impl::accept_loop(impl_), asio::detached);
  for (auto& [id, p] : im.peers) im.spawn_peer(p);
}

void Transport::stop() {
  auto& im = *impl_;
  if (im.stopped.exchange(true)) return;
  std::vector<std::shared_ptr<PeerConn>> ps;
  std::vector<std::shared_ptr<InConn>> ins;
  bool started;
  {
    std::lock_guard lk(im.mu);
    for (auto& [id, p] : im.peers) ps.push_back(p);
    ins.assign(im.inbound.begin(), im.inbound.end());
    started = im.started;
  }
  asio::post(im.acceptor.get_executor(), [s = impl_] {
    boost::system::error_code ec;
    s->acceptor.close(ec);
  });
  for (auto& p : ps) Impl::close_peer(p);
  for (auto& c : ins)
    asio::post(c->sock.get_executor(), [c] {
      boost::system::error_code ec;
      c->sock.close(ec);
      c->timer.cancel();
    });
  if (!started) return;
  // Wait for the coroutines to unwind (unless we are on an io thread ourselves).
  if (!im.io.get_executor().running_in_this_thread()) {
    auto end = std::chrono::steady_clock::now() + 5s;
    while (im.active.load() > 0 && std::chrono::steady_clock::now() < end && !im.io.stopped())
      std::this_thread::sleep_for(1ms);
  }
}

void Transport::register_group(std::uint64_t group, Handler h) {
  std::lock_guard lk(impl_->mu);
  impl_->groups[group] = std::make_shared<Handler>(std::move(h));
}
void Transport::unregister_group(std::uint64_t group) {
  std::lock_guard lk(impl_->mu);
  impl_->groups.erase(group);
}
void Transport::set_handler(Handler h) {
  std::lock_guard lk(impl_->mu);
  impl_->fallback = std::make_shared<Handler>(std::move(h));
}

void Transport::set_peer(NodeId id, std::string addr) {
  if (id == impl_->self) return;
  std::shared_ptr<PeerConn> p;
  bool spawn = false;
  {
    std::lock_guard lk(impl_->mu);
    auto it = impl_->peers.find(id);
    if (it == impl_->peers.end()) {
      p = std::make_shared<PeerConn>(impl_->io, id, std::move(addr));
      impl_->peers[id] = p;
      spawn = impl_->started && !impl_->stopped;
    } else {
      p = it->second;
      std::lock_guard pl(p->mu);
      if (p->addr == addr) return;
      p->addr = std::move(addr);
    }
  }
  if (spawn) impl_->spawn_peer(p);
  else {
    // Address changed: drop the current connection; the writer reconnects to the new one.
    asio::post(p->strand, [p] {
      boost::system::error_code ec;
      p->sock.close(ec);
    });
  }
}

bool Transport::add_peer(NodeId id, std::string addr) {
  {
    std::lock_guard lk(impl_->mu);
    if (id == impl_->self || impl_->peers.contains(id)) return false;
  }
  set_peer(id, std::move(addr));
  return true;
}

void Transport::remove_peer(NodeId id) {
  std::shared_ptr<PeerConn> p;
  {
    std::lock_guard lk(impl_->mu);
    auto it = impl_->peers.find(id);
    if (it == impl_->peers.end()) return;
    p = it->second;
    impl_->peers.erase(it);
  }
  {
    std::lock_guard lk(p->mu);
    p->removed = true;
  }
  Impl::close_peer(p);
}

bool Transport::connected(NodeId id) const {
  std::lock_guard lk(impl_->mu);
  auto it = impl_->peers.find(id);
  return it != impl_->peers.end() && it->second->connected;
}

bool Transport::has_peer(NodeId id) const {
  std::lock_guard lk(impl_->mu);
  return impl_->peers.contains(id);
}

std::map<NodeId, std::string> Transport::peers() const {
  std::map<NodeId, std::string> out;
  std::lock_guard lk(impl_->mu);
  for (auto& [id, p] : impl_->peers) {
    std::lock_guard pl(p->mu);
    out[id] = p->addr;
  }
  return out;
}

void Transport::set_raw_handler(RawHandler h) {
  std::lock_guard lk(impl_->mu);
  impl_->raw = std::make_shared<RawHandler>(std::move(h));
}

bool Transport::send_raw(NodeId to, std::uint64_t channel, std::string_view bytes) {
  auto& im = *impl_;
  if (im.stopped) return false;
  std::shared_ptr<PeerConn> p;
  {
    std::lock_guard lk(im.mu);
    auto it = im.peers.find(to);
    if (it != im.peers.end()) p = it->second;
  }
  if (!p) return false;
  std::string frame(4, '\0');
  Writer(frame).fixed<std::uint64_t>(channel | kRawChannel);
  frame.append(bytes);
  put_len(frame, 0);
  {
    std::lock_guard lk(p->mu);
    if (p->removed || p->out.size() + frame.size() > kMaxQueueBytes) {
      ++p->dropped;
      return false;
    }
    p->out += frame;
    ++p->out_frames;
  }
  Impl::kick(p);
  return true;
}

void Transport::send(std::uint64_t group, const Message& m) {
  auto& im = *impl_;
  if (im.stopped) return;
  if (m.to == im.self) {  // loopback (not produced by the core, but harmless)
    if (auto h = im.handler_for(group); h && *h) (*h)(group, m);
    return;
  }
  std::shared_ptr<PeerConn> p;
  {
    std::lock_guard lk(im.mu);
    auto it = im.peers.find(m.to);
    if (it != im.peers.end()) p = it->second;
  }
  if (!p) {
    ++im.unknown_peer;
    return;
  }
  thread_local std::string frame;
  frame.assign(4, '\0');
  Writer(frame).fixed<std::uint64_t>(group);
  m.encode(frame);
  put_len(frame, 0);
  bool wake = false;
  {
    std::lock_guard lk(p->mu);
    if (p->removed) return;
    if (p->out.size() + frame.size() > kMaxQueueBytes) {
      ++p->dropped;
      return;
    }
    p->out += frame;
    ++p->out_frames;
    if (p->waiting) {
      p->waiting = false;
      wake = true;
    }
  }
  if (frame.capacity() > (4u << 20)) std::string().swap(frame);
  if (wake) Impl::kick(p);
}

NodeId Transport::id() const { return impl_->self; }
std::uint16_t Transport::port() const { return impl_->port; }
std::string Transport::address() const {
  auto h = impl_->host;
  if (h.empty() || h == "0.0.0.0") h = "127.0.0.1";
  else if (h == "::") h = "::1";
  if (h.find(':') != std::string::npos) h = "[" + h + "]";
  return h + ":" + std::to_string(impl_->port.load());
}

boost::json::object Transport::stats() const {
  auto& im = *impl_;
  boost::json::object peers;
  std::lock_guard lk(im.mu);
  for (auto& [id, p] : im.peers) {
    boost::json::object o;
    std::size_t queued;
    {
      std::lock_guard pl(p->mu);
      o["addr"] = p->addr;
      queued = p->out.size();
    }
    o["connected"] = p->connected.load();
    o["bytes_sent"] = p->bytes_sent.load();
    o["frames_sent"] = p->frames_sent.load();
    o["reconnects"] = p->reconnects.load();
    o["connect_failures"] = p->connect_failures.load();
    o["dropped_frames"] = p->dropped.load();
    o["queued_bytes"] = queued;
    if (auto it = im.in_stats.find(id); it != im.in_stats.end()) {
      o["bytes_received"] = it->second.bytes;
      o["frames_received"] = it->second.frames;
      o["inbound_connections"] = it->second.connections;
    } else {
      o["bytes_received"] = 0;
      o["frames_received"] = 0;
      o["inbound_connections"] = 0;
    }
    peers[std::to_string(id)] = std::move(o);
  }
  std::uint64_t in_bytes = 0, in_frames = 0;
  for (auto& [id, s] : im.in_stats) in_bytes += s.bytes, in_frames += s.frames;
  return boost::json::object{{"node_id", im.self},
                             {"port", im.port.load()},
                             {"peers", std::move(peers)},
                             {"inbound_open", im.inbound.size()},
                             {"bytes_received", in_bytes},
                             {"frames_received", in_frames},
                             {"auth_failures", im.auth_failures.load()}, {"tls", im.tls(true) != nullptr}, {"tls_failures", im.tls_failures.load()},
                             {"spoofed_dropped", im.spoofed.load()},
                             {"unknown_peer_dropped", im.unknown_peer.load()},
                             {"decode_errors", im.decode_errors.load()}};
}

}  // namespace rstratix::raft
