#include "rstratix/net/quic.hpp"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>
#include <poll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <deque>
#include <format>
#include <optional>
#include <thread>
#include <vector>

#include "rstratix/common/log.hpp"

#if OPENSSL_VERSION_NUMBER >= 0x30500000L && !defined(OPENSSL_NO_QUIC)
#define RSTRATIX_QUIC 1
#include <openssl/quic.h>
#endif

namespace rstratix::net {

namespace asio = boost::asio;
using Clock = std::chrono::steady_clock;

// ------------------------------------------------------------------ pipe
namespace quic {

void Pipe::complete(Handler h, boost::system::error_code ec, std::size_t n) {
  // Never inline: the caller holds `mu`.
  asio::post(ex, [h = std::move(h), ec, n]() mutable { asio::dispatch(asio::append(std::move(h), ec, n)); });
}

std::size_t Pipe::room() {
  std::lock_guard lk(mu);
  auto have = in.size() - in_at;
  return closed || have >= kLimit ? 0 : kLimit - have;
}

void Pipe::deliver(const char* p, std::size_t n) {
  std::lock_guard lk(mu);
  if (closed || !n) return;
  if (read_h) {  // a parked read means `in` is empty: straight into its buffer
    auto k = std::min(n, read_to.size());
    std::memcpy(read_to.data(), p, k);
    complete(std::exchange(read_h, {}), {}, k);
    p += k;
    n -= k;
  }
  in.append(p, n);
}

void Pipe::finish() {
  std::lock_guard lk(mu);
  if (eof) return;
  eof = true;
  if (read_h) complete(std::exchange(read_h, {}), asio::error::eof, 0);
  if (write_h) complete(std::exchange(write_h, {}), asio::error::connection_reset, 0);
}

std::string Pipe::take(std::size_t max) {
  std::lock_guard lk(mu);
  std::string s;
  if (out.size() <= max) s.swap(out);
  else s = out.substr(0, max), out.erase(0, max);
  if (write_h && out.size() < kLimit) {
    auto k = std::min(write_from.size(), kLimit - out.size());
    out.append(static_cast<const char*>(write_from.data()), k);
    complete(std::exchange(write_h, {}), {}, k);
  }
  return s;
}

bool Pipe::drained_and_closed() {
  std::lock_guard lk(mu);
  return closed && out.empty();
}

void Pipe::read(asio::mutable_buffer b, Handler h) {
  bool poke = false;
  {
    std::lock_guard lk(mu);
    auto have = in.size() - in_at;
    if (closed) return complete(std::move(h), asio::error::operation_aborted, 0);
    if (!b.size()) return complete(std::move(h), {}, 0);
    if (have) {
      auto k = std::min(have, b.size());
      std::memcpy(b.data(), in.data() + in_at, k);
      in_at += k;
      if (in_at == in.size()) std::string().swap(in), in_at = 0;
      else if (in_at > kLimit / 2) in.erase(0, in_at), in_at = 0;
      poke = have >= kLimit;  // the engine had stopped reading
      complete(std::move(h), {}, k);
    } else if (eof) {
      complete(std::move(h), asio::error::eof, 0);
    } else {
      read_h = std::move(h);
      read_to = b;
    }
  }
  if (poke) wake();
}

void Pipe::write(asio::const_buffer b, Handler h) {
  bool poke = false;
  {
    std::lock_guard lk(mu);
    if (closed) return complete(std::move(h), asio::error::operation_aborted, 0);
    if (eof) return complete(std::move(h), asio::error::connection_reset, 0);
    if (out.size() < kLimit) {
      auto k = std::min(b.size(), kLimit - out.size());
      poke = out.empty();
      out.append(static_cast<const char*>(b.data()), k);
      complete(std::move(h), {}, k);
    } else {
      write_h = std::move(h);
      write_from = b;
    }
  }
  if (poke) wake();
}

void Pipe::close() {
  {
    std::lock_guard lk(mu);
    if (closed) return;
    closed = true;
    if (read_h) complete(std::exchange(read_h, {}), asio::error::operation_aborted, 0);
    if (write_h) complete(std::exchange(write_h, {}), asio::error::operation_aborted, 0);
  }
  if (wake) wake();
}

bool supported() {
#ifdef RSTRATIX_QUIC
  return true;
#else
  return false;
#endif
}

}  // namespace quic

#ifdef RSTRATIX_QUIC

namespace {

constexpr unsigned char kAlpn[] = {8, 'r', 's', 't', 'r', 'a', 't', 'i', 'x'};
constexpr std::size_t kMaxDgram = 1500;
constexpr std::size_t kPairBuffer = 4 << 20;

std::string ssl_error(const char* what) {
  char b[256] = "unknown error";
  if (auto e = ERR_peek_last_error()) ERR_error_string_n(e, b, sizeof b);
  ERR_clear_error();
  return std::format("{}: {}", what, b);
}

struct SslFree {
  void operator()(SSL* s) const { SSL_free(s); }
  void operator()(SSL_CTX* s) const { SSL_CTX_free(s); }
  void operator()(BIO* b) const { BIO_free(b); }
};
using SslPtr = std::unique_ptr<SSL, SslFree>;
using CtxPtr = std::unique_ptr<SSL_CTX, SslFree>;
using BioPtr = std::unique_ptr<BIO, SslFree>;

std::string subject_of(SSL* s) {
  X509* c = SSL_get1_peer_certificate(s);
  if (!c) return {};
  BioPtr b(BIO_new(BIO_s_mem()));
  X509_NAME_print_ex(b.get(), X509_get_subject_name(c), 0, XN_FLAG_RFC2253);
  char* p = nullptr;
  auto n = BIO_get_mem_data(b.get(), &p);
  std::string out(p, static_cast<std::size_t>(n));
  X509_free(c);
  return out;
}

// An IPv4 peer of a dual-stack socket shows up as ::ffff:a.b.c.d; report a.b.c.d.
std::string ip_of(const sockaddr_storage& ss) {
  char b[INET6_ADDRSTRLEN] = "?";
  if (ss.ss_family == AF_INET) inet_ntop(AF_INET, &reinterpret_cast<const sockaddr_in&>(ss).sin_addr, b, sizeof b);
  else if (ss.ss_family == AF_INET6) {
    auto& a = reinterpret_cast<const sockaddr_in6&>(ss).sin6_addr;
    if (IN6_IS_ADDR_V4MAPPED(&a)) inet_ntop(AF_INET, a.s6_addr + 12, b, sizeof b);
    else inet_ntop(AF_INET6, &a, b, sizeof b);
  }
  return b;
}

struct AddrFree {
  void operator()(BIO_ADDR* a) const { BIO_ADDR_free(a); }
};
using AddrPtr = std::unique_ptr<BIO_ADDR, AddrFree>;

bool to_bio(const sockaddr_storage& ss, BIO_ADDR* a) {
  if (ss.ss_family == AF_INET) {
    auto& s = reinterpret_cast<const sockaddr_in&>(ss);
    return BIO_ADDR_rawmake(a, AF_INET, &s.sin_addr, sizeof s.sin_addr, s.sin_port);
  }
  auto& s = reinterpret_cast<const sockaddr_in6&>(ss);
  return BIO_ADDR_rawmake(a, AF_INET6, &s.sin6_addr, sizeof s.sin6_addr, s.sin6_port);
}
socklen_t from_bio(const BIO_ADDR* a, sockaddr_storage& ss) {
  std::memset(&ss, 0, sizeof ss);
  std::size_t n = 0;
  if (BIO_ADDR_family(a) == AF_INET) {
    auto& s = reinterpret_cast<sockaddr_in&>(ss);
    s.sin_family = AF_INET;
    s.sin_port = BIO_ADDR_rawport(a);
    BIO_ADDR_rawaddress(a, &s.sin_addr, &n);
    return sizeof s;
  }
  if (BIO_ADDR_family(a) == AF_INET6) {
    auto& s = reinterpret_cast<sockaddr_in6&>(ss);
    s.sin6_family = AF_INET6;
    s.sin6_port = BIO_ADDR_rawport(a);
    BIO_ADDR_rawaddress(a, &s.sin6_addr, &n);
    return sizeof s;
  }
  return 0;
}

struct Fd {
  int fd = -1;
  Fd() = default;
  explicit Fd(int f) : fd(f) {}
  Fd(Fd&& o) noexcept : fd(std::exchange(o.fd, -1)) {}
  Fd& operator=(Fd&& o) noexcept {
    std::swap(fd, o.fd);
    return *this;
  }
  ~Fd() {
    if (fd >= 0) ::close(fd);
  }
};

// Wakes an engine; shared with the pipes, which may outlive it.
struct Waker {
  Fd ev{::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)};
  std::atomic<bool> set{false};
  void poke() {
    if (set.exchange(true)) return;
    std::uint64_t one = 1;
    (void)!::write(ev.fd, &one, sizeof one);
  }
  void clear() {
    std::uint64_t v;
    (void)!::read(ev.fd, &v, sizeof v);
    set = false;
  }
};

// A stream's OpenSSL object and its pipe. Engine thread only.
struct Lane {
  SslPtr ssl;
  std::shared_ptr<quic::Pipe> pipe;
  std::string pending;  // taken from the pipe, not accepted by OpenSSL yet
  std::size_t at = 0;
  bool read_done = false, concluded = false;

  // Moves what can be moved both ways. Returns true when the lane is finished.
  bool pump(bool conn_dead, bool& moved) {
    char buf[16 * 1024];
    while (!read_done && !conn_dead) {
      auto room = pipe->room();
      if (!room) break;
      std::size_t n = 0;
      ERR_clear_error();
      if (SSL_read_ex(ssl.get(), buf, std::min(room, sizeof buf), &n)) {
        pipe->deliver(buf, n);
        moved = true;
        continue;
      }
      auto e = SSL_get_error(ssl.get(), 0);
      if (e == SSL_ERROR_WANT_READ || e == SSL_ERROR_WANT_WRITE) break;
      read_done = true;  // FIN, reset, or the connection failed
    }
    bool write_failed = conn_dead;
    while (!write_failed && !concluded) {
      if (at == pending.size()) {
        pending = pipe->take(64 * 1024);
        at = 0;
        if (pending.empty()) break;
      }
      std::size_t n = 0;
      ERR_clear_error();
      if (SSL_write_ex(ssl.get(), pending.data() + at, pending.size() - at, &n)) {
        at += n;
        moved = true;
        continue;
      }
      auto e = SSL_get_error(ssl.get(), 0);
      if (e != SSL_ERROR_WANT_READ && e != SSL_ERROR_WANT_WRITE) write_failed = true;
      break;
    }
    if (read_done || write_failed) pipe->finish();
    if (write_failed) return true;
    if (at == pending.size() && pipe->drained_and_closed()) {
      if (!concluded) {
        SSL_stream_conclude(ssl.get(), 0);
        concluded = moved = true;
      }
      return true;
    }
    return false;
  }
};

int alpn_select(SSL*, const unsigned char** out, unsigned char* outlen, const unsigned char* in, unsigned inlen, void*) {
  unsigned char* o = nullptr;
  if (SSL_select_next_proto(&o, outlen, kAlpn, sizeof kAlpn, in, inlen) != OPENSSL_NPN_NEGOTIATED) return SSL_TLSEXT_ERR_ALERT_FATAL;
  *out = o;
  return SSL_TLSEXT_ERR_OK;
}

int timeout_ms(SSL* s, int max) {
  timeval tv{};
  int inf = 1;
  if (!SSL_get_event_timeout(s, &tv, &inf) || inf) return max;
  auto ms = tv.tv_sec * 1000 + (tv.tv_usec + 999) / 1000;
  return static_cast<int>(std::min<long>(ms, max));
}

bool conn_dead(SSL* c) {
  SSL_CONN_CLOSE_INFO info{};
  return SSL_get_conn_close_info(c, &info, sizeof info) == 1 || (SSL_get_shutdown(c) & SSL_RECEIVED_SHUTDOWN);
}

void big_buffers(int fd) {
  int n = 4 << 20;
  ::setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &n, sizeof n);
  ::setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &n, sizeof n);
}

}  // namespace

// ------------------------------------------------------------------ server
struct QuicServer::Impl {
  QuicServerOptions o;
  CtxPtr ctx;
  Fd fd;
  std::uint16_t port = 0;
  // OpenSSL works on one end of an in-memory datagram pair and this engine moves packets
  // between the other end and the socket (from this end, a client's address is the `local`
  // one: the source of what goes in, the destination of what comes out): only so are the addresses of the clients known
  // (OpenSSL does not report them) and packets from addresses not allowed never reach TLS.
  BioPtr wire;
  SslPtr listener;
  struct Conn {
    SslPtr ssl;
    std::string ip, subject;
    bool ready = false;
    Clock::time_point since = Clock::now();
    std::vector<std::unique_ptr<Lane>> lanes;
  };
  std::vector<std::unique_ptr<Conn>> conns;
  std::shared_ptr<Waker> waker = std::make_shared<Waker>();
  std::atomic<bool> stop{false};
  std::atomic<std::size_t> open{0};
  std::thread th;
  struct Out {
    std::string bytes;
    sockaddr_storage to;
    socklen_t len;
  };
  std::deque<Out> backlog;  // the socket's send buffer was full
  AddrPtr peer{BIO_ADDR_new()};

  void flush_wire() {
    char buf[kMaxDgram * 2];
    for (;;) {
      while (!backlog.empty()) {
        auto& x = backlog.front();
        if (::sendto(fd.fd, x.bytes.data(), x.bytes.size(), 0, reinterpret_cast<sockaddr*>(&x.to), x.len) < 0 &&
            (errno == EAGAIN || errno == EWOULDBLOCK || errno == ENOBUFS))
          return;
        backlog.pop_front();
      }
      BIO_MSG m{};
      m.data = buf;
      m.data_len = sizeof buf;
      m.local = peer.get();
      std::size_t n = 0;
      if (!BIO_recvmmsg(wire.get(), &m, sizeof m, 1, 0, &n) || !n) break;
      sockaddr_storage to;
      if (auto len = from_bio(peer.get(), to)) backlog.push_back({std::string(buf, m.data_len), to, len});
    }
    ERR_clear_error();
  }

  void accept_new(const std::string& ip) {
    while (SSL* s = SSL_accept_connection(listener.get(), SSL_ACCEPT_CONNECTION_NO_BLOCK)) {
      auto c = std::make_unique<Conn>();
      c->ssl.reset(s);
      c->ip = ip;
      SSL_set_blocking_mode(s, 0);
      SSL_set_event_handling_mode(s, SSL_VALUE_EVENT_HANDLING_MODE_EXPLICIT);
      SSL_set_default_stream_mode(s, SSL_DEFAULT_STREAM_MODE_NONE);
      (void)!SSL_set_incoming_stream_policy(s, SSL_INCOMING_STREAM_POLICY_ACCEPT, 0);
      if (conns.size() >= o.max_connections) {
        SSL_SHUTDOWN_EX_ARGS a{};
        a.quic_error_code = 1;
        a.quic_reason = "too many connections";
        SSL_shutdown_ex(s, SSL_SHUTDOWN_FLAG_RAPID | SSL_SHUTDOWN_FLAG_NO_BLOCK, &a, sizeof a);
        SSL_handle_events(listener.get());
        continue;
      }
      conns.push_back(std::move(c));
    }
    ERR_clear_error();
    open = conns.size();
  }

  bool read_socket() {
    char buf[kMaxDgram * 2];
    bool any = false;
    for (int i = 0; i < 256; ++i) {
      sockaddr_storage from{};
      socklen_t len = sizeof from;
      auto n = ::recvfrom(fd.fd, buf, sizeof buf, 0, reinterpret_cast<sockaddr*>(&from), &len);
      if (n < 0) break;
      auto ip = ip_of(from);
      if (!n || (o.allow && !o.allow(ip)) || !to_bio(from, peer.get())) continue;
      BIO_MSG m{};
      m.data = buf;
      m.data_len = static_cast<std::size_t>(n);
      m.local = peer.get();
      std::size_t done = 0;
      BIO_sendmmsg(wire.get(), &m, sizeof m, 1, 0, &done);
      any = true;
      // Long header = handshake packet, which may open a connection. Handled alone, so
      // that a new connection is known to come from this packet's sender.
      if (buf[0] & 0x80) {
        SSL_handle_events(listener.get());
        accept_new(ip);
      }
    }
    ERR_clear_error();
    return any;
  }

  // Returns true when anything was read or written.
  bool pump() {
    bool moved = false;
    for (std::size_t i = 0; i < conns.size();) {
      auto& c = *conns[i];
      bool dead = conn_dead(c.ssl.get());
      if (!c.ready && !dead) {
        if (SSL_is_init_finished(c.ssl.get())) {
          c.ready = true;
          c.subject = subject_of(c.ssl.get());
        } else {
          SSL_do_handshake(c.ssl.get());
          ERR_clear_error();
          if (Clock::now() - c.since > std::chrono::seconds(10)) dead = true;
        }
      }
      if (c.ready && !dead) {
        while (SSL* s = SSL_accept_stream(c.ssl.get(), SSL_ACCEPT_STREAM_NO_BLOCK)) {
          if (SSL_get_stream_type(s) != SSL_STREAM_TYPE_BIDI) {
            SSL_free(s);
            continue;
          }
          SSL_set_mode(s, SSL_MODE_ENABLE_PARTIAL_WRITE | SSL_MODE_ACCEPT_MOVING_WRITE_BUFFER);
          auto l = std::make_unique<Lane>();
          l->ssl.reset(s);
          l->pipe = std::make_shared<quic::Pipe>();
          l->pipe->peer_ip = c.ip;
          l->pipe->subject = c.subject;
          l->pipe->wake = [w = waker] { w->poke(); };
          o.on_stream(l->pipe);
          c.lanes.push_back(std::move(l));
          moved = true;
        }
        ERR_clear_error();
      }
      std::erase_if(c.lanes, [&](auto& l) {
        if (!l->pump(dead, moved)) return false;
        l->pipe->finish();
        return true;
      });
      if (dead) {
        conns.erase(conns.begin() + static_cast<std::ptrdiff_t>(i));
        open = conns.size();
      } else {
        ++i;
      }
    }
    return moved;
  }

  void run() {
    log::set_thread_service("quic-listener");
    while (!stop) {
      read_socket();
      SSL_handle_events(listener.get());
      bool moved = pump();
      if (moved) SSL_handle_events(listener.get());  // packets for what was just written
      flush_wire();
      ERR_clear_error();
      if (moved) {  // there may be more; look at the socket without sleeping
        waker->clear();
        continue;
      }
      pollfd p[2] = {{fd.fd, static_cast<short>(POLLIN | (backlog.empty() ? 0 : POLLOUT)), 0}, {waker->ev.fd, POLLIN, 0}};
      ::poll(p, 2, timeout_ms(listener.get(), 1000));
      if (p[1].revents) waker->clear();
    }
    for (auto& c : conns) {
      for (auto& l : c->lanes) {
        bool m = false;
        l->pump(false, m);  // last words (e.g. "node is draining")
        l->pipe->finish();
      }
      SSL_SHUTDOWN_EX_ARGS a{};
      a.quic_reason = "listener stopped";
      SSL_shutdown_ex(c->ssl.get(), SSL_SHUTDOWN_FLAG_RAPID | SSL_SHUTDOWN_FLAG_NO_BLOCK, &a, sizeof a);
    }
    SSL_handle_events(listener.get());
    flush_wire();
    conns.clear();
    ERR_clear_error();
  }
};

Result<std::unique_ptr<QuicServer>> QuicServer::start(QuicServerOptions o) {
  auto i = std::make_unique<Impl>();
  i->o = std::move(o);
  auto fail = [](std::string m) { return err(Errc::unavailable, "quic: " + std::move(m)); };
  ERR_clear_error();
  i->ctx.reset(SSL_CTX_new(OSSL_QUIC_server_method()));
  auto* ctx = i->ctx.get();
  if (!ctx) return fail(ssl_error("context"));
  if (SSL_CTX_use_certificate_chain_file(ctx, i->o.cert.c_str()) != 1) return fail(ssl_error("certificate"));
  if (SSL_CTX_use_PrivateKey_file(ctx, i->o.key.c_str(), SSL_FILETYPE_PEM) != 1) return fail(ssl_error("private key"));
  if (!i->o.ca.empty() && SSL_CTX_load_verify_locations(ctx, i->o.ca.c_str(), nullptr) != 1) return fail(ssl_error("ca"));
  if (i->o.verify_client) SSL_CTX_set_verify(ctx, SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT, nullptr);
  SSL_CTX_set_alpn_select_cb(ctx, alpn_select, nullptr);

  boost::system::error_code ec;
  auto addr = asio::ip::make_address(i->o.host, ec);
  if (ec) return fail("bad listen address " + i->o.host);
  asio::ip::udp::endpoint ep(addr, i->o.port);
  i->fd = Fd(::socket(ep.protocol().family(), SOCK_DGRAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0));
  if (i->fd.fd < 0 || ::bind(i->fd.fd, ep.data(), static_cast<socklen_t>(ep.size())) != 0)
    return fail(std::format("bind {}:{}: {}", i->o.host, i->o.port, std::strerror(errno)));
  big_buffers(i->fd.fd);
  sockaddr_storage ss{};
  socklen_t len = sizeof ss;
  ::getsockname(i->fd.fd, reinterpret_cast<sockaddr*>(&ss), &len);
  i->port = ntohs(ss.ss_family == AF_INET ? reinterpret_cast<sockaddr_in&>(ss).sin_port : reinterpret_cast<sockaddr_in6&>(ss).sin6_port);

  BIO *mine = nullptr, *theirs = nullptr;
  if (!BIO_new_bio_dgram_pair(&mine, kPairBuffer, &theirs, kPairBuffer)) return fail(ssl_error("datagram pair"));
  i->wire.reset(mine);
  const auto caps = BIO_DGRAM_CAP_HANDLES_DST_ADDR | BIO_DGRAM_CAP_PROVIDES_SRC_ADDR | BIO_DGRAM_CAP_HANDLES_SRC_ADDR | BIO_DGRAM_CAP_PROVIDES_DST_ADDR;
  BIO_dgram_set_caps(mine, caps);
  BIO_dgram_set_caps(theirs, caps);
  if (!BIO_dgram_set_local_addr_enable(mine, 1)) {
    BIO_free(theirs);
    return fail(ssl_error("datagram pair addresses"));
  }
  // source addresses are validated with a Retry before any connection state exists
  i->listener.reset(SSL_new_listener(ctx, 0));
  if (!i->listener) {
    BIO_free(theirs);
    return fail(ssl_error("listener"));
  }
  SSL_set_bio(i->listener.get(), theirs, theirs);
  SSL_set_blocking_mode(i->listener.get(), 0);
  SSL_set_event_handling_mode(i->listener.get(), SSL_VALUE_EVENT_HANDLING_MODE_EXPLICIT);
  if (!SSL_listen(i->listener.get())) return fail(ssl_error("listen"));
  i->th = std::thread([p = i.get()] { p->run(); });
  return std::unique_ptr<QuicServer>(new QuicServer(std::move(i)));
}

QuicServer::QuicServer(std::unique_ptr<Impl> i) : impl_(std::move(i)) {}
QuicServer::~QuicServer() {
  impl_->stop = true;
  impl_->waker->poke();
  if (impl_->th.joinable()) impl_->th.join();
}
std::uint16_t QuicServer::port() const { return impl_->port; }
std::size_t QuicServer::connections() const { return impl_->open; }

// ------------------------------------------------------------------ client
struct QuicClient::Impl {
  QuicClientOptions o;
  CtxPtr ctx;
  Fd fd;
  SslPtr conn;
  Lane lane;
  std::shared_ptr<Waker> waker = std::make_shared<Waker>();
  std::atomic<bool> stop{false};
  std::thread th;

  void run() {
    auto heard = Clock::now();          // last packet from the server
    std::optional<Clock::time_point> asked;  // data sent that nothing answered yet
    while (true) {
      pollfd p[2] = {{fd.fd, POLLIN, 0}, {waker->ev.fd, POLLIN, 0}};
      int wait = std::min(timeout_ms(conn.get(), 1000), asked ? 50 : 1000);
      ::poll(p, 2, stop ? 0 : wait);
      if (p[1].revents) waker->clear();
      if (p[0].revents & POLLIN) heard = Clock::now(), asked.reset();
      bool stopping = stop;  // read before pumping: what was queued before it is sent
      SSL_handle_events(conn.get());
      bool dead = conn_dead(conn.get());
      bool more = true, sent = false, done = false;
      while (more && !done) {
        more = false;
        done = lane.pump(dead, more);
        if (more) {
          sent = true;
          SSL_handle_events(conn.get());
        }
      }
      ERR_clear_error();
      if (sent && !asked) asked = Clock::now();
      if (asked && *asked < heard) asked.reset();
      if (o.dead_peer_timeout.count() > 0 && asked && Clock::now() - *asked > o.dead_peer_timeout) dead = true;
      if (done || dead || stopping) break;
    }
    lane.pipe->finish();
    SSL_SHUTDOWN_EX_ARGS a{};
    // Not RAPID: what is still in OpenSSL's send buffer goes out first (bounded below).
    auto until = Clock::now() + std::chrono::milliseconds(500);
    while (!conn_dead(conn.get()) && Clock::now() < until) {
      if (SSL_shutdown_ex(conn.get(), SSL_SHUTDOWN_FLAG_NO_BLOCK, &a, sizeof a) != 0) break;
      SSL_handle_events(conn.get());
      SSL_CONN_CLOSE_INFO info{};
      if (SSL_get_conn_close_info(conn.get(), &info, sizeof info) == 1) break;
      pollfd q{fd.fd, POLLIN, 0};
      ::poll(&q, 1, std::min(20, timeout_ms(conn.get(), 20)));
    }
    ERR_clear_error();
  }
};

Result<std::unique_ptr<QuicClient>> QuicClient::connect(QuicClientOptions o) {
  auto i = std::make_unique<Impl>();
  i->o = std::move(o);
  auto fail = [](std::string m) { return err(Errc::unavailable, "quic: " + std::move(m)); };
  ERR_clear_error();
  i->ctx.reset(SSL_CTX_new(OSSL_QUIC_client_method()));
  auto* ctx = i->ctx.get();
  if (!ctx) return fail(ssl_error("context"));
  if (i->o.ca.empty() ? SSL_CTX_set_default_verify_paths(ctx) != 1 : SSL_CTX_load_verify_locations(ctx, i->o.ca.c_str(), nullptr) != 1)
    return fail(ssl_error("ca"));
  if (!i->o.cert.empty() && (SSL_CTX_use_certificate_chain_file(ctx, i->o.cert.c_str()) != 1 ||
                             SSL_CTX_use_PrivateKey_file(ctx, i->o.key.c_str(), SSL_FILETYPE_PEM) != 1))
    return fail(ssl_error("client certificate"));
  SSL_CTX_set_verify(ctx, i->o.verify ? SSL_VERIFY_PEER : SSL_VERIFY_NONE, nullptr);

  addrinfo hints{}, *res = nullptr;
  hints.ai_socktype = SOCK_DGRAM;
  if (int rc = ::getaddrinfo(i->o.host.c_str(), std::to_string(i->o.port).c_str(), &hints, &res)) return fail(gai_strerror(rc));
  std::unique_ptr<addrinfo, decltype(&freeaddrinfo)> guard(res, freeaddrinfo);
  // UDP cannot tell a closed port at connect: every address gets its share of the time.
  std::size_t count = 0;
  for (auto* a = res; a; a = a->ai_next) ++count;
  auto deadline = Clock::now();
  std::string last = "no address";
  boost::system::error_code not_ip;
  (void)asio::ip::make_address(i->o.host, not_ip);
  for (auto* a = res; a; a = a->ai_next) {
    deadline = Clock::now() + i->o.connect_timeout / count;
    i->conn.reset();
    i->fd = Fd(::socket(a->ai_family, SOCK_DGRAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0));
    if (i->fd.fd < 0 || ::connect(i->fd.fd, a->ai_addr, a->ai_addrlen) != 0) {
      last = std::strerror(errno);
      continue;
    }
    big_buffers(i->fd.fd);
    i->conn.reset(SSL_new(ctx));
    auto* c = i->conn.get();
    BIO* b = BIO_new_dgram(i->fd.fd, BIO_NOCLOSE);
    if (!c || !b) return fail(ssl_error("setup"));
    sockaddr_storage ss{};
    std::memcpy(&ss, a->ai_addr, a->ai_addrlen);
    AddrPtr peer(BIO_ADDR_new());
    to_bio(ss, peer.get());
    BIO_ctrl_set_connected(b, peer.get());
    SSL_set_bio(c, b, b);
    SSL_set_blocking_mode(c, 0);
    SSL_set_default_stream_mode(c, SSL_DEFAULT_STREAM_MODE_NONE);
    SSL_set_alpn_protos(c, kAlpn, sizeof kAlpn);
    if (not_ip) {
      SSL_set_tlsext_host_name(c, i->o.host.c_str());
      if (i->o.verify) SSL_set1_host(c, i->o.host.c_str());
    } else if (i->o.verify) {
      X509_VERIFY_PARAM_set1_ip_asc(SSL_get0_param(c), i->o.host.c_str());
    }
    if (!SSL_set1_initial_peer_addr(c, peer.get())) return fail(ssl_error("peer address"));
    for (;;) {
      ERR_clear_error();
      int rc = SSL_connect(c);
      if (rc == 1) break;
      auto e = SSL_get_error(c, rc);
      if (e != SSL_ERROR_WANT_READ && e != SSL_ERROR_WANT_WRITE) {
        auto v = SSL_get_verify_result(c);
        last = v != X509_V_OK ? std::string("certificate: ") + X509_verify_cert_error_string(v) : ssl_error("handshake");
        i->conn.reset();
        break;
      }
      auto left = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - Clock::now()).count();
      if (left <= 0) {
        last = "handshake timed out";
        i->conn.reset();
        break;
      }
      pollfd p{i->fd.fd, POLLIN, 0};
      ::poll(&p, 1, std::min<int>(timeout_ms(c, 1000), static_cast<int>(left)));
      SSL_handle_events(c);
    }
    if (i->conn) break;
  }
  if (!i->conn) return fail(last);
  SSL_set_event_handling_mode(i->conn.get(), SSL_VALUE_EVENT_HANDLING_MODE_EXPLICIT);
  i->lane.ssl.reset(SSL_new_stream(i->conn.get(), 0));
  if (!i->lane.ssl) return fail(ssl_error("stream"));
  SSL_set_mode(i->lane.ssl.get(), SSL_MODE_ENABLE_PARTIAL_WRITE | SSL_MODE_ACCEPT_MOVING_WRITE_BUFFER);
  i->lane.pipe = std::make_shared<quic::Pipe>();
  i->lane.pipe->wake = [w = i->waker] { w->poke(); };
  i->th = std::thread([p = i.get()] { p->run(); });
  return std::unique_ptr<QuicClient>(new QuicClient(std::move(i)));
}

QuicClient::QuicClient(std::unique_ptr<Impl> i) : impl_(std::move(i)) {}
QuicClient::~QuicClient() {
  impl_->stop = true;
  impl_->waker->poke();
  if (impl_->th.joinable()) impl_->th.join();
  impl_->lane.ssl.reset();  // before its connection
}
std::shared_ptr<quic::Pipe> QuicClient::pipe() const { return impl_->lane.pipe; }

#else  // no QUIC in this OpenSSL

struct QuicServer::Impl {};
struct QuicClient::Impl {};
Result<std::unique_ptr<QuicServer>> QuicServer::start(QuicServerOptions) { return err(Errc::unavailable, quic::kUnsupported); }
QuicServer::QuicServer(std::unique_ptr<Impl> i) : impl_(std::move(i)) {}
QuicServer::~QuicServer() = default;
std::uint16_t QuicServer::port() const { return 0; }
std::size_t QuicServer::connections() const { return 0; }
Result<std::unique_ptr<QuicClient>> QuicClient::connect(QuicClientOptions) { return err(Errc::unavailable, quic::kUnsupported); }
QuicClient::QuicClient(std::unique_ptr<Impl> i) : impl_(std::move(i)) {}
QuicClient::~QuicClient() = default;
std::shared_ptr<quic::Pipe> QuicClient::pipe() const { return nullptr; }

#endif

}  // namespace rstratix::net
