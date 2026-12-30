#include "rstratix/common/exec.hpp"
#include "rstratix/storage/sync.hpp"
#include "rstratix/net/read_wait.hpp"
#include "rstratix/net/tcp_server.hpp"
#include "rstratix/net/session.hpp"
#include "rstratix/net/udp_server.hpp"
#include "rstratix/node/replication.hpp"

#include <openssl/x509.h>

#include <boost/asio/experimental/awaitable_operators.hpp>
#include <unordered_map>

#include "rstratix/broker/admin.hpp"
#include "rstratix/cache/resp.hpp"
#include "rstratix/broker/subject.hpp"
#include "rstratix/common/clock.hpp"
#include "rstratix/common/ids.hpp"
#include "rstratix/broker/connections.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/common/metrics.hpp"
#include "rstratix/kafka/async.hpp"
#include "rstratix/net/protocol.hpp"
#include "rstratix/ops/sysinfo.hpp"
#include "rstratix/ops/trace.hpp"
#include <sched.h>

namespace rstratix::net {

namespace json = boost::json;
using asio::awaitable;
using asio::use_awaitable;
using tcp = asio::ip::tcp;
using proto::Op;

namespace {
auto& m_conn_total = metrics::Registry::global().counter("rstratix_connections_total", "", "Accepted client connections");
auto& m_conn_open = metrics::Registry::global().gauge("rstratix_connections", "", "Open client connections");
auto& m_bytes_in = metrics::Registry::global().counter("rstratix_net_bytes_in_total", "", "Bytes received");
auto& m_bytes_out = metrics::Registry::global().counter("rstratix_net_bytes_out_total", "", "Bytes sent");
auto& m_slow = metrics::Registry::global().counter("rstratix_slow_consumers_total", "", "Slow consumer events");
auto& m_cache_cmds = metrics::Registry::global().counter("rstratix_cache_commands_total", "", "Cache commands executed (Redis protocol)");
auto& m_cache_loops = metrics::Registry::global().gauge("rstratix_cache_threads", "", "Event loops in use for Redis-protocol connections");
auto& m_cache_conns = metrics::Registry::global().gauge("rstratix_cache_connections", "", "Open Redis-protocol connections");
auto& m_bp_waits = metrics::Registry::global().counter("rstratix_publish_backpressure_waits_total", "",
                                                        "Publishes held back until a congested subscriber drained");
auto& m_bp_timeouts = metrics::Registry::global().counter("rstratix_publish_backpressure_timeouts_total", "",
                                                           "Subscribers that did not drain within subscriber_backpressure_ms");
}  // namespace

void ServerLimits::refresh(const Config& c) {
  max_payload = c.max_payload;
  max_pending = c.max_pending_bytes;
  zero_copy_min = c.zero_copy_min_bytes;
  subscriber_backpressure_ms = c.subscriber_backpressure_ms;
  max_connections = c.max_connections;
  max_subscriptions = c.max_subscriptions;
  publish_rate = c.publish_rate;
  publish_burst = c.publish_burst ? c.publish_burst : c.publish_rate;
  drop_slow = c.slow_consumer_policy == "drop";
  nodelay = c.tcp_nodelay;
  sndbuf = c.socket_send_buffer;
  rcvbuf = c.socket_recv_buffer;
  read_buffer = std::max<std::size_t>(4096, c.read_buffer_bytes);
}

std::string peer_subject(SSL* ssl) {
  if (!ssl) return {};
  X509* cert = SSL_get1_peer_certificate(ssl);
  if (!cert) return {};
  BIO* bio = BIO_new(BIO_s_mem());
  X509_NAME_print_ex(bio, X509_get_subject_name(cert), 0, XN_FLAG_RFC2253);
  char* data = nullptr;
  auto n = BIO_get_mem_data(bio, &data);
  std::string s(data, static_cast<std::size_t>(n));
  BIO_free(bio);
  X509_free(cert);
  return s;
}

// The listeners keep one context for good. What it hands out is replaced at the first message
// of a handshake: that needs no lock around handshakes that are running.
namespace {
struct ServerTls {
  std::string cert, key, ca;
  bool verify_client;
  asio::ssl::context front{asio::ssl::context::tls_server};
  std::mutex mu;
  std::shared_ptr<asio::ssl::context> current;

  void setup(asio::ssl::context& ctx) const {
    ctx.set_options(asio::ssl::context::default_workarounds | asio::ssl::context::no_sslv2 |
                    asio::ssl::context::no_sslv3 | asio::ssl::context::no_tlsv1 | asio::ssl::context::no_tlsv1_1);
    ctx.use_certificate_chain_file(cert);
    ctx.use_private_key_file(key, asio::ssl::context::pem);  // refuses the key of another certificate
    if (!ca.empty()) ctx.load_verify_file(ca);
    if (verify_client) ctx.set_verify_mode(asio::ssl::verify_peer | asio::ssl::verify_fail_if_no_peer_cert);
  }
  static int hello(SSL* ssl, int*, void* self) {
    auto& t = *static_cast<ServerTls*>(self);
    std::lock_guard lk(t.mu);
    if (t.current && !SSL_set_SSL_CTX(ssl, t.current->native_handle())) return SSL_CLIENT_HELLO_ERROR;
    return SSL_CLIENT_HELLO_SUCCESS;
  }
};
int tls_index() {  // not the "app data": Asio keeps its verify callback there, and deletes it
  static const int i = SSL_CTX_get_ex_new_index(0, nullptr, nullptr, nullptr, nullptr);
  return i;
}
ServerTls& tls_of(asio::ssl::context& ctx) {
  auto* t = static_cast<ServerTls*>(SSL_CTX_get_ex_data(ctx.native_handle(), tls_index()));
  if (!t) throw std::logic_error("not a context of make_server_tls");
  return *t;
}
}  // namespace

std::shared_ptr<asio::ssl::context> make_server_tls(const std::string& cert, const std::string& key,
                                                   const std::string& ca, bool verify_client) {
  auto t = std::shared_ptr<ServerTls>(new ServerTls{.cert = cert, .key = key, .ca = ca, .verify_client = verify_client});
  t->setup(t->front);
  SSL_CTX_set_ex_data(t->front.native_handle(), tls_index(), t.get());
  SSL_CTX_set_client_hello_cb(t->front.native_handle(), ServerTls::hello, t.get());
  return {t, &t->front};
}

void reload_server_tls(asio::ssl::context& ctx) {
  auto& t = tls_of(ctx);
  auto next = std::make_shared<asio::ssl::context>(asio::ssl::context::tls_server);
  t.setup(*next);
  std::lock_guard lk(t.mu);
  t.current = std::move(next);
}

std::int64_t tls_expiry(asio::ssl::context& ctx) {
  auto& t = tls_of(ctx);
  std::lock_guard lk(t.mu);
  auto* cert = SSL_CTX_get0_certificate((t.current ? *t.current : t.front).native_handle());
  int days = 0, secs = 0;
  if (!cert || !ASN1_TIME_diff(&days, &secs, nullptr, X509_get0_notAfter(cert))) return 0;
  return now_ms() / 1000 + days * 86'400ll + secs;
}

// Operation class of a binary-protocol op ("" = always allowed: CONNECT, PING).
std::string op_class(Op op) {
  switch (op) {
    case Op::PUB: case Op::PUB_EXCHANGE: case Op::PUB_STREAM: case Op::PUB_BATCH: case Op::PUB_TXN: case Op::PUB_MULTI: return "producer";
    case Op::PUB_QUEUE: case Op::PUB_QUEUE_BATCH: case Op::Q_ACK_BATCH: case Op::Q_CONSUME: case Op::Q_CANCEL: case Op::Q_ACK: case Op::Q_NACK: case Op::Q_TERM:
    case Op::Q_PROGRESS: case Op::Q_GET: case Op::Q_PREFETCH: case Op::Q_CANCEL_JOB: case Op::Q_PAUSE: return "task";
    case Op::SUB: case Op::UNSUB: case Op::FETCH: case Op::OFFSETS: case Op::G_JOIN: case Op::G_HEARTBEAT: case Op::G_LEAVE:
    case Op::G_COMMIT: case Op::G_OFFSET: return "consumer";
    case Op::ADMIN: return "management";
    default: return "";
  }
}

// ===================================================================== sessions
;

namespace {
// Subscriber backpressure: the subscribers that crossed half of max_pending_bytes during one
// synchronous publish call. A publishing session points it at its own list around the
// broker call (deliveries run inline on that thread, and nothing suspends in between).
thread_local std::vector<std::weak_ptr<SessionBase>>* t_congested = nullptr;
struct CongestionScope {
  std::vector<std::weak_ptr<SessionBase>>* prev;
  explicit CongestionScope(std::vector<std::weak_ptr<SessionBase>>& v) : prev(t_congested) { t_congested = &v; }
  ~CongestionScope() { t_congested = prev; }
  CongestionScope(const CongestionScope&) = delete;
  CongestionScope& operator=(const CongestionScope&) = delete;
};
}  // namespace

void batch_outcome(trace::Span& s, const std::vector<Result<std::uint64_t>>& res) {
  s.ok();
  for (auto& r : res)
    if (!r) return s.fail(r.error().message);
}

template <class Stream>
class Session final : public SessionBase {
  static constexpr bool kPlain = std::is_same_v<Stream, tcp::socket>;
  static constexpr bool kQuic = std::is_same_v<Stream, QuicStream>;
  static constexpr auto kReadTurn = std::chrono::milliseconds(1);
  static constexpr const char* kChannel = kPlain ? "tcp" : kQuic ? "quic" : "tls";

 public:
  Session(TcpServer& srv, Stream s)
      : srv_(srv), b_(srv.broker()), stream_(std::move(s)), signal_(stream_.get_executor()),
        owner_(b_.new_owner_id()) {
    signal_.expires_at(asio::steady_timer::time_point::max());
  }

  // A connection moved here from another session (a cache connection handed to a cache
  // event loop, see move_to): same connection id and statistics, and the bytes already read.
  struct Adopted {
    std::uint64_t owner;
    std::shared_ptr<ConnectionStats> conn;
    std::string peer, in;
    std::uint64_t slot = 0, epoch = 0;  // TcpServer::cache_home
    unsigned loop = 0;
    // from a session that was serving the cache already (auto mode moves connections)
    std::unique_ptr<cache::RespSession> resp;
    bool authed = false;
    auth::Principal principal;
  };
  Session(TcpServer& srv, Stream s, Adopted a)
      : srv_(srv), b_(srv.broker()), stream_(std::move(s)), signal_(stream_.get_executor()), owner_(a.owner) {
    signal_.expires_at(asio::steady_timer::time_point::max());
    conn_ = std::move(a.conn);
    peer_ = std::move(a.peer);
    pending_in_ = std::move(a.in);
    adopted_ = true;
    slot_ = a.slot;
    epoch_ = a.epoch;
    loop_ = a.loop;
    if (a.resp) {
      mode_ = Mode::resp;
      authed_ = a.authed;
      principal_ = std::move(a.principal);
      expires_ = principal_.expires_at_ms;
      resp_ = std::move(a.resp);
      resp_->set_hooks(resp_hooks());
    }
  }

  void start() {
    if (!adopted_) {
      if constexpr (kQuic) {
        peer_ = stream_.peer_ip();
      } else {
        boost::system::error_code ec;
        auto ep = lowest().remote_endpoint(ec);
        peer_ = ec ? std::string("?") : ep.address().to_string();
      }
      conn_ = b_.connections().open(owner_, kChannel, peer_);
      m_conn_total.inc();
    }
    srv_.register_session(owner_, weak_from_this());
    m_conn_open.add(1);
    auto self = std::static_pointer_cast<Session>(shared_from_this());
    asio::co_spawn(stream_.get_executor(), [self]() -> awaitable<void> { co_await self->run(); }, asio::detached);
  }

  ~Session() override {
    m_conn_open.add(-1);
    if (resp_) m_cache_conns.add(-1);
  }

  void close() override { close_with("server closed connection"); }

  void close_with(std::string reason) override {
    auto self = std::static_pointer_cast<Session>(shared_from_this());
    asio::post(stream_.get_executor(), [self, reason = std::move(reason)]() mutable {
      if (self->migrated_) {  // the connection has moved meanwhile
        if (auto n = self->successor_.lock()) n->close_with(std::move(reason));
        return;
      }
      if (self->close_reason_.empty()) self->close_reason_ = reason;
      self->do_close();
    });
  }

  std::int64_t expires_at() const override { return expires_.load(); }

  std::size_t pending_bytes() override {
    std::lock_guard lk(out_mu_);
    return closed_out_ ? 0 : out_buf_.size() + out_ref_bytes_ + writing_bytes_;
  }

  // Closes the session if its credentials were revoked or expired (token sessions). On the
  // session's own strand: another CONNECT may be replacing them.
  void revalidate() override {
    if (!authed_) return;
    asio::post(stream_.get_executor(), [self = std::static_pointer_cast<Session>(shared_from_this())] {
      if (self->migrated_) {
        if (auto n = self->successor_.lock()) n->revalidate();
        return;
      }
      if (self->closed_ || self->srv_.principal_valid(self->principal_)) return;
      log::emit(log::Level::warn, "auth", "closing session: access token revoked or expired",
                {{"connection", std::to_string(self->owner_)}, {"principal", self->principal_.name}, {"token_id", self->principal_.token_id}});
      if (self->close_reason_.empty()) self->close_reason_ = "token revoked or expired";
      self->do_close();
    });
  }

 private:
  // ------------------------------------------------------------- lifecycle
  awaitable<void> run() {
    auto self = std::static_pointer_cast<Session>(shared_from_this());
    try {
      if constexpr (kQuic) {
        tls_subject_ = stream_.tls_subject();
      } else if constexpr (!kPlain) {
        co_await stream_.async_handshake(asio::ssl::stream_base::server, use_awaitable);
        tls_subject_ = peer_subject(stream_.native_handle());
      }
      asio::co_spawn(stream_.get_executor(), [self]() -> awaitable<void> { co_await self->writer(); }, asio::detached);
      co_await reader();
      co_await drain(std::chrono::seconds(1));  // protocol-level close: deliver the final ERR first
    } catch (const boost::system::system_error& e) {
      if (close_reason_.empty())
        close_reason_ = e.code() == asio::error::eof ? "client closed connection" : e.code().message();
      if (e.code() != asio::error::eof && e.code() != asio::error::operation_aborted &&
          e.code() != asio::error::connection_reset)
        log::debug("connection {}: {}", owner_, e.what());
    } catch (const std::exception& e) {
      if (close_reason_.empty()) close_reason_ = std::string("protocol error: ") + e.what();
      log::emit(log::Level::warn, "protocol", "protocol error, closing connection",
                {{"connection", std::to_string(owner_)}, {"remote", peer_}, {"error", e.what()}});
    }
    do_close();
  }

  void do_close() {
    if (closed_) return;
    closed_ = true;
    push_closed_.store(true, std::memory_order_relaxed);
    if (migrated_) {  // the connection lives on in its new session: only end this one's writer
      signal_.cancel();
      return;
    }
    if constexpr (kQuic) {
      stream_.close();
    } else {
      boost::system::error_code ec;
      lowest().shutdown(tcp::socket::shutdown_both, ec);
      lowest().close(ec);
    }
    signal_.cancel();
    b_.on_disconnect(owner_);
    if (!tenant_counted_.empty()) b_.tenants().on_disconnect(tenant_counted_), tenant_counted_.clear();
    {
      std::lock_guard lk(out_mu_);
      if (meter_) meter_->buffered.fetch_sub(std::exchange(metered_, 0), std::memory_order_relaxed), meter_.reset();
    }
    srv_.unregister_session(owner_);
    b_.connections().close(owner_, close_reason_.empty() ? "closed" : close_reason_);
  }

  awaitable<void> drain(std::chrono::milliseconds max) {
    auto deadline = std::chrono::steady_clock::now() + max;
    asio::steady_timer t(stream_.get_executor());
    while (!closed_ && std::chrono::steady_clock::now() < deadline) {
      {
        std::lock_guard lk(out_mu_);
        if (out_buf_.empty() && !writing_) co_return;
      }
      t.expires_after(std::chrono::milliseconds(2));
      boost::system::error_code ec;
      co_await t.async_wait(asio::redirect_error(use_awaitable, ec));
    }
  }

  auto& lowest() {
    if constexpr (std::is_same_v<Stream, tcp::socket>) return stream_;
    else return stream_.lowest_layer();
  }

  // ------------------------------------------------------------- outbound path
  // Only inside a send_encoded / send_frames fill (out_mu_ held): the bytes follow what
  // the fill has written so far.
  void add_ref_locked(std::shared_ptr<const void> keep, std::string_view bytes) {
    out_refs_.push_back({out_buf_.size(), std::move(keep), bytes});
    out_ref_bytes_ += bytes.size();
  }
  // Keeps the tenant's count of unsent bytes in step with this session's.
  void note_buffered_locked() {
    if (!meter_) return;
    auto now = static_cast<std::int64_t>(out_buf_.size() + out_ref_bytes_ + writing_bytes_);
    if (now != metered_) meter_->buffered.fetch_add(now - std::exchange(metered_, now), std::memory_order_relaxed);
  }
  // A subscriber delivery left more than half of max_pending_bytes waiting to be written:
  // tell the publishing session (if any) to wait for this subscriber before reading on.
  void note_congestion_locked(std::size_t max) {
    if (!t_congested || !max || bp_ignored.load(std::memory_order_relaxed)) return;
    if (out_buf_.size() + out_ref_bytes_ + writing_bytes_ <= max / 2) return;
    if (!srv_.limits().subscriber_backpressure_ms.load(std::memory_order_relaxed)) return;
    std::weak_ptr<SessionBase> me = weak_from_this();
    auto& v = *t_congested;
    if (!v.empty() && !v.back().owner_before(me) && !me.owner_before(v.back())) return;
    v.push_back(std::move(me));
  }
  // encode_message, with a large payload of a shared message queued by reference.
  void encode_message_locked(Writer& w, const Message& m, const std::shared_ptr<const Message>& shared) {
    // zero_copy_min_bytes: written from the shared message instead of being copied into
    // the output buffer (one copy fewer per subscriber, no buffer regrowth)
    auto min = srv_.limits().zero_copy_min.load(std::memory_order_relaxed);
    if (shared && min && m.payload.size() >= min) {
      encode_message_head(w, m);
      add_ref_locked(shared, m.payload);
    } else {
      encode_message(w, m);
    }
  }
  // Thread-safe: called from broker threads (deliveries) and the session strand.
  void send(Op op, std::uint32_t corr, std::string_view body, bool droppable = false) {
    send_encoded(op, corr, [&](Writer& w) { w.raw(body); }, droppable);
  }

  // Encodes `count` frames (fill(w, i) writes frame i's body) under one buffer lock and
  // one writer wake-up. A frame that would exceed max_pending is handled as in
  // send_encoded; with drop_slow, it and the rest of the batch are dropped.
  template <class Fill>
  void send_frames(Op op, std::size_t count, Fill&& fill, bool droppable = false) {
    bool schedule = false, overflow = false;
    {
      std::lock_guard lk(out_mu_);
      if (closed_out_) return;
      auto max = srv_.limits().max_pending.load(std::memory_order_relaxed);
      Writer w(out_buf_);
      std::size_t sent = 0;
      for (; sent < count; ++sent) {
        auto start = out_buf_.size();
        auto refs = out_refs_.size();
        auto ref_bytes = out_ref_bytes_;
        w.fixed<std::uint32_t>(0);  // length, patched below
        w.u8(static_cast<std::uint8_t>(op));
        w.fixed<std::uint32_t>(0);
        fill(w, sent);
        auto len = static_cast<std::uint32_t>(out_buf_.size() - start - 4 + (out_ref_bytes_ - ref_bytes));
        if constexpr (std::endian::native == std::endian::big) len = std::byteswap(len);
        std::memcpy(out_buf_.data() + start, &len, 4);
        if (max && out_buf_.size() + out_ref_bytes_ > max) {
          out_buf_.resize(start);
          out_refs_.resize(refs);
          out_ref_bytes_ = ref_bytes;
          m_slow.inc();
          if (!(droppable && srv_.limits().drop_slow.load(std::memory_order_relaxed))) overflow = closed_out_ = true;
          break;
        }
      }
      if (conn_) conn_->frames_out.fetch_add(sent, std::memory_order_relaxed);
      note_buffered_locked();
      if (!overflow && op == Op::MSG) note_congestion_locked(max);
      if (!overflow && !write_scheduled_ && !out_buf_.empty()) schedule = write_scheduled_ = true;
    }
    if (!overflow && !schedule) return;
    auto self = std::static_pointer_cast<Session>(shared_from_this());
    if (overflow) {
      log::emit(log::Level::warn, "flow-control", "slow consumer disconnected: outbound buffer exceeded max_pending_bytes",
                {{"connection", std::to_string(owner_)}, {"principal", principal_.name}, {"remote", peer_}});
      close_with("slow consumer (max_pending_bytes exceeded)");
    } else {
      asio::dispatch(stream_.get_executor(), [self] { self->signal_.cancel(); });
    }
  }

  // Encodes a frame directly into the outbound buffer (no intermediate body string);
  // the writer coroutine flushes everything queued with one write.
  template <class Fill>
  void send_encoded(Op op, std::uint32_t corr, Fill&& fill, bool droppable = false) {
    bool schedule = false, overflow = false;
    {
      std::lock_guard lk(out_mu_);
      if (closed_out_) return;
      auto max = srv_.limits().max_pending.load(std::memory_order_relaxed);
      if (conn_) conn_->frames_out.fetch_add(1, std::memory_order_relaxed);
      auto start = out_buf_.size();
      auto refs = out_refs_.size();
      auto ref_bytes = out_ref_bytes_;
      Writer w(out_buf_);
      w.fixed<std::uint32_t>(0);  // length, patched below
      w.u8(static_cast<std::uint8_t>(op));
      w.fixed(corr);
      fill(w);
      auto len = static_cast<std::uint32_t>(out_buf_.size() - start - 4 + (out_ref_bytes_ - ref_bytes));
      if constexpr (std::endian::native == std::endian::big) len = std::byteswap(len);
      std::memcpy(out_buf_.data() + start, &len, 4);
      if (max && out_buf_.size() + out_ref_bytes_ > max) {
        out_buf_.resize(start);
        out_refs_.resize(refs);
        out_ref_bytes_ = ref_bytes;
        m_slow.inc();
        if (droppable && srv_.limits().drop_slow.load(std::memory_order_relaxed)) return;
        overflow = true;
        closed_out_ = true;
      } else {
        note_buffered_locked();
        if (op == Op::MSG) note_congestion_locked(max);
        if (!write_scheduled_) schedule = write_scheduled_ = true;
      }
    }
    if (!overflow && !schedule) return;  // the writer is already scheduled: nothing else to do
    auto self = std::static_pointer_cast<Session>(shared_from_this());
    if (overflow) {
      log::emit(log::Level::warn, "flow-control", "slow consumer disconnected: outbound buffer exceeded max_pending_bytes",
                {{"connection", std::to_string(owner_)}, {"principal", principal_.name}, {"remote", peer_}});
      close_with("slow consumer (max_pending_bytes exceeded)");
    } else if (schedule) {
      // Inline when already on this session's strand (replies to its own requests);
      // otherwise queued to it (deliveries produced on another thread).
      asio::dispatch(stream_.get_executor(), [self] { self->signal_.cancel(); });
    }
  }

  awaitable<void> writer() {
    auto self = shared_from_this();
    std::string local;
    std::vector<OutRef> refs;
    std::vector<asio::const_buffer> bufs;
    while (!closed_) {
      {
        std::lock_guard lk(out_mu_);
        // Swapping hands the emptied previous buffer (capacity kept) back to out_buf_, so a busy
        // session reuses two buffers instead of growing a new one for every write.
        if (out_buf_.empty()) write_scheduled_ = false;
        else writing_bytes_ = out_buf_.size() + out_ref_bytes_, local.swap(out_buf_), refs.swap(out_refs_), out_ref_bytes_ = 0;
        writing_ = !local.empty();
      }
      if (local.empty()) {
        // Nothing to write. Buffers grown by a burst are kept while the session stays busy and
        // released after one idle second, so idle sessions keep no write buffer.
        bool held = local.capacity() > 4096;
        if (!held) {
          std::lock_guard lk(out_mu_);
          held = out_buf_.capacity() > 4096;
        }
        if (held) signal_.expires_after(std::chrono::seconds(1));
        boost::system::error_code ec;
        co_await signal_.async_wait(asio::redirect_error(use_awaitable, ec));
        if (held) {
          if (!ec) {  // the second passed without a new frame
            std::string().swap(local);
            std::lock_guard lk(out_mu_);
            if (out_buf_.empty()) std::string().swap(out_buf_);
          }
          signal_.expires_at(asio::steady_timer::time_point::max());
        }
        continue;
      }
      boost::system::error_code ec;
      std::size_t n;
      if (refs.empty()) {
        n = co_await asio::async_write(stream_, asio::buffer(local), asio::redirect_error(use_awaitable, ec));
      } else {  // gather: buffer pieces interleaved with the referenced payloads
        bufs.clear();
        std::size_t at = 0;
        for (auto& r : refs) {
          if (r.at > at) bufs.emplace_back(local.data() + at, r.at - at);
          bufs.emplace_back(r.bytes.data(), r.bytes.size());
          at = r.at;
        }
        if (at < local.size()) bufs.emplace_back(local.data() + at, local.size() - at);
        n = co_await asio::async_write(stream_, bufs, asio::redirect_error(use_awaitable, ec));
        refs.clear();  // releases the messages
      }
      if (ec) {
        do_close();
        co_return;
      }
      m_bytes_out.inc(n);
      if (conn_) conn_->bytes_out.fetch_add(n, std::memory_order_relaxed);
      local.clear();  // capacity kept while busy (released above once the session goes idle)
      if (refs.capacity() > 64) std::vector<OutRef>().swap(refs);
      {
        std::lock_guard lk(out_mu_);
        writing_ = false;
        writing_bytes_ = 0;
        note_buffered_locked();
        if (bp_ignored.load(std::memory_order_relaxed)) {  // drained again: publishers wait for it again
          auto max = srv_.limits().max_pending.load(std::memory_order_relaxed);
          if (!max || out_buf_.size() + out_ref_bytes_ <= max / 4) bp_ignored.store(false, std::memory_order_relaxed);
        }
      }
    }
  }

  void reply_ok(std::uint32_t corr, std::string_view body = {}) {
    if (corr) send(Op::OK, corr, body);
  }
  void reply_err(std::uint32_t corr, const Error& e) {
    std::string b;
    Writer w(b);
    // A replica that is still joining, or was removed, cannot say that something does not exist.
    if (auto* R = e.code == Errc::not_found && (e.message.starts_with("unknown queue") || e.message.starts_with("unknown stream")) ? srv_.replication() : nullptr;
        R && R->outside())
      proto::encode_error(w, Errc::unavailable, "not_leader: this node is not a replica of the cluster (yet); retry at another one (" + e.message + ")");
    else
      proto::encode_error(w, e.code, e.message);
    send(Op::ERR, corr, b);
  }
  void reply_json(std::uint32_t corr, const json::value& v) { reply_ok(corr, json::serialize(v)); }

  // ------------------------------------------------------------- inbound path
  // Idle connections hold no read buffer ("zero-buffer read"): plain TCP sessions wait
  // for readability, then drain the socket into a per-thread buffer and keep only the
  // bytes of incomplete frames. Memory per idle connection is then independent of
  // read_buffer_bytes. TLS sessions need a buffer owned by the TLS layer and keep one.
  awaitable<void> reader() {
    std::string in = std::move(pending_in_);
    if constexpr (std::is_same_v<Stream, tcp::socket>) {
      stream_.non_blocking(true);
      enable_inq(stream_.native_handle());
      if (!in.empty() && !co_await consume(in)) co_return;  // bytes read before an adoption
      bool bulk = false;  // the last read was a large one
      for (;;) {
        // Small requests: everything has been read at this point, which is what ReadWait asks for.
        // For a bulk stream its system call less does not count, and the plain wait is faster.
        if (bulk) co_await stream_.async_wait(tcp::socket::wait_read, use_awaitable);
        else co_await read_wait_.async_wait(stream_, use_awaitable);
        auto turn = std::chrono::steady_clock::now();
        // A client that sends without a pause always has more to read: after kReadTurn the other
        // connections and the timers of this thread get their turn.
        auto over = [&] { return std::chrono::steady_clock::now() - turn > kReadTurn; };
        for (;;) {
          boost::system::error_code ec;
          // A large frame is incomplete (its size was already checked against the limit by
          // consume): read the rest (zero_copy_min_bytes or more) straight into `in`, at
          // most 16 MiB of growth per read.
          // Saves the staging copy and the repeated regrowth of `in` for large payloads.
          if (mode_ != Mode::resp && in.size() >= 4) {
            std::size_t need = 4 + static_cast<std::size_t>(proto::peek_length(in));
            auto direct = srv_.limits().zero_copy_min.load(std::memory_order_relaxed);
            if (direct && need > in.size() && need - in.size() >= direct) {
              auto have = in.size(), want = std::min(need, have + (std::size_t{16} << 20));
              std::size_t n = 0;
              bool more = false;  // not needed: a bulk stream waits with the plain wait
              bulk = true;
              in.resize_and_overwrite(want, [&](char* p, std::size_t) {
                n = read_some_inq(stream_.native_handle(), p + have, want - have, more, ec);
                return have + (ec ? 0 : n);
              });
              if (ec == asio::error::would_block || ec == asio::error::try_again) break;
              if (ec) throw boost::system::system_error(ec);
              on_bytes_in(n);
              if (in.size() < 4 + proto::peek_length(in)) {
                if (n < want - have) break;  // drained the socket: wait for more
                continue;
              }
              if (!co_await consume(in)) co_return;
              if (over()) {
                co_await asio::post(stream_.get_executor(), use_awaitable);
                turn = std::chrono::steady_clock::now();
              }
              continue;
            }
          }
          auto& buf = thread_read_buffer(srv_.limits().read_buffer.load());
          bool more = false;
          auto n = read_some_inq(stream_.native_handle(), buf.data(), buf.size(), more, ec);
          if (ec == asio::error::would_block || ec == asio::error::try_again) break;
          if (ec) throw boost::system::system_error(ec);
          bulk = n >= kBulkRead;
          if (bulk) more = n == buf.size();  // filled the buffer: probably more queued
          on_bytes_in(n);
          in.append(buf.data(), n);  // copy out before any suspension reuses the buffer
          if (mode_ == Mode::resp) {  // cache fast path: no coroutine unless the session must wait
            auto st = resp_step(in);
            if (st != RespStep::more && !co_await resp_finish(st, in)) co_return;
            if (closed_ || (srv_.cache_epoch() != epoch_ && rebalance(in))) co_return;
          } else if (!co_await consume(in)) {
            co_return;
          }
          if (!more) break;
          if (over()) {
            co_await asio::post(stream_.get_executor(), use_awaitable);
            turn = std::chrono::steady_clock::now();
          }
        }
        if (in.empty() && in.capacity() > 256) std::string().swap(in);
      }
    } else {
      std::vector<char> tmp(srv_.limits().read_buffer.load());
      for (;;) {
        auto n = co_await stream_.async_read_some(asio::buffer(tmp), use_awaitable);
        on_bytes_in(n);
        in.append(tmp.data(), n);
        if (!co_await consume(in)) co_return;
      }
    }
  }

  static std::vector<char>& thread_read_buffer(std::size_t want) {
    thread_local std::vector<char> buf;
    want = std::max<std::size_t>(want, 4096);
    if (buf.size() != want) buf.assign(want, 0);
    return buf;
  }

  const TcpServer::PolicySet& pols() {
    auto gen = srv_.policy_generation();
    if (!pol_ || gen != pol_gen_) {
      pol_ = srv_.policy_set();
      pol_gen_ = gen;
    }
    return *pol_;
  }

  void on_bytes_in(std::size_t n) {
    m_bytes_in.inc(n);
    if (conn_) {
      conn_->bytes_in.fetch_add(n, std::memory_order_relaxed);
      conn_->last_activity.store(now_ms(), std::memory_order_relaxed);
    }
  }

  // Parses and handles every complete frame in `in`; keeps the incomplete tail.
  // Returns false when the connection must close.
  awaitable<bool> consume(std::string& in) {
      if (mode_ != Mode::binary) {
        if (mode_ == Mode::unknown) {
          // Protocol detection on the first bytes. An RStratix connection starts with a CONNECT
          // frame: a little-endian length of at most 64 KiB, so bytes 2 and 3 are zero. A Redis
          // client starts with "*<n>\r\n" or an inline command ("PING\r\n"): never zero there.
          auto b0 = static_cast<unsigned char>(in[0]);
          bool maybe_resp = b0 == '*' || std::isalpha(b0);
          if (maybe_resp && in.size() < 4) co_return true;  // wait for the 4th byte
          if (maybe_resp && (in[2] != 0 || in[3] != 0)) {
            if (!b_.config().cache_enabled) {
              std::lock_guard lk(out_mu_);
              cache::reply::error(out_buf_, "ERR the cache is disabled on this node (cache_enabled = false)");
              if (!write_scheduled_) write_scheduled_ = true, signal_.cancel();
              close_reason_ = "redis protocol: cache disabled";
              co_return false;
            }
            if constexpr (std::is_same_v<Stream, tcp::socket>) {
              if (!adopted_) {  // continues on a cache event loop
                auto slot = srv_.cache_slot();
                if (move_to(srv_.cache_home(slot, true), slot, in)) co_return false;
              }
            }
            start_resp();
          } else {
            mode_ = Mode::binary;
          }
        }
        if (mode_ == Mode::resp) co_return co_await consume_resp(in);
      }
      std::size_t off = 0;
      for (;;) {
        std::string_view view(in);
        view.remove_prefix(off);
        if (view.size() >= 4) {
          auto len = proto::peek_length(view);
          std::size_t limit = 0;
          if (!authed_ && pols().policy("broker").mode == "required") limit = proto::kPreAuthMaxFrame;
          else if (auto mp = srv_.limits().max_payload.load(); mp) limit = mp + (1u << 20);
          if (limit && len > limit) {
            reply_err(0, {Errc::limit_exceeded, "frame exceeds limit"});
            co_return false;
          }
        }
        proto::FrameView f;
        auto used = proto::parse_frame(view, f);
        if (!used) break;
        if (conn_) conn_->frames_in.fetch_add(1, std::memory_order_relaxed);
        if (!co_await handle(f)) co_return false;
        if (!congested_.empty()) co_await wait_for_subscribers();
        off += used;
        if (closed_) co_return false;
      }
      in.erase(0, off);
      co_return true;
  }

  // ------------------------------------------------------------- Redis protocol (cache)
  // Moves this connection to a cache event loop (TcpServer::cache_home): the socket's
  // descriptor, the bytes read so far and the state of the Redis protocol go to a new
  // session there, which keeps the connection id. False (stay here) when the loops are off
  // or the socket cannot be released; true when this session is done with the connection.
  bool move_to(TcpServer::CacheHome home, std::uint64_t slot, std::string& in) {
    auto& ex = home.ex;
    if (!ex) return false;
    boost::system::error_code ec;
    auto proto = stream_.local_endpoint(ec).protocol();
    if (ec) return false;
    auto fd = stream_.release(ec);
    if (ec) return false;
    tcp::socket s(ex);
    s.assign(proto, fd, ec);
    if (ec) {  // the descriptor is already out of stream_: the connection ends here
      ::close(fd);
      close_reason_ = "cache connection could not be moved: " + ec.message();
      return true;
    }
    migrated_ = true;
    auto n = std::make_shared<Session<tcp::socket>>(srv_, std::move(s), Adopted{owner_, conn_, peer_, std::move(in), slot, home.epoch, home.loop, std::move(resp_), authed_, principal_});
    in.clear();
    successor_ = n;
    n->start();
    return true;
  }

  // Auto mode changed the number of loops: moves this connection when it belongs to another
  // one now. Only between requests, with every reply sent; a subscriber stays where it is
  // (publishers on other threads hold on to its session). True when it has moved.
  bool rebalance(std::string& in) {
    auto epoch = srv_.cache_epoch();
    if (epoch == epoch_ || !adopted_) return false;
    if (closed_ || !in.empty() || resp_->subscriptions(false) || resp_->subscriptions(true)) return false;
    {
      std::lock_guard lk(out_mu_);
      std::lock_guard pk(push_mu_);  // messages from before an UNSUBSCRIBE
      if (!out_buf_.empty() || writing_ || write_scheduled_ || closed_out_ || !push_buf_.empty()) return false;
    }
    auto home = srv_.cache_home(slot_, false);
    epoch_ = epoch;
    return home.ex && home.loop != loop_ && move_to(std::move(home), slot_, in);
  }

  cache::RespSession::Hooks resp_hooks() {
    cache::RespSession::Hooks h;
    h.client_id = owner_;
    h.peer = peer_;
    h.authenticate = [this](const std::string& user, const std::string& pass, std::string& error) -> std::optional<auth::Principal> {
      auth::Credentials c;
      if (user.empty()) c.token = pass;  // AUTH <token>
      else c.user = user, c.password = pass;
      c.tls_subject = tls_subject_;
      c.peer_ip = peer_;
      c.channel = "resp";
      c.surface = "broker";
      std::string method = !c.token.empty() ? "token" : "password";
      if (!pols().policy("broker").allows(method) && pols().policy("broker").mode != "none") {
        error = "method not allowed";
        b_.connections().reject("authentication method not allowed");
        return std::nullopt;
      }
      auto res = srv_.auth().authenticate(c);
      if (!res) {
        error = res.error().message;
        b_.connections().reject("authentication failed");
        log::audit(c.user.empty() ? peer_ : c.user, "connect", peer_, false, {{"protocol", "resp"}});
        return std::nullopt;
      }
      if (auto confined = b_.tenants().confines(res->tenant); !confined) {
        error = confined.error().message;
        b_.connections().reject("unknown tenant");
        log::audit(res->name, "connect", peer_, false, {{"tenant", res->tenant}, {"protocol", "resp"}, {"reason", error}});
        return std::nullopt;
      } else {
        res->confined = *confined;
      }
      principal_ = *res;
      authed_ = true;
      expires_ = principal_.expires_at_ms;
      if (principal_.expires_at_ms) srv_.note_expiry(principal_.expires_at_ms);
      b_.connections().identify(conn_, principal_.name, "resp", principal_.token_id, principal_.tenant);
      log::audit(principal_.name, "connect", peer_, true, {{"method", principal_.method}, {"protocol", "resp"}});
      return *res;
    };
    h.config_set = [this](const std::string& k, const std::string& v, std::string& error) {
      std::string key = k == "maxmemory" ? "cache_max_memory" : k == "maxmemory-policy" ? "cache_eviction_policy" : "cache_eviction_samples";
      std::string val = v;
      if (key == "cache_max_memory") {  // Redis units: 100mb, 2gb
        std::string l;
        for (char ch : v) l.push_back(static_cast<char>(std::tolower(static_cast<unsigned char>(ch))));
        std::uint64_t mul = 1;
        for (auto [suf, m] : {std::pair<const char*, std::uint64_t>{"kb", 1024}, {"mb", 1ull << 20}, {"gb", 1ull << 30}, {"k", 1000}, {"m", 1000000}, {"g", 1000000000}})
          if (l.ends_with(suf)) {
            l.resize(l.size() - std::strlen(suf));
            mul = m;
            break;
          }
        std::uint64_t n = 0;
        auto r = std::from_chars(l.data(), l.data() + l.size(), n);
        if (r.ec != std::errc() || r.ptr != l.data() + l.size()) return error = "argument must be a memory value", false;
        val = std::to_string(n * mul);
      }
      auto r = b_.set_config(key, val);
      if (!r) return error = r.error().message, false;
      log::audit(principal_.name, "config.set", key, true, {{"value", val}, {"protocol", "resp"}});
      return true;
    };
    h.info_server = [this] {
      return std::string("redis_version:7.2.0\r\nrstratix_version:") + RSTRATIX_VERSION + "\r\nnode_id:" + b_.node_id() +
             "\r\ncache_threading:" + (b_.cache().single() ? "single" : b_.config().cache_threading) +
             "\r\nio_threads_active:" + std::to_string(std::max(1u, srv_.cache_loops_active())) + "\r\nprocess_id:" + std::to_string(::getpid()) + "\r\ntcp_port:" + std::to_string(srv_.port()) + "\r\n";
    };
    h.info_clients = [this] { return "connected_clients:" + std::to_string(m_cache_conns.value()) + "\r\n"; };
    // Called by the Pub/Sub hub on the publisher's thread while this session is subscribed;
    // the session is alive then (RespSession unsubscribes before it is destroyed).
    h.push = [this](std::string&& frame) { resp_push(std::move(frame)); };
    return h;
  }

  void start_resp() {
    mode_ = Mode::resp;
    bool required = pols().policy("broker").mode == "required";
    resp_ = std::make_unique<cache::RespSession>(b_.cache(), resp_hooks(), required, auth::Principal::allow_all("anonymous"));
    m_cache_conns.add(1);
    if (!required) b_.connections().identify(conn_, "anonymous", "resp", "", "");
  }

  void resp_push(std::string&& frame) {
    if (push_closed_.load(std::memory_order_relaxed)) return;
    bool post = false, overflow = false;
    {
      std::lock_guard lk(push_mu_);
      auto max = srv_.limits().max_pending.load(std::memory_order_relaxed);
      if (max && push_buf_.size() + frame.size() > max) {
        overflow = true;  // a subscriber that does not keep up: close it
        push_buf_.clear();
      } else {
        post = push_buf_.empty();
        push_buf_ += frame;
      }
    }
    if (overflow) {
      log::emit(log::Level::warn, "flow-control", "slow cache subscriber disconnected: pending messages exceeded max_pending_bytes",
                {{"connection", std::to_string(owner_)}, {"remote", peer_}});
      if (auto self = weak_from_this().lock()) {
        auto s = std::static_pointer_cast<Session>(std::move(self));
        asio::post(stream_.get_executor(), [s = std::move(s)] {
          if (s->close_reason_.empty()) s->close_reason_ = "slow consumer (max_pending_bytes exceeded)";
          s->do_close();
        });
      }
      return;
    }
    if (!post) return;  // a drain is already on its way
    // The reference moves into the handler, so this thread never drops the last one (that
    // would destroy the session here, inside the hub's delivery).
    if (auto self = weak_from_this().lock()) {
      auto s = std::static_pointer_cast<Session>(std::move(self));
      asio::post(stream_.get_executor(), [s = std::move(s)] { s->drain_push(); });
    }
  }

  void drain_push() {
    bool overflow = false, schedule = false;
    {
      std::lock_guard lk(out_mu_);
      std::lock_guard pk(push_mu_);
      if (closed_ || closed_out_ || push_buf_.empty()) {
        push_buf_.clear();
        return;
      }
      auto max = srv_.limits().max_pending.load(std::memory_order_relaxed);
      if (max && out_buf_.size() + out_ref_bytes_ + writing_bytes_ + push_buf_.size() > 2 * max) {
        overflow = closed_out_ = true;
        push_buf_.clear();
      } else {
        out_buf_ += push_buf_;
        push_buf_.clear();
        if (!write_scheduled_) schedule = write_scheduled_ = true;
      }
    }
    if (overflow) {
      log::emit(log::Level::warn, "flow-control", "slow cache subscriber disconnected: outbound buffer exceeded max_pending_bytes",
                {{"connection", std::to_string(owner_)}, {"remote", peer_}});
      if (close_reason_.empty()) close_reason_ = "slow consumer (max_pending_bytes exceeded)";
      do_close();
      return;
    }
    if (schedule) signal_.cancel();
  }

  // Executes every complete Redis command in `in`, writing the replies straight into the
  // outbound buffer (pipelined requests are answered with one write). While the client has
  // more than half of max_pending_bytes of replies unread, reading pauses (TCP pushes back)
  // instead of disconnecting it.
  //
  // resp_step is the synchronous part, called by the reader directly: a request costs no
  // coroutine frame unless it has to wait (blocking pop, backpressure), which resp_finish does.
  enum class RespStep : std::uint8_t { more, closed, blocked, backpressure };
  awaitable<bool> consume_resp(std::string& in) { co_return co_await resp_finish(resp_step(in), in); }

  awaitable<bool> resp_finish(RespStep st, std::string& in) {
    for (;;) {
      switch (st) {
        case RespStep::more: co_return !closed_;
        case RespStep::closed: co_return false;
        case RespStep::blocked:
          if (!co_await resp_block_wait(in)) co_return false;
          st = resp_step(in);  // the rest of the pipeline
          continue;
        case RespStep::backpressure: {
          auto max = srv_.limits().max_pending.load(std::memory_order_relaxed);
          asio::steady_timer t(stream_.get_executor());
          while (!closed_ && pending_bytes() > max / 4) {
            t.expires_after(std::chrono::milliseconds(1));
            boost::system::error_code ec;
            co_await t.async_wait(asio::redirect_error(use_awaitable, ec));
          }
          co_return !closed_;
        }
      }
    }
  }

  RespStep resp_step(std::string& in) {
    std::size_t off = 0, n = 0;
    bool keep = true, schedule = false, blocked = false, congested = false;
    {
      std::lock_guard lk(out_mu_);
      if (closed_out_) return RespStep::closed;
      bool idle = out_buf_.empty() && !writing_ && !write_scheduled_;  // nothing queued or being written
      auto lim = resp_->authenticated() ? cache::ParseLimits{b_.cache().max_value(), 1u << 20, 64u << 10} : cache::kPreAuthLimits;
      std::string_view all(in);
      std::string err;
      std::optional<cache::Cache::Hold> hold;
      if (b_.cache().single()) hold.emplace(b_.cache());  // one lock for all these commands
      for (;;) {
        std::size_t used = 0;
        auto r = cache::parse_command(all.substr(off), resp_argv_, used, err, lim);
        if (r == cache::Parse::incomplete) break;
        if (r == cache::Parse::error) {
          cache::reply::error(out_buf_, err);
          close_reason_ = "redis protocol error";
          keep = false;
          break;
        }
        off += used;
        ++n;
        bool was = resp_->authenticated();
        if (!resp_->execute(resp_argv_, out_buf_)) {
          close_reason_ = "client quit";
          keep = false;
          break;
        }
        if (resp_->blocked()) {  // BLPOP & co. with nothing to pop: wait below, command stays in `in`
          off -= used;
          blocked = true;
          break;
        }
        if (!was && resp_->authenticated())  // larger limits from now on
          lim = cache::ParseLimits{b_.cache().max_value(), 1u << 20, 64u << 10};
      }
      hold.reset();
      // Writer idle: send the replies here with one non-blocking write (no writer wake-up);
      // whatever the socket does not take is left to the writer.
      if constexpr (std::is_same_v<Stream, tcp::socket>) {
        if (idle && !out_buf_.empty()) {
          boost::system::error_code ec;
          auto w = stream_.write_some(asio::buffer(out_buf_), ec);
          if (!ec && w) {
            m_bytes_out.inc(w);
            if (conn_) conn_->bytes_out.fetch_add(w, std::memory_order_relaxed);
            if (w == out_buf_.size()) out_buf_.clear();
            else out_buf_.erase(0, w);
          }
        }
      }
      if (!out_buf_.empty() && !write_scheduled_) schedule = write_scheduled_ = true;
      auto max = srv_.limits().max_pending.load(std::memory_order_relaxed);
      congested = max && out_buf_.size() + out_ref_bytes_ + writing_bytes_ > max / 2;
    }
    if (n) {
      m_cache_cmds.inc(n);
      if (conn_) conn_->frames_in.fetch_add(n, std::memory_order_relaxed), conn_->frames_out.fetch_add(n, std::memory_order_relaxed);
    }
    if (schedule) signal_.cancel();  // on this session's strand
    if (off == in.size()) in.clear();
    else in.erase(0, off);
    if (!keep) return RespStep::closed;
    if (blocked) return RespStep::blocked;
    if (congested) return RespStep::backpressure;
    return closed_ ? RespStep::closed : RespStep::more;
  }

  // A blocking command at the front of `in` found nothing: wait until a write to one of its
  // keys wakes us (Cache::add_waiter), re-checking every 100 ms, until its deadline. No more
  // commands are read from this client meanwhile (as in Redis). False when the connection
  // closed.
  awaitable<bool> resp_block_wait(std::string& in) {
    auto ex = stream_.get_executor();
    auto timer = std::make_shared<asio::steady_timer>(ex);
    std::weak_ptr<asio::steady_timer> wt = timer;
    auto id = b_.cache().add_waiter(resp_->blocked_keys(), [ex, wt] {
      asio::post(ex, [wt] {
        if (auto t = wt.lock()) t->cancel();
      });
    });
    struct Unreg {
      cache::Cache& c;
      std::uint64_t id;
      ~Unreg() { c.remove_waiter(id); }
    } unreg{b_.cache(), id};
    auto lim = cache::ParseLimits{b_.cache().max_value(), 1u << 20, 64u << 10};
    for (;;) {
      bool served = false, schedule = false;
      {
        std::lock_guard lk(out_mu_);
        if (closed_out_) co_return false;
        std::size_t used = 0;
        std::string err;
        if (cache::parse_command(in, resp_argv_, used, err, lim) != cache::Parse::ok) co_return false;
        resp_->execute(resp_argv_, out_buf_);
        if (!resp_->blocked()) {
          served = true;
        } else if (auto dl = resp_->block_deadline_ms(); dl && now_ms() >= dl) {
          resp_->block_timeout(out_buf_);
          served = true;
        }
        if (served) {
          in.erase(0, used);
          if (!out_buf_.empty() && !write_scheduled_) schedule = write_scheduled_ = true;
        }
      }
      if (served) {
        m_cache_cmds.inc(1);
        if (schedule) signal_.cancel();
        co_return true;
      }
      auto wait = std::chrono::milliseconds(100);
      if (auto dl = resp_->block_deadline_ms()) wait = std::min(wait, std::chrono::milliseconds(std::max<std::int64_t>(0, dl - now_ms())));
      timer->expires_after(wait);
      boost::system::error_code ec;
      co_await timer->async_wait(asio::redirect_error(use_awaitable, ec));
      if (closed_) co_return false;
      [[maybe_unused]] char c;  // the client hung up while blocked?
      bool gone;
      if constexpr (kQuic) gone = stream_.at_eof();
      else gone = ::recv(stream_.lowest_layer().native_handle(), &c, 1, MSG_PEEK | MSG_DONTWAIT) == 0;
      if (gone) {
        close_reason_ = "client closed while blocked";
        co_return false;
      }
    }
  }

  // Subscriber backpressure: after a publish that left subscribers more than half full, read
  // nothing more from this publisher until each has drained to a quarter of max_pending_bytes
  // (TCP flow control and the client's in-flight limit then slow the producer to the
  // subscribers' pace). A subscriber that does not drain within subscriber_backpressure_ms is
  // no longer waited for: it overflows and slow_consumer_policy applies, as without
  // backpressure. Polled every millisecond, only while a subscriber is congested.
  awaitable<void> wait_for_subscribers() {
    auto list = std::move(congested_);
    congested_.clear();
    auto limit = srv_.limits().subscriber_backpressure_ms.load(std::memory_order_relaxed);
    auto max = srv_.limits().max_pending.load(std::memory_order_relaxed);
    if (!limit || !max) co_return;
    auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(limit);
    asio::steady_timer t(stream_.get_executor());
    bool counted = false;
    for (auto& w : list) {
      for (;;) {
        auto s = w.lock();
        if (!s || s.get() == static_cast<SessionBase*>(this) || s->bp_ignored.load(std::memory_order_relaxed) ||
            s->pending_bytes() <= max / 4)
          break;
        if (!counted) m_bp_waits.inc(), counted = true;
        if (std::chrono::steady_clock::now() >= deadline) {
          if (!s->bp_ignored.exchange(true)) {
            m_bp_timeouts.inc();
            log::emit(log::Level::warn, "flow-control",
                      "subscriber did not drain within subscriber_backpressure_ms: publishers no longer wait for it",
                      {{"publisher_connection", std::to_string(owner_)}, {"wait_ms", std::to_string(limit)}});
          }
          break;
        }
        s.reset();
        t.expires_after(std::chrono::milliseconds(1));
        boost::system::error_code ec;
        co_await t.async_wait(asio::redirect_error(use_awaitable, ec));
        if (closed_) co_return;
      }
    }
  }

  // Resource-pressure backpressure (gate set by the resource manager). While delayed,
  // this producer's next frames are read later, so TCP flow control slows it down; while
  // rejecting, publishes are refused with a retryable error. Nothing accepted is dropped.
  awaitable<bool> admit_publish(std::uint32_t corr) {
    auto& adm = b_.admission();
    auto g = adm.publish.load(std::memory_order_relaxed);
    if (g == PublishGate::accept) co_return true;
    if (g == PublishGate::reject) {
      adm.publishes_rejected.fetch_add(1, std::memory_order_relaxed);
      reply_err(corr, {Errc::unavailable, "node is under resource pressure: publish refused, retry later"});
      co_return false;
    }
    adm.publishes_delayed.fetch_add(1, std::memory_order_relaxed);
    asio::steady_timer t(stream_.get_executor());
    t.expires_after(std::chrono::microseconds(adm.publish_delay_us.load(std::memory_order_relaxed)));
    co_await t.async_wait(use_awaitable);
    co_return true;
  }

  awaitable<void> sleep_us(std::uint64_t us) {
    asio::steady_timer t(stream_.get_executor());
    t.expires_after(std::chrono::microseconds(us));
    co_await t.async_wait(use_awaitable);
  }

  awaitable<void> throttle(std::uint64_t n) {
    // Per-tenant rate (shared by every connection of the tenant): only that tenant waits.
    if (principal_.confined) {
      // Never more than two seconds in one go: a session that is closing notices. What is
      // still owed then is waited for before the next request is admitted, so the rate
      // holds whatever the size of the batches and the number of connections.
      auto m = b_.tenants().meter(principal_.tenant);
      while (m && !closed_ && m->publish.debt_us() > 2'000'000) co_await sleep_us(1'000'000);
      if (auto d = b_.tenants().publish_delay_us(principal_.tenant, n)) co_await sleep_us(std::min<std::uint64_t>(d, 2'000'000));
    }
    auto rate = srv_.limits().publish_rate.load(std::memory_order_relaxed);
    if (!rate) co_return;
    auto burst = static_cast<double>(std::max<std::uint64_t>(1, srv_.limits().publish_burst.load()));
    auto now = mono_us();
    if (!last_refill_) tokens_ = burst, last_refill_ = now;
    tokens_ = std::min(burst, tokens_ + static_cast<double>(now - last_refill_) * static_cast<double>(rate) / 1e6);
    last_refill_ = now;
    tokens_ -= static_cast<double>(n);
    if (tokens_ < 0) {  // backpressure: stop reading until tokens accrue
      asio::steady_timer t(stream_.get_executor());
      t.expires_after(std::chrono::microseconds(static_cast<std::int64_t>(-tokens_ * 1e6 / static_cast<double>(rate))));
      co_await t.async_wait(use_awaitable);
    }
  }

  // Tenant hard limits on message size, stored bytes and queue memory (false = refused and
  // answered).
  bool tenant_ok(std::uint32_t corr, std::uint64_t bytes, std::uint64_t largest, bool to_queue = false) {
    if (!principal_.confined) return true;
    auto r = b_.tenants().check_publish(principal_.tenant, bytes, largest, to_queue);
    if (r) return true;
    reply_err(corr, r.error());
    return false;
  }

  static json::object parse_json(std::string_view body) {
    boost::system::error_code ec;
    auto v = json::parse(body, ec);
    if (ec || !v.is_object()) throw DecodeError("expected JSON object body");
    return v.as_object();
  }

  void deny(std::uint32_t corr, std::string_view action, std::string_view target) {
    log::audit(principal_.name, action, target, false);
    reply_err(corr, {Errc::forbidden, std::format("{} not permitted on {}", action, target)});
  }

  // Completes a reply once the durable writes made by the request are on disk
  // (fsync=always group commit). The event loop never waits for the disk: the reply is
  // sent from the sync thread's completion (send() is thread-safe).
  void after_durable(std::vector<storage::SyncTicket> t, std::uint32_t corr, std::move_only_function<void()> ok) {
    if (t.empty()) return ok();
    auto self = std::static_pointer_cast<Session>(this->shared_from_this());
    storage::SyncService::instance().request(std::move(t), [self, corr, ok = std::move(ok)](int err) mutable {
      if (!err) ok();
      else if (corr) self->reply_err(corr, {Errc::internal, std::format("durable write failed: {}", std::strerror(err))});
    });
  }

  void send_stream_acks(std::uint32_t corr, std::vector<PublishAck> acks, bool batch) {
    if (!batch) {
      PublishResult pr;
      pr.stream_acks = std::move(acks);
      return send_puback(corr, pr);
    }
    std::string body;
    Writer w(body);
    w.varint(acks.size());
    for (auto& a : acks) {
      w.varint(a.partition);
      w.varint(a.offset);
      w.u8(a.duplicate);
    }
    reply_ok(corr, body);
  }

  // PUB_STREAM and PUB_BATCH. With ordered_publish, a refused publish closes the stream's
  // gate: everything the client had already sent behind it is refused too, so what is
  // stored never has a hole. PUB_RESUME opens it again.
  awaitable<void> publish_to_stream(std::uint32_t corr, const auth::Principal& P, std::string st, std::vector<Message> ms,
                                    std::optional<std::uint32_t> part, bool batch) {
    Gate gate;
    if (ordered_) {
      auto& g = order_[st];
      if (!g) g = std::make_shared<std::atomic<bool>>(false);
      gate = g;
      if (gate->load()) {
        reply_err(corr, {Errc::unavailable, "publish_halted: an earlier publish to " + st + " on this connection was refused; send PUB_RESUME to go on"});
        co_return;
      }
    }
    struct Closer {  // any way out but success closes the gate
      Gate g;
      ~Closer() {
        if (g) g->store(true);
      }
    } closer{gate};
    co_await throttle(ms.size());
    if (!co_await admit_publish(corr)) co_return;
    std::uint64_t total = 0, largest = 0;
    for (auto& m : ms) total += m.approx_bytes(), largest = std::max<std::uint64_t>(largest, m.payload.size());
    if (!tenant_ok(corr, total, largest)) co_return;
    if (!P.can_publish(st)) {
      deny(corr, "publish", st);
      co_return;
    }
    auto span = trace::start_publish(st, ms);
    if (auto* R = srv_.replication(); R && R->is_replicated_stream(st)) {
      auto self = std::static_pointer_cast<Session>(shared_from_this());
      if (gate && R->stream_leaders(st) > 1) {
        // Its parts go to several nodes: only waiting for each publish keeps the next one
        // behind it.
        auto res = co_await kafka::await_callback<Result<std::vector<PublishAck>>>([&](auto cb) { R->publish_stream(st, std::move(ms), part, std::move(cb)); });
        if (span) res ? span->ok() : span->fail(res.error().message);
        if (!res) {
          reply_err(corr, res.error());
          co_return;
        }
        closer.g = nullptr;
        send_stream_acks(corr, std::move(*res), batch);
        co_return;
      }
      std::function<bool()> admit;
      if (gate) admit = [gate] { return !gate->load(); };
      if (Replication::internal(st)) {
        reply_err(corr, {Errc::forbidden, "stream " + st + " is written by the server only"});
        co_return;
      }
      closer.g = nullptr;
      R->publish_stream(st, std::move(ms), part, [self, corr, batch, gate, span](Result<std::vector<PublishAck>> res) {
        if (span) res ? span->ok() : span->fail(res.error().message);
        if (res) return self->send_stream_acks(corr, std::move(*res), batch);
        // Runs in log order: closed before the entries behind this one are looked at.
        if (gate) gate->store(true);
        self->reply_err(corr, res.error());
      }, std::move(admit));
      co_return;
    }
    storage::DeferScope ds;
    CongestionScope cg(congested_);
    std::vector<PublishAck> acks;
    if (batch) {
      auto s = b_.stream(st);
      if (!s) {
        reply_err(corr, {Errc::not_found, "unknown stream " + st});
        co_return;
      }
      auto res = s->publish_batch(std::move(ms));
      if (!res) {
        reply_err(corr, res.error());
        co_return;
      }
      acks = std::move(*res);
    } else {
      auto res = b_.publish_stream(st, std::move(ms.front()), part);
      if (!res) {
        reply_err(corr, res.error());
        co_return;
      }
      acks.push_back(std::move(*res));
    }
    closer.g = nullptr;
    after_durable(ds.take(), corr, [this, corr, batch, span, acks = std::move(acks)]() mutable {
      if (span) span->ok();
      send_stream_acks(corr, std::move(acks), batch);
    });
  }

  void send_puback(std::uint32_t corr, const PublishResult& r) {
    if (!corr) return;
    // Encoded straight into the output buffer (same format as proto::PubAckBody).
    send_encoded(Op::OK, corr, [&](Writer& w) {
      w.varint(static_cast<std::uint32_t>(r.subscribers));
      w.varint(r.stream_acks.size());
      for (auto& s : r.stream_acks) {
        w.str(s.stream);
        w.varint(s.partition);
        w.varint(s.offset);
        w.u8(s.duplicate);
      }
      w.varint(r.queued.size());
      for (auto& [q, seq] : r.queued) {
        w.str(q);
        w.varint(seq);
      }
    });
  }

  // Returns false to close the connection.
  awaitable<bool> handle(const proto::FrameView& f) {
    log::set_thread_service("tcp-listener");
    // Per operation class authentication policy (producer / consumer / task / management).
    auto cls = op_class(f.op);
    const auth::Principal* P = &principal_;
    if (!cls.empty()) {
      auto& ps = pols();
      if (!ps.serves(cls)) {
        reply_err(f.corr, {Errc::invalid_argument, std::format("{} operations are not served on this listener", cls)});
        co_return true;
      }
      const auto& pol = ps.policy(cls);
      if (pol.mode == "none") P = &anonymous(cls);
      else if (!authed_) {
        if (pol.mode == "required") {
          reply_err(f.corr, {Errc::unauthenticated, std::format("credentials required for {} operations: send CONNECT with a token or user/password", cls)});
          co_return false;
        }
        P = &anonymous(cls);
      }
    }
    Reader r(f.body);
    switch (f.op) {
      case Op::PING: send(Op::PONG, f.corr, {}); break;
      case Op::PONG: break;
      case Op::CONNECT: co_return on_connect(f.corr, f.body);

      case Op::PUB: {
        co_await throttle(1);
        if (!co_await admit_publish(f.corr)) break;
        auto m = decode_message(r);
        if (!tenant_ok(f.corr, m.approx_bytes(), m.payload.size(), true)) break;
        if (!P->can_publish(m.subject)) {
          deny(f.corr, "publish", m.subject);
          break;
        }
        auto reply_to = m.reply_to;
        storage::DeferScope ds;
        CongestionScope cg(congested_);
        auto res = b_.publish(std::move(m));
        if (!res) {
          if (f.corr) reply_err(f.corr, res.error());
          break;
        }
        if (!reply_to.empty() && !res->routed() && valid_subject(reply_to)) {
          Message status;
          status.subject = reply_to;
          status.headers.emplace_back("status", "503");
          status.headers.emplace_back("description", "no responders");
          (void)b_.publish(std::move(status));
        }
        after_durable(ds.take(), f.corr, [this, corr = f.corr, pr = std::move(*res)] { send_puback(corr, pr); });
        break;
      }
      case Op::PUB_EXCHANGE: {
        co_await throttle(1);
        if (!co_await admit_publish(f.corr)) break;
        auto ex = r.str();
        auto m = decode_message(r);
        if (!tenant_ok(f.corr, m.approx_bytes(), m.payload.size(), true)) break;
        if (!P->can_publish(ex.empty() ? m.subject : ex)) {
          deny(f.corr, "publish", ex);
          break;
        }
        auto self = std::static_pointer_cast<Session>(shared_from_this());
        if (b_.publish_exchange_replicated(ex, m, [self, corr = f.corr](Result<PublishResult> res) {
              if (res) self->send_puback(corr, *res);
              else self->reply_err(corr, res.error());
            }))
          break;
        storage::DeferScope ds;
        CongestionScope cg(congested_);
        auto res = b_.publish_exchange(ex, std::move(m));
        if (!res) reply_err(f.corr, res.error());
        else after_durable(ds.take(), f.corr, [this, corr = f.corr, pr = std::move(*res)] { send_puback(corr, pr); });
        break;
      }
      case Op::PUB_STREAM: {
        auto st = r.str();
        auto part = r.svarint();
        std::vector<Message> one;
        one.push_back(decode_message(r));
        co_await publish_to_stream(f.corr, *P, std::move(st), std::move(one),
                                   part < 0 ? std::nullopt : std::optional<std::uint32_t>(static_cast<std::uint32_t>(part)), false);
        break;
      }
      case Op::PUB_RESUME: {
        // str stream: publishes to it are accepted again (CONNECT option ordered_publish)
        if (auto it = order_.find(r.str()); it != order_.end()) it->second->store(false);
        reply_ok(f.corr);
        break;
      }
      case Op::PUB_QUEUE: {
        co_await throttle(1);
        if (!co_await admit_publish(f.corr)) break;
        auto qn = r.str();
        auto m = decode_message(r);
        if (!tenant_ok(f.corr, m.approx_bytes(), m.payload.size(), true)) break;
        if (!P->can_publish(qn)) {
          deny(f.corr, "publish", qn);
          break;
        }
        if (auto* R = srv_.replication(); R && R->is_replicated(qn)) {
          std::vector<Message> one;
          auto span = trace::start_publish(qn, m);
          one.push_back(std::move(m));
          auto self = std::static_pointer_cast<Session>(shared_from_this());
          R->publish(qn, std::move(one), [self, corr = f.corr, qn, span](std::vector<Result<std::uint64_t>> res) {
            if (span) res.front() ? span->ok() : span->fail(res.front().error().message);
            if (!res.front()) return self->reply_err(corr, res.front().error());
            PublishResult pr;
            pr.queued.emplace_back(qn, *res.front());
            self->send_puback(corr, pr);
          });
          break;
        }
        storage::DeferScope ds;
        auto span = trace::start_publish(qn, m);
        auto res = b_.publish_queue(qn, std::move(m));
        if (!res) {
          if (span) span->fail(res.error().message);
          reply_err(f.corr, res.error());
          break;
        }
        PublishResult pr;
        pr.queued.emplace_back(qn, *res);
        after_durable(ds.take(), f.corr, [this, corr = f.corr, span, pr = std::move(pr)] {
          if (span) span->ok();
          send_puback(corr, pr);
        });
        break;
      }
      case Op::PUB_QUEUE_BATCH: {
        // str queue, varint n, n x msg  ->  varint n, n x (u8 code (0 = ok), varint seq)
        auto qn = r.str();
        auto n = r.varint();
        co_await throttle(n);
        if (!co_await admit_publish(f.corr)) break;
        if (!P->can_publish(qn)) {
          deny(f.corr, "publish", qn);
          break;
        }
        std::vector<Message> msgs;
        msgs.reserve(std::min<std::uint64_t>(n, r.remaining()));
        for (std::uint64_t i = 0; i < n; ++i) msgs.push_back(decode_message(r));
        {
          std::uint64_t total = 0, largest = 0;
          for (auto& m : msgs) total += m.approx_bytes(), largest = std::max<std::uint64_t>(largest, m.payload.size());
          if (!tenant_ok(f.corr, total, largest, true)) break;
        }
        if (auto* R = srv_.replication(); R && R->is_replicated(qn)) {
          auto self = std::static_pointer_cast<Session>(shared_from_this());
          auto span = trace::start_publish(qn, msgs);
          R->publish(qn, std::move(msgs), [self, corr = f.corr, span](std::vector<Result<std::uint64_t>> res) {
            if (span) batch_outcome(*span, res);
            if (!corr) return;
            self->send_encoded(Op::OK, corr, [&](Writer& w) {
              w.varint(res.size());
              for (auto& x : res) {
                w.u8(x ? 0 : static_cast<std::uint8_t>(x.error().code));
                w.varint(x ? *x : 0);
              }
            });
          });
          break;
        }
        storage::DeferScope ds;
        auto span = trace::start_publish(qn, msgs);
        auto res = b_.publish_queue_batch(qn, std::move(msgs));
        after_durable(ds.take(), f.corr, [this, corr = f.corr, span, res = std::move(res)] {
          if (span) batch_outcome(*span, res);
          if (!corr) return;
          send_encoded(Op::OK, corr, [&](Writer& w) {
            w.varint(res.size());
            for (auto& x : res) {
              w.u8(x ? 0 : static_cast<std::uint8_t>(x.error().code));
              w.varint(x ? *x : 0);
            }
          });
        });
        break;
      }
      case Op::Q_ACK_BATCH: {
        // str queue, varint n, n x varint tag  ->  varint acked
        auto qn = r.str();
        auto n = r.varint();
        if (!P->can_consume(qn)) {
          deny(f.corr, "consume", qn);
          break;
        }
        auto q = b_.queue(qn);
        if (!q) {
          reply_err(f.corr, {Errc::not_found, "unknown queue " + qn});
          break;
        }
        std::vector<std::uint64_t> tags;
        tags.reserve(std::min<std::uint64_t>(n, r.remaining()));
        for (std::uint64_t i = 0; i < n; ++i) tags.push_back(r.varint());
        if (!srv_.replication() && q->replicated()) {  // stopping: this node's copy alone does not count
          reply_err(f.corr, Broker::cluster_not_ready());
          break;
        }
        if (q->shard_count() > 1) {  // group by shard, one batch each
          auto all = b_.shards(qn);
          std::vector<std::vector<std::uint64_t>> by(all.size());
          for (auto t : tags)
            if (tag_shard(t) < all.size()) by[tag_shard(t)].push_back(tag_seq(t));
          storage::DeferScope ds;
          std::size_t acked = 0;
          for (std::size_t k = 0; k < all.size(); ++k)
            if (!by[k].empty()) acked += all[k]->ack_batch(by[k], owner_);
          after_durable(ds.take(), f.corr, [this, corr = f.corr, acked] {
            if (corr) send_encoded(Op::OK, corr, [&](Writer& w) { w.varint(acked); });
          });
          break;
        }
        if (auto* R = srv_.replication(); R && R->is_replicated(qn)) {
          // Settled on every replica once committed (the leader's copy included); only
          // this connection's leases count.
          std::erase_if(tags, [&](std::uint64_t t) { return !q->check_lease(t, owner_); });
          auto self = std::static_pointer_cast<Session>(shared_from_this());
          auto count = tags.size();
          R->settle(qn, std::move(tags), [self, corr = f.corr, count](Result<void> res) {
            if (!corr) return;
            if (!res) return self->reply_err(corr, res.error());
            self->send_encoded(Op::OK, corr, [&](Writer& w) { w.varint(count); });
          });
          break;
        }
        storage::DeferScope ds;
        auto acked = q->ack_batch(tags, owner_);
        after_durable(ds.take(), f.corr, [this, corr = f.corr, acked] {
          if (corr) send_encoded(Op::OK, corr, [&](Writer& w) { w.varint(acked); });
        });
        break;
      }
      case Op::PUB_MULTI: {
        // varint n, n x msg (each with its subject)  ->  varint n, n x (u8 code, varint subscribers)
        auto n = r.varint();
        co_await throttle(n);
        if (!co_await admit_publish(f.corr)) break;
        std::vector<Message> msgs;
        msgs.reserve(std::min<std::uint64_t>(n, r.remaining()));
        for (std::uint64_t i = 0; i < n; ++i) msgs.push_back(decode_message(r));
        std::vector<std::size_t> denied;
        std::uint64_t total = 0, largest = 0;
        for (std::size_t i = 0; i < msgs.size(); ++i) {
          total += msgs[i].approx_bytes(), largest = std::max<std::uint64_t>(largest, msgs[i].payload.size());
          if (!P->can_publish(msgs[i].subject)) denied.push_back(i);
        }
        if (!tenant_ok(f.corr, total, largest, true)) break;
        std::vector<Result<std::uint32_t>> res;
        if (denied.empty()) {
          storage::DeferScope ds;
          CongestionScope cg(congested_);
          res = b_.publish_batch(std::move(msgs));
          after_durable(ds.take(), f.corr, [this, corr = f.corr, res = std::move(res)] {
            if (!corr) return;
            send_encoded(Op::OK, corr, [&](Writer& w) {
              w.varint(res.size());
              for (auto& x : res) {
                w.u8(x ? 0 : static_cast<std::uint8_t>(x.error().code));
                w.varint(x ? *x : 0);
              }
            });
          });
          break;
        }
        // any subject not permitted: refuse those, publish the rest
        std::vector<Message> ok;
        std::vector<std::size_t> pos;
        for (std::size_t i = 0, d = 0; i < msgs.size(); ++i) {
          if (d < denied.size() && denied[d] == i) {
            ++d;
            continue;
          }
          pos.push_back(i);
          ok.push_back(std::move(msgs[i]));
        }
        for (auto i : denied) log::audit(principal_.name, "publish", msgs[i].subject, false);
        res.assign(msgs.size(), err(Errc::forbidden, "publish not permitted"));
        CongestionScope cg(congested_);
        auto part = b_.publish_batch(std::move(ok));
        for (std::size_t k = 0; k < pos.size(); ++k) res[pos[k]] = std::move(part[k]);
        if (f.corr)
          send_encoded(Op::OK, f.corr, [&](Writer& w) {
            w.varint(res.size());
            for (auto& x : res) {
              w.u8(x ? 0 : static_cast<std::uint8_t>(x.error().code));
              w.varint(x ? *x : 0);
            }
          });
        break;
      }
      case Op::PUB_TXN: {
        // varint n, n x (u8 kind (0 stream, 1 queue), str name, svarint partition (-1 = any), msg)
        //   ->  varint n, n x (varint partition, varint offset, u8 duplicate)   (all or nothing)
        auto n = r.varint();
        co_await throttle(n);
        if (!co_await admit_publish(f.corr)) break;
        std::vector<Broker::TxnItem> items;
        items.reserve(std::min<std::uint64_t>(n, r.remaining()));
        bool denied = false;
        for (std::uint64_t i = 0; i < n; ++i) {
          Broker::TxnItem it;
          it.queue = r.u8() != 0;
          it.name = r.str();
          auto p = r.svarint();
          if (p >= 0) it.partition = static_cast<std::uint32_t>(p);
          it.msg = decode_message(r);
          if (!denied && !P->can_publish(it.name)) {
            deny(f.corr, "publish", it.name);
            denied = true;
          }
          items.push_back(std::move(it));
        }
        if (denied) break;
        {
          std::uint64_t total = 0, largest = 0;
          for (auto& it : items) total += it.msg.approx_bytes(), largest = std::max<std::uint64_t>(largest, it.msg.payload.size());
          if (!tenant_ok(f.corr, total, largest, true)) break;
        }
        // It waits for the transaction log: not on this thread, which serves other clients.
        Result<std::vector<Broker::TxnAck>> res = err(Errc::unavailable, "");
        if (auto ext = b_.txn_extension_for(items)) {
          res = co_await kafka::await_callback<Result<std::vector<Broker::TxnAck>>>([&](auto cb) { ext(std::move(items), std::move(cb)); });
        } else try {
          res = co_await exec::offload("transaction", [this, items = std::move(items)]() mutable { return b_.publish_txn(std::move(items)); });
        } catch (const exec::Overloaded& e) {
          res = err(Errc::unavailable, e.what());
        }
        if (!res) {
          reply_err(f.corr, res.error());
          break;
        }
        if (f.corr)
          send_encoded(Op::OK, f.corr, [&](Writer& w) {
            w.varint(res->size());
            for (auto& a : *res) {
              w.varint(a.partition);
              w.varint(a.offset);
              w.u8(a.duplicate);
            }
          });
        break;
      }
      case Op::PUB_BATCH: {
        auto st = r.str();
        auto n = r.varint();
        std::vector<Message> msgs;
        msgs.reserve(std::min<std::uint64_t>(n, r.remaining()));
        for (std::uint64_t i = 0; i < n; ++i) {
          msgs.push_back(decode_message(r));
          if (msgs.back().subject.empty()) msgs.back().subject = st;
        }
        co_await publish_to_stream(f.corr, *P, std::move(st), std::move(msgs), std::nullopt, true);
        break;
      }

      case Op::SUB: {
        auto filter = r.str();
        auto group = r.str();
        auto max_msgs = r.varint();
        auto sid = r.varint();
        if (!valid_filter(filter)) {
          reply_err(f.corr, {Errc::invalid_argument, "invalid subject filter"});
          break;
        }
        if (!P->can_subscribe(filter)) {
          deny(f.corr, "subscribe", filter);
          break;
        }
        if (auto lim = srv_.limits().max_subscriptions.load(); lim && subs_.size() >= lim) {
          reply_err(f.corr, {Errc::limit_exceeded, "max_subscriptions reached"});
          break;
        }
        auto sub = std::make_shared<Subscription>();
        sub->owner = owner_;
        sub->filter = filter;
        sub->queue_group = group;
        sub->max_msgs = max_msgs;
        std::weak_ptr<SessionBase> weak = weak_from_this();
        sub->deliver = [weak, sid](const Message& m) {
          auto s = std::static_pointer_cast<Session>(weak.lock());
          if (!s) return;
          s->send_encoded(Op::MSG, 0, [&](Writer& w) {
            w.varint(sid);
            encode_message(w, m);
          }, true);
        };
        sub->deliver_batch = [weak, sid](std::span<const Subscription::Item> ms) {
          auto s = std::static_pointer_cast<Session>(weak.lock());
          if (!s) return;
          s->send_frames(Op::MSG, ms.size(), [&](Writer& w, std::size_t i) {
            w.varint(sid);
            s->encode_message_locked(w, *ms[i].m, ms[i].shared);
          }, true);
        };
        if (auto old = subs_.find(sid); old != subs_.end()) b_.unsubscribe(old->second);
        subs_[sid] = b_.subscribe(sub);
        if (conn_) conn_->subscriptions = subs_.size();
        reply_ok(f.corr);
        break;
      }
      case Op::UNSUB: {
        auto sid = r.varint();
        if (auto it = subs_.find(sid); it != subs_.end()) {
          b_.unsubscribe(it->second);
          subs_.erase(it);
        }
        reply_ok(f.corr);
        break;
      }

      case Op::FETCH: {
        auto st = r.str();
        auto part = static_cast<std::uint32_t>(r.varint());
        auto off = r.varint();
        auto max = r.varint();
        auto max_bytes = r.varint();
        auto wait_ms = r.varint();
        if (!P->can_consume(st)) {
          deny(f.corr, "consume", st);
          break;
        }
        auto self = std::static_pointer_cast<Session>(shared_from_this());
        asio::co_spawn(stream_.get_executor(),
                       [self, st, part, off, max, max_bytes, wait_ms, corr = f.corr]() -> awaitable<void> {
                         co_await self->do_fetch(corr, st, part, off, max ? max : 1000,
                                                 max_bytes ? max_bytes : (1u << 20), wait_ms);
                       },
                       asio::detached);
        break;
      }
      case Op::OFFSETS: {
        auto st = r.str();
        auto part = static_cast<std::uint32_t>(r.varint());
        auto ts = r.svarint();
        if (!P->can_consume(st)) {
          deny(f.corr, "consume", st);
          break;
        }
        auto s = b_.stream(st);
        if (!s || part >= s->partition_count()) {
          reply_err(f.corr, {Errc::not_found, "unknown stream/partition"});
          break;
        }
        if (auto no = s->read_refusal(part)) {
          reply_err(f.corr, *no);
          break;
        }
        std::uint64_t at = 0;
        if (ts >= 0) {
          auto o = s->slow(part, s->start_offset(part)) ? co_await exec::offload("tier_read", [s, part, ts] { return s->offset_for_timestamp(part, ts); })
                                                        : s->offset_for_timestamp(part, ts);
          if (!o) {
            reply_err(f.corr, o.error());
            break;
          }
          at = *o;
        } else {
          at = ts == -1 ? s->start_offset(part) : s->end_offset(part);
        }
        std::string body;
        Writer w(body);
        w.varint(s->start_offset(part));
        w.varint(s->end_offset(part));
        w.varint(at);
        w.varint(s->partition_count());
        reply_ok(f.corr, body);
        break;
      }

      case Op::Q_CONSUME: {
        auto qn = r.str();
        auto prefetch = static_cast<std::uint32_t>(r.varint());
        if (!P->can_consume(qn)) {
          deny(f.corr, "consume", qn);
          break;
        }
        auto q = b_.queue(qn);
        if (!q) {
          reply_err(f.corr, {Errc::not_found, "unknown queue " + qn});
          break;
        }
        if (!srv_.replication() && q->replicated()) {  // stopping: this node's copy alone does not count
          reply_err(f.corr, Broker::cluster_not_ready());
          break;
        }
        if (auto* R = srv_.replication(); R && R->is_replicated(qn) && !R->leader(qn).local) {
          reply_err(f.corr, R->not_leader(qn));  // consumers attach to the leader
          break;
        }
        if (P->confined)
          if (auto qq = b_.tenants().check(P->tenant, "consumers", b_.tenants().usage(P->tenant).consumers); !qq) {
            reply_err(f.corr, qq.error());
            break;
          }
        std::weak_ptr<SessionBase> weak = weak_from_this();
        if (conn_) conn_->consumers.fetch_add(1);
        std::uint64_t cid = 0;
        if (q->shard_count() > 1) {
          // One consumer per shard; the client sees one consumer id and tags naming shards.
          auto all = b_.shards(qn);
          std::vector<std::uint64_t> ids;
          auto primary = std::make_shared<std::atomic<std::uint64_t>>(0);
          for (std::uint32_t k = 0; k < all.size(); ++k) {
            auto id = all[k]->add_consumer(owner_, prefetch, [weak, k, qn, primary](Delivery d) {
              auto s = std::static_pointer_cast<Session>(weak.lock());
              if (!s) return;
              s->send_encoded(Op::DELIVER, 0, [&](Writer& w) {
                // shard 0's consumer id is the primary; it may deliver before `primary` is set
                proto::encode_deliver_head(w, qn, k == 0 ? d.consumer : primary->load(), shard_tag(k, d.tag), d.delivery_count, d.redelivered);
                s->encode_message_locked(w, d.message(), d.shared);
              });
            });
            if (!id) {
              for (std::size_t j = 0; j < ids.size(); ++j) all[j]->remove_consumer(ids[j]);
              ids.clear();
              break;
            }
            if (k == 0) primary->store(id);
            ids.push_back(id);
          }
          if (!ids.empty()) {
            cid = ids.front();
            shard_consumers_[{qn, cid}] = std::move(ids);
          }
        } else {
          cid = q->add_consumer(owner_, prefetch, [weak](Delivery d) {
            auto s = std::static_pointer_cast<Session>(weak.lock());
            if (!s) return;
            s->send_encoded(Op::DELIVER, 0, [&](Writer& w) {
              proto::encode_deliver_head(w, d.queue, d.consumer, d.tag, d.delivery_count, d.redelivered);
              s->encode_message_locked(w, d.message(), d.shared);
            });
          });
        }
        if (!cid) {
          reply_err(f.corr, {Errc::limit_exceeded, std::format("worker limit reached on node {} ({} consumers, max_workers); retry later or use another node",
                                                               b_.node_id(), b_.admission().workers.load())});
          break;
        }
        std::string body;
        Writer w(body);
        w.varint(cid);
        reply_ok(f.corr, body);
        break;
      }
      case Op::Q_CANCEL: {
        auto qn = r.str();
        auto cid = r.varint();
        auto q = b_.queue(qn);
        if (q && !q->owns_consumer(cid, owner_)) {
          reply_err(f.corr, {Errc::forbidden, std::format("consumer {} belongs to another connection", cid)});
          break;
        }
        if (auto it = shard_consumers_.find({qn, cid}); it != shard_consumers_.end()) {
          auto all = b_.shards(qn);
          for (std::size_t k = 0; k < all.size() && k < it->second.size(); ++k) all[k]->remove_consumer(it->second[k]);
          shard_consumers_.erase(it);
        } else if (q) {
          q->remove_consumer(cid);
        }
        reply_ok(f.corr);
        break;
      }
      case Op::Q_ACK: case Op::Q_NACK: case Op::Q_TERM: case Op::Q_PROGRESS: {
        auto qn = r.str();
        auto tag = r.varint();
        if (!P->can_consume(qn)) {
          deny(f.corr, "consume", qn);
          break;
        }
        auto q = b_.queue(qn);
        if (!q) {
          reply_err(f.corr, {Errc::not_found, "unknown queue " + qn});
          break;
        }
        if (!srv_.replication() && q->replicated()) {  // stopping: this node's copy alone does not count
          reply_err(f.corr, Broker::cluster_not_ready());
          break;
        }
        if (q->shard_count() > 1) {  // the tag names its shard
          auto [sq, st] = b_.shard_of_tag(qn, tag);
          if (!sq) {
            reply_err(f.corr, {Errc::not_found, std::format("unknown delivery tag {}", tag)});
            break;
          }
          q = sq;
          tag = st;
        }
        if (auto* R = srv_.replication(); R && R->is_replicated(qn)) {
          if (!R->leader(qn).local) {
            reply_err(f.corr, R->not_leader(qn));
            break;
          }
          if (auto lease = q->check_lease(tag, owner_); !lease) {
            reply_err(f.corr, lease.error());
            break;
          }
          if (f.op == Op::Q_ACK) {
            // multiple=true settles every earlier delivery of this consumer too, as on a
            // local queue (it used to settle only `tag`; the rest came back after ack_wait)
            bool multiple = r.u8() != 0;
            auto tags = multiple ? q->ack_range(tag) : std::vector<std::uint64_t>{tag};
            auto self = std::static_pointer_cast<Session>(shared_from_this());
            R->settle(qn, std::move(tags), [self, corr = f.corr](Result<void> res) {
              if (!res) {
                if (corr) self->reply_err(corr, res.error());
                return;
              }
              self->reply_ok(corr);
            });
            break;
          }
        }
        storage::DeferScope ds;
        Result<void> res;
        if (f.op == Op::Q_ACK) res = q->ack(tag, r.u8() != 0, owner_);
        else if (f.op == Op::Q_NACK) {
          bool requeue = r.u8() != 0;
          res = q->nack(tag, requeue, r.svarint(), owner_);
        } else if (f.op == Op::Q_TERM) res = q->term(tag, owner_);
        else res = q->in_progress(tag, owner_);
        if (!res) {
          if (f.corr) reply_err(f.corr, res.error());
        } else {
          after_durable(ds.take(), f.corr, [this, corr = f.corr] { reply_ok(corr); });
        }
        break;
      }
      case Op::Q_GET: {
        auto qn = r.str();
        auto max = r.varint();
        if (!P->can_consume(qn)) {
          deny(f.corr, "consume", qn);
          break;
        }
        auto q = b_.queue(qn);
        if (!q) {
          reply_err(f.corr, {Errc::not_found, "unknown queue " + qn});
          break;
        }
        if (!srv_.replication() && q->replicated()) {  // stopping: this node's copy alone does not count
          reply_err(f.corr, Broker::cluster_not_ready());
          break;
        }
        if (auto* R = srv_.replication(); R && R->is_replicated(qn) && !R->leader(qn).local) {
          reply_err(f.corr, R->not_leader(qn));  // consumers attach to the leader
          break;
        }
        if (q->shard_count() > 1) {  // pull across the shards, starting where the last pull stopped
          auto all = b_.shards(qn);
          std::uint64_t want = max ? max : 1;
          std::string body;
          Writer w(body);
          std::vector<std::pair<std::uint32_t, Delivery>> got;
          for (std::size_t i = 0; i < all.size() && got.size() < want; ++i) {
            auto k = static_cast<std::uint32_t>((get_rr_ + i) % all.size());
            for (auto& d : all[k]->pull(owner_, want - got.size())) got.emplace_back(k, std::move(d));
          }
          ++get_rr_;
          w.varint(got.size());
          for (auto& [k, d] : got) proto::encode_deliver(w, qn, 0, shard_tag(k, d.tag), d.delivery_count, d.redelivered, d.message());
          reply_ok(f.corr, body);
          break;
        }
        auto ds = q->pull(owner_, max ? max : 1);
        std::string body;
        Writer w(body);
        w.varint(ds.size());
        for (auto& d : ds) proto::encode_deliver(w, d.queue, 0, d.tag, d.delivery_count, d.redelivered, d.message());
        reply_ok(f.corr, body);
        break;
      }
      case Op::Q_PREFETCH: {
        auto qn = r.str();
        auto cid = r.varint();
        auto pf = static_cast<std::uint32_t>(r.varint());
        auto q = b_.queue(qn);
        if (!q) {
          reply_err(f.corr, {Errc::not_found, "unknown queue " + qn});
          break;
        }
        // Clients also use this to find out that their consumer must move to a new leader.
        if (auto* R = srv_.replication(); R && R->is_replicated(qn) && !R->leader(qn).local) {
          reply_err(f.corr, R->not_leader(qn));
          break;
        }
        if (!q->owns_consumer(cid, owner_)) {
          reply_err(f.corr, {Errc::forbidden, std::format("consumer {} belongs to another connection", cid)});
          break;
        }
        if (auto it = shard_consumers_.find({qn, cid}); it != shard_consumers_.end()) {
          auto all = b_.shards(qn);
          for (std::size_t k = 0; k < all.size() && k < it->second.size(); ++k) (void)all[k]->set_prefetch(it->second[k], pf);
          reply_ok(f.corr);
          break;
        }
        if (auto res = q->set_prefetch(cid, pf); !res) reply_err(f.corr, res.error());
        else reply_ok(f.corr);
        break;
      }
      case Op::Q_PAUSE: {
        // str queue, varint consumer, u8 paused  ->  varint jobs in flight (drain: wait for 0)
        auto qn = r.str();
        auto cid = r.varint();
        bool paused = r.u8() != 0;
        auto q = b_.queue(qn);
        if (!q) {
          reply_err(f.corr, {Errc::not_found, "unknown queue " + qn});
          break;
        }
        if (auto it = shard_consumers_.find({qn, cid}); it != shard_consumers_.end()) {
          auto all = b_.shards(qn);
          std::uint64_t in_flight = 0;
          bool ok = true;
          for (std::size_t k = 0; k < all.size() && k < it->second.size(); ++k) {
            auto r2 = all[k]->set_paused(it->second[k], paused, owner_);
            if (r2) in_flight += *r2;
            else ok = false, reply_err(f.corr, r2.error());
            if (!ok) break;
          }
          if (ok && f.corr) send_encoded(Op::OK, f.corr, [&](Writer& w) { w.varint(in_flight); });
          break;
        }
        auto res = q->set_paused(cid, paused, owner_);
        if (!res) reply_err(f.corr, res.error());
        else if (f.corr) send_encoded(Op::OK, f.corr, [&](Writer& w) { w.varint(*res); });
        break;
      }
      case Op::Q_CANCEL_JOB: {
        // str queue, varint seq  ->  u8 outcome (0 pending removed, 1 in flight (worker told), 2 not found)
        auto qn = r.str();
        auto seq = r.varint();
        if (!P->can_publish(qn) && !P->can_manage(qn)) {
          deny(f.corr, "cancel", qn);
          break;
        }
        auto q = b_.queue(qn);
        if (!q) {
          reply_err(f.corr, {Errc::not_found, "unknown queue " + qn});
          break;
        }
        if (!srv_.replication() && q->replicated()) {  // stopping: this node's copy alone does not count
          reply_err(f.corr, Broker::cluster_not_ready());
          break;
        }
        if (q->shard_count() > 1) {
          auto [sq, st] = b_.shard_of_tag(qn, seq);
          if (!sq) {
            if (f.corr) send_encoded(Op::OK, f.corr, [&](Writer& w) { w.u8(static_cast<std::uint8_t>(Queue::CancelOutcome::not_found)); });
            break;
          }
          storage::DeferScope ds;
          auto outcome = sq->cancel(st);
          after_durable(ds.take(), f.corr, [this, corr = f.corr, outcome] {
            if (corr) send_encoded(Op::OK, corr, [&](Writer& w) { w.u8(static_cast<std::uint8_t>(outcome)); });
          });
          break;
        }
        if (auto* R = srv_.replication(); R && R->is_replicated(qn)) {
          if (!R->leader(qn).local) {
            reply_err(f.corr, R->not_leader(qn));
            break;
          }
          // settled on every replica once committed; the leader's copy reports the outcome
          auto outcome = q->cancel(seq);
          auto self = std::static_pointer_cast<Session>(shared_from_this());
          if (outcome == Queue::CancelOutcome::not_found) {
            if (f.corr) send_encoded(Op::OK, f.corr, [&](Writer& w) { w.u8(static_cast<std::uint8_t>(outcome)); });
            break;
          }
          R->settle(qn, {seq}, [self, corr = f.corr, outcome](Result<void> res) {
            if (!corr) return;
            if (!res) return self->reply_err(corr, res.error());
            self->send_encoded(Op::OK, corr, [&](Writer& w) { w.u8(static_cast<std::uint8_t>(outcome)); });
          });
          break;
        }
        storage::DeferScope ds;
        auto outcome = q->cancel(seq);
        after_durable(ds.take(), f.corr, [this, corr = f.corr, outcome] {
          if (corr) send_encoded(Op::OK, corr, [&](Writer& w) { w.u8(static_cast<std::uint8_t>(outcome)); });
        });
        break;
      }

      case Op::G_JOIN: case Op::G_HEARTBEAT: case Op::G_LEAVE: {
        auto o = parse_json(f.body);
        auto group = jsonu::str(o, "group");
        if (!P->can_consume(group)) {
          deny(f.corr, "consume", group);
          break;
        }
        Result<GroupState> st;
        if (f.op == Op::G_JOIN) {
          GroupJoin j;
          j.group = group;
          j.member_id = jsonu::str(o, "member_id");
          j.client_id = jsonu::str(o, "client_id");
          j.streams = jsonu::strs(o, "streams");
          j.session_timeout_ms = jsonu::num<std::int64_t>(o, "session_timeout_ms", 10'000);
          j.assignor = jsonu::str(o, "assignor", "range");
          j.exclusive = jsonu::boolean(o, "exclusive", false);
          j.owner = owner_;
          bool ok = true;
          for (auto& s : j.streams) ok = ok && P->can_consume(s);
          if (!ok) {
            deny(f.corr, "consume", "streams");
            break;
          }
          if (auto* R = srv_.replication())
            if (auto no = R->group_refusal(j.streams)) {
              reply_err(f.corr, *no);
              break;
            }
          st = b_.groups().join(j);
        } else if (f.op == Op::G_HEARTBEAT) {
          st = b_.groups().heartbeat(group, jsonu::str(o, "member_id"));
        } else {
          auto res = b_.groups().leave(group, jsonu::str(o, "member_id"));
          if (!res) reply_err(f.corr, res.error());
          else reply_ok(f.corr);
          break;
        }
        if (!st) {
          reply_err(f.corr, st.error());
          break;
        }
        json::array a;
        for (auto& tp : st->assignment) a.push_back(json::object{{"stream", tp.stream}, {"partition", tp.partition}});
        reply_json(f.corr, json::object{{"group", st->group}, {"member_id", st->member_id}, {"generation", st->generation},
                                        {"assignment", std::move(a)}, {"members", jsonu::to_array(st->members)}});
        break;
      }
      case Op::G_COMMIT: {
        auto group = r.str();
        auto st = r.str();
        auto part = static_cast<std::uint32_t>(r.varint());
        auto off = r.varint();
        auto gen = r.varint();
        auto member = r.str();
        if (!P->can_consume(group)) {
          deny(f.corr, "consume", group);
          break;
        }
        if (auto* R = srv_.replication(); R && R->is_replicated_stream(st)) {
          auto self = std::static_pointer_cast<Session>(shared_from_this());
          R->commit_offset(group, st, part, off, gen, member, [self, corr = f.corr](Result<void> res) {
            if (!res) self->reply_err(corr, res.error());
            else self->reply_ok(corr);
          });
          break;
        }
        if (auto res = b_.groups().commit(group, st, part, off, gen, member); !res) reply_err(f.corr, res.error());
        else reply_ok(f.corr);
        break;
      }
      case Op::G_OFFSET: {
        auto group = r.str();
        auto st = r.str();
        auto part = static_cast<std::uint32_t>(r.varint());
        if (!P->can_consume(group)) {
          deny(f.corr, "consume", group);
          break;
        }
        if (auto* R = srv_.replication())
          if (auto no = R->stream_refusal(st)) {
            reply_err(f.corr, *no);
            break;
          }
        auto off = b_.groups().committed(group, st, part);
        std::string body;
        Writer w(body);
        w.u8(off.has_value());
        w.varint(off.value_or(0));
        reply_ok(f.corr, body);
        break;
      }

      case Op::ADMIN: {
        auto o = parse_json(f.body);
        AdminContext ctx{random_hex(16), random_hex(8), peer_, kChannel};
        if (auto tp = jsonu::str(o, "traceparent"); !tp.empty())
          if (auto id = trace_id_from_traceparent(tp); !id.empty()) ctx.trace_id = id;
        if (auto rid = jsonu::str(o, "request_id"); !rid.empty() && rid.size() <= 128) ctx.request_id = rid;
        auto run = [this, P, o, ctx] {
          log::Scope scope("admin", ctx.trace_id, ctx.request_id);
          return srv_.admin(*P, o, ctx);
        };
        // Heavy operations (diagnostics, storage verify, log search, backups, webhook
        // tests) run on the blocking pool; the event loop keeps serving other clients.
        Result<json::value> res = std::unexpected(Error{Errc::unavailable, ""});
        try {
          auto node = jsonu::str(o, "node");  // answered by another node: synchronous cluster HTTP client
          auto wl = !node.empty() && node != b_.node_id() ? std::string("forward") : exec::admin_workload(jsonu::str(o, "op"));
          res = co_await exec::offload(std::move(wl), std::move(run));
        } catch (const exec::Overloaded& e) {
          res = std::unexpected(Error{Errc::unavailable, e.what()});
        }
        if (!res) reply_err(f.corr, res.error());
        else reply_json(f.corr, *res);
        break;
      }
      default:
        reply_err(f.corr, {Errc::invalid_argument, std::format("unknown op {}", static_cast<int>(f.op))});
    }
    co_return true;
  }

  bool on_connect(std::uint32_t corr, std::string_view body) {
    auto o = parse_json(body);
    auth::Credentials c;
    c.user = jsonu::str(o, "user");
    c.password = jsonu::str(o, "password");
    c.token = jsonu::str(o, "token");
    c.tls_subject = tls_subject_;
    c.peer_ip = peer_;
    c.channel = kChannel;
    client_id_ = jsonu::str(o, "client_id");
    ordered_ = jsonu::boolean(o, "ordered_publish", false);
    c.surface = "broker";
    bool has_creds = !c.user.empty() || !c.token.empty() || !c.tls_subject.empty();
    const auto& pol = pols().policy("broker");
    std::string method = !c.token.empty() ? "token" : !c.user.empty() ? "password" : "mtls";
    // Anonymous sessions are allowed when the broker or any operation class permits them;
    // every operation is then checked against its own class policy.
    bool any_anonymous = pol.mode != "required";
    for (auto* cls : {"producer", "consumer", "task"}) any_anonymous |= pols().policy(cls).mode != "required";
    auto anonymous = [&] {
      reply_json(corr, server_info());
      b_.connections().identify(conn_, "anonymous", client_id_, "", "");
      return true;
    };
    // An open broker port asks for nothing, but one class of operations, or management, may:
    // a login that is valid counts there, any other is ignored.
    const bool open = pol.mode == "none";
    if ((open && c.user.empty() && c.token.empty()) || (!has_creds && any_anonymous)) return anonymous();
    if (has_creds && !open && !pol.allows(method)) {
      b_.connections().reject("authentication method not allowed");
      close_reason_ = "method " + method + " not allowed";
      reply_err(corr, {Errc::unauthenticated, std::format("authentication method '{}' is not allowed on the broker (allowed: {})", method,
                                                          [&] { std::string a; for (auto& m : pol.methods) a += (a.empty() ? "" : ",") + m; return a; }())});
      return false;
    }
    auto res = srv_.auth().authenticate(c);
    if (!res && open) return anonymous();
    if (!res) {
      b_.connections().reject("authentication failed");
      log::audit(c.user.empty() ? peer_ : c.user, "connect", peer_, false);
      close_reason_ = "authentication failed";
      reply_err(corr, res.error());
      return false;
    }
    auto confined = b_.tenants().confines(res->tenant);
    if (!confined) {
      b_.connections().reject("unknown tenant");
      close_reason_ = confined.error().message;
      log::audit(res->name, "connect", peer_, false, {{"tenant", res->tenant}, {"reason", confined.error().message}});
      reply_err(corr, confined.error());
      return false;
    }
    if (*confined) {
      res->confined = true;
      // A client that sends CONNECT again, with a new token before the old one expires, is
      // still one connection.
      if (auto q = tenant_counted_ == res->tenant ? Result<void>{} : b_.tenants().on_connect(res->tenant); !q) {
        b_.connections().reject("tenant quota");
        close_reason_ = q.error().message;
        log::audit(res->name, "connect", peer_, false, {{"tenant", res->tenant}, {"reason", q.error().message}});
        reply_err(corr, q.error());
        return false;
      }
      if (!tenant_counted_.empty() && tenant_counted_ != res->tenant) b_.tenants().on_disconnect(tenant_counted_);
      tenant_counted_ = res->tenant;
      std::lock_guard lk(out_mu_);
      if (meter_) meter_->buffered.fetch_sub(std::exchange(metered_, 0), std::memory_order_relaxed);
      meter_ = b_.tenants().meter(res->tenant);
      note_buffered_locked();
    }
    principal_ = *res;
    authed_ = true;
    expires_ = principal_.expires_at_ms;
    if (principal_.expires_at_ms) srv_.note_expiry(principal_.expires_at_ms);
    b_.connections().identify(conn_, principal_.name, client_id_, principal_.token_id, principal_.tenant);
    log::audit(principal_.name, "connect", peer_, true, {{"method", principal_.method}, {"token_id", principal_.token_id}});
    reply_json(corr, server_info());
    return true;
  }

  json::object server_info() const {
    return json::object{{"server", "rstratix"}, {"version", RSTRATIX_VERSION}, {"protocol", proto::kVersion},
                        {"node_id", b_.node_id()}, {"principal", principal_.name}, {"connection_id", owner_},
                        {"max_payload", srv_.limits().max_payload.load()}, {"tls", !tls_subject_.empty()}, {"transport", kChannel}};
  }

  awaitable<void> do_fetch(std::uint32_t corr, std::string st, std::uint32_t part, std::uint64_t off,
                           std::uint64_t max, std::uint64_t max_bytes, std::uint64_t wait_ms) {
    auto meter = b_.tenants().meter_of(st);
    if (meter && meter->delivery.limited()) {  // the tenant's delivery rate: only this fetch waits
      bool waited = false;
      while (!closed_ && !meter->delivery.available()) {
        if (!std::exchange(waited, true)) meter->held_back.fetch_add(1, std::memory_order_relaxed);
        co_await sleep_us(std::clamp<std::uint64_t>(meter->delivery.debt_us(), 5'000, 100'000));
      }
      max = std::min(max, std::max<std::uint64_t>(1, meter->delivery.available()));
    }
    Result<std::vector<Message>> res;
    if (auto s = b_.stream(st); s && s->slow(part, off))
      res = co_await exec::offload("tier_read", [this, self = shared_from_this(), st, part, off, max, max_bytes] { return b_.fetch(st, part, off, max, max_bytes); });
    else res = b_.fetch(st, part, off, max, max_bytes);
    if (res && res->empty() && wait_ms > 0) {
      // The broker holds only a weak reference to the timer: a fetch still waiting when the
      // node stops must not leave one behind that outlives the event loop.
      struct Unreg {
        Broker& b;
        std::uint64_t id = 0;
        ~Unreg() {
          if (id) b.cancel_waiter(id);
        }
      } waiter{b_};
      auto timer = std::make_shared<asio::steady_timer>(stream_.get_executor());
      timer->expires_after(std::chrono::milliseconds(wait_ms));
      auto ex = stream_.get_executor();
      waiter.id = b_.add_waiter(st, part, off, [wt = std::weak_ptr(timer), ex] {
        asio::post(ex, [wt] {
          if (auto t = wt.lock()) t->cancel();
        });
      });
      boost::system::error_code ec;
      co_await timer->async_wait(asio::redirect_error(use_awaitable, ec));
      res = b_.fetch(st, part, off, max, max_bytes);
    }
    if (!res) {
      reply_err(corr, res.error());
      co_return;
    }
    if (meter) {
      meter->delivery.charge(res->size());
      meter->delivered.fetch_add(res->size(), std::memory_order_relaxed);
    }
    std::string body;
    Writer w(body);
    w.varint(res->size());
    for (auto& m : *res) encode_message(w, m);
    reply_ok(corr, body);
  }

  TcpServer& srv_;
  Broker& b_;
  Stream stream_;
  asio::steady_timer signal_;
  using Gate = std::shared_ptr<std::atomic<bool>>;
  bool ordered_ = false;               // CONNECT option ordered_publish
  std::map<std::string, Gate> order_;  // stream -> true while publishes to it are refused
  std::string tenant_counted_;  // tenant whose connection count includes this session
  std::map<std::pair<std::string, std::uint64_t>, std::vector<std::uint64_t>> shard_consumers_;  // (queue, id) -> id per shard
  std::uint64_t get_rr_ = 0;
  std::uint64_t owner_;
  bool closed_ = false;
  bool adopted_ = false, migrated_ = false;  // moved in from / out to another session (move_to)
  std::weak_ptr<SessionBase> successor_;     // migrated: the session that has the connection now
  std::uint64_t slot_ = 0, epoch_ = 0;       // on a cache loop: TcpServer::cache_home
  unsigned loop_ = 0;
  std::string pending_in_;                   // adopted: bytes read before the move
  static constexpr std::size_t kBulkRead = 4096;
  ReadWait read_wait_;                       // plain TCP: how the reader waits for small requests

  std::mutex out_mu_;
  std::string out_buf_;
  // Large payloads queued by reference instead of copied into out_buf_: `at` is where
  // their bytes go in the byte stream (after out_buf_[0, at)). Kept alive by `keep`
  // until written. Both under out_mu_.
  struct OutRef {
    std::size_t at;
    std::shared_ptr<const void> keep;
    std::string_view bytes;
  };
  std::vector<OutRef> out_refs_;
  std::size_t out_ref_bytes_ = 0;
  std::shared_ptr<TenantMeter> meter_;  // set at login of a tenant (under out_mu_)
  std::int64_t metered_ = 0;            // this session's part of meter_->buffered
  std::size_t writing_bytes_ = 0;  // bytes of the write in progress (under out_mu_)
  bool write_scheduled_ = false, closed_out_ = false, writing_ = false;
  std::vector<std::weak_ptr<SessionBase>> congested_;  // subscribers to wait for (subscriber backpressure)
  // Cache Pub/Sub messages for this session, queued by publishers on their own threads.
  // A leaf lock: a publisher runs its command under its own out_mu_ and must not take
  // ours (two sessions publishing to each other would deadlock). drain_push moves the
  // bytes into out_buf_ on this session's executor. Declared before resp_ so it outlives
  // the subscription (resp_'s destructor unsubscribes).
  std::mutex push_mu_;
  std::string push_buf_;
  std::atomic<bool> push_closed_{false};  // set by do_close: drop further messages
  enum class Mode : std::uint8_t { unknown, binary, resp };
  Mode mode_ = Mode::unknown;  // decided by the first bytes (consume)
  std::unique_ptr<cache::RespSession> resp_;
  std::vector<std::string_view> resp_argv_;

  std::atomic<bool> authed_{false};
  std::atomic<std::int64_t> expires_{0};  // when the credentials end (0 = never)
  auth::Principal principal_;
  std::string tls_subject_, client_id_, peer_, close_reason_;
  std::map<std::string, auth::Principal> anon_;
  const auth::Principal& anonymous(const std::string& cls) {
    auto it = anon_.find(cls);
    if (it == anon_.end()) it = anon_.emplace(cls, auth::surface_principal(cls)).first;
    return it->second;
  }
  std::shared_ptr<ConnectionStats> conn_;
  std::unordered_map<std::uint64_t, std::uint64_t> subs_;  // client sid -> broker sub id
  double tokens_ = 0;
  std::shared_ptr<const TcpServer::PolicySet> pol_;  // cached auth policies (see TcpServer::PolicySet)
  std::uint64_t pol_gen_ = 0;
  std::int64_t last_refill_ = 0;
};

// ===================================================================== server
TcpServer::TcpServer(asio::io_context& io, Broker& broker, auth::AuthProvider& auth,
                     std::shared_ptr<asio::ssl::context> tls)
    : io_(io), broker_(broker), auth_(auth), tls_(std::move(tls)), refresh_timer_(io) {
  limits_.refresh(broker_.config());
}

TcpServer::~TcpServer() {
  shutdown_ = true;
  stop();
  cache_loops().stop_cache_loops();  // of the other listener too: they may serve sessions of this one
  refresh_timer_.cancel();
}

void TcpServer::start(const std::string& host, std::uint16_t port, int backlog) {
  host_ = host;
  backlog_ = backlog;
  if (running_) return;
  // A fresh acceptor per start (SO_REUSEPORT) makes stop/start safe from any thread,
  // including an I/O thread serving the admin request: nothing waits on the I/O pool.
  auto acc = std::make_shared<tcp::acceptor>(asio::make_strand(io_));
  tcp::endpoint ep(asio::ip::make_address(host), port ? port : port_);
  acc->open(ep.protocol());
  acc->set_option(asio::socket_base::reuse_address(true));
  acc->set_option(asio::detail::socket_option::boolean<SOL_SOCKET, SO_REUSEPORT>(true));
  acc->bind(ep);
  acc->listen(backlog);
  auto bound = acc->local_endpoint().port();
  std::shared_ptr<QuicServer> quic;
  std::shared_ptr<UdpServer> udp;
  std::shared_ptr<kafka::Gateway> kafka;
  if (quic_cfg_) {
    auto o = *quic_cfg_;
    o.host = host;
    if (!o.port) o.port = quic_port_;  // a restart keeps an ephemeral port
    o.allow = [this](const std::string& ip) { return address_allowed(ip); };
    o.on_stream = [this](std::shared_ptr<quic::Pipe> p) { accept_quic(std::move(p)); };
    auto q = QuicServer::start(std::move(o));
    if (!q) throw std::runtime_error(q.error().message);
    quic = std::move(*q);
    quic_port_ = quic->port();
  }
  if (udp_cfg_) {
    udp = std::make_shared<UdpServer>(*this, host, *udp_cfg_ ? *udp_cfg_ : udp_port_);
    udp_port_ = udp->port();
  }
  if (kafka_cfg_) {
    auto o = *kafka_cfg_;
    if (!o.port) o.port = kafka_port_;
    kafka = std::make_shared<kafka::Gateway>(io_, *this, tls_, host, std::move(o));
    kafka_port_ = kafka->port();
  }
  port_ = bound;
  {
    std::lock_guard lk(mu_);
    acceptor_ = acc;
    quic_ = quic;
    udp_ = udp;
    kafka_ = kafka;
  }
  running_ = true;
  asio::co_spawn(acc->get_executor(), accept_loop(acc), asio::detached);
  if (!refresh_started_.exchange(true)) asio::co_spawn(io_, refresh_loop(), asio::detached);
  started_at_ = now_ms();
  log::emit(log::Level::info, "listener", std::format("binary protocol listening on {}:{}{}", host, port_, tls_ ? " (TLS)" : ""),
            {{"port", std::to_string(port_)}});
  if (quic) log::emit(log::Level::info, "listener", std::format("QUIC listening on {}:{}", host, quic->port()), {{"port", std::to_string(quic->port())}});
  if (udp) log::emit(log::Level::info, "listener", std::format("UDP publish listener on {}:{} (not encrypted)", host, udp->port()), {{"port", std::to_string(udp->port())}});
  if (kafka) log::emit(log::Level::info, "listener", std::format("Kafka protocol listening on {}:{}{}", host, kafka->port(), tls_ ? " (TLS)" : ""), {{"port", std::to_string(kafka->port())}});
}

std::uint16_t TcpServer::kafka_port() const {
  std::lock_guard lk(mu_);
  return kafka_ ? kafka_->port() : 0;
}
std::uint16_t TcpServer::quic_port() const {
  std::lock_guard lk(mu_);
  return quic_ ? quic_->port() : 0;
}
std::uint16_t TcpServer::udp_port() const {
  std::lock_guard lk(mu_);
  return udp_ ? udp_->port() : 0;
}

bool TcpServer::address_allowed(const std::string& ip) const {
  std::lock_guard lk(mu_);
  return allow_.empty() || auth::ip_allowed(allow_, ip);
}

void TcpServer::accept_quic(std::shared_ptr<quic::Pipe> p) {
  QuicStream s(asio::make_strand(io_), p);
  if (auto why = refuse_connection()) {
    std::string f, frame;
    Writer w(f);
    proto::encode_error(w, Errc::unavailable, *why);
    proto::append_frame(frame, Op::ERR, 0, f);
    p->write(asio::buffer(frame), [](boost::system::error_code, std::size_t) {});
    return;  // `s` closes the stream once this is sent
  }
  std::make_shared<Session<QuicStream>>(*this, std::move(s))->start();
}

void TcpServer::restart() {
  stop();
  start(host_, port_, backlog_);
}

void TcpServer::stop(bool close_sessions) {
  std::shared_ptr<tcp::acceptor> acc;
  std::shared_ptr<QuicServer> quic;  // destroyed at the end: sessions may say goodbye first
  std::shared_ptr<UdpServer> udp;
  std::shared_ptr<kafka::Gateway> kafka;
  {
    std::lock_guard lk(mu_);
    acc = std::move(acceptor_);
    quic = std::move(quic_);
    udp = std::move(udp_);
    kafka = std::move(kafka_);
  }
  running_ = false;
  kafka.reset();
  udp.reset();  // joins its thread; what it already accepted is still answered
  if (acc) asio::post(acc->get_executor(), [acc] {
      boost::system::error_code ec;
      acc->close(ec);
    });
  if (!close_sessions) return;
  std::vector<std::shared_ptr<SessionBase>> live;
  {
    std::lock_guard lk(mu_);
    for (auto& [_, w] : sessions_)
      if (auto s = w.lock()) live.push_back(std::move(s));
  }
  for (auto& s : live) s->close_with("listener stopped");
}

std::size_t TcpServer::connections() const {
  std::lock_guard lk(mu_);
  return sessions_.size();
}

void TcpServer::register_session(std::uint64_t id, std::weak_ptr<SessionBase> s) {
  std::lock_guard lk(mu_);
  sessions_[id] = std::move(s);
}

void TcpServer::unregister_session(std::uint64_t id) {
  std::lock_guard lk(mu_);
  sessions_.erase(id);
}

TcpServer::CacheHome TcpServer::cache_home(std::uint64_t slot, bool create) {
  if (loops_of_) return loops_of_->cache_home(slot, create);
  std::lock_guard lk(loops_mu_);
  if (loops_.empty()) {
    if (shutdown_ || !create) return {};
    auto cfg = broker_.config();
    bool single = broker_.cache().single();
    unsigned n = single ? 1 : cfg.cache_io_threads;
    if (!n && core_budget_) n = core_budget_();
    if (!n) {
      cpu_set_t set;
      n = ::sched_getaffinity(0, sizeof set, &set) == 0 ? static_cast<unsigned>(CPU_COUNT(&set)) : std::thread::hardware_concurrency();
    }
    max_loops_ = std::clamp(n, 1u, 256u);
    bool grow = cfg.cache_threading == "auto" && max_loops_ > 1;
    active_ = 0;
    add_loops_locked(grow ? 1 : max_loops_);
    set_active_locked(grow ? 1 : max_loops_, single ? "single-threaded" : grow ? "auto" : "multi-threaded");
    auto& first = *loops_[0];
    if (grow) asio::post(first.ctx, [this, &first] { watch_load(first); });
    if (single) {  // this loop removes expired keys from now on
      broker_.cache().stop();
      asio::post(first.ctx, [this, &first] { remove_expired(first); });
    }
  }
  auto i = static_cast<unsigned>(slot % active_);
  return {loops_[i]->ctx.get_executor(), i, loop_epoch_.load(std::memory_order_relaxed)};
}

void TcpServer::add_loops_locked(unsigned upto) {
  auto cpus = parse_cpu_list(broker_.config().cpu_affinity);
  for (auto i = static_cast<unsigned>(loops_.size()); i < upto; ++i) {
    auto l = std::make_unique<CacheLoop>();
    l->thread = std::thread([ctx = &l->ctx, i, cpus] {
      log::set_thread_service("cache");
      ops::set_thread_name("rsx-cache-" + std::to_string(i));
      if (!cpus.empty()) {
        cpu_set_t set;
        CPU_ZERO(&set);
        CPU_SET(cpus[i % cpus.size()], &set);
        pthread_setaffinity_np(pthread_self(), sizeof set, &set);
      }
      ctx->run();
    });
    loops_.push_back(std::move(l));
  }
}

void TcpServer::set_active_locked(unsigned n, const char* why) {
  m_cache_loops.add(static_cast<std::int64_t>(n) - static_cast<std::int64_t>(active_.load()));
  active_ = n;
  busy_ticks_ = idle_ticks_ = 0;
  loop_epoch_.fetch_add(1, std::memory_order_relaxed);
  if (n) log::emit(log::Level::info, "cache", std::format("cache connections served by {} event loop{} ({})", n, n == 1 ? "" : "s", why), {{"threads", std::to_string(n)}});
}

namespace {
double thread_cpu_s(std::thread& t) {
  clockid_t c;
  timespec ts{};
  if (pthread_getcpuclockid(t.native_handle(), &c) != 0 || ::clock_gettime(c, &ts) != 0) return 0;
  return static_cast<double>(ts.tv_sec) + static_cast<double>(ts.tv_nsec) / 1e9;
}
}  // namespace

void TcpServer::watch_load(CacheLoop& first) {
  {
    std::lock_guard lk(loops_mu_);
    if (loops_.empty()) return;  // stopping
    auto now = std::chrono::steady_clock::now();
    double secs = std::chrono::duration<double>(now - last_tick_).count(), used = 0;
    bool valid = last_tick_ != std::chrono::steady_clock::time_point{};
    last_tick_ = now;
    for (auto& l : loops_) {
      auto c = thread_cpu_s(l->thread);
      used += c - std::exchange(l->cpu_s, c);
    }
    if (valid && secs > 0) {
      double busy = used / secs;  // in cores
      busy_ticks_ = active_ < max_loops_ && busy > 0.70 * active_ ? busy_ticks_ + 1 : 0;
      idle_ticks_ = active_ > 1 && busy < 0.35 * (active_ / 2) ? idle_ticks_ + 1 : 0;
      if (busy_ticks_ >= 2) {
        auto n = std::min(active_.load() * 2, max_loops_);
        add_loops_locked(n);
        set_active_locked(n, "auto: busy");
      } else if (idle_ticks_ >= 50) {
        set_active_locked(active_ / 2, "auto: little to do");
      }
    }
  }
  first.tick.expires_after(std::chrono::milliseconds(100));
  first.tick.async_wait([this, &first](boost::system::error_code ec) {
    if (!ec) watch_load(first);
  });
}

// At most a quarter of the loop's time, 1 ms at once: requests never wait long for it.
void TcpServer::remove_expired(CacheLoop& first) {
  bool done = broker_.cache().expire_slice(std::chrono::milliseconds(1));
  auto every = std::max(10u, broker_.cache().settings().expiry_interval_ms);
  first.expiry.expires_after(std::chrono::milliseconds(done ? every : 3));
  first.expiry.async_wait([this, &first](boost::system::error_code ec) {
    if (!ec) remove_expired(first);
  });
}

void TcpServer::set_cache_loops(unsigned n) {
  if (loops_of_) return loops_of_->set_cache_loops(n);
  std::lock_guard lk(loops_mu_);
  if (loops_.empty() || broker_.cache().single()) return;
  n = std::clamp(n, 1u, max_loops_);
  add_loops_locked(n);
  if (n != active_) set_active_locked(n, "set");
}

void TcpServer::stop_cache_loops() {
  std::vector<std::unique_ptr<CacheLoop>> v;
  {
    std::lock_guard lk(loops_mu_);
    v.swap(loops_);
    if (v.empty()) return;
    set_active_locked(0, "");
    last_tick_ = {};
  }
  for (auto& l : v) l->work.reset(), l->ctx.stop();
  for (auto& l : v)
    if (l->thread.joinable()) l->thread.join();
  if (broker_.cache().single()) broker_.cache().start();  // until the loops start again, or the broker stops
  // destroying the contexts destroys the sessions still parked on them
}

unsigned TcpServer::cache_loop_count() const {
  auto& t = cache_loops();
  std::lock_guard lk(t.loops_mu_);
  return static_cast<unsigned>(t.loops_.size());
}

bool TcpServer::principal_valid(const auth::Principal& p) const { return !validator_ || validator_(p); }

auth::AuthPolicy TcpServer::policy(const std::string& surface) const {
  if (policy_) return policy_(surface);
  auth::AuthPolicy p;
  p.mode = auth_.required() ? "required" : "none";
  return p;
}

const auth::AuthPolicy& TcpServer::PolicySet::policy(std::string_view cls) const {
  static const auth::AuthPolicy none{"required", {}};
  auto it = by_class.find(cls);
  return it == by_class.end() ? none : it->second;
}

std::shared_ptr<const TcpServer::PolicySet> TcpServer::policy_set() const {
  auto gen = policy_generation();
  std::lock_guard lk(pol_mu_);
  if (pol_cache_ && pol_cache_gen_ == gen) return pol_cache_;
  auto s = std::make_shared<PolicySet>();
  for (auto* cls : {"broker", "producer", "consumer", "task", "management"}) s->by_class.emplace(cls, policy(cls));
  {
    std::lock_guard lk2(mu_);
    s->classes.insert(classes_.begin(), classes_.end());
  }
  pol_cache_ = std::move(s);
  pol_cache_gen_ = gen;
  return pol_cache_;
}

bool TcpServer::serves(const std::string& cls) const {
  std::lock_guard lk(mu_);
  return classes_.empty() || classes_.contains(cls) || cls == "management";
}

Result<json::value> TcpServer::admin(const auth::Principal& p, const json::object& req, const AdminContext& ctx) {
  if (admin_) return admin_(p, req, ctx);
  return admin_call(broker_, p, req);
}

std::size_t TcpServer::close_where(const std::function<bool(std::uint64_t)>& pred, const std::string& reason) {
  std::vector<std::shared_ptr<SessionBase>> victims;
  {
    std::lock_guard lk(mu_);
    for (auto& [id, w] : sessions_)
      if (pred(id))
        if (auto s = w.lock()) victims.push_back(std::move(s));
  }
  for (auto& s : victims) s->close_with(reason);
  return victims.size();
}

awaitable<void> TcpServer::refresh_loop() {
  while (!shutdown_) {
    refresh_timer_.expires_after(std::chrono::seconds(1));
    boost::system::error_code ec;
    co_await refresh_timer_.async_wait(asio::redirect_error(use_awaitable, ec));
    if (shutdown_) break;
    limits_.refresh(broker_.config());
    // Re-validate sessions only when something can have invalidated them: a change of
    // tokens/users/roles/policies (revision), or a token expiry coming due. With a
    // million idle connections a blind per-second sweep would cost a core.
    auto rev = revision_ ? revision_() : ++blind_rev_;
    auto now = now_ms();
    if (rev == last_revision_ && now < next_expiry_.load()) continue;
    last_revision_ = rev;
    // Before the sessions are read: a login during the sweep notes its expiry for the next one.
    next_expiry_ = std::numeric_limits<std::int64_t>::max();
    std::vector<std::shared_ptr<SessionBase>> live;
    {
      std::lock_guard lk(mu_);
      live.reserve(sessions_.size());
      for (auto& [_, w] : sessions_)
        if (auto s = w.lock()) live.push_back(std::move(s));
    }
    std::int64_t next = std::numeric_limits<std::int64_t>::max();
    for (auto& s : live) {
      s->revalidate();
      if (auto e = s->expires_at(); e > now) next = std::min(next, e);
    }
    note_expiry(next);
  }
}

std::optional<std::string> TcpServer::refuse_connection() {
  if (draining_) {
    broker_.connections().reject("node draining");
    return "node " + broker_.node_id() + " is draining; connect to another node";
  }
  // Admission: the listener's own limit, then the node-wide gate (effective
  // max_connections and resource pressure, maintained by the resource manager).
  auto& adm = broker_.admission();
  bool listener_full = limits_.max_connections.load() && connections() >= limits_.max_connections.load();
  if (listener_full) adm.connections_rejected.fetch_add(1, std::memory_order_relaxed);
  if (!listener_full && adm.admit_connection(broker_.connections().active())) return std::nullopt;
  auto max = listener_full ? limits_.max_connections.load() : adm.max_connections.load();
  std::string why = adm.connections_closed.load() && !listener_full
                        ? "node " + broker_.node_id() + " is under resource pressure and not accepting new connections; retry later or connect to another node"
                        : std::format("node {} is at its connection limit ({}); retry later or connect to another node", broker_.node_id(), max);
  broker_.connections().reject(listener_full || !adm.connections_closed.load() ? "max_connections" : "resource pressure");
  static std::atomic<std::int64_t> last_log{0};
  if (auto now = now_ms(); now - last_log.load() >= 1000) {  // at most one line per second during a storm
    last_log = now;
    log::emit(log::Level::warn, "listener", "connection rejected", {{"reason", why}, {"open", std::to_string(broker_.connections().active())}});
  }
  return why;
}

awaitable<void> TcpServer::accept_loop(std::shared_ptr<tcp::acceptor> acc) {
  for (;;) {
    tcp::socket sock(asio::make_strand(io_));
    boost::system::error_code ec;
    co_await acc->async_accept(sock, asio::redirect_error(use_awaitable, ec));
    if (ec) {
      if (ec == asio::error::operation_aborted || !acc->is_open()) break;
      log::emit(log::Level::warn, "listener", "accept failed", {{"error", ec.message()}});
      continue;
    }
    {
      boost::system::error_code pe;
      auto ep = sock.remote_endpoint(pe);
      std::vector<std::string> allow;
      {
        std::lock_guard lk(mu_);
        allow = allow_;
      }
      if (!allow.empty() && (pe || !auth::ip_allowed(allow, ep.address().to_string()))) {
        broker_.connections().reject("ip not in listener allowlist");
        log::emit(log::Level::warn, "listener", "connection refused: address not in allowlist",
                  {{"remote", pe ? std::string("?") : ep.address().to_string()}, {"port", std::to_string(port_)}});
        sock.close(ec);
        continue;
      }
    }
    if (auto why = refuse_connection()) {
      std::string f;
      Writer w(f);
      proto::encode_error(w, Errc::unavailable, *why);
      std::string frame;
      proto::append_frame(frame, Op::ERR, 0, f);
      sock.non_blocking(true, ec);
      asio::write(sock, asio::buffer(frame), ec);  // tiny frame on a fresh socket: fits the send buffer
      sock.close(ec);
      continue;
    }
    sock.set_option(tcp::no_delay(limits_.nodelay.load()), ec);
    if (auto n = limits_.sndbuf.load()) sock.set_option(asio::socket_base::send_buffer_size(static_cast<int>(n)), ec);
    if (auto n = limits_.rcvbuf.load()) sock.set_option(asio::socket_base::receive_buffer_size(static_cast<int>(n)), ec);
    if (tls_) {
      auto s = std::make_shared<Session<asio::ssl::stream<tcp::socket>>>(
          *this, asio::ssl::stream<tcp::socket>(std::move(sock), *tls_));
      s->start();
    } else {
      auto s = std::make_shared<Session<tcp::socket>>(*this, std::move(sock));
      s->start();
    }
  }
}

}  // namespace rstratix::net
