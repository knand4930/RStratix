#include <cerrno>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <sys/time.h>
#include "rstratix/client/client.hpp"

#include <boost/asio.hpp>
#include <boost/asio/ssl.hpp>
#include <condition_variable>
#include <cstring>
#include <format>
#include <random>

#include "rstratix/common/json_util.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/net/quic.hpp"

namespace rstratix::client {

namespace asio = boost::asio;
namespace json = boost::json;
using tcp = asio::ip::tcp;
using proto::Op;

struct Client::Impl {
  asio::io_context io;
  asio::strand<asio::io_context::executor_type> strand{io.get_executor()};
  std::unique_ptr<asio::ssl::context> ssl_ctx;
  std::unique_ptr<tcp::socket> plain;
  std::unique_ptr<asio::ssl::stream<tcp::socket>> tls;
  std::unique_ptr<net::QuicClient> quic_conn;
  std::unique_ptr<net::QuicStream> quic;
  asio::steady_timer signal{strand};
  std::mutex out_mu;
  std::string out;
  bool scheduled = false;
  std::thread thread;
  struct Later {
    std::function<void()> fn;
    std::shared_ptr<asio::steady_timer> timer;
  };
  std::map<std::uint32_t, Later> later;  // run_later; under Client::pend_mu_

  tcp::socket& lowest() { return tls ? tls->next_layer() : *plain; }
  void shut() {
    if (quic) return quic->close();
    boost::system::error_code ec;
    lowest().shutdown(tcp::socket::shutdown_both, ec);
    lowest().close(ec);
  }
};

Client::Client(Options o) : opts_(std::move(o)), impl_(std::make_unique<Impl>()) {}

Client::~Client() { close(); }

void Client::close() {
  // What was sent without waiting (acks, mostly) may still be here: dropping it would have
  // finished jobs done again. The answer to a ping comes after all of it was handled.
  if (loose_ && !closed_ && impl_->thread.get_id() != std::this_thread::get_id()) (void)call(Op::PING, {}, std::chrono::seconds(1));
  if (closed_.exchange(true)) {
    if (impl_->thread.joinable() && impl_->thread.get_id() != std::this_thread::get_id()) impl_->thread.join();
    return;
  }
  asio::post(impl_->strand, [this] {
    impl_->shut();
    impl_->signal.cancel();
    std::lock_guard lk(pend_mu_);  // the thread ends only when no timer runs
    for (auto& [_, l] : impl_->later)
      if (l.timer) l.timer->cancel();
  });
  if (impl_->thread.joinable() && impl_->thread.get_id() != std::this_thread::get_id()) impl_->thread.join();
  fail_pending("connection closed");
  cb_thread_.request_stop();
  cb_cv_.notify_all();
}

bool Client::close_and_wait() {
  close();
  if (cb_thread_.get_id() == std::this_thread::get_id()) return false;
  cb_thread_.request_stop();
  cb_cv_.notify_all();
  if (cb_thread_.joinable()) cb_thread_.join();
  return true;
}

// closed_ is set: every request waiting for a reply gets an error, blocking and
// asynchronous ones alike. Callbacks run without the lock, they may call back in.
void Client::fail_pending(const char* why) {
  std::map<std::uint32_t, ReplyFn> cbs;
  std::map<std::uint32_t, Impl::Later> later;
  {
    std::lock_guard lk(pend_mu_);
    for (auto& [_, p] : pending_) {
      std::string b;
      Writer w(b);
      proto::encode_error(w, Errc::unavailable, why);
      p.set_value({Op::ERR, b});
    }
    pending_.clear();
    cbs.swap(pending_cb_);
    later.swap(impl_->later);
  }
  for (auto& [_, cb] : cbs) cb(err(Errc::unavailable, why));
  for (auto& [_, l] : later) {  // what still waited is refused now
    if (l.timer) l.timer->cancel();
    l.fn();
  }
}

namespace {
// Blocking connect bounded by `timeout` (a plain connect to a crashed host waits for the
// kernel's SYN retries, about two minutes). Linux applies SO_SNDTIMEO to connect().
void connect_bounded(tcp::socket& s, const tcp::resolver::results_type& eps, std::chrono::milliseconds timeout) {
  boost::system::error_code last = asio::error::host_not_found;
  for (auto& e : eps) {
    boost::system::error_code ec;
    s.close(ec);
    s.open(e.endpoint().protocol(), ec);
    if (ec) {
      last = ec;
      continue;
    }
    // ::connect on the native socket: on timeout it returns EINPROGRESS, which asio's own
    // synchronous connect would answer by polling without a limit.
    int fd = s.native_handle();
    timeval tv{static_cast<time_t>(timeout.count() / 1000), static_cast<suseconds_t>((timeout.count() % 1000) * 1000)};
    ::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
    int rc;
    do rc = ::connect(fd, e.endpoint().data(), static_cast<socklen_t>(e.endpoint().size()));
    while (rc != 0 && errno == EINTR);
    int saved = errno;
    timeval zero{0, 0};
    ::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &zero, sizeof zero);
    if (rc == 0) return;
    last = saved == EINPROGRESS || saved == EAGAIN ? make_error_code(asio::error::timed_out)
                                                   : boost::system::error_code(saved, boost::system::system_category());
  }
  throw boost::system::system_error(last);
}

// Dead-server detection (Options::dead_peer_timeout).
void detect_dead_peer(tcp::socket& s, std::chrono::milliseconds t) {
  if (t.count() <= 0) return;
  boost::system::error_code ec;
  s.set_option(asio::socket_base::keep_alive(true), ec);
  int fd = s.native_handle();
  int idle = std::max<int>(1, static_cast<int>(t.count() / 1000)), intvl = 1, cnt = 2;
  ::setsockopt(fd, IPPROTO_TCP, TCP_KEEPIDLE, &idle, sizeof idle);
  ::setsockopt(fd, IPPROTO_TCP, TCP_KEEPINTVL, &intvl, sizeof intvl);
  ::setsockopt(fd, IPPROTO_TCP, TCP_KEEPCNT, &cnt, sizeof cnt);
#ifdef TCP_USER_TIMEOUT
  unsigned int ut = static_cast<unsigned int>(t.count());
  ::setsockopt(fd, IPPROTO_TCP, TCP_USER_TIMEOUT, &ut, sizeof ut);
#endif
}
}  // namespace

Result<std::unique_ptr<Client>> Client::connect(Options opts) {
  std::unique_ptr<Client> c(new Client(std::move(opts)));
  auto& I = *c->impl_;
  I.signal.expires_at(asio::steady_timer::time_point::max());
  if (c->opts_.quic) {
    auto& o = c->opts_;
    auto q = net::QuicClient::connect({o.host, o.port, o.tls_ca, o.tls_cert, o.tls_key, o.tls_verify, o.connect_timeout, o.dead_peer_timeout});
    if (!q) return err(Errc::unavailable, std::format("connect {}:{}: {}", o.host, o.port, q.error().message));
    I.quic_conn = std::move(*q);
    I.quic = std::make_unique<net::QuicStream>(I.strand, I.quic_conn->pipe());
  } else try {
    tcp::resolver res(I.io);
    auto eps = res.resolve(c->opts_.host, std::to_string(c->opts_.port));
    if (c->opts_.tls) {
      I.ssl_ctx = std::make_unique<asio::ssl::context>(asio::ssl::context::tls_client);
      if (!c->opts_.tls_ca.empty()) I.ssl_ctx->load_verify_file(c->opts_.tls_ca);
      else I.ssl_ctx->set_default_verify_paths();
      if (!c->opts_.tls_cert.empty()) {
        I.ssl_ctx->use_certificate_chain_file(c->opts_.tls_cert);
        I.ssl_ctx->use_private_key_file(c->opts_.tls_key, asio::ssl::context::pem);
      }
      I.tls = std::make_unique<asio::ssl::stream<tcp::socket>>(I.strand, *I.ssl_ctx);
      I.tls->set_verify_mode(c->opts_.tls_verify ? asio::ssl::verify_peer : asio::ssl::verify_none);
      if (c->opts_.tls_verify) I.tls->set_verify_callback(asio::ssl::host_name_verification(c->opts_.host));
      SSL_set_tlsext_host_name(I.tls->native_handle(), c->opts_.host.c_str());
      connect_bounded(I.tls->next_layer(), eps, c->opts_.connect_timeout);
      I.tls->handshake(asio::ssl::stream_base::client);
    } else {
      I.plain = std::make_unique<tcp::socket>(I.strand);
      connect_bounded(*I.plain, eps, c->opts_.connect_timeout);
    }
    I.lowest().set_option(tcp::no_delay(true));
    detect_dead_peer(I.lowest(), c->opts_.dead_peer_timeout);
  } catch (const std::exception& e) {
    return err(Errc::unavailable, std::format("connect {}:{}: {}", c->opts_.host, c->opts_.port, e.what()));
  }

  Client* self = c.get();
  // reader
  asio::co_spawn(I.strand, [self]() -> asio::awaitable<void> {
    auto& I = *self->impl_;
    std::string in;
    char tmp[64 * 1024];
    try {
      for (;;) {
        std::size_t n = I.quic ? co_await I.quic->async_read_some(asio::buffer(tmp), asio::use_awaitable)
                        : I.tls ? co_await I.tls->async_read_some(asio::buffer(tmp), asio::use_awaitable)
                              : co_await I.plain->async_read_some(asio::buffer(tmp), asio::use_awaitable);
        in.append(tmp, n);
        std::size_t off = 0;
        for (;;) {
          proto::FrameView f;
          auto used = proto::parse_frame(std::string_view(in).substr(off), f);
          if (!used) break;
          self->on_frame(f.op, f.corr, f.body);
          off += used;
        }
        in.erase(0, off);
        self->flush_deliveries();  // one hand-off for everything parsed from this read
      }
    } catch (const std::exception&) {
    }
    if (!self->closed_.exchange(true)) self->fail_pending("connection lost");
    I.signal.cancel();
  }, asio::detached);
  // writer
  asio::co_spawn(I.strand, [self]() -> asio::awaitable<void> {
    auto& I = *self->impl_;
    std::string local;
    while (!self->closed_) {
      {
        std::lock_guard lk(I.out_mu);
        if (I.out.empty()) I.scheduled = false;
        else local.swap(I.out);
      }
      if (local.empty()) {
        boost::system::error_code ec;
        co_await I.signal.async_wait(asio::redirect_error(asio::use_awaitable, ec));
        continue;
      }
      boost::system::error_code ec;
      if (I.quic) co_await asio::async_write(*I.quic, asio::buffer(local), asio::redirect_error(asio::use_awaitable, ec));
      else if (I.tls) co_await asio::async_write(*I.tls, asio::buffer(local), asio::redirect_error(asio::use_awaitable, ec));
      else co_await asio::async_write(*I.plain, asio::buffer(local), asio::redirect_error(asio::use_awaitable, ec));
      if (ec) co_return;
      local.clear();
    }
  }, asio::detached);
  I.thread = std::thread([self] { self->impl_->io.run(); });
  c->cb_thread_ = std::jthread([self](std::stop_token st) { self->dispatch_loop(st); });

  json::object hello{{"user", c->opts_.user}, {"password", c->opts_.password}, {"token", c->opts_.token},
                     {"client_id", c->opts_.client_id}, {"protocol", proto::kVersion}};
  if (c->opts_.ordered_publish) hello["ordered_publish"] = true;
  auto r = c->call(Op::CONNECT, json::serialize(hello), c->opts_.connect_timeout);
  if (!r) return std::unexpected(r.error());
  boost::system::error_code ec;
  auto v = json::parse(*r, ec);
  if (!ec && v.is_object()) c->info_ = v.as_object();
  std::random_device rd;
  c->inbox_prefix_ = std::format("_INBOX.{:016x}{:08x}", (static_cast<std::uint64_t>(rd()) << 32) | rd(), rd());
  return c;
}

void Client::dispatch(std::function<void()> fn) {
  {
    std::lock_guard lk(cb_mu_);
    cb_q_.push_back(std::move(fn));
  }
  cb_cv_.notify_one();
}

void Client::dispatch_loop(std::stop_token st) {
  for (;;) {
    std::function<void()> fn;
    {
      std::unique_lock lk(cb_mu_);
      cb_cv_.wait(lk, st, [&] { return !cb_q_.empty(); });
      if (cb_q_.empty()) return;
      fn = std::move(cb_q_.front());
      cb_q_.pop_front();
    }
    try {
      fn();
    } catch (const std::exception& e) {
      log::error("client callback threw: {}", e.what());
    }
  }
}

void Client::on_frame(Op op, std::uint32_t corr, std::string_view body) {
  if (op == Op::MSG) {
    Reader r(body);
    auto sid = r.varint();
    auto m = decode_message(r);
    std::function<void(Message)> h;
    {
      std::lock_guard lk(sub_mu_);
      if (auto it = subs_.find(sid); it != subs_.end()) h = it->second;
    }
    if (h) dispatch([h, m = std::move(m)]() mutable { h(std::move(m)); });
    return;
  }
  if (op == Op::DELIVER) {
    Reader r(body);
    auto d = proto::decode_deliver(r);
    // Collected and handed to the callback thread once per socket read (flush_deliveries).
    rx_deliveries_.push_back(Delivery{std::move(d.queue), d.consumer, d.tag, d.delivery_count, d.redelivered, std::move(d.msg)});
    return;
  }
  if (corr == 0) return;
  ReplyFn cb;
  {
    std::lock_guard lk(pend_mu_);
    if (auto it = pending_cb_.find(corr); it != pending_cb_.end()) {
      cb = std::move(it->second);
      pending_cb_.erase(it);
    } else if (auto p = pending_.find(corr); p != pending_.end()) {
      p->second.set_value({op, std::string(body)});
      pending_.erase(p);
      return;
    } else {
      return;
    }
  }
  if (op == Op::ERR) {
    Reader r(body);
    cb(std::unexpected(proto::decode_error(r)));
  } else {
    cb(std::string(body));
  }
}

void Client::flush_deliveries() {
  if (rx_deliveries_.empty()) return;
  // Deliveries keep their order; consecutive ones for the same consumer share one copy of
  // its handler (a std::function copy per delivery would allocate per message).
  struct Run {
    std::function<void(Delivery)> h;
    std::size_t n = 0;
  };
  std::vector<Run> runs;
  std::vector<Delivery> batch;
  batch.reserve(rx_deliveries_.size());
  {
    std::lock_guard lk(sub_mu_);
    std::uint64_t last_id = 0;
    bool have = false;
    for (auto& d : rx_deliveries_) {
      if (!have || d.consumer != last_id) {
        auto it = consumers_.find(d.consumer);
        if (it == consumers_.end()) {
          orphans_[d.consumer].push_back(std::move(d));  // beat the consume() reply
          have = false;
          continue;
        }
        last_id = d.consumer;
        have = true;
        runs.push_back({it->second, 0});
      }
      ++runs.back().n;
      batch.push_back(std::move(d));
    }
  }
  rx_deliveries_.clear();
  if (!batch.empty())
    dispatch([runs = std::move(runs), batch = std::move(batch)]() mutable {
      std::size_t i = 0;
      for (auto& r : runs)
        for (std::size_t k = 0; k < r.n; ++k) r.h(std::move(batch[i++]));
    });
}

void Client::post_io(std::function<void()> fn) { asio::post(impl_->strand, std::move(fn)); }

void Client::run_later(std::chrono::microseconds t, std::function<void()> fn) {
  auto id = next_corr_.fetch_add(1);
  {
    std::unique_lock lk(pend_mu_);
    if (closed_) {  // checked under the lock: fail_pending() must not miss this one
      lk.unlock();
      return fn();
    }
    impl_->later[id].fn = std::move(fn);
  }
  asio::post(impl_->strand, [this, id, t] {
    auto timer = std::make_shared<asio::steady_timer>(impl_->strand, t);
    {
      std::lock_guard lk(pend_mu_);
      auto it = impl_->later.find(id);
      if (closed_ || it == impl_->later.end()) return;  // fail_pending() runs it
      it->second.timer = timer;
    }
    timer->async_wait([this, id, timer](boost::system::error_code ec) {
      if (ec) return;
      std::unique_lock lk(pend_mu_);
      auto node = impl_->later.extract(id);
      lk.unlock();
      if (node) node.mapped().fn();
    });
  });
}

void Client::call_async(Op op, std::string_view body, ReplyFn done) {
  if (closed_) return done(err(Errc::unavailable, "connection closed"));
  auto corr = next_corr_.fetch_add(1);
  if (corr == 0) corr = next_corr_.fetch_add(1);
  {
    std::unique_lock lk(pend_mu_);
    if (closed_) {  // checked under the lock: fail_pending() must not miss this one
      lk.unlock();
      return done(err(Errc::unavailable, "connection closed"));
    }
    pending_cb_[corr] = std::move(done);
  }
  auto& I = *impl_;
  bool schedule = false;
  {
    std::lock_guard lk(I.out_mu);
    proto::append_frame(I.out, op, corr, body);
    if (!I.scheduled) schedule = I.scheduled = true;
  }
  if (schedule) asio::post(I.strand, [&I] { I.signal.cancel(); });
}

void Client::call_async_framed(Op op, std::string&& frame, ReplyFn done) {
  if (closed_) return done(err(Errc::unavailable, "connection closed"));
  auto corr = next_corr_.fetch_add(1);
  if (corr == 0) corr = next_corr_.fetch_add(1);
  {
    std::unique_lock lk(pend_mu_);
    if (closed_) {  // checked under the lock: fail_pending() must not miss this one
      lk.unlock();
      return done(err(Errc::unavailable, "connection closed"));
    }
    pending_cb_[corr] = std::move(done);
  }
  std::string hdr;
  proto::append_frame(hdr, op, corr, {});  // header for an empty body ...
  auto len = static_cast<std::uint32_t>(frame.size() - 4);  // ... then the real length
  Writer(hdr).fixed(len);
  std::memcpy(frame.data(), hdr.data() + kFrameHeader, 4);  // length (written after the empty-body header)
  std::memcpy(frame.data() + 4, hdr.data() + 4, kFrameHeader - 4);  // op + corr
  auto& I = *impl_;
  bool schedule = false;
  {
    std::lock_guard lk(I.out_mu);
    if (I.out.empty()) I.out.swap(frame);  // no copy
    else I.out.append(frame);
    if (!I.scheduled) schedule = I.scheduled = true;
  }
  if (schedule) asio::post(I.strand, [&I] { I.signal.cancel(); });
}

// ---------------------------------------------------------------- batching
namespace {
Result<std::vector<Result<std::uint64_t>>> parse_queue_batch_reply(std::string_view body) {
  try {
    Reader r(body);
    auto n = r.varint();
    std::vector<Result<std::uint64_t>> out;
    out.reserve(n);
    for (std::uint64_t i = 0; i < n; ++i) {
      auto code = r.u8();
      auto seq = r.varint();
      if (code == 0) out.emplace_back(seq);
      else out.emplace_back(err(static_cast<Errc>(code), "refused by the broker"));
    }
    return out;
  } catch (const std::exception& e) {
    return err(Errc::internal, std::string("bad batch reply: ") + e.what());
  }
}
std::string encode_queue_batch(const std::string& queue, const std::vector<Message>& msgs) {
  std::string b;
  Writer w(b);
  w.str(queue);
  w.varint(msgs.size());
  for (auto& m : msgs) encode_message(w, m);
  return b;
}
}  // namespace

Result<std::vector<Result<std::uint64_t>>> Client::publish_queue_batch(const std::string& queue, std::vector<Message> msgs) {
  auto r = call(Op::PUB_QUEUE_BATCH, encode_queue_batch(queue, msgs), opts_.request_timeout);
  if (!r) return std::unexpected(r.error());
  return parse_queue_batch_reply(*r);
}

Result<std::uint64_t> Client::ack_batch(const std::string& queue, const std::vector<std::uint64_t>& tags, bool wait) {
  std::string b;
  Writer w(b);
  w.str(queue);
  w.varint(tags.size());
  for (auto t : tags) w.varint(t);
  if (!wait) {
    send_nowait(Op::Q_ACK_BATCH, b);
    return tags.size();
  }
  auto r = call(Op::Q_ACK_BATCH, b, opts_.request_timeout);
  if (!r) return std::unexpected(r.error());
  Reader rd(*r);
  return rd.varint();
}

std::shared_ptr<Client::QueueProducer> Client::queue_producer(const std::string& queue, std::size_t max_batch, std::size_t max_in_flight, std::uint32_t target_ms) {
  return std::shared_ptr<QueueProducer>(new QueueProducer(*this, queue, max_batch, max_in_flight, target_ms));
}

std::shared_ptr<Client::AckBatcher> Client::ack_batcher(const std::string& queue, std::size_t max_batch) {
  return std::shared_ptr<AckBatcher>(new AckBatcher(*this, queue, max_batch));
}

void Client::QueueProducer::publish(Message m, Done done) {
  std::unique_lock lk(mu_);
  if (linger_.us) linger_.bytes += m.approx_bytes();
  q_.emplace_back(std::move(m), std::move(done));
  pump(lk);
}

std::future<Result<std::uint64_t>> Client::QueueProducer::publish(Message m) {
  auto p = std::make_shared<std::promise<Result<std::uint64_t>>>();
  auto f = p->get_future();
  publish(std::move(m), [p](Result<std::uint64_t> r) { p->set_value(std::move(r)); });
  return f;
}

std::size_t Client::QueueProducer::in_flight_limit() {
  std::lock_guard lk(mu_);
  return window_.limit();
}

std::size_t Client::StreamProducer::in_flight_limit() {
  std::lock_guard lk(mu_);
  return window_.limit();
}

std::size_t Client::EventProducer::in_flight_limit() {
  std::lock_guard lk(mu_);
  return window_.limit();
}

// Sends while the in-flight window has room; otherwise messages wait in q_ and join the
// next batch when a reply frees a slot (batching driven by back-pressure, no timers).
void Client::QueueProducer::pump(std::unique_lock<std::mutex>& lk) {
  while (auto n = window_.next(q_.size())) {
    if (c_.lingers(*this, n, lk)) return;
    n = BatchWindow::fit(q_, n);
    // Encoded straight from the pending queue: no intermediate vector, no extra moves.
    std::vector<Done> dones;
    dones.reserve(n);
    std::string body(kFrameHeader, '\0');  // header written in place when sent
    body.reserve(kFrameHeader + queue_.size() + 16 + n * (q_.front().first.payload.size() + 32));
    Writer w(body);
    w.str(queue_);
    w.varint(n);
    for (std::size_t i = 0; i < n; ++i) {
      encode_message(w, q_.front().first);
      dones.push_back(std::move(q_.front().second));
      q_.pop_front();
    }
    const auto sent = mono_us();
    window_.sent(n);
    linger_.bytes = 0;  // a rest that is left goes with the next batch
    if (q_.empty()) linger_.due = false;
    lk.unlock();
    auto self = shared_from_this();
    c_.call_async_framed(Op::PUB_QUEUE_BATCH, std::move(body), [self, sent, dones = std::move(dones)](Result<std::string> r) mutable {
      const auto now = mono_us();
      auto parsed = r ? parse_queue_batch_reply(*r) : std::unexpected(r.error());
      for (std::size_t i = 0; i < dones.size(); ++i) {
        if (!parsed) dones[i](std::unexpected(parsed.error()));
        else if (i < parsed->size()) dones[i](std::move((*parsed)[i]));
        else dones[i](err(Errc::internal, "short batch reply"));
      }
      std::unique_lock lk2(self->mu_);
      self->window_.done(dones.size(), sent, now, parsed.has_value());
      self->pump(lk2);
    });
    lk.lock();
  }
}

namespace {
std::string encode_stream_batch(const std::string& stream, const std::vector<Message>& msgs) {
  std::string b;
  Writer w(b);
  w.str(stream);
  w.varint(msgs.size());
  for (auto& m : msgs) encode_message(w, m);
  return b;
}
Result<std::vector<proto::PubAckBody::StreamAck>> parse_stream_batch_reply(const std::string& stream, std::string_view body) {
  try {
    Reader rd(body);
    std::vector<proto::PubAckBody::StreamAck> out;
    auto n = rd.varint();
    out.reserve(n);
    for (std::uint64_t i = 0; i < n; ++i) {
      proto::PubAckBody::StreamAck a;
      a.stream = stream;
      a.partition = static_cast<std::uint32_t>(rd.varint());
      a.offset = rd.varint();
      a.duplicate = rd.u8() != 0;
      out.push_back(std::move(a));
    }
    return out;
  } catch (const std::exception& e) {
    return err(Errc::internal, std::string("bad batch reply: ") + e.what());
  }
}
}  // namespace

std::shared_ptr<Client::StreamProducer> Client::stream_producer(const std::string& stream, std::size_t max_batch, std::size_t max_in_flight, std::uint32_t target_ms) {
  return std::shared_ptr<StreamProducer>(new StreamProducer(*this, stream, max_batch, max_in_flight, target_ms));
}

void Client::StreamProducer::publish(Message m, Done done) {
  std::unique_lock lk(mu_);
  if (linger_.us) linger_.bytes += m.approx_bytes();
  q_.emplace_back(std::move(m), std::move(done));
  pump(lk);
}

std::future<Result<Client::StreamProducer::Ack>> Client::StreamProducer::publish(Message m) {
  auto p = std::make_shared<std::promise<Result<Ack>>>();
  auto f = p->get_future();
  publish(std::move(m), [p](Result<Ack> r) { p->set_value(std::move(r)); });
  return f;
}

// Same back-pressure batching as QueueProducer::pump.
void Client::StreamProducer::pump(std::unique_lock<std::mutex>& lk) {
  while (auto n = window_.next(q_.size())) {
    if (c_.lingers(*this, n, lk)) return;
    n = BatchWindow::fit(q_, n);
    std::vector<Message> msgs;
    std::vector<Done> dones;
    msgs.reserve(n);
    dones.reserve(n);
    for (std::size_t i = 0; i < n; ++i) {
      msgs.push_back(std::move(q_.front().first));
      dones.push_back(std::move(q_.front().second));
      q_.pop_front();
    }
    const auto sent = mono_us();
    window_.sent(n);
    linger_.bytes = 0;  // a rest that is left goes with the next batch
    if (q_.empty()) linger_.due = false;
    lk.unlock();
    auto self = shared_from_this();
    c_.call_async(Op::PUB_BATCH, encode_stream_batch(stream_, msgs), [self, sent, dones = std::move(dones)](Result<std::string> r) mutable {
      const auto now = mono_us();
      auto parsed = r ? parse_stream_batch_reply(self->stream_, *r) : std::unexpected(r.error());
      for (std::size_t i = 0; i < dones.size(); ++i) {
        if (!parsed) dones[i](std::unexpected(parsed.error()));
        else if (i < parsed->size()) dones[i](std::move((*parsed)[i]));
        else dones[i](err(Errc::internal, "short batch reply"));
      }
      std::unique_lock lk2(self->mu_);
      self->window_.done(dones.size(), sent, now, parsed.has_value());
      self->pump(lk2);
    });
    lk.lock();
  }
}

std::shared_ptr<Client::EventProducer> Client::event_producer(std::size_t max_batch, std::size_t max_in_flight, std::uint32_t target_ms) {
  return std::shared_ptr<EventProducer>(new EventProducer(*this, max_batch, max_in_flight, target_ms));
}

void Client::EventProducer::publish(Message m, Done done) {
  std::unique_lock lk(mu_);
  if (linger_.us) linger_.bytes += m.approx_bytes();
  q_.emplace_back(std::move(m), std::move(done));
  pump(lk);
}

std::future<Result<std::uint32_t>> Client::EventProducer::publish(Message m) {
  auto p = std::make_shared<std::promise<Result<std::uint32_t>>>();
  auto f = p->get_future();
  publish(std::move(m), [p](Result<std::uint32_t> r) { p->set_value(std::move(r)); });
  return f;
}

// Same back-pressure batching as QueueProducer::pump.
void Client::EventProducer::pump(std::unique_lock<std::mutex>& lk) {
  while (auto n = window_.next(q_.size())) {
    if (c_.lingers(*this, n, lk)) return;
    n = BatchWindow::fit(q_, n);
    std::vector<Done> dones;
    dones.reserve(n);
    std::string body(kFrameHeader, '\0');
    body.reserve(kFrameHeader + 16 + n * (q_.front().first.payload.size() + q_.front().first.subject.size() + 32));
    Writer w(body);
    w.varint(n);
    for (std::size_t i = 0; i < n; ++i) {
      encode_message(w, q_.front().first);
      dones.push_back(std::move(q_.front().second));
      q_.pop_front();
    }
    const auto sent = mono_us();
    window_.sent(n);
    linger_.bytes = 0;  // a rest that is left goes with the next batch
    if (q_.empty()) linger_.due = false;
    lk.unlock();
    auto self = shared_from_this();
    c_.call_async_framed(Op::PUB_MULTI, std::move(body), [self, sent, dones = std::move(dones)](Result<std::string> r) mutable {
      const auto now = mono_us();
      std::vector<Result<std::uint32_t>> res;
      if (r) {
        try {
          Reader rd(*r);
          auto k = rd.varint();
          for (std::uint64_t i = 0; i < k; ++i) {
            auto code = rd.u8();
            auto subs = static_cast<std::uint32_t>(rd.varint());
            if (code) res.push_back(err(static_cast<Errc>(code), "publish refused"));
            else res.push_back(subs);
          }
        } catch (const std::exception& e) {
          r = err(Errc::internal, std::string("bad batch reply: ") + e.what());
        }
      }
      for (std::size_t i = 0; i < dones.size(); ++i) {
        if (!r) dones[i](std::unexpected(r.error()));
        else if (i < res.size()) dones[i](std::move(res[i]));
        else dones[i](err(Errc::internal, "short batch reply"));
      }
      std::unique_lock lk2(self->mu_);
      self->window_.done(dones.size(), sent, now, r.has_value());
      self->pump(lk2);
    });
    lk.lock();
  }
}

template <class P>
bool Client::lingers(P& p, std::size_t n, std::unique_lock<std::mutex>& lk) {
  if (!p.linger_.holds(n, p.q_.size(), p.window_.max_batch())) return false;
  if (std::exchange(p.linger_.armed, true)) return true;
  const std::chrono::microseconds t(p.linger_.us);
  lk.unlock();  // runs at once when the connection is closed
  run_later(t, [self = p.shared_from_this()] {
    std::unique_lock l(self->mu_);
    self->linger_.armed = false;
    self->linger_.due = !self->q_.empty();
    self->pump(l);
  });
  return true;
}

void Client::QueueProducer::linger(std::chrono::microseconds t) {
  std::lock_guard lk(mu_);
  linger_.us = std::max<std::int64_t>(0, t.count());
}

void Client::StreamProducer::linger(std::chrono::microseconds t) {
  std::lock_guard lk(mu_);
  linger_.us = std::max<std::int64_t>(0, t.count());
}

void Client::EventProducer::linger(std::chrono::microseconds t) {
  std::lock_guard lk(mu_);
  linger_.us = std::max<std::int64_t>(0, t.count());
}

void Client::AckBatcher::linger(std::chrono::microseconds t) {
  std::lock_guard lk(mu_);
  linger_ = std::max(t, std::chrono::microseconds(0));
}

void Client::AckBatcher::ack(std::uint64_t tag) {
  bool schedule = false;
  std::chrono::microseconds wait{0};
  {
    std::lock_guard lk(mu_);
    tags_.push_back(tag);
    if (linger_.count() && tags_.size() < max_batch_) wait = linger_;
    // A full batch leaves now, also when a timer is running (that one then finds less).
    if (!scheduled_ || (linger_.count() && tags_.size() == max_batch_)) schedule = scheduled_ = true;
  }
  if (schedule && wait.count()) return c_.run_later(wait, [self = shared_from_this()] { self->flush(); });
  // Flushed on the I/O thread: acks that arrive before it runs travel together.
  if (schedule) c_.post_io([self = shared_from_this()] { self->flush(); });
}

void Client::AckBatcher::flush() {
  std::vector<std::uint64_t> tags;
  {
    std::lock_guard lk(mu_);
    tags.swap(tags_);
    scheduled_ = false;
  }
  for (std::size_t i = 0; i < tags.size(); i += max_batch_) {
    std::vector<std::uint64_t> chunk(tags.begin() + static_cast<std::ptrdiff_t>(i),
                                     tags.begin() + static_cast<std::ptrdiff_t>(std::min(tags.size(), i + max_batch_)));
    (void)c_.ack_batch(queue_, chunk, false);
  }
}

void Client::send_nowait(Op op, std::string_view body) {
  loose_.store(true, std::memory_order_relaxed);
  auto& I = *impl_;
  bool schedule = false;
  {
    std::lock_guard lk(I.out_mu);
    proto::append_frame(I.out, op, 0, body);
    if (!I.scheduled) schedule = I.scheduled = true;
  }
  if (schedule) asio::post(I.strand, [&I] { I.signal.cancel(); });
}

Result<std::string> Client::call(Op op, std::string_view body, std::chrono::milliseconds timeout) {
  if (closed_) return err(Errc::unavailable, "connection closed");
  auto corr = next_corr_.fetch_add(1);
  if (corr == 0) corr = next_corr_.fetch_add(1);
  std::future<std::pair<Op, std::string>> fut;
  {
    std::lock_guard lk(pend_mu_);
    if (closed_) return err(Errc::unavailable, "connection closed");
    fut = pending_[corr].get_future();
  }
  auto& I = *impl_;
  bool schedule = false;
  {
    std::lock_guard lk(I.out_mu);
    proto::append_frame(I.out, op, corr, body);
    if (!I.scheduled) schedule = I.scheduled = true;
  }
  if (schedule) asio::post(I.strand, [&I] { I.signal.cancel(); });
  if (fut.wait_for(timeout) != std::future_status::ready) {
    std::lock_guard lk(pend_mu_);
    pending_.erase(corr);
    return err(Errc::unavailable, "request timed out");
  }
  auto [rop, rbody] = fut.get();
  if (rop == Op::ERR) {
    Reader r(rbody);
    return std::unexpected(proto::decode_error(r));
  }
  return rbody;
}

namespace {
Result<proto::PubAckBody> parse_puback(Result<std::string> r) {
  if (!r) return std::unexpected(r.error());
  Reader rd(*r);
  return proto::decode_puback(rd);
}
Result<json::object> parse_obj(Result<std::string> r) {
  if (!r) return std::unexpected(r.error());
  boost::system::error_code ec;
  auto v = json::parse(*r, ec);
  if (ec || !v.is_object()) return err(Errc::internal, "malformed JSON reply");
  return v.as_object();
}
Result<void> as_void(Result<std::string> r) {
  if (!r) return std::unexpected(r.error());
  return {};
}
}  // namespace

Result<proto::PubAckBody> Client::publish(Message m) {
  std::string b;
  Writer w(b);
  encode_message(w, m);
  return parse_puback(call(Op::PUB, b, opts_.request_timeout));
}

Result<void> Client::publish_async(Message m) {
  if (closed_) return err(Errc::unavailable, "connection closed");
  std::string b;
  Writer w(b);
  encode_message(w, m);
  send_nowait(Op::PUB, b);
  return {};
}

Result<std::uint64_t> Client::subscribe(const std::string& filter, std::function<void(Message)> handler,
                                        const std::string& group, std::uint64_t max_msgs) {
  auto sid = next_sid_.fetch_add(1);
  {
    std::lock_guard lk(sub_mu_);
    subs_[sid] = std::move(handler);
  }
  std::string b;
  Writer w(b);
  w.str(filter);
  w.str(group);
  w.varint(max_msgs);
  w.varint(sid);
  if (auto r = call(Op::SUB, b, opts_.request_timeout); !r) {
    std::lock_guard lk(sub_mu_);
    subs_.erase(sid);
    return std::unexpected(r.error());
  }
  return sid;
}

Result<void> Client::unsubscribe(std::uint64_t sid) {
  std::string b;
  Writer w(b);
  w.varint(sid);
  auto r = call(Op::UNSUB, b, opts_.request_timeout);
  std::lock_guard lk(sub_mu_);
  subs_.erase(sid);
  return as_void(r);
}

Result<Message> Client::request(const std::string& subject, std::string payload, std::chrono::milliseconds timeout,
                                Headers headers) {
  Result<void> sub_ok;
  std::call_once(inbox_once_, [&] {
    auto r = subscribe(inbox_prefix_ + ".*", [this](Message m) {
      std::lock_guard lk(req_mu_);
      if (auto it = requests_.find(m.subject); it != requests_.end()) {
        it->second.set_value(std::move(m));
        requests_.erase(it);
      }
    });
    if (!r) sub_ok = std::unexpected(r.error());
  });
  if (!sub_ok) return std::unexpected(sub_ok.error());
  auto inbox = std::format("{}.{}", inbox_prefix_, next_req_.fetch_add(1));
  std::future<Message> fut;
  {
    std::lock_guard lk(req_mu_);
    fut = requests_[inbox].get_future();
  }
  Message m;
  m.subject = subject;
  m.reply_to = inbox;
  m.payload = std::move(payload);
  m.headers = std::move(headers);
  if (auto r = publish_async(std::move(m)); !r) return std::unexpected(r.error());
  if (fut.wait_for(timeout) != std::future_status::ready) {
    std::lock_guard lk(req_mu_);
    requests_.erase(inbox);
    return err(Errc::unavailable, "request timed out");
  }
  auto reply = fut.get();
  if (auto* s = reply.header("status"); s && *s == "503") return err(Errc::no_responders, "no responders for " + subject);
  return reply;
}

Result<void> Client::flush() { return as_void(call(Op::PING, {}, opts_.request_timeout)); }

Result<proto::PubAckBody> Client::publish_stream(const std::string& stream, Message m, std::optional<std::uint32_t> partition) {
  std::string b;
  Writer w(b);
  w.str(stream);
  w.svarint(partition ? static_cast<std::int64_t>(*partition) : -1);
  encode_message(w, m);
  return parse_puback(call(Op::PUB_STREAM, b, opts_.request_timeout));
}

Result<void> Client::resume_publish(const std::string& stream) {
  std::string b;
  Writer(b).str(stream);
  auto r = call(Op::PUB_RESUME, b, opts_.request_timeout);
  if (!r) return std::unexpected(r.error());
  return {};
}

Result<std::vector<Client::ProducerState>> Client::producers(const std::string& stream, const std::string& producer) {
  auto r = admin({{"op", "stream.producers"}, {"name", stream}, {"producer", producer}});
  if (!r) return std::unexpected(r.error());
  std::vector<ProducerState> out;
  for (auto& x : r->as_object()["producers"].as_array()) {
    auto& o = x.as_object();
    out.push_back({jsonu::str(o, "producer"), jsonu::num<std::uint32_t>(o, "partition"), jsonu::num<std::uint64_t>(o, "sequence"),
                   jsonu::num<std::uint64_t>(o, "offset")});
  }
  return out;
}

Result<std::vector<Client::StoredId>> Client::lookup(const std::string& stream, const std::vector<std::string>& ids) {
  auto r = admin({{"op", "stream.lookup"}, {"name", stream}, {"ids", jsonu::to_array(ids)}});
  if (!r) return std::unexpected(r.error());
  std::vector<StoredId> out;
  for (auto& x : r->as_object()["stored"].as_array()) {
    auto& o = x.as_object();
    out.push_back({jsonu::str(o, "id"), jsonu::num<std::uint32_t>(o, "partition"), jsonu::num<std::uint64_t>(o, "offset")});
  }
  return out;
}

Result<std::vector<proto::PubAckBody::StreamAck>> Client::publish_batch(const std::string& stream, std::vector<Message> msgs) {
  auto r = call(Op::PUB_BATCH, encode_stream_batch(stream, msgs), opts_.request_timeout);
  if (!r) return std::unexpected(r.error());
  return parse_stream_batch_reply(stream, *r);
}

Result<std::shared_ptr<const JsonSchema>> SchemaCache::by_id(std::uint64_t id) {
  {
    std::lock_guard lk(mu_);
    if (auto it = by_id_.find(id); it != by_id_.end()) return it->second;
  }
  auto r = c_.admin({{"op", "schema.get"}, {"id", id}});
  if (!r) return std::unexpected(r.error());
  auto text = jsonu::str(r->as_object(), "schema");
  boost::system::error_code ec;
  auto parsed = json::parse(text, ec);
  if (ec) return err(Errc::internal, "schema " + std::to_string(id) + " is not valid JSON");
  auto compiled = JsonSchema::compile(parsed);
  if (!compiled) return std::unexpected(compiled.error());
  std::lock_guard lk(mu_);
  by_id_[id] = *compiled;
  return *compiled;
}

void SchemaCache::refresh(const std::string& subject) {
  std::lock_guard lk(mu_);
  latest_.erase(subject);
}

Result<std::uint64_t> SchemaCache::validate(const std::string& subject, Message& m) {
  std::uint64_t id = 0;
  if (auto* h = m.header("x-schema-id")) {
    try {
      id = std::stoull(*h);
    } catch (...) {
      return err(Errc::invalid_argument, "x-schema-id is not a number");
    }
  } else {
    {
      std::lock_guard lk(mu_);
      if (auto it = latest_.find(subject); it != latest_.end()) id = it->second;
    }
    if (!id) {
      auto r = c_.admin({{"op", "schema.get"}, {"subject", subject}, {"version", "latest"}});
      if (!r) return std::unexpected(r.error());
      id = jsonu::num<std::uint64_t>(r->as_object(), "id", 0);
      std::lock_guard lk(mu_);
      latest_[subject] = id;
    }
    m.headers.emplace_back("x-schema-id", std::to_string(id));
  }
  auto schema = by_id(id);
  if (!schema) return std::unexpected(schema.error());
  boost::system::error_code ec;
  auto v = json::parse(m.payload, ec);
  if (ec) return err(Errc::invalid_argument, "payload is not valid JSON");
  std::string why;
  if (!(*schema)->validate(v, &why)) return err(Errc::invalid_argument, "schema validation failed (id " + std::to_string(id) + "): " + why);
  return id;
}

Result<std::uint8_t> Client::cancel_job(const std::string& queue, std::uint64_t seq) {
  std::string b;
  Writer w(b);
  w.str(queue);
  w.varint(seq);
  auto r = call(Op::Q_CANCEL_JOB, b, opts_.request_timeout);
  if (!r) return std::unexpected(r.error());
  Reader rd(*r);
  return rd.u8();
}

Result<std::uint32_t> Client::pause_consumer(const std::string& queue, std::uint64_t consumer, bool paused) {
  std::string b;
  Writer w(b);
  w.str(queue);
  w.varint(consumer);
  w.u8(paused);
  auto r = call(Op::Q_PAUSE, b, opts_.request_timeout);
  if (!r) return std::unexpected(r.error());
  Reader rd(*r);
  return static_cast<std::uint32_t>(rd.varint());
}

Result<void> Client::drain_consumer(const std::string& queue, std::uint64_t consumer, std::chrono::milliseconds timeout) {
  auto end = std::chrono::steady_clock::now() + timeout;
  for (;;) {
    auto n = pause_consumer(queue, consumer, true);
    if (!n) return std::unexpected(n.error());
    if (*n == 0 || std::chrono::steady_clock::now() >= end) break;
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  return cancel(queue, consumer);
}

Result<std::vector<Client::TxnAck>> Client::publish_txn(std::vector<TxnItem> items) {
  std::string b;
  Writer w(b);
  w.varint(items.size());
  for (auto& it : items) {
    w.u8(it.queue);
    w.str(it.name);
    w.svarint(it.partition);
    encode_message(w, it.msg);
  }
  auto r = call(Op::PUB_TXN, b, opts_.request_timeout);
  if (!r) return std::unexpected(r.error());
  Reader rd(*r);
  std::vector<TxnAck> out;
  auto n = rd.varint();
  for (std::uint64_t i = 0; i < n; ++i) {
    TxnAck a;
    a.partition = static_cast<std::uint32_t>(rd.varint());
    a.offset = rd.varint();
    a.duplicate = rd.u8() != 0;
    out.push_back(a);
  }
  return out;
}

Result<std::vector<Message>> Client::fetch(const std::string& stream, std::uint32_t partition, std::uint64_t offset,
                                           std::uint32_t max_msgs, std::uint32_t max_bytes, std::uint32_t wait_ms) {
  std::string b;
  Writer w(b);
  w.str(stream);
  w.varint(partition);
  w.varint(offset);
  w.varint(max_msgs);
  w.varint(max_bytes);
  w.varint(wait_ms);
  auto r = call(Op::FETCH, b, opts_.request_timeout + std::chrono::milliseconds(wait_ms));
  if (!r) return std::unexpected(r.error());
  Reader rd(*r);
  std::vector<Message> out;
  auto n = rd.varint();
  out.reserve(n);
  for (std::uint64_t i = 0; i < n; ++i) out.push_back(decode_message(rd));
  return out;
}

Result<Offsets> Client::offsets(const std::string& stream, std::uint32_t partition, std::int64_t ts) {
  std::string b;
  Writer w(b);
  w.str(stream);
  w.varint(partition);
  w.svarint(ts);
  auto r = call(Op::OFFSETS, b, opts_.request_timeout);
  if (!r) return std::unexpected(r.error());
  Reader rd(*r);
  Offsets o;
  o.start = rd.varint();
  o.end = rd.varint();
  o.at = rd.varint();
  o.partitions = static_cast<std::uint32_t>(rd.varint());
  return o;
}

Result<std::uint64_t> Client::publish_queue(const std::string& queue, Message m) {
  std::string b;
  Writer w(b);
  w.str(queue);
  encode_message(w, m);
  auto r = parse_puback(call(Op::PUB_QUEUE, b, opts_.request_timeout));
  if (!r) return std::unexpected(r.error());
  return r->queued.empty() ? 0 : r->queued.front().second;
}

Result<proto::PubAckBody> Client::publish_exchange(const std::string& exchange, Message m) {
  std::string b;
  Writer w(b);
  w.str(exchange);
  encode_message(w, m);
  return parse_puback(call(Op::PUB_EXCHANGE, b, opts_.request_timeout));
}

Result<std::uint64_t> Client::consume(const std::string& queue, std::uint32_t prefetch, std::function<void(Delivery)> handler) {
  std::string b;
  Writer w(b);
  w.str(queue);
  w.varint(prefetch);
  auto r = call(Op::Q_CONSUME, b, opts_.request_timeout);
  if (!r) return std::unexpected(r.error());
  Reader rd(*r);
  auto cid = rd.varint();
  // Deliveries may arrive before this reply; on_frame parks them in orphans_. Replay them
  // (in order, under the same lock on_frame uses) before any later delivery is dispatched.
  std::lock_guard lk(sub_mu_);
  auto& h = consumers_[cid] = std::move(handler);
  if (auto it = orphans_.find(cid); it != orphans_.end()) {
    for (auto& d : it->second) dispatch([h, d = std::move(d)]() mutable { h(std::move(d)); });
    orphans_.erase(it);
  }
  return cid;
}

Result<void> Client::cancel(const std::string& queue, std::uint64_t consumer) {
  std::string b;
  Writer w(b);
  w.str(queue);
  w.varint(consumer);
  auto r = call(Op::Q_CANCEL, b, opts_.request_timeout);
  std::lock_guard lk(sub_mu_);
  consumers_.erase(consumer);
  orphans_.erase(consumer);
  return as_void(r);
}

Result<std::vector<Delivery>> Client::get(const std::string& queue, std::uint32_t max) {
  std::string b;
  Writer w(b);
  w.str(queue);
  w.varint(max);
  auto r = call(Op::Q_GET, b, opts_.request_timeout);
  if (!r) return std::unexpected(r.error());
  Reader rd(*r);
  std::vector<Delivery> out;
  auto n = rd.varint();
  for (std::uint64_t i = 0; i < n; ++i) {
    auto d = proto::decode_deliver(rd);
    out.push_back(Delivery{d.queue, d.consumer, d.tag, d.delivery_count, d.redelivered, std::move(d.msg)});
  }
  return out;
}

namespace {
std::string tag_body(const std::string& q, std::uint64_t tag) {
  std::string b;
  Writer w(b);
  w.str(q);
  w.varint(tag);
  return b;
}
}  // namespace

Result<void> Client::ack(const std::string& queue, std::uint64_t tag, bool multiple, bool wait) {
  auto b = tag_body(queue, tag);
  Writer(b).u8(multiple);
  if (!wait) return send_nowait(Op::Q_ACK, b), Result<void>{};
  return as_void(call(Op::Q_ACK, b, opts_.request_timeout));
}

Result<void> Client::nack(const std::string& queue, std::uint64_t tag, bool requeue, std::int64_t delay_ms, bool wait) {
  auto b = tag_body(queue, tag);
  Writer w(b);
  w.u8(requeue);
  w.svarint(delay_ms);
  if (!wait) return send_nowait(Op::Q_NACK, b), Result<void>{};
  return as_void(call(Op::Q_NACK, b, opts_.request_timeout));
}

Result<void> Client::term(const std::string& queue, std::uint64_t tag, bool wait) {
  auto b = tag_body(queue, tag);
  if (!wait) return send_nowait(Op::Q_TERM, b), Result<void>{};
  return as_void(call(Op::Q_TERM, b, opts_.request_timeout));
}

Result<void> Client::in_progress(const std::string& queue, std::uint64_t tag, bool wait) {
  auto b = tag_body(queue, tag);
  if (!wait) return send_nowait(Op::Q_PROGRESS, b), Result<void>{};
  return as_void(call(Op::Q_PROGRESS, b, opts_.request_timeout));
}

Result<void> Client::set_prefetch(const std::string& queue, std::uint64_t consumer, std::uint32_t prefetch) {
  std::string b;
  Writer w(b);
  w.str(queue);
  w.varint(consumer);
  w.varint(prefetch);
  return as_void(call(Op::Q_PREFETCH, b, opts_.request_timeout));
}

Result<json::object> Client::group_join(const json::object& req) {
  return parse_obj(call(Op::G_JOIN, json::serialize(req), opts_.request_timeout));
}
Result<json::object> Client::group_heartbeat(const std::string& group, const std::string& member) {
  return parse_obj(call(Op::G_HEARTBEAT, json::serialize(json::object{{"group", group}, {"member_id", member}}), opts_.request_timeout));
}
Result<void> Client::group_leave(const std::string& group, const std::string& member) {
  return as_void(call(Op::G_LEAVE, json::serialize(json::object{{"group", group}, {"member_id", member}}), opts_.request_timeout));
}

Result<void> Client::commit(const std::string& group, const std::string& stream, std::uint32_t partition,
                            std::uint64_t offset, std::uint64_t generation, const std::string& member) {
  std::string b;
  Writer w(b);
  w.str(group);
  w.str(stream);
  w.varint(partition);
  w.varint(offset);
  w.varint(generation);
  w.str(member);
  return as_void(call(Op::G_COMMIT, b, opts_.request_timeout));
}

Result<std::optional<std::uint64_t>> Client::committed(const std::string& group, const std::string& stream,
                                                       std::uint32_t partition) {
  std::string b;
  Writer w(b);
  w.str(group);
  w.str(stream);
  w.varint(partition);
  auto r = call(Op::G_OFFSET, b, opts_.request_timeout);
  if (!r) return std::unexpected(r.error());
  Reader rd(*r);
  bool has = rd.u8() != 0;
  auto off = rd.varint();
  return has ? std::optional<std::uint64_t>(off) : std::nullopt;
}

Result<void> Client::run_group_consumer(const GroupConsumerOptions& o,
                                        const std::function<bool(const Message&, std::uint32_t)>& handler,
                                        std::stop_token st) {
  json::object join{{"group", o.group},       {"client_id", opts_.client_id}, {"streams", jsonu::to_array(o.streams)},
                    {"assignor", o.assignor}, {"exclusive", o.exclusive},    {"session_timeout_ms", o.session_timeout_ms}};
  auto state = group_join(join);
  if (!state) return std::unexpected(state.error());
  std::string member = jsonu::str(*state, "member_id");
  join["member_id"] = member;
  auto last_hb = std::chrono::steady_clock::now();
  struct Pos {
    std::string stream;
    std::uint32_t partition;
    std::uint64_t next;
  };
  std::vector<Pos> owned;
  std::uint64_t generation = 0;

  // While a handler runs, this thread shows the server that the member is alive, by
  // committing how far it got. Not with heartbeats: those would also hand over partitions
  // that this member still works on.
  struct Work {
    std::mutex mu;  // also held during its commits: they never overtake those of the loop
    std::condition_variable_any cv;
    bool busy = false;
    Pos at;
    std::uint64_t generation = 0;
    std::string member;
    std::chrono::steady_clock::time_point since;  // the start of the running handler
  } work;
  std::jthread keepalive;
  if (o.session_timeout_ms > 0)
    keepalive = std::jthread([&](std::stop_token stop) {
      std::unique_lock lk(work.mu);
      while (!stop.stop_requested()) {
        work.cv.wait_for(lk, stop, std::chrono::milliseconds(std::max<std::int64_t>(50, o.session_timeout_ms / 3)), [] { return false; });
        if (stop.stop_requested() || closed_) return;
        if (!work.busy) continue;
        if (o.max_handler_ms > 0 && std::chrono::steady_clock::now() - work.since > std::chrono::milliseconds(o.max_handler_ms)) continue;
        (void)commit(o.group, work.at.stream, work.at.partition, work.at.next, work.generation, work.member);
      }
    });
  auto idle = [&] {
    std::lock_guard lk(work.mu);
    work.busy = false;
  };
  std::size_t turn = 0;  // the partition to go on with

  auto load_assignment = [&](const json::object& s) -> Result<void> {
    generation = jsonu::num<std::uint64_t>(s, "generation");
    owned.clear();
    if (auto* a = s.if_contains("assignment"); a && a->is_array())
      for (auto& e : a->as_array()) {
        auto& eo = e.as_object();
        Pos p{jsonu::str(eo, "stream"), jsonu::num<std::uint32_t>(eo, "partition"), 0};
        auto c = committed(o.group, p.stream, p.partition);
        if (!c) return std::unexpected(c.error());
        if (*c) p.next = **c;
        else {
          auto off = offsets(p.stream, p.partition, o.start == "latest" ? -2 : -1);
          if (!off) return std::unexpected(off.error());
          p.next = off->at;
        }
        owned.push_back(std::move(p));
      }
    return {};
  };
  if (auto r = load_assignment(*state); !r) return r;

  while (!st.stop_requested() && !closed_) {
    auto hb_every = std::chrono::milliseconds(std::max<std::int64_t>(50, std::min<std::int64_t>(o.session_timeout_ms / 3, 1000)));
    if (std::chrono::steady_clock::now() - last_hb > hb_every) {
      auto hb = group_heartbeat(o.group, member);
      if (!hb) {  // session lost: rejoin as a new member
        join["member_id"] = "";
        hb = group_join(join);
        if (!hb) return std::unexpected(hb.error());
        member = jsonu::str(*hb, "member_id");
        join["member_id"] = member;
      }
      bool changed = jsonu::num<std::uint64_t>(*hb, "generation") != generation;
      if (!changed) {
        auto* a = hb->if_contains("assignment");
        std::size_t n = a && a->is_array() ? a->as_array().size() : 0;
        changed = n != owned.size();  // partitions released to us by a previous owner
      }
      if (changed)
        if (auto r = load_assignment(*hb); !r) return r;
      last_hb = std::chrono::steady_clock::now();
    }
    if (owned.empty()) {
      std::this_thread::sleep_for(std::chrono::milliseconds(o.wait_ms));
      last_hb = {};  // force a heartbeat to pick up new assignments
      continue;
    }
    bool any = false, check_in = false;
    if (turn >= owned.size()) turn = 0;
    for (std::size_t k = 0; k < owned.size() && !check_in; ++k) {
      auto at = (turn + k) % owned.size();
      auto& p = owned[at];
      auto wait = owned.size() == 1 ? o.wait_ms : 0;
      auto msgs = fetch(p.stream, p.partition, p.next, static_cast<std::uint32_t>(o.max_batch), 4 << 20,
                        static_cast<std::uint32_t>(wait));
      if (!msgs) return std::unexpected(msgs.error());
      if (msgs->empty()) continue;
      any = true;
      for (auto& m : *msgs) {
        {
          std::lock_guard lk(work.mu);
          work.at = p;
          work.generation = generation;
          work.member = member;
          work.since = std::chrono::steady_clock::now();
          work.busy = true;
        }
        bool more = false;
        try {
          more = handler(m, p.partition);
        } catch (...) {  // this message is not done, those before it are
          idle();
          (void)commit(o.group, p.stream, p.partition, p.next, generation, member);
          (void)group_leave(o.group, member);
          throw;
        }
        idle();
        if (!more) {
          (void)commit(o.group, p.stream, p.partition, m.offset + 1, generation, member);
          (void)group_leave(o.group, member);
          return {};
        }
        p.next = m.offset + 1;
        // A long batch is left in time for a heartbeat. The rest is fetched again, after the
        // other partitions had their turn.
        if (st.stop_requested() || std::chrono::steady_clock::now() - last_hb > hb_every) {
          check_in = true;
          turn = at + 1;
          break;
        }
      }
      if (auto c = commit(o.group, p.stream, p.partition, p.next, generation, member); !c) {
        if (c.error().code == Errc::conflict) {  // rebalanced underneath us
          last_hb = {};
          check_in = true;
          break;
        }
        return c;
      }
    }
    if (!any && !check_in && owned.size() > 1) std::this_thread::sleep_for(std::chrono::milliseconds(std::min<std::uint64_t>(o.wait_ms, 50)));
  }
  (void)group_leave(o.group, member);
  return {};
}

Result<json::value> Client::admin(const json::object& req) {
  auto r = call(Op::ADMIN, json::serialize(req), opts_.request_timeout);
  if (!r) return std::unexpected(r.error());
  boost::system::error_code ec;
  auto v = json::parse(*r, ec);
  if (ec) return err(Errc::internal, "malformed JSON reply");
  return v;
}

}  // namespace rstratix::client
