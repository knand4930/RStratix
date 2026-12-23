#pragma once
// QUIC transport (RFC 9000, TLS 1.3) for the binary protocol, on OpenSSL's own QUIC stack.
//
// Every bidirectional stream carries the same bytes as a TCP connection and is an
// independent session: a lost packet delays only the stream it belongs to. ALPN "rstratix".
//
// OpenSSL has no server-side QUIC before 3.5. Built against an older one, supported() is
// false and everything else reports an error.
#include <boost/asio.hpp>
#include <boost/asio/any_completion_handler.hpp>
#include <functional>
#include <memory>
#include <mutex>
#include <string>

#include "rstratix/broker/errors.hpp"

namespace rstratix::net {

namespace quic {
bool supported();
inline constexpr const char* kUnsupported = "this build has no QUIC support (it needs OpenSSL 3.5 or newer)";

// Shared by a QuicStream (any thread) and the engine thread that owns the OpenSSL objects.
struct Pipe {
  using Handler = boost::asio::any_completion_handler<void(boost::system::error_code, std::size_t)>;
  static constexpr std::size_t kLimit = 1 << 20;  // per direction; beyond it the sender waits

  std::mutex mu;
  std::string in, out;
  std::size_t in_at = 0;  // consumed prefix of `in`
  bool eof = false;       // nothing more arrives: the peer finished, reset or vanished
  bool closed = false;    // closed on this side; `out` is still delivered
  Handler read_h, write_h;
  boost::asio::mutable_buffer read_to;
  boost::asio::const_buffer write_from;
  boost::asio::any_io_executor ex;
  std::function<void()> wake;  // pokes the engine
  std::string peer_ip, subject;

  // engine side
  std::size_t room();
  void deliver(const char* p, std::size_t n);
  void finish();                       // end of input; fails later writes too
  std::string take(std::size_t max);   // output to send; "" = none
  bool drained_and_closed();
  // session side
  void read(boost::asio::mutable_buffer b, Handler h);
  void write(boost::asio::const_buffer b, Handler h);
  void close();

 private:
  void complete(Handler h, boost::system::error_code ec, std::size_t n);
};
}  // namespace quic

// One QUIC stream as an Asio stream (AsyncReadStream / AsyncWriteStream).
class QuicStream {
 public:
  using executor_type = boost::asio::any_io_executor;
  QuicStream(boost::asio::any_io_executor ex, std::shared_ptr<quic::Pipe> p) : ex_(std::move(ex)), p_(std::move(p)) { p_->ex = ex_; }
  QuicStream(QuicStream&&) = default;
  QuicStream& operator=(QuicStream&&) = default;
  ~QuicStream() {
    if (p_) p_->close();
  }
  executor_type get_executor() const { return ex_; }

  template <class Buffers, class Token>
  auto async_read_some(const Buffers& bs, Token&& token) {
    boost::asio::mutable_buffer b;
    for (auto it = boost::asio::buffer_sequence_begin(bs); it != boost::asio::buffer_sequence_end(bs) && !b.size(); ++it) b = *it;
    return boost::asio::async_initiate<Token, void(boost::system::error_code, std::size_t)>(
        [p = p_, b](auto h) { p->read(b, quic::Pipe::Handler(std::move(h))); }, token);
  }
  template <class Buffers, class Token>
  auto async_write_some(const Buffers& bs, Token&& token) {
    boost::asio::const_buffer b;
    for (auto it = boost::asio::buffer_sequence_begin(bs); it != boost::asio::buffer_sequence_end(bs) && !b.size(); ++it) b = *it;
    return boost::asio::async_initiate<Token, void(boost::system::error_code, std::size_t)>(
        [p = p_, b](auto h) { p->write(b, quic::Pipe::Handler(std::move(h))); }, token);
  }
  void close() { p_->close(); }
  bool at_eof() const {
    std::lock_guard lk(p_->mu);
    return p_->eof;
  }
  const std::string& peer_ip() const { return p_->peer_ip; }
  const std::string& tls_subject() const { return p_->subject; }

 private:
  boost::asio::any_io_executor ex_;
  std::shared_ptr<quic::Pipe> p_;
};

struct QuicServerOptions {
  std::string host = "127.0.0.1";
  std::uint16_t port = 0;
  std::string cert, key, ca;
  bool verify_client = false;
  std::size_t max_connections = 10'000;
  std::function<bool(const std::string& ip)> allow;               // asked for every packet, before any TLS work
  std::function<void(std::shared_ptr<quic::Pipe>)> on_stream;     // a client opened a stream; engine thread
};

// UDP listener with one engine thread for all its connections.
class QuicServer {
 public:
  static Result<std::unique_ptr<QuicServer>> start(QuicServerOptions o);
  ~QuicServer();  // closes every connection, joins the engine
  std::uint16_t port() const;
  std::size_t connections() const;

 private:
  struct Impl;
  explicit QuicServer(std::unique_ptr<Impl> i);
  std::unique_ptr<Impl> impl_;
};

struct QuicClientOptions {
  std::string host;
  std::uint16_t port = 0;
  std::string ca, cert, key;
  bool verify = true;
  std::chrono::milliseconds connect_timeout{5000};
  std::chrono::milliseconds dead_peer_timeout{2000};  // unanswered data for this long = connection lost; 0 = QUIC's idle timeout
};

// One connection with one stream.
class QuicClient {
 public:
  static Result<std::unique_ptr<QuicClient>> connect(QuicClientOptions o);
  ~QuicClient();
  std::shared_ptr<quic::Pipe> pipe() const;

 private:
  struct Impl;
  explicit QuicClient(std::unique_ptr<Impl> i);
  std::unique_ptr<Impl> impl_;
};

}  // namespace rstratix::net
