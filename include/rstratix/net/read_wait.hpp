#pragma once
// Waiting for a TCP socket to become readable without a system call.
//
// Boost.Asio's async_wait(wait_read) calls epoll_ctl every time, to be told again about data
// or a hang-up that is there already. With one small request per wait, as cache clients send
// them, that is a third of the server's system calls. The descriptor is registered edge
// triggered, so the call is not needed when the reader has taken everything first.
// read_some_inq tells whether it has: with TCP_INQ the kernel reports along with the data what
// is left, a hang-up included. Without it the caller reads until would_block, also correct.
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>

#include <boost/asio.hpp>
#include <cerrno>
#include <cstring>

namespace rstratix::net {

// One waiter at a time; must outlive the wait (a member of the session that waits). Before each
// wait the socket must have been read until read_some_inq said that nothing is left.
class ReadWait : private boost::asio::detail::reactor_op {
  using Socket = boost::asio::ip::tcp::socket;
  using Reactor = boost::asio::detail::epoll_reactor;
  using Op = boost::asio::detail::operation;
  using Handler = boost::asio::any_completion_handler<void(boost::system::error_code)>;

  struct Access : Socket {  // the descriptor's registration is a protected member
    static auto& impl(Socket& s) { return s.*(&Access::impl_); }
  };

 public:
  ReadWait() : reactor_op({}, &ReadWait::ready, &ReadWait::complete) {}
  ReadWait(const ReadWait&) = delete;
  ReadWait& operator=(const ReadWait&) = delete;

  template <class Token>
  auto async_wait(Socket& s, Token&& token) {
    return boost::asio::async_initiate<Token, void(boost::system::error_code)>(
        [this, &s](auto handler) {
          handler_ = Handler(std::move(handler));
          fallback_ = s.get_executor();
          ec_ = {};
          auto& ctx = boost::asio::query(s.get_executor(), boost::asio::execution::context);
          auto& reactor = boost::asio::use_service<Reactor>(ctx);
          auto& impl = Access::impl(s).get_implementation();
          reactor.start_op(Reactor::read_op, impl.socket_, impl.reactor_data_, this, true, true, &ReadWait::immediate, &reactor);
        },
        token);
  }

 private:
  // "Exhausted": the next wait does not take the descriptor for ready before the kernel
  // reports something new.
  static status ready(reactor_op*) { return done_and_exhausted; }
  static void immediate(Op* op, bool cont, const void* reactor) {
    const_cast<Reactor*>(static_cast<const Reactor*>(reactor))->post_immediate_completion(op, cont);
  }
  static void complete(void* owner, Op* op, const boost::system::error_code&, std::size_t) {
    auto* self = static_cast<ReadWait*>(op);
    auto h = std::move(self->handler_);
    auto ec = self->ec_;
    auto ex = std::move(self->fallback_);
    // From here on `self` may be gone: the handler owns the session it belongs to.
    if (!owner) return;  // the context is being destroyed
    auto to = boost::asio::get_associated_executor(h, ex);
    boost::asio::dispatch(to, [h = std::move(h), ec]() mutable { std::move(h)(ec); });
  }

  Handler handler_;
  boost::asio::any_io_executor fallback_;
};

inline void enable_inq(int fd) {
#ifdef TCP_INQ
  int on = 1;
  (void)::setsockopt(fd, IPPROTO_TCP, TCP_INQ, &on, sizeof on);
#else
  (void)fd;
#endif
}

// recv that also says whether there is more to read. Unknown counts as more.
inline std::size_t read_some_inq(int fd, void* p, std::size_t n, bool& more, boost::system::error_code& ec) {
  iovec v{p, n};
  alignas(cmsghdr) char control[CMSG_SPACE(sizeof(int))];
  msghdr m{};
  m.msg_iov = &v;
  m.msg_iovlen = 1;
  m.msg_control = control;
  m.msg_controllen = sizeof control;
  ssize_t r;
  do r = ::recvmsg(fd, &m, MSG_DONTWAIT);
  while (r < 0 && errno == EINTR);
  more = true;
  if (r < 0) {
    ec.assign(errno, boost::system::system_category());
    return 0;
  }
  ec = r == 0 && n ? boost::system::error_code(boost::asio::error::eof) : boost::system::error_code{};
#ifdef TCP_INQ
  if (auto* c = CMSG_FIRSTHDR(&m); c && c->cmsg_level == IPPROTO_TCP && c->cmsg_type == TCP_CM_INQ) {
    int left = 0;
    std::memcpy(&left, CMSG_DATA(c), sizeof left);
    more = left != 0;
  }
#endif
  return static_cast<std::size_t>(r);
}

}  // namespace rstratix::net
