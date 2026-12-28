#include "rstratix/client/udp_publisher.hpp"

#include <netdb.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cstring>
#include <format>
#include <random>

namespace rstratix::client {

using proto::Op;
namespace {
constexpr std::string_view kMagic{"RSU\x01", 4};
constexpr std::size_t kMax = 65507;
}  // namespace

Result<std::unique_ptr<UdpPublisher>> UdpPublisher::open(UdpOptions o) {
  std::unique_ptr<UdpPublisher> c(new UdpPublisher(std::move(o)));
  addrinfo hints{}, *res = nullptr;
  hints.ai_socktype = SOCK_DGRAM;
  if (int rc = ::getaddrinfo(c->o_.host.c_str(), std::to_string(c->o_.port).c_str(), &hints, &res))
    return err(Errc::unavailable, std::format("udp {}: {}", c->o_.host, gai_strerror(rc)));
  std::unique_ptr<addrinfo, decltype(&freeaddrinfo)> guard(res, freeaddrinfo);
  c->fd_ = ::socket(res->ai_family, SOCK_DGRAM | SOCK_CLOEXEC, 0);
  // connected: only the broker's datagrams are received
  if (c->fd_ < 0 || ::connect(c->fd_, res->ai_addr, res->ai_addrlen) != 0)
    return err(Errc::unavailable, std::format("udp {}:{}: {}", c->o_.host, c->o_.port, std::strerror(errno)));
  std::random_device rd;
  c->id_prefix_ = std::format("udp-{:08x}{:08x}-", rd(), rd());
  c->th_ = std::jthread([p = c.get()](std::stop_token st) { p->receive(st); });
  return c;
}

UdpPublisher::~UdpPublisher() {
  th_.request_stop();
  if (fd_ >= 0) ::shutdown(fd_, SHUT_RDWR);
  if (th_.joinable()) th_.join();
  if (fd_ >= 0) ::close(fd_);
}

std::string UdpPublisher::datagram(Op op, std::uint32_t corr, std::string_view body) const {
  std::string d(kMagic);
  Writer(d).str(o_.token);
  proto::append_frame(d, op, corr, body);
  return d;
}

void UdpPublisher::receive(std::stop_token st) {
  std::string buf(65536, '\0');
  while (!st.stop_requested()) {
    pollfd p{fd_, POLLIN, 0};
    if (::poll(&p, 1, 200) <= 0) continue;
    auto n = ::recv(fd_, buf.data(), buf.size(), MSG_DONTWAIT);
    if (n <= 0) continue;  // also ICMP "port unreachable": the caller keeps repeating
    std::string_view d(buf.data(), static_cast<std::size_t>(n));
    if (!d.starts_with(kMagic)) continue;
    try {
      proto::FrameView f;
      if (!proto::parse_frame(d.substr(kMagic.size()), f)) continue;
      std::lock_guard lk(mu_);
      if (auto it = pending_.find(f.corr); it != pending_.end()) {
        it->second.set_value({f.op, std::string(f.body)});
        pending_.erase(it);
      }
    } catch (const std::exception&) {
    }
  }
}

Result<std::string> UdpPublisher::ask(Op op, std::string_view body) {
  auto corr = next_corr_.fetch_add(1);
  if (!corr) corr = next_corr_.fetch_add(1);
  auto d = datagram(op, corr, body);
  if (d.size() > kMax) return err(Errc::invalid_argument, std::format("message too large for a datagram ({} > {} bytes)", d.size(), kMax));
  std::future<std::pair<Op, std::string>> fut;
  {
    std::lock_guard lk(mu_);
    fut = pending_[corr].get_future();
  }
  auto wait = o_.first_timeout;
  for (int i = 0; i < std::max(1, o_.attempts); ++i, wait *= 2) {
    if (i) ++repeats_;
    (void)!::send(fd_, d.data(), d.size(), 0);  // a failure counts as a loss
    if (fut.wait_for(wait) != std::future_status::ready) continue;
    auto [rop, rbody] = fut.get();
    if (rop != Op::ERR) return rbody;
    Reader r(rbody);
    return std::unexpected(proto::decode_error(r));
  }
  std::lock_guard lk(mu_);
  pending_.erase(corr);
  return err(Errc::unavailable, "outcome unknown: no answer over UDP");
}

Result<void> UdpPublisher::publish(const Message& m) {
  std::string b;
  Writer w(b);
  encode_message(w, m);
  auto d = datagram(Op::PUB, 0, b);
  if (d.size() > kMax) return err(Errc::invalid_argument, "message too large for a datagram");
  if (::send(fd_, d.data(), d.size(), 0) < 0) return err(Errc::unavailable, std::string("udp send: ") + std::strerror(errno));
  return {};
}

Result<proto::PubAckBody> UdpPublisher::publish_stream(const std::string& stream, Message m, std::optional<std::uint32_t> partition) {
  if (m.msg_id.empty()) m.msg_id = id_prefix_ + std::to_string(next_id_.fetch_add(1));
  std::string b;
  Writer w(b);
  w.str(stream);
  w.svarint(partition ? static_cast<std::int64_t>(*partition) : -1);
  encode_message(w, m);
  auto r = ask(Op::PUB_STREAM, b);
  if (!r) return std::unexpected(r.error());
  Reader rd(*r);
  return proto::decode_puback(rd);
}

Result<std::uint64_t> UdpPublisher::publish_queue(const std::string& queue, Message m) {
  if (m.msg_id.empty()) m.msg_id = id_prefix_ + std::to_string(next_id_.fetch_add(1));
  std::string b;
  Writer w(b);
  w.str(queue);
  encode_message(w, m);
  auto r = ask(Op::PUB_QUEUE, b);
  if (!r) return std::unexpected(r.error());
  Reader rd(*r);
  auto a = proto::decode_puback(rd);
  return a.queued.empty() ? 0 : a.queued.front().second;
}

Result<proto::PubAckBody> UdpPublisher::publish_exchange(const std::string& exchange, Message m) {
  if (m.msg_id.empty()) m.msg_id = id_prefix_ + std::to_string(next_id_.fetch_add(1));
  std::string b;
  Writer w(b);
  w.str(exchange);
  encode_message(w, m);
  auto r = ask(Op::PUB_EXCHANGE, b);
  if (!r) return std::unexpected(r.error());
  Reader rd(*r);
  return proto::decode_puback(rd);
}

Result<void> UdpPublisher::ping() {
  auto r = ask(Op::PING, {});
  if (!r) return std::unexpected(r.error());
  return {};
}

}  // namespace rstratix::client
