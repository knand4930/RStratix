#include "rstratix/net/udp_server.hpp"

#include <arpa/inet.h>
#include <poll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <unistd.h>

#include <boost/asio/ip/udp.hpp>
#include <cstring>
#include <format>
#include <stdexcept>

#include "rstratix/common/clock.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/common/metrics.hpp"
#include "rstratix/node/replication.hpp"
#include "rstratix/storage/sync.hpp"

namespace rstratix::net {

using proto::Op;

namespace {
auto& m_in = metrics::Registry::global().counter("rstratix_udp_datagrams_total", "", "UDP datagrams received");
auto& m_bad = metrics::Registry::global().counter("rstratix_udp_datagrams_dropped_total", "", "UDP datagrams dropped (malformed or address not allowed)");
auto& m_refused = metrics::Registry::global().counter("rstratix_udp_refused_total", "", "UDP publishes refused (permission, quota, pressure, unknown destination)");
}  // namespace

struct UdpServer::Sock {
  int fd = -1, ev = -1;
  ~Sock() {
    if (fd >= 0) ::close(fd);
    if (ev >= 0) ::close(ev);
  }
};

// Where the answers to one datagram go. Answers may come from other threads, after the
// disk or the other replicas.
struct UdpServer::Reply {
  std::shared_ptr<Sock> sock;
  sockaddr_storage to{};
  socklen_t len = 0;
  std::atomic<std::int64_t> budget{0};

  void send(Op op, std::uint32_t corr, std::string_view body) {
    if (!corr) return;
    std::string d(kUdpMagic);
    proto::append_frame(d, op, corr, body);
    if (budget.fetch_sub(static_cast<std::int64_t>(d.size())) < static_cast<std::int64_t>(d.size())) return;
    (void)!::sendto(sock->fd, d.data(), d.size(), MSG_DONTWAIT, reinterpret_cast<const sockaddr*>(&to), len);
  }
  void error(std::uint32_t corr, const Error& e) {
    m_refused.inc();
    std::string b;
    Writer w(b);
    proto::encode_error(w, e.code, e.message.size() > 200 ? e.message.substr(0, 200) : e.message);
    if (static_cast<std::int64_t>(b.size() + 13) > budget.load()) {  // the code matters more than the text
      b.clear();
      proto::encode_error(w, e.code, "");
    }
    send(Op::ERR, corr, b);
  }
  void acked(std::uint32_t corr, const PublishResult& r) {
    proto::PubAckBody a;
    a.subscribers = static_cast<std::uint32_t>(r.subscribers);
    for (auto& s : r.stream_acks) a.streams.push_back({s.stream, s.partition, s.offset, s.duplicate});
    a.queued = {r.queued.begin(), r.queued.end()};
    std::string b;
    Writer w(b);
    proto::encode(w, a);
    send(Op::OK, corr, b);
  }
};

UdpServer::UdpServer(TcpServer& tcp, const std::string& host, std::uint16_t port) : srv_(tcp), b_(tcp.broker()), sock_(std::make_shared<Sock>()) {
  boost::asio::ip::udp::endpoint ep(boost::asio::ip::make_address(host), port);
  sock_->fd = ::socket(ep.protocol().family(), SOCK_DGRAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
  sock_->ev = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
  if (sock_->fd < 0 || sock_->ev < 0 || ::bind(sock_->fd, ep.data(), static_cast<socklen_t>(ep.size())) != 0)
    throw std::runtime_error(std::format("udp: bind {}:{}: {}", host, port, std::strerror(errno)));
  int n = 8 << 20;  // a burst waits here while the thread is busy; beyond it the kernel drops
  ::setsockopt(sock_->fd, SOL_SOCKET, SO_RCVBUF, &n, sizeof n);
  sockaddr_storage ss{};
  socklen_t len = sizeof ss;
  ::getsockname(sock_->fd, reinterpret_cast<sockaddr*>(&ss), &len);
  port_ = ntohs(ss.ss_family == AF_INET ? reinterpret_cast<sockaddr_in&>(ss).sin_port : reinterpret_cast<sockaddr_in6&>(ss).sin6_port);
  th_ = std::thread([this] { run(); });
}

UdpServer::~UdpServer() {
  stop_ = true;
  std::uint64_t one = 1;
  (void)!::write(sock_->ev, &one, sizeof one);
  if (th_.joinable()) th_.join();
}

void UdpServer::run() {
  log::set_thread_service("udp-listener");
  std::string buf(65536, '\0');
  while (!stop_) {
    pollfd p[2] = {{sock_->fd, POLLIN, 0}, {sock_->ev, POLLIN, 0}};
    ::poll(p, 2, 1000);
    while (!stop_) {
      auto r = std::make_shared<Reply>();
      r->len = sizeof r->to;
      auto n = ::recvfrom(sock_->fd, buf.data(), buf.size(), 0, reinterpret_cast<sockaddr*>(&r->to), &r->len);
      if (n < 0) break;
      m_in.inc();
      char ip[INET6_ADDRSTRLEN] = "?";
      if (r->to.ss_family == AF_INET) inet_ntop(AF_INET, &reinterpret_cast<sockaddr_in&>(r->to).sin_addr, ip, sizeof ip);
      else {
        auto& a = reinterpret_cast<sockaddr_in6&>(r->to).sin6_addr;
        if (IN6_IS_ADDR_V4MAPPED(&a)) inet_ntop(AF_INET, a.s6_addr + 12, ip, sizeof ip);
        else inet_ntop(AF_INET6, &a, ip, sizeof ip);
      }
      r->sock = sock_;
      r->budget = 3 * n;
      if (!srv_.address_allowed(ip)) {
        m_bad.inc();
        continue;
      }
      try {
        datagram(std::string_view(buf).substr(0, static_cast<std::size_t>(n)), ip, std::move(r));
      } catch (const std::exception&) {  // malformed: nothing to answer to
        m_bad.inc();
      }
    }
  }
}

void UdpServer::datagram(std::string_view d, const std::string& ip, std::shared_ptr<Reply> to) {
  if (!d.starts_with(kUdpMagic)) throw DecodeError("not an RStratix datagram");
  Reader r(d.substr(kUdpMagic.size()));
  auto token = r.str();
  auto rest = d.substr(d.size() - r.remaining());
  while (!rest.empty()) {
    if (rest.size() < 4 || proto::peek_length(rest) > rest.size()) throw DecodeError("truncated frame");
    proto::FrameView f;
    auto used = proto::parse_frame(rest, f);
    if (!used) throw DecodeError("truncated frame");
    frame(f, token, ip, to);
    rest.remove_prefix(used);
  }
}

const Result<auth::Principal>& UdpServer::login(const std::string& token, const std::string& ip) {
  auto gen = srv_.policy_generation();
  auto now = now_ms();
  std::pair key{token, ip};
  auto it = logins_.find(key);
  if (it != logins_.end() && it->second.generation == gen && now < it->second.until) return it->second.who;
  if (logins_.size() > 10'000) logins_.clear();
  auth::Credentials c;
  c.token = token;
  c.peer_ip = ip;
  c.channel = "udp";
  c.surface = "broker";
  auto who = srv_.auth().authenticate(c);
  if (who) {
    if (auto c = b_.tenants().confines(who->tenant)) who->confined = *c;
    else who = std::unexpected(c.error());
  }
  auto until = who && who->expires_at_ms ? std::min(now + 1000, who->expires_at_ms) : now + 1000;
  return logins_.insert_or_assign(key, Login{std::move(who), gen, until}).first->second.who;
}

// publish_rate_limit counts per connection elsewhere; here, per source address.
bool UdpServer::within_rate(const std::string& ip) {
  auto rate = static_cast<double>(srv_.limits().publish_rate.load(std::memory_order_relaxed));
  if (rate <= 0) return true;
  if (rates_.size() > 10'000) rates_.clear();
  auto now = now_ms();
  auto [it, fresh] = rates_.try_emplace(ip, Bucket{rate, now});
  auto& b = it->second;
  if (!fresh) b.tokens = std::min(rate, b.tokens + rate * static_cast<double>(now - b.at) / 1000.0), b.at = now;
  if (b.tokens < 1) return false;
  b.tokens -= 1;
  return true;
}

void UdpServer::frame(const proto::FrameView& f, const std::string& token, const std::string& ip, const std::shared_ptr<Reply>& to) {
  if (f.op == Op::PING) return to->send(Op::PONG, f.corr, {});
  if (f.op != Op::PUB && f.op != Op::PUB_STREAM && f.op != Op::PUB_QUEUE && f.op != Op::PUB_EXCHANGE)
    return to->error(f.corr, {Errc::invalid_argument, "only PING, PUB, PUB_STREAM, PUB_QUEUE and PUB_EXCHANGE are served over UDP"});
  // ---- who is asking (as on a connection: the policy of the operation's class)
  std::string cls = f.op == Op::PUB_QUEUE ? "task" : "producer";
  auto policies = srv_.policy_set();
  if (!policies->serves(cls)) return to->error(f.corr, {Errc::invalid_argument, cls + " operations are not served on this listener"});
  const auto& pol = policies->policy(cls);
  auth::Principal who;
  if (pol.mode == "none" || (token.empty() && pol.mode != "required")) {
    auto it = anon_.find(cls);
    if (it == anon_.end()) it = anon_.emplace(cls, auth::surface_principal(cls)).first;
    who = it->second;
  } else {
    if (token.empty()) return to->error(f.corr, {Errc::unauthenticated, "a token is required"});
    if (!policies->policy("broker").allows("token")) return to->error(f.corr, {Errc::unauthenticated, "token authentication is not allowed on the broker"});
    auto& l = login(token, ip);
    if (!l) return to->error(f.corr, l.error());
    who = *l;
  }
  // ---- what
  Reader r(f.body);
  std::string dest;
  std::optional<std::uint32_t> part;
  if (f.op != Op::PUB) dest = r.str();
  if (f.op == Op::PUB_STREAM)
    if (auto p = r.svarint(); p >= 0) part = static_cast<std::uint32_t>(p);
  auto m = decode_message(r);
  auto exchange = dest;
  if (f.op == Op::PUB || (f.op == Op::PUB_EXCHANGE && dest.empty())) dest = m.subject;
  if (!who.can_publish(dest)) {
    log::audit(who.name, "publish", dest, false);
    return to->error(f.corr, {Errc::forbidden, std::format("{} is not permitted to publish {}", who.name, dest)});
  }
  // ---- how much
  if (srv_.draining()) return to->error(f.corr, {Errc::unavailable, "node is draining"});
  if (b_.admission().publish.load(std::memory_order_relaxed) == PublishGate::reject) {
    b_.admission().publishes_rejected.fetch_add(1, std::memory_order_relaxed);
    return to->error(f.corr, {Errc::unavailable, "node is under resource pressure: publish refused, retry later"});
  }
  if (!within_rate(ip)) return to->error(f.corr, {Errc::limit_exceeded, "publish rate limit; retry later"});
  if (who.confined) {
    auto q = b_.tenants().admit_publish(who.tenant, 1, m.approx_bytes(), m.payload.size(), f.op != Op::PUB_STREAM);
    if (!q) return to->error(f.corr, q.error());
  }
  // ---- replicated destinations: answered once a majority has it
  auto corr = f.corr;
  if (auto* R = srv_.replication()) {
    std::vector<Message> one;
    if (f.op == Op::PUB_STREAM && R->is_replicated_stream(dest)) {
      if (Replication::internal(dest)) return to->error(corr, {Errc::forbidden, "stream " + dest + " is written by the server only"});
      one.push_back(std::move(m));
      return R->publish_stream(dest, std::move(one), part, [to, corr](Result<std::vector<PublishAck>> a) {
        if (!a) return to->error(corr, a.error());
        PublishResult pr;
        pr.stream_acks = std::move(*a);
        to->acked(corr, pr);
      });
    }
    if (f.op == Op::PUB_QUEUE && R->is_replicated(dest)) {
      one.push_back(std::move(m));
      return R->publish(dest, std::move(one), [to, corr, dest](std::vector<Result<std::uint64_t>> a) {
        if (!a.front()) return to->error(corr, a.front().error());
        PublishResult pr;
        pr.queued.emplace_back(dest, *a.front());
        to->acked(corr, pr);
      });
    }
  }
  if (f.op == Op::PUB_EXCHANGE && b_.publish_exchange_replicated(exchange, m, [to, corr](Result<PublishResult> a) {
        if (a) to->acked(corr, *a);
        else to->error(corr, a.error());
      }))
    return;
  storage::DeferScope ds;
  Result<PublishResult> res = PublishResult{};
  if (f.op == Op::PUB) {
    res = b_.publish(std::move(m));
  } else if (f.op == Op::PUB_EXCHANGE) {
    res = b_.publish_exchange(exchange, std::move(m));
  } else if (f.op == Op::PUB_STREAM) {
    auto a = b_.publish_stream(dest, std::move(m), part);
    if (a) res->stream_acks.push_back(std::move(*a));
    else res = std::unexpected(a.error());
  } else {
    auto a = b_.publish_queue(dest, std::move(m));
    if (a) res->queued.emplace_back(dest, *a);
    else res = std::unexpected(a.error());
  }
  if (!res) return to->error(corr, res.error());
  auto tickets = ds.take();
  if (tickets.empty()) return to->acked(corr, *res);
  storage::SyncService::instance().request(std::move(tickets), [to, corr, pr = std::move(*res)](int e) {
    if (!e) to->acked(corr, pr);
    else to->error(corr, {Errc::internal, std::format("durable write failed: {}", std::strerror(e))});
  });
}

}  // namespace rstratix::net
