#pragma once
// Datagram listener for publishers that cannot or need not keep a connection (sensors,
// metrics, logs). Publish only: nothing is ever pushed to an address that merely claims
// to be a client.
//
// Datagram: "RSU" 0x01, str token ("" = anonymous), then one or more binary-protocol
// frames. PING, PUB, PUB_STREAM and PUB_QUEUE are served. A frame with corr != 0 is
// answered with a datagram: "RSU" 0x01, one frame. UDP may lose, repeat and reorder:
// a client that wants its message stored re-sends it, with the same msg_id, until answered.
//
// Not encrypted. Answers to one datagram never exceed three times its size, so the
// listener is of no use for amplification.
#include <atomic>
#include <map>
#include <memory>
#include <string>
#include <thread>

#include "rstratix/net/protocol.hpp"
#include "rstratix/net/tcp_server.hpp"

namespace rstratix::net {

inline constexpr std::string_view kUdpMagic{"RSU\x01", 4};
inline constexpr std::size_t kUdpMax = 65507;

class UdpServer {
 public:
  // Allowlist, policies, limits and replication come from the binary-protocol listener.
  UdpServer(TcpServer& tcp, const std::string& host, std::uint16_t port);  // throws when it cannot bind
  ~UdpServer();
  std::uint16_t port() const { return port_; }

 private:
  struct Sock;
  struct Reply;
  struct Login {
    Result<auth::Principal> who;
    std::uint64_t generation;
    std::int64_t until;
  };
  struct Bucket {
    double tokens = 0;
    std::int64_t at = 0;
  };
  void run();
  void datagram(std::string_view d, const std::string& ip, std::shared_ptr<Reply> to);
  void frame(const proto::FrameView& f, const std::string& token, const std::string& ip, const std::shared_ptr<Reply>& to);
  const Result<auth::Principal>& login(const std::string& token, const std::string& ip);
  bool within_rate(const std::string& ip);

  TcpServer& srv_;
  Broker& b_;
  std::shared_ptr<Sock> sock_;
  std::uint16_t port_ = 0;
  std::map<std::pair<std::string, std::string>, Login> logins_;  // (token, ip), for a second
  std::map<std::string, Bucket> rates_;
  std::map<std::string, auth::Principal> anon_;
  std::atomic<bool> stop_{false};
  std::thread th_;
};

}  // namespace rstratix::net
