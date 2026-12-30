#pragma once
// Kafka protocol listener: Kafka clients use RStratix streams as topics, with the same
// partitions, offsets, permissions, tenants and quotas as RStratix's own protocol. The
// supported APIs and versions, and what differs, are listed in docs/KAFKA.md.
#include <boost/asio.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/json.hpp>
#include <cstdint>
#include <memory>
#include <string>

namespace rstratix::net {
class TcpServer;
}

namespace rstratix::kafka {

struct GatewayOptions {
  std::uint16_t port = 0;  // 0 = any free port
  // Address given to clients: "host:port", or in a cluster "1=host:port,2=host:port,...".
  // Empty: the address the client connected to; in a cluster the hosts of
  // replication_clients with this port.
  std::string advertised;
  std::uint32_t auto_create_partitions = 0;  // 0 = topics are not created on first use
  std::size_t max_txn_bytes = 64 << 20;
  std::uint32_t topic_leaders = 1;           // `leaders` of topics created here
  std::uint32_t topic_replicas = 0;          // their `replicas` when the client names none (0: every node)
};

class Gateway {
 public:
  // Authentication, policies, allowlist, limits and replication come from the
  // binary-protocol listener. Throws when it cannot listen.
  Gateway(boost::asio::io_context& io, net::TcpServer& srv, std::shared_ptr<boost::asio::ssl::context> tls, const std::string& host,
          GatewayOptions o);
  ~Gateway();  // stops accepting and ends every pending group request
  std::uint16_t port() const;
  boost::json::object stats() const;

  struct Core;

 private:
  std::shared_ptr<Core> core_;
};

}  // namespace rstratix::kafka
