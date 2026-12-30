#pragma once
// Three complete nodes in one process that replicate streams and queues; tests of the
// membership and of placement add up to three more (numbers 3 to 5).
#include <array>
#include <boost/asio.hpp>
#include <functional>
#include <random>

#include "encrypted.hpp"
#include "rstratix/client/cluster_client.hpp"
#include "rstratix/node/replication.hpp"
#include "rstratix/node/runtime.hpp"
#include "test.hpp"

namespace trio {
using namespace rstratix;
using namespace std::chrono_literals;
namespace asio = boost::asio;

// Below the range the kernel gives to outgoing connections, and starting at a random place:
// a port must still be free when a stopped node comes back on it, also when several test
// processes run at once. Each port is reserved for this process by a UDP socket on the same
// number, which does not hinder TCP: otherwise a client of a stopped node could reach the
// cluster of another process. The sockets go to `reserved`, or stay open until the process ends.
inline std::vector<int> free_ports(int n, std::vector<asio::ip::udp::socket>* reserved = nullptr) {
  static asio::io_context io;
  static std::vector<asio::ip::udp::socket> forever;
  if (!reserved) reserved = &forever;
  std::vector<int> out;
  std::random_device rd;
  for (int p = 20000 + static_cast<int>(rd() % 12000); static_cast<int>(out.size()) < n; p = p >= 32000 ? 20000 : p + 1) {
    asio::ip::tcp::acceptor a(io);
    boost::system::error_code ec;
    a.open(asio::ip::tcp::v4(), ec);
    a.bind({asio::ip::make_address("127.0.0.1"), static_cast<std::uint16_t>(p)}, ec);
    if (ec) continue;
    asio::ip::udp::socket u(io);
    u.open(asio::ip::udp::v4(), ec);
    u.bind({asio::ip::make_address("127.0.0.1"), static_cast<std::uint16_t>(p)}, ec);
    if (ec) continue;
    reserved->push_back(std::move(u));
    out.push_back(p);
  }
  return out;
}

struct Trio {
  static constexpr int kMax = 6;
  std::array<rtest::TempDir, kMax> dirs;
  std::array<std::unique_ptr<node::Runtime>, kMax> rt;
  std::vector<asio::ip::udp::socket> reserved;  // given back with the cluster: a process may have only 1,024 open files
  std::vector<int> ports = free_ports(3 * kMax, &reserved);  // client 0-2, Raft 3-5, Kafka 6-8; then three per added node
  int port(int i, int kind) const { return ports[i < 3 ? kind * 3 + i : 9 + (i - 3) * 3 + kind]; }
  std::uint32_t snapshot_every;

  std::function<void(Config&, int)> tweak;

  explicit Trio(std::uint32_t every = 10'000, std::function<void(Config&, int)> tw = {}) : snapshot_every(every), tweak(std::move(tw)) {
    for (int i = 0; i < 3; ++i) start(i);
  }
  ~Trio() {
    for (int i = 0; i < kMax; ++i) stop(i);
  }
  std::string client_addr(int i) const { return std::format("127.0.0.1:{}", port(i, 0)); }
  std::string raft_addr(int i) const { return std::format("127.0.0.1:{}", port(i, 1)); }
  void start(int i) {
    Config c;
    c.node_id = std::format("n{}", i + 1);
    c.data_dir = dirs[i].str();
    c.tcp_host = c.http_host = "127.0.0.1";
    c.tcp_port = static_cast<std::uint16_t>(port(i, 0));
    c.http_port = 0;
    c.io_threads = 2;
    c.fsync = FsyncPolicy::never;
    c.tick_interval_ms = 5;
    c.crash_dumps = false;
    c.log_stderr = std::getenv("RSTRATIX_TEST_LOG") != nullptr;
    c.auth_required = false;
    c.cluster_secret = "test-secret-0123456789";
    c.replication_id = i + 1;
    c.replication_port = static_cast<std::uint16_t>(port(i, 1));
    c.replication_join = i >= 3;
    for (int k = 0; k < kMax; ++k) {
      if (k >= 3 && k != i) continue;  // an added node lists itself and the first three
      c.replication_peers += std::format("{}{}=127.0.0.1:{}", k ? "," : "", k + 1, port(k, 1));
      c.replication_clients += std::format("{}{}=127.0.0.1:{}", k ? "," : "", k + 1, port(k, 0));
    }
    c.kafka_port = static_cast<std::uint16_t>(port(i, 2));
    if (i < 3) c.kafka_advertised = std::format("1=127.0.0.1:{},2=127.0.0.1:{},3=127.0.0.1:{}", ports[6], ports[7], ports[8]);
    c.replication_tick_ms = 20;
    c.replication_election_ticks = 10;
    c.replication_fsync = false;
    c.replication_snapshot_every = snapshot_every;
    rtest::maybe_encrypt(c);
    if (tweak) tweak(c, i);
    rt[i] = std::make_unique<node::Runtime>(c);
    rt[i]->start();
  }
  void stop(int i) {
    if (rt[i]) rt[i]->stop();
    rt[i].reset();
  }
  std::shared_ptr<Stream> stream(int i, const std::string& name) { return rt[i] ? rt[i]->broker().stream(name) : nullptr; }
  int leader(const std::string& name) {
    int l = -1;
    CHECK(rtest::eventually([&] {
      for (int i = 0; i < kMax; ++i)
        if (auto s = stream(i, name))
          if (auto r = s->replicator(); r && r->leading()) return l = i, true;
      return false;
    }, 20s));
    return l;
  }
  std::unique_ptr<client::ClusterClient> client() {
    client::ClusterOptions o;
    for (int i = 0; i < kMax; ++i)
      if (i < 3 || rt[i]) o.endpoints.push_back(client_addr(i));
    o.client.connect_timeout = 1s;
    o.client.request_timeout = 3s;
    return REQUIRE_OK(client::ClusterClient::connect(o));
  }
  std::unique_ptr<client::Client> direct(int i) {
    client::Options o;
    o.port = static_cast<std::uint16_t>(port(i, 0));
    return REQUIRE_OK(client::Client::connect(o));
  }
  // Same offsets, ids and payloads on every running node.
  bool converged(const std::string& name) {
    return rtest::eventually([&] {
      std::vector<std::string> sums;
      for (int i = 0; i < kMax; ++i) {
        if (!rt[i]) continue;
        auto s = stream(i, name);
        if (!s) return false;
        std::string sum;
        for (std::uint32_t p = 0; p < s->partition_count(); ++p) {
          sum += std::format("[{}:{}]", s->start_offset(p), s->end_offset(p));
          auto ms = s->fetch(p, s->start_offset(p), 100'000, 64 << 20);
          if (!ms) return false;
          for (auto& m : *ms) sum += std::format("{}/{}/{};", m.offset, m.msg_id, m.payload);
        }
        sums.push_back(sum);
      }
      for (auto& x : sums)
        if (x != sums.front()) return false;
      return true;
    }, 20s);
  }
};

}  // namespace trio
