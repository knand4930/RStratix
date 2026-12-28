#pragma once
#include "rstratix/client/client.hpp"

namespace rstratix::client {

struct UdpOptions {
  std::string host = "127.0.0.1";
  std::uint16_t port = 0;  // the node's udp_port
  std::string token;       // sent in clear text: trusted networks only
  std::chrono::milliseconds first_timeout{200};  // doubled at every repeat
  int attempts = 6;                               // about 12 s in all
};

// Publishes over UDP: no connection, no handshake. publish() may be lost without notice;
// the others wait for the broker's answer and repeat the datagram until it comes, with
// the same msg_id (one is made up when missing) so that a repeat is stored once - as long
// as the stream or queue has a dedup window. No answer at all = outcome unknown. Thread-safe.
class UdpPublisher {
 public:
  static Result<std::unique_ptr<UdpPublisher>> open(UdpOptions o);
  ~UdpPublisher();
  Result<void> publish(const Message& m);
  Result<proto::PubAckBody> publish_stream(const std::string& stream, Message m, std::optional<std::uint32_t> partition = std::nullopt);
  Result<std::uint64_t> publish_queue(const std::string& queue, Message m);
  Result<proto::PubAckBody> publish_exchange(const std::string& exchange, Message m);  // m.subject: routing key
  Result<void> ping();
  std::uint64_t repeats() const { return repeats_; }

 private:
  explicit UdpPublisher(UdpOptions o) : o_(std::move(o)) {}
  std::string datagram(proto::Op op, std::uint32_t corr, std::string_view body) const;
  Result<std::string> ask(proto::Op op, std::string_view body);
  void receive(std::stop_token st);

  UdpOptions o_;
  int fd_ = -1;
  std::string id_prefix_;
  std::atomic<std::uint64_t> next_id_{1}, repeats_{0};
  std::atomic<std::uint32_t> next_corr_{1};
  std::mutex mu_;
  std::map<std::uint32_t, std::promise<std::pair<proto::Op, std::string>>> pending_;
  std::jthread th_;
};

}  // namespace rstratix::client
