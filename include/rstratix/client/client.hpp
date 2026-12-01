#pragma once
#include <atomic>
#include <boost/json.hpp>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <stop_token>
#include <string>
#include <thread>
#include <vector>

#include "rstratix/broker/errors.hpp"
#include "rstratix/common/message.hpp"
#include "rstratix/net/protocol.hpp"

namespace rstratix::client {

struct Options {
  std::string host = "127.0.0.1";
  std::uint16_t port = 4222;
  std::string user, password, token, client_id;
  bool tls = false;
  std::string tls_ca, tls_cert, tls_key;  // cert/key for mutual TLS
  bool tls_verify = true;
  std::chrono::milliseconds connect_timeout{5000};
  std::chrono::milliseconds request_timeout{10000};
};

struct Delivery {
  std::string queue;
  std::uint64_t consumer = 0, tag = 0;
  std::uint32_t delivery_count = 0;
  bool redelivered = false;
  Message msg;
};

struct Offsets {
  std::uint64_t start = 0, end = 0, at = 0;
  std::uint32_t partitions = 0;
};

struct GroupConsumerOptions {
  std::string group;
  std::vector<std::string> streams;
  std::string assignor = "range";
  bool exclusive = false;
  std::int64_t session_timeout_ms = 10'000;
  std::string start = "earliest";  // where to begin without a committed offset: earliest|latest
  std::size_t max_batch = 500;
  std::uint64_t wait_ms = 500;
};

// Thread-safe client for the RStratix binary protocol. I/O runs on an internal thread;
// subscription / consumer callbacks run on a separate dispatch thread, so handlers may
// call back into the client (e.g. ack) without deadlocking.
class Client {
 public:
  static Result<std::unique_ptr<Client>> connect(Options opts);
  ~Client();
  void close();
  bool connected() const { return !closed_; }
  const boost::json::object& server_info() const { return info_; }

  // ---- core pub/sub
  Result<proto::PubAckBody> publish(Message m);           // waits for broker ack
  Result<void> publish_async(Message m);                  // fire-and-forget (at-most-once)
  Result<std::uint64_t> subscribe(const std::string& filter, std::function<void(Message)> handler,
                                  const std::string& queue_group = {}, std::uint64_t max_msgs = 0);
  Result<void> unsubscribe(std::uint64_t sid);
  Result<Message> request(const std::string& subject, std::string payload,
                          std::chrono::milliseconds timeout = std::chrono::seconds(5), Headers headers = {});
  Result<void> flush();  // round-trip PING/PONG

  // ---- streams
  Result<proto::PubAckBody> publish_stream(const std::string& stream, Message m,
                                           std::optional<std::uint32_t> partition = std::nullopt);
  Result<std::vector<proto::PubAckBody::StreamAck>> publish_batch(const std::string& stream, std::vector<Message> msgs);
  Result<std::vector<Message>> fetch(const std::string& stream, std::uint32_t partition, std::uint64_t offset,
                                     std::uint32_t max_msgs = 1000, std::uint32_t max_bytes = 1 << 20,
                                     std::uint32_t wait_ms = 0);
  // ts: -1 earliest, -2 latest, else first offset with timestamp >= ts.
  Result<Offsets> offsets(const std::string& stream, std::uint32_t partition, std::int64_t ts = -2);

  // ---- queues
  Result<std::uint64_t> publish_queue(const std::string& queue, Message m);
  Result<proto::PubAckBody> publish_exchange(const std::string& exchange, Message m);
  Result<std::uint64_t> consume(const std::string& queue, std::uint32_t prefetch, std::function<void(Delivery)> handler);
  Result<void> cancel(const std::string& queue, std::uint64_t consumer);
  Result<std::vector<Delivery>> get(const std::string& queue, std::uint32_t max = 1);
  // wait=false sends without a round trip (fastest); wait=true confirms.
  Result<void> ack(const std::string& queue, std::uint64_t tag, bool multiple = false, bool wait = false);
  Result<void> nack(const std::string& queue, std::uint64_t tag, bool requeue = true, std::int64_t delay_ms = -1,
                    bool wait = false);
  Result<void> term(const std::string& queue, std::uint64_t tag, bool wait = false);
  Result<void> in_progress(const std::string& queue, std::uint64_t tag, bool wait = false);
  Result<void> set_prefetch(const std::string& queue, std::uint64_t consumer, std::uint32_t prefetch);

  // ---- consumer groups
  Result<boost::json::object> group_join(const boost::json::object& req);
  Result<boost::json::object> group_heartbeat(const std::string& group, const std::string& member);
  Result<void> group_leave(const std::string& group, const std::string& member);
  Result<void> commit(const std::string& group, const std::string& stream, std::uint32_t partition, std::uint64_t offset,
                      std::uint64_t generation = 0, const std::string& member = {});
  Result<std::optional<std::uint64_t>> committed(const std::string& group, const std::string& stream, std::uint32_t partition);
  // Blocking consume loop with automatic rebalancing and offset commits (at-least-once).
  // `handler` returns false to stop. Commits after each successfully handled batch.
  Result<void> run_group_consumer(const GroupConsumerOptions& o,
                                  const std::function<bool(const Message&, std::uint32_t partition)>& handler,
                                  std::stop_token st = {});

  // ---- management
  Result<boost::json::value> admin(const boost::json::object& req);

 private:
  struct Impl;
  explicit Client(Options o);
  Result<std::string> call(proto::Op op, std::string_view body, std::chrono::milliseconds timeout);
  void send_nowait(proto::Op op, std::string_view body);
  void on_frame(proto::Op op, std::uint32_t corr, std::string_view body);
  void dispatch(std::function<void()> fn);
  void dispatch_loop(std::stop_token st);

  Options opts_;
  std::unique_ptr<Impl> impl_;
  std::atomic<bool> closed_{false};
  boost::json::object info_;
  std::atomic<std::uint32_t> next_corr_{1};
  std::mutex pend_mu_;
  std::map<std::uint32_t, std::promise<std::pair<proto::Op, std::string>>> pending_;
  std::mutex sub_mu_;
  std::map<std::uint64_t, std::function<void(Message)>> subs_;
  std::map<std::uint64_t, std::function<void(Delivery)>> consumers_;  // keyed by consumer id
  std::map<std::uint64_t, std::vector<Delivery>> orphans_;  // deliveries that beat the consume() reply
  std::atomic<std::uint64_t> next_sid_{1};
  // request/reply
  std::string inbox_prefix_;
  std::once_flag inbox_once_;
  std::mutex req_mu_;
  std::map<std::string, std::promise<Message>> requests_;
  std::atomic<std::uint64_t> next_req_{1};
  // callback dispatch
  std::mutex cb_mu_;
  std::condition_variable_any cb_cv_;
  std::deque<std::function<void()>> cb_q_;
  std::jthread cb_thread_;
};

}  // namespace rstratix::client
