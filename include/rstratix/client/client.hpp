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
#include "rstratix/broker/schema.hpp"
#include "rstratix/client/batch_window.hpp"
#include "rstratix/net/protocol.hpp"

namespace rstratix::client {

struct Options {
  std::string host = "127.0.0.1";
  std::uint16_t port = 7420;
  std::string user, password, token, client_id;
  bool tls = false;
  std::string tls_ca, tls_cert, tls_key;  // cert/key for mutual TLS
  bool tls_verify = true;
  // Over QUIC instead of TCP (the node's quic_port). Always encrypted: tls_ca, tls_cert,
  // tls_key and tls_verify apply, `tls` is ignored.
  bool quic = false;
  std::chrono::milliseconds connect_timeout{5000};  // TCP connect + handshake
  std::chrono::milliseconds request_timeout{10000};
  // A server whose host crashed or became unreachable sends no reset: without this the
  // client waits out request_timeout. With it, the connection fails once sent data has
  // gone unacknowledged this long (TCP_USER_TIMEOUT), or after this long of silence
  // when idle (keepalive probes), and every pending request gets "connection lost" so
  // the application can reconnect to another replica. 0 = operating-system defaults.
  std::chrono::milliseconds dead_peer_timeout{2000};
  // Stream publishes from this connection never leave a hole: once one is refused, those
  // already sent behind it are refused too ("publish_halted"), until resume_publish().
  // Wait for the outstanding answers, call it, then send again from the first refused one.
  bool ordered_publish = false;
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
  // A member stays in the group while its handler works on one message, however slow it is,
  // but at most this long (0 = without limit): then its partitions go to another member.
  std::int64_t max_handler_ms = 300'000;
};

// Thread-safe client for the RStratix binary protocol. I/O runs on an internal thread;
// subscription / consumer callbacks run on a separate dispatch thread, so handlers may
// call back into the client (e.g. ack) without deadlocking.
class Client {
 public:
  static Result<std::unique_ptr<Client>> connect(Options opts);
  ~Client();
  // Also from the destructor. Requests sent without waiting (acks) reach the server first,
  // if it answers within a second.
  void close();
  // Closes and waits until no callback runs any more. False (and no waiting) when called
  // from a callback of this client, which cannot wait for itself.
  bool close_and_wait();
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
  Result<void> resume_publish(const std::string& stream);  // see Options::ordered_publish
  // What the stream already holds, so that a producer that was away can go on after it.
  struct ProducerState {
    std::string producer;
    std::uint32_t partition = 0;
    std::uint64_t sequence = 0, offset = 0;  // highest number stored, and where
  };
  // Streams with producer_sequences. producer = "" lists all of them.
  Result<std::vector<ProducerState>> producers(const std::string& stream, const std::string& producer = {});
  // Which of these message ids are stored (within the stream's dedup window).
  struct StoredId {
    std::string id;
    std::uint32_t partition = 0;
    std::uint64_t offset = 0;
  };
  Result<std::vector<StoredId>> lookup(const std::string& stream, const std::vector<std::string>& ids);
  // Transaction: publishes to several streams and queues atomically (all or nothing;
  // a committed transaction survives a broker crash). One result per item, in order.
  struct TxnItem {
    bool queue = false;  // false = stream
    std::string name;
    std::int32_t partition = -1;  // streams: -1 = chosen by key
    Message msg;
  };
  struct TxnAck {
    std::uint32_t partition = 0;
    std::uint64_t offset = 0;  // stream offset or queue sequence
    bool duplicate = false;
  };
  Result<std::vector<TxnAck>> publish_txn(std::vector<TxnItem> items);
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
  // Cancels a job by its sequence (the publish result). 0 = it was pending and is gone,
  // 1 = it was in flight (settled; the worker's next renewal/ack reports the cancel),
  // 2 = not found (already completed or cancelled).
  Result<std::uint8_t> cancel_job(const std::string& queue, std::uint64_t seq);
  // Pauses or resumes one of this connection's consumers; returns its jobs in flight.
  Result<std::uint32_t> pause_consumer(const std::string& queue, std::uint64_t consumer, bool paused);
  // Graceful shutdown of a consumer: pause, wait until its jobs in flight are settled
  // (or `timeout`), then cancel it (anything still unsettled is requeued for others).
  Result<void> drain_consumer(const std::string& queue, std::uint64_t consumer, std::chrono::milliseconds timeout);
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

  // ---- batching (one frame, one broker lock, one disk write per batch)
  // Many jobs in one request; a result per message (sequence number, or the error the
  // broker refused it with, e.g. limit_exceeded). See also queue_producer().
  Result<std::vector<Result<std::uint64_t>>> publish_queue_batch(const std::string& queue, std::vector<Message> msgs);
  // Acknowledge many deliveries with one frame (one ack-journal write on the broker).
  // Unknown or already-settled tags are skipped. Returns the number acked when wait=true.
  Result<std::uint64_t> ack_batch(const std::string& queue, const std::vector<std::uint64_t>& tags, bool wait = false);
  // Asynchronous request: `done` runs on the client's I/O thread with the reply body or
  // the error. It must not block.
  using ReplyFn = std::function<void(Result<std::string>)>;
  void call_async(proto::Op op, std::string_view body, ReplyFn done);
  // Same, for a frame built with kFrameHeader reserved bytes in front of the body: the
  // header is written in place and an idle output buffer takes the frame without a copy.
  static constexpr std::size_t kFrameHeader = 9;
  void call_async_framed(proto::Op op, std::string&& frame, ReplyFn done);
  class QueueProducer;
  class StreamProducer;
  class EventProducer;
  class AckBatcher;
  // Batching producers: a message is sent at once while fewer than `max_in_flight` batches
  // await the broker (no added latency at low load); under load, messages accumulate while
  // batches are in flight and travel together. A batch also ends at BatchWindow::kMaxBytes.
  // `target_ms` > 0 makes the batches dynamic: the producer measures how fast the broker
  // stores, and keeps only as much in flight as leaves a message waiting there for about
  // that long behind others; max_batch * max_in_flight stays the upper limit. See
  // batch_window.hpp. The client must outlive the producer.
  std::shared_ptr<QueueProducer> queue_producer(const std::string& queue, std::size_t max_batch = 1000,
                                                std::size_t max_in_flight = 4, std::uint32_t target_ms = 0);
  // For a stream (PUB_BATCH): each batch is stored all-or-nothing.
  std::shared_ptr<StreamProducer> stream_producer(const std::string& stream, std::size_t max_batch = 1000,
                                                  std::size_t max_in_flight = 4, std::uint32_t target_ms = 0);
  // For subject publishes (PUB_MULTI): streams capturing the subjects get one batched
  // write, subscribers get every message. Done -> subscribers reached.
  std::shared_ptr<EventProducer> event_producer(std::size_t max_batch = 1000, std::size_t max_in_flight = 4,
                                                std::uint32_t target_ms = 0);
  // Batching acknowledger: acks queued while the I/O thread is busy go out as one
  // Q_ACK_BATCH (fire-and-forget; a lost ack only means a redelivery).
  std::shared_ptr<AckBatcher> ack_batcher(const std::string& queue, std::size_t max_batch = 1000);

  // ---- management
  Result<boost::json::value> admin(const boost::json::object& req);

 private:
  struct Impl;
  explicit Client(Options o);
  Result<std::string> call(proto::Op op, std::string_view body, std::chrono::milliseconds timeout);
  void send_nowait(proto::Op op, std::string_view body);
  void fail_pending(const char* why);
  void on_frame(proto::Op op, std::uint32_t corr, std::string_view body);
  void flush_deliveries();             // I/O thread: hand deliveries parsed from one read to callbacks
  void post_io(std::function<void()> fn);
  // Runs `fn` on the I/O thread after `t`, or as soon as the connection is closed.
  void run_later(std::chrono::microseconds t, std::function<void()> fn);
  template <class P>
  bool lingers(P& producer, std::size_t n, std::unique_lock<std::mutex>& lk);
  std::map<std::uint32_t, ReplyFn> pending_cb_;  // call_async waiters (pend_mu_)
  std::vector<Delivery> rx_deliveries_;           // I/O thread only
  void dispatch(std::function<void()> fn);
  void dispatch_loop(std::stop_token st);

  Options opts_;
  std::unique_ptr<Impl> impl_;
  std::atomic<bool> closed_{false};
  std::atomic<bool> loose_{false};  // something was sent without waiting for an answer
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

class Client::QueueProducer : public std::enable_shared_from_this<Client::QueueProducer> {
 public:
  using Done = std::function<void(Result<std::uint64_t>)>;
  // `done` runs on the client's I/O thread once the batch is stored (must not block).
  void publish(Message m, Done done);
  std::future<Result<std::uint64_t>> publish(Message m);
  std::size_t in_flight_limit();  // messages; moves with `target_ms`
  // Lets a message wait up to `t` for others when too few are there for a full batch. Costs
  // that delay, saves processor time on both sides at rates that do not fill batches by
  // themselves. 0 (default): a message leaves at once.
  void linger(std::chrono::microseconds t);

 private:
  friend class Client;
  QueueProducer(Client& c, std::string queue, std::size_t max_batch, std::size_t max_in_flight, std::uint32_t target_ms)
      : c_(c), queue_(std::move(queue)), window_(max_batch, max_in_flight, target_ms) {}
  void pump(std::unique_lock<std::mutex>& lk);
  Client& c_;
  std::string queue_;
  std::mutex mu_;
  std::deque<std::pair<Message, Done>> q_;
  BatchWindow window_;  // mu_
  Linger linger_;       // mu_
};

// Client-side schema handling: schemas are fetched once and cached compiled.
// Producers validate (and stamp x-schema-id) before sending; consumers look up the schema
// a message was written with by its x-schema-id.
class SchemaCache {
 public:
  explicit SchemaCache(Client& c) : c_(c) {}
  // Validates against the subject's latest version (or the message's x-schema-id) and
  // stamps x-schema-id. Errors name the failing path.
  Result<std::uint64_t> validate(const std::string& subject, Message& m);
  Result<std::shared_ptr<const JsonSchema>> by_id(std::uint64_t id);
  void refresh(const std::string& subject);  // forget the cached latest version

 private:
  Client& c_;
  std::mutex mu_;
  std::map<std::uint64_t, std::shared_ptr<const JsonSchema>> by_id_;
  std::map<std::string, std::uint64_t> latest_;
};

class Client::StreamProducer : public std::enable_shared_from_this<Client::StreamProducer> {
 public:
  using Ack = proto::PubAckBody::StreamAck;
  using Done = std::function<void(Result<Ack>)>;
  // `done` runs on the client's I/O thread once the batch is stored (must not block).
  void publish(Message m, Done done);
  std::future<Result<Ack>> publish(Message m);
  std::size_t in_flight_limit();  // messages; moves with `target_ms`
  // Lets a message wait up to `t` for others when too few are there for a full batch. Costs
  // that delay, saves processor time on both sides at rates that do not fill batches by
  // themselves. 0 (default): a message leaves at once.
  void linger(std::chrono::microseconds t);

 private:
  friend class Client;
  StreamProducer(Client& c, std::string stream, std::size_t max_batch, std::size_t max_in_flight, std::uint32_t target_ms)
      : c_(c), stream_(std::move(stream)), window_(max_batch, max_in_flight, target_ms) {}
  void pump(std::unique_lock<std::mutex>& lk);
  Client& c_;
  std::string stream_;
  std::mutex mu_;
  std::deque<std::pair<Message, Done>> q_;
  BatchWindow window_;  // mu_
  Linger linger_;       // mu_
};

class Client::EventProducer : public std::enable_shared_from_this<Client::EventProducer> {
 public:
  using Done = std::function<void(Result<std::uint32_t>)>;
  void publish(Message m, Done done);  // m.subject is required
  std::future<Result<std::uint32_t>> publish(Message m);
  std::size_t in_flight_limit();  // messages; moves with `target_ms`
  // Lets a message wait up to `t` for others when too few are there for a full batch. Costs
  // that delay, saves processor time on both sides at rates that do not fill batches by
  // themselves. 0 (default): a message leaves at once.
  void linger(std::chrono::microseconds t);

 private:
  friend class Client;
  EventProducer(Client& c, std::size_t max_batch, std::size_t max_in_flight, std::uint32_t target_ms)
      : c_(c), window_(max_batch, max_in_flight, target_ms) {}
  void pump(std::unique_lock<std::mutex>& lk);
  Client& c_;
  std::mutex mu_;
  std::deque<std::pair<Message, Done>> q_;
  BatchWindow window_;  // mu_
  Linger linger_;       // mu_
};

class Client::AckBatcher : public std::enable_shared_from_this<Client::AckBatcher> {
 public:
  void ack(std::uint64_t tag);
  // Lets acknowledgements wait up to `t` for others (0, the default: only while the I/O
  // thread is busy). The consumer's prefetch must cover what arrives meanwhile.
  void linger(std::chrono::microseconds t);

 private:
  friend class Client;
  AckBatcher(Client& c, std::string queue, std::size_t max_batch) : c_(c), queue_(std::move(queue)), max_batch_(std::max<std::size_t>(1, max_batch)) {}
  void flush();
  Client& c_;
  std::string queue_;
  std::size_t max_batch_;
  std::mutex mu_;
  std::vector<std::uint64_t> tags_;
  bool scheduled_ = false;
  std::chrono::microseconds linger_{0};
};

}  // namespace rstratix::client
