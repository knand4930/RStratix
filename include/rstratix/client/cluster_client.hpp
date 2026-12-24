#pragma once
#include <condition_variable>
#include <list>
#include <set>

#include "rstratix/client/client.hpp"

namespace rstratix::client {

struct ClusterOptions {
  std::vector<std::string> endpoints;  // "host:port" (or "host" = port 7420), any live one is enough
  Options client;                      // credentials, TLS and timeouts used for every connection
  // How long one call keeps trying (reconnecting, following the leader) before it reports
  // the last error. A failover takes a few election timeouts.
  std::chrono::milliseconds retry_timeout{30'000};
  std::chrono::milliseconds backoff_min{50}, backoff_max{2'000};  // doubled per attempt, with jitter
  // A connection lost while a publish was in flight leaves its outcome unknown. Stream
  // publishes are sent again with the same message id and the broker drops the repeat;
  // queue publishes and transactions without a message id could be stored twice, so they report the error
  // unless this is set.
  bool retry_ambiguous = false;
  // How often the nodes are asked for the cluster's current replicas (also after an error),
  // so that the client goes on when every endpoint above has been replaced. 0 = never.
  std::chrono::milliseconds refresh{5'000};
  std::function<void(const std::string& endpoint, bool connected)> on_connection;  // called from internal threads
};

// Client for several nodes: reconnects by itself, finds the leader of each replicated
// queue and stream (a node that is not the leader names it), and restores subscriptions
// and queue consumers after a connection is lost or a leader moves. Thread-safe.
class ClusterClient {
 public:
  static Result<std::unique_ptr<ClusterClient>> connect(ClusterOptions opts);  // fails when no endpoint answers
  ~ClusterClient();
  void close();

  // ---- streams. A message without msg_id gets one, so that a retry is recognised
  // (within the stream's dedup_window_ms; keep it longer than retry_timeout).
  // All messages are stored or none, on replicated streams and queues. Messages without an
  // id get one, so that a transaction whose answer was lost is not stored twice when it is
  // sent again (streams with deduplication, queues with dedup_window_ms).
  Result<std::vector<Client::TxnAck>> publish_txn(std::vector<Client::TxnItem> items);
  Result<proto::PubAckBody> publish_stream(const std::string& stream, Message m, std::optional<std::uint32_t> partition = std::nullopt);
  Result<std::vector<proto::PubAckBody::StreamAck>> publish_batch(const std::string& stream, std::vector<Message> msgs);
  Result<std::vector<Message>> fetch(const std::string& stream, std::uint32_t partition, std::uint64_t offset, std::uint32_t max_msgs = 1000,
                                     std::uint32_t max_bytes = 1 << 20, std::uint32_t wait_ms = 0);
  Result<Offsets> offsets(const std::string& stream, std::uint32_t partition, std::int64_t ts = -2);
  // As Client::run_group_consumer, but it joins again at the new leader after a failover.
  // At-least-once: messages handled after the last commit are delivered again.
  Result<void> run_group_consumer(const GroupConsumerOptions& o, const std::function<bool(const Message&, std::uint32_t partition)>& handler,
                                  std::stop_token st = {});

  // ---- queues
  Result<std::uint64_t> publish_queue(const std::string& queue, Message m);
  // The handler settles on the client that delivered (`c`): a tag is valid only on its own
  // connection. After a failover unsettled jobs are delivered again. Returns an id for cancel().
  Result<std::uint64_t> consume(const std::string& queue, std::uint32_t prefetch, std::function<void(Delivery, Client& c)> handler);
  void cancel(std::uint64_t id);

  // ---- subjects (through the first endpoint that answers)
  Result<proto::PubAckBody> publish(Message m);  // not sent again when the outcome is unknown, unless retry_ambiguous
  Result<std::uint64_t> subscribe(const std::string& filter, std::function<void(Message)> handler, const std::string& queue_group = {});
  void unsubscribe(std::uint64_t id);

  // ---- management. Follows not_leader; sent again only when it was certainly not carried out.
  Result<boost::json::value> admin(const boost::json::object& req);

  // Runs `fn` against the node that serves `resource` ("" = any), with the same retries.
  // `idempotent`: safe to repeat when the outcome of an attempt is unknown.
  template <class T>
  Result<T> with(const std::string& resource, bool idempotent, const std::function<Result<T>(Client&)>& fn, std::chrono::milliseconds timeout);

  std::uint64_t reconnects() const { return reconnects_; }
  std::vector<std::string> endpoints() const;  // current replicas, then the configured ones

 private:
  explicit ClusterClient(ClusterOptions o);
  using Ptr = std::shared_ptr<Client>;
  Ptr dial(const std::string& endpoint, Error* why);
  Ptr pick(const std::string& resource, std::string* endpoint, Error* why);
  void note_error(const std::string& resource, const std::string& endpoint, const Ptr& c, const Error& e);
  void drop_locked(const std::string& endpoint);
  bool pause(int attempt, std::chrono::steady_clock::time_point deadline, std::stop_token st = {});
  void maintain(std::stop_token st);
  void refresh_endpoints();
  std::string next_id();
  bool settling(const std::string& resource, const Error& e);

  struct Sub {
    std::string filter, group;
    std::function<void(Message)> handler;
    std::weak_ptr<Client> on;
    std::uint64_t sid = 0;
  };
  struct Consumer {
    std::string queue;
    std::uint32_t prefetch = 0;
    std::function<void(Delivery, Client&)> handler;
    std::weak_ptr<Client> on;
    std::uint64_t cid = 0;
    std::chrono::steady_clock::time_point checked{};
  };
  Result<void> attach(const std::shared_ptr<Sub>& s);
  Result<void> attach(const std::shared_ptr<Consumer>& c);

  ClusterOptions o_;
  std::string id_prefix_;
  std::atomic<std::uint64_t> next_msg_{1}, reconnects_{0};
  std::atomic<bool> closed_{false};
  mutable std::mutex mu_;
  std::condition_variable_any cv_;
  std::vector<std::string> endpoints_;           // configured, and learned from redirects and the replica list
  std::uint64_t changes_ = 0;                    // how often the replicas had changed in the newest list seen
  std::chrono::steady_clock::time_point refreshed_{};
  std::atomic<bool> stale_{true};                // something moved: ask again soon
  std::size_t home_ = 0;                         // where calls without a known leader go
  std::map<std::string, Ptr> conns_;             // endpoint -> open connection
  std::set<std::string> dialing_;                // one attempt per endpoint at a time
  std::set<std::string> ever_;                   // endpoints that were connected before
  std::map<std::string, std::string> leaders_;   // "q:<queue>" / "s:<stream>" -> endpoint
  std::map<std::string, std::chrono::steady_clock::time_point> created_;  // lately, by this client
  // Lost connections, destroyed by maintain() once nobody uses them: a client must not be
  // destroyed on its own callback thread.
  std::list<Ptr> lost_;
  std::uint64_t next_id_ = 1;
  std::mutex attach_mu_;  // one attach at a time (user thread or maintain)
  std::map<std::uint64_t, std::shared_ptr<Sub>> subs_;
  std::map<std::uint64_t, std::shared_ptr<Consumer>> consumers_;
  std::jthread thread_;
};

}  // namespace rstratix::client
