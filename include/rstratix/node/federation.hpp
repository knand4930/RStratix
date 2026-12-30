#pragma once
// Federation: links that pull a stream or a queue from a remote RStratix broker into a
// local stream or queue (source/mirror streams, queue shovels).
//
// A link runs on its own thread with a client connection to the remote broker (token or
// user/password, optional TLS). It reconnects with bounded exponential backoff and jitter.
//
//   stream -> stream   history first (start = earliest) or new messages only (latest),
//                      then continuously. With equal partition counts each remote
//                      partition goes to the same local partition, and the resume position
//                      is taken from the local data itself (x-fed-src header), so a crash
//                      never loses or duplicates a message. Otherwise partitions follow
//                      the local partitioner and duplicates after a crash are suppressed
//                      by the deterministic message id when the destination has a dedup
//                      window.
//   queue -> queue/stream  remote jobs are consumed with a bounded prefetch and acked on
//                      the remote only after the local write succeeded (at-least-once;
//                      deterministic message ids dedupe when the destination has a
//                      dedup window). A full destination stops the link: backpressure
//                      reaches the remote queue through the prefetch window.
//
// Every forwarded message carries x-fed-link, x-fed-src (remote node/source/partition/
// offset) and x-fed-path (node ids it has passed through). A message whose path already
// contains this node is dropped: links in both directions cannot loop.
//
// mode = mirror: a standby copy of streams for the loss of the source (node/mirror.hpp). On a
// cluster such a link belongs to the cluster: every node knows it, and the node that leads a
// copy continues it.
#include <boost/json.hpp>
#include <filesystem>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "rstratix/broker/broker.hpp"

namespace rstratix {

class Replication;

struct FederationLink {
  std::string name;
  // remote broker
  std::string host = "127.0.0.1";
  std::uint16_t port = 7420;
  std::string token, user, password;
  bool tls = false;
  std::string tls_ca;
  bool tls_verify = true;
  // what flows
  bool source_queue = false;  // false: remote stream
  std::string source;
  bool dest_queue = false;  // false: local stream
  std::string destination;
  std::string start = "earliest";     // remote streams: earliest | latest
  std::vector<std::string> subjects;  // remote streams: forward only matching subjects
  std::uint32_t batch = 500;
  // mode = mirror (`source`: a name, or a pattern with '*'; `destination` only for one name)
  bool mirror = false;
  std::vector<std::string> hosts;  // more nodes of the source, "host:port"; the others are learned
  std::uint32_t replicas = 0;      // of the copies: 0 = every node of this cluster, 1 = this node only
  std::uint32_t poll_ms = 200;     // how often the source is asked what it has
  bool promoted = false;           // stopped for good by a promotion of all its streams

  boost::json::object to_json(bool secrets) const;
  static Result<FederationLink> from_json(const boost::json::object& o);
};

class Federation {
 public:
  // `state_file` keeps link definitions (including credentials: mode 0600) and positions.
  Federation(Broker& broker, std::filesystem::path state_file, std::string local_node);
  ~Federation();
  Federation(const Federation&) = delete;
  Federation& operator=(const Federation&) = delete;

  void start();  // loads saved links, starts them, registers the admin operations
  void stop();
  void set_replication(Replication* r);  // before start(); outlives this object

  // Ends the copying of one stream, or of all (`stream` empty; `link`: of that link only), and
  // opens the copies for writing. What was promoted, with the lag it had. May be repeated.
  Result<boost::json::object> promote(const std::string& stream, const std::string& link = {});

  Result<void> create(FederationLink link);
  Result<void> remove(const std::string& name);
  boost::json::array status() const;

  struct Impl;

 private:
  std::shared_ptr<Impl> impl_;
};

}  // namespace rstratix
