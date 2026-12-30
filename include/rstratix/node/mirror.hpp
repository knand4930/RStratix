#pragma once
// A federation link in mirror mode: standby copies of the streams of another cluster, for the
// day that cluster is lost.
//
//   data       every partition of a copy has the same messages at the same offsets as its
//              source, also where the source begins later (retention) or has holes
//              (compaction). A copy takes messages from its link alone (StreamConfig::mirror).
//   settings   the copy is created from the settings of the source and follows them.
//   groups     positions of consumer groups are copied, never beyond the end of the copy: a
//              group that continues here meets every copied message it has not settled.
//   lag        what was seen at the source and is not here yet, in messages, and the time up
//              to which everything is here. After the loss of the source the second one is the
//              limit of what is missing: messages stored there later were never seen here.
//   promotion  makes the copy an ordinary stream with a higher epoch. A link copies only
//              between equal epochs, so two sides that were both written to never mix.
//
// The source is asked for everything a link needs with one request (federation.source), from
// each of its nodes: what the leader of a partition says counts. On a cluster this object runs
// on every node. The node that leads a copy continues it; the others only watch the lag.
#include <boost/json.hpp>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>

#include "rstratix/auth/auth.hpp"
#include "rstratix/broker/broker.hpp"
#include "rstratix/node/federation.hpp"

namespace rstratix {

// Consumer positions of Kafka clients on a cluster are kept in a stream of their own.
class KafkaPositions {
 public:
  static constexpr const char* kStream = "__kafka_offsets";
  struct Key {
    std::string stream, group;
    std::uint32_t partition = 0;
    auto operator<=>(const Key&) const = default;
  };
  using Map = std::map<Key, std::uint64_t>;
  // Reads what was added since the last call; the result is valid under the caller's lock.
  const Map& refresh(const std::shared_ptr<Stream>& s);
  static Message record(const Key& k, std::uint64_t offset);
  std::mutex mu;

 private:
  std::weak_ptr<Stream> of_;
  std::uint64_t next_ = 0;
  Map map_;
};

class Mirror {
 public:
  struct Seen {  // kept across restarts: the source may be gone by then
    std::int64_t synced_at_ms = 0;  // everything the source had stored at that time is here (0: never yet)
    std::int64_t seen_at_ms = 0;    // when the source was last asked with success
    std::uint64_t lag = 0;          // messages it had then that are not here
  };
  using SeenMap = std::map<std::string, Seen>;  // by the name of the copy

  // `save`: the positions in seen() changed; called about once per second.
  Mirror(Broker& b, Replication* r, FederationLink link, SeenMap seen, std::function<void()> save);
  ~Mirror();
  void start();
  void stop();

  boost::json::object status() const;
  SeenMap seen() const;
  static void metrics_head(std::string& out);
  void metrics(std::string& out) const;

  // While one of these exists nothing is written by this link here.
  class Hold {
   public:
    explicit Hold(Mirror& m);
    ~Hold();
    Hold(const Hold&) = delete;
    Hold& operator=(const Hold&) = delete;

   private:
    Mirror& m_;
  };

  static bool selects(std::string_view pattern, std::string_view name);
  // federation.source: what this node knows of the streams a link asks for.
  static Result<boost::json::value> source(Broker& b, const Replication* r, KafkaPositions& kafka, const auth::Principal& who,
                                           const boost::json::object& req);

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace rstratix
