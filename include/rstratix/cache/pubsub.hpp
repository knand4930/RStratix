#pragma once
// Pub/Sub of the cache (PUBLISH / SUBSCRIBE / PSUBSCRIBE / SPUBLISH / SSUBSCRIBE): channels
// live only in memory, messages go to the clients subscribed at that moment and are not
// stored (fire and forget, as in Redis). For stored, replayable messages use the broker's
// streams and subjects.
//
// Threads: publish() runs on the publisher's thread and calls each matching Sink while
// holding a shared lock; unsubscribe() takes the lock exclusively, so once it returns no
// delivery to that sink is running and the sink may be destroyed. Sinks must not call
// back into the hub from deliver().
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace rstratix::cache {

class PubSub {
 public:
  enum class Kind : std::uint8_t { channel, pattern, shard };
  struct Sink {
    virtual ~Sink() = default;
    // pattern is empty unless kind == pattern.
    virtual void deliver(Kind kind, std::string_view pattern, std::string_view channel, std::string_view message) = 0;
  };

  // True when the sink was not already subscribed to that name.
  bool subscribe(Kind k, std::string_view name, Sink* s);
  bool unsubscribe(Kind k, std::string_view name, Sink* s);
  // Delivers to channel (or shard channel) subscribers and, for channels, to matching
  // pattern subscribers. Returns the number of deliveries.
  std::size_t publish(bool shard, std::string_view channel, std::string_view message);

  // PUBSUB introspection
  void channels(bool shard, std::string_view pattern, const std::function<void(std::string_view)>& out) const;
  std::size_t subscribers(bool shard, std::string_view channel) const;
  std::size_t patterns() const;  // distinct patterns with a subscriber
  std::size_t channel_count(bool shard) const;  // distinct channels with a subscriber
  std::uint64_t published() const;

 private:
  using Map = std::unordered_map<std::string, std::vector<Sink*>>;
  Map& map(Kind k) { return k == Kind::channel ? channels_ : k == Kind::pattern ? patterns_ : shard_; }
  mutable std::shared_mutex mu_;
  Map channels_, patterns_, shard_;
  std::atomic<std::uint64_t> published_{0};
};

}  // namespace rstratix::cache
