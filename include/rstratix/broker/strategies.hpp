#pragma once
#include <boost/json.hpp>
#include <compare>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <vector>

#include "rstratix/common/message.hpp"

namespace rstratix {

// ---------------------------------------------------------------------------------
// Pluggable execution policies. Every policy is created by name from a registry, so
// users can register their own implementations (in-process or from a plugin .so) and
// select them per stream / queue / consumer group in configuration.
// ---------------------------------------------------------------------------------

// Chooses the partition for a message published to a partitioned stream.
struct Partitioner {
  virtual ~Partitioner() = default;
  virtual std::uint32_t select(const Message& m, std::uint32_t partitions) = 0;
};

struct TopicPartition {
  std::string stream;
  std::uint32_t partition = 0;
  auto operator<=>(const TopicPartition&) const = default;
};

struct GroupMemberInfo {
  std::string id;
  std::vector<TopicPartition> previous;  // assignment from the previous generation
};

// Consumer-group partition assignment (Kafka range/round-robin/sticky, Pulsar failover).
struct Assignor {
  virtual ~Assignor() = default;
  // `members` is sorted by join order; `all` is sorted.
  virtual std::map<std::string, std::vector<TopicPartition>> assign(const std::vector<GroupMemberInfo>& members,
                                                                     const std::vector<TopicPartition>& all) = 0;
};

// Redelivery / retry delay for the n-th failed attempt (attempt >= 1).
struct BackoffPolicy {
  virtual ~BackoffPolicy() = default;
  virtual std::int64_t delay_ms(std::uint32_t attempt) = 0;
};

// Queue consumer view used by dispatch policies.
struct ConsumerView {
  std::uint64_t id;
  std::uint32_t in_flight;
  std::uint32_t prefetch;  // 0 = unlimited
  bool has_credit() const { return prefetch == 0 || in_flight < prefetch; }
};

// Picks which queue consumer receives a message (competing consumers / load balancing).
// Returns an index into `consumers` or -1 to leave the message for later.
struct DispatchPolicy {
  virtual ~DispatchPolicy() = default;
  virtual int pick(const Message& m, std::span<const ConsumerView> consumers) = 0;
};

template <class T>
class StrategyRegistry {
 public:
  using Factory = std::function<std::unique_ptr<T>(const boost::json::object& params)>;
  static StrategyRegistry& instance() {
    static StrategyRegistry r;
    return r;
  }
  void add(const std::string& name, Factory f) {
    std::lock_guard lk(mu_);
    f_[name] = std::move(f);
  }
  std::unique_ptr<T> create(const std::string& name, const boost::json::object& params = {}) const {
    std::lock_guard lk(mu_);
    auto it = f_.find(name);
    return it == f_.end() ? nullptr : it->second(params);
  }
  bool contains(const std::string& name) const {
    std::lock_guard lk(mu_);
    return f_.contains(name);
  }
  std::vector<std::string> names() const {
    std::lock_guard lk(mu_);
    std::vector<std::string> v;
    for (auto& [k, _] : f_) v.push_back(k);
    return v;
  }

 private:
  mutable std::mutex mu_;
  std::map<std::string, Factory> f_;
};

using Partitioners = StrategyRegistry<Partitioner>;
using Assignors = StrategyRegistry<Assignor>;
using Backoffs = StrategyRegistry<BackoffPolicy>;
using Dispatchers = StrategyRegistry<DispatchPolicy>;

// Registers: partitioners {hash, round_robin, random, header}, assignors {range,
// round_robin, sticky, failover}, backoff {fixed, linear, exponential, schedule},
// dispatch {round_robin, least_loaded, key_shared, single_active}. Idempotent.
void register_builtin_strategies();

std::uint32_t murmur2(std::string_view data) noexcept;  // Kafka-compatible key hash

}  // namespace rstratix
