#pragma once
#include <atomic>
#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <memory>
#include <shared_mutex>
#include <span>
#include <string>
#include <unordered_map>
#include <vector>

#include "rstratix/common/message.hpp"

namespace rstratix {

// A core (at-most-once, NATS-style) subscription. When `queue_group` is non-empty, each
// message is delivered to exactly one member of the group (competing consumers).
struct Subscription {
  std::uint64_t id = 0;
  std::uint64_t owner = 0;  // connection id
  std::string filter;
  std::string queue_group;
  std::function<void(const Message&)> deliver;  // must not block
  // Optional: every message of one publish batch for this subscriber in one call, in
  // order (one encode pass and one output-buffer lock instead of one per message).
  // Used only when max_msgs is 0. Items with `shared` set (large payloads) may be kept
  // by reference instead of copied: one copy serves every subscriber.
  struct Item {
    const Message* m;
    std::shared_ptr<const Message> shared;
  };
  std::function<void(std::span<const Item>)> deliver_batch;
  std::atomic<std::uint64_t> delivered{0};
  std::uint64_t max_msgs = 0;                    // auto-unsubscribe after N (0 = unlimited)
  std::string target;                            // internal routing target ("s:<stream>" / "q:<queue>")
};
using SubscriptionPtr = std::shared_ptr<Subscription>;

// Token trie mapping subject filters to subscriptions. Lookups take a shared lock and
// are cached per literal subject; mutations invalidate the cache.
class SubscriptionIndex {
 public:
  SubscriptionIndex();
  ~SubscriptionIndex();
  std::uint64_t add(SubscriptionPtr sub);
  SubscriptionPtr remove(std::uint64_t id);
  std::vector<SubscriptionPtr> remove_owner(std::uint64_t owner);
  // Resolves queue groups: one member per group is chosen round-robin.
  void match(std::string_view subject, std::vector<SubscriptionPtr>& out) const;
  bool has_interest(std::string_view subject) const;
  std::size_t size() const;
  std::vector<SubscriptionPtr> all() const;

 private:
  struct Node;
  void collect(const Node* n, const std::vector<std::string_view>& toks, std::size_t i,
               std::vector<SubscriptionPtr>& out) const;
  std::unique_ptr<Node> root_;
  std::unordered_map<std::uint64_t, SubscriptionPtr> by_id_;
  mutable std::shared_mutex mu_;
  std::atomic<std::uint64_t> next_id_{1};
  mutable std::atomic<std::uint64_t> rr_{0};
  // literal-subject -> raw matches cache (bounded, cleared on mutation)
  mutable std::mutex cache_mu_;
  mutable std::unordered_map<std::string, std::vector<SubscriptionPtr>> cache_;
  std::size_t cache_limit_ = 65536;
};

}  // namespace rstratix
