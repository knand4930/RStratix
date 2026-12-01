#include "rstratix/broker/strategies.hpp"

#include <algorithm>
#include <atomic>
#include <random>

namespace rstratix {

namespace json = boost::json;

std::uint32_t murmur2(std::string_view data) noexcept {
  const std::uint32_t m = 0x5bd1e995, seed = 0x9747b28c;
  const int r = 24;
  auto len = static_cast<std::uint32_t>(data.size());
  std::uint32_t h = seed ^ len;
  auto* p = reinterpret_cast<const unsigned char*>(data.data());
  while (len >= 4) {
    std::uint32_t k = p[0] | (p[1] << 8) | (p[2] << 16) | (static_cast<std::uint32_t>(p[3]) << 24);
    k *= m;
    k ^= k >> r;
    k *= m;
    h *= m;
    h ^= k;
    p += 4;
    len -= 4;
  }
  switch (len) {
    case 3: h ^= p[2] << 16; [[fallthrough]];
    case 2: h ^= p[1] << 8; [[fallthrough]];
    case 1: h ^= p[0]; h *= m;
  }
  h ^= h >> 13;
  h *= m;
  h ^= h >> 15;
  return h;
}

namespace {

std::int64_t param_int(const json::object& p, const char* k, std::int64_t def) {
  if (auto* v = p.if_contains(k)) {
    if (v->is_int64()) return v->as_int64();
    if (v->is_uint64()) return static_cast<std::int64_t>(v->as_uint64());
    if (v->is_double()) return static_cast<std::int64_t>(v->as_double());
  }
  return def;
}
double param_double(const json::object& p, const char* k, double def) {
  if (auto* v = p.if_contains(k)) {
    if (v->is_double()) return v->as_double();
    if (v->is_int64()) return static_cast<double>(v->as_int64());
  }
  return def;
}

// ----- partitioners
struct RoundRobinPartitioner : Partitioner {
  std::atomic<std::uint32_t> n{0};
  std::uint32_t select(const Message&, std::uint32_t parts) override { return n.fetch_add(1) % parts; }
};
struct HashPartitioner : Partitioner {  // Kafka default: murmur2(key), round-robin when no key
  RoundRobinPartitioner rr;
  std::uint32_t select(const Message& m, std::uint32_t parts) override {
    if (m.key.empty()) return rr.select(m, parts);
    return (murmur2(m.key) & 0x7fffffff) % parts;
  }
};
struct RandomPartitioner : Partitioner {
  std::mt19937 rng{std::random_device{}()};
  std::mutex mu;
  std::uint32_t select(const Message&, std::uint32_t parts) override {
    std::lock_guard lk(mu);
    return std::uniform_int_distribution<std::uint32_t>(0, parts - 1)(rng);
  }
};
struct HeaderPartitioner : Partitioner {  // partition by the value of a named header
  std::string header;
  HashPartitioner fallback;
  std::uint32_t select(const Message& m, std::uint32_t parts) override {
    if (auto* v = m.header(header)) return (murmur2(*v) & 0x7fffffff) % parts;
    return fallback.select(m, parts);
  }
};

// ----- assignors
using Assignment = std::map<std::string, std::vector<TopicPartition>>;

struct RangeAssignor : Assignor {
  Assignment assign(const std::vector<GroupMemberInfo>& members, const std::vector<TopicPartition>& all) override {
    Assignment a;
    if (members.empty()) return a;
    std::map<std::string, std::vector<TopicPartition>> by_stream;
    for (auto& tp : all) by_stream[tp.stream].push_back(tp);
    for (auto& [_, tps] : by_stream) {
      auto n = members.size(), per = tps.size() / n, extra = tps.size() % n;
      std::size_t idx = 0;
      for (std::size_t i = 0; i < n; ++i) {
        auto cnt = per + (i < extra ? 1 : 0);
        for (std::size_t k = 0; k < cnt; ++k) a[members[i].id].push_back(tps[idx++]);
      }
    }
    for (auto& m : members) a[m.id];
    return a;
  }
};
struct RoundRobinAssignor : Assignor {
  Assignment assign(const std::vector<GroupMemberInfo>& members, const std::vector<TopicPartition>& all) override {
    Assignment a;
    for (auto& m : members) a[m.id];
    for (std::size_t i = 0; i < all.size() && !members.empty(); ++i) a[members[i % members.size()].id].push_back(all[i]);
    return a;
  }
};
// Keeps previous ownership where possible, then balances (Kafka StickyAssignor idea).
struct StickyAssignor : Assignor {
  Assignment assign(const std::vector<GroupMemberInfo>& members, const std::vector<TopicPartition>& all) override {
    Assignment a;
    if (members.empty()) return a;
    std::size_t n = members.size();
    std::size_t base = all.size() / n, extra = all.size() % n;
    std::map<TopicPartition, bool> taken;
    for (auto& tp : all) taken[tp] = false;
    // quota: first `extra` members (by join order) may hold base+1
    std::map<std::string, std::size_t> quota;
    for (std::size_t i = 0; i < n; ++i) quota[members[i].id] = base + (i < extra ? 1 : 0);
    for (auto& m : members) {
      auto& mine = a[m.id];
      for (auto& tp : m.previous) {
        auto it = taken.find(tp);
        if (it != taken.end() && !it->second && mine.size() < quota[m.id]) {
          it->second = true;
          mine.push_back(tp);
        }
      }
    }
    std::size_t mi = 0;
    for (auto& [tp, t] : taken) {
      if (t) continue;
      while (a[members[mi % n].id].size() >= quota[members[mi % n].id]) ++mi;
      a[members[mi % n].id].push_back(tp);
    }
    for (auto& [_, v] : a) std::sort(v.begin(), v.end());
    return a;
  }
};
// Pulsar failover subscription: one active consumer owns everything; others stand by.
struct FailoverAssignor : Assignor {
  Assignment assign(const std::vector<GroupMemberInfo>& members, const std::vector<TopicPartition>& all) override {
    Assignment a;
    for (auto& m : members) a[m.id];
    if (!members.empty()) a[members.front().id] = all;
    return a;
  }
};

// ----- backoff
struct FixedBackoff : BackoffPolicy {
  std::int64_t d;
  std::int64_t delay_ms(std::uint32_t) override { return d; }
};
struct LinearBackoff : BackoffPolicy {
  std::int64_t base, step, max;
  std::int64_t delay_ms(std::uint32_t a) override { return std::min(max, base + step * (a - 1)); }
};
struct ExponentialBackoff : BackoffPolicy {
  std::int64_t base, max;
  double factor, jitter;
  std::mt19937 rng{std::random_device{}()};
  std::mutex mu;
  std::int64_t delay_ms(std::uint32_t a) override {
    double d = static_cast<double>(base);
    for (std::uint32_t i = 1; i < a && d < static_cast<double>(max); ++i) d *= factor;
    d = std::min(d, static_cast<double>(max));
    if (jitter > 0) {
      std::lock_guard lk(mu);
      d *= 1.0 + std::uniform_real_distribution<double>(-jitter, jitter)(rng);
    }
    return std::max<std::int64_t>(0, static_cast<std::int64_t>(d));
  }
};
// Explicit list, like JetStream consumer `backoff: [1s, 5s, 30s]`.
struct ScheduleBackoff : BackoffPolicy {
  std::vector<std::int64_t> steps;
  std::int64_t delay_ms(std::uint32_t a) override {
    if (steps.empty()) return 0;
    return steps[std::min<std::size_t>(a - 1, steps.size() - 1)];
  }
};

// ----- dispatch
struct RoundRobinDispatch : DispatchPolicy {
  std::size_t next = 0;
  int pick(const Message&, std::span<const ConsumerView> c) override {
    for (std::size_t i = 0; i < c.size(); ++i) {
      auto k = (next + i) % c.size();
      if (c[k].has_credit()) {
        next = k + 1;
        return static_cast<int>(k);
      }
    }
    return -1;
  }
};
struct LeastLoadedDispatch : DispatchPolicy {
  int pick(const Message&, std::span<const ConsumerView> c) override {
    int best = -1;
    for (std::size_t i = 0; i < c.size(); ++i)
      if (c[i].has_credit() && (best < 0 || c[i].in_flight < c[static_cast<std::size_t>(best)].in_flight))
        best = static_cast<int>(i);
    return best;
  }
};
// Pulsar Key_Shared: a key always maps to the same consumer (while membership is stable).
struct KeySharedDispatch : DispatchPolicy {
  RoundRobinDispatch rr;
  int pick(const Message& m, std::span<const ConsumerView> c) override {
    if (c.empty()) return -1;
    if (m.key.empty()) return rr.pick(m, c);
    auto k = murmur2(m.key) % c.size();
    return c[k].has_credit() ? static_cast<int>(k) : -1;
  }
};
// RabbitMQ single-active-consumer / Pulsar exclusive: only the first consumer receives.
struct SingleActiveDispatch : DispatchPolicy {
  int pick(const Message&, std::span<const ConsumerView> c) override {
    return !c.empty() && c[0].has_credit() ? 0 : -1;
  }
};

}  // namespace

void register_builtin_strategies() {
  static std::once_flag once;
  std::call_once(once, [] {
    auto& P = Partitioners::instance();
    P.add("hash", [](const json::object&) { return std::make_unique<HashPartitioner>(); });
    P.add("round_robin", [](const json::object&) { return std::make_unique<RoundRobinPartitioner>(); });
    P.add("random", [](const json::object&) { return std::make_unique<RandomPartitioner>(); });
    P.add("header", [](const json::object& p) {
      auto h = std::make_unique<HeaderPartitioner>();
      if (auto* v = p.if_contains("header"); v && v->is_string()) h->header = std::string(v->as_string());
      return h;
    });
    auto& A = Assignors::instance();
    A.add("range", [](const json::object&) { return std::make_unique<RangeAssignor>(); });
    A.add("round_robin", [](const json::object&) { return std::make_unique<RoundRobinAssignor>(); });
    A.add("sticky", [](const json::object&) { return std::make_unique<StickyAssignor>(); });
    A.add("failover", [](const json::object&) { return std::make_unique<FailoverAssignor>(); });
    auto& B = Backoffs::instance();
    B.add("fixed", [](const json::object& p) {
      auto b = std::make_unique<FixedBackoff>();
      b->d = param_int(p, "delay_ms", 0);
      return b;
    });
    B.add("linear", [](const json::object& p) {
      auto b = std::make_unique<LinearBackoff>();
      b->base = param_int(p, "base_ms", 1000);
      b->step = param_int(p, "step_ms", 1000);
      b->max = param_int(p, "max_ms", 60'000);
      return b;
    });
    B.add("exponential", [](const json::object& p) {
      auto b = std::make_unique<ExponentialBackoff>();
      b->base = param_int(p, "base_ms", 1000);
      b->max = param_int(p, "max_ms", 300'000);
      b->factor = param_double(p, "factor", 2.0);
      b->jitter = param_double(p, "jitter", 0.0);
      return b;
    });
    B.add("schedule", [](const json::object& p) {
      auto b = std::make_unique<ScheduleBackoff>();
      if (auto* v = p.if_contains("steps_ms"); v && v->is_array())
        for (auto& e : v->as_array())
          if (e.is_number()) b->steps.push_back(e.to_number<std::int64_t>());
      return b;
    });
    auto& D = Dispatchers::instance();
    D.add("round_robin", [](const json::object&) { return std::make_unique<RoundRobinDispatch>(); });
    D.add("least_loaded", [](const json::object&) { return std::make_unique<LeastLoadedDispatch>(); });
    D.add("key_shared", [](const json::object&) { return std::make_unique<KeySharedDispatch>(); });
    D.add("single_active", [](const json::object&) { return std::make_unique<SingleActiveDispatch>(); });
  });
}

}  // namespace rstratix
