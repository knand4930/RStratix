#include "rstratix/broker/dedup.hpp"

#include <algorithm>
#include <functional>

namespace rstratix {

std::size_t DedupWindow::shard_of(std::string_view id) { return std::hash<std::string_view>{}(id) % kShards; }

std::optional<DedupWindow::Hit> DedupWindow::check(const std::string& id, std::int64_t now) {
  auto& s = shards_[shard_of(id)];
  std::lock_guard lk(s.mu);
  expire_locked(s, now);
  auto it = s.map.find(id);
  if (it == s.map.end()) return std::nullopt;
  return it->second.hit;
}

void DedupWindow::acquire(std::span<const std::string* const> ids, std::int64_t now,
                          std::vector<std::optional<Hit>>& hits) {
  hits.assign(ids.size(), std::nullopt);
  // Group by shard; shards are visited in ascending order. Waiting happens only while
  // holding claims in earlier shards, never later ones, and a claim in shard k is only
  // waited on by callers that hold nothing at or after k, so there is no cycle.
  std::array<std::vector<std::size_t>, kShards> by;
  for (std::size_t i = 0; i < ids.size(); ++i)
    if (!ids[i]->empty()) by[shard_of(*ids[i])].push_back(i);
  for (std::size_t k = 0; k < kShards; ++k) {
    if (by[k].empty()) continue;
    auto& s = shards_[k];
    std::unique_lock lk(s.mu);
    s.released.wait(lk, [&] {
      for (auto i : by[k])
        if (s.claimed.contains(*ids[i])) return false;
      return true;
    });
    expire_locked(s, now);
    for (auto i : by[k]) {
      if (auto it = s.map.find(*ids[i]); it != s.map.end())
        hits[i] = it->second.hit;
      else
        s.claimed.insert(*ids[i]);
    }
  }
}

void DedupWindow::commit(std::span<const Commit> done, std::int64_t ts) {
  bool on = enabled();
  std::array<bool, kShards> touched{};
  // Usually few ids per shard: one pass per touched shard keeps one lock per shard.
  std::array<std::vector<const Commit*>, kShards> by;
  for (auto& c : done) by[shard_of(*c.id)].push_back(&c);
  for (std::size_t k = 0; k < kShards; ++k) {
    if (by[k].empty()) continue;
    auto& s = shards_[k];
    {
      std::lock_guard lk(s.mu);
      for (auto* c : by[k]) {
        s.claimed.erase(*c->id);
        if (on && !c->id->empty()) record_locked(s, *c->id, c->partition, c->offset, ts);
      }
    }
    touched[k] = true;
  }
  for (std::size_t k = 0; k < kShards; ++k)
    if (touched[k]) shards_[k].released.notify_all();
}

void DedupWindow::release(std::span<const std::string* const> ids) {
  std::array<bool, kShards> touched{};
  for (auto* id : ids) {
    auto k = shard_of(*id);
    std::lock_guard lk(shards_[k].mu);
    shards_[k].claimed.erase(*id);
    touched[k] = true;
  }
  for (std::size_t k = 0; k < kShards; ++k)
    if (touched[k]) shards_[k].released.notify_all();
}

void DedupWindow::record(const std::string& id, std::uint32_t p, std::uint64_t off, std::int64_t ts) {
  if (!enabled() || id.empty()) return;
  auto& s = shards_[shard_of(id)];
  std::lock_guard lk(s.mu);
  record_locked(s, id, p, off, ts);
}

void DedupWindow::record_locked(Shard& s, const std::string& id, std::uint32_t p, std::uint64_t off, std::int64_t ts) {
  if (s.map.try_emplace(id, E{ts, {p, off}}).second) s.order.emplace_back(ts, id);
  auto cap = shard_cap_.load(std::memory_order_relaxed);
  while (cap && s.map.size() > cap && !s.order.empty()) {
    s.map.erase(s.order.front().second);
    s.order.pop_front();
  }
}

void DedupWindow::expire_locked(Shard& s, std::int64_t now) {
  auto w = window_ms_.load(std::memory_order_relaxed);
  // Records from concurrent producers can reach a shard slightly out of timestamp order;
  // an entry then waits behind a newer one for at most that skew.
  while (!s.order.empty() && s.order.front().first < now - w) {
    auto it = s.map.find(s.order.front().second);
    if (it != s.map.end() && it->second.ts == s.order.front().first) s.map.erase(it);
    s.order.pop_front();
  }
}

void DedupWindow::expire(std::int64_t now) {
  for (auto& s : shards_) {
    std::lock_guard lk(s.mu);
    expire_locked(s, now);
  }
}

void DedupWindow::configure(std::int64_t w, std::size_t m) {
  window_ms_.store(w, std::memory_order_relaxed);
  shard_cap_.store(m ? (m + kShards - 1) / kShards : 0, std::memory_order_relaxed);
}

std::size_t DedupWindow::size() const {
  std::size_t n = 0;
  for (auto& s : shards_) {
    std::lock_guard lk(s.mu);
    n += s.map.size();
  }
  return n;
}

}  // namespace rstratix
