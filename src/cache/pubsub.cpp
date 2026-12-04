#include "rstratix/cache/pubsub.hpp"

#include <algorithm>
#include <mutex>
#include <unordered_set>

#include "rstratix/cache/cache.hpp"

namespace rstratix::cache {

bool PubSub::subscribe(Kind k, std::string_view name, Sink* s) {
  std::unique_lock lk(mu_);
  auto& v = map(k)[std::string(name)];
  if (std::find(v.begin(), v.end(), s) != v.end()) return false;
  v.push_back(s);
  return true;
}

bool PubSub::unsubscribe(Kind k, std::string_view name, Sink* s) {
  std::unique_lock lk(mu_);
  auto& m = map(k);
  auto it = m.find(std::string(name));
  if (it == m.end()) return false;
  auto& v = it->second;
  auto at = std::find(v.begin(), v.end(), s);
  if (at == v.end()) return false;
  *at = v.back();
  v.pop_back();
  if (v.empty()) m.erase(it);
  return true;
}

std::size_t PubSub::publish(bool shard, std::string_view channel, std::string_view message) {
  published_.fetch_add(1, std::memory_order_relaxed);
  std::shared_lock lk(mu_);
  std::size_t n = 0;
  auto& m = shard ? shard_ : channels_;
  if (!m.empty())
    if (auto it = m.find(std::string(channel)); it != m.end())
      for (auto* s : it->second) s->deliver(shard ? Kind::shard : Kind::channel, {}, channel, message), ++n;
  if (!shard)
    for (auto& [pat, sinks] : patterns_)
      if (Cache::glob(pat, channel))
        for (auto* s : sinks) s->deliver(Kind::pattern, pat, channel, message), ++n;
  return n;
}

void PubSub::channels(bool shard, std::string_view pattern, const std::function<void(std::string_view)>& out) const {
  std::shared_lock lk(mu_);
  for (auto& [name, sinks] : shard ? shard_ : channels_)
    if (!sinks.empty() && (pattern.empty() || Cache::glob(pattern, name))) out(name);
}

std::size_t PubSub::subscribers(bool shard, std::string_view channel) const {
  std::shared_lock lk(mu_);
  auto& m = shard ? shard_ : channels_;
  auto it = m.find(std::string(channel));
  return it == m.end() ? 0 : it->second.size();
}

std::size_t PubSub::patterns() const {
  std::shared_lock lk(mu_);
  return patterns_.size();
}

std::size_t PubSub::channel_count(bool shard) const {
  std::shared_lock lk(mu_);
  return (shard ? shard_ : channels_).size();
}

std::uint64_t PubSub::published() const { return published_.load(std::memory_order_relaxed); }

}  // namespace rstratix::cache
