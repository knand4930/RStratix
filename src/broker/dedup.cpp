#include "rstratix/broker/dedup.hpp"

namespace rstratix {

std::optional<DedupWindow::Hit> DedupWindow::check(const std::string& id, std::int64_t now) {
  std::lock_guard lk(mu_);
  expire_locked(now);
  auto it = map_.find(id);
  if (it == map_.end()) return std::nullopt;
  return it->second.hit;
}

void DedupWindow::record(const std::string& id, std::uint32_t p, std::uint64_t off, std::int64_t ts) {
  if (window_ms_ <= 0 || id.empty()) return;
  std::lock_guard lk(mu_);
  if (map_.try_emplace(id, E{ts, {p, off}}).second) order_.emplace_back(ts, id);
  while (max_entries_ && map_.size() > max_entries_ && !order_.empty()) {
    map_.erase(order_.front().second);
    order_.pop_front();
  }
}

void DedupWindow::expire_locked(std::int64_t now) {
  while (!order_.empty() && order_.front().first < now - window_ms_) {
    auto it = map_.find(order_.front().second);
    if (it != map_.end() && it->second.ts == order_.front().first) map_.erase(it);
    order_.pop_front();
  }
}

void DedupWindow::expire(std::int64_t now) {
  std::lock_guard lk(mu_);
  expire_locked(now);
}

void DedupWindow::configure(std::int64_t w, std::size_t m) {
  std::lock_guard lk(mu_);
  window_ms_ = w;
  max_entries_ = m;
}

std::size_t DedupWindow::size() const {
  std::lock_guard lk(mu_);
  return map_.size();
}

}  // namespace rstratix
