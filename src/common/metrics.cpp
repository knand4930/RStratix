#include "rstratix/common/metrics.hpp"

#include <bit>
#include <format>

namespace rstratix::metrics {

void Histogram::observe_us(std::uint64_t us) noexcept {
  std::size_t i = us == 0 ? 0 : std::min<std::size_t>(std::bit_width(us - 1), kBuckets);
  b_[i].fetch_add(1, std::memory_order_relaxed);
  count_.fetch_add(1, std::memory_order_relaxed);
  sum_.fetch_add(us, std::memory_order_relaxed);
}

std::uint64_t Histogram::quantile_us(double q) const noexcept {
  auto total = count();
  if (total == 0) return 0;
  auto target = static_cast<std::uint64_t>(q * static_cast<double>(total));
  std::uint64_t acc = 0;
  for (std::size_t i = 0; i <= kBuckets; ++i) {
    acc += bucket(i);
    if (acc > target || acc == total) return bound_us(i);
  }
  return bound_us(kBuckets);
}

Histogram::Snapshot Histogram::snapshot() const noexcept {
  Snapshot s;
  for (std::size_t i = 0; i <= kBuckets; ++i) s.buckets[i] = b_[i].load(std::memory_order_relaxed);
  s.count = count();
  s.sum_us = sum_us();
  return s;
}

Histogram::Snapshot Histogram::Snapshot::delta(const Snapshot& prev) const {
  Snapshot d;
  for (std::size_t i = 0; i <= kBuckets; ++i) d.buckets[i] = buckets[i] >= prev.buckets[i] ? buckets[i] - prev.buckets[i] : 0;
  d.count = count >= prev.count ? count - prev.count : 0;
  d.sum_us = sum_us >= prev.sum_us ? sum_us - prev.sum_us : 0;
  return d;
}

std::uint64_t Histogram::Snapshot::quantile_us(double q) const {
  if (!count) return 0;
  auto target = static_cast<std::uint64_t>(q * static_cast<double>(count));
  std::uint64_t acc = 0;
  for (std::size_t i = 0; i <= kBuckets; ++i) {
    acc += buckets[i];
    if (acc > target || acc == count) return bound_us(i);
  }
  return bound_us(kBuckets);
}

Registry& Registry::global() {
  static Registry r;
  return r;
}

namespace {
std::string wrap(const std::string& labels) { return labels.empty() ? "" : "{" + labels + "}"; }
}  // namespace

Counter& Registry::counter(const std::string& name, const std::string& labels, const std::string& help) {
  std::lock_guard lk(mu_);
  auto& f = families_[name];
  f.type = "counter";
  if (!help.empty()) f.help = help;
  auto& p = f.counters[labels];
  if (!p) p = std::make_unique<Counter>();
  return *p;
}

Gauge& Registry::gauge(const std::string& name, const std::string& labels, const std::string& help) {
  std::lock_guard lk(mu_);
  auto& f = families_[name];
  f.type = "gauge";
  if (!help.empty()) f.help = help;
  auto& p = f.gauges[labels];
  if (!p) p = std::make_unique<Gauge>();
  return *p;
}

Histogram& Registry::histogram(const std::string& name, const std::string& labels, const std::string& help) {
  std::lock_guard lk(mu_);
  auto& f = families_[name];
  f.type = "histogram";
  if (!help.empty()) f.help = help;
  auto& p = f.histograms[labels];
  if (!p) p = std::make_unique<Histogram>();
  return *p;
}

std::uint64_t Registry::add_collector(std::function<void(std::string&)> fn) {
  std::lock_guard lk(mu_);
  auto id = next_collector_++;
  collectors_.emplace(id, std::move(fn));
  return id;
}

void Registry::remove_collector(std::uint64_t id) {
  std::lock_guard lk(mu_);
  collectors_.erase(id);
}

std::string Registry::render_prometheus() const {
  std::string out;
  std::lock_guard lk(mu_);
  for (auto& [name, f] : families_) {
    if (!f.help.empty()) out += std::format("# HELP {} {}\n", name, f.help);
    out += std::format("# TYPE {} {}\n", name, f.type);
    for (auto& [l, c] : f.counters) out += std::format("{}{} {}\n", name, wrap(l), c->value());
    for (auto& [l, g] : f.gauges) out += std::format("{}{} {}\n", name, wrap(l), g->value());
    for (auto& [l, h] : f.histograms) {
      std::uint64_t acc = 0;
      std::string sep = l.empty() ? "" : l + ",";
      for (std::size_t i = 0; i < Histogram::kBuckets; ++i) {
        acc += h->bucket(i);
        out += std::format("{}_bucket{{{}le=\"{:.6f}\"}} {}\n", name, sep,
                           static_cast<double>(Histogram::bound_us(i)) / 1e6, acc);
      }
      out += std::format("{}_bucket{{{}le=\"+Inf\"}} {}\n", name, sep, h->count());
      out += std::format("{}_sum{} {:.6f}\n", name, wrap(l), static_cast<double>(h->sum_us()) / 1e6);
      out += std::format("{}_count{} {}\n", name, wrap(l), h->count());
    }
  }
  for (auto& [_, c] : collectors_) c(out);
  return out;
}

}  // namespace rstratix::metrics
