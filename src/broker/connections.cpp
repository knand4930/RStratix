#include "rstratix/broker/connections.hpp"

#include "rstratix/common/clock.hpp"
#include "rstratix/common/metrics.hpp"

namespace rstratix {

namespace json = boost::json;

namespace {
auto& m_rejected = metrics::Registry::global().counter("rstratix_connections_rejected_total", "", "Connections refused (limits, auth)");
json::object to_json(const ConnectionStats& c, std::int64_t idle_after_ms) {
  auto now = now_ms();
  std::string state = c.closed_at ? "closed" : (now - c.last_activity > idle_after_ms ? "idle" : "active");
  return json::object{{"id", c.id},
                      {"channel", c.channel},
                      {"remote", c.remote},
                      {"principal", c.principal},
                      {"client_id", c.client_id},
                      {"token_id", c.token_id},
                      {"tenant", c.tenant},
                      {"connected_at", c.connected_at},
                      {"last_activity", c.last_activity.load()},
                      {"closed_at", c.closed_at.load()},
                      {"close_reason", c.close_reason},
                      {"state", state},
                      {"bytes_in", c.bytes_in.load()},
                      {"bytes_out", c.bytes_out.load()},
                      {"frames_in", c.frames_in.load()},
                      {"frames_out", c.frames_out.load()},
                      {"subscriptions", c.subscriptions.load()},
                      {"consumers", c.consumers.load()}};
}
}  // namespace

std::shared_ptr<ConnectionStats> ConnectionRegistry::open(std::uint64_t id, std::string channel, std::string remote) {
  auto c = std::make_shared<ConnectionStats>();
  c->id = id;
  c->channel = std::move(channel);
  c->remote = std::move(remote);
  c->connected_at = now_ms();
  c->last_activity = c->connected_at;
  std::lock_guard lk(mu_);
  if (open_.emplace(id, c).second) active_.fetch_add(1, std::memory_order_relaxed);
  ++opened_;
  return c;
}

void ConnectionRegistry::identify(const std::shared_ptr<ConnectionStats>& c, std::string principal, std::string client_id,
                                  std::string token_id, std::string tenant) {
  std::lock_guard lk(mu_);
  c->principal = std::move(principal);
  c->client_id = std::move(client_id);
  c->token_id = std::move(token_id);
  c->tenant = std::move(tenant);
}

void ConnectionRegistry::close(std::uint64_t id, std::string reason) {
  std::lock_guard lk(mu_);
  auto it = open_.find(id);
  if (it == open_.end()) return;
  it->second->closed_at = now_ms();
  it->second->close_reason = std::move(reason);
  closed_.push_back(it->second);
  open_.erase(it);
  active_.fetch_sub(1, std::memory_order_relaxed);
  auto now = now_ms();
  while (closed_.size() > 1000 || (!closed_.empty() && now - closed_.front()->closed_at > 600'000)) closed_.pop_front();
}

void ConnectionRegistry::reject(const std::string& reason) {
  m_rejected.inc();
  std::lock_guard lk(mu_);
  ++rejected_;
  ++reject_reasons_[reason];
}

std::map<std::string, std::uint64_t> ConnectionRegistry::reject_reasons() const {
  std::lock_guard lk(mu_);
  return reject_reasons_;
}

std::shared_ptr<ConnectionStats> ConnectionRegistry::get(std::uint64_t id) const {
  std::lock_guard lk(mu_);
  if (auto it = open_.find(id); it != open_.end()) return it->second;
  for (auto& c : closed_)
    if (c->id == id) return c;
  return nullptr;
}

json::array ConnectionRegistry::list(bool include_closed, std::int64_t idle_after_ms, std::size_t limit) const {
  std::lock_guard lk(mu_);
  json::array a;
  for (auto& [_, c] : open_) {
    if (limit && a.size() >= limit) return a;
    a.push_back(to_json(*c, idle_after_ms));
  }
  if (include_closed)
    for (auto& c : closed_) {
      if (limit && a.size() >= limit) return a;
      a.push_back(to_json(*c, idle_after_ms));
    }
  return a;
}

ConnectionRegistry::Counts ConnectionRegistry::counts(std::int64_t idle_after_ms) const {
  std::lock_guard lk(mu_);
  Counts n;
  auto now = now_ms();
  for (auto& [_, c] : open_) {
    (now - c->last_activity > idle_after_ms ? n.idle : n.active)++;
    n.by_tenant[c->tenant.empty() ? "-" : c->tenant]++;
  }
  n.closed_recent = closed_.size();
  n.rejected_total = rejected_;
  n.opened_total = opened_;
  return n;
}

}  // namespace rstratix
