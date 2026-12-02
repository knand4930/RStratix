#include "rstratix/broker/tenants.hpp"

#include <fcntl.h>
#include <unistd.h>

#include <filesystem>
#include <format>
#include <fstream>

#include "rstratix/common/clock.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/common/log.hpp"

namespace rstratix {

namespace json = boost::json;

namespace {
const char* kQuotaNames[] = {"connections", "consumers", "queues", "streams", "storage_bytes", "message_bytes", "inflight"};
Quota TenantQuotas::*kQuotaFields[] = {&TenantQuotas::connections, &TenantQuotas::consumers, &TenantQuotas::queues, &TenantQuotas::streams,
                                       &TenantQuotas::storage_bytes, &TenantQuotas::message_bytes, &TenantQuotas::inflight};
}  // namespace

json::object TenantQuotas::to_json() const {
  json::object o;
  for (std::size_t i = 0; i < std::size(kQuotaNames); ++i) {
    auto& q = this->*kQuotaFields[i];
    o[kQuotaNames[i]] = json::object{{"soft", q.soft}, {"hard", q.hard}};
  }
  o["publish_rate"] = publish_rate;
  o["publish_burst"] = publish_burst;
  return o;
}

Result<TenantQuotas> TenantQuotas::from_json(const json::object& o) {
  TenantQuotas q;
  for (std::size_t i = 0; i < std::size(kQuotaNames); ++i) {
    auto it = o.find(kQuotaNames[i]);
    if (it == o.end()) continue;
    auto& f = q.*kQuotaFields[i];
    if (it->value().is_number()) {
      f.hard = it->value().to_number<std::uint64_t>();  // a plain number is the hard limit
    } else if (it->value().is_object()) {
      f.soft = jsonu::num<std::uint64_t>(it->value().as_object(), "soft", 0);
      f.hard = jsonu::num<std::uint64_t>(it->value().as_object(), "hard", 0);
    } else {
      return err(Errc::invalid_argument, std::string("quota ") + kQuotaNames[i] + " must be a number or {soft, hard}");
    }
    if (f.soft && f.hard && f.soft > f.hard) return err(Errc::invalid_argument, std::string("quota ") + kQuotaNames[i] + ": soft above hard");
  }
  q.publish_rate = jsonu::num<std::uint64_t>(o, "publish_rate", 0);
  q.publish_burst = jsonu::num<std::uint64_t>(o, "publish_burst", 0);
  return q;
}

TenantStore::TenantStore(std::string file) : file_(std::move(file)) { load(); }

bool TenantStore::valid_name(std::string_view n) {
  if (n.empty() || n.size() > 64) return false;
  for (char c : n)
    if (!((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_')) return false;
  return true;
}

void TenantStore::load() {
  std::ifstream in(file_);
  if (!in) return;
  std::string body((std::istreambuf_iterator<char>(in)), {});
  boost::system::error_code ec;
  auto v = json::parse(body, ec);
  if (ec || !v.is_object()) return;
  for (auto& kv : v.as_object()) {
    if (!kv.value().is_object()) continue;
    auto& o = kv.value().as_object();
    Tenant t;
    t.description = jsonu::str(o, "description");
    t.created_ms = jsonu::num<std::int64_t>(o, "created_ms", 0);
    if (auto q = TenantQuotas::from_json(jsonu::obj(o, "quotas"))) t.q = *q;
    t_[std::string(kv.key())] = std::move(t);
  }
}

void TenantStore::save() const {
  json::object root;
  for (auto& [n, t] : t_) root[n] = json::object{{"description", t.description}, {"created_ms", t.created_ms}, {"quotas", t.q.to_json()}};
  auto body = json::serialize(root);
  std::filesystem::create_directories(std::filesystem::path(file_).parent_path());
  auto tmp = file_ + ".tmp";
  int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
  if (fd < 0) return;
  bool ok = ::write(fd, body.data(), body.size()) == static_cast<ssize_t>(body.size()) && ::fdatasync(fd) == 0;
  ::close(fd);
  if (ok) std::filesystem::rename(tmp, file_);
}

TenantStore::Tenant* TenantStore::find_locked(const std::string& n) {
  auto it = t_.find(n);
  return it == t_.end() ? nullptr : &it->second;
}

Result<void> TenantStore::create(const std::string& name, TenantQuotas q, std::string description) {
  if (!valid_name(name)) return err(Errc::invalid_argument, "tenant names use a-z, 0-9, '-' and '_' (1-64 characters)");
  std::lock_guard lk(mu_);
  if (t_.contains(name)) return err(Errc::already_exists, "tenant " + name + " exists");
  Tenant t;
  t.description = std::move(description);
  t.created_ms = now_ms();
  t.q = q;
  t_[name] = std::move(t);
  save();
  return {};
}

Result<void> TenantStore::update(const std::string& name, TenantQuotas q) {
  std::lock_guard lk(mu_);
  auto* t = find_locked(name);
  if (!t) return err(Errc::not_found, "unknown tenant " + name);
  t->q = q;
  save();
  return {};
}

Result<void> TenantStore::remove(const std::string& name) {
  std::lock_guard lk(mu_);
  if (!t_.erase(name)) return err(Errc::not_found, "unknown tenant " + name);
  save();
  return {};
}

bool TenantStore::exists(const std::string& name) const {
  std::lock_guard lk(mu_);
  return t_.contains(name);
}

std::vector<std::string> TenantStore::names() const {
  std::lock_guard lk(mu_);
  std::vector<std::string> v;
  for (auto& [n, _] : t_) v.push_back(n);
  return v;
}

std::optional<TenantQuotas> TenantStore::quotas(const std::string& name) const {
  std::lock_guard lk(mu_);
  auto it = t_.find(name);
  if (it == t_.end()) return std::nullopt;
  return it->second.q;
}

std::string TenantStore::owner_of(std::string_view resource) const {
  auto dot = resource.find('.');
  if (dot == std::string_view::npos || dot == 0) return {};
  std::string t(resource.substr(0, dot));
  std::lock_guard lk(mu_);
  return t_.contains(t) ? t : std::string();
}

json::object TenantStore::info(const std::string& name) const {
  std::lock_guard lk(mu_);
  auto it = t_.find(name);
  if (it == t_.end()) return {};
  auto& t = it->second;
  return json::object{{"name", name},
                      {"description", t.description},
                      {"created_ms", t.created_ms},
                      {"namespace", name + "."},
                      {"quotas", t.q.to_json()},
                      {"usage", json::object{{"connections", t.u.connections},
                                             {"consumers", t.u.consumers},
                                             {"queues", t.u.queues},
                                             {"streams", t.u.streams},
                                             {"storage_bytes", t.u.storage_bytes},
                                             {"inflight", t.u.inflight},
                                             {"published", t.u.published},
                                             {"throttled_ms", t.u.throttled_us / 1000},
                                             {"refused", t.u.refused},
                                             {"soft_exceeded", t.u.soft_exceeded}}}};
}

Result<void> TenantStore::check(const std::string& tenant, const char* what, std::uint64_t current, std::uint64_t add) {
  if (tenant.empty()) return {};
  std::lock_guard lk(mu_);
  auto* t = find_locked(tenant);
  if (!t) return {};
  const Quota* q = nullptr;
  for (std::size_t i = 0; i < std::size(kQuotaNames); ++i)
    if (std::string_view(kQuotaNames[i]) == what) q = &(t->q.*kQuotaFields[i]);
  if (!q) return {};
  auto next = current + add;
  if (q->hard && next > q->hard) {
    ++t->u.refused;
    return err(Errc::limit_exceeded, std::format("tenant {}: {} quota reached ({} of hard limit {})", tenant, what, current, q->hard));
  }
  if (q->soft && next > q->soft) {
    ++t->u.soft_exceeded;
    auto now = now_ms();
    if (now - t->last_warn_ms > 60'000) {
      t->last_warn_ms = now;
      log::emit(log::Level::warn, "quota", "tenant above its soft limit",
                {{"tenant", tenant}, {"quota", what}, {"value", std::to_string(next)}, {"soft", std::to_string(q->soft)}});
    }
  }
  return {};
}

std::uint64_t TenantStore::publish_delay_us(const std::string& tenant, std::uint64_t n) {
  if (tenant.empty()) return 0;
  std::lock_guard lk(mu_);
  auto* t = find_locked(tenant);
  if (!t) return 0;
  t->u.published += n;
  if (!t->q.publish_rate) return 0;
  auto rate = static_cast<double>(t->q.publish_rate);
  auto burst = static_cast<double>(t->q.publish_burst ? t->q.publish_burst : t->q.publish_rate);
  auto now = mono_us();
  if (!t->refill_us) t->tokens = burst, t->refill_us = now;
  t->tokens = std::min(burst, t->tokens + static_cast<double>(now - t->refill_us) * rate / 1e6);
  t->refill_us = now;
  t->tokens -= static_cast<double>(n);
  if (t->tokens >= 0) return 0;
  auto wait = static_cast<std::uint64_t>(-t->tokens * 1e6 / rate);
  t->u.throttled_us += wait;
  return wait;
}

Result<void> TenantStore::on_connect(const std::string& tenant) {
  if (tenant.empty()) return {};
  std::lock_guard lk(mu_);
  auto* t = find_locked(tenant);
  if (!t) return err(Errc::forbidden, "tenant " + tenant + " does not exist (deleted?)");
  if (t->q.connections.hard && t->u.connections + 1 > t->q.connections.hard) {
    ++t->u.refused;
    return err(Errc::limit_exceeded, std::format("tenant {}: connections quota reached (hard limit {})", tenant, t->q.connections.hard));
  }
  if (t->q.connections.soft && t->u.connections + 1 > t->q.connections.soft) ++t->u.soft_exceeded;
  ++t->u.connections;
  return {};
}

void TenantStore::on_disconnect(const std::string& tenant) {
  if (tenant.empty()) return;
  std::lock_guard lk(mu_);
  if (auto* t = find_locked(tenant); t && t->u.connections) --t->u.connections;
}

void TenantStore::set_usage(const std::string& tenant, std::uint64_t queues, std::uint64_t streams, std::uint64_t storage, std::uint64_t inflight,
                            std::uint64_t consumers) {
  std::lock_guard lk(mu_);
  auto* t = find_locked(tenant);
  if (!t) return;
  t->u.queues = queues;
  t->u.streams = streams;
  t->u.storage_bytes = storage;
  t->u.inflight = inflight;
  t->u.consumers = consumers;
  auto warn = [&](const Quota& q, std::uint64_t v, const char* what) {
    if (q.soft && v > q.soft) {
      ++t->u.soft_exceeded;
      auto now = now_ms();
      if (now - t->last_warn_ms > 60'000) {
        t->last_warn_ms = now;
        log::emit(log::Level::warn, "quota", "tenant above its soft limit",
                  {{"tenant", tenant}, {"quota", what}, {"value", std::to_string(v)}, {"soft", std::to_string(q.soft)}});
      }
    }
  };
  warn(t->q.storage_bytes, storage, "storage_bytes");
  warn(t->q.inflight, inflight, "inflight");
}

TenantUsage TenantStore::usage(const std::string& tenant) const {
  std::lock_guard lk(mu_);
  auto it = t_.find(tenant);
  return it == t_.end() ? TenantUsage{} : it->second.u;
}

}  // namespace rstratix
