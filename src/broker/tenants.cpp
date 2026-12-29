#include "rstratix/broker/tenants.hpp"

#include <fcntl.h>
#include <unistd.h>

#include <filesystem>
#include <format>
#include <fstream>

#include "rstratix/common/clock.hpp"
#include "rstratix/common/durable_file.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/common/log.hpp"

namespace rstratix {

namespace json = boost::json;

namespace {
const char* kQuotaNames[] = {"connections", "consumers", "queues", "streams", "storage_bytes", "message_bytes", "inflight", "memory_bytes"};
Quota TenantQuotas::*kQuotaFields[] = {&TenantQuotas::connections, &TenantQuotas::consumers, &TenantQuotas::queues, &TenantQuotas::streams,
                                       &TenantQuotas::storage_bytes, &TenantQuotas::message_bytes, &TenantQuotas::inflight,
                                       &TenantQuotas::memory_bytes};
}  // namespace

json::object TenantQuotas::to_json() const {
  json::object o;
  for (std::size_t i = 0; i < std::size(kQuotaNames); ++i) {
    auto& q = this->*kQuotaFields[i];
    o[kQuotaNames[i]] = json::object{{"soft", q.soft}, {"hard", q.hard}};
  }
  o["publish_rate"] = publish_rate;
  o["publish_burst"] = publish_burst;
  o["delivery_rate"] = delivery_rate;
  o["delivery_burst"] = delivery_burst;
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
  q.delivery_rate = jsonu::num<std::uint64_t>(o, "delivery_rate", 0);
  q.delivery_burst = jsonu::num<std::uint64_t>(o, "delivery_burst", 0);
  return q;
}

TenantStore::TenantStore(std::string file, Unknown unknown) : file_(std::move(file)), unknown_(unknown) {
  load();
  loading_ = false;
}

bool TenantStore::valid_name(std::string_view n) {
  if (n.empty() || n.size() > 64) return false;
  for (char c : n)
    if (!((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_')) return false;
  return true;
}

void TenantStore::load() {
  std::ifstream in(file_);
  if (!in) return;
  used_ = true;
  std::string body((std::istreambuf_iterator<char>(in)), {});
  boost::system::error_code ec;
  auto v = json::parse(body, ec);
  if (ec || !v.is_object()) return;
  replace(v.as_object());
}

void TenantStore::replace(const json::object& all) {
  std::lock_guard lk(mu_);
  std::map<std::string, Tenant> next;
  for (auto& kv : all) {
    if (!kv.value().is_object()) continue;
    auto& o = kv.value().as_object();
    std::string name(kv.key());
    Tenant t;
    if (auto it = t_.find(name); it != t_.end()) t = std::move(it->second), t_.erase(it);
    t.description = jsonu::str(o, "description");
    t.created_ms = jsonu::num<std::int64_t>(o, "created_ms", 0);
    if (auto q = TenantQuotas::from_json(jsonu::obj(o, "quotas"))) t.q = *q;
    apply_quotas(t);
    next[name] = std::move(t);
  }
  for (auto& [_, t] : t_) t.q = {}, apply_quotas(t);  // their queues may keep the meter until the next refresh
  bool changed = !loading_;
  t_ = std::move(next);
  count_ = t_.size();
  if (!t_.empty()) used_ = true;
  if (changed) (void)save();
}

json::object TenantStore::definitions() const {
  std::lock_guard lk(mu_);
  return definitions_locked();
}

json::object TenantStore::definitions_locked() const {
  json::object root;
  for (auto& [n, t] : t_) root[n] = json::object{{"description", t.description}, {"created_ms", t.created_ms}, {"quotas", t.q.to_json()}};
  return root;
}

Result<void> TenantStore::save() const {
  if (file_.empty()) return {};
  auto body = json::serialize(definitions_locked());
  std::filesystem::create_directories(std::filesystem::path(file_).parent_path());
  try {
    write_durable(file_, body);
  } catch (const std::exception& e) {
    log::error("{}", e.what());
    return err(Errc::internal, std::string("the change is active but was not saved and is lost at the next restart: ") + e.what());
  }
  return {};
}

void TenantStore::apply_quotas(Tenant& t) {
  t.m->publish.configure(t.q.publish_rate, t.q.publish_burst);
  t.m->delivery.configure(t.q.delivery_rate, t.q.delivery_burst);
  t.m->memory_hard = t.q.memory_bytes.hard;
}

TenantStore::Tenant* TenantStore::find_locked(const std::string& n) {
  auto it = t_.find(n);
  return it == t_.end() ? nullptr : &it->second;
}

Result<void> TenantStore::create(const std::string& name, TenantQuotas q, std::string description, std::int64_t at_ms) {
  if (!valid_name(name)) return err(Errc::invalid_argument, "tenant names use a-z, 0-9, '-' and '_' (1-64 characters)");
  std::lock_guard lk(mu_);
  if (t_.contains(name)) return err(Errc::already_exists, "tenant " + name + " exists");
  Tenant t;
  t.description = std::move(description);
  t.created_ms = at_ms ? at_ms : now_ms();
  t.q = q;
  apply_quotas(t);
  t_[name] = std::move(t);
  count_ = t_.size();
  used_ = true;
  return save();
}

Result<void> TenantStore::update(const std::string& name, TenantQuotas q) {
  std::lock_guard lk(mu_);
  auto* t = find_locked(name);
  if (!t) return err(Errc::not_found, "unknown tenant " + name);
  t->q = q;
  apply_quotas(*t);
  return save();
}

Result<void> TenantStore::remove(const std::string& name) {
  std::lock_guard lk(mu_);
  auto* t = find_locked(name);
  if (!t) return err(Errc::not_found, "unknown tenant " + name);
  t->q = {};
  apply_quotas(*t);  // its queues may keep the meter until the next refresh
  t_.erase(name);
  count_ = t_.size();
  return save();
}

bool TenantStore::exists(const std::string& name) const {
  std::lock_guard lk(mu_);
  return t_.contains(name);
}

Result<bool> TenantStore::confines(const std::string& tenant) const {
  if (tenant.empty()) return false;
  std::lock_guard lk(mu_);
  if (t_.contains(tenant)) return true;
  if (unknown_ == Unknown::label || (unknown_ == Unknown::automatic && !used_)) return false;
  return err(Errc::forbidden, "tenant " + tenant + " is not registered on this node (tenant.create; or unknown_tenant=label to accept it unconfined)");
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
                                             {"memory_bytes", t.m->memory()},
                                             {"delivered", t.m->delivered.load()},
                                             {"deliveries_held_back", t.m->held_back.load()},
                                             {"published", t.u.published},
                                             {"throttled_ms", t.u.throttled_us / 1000},
                                             {"refused", t.u.refused},
                                             {"soft_exceeded", t.u.soft_exceeded}}}};
}

Result<void> TenantStore::check(const std::string& tenant, const char* what, std::uint64_t current, std::uint64_t add) {
  if (tenant.empty()) return {};
  std::lock_guard lk(mu_);
  auto* t = find_locked(tenant);
  return t ? check_locked(tenant, *t, what, current, add) : Result<void>{};
}

Result<void> TenantStore::check_locked(const std::string& tenant, Tenant& ref, const char* what, std::uint64_t current, std::uint64_t add) {
  auto* t = &ref;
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

Result<void> TenantStore::check_publish(const std::string& tenant, std::uint64_t bytes, std::uint64_t largest, bool to_queue) {
  if (tenant.empty()) return {};
  std::lock_guard lk(mu_);
  auto* t = find_locked(tenant);
  if (!t) return {};
  auto r = check_locked(tenant, *t, "message_bytes", largest, 0);
  if (r) r = check_locked(tenant, *t, "storage_bytes", t->u.storage_bytes, bytes);
  if (r && to_queue) r = check_locked(tenant, *t, "memory_bytes", t->m->memory(), bytes);
  return r;
}

std::uint64_t TenantStore::publish_delay_us(const std::string& tenant, std::uint64_t n) {
  if (tenant.empty()) return 0;
  std::lock_guard lk(mu_);
  auto* t = find_locked(tenant);
  if (!t) return 0;
  t->u.published += n;
  auto wait = t->m->publish.charge(n);
  t->u.throttled_us += wait;
  return wait;
}

Result<void> TenantStore::admit_publish(const std::string& tenant, std::uint64_t n, std::uint64_t bytes, std::uint64_t largest, bool to_queue) {
  if (tenant.empty()) return {};
  if (auto r = check_publish(tenant, bytes, largest, to_queue); !r) return r;
  std::lock_guard lk(mu_);
  auto* t = find_locked(tenant);
  if (!t) return {};
  if (auto debt = t->m->publish.debt_us(); debt || !t->m->publish.available()) {
    ++t->u.refused;
    return err(Errc::limit_exceeded, std::format("tenant {}: above its publish rate of {} messages/s; retry in {} ms", tenant, t->q.publish_rate, debt / 1000 + 1));
  }
  t->u.published += n;
  t->m->publish.charge(n);
  return {};
}

std::shared_ptr<TenantMeter> TenantStore::meter(const std::string& tenant) const {
  if (!count_.load(std::memory_order_relaxed)) return nullptr;
  std::lock_guard lk(mu_);
  auto it = t_.find(tenant);
  return it == t_.end() ? nullptr : it->second.m;
}

std::shared_ptr<TenantMeter> TenantStore::meter_of(std::string_view resource) const {
  if (!count_.load(std::memory_order_relaxed)) return nullptr;
  auto dot = resource.find('.');
  return dot == std::string_view::npos ? nullptr : meter(std::string(resource.substr(0, dot)));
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
  warn(t->q.memory_bytes, t->m->memory(), "memory_bytes");
}

TenantUsage TenantStore::usage(const std::string& tenant) const {
  std::lock_guard lk(mu_);
  auto it = t_.find(tenant);
  return it == t_.end() ? TenantUsage{} : it->second.u;
}

}  // namespace rstratix
