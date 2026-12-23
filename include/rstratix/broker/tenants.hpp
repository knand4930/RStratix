#pragma once
// Tenants: namespaces, quotas and fairness.
//
// A tenant owns the namespace "<tenant>." : every queue, stream, exchange, consumer
// group and subject whose name starts with it. A principal (token, user) that carries a
// tenant is confined to that namespace by the authorization checks themselves
// (auth::Principal), whatever its roles grant, and holds no control-plane capability.
//
// Quotas have a soft limit (warning, metric) and a hard limit (refused with
// limit_exceeded); 0 = unlimited. Publish rate is a token bucket per tenant shared by all
// its connections: a tenant above its rate waits, other tenants do not.
#include <boost/json.hpp>
#include <atomic>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "rstratix/broker/errors.hpp"

namespace rstratix {

struct Quota {
  std::uint64_t soft = 0, hard = 0;  // 0 = none
};

struct TenantQuotas {
  Quota connections, consumers, queues, streams, storage_bytes, message_bytes, inflight;
  std::uint64_t publish_rate = 0, publish_burst = 0;  // messages/s per tenant (0 = unlimited)
  boost::json::object to_json() const;
  static Result<TenantQuotas> from_json(const boost::json::object& o);
};

struct TenantUsage {
  std::uint64_t connections = 0, consumers = 0, queues = 0, streams = 0, storage_bytes = 0, inflight = 0;
  std::uint64_t published = 0, throttled_us = 0, refused = 0, soft_exceeded = 0;
};

class TenantStore {
 public:
  explicit TenantStore(std::string file);

  Result<void> create(const std::string& name, TenantQuotas q, std::string description = {});
  Result<void> update(const std::string& name, TenantQuotas q);
  Result<void> remove(const std::string& name);
  bool exists(const std::string& name) const;
  std::vector<std::string> names() const;
  std::optional<TenantQuotas> quotas(const std::string& name) const;
  boost::json::object info(const std::string& name) const;  // definition + usage
  static bool valid_name(std::string_view n);
  // Tenant owning a resource or subject name ("acme.orders" -> "acme"), if it exists.
  std::string owner_of(std::string_view resource) const;

  // ---- enforcement
  // Checks `current + add` against a quota; logs/counts soft excess. Hard -> error.
  Result<void> check(const std::string& tenant, const char* what, std::uint64_t current, std::uint64_t add = 1);
  // Per-tenant publish token bucket: microseconds the caller should wait (0 = go).
  std::uint64_t publish_delay_us(const std::string& tenant, std::uint64_t n);
  Result<void> on_connect(const std::string& tenant);  // counts; refuses over the hard limit
  void on_disconnect(const std::string& tenant);
  // Periodic usage from the broker (queues, streams, storage, in-flight, consumers).
  void set_usage(const std::string& tenant, std::uint64_t queues, std::uint64_t streams, std::uint64_t storage, std::uint64_t inflight,
                 std::uint64_t consumers);
  TenantUsage usage(const std::string& tenant) const;

 private:
  struct Tenant {
    std::string description;
    std::int64_t created_ms = 0;
    TenantQuotas q;
    TenantUsage u;
    double tokens = 0;
    std::int64_t refill_us = 0;
    std::int64_t last_warn_ms = 0;
  };
  Result<void> save() const;
  void load();
  Tenant* find_locked(const std::string& n);
  std::string file_;
  mutable std::mutex mu_;
  std::map<std::string, Tenant> t_;
};

}  // namespace rstratix
