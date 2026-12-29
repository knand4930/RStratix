#pragma once
// Tenants: namespaces, quotas and fairness.
//
// A tenant owns the namespace "<tenant>." : every queue, stream, exchange, consumer
// group and subject whose name starts with it. A principal (token, user) that carries a
// tenant is confined to that namespace by the authorization checks themselves
// (auth::Principal), whatever its roles grant, and holds no control-plane capability.
//
// Quotas have a soft limit (warning, metric) and a hard limit (refused with
// limit_exceeded); 0 = unlimited. The publish and the delivery rate are token buckets per
// tenant shared by all its connections: a tenant above its rate waits, others do not.
#include <boost/json.hpp>
#include <atomic>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "rstratix/broker/errors.hpp"
#include "rstratix/broker/meter.hpp"

namespace rstratix {

struct Quota {
  std::uint64_t soft = 0, hard = 0;  // 0 = none
};

struct TenantQuotas {
  Quota connections, consumers, queues, streams, storage_bytes, message_bytes, inflight, memory_bytes;
  std::uint64_t publish_rate = 0, publish_burst = 0;    // messages/s per tenant (0 = unlimited)
  std::uint64_t delivery_rate = 0, delivery_burst = 0;  // messages/s leaving its queues and streams
  boost::json::object to_json() const;
  static Result<TenantQuotas> from_json(const boost::json::object& o);
};

struct TenantUsage {
  std::uint64_t connections = 0, consumers = 0, queues = 0, streams = 0, storage_bytes = 0, inflight = 0;
  std::uint64_t published = 0, throttled_us = 0, refused = 0, soft_exceeded = 0;
};

class TenantStore {
 public:
  // What becomes of a login whose tenant is not registered here.
  enum class Unknown : std::uint8_t { refuse, label, automatic };  // automatic: refuse once a tenant was registered
  explicit TenantStore(std::string file, Unknown unknown = Unknown::automatic);  // no file: in memory only

  Result<void> create(const std::string& name, TenantQuotas q, std::string description = {}, std::int64_t at_ms = 0);
  Result<void> update(const std::string& name, TenantQuotas q);
  Result<void> remove(const std::string& name);
  bool exists(const std::string& name) const;
  // All definitions, as in the file. replace() keeps the usage and meters of known tenants.
  boost::json::object definitions() const;
  void replace(const boost::json::object& all);
  // Every login asks this: true = the principal is confined to its tenant's namespace, false
  // = it has none. A tenant this node does not know is an error, not freedom: it may be
  // registered on another node only, or be deleted.
  Result<bool> confines(const std::string& tenant) const;
  std::vector<std::string> names() const;
  std::optional<TenantQuotas> quotas(const std::string& name) const;
  boost::json::object info(const std::string& name) const;  // definition + usage
  static bool valid_name(std::string_view n);
  // Tenant owning a resource or subject name ("acme.orders" -> "acme"), if it exists.
  std::string owner_of(std::string_view resource) const;

  // ---- enforcement
  // Checks `current + add` against a quota; logs/counts soft excess. Hard -> error.
  Result<void> check(const std::string& tenant, const char* what, std::uint64_t current, std::uint64_t add = 1);
  // Size, storage and (for a queue) memory limits of one publish request.
  Result<void> check_publish(const std::string& tenant, std::uint64_t bytes, std::uint64_t largest, bool to_queue);
  // Counts n published messages against the tenant's rate: microseconds the caller should
  // wait (0 = go).
  std::uint64_t publish_delay_us(const std::string& tenant, std::uint64_t n);
  // For callers that cannot wait: check_publish, and limit_exceeded while the tenant is
  // above its rate. Counts the messages when they are admitted.
  Result<void> admit_publish(const std::string& tenant, std::uint64_t n, std::uint64_t bytes, std::uint64_t largest, bool to_queue);
  // The meter of a tenant, or of the tenant owning a queue or stream; null without one.
  std::shared_ptr<TenantMeter> meter(const std::string& tenant) const;
  std::shared_ptr<TenantMeter> meter_of(std::string_view resource) const;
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
    std::shared_ptr<TenantMeter> m = std::make_shared<TenantMeter>();
    std::int64_t last_warn_ms = 0;
  };
  Result<void> save() const;
  void load();
  boost::json::object definitions_locked() const;
  Tenant* find_locked(const std::string& n);
  Result<void> check_locked(const std::string& name, Tenant& t, const char* what, std::uint64_t current, std::uint64_t add);
  static void apply_quotas(Tenant& t);
  std::string file_;
  const Unknown unknown_;
  bool loading_ = true;  // in the constructor
  bool used_ = false;  // a tenant was registered here once
  mutable std::mutex mu_;
  std::map<std::string, Tenant> t_;
  std::atomic<std::size_t> count_{0};  // no tenants: nothing to look up
};

}  // namespace rstratix
