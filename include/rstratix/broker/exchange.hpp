#pragma once
#include <boost/json.hpp>
#include <shared_mutex>
#include <string>
#include <vector>

#include "rstratix/broker/errors.hpp"
#include "rstratix/common/message.hpp"

namespace rstratix {

// RabbitMQ-style exchanges, plus consistent-hash (rabbitmq_consistent_hash_exchange).
// "subject" behaves like topic but with NATS wildcards ('*', '>') — both syntaxes work
// with every pattern-based type.
enum class ExchangeType { direct, topic, fanout, headers, consistent_hash };
enum class DestKind { queue, stream, exchange };

struct Binding {
  DestKind kind = DestKind::queue;
  std::string destination;
  std::string key;          // routing key / pattern / weight (consistent_hash)
  Headers args;             // headers exchange match arguments
  bool match_all = true;    // x-match=all|any
  bool operator==(const Binding& o) const {
    return kind == o.kind && destination == o.destination && key == o.key && args == o.args && match_all == o.match_all;
  }
  boost::json::object to_json() const;
  static Result<Binding> from_json(const boost::json::object& o);
};

struct ExchangeConfig {
  std::string name;
  ExchangeType type = ExchangeType::direct;
  bool durable = true;
  bool auto_delete = false;           // delete when the last binding is removed
  bool internal = false;              // only reachable through exchange-to-exchange bindings
  std::string alternate_exchange;     // receives unroutable messages
  bool shared = false;                // the same on every node, kept by the cluster's metadata group
  boost::json::object to_json() const;
  static Result<ExchangeConfig> from_json(const boost::json::object& o);
};

const char* to_string(ExchangeType t);
const char* to_string(DestKind k);

class Exchange {
 public:
  explicit Exchange(ExchangeConfig cfg) : cfg_(std::move(cfg)) {}
  const ExchangeConfig& config() const { return cfg_; }
  Result<void> bind(const Binding& b);
  bool unbind(const Binding& b);
  std::size_t remove_destination(DestKind k, const std::string& name);
  void route(std::string_view routing_key, const Headers& headers, std::vector<Binding>& out) const;
  std::vector<Binding> bindings() const;
  bool empty() const;

 private:
  ExchangeConfig cfg_;
  mutable std::shared_mutex mu_;
  std::vector<Binding> bindings_;
};

}  // namespace rstratix
