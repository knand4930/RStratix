#include "rstratix/broker/exchange.hpp"

#include <algorithm>
#include <charconv>
#include <cmath>
#include <map>
#include <mutex>

#include "rstratix/broker/strategies.hpp"
#include "rstratix/broker/subject.hpp"
#include "rstratix/common/json_util.hpp"

namespace rstratix {

namespace json = boost::json;

const char* to_string(ExchangeType t) {
  switch (t) {
    case ExchangeType::direct: return "direct";
    case ExchangeType::topic: return "topic";
    case ExchangeType::fanout: return "fanout";
    case ExchangeType::headers: return "headers";
    case ExchangeType::consistent_hash: return "consistent_hash";
  }
  return "?";
}
const char* to_string(DestKind k) {
  switch (k) {
    case DestKind::queue: return "queue";
    case DestKind::stream: return "stream";
    case DestKind::exchange: return "exchange";
  }
  return "?";
}

json::object Binding::to_json() const {
  json::object o;
  o["kind"] = to_string(kind);
  o["destination"] = destination;
  o["key"] = key;
  json::object a;
  for (auto& [k, v] : args) a[k] = v;
  o["args"] = std::move(a);
  o["match"] = match_all ? "all" : "any";
  return o;
}

Result<Binding> Binding::from_json(const json::object& o) {
  Binding b;
  auto k = jsonu::str(o, "kind", "queue");
  if (k == "queue") b.kind = DestKind::queue;
  else if (k == "stream") b.kind = DestKind::stream;
  else if (k == "exchange") b.kind = DestKind::exchange;
  else return err(Errc::invalid_argument, "binding kind must be queue|stream|exchange");
  b.destination = jsonu::str(o, "destination");
  if (b.destination.empty()) return err(Errc::invalid_argument, "binding destination is required");
  b.key = jsonu::str(o, "key");
  for (auto& [ak, av] : jsonu::obj(o, "args"))
    if (av.is_string()) b.args.emplace_back(std::string(ak), std::string(av.as_string()));
  std::sort(b.args.begin(), b.args.end());
  auto m = jsonu::str(o, "match", "all");
  if (m != "all" && m != "any") return err(Errc::invalid_argument, "match must be all|any");
  b.match_all = m == "all";
  return b;
}

json::object ExchangeConfig::to_json() const {
  json::object o;
  o["name"] = name;
  o["type"] = to_string(type);
  o["durable"] = durable;
  o["auto_delete"] = auto_delete;
  o["internal"] = internal;
  o["alternate_exchange"] = alternate_exchange;
  if (shared) o["shared"] = true;
  return o;
}

Result<ExchangeConfig> ExchangeConfig::from_json(const json::object& o) {
  ExchangeConfig c;
  c.name = jsonu::str(o, "name");
  if (c.name.empty()) return err(Errc::invalid_argument, "exchange name is required");
  auto t = jsonu::str(o, "type", "direct");
  if (t == "direct") c.type = ExchangeType::direct;
  else if (t == "topic") c.type = ExchangeType::topic;
  else if (t == "fanout") c.type = ExchangeType::fanout;
  else if (t == "headers") c.type = ExchangeType::headers;
  else if (t == "consistent_hash") c.type = ExchangeType::consistent_hash;
  else return err(Errc::invalid_argument, "unknown exchange type: " + t);
  c.durable = jsonu::boolean(o, "durable", true);
  c.auto_delete = jsonu::boolean(o, "auto_delete", false);
  c.internal = jsonu::boolean(o, "internal", false);
  c.alternate_exchange = jsonu::str(o, "alternate_exchange");
  c.shared = jsonu::boolean(o, "shared", false);
  if (c.shared && (c.auto_delete || !c.durable)) return err(Errc::invalid_argument, "a shared exchange is durable and is not deleted automatically");
  return c;
}

Result<void> Exchange::bind(const Binding& b) {
  if (cfg_.type == ExchangeType::topic && !valid_filter(b.key))
    return err(Errc::invalid_argument, "invalid topic binding pattern: " + b.key);
  if (cfg_.type == ExchangeType::consistent_hash) {
    unsigned w = 0;
    auto [p, ec] = std::from_chars(b.key.data(), b.key.data() + b.key.size(), w);
    if (ec != std::errc{} || w == 0) return err(Errc::invalid_argument, "consistent_hash binding key must be a positive weight");
  }
  std::unique_lock lk(mu_);
  if (std::find(bindings_.begin(), bindings_.end(), b) == bindings_.end()) bindings_.push_back(b);
  return {};
}

bool Exchange::unbind(const Binding& b) {
  std::unique_lock lk(mu_);
  auto n = std::erase(bindings_, b);
  return n > 0;
}

std::size_t Exchange::remove_destination(DestKind k, const std::string& name) {
  std::unique_lock lk(mu_);
  return std::erase_if(bindings_, [&](auto& b) { return b.kind == k && b.destination == name; });
}

void Exchange::route(std::string_view rk, const Headers& headers, std::vector<Binding>& out) const {
  std::shared_lock lk(mu_);
  switch (cfg_.type) {
    case ExchangeType::fanout:
      out.insert(out.end(), bindings_.begin(), bindings_.end());
      break;
    case ExchangeType::direct:
      for (auto& b : bindings_)
        if (b.key == rk) out.push_back(b);
      break;
    case ExchangeType::topic:
      for (auto& b : bindings_)
        if (subject_matches(b.key, rk)) out.push_back(b);
      break;
    case ExchangeType::headers:
      for (auto& b : bindings_) {
        std::size_t hits = 0;
        for (auto& [k, v] : b.args) {
          bool found = false;
          for (auto& [hk, hv] : headers)
            if (hk == k && (v.empty() || hv == v)) {  // empty value = presence match
              found = true;
              break;
            }
          hits += found;
        }
        bool ok = b.match_all ? hits == b.args.size() : (b.args.empty() || hits > 0);
        if (ok) out.push_back(b);
      }
      break;
    case ExchangeType::consistent_hash: {
      if (bindings_.empty()) break;
      // Weighted rendezvous hashing: stable under membership changes.
      const Binding* best = nullptr;
      double best_score = -1;
      for (auto& b : bindings_) {
        unsigned w = 1;
        std::from_chars(b.key.data(), b.key.data() + b.key.size(), w);
        std::string token(rk);
        token += '\x1f';
        token += b.destination;
        double h = (murmur2(token) + 1.0) / 4294967297.0;
        double score = -static_cast<double>(w) / std::log(h);
        if (score > best_score) best_score = score, best = &b;
      }
      out.push_back(*best);
      break;
    }
  }
}

std::vector<Binding> Exchange::bindings() const {
  std::shared_lock lk(mu_);
  return bindings_;
}

bool Exchange::empty() const {
  std::shared_lock lk(mu_);
  return bindings_.empty();
}

}  // namespace rstratix
