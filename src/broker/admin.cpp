#include "rstratix/broker/admin.hpp"

#include <set>
#include <string_view>

#include "rstratix/common/json_util.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/storage/partition_store.hpp"

namespace rstratix {

namespace json = boost::json;

namespace {

Result<json::value> ok() { return json::value(json::object{{"ok", true}}); }

template <class T>
Result<json::value> wrap(Result<T> r) {
  if (!r) return std::unexpected(r.error());
  if constexpr (std::is_void_v<T>) return ok();
  else return json::value(json::object{{"ok", true}, {"result", *r}});
}

Result<void> require(bool allowed, const auth::Principal& who, std::string_view action, std::string_view target) {
  if (who.tenant.empty()) log::audit(who.name, action, target, allowed);
  else log::audit(who.name, action, target, allowed, {{"tenant", who.tenant}});
  if (!allowed) return err(Errc::forbidden, std::format("{} is not permitted to {} {}", who.name, action, target));
  return {};
}

// A queue's info with its shards' counters added up (unsharded: the queue's own info).
json::object queue_info_all(const std::vector<std::shared_ptr<Queue>>& all) {
  auto info = all.front()->info();
  if (all.size() == 1) return info;
  for (std::size_t k = 1; k < all.size(); ++k) {
    auto o = all[k]->info();
    for (auto key : {"ready", "delayed", "unacked", "bytes", "published", "delivered", "acked", "redelivered", "dead_lettered", "expired",
                     "dropped", "duplicates", "in_memory", "on_disk_backlog", "cancelled"})
      if (o.contains(key) && info.contains(key)) info[key] = info.at(key).to_number<std::uint64_t>() + o.at(key).to_number<std::uint64_t>();
  }
  info["shards"] = all.size();
  return info;
}

}  // namespace

bool Broker::changes_definitions(const std::string& op, const json::object& req) {
  return op == "tenant.create" || op == "tenant.update" || op == "tenant.delete" || op == "schema.register" || op == "schema.delete" ||
         (op == "schema.config" && (req.contains("compatibility") || req.contains("max_versions")));
}

static Result<json::value> change(TenantStore& ts, SchemaRegistry& reg, const json::object& req, std::int64_t at);
Result<json::value> Broker::change_definitions(TenantStore& ts, SchemaRegistry& reg, const json::object& req, std::int64_t at) {
  try {
    return change(ts, reg, req, at);
  } catch (const std::exception& e) {  // a value of the wrong kind
    return err(Errc::invalid_argument, std::string("invalid request: ") + e.what());
  }
}

static Result<json::value> change(TenantStore& ts, SchemaRegistry& reg, const json::object& req, std::int64_t at) {
  auto op = jsonu::str(req, "op");
  if (op.starts_with("tenant.")) {
    auto name = jsonu::str(req, "name");
    if (op == "tenant.delete") return wrap(ts.remove(name));
    auto q = TenantQuotas::from_json(jsonu::obj(req, "quotas"));
    if (!q) return std::unexpected(q.error());
    return wrap(op == "tenant.create" ? ts.create(name, *q, jsonu::str(req, "description"), at) : ts.update(name, *q));
  }
  auto subject = jsonu::str(req, "subject");
  if (op == "schema.register") {
    auto it = req.find("schema");
    auto text = it == req.end() ? std::string() : it->value().is_string() ? std::string(it->value().as_string()) : json::serialize(it->value());
    auto sv = reg.register_schema(subject, text, jsonu::str(req, "type", "JSON"), at);
    if (!sv) return std::unexpected(sv.error());
    return json::value(sv->to_json(false));
  }
  if (op == "schema.delete") {
    std::optional<std::uint32_t> version;
    if (auto it = req.find("version"); it != req.end() && !(it->value().is_string() && it->value().as_string() == "latest"))
      version = it->value().to_number<std::uint32_t>();
    auto n = reg.remove(subject, version, jsonu::boolean(req, "permanent", false));
    if (!n) return std::unexpected(n.error());
    return json::value(json::object{{"ok", true}, {"deleted", *n}});
  }
  if (req.contains("compatibility")) {
    auto c = compatibility_from(jsonu::str(req, "compatibility"));
    if (!c) return err(Errc::invalid_argument, "compatibility must be NONE, BACKWARD, BACKWARD_TRANSITIVE, FORWARD, FORWARD_TRANSITIVE, FULL or FULL_TRANSITIVE");
    (void)reg.set_compatibility(subject, *c);
  }
  if (req.contains("max_versions")) (void)reg.set_max_versions(subject, jsonu::num<std::uint32_t>(req, "max_versions", 0));
  return json::value(json::object{{"subject", subject}, {"compatibility", to_string(reg.compatibility(subject))}});
}

Result<json::value> admin_call(Broker& b, const auth::Principal& who, const json::object& req) {
  auto op = jsonu::str(req, "op");
  auto name = jsonu::str(req, "name");
  auto cfg = jsonu::obj(req, "config");
  if (cfg.empty() == false && name.empty()) name = jsonu::str(cfg, "name");

  if (!b.cluster_ready()) {  // reading is allowed
    static const std::set<std::string_view> changes{"create", "promote", "update", "delete", "purge", "declare", "register", "share", "bind", "unbind", "transfer", "add", "remove"};
    if (changes.contains(std::string_view(op).substr(op.rfind('.') + 1)) || Broker::changes_definitions(op, req)) return std::unexpected(Broker::cluster_not_ready());
  }
  for (auto& ext : b.admin_extensions())
    if (auto r = ext(&who, req)) return std::move(*r);
  if (op == "queue.create" && jsonu::num<std::uint32_t>(cfg, "replicas", 1) > 1)
    return err(Errc::invalid_argument, "replicated queues need replication enabled on this node (replication_id, replication_peers)");

  if (op == "stream.create" && jsonu::num<std::uint32_t>(cfg, "replicas", 1) > 1)
    return err(Errc::invalid_argument, "replicated streams need replication enabled on this node (replication_id, replication_peers)");

  // ----- read-only, any authenticated principal
  if (op == "ping") return json::value(json::object{{"ok", true}, {"node_id", b.node_id()}, {"region", b.config().region}});
  if (op == "whoami")
    return json::value(json::object{{"name", who.name}, {"roles", jsonu::to_array(who.roles)},
                                    {"tenant", who.tenant}, {"permissions", who.perms.to_json()}});
  if (op == "strategies.list") {
    return json::value(json::object{
        {"partitioners", jsonu::to_array(Partitioners::instance().names())},
        {"assignors", jsonu::to_array(Assignors::instance().names())},
        {"backoff", jsonu::to_array(Backoffs::instance().names())},
        {"dispatch", jsonu::to_array(Dispatchers::instance().names())},
        {"processors", jsonu::to_array(Processors::instance().names())},
        {"storage", jsonu::to_array(storage::StorageBackends::instance().names())},
        {"auth_providers", jsonu::to_array(auth::AuthProviders::instance().names())}});
  }

  // ----- tenants (administrators only; tenant principals are never administrators)
  if (op.starts_with("tenant.")) {
    auto& ts = b.tenants();
    auto tname = jsonu::str(req, "name");
    if (op == "tenant.list") {
      if (!who.is_admin() && !who.has(auth::cap::messaging_read)) return err(Errc::forbidden, "not permitted");
      json::array a;
      for (auto& n : ts.names()) a.push_back(ts.info(n));
      return json::value(std::move(a));
    }
    if (op == "tenant.info") {
      // a tenant principal may read its own tenant
      if (!who.is_admin() && !who.has(auth::cap::messaging_read) && who.tenant != tname) return err(Errc::forbidden, "not permitted");
      if (!ts.exists(tname)) return err(Errc::not_found, "unknown tenant " + tname);
      return json::value(ts.info(tname));
    }
    if (auto r = require(who.is_admin(), who, op, tname); !r) return std::unexpected(r.error());
    if (op == "tenant.create" || op == "tenant.update") {
      if (auto r = Broker::change_definitions(ts, b.schemas(), req, now_ms()); !r) return r;
      log::audit(who.name, op, tname, true, {{"tenant", tname}});
      return json::value(ts.info(tname));
    }
    if (op == "tenant.delete") {
      if (!ts.exists(tname)) return err(Errc::not_found, "unknown tenant " + tname);
      std::size_t purged = 0;
      if (jsonu::boolean(req, "purge", false)) purged = b.purge_tenant(tname);
      if (auto r = Broker::change_definitions(ts, b.schemas(), req, now_ms()); !r) return r;
      log::audit(who.name, op, tname, true, {{"tenant", tname}, {"purged", std::to_string(purged)}});
      return json::value(json::object{{"ok", true}, {"purged_resources", purged}});
    }
    return err(Errc::invalid_argument, "unknown tenant op " + op);
  }

  // ----- schema registry (administration needs manage permission on the subject name)
  if (op.starts_with("schema.")) {
    auto& reg = b.schemas();
    auto subject = jsonu::str(req, "subject");
    auto text_of = [&]() -> std::string {
      auto it = req.find("schema");
      if (it == req.end()) return {};
      return it->value().is_string() ? std::string(it->value().as_string()) : json::serialize(it->value());
    };
    auto version_of = [&]() -> std::optional<std::uint32_t> {
      auto it = req.find("version");
      if (it == req.end() || (it->value().is_string() && it->value().as_string() == "latest")) return std::nullopt;
      return it->value().to_number<std::uint32_t>();
    };
    if (op == "schema.register") {
      if (auto r = require(who.can_manage(subject), who, op, subject); !r) return std::unexpected(r.error());
      return Broker::change_definitions(b.tenants(), reg, req, now_ms());
    }
    if (op == "schema.check") {
      auto bad = reg.check(subject, text_of());
      if (!bad) return std::unexpected(bad.error());
      return json::value(json::object{{"compatible", bad->empty()}, {"compatibility", to_string(reg.compatibility(subject))},
                                      {"messages", jsonu::to_array(*bad)}});
    }
    if (op == "schema.get") {
      Result<SchemaVersion> sv = req.contains("id") ? reg.by_id(jsonu::num<std::uint64_t>(req, "id", 0)) : reg.get(subject, version_of());
      if (!sv) return std::unexpected(sv.error());
      return json::value(sv->to_json(true));
    }
    if (op == "schema.versions") {
      json::array a;
      for (auto& v : reg.versions(subject, jsonu::boolean(req, "include_deleted", false))) a.push_back(v.to_json(false));
      return json::value(std::move(a));
    }
    if (op == "schema.subjects") return json::value(jsonu::to_array(reg.subjects()));
    if (op == "schema.delete") {
      if (auto r = require(who.can_manage(subject), who, op, subject); !r) return std::unexpected(r.error());
      return Broker::change_definitions(b.tenants(), reg, req, now_ms());
    }
    if (op == "schema.config") {  // get, or set compatibility / max_versions
      if (req.contains("compatibility") || req.contains("max_versions")) {
        if (auto r = require(who.can_manage(subject.empty() ? "*" : subject), who, op, subject); !r) return std::unexpected(r.error());
        return Broker::change_definitions(b.tenants(), reg, req, now_ms());
      }
      return json::value(json::object{{"subject", subject}, {"compatibility", to_string(reg.compatibility(subject))}});
    }
    if (op == "schema.validate") {  // producer-side check without publishing
      std::optional<std::uint64_t> id;
      if (req.contains("id")) id = jsonu::num<std::uint64_t>(req, "id", 0);
      auto payload = req.contains("payload") ? (req.at("payload").is_string() ? std::string(req.at("payload").as_string()) : json::serialize(req.at("payload"))) : std::string();
      auto r = reg.validate(subject, payload, id);
      if (!r) return json::value(json::object{{"valid", false}, {"error", r.error().message}});
      return json::value(json::object{{"valid", true}, {"id", *r}});
    }
    return err(Errc::invalid_argument, "unknown schema op " + op);
  }

  // ----- streams
  if (op == "stream.create" || op == "stream.update") {
    if (auto r = require(who.can_manage(name), who, op, name); !r) return std::unexpected(r.error());
    if (op == "stream.create" && !b.stream(name))
      if (auto t = b.tenants().owner_of(name); !t.empty())
        if (auto q = b.tenants().check(t, "streams", static_cast<std::uint64_t>(std::ranges::count_if(b.streams(), [&](auto& x) { return x->config().name.starts_with(t + "."); }))); !q)
          return std::unexpected(q.error());
    auto c = StreamConfig::from_json(cfg);
    if (!c) return std::unexpected(c.error());
    return wrap(op == "stream.create" ? b.create_stream(*c) : b.update_stream(*c));
  }
  if (op == "stream.delete" || op == "stream.purge" || op == "stream.compact") {
    if (auto r = require(who.can_manage(name), who, op, name); !r) return std::unexpected(r.error());
    if (op == "stream.delete") return wrap(b.delete_stream(name));
    if (op == "stream.purge") return wrap(b.purge_stream(name));
    auto s = b.stream(name);
    if (!s) return err(Errc::not_found, "unknown stream " + name);
    return json::value(json::object{{"ok", true}, {"removed", s->compact()}});
  }
  if (op == "stream.info") {
    if (!who.can_consume(name) && !who.can_manage(name) && !who.has(auth::cap::messaging_read)) return err(Errc::forbidden, "not permitted");
    auto s = b.stream(name);
    if (!s) return err(Errc::not_found, "unknown stream " + name);
    return json::value(s->info());
  }
  // What does the stream already hold? A producer that was away asks before it re-sends.
  if (op == "stream.producers" || op == "stream.lookup") {
    if (!who.can_publish(name) && !who.can_consume(name) && !who.can_manage(name) && !who.has(auth::cap::messaging_read))
      return err(Errc::forbidden, "not permitted");
    auto s = b.stream(name);
    if (!s) return err(Errc::not_found, "unknown stream " + name);
    json::array a;
    if (op == "stream.producers") {
      if (!s->config().producer_sequences)
        return err(Errc::invalid_argument, "stream " + name + " does not track producers (set producer_sequences)");
      for (auto& p : s->producers(jsonu::str(req, "producer")))
        a.push_back(json::object{{"producer", p.producer}, {"partition", p.partition}, {"sequence", p.sequence}, {"offset", p.offset},
                                 {"timestamp_ms", p.ts}});
      return json::value(json::object{{"producers", std::move(a)}});
    }
    for (auto& id : jsonu::strs(req, "ids"))
      if (auto h = s->lookup(id)) a.push_back(json::object{{"id", id}, {"partition", h->partition}, {"offset", h->offset}});
    return json::value(json::object{{"window_ms", s->config().dedup_window_ms}, {"stored", std::move(a)}});
  }
  if (op == "stream.list") {
    json::array a;
    for (auto& s : b.streams()) {
      auto n = s->config().name;
      if (who.can_consume(n) || who.can_manage(n) || who.has(auth::cap::messaging_read)) a.push_back(s->info());
    }
    return json::value(std::move(a));
  }

  // ----- queues
  if (op == "queue.create" || op == "queue.update") {
    if (auto r = require(who.can_manage(name), who, op, name); !r) return std::unexpected(r.error());
    if (op == "queue.create" && !b.queue(name))
      if (auto t = b.tenants().owner_of(name); !t.empty())
        if (auto q = b.tenants().check(t, "queues", static_cast<std::uint64_t>(std::ranges::count_if(b.queues(), [&](auto& x) { return x->config().name.starts_with(t + ".") && x->config().shard_of.empty(); }))); !q)
          return std::unexpected(q.error());
    auto c = QueueConfig::from_json(cfg);
    if (!c) return std::unexpected(c.error());
    return wrap(op == "queue.create" ? b.create_queue(*c) : b.update_queue(*c));
  }
  if (op == "queue.delete") {
    if (auto r = require(who.can_manage(name), who, op, name); !r) return std::unexpected(r.error());
    return wrap(b.delete_queue(name));
  }
  if (op == "queue.purge") {
    if (auto r = require(who.can_manage(name), who, op, name); !r) return std::unexpected(r.error());
    auto n = b.purge_queue(name);
    if (!n) return std::unexpected(n.error());
    return json::value(json::object{{"ok", true}, {"purged", *n}});
  }
  if (op == "queue.info") {
    if (!who.can_consume(name) && !who.can_manage(name) && !who.has(auth::cap::messaging_read)) return err(Errc::forbidden, "not permitted");
    auto all = b.shards(name);
    if (all.empty()) return err(Errc::not_found, "unknown queue " + name);
    return json::value(queue_info_all(all));
  }
  if (op == "queue.list") {
    json::array a;
    for (auto& q : b.queues()) {
      auto c = q->config();
      if (!c.shard_of.empty()) continue;  // shards appear through their queue
      auto n = c.name;
      if (who.can_consume(n) || who.can_manage(n) || who.has(auth::cap::messaging_read))
        a.push_back(c.shards > 1 ? queue_info_all(b.shards(n)) : q->info());
    }
    return json::value(std::move(a));
  }

  // ----- exchanges & bindings
  if (op == "exchange.declare") {
    if (auto r = require(who.can_manage(name), who, op, name); !r) return std::unexpected(r.error());
    auto c = ExchangeConfig::from_json(cfg);
    if (!c) return std::unexpected(c.error());
    return wrap(b.declare_exchange(*c));
  }
  if (op == "exchange.delete") {
    if (auto r = require(who.can_manage(name), who, op, name); !r) return std::unexpected(r.error());
    return wrap(b.delete_exchange(name));
  }
  if (op == "exchange.list") {
    json::array a;
    for (auto& e : b.exchanges()) {
      auto c = e->config().to_json();
      json::array bs;
      for (auto& bi : e->bindings()) bs.push_back(bi.to_json());
      c["bindings"] = std::move(bs);
      a.push_back(std::move(c));
    }
    return json::value(std::move(a));
  }
  if (op == "bind" || op == "unbind") {
    auto ex = jsonu::str(req, "exchange");
    auto bnd = Binding::from_json(jsonu::obj(req, "binding"));
    if (!bnd) return std::unexpected(bnd.error());
    if (auto r = require(who.can_manage(ex) && who.can_manage(bnd->destination), who, op, ex); !r)
      return std::unexpected(r.error());
    return wrap(op == "bind" ? b.bind(ex, *bnd) : b.unbind(ex, *bnd));
  }

  // ----- pipelines
  if (op == "pipeline.create") {
    auto c = PipelineConfig::from_json(cfg);
    if (!c) return std::unexpected(c.error());
    bool allowed = who.can_manage(c->name) && who.can_consume(c->source_stream);
    if (auto r = require(allowed, who, op, c->name); !r) return std::unexpected(r.error());
    return wrap(b.create_pipeline(*c));
  }
  if (op == "pipeline.delete") {
    if (auto r = require(who.can_manage(name), who, op, name); !r) return std::unexpected(r.error());
    return wrap(b.delete_pipeline(name));
  }
  if (op == "pipeline.list") return json::value(b.pipelines());

  // ----- consumer groups
  auto group = jsonu::str(req, "group");
  if (op == "group.list") return json::value(b.groups().list());
  if (op == "group.describe") {
    if (!who.can_consume(group) && !who.can_manage(group) && !who.has(auth::cap::messaging_read)) return err(Errc::forbidden, "not permitted");
    return json::value(b.groups().describe(group));
  }
  if (op == "group.delete") {
    if (auto r = require(who.can_manage(group), who, op, group); !r) return std::unexpected(r.error());
    return wrap(b.groups().delete_group(group));
  }
  if (op == "group.reset_offset") {
    if (auto r = require(who.can_manage(group), who, op, group); !r) return std::unexpected(r.error());
    auto stream = jsonu::str(req, "stream");
    auto s = b.stream(stream);
    if (!s) return err(Errc::not_found, "unknown stream " + stream);
    auto part = jsonu::num<std::uint32_t>(req, "partition");
    std::uint64_t off;
    auto to = jsonu::str(req, "to");
    if (to == "earliest") off = s->start_offset(part);
    else if (to == "latest") off = s->end_offset(part);
    else if (req.contains("timestamp_ms")) {
      auto o = s->offset_for_timestamp(part, jsonu::num<std::int64_t>(req, "timestamp_ms"));
      if (!o) return std::unexpected(o.error());
      off = *o;
    } else off = jsonu::num<std::uint64_t>(req, "offset");
    return wrap(b.groups().commit(group, stream, part, off));
  }

  // ----- node administration (admin only)
  if (op == "overview" || op == "config.get" || op == "config.set" || op == "verify" || op == "metadata.compact") {
    if (auto r = require(who.is_admin(), who, op, "node"); !r) return std::unexpected(r.error());
    if (op == "overview") return json::value(b.overview());
    if (op == "verify") return json::value(b.verify());
    if (op == "metadata.compact") {
      b.compact_metadata();
      return ok();
    }
    if (op == "config.get") {
      json::object values;
      for (auto& [k, v] : b.config().dump()) values[k] = v;
      json::array keys;
      for (auto& k : Config::keys())
        keys.push_back(json::object{{"name", k.name}, {"dynamic", k.dynamic}, {"description", k.description}});
      return json::value(json::object{{"values", std::move(values)}, {"keys", std::move(keys)}});
    }
    return wrap(b.set_config(jsonu::str(req, "key"), jsonu::str(req, "value")));
  }
  return err(Errc::invalid_argument, "unknown admin op: " + op);
}

}  // namespace rstratix
