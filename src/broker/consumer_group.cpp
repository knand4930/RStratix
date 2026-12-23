#include "rstratix/broker/consumer_group.hpp"

#include <algorithm>
#include <format>
#include <set>

#include "rstratix/common/clock.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/common/log.hpp"

namespace rstratix {

namespace json = boost::json;

GroupCoordinator::GroupCoordinator(PartitionCountFn p, storage::MetaStore* meta)
    : partitions_(std::move(p)), meta_(meta) {
  register_builtin_strategies();
}

void GroupCoordinator::rebalance_locked(const std::string& name, Group& g) {
  ++g.generation;
  std::set<std::string> streams;
  for (auto& m : g.members) streams.insert(m.streams.begin(), m.streams.end());
  std::vector<TopicPartition> all;
  for (auto& s : streams)
    if (auto n = partitions_(s))
      for (std::uint32_t p = 0; p < *n; ++p) all.push_back({s, p});
  std::sort(all.begin(), all.end());
  std::vector<GroupMemberInfo> infos;
  for (auto& m : g.members) infos.push_back({m.id, m.assignment});
  auto assignor = Assignors::instance().create(g.assignor);
  if (!assignor) assignor = Assignors::instance().create("range");
  auto result = assignor->assign(infos, all);
  for (auto& m : g.members) {
    m.assignment.clear();
    // only keep partitions of streams this member subscribed to
    for (auto& tp : result[m.id])
      if (std::find(m.streams.begin(), m.streams.end(), tp.stream) != m.streams.end()) m.assignment.push_back(tp);
  }
  log::debug("group {}: generation {} with {} members over {} partitions", name, g.generation, g.members.size(), all.size());
}

GroupState GroupCoordinator::state_locked(const std::string& name, const Group& g, Member& m) {
  std::vector<TopicPartition> visible;
  for (auto& tp : m.assignment) {
    bool held_elsewhere = false;
    for (auto& o : g.members)
      if (o.id != m.id && std::find(o.owned.begin(), o.owned.end(), tp) != o.owned.end()) held_elsewhere = true;
    if (!held_elsewhere) visible.push_back(tp);
  }
  m.owned = visible;  // anything not in the new target is released by this call
  GroupState s;
  s.group = name;
  s.member_id = m.id;
  s.generation = g.generation;
  s.assignment = std::move(visible);
  for (auto& o : g.members) s.members.push_back(o.id);
  return s;
}

Result<GroupState> GroupCoordinator::join(const GroupJoin& req) {
  if (req.group.empty()) return err(Errc::invalid_argument, "group is required");
  if (req.streams.empty()) return err(Errc::invalid_argument, "at least one stream is required");
  for (auto& s : req.streams)
    if (!partitions_(s)) return err(Errc::not_found, "unknown stream: " + s);
  if (!Assignors::instance().contains(req.assignor)) return err(Errc::invalid_argument, "unknown assignor: " + req.assignor);
  std::lock_guard lk(mu_);
  auto& g = groups_[req.group];
  if (g.members.empty()) {
    g.assignor = req.assignor;
    g.exclusive = req.exclusive;
  }
  auto now = now_ms();
  auto it = std::find_if(g.members.begin(), g.members.end(), [&](auto& m) { return m.id == req.member_id; });
  if (it != g.members.end() && !req.member_id.empty()) {
    it->last_seen = now;
    it->owner = req.owner;
    if (it->streams != req.streams) {
      it->streams = req.streams;
      rebalance_locked(req.group, g);
    }
    return state_locked(req.group, g, *it);
  }
  if (g.exclusive && !g.members.empty())
    return err(Errc::conflict, "group " + req.group + " is exclusive and already has a consumer");
  Member m;
  m.id = req.member_id.empty() ? std::format("{}-{}", req.client_id.empty() ? "member" : req.client_id, next_member_++)
                               : req.member_id;
  m.client_id = req.client_id;
  m.streams = req.streams;
  m.session_timeout_ms = req.session_timeout_ms;
  m.last_seen = now;
  m.owner = req.owner;
  g.members.push_back(std::move(m));
  rebalance_locked(req.group, g);
  return state_locked(req.group, g, g.members.back());
}

Result<GroupState> GroupCoordinator::heartbeat(const std::string& group, const std::string& member_id) {
  std::lock_guard lk(mu_);
  auto g = groups_.find(group);
  if (g == groups_.end()) return err(Errc::not_found, "unknown group");
  for (auto& m : g->second.members)
    if (m.id == member_id) {
      m.last_seen = now_ms();
      return state_locked(group, g->second, m);
    }
  return err(Errc::not_found, "unknown member (session expired?) - rejoin");
}

Result<void> GroupCoordinator::leave(const std::string& group, const std::string& member_id) {
  std::lock_guard lk(mu_);
  auto g = groups_.find(group);
  if (g == groups_.end()) return err(Errc::not_found, "unknown group");
  auto n = std::erase_if(g->second.members, [&](auto& m) { return m.id == member_id; });
  if (!n) return err(Errc::not_found, "unknown member");
  rebalance_locked(group, g->second);
  return {};
}

void GroupCoordinator::remove_owner(std::uint64_t owner) {
  std::lock_guard lk(mu_);
  for (auto& [name, g] : groups_)
    if (std::erase_if(g.members, [&](auto& m) { return m.owner == owner; })) rebalance_locked(name, g);
}

void GroupCoordinator::expire(std::int64_t now) {
  std::lock_guard lk(mu_);
  for (auto& [name, g] : groups_) {
    auto n = std::erase_if(g.members, [&](auto& m) { return m.session_timeout_ms > 0 && now - m.last_seen > m.session_timeout_ms; });
    if (n) {
      log::info("group {}: {} member(s) session-expired, rebalancing", name, n);
      rebalance_locked(name, g);
    }
  }
}

Result<void> GroupCoordinator::check_commit_locked(Group& g, const TopicPartition& tp, std::uint64_t generation,
                                                   const std::string& member_id) {
  if (!member_id.empty()) {  // member commit: fenced by current ownership
    auto m = std::find_if(g.members.begin(), g.members.end(), [&](auto& x) { return x.id == member_id; });
    if (m == g.members.end()) return err(Errc::conflict, "unknown member (session expired?) - rejoin");
    if (std::find(m->owned.begin(), m->owned.end(), tp) == m->owned.end())
      return err(Errc::conflict, "partition is not owned by this member - rejoin");
    m->last_seen = now_ms();  // who commits is alive, even if a slow handler delays its heartbeats
  } else if (generation && generation != g.generation) {
    return err(Errc::conflict, std::format("stale generation {} (current {})", generation, g.generation));
  }
  return {};
}

Result<void> GroupCoordinator::check_commit(const std::string& group, const std::string& stream, std::uint32_t partition,
                                            std::uint64_t generation, const std::string& member_id) {
  std::lock_guard lk(mu_);
  auto it = groups_.find(group);
  Group none;
  return check_commit_locked(it == groups_.end() ? none : it->second, {stream, partition}, generation, member_id);
}

void GroupCoordinator::store_offset(const std::string& group, const std::string& stream, std::uint32_t partition, std::uint64_t offset) {
  std::lock_guard lk(mu_);
  groups_[group].offsets[{stream, partition}] = offset;
}

std::vector<GroupCoordinator::StoredOffset> GroupCoordinator::offsets_of(const std::string& stream) const {
  std::lock_guard lk(mu_);
  std::vector<StoredOffset> out;
  for (auto& [name, g] : groups_)
    for (auto& [tp, off] : g.offsets)
      if (tp.stream == stream) out.push_back({name, tp.partition, off});
  return out;
}

void GroupCoordinator::replace_offsets(const std::string& stream, const std::vector<StoredOffset>& all) {
  std::lock_guard lk(mu_);
  for (auto& [_, g] : groups_) std::erase_if(g.offsets, [&](auto& kv) { return kv.first.stream == stream; });
  for (auto& o : all) groups_[o.group].offsets[{stream, o.partition}] = o.offset;
  std::erase_if(groups_, [](auto& kv) { return kv.second.members.empty() && kv.second.offsets.empty(); });
}

void GroupCoordinator::drop_offsets(const std::string& group, const std::string& stream) {
  std::lock_guard lk(mu_);
  auto it = groups_.find(group);
  if (it == groups_.end()) return;
  std::erase_if(it->second.offsets, [&](auto& kv) { return kv.first.stream == stream; });
  if (it->second.members.empty() && it->second.offsets.empty()) groups_.erase(it);
}

void GroupCoordinator::drop_members(const std::string& stream) {
  std::lock_guard lk(mu_);
  for (auto& [name, g] : groups_)
    if (std::erase_if(g.members, [&](auto& m) { return std::find(m.streams.begin(), m.streams.end(), stream) != m.streams.end(); }))
      rebalance_locked(name, g);
}

std::vector<std::string> GroupCoordinator::streams_of(const std::string& group) const {
  std::lock_guard lk(mu_);
  std::set<std::string> s;
  if (auto it = groups_.find(group); it != groups_.end()) {
    for (auto& m : it->second.members) s.insert(m.streams.begin(), m.streams.end());
    for (auto& [tp, _] : it->second.offsets) s.insert(tp.stream);
  }
  return {s.begin(), s.end()};
}

bool GroupCoordinator::has_members(const std::string& group) const {
  std::lock_guard lk(mu_);
  auto it = groups_.find(group);
  return it != groups_.end() && !it->second.members.empty();
}

Result<void> GroupCoordinator::commit(const std::string& group, const std::string& stream, std::uint32_t partition,
                                      std::uint64_t offset, std::uint64_t generation, const std::string& member_id) {
  {
    std::lock_guard lk(mu_);
    auto& g = groups_[group];
    if (auto r = check_commit_locked(g, {stream, partition}, generation, member_id); !r) return r;
    g.offsets[{stream, partition}] = offset;
  }
  if (meta_) {
    json::object o{{"g", group}, {"s", stream}, {"p", partition}, {"o", offset}};
    try {
      meta_->append("offset", std::move(o));
    } catch (const std::exception& e) {
      return err(Errc::internal, std::string("persisting offset: ") + e.what());
    }
  }
  return {};
}

std::optional<std::uint64_t> GroupCoordinator::committed(const std::string& group, const std::string& stream,
                                                         std::uint32_t partition) const {
  std::lock_guard lk(mu_);
  auto g = groups_.find(group);
  if (g == groups_.end()) return std::nullopt;
  auto it = g->second.offsets.find({stream, partition});
  if (it == g->second.offsets.end()) return std::nullopt;
  return it->second;
}

std::optional<std::uint64_t> GroupCoordinator::min_committed(const std::string& stream, std::uint32_t partition) const {
  std::lock_guard lk(mu_);
  std::optional<std::uint64_t> out;
  for (auto& [_, g] : groups_) {
    auto it = g.offsets.find({stream, partition});
    bool interested = it != g.offsets.end();
    for (auto& m : g.members)
      if (std::find(m.streams.begin(), m.streams.end(), stream) != m.streams.end()) interested = true;
    if (!interested) continue;
    auto off = it == g.offsets.end() ? 0 : it->second;
    out = out ? std::min(*out, off) : off;
  }
  return out;
}

Result<void> GroupCoordinator::delete_group(const std::string& group) {
  {
    std::lock_guard lk(mu_);
    auto g = groups_.find(group);
    if (g == groups_.end()) return err(Errc::not_found, "unknown group");
    if (!g->second.members.empty()) return err(Errc::conflict, "group has active members");
    groups_.erase(g);
  }
  if (meta_) meta_->append("group.delete", json::object{{"g", group}});
  return {};
}

void GroupCoordinator::on_stream_changed(const std::string& stream) {
  std::lock_guard lk(mu_);
  for (auto& [name, g] : groups_) {
    bool affected = false;
    for (auto& m : g.members)
      if (std::find(m.streams.begin(), m.streams.end(), stream) != m.streams.end()) affected = true;
    if (!partitions_(stream)) std::erase_if(g.offsets, [&](auto& kv) { return kv.first.stream == stream; });
    if (affected) rebalance_locked(name, g);
  }
}

json::object GroupCoordinator::describe(const std::string& group) const {
  std::lock_guard lk(mu_);
  json::object o;
  auto it = groups_.find(group);
  if (it == groups_.end()) return o;
  auto& g = it->second;
  o["group"] = group;
  o["generation"] = g.generation;
  o["assignor"] = g.assignor;
  o["exclusive"] = g.exclusive;
  json::array members;
  for (auto& m : g.members) {
    json::object mo;
    mo["member_id"] = m.id;
    mo["client_id"] = m.client_id;
    mo["streams"] = jsonu::to_array(m.streams);
    json::array a;
    for (auto& tp : m.assignment) a.push_back(json::object{{"stream", tp.stream}, {"partition", tp.partition}});
    mo["assignment"] = std::move(a);
    members.push_back(std::move(mo));
  }
  o["members"] = std::move(members);
  json::array offs;
  for (auto& [tp, off] : g.offsets)
    offs.push_back(json::object{{"stream", tp.stream}, {"partition", tp.partition}, {"offset", off}});
  o["offsets"] = std::move(offs);
  return o;
}

json::array GroupCoordinator::list() const {
  std::lock_guard lk(mu_);
  json::array a;
  for (auto& [name, g] : groups_)
    a.push_back(json::object{{"group", name}, {"members", g.members.size()}, {"generation", g.generation}});
  return a;
}

void GroupCoordinator::apply(const std::string& kind, const json::object& v) {
  std::lock_guard lk(mu_);
  if (kind == "offset") {
    auto& g = groups_[jsonu::str(v, "g")];
    g.offsets[{jsonu::str(v, "s"), jsonu::num<std::uint32_t>(v, "p")}] = jsonu::num<std::uint64_t>(v, "o");
  } else if (kind == "group.delete") {
    groups_.erase(jsonu::str(v, "g"));
  }
}

std::vector<storage::MetaStore::Entry> GroupCoordinator::snapshot() const {
  std::lock_guard lk(mu_);
  std::vector<storage::MetaStore::Entry> out;
  for (auto& [name, g] : groups_)
    for (auto& [tp, off] : g.offsets)
      out.emplace_back("offset", json::object{{"g", name}, {"s", tp.stream}, {"p", tp.partition}, {"o", off}});
  return out;
}

}  // namespace rstratix
