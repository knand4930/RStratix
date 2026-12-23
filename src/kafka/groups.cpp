#include "rstratix/kafka/groups.hpp"

#include <algorithm>
#include <format>
#include <random>

#include "rstratix/common/clock.hpp"
#include "rstratix/kafka/protocol.hpp"

namespace rstratix::kafka {

namespace {
std::string new_member_id(const std::string& client) {
  static thread_local std::mt19937_64 g{std::random_device{}()};
  return std::format("{}-{:016x}{:016x}", client.substr(0, 200), g(), g());
}
const char* state_name(int s) {
  static constexpr const char* n[] = {"Empty", "PreparingRebalance", "CompletingRebalance", "Stable"};
  return n[s];
}
std::int64_t mono_ms() { return mono_us() / 1000; }
}  // namespace

void Groups::answer(Member& m, std::int16_t error, Done& done) {
  if (m.join) done.push_back([cb = std::move(m.join), error, id = m.id] {
      JoinResult r;
      r.error = error;
      r.member_id = id;
      cb(std::move(r));
    });
  if (m.sync) done.push_back([cb = std::move(m.sync), error] { cb({error, {}}); });
  m.join = nullptr;
  m.sync = nullptr;
}

void Groups::start_round(Group& g, std::int64_t now) {
  std::int32_t longest = 0;
  for (auto& [_, m] : g.members) longest = std::max(longest, m.rebalance_ms);
  g.earliest = g.state == State::empty ? now + lim_.initial_delay_ms : 0;
  g.state = State::joining;
  g.deadline = now + longest;
}

void Groups::try_finish_round(Group& g, std::int64_t now, Done& done) {
  if (g.state != State::joining || now < g.earliest) return;
  bool all = std::ranges::all_of(g.members, [](auto& kv) { return static_cast<bool>(kv.second.join); });
  if (!all && now < g.deadline) return;
  std::erase_if(g.members, [](auto& kv) { return !kv.second.join; });  // did not come back in time
  ++g.generation;
  if (g.members.empty()) {
    g.state = State::empty;
    g.leader.clear();
    g.protocol.clear();
    return;
  }
  // Every member votes for its first protocol that all of them support.
  std::map<std::string, int> votes;
  auto common = [&](const std::string& p) {
    return std::ranges::all_of(g.members, [&](auto& kv) { return std::ranges::any_of(kv.second.protocols, [&](auto& x) { return x.first == p; }); });
  };
  for (auto& [_, m] : g.members)
    for (auto& [p, meta] : m.protocols)
      if (common(p)) {
        ++votes[p];
        break;
      }
  g.protocol = votes.empty() ? "" : std::ranges::max_element(votes, {}, [](auto& kv) { return kv.second; })->first;
  if (!g.members.contains(g.leader)) g.leader = g.members.begin()->first;
  g.state = State::syncing;
  g.deadline = now;
  JoinResult base;
  base.generation = g.generation;
  base.protocol = g.protocol;
  base.leader = g.leader;
  for (auto& [id, m] : g.members) {
    g.deadline = std::max(g.deadline, now + m.rebalance_ms);
    m.assignment.clear();
    m.last_seen = now;
    auto r = base;
    r.member_id = id;
    if (id == g.leader)
      for (auto& [mid, x] : g.members)
        for (auto& [p, meta] : x.protocols)
          if (p == g.protocol) r.members.emplace_back(mid, meta);
    done.push_back([cb = std::move(m.join), r = std::move(r)] { cb(r); });
    m.join = nullptr;
  }
}

void Groups::remove(Group& g, const std::string& id, std::int64_t now, Done& done) {
  auto it = g.members.find(id);
  if (it == g.members.end()) return;
  answer(it->second, ec::unknown_member, done);
  g.members.erase(it);
  if (g.state != State::joining) {
    for (auto& [_, m] : g.members)  // a round that was waiting for the assignment starts over
      if (m.sync) answer(m, ec::rebalance_in_progress, done);
    g.state = State::stable;  // members are left: no initial delay
    start_round(g, now);
  }
  try_finish_round(g, now, done);
}

void Groups::join(JoinRequest r, JoinCb cb) {
  Done done;
  auto fail = [&](std::int16_t e, std::string id = {}) {
    JoinResult x;
    x.error = e;
    x.member_id = id.empty() ? r.member_id : std::move(id);
    cb(std::move(x));
  };
  if (r.group.empty()) return fail(ec::invalid_group_id);
  if (r.session_timeout_ms < lim_.min_session_ms || r.session_timeout_ms > lim_.max_session_ms) return fail(ec::invalid_session_timeout);
  if (r.protocols.empty() || r.protocol_type.empty()) return fail(ec::inconsistent_protocol);
  r.rebalance_timeout_ms = std::clamp(r.rebalance_timeout_ms, 1, 3'600'000);
  std::int16_t error = 0;
  std::string id;
  {
    std::lock_guard lk(mu_);
    auto now = mono_ms();
    auto it = groups_.find(r.group);
    if (it == groups_.end()) {
      if (!r.member_id.empty()) error = ec::unknown_member;  // from before a restart or a move
      else it = groups_.try_emplace(r.group).first;
    }
    if (!error) {
      auto& g = it->second;
      bool known = g.members.contains(r.member_id), promised = g.promised.contains(r.member_id);
      if (!g.members.empty() && g.type != r.protocol_type) error = ec::inconsistent_protocol;
      if (!error && !g.members.empty() && !std::ranges::any_of(r.protocols, [&](auto& p) {
            return std::ranges::all_of(g.members, [&](auto& kv) {
              return kv.first == r.member_id || std::ranges::any_of(kv.second.protocols, [&](auto& x) { return x.first == p.first; });
            });
          }))
        error = ec::inconsistent_protocol;
      if (!error && !r.member_id.empty() && !known && !promised) error = ec::unknown_member;
      if (!error && !known && g.members.size() + g.promised.size() >= lim_.max_members) error = ec::policy_violation;
      if (!error && r.member_id.empty()) {
        id = new_member_id(r.client_id);
        if (r.needs_known_id) {
          g.promised[id] = now + r.session_timeout_ms;
          error = ec::member_id_required;
        } else {
          r.member_id = id;
        }
      }
      if (!error) {
        g.promised.erase(r.member_id);
        g.type = r.protocol_type;
        auto& m = g.members[r.member_id];
        bool same = known && m.protocols == r.protocols;
        answer(m, ec::rebalance_in_progress, done);  // an earlier request of this member still waiting
        m.id = r.member_id;
        m.client_id = r.client_id;
        m.host = r.host;
        m.session_ms = r.session_timeout_ms;
        m.rebalance_ms = r.rebalance_timeout_ms;
        m.last_seen = now;
        m.protocols = std::move(r.protocols);
        // A follower repeating itself just gets the current round again (a lost answer).
        // The leader joining again asks for a new assignment.
        if (same && ((g.state == State::stable && r.member_id != g.leader) || g.state == State::syncing)) {
          JoinResult x;
          x.generation = g.generation;
          x.protocol = g.protocol;
          x.leader = g.leader;
          x.member_id = r.member_id;
          if (r.member_id == g.leader)
            for (auto& [mid, o] : g.members)
              for (auto& [p, meta] : o.protocols)
                if (p == g.protocol) x.members.emplace_back(mid, meta);
          done.push_back([cb = std::move(cb), x = std::move(x)] { cb(x); });
        } else {
          m.join = std::move(cb);
          if (g.state != State::joining) {
            for (auto& [_, o] : g.members)
              if (o.sync) answer(o, ec::rebalance_in_progress, done);
            start_round(g, now);
          } else {
            g.deadline = std::max(g.deadline, now + m.rebalance_ms);
          }
          try_finish_round(g, now, done);
        }
      }
    }
  }
  if (error) return fail(error, id);
  for (auto& f : done) f();
}

void Groups::sync(const std::string& group, std::int32_t generation, const std::string& member, std::map<std::string, std::string> as, SyncCb cb) {
  Done done;
  std::int16_t error = 0;
  std::string assignment;
  bool now_answer = true;
  {
    std::lock_guard lk(mu_);
    auto it = groups_.find(group);
    if (it == groups_.end() || !it->second.members.contains(member)) error = ec::unknown_member;
    else if (auto& g = it->second; g.generation != generation) error = ec::illegal_generation;
    else if (g.state == State::joining) error = ec::rebalance_in_progress;
    else {
      auto& m = g.members.at(member);
      m.last_seen = mono_ms();
      if (g.state == State::stable) {
        assignment = m.assignment;
      } else {
        now_answer = false;
        answer(m, ec::rebalance_in_progress, done);
        m.sync = std::move(cb);
        if (member == g.leader) {
          g.state = State::stable;
          for (auto& [id, x] : g.members) {
            if (auto a = as.find(id); a != as.end()) x.assignment = std::move(a->second);
            x.last_seen = mono_ms();
            if (x.sync) done.push_back([cb = std::move(x.sync), a = x.assignment] { cb({0, a}); });
            x.sync = nullptr;
          }
        }
      }
    }
  }
  if (now_answer) return cb({error, std::move(assignment)});
  for (auto& f : done) f();
}

std::int16_t Groups::heartbeat(const std::string& group, std::int32_t generation, const std::string& member) {
  std::lock_guard lk(mu_);
  auto it = groups_.find(group);
  if (it == groups_.end() || !it->second.members.contains(member)) return ec::unknown_member;
  auto& g = it->second;
  if (g.generation != generation) return ec::illegal_generation;
  g.members.at(member).last_seen = mono_ms();
  return g.state == State::joining ? ec::rebalance_in_progress : ec::none;
}

std::int16_t Groups::leave(const std::string& group, const std::string& member) {
  Done done;
  {
    std::lock_guard lk(mu_);
    auto it = groups_.find(group);
    if (it == groups_.end()) return ec::unknown_member;
    if (it->second.promised.erase(member)) return ec::none;
    if (!it->second.members.contains(member)) return ec::unknown_member;
    remove(it->second, member, mono_ms(), done);
  }
  for (auto& f : done) f();
  return ec::none;
}

std::int16_t Groups::check_commit(const std::string& group, std::int32_t generation, const std::string& member) {
  std::lock_guard lk(mu_);
  auto it = groups_.find(group);
  if (generation < 0 && member.empty()) return it == groups_.end() || it->second.members.empty() ? ec::none : ec::unknown_member;
  if (it == groups_.end() || !it->second.members.contains(member)) return ec::unknown_member;
  auto& g = it->second;
  if (g.generation != generation) return ec::illegal_generation;
  g.members.at(member).last_seen = mono_ms();
  // While others are joining a member may still commit what it processed; once the new
  // round has an assignment pending, its partitions may already belong to someone else.
  return g.state == State::syncing ? ec::rebalance_in_progress : ec::none;
}

void Groups::tick() {
  Done done;
  {
    std::lock_guard lk(mu_);
    auto now = mono_ms();
    for (auto it = groups_.begin(); it != groups_.end();) {
      auto& g = it->second;
      std::erase_if(g.promised, [&](auto& kv) { return kv.second < now; });
      std::vector<std::string> dead;
      for (auto& [id, m] : g.members)  // a member waiting for its answer is alive
        if (!m.join && !m.sync && now - m.last_seen > m.session_ms) dead.push_back(id);
      if (g.state == State::syncing && now > g.deadline)
        for (auto& [id, m] : g.members)
          if (!m.sync && !std::ranges::contains(dead, id)) dead.push_back(id);
      for (auto& id : dead) remove(g, id, now, done);
      try_finish_round(g, now, done);
      if (g.members.empty() && g.promised.empty() && g.state != State::joining) it = groups_.erase(it);
      else ++it;
    }
  }
  for (auto& f : done) f();
}

void Groups::drop_all() {
  Done done;
  {
    std::lock_guard lk(mu_);
    for (auto& [_, g] : groups_)
      for (auto& [id, m] : g.members) answer(m, ec::not_coordinator, done);
    groups_.clear();
  }
  for (auto& f : done) f();
}

namespace {
template <class G>
void fill(const std::string& name, const G& g, Groups::Info& o, bool members) {
  o.group = name;
  o.state = state_name(static_cast<int>(g.state));
  o.protocol_type = g.type;
  o.protocol = g.protocol;
  if (!members) return;
  for (auto& [id, m] : g.members) {
    Groups::MemberInfo x{id, m.client_id, m.host, {}, m.assignment};
    for (auto& [p, meta] : m.protocols)
      if (p == g.protocol) x.metadata = meta;
    o.members.push_back(std::move(x));
  }
}
}  // namespace

std::vector<Groups::Info> Groups::list(bool with_members) const {
  std::lock_guard lk(mu_);
  std::vector<Info> v;
  for (auto& [name, g] : groups_) fill(name, g, v.emplace_back(), with_members);
  return v;
}

bool Groups::describe(const std::string& group, Info& out) const {
  std::lock_guard lk(mu_);
  auto it = groups_.find(group);
  if (it == groups_.end()) return false;
  fill(it->first, it->second, out, true);
  return true;
}

bool Groups::erase_empty(const std::string& group) {
  std::lock_guard lk(mu_);
  auto it = groups_.find(group);
  if (it == groups_.end()) return true;
  if (!it->second.members.empty()) return false;
  groups_.erase(it);
  return true;
}

}  // namespace rstratix::kafka
