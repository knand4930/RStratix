#include "rstratix/node/replication.hpp"

#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/io_context.hpp>
#include <atomic>
#include <cstring>
#include <filesystem>
#include <format>
#include <future>
#include <mutex>
#include <optional>
#include <thread>

#include "rstratix/auth/auth.hpp"
#include "rstratix/common/bytes.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/raft/group.hpp"
#include "rstratix/raft/transport.hpp"

namespace rstratix {

namespace asio = boost::asio;
namespace json = boost::json;

Result<std::map<std::uint64_t, std::string>> parse_replica_map(const std::string& s) {
  std::map<std::uint64_t, std::string> out;
  std::size_t pos = 0;
  while (pos < s.size()) {
    auto comma = s.find(',', pos);
    auto item = s.substr(pos, comma == std::string::npos ? std::string::npos : comma - pos);
    pos = comma == std::string::npos ? s.size() : comma + 1;
    while (!item.empty() && item.front() == ' ') item.erase(item.begin());
    while (!item.empty() && item.back() == ' ') item.pop_back();
    if (item.empty()) continue;
    auto eq = item.find('=');
    if (eq == std::string::npos) return err(Errc::invalid_argument, "replica entry must be id=host:port: " + item);
    std::uint64_t id = 0;
    try {
      id = std::stoull(item.substr(0, eq));
    } catch (...) {
      return err(Errc::invalid_argument, "replica id must be a number: " + item);
    }
    if (!id) return err(Errc::invalid_argument, "replica ids start at 1");
    out[id] = item.substr(eq + 1);
  }
  return out;
}

namespace {

constexpr std::uint64_t kMetaGroup = 1;
constexpr std::uint64_t kQueueGroupBase = 1000;  // queue group id = metadata index + base
enum : std::uint8_t { kPublish = 1, kSettle = 2, kRetry = 3 };
constexpr std::uint8_t kManifest = 0xFF;  // snapshot = manifest; data is pulled in chunks
constexpr std::uint64_t kFetchReq = 1, kFetchResp = 2;  // transport side channels
constexpr std::size_t kChunkBytes = 4u << 20, kChunkItems = 100'000;

struct Pool {
  asio::io_context io;
  std::optional<asio::executor_work_guard<asio::io_context::executor_type>> guard{io.get_executor()};
  std::vector<std::thread> threads;
  explicit Pool(int n) {
    for (int i = 0; i < n; ++i) threads.emplace_back([this] { io.run(); });
  }
  ~Pool() { stop(); }
  void stop() {
    guard.reset();
    io.stop();
    for (auto& t : threads)
      if (t.joinable()) t.join();
    threads.clear();
  }
};

Error not_leader_error(const std::string& what, std::uint64_t leader, const std::string& addr) {
  if (!leader) return {Errc::unavailable, std::format("not_leader: {} has no leader right now (election in progress); retry", what)};
  return {Errc::unavailable, std::format("not_leader: {} is served by replica {} at {}", what, leader, addr.empty() ? "?" : addr)};
}

}  // namespace

// ------------------------------------------------------------------ one replicated queue
struct QueueSM final : raft::StateMachine {
  std::string name;
  std::shared_ptr<Queue> q;
  std::uint64_t apply_seq = 0;  // the queue sequence the next publish entry starts at
  std::mutex mu;
  std::map<std::uint64_t, std::uint64_t> firsts;  // raft index -> first sequence (publish)
  std::atomic<bool> is_leader{false};
  std::atomic<std::uint64_t> leader{0};
  std::uint64_t self = 0;
  std::vector<std::uint64_t> peers;  // every replica id
  // Pulls one chunk [from, until) from `peer` (nullopt on failure / timeout).
  std::function<std::optional<Queue::Chunk>(std::uint64_t peer, std::uint64_t from, std::uint64_t until, std::uint64_t have)> fetch;
  std::atomic<std::uint64_t> resyncs{0}, resync_items{0};

  void apply(const raft::Entry& e) override {
    if (e.data.empty()) return;  // leader no-op
    Reader r(e.data);
    auto op = r.u8();
    if (op == kPublish) {
      auto n = r.varint();
      std::vector<Message> ms;
      ms.reserve(n);
      for (std::uint64_t i = 0; i < n; ++i) ms.push_back(decode_message(r));
      auto first = apply_seq;
      auto local = q->next_seq();
      if (apply_seq + n <= local) {
        // already stored before a restart: Raft replays entries after the snapshot
      } else if (apply_seq < local) {
        ms.erase(ms.begin(), ms.begin() + static_cast<std::ptrdiff_t>(local - apply_seq));
        q->apply_publish(std::move(ms));
      } else {
        if (apply_seq > local)
          log::emit(log::Level::error, "replication", "queue copy is missing messages before a replicated publish",
                    {{"queue", name}, {"expected", std::to_string(apply_seq)}, {"local", std::to_string(local)}});
        first = q->apply_publish(std::move(ms));
      }
      apply_seq = first + n;
      std::lock_guard lk(mu);
      firsts[e.index] = first;
      while (firsts.size() > 100'000) firsts.erase(firsts.begin());
    } else if (op == kSettle) {
      auto n = r.varint();
      std::vector<std::uint64_t> seqs;
      seqs.reserve(n);
      for (std::uint64_t i = 0; i < n; ++i) seqs.push_back(r.varint());
      q->apply_settle(seqs);
    } else if (op == kRetry) {
      auto n = r.varint();
      for (std::uint64_t i = 0; i < n; ++i) {
        Queue::Retry rt;
        rt.seq = r.varint();
        rt.deliveries = static_cast<std::uint32_t>(r.varint());
        rt.deliver_at = r.svarint();
        q->apply_retry(rt);
      }
    }
  }
  // The snapshot is a manifest (source replica, next sequence): cheap to take, never
  // holds queue data. A replica that installs it pulls the data in bounded chunks.
  std::string snapshot() override {
    std::string s;
    Writer w(s);
    w.u8(kManifest);
    w.varint(self);
    w.varint(apply_seq);
    return s;
  }
  void restore(const std::string& data) override {
    Reader r(data);
    if (data.empty() || static_cast<std::uint8_t>(data[0]) != kManifest) {  // legacy full image
      auto next = r.varint();
      auto n = r.varint();
      std::vector<Message> msgs;
      msgs.reserve(n);
      for (std::uint64_t i = 0; i < n; ++i) msgs.push_back(decode_message(r));
      q->import_state(next, std::move(msgs));
      apply_seq = next;
      return;
    }
    r.u8();
    auto source = r.varint();
    auto until = r.varint();
    if (source != self) resync(source, until);  // our own snapshot: the local copy is authoritative
    apply_seq = until;
  }
  // Brings this copy in line with the cluster up to `until`, chunk by chunk, from any
  // replica that has it. Sequences already stored travel as numbers only.
  void resync(std::uint64_t source, std::uint64_t until) {
    auto pos = q->first_seq();
    std::vector<std::uint64_t> order{source};
    for (auto p : peers)
      if (p != source && p != self) order.push_back(p);
    std::size_t at = 0, failures = 0;
    log::emit(log::Level::info, "replication", "replica resynchronisation started",
              {{"queue", name}, {"from", std::to_string(pos)}, {"until", std::to_string(until)}, {"source", std::to_string(source)}});
    ++resyncs;
    while (pos < until) {
      auto peer = order[at % order.size()];
      auto c = fetch(peer, pos, until, q->next_seq());
      if (!c || c->to <= pos) {
        ++at;
        if (++failures % order.size() == 0) std::this_thread::sleep_for(std::chrono::milliseconds(std::min<std::size_t>(2000, 100 * failures)));
        if (failures % 50 == 0)
          log::emit(log::Level::warn, "replication", "replica resynchronisation waiting for a source",
                    {{"queue", name}, {"at", std::to_string(pos)}, {"until", std::to_string(until)}});
        continue;
      }
      failures = 0;
      resync_items += c->items.size();
      q->import_range(pos, c->to, std::move(c->items));
      pos = c->to;
    }
    log::emit(log::Level::info, "replication", "replica resynchronisation finished", {{"queue", name}, {"until", std::to_string(until)}});
  }
  void on_role_change(raft::Role role, raft::NodeId l, std::uint64_t term) override {
    (void)term;
    is_leader = role == raft::Role::leader;
    leader = l;
  }
  std::optional<std::uint64_t> take_first(std::uint64_t index) {
    std::lock_guard lk(mu);
    auto it = firsts.find(index);
    if (it == firsts.end()) return std::nullopt;
    auto v = it->second;
    firsts.erase(it);
    return v;
  }
};

struct QueueReplica {
  std::uint64_t group_id = 0;
  std::unique_ptr<QueueSM> sm;
  std::unique_ptr<raft::Group> group;
};

// ------------------------------------------------------------------ metadata group
struct MetaSM final : raft::StateMachine {
  Replication::Impl* r = nullptr;
  std::atomic<bool> is_leader{false};
  std::atomic<std::uint64_t> leader{0};
  void apply(const raft::Entry& e) override;
  std::string snapshot() override;
  void restore(const std::string& data) override;
  void on_role_change(raft::Role role, raft::NodeId l, std::uint64_t term) override {
    (void)term;
    is_leader = role == raft::Role::leader;
    leader = l;
  }
};

struct Replication::Impl : std::enable_shared_from_this<Replication::Impl> {
  Broker& broker;
  ReplicationOptions o;
  std::unique_ptr<Pool> net, raftp;
  std::unique_ptr<raft::Transport> transport;
  MetaSM meta_sm;
  std::unique_ptr<raft::Group> meta;
  mutable std::mutex mu;  // queues / meta_state
  std::map<std::string, std::shared_ptr<QueueReplica>> queues;
  std::map<std::string, std::pair<json::object, std::uint64_t>> meta_state;  // name -> (config, group)
  std::atomic<bool> running{false};
  // chunk transfer requests in flight (this node pulling)
  std::mutex fetch_mu;
  std::map<std::uint64_t, std::shared_ptr<std::promise<std::string>>> fetches;
  std::atomic<std::uint64_t> next_fetch{1};
  std::atomic<std::uint64_t> chunks_served{0}, bytes_served{0};

  std::optional<Queue::Chunk> fetch_chunk(std::uint64_t peer, const std::string& queue, std::uint64_t from, std::uint64_t until,
                                          std::uint64_t have) {
    auto id = next_fetch.fetch_add(1);
    auto p = std::make_shared<std::promise<std::string>>();
    auto f = p->get_future();
    {
      std::lock_guard lk(fetch_mu);
      fetches[id] = p;
    }
    std::string req;
    Writer w(req);
    w.fixed(id);
    w.str(queue);
    w.varint(from);
    w.varint(until);
    w.varint(have);
    bool sent = transport && transport->send_raw(peer, kFetchReq, req);
    auto ok = sent && f.wait_for(std::chrono::seconds(30)) == std::future_status::ready;
    {
      std::lock_guard lk(fetch_mu);
      fetches.erase(id);
    }
    if (!ok) return std::nullopt;
    try {
      auto body = f.get();
      Reader r(body);
      if (r.u8() != 0) return std::nullopt;
      Queue::Chunk c;
      c.to = r.varint();
      auto n = r.varint();
      c.items.reserve(n);
      for (std::uint64_t i = 0; i < n; ++i) {
        Queue::ChunkItem it;
        it.seq = r.varint();
        it.deliveries = static_cast<std::uint32_t>(r.varint());
        if (r.u8()) it.msg = decode_message(r);
        c.items.push_back(std::move(it));
      }
      return c;
    } catch (const std::exception&) {
      return std::nullopt;
    }
  }

  // Transport side channel (transport threads): serve chunk requests on the Raft pool,
  // complete our own pending requests.
  void on_raw(std::uint64_t from, std::uint64_t channel, std::string_view bytes) {
    if (channel == kFetchResp) {
      if (bytes.size() < 8) return;
      std::uint64_t id;
      std::memcpy(&id, bytes.data(), 8);
      std::shared_ptr<std::promise<std::string>> p;
      {
        std::lock_guard lk(fetch_mu);
        if (auto it = fetches.find(id); it != fetches.end()) p = it->second, fetches.erase(it);
      }
      if (p) p->set_value(std::string(bytes.substr(8)));
      return;
    }
    if (channel != kFetchReq || !raftp) return;
    asio::post(raftp->io, [self = shared_from_this(), from, req = std::string(bytes)] {
      std::string out;
      Writer w(out);
      try {
        Reader r(req);
        auto id = r.fixed<std::uint64_t>();
        auto queue = r.str();
        auto f = r.varint(), until = r.varint(), have = r.varint();
        w.fixed(id);
        auto rep = self->find(queue);
        if (!rep) {
          w.u8(1);
        } else {
          auto c = rep->sm->q->export_range(f, until, have, kChunkBytes, kChunkItems);
          w.u8(0);
          w.varint(c.to);
          w.varint(c.items.size());
          for (auto& it : c.items) {
            w.varint(it.seq);
            w.varint(it.deliveries);
            w.u8(it.msg.has_value());
            if (it.msg) encode_message(w, *it.msg);
          }
        }
      } catch (const std::exception&) {
        return;
      }
      ++self->chunks_served;
      self->bytes_served += out.size();
      if (self->transport) self->transport->send_raw(from, kFetchResp, out);
    });
  }

  Impl(Broker& b, ReplicationOptions opts) : broker(b), o(std::move(opts)) { meta_sm.r = this; }

  std::vector<raft::NodeId> voters() const {
    std::vector<raft::NodeId> v;
    for (auto& [id, _] : o.peers) v.push_back(id);
    if (std::find(v.begin(), v.end(), o.id) == v.end()) v.push_back(o.id);
    return v;
  }
  raft::GroupOptions group_opts(std::uint64_t gid, const std::string& sub) const {
    raft::GroupOptions g;
    g.group_id = gid;
    g.raft.id = o.id;
    g.raft.voters = voters();
    g.raft.election_ticks = o.election_ticks;
    g.raft.safe_rejoin = true;  // a replica that lost its disk never votes before catching up
    g.dir = (std::filesystem::path(o.dir) / sub).string();
    g.fsync = o.fsync;
    g.tick_ms = o.tick_ms;
    g.compact_every = o.compact_every;
    g.compact_tail = o.compact_tail;
    return g;
  }
  std::string client_addr(std::uint64_t id) const {
    auto it = o.clients.find(id);
    return it == o.clients.end() ? std::string() : it->second;
  }
  std::shared_ptr<QueueReplica> find(const std::string& name) const {
    std::lock_guard lk(mu);
    auto it = queues.find(name);
    return it == queues.end() ? nullptr : it->second;
  }

  // Opens the local copy and starts its group (metadata apply / restore; meta strand).
  void open_queue(const std::string& name, const json::object& cfgj, std::uint64_t gid) {
    if (find(name)) return;
    auto cfg = QueueConfig::from_json(cfgj);
    if (!cfg) {
      log::emit(log::Level::error, "replication", "invalid replicated queue configuration", {{"queue", name}, {"error", cfg.error().message}});
      return;
    }
    if (auto c = broker.create_queue(*cfg); !c) {
      log::emit(log::Level::error, "replication", "cannot open replicated queue copy", {{"queue", name}, {"error", c.error().message}});
      return;
    }
    auto q = broker.queue(name);
    if (!q) return;
    auto rep = std::make_shared<QueueReplica>();
    rep->group_id = gid;
    rep->sm = std::make_unique<QueueSM>();
    rep->sm->name = name;
    rep->sm->q = q;
    rep->sm->self = o.id;
    rep->sm->peers = voters();
    std::weak_ptr<Impl> wself = weak_from_this();
    rep->sm->fetch = [wself, name](std::uint64_t peer, std::uint64_t from, std::uint64_t until, std::uint64_t have) -> std::optional<Queue::Chunk> {
      auto self = wself.lock();
      if (!self) return std::nullopt;
      return self->fetch_chunk(peer, name, from, until, have);
    };
    std::weak_ptr<Impl> weak = weak_from_this();
    std::weak_ptr<QueueReplica> wrep = rep;
    // Removals decided by the leader's copy (expiry, dead-lettering) are replicated.
    q->set_replicated(
        [weak, wrep](std::vector<std::uint64_t> seqs) {
          auto self = weak.lock();
          auto rp = wrep.lock();
          if (!self || !rp || !rp->group || !rp->sm->is_leader) return;
          rp->group->propose(encode_settle(seqs), [](const raft::Result&) {});
        },
        // retry counts and delays decided on the leader (nack, ack timeout)
        [weak, wrep](std::vector<Queue::Retry> rs) {
          auto self = weak.lock();
          auto rp = wrep.lock();
          if (!self || !rp || !rp->group || !rp->sm->is_leader) return;
          std::string d;
          Writer w(d);
          w.u8(kRetry);
          w.varint(rs.size());
          for (auto& x : rs) {
            w.varint(x.seq);
            w.varint(x.deliveries);
            w.svarint(x.deliver_at);
          }
          rp->group->propose(std::move(d), [](const raft::Result&) {});
        });
    rep->group = std::make_unique<raft::Group>(raftp->io.get_executor(), *transport, group_opts(gid, std::format("q-{}", gid)), *rep->sm);
    {
      std::lock_guard lk(mu);
      queues[name] = rep;
    }
    log::emit(log::Level::info, "replication", "replicated queue open", {{"queue", name}, {"group", std::to_string(gid)},
                                                                         {"replicas", std::to_string(voters().size())}});
  }
  void close_queue(const std::string& name) {
    std::shared_ptr<QueueReplica> rep;
    {
      std::lock_guard lk(mu);
      auto it = queues.find(name);
      if (it == queues.end()) return;
      rep = it->second;
      queues.erase(it);
    }
    rep->group->stop();
    std::error_code ec;
    std::filesystem::remove_all(std::filesystem::path(o.dir) / std::format("q-{}", rep->group_id), ec);
    (void)broker.delete_queue(name);
  }

  static std::string encode_settle(const std::vector<std::uint64_t>& seqs) {
    std::string s;
    Writer w(s);
    w.u8(kSettle);
    w.varint(seqs.size());
    for (auto x : seqs) w.varint(x);
    return s;
  }

  // Blocking helper for management calls (never on Raft threads).
  Result<void> wait(std::function<void(Replication::Done)> start, std::chrono::milliseconds timeout = std::chrono::seconds(15)) {
    auto p = std::make_shared<std::promise<Result<void>>>();
    auto f = p->get_future();
    start([p](Result<void> r) {
      try {
        p->set_value(std::move(r));
      } catch (...) {
      }
    });
    if (f.wait_for(timeout) != std::future_status::ready) return err(Errc::unavailable, "replication: no quorum in time");
    return f.get();
  }

  std::optional<Result<json::value>> admin(const void* whop, const json::object& req);
};

void MetaSM::apply(const raft::Entry& e) {
  if (e.data.empty()) return;
  json::object v;
  try {
    v = json::parse(e.data).as_object();
  } catch (...) {
    return;
  }
  auto op = jsonu::str(v, "op");
  if (op == "create") {
    auto cfg = jsonu::obj(v, "config");
    auto name = jsonu::str(cfg, "name");
    {
      std::lock_guard lk(r->mu);
      if (r->meta_state.contains(name)) return;
      r->meta_state[name] = {cfg, e.index + kQueueGroupBase};
    }
    r->open_queue(name, cfg, e.index + kQueueGroupBase);
  } else if (op == "delete") {
    auto name = jsonu::str(v, "name");
    {
      std::lock_guard lk(r->mu);
      if (!r->meta_state.erase(name)) return;
    }
    r->close_queue(name);
  }
}

std::string MetaSM::snapshot() {
  json::array a;
  std::lock_guard lk(r->mu);
  for (auto& [name, st] : r->meta_state) a.push_back(json::object{{"config", st.first}, {"group", st.second}});
  return json::serialize(a);
}

void MetaSM::restore(const std::string& data) {
  json::array a;
  try {
    a = json::parse(data).as_array();
  } catch (...) {
    return;
  }
  std::map<std::string, std::pair<json::object, std::uint64_t>> next;
  for (auto& x : a) {
    auto& o = x.as_object();
    auto cfg = jsonu::obj(o, "config");
    next[jsonu::str(cfg, "name")] = {cfg, jsonu::num<std::uint64_t>(o, "group", 0)};
  }
  std::vector<std::string> gone;
  {
    std::lock_guard lk(r->mu);
    for (auto& [name, _] : r->meta_state)
      if (!next.contains(name)) gone.push_back(name);
    r->meta_state = next;
  }
  for (auto& n : gone) r->close_queue(n);
  for (auto& [name, st] : next) r->open_queue(name, st.first, st.second);
}

std::optional<Result<json::value>> Replication::Impl::admin(const void* whop, const json::object& req) {
  auto& who = *static_cast<const auth::Principal*>(whop);
  auto op = jsonu::str(req, "op");
  auto cfg = jsonu::obj(req, "config");
  auto name = jsonu::str(req, "name");
  if (name.empty()) name = jsonu::str(cfg, "name");
  auto ok = [] { return Result<json::value>(json::value(json::object{{"ok", true}})); };
  if (op == "replication.status") {
    if (!who.has(auth::cap::messaging_read) && !who.can_manage(name)) return Result<json::value>(err(Errc::forbidden, "not permitted"));
    json::object st;
    st["id"] = o.id;
    json::object peers;
    for (auto& [id, a] : o.peers) peers[std::to_string(id)] = json::object{{"raft", a}, {"client", client_addr(id)}};
    st["replicas"] = std::move(peers);
    st["metadata"] = meta ? meta->status().to_json() : json::object{};
    json::object qs;
    std::lock_guard lk(mu);
    for (auto& [n, rep] : queues) {
      auto gs = rep->group->status().to_json();
      gs["leader_client"] = client_addr(rep->sm->leader.load());
      gs["resyncs"] = rep->sm->resyncs.load();
      gs["resync_items"] = rep->sm->resync_items.load();
      qs[n] = std::move(gs);
    }
    st["queues"] = std::move(qs);
    st["transport"] = transport ? transport->stats() : json::object{};
    st["chunks_served"] = chunks_served.load();
    st["chunk_bytes_served"] = bytes_served.load();
    return Result<json::value>(json::value(std::move(st)));
  }
  if (op == "queue.create" && jsonu::num<std::uint32_t>(cfg, "replicas", 1) > 1) {
    if (!who.can_manage(name)) return Result<json::value>(err(Errc::forbidden, "not permitted: queue.create " + name));
    auto c = QueueConfig::from_json(cfg);
    if (!c) return Result<json::value>(std::unexpected(c.error()));
    if (c->replicas != voters().size())
      return Result<json::value>(err(Errc::invalid_argument, std::format("replicas must equal the cluster's replica count ({})", voters().size())));
    if (find(name)) {
      auto q = broker.queue(name);
      if (q && q->config().to_json() == c->to_json()) return ok();
      return Result<json::value>(err(Errc::already_exists, "queue " + name + " already exists with a different configuration"));
    }
    if (broker.queue(name)) return Result<json::value>(err(Errc::already_exists, "queue " + name + " already exists (not replicated)"));
    auto conf = c->to_json();
    auto r = wait([&](Replication::Done d) {
      if (!meta_sm.is_leader) return d(std::unexpected(not_leader_error("the cluster metadata", meta_sm.leader, client_addr(meta_sm.leader))));
      meta->propose(json::serialize(json::object{{"op", "create"}, {"config", conf}}), [d](const raft::Result& res) {
        if (res.ok()) d({});
        else d(err(Errc::unavailable, std::string("replication: ") + raft::to_string(res.status)));
      });
    });
    if (!r) return Result<json::value>(std::unexpected(r.error()));
    return ok();
  }
  if (!name.empty() && find(name)) {
    if (op == "queue.delete") {
      if (!who.can_manage(name)) return Result<json::value>(err(Errc::forbidden, "not permitted: queue.delete " + name));
      auto r = wait([&](Replication::Done d) {
        if (!meta_sm.is_leader) return d(std::unexpected(not_leader_error("the cluster metadata", meta_sm.leader, client_addr(meta_sm.leader))));
        meta->propose(json::serialize(json::object{{"op", "delete"}, {"name", name}}), [d](const raft::Result& res) {
          if (res.ok()) d({});
          else d(err(Errc::unavailable, std::string("replication: ") + raft::to_string(res.status)));
        });
      });
      if (!r) return Result<json::value>(std::unexpected(r.error()));
      return ok();
    }
    if (op == "replication.transfer") {  // move the queue's leadership to another replica
      if (!who.can_manage(name)) return Result<json::value>(err(Errc::forbidden, "not permitted: replication.transfer " + name));
      auto rep = find(name);
      auto to = jsonu::num<std::uint64_t>(req, "to", 0);
      auto v = voters();
      if (!to || std::find(v.begin(), v.end(), to) == v.end()) return Result<json::value>(err(Errc::invalid_argument, "to must be a replica id"));
      if (!rep->sm->is_leader) return Result<json::value>(std::unexpected(not_leader_error("queue " + name, rep->sm->leader, client_addr(rep->sm->leader))));
      rep->group->transfer_leadership(to);
      return ok();
    }
    if (op == "queue.update" || op == "queue.purge")
      return Result<json::value>(err(Errc::invalid_argument, op + " is not supported on replicated queues yet; delete and re-create the queue"));
    if (op == "queue.info") {
      if (!who.can_consume(name) && !who.can_manage(name) && !who.has(auth::cap::messaging_read))
        return Result<json::value>(err(Errc::forbidden, "not permitted"));
      auto q = broker.queue(name);
      auto rep = find(name);
      if (!q || !rep) return std::nullopt;
      auto info = q->info();
      auto l = rep->sm->leader.load();
      info["next_seq"] = q->next_seq();
      info["replication"] = json::object{{"group", rep->group_id},
                                         {"role", rep->sm->is_leader ? "leader" : "follower"},
                                         {"leader", l},
                                         {"leader_client", client_addr(l)},
                                         {"replicas", voters().size()}};
      return Result<json::value>(json::value(std::move(info)));
    }
  }
  return std::nullopt;
}

// ------------------------------------------------------------------ public API
Replication::Replication(Broker& broker, ReplicationOptions opts) : impl_(std::make_shared<Impl>(broker, std::move(opts))) {}
Replication::~Replication() { stop(); }

void Replication::start() {
  auto& I = *impl_;
  if (I.running.exchange(true)) return;
  std::filesystem::create_directories(I.o.dir);
  I.net = std::make_unique<Pool>(2);
  I.raftp = std::make_unique<Pool>(std::max(2, I.o.threads));
  std::map<raft::NodeId, std::string> peers;
  for (auto& [id, a] : I.o.peers)
    if (id != I.o.id) peers[id] = a;
  I.transport = std::make_unique<raft::Transport>(I.net->io, I.o.id, I.o.host, I.o.port, I.o.secret, peers);
  if (!I.o.tls_cert.empty()) {
    I.transport->set_tls({I.o.tls_cert, I.o.tls_key, I.o.tls_ca, I.o.tls_cn_prefix});
  } else if (I.o.host != "127.0.0.1" && I.o.host != "::1" && I.o.host != "localhost") {
    log::emit(log::Level::warn, "replication",
              "replication traffic is not encrypted: set replication_tls_cert/key/ca (authentication alone does not protect the data)",
              {{"listen", I.o.host}});
  }
  std::weak_ptr<Impl> wraw = impl_;
  I.transport->set_raw_handler([wraw](raft::NodeId from, std::uint64_t ch, std::string_view b) {
    if (auto self = wraw.lock()) self->on_raw(from, ch, b);
  });
  I.transport->start();
  I.meta = std::make_unique<raft::Group>(I.raftp->io.get_executor(), *I.transport, I.group_opts(kMetaGroup, "meta"), I.meta_sm);
  std::weak_ptr<Impl> weak = impl_;
  I.broker.set_admin_extension([weak](const void* who, const json::object& req) -> std::optional<Result<json::value>> {
    auto self = weak.lock();
    if (!self) return std::nullopt;
    return self->admin(who, req);
  });
  log::emit(log::Level::info, "replication", "replication started",
            {{"id", std::to_string(I.o.id)}, {"listen", I.transport->address()}, {"replicas", std::to_string(I.voters().size())}});
}

void Replication::stop() {
  auto& I = *impl_;
  if (!I.running.exchange(false)) return;
  I.broker.set_admin_extension(nullptr);
  std::map<std::string, std::shared_ptr<QueueReplica>> qs;
  {
    std::lock_guard lk(I.mu);
    qs.swap(I.queues);
  }
  for (auto& [_, rep] : qs) rep->group->stop();
  if (I.meta) I.meta->stop();
  if (I.transport) I.transport->stop();
  for (auto& [_, rep] : qs) rep->group.reset();
  I.meta.reset();
  if (I.raftp) I.raftp->stop();
  if (I.net) I.net->stop();
  I.transport.reset();
}

bool Replication::is_replicated(const std::string& queue) const { return impl_->find(queue) != nullptr; }

Replication::Leader Replication::leader(const std::string& queue) const {
  Leader l;
  if (auto rep = impl_->find(queue)) {
    l.local = rep->sm->is_leader;
    l.id = rep->sm->leader;
    l.address = impl_->client_addr(l.id);
  }
  return l;
}

Error Replication::not_leader(const std::string& queue) const {
  auto l = leader(queue);
  return not_leader_error("queue " + queue, l.id, l.address);
}

void Replication::create_queue(QueueConfig cfg, Done done) {
  auto& I = *impl_;
  if (!I.meta_sm.is_leader) return done(std::unexpected(not_leader_error("the cluster metadata", I.meta_sm.leader, I.client_addr(I.meta_sm.leader))));
  I.meta->propose(json::serialize(json::object{{"op", "create"}, {"config", cfg.to_json()}}), [done](const raft::Result& r) {
    if (r.ok()) done({});
    else done(err(Errc::unavailable, std::string("replication: ") + raft::to_string(r.status)));
  });
}

void Replication::delete_queue(const std::string& name, Done done) {
  auto& I = *impl_;
  if (!I.meta_sm.is_leader) return done(std::unexpected(not_leader_error("the cluster metadata", I.meta_sm.leader, I.client_addr(I.meta_sm.leader))));
  I.meta->propose(json::serialize(json::object{{"op", "delete"}, {"name", name}}), [done](const raft::Result& r) {
    if (r.ok()) done({});
    else done(err(Errc::unavailable, std::string("replication: ") + raft::to_string(r.status)));
  });
}

void Replication::publish(const std::string& queue, std::vector<Message> ms, PublishDone done) {
  auto rep = impl_->find(queue);
  std::vector<Result<std::uint64_t>> results(ms.size(), err(Errc::internal, "not processed"));
  if (!rep) {
    for (auto& r : results) r = err(Errc::not_found, "unknown replicated queue " + queue);
    return done(std::move(results));
  }
  if (!rep->sm->is_leader) {
    auto e = not_leader(queue);
    for (auto& r : results) r = std::unexpected(e);
    return done(std::move(results));
  }
  auto pre = rep->sm->q->prepare_replicated(ms);
  std::vector<std::size_t> accepted;
  std::string data;
  Writer w(data);
  w.u8(kPublish);
  std::size_t n = 0;
  for (std::size_t i = 0; i < ms.size(); ++i)
    if (!pre[i]) ++n;
  w.varint(n);
  for (std::size_t i = 0; i < ms.size(); ++i) {
    if (pre[i]) {
      results[i] = std::move(*pre[i]);
      continue;
    }
    encode_message(w, ms[i]);
    accepted.push_back(i);
  }
  if (accepted.empty()) return done(std::move(results));
  std::weak_ptr<QueueReplica> wrep = rep;
  rep->group->propose(std::move(data), [wrep, queue, accepted = std::move(accepted), results = std::move(results), done = std::move(done),
                                        self = impl_](const raft::Result& r) mutable {
    auto rp = wrep.lock();
    std::optional<std::uint64_t> first;
    if (r.ok() && rp) first = rp->sm->take_first(r.index);
    for (std::size_t k = 0; k < accepted.size(); ++k) {
      if (first) results[accepted[k]] = *first + k;
      else if (r.status == raft::ProposeStatus::not_leader || r.status == raft::ProposeStatus::leadership_lost)
        results[accepted[k]] = std::unexpected(not_leader_error("queue " + queue, r.leader, self->client_addr(r.leader)));
      else results[accepted[k]] = err(Errc::unavailable, std::string("replication: ") + raft::to_string(r.status));
    }
    done(std::move(results));
  });
}

void Replication::settle(const std::string& queue, std::vector<std::uint64_t> seqs, Done done) {
  auto rep = impl_->find(queue);
  if (!rep) return done(err(Errc::not_found, "unknown replicated queue " + queue));
  if (!rep->sm->is_leader) return done(std::unexpected(not_leader(queue)));
  rep->group->propose(Impl::encode_settle(seqs), [done = std::move(done), queue, self = impl_](const raft::Result& r) {
    if (r.ok()) return done({});
    if (r.status == raft::ProposeStatus::not_leader || r.status == raft::ProposeStatus::leadership_lost)
      return done(std::unexpected(not_leader_error("queue " + queue, r.leader, self->client_addr(r.leader))));
    done(err(Errc::unavailable, std::string("replication: ") + raft::to_string(r.status)));
  });
}

json::object Replication::status() const {
  auto p = auth::Principal::allow_all("replication");
  auto r = impl_->admin(&p, json::object{{"op", "replication.status"}});
  if (r && *r && (*r)->is_object()) return (*r)->as_object();
  return {};
}

}  // namespace rstratix
