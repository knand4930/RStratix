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
#include <set>
#include <thread>

#include "rstratix/auth/auth.hpp"
#include "rstratix/common/bytes.hpp"
#include "rstratix/common/clock.hpp"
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
constexpr std::uint64_t kQueueGroupBase = 1000;  // queue / stream group id = metadata index + base
enum : std::uint8_t { kPublish = 1, kSettle = 2, kRetry = 3 };
enum : std::uint8_t { kSPublish = 1, kSCommit = 2, kSDropGroup = 3, kSTruncate = 4, kSConfig = 5 };  // stream groups
constexpr std::uint8_t kStreamManifest = 1;
constexpr std::uint8_t kManifest = 0xFF;  // snapshot = manifest; data is pulled in chunks
constexpr std::uint64_t kFetchReq = 1, kFetchResp = 2, kStreamFetchReq = 3;  // transport side channels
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

// A write that was refused before it entered the log, or whose outcome nobody knows.
Error write_error(const std::string& what, const raft::Result& r, const std::string& leader_addr) {
  if (r.status == raft::ProposeStatus::not_leader) return not_leader_error(what, r.leader, leader_addr);
  if (r.status == raft::ProposeStatus::leadership_lost) {
    auto e = not_leader_error(what, r.leader, leader_addr);
    // before the address, which clients read from the end of the message
    e.message = "outcome unknown (leadership moved while the write was in flight; it may have been stored): " + e.message;
    return e;
  }
  if (r.status == raft::ProposeStatus::busy) return {Errc::unavailable, "replication: busy (leadership is moving), nothing was stored; retry"};
  return {Errc::unavailable, "outcome unknown: replication: " + std::string(raft::to_string(r.status))};
}

}  // namespace

// ------------------------------------------------------------------ one replicated queue
struct QueueSM final : raft::StateMachine {
  std::string name;
  std::shared_ptr<Queue> q;
  std::uint64_t apply_seq = 0;  // the queue sequence the next publish entry starts at
  std::mutex mu;
  std::map<std::uint64_t, std::uint64_t> firsts;  // raft index -> first sequence (publish)
  std::atomic<std::uint64_t> term{0}, ready_term{0};
  std::atomic<bool> is_leader{false};
  std::atomic<std::uint64_t> leader{0};
  std::uint64_t self = 0;
  std::vector<std::uint64_t> peers;  // every replica id
  // Pulls one chunk [from, until) from `peer` (nullopt on failure / timeout).
  std::function<std::optional<Queue::Chunk>(std::uint64_t peer, std::uint64_t from, std::uint64_t until, std::uint64_t have)> fetch;
  std::atomic<std::uint64_t> resyncs{0}, resync_items{0};
  std::atomic<bool> stopping{false};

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
      // The installed snapshot names its source: a restart resumes the resynchronisation.
      if (stopping) throw std::runtime_error("stopped while resynchronising");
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
  void on_role_change(raft::Role role, raft::NodeId l, std::uint64_t t) override {
    bool was = is_leader;
    term = t;
    is_leader = role == raft::Role::leader;
    leader = l;
    // Consumers attached here would go on receiving jobs they cannot settle any more, and
    // if this node leads again later, their jobs would be stuck until ack_wait.
    if (was && !is_leader) q->release_all();
  }
  void on_term_start(std::uint64_t t, bool leading) override {
    if (leading) ready_term = t;
  }
  // Leader with every earlier write applied. Before that a repeated message id could go
  // unnoticed, and jobs already settled could be delivered again.
  bool serving() const { return is_leader && ready_term == term; }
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

// ------------------------------------------------------------------ one replicated stream
struct StreamSM final : raft::StateMachine {
  std::string name;
  Broker* broker = nullptr;
  std::shared_ptr<Stream> s;
  std::uint64_t self = 0;
  std::vector<std::uint64_t> peers;
  struct Chunk {
    std::uint64_t start = 0, to = 0;  // the peer's first offset; the messages cover [from, to)
    std::vector<Message> ms;
  };
  std::function<std::optional<Chunk>(std::uint64_t peer, std::uint32_t p, std::uint64_t from, std::uint64_t until)> fetch;

  // ---- strand state
  std::vector<std::uint64_t> next;  // per partition: where the next publish entry goes
  std::uint64_t source = 0;         // replica that took the installed snapshot
  std::atomic<bool> synced{true}, started{false}, stopping{false};
  std::map<std::uint64_t, std::vector<std::uint64_t>> results;  // raft index -> offsets, leader only

  std::atomic<bool> is_leader{false};
  std::atomic<std::uint64_t> leader{0}, term{0}, ready_term{0};
  std::atomic<std::uint64_t> resyncs{0}, resync_items{0};
  // Leader with every earlier write applied: may decide duplicates and answer reads.
  bool serving() const { return is_leader && ready_term == term; }

  // ---- message ids between proposal and outcome (any thread)
  std::mutex pub_mu;
  std::set<std::string> inflight_ids;
  struct SeqClaim {
    std::uint64_t max = 0;
    std::size_t n = 0;
  };
  std::map<std::pair<std::uint32_t, std::string>, SeqClaim> inflight_seqs;
  std::vector<std::function<void()>> waiting;  // publishes repeating an id in flight

  std::uint64_t& next_of(std::uint32_t p) {
    if (p >= next.size()) next.resize(p + 1, 0);
    return next[p];
  }

  void apply(const raft::Entry& e) override {
    if (e.data.empty()) return;
    ensure_synced();
    Reader r(e.data);
    auto op = r.u8();
    if (op == kSPublish) {
      auto ts = r.svarint();
      auto dups = r.varint();
      auto n = r.varint();
      std::map<std::uint32_t, std::pair<std::vector<Message>, std::vector<std::size_t>>> by;
      for (std::uint64_t i = 0; i < n; ++i) {
        auto p = static_cast<std::uint32_t>(r.varint());
        auto& g = by[p];
        g.first.push_back(decode_message(r));
        g.second.push_back(i);
      }
      std::vector<std::uint64_t> offsets(n);
      for (auto& [p, g] : by) {
        auto& [ms, idx] = g;
        auto first = next_of(p);
        for (std::size_t k = 0; k < idx.size(); ++k) offsets[idx[k]] = first + k;
        next_of(p) = first + idx.size();
        auto local = s->end_offset(p);
        if (first > local) {  // records below this entry are missing: copy them
          pull(p, first);
          local = first;
        }
        // Entries after the last snapshot are replayed at a restart: skip what is stored.
        if (first + ms.size() <= local) continue;
        s->apply_publish(p, std::span<Message>(ms).subspan(local - first), ts);
      }
      s->raise_duplicates(dups);
      if (is_leader) {
        results[e.index] = std::move(offsets);
        while (results.size() > 10'000) results.erase(results.begin());
      }
    } else if (op == kSCommit) {
      auto group = r.str();
      auto p = static_cast<std::uint32_t>(r.varint());
      broker->groups().store_offset(group, name, p, r.varint());
    } else if (op == kSDropGroup) {
      broker->groups().drop_offsets(r.str(), name);
    } else if (op == kSTruncate) {
      auto n = r.varint();
      for (std::uint64_t i = 0; i < n; ++i) {
        auto p = static_cast<std::uint32_t>(r.varint());
        s->apply_truncate(p, r.varint());
      }
    } else if (op == kSConfig) {
      apply_config(r.str());
    }
  }
  void apply_config(const std::string& text) {
    boost::system::error_code ec;
    auto v = json::parse(text, ec);
    if (ec || !v.is_object()) return;
    auto cfg = StreamConfig::from_json(v.as_object());
    if (!cfg || cfg->to_json() == s->config().to_json()) return;
    // An old change replayed after a restart may ask for fewer partitions than the copy
    // already has; the later one that added them follows in the log.
    if (cfg->partitions < s->partition_count()) return;
    if (auto u = broker->update_stream(*cfg, true); !u)
      log::emit(log::Level::error, "replication", "stream configuration change failed on this replica", {{"stream", name}, {"error", u.error().message}});
  }

  std::string snapshot() override {
    ensure_synced();
    // The Raft log below this point goes away: from now on the copy itself is the record.
    s->flush();
    std::string out;
    Writer w(out);
    w.u8(kStreamManifest);
    w.varint(self);
    w.str(json::serialize(s->config().to_json()));
    w.varint(s->duplicates());
    next.resize(std::max<std::size_t>(next.size(), s->partition_count()), 0);
    w.varint(next.size());
    for (auto o : next) w.varint(o);
    auto offs = broker->groups().offsets_of(name);
    w.varint(offs.size());
    for (auto& o : offs) {
      w.str(o.group);
      w.varint(o.partition);
      w.varint(o.offset);
    }
    auto ps = s->producers();
    w.varint(ps.size());
    for (auto& p : ps) {
      w.str(p.producer);
      w.varint(p.partition);
      w.varint(p.sequence);
      w.varint(p.offset);
      w.svarint(p.ts);
    }
    return out;
  }
  void restore(const std::string& data) override {
    Reader r(data);
    if (r.u8() != kStreamManifest) throw DecodeError("unknown stream snapshot version");
    source = r.varint();
    apply_config(r.str());
    auto dups = r.varint();
    next.assign(r.varint(), 0);
    for (auto& o : next) o = r.varint();
    std::vector<GroupCoordinator::StoredOffset> offs(r.varint());
    for (auto& o : offs) {
      o.group = r.str();
      o.partition = static_cast<std::uint32_t>(r.varint());
      o.offset = r.varint();
    }
    broker->groups().replace_offsets(name, offs);
    std::vector<Stream::ProducerState> ps(r.varint());
    for (auto& p : ps) {
      p.producer = r.str();
      p.partition = static_cast<std::uint32_t>(r.varint());
      p.sequence = r.varint();
      p.offset = r.varint();
      p.ts = r.svarint();
    }
    s->import_producers(ps, dups);
    synced = false;
    // At startup other replicas may not be reachable yet, and the caller must not wait
    // for them: the copy is completed before the first use instead.
    if (started) ensure_synced();
  }

  // The copy holds every record below `next`: copies what is missing from other replicas.
  void ensure_synced() {
    if (synced) return;
    for (std::uint32_t p = 0; p < next.size(); ++p) pull(p, next[p]);
    synced = true;
  }
  void pull(std::uint32_t p, std::uint64_t until) {
    auto pos = s->end_offset(p);
    if (pos >= until) return;
    std::vector<std::uint64_t> order;
    if (source && source != self) order.push_back(source);
    for (auto x : peers)
      if (x != source && x != self) order.push_back(x);
    log::emit(log::Level::info, "replication", "stream resynchronisation started",
              {{"stream", name}, {"partition", std::to_string(p)}, {"from", std::to_string(pos)}, {"until", std::to_string(until)}});
    ++resyncs;
    for (std::size_t at = 0, failures = 0; pos < until;) {
      if (stopping || order.empty()) throw std::runtime_error("stopped while resynchronising");
      auto c = fetch(order[at % order.size()], p, pos, until);
      if (c && c->start > pos) {  // retention already removed the beginning there
        pos = std::min(c->start, until);
        s->advance_to(p, pos, true);
        std::erase_if(c->ms, [&](auto& m) { return m.offset < pos; });
      }
      if (!c || (c->to <= pos && c->ms.empty() && pos < until)) {
        ++at;
        if (++failures % order.size() == 0) std::this_thread::sleep_for(std::chrono::milliseconds(std::min<std::size_t>(1000, 50 * failures)));
        if (failures % 50 == 0)
          log::emit(log::Level::warn, "replication", "stream resynchronisation waiting for a replica that has the records",
                    {{"stream", name}, {"partition", std::to_string(p)}, {"at", std::to_string(pos)}, {"until", std::to_string(until)}});
        continue;
      }
      failures = 0;
      resync_items += c->ms.size();
      s->import_messages(p, std::move(c->ms));
      if (c->to > pos) {
        pos = c->to;
        s->advance_to(p, pos, false);  // the last records before `to` may have been compacted away
      }
    }
    log::emit(log::Level::info, "replication", "stream resynchronisation finished",
              {{"stream", name}, {"partition", std::to_string(p)}, {"until", std::to_string(until)}});
  }

  void on_role_change(raft::Role role, raft::NodeId l, std::uint64_t t) override {
    bool was = is_leader;
    term = t;
    leader = l;
    is_leader = role == raft::Role::leader;
    if (was && !is_leader) {
      results.clear();
      broker->groups().drop_members(name);  // they join again at the new leader
    }
    if (l && l != self) ensure_synced();
  }
  void on_term_start(std::uint64_t t, bool leading) override {
    ensure_synced();
    if (leading) ready_term = t;
  }
};

struct StreamReplica {
  std::uint64_t group_id = 0;
  std::unique_ptr<StreamSM> sm;
  std::unique_ptr<raft::Group> group;
};

// ------------------------------------------------------------------ metadata group
struct MetaSM final : raft::StateMachine {
  Replication::Impl* r = nullptr;
  // false while the log is replayed after a start. History must not run again: a delete
  // followed by a new resource of the same name would remove the new one's data. Only the
  // final state is opened.
  bool live = false;
  std::set<std::pair<bool, std::string>> dropped;  // deleted in the replayed part of the log
  void on_replay_done() override;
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
  // serve: chunk requests of other replicas. Not on raftp, where a replica that is itself
  // resynchronising may keep every thread waiting for its own chunks.
  std::unique_ptr<Pool> net, raftp, serve;
  std::unique_ptr<raft::Transport> transport;
  MetaSM meta_sm;
  std::unique_ptr<raft::Group> meta;
  mutable std::mutex mu;  // queues / meta_state
  std::map<std::string, std::shared_ptr<QueueReplica>> queues;
  std::map<std::string, std::shared_ptr<StreamReplica>> streams;
  struct Resource {
    json::object config;
    std::uint64_t group = 0;
    bool stream = false;
    std::string name;
  };
  // "q:<queue>" / "s:<stream>" -> what the metadata group says exists
  std::map<std::string, Resource> meta_state;
  static std::string key(bool stream, const std::string& name) { return (stream ? "s:" : "q:") + name; }
  std::atomic<bool> running{false};
  // chunk transfer requests in flight (this node pulling)
  std::mutex fetch_mu;
  std::map<std::uint64_t, std::shared_ptr<std::promise<std::string>>> fetches;
  std::atomic<std::uint64_t> next_fetch{1};
  std::atomic<std::uint64_t> chunks_served{0}, bytes_served{0};

  // One request on a side channel; the reply body, or nullopt on failure or timeout.
  std::optional<std::string> request(std::uint64_t peer, std::uint64_t channel, const std::function<void(Writer&)>& body) {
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
    body(w);
    bool ok = transport && transport->send_raw(peer, channel, req);
    if (ok) {
      ok = false;
      // in short steps, so that stopping the node does not wait out the timeout
      for (int i = 0; i < 300 && running && !ok; ++i) ok = f.wait_for(std::chrono::milliseconds(100)) == std::future_status::ready;
    }
    {
      std::lock_guard lk(fetch_mu);
      fetches.erase(id);
    }
    if (!ok) return std::nullopt;
    return f.get();
  }

  std::optional<StreamSM::Chunk> fetch_stream_chunk(std::uint64_t peer, const std::string& stream, std::uint32_t p, std::uint64_t from,
                                                    std::uint64_t until) {
    auto body = request(peer, kStreamFetchReq, [&](Writer& w) {
      w.str(stream);
      w.varint(p);
      w.varint(from);
      w.varint(until);
    });
    if (!body) return std::nullopt;
    try {
      Reader r(*body);
      if (r.u8() != 0) return std::nullopt;
      StreamSM::Chunk c;
      c.start = r.varint();
      c.to = r.varint();
      auto n = r.varint();
      for (std::uint64_t i = 0; i < n; ++i) c.ms.push_back(decode_message(r));
      return c;
    } catch (const std::exception&) {
      return std::nullopt;
    }
  }
  void serve_stream_chunk(Reader& r, Writer& w) {
    auto rep = find_stream(r.str());
    auto p = static_cast<std::uint32_t>(r.varint());
    auto from = r.varint(), until = r.varint();
    if (!rep || p >= rep->sm->s->partition_count()) return w.u8(1);
    auto& s = *rep->sm->s;
    // `end` is read before the records: with none below `until` left, everything up to
    // min(end, until) was removed by compaction or retention.
    auto start = s.start_offset(p), end = s.end_offset(p);
    auto at = std::max(from, start);
    std::vector<Message> ms;
    if (at < std::min(end, until)) {
      auto got = s.fetch(p, at, kChunkItems, kChunkBytes);
      if (!got) return w.u8(1);
      ms = std::move(*got);
    }
    auto stored = ms.size();
    std::erase_if(ms, [&](auto& m) { return m.offset >= until; });
    auto to = ms.size() < stored || ms.empty() ? std::max(from, std::min(end, until)) : ms.back().offset + 1;
    w.u8(0);
    w.varint(start);
    w.varint(to);
    w.varint(ms.size());
    for (auto& m : ms) encode_message(w, m);
  }

  std::optional<Queue::Chunk> fetch_chunk(std::uint64_t peer, const std::string& queue, std::uint64_t from, std::uint64_t until,
                                          std::uint64_t have) {
    auto body = request(peer, kFetchReq, [&](Writer& w) {
      w.str(queue);
      w.varint(from);
      w.varint(until);
      w.varint(have);
    });
    if (!body) return std::nullopt;
    try {
      Reader r(*body);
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
    if ((channel != kFetchReq && channel != kStreamFetchReq) || !serve) return;
    asio::post(serve->io, [self = shared_from_this(), from, channel, req = std::string(bytes)] {
      std::string out;
      Writer w(out);
      try {
        Reader r(req);
        auto id = r.fixed<std::uint64_t>();
        w.fixed(id);
        if (channel == kStreamFetchReq) {
          self->serve_stream_chunk(r, w);
        } else if (auto rep = self->find(r.str()); !rep) {
          w.u8(1);
        } else {
          auto f = r.varint(), until = r.varint(), have = r.varint();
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
  std::shared_ptr<StreamReplica> find_stream(const std::string& name) const {
    std::lock_guard lk(mu);
    auto it = streams.find(name);
    return it == streams.end() ? nullptr : it->second;
  }
  Error stream_not_leader(const std::string& name, const StreamReplica& rep) const {
    // a leader that has not applied every earlier write yet does not name itself
    auto l = rep.sm->is_leader ? 0 : rep.sm->leader.load();
    return not_leader_error("stream " + name, l, client_addr(l));
  }

  // A resource deleted and created again while this node was down has a new group, but the
  // files here still belong to the old one: its group directory is missing.
  bool stale(const Resource& res) const {
    return !std::filesystem::exists(std::filesystem::path(o.dir) / std::format("{}-{}", res.stream ? "s" : "q", res.group));
  }
  void discard(bool stream, const std::string& name) {
    if (stream) {
      if (auto s = broker.stream(name); s && s->replicated()) (void)broker.delete_stream(name, true);
    } else if (auto q = broker.queue(name); q && q->config().replicas > 1) {
      (void)broker.delete_queue(name);
    }
  }
  void open(const Resource& res) {
    if (res.stream) open_stream(res.name, res.config, res.group);
    else open_queue(res.name, res.config, res.group);
  }
  void close(bool stream, const std::string& name) {
    if (stream) close_stream(name);
    else close_queue(name);
  }

  void open_stream(const std::string& name, const json::object& cfgj, std::uint64_t gid);
  void close_stream(const std::string& name);
  void publish_stream(const std::shared_ptr<StreamReplica>& rep, std::vector<Message> ms, std::optional<std::uint32_t> partition,
                      Replication::StreamDone done, std::function<bool()> admit);
  // Proposes a small entry on a stream's leader.
  void propose_stream(const std::shared_ptr<StreamReplica>& rep, std::string entry, Replication::Done done) {
    if (!rep->sm->serving()) return done(std::unexpected(stream_not_leader(rep->sm->name, *rep)));
    rep->group->propose(std::move(entry), [done = std::move(done), name = rep->sm->name, self = shared_from_this()](const raft::Result& r) {
      if (r.ok()) return done({});
      done(std::unexpected(write_error("stream " + name, r, self->client_addr(r.leader))));
    });
  }
  std::optional<Result<json::value>> stream_admin(const auth::Principal& who, const std::string& op, const std::string& name,
                                                  const json::object& cfg, const json::object& req);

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
    rep->sm->stopping = true;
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
  bool stream = op.starts_with("stream.");
  if (op == "create" || op == "stream.create") {
    auto cfg = jsonu::obj(v, "config");
    Replication::Impl::Resource res{cfg, e.index + kQueueGroupBase, stream, jsonu::str(cfg, "name")};
    {
      std::lock_guard lk(r->mu);
      if (!r->meta_state.try_emplace(Replication::Impl::key(stream, res.name), res).second) return;
    }
    if (live) r->open(res);
  } else if (op == "delete" || op == "stream.delete") {
    auto name = jsonu::str(v, "name");
    {
      std::lock_guard lk(r->mu);
      if (!r->meta_state.erase(Replication::Impl::key(stream, name))) return;
    }
    if (live) r->close(stream, name);
    else dropped.emplace(stream, name);
  }
}

void MetaSM::on_replay_done() {
  live = true;
  std::vector<Replication::Impl::Resource> all;
  {
    std::lock_guard lk(r->mu);
    for (auto& [_, res] : r->meta_state) all.push_back(res);
  }
  for (auto& res : all) {
    dropped.erase({res.stream, res.name});
    if (r->stale(res)) r->discard(res.stream, res.name);
    r->open(res);
  }
  // A crash between applying a deletion and removing the files leaves them behind.
  for (auto& [stream, name] : dropped) r->discard(stream, name);
  dropped.clear();
}

std::string MetaSM::snapshot() {
  json::array a;
  std::lock_guard lk(r->mu);
  for (auto& [_, res] : r->meta_state) {
    json::object o{{"config", res.config}, {"group", res.group}};
    if (res.stream) o["kind"] = "stream";
    a.push_back(std::move(o));
  }
  return json::serialize(a);
}

void MetaSM::restore(const std::string& data) {
  json::array a;
  try {
    a = json::parse(data).as_array();
  } catch (...) {
    return;
  }
  std::map<std::string, Replication::Impl::Resource> next;
  for (auto& x : a) {
    auto& o = x.as_object();
    auto cfg = jsonu::obj(o, "config");
    Replication::Impl::Resource res{cfg, jsonu::num<std::uint64_t>(o, "group", 0), jsonu::str(o, "kind") == "stream", jsonu::str(cfg, "name")};
    next[Replication::Impl::key(res.stream, res.name)] = std::move(res);
  }
  std::vector<Replication::Impl::Resource> gone;
  {
    std::lock_guard lk(r->mu);
    for (auto& [k, res] : r->meta_state)  // another group = deleted and created again meanwhile
      if (auto it = next.find(k); it == next.end() || it->second.group != res.group) gone.push_back(res);
    r->meta_state = next;
  }
  if (!live) return;
  for (auto& g : gone) r->close(g.stream, g.name);
  for (auto& [_, res] : next) r->open(res);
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
    json::object ss;
    for (auto& [n, rep] : streams) {
      auto gs = rep->group->status().to_json();
      gs["leader_client"] = client_addr(rep->sm->leader.load());
      gs["serving"] = rep->sm->serving();
      gs["resyncs"] = rep->sm->resyncs.load();
      gs["resync_items"] = rep->sm->resync_items.load();
      ss[n] = std::move(gs);
    }
    st["streams"] = std::move(ss);
    st["transport"] = transport ? transport->stats() : json::object{};
    st["chunks_served"] = chunks_served.load();
    st["chunk_bytes_served"] = bytes_served.load();
    return Result<json::value>(json::value(std::move(st)));
  }
  if (auto r = stream_admin(who, op, name, cfg, req)) return r;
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
  I.serve = std::make_unique<Pool>(2);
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
  // The metadata group first: nothing is opened or closed from here on.
  std::map<std::string, std::shared_ptr<QueueReplica>> qs;
  std::map<std::string, std::shared_ptr<StreamReplica>> ss;
  {
    std::lock_guard lk(I.mu);
    for (auto& [_, rep] : I.queues) rep->sm->stopping = true;
    for (auto& [_, rep] : I.streams) rep->sm->stopping = true;
  }
  if (I.meta) I.meta->stop();
  {
    std::lock_guard lk(I.mu);
    qs.swap(I.queues);
    ss.swap(I.streams);
  }
  for (auto& [_, rep] : qs) rep->sm->stopping = true;
  for (auto& [_, rep] : ss) {
    rep->sm->stopping = true;
    rep->sm->s->set_replicator(nullptr);
  }
  for (auto& [_, rep] : qs) rep->group->stop();
  for (auto& [_, rep] : ss) rep->group->stop();
  if (I.transport) I.transport->stop();
  if (I.serve) I.serve->stop();
  // The stopped groups stay in place: a request thread may be about to propose on one and
  // must find it refusing. They go with the last reference to the replica.
  if (I.raftp) I.raftp->stop();
  if (I.net) I.net->stop();
  I.transport.reset();
}

// The local copy is visible a moment before its group runs (and after it stopped): it is
// a replicated queue all the same, answered with a retryable not_leader.
bool Replication::is_replicated(const std::string& queue) const {
  if (impl_->find(queue)) return true;
  auto q = impl_->broker.queue(queue);
  return q && q->replicated();
}

Replication::Leader Replication::leader(const std::string& queue) const {
  Leader l;
  if (auto rep = impl_->find(queue)) {
    l.local = rep->sm->serving();
    l.id = rep->sm->is_leader ? 0 : rep->sm->leader.load();  // a leader still catching up: retry
    if (l.local) l.id = rep->sm->leader;
    l.address = impl_->client_addr(l.id);
  }
  return l;
}

Replication::Leader Replication::stream_leader(const std::string& stream) const {
  Leader l;
  if (auto rep = impl_->find_stream(stream)) {
    l.local = rep->sm->serving();
    if (l.local) l.id = impl_->o.id;
    else if (!rep->sm->is_leader) l.id = rep->sm->leader;  // a leader still catching up: retry
    l.address = impl_->client_addr(l.id);
  }
  return l;
}

Replication::Leader Replication::metadata_leader() const {
  Leader l;
  l.local = impl_->meta_sm.is_leader;
  l.id = l.local ? impl_->o.id : impl_->meta_sm.leader.load();
  l.address = impl_->client_addr(l.id);
  return l;
}

std::uint64_t Replication::id() const { return impl_->o.id; }
std::map<std::uint64_t, std::string> Replication::clients() const { return impl_->o.clients; }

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
    auto e = is_replicated(queue) ? not_leader(queue) : Error{Errc::not_found, "unknown queue " + queue};
    for (auto& r : results) r = std::unexpected(e);
    return done(std::move(results));
  }
  if (!rep->sm->serving()) {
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
      else results[accepted[k]] = std::unexpected(write_error("queue " + queue, r, self->client_addr(r.leader)));
    }
    done(std::move(results));
  });
}

void Replication::settle(const std::string& queue, std::vector<std::uint64_t> seqs, Done done) {
  auto rep = impl_->find(queue);
  if (!rep) return done(std::unexpected(is_replicated(queue) ? not_leader(queue) : Error{Errc::not_found, "unknown queue " + queue}));
  if (!rep->sm->serving()) return done(std::unexpected(not_leader(queue)));
  rep->group->propose(Impl::encode_settle(seqs), [done = std::move(done), queue, self = impl_](const raft::Result& r) {
    if (r.ok()) return done({});
    if (r.status == raft::ProposeStatus::not_leader || r.status == raft::ProposeStatus::leadership_lost)
      return done(std::unexpected(not_leader_error("queue " + queue, r.leader, self->client_addr(r.leader))));
    done(err(Errc::unavailable, std::string("replication: ") + raft::to_string(r.status)));
  });
}

// ------------------------------------------------------------------ streams
namespace {
struct StreamWriter final : Stream::Replicator {
  std::weak_ptr<Replication::Impl> impl;
  std::weak_ptr<StreamReplica> rep;
  Result<std::vector<PublishAck>> publish(std::vector<Message> ms, std::optional<std::uint32_t> partition) override;
  void truncate(std::vector<std::pair<std::uint32_t, std::uint64_t>> upto) override {
    auto self = impl.lock();
    auto rp = rep.lock();
    if (!self || !rp || !rp->group) return;
    std::string d;
    Writer w(d);
    w.u8(kSTruncate);
    w.varint(upto.size());
    for (auto [p, o] : upto) {
      w.varint(p);
      w.varint(o);
    }
    self->propose_stream(rp, std::move(d), [](Result<void>) {});
  }
  bool leading() const override {
    auto rp = rep.lock();
    return rp && rp->sm->serving();
  }
  std::optional<Error> read_refusal() const override {
    auto self = impl.lock();
    auto rp = rep.lock();
    if (!self || !rp) return Error{Errc::unavailable, "replication is stopping on this node"};
    if (rp->sm->serving()) return std::nullopt;
    if (!rp->sm->s->config().follower_reads) return self->stream_not_leader(rp->sm->name, *rp);
    if (rp->sm->synced) return std::nullopt;
    return Error{Errc::unavailable, "this replica is copying the stream " + rp->sm->name + " from another one; retry"};
  }
  json::object describe() const override {
    auto self = impl.lock();
    auto rp = rep.lock();
    if (!self || !rp || !rp->group) return {};
    auto st = rp->group->status();
    auto l = rp->sm->leader.load();
    json::array replicas, in_sync;
    for (auto v : self->voters()) replicas.push_back(v);
    json::object o{{"group", rp->group_id},
                   {"role", rp->sm->is_leader ? "leader" : "follower"},
                   {"serving", rp->sm->serving()},
                   {"synced", rp->sm->synced.load()},
                   {"leader", l},
                   {"leader_client", self->client_addr(l)},
                   {"replicas", std::move(replicas)}};
    if (rp->sm->is_leader) {  // only the leader knows how far the others are
      in_sync.push_back(self->o.id);
      for (auto& p : st.peers)
        if (p.active && p.match >= st.commit) in_sync.push_back(p.id);
      o["in_sync"] = std::move(in_sync);
    }
    return o;
  }
};
}  // namespace

void Replication::Impl::open_stream(const std::string& name, const json::object& cfgj, std::uint64_t gid) {
  if (find_stream(name)) return;
  auto cfg = StreamConfig::from_json(cfgj);
  if (!cfg) {
    log::emit(log::Level::error, "replication", "invalid replicated stream configuration", {{"stream", name}, {"error", cfg.error().message}});
    return;
  }
  // The local copy may already have a newer configuration than the one it was created with.
  if (!broker.stream(name))
    if (auto c = broker.create_stream(*cfg); !c) {
      log::emit(log::Level::error, "replication", "cannot open replicated stream copy", {{"stream", name}, {"error", c.error().message}});
      return;
    }
  auto s = broker.stream(name);
  if (!s || !s->replicated()) {
    log::emit(log::Level::error, "replication", "a local stream of the same name is in the way of a replicated one; delete it and restart this node",
              {{"stream", name}});
    return;
  }
  auto rep = std::make_shared<StreamReplica>();
  rep->group_id = gid;
  rep->sm = std::make_unique<StreamSM>();
  auto& sm = *rep->sm;
  sm.name = name;
  sm.broker = &broker;
  sm.s = s;
  sm.self = o.id;
  sm.peers = voters();
  sm.next.assign(s->partition_count(), 0);
  std::weak_ptr<Impl> weak = weak_from_this();
  sm.fetch = [weak, name](std::uint64_t peer, std::uint32_t p, std::uint64_t from, std::uint64_t until) -> std::optional<StreamSM::Chunk> {
    auto self = weak.lock();
    if (!self) return std::nullopt;
    return self->fetch_stream_chunk(peer, name, p, from, until);
  };
  rep->group = std::make_unique<raft::Group>(raftp->io.get_executor(), *transport, group_opts(gid, std::format("s-{}", gid)), sm);
  sm.started = true;
  auto writer = std::make_shared<StreamWriter>();
  writer->impl = weak;
  writer->rep = rep;
  {
    std::lock_guard lk(mu);
    streams[name] = rep;
  }
  s->set_replicator(std::move(writer));
  log::emit(log::Level::info, "replication", "replicated stream open",
            {{"stream", name}, {"group", std::to_string(gid)}, {"replicas", std::to_string(voters().size())}});
}

void Replication::Impl::close_stream(const std::string& name) {
  std::shared_ptr<StreamReplica> rep;
  {
    std::lock_guard lk(mu);
    auto it = streams.find(name);
    if (it != streams.end()) {
      rep = it->second;
      streams.erase(it);
    }
  }
  if (!rep) return discard(true, name);  // it could not be opened here
  rep->sm->stopping = true;
  rep->sm->s->set_replicator(nullptr);
  rep->group->stop();
  std::error_code ec;
  std::filesystem::remove_all(std::filesystem::path(o.dir) / std::format("s-{}", rep->group_id), ec);
  broker.groups().drop_members(name);
  (void)broker.delete_stream(name, true);
}

Result<std::vector<PublishAck>> StreamWriter::publish(std::vector<Message> ms, std::optional<std::uint32_t> partition) {
  auto self = impl.lock();
  auto rp = rep.lock();
  if (!self || !rp) return err(Errc::unavailable, "replication is stopping on this node");
  auto p = std::make_shared<std::promise<Result<std::vector<PublishAck>>>>();
  auto f = p->get_future();
  self->publish_stream(rp, std::move(ms), partition, [p](Result<std::vector<PublishAck>> r) { p->set_value(std::move(r)); }, {});
  if (f.wait_for(std::chrono::seconds(15)) != std::future_status::ready)
    return err(Errc::unavailable, "outcome unknown: no majority answered in time");
  return f.get();
}

void Replication::Impl::publish_stream(const std::shared_ptr<StreamReplica>& rep, std::vector<Message> ms,
                                       std::optional<std::uint32_t> partition, Replication::StreamDone done, std::function<bool()> admit) {
  auto& sm = *rep->sm;
  auto& s = *sm.s;
  if (!sm.serving()) return done(std::unexpected(stream_not_leader(sm.name, *rep)));
  if (ms.empty()) return done(std::vector<PublishAck>{});
  for (auto& m : ms)
    if (m.subject.empty()) m.subject = sm.name;
  auto parts = s.prepare_replicated(ms, partition);
  if (!parts) return done(std::unexpected(parts.error()));
  auto cfg = s.config();
  bool window = cfg.dedup_window_ms > 0;
  auto now = now_ms();

  struct Pending {
    std::vector<PublishAck> acks;
    std::vector<std::size_t> accepted;                     // positions stored by this entry, in entry order
    std::vector<std::pair<std::size_t, std::size_t>> dup;  // (repeat, its original), both in this batch
    std::vector<std::string> ids;
    std::map<std::pair<std::uint32_t, std::string>, std::uint64_t> seqs;
    Replication::StreamDone done;
  };
  auto pend = std::make_shared<Pending>();
  pend->acks.resize(ms.size());
  std::unique_lock lk(sm.pub_mu);
  // 1. A repeated id whose first copy is still in flight waits for that outcome.
  for (std::size_t i = 0; i < ms.size(); ++i) {
    if (ms[i].msg_id.empty()) continue;
    bool busy = false;
    if (auto q = cfg.producer_sequences ? Stream::parse_sequence(ms[i].msg_id) : std::nullopt) {
      auto it = sm.inflight_seqs.find({(*parts)[i], std::string(q->first)});
      busy = it != sm.inflight_seqs.end() && q->second <= it->second.max;
    } else {
      busy = window && sm.inflight_ids.contains(ms[i].msg_id);
    }
    if (!busy) continue;
    if (admit) {
      lk.unlock();
      return done(err(Errc::unavailable, "message id " + ms[i].msg_id + " is still being written by an earlier request; retry"));
    }
    sm.waiting.push_back([self = shared_from_this(), rep, ms = std::move(ms), partition, done = std::move(done)]() mutable {
      self->publish_stream(rep, std::move(ms), partition, std::move(done), {});
    });
    return;
  }
  // 2. Repeats of what is stored, or of an earlier message of this batch.
  std::map<std::string, std::size_t> first_of;                                   // window ids
  std::map<std::pair<std::uint32_t, std::string>, std::size_t> last_of;          // producer -> its last accepted
  std::uint64_t repeats = 0;
  for (std::size_t i = 0; i < ms.size(); ++i) {
    auto& m = ms[i];
    auto p = (*parts)[i];
    if (!m.msg_id.empty()) {
      auto q = cfg.producer_sequences ? Stream::parse_sequence(m.msg_id) : std::nullopt;
      if (q) {
        std::pair key{p, std::string(q->first)};
        if (auto it = pend->seqs.find(key); it != pend->seqs.end() && q->second <= it->second) {
          pend->dup.emplace_back(i, last_of[key]);
          ++repeats;
          continue;
        }
      } else if (window) {
        if (auto it = first_of.find(m.msg_id); it != first_of.end()) {
          pend->dup.emplace_back(i, it->second);
          ++repeats;
          continue;
        }
      }
      if (auto hit = s.stored_duplicate(m, p, now)) {
        pend->acks[i] = {sm.name, hit->partition, hit->offset, true};
        ++repeats;
        continue;
      }
      if (q) {
        std::pair key{p, std::string(q->first)};
        pend->seqs[key] = q->second;
        last_of[key] = i;
      } else if (window) {
        first_of.emplace(m.msg_id, i);
        pend->ids.push_back(m.msg_id);
      }
    }
    pend->accepted.push_back(i);
  }
  s.note_duplicates(repeats);
  if (pend->accepted.empty()) {
    lk.unlock();
    return done(std::move(pend->acks));
  }
  // 3. One entry for the batch.
  std::string data;
  Writer w(data);
  w.u8(kSPublish);
  w.svarint(now);
  w.varint(s.duplicates());
  w.varint(pend->accepted.size());
  for (auto i : pend->accepted) {
    w.varint((*parts)[i]);
    encode_message(w, ms[i]);
    pend->acks[i] = {sm.name, (*parts)[i], 0, false};
  }
  for (auto& id : pend->ids) sm.inflight_ids.insert(id);
  for (auto& [key, seq] : pend->seqs) {
    auto& c = sm.inflight_seqs[key];
    c.max = std::max(c.max, seq);
    ++c.n;
  }
  pend->done = std::move(done);
  raft::Group::Callback settled =
      [self = shared_from_this(), rep, pend](const raft::Result& r) {
        auto& sm = *rep->sm;
        Result<std::vector<PublishAck>> out;
        auto it = r.ok() ? sm.results.find(r.index) : sm.results.end();
        if (it != sm.results.end()) {
          for (std::size_t k = 0; k < pend->accepted.size(); ++k) pend->acks[pend->accepted[k]].offset = it->second[k];
          for (auto [i, orig] : pend->dup) pend->acks[i] = {sm.name, pend->acks[orig].partition, pend->acks[orig].offset, true};
          sm.results.erase(it);
          out = std::move(pend->acks);
        } else {
          out = std::unexpected(write_error("stream " + sm.name, r, self->client_addr(r.leader)));
        }
        std::vector<std::function<void()>> wake;
        {
          std::lock_guard lk(sm.pub_mu);
          for (auto& id : pend->ids) sm.inflight_ids.erase(id);
          for (auto& [key, _] : pend->seqs)
            if (auto c = sm.inflight_seqs.find(key); c != sm.inflight_seqs.end() && --c->second.n == 0) sm.inflight_seqs.erase(c);
          wake.swap(sm.waiting);
        }
        pend->done(std::move(out));
        for (auto& f : wake) f();
      };
  // Proposed under pub_mu: entries enter the log in the order their ids were claimed. The
  // callback takes pub_mu itself, so on a stopped group it runs only after the unlock.
  bool proposed = rep->group->try_propose(std::move(data), settled, std::move(admit));
  lk.unlock();
  if (!proposed) settled(raft::Result{raft::ProposeStatus::stopped, 0, 0, 0});
}

std::optional<Result<json::value>> Replication::Impl::stream_admin(const auth::Principal& who, const std::string& op, const std::string& name,
                                                                   const json::object& cfg, const json::object& req) {
  using Out = Result<json::value>;
  auto ok = [] { return Out(json::value(json::object{{"ok", true}})); };
  auto finish = [&](Result<void> r) { return r ? ok() : Out(std::unexpected(r.error())); };
  auto manage = [&](const std::string& what) -> std::optional<Out> {
    bool allowed = who.can_manage(what);
    log::audit(who.name, op, what, allowed);
    if (allowed) return std::nullopt;
    return Out(err(Errc::forbidden, std::format("{} is not permitted to {} {}", who.name, op, what)));
  };
  auto meta_op = [&](json::object v) {
    return wait([&](Replication::Done d) {
      if (!meta_sm.is_leader) return d(std::unexpected(not_leader_error("the cluster metadata", meta_sm.leader, client_addr(meta_sm.leader))));
      meta->propose(json::serialize(v), [d, self = shared_from_this()](const raft::Result& res) {
        if (res.ok()) d({});
        else d(std::unexpected(write_error("the cluster metadata", res, self->client_addr(res.leader))));
      });
    });
  };
  if (op == "stream.create" && jsonu::num<std::uint32_t>(cfg, "replicas", 1) > 1) {
    if (auto no = manage(name)) return no;
    auto c = StreamConfig::from_json(cfg);
    if (!c) return Out(std::unexpected(c.error()));
    if (c->replicas != voters().size())
      return Out(err(Errc::invalid_argument, std::format("replicas must equal the cluster's replica count ({})", voters().size())));
    // Everything that could fail on the replicas is checked here: they must all succeed.
    if (!Partitioners::instance().contains(c->partitioner)) return Out(err(Errc::invalid_argument, "unknown partitioner: " + c->partitioner));
    if (!storage::StorageBackends::instance().contains(c->storage)) return Out(err(Errc::invalid_argument, "unknown storage backend: " + c->storage));
    if (c->storage != "file") return Out(err(Errc::invalid_argument, "replicated streams use the file storage backend"));
    if (c->subjects.empty()) c->subjects = {name};
    if (auto s = broker.stream(name)) {
      if (!find_stream(name)) return Out(err(Errc::already_exists, "stream " + name + " already exists (not replicated)"));
      if (s->config().to_json() == c->to_json()) return ok();
      return Out(err(Errc::already_exists, "stream " + name + " already exists with a different configuration"));
    }
    auto count = broker.streams().size();
    if (auto max = broker.config().max_streams; max && count >= max) return Out(err(Errc::limit_exceeded, "max_streams reached"));
    if (auto t = broker.tenants().owner_of(name); !t.empty()) {
      std::uint64_t n = 0;
      for (auto& x : broker.streams()) n += x->config().name.starts_with(t + ".");
      if (auto q = broker.tenants().check(t, "streams", n); !q) return Out(std::unexpected(q.error()));
    }
    if (auto r = meta_op(json::object{{"op", "stream.create"}, {"config", c->to_json()}}); !r) return Out(std::unexpected(r.error()));
    // The stream's own group still has to elect its first leader; wait for it, so that a
    // publish right after the create finds one.
    for (int i = 0; i < 100; ++i) {
      if (auto rep = find_stream(name); rep && (rep->sm->serving() || (rep->sm->leader && rep->sm->leader != o.id))) break;
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    return ok();
  }
  if (op == "group.reset_offset" || op == "group.delete") {
    auto group = jsonu::str(req, "group");
    if (op == "group.reset_offset") {
      auto stream = jsonu::str(req, "stream");
      auto rep = find_stream(stream);
      if (!rep) return std::nullopt;
      if (auto no = manage(group)) return no;
      auto& s = *rep->sm->s;
      if (!rep->sm->serving()) return Out(std::unexpected(stream_not_leader(stream, *rep)));
      auto p = jsonu::num<std::uint32_t>(req, "partition");
      if (p >= s.partition_count()) return Out(err(Errc::invalid_argument, "partition out of range"));
      std::uint64_t off;
      auto to = jsonu::str(req, "to");
      if (to == "earliest") off = s.start_offset(p);
      else if (to == "latest") off = s.end_offset(p);
      else if (req.contains("timestamp_ms")) {
        auto at = s.offset_for_timestamp(p, jsonu::num<std::int64_t>(req, "timestamp_ms"));
        if (!at) return Out(std::unexpected(at.error()));
        off = *at;
      } else off = jsonu::num<std::uint64_t>(req, "offset");
      std::string d;
      Writer w(d);
      w.u8(kSCommit);
      w.str(group);
      w.varint(p);
      w.varint(off);
      return finish(wait([&](Replication::Done done) { propose_stream(rep, std::move(d), std::move(done)); }));
    }
    bool any = false;
    std::optional<Error> elsewhere;
    for (auto& stream : broker.groups().streams_of(group)) {
      auto rep = find_stream(stream);
      if (!rep) continue;
      if (!any) {
        if (auto no = manage(group)) return no;
        if (broker.groups().has_members(group)) return Out(err(Errc::conflict, "group has active members"));
      }
      any = true;
      std::string d;
      Writer w(d);
      w.u8(kSDropGroup);
      w.str(group);
      if (auto r = wait([&](Replication::Done done) { propose_stream(rep, std::move(d), std::move(done)); }); !r) elsewhere = r.error();
    }
    if (!any) return std::nullopt;
    // led by another node: repeat the call there (what was led here is done)
    if (elsewhere) return Out(std::unexpected(*elsewhere));
    if (!broker.groups().streams_of(group).empty()) return std::nullopt;  // offsets on local streams remain
    return ok();
  }
  auto rep = name.empty() ? nullptr : find_stream(name);
  if (!rep) return std::nullopt;
  if (op == "stream.delete") {
    if (auto no = manage(name)) return no;
    return finish(meta_op(json::object{{"op", "stream.delete"}, {"name", name}}));
  }
  if (op == "stream.purge") {
    if (auto no = manage(name)) return no;
    auto& s = *rep->sm->s;
    if (s.config().deny_purge) return Out(err(Errc::forbidden, "stream has deny_purge set"));
    if (!rep->sm->serving()) return Out(std::unexpected(stream_not_leader(name, *rep)));
    std::string d;
    Writer w(d);
    w.u8(kSTruncate);
    w.varint(s.partition_count());
    for (std::uint32_t p = 0, n = s.partition_count(); p < n; ++p) {
      w.varint(p);
      w.varint(s.end_offset(p));
    }
    return finish(wait([&](Replication::Done done) { propose_stream(rep, std::move(d), std::move(done)); }));
  }
  if (op == "stream.update") {
    if (auto no = manage(name)) return no;
    auto c = StreamConfig::from_json(cfg);
    if (!c) return Out(std::unexpected(c.error()));
    auto cur = rep->sm->s->config();
    if (c->subjects.empty()) c->subjects = {name};
    if (!cfg.contains("replicas")) c->replicas = cur.replicas;
    if (c->replicas != cur.replicas) return Out(err(Errc::invalid_argument, "replicas cannot change; create a new stream"));
    if (c->storage != cur.storage) return Out(err(Errc::invalid_argument, "storage backend cannot change"));
    if (c->partitions < cur.partitions) return Out(err(Errc::invalid_argument, "partition count can only increase (key ordering would break)"));
    if (!Partitioners::instance().contains(c->partitioner)) return Out(err(Errc::invalid_argument, "unknown partitioner: " + c->partitioner));
    std::string d;
    Writer w(d);
    w.u8(kSConfig);
    w.str(json::serialize(c->to_json()));
    return finish(wait([&](Replication::Done done) { propose_stream(rep, std::move(d), std::move(done)); }));
  }
  // A queue may have the same name: say which with "kind" (a queue is meant by default).
  if (op == "replication.transfer" && (jsonu::str(req, "kind") == "stream" || !find(name))) {
    if (auto no = manage(name)) return no;
    auto to = jsonu::num<std::uint64_t>(req, "to", 0);
    auto v = voters();
    if (!to || std::find(v.begin(), v.end(), to) == v.end()) return Out(err(Errc::invalid_argument, "to must be a replica id"));
    if (!rep->sm->is_leader) return Out(std::unexpected(stream_not_leader(name, *rep)));
    rep->group->transfer_leadership(to);
    return ok();
  }
  if (op == "stream.producers" || op == "stream.lookup") {
    if (!rep->sm->serving()) return Out(std::unexpected(stream_not_leader(name, *rep)));  // others may lag behind
    return std::nullopt;
  }
  return std::nullopt;
}

bool Replication::is_replicated_stream(const std::string& stream) const { return impl_->find_stream(stream) != nullptr; }

std::optional<Error> Replication::stream_refusal(const std::string& stream) const {
  auto rep = impl_->find_stream(stream);
  if (!rep || rep->sm->serving()) return std::nullopt;
  return impl_->stream_not_leader(stream, *rep);
}

std::optional<Error> Replication::group_refusal(const std::vector<std::string>& streams) const {
  std::optional<Error> first;
  std::set<std::uint64_t> leaders;
  std::string names;
  for (auto& s : streams) {
    auto rep = impl_->find_stream(s);
    if (!rep) continue;
    names += (names.empty() ? "" : ", ") + s;
    if (auto l = rep->sm->leader.load()) leaders.insert(l);
    if (!first && !rep->sm->serving()) first = impl_->stream_not_leader(s, *rep);
  }
  if (first && leaders.size() > 1)
    return Error{Errc::conflict, "the replicated streams " + names + " are led by different replicas and one group needs one coordinator: use a "
                                 "group per stream, or bring them together with replication.transfer"};
  return first;
}

void Replication::publish_stream(const std::string& stream, std::vector<Message> ms, std::optional<std::uint32_t> partition, StreamDone done,
                                 std::function<bool()> admit) {
  auto rep = impl_->find_stream(stream);
  if (!rep) return done(err(Errc::not_found, "unknown replicated stream " + stream));
  impl_->publish_stream(rep, std::move(ms), partition, std::move(done), std::move(admit));
}

void Replication::commit_offset(const std::string& group, const std::string& stream, std::uint32_t partition, std::uint64_t offset,
                                std::uint64_t generation, const std::string& member, Done done) {
  auto rep = impl_->find_stream(stream);
  if (!rep) return done(err(Errc::not_found, "unknown replicated stream " + stream));
  if (!rep->sm->serving()) return done(std::unexpected(impl_->stream_not_leader(stream, *rep)));
  if (partition >= rep->sm->s->partition_count()) return done(err(Errc::invalid_argument, "partition out of range"));
  if (auto c = impl_->broker.groups().check_commit(group, stream, partition, generation, member); !c) return done(std::unexpected(c.error()));
  std::string d;
  Writer w(d);
  w.u8(kSCommit);
  w.str(group);
  w.varint(partition);
  w.varint(offset);
  impl_->propose_stream(rep, std::move(d), std::move(done));
}

std::uint64_t Replication::max_follower_lag() const {
  std::uint64_t worst = 0;
  auto add = [&](const raft::GroupStatus& st) {
    // A follower that is down is not waited for: slowing producers would not help it.
    for (auto& p : st.peers)
      if (p.active && p.id != st.id) worst = std::max(worst, p.lag);
  };
  std::lock_guard lk(impl_->mu);
  for (auto& [_, rep] : impl_->queues) add(rep->group->status());
  for (auto& [_, rep] : impl_->streams) add(rep->group->status());
  return worst;
}

json::object Replication::status() const {
  auto p = auth::Principal::allow_all("replication");
  auto r = impl_->admin(&p, json::object{{"op", "replication.status"}});
  if (r && *r && (*r)->is_object()) return (*r)->as_object();
  return {};
}

}  // namespace rstratix
