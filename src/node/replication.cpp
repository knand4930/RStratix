#include "rstratix/node/replication.hpp"

#include <fcntl.h>
#include <unistd.h>

#include <boost/asio/steady_timer.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/io_context.hpp>
#include <algorithm>
#include <array>
#include <atomic>
#include <charconv>
#include <condition_variable>
#include <cstring>
#include <filesystem>
#include <format>
#include <fstream>
#include <future>
#include <mutex>
#include <optional>
#include <set>
#include <thread>

#include "rstratix/auth/auth.hpp"
#include "rstratix/common/bytes.hpp"
#include "rstratix/common/clock.hpp"
#include "rstratix/common/durable_file.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/raft/group.hpp"
#include "rstratix/raft/storage.hpp"
#include "rstratix/storage/capture.hpp"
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

// The address goes to every replica and is kept: only what a connection can be made to.
bool is_host_port(std::string_view a) {
  auto colon = a.rfind(':');
  if (colon == std::string_view::npos || !colon || a.find_first_of(", =\t\r\n\"") != std::string_view::npos) return false;
  auto port = a.substr(colon + 1);
  unsigned n = 0;
  auto [end, ec] = std::from_chars(port.data(), port.data() + port.size(), n);
  return ec == std::errc{} && end == port.data() + port.size() && n > 0 && n < 65536;
}

constexpr std::uint64_t kMetaGroup = 1;
constexpr std::uint64_t kQueueGroupBase = 1000;  // queue / stream group id = metadata index + base
enum : std::uint8_t { kToPublish = 1, kToTruncate = 2, kToPurge = 3, kToTxn = 4, kToMirror = 5, kToMirrorEnd = 6, kToPromote = 7 };  // requests to the leader of some partitions
enum : std::uint8_t { kPublish = 1, kSettle = 2, kRetry = 3, kTxn = 4, kPurge = 5 };
enum : std::uint8_t { kSPublish = 1, kSCommit = 2, kSDropGroup = 3, kSTruncate = 4, kSConfig = 5, kSTxn = 6, kSMirror = 7, kSMirrorEnd = 8 };  // stream groups
constexpr std::uint8_t kStreamManifest = 1;
constexpr std::uint8_t kManifest = 0xFF;  // snapshot = manifest; data is pulled in chunks
constexpr std::uint64_t kFetchReq = 1, kFetchResp = 2, kStreamFetchReq = 3, kStateReq = 4, kAddress = 5, kAskReq = 6, kAskResp = 7, kPartReq = 8, kTxnAskReq = 9, kLevelReq = 10, kRebalance = 11, kDefsReq = 12, kSpare = 13, kNews = 14;  // transport side channels
// What the entries of the logs may contain. The metadata group keeps the level that every
// replica confirmed; it only rises, and an entry is written once it has at least the entry's
// level. A replica that finds an entry it does not know stops that group instead of skipping
// it, and applies it once a newer version runs. Versions before 0.19 skip.
// 2: changing and emptying queues, shared exchanges and definitions (0.18).
// 3: the level itself, queues and streams on some of the nodes (0.19).
// 4: copies of another cluster's streams, and the links that keep them (0.19).
constexpr std::uint64_t kEntryLevel = 4, kMirrorLevel = 4;
[[noreturn]] void unknown_entry(const std::string& what, const std::string& kind) {
  throw std::runtime_error(std::format("{} has an entry of a kind this version does not know ({}): install the version of the other nodes. Nothing is skipped or lost", what, kind));
}
constexpr std::uint64_t kCaughtUp = 2'000;  // entries a replica may be behind and still count as up to date
constexpr std::size_t kMaxReplicas = 9;
constexpr std::uint64_t kPartGroupStep = 1ull << 40;  // group ids of a stream's other leaders
constexpr int kForwarders = 16;
constexpr std::int64_t kRebalanceMs = 600'000;  // how long one request to share the leaderships lasts
constexpr std::uint32_t kQueueTarget = ~0u;  // in a request to a leader: the name is a queue's

// How far a queue, or a group of a stream, has applied the cluster's transactions: they
// come in the order of the transaction log. Part of the replicated state, so that what is
// sent again after a failover is skipped by every copy alike. (The log's group, offset.)
using TxnMark = std::pair<std::uint64_t, std::uint64_t>;
struct TxnBatch {
  std::uint64_t log = 0, upto = 0;
  std::vector<std::uint64_t> txns;  // of each message
};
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

// ------------------------------------------------------------------ payloads written once
// Large payloads of a publish entry go into the files of the queue or the partitions when the
// entry is written, not only when it is decided (storage::Log::write_block).
struct Blocks final : raft::BlockSink {
  static constexpr std::size_t kPayload = 1024;       // smaller ones are not worth a place of their own
  std::function<storage::PartitionStore*(std::uint32_t)> store;
  bool stream = false;
  bool enabled = true;  // off: nothing new, but what the log names is still found
  std::map<std::uint64_t, std::vector<Placed>> at;  // entries that are not applied yet
  std::set<std::uint32_t> written, used;

  std::vector<Piece> pieces(const std::string& d) override {
    if (!enabled || d.size() < kPayload) return {};
    std::vector<Piece> out;
    try {
      Reader r(d);
      auto op = r.u8();
      bool txn = stream ? op == kSTxn : op == kTxn;
      if (!txn && op != (stream ? std::uint8_t{kSPublish} : std::uint8_t{kPublish})) return {};
      if (stream) r.svarint(), r.varint();
      if (txn) r.varint(), r.varint();
      for (auto n = r.varint(); n; --n) {
        if (txn) r.varint();
        auto part = stream ? static_cast<std::uint32_t>(r.varint()) : 0;
        auto s = skip_message(r);
        if (s.size() < kPayload) continue;
        out.push_back({part, static_cast<std::size_t>(s.data() - d.data()), s.size()});
      }
    } catch (const DecodeError&) {
      return {};  // apply() says what is wrong with it
    }
    std::erase_if(out, [&](auto& p) {
      auto* s = store(p.part);  // none: a partition whose creation has not been applied here yet
      return !s || !s->keeps_blocks();
    });
    return out;
  }
  storage::Block write(std::uint32_t part, std::span<const std::string_view> ps, std::uint64_t index) override {
    written.insert(part), used.insert(part);
    return store(part)->write_block(ps, index);
  }
  void read(std::uint32_t part, const storage::Block& b, std::uint64_t index, std::string& out) override {
    auto* s = store(part);
    if (!s) throw std::runtime_error(std::format("partition {} is missing", part));
    used.insert(part);
    s->read_block(b, index, out);
  }
  void start_flush() override {
    for (auto p : written) store(p)->start_block_flush();
  }
  void flush() override {
    for (auto p : written) store(p)->flush_blocks();
    written.clear();
  }
  void placed(std::uint64_t index, std::vector<Placed> ps) override { at[index] = std::move(ps); }
  void dropped_from(std::uint64_t index) override { at.erase(at.lower_bound(index), at.end()); }
  void release(std::uint64_t upto) override {
    at.erase(at.begin(), at.upper_bound(upto));
    if (std::exchange(started, true)) {
      for (auto p : used) store(p)->release_blocks(upto);
      return;
    }
    // The first call comes when the log has been read: what it does not name is not needed.
    for (std::uint32_t p = 0;; ++p) {
      auto* s = store(p);
      if (!s) break;
      if (mine(p)) s->release_blocks(upto);
    }
  }
  bool started = false;
  std::function<bool(std::uint32_t)> mine = [](std::uint32_t) { return true; };

  // While an entry is applied: where the payload at `pos` of it is.
  struct Cursor {
    std::vector<Placed> ps;
    std::size_t i = 0;
    storage::PayloadAt take(std::size_t pos) {
      while (i < ps.size() && ps[i].at < pos) ++i;
      return i < ps.size() && ps[i].at == pos ? ps[i].where : storage::PayloadAt{};
    }
  };
  Cursor applying(std::uint64_t index) {
    Cursor c;
    if (auto it = at.find(index); it != at.end()) c.ps = std::move(it->second), at.erase(it);
    return c;
  }
};

// ------------------------------------------------------------------ groups that not every node belongs to
// A node that holds no copy of a queue or stream has it open all the same, empty: its group is
// silent there, as on a node that waits to be added. Requests are answered as by any other
// replica that does not lead. Who leads comes from the leader itself, once a second (kNews).
struct Outside {
  static constexpr std::int64_t kFreshMs = 5'000;
  std::atomic<bool> shell{false};         // open without a copy, and no leader has written to it
  std::atomic<std::int64_t> told_ms{0};   // when a leader last said that this node is not in the group (monotonic)
  std::atomic<std::int64_t> since_ms{0};  // since when it has been saying so
  std::atomic<std::uint64_t> told_term{0};
  std::function<void()> on_lead;          // this node leads now and has applied everything
  std::filesystem::path mark;             // a file that says "shell" across a restart
  std::mutex mu;
  std::vector<std::uint64_t> voters, learners;  // as told (mu)
  bool told() const {
    auto t = told_ms.load();
    return t && mono_us() / 1000 - t < kFreshMs;
  }
  bool outside() const { return shell || told(); }
  void contact() {  // a leader writes to this node: it is a replica
    told_ms = 0;
    if (!shell.exchange(false)) return;
    std::error_code ec;
    std::filesystem::remove(mark, ec);
  }
};

// ------------------------------------------------------------------ one replicated queue
struct QueueSM final : raft::StateMachine {
  Outside out;
  std::string name;
  std::shared_ptr<Queue> q;
  std::unique_ptr<Blocks> once = std::make_unique<Blocks>();
  raft::BlockSink* blocks() override { return once->store ? once.get() : nullptr; }
  std::uint64_t apply_seq = 0;  // the queue sequence the next publish entry starts at
  TxnMark txn_mark{0, 0};
  std::map<std::uint64_t, std::vector<std::uint64_t>> txn_seqs;  // raft index -> sequences (mu); kTxnApplied: skipped
  std::mutex mu;
  std::map<std::uint64_t, std::uint64_t> firsts;  // raft index -> first sequence (publish)
  std::atomic<std::uint64_t> term{0}, ready_term{0};
  std::atomic<bool> is_leader{false};
  std::atomic<std::uint64_t> leader{0};
  std::shared_ptr<std::atomic<bool>> serves = std::make_shared<std::atomic<bool>>(false);  // serving(), for the queue
  std::map<std::uint64_t, std::size_t> purged;  // raft index -> jobs removed (mu)
  std::uint64_t self = 0;
  std::function<std::vector<std::uint64_t>()> peers;  // every replica id
  // Pulls one chunk [from, until) from `peer` (nullopt on failure / timeout).
  std::function<std::optional<Queue::Chunk>(std::uint64_t peer, std::uint64_t from, std::uint64_t until, std::uint64_t have)> fetch;
  std::atomic<std::uint64_t> resyncs{0}, resync_items{0};
  std::atomic<bool> stopping{false};
  // The copy named by the installed snapshot: done (`synced`), or still to be completed. At
  // startup it waits for the first use instead of blocking the caller, which is the thread
  // that learns about replicas added while this node was down.
  std::uint64_t copy_source = 0, copy_until = 0;
  std::atomic<bool> synced{true}, started{false};
  std::filesystem::path marker;  // names the last copy that was completed

  void ensure_synced() {
    if (synced) return;
    resync(copy_source, copy_until);
    q->flush();
    try {
      write_durable(marker, std::format("{} {}\n", copy_source, copy_until));
    } catch (const std::exception& e) {
      log::warn("{}", e.what());  // without it the copy is only checked once more
    }
    synced = true;
  }
  bool copy_complete(std::uint64_t source, std::uint64_t until) const {
    std::ifstream in(marker);
    std::uint64_t s = 0, u = 0;
    return in >> s >> u && s == source && u == until && q->next_seq() >= until;
  }

  void apply(const raft::Entry& e) override {
    ensure_synced();
    if (e.data.empty()) return;  // leader no-op
    Reader r(e.data);
    auto op = r.u8();
    if (op == kPublish || op == kTxn) {
      TxnMark mark;
      if (op == kTxn) mark.first = r.varint(), mark.second = r.varint();
      auto n = r.varint();
      std::vector<Message> ms;
      std::vector<std::uint64_t> seqs;
      std::vector<storage::PayloadAt> at;
      auto placed = once->applying(e.index);
      ms.reserve(n);
      for (std::uint64_t i = 0; i < n; ++i) {
        auto txn = op == kTxn ? r.varint() : 0;
        auto m = decode_message(r);
        auto where = placed.take(e.data.size() - r.remaining() - m.payload.size());
        bool take = op != kTxn || TxnMark{mark.first, txn} > txn_mark;
        if (op == kTxn) seqs.push_back(take ? apply_seq + ms.size() : Replication::kTxnApplied);
        if (take && !placed.ps.empty()) at.push_back(where);
        if (take) ms.push_back(std::move(m));
      }
      n = ms.size();
      if (op == kTxn) txn_mark = std::max(txn_mark, mark);
      auto first = apply_seq;
      auto local = q->next_seq();
      if (apply_seq + n <= local) {
        // already stored before a restart: Raft replays entries after the snapshot
      } else if (apply_seq < local) {
        auto skip = local - apply_seq;
        ms.erase(ms.begin(), ms.begin() + static_cast<std::ptrdiff_t>(skip));
        q->apply_publish(std::move(ms), at.empty() ? std::span<const storage::PayloadAt>{} : std::span<const storage::PayloadAt>(at).subspan(skip));
      } else {
        if (apply_seq > local)
          log::emit(log::Level::error, "replication", "queue copy is missing messages before a replicated publish",
                    {{"queue", name}, {"expected", std::to_string(apply_seq)}, {"local", std::to_string(local)}});
        first = q->apply_publish(std::move(ms), at);
      }
      apply_seq = first + n;
      std::lock_guard lk(mu);
      if (op == kTxn) {
        txn_seqs[e.index] = std::move(seqs);
        while (txn_seqs.size() > 1'000) txn_seqs.erase(txn_seqs.begin());
        return;
      }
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
    } else if (op == kPurge) {
      Queue::Purge p;
      p.upto = r.varint();
      p.keep.resize(r.varint());
      std::uint64_t at = 0;
      for (auto& k : p.keep) k = at += r.varint();
      auto n = q->apply_purge(p);
      std::lock_guard lk(mu);
      purged[e.index] = n;
      while (purged.size() > 1'000) purged.erase(purged.begin());
    } else {
      unknown_entry("queue " + name, std::to_string(op));
    }
  }
  // The snapshot is a manifest (source replica, next sequence): cheap to take, never
  // holds queue data. A replica that installs it pulls the data in bounded chunks.
  std::string snapshot() override {
    ensure_synced();
    std::string s;
    Writer w(s);
    w.u8(kManifest);
    w.varint(self);
    w.varint(apply_seq);
    w.varint(txn_mark.first);
    w.varint(txn_mark.second);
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
    if (r.remaining()) txn_mark.first = r.varint(), txn_mark.second = r.varint();
    apply_seq = until;
    synced = source == self || copy_complete(source, until);  // our own snapshot: the local copy is authoritative
    copy_source = source;
    copy_until = until;
    if (started) ensure_synced();
  }
  // Brings this copy in line with the cluster up to `until`, chunk by chunk, from any
  // replica that has it. Sequences already stored travel as numbers only.
  void resync(std::uint64_t source, std::uint64_t until) {
    auto pos = q->first_seq();
    std::vector<std::uint64_t> order;
    auto sources = [&] {  // replicas may come and go meanwhile
      order = {source};
      for (auto p : peers())
        if (p != source && p != self) order.push_back(p);
    };
    sources();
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
        if (++failures % order.size() == 0) {
          std::this_thread::sleep_for(std::chrono::milliseconds(std::min<std::size_t>(2000, 100 * failures)));
          sources();
        }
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
    if (l) out.contact();
    *serves = serving();
    // Consumers attached here would go on receiving jobs they cannot settle any more, and
    // if this node leads again later, their jobs would be stuck until ack_wait.
    if (was && !is_leader) q->release_all();
    if (l && l != self) ensure_synced();
  }
  void on_term_start(std::uint64_t t, bool leading) override {
    ensure_synced();
    if (leading) ready_term = t;
    *serves = serving();
    if (leading && out.on_lead) out.on_lead();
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
  Outside out;
  std::string name;
  Broker* broker = nullptr;
  std::shared_ptr<Stream> s;
  std::unique_ptr<Blocks> once = std::make_unique<Blocks>();
  raft::BlockSink* blocks() override { return once->store ? once.get() : nullptr; }
  std::uint64_t self = 0;
  // Of the stream's `count` groups, this is number `index`: it holds the partitions with
  // p % count == index. Number 0 also holds the configuration and the consumer groups.
  std::uint32_t index = 0, count = 1;
  std::shared_ptr<std::mutex> cfg_mu = std::make_shared<std::mutex>();  // of all its groups
  std::function<std::vector<std::uint64_t>()> peers;
  struct Chunk {
    std::uint64_t start = 0, to = 0;  // the peer's first offset; the messages cover [from, to)
    std::vector<Message> ms;
  };
  std::function<std::optional<Chunk>(std::uint64_t peer, std::uint32_t p, std::uint64_t from, std::uint64_t until)> fetch;

  // ---- strand state
  std::vector<std::uint64_t> next;  // per partition: where the next publish entry goes
  TxnMark txn_mark{0, 0};
  std::uint64_t promoted = 0;       // a copy of another cluster's stream: entries of older epochs come too late
  std::uint64_t source = 0;         // replica that took the installed snapshot
  std::atomic<bool> synced{true}, started{false}, stopping{false};
  std::map<std::uint64_t, std::vector<std::uint64_t>> results;  // raft index -> offsets, leader only
  // While a backup is being captured the transaction log keeps what is done; removed later.
  bool keep = false;
  std::map<std::uint32_t, std::uint64_t> kept;

  std::atomic<bool> is_leader{false};
  std::atomic<bool> led{false};  // a leader was known at some time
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
    if (op == kSPublish || op == kSTxn) {
      auto ts = r.svarint();
      auto dups = r.varint();
      TxnMark mark;
      if (op == kSTxn) mark.first = r.varint(), mark.second = r.varint();
      auto n = r.varint();
      struct Batch {
        std::vector<Message> first;
        std::vector<std::size_t> second;
        std::vector<storage::PayloadAt> at;
      };
      std::map<std::uint32_t, Batch> by;
      auto placed = once->applying(e.index);
      for (std::uint64_t i = 0; i < n; ++i) {
        auto txn = op == kSTxn ? r.varint() : 0;
        auto p = static_cast<std::uint32_t>(r.varint());
        auto m = decode_message(r);
        auto where = placed.take(e.data.size() - r.remaining() - m.payload.size());
        if (op == kSTxn && TxnMark{mark.first, txn} <= txn_mark) continue;
        auto& g = by[p];
        if (!placed.ps.empty()) g.at.push_back(where);
        g.first.push_back(std::move(m));
        g.second.push_back(i);
      }
      if (op == kSTxn) txn_mark = std::max(txn_mark, mark);
      std::vector<std::uint64_t> offsets(n, Replication::kTxnApplied);
      if (!by.empty()) grow(by.rbegin()->first + 1);
      for (auto& [p, g] : by) {
        auto& [ms, idx, at] = g;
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
        s->apply_publish(p, std::span<Message>(ms).subspan(local - first), ts,
                         at.empty() ? std::span<const storage::PayloadAt>{} : std::span<const storage::PayloadAt>(at).subspan(local - first));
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
        auto upto = r.varint();
        if (keep) kept[p] = std::max(kept[p], upto);
        else s->apply_truncate(p, upto);
      }
    } else if (op == kSConfig) {
      apply_config(r.str());
    } else if (op == kSMirror) {
      apply_mirror(e, r);
    } else if (op == kSMirrorEnd) {
      promoted = std::max(promoted, r.varint());
    } else {
      unknown_entry("stream " + name, std::to_string(op));
    }
  }
  // Decided from the log alone, so that every copy decides the same, also in a replay.
  void apply_mirror(const raft::Entry& e, Reader& r) {
    auto epoch = r.varint();
    auto p = static_cast<std::uint32_t>(r.varint());
    auto from = r.varint(), to = r.varint();
    std::vector<Message> ms(r.varint());
    for (auto& m : ms) m = decode_message(r);
    bool ok = epoch >= promoted && from == next_of(p) && to >= from;
    if (ok) {
      grow(p + 1);
      next_of(p) = to;
      auto local = s->end_offset(p);
      if (from > local) pull(p, from), local = from;
      if (to > local) {  // else: stored before a restart
        std::erase_if(ms, [&](auto& m) { return m.offset < local; });
        s->apply_mirror(p, std::move(ms), to);
      }
    }
    if (is_leader) results[e.index] = {ok ? to : Replication::kTxnApplied};
  }
  // The groups of a stream do not wait for each other: records of a new partition can come
  // before the change that added it.
  void grow(std::uint32_t n) {
    if (n <= s->partition_count()) return;
    std::lock_guard lk(*cfg_mu);
    auto cfg = s->config();
    if (n <= cfg.partitions) return;
    cfg.partitions = n;
    if (auto u = broker->update_stream(cfg, true); !u) throw std::runtime_error("adding partitions: " + u.error().message);
  }
  void apply_config(const std::string& text) {
    std::lock_guard lk(*cfg_mu);
    boost::system::error_code ec;
    auto v = json::parse(text, ec);
    if (ec || !v.is_object()) return;
    auto cfg = StreamConfig::from_json(v.as_object());
    if (!cfg || cfg->to_json() == s->config().to_json()) return;
    // An old change replayed after a restart may ask for fewer partitions than the copy
    // already has; the later one that added them follows in the log.
    if (cfg->partitions < s->partition_count()) return;
    if (cfg->epoch < s->config().epoch) return;  // from before a promotion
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
    w.str(index ? std::string() : json::serialize(s->config().to_json()));
    w.varint(s->duplicates());
    next.resize(std::max<std::size_t>(next.size(), s->partition_count()), 0);
    w.varint(next.size());
    for (auto o : next) w.varint(o);
    auto offs = index ? std::vector<GroupCoordinator::StoredOffset>{} : broker->groups().offsets_of(name);
    w.varint(offs.size());
    for (auto& o : offs) {
      w.str(o.group);
      w.varint(o.partition);
      w.varint(o.offset);
    }
    auto ps = s->producers();
    std::erase_if(ps, [&](auto& p) { return p.partition % count != index; });
    w.varint(ps.size());
    for (auto& p : ps) {
      w.str(p.producer);
      w.varint(p.partition);
      w.varint(p.sequence);
      w.varint(p.offset);
      w.svarint(p.ts);
    }
    w.varint(txn_mark.first);
    w.varint(txn_mark.second);
    w.varint(promoted);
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
    for (std::size_t p = next.size(); p-- > 0;)
      if (next[p]) {
        grow(static_cast<std::uint32_t>(p + 1));
        break;
      }
    std::vector<GroupCoordinator::StoredOffset> offs(r.varint());
    for (auto& o : offs) {
      o.group = r.str();
      o.partition = static_cast<std::uint32_t>(r.varint());
      o.offset = r.varint();
    }
    if (!index) broker->groups().replace_offsets(name, offs);
    std::vector<Stream::ProducerState> ps(r.varint());
    for (auto& p : ps) {
      p.producer = r.str();
      p.partition = static_cast<std::uint32_t>(r.varint());
      p.sequence = r.varint();
      p.offset = r.varint();
      p.ts = r.svarint();
    }
    if (r.remaining()) txn_mark.first = r.varint(), txn_mark.second = r.varint();
    if (r.remaining()) promoted = r.varint();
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
    auto sources = [&] {  // replicas may come and go meanwhile
      order.clear();
      if (source && source != self) order.push_back(source);
      for (auto x : peers())
        if (x != source && x != self) order.push_back(x);
    };
    sources();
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
        if (++failures % order.size() == 0) {
          std::this_thread::sleep_for(std::chrono::milliseconds(std::min<std::size_t>(1000, 50 * failures)));
          sources();
        }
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
    if (l) led = true, out.contact();
    is_leader = role == raft::Role::leader;
    if (was && !is_leader) {
      results.clear();
      if (!index) broker->groups().drop_members(name);  // they join again at the new leader
    }
    if (l && l != self) ensure_synced();
  }
  void on_term_start(std::uint64_t t, bool leading) override {
    ensure_synced();
    if (leading) ready_term = t;
    if (leading && out.on_lead) out.on_lead();
  }
};

struct StreamReplica {
  std::uint64_t group_id = 0;
  std::unique_ptr<StreamSM> sm;
  std::unique_ptr<raft::Group> group;
  // A stream with several leaders: this is its first group, these are the others.
  std::vector<std::shared_ptr<StreamReplica>> more;
  std::uint32_t leaders() const { return static_cast<std::uint32_t>(more.size()) + 1; }
};
// The group that holds partition p.
std::shared_ptr<StreamReplica> group_of(const std::shared_ptr<StreamReplica>& s, std::uint32_t p) {
  auto k = p % s->leaders();
  return k ? s->more[k - 1] : s;
}
std::string label(const StreamReplica& r) { return r.sm->index ? std::format("{} (partitions {} of {})", r.sm->name, r.sm->index, r.sm->count) : r.sm->name; }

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
  std::atomic<std::uint64_t> leader{0}, term{0}, ready_term{0};
  bool serving() const { return is_leader && ready_term == term; }
  void on_term_start(std::uint64_t t, bool leading) override {
    if (leading) ready_term = t;
  }
  void apply(const raft::Entry& e) override;
  std::string snapshot() override;
  void restore(const std::string& data) override;
  void on_role_change(raft::Role role, raft::NodeId l, std::uint64_t t) override {
    term = t;
    is_leader = role == raft::Role::leader;
    leader = l;
  }
};

struct Replication::Impl : std::enable_shared_from_this<Replication::Impl> {
  Broker& broker;
  ReplicationOptions o;
  // serve: chunk requests of other replicas. Not on raftp, where a replica that is itself
  // resynchronising may keep every thread waiting for its own chunks.
  // metap: the metadata group alone. Copies that wait for a replica may hold every thread of
  // raftp, and it is the metadata that tells them about new replicas.
  // forward: writes that came to another replica than the partition's leader. In order for
  // each group of a stream: its requests share a strand.
  std::unique_ptr<Pool> net, raftp, metap, serve, forward;
  std::vector<asio::strand<asio::io_context::executor_type>> forwards;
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
    std::vector<std::uint64_t> voters;  // first members of its group (empty: created before 0.17)
    std::vector<std::uint64_t> members;  // the nodes that are to hold it (empty: all)
    bool moved = false;                  // `members` changed: whoever has nothing of the group is added by its leader
    bool on(std::uint64_t id) const { return members.empty() || std::ranges::find(members, id) != members.end(); }
  };
  // "q:<queue>" / "s:<stream>" -> what the metadata group says exists
  std::map<std::string, Resource> meta_state;
  // Exchanges that every node has, with their bindings (mu).
  struct SharedExchange {
    json::object config;
    std::vector<json::object> bindings;
  };
  std::map<std::string, SharedExchange> shared_exchanges;
  bool shares(const std::string& exchange) const {
    std::lock_guard lk(mu);
    return shared_exchanges.contains(exchange);
  }
  bool can_bind_locked(const json::object& binding) const {  // to what every node has
    auto kind = jsonu::str(binding, "kind"), to = jsonu::str(binding, "destination");
    return kind == "exchange" ? shared_exchanges.contains(to) : meta_state.contains(key(kind == "stream", to));
  }
  void forget_destination_locked(const std::string& kind, const std::string& name) {
    for (auto& [_, x] : shared_exchanges)
      std::erase_if(x.bindings, [&](auto& b) { return jsonu::str(b, "kind") == kind && jsonu::str(b, "destination") == name; });
  }
  // Tenants and schemas, once an administrator made the cluster share them (definitions.share).
  // The metadata group's copies are used on its strand only; the broker's follow them.
  TenantStore shared_tenants{""};
  SchemaRegistry shared_schemas{""};
  std::atomic<bool> shares_definitions{false};
  // While sharing is being switched on, no node may change its own definitions: the change
  // would be missing in what is shared, and its schema id could be given out twice.
  std::mutex defs_mu;            // held while a node of its own changes them
  std::int64_t defs_held = 0;    // until then (ms)
  static constexpr std::int64_t kHoldMs = 60'000;
  // Also across a restart: the end of the log that this node has read may be older than the
  // moment the sharing began. The file says until when they are held, or "shared".
  bool was_sharing = false;
  std::filesystem::path sharing_file() const { return std::filesystem::path(o.dir) / "definitions-state"; }
  void note_sharing(const std::string& what) const {
    try {
      write_durable(sharing_file(), what);
    } catch (const std::exception& e) {
      log::emit(log::Level::error, "replication", "cannot note that the cluster shares its tenants and schemas", {{"error", e.what()}});
    }
  }
  // Whether this node has what the cluster decided: not when it is new here or lost its disk.
  // Without a leader, one that has a log goes by that.
  bool knows_cluster() const {
    auto st = meta->status();
    if (!st.leader) return st.last_index > 0;
    return st.commit > 0 && st.applied >= st.commit;
  }
  json::object hold_definitions(bool hold) {
    std::lock_guard lk(defs_mu);
    if (was_sharing) return own_definitions();
    defs_held = hold ? now_ms() + kHoldMs : 0;
    std::error_code ec;
    if (hold) note_sharing(std::to_string(defs_held));
    else std::filesystem::remove(sharing_file(), ec);
    return own_definitions();
  }
  void set_sharing() {
    std::lock_guard lk(defs_mu);
    shares_definitions = true;
    if (std::exchange(was_sharing, true)) return;
    note_sharing("shared");
  }
  void load_sharing() {
    std::ifstream in(sharing_file());
    std::string s;
    if (!(in >> s)) return;
    std::lock_guard lk(defs_mu);
    if (s == "shared") was_sharing = true;
    else std::from_chars(s.data(), s.data() + s.size(), defs_held);
  }
  std::map<std::uint64_t, Result<json::value>> outcomes;  // on the leader, by log index, until the request takes it (mu)
  json::object own_definitions() const { return {{"tenants", broker.tenants().definitions()}, {"schemas", broker.schemas().definitions()}}; }
  void show_definitions();
  std::optional<Result<json::value>> definitions_admin(const auth::Principal& who, const std::string& op, const json::object& req);
  void show_exchanges();  // makes the broker's shared exchanges the ones above
  std::optional<Result<json::value>> exchange_admin(const auth::Principal& who, const std::string& op, const std::string& name,
                                                    const json::object& cfg, const json::object& req);
  static std::string key(bool stream, const std::string& name) { return (stream ? "s:" : "q:") + name; }
  std::atomic<bool> running{false};
  // ---- membership (mem_mu is taken last, never while waiting)
  struct Member {
    std::string raft, client;
    bool runtime = false;  // added at run time: these addresses, not the configuration's
  };
  mutable std::mutex mem_mu;
  std::map<std::uint64_t, Member> members;  // the wanted replicas
  std::map<std::uint64_t, std::uint64_t> introduced;  // unknown replicas that told their address -> their epoch
  std::uint64_t epoch = 0;                  // changes made at run time (0: the configuration's list)
  std::vector<std::uint64_t> base_voters;   // members of groups that do not record their first ones
  std::atomic<bool> meta_up{false};
  std::thread keeper;
  std::mutex keeper_mu;
  std::condition_variable keeper_cv;
  void load_base_voters();
  std::map<std::uint64_t, Member> member_list() const {
    std::lock_guard lk(mem_mu);
    return members;
  }
  json::object members_json() const;
  void catch_up(const raft::Group& g, const std::string& what, const std::function<bool()>& complete);
  void set_members(std::uint64_t e, const json::object& list);
  bool move_group(raft::Group& g, const std::string& what, const std::vector<std::uint64_t>& members);
  void keep_members();
  // ---- which nodes hold what (Resource::members)
  std::map<std::uint64_t, std::string> zones;  // as each node says (mem_mu)
  std::unique_ptr<asio::steady_timer> news_timer;
  std::vector<std::uint64_t> members_of(bool stream, const std::string& name) const {
    {
      std::lock_guard lk(mu);
      if (auto it = meta_state.find(key(stream, name)); it != meta_state.end() && !it->second.members.empty()) return it->second.members;
    }
    return voters();
  }
  void tell_news(std::uint64_t only, bool hello);
  void on_news(std::uint64_t from, std::string_view bytes);
  void news_loop(bool first);
  Result<std::vector<std::uint64_t>> pick(std::size_t n, const std::vector<std::uint64_t>& keep, const std::string& skip, bool all_of_keep = false) const;
  Result<std::vector<std::uint64_t>> place_new(const json::object& req, std::size_t n, const std::string& what = {});
  // Chosen for something new whose entry is not applied yet (mu): the next choice counts it.
  struct Chosen {
    std::vector<std::uint64_t> on;
    std::size_t groups = 1;
    std::int64_t at_ms = 0;
  };
  std::map<std::string, Chosen> chosen;
  std::mutex choose_mu;  // before mu
  void fix_places();
  void leave_groups();
  std::optional<Result<json::value>> place_admin(const auth::Principal& who, const std::string& op, const json::object& req);
  std::optional<std::uint64_t> applied_on(std::uint64_t peer, std::uint64_t gid);
  std::optional<Result<json::value>> member_admin(const auth::Principal& who, const std::string& op, const json::object& req);
  json::object members_info() const;
  bool commit_meta(const json::object& entry);  // keeper thread: gives up when the node stops
  // ---- what every replica understands (see kEntryLevel)
  // The tests let a node pose as an older version, never as a newer one.
  const std::uint64_t own_level = [] {
    auto* e = std::getenv("RSTRATIX_TEST_FEATURE_LEVEL");
    return e ? std::min<std::uint64_t>(kEntryLevel, std::strtoull(e, nullptr, 10)) : kEntryLevel;
  }();
  std::atomic<std::uint64_t> cluster_level{0};  // 0: versions before 0.19 were among them, or not agreed yet
  std::map<std::uint64_t, std::uint64_t> told_level;  // keeper thread: confirmed by each replica on its present connection
  void set_level(std::uint64_t level) {
    if (level > own_level)
      throw std::runtime_error(std::format("this cluster uses feature level {}, and this version knows only up to {}: install the version of the other nodes", level, own_level));
    if (level <= cluster_level) return;
    cluster_level = level;
    log::emit(log::Level::info, "replication", "every replica runs a version with this feature level", {{"level", std::to_string(level)}});
  }
  std::uint64_t level_of(std::uint64_t id, int tenths);  // 0: no answer, or a version before 0.18
  std::uint64_t known_level(std::uint64_t id);           // keeper thread
  void agree_level();
  // ---- spare nodes (mem_mu): fresh ones that offer to take the place of a dead replica
  struct Spare {
    std::string raft, client;
    std::uint64_t level = 0;
    std::int64_t heard_ms = 0;  // monotonic
  };
  std::map<std::uint64_t, Spare> spares;
  std::map<std::uint64_t, std::int64_t> down_since;  // on the metadata leader (mem_mu, monotonic ms)
  std::atomic<std::uint64_t> replaced{0};
  void offer_spare();
  void on_spare(std::uint64_t from, std::string_view bytes);
  void replace_dead(bool settled);
  // chunk transfer requests in flight (this node pulling)
  std::mutex fetch_mu;
  std::map<std::uint64_t, std::shared_ptr<std::promise<std::string>>> fetches;
  std::atomic<std::uint64_t> next_fetch{1};
  std::atomic<int> patience{30};  // tenths of a second to wait for a chunk
  std::atomic<std::uint64_t> chunks_served{0}, bytes_served{0};

  // Requests of other services (Replication::ask), waiting for their answers.
  std::map<std::uint64_t, std::function<void(std::optional<std::string>)>> asked;  // fetch_mu
  std::array<std::shared_ptr<Replication::Request>, 2> asked_here;  // per service (fetch_mu)
  // Gives up after the timeout, and early when the link is down: requests and answers are
  // lost with it.
  void watch(std::uint64_t id, std::uint64_t replica, std::shared_ptr<asio::steady_timer> timer, std::chrono::steady_clock::time_point began,
             std::chrono::milliseconds timeout) {
    timer->expires_after(std::min<std::chrono::milliseconds>(timeout, std::chrono::milliseconds(200)));
    timer->async_wait([weak = weak_from_this(), id, replica, timer, began, timeout](boost::system::error_code) {
      auto self = weak.lock();
      if (!self) return;
      {
        std::lock_guard lk(self->fetch_mu);
        if (!self->asked.contains(id)) return;
      }
      auto waited = std::chrono::steady_clock::now() - began;
      bool down = waited > std::chrono::milliseconds(500) && self->transport && !self->transport->connected(replica);
      if (!self->running || waited >= timeout || down) return self->answered(id, std::nullopt);
      self->watch(id, replica, timer, began, timeout);
    });
  }
  void answered(std::uint64_t id, std::optional<std::string> a) {
    std::function<void(std::optional<std::string>)> cb;
    {
      std::lock_guard lk(fetch_mu);
      auto it = asked.find(id);
      if (it == asked.end()) return;
      cb = std::move(it->second);
      asked.erase(it);
    }
    cb(std::move(a));  // its timer finds nothing to do (cancelling it from here would be a race)
  }

  // One request on a side channel; the reply body, or nullopt on failure or timeout.
  std::optional<std::string> request(std::uint64_t peer, std::uint64_t channel, const std::function<void(Writer&)>& body, int tenths = 0) {
    // Requests and answers are lost with a connection. A chunk normally takes milliseconds,
    // so the wait begins short; it grows to 30 s for a link that really is that slow.
    bool adapt = tenths == 0;
    if (adapt) tenths = patience;
    int waited = 0;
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
      for (int i = 0; i < tenths && running && !ok; ++i) {
        waited = i + 1;
        ok = f.wait_for(std::chrono::milliseconds(100)) == std::future_status::ready;
        if (!ok && i >= 10 && !transport->connected(peer)) break;  // it is down: ask another one
      }
    }
    {
      std::lock_guard lk(fetch_mu);
      fetches.erase(id);
    }
    if (adapt && ok) patience = std::clamp(waited * 4, 30, 300);
    else if (adapt && waited == tenths) patience = std::min(300, tenths * 2);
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
  // How far this node's copy of a group is: applied means the data is here, not only the log.
  void serve_state(std::uint64_t gid, Writer& w) {
    std::shared_ptr<QueueReplica> q;
    std::shared_ptr<StreamReplica> s;
    {
      std::lock_guard lk(mu);
      for (auto& [_, rep] : queues)
        if (rep->group_id == gid) q = rep;
      for (auto& [_, home] : streams)
        for (std::uint32_t k = 0; k < home->leaders(); ++k)
          if (auto rep = group_of(home, k); rep->group_id == gid) s = rep;
    }
    raft::Group* g = gid == kMetaGroup ? (meta_up ? meta.get() : nullptr) : q ? q->group.get() : s ? s->group.get() : nullptr;
    if (!g || (s && (!s->sm->synced || s->sm->out.outside())) || (q && (!q->sm->synced || q->sm->out.outside()))) return w.u8(1);
    // A new leader has first to apply what its predecessor confirmed.
    if (gid == kMetaGroup ? meta_sm.is_leader && !meta_sm.serving() : q ? q->sm->is_leader && !q->sm->serving() : s->sm->is_leader && !s->sm->serving()) return w.u8(1);
    auto st = g->status();
    if (st.stopped) return w.u8(1);
    w.u8(0);
    w.varint(st.applied);
  }
  void serve_stream_chunk(Reader& r, Writer& w) {
    auto rep = find_stream(r.str());
    auto p = static_cast<std::uint32_t>(r.varint());
    auto from = r.varint(), until = r.varint();
    if (!rep || p >= rep->sm->s->partition_count() || group_of(rep, p)->sm->out.outside()) return w.u8(1);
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

  // A node that was down while the replicas changed does not know the new ones, and cannot
  // answer them: a connection carries messages one way. So every replica tells the others
  // where it listens. Only news counts: a node with an older list is not believed.
  std::string own_address() const {
    std::string s;
    Writer w(s);
    std::lock_guard lk(mem_mu);
    auto it = members.find(o.id);
    if (!epoch || it == members.end() || it->second.raft.empty()) return {};
    w.varint(epoch);
    w.str(it->second.raft);
    return s;
  }
  void learn_address(std::uint64_t from, std::string_view bytes) {
    std::string addr;
    try {
      Reader r(bytes);
      auto e = r.varint();
      addr = r.str();
      std::lock_guard lk(mem_mu);
      if (e <= epoch || !is_host_port(addr)) return;
      introduced[from] = e;
    } catch (const std::exception&) {
      return;
    }
    if (transport->add_peer(from, addr))
      log::emit(log::Level::info, "replication", "a replica this node did not know has introduced itself", {{"replica", std::to_string(from)}, {"address", addr}});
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
    if (channel == kAddress) return learn_address(from, bytes);
    if (channel == kSpare) return on_spare(from, bytes);
    if (channel == kNews) {
      if (serve)
        asio::post(serve->io, [weak = weak_from_this(), from, text = std::string(bytes)] {
          if (auto self = weak.lock(); self && self->running) self->on_news(from, text);
        });
      return;
    }
    if (channel == kRebalance) {
      rebalance_until = now_ms() + kRebalanceMs;
      keeper_cv.notify_all();
      return;
    }
    if (channel == kLevelReq) {
      if (bytes.size() < 8 || !transport) return;
      std::string out(bytes.substr(0, 8));
      Writer(out).varint(own_level);
      transport->send_raw(from, kFetchResp, out);
      return;
    }
    if (channel == kDefsReq) {
      if (bytes.size() < 9 || !transport) return;
      transport->send_raw(from, kFetchResp, std::string(bytes.substr(0, 8)) + json::serialize(hold_definitions(bytes[8] != 0)));
      return;
    }
    if (channel == kPartReq) return on_part_request(from, bytes);
    if (channel == kAskReq || channel == kAskResp || channel == kTxnAskReq) {
      if (bytes.size() < 8) return;
      std::uint64_t id;
      std::memcpy(&id, bytes.data(), 8);
      std::string body(bytes.substr(8));
      if (channel == kAskResp) return answered(id, std::move(body));
      std::shared_ptr<Replication::Request> h;
      {
        std::lock_guard lk(fetch_mu);
        h = asked_here[channel == kTxnAskReq];
      }
      if (h && *h)
        (*h)(std::move(body), [weak = weak_from_this(), from, id](std::string a) {
          auto self = weak.lock();
          if (!self || !self->running || !self->transport) return;
          std::string out;
          Writer(out).fixed(id);
          self->transport->send_raw(from, kAskResp, out + a);
        });
      return;
    }
    if ((channel != kFetchReq && channel != kStreamFetchReq && channel != kStateReq) || !serve) return;
    asio::post(serve->io, [self = shared_from_this(), from, channel, req = std::string(bytes)] {
      std::string out;
      Writer w(out);
      try {
        Reader r(req);
        auto id = r.fixed<std::uint64_t>();
        w.fixed(id);
        if (channel == kStateReq) {
          self->serve_state(r.varint(), w);
        } else if (channel == kStreamFetchReq) {
          self->serve_stream_chunk(r, w);
        } else if (auto rep = self->find(r.str()); !rep || !rep->sm->synced || rep->sm->out.outside()) {  // an unfinished copy may hold jobs that are settled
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

  Impl(Broker& b, ReplicationOptions opts) : broker(b), o(std::move(opts)) {
    meta_sm.r = this;
    for (auto& [id, a] : o.peers) members[id].raft = a;
    members[o.id];
    for (auto& [id, a] : o.clients)
      if (auto it = members.find(id); it != members.end()) it->second.client = a;
  }

  // The wanted replicas.
  std::vector<raft::NodeId> voters() const {
    std::lock_guard lk(mem_mu);
    std::vector<raft::NodeId> v;
    for (auto& [id, _] : members) v.push_back(id);
    return v;
  }
  // First members of a new resource's group: the replicas that already have the metadata.
  json::array first_voters() const {
    json::array a;
    auto want = voters();
    for (auto v : meta->status().voters)
      if (std::ranges::find(want, v) != want.end()) a.push_back(v);
    return a;
  }
  // `first`: the group's first members. A node that is not one of them starts with none
  // and learns them from the leader.
  // `waits`: it has nothing of the group yet, and is to be added by the leader if at all.
  raft::GroupOptions group_opts(std::uint64_t gid, const std::string& sub, const std::vector<std::uint64_t>& first, bool waits = false) const {
    raft::GroupOptions g;
    g.group_id = gid;
    g.raft.id = o.id;
    g.raft.voters = first.empty() ? base_voters : first;
    if (waits || std::ranges::find(g.raft.voters, o.id) == g.raft.voters.end()) g.raft.voters.clear();
    g.manage_peers = false;  // one transport for all groups: keep_members() looks after it
    g.raft.election_ticks = o.election_ticks;
    g.raft.safe_rejoin = true;  // a replica that lost its disk never votes before catching up
    g.dir = (std::filesystem::path(o.dir) / sub).string();
    g.fsync = o.fsync;
    g.crypt = o.crypt;
    g.tick_ms = o.tick_ms;
    g.compact_every = o.compact_every;
    g.compact_tail = o.compact_tail;
    return g;
  }
  std::string client_addr(std::uint64_t id) const {
    {
      std::lock_guard lk(mem_mu);
      if (auto it = members.find(id); it != members.end()) return it->second.client;
    }
    auto it = o.clients.find(id);  // a replica being removed may still lead
    return it == o.clients.end() ? std::string() : it->second;
  }
  std::shared_ptr<QueueReplica> find(const std::string& name) const {
    std::lock_guard lk(mu);
    auto it = queues.find(name);
    return it == queues.end() ? nullptr : it->second;
  }
  // Every group of every stream.
  std::vector<std::shared_ptr<StreamReplica>> stream_groups() const {
    std::vector<std::shared_ptr<StreamReplica>> out;
    std::lock_guard lk(mu);
    for (auto& [_, home] : streams)
      for (std::uint32_t k = 0; k < home->leaders(); ++k) out.push_back(group_of(home, k));
    return out;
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
    if (res.stream) open_stream(res);
    else open_queue(res);
  }
  void close(bool stream, const std::string& name) {
    if (stream) close_stream(name);
    else close_queue(name);
  }

  // Whether the group has nothing here and waits for its leader; notes it for the next start.
  bool prepare_group(Outside& out, const Resource& res, const std::string& sub) {
    auto dir = std::filesystem::path(o.dir) / sub;
    out.mark = dir / "shell";
    out.on_lead = [weak = weak_from_this(), placed = !res.members.empty()] {
      auto self = weak.lock();
      if (placed && self && self->serve)
        asio::post(self->serve->io, [weak] {
          if (auto me = weak.lock(); me && me->running) me->tell_news(0, false);
        });
    };
    bool waits = std::filesystem::exists(out.mark);
    if (!waits && !std::filesystem::exists(dir) && (res.moved || !res.on(o.id))) {
      std::filesystem::create_directories(dir);
      write_durable(out.mark.string(), "\n");
      waits = true;
    }
    out.shell = waits;
    return waits;
  }
  static std::string stream_dir(std::uint64_t gid, std::uint32_t k) { return k ? std::format("s-{}.{}", gid, k) : std::format("s-{}", gid); }
  void open_stream(const Resource& res);
  void close_stream(const std::string& name, bool moved = false);
  void publish_stream(const std::shared_ptr<StreamReplica>& rep, std::vector<Message> ms, std::optional<std::uint32_t> partition,
                      Replication::StreamDone done, std::function<bool()> admit, bool forward = false);
  // Messages of one group, partitions chosen; on its leader.
  void publish_part(const std::shared_ptr<StreamReplica>& rep, std::vector<Message> ms, std::vector<std::uint32_t> parts,
                    Replication::StreamDone done, std::function<bool()> admit, std::optional<TxnBatch> txn = {});
  // Transaction messages on the leader of their queue: stored whatever its limits say.
  void publish_txn_jobs(const std::shared_ptr<QueueReplica>& rep, std::vector<Message> ms, TxnBatch txn, Replication::StreamDone done);
  // Asks the leader of a group; the answer's body, or an error.
  void to_leader(const std::shared_ptr<StreamReplica>& rep, std::uint8_t op, const std::function<void(Writer&)>& body,
                 std::function<void(Result<std::string>)> cb) {
    auto to = rep->sm->is_leader ? 0 : rep->sm->leader.load();
    if (!to || to == o.id) return cb(std::unexpected(stream_not_leader(rep->sm->name, *rep)));
    to_node(to, rep->sm->index, rep->sm->name, op, body, std::move(cb));
  }
  void to_node(std::uint64_t to, std::uint32_t index, const std::string& name, std::uint8_t op, const std::function<void(Writer&)>& body,
               std::function<void(Result<std::string>)> cb);
  void on_part_request(std::uint64_t from, std::string_view bytes);
  void truncate(const std::shared_ptr<StreamReplica>& home, const std::vector<std::pair<std::uint32_t, std::uint64_t>>& upto, Replication::Done done);
  void purge_part(const std::shared_ptr<StreamReplica>& rep, Replication::Done done);
  void propose_mirror(const std::shared_ptr<StreamReplica>& rep, std::string entry, Replication::Done done);
  void promote(const std::shared_ptr<StreamReplica>& home, Replication::Done done);  // on its leader
  std::map<std::string, json::object> fed_links;  // mu: metadata state
  void balance();
  void balance_all();
  std::atomic<std::int64_t> rebalance_until{0};  // replicas.rebalance was asked for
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
  void open_queue(const Resource& res) {
    auto& name = res.name;
    auto& cfgj = res.config;
    auto gid = res.group;
    auto cfg = QueueConfig::from_json(cfgj);
    if (find(name)) {  // open already: a change of its settings
      if (auto q = broker.queue(name); cfg && q && q->config().to_json() != cfg->to_json())
        if (auto u = broker.update_queue(*cfg); !u)
          log::emit(log::Level::error, "replication", "cannot change replicated queue copy", {{"queue", name}, {"error", u.error().message}});
      return;
    }
    if (!cfg) {
      log::emit(log::Level::error, "replication", "invalid replicated queue configuration", {{"queue", name}, {"error", cfg.error().message}});
      return;
    }
    auto c = broker.create_queue(*cfg);
    // Settings changed while this node was down, or it stopped before it had stored them.
    if (!c && c.error().code == Errc::already_exists) c = broker.update_queue(*cfg);
    if (!c) {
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
    rep->sm->once->enabled = o.write_once;
    rep->sm->once->store = [q](std::uint32_t p) { return p ? nullptr : q->store(); };
    rep->sm->marker = std::filesystem::path(o.dir) / std::format("q-{}", gid) / "copied";
    std::weak_ptr<Impl> wself = weak_from_this();
    rep->sm->peers = [wself, name] {
      auto self = wself.lock();
      return self ? self->members_of(false, name) : std::vector<std::uint64_t>{};
    };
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
        },
        [serves = rep->sm->serves] { return serves->load(); });
    auto dir = std::format("q-{}", gid);
    bool waits = prepare_group(rep->sm->out, res, dir);
    rep->group = std::make_unique<raft::Group>(raftp->io.get_executor(), *transport, group_opts(gid, dir, res.voters, waits), *rep->sm);
    rep->sm->started = true;
    {
      std::lock_guard lk(mu);
      queues[name] = rep;
    }
    log::emit(log::Level::info, "replication", "replicated queue open", {{"queue", name}, {"group", std::to_string(gid)},
                                                                         {"replicas", std::to_string(res.members.empty() ? voters().size() : res.members.size())}});
  }
  // `moved`: the queue goes on elsewhere, only the copy here goes away.
  void close_queue(const std::string& name, bool moved = false) {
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
    if (!moved) return (void)broker.delete_queue(name);
    if (auto r = broker.empty_copy(false, name); !r) throw std::runtime_error("queue " + name + ": " + r.error().message);
  }

  static std::string encode_settle(const std::vector<std::uint64_t>& seqs) {
    std::string s;
    Writer w(s);
    w.u8(kSettle);
    w.varint(seqs.size());
    for (auto x : seqs) w.varint(x);
    return s;
  }

  // Whether every replica in reach understands entries of level `need`. Versions before 0.18 do not
  // answer. One that is down is taken to be of the same version (management calls only).
  // One that did confirm it and is silent now is in trouble, not old.
  // Once the metadata group has the level, nobody has to be asked, and one that is down has
  // confirmed it before. `need` above 2 is refused until then.
  std::set<std::uint64_t> level_seen;  // defs_mu
  Result<void> level_reached(const std::string& op, std::uint64_t need = 2) {
    if (cluster_level >= need) return {};
    if (need > 2)
      return err(Errc::conflict, std::format("{} needs feature level {} and the cluster has {}: every replica must run a version that has it and be up once (`rsxctl replicas`)", op, need, cluster_level.load()));
    for (auto id : voters()) {
      if (id == o.id || !transport || !transport->connected(id)) continue;
      auto a = request(id, kLevelReq, [](Writer&) {}, 20);
      std::uint64_t level = 0;
      try {
        if (a) level = Reader(*a).varint();
      } catch (const std::exception&) {
      }
      {
        std::lock_guard lk(defs_mu);
        if (level >= need) level_seen.insert(id);
        else if (a) level_seen.erase(id);
        else if (level_seen.contains(id) && transport->connected(id)) return err(Errc::unavailable, std::format("replica {} did not answer, nothing was changed; retry", id));
      }
      if (level < need && transport->connected(id))
        return err(Errc::conflict, std::format("{} needs version 0.18 or later on every replica; replica {} did not confirm it", op, id));
    }
    return {};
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

static std::vector<std::uint64_t> ids_of(const json::object& o, const char* key) {
  std::vector<std::uint64_t> out;
  if (auto* a = o.if_contains(key); a && a->is_array())
    for (auto& x : a->get_array())
      if (x.is_number()) out.push_back(x.to_number<std::uint64_t>());
  return out;
}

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
    Replication::Impl::Resource res{cfg, e.index + kQueueGroupBase, stream, jsonu::str(cfg, "name"), ids_of(v, "voters"), ids_of(v, "members")};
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
      r->forget_destination_locked(stream ? "stream" : "queue", name);
    }
    if (live) r->close(stream, name);
    else dropped.emplace(stream, name);
  } else if (op == "queue.update") {
    auto cfg = jsonu::obj(v, "config");
    Replication::Impl::Resource res;
    {
      std::lock_guard lk(r->mu);
      auto it = r->meta_state.find(Replication::Impl::key(false, jsonu::str(cfg, "name")));
      // another group: deleted and created again since the change was asked for
      if (it == r->meta_state.end() || it->second.group != jsonu::num<std::uint64_t>(v, "group", 0)) return;
      it->second.config = cfg;
      res = it->second;
    }
    if (live) r->open(res);
  } else if (op == "place") {  // other nodes are to hold it; its leader makes it so
    Replication::Impl::Resource res;
    {
      std::lock_guard lk(r->mu);
      auto it = r->meta_state.find(Replication::Impl::key(jsonu::str(v, "kind") == "stream", jsonu::str(v, "name")));
      if (it == r->meta_state.end() || it->second.group != jsonu::num<std::uint64_t>(v, "group", 0)) return;
      it->second.members = ids_of(v, "members");
      it->second.moved = true;
      it->second.config["replicas"] = jsonu::num<std::uint32_t>(v, "replicas", 0);
      res = it->second;
    }
    if (live) r->open(res);
    r->keeper_cv.notify_all();
  } else if (op == "exchange.put") {
    auto cfg = jsonu::obj(v, "config");
    {
      std::lock_guard lk(r->mu);
      if (!r->shared_exchanges.try_emplace(jsonu::str(cfg, "name"), Replication::Impl::SharedExchange{cfg, {}}).second) return;
    }
    if (auto c = ExchangeConfig::from_json(cfg); c && live) r->broker.put_shared_exchange(*c, {});
  } else if (op == "exchange.delete") {
    auto name = jsonu::str(v, "name");
    {
      std::lock_guard lk(r->mu);
      if (!r->shared_exchanges.erase(name)) return;
      r->forget_destination_locked("exchange", name);
    }
    if (live) r->show_exchanges();
  } else if (op == "exchange.bind" || op == "exchange.unbind") {
    auto name = jsonu::str(v, "exchange");
    auto b = jsonu::obj(v, "binding");
    bool add = op == "exchange.bind";
    {
      std::lock_guard lk(r->mu);
      auto it = r->shared_exchanges.find(name);
      if (it == r->shared_exchanges.end()) return;
      auto& all = it->second.bindings;
      if (!add) {
        if (!std::erase(all, b)) return;
      } else {
        if (!r->can_bind_locked(b) || std::ranges::find(all, b) != all.end()) return;
        all.push_back(b);
      }
    }
    if (auto x = Binding::from_json(b); x && live) r->broker.bind_shared(name, *x, add);
  } else if (op == "definitions.share") {
    if (r->shares_definitions) return;
    r->shared_tenants.replace(jsonu::obj(v, "tenants"));
    r->shared_schemas.replace(jsonu::obj(v, "schemas"));
    r->set_sharing();
    if (live) r->show_definitions();
  } else if (op == "define") {
    if (!r->shares_definitions) return;
    auto req = jsonu::obj(v, "request");
    auto at = jsonu::num<std::int64_t>(v, "at", 0);
    auto out = Broker::change_definitions(r->shared_tenants, r->shared_schemas, req, at);
    if (live && out) {
      std::size_t purged = 0;
      if (jsonu::str(req, "op") == "tenant.delete" && jsonu::boolean(req, "purge", false)) purged = r->broker.purge_tenant(jsonu::str(req, "name"));
      if (auto here = Broker::change_definitions(r->broker.tenants(), r->broker.schemas(), req, at); !here)
        log::emit(log::Level::error, "replication", "cannot change a definition on this node", {{"error", here.error().message}});
      if (purged) out->as_object()["purged_resources"] = purged;
    }
    if (is_leader) {
      std::lock_guard lk(r->mu);
      r->outcomes.insert_or_assign(e.index, std::move(out));
      if (r->outcomes.size() > 256) r->outcomes.erase(r->outcomes.begin());  // nobody asked: the leadership moved
    }
  } else if (op == "federation.link") {
    auto* l = v.if_contains("link");
    std::lock_guard lk(r->mu);
    if (l && l->is_object()) r->fed_links[jsonu::str(v, "name")] = l->get_object();
    else r->fed_links.erase(jsonu::str(v, "name"));
  } else if (op == "replicas") {
    r->set_members(jsonu::num<std::uint64_t>(v, "epoch", 0), jsonu::obj(v, "replicas"));
  } else if (op == "level") {
    r->set_level(jsonu::num<std::uint64_t>(v, "level", 0));
  } else {
    unknown_entry("the cluster metadata", op);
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
    if (r->stale(res)) {
      if (res.moved || !res.members.empty()) (void)r->broker.empty_copy(res.stream, res.name);  // stopped while it gave its copy away
      else r->discard(res.stream, res.name);
    }
    r->open(res);
  }
  // What the backup that this node was made from did not hold (ops::make_new_cluster).
  auto without = std::filesystem::path(r->o.dir) / "without";
  if (std::ifstream in(without); in) {
    for (std::string x; std::getline(in, x);) {
      std::lock_guard lk(r->mu);
      if (x.size() > 2 && !r->meta_state.contains(x)) dropped.emplace(x[0] == 's', x.substr(2));
    }
  }
  // A crash between applying a deletion and removing the files leaves them behind.
  for (auto& [stream, name] : dropped) r->discard(stream, name);
  dropped.clear();
  std::error_code ec;
  std::filesystem::remove(without, ec);
  r->show_exchanges();
  r->show_definitions();
  r->broker.cluster_part(Broker::kMetadata, true);
}

std::string MetaSM::snapshot() {
  json::array a;
  std::lock_guard lk(r->mu);
  for (auto& [_, res] : r->meta_state) {
    json::object o{{"config", res.config}, {"group", res.group}};
    if (res.stream) o["kind"] = "stream";
    if (!res.voters.empty()) o["voters"] = json::array(res.voters.begin(), res.voters.end());
    if (!res.members.empty()) o["members"] = json::array(res.members.begin(), res.members.end());
    if (res.moved) o["moved"] = true;
    a.push_back(std::move(o));
  }
  // The plain list, which older versions read, for as long as nothing else was ever used.
  if (!r->epoch && r->shared_exchanges.empty() && !r->shares_definitions && !r->cluster_level) return json::serialize(a);
  json::object all{{"resources", std::move(a)}};
  if (r->cluster_level) all["level"] = r->cluster_level.load();
  if (r->epoch) all["epoch"] = r->epoch, all["replicas"] = r->members_json();
  if (!r->shared_exchanges.empty()) {
    json::array xs;
    for (auto& [_, x] : r->shared_exchanges) xs.push_back(json::object{{"config", x.config}, {"bindings", json::array(x.bindings.begin(), x.bindings.end())}});
    all["exchanges"] = std::move(xs);
  }
  if (!r->fed_links.empty()) {
    json::object ls;
    for (auto& [n, l] : r->fed_links) ls[n] = l;
    all["links"] = std::move(ls);
  }
  if (r->shares_definitions) all["definitions"] = json::object{{"tenants", r->shared_tenants.definitions()}, {"schemas", r->shared_schemas.definitions()}};
  return json::serialize(all);
}

void MetaSM::restore(const std::string& data) {
  json::array a, xs;
  json::object ls;
  std::uint64_t level = 0;
  try {
    auto v = json::parse(data);
    if (v.is_object()) {
      auto& o = v.as_object();
      level = jsonu::num<std::uint64_t>(o, "level", 0);
      if (level > r->own_level) r->set_level(level);  // throws
      r->set_members(jsonu::num<std::uint64_t>(o, "epoch", 0), jsonu::obj(o, "replicas"));
      a = o.at("resources").as_array();
      ls = jsonu::obj(o, "links");
      if (auto* x = o.if_contains("exchanges")) xs = x->as_array();
      if (auto* x = o.if_contains("definitions")) {
        r->shared_tenants.replace(jsonu::obj(x->as_object(), "tenants"));
        r->shared_schemas.replace(jsonu::obj(x->as_object(), "schemas"));
        r->set_sharing();
      }
    } else {
      a = v.as_array();
    }
  } catch (...) {
    if (level > r->own_level) throw;
    return;
  }
  r->set_level(level);
  std::map<std::string, Replication::Impl::Resource> next;
  for (auto& x : a) {
    auto& o = x.as_object();
    auto cfg = jsonu::obj(o, "config");
    Replication::Impl::Resource res{cfg, jsonu::num<std::uint64_t>(o, "group", 0), jsonu::str(o, "kind") == "stream", jsonu::str(cfg, "name"), ids_of(o, "voters"),
                                          ids_of(o, "members"), jsonu::boolean(o, "moved", false)};
    next[Replication::Impl::key(res.stream, res.name)] = std::move(res);
  }
  std::map<std::string, Replication::Impl::SharedExchange> exchanges;
  for (auto& x : xs) {
    auto& o = x.as_object();
    auto& e = exchanges[jsonu::str(jsonu::obj(o, "config"), "name")];
    e.config = jsonu::obj(o, "config");
    for (auto& b : o.at("bindings").as_array()) e.bindings.push_back(b.as_object());
  }
  std::vector<Replication::Impl::Resource> gone;
  {
    std::lock_guard lk(r->mu);
    for (auto& [k, res] : r->meta_state)  // another group = deleted and created again meanwhile
      if (auto it = next.find(k); it == next.end() || it->second.group != res.group) gone.push_back(res);
    r->meta_state = next;
    r->shared_exchanges = std::move(exchanges);
    r->fed_links.clear();
    for (auto& [n, l] : ls)
      if (l.is_object()) r->fed_links[std::string(n)] = l.get_object();
  }
  if (!live) return;
  for (auto& g : gone) r->close(g.stream, g.name);
  for (auto& [_, res] : next) r->open(res);
  r->show_exchanges();
  r->show_definitions();
}

void Replication::Impl::show_definitions() {
  if (!shares_definitions) return;
  json::object now{{"tenants", shared_tenants.definitions()}, {"schemas", shared_schemas.definitions()}};
  auto before = own_definitions();
  if (before == now) return;
  // What this node had before the cluster shared them is kept in a file, once.
  auto file = std::filesystem::path(o.dir) / "definitions-before-sharing.json";
  bool any = !jsonu::obj(before, "tenants").empty() || !jsonu::obj(jsonu::obj(before, "schemas"), "subjects").empty();
  if (any && !std::filesystem::exists(file)) {
    try {
      write_durable(file.string(), json::serialize(before));
    } catch (const std::exception& e) {
      log::emit(log::Level::error, "replication", "cannot keep a copy of this node's own tenants and schemas", {{"error", e.what()}});
    }
  }
  broker.tenants().replace(now.at("tenants").as_object());
  broker.schemas().replace(now.at("schemas").as_object());
}

namespace {
// Adds b's definitions to a's. What both have must be the same.
void merge_definitions(json::object& a, const json::object& b, std::uint64_t node, std::vector<std::string>& conflicts) {
  auto add = [&](json::object& to, const json::object& from, const std::string& what) {
    for (auto& kv : from) {
      if (auto* x = to.if_contains(kv.key()); !x) to[kv.key()] = kv.value();
      else if (*x != kv.value()) conflicts.push_back(std::format("{} {} differs on replica {}", what, std::string(kv.key()), node));
    }
  };
  auto plain = [](json::object ts) {  // when it was created does not matter
    for (auto& kv : ts) kv.value().as_object()["created_ms"] = 0;
    return ts;
  };
  auto mine = plain(a.at("tenants").as_object());
  add(mine, plain(b.at("tenants").as_object()), "tenant");
  for (auto& kv : b.at("tenants").as_object())
    if (!a.at("tenants").as_object().contains(kv.key())) a.at("tenants").as_object()[kv.key()] = kv.value();
  auto& s = a.at("schemas").as_object();
  auto& t = b.at("schemas").as_object();
  add(s.at("compatibility").as_object(), jsonu::obj(t, "compatibility"), "compatibility of schema subject");
  add(s.at("max_versions").as_object(), jsonu::obj(t, "max_versions"), "max_versions of schema subject");
  // Ids are stored in messages: one id must mean one schema.
  std::map<std::uint64_t, std::string> ids;
  auto id = [](const json::value& v) { return jsonu::num<std::uint64_t>(v.as_object(), "id", 0); };
  auto text = [](const json::value& v, const std::string& subject) {
    auto& o = v.as_object();
    return std::format("{}\n{}\n{}\n{}", subject, jsonu::num<std::uint32_t>(o, "version", 0), jsonu::boolean(o, "deleted", false), jsonu::str(o, "schema"));
  };
  auto& subjects = s.at("subjects").as_object();
  for (auto& kv : subjects)
    for (auto& v : kv.value().as_array()) ids[id(v)] = text(v, std::string(kv.key()));
  for (auto& kv : jsonu::obj(t, "subjects")) {
    std::string subject(kv.key());
    std::set<std::uint64_t> known;
    if (auto* x = subjects.if_contains(subject))
      for (auto& v : x->as_array()) known.insert(id(v));
    std::set<std::uint64_t> theirs;
    for (auto& v : kv.value().as_array()) {
      theirs.insert(id(v));
      if (auto it = ids.find(id(v)); it != ids.end() && it->second != text(v, subject))
        conflicts.push_back(std::format("schema id {} means something else on replica {} (subject {})", id(v), node, subject));
    }
    if (known.empty()) subjects[subject] = kv.value();
    else if (known != theirs) conflicts.push_back(std::format("schema subject {} has other versions on replica {}", subject, node));
    for (auto& v : kv.value().as_array()) ids.emplace(id(v), text(v, subject));
  }
  s["next_id"] = std::max(jsonu::num<std::uint64_t>(s, "next_id", 1), jsonu::num<std::uint64_t>(t, "next_id", 1));
}
}  // namespace

// definitions.info, definitions.share, and changes of tenants and schemas once they are shared.
std::optional<Result<json::value>> Replication::Impl::definitions_admin(const auth::Principal& who, const std::string& op, const json::object& req) {
  using Out = Result<json::value>;
  bool share = op == "definitions.share";
  if (op == "definitions.info") {
    if (!who.is_admin() && !who.has(auth::cap::messaging_read)) return Out(err(Errc::forbidden, "not permitted"));
    return Out(json::value(json::object{{"shared", shares_definitions.load()}, {"tenants", broker.tenants().names().size()}, {"schema_subjects", broker.schemas().subjects().size()}}));
  }
  if (!share && !Broker::changes_definitions(op, req)) return std::nullopt;
  auto subject = jsonu::str(req, "subject"), name = jsonu::str(req, "name");
  bool schema = op.starts_with("schema.");
  bool allowed = schema ? who.can_manage(subject.empty() ? "*" : subject) : who.is_admin();
  log::audit(who.name, op, schema ? subject : name, allowed);
  if (!allowed) return Out(err(Errc::forbidden, std::format("{} is not permitted to {} {}", who.name, op, schema ? subject : name)));
  if (op == "schema.register") {  // programs do this at every start: known schemas need no leader
    if (auto* t = req.if_contains("schema")) {
      boost::system::error_code ec;
      auto v = t->is_string() ? json::parse(std::string_view(t->as_string()), ec) : *t;
      if (!ec)
        for (auto& have : broker.schemas().versions(subject))
          if (have.text == json::serialize(v)) return Out(json::value(have.to_json(false)));
    }
  }
  // As every answer about a change looks, shared or not.
  auto answer = [&](Out out, std::size_t purged) -> Out {
    if (out && (op == "tenant.create" || op == "tenant.update")) return json::value(broker.tenants().info(name));
    if (out && op == "tenant.delete") {
      auto& x = out->as_object();
      x["purged_resources"] = purged + jsonu::num<std::size_t>(x, "purged_resources", 0);
    }
    return out;
  };
  if (!share) {
    std::lock_guard lk(defs_mu);
    if (!shares_definitions) {  // this node's own
      if (was_sharing || !knows_cluster()) return Out(err(Errc::unavailable, "this node does not have the cluster's tenants and schemas yet, nothing was changed; retry"));
      if (now_ms() < defs_held) return Out(err(Errc::unavailable, "the cluster is just beginning to share its tenants and schemas, nothing was changed; retry"));
      std::size_t n = 0;
      if (op == "tenant.delete" && jsonu::boolean(req, "purge", false) && broker.tenants().exists(name)) n = broker.purge_tenant(name);
      return answer(Broker::change_definitions(broker.tenants(), broker.schemas(), req, now_ms()), n);
    }
  }
  if (!meta_sm.is_leader) return Out(std::unexpected(not_leader_error("the cluster metadata", meta_sm.leader, client_addr(meta_sm.leader))));
  if (share && shares_definitions) return Out(json::value(json::object{{"ok", true}, {"shared", true}}));
  if (auto r = level_reached(op); !r) return Out(std::unexpected(r.error()));
  json::object entry;
  std::size_t purged = 0;
  if (share) {
    auto all = hold_definitions(true);
    auto release = [&] {
      (void)hold_definitions(false);
      for (auto id : voters())
        if (id != o.id && transport) transport->send_raw(id, kDefsReq, std::string(9, '\0'));
    };
    std::vector<std::string> conflicts;
    std::uint64_t ids = 1;  // none that a replica ever gave out is used again
    for (auto id : voters()) {
      if (id == o.id) continue;
      auto a = request(id, kDefsReq, [](Writer& w) { w.u8(1); }, 100);
      boost::system::error_code ec;
      auto v = a ? json::parse(*a, ec) : json::value();
      if (!a || ec || !v.is_object()) return release(), Out(err(Errc::unavailable, std::format("replica {} did not send its tenants and schemas, nothing was changed: all replicas must be running", id)));
      auto merged = all;
      auto before = conflicts.size();
      ids = std::max(ids, jsonu::num<std::uint64_t>(jsonu::obj(v.as_object(), "schemas"), "next_id", 1));
      merge_definitions(merged, v.as_object(), id, conflicts);
      if (conflicts.size() == before) all = std::move(merged);
    }
    if (!conflicts.empty() && !jsonu::boolean(req, "force", false)) {
      std::string m = "the replicas have different definitions, nothing was changed. Make them equal, or use force to take those of this replica (" + std::to_string(o.id) + "):";
      for (std::size_t i = 0; i < conflicts.size() && i < 20; ++i) m += "\n  " + conflicts[i];
      return release(), Out(err(Errc::conflict, m));
    }
    auto& s = all.at("schemas").as_object();
    s["next_id"] = std::max(ids, jsonu::num<std::uint64_t>(s, "next_id", 1));
    entry = {{"op", op}, {"tenants", all.at("tenants")}, {"schemas", all.at("schemas")}};
  } else {
    if (op == "tenant.delete" && jsonu::boolean(req, "purge", false) && broker.tenants().exists(name)) {
      std::vector<std::pair<const char*, std::string>> gone;
      {
        std::lock_guard lk(mu);
        for (auto& [_, res] : meta_state)
          if (res.name.starts_with(name + ".")) gone.emplace_back(res.stream ? "stream.delete" : "queue.delete", res.name);
      }
      for (auto& [what, n] : gone) {
        auto r = admin(&who, json::object{{"op", what}, {"name", n}});
        if (r && !*r) return Out(std::unexpected(r->error()));
        ++purged;
      }
    }
    entry = {{"op", "define"}, {"request", req}, {"at", now_ms()}};
  }
  auto at = std::make_shared<std::atomic<std::uint64_t>>(0);
  auto r = wait([&](Replication::Done d) {
    meta->propose(json::serialize(entry), [d, at, self = shared_from_this()](const raft::Result& res) {
      *at = res.index;
      if (res.ok()) d({});
      else d(std::unexpected(write_error("the cluster metadata", res, self->client_addr(res.leader))));
    });
  });
  if (!r) return Out(std::unexpected(r.error()));
  if (share) return Out(json::value(json::object{{"ok", true}, {"shared", true}}));
  std::optional<Out> out;
  {
    std::lock_guard lk(mu);
    if (auto it = outcomes.find(*at); it != outcomes.end()) out = std::move(it->second), outcomes.erase(it);
  }
  if (!out) return Out(err(Errc::unavailable, "outcome unknown: the leadership of the metadata moved; look before trying again"));
  return answer(std::move(*out), purged);
}

void Replication::Impl::show_exchanges() {
  std::map<std::string, SharedExchange> want;
  {
    std::lock_guard lk(mu);
    want = shared_exchanges;
  }
  for (auto& ex : broker.exchanges())
    if (ex->config().shared && !want.contains(ex->config().name)) broker.drop_shared_exchange(ex->config().name);
  for (auto& [name, x] : want) {
    auto c = ExchangeConfig::from_json(x.config);
    if (!c) continue;
    std::vector<Binding> bs;
    for (auto& b : x.bindings)
      if (auto y = Binding::from_json(b)) bs.push_back(std::move(*y));
    broker.put_shared_exchange(*c, bs);
  }
}

// exchange.declare with "shared", and everything about an exchange that is shared.
std::optional<Result<json::value>> Replication::Impl::exchange_admin(const auth::Principal& who, const std::string& op, const std::string& name,
                                                                     const json::object& cfg, const json::object& req) {
  using Out = Result<json::value>;
  bool binds = op == "bind" || op == "unbind";
  if (!binds && op != "exchange.declare" && op != "exchange.delete") return std::nullopt;
  auto ex = binds ? jsonu::str(req, "exchange") : name;
  bool known = shares(ex);
  if (!known && !(op == "exchange.declare" && jsonu::boolean(cfg, "shared", false))) return std::nullopt;
  std::optional<Binding> b;
  if (binds) {
    auto x = Binding::from_json(jsonu::obj(req, "binding"));
    if (!x) return Out(std::unexpected(x.error()));
    b = std::move(*x);
  }
  bool allowed = who.can_manage(ex) && (!b || who.can_manage(b->destination));
  log::audit(who.name, op, ex, allowed);
  if (!allowed) return Out(err(Errc::forbidden, std::format("{} is not permitted to {} {}", who.name, op, ex)));
  auto ok = [] { return Out(json::value(json::object{{"ok", true}})); };
  json::object entry;
  if (op == "exchange.declare") {
    auto c = ExchangeConfig::from_json(cfg);
    if (!c) return Out(std::unexpected(c.error()));
    if (known) {
      c->shared = true;  // programs may go on declaring it as before
      std::lock_guard lk(mu);
      auto it = shared_exchanges.find(ex);
      if (it != shared_exchanges.end() && it->second.config == c->to_json()) return ok();
      return Out(err(Errc::already_exists, "exchange " + ex + " already exists with a different configuration"));
    }
    if (broker.exchange(ex)) return Out(err(Errc::already_exists, "exchange " + ex + " already exists on this node only; delete it first to share one of this name"));
    if (!c->alternate_exchange.empty() && !shares(c->alternate_exchange))
      return Out(err(Errc::invalid_argument, "the alternate exchange of a shared exchange must be shared too, and declared first"));
    if (auto limit = broker.config().max_exchanges; limit && broker.exchanges().size() >= limit) return Out(err(Errc::limit_exceeded, "max_exchanges reached"));
    entry = {{"op", "exchange.put"}, {"config", c->to_json()}};
  } else if (op == "exchange.delete") {
    entry = {{"op", op}, {"name", ex}};
  } else {
    auto now = broker.exchange(ex);
    if (!now) return Out(err(Errc::unavailable, "exchange " + ex + " is not open on this node yet; retry"));
    auto bs = now->bindings();
    bool there = std::ranges::find(bs, *b) != bs.end();
    if (op == "unbind") {
      if (!there && meta_sm.is_leader) return Out(err(Errc::not_found, "binding not found"));
    } else {
      if (there) return ok();
      if (auto r = Exchange(now->config()).bind(*b); !r) return Out(std::unexpected(r.error()));
      std::lock_guard lk(mu);
      if (!can_bind_locked(b->to_json()))
        return Out(err(Errc::invalid_argument, std::format("a shared exchange leads to replicated queues and streams and to other shared exchanges; {} {} is none", to_string(b->kind), b->destination)));
    }
    entry = {{"op", "exchange." + op}, {"exchange", ex}, {"binding", b->to_json()}};
  }
  if (!meta_sm.is_leader) return Out(std::unexpected(not_leader_error("the cluster metadata", meta_sm.leader, client_addr(meta_sm.leader))));
  if (auto r = level_reached(op); !r) return Out(std::unexpected(r.error()));
  auto r = wait([&](Replication::Done d) {
    meta->propose(json::serialize(entry), [d, self = shared_from_this()](const raft::Result& res) {
      if (res.ok()) d({});
      else d(std::unexpected(write_error("the cluster metadata", res, self->client_addr(res.leader))));
    });
  });
  return r ? ok() : Out(std::unexpected(r.error()));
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
    for (auto& [id, m] : member_list()) peers[std::to_string(id)] = json::object{{"raft", m.raft}, {"client", m.client}};
    st["replicas"] = std::move(peers);
    st["metadata"] = meta ? meta->status().to_json() : json::object{};
    json::object qs;
    std::lock_guard lk(mu);
    for (auto& [n, rep] : queues) {
      auto gs = rep->group->status().to_json();
      gs["leader_client"] = client_addr(rep->sm->leader.load());
      gs["resyncs"] = rep->sm->resyncs.load();
      gs["resync_items"] = rep->sm->resync_items.load();
      gs["held"] = !rep->sm->out.outside();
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
      gs["held"] = !rep->sm->out.outside();
      if (!rep->more.empty()) {
        json::array gl;
        for (auto& x : rep->more) {
          auto o = x->group->status().to_json();
          o["index"] = x->sm->index;
          o["leader_client"] = client_addr(x->sm->leader.load());
          o["serving"] = x->sm->serving();
          o["resyncs"] = x->sm->resyncs.load();
          o["resync_items"] = x->sm->resync_items.load();
          gl.push_back(std::move(o));
        }
        gs["other_leaders"] = std::move(gl);
      }
      ss[n] = std::move(gs);
    }
    st["streams"] = std::move(ss);
    st["transport"] = transport ? transport->stats() : json::object{};
    st["chunks_served"] = chunks_served.load();
    st["chunk_bytes_served"] = bytes_served.load();
    return Result<json::value>(json::value(std::move(st)));
  }
  if (op == "replicas.place") return place_admin(who, op, req);
  if (op.starts_with("replicas.")) return member_admin(who, op, req);
  if (auto r = definitions_admin(who, op, req)) return r;
  if (auto r = exchange_admin(who, op, name, cfg, req)) return r;
  if (auto r = stream_admin(who, op, name, cfg, req)) return r;
  if (op == "queue.create" && jsonu::num<std::uint32_t>(cfg, "replicas", 1) > 1) {
    if (!who.can_manage(name)) return Result<json::value>(err(Errc::forbidden, "not permitted: queue.create " + name));
    auto c = QueueConfig::from_json(cfg);
    if (!c) return Result<json::value>(std::unexpected(c.error()));
    if (find(name)) {
      auto q = broker.queue(name);
      if (q) c->replicas = q->config().replicas;  // made when the cluster had another size: still the same queue
      if (q && q->config().to_json() == c->to_json()) return ok();
      return Result<json::value>(err(Errc::already_exists, "queue " + name + " already exists with a different configuration"));
    }
    if (broker.queue(name)) return Result<json::value>(err(Errc::already_exists, "queue " + name + " already exists (not replicated)"));
    json::object entry{{"op", "create"}, {"config", c->to_json()}, {"voters", first_voters()}};
    if (c->replicas != voters().size() || req.contains("nodes")) {
      auto on = place_new(req, c->replicas, key(false, name));
      if (!on) return Result<json::value>(std::unexpected(on.error()));
      entry["voters"] = entry["members"] = json::array(on->begin(), on->end());
    }
    auto r = wait([&](Replication::Done d) {
      if (!meta_sm.is_leader) return d(std::unexpected(not_leader_error("the cluster metadata", meta_sm.leader, client_addr(meta_sm.leader))));
      meta->propose(json::serialize(entry), [d](const raft::Result& res) {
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
      auto v = members_of(false, name);
      if (!to || std::find(v.begin(), v.end(), to) == v.end()) return Result<json::value>(err(Errc::invalid_argument, "to must be the id of a replica that holds it"));
      if (!rep->sm->is_leader) return Result<json::value>(std::unexpected(not_leader_error("queue " + name, rep->sm->leader, client_addr(rep->sm->leader))));
      rep->group->transfer_leadership(to);
      return ok();
    }
    if (op == "queue.update") {
      if (!who.can_manage(name)) return Result<json::value>(err(Errc::forbidden, "not permitted: queue.update " + name));
      auto rep = find(name);
      auto q = broker.queue(name);
      if (!rep || !q) return std::nullopt;
      cfg["name"] = name;
      if (!cfg.contains("replicas")) cfg["replicas"] = q->config().replicas;
      auto c = QueueConfig::from_json(cfg);
      if (!c) return Result<json::value>(std::unexpected(c.error()));
      if (c->replicas != q->config().replicas) return Result<json::value>(err(Errc::invalid_argument, "replicas is changed with `rsxctl replicas place`"));
      if (auto r = q->check_update(*c); !r) return Result<json::value>(std::unexpected(r.error()));
      if (!meta_sm.is_leader)
        return Result<json::value>(std::unexpected(not_leader_error("the cluster metadata", meta_sm.leader, client_addr(meta_sm.leader))));
      if (auto r = level_reached(op); !r) return Result<json::value>(std::unexpected(r.error()));
      auto entry = json::serialize(json::object{{"op", "queue.update"}, {"group", rep->group_id}, {"config", c->to_json()}});
      auto r = wait([&](Replication::Done d) {
        meta->propose(std::move(entry), [d, addr = client_addr(meta_sm.leader)](const raft::Result& res) {
          if (res.ok()) d({});
          else d(std::unexpected(write_error("the cluster metadata", res, addr)));
        });
      });
      if (!r) return Result<json::value>(std::unexpected(r.error()));
      return ok();
    }
    if (op == "queue.purge") {
      if (!who.can_manage(name)) return Result<json::value>(err(Errc::forbidden, "not permitted: queue.purge " + name));
      auto rep = find(name);
      if (!rep) return std::nullopt;
      auto refused = [&] { return Result<json::value>(std::unexpected(not_leader_error("queue " + name, rep->sm->leader, client_addr(rep->sm->leader)))); };
      if (!rep->sm->serving()) return refused();
      if (auto r = level_reached(op); !r) return Result<json::value>(std::unexpected(r.error()));
      if (!rep->sm->serving()) return refused();
      auto n = std::make_shared<std::atomic<std::size_t>>(0);
      auto r = wait([&](Replication::Done d) {
        auto plan = rep->sm->q->begin_purge();
        std::string s;
        Writer w(s);
        w.u8(kPurge);
        w.varint(plan.upto);
        w.varint(plan.keep.size());
        std::uint64_t at = 0;
        for (auto k : plan.keep) w.varint(k - std::exchange(at, k));
        rep->group->propose(std::move(s), [d, n, rep, name, self = shared_from_this()](const raft::Result& res) {
          rep->sm->q->end_purge();
          if (!res.ok()) return d(std::unexpected(write_error("queue " + name, res, self->client_addr(res.leader))));
          {
            std::lock_guard lk(rep->sm->mu);
            if (auto it = rep->sm->purged.find(res.index); it != rep->sm->purged.end()) *n = it->second, rep->sm->purged.erase(it);
          }
          d({});
        });
      });
      if (!r) return Result<json::value>(std::unexpected(r.error()));
      return Result<json::value>(json::value(json::object{{"ok", true}, {"purged", n->load()}}));
    }
    if (op == "queue.info") {
      if (!who.can_consume(name) && !who.can_manage(name) && !who.has(auth::cap::messaging_read))
        return Result<json::value>(err(Errc::forbidden, "not permitted"));
      auto q = broker.queue(name);
      auto rep = find(name);
      if (!q || !rep) return std::nullopt;
      auto info = q->info();
      auto l = rep->sm->leader.load();
      auto on = members_of(false, name);
      info["next_seq"] = q->next_seq();
      info["replication"] = json::object{{"group", rep->group_id},
                                         {"role", rep->sm->is_leader ? "leader" : "follower"},
                                         {"leader", l},
                                         {"leader_client", client_addr(l)},
                                         {"held", !rep->sm->out.outside()},
                                         {"replicas", on.size()},
                                         {"members", json::array(on.begin(), on.end())}};
      return Result<json::value>(json::value(std::move(info)));
    }
  }
  return std::nullopt;
}

// ------------------------------------------------------------------ membership
// The members this node was first started with. They stay the starting point of groups that
// do not record their own, whatever the configuration says later.
void Replication::Impl::load_base_voters() {
  auto path = std::filesystem::path(o.dir) / "first-members";
  if (std::ifstream in(path); in) {
    for (std::uint64_t id; in >> id;) base_voters.push_back(id);
    return;
  }
  // `join` is about a node without any state; one that has some was a member before.
  if (!o.join || std::filesystem::exists(std::filesystem::path(o.dir) / "meta")) base_voters = voters();
  std::string text;
  for (auto v : base_voters) text += std::format("{}\n", v);
  write_durable(path, text);
}

json::object Replication::Impl::members_json() const {
  json::object out;
  for (auto& [id, m] : member_list()) out[std::to_string(id)] = json::object{{"raft", m.raft}, {"client", m.client}, {"runtime", m.runtime}};
  return out;
}

// Metadata strand. Every change carries the whole list and the number of the change it
// follows: of two made at the same time, one applies and the other is refused.
void Replication::Impl::set_members(std::uint64_t e, const json::object& list) {
  std::map<std::uint64_t, Member> next;
  for (auto& [k, v] : list) {
    std::uint64_t id = 0;
    std::from_chars(k.data(), k.data() + k.size(), id);
    if (!id || !v.is_object()) continue;
    auto& x = v.get_object();
    auto* rt = x.if_contains("runtime");
    Member m{jsonu::str(x, "raft"), jsonu::str(x, "client"), rt && rt->is_bool() && rt->get_bool()};
    if (!m.runtime) {  // an original member that moved is described by the configuration
      if (auto it = o.peers.find(id); it != o.peers.end()) m.raft = it->second;
      if (auto it = o.clients.find(id); it != o.clients.end()) m.client = it->second;
    }
    next[id] = std::move(m);
  }
  if (next.empty()) return;
  {
    std::lock_guard lk(mem_mu);
    if (e <= epoch) return;
    epoch = e;
    members = next;
  }
  for (auto& [id, m] : next)
    if (id != o.id && !m.raft.empty() && transport) transport->set_peer(id, m.raft);
  std::string ids;
  for (auto& [id, _] : next) ids += (ids.empty() ? "" : ",") + std::to_string(id);
  log::emit(log::Level::info, "replication", "replica list changed", {{"replicas", ids}, {"change", std::to_string(e)}});
  if (!next.contains(o.id))
    log::emit(log::Level::warn, "replication", "this node is no longer a replica: stop it once `rsxctl replicas` shows the change as finished", {});
  keeper_cv.notify_all();
}

std::optional<std::uint64_t> Replication::Impl::applied_on(std::uint64_t peer, std::uint64_t gid) {
  auto body = request(peer, kStateReq, [&](Writer& w) { w.varint(gid); }, 20);
  if (!body) return std::nullopt;
  try {
    Reader r(*body);
    if (r.u8() != 0) return std::nullopt;
    return r.varint();
  } catch (const std::exception&) {
    return std::nullopt;
  }
}

// One step of one group towards the wanted members; true when it is there (or when it is
// for another node, the group's leader, to move it).
bool Replication::Impl::move_group(raft::Group& g, const std::string& what, const std::vector<std::uint64_t>& members) {
  auto st = g.status();
  auto list = member_list();
  for (auto id : members)
    if (!list.contains(id)) return false;  // it left the cluster: fix_places() finds another one first
  std::set<std::uint64_t> have(st.voters.begin(), st.voters.end()), learn(st.learners.begin(), st.learners.end()), want;
  want.insert(members.begin(), members.end());
  if (have == want && learn.empty()) return true;
  if (st.stopped || st.role != raft::Role::leader) return false;

  auto change = [&](raft::ConfChange::Op op, std::uint64_t id, const char* text) {
    auto p = std::make_shared<std::promise<raft::Result>>();
    auto f = p->get_future();
    g.propose_conf_change({op, id, list.contains(id) ? list.at(id).raft : std::string(), {}, {}}, [p](const raft::Result& r) { p->set_value(r); });
    for (int i = 0; i < 50 && running; ++i)
      if (f.wait_for(std::chrono::milliseconds(100)) == std::future_status::ready) {
        if (f.get().ok())
          log::emit(log::Level::info, "replication", std::string("replica ") + text, {{"group", what}, {"replica", std::to_string(id)}});
        break;
      }
    return false;  // look again at the next round, whatever became of it
  };
  auto peer = [&](std::uint64_t id) -> const raft::GroupStatus::Peer* {
    for (auto& p : st.peers)
      if (p.id == id) return &p;
    return nullptr;
  };
  // Has the data, not only the log: a copy that is still being made does not count.
  auto up_to_date = [&](std::uint64_t id) {
    if (id == st.id) return true;
    auto* p = peer(id);
    if (!p || !p->active || !p->can_vote || p->lag > kCaughtUp) return false;
    auto a = applied_on(id, st.group_id);
    return a && *a + kCaughtUp >= st.commit && *a >= st.snapshot_index;
  };

  for (auto id : learn)
    if (!want.contains(id)) return change(raft::ConfChange::Op::remove_voter, id, "removed before it was complete");
  for (auto id : want) {
    if (have.contains(id) || learn.contains(id)) continue;
    // It would not understand what is in the log. (It is also known to answer by now.)
    if (cluster_level && known_level(id) < cluster_level) return false;
    return change(raft::ConfChange::Op::add_learner, id, "added, copying the data");
  }
  for (auto id : learn)
    if (up_to_date(id)) return change(raft::ConfChange::Op::add_voter, id, "complete, now votes");
  if (!std::ranges::includes(have, want)) return false;  // still copying: nothing is removed yet

  std::uint64_t gone = 0;
  for (auto id : have)
    if (!want.contains(id) && (!gone || gone == st.id)) gone = id;  // this node last
  if (!gone) return true;
  std::size_t good = 0;
  std::uint64_t next = 0;
  for (auto id : have) {
    if (id == gone || !up_to_date(id)) continue;
    ++good;
    if (want.contains(id) && id != st.id) next = id;
  }
  if (good < (have.size() - 1) / 2 + 1) return false;  // too few complete copies would be left
  if (gone == st.id) {
    if (next) g.transfer_leadership(next);  // it goes on from there
    return false;
  }
  return change(raft::ConfChange::Op::remove_voter, gone, "removed");
}

void Replication::Impl::keep_members() {
  while (running) {
    bool settled = true;
    bool changed;
    {
      std::lock_guard lk(mem_mu);
      changed = epoch > 0;
    }
    try {
      fix_places();
      leave_groups();
    } catch (const std::exception& e) {
      log::emit(log::Level::error, "replication", "placement step failed", {{"error", e.what()}});
    }
    if (!changed) {
      std::lock_guard lk(mu);
      changed = std::ranges::any_of(meta_state, [](auto& x) { return x.second.moved; });
    }
    if (changed) {
      std::set<std::uint64_t> used;
      auto visit = [&](raft::Group& g, const std::string& what, const std::vector<std::uint64_t>& members, Outside* out) {
        if (!running) return;
        if (out && out->outside() && std::ranges::find(members, o.id) == members.end()) {  // nothing to do here
          std::lock_guard lk(out->mu);
          used.insert(out->voters.begin(), out->voters.end());
          used.insert(out->learners.begin(), out->learners.end());
          return;
        }
        try {
          settled &= move_group(g, what, members);
        } catch (const std::exception& e) {
          settled = false;
          log::emit(log::Level::error, "replication", "membership step failed", {{"group", what}, {"error", e.what()}});
        }
        auto st = g.status();
        used.insert(st.voters.begin(), st.voters.end());
        used.insert(st.learners.begin(), st.learners.end());
      };
      visit(*meta, "metadata", voters(), nullptr);
      std::vector<std::shared_ptr<QueueReplica>> qs;
      auto ss = stream_groups();
      {
        std::lock_guard lk(mu);
        for (auto& [_, rep] : queues) qs.push_back(rep);
      }
      for (auto& rep : qs) visit(*rep->group, "queue " + rep->sm->name, members_of(false, rep->sm->name), &rep->sm->out);
      for (auto& rep : ss) visit(*rep->group, "stream " + label(*rep), members_of(true, rep->sm->name), &rep->sm->out);
      auto list = member_list();
      if (auto a = own_address(); !a.empty())
        for (auto& [id, _] : transport->peers())
          if (id != o.id) transport->send_raw(id, kAddress, a);
      // Peers that no group and no list mentions any more.
      if (settled && list.contains(o.id)) {
        std::set<std::uint64_t> newer;
        {
          std::lock_guard lk(mem_mu);
          std::erase_if(introduced, [&](auto& x) { return x.second <= epoch; });
          for (auto& [id, _] : introduced) newer.insert(id);
        }
        for (auto& [id, _] : transport->peers())
          if (!list.contains(id) && !used.contains(id) && !newer.contains(id)) transport->remove_peer(id);
      }
    }
    if (settled) {
      balance();
      if (o.balance_leaders || now_ms() < rebalance_until) balance_all();
    }
    agree_level();
    offer_spare();
    replace_dead(settled);
    std::unique_lock lk(keeper_mu);
    if (!running) break;
    keeper_cv.wait_for(lk, std::chrono::milliseconds(settled ? 1000 : 200));
  }
}

bool Replication::Impl::commit_meta(const json::object& entry) {
  auto p = std::make_shared<std::promise<bool>>();
  auto f = p->get_future();
  meta->propose(json::serialize(entry), [p](const raft::Result& r) { p->set_value(r.ok()); });
  for (int i = 0; i < 100 && running; ++i)
    if (f.wait_for(std::chrono::milliseconds(100)) == std::future_status::ready) return f.get();
  return false;
}

std::uint64_t Replication::Impl::level_of(std::uint64_t id, int tenths) {
  auto a = request(id, kLevelReq, [](Writer&) {}, tenths);
  try {
    if (a) return Reader(*a).varint();
  } catch (const std::exception&) {
  }
  return 0;
}

// Asked once per connection: another version means that the node was started again.
std::uint64_t Replication::Impl::known_level(std::uint64_t id) {
  if (id == o.id) return own_level;
  if (!transport) return 0;
  if (!transport->connected(id)) told_level.erase(id);
  // A lower one is asked again: the node may have been started again between two looks at the connection.
  else if (auto it = told_level.find(id); it != told_level.end() && it->second >= std::max<std::uint64_t>(1, cluster_level)) return it->second;
  auto level = level_of(id, 5);  // also opens the connection
  if (level) told_level[id] = level;
  return level;
}

// The metadata leader raises the cluster's level once every replica has confirmed it, those
// included that are on their way in or out.
void Replication::Impl::agree_level() {
  if (!meta_sm.is_leader || cluster_level >= own_level) return;
  auto st = meta->status();
  if (st.applied < st.commit) return;
  std::set<std::uint64_t> all(st.voters.begin(), st.voters.end());
  all.insert(st.learners.begin(), st.learners.end());
  for (auto id : voters()) all.insert(id);
  for (auto id : all) {
    if (id == o.id) continue;
    if (!transport->connected(id)) return;
    told_level.erase(id);
    if (known_level(id) < own_level) return;
  }
  commit_meta({{"op", "level"}, {"level", own_level}});
}

// A node that never belonged to a cluster tells the replicas, once a second, that it can
// take the place of one. One with old data does not: an administrator has to look at it.
void Replication::Impl::offer_spare() {
  if (!o.spare || !base_voters.empty()) return;
  auto st = meta->status();
  if (st.last_index || !st.voters.empty()) return;
  auto raft = o.peers.find(o.id), client = o.clients.find(o.id);
  if (raft == o.peers.end() || client == o.clients.end()) return;
  std::string s;
  Writer w(s);
  w.varint(own_level);
  w.str(raft->second);
  w.str(client->second);
  for (auto& [id, _] : transport->peers())
    if (id != o.id) transport->send_raw(id, kSpare, s);
}

void Replication::Impl::on_spare(std::uint64_t from, std::string_view bytes) {
  try {
    Reader r(bytes);
    Spare s;
    s.level = r.varint();
    s.raft = r.str();
    s.client = r.str();
    s.heard_ms = mono_us() / 1000;
    if (!is_host_port(s.raft) || !is_host_port(s.client) || s.raft == s.client) return;
    std::lock_guard lk(mem_mu);
    if (members.contains(from)) return;
    for (auto& [_, m] : members)
      if (m.raft == s.raft || m.client == s.client) return;  // the address of a replica: a mistake in its configuration
    if (!spares.contains(from) && spares.size() >= 64) return;
    if (!spares.contains(from))
      log::emit(log::Level::info, "replication", "a spare node is ready to replace a replica", {{"replica", std::to_string(from)}, {"address", s.raft}});
    spares[from] = std::move(s);
  } catch (const std::exception&) {
  }
}

// On the metadata leader: a replica that has been down for replace_after_ms without a break
// gives its place to a spare. Both changes are one entry, and move_group() removes the dead
// one only after the spare has the data. One at a time, and only while all others are up:
// with two down something larger is wrong, and copying would add load to what is left.
void Replication::Impl::replace_dead(bool settled) {
  auto now = mono_us() / 1000;
  auto st = meta->status();
  std::uint64_t dead = 0, by = 0, ep = 0, down = 0;
  std::int64_t since = 0;
  Spare spare;
  {
    std::lock_guard lk(mem_mu);
    std::erase_if(spares, [&](auto& x) { return now - x.second.heard_ms > 10'000 || members.contains(x.first); });
    if (st.role != raft::Role::leader) return down_since.clear();
    std::erase_if(down_since, [&](auto& x) { return !members.contains(x.first); });
    for (auto& p : st.peers) {
      if (!members.contains(p.id)) continue;
      // By the last message, not by looking now and then: a node that was back for a moment
      // between two looks begins again.
      if (p.active) down_since.erase(p.id);
      else down_since[p.id] = p.heard_ms;
    }
    if (!o.replace_after_ms || !settled || st.applied < st.commit) return;
    for (auto& [id, t] : down_since) {
      ++down;
      if (now - t >= static_cast<std::int64_t>(o.replace_after_ms)) dead = id, since = t;
    }
    if (!dead || down > 1) return;
    for (auto& [id, s] : spares)
      if (s.level >= cluster_level && !by) by = id, spare = s;
    if (!by) return;
    ep = epoch;
  }
  // Every group must have finished what was asked before, wherever its leader is.
  auto info = members_info();
  if (!info["finished"].as_bool()) return;
  json::object rs;
  for (auto& [id, m] : member_list())
    if (id != dead) rs[std::to_string(id)] = json::object{{"raft", m.raft}, {"client", m.client}, {"runtime", m.runtime}};
  rs[std::to_string(by)] = json::object{{"raft", spare.raft}, {"client", spare.client}, {"runtime", true}};
  log::emit(log::Level::warn, "replication", "a replica is dead, a spare node takes its place",
            {{"replica", std::to_string(dead)}, {"down_ms", std::to_string(now - since)}, {"spare", std::to_string(by)}, {"address", spare.raft}});
  if (commit_meta({{"op", "replicas"}, {"epoch", ep + 1}, {"replicas", rs}})) ++replaced;
}

json::object Replication::Impl::members_info() const {
  auto list = member_list();
  std::uint64_t ep;
  {
    std::lock_guard lk(mem_mu);
    ep = epoch;
  }
  std::map<std::uint64_t, std::pair<std::uint64_t, std::uint64_t>> in;  // votes in, still copying
  std::size_t groups = 0;
  json::array pending;
  std::set<std::uint64_t> all;
  for (auto& [id, _] : list) all.insert(id);
  std::map<std::uint64_t, std::size_t> wanted;  // groups it is to be in
  std::size_t open = 0;
  auto count = [&](raft::GroupStatus st, const std::string& what, const std::vector<std::uint64_t>& members, Outside* out) {
    ++groups;
    if (out && out->outside()) {  // the leader's word
      std::lock_guard lk(out->mu);
      st.voters = out->voters, st.learners = out->learners;
    }
    auto want = members.empty() ? all : std::set<std::uint64_t>(members.begin(), members.end());
    for (auto v : want) ++wanted[v];
    for (auto v : st.voters) ++in[v].first;
    for (auto v : st.learners) ++in[v].second;
    if (std::set<std::uint64_t>(st.voters.begin(), st.voters.end()) == want && st.learners.empty()) return;
    ++open;
    if (pending.size() < 20) pending.push_back(json::string(what));
  };
  auto ms = meta->status();
  count(ms, "metadata", {}, nullptr);
  std::size_t resources;
  {
    std::lock_guard lk(mu);
    auto on = [&](bool stream, const std::string& n) {
      auto it = meta_state.find(key(stream, n));
      return it == meta_state.end() ? std::vector<std::uint64_t>{} : it->second.members;
    };
    for (auto& [n, rep] : queues) count(rep->group->status(), "queue " + n, on(false, n), &rep->sm->out);
    for (auto& [n, home] : streams)
      for (std::uint32_t k = 0; k < home->leaders(); ++k) {
        auto rep = group_of(home, k);
        count(rep->group->status(), "stream " + label(*rep), on(true, n), &rep->sm->out);
      }
    resources = 0;
    for (auto& [_, res] : meta_state) resources += res.stream ? std::max<std::size_t>(1, jsonu::num<std::uint32_t>(res.config, "leaders", 1)) : 1;
  }
  json::array rs;
  auto add = [&](std::uint64_t id, const Member& m, const char* state) {
    rs.push_back(json::object{{"id", id}, {"raft", m.raft}, {"client", m.client}, {"state", state}, {"self", id == o.id},
                              {"metadata_leader", id == ms.leader}, {"groups", in[id].first}, {"copying", in[id].second}});
    if (ms.leader != o.id) return;  // only the leader knows who answers
    bool up = id == o.id;
    for (auto& p : ms.peers) up = up || (p.id == id && p.active);
    rs.back().as_object()["up"] = up;
  };
  for (auto& [id, m] : list) add(id, m, in[id].first >= wanted[id] ? "member" : "joining");
  for (auto& [id, n] : std::map(in))
    if (!list.contains(id)) add(id, Member{}, "leaving");
  json::array free;
  {
    auto now = mono_us() / 1000;
    std::lock_guard lk(mem_mu);
    for (auto& r : rs)
      if (auto it = zones.find(r.as_object()["id"].to_number<std::uint64_t>()); it != zones.end() && !it->second.empty()) r.as_object()["zone"] = it->second;
    for (auto& r : rs)
      if (auto it = down_since.find(r.as_object()["id"].to_number<std::uint64_t>()); it != down_since.end()) r.as_object()["down_ms"] = now - it->second;
    for (auto& [id, s] : spares)
      if (now - s.heard_ms <= 10'000) free.push_back(json::object{{"id", id}, {"raft", s.raft}, {"client", s.client}});
  }
  return {{"replicas", std::move(rs)}, {"groups", groups}, {"finished", open == 0 && groups == resources + 1}, {"pending", open},
          {"pending_groups", std::move(pending)}, {"changes", ep}, {"spares", std::move(free)}, {"replace_after_ms", o.replace_after_ms},
          {"replaced", replaced.load()}, {"feature_level", cluster_level.load()}, {"supported_level", own_level}};
}

std::optional<Result<json::value>> Replication::Impl::member_admin(const auth::Principal& who, const std::string& op, const json::object& req) {
  using Out = Result<json::value>;
  if (op == "replicas.list") {
    auto info = members_info();
    if (who.has(auth::cap::cluster_read) || who.has(auth::cap::messaging_read)) return Out(json::value(std::move(info)));
    // Every client may know where to connect, as from the not_leader errors.
    json::array rs;
    for (auto& r : info["replicas"].as_array()) rs.push_back(json::object{{"id", r.as_object()["id"]}, {"client", r.as_object()["client"]}});
    return Out(json::value(json::object{{"replicas", std::move(rs)}, {"changes", info["changes"]}}));
  }
  if (op == "replicas.rebalance") {
    bool allowed = who.has(auth::cap::cluster_write);
    log::audit(who.name, op, "", allowed);
    if (!allowed) return Out(err(Errc::forbidden, "not permitted: " + op));
    // Each node gives away what it leads too much of.
    rebalance_until = now_ms() + kRebalanceMs;
    for (auto v : voters())
      if (v != o.id && transport) transport->send_raw(v, kRebalance, "1");
    keeper_cv.notify_all();
    return Out(json::value(json::object{{"ok", true}}));
  }
  if (op != "replicas.add" && op != "replicas.remove") return std::nullopt;
  auto id = jsonu::num<std::uint64_t>(req, "id", 0);
  bool allowed = who.has(auth::cap::cluster_write);
  log::audit(who.name, op, std::to_string(id), allowed);
  if (!allowed) return Out(err(Errc::forbidden, "not permitted: " + op));
  if (!meta_sm.is_leader) return Out(std::unexpected(not_leader_error("the cluster metadata", meta_sm.leader, client_addr(meta_sm.leader))));
  if (!id || id > 1'000'000) return Out(err(Errc::invalid_argument, "id must be the replication_id of the replica"));

  std::uint64_t ep;
  decltype(members) list;
  {
    std::lock_guard lk(mem_mu);
    ep = epoch;
    list = members;
  }
  auto st = meta->status();
  if (op == "replicas.add") {
    Member m{jsonu::str(req, "raft"), jsonu::str(req, "client"), true};
    if (list.contains(id)) {
      if (list[id].raft == m.raft && list[id].client == m.client) return Out(json::value(members_info()));  // repeated request
      return Out(err(Errc::already_exists, std::format("replica {} exists; remove it before adding it with other addresses", id)));
    }
    if (std::ranges::find(st.voters, id) != st.voters.end())
      return Out(err(Errc::conflict, std::format("replica {} is still being removed; retry when `replicas` shows it gone", id)));
    if (list.size() >= kMaxReplicas) return Out(err(Errc::limit_exceeded, std::format("a cluster has at most {} replicas", kMaxReplicas)));
    for (auto* a : {&m.raft, &m.client}) {
      if (!is_host_port(*a)) return Out(err(Errc::invalid_argument, "raft and client must both be host:port"));
      for (auto& [other, x] : list)
        if (x.raft == *a || x.client == *a) return Out(err(Errc::conflict, std::format("{} is the address of replica {}", *a, other)));
    }
    if (m.raft == m.client) return Out(err(Errc::invalid_argument, "raft and client are two different ports"));
    list[id] = std::move(m);
  } else {
    if (!list.contains(id)) return Out(err(Errc::not_found, std::format("no replica {}", id)));
    list.erase(id);
    if (list.size() < 2) return Out(err(Errc::invalid_argument, "two replicas must remain; to end replication, move the data to unreplicated streams and queues"));
    // The rest must be able to go on by itself.
    std::size_t live = 0, voting = 0;
    for (auto& [other, _] : list) {
      if (std::ranges::find(st.voters, other) == st.voters.end()) continue;
      ++voting;
      if (other == st.id) ++live;
      for (auto& p : st.peers) live += p.id == other && p.active;
    }
    if (live < voting / 2 + 1)
      return Out(err(Errc::conflict, std::format("only {} of the {} replicas that would remain are up: writes would stop", live, voting)));
  }
  json::object rs;
  for (auto& [k, m] : list) rs[std::to_string(k)] = json::object{{"raft", m.raft}, {"client", m.client}, {"runtime", m.runtime}};
  auto r = wait([&](Replication::Done d) {
    meta->propose(json::serialize(json::object{{"op", "replicas"}, {"epoch", ep + 1}, {"replicas", rs}}), [d, self = shared_from_this()](const raft::Result& res) {
      if (res.ok()) d({});
      else d(std::unexpected(write_error("the cluster metadata", res, self->client_addr(res.leader))));
    });
  });
  if (!r) return Out(std::unexpected(r.error()));
  auto now = member_list();
  if (now.contains(id) != (op == "replicas.add")) return Out(err(Errc::conflict, "the replicas were changed by someone else at the same time; look at the list and retry"));
  return Out(json::value(members_info()));
}

// ------------------------------------------------------------------ which nodes hold what
// To every node (or one): this node's zone, and for the groups it leads that are not on all
// nodes, who is in them, to those that are not. [flags][zone] n*([group][term] voters learners [configuration])
void Replication::Impl::tell_news(std::uint64_t only, bool hello) {
  if (!transport) return;
  struct Led {
    std::uint64_t gid, term;
    std::vector<std::uint64_t> voters, learners;
    std::string config;
  };
  std::vector<Led> led;
  auto look = [&](auto& rep, std::string config) {
    if (!rep.sm->serving()) return;
    auto st = rep.group->status();
    if (st.leader == o.id && !st.stopped) led.push_back({rep.group_id, st.term, st.voters, st.learners, std::move(config)});
  };
  {
    std::vector<std::shared_ptr<QueueReplica>> qs;
    std::vector<std::shared_ptr<StreamReplica>> ss;
    {
      std::lock_guard lk(mu);
      for (auto& [k, res] : meta_state) {
        if (res.members.empty()) continue;
        if (res.stream) {
          if (auto it = streams.find(res.name); it != streams.end()) ss.push_back(it->second);
        } else if (auto it = queues.find(res.name); it != queues.end()) {
          qs.push_back(it->second);
        }
      }
    }
    for (auto& rep : qs) look(*rep, "");
    // Settings of a stream are entries of its own group, which the others do not get.
    for (auto& home : ss)
      for (std::uint32_t k = 0; k < home->leaders(); ++k) look(*group_of(home, k), k ? std::string() : json::serialize(home->sm->s->config().to_json()));
  }
  for (auto& [id, _] : member_list()) {
    if (id == o.id || (only && id != only)) continue;
    std::string s;
    Writer w(s);
    w.u8(hello ? 1 : 0);
    w.str(o.zone);
    std::vector<const Led*> for_it;
    for (auto& x : led)
      if (std::ranges::find(x.voters, id) == x.voters.end() && std::ranges::find(x.learners, id) == x.learners.end()) for_it.push_back(&x);
    w.varint(for_it.size());
    for (auto* x : for_it) {
      w.varint(x->gid);
      w.varint(x->term);
      for (auto* ids : {&x->voters, &x->learners}) {
        w.varint(ids->size());
        for (auto v : *ids) w.varint(v);
      }
      w.str(x->config);
    }
    transport->send_raw(id, kNews, s);
  }
}

void Replication::Impl::on_news(std::uint64_t from, std::string_view bytes) {
  bool hello = false;
  try {
    Reader r(bytes);
    hello = r.u8() & 1;
    auto zone = r.str();
    {
      std::lock_guard lk(mem_mu);
      if (members.contains(from) || spares.contains(from)) zones[from] = zone.substr(0, 256);
    }
    std::map<std::uint64_t, std::shared_ptr<QueueReplica>> qs;
    std::map<std::uint64_t, std::shared_ptr<StreamReplica>> ss;
    auto n = r.varint();
    if (n) {
      std::lock_guard lk(mu);
      for (auto& [_, rep] : queues) qs[rep->group_id] = rep;
      for (auto& [_, home] : streams)
        for (std::uint32_t k = 0; k < home->leaders(); ++k) ss[group_of(home, k)->group_id] = group_of(home, k);
    }
    auto now = mono_us() / 1000;
    auto take = [&](auto& sm, std::uint64_t term, std::vector<std::uint64_t> voters, std::vector<std::uint64_t> learners) {
      // An older leader that has not noticed yet, or news from before this node was added.
      if (sm.stopping || term < sm.out.told_term || term < sm.term) return false;
      if (!sm.out.told()) sm.out.since_ms = now;
      {
        std::lock_guard lk(sm.out.mu);
        sm.out.voters = std::move(voters), sm.out.learners = std::move(learners);
      }
      sm.out.told_term = term;
      sm.out.told_ms = now;
      sm.leader = from;
      return true;
    };
    for (; n; --n) {
      auto gid = r.varint(), term = r.varint();
      std::vector<std::uint64_t> lists[2];
      for (auto& ids : lists)
        for (auto k = r.varint(); k; --k) ids.push_back(r.varint());
      auto config = r.str();
      if (std::ranges::find(lists[0], o.id) != lists[0].end() || std::ranges::find(lists[1], o.id) != lists[1].end()) continue;
      if (auto q = qs.find(gid); q != qs.end()) {
        take(*q->second->sm, term, lists[0], lists[1]);
      } else if (auto s = ss.find(gid); s != ss.end()) {
        auto& sm = *s->second->sm;
        if (!take(sm, term, lists[0], lists[1])) continue;
        sm.led = true;
        if (!config.empty() && sm.out.shell) sm.apply_config(config);
      }
    }
  } catch (const DecodeError&) {
  }
  if (hello) tell_news(from, false);
}

void Replication::Impl::news_loop(bool first) {
  news_timer->expires_after(std::chrono::milliseconds(first ? 100 : 1000));
  news_timer->async_wait([weak = weak_from_this(), first](boost::system::error_code ec) {
    auto self = weak.lock();
    if (ec || !self || !self->running) return;
    self->tell_news(0, first);
    // A leader that is not heard of any more is not named any more.
    auto expire = [](auto& rep) {
      auto& sm = *rep.sm;
      if (!sm.out.told_ms || sm.out.told()) return;
      sm.out.told_ms = 0;
      if (!sm.is_leader) sm.leader = rep.group->status().leader;
    };
    std::vector<std::shared_ptr<QueueReplica>> qs;
    {
      std::lock_guard lk(self->mu);
      for (auto& [_, rep] : self->queues) qs.push_back(rep);
    }
    for (auto& rep : qs) expire(*rep);
    for (auto& rep : self->stream_groups()) expire(*rep);
    self->news_loop(false);
  });
}

// n nodes, those of `keep` first if they are of use: nodes that answer before others, then
// zones that have no copy yet, then nodes that hold less. `skip`: the resource itself.
Result<std::vector<std::uint64_t>> Replication::Impl::pick(std::size_t n, const std::vector<std::uint64_t>& keep, const std::string& skip,
                                                                bool all_of_keep) const {
  std::map<std::uint64_t, std::size_t> holds;
  auto st = meta->status();
  for (auto& [id, _] : member_list())
    if (std::ranges::find(st.voters, id) != st.voters.end()) holds[id] = 0;  // the others do not have the metadata yet
  if (n > holds.size()) return err(Errc::invalid_argument, std::format("replicas can be 2 to {}, the number of nodes in the cluster", holds.size()));
  {
    std::lock_guard lk(mu);
    for (auto& [k, res] : meta_state) {
      if (k == skip) continue;
      auto groups = res.stream ? std::max<std::size_t>(1, jsonu::num<std::uint32_t>(res.config, "leaders", 1)) : 1;
      for (auto& [id, count] : holds)
        if (res.on(id)) count += groups;
    }
    for (auto& [k, c] : chosen)
      if (k != skip && !meta_state.contains(k) && mono_us() / 1000 - c.at_ms < 10'000)
        for (auto id : c.on)
          if (auto it = holds.find(id); it != holds.end()) it->second += c.groups;
  }
  std::map<std::uint64_t, std::string> where;
  {
    std::lock_guard lk(mem_mu);
    where = zones;
  }
  std::vector<std::uint64_t> out;
  std::map<std::string, int> used;
  if (all_of_keep)
    for (auto id : keep) {
      out.push_back(id);
      if (auto it = where.find(id); it != where.end() && !it->second.empty()) ++used[it->second];
    }
  while (out.size() < n) {
    std::optional<std::tuple<bool, int, bool, std::size_t, std::uint64_t>> best;
    for (auto& [id, count] : holds) {
      if (std::ranges::find(out, id) != out.end()) continue;
      bool down = id != o.id && !(transport && transport->connected(id));
      auto z = where.contains(id) ? where[id] : std::string();
      std::tuple rank{down, z.empty() ? 0 : used[z], std::ranges::find(keep, id) == keep.end(), count, id};
      if (!best || rank < *best) best = rank;
    }
    auto id = std::get<4>(*best);
    out.push_back(id);
    if (auto it = where.find(id); it != where.end() && !it->second.empty()) ++used[it->second];
  }
  std::ranges::sort(out);
  return out;
}

// For a new queue or stream: the nodes the request names, or the best ones.
Result<std::vector<std::uint64_t>> Replication::Impl::place_new(const json::object& req, std::size_t n, const std::string& what) {
  if (!meta_sm.is_leader) return std::unexpected(not_leader_error("the cluster metadata", meta_sm.leader, client_addr(meta_sm.leader)));
  if (cluster_level < 3) return err(Errc::conflict, "fewer replicas than nodes need version 0.19 on every node, and each to be up once (`rsxctl replicas` shows the feature level)");
  if (n < 2) return err(Errc::invalid_argument, "a replicated queue or stream needs at least 2 replicas");
  if (!req.contains("nodes")) {
    std::lock_guard one(choose_mu);
    auto on = pick(n, {}, what);
    if (on && !what.empty()) {
      auto groups = std::max<std::size_t>(1, jsonu::num<std::uint32_t>(jsonu::obj(req, "config"), "leaders", 1));
      std::lock_guard lk(mu);
      std::erase_if(chosen, [&](auto& x) { return meta_state.contains(x.first) || mono_us() / 1000 - x.second.at_ms > 10'000; });
      chosen.insert_or_assign(what, Chosen{*on, groups, mono_us() / 1000});
    }
    return on;
  }
  auto ids = ids_of(req, "nodes");
  std::ranges::sort(ids);
  ids.erase(std::ranges::unique(ids).begin(), ids.end());
  if (ids.size() != n) return err(Errc::invalid_argument, std::format("nodes must name as many different nodes as there are replicas ({})", n));
  auto st = meta->status();
  auto list = member_list();
  for (auto id : ids)
    if (!list.contains(id) || std::ranges::find(st.voters, id) == st.voters.end()) return err(Errc::invalid_argument, std::format("node {} is not a replica of this cluster", id));
  return ids;
}

std::optional<Result<json::value>> Replication::Impl::place_admin(const auth::Principal& who, const std::string& op, const json::object& req) {
  using Out = Result<json::value>;
  auto name = jsonu::str(req, "name"), kind = jsonu::str(req, "kind");
  bool allowed = who.has(auth::cap::cluster_write);
  log::audit(who.name, op, name, allowed);
  if (!allowed) return Out(err(Errc::forbidden, "not permitted: " + op));
  if (kind != "queue" && kind != "stream") return Out(err(Errc::invalid_argument, "kind must be queue or stream"));
  if (Replication::internal(name)) return Out(err(Errc::invalid_argument, "every node holds " + name));
  if (!meta_sm.is_leader) return Out(std::unexpected(not_leader_error("the cluster metadata", meta_sm.leader, client_addr(meta_sm.leader))));
  Resource res;
  {
    std::lock_guard lk(mu);
    auto it = meta_state.find(key(kind == "stream", name));
    if (it == meta_state.end()) return Out(err(Errc::not_found, "no replicated " + kind + " " + name));
    res = it->second;
  }
  std::vector<std::uint64_t> on;
  auto n = jsonu::num<std::size_t>(req, "replicas", 0);
  if (jsonu::boolean(req, "all", false)) {
    n = voters().size();
  } else if (req.contains("nodes")) {
    auto r = place_new(req, ids_of(req, "nodes").size());
    if (!r) return Out(std::unexpected(r.error()));
    on = *r, n = on.size();
  } else {
    if (cluster_level < 3 || n < 2) {
      auto r = place_new({}, n);
      return Out(r ? err(Errc::invalid_argument, "replicas is missing") : std::unexpected(r.error()));
    }
    auto r = pick(n, res.members.empty() ? voters() : res.members, key(res.stream, name));
    if (!r) return Out(std::unexpected(r.error()));
    on = *r;
  }
  json::object entry{{"op", "place"}, {"kind", kind}, {"name", name}, {"group", res.group}, {"members", json::array(on.begin(), on.end())}, {"replicas", n}};
  auto r = wait([&](Replication::Done d) {
    meta->propose(json::serialize(entry), [d, self = shared_from_this()](const raft::Result& x) {
      if (x.ok()) d({});
      else d(std::unexpected(write_error("the cluster metadata", x, self->client_addr(x.leader))));
    });
  });
  if (!r) return Out(std::unexpected(r.error()));
  auto now = members_of(res.stream, name);
  return Out(json::value(json::object{{"ok", true}, {"nodes", json::array(now.begin(), now.end())}}));
}

// Keeper thread. On the metadata leader: what a removed node held gets another place. On the
// leader of a stream: its settings say how many copies there are now.
void Replication::Impl::fix_places() {
  auto list = member_list();
  std::vector<Resource> placed;
  {
    std::lock_guard lk(mu);
    for (auto& [_, res] : meta_state)
      if (res.moved || !res.members.empty()) placed.push_back(res);
  }
  auto ms = meta->status();
  bool decide = meta_sm.serving() && ms.applied >= ms.commit;
  for (auto& res : placed) {
    if (!running) return;
    std::vector<std::uint64_t> left;
    for (auto id : res.members)
      if (list.contains(id)) left.push_back(id);
    if (decide && left.size() < res.members.size()) {
      auto want = std::min(res.members.size(), list.size());
      auto on = pick(want, left, key(res.stream, res.name), true);
      if (!on) continue;  // a new node is not ready yet
      if (!commit_meta({{"op", "place"}, {"kind", res.stream ? "stream" : "queue"}, {"name", res.name}, {"group", res.group},
                        {"members", json::array(on->begin(), on->end())}, {"replicas", on->size()}}))
        return;
      std::string ids;
      for (auto id : *on) ids += (ids.empty() ? "" : ",") + std::to_string(id);
      log::emit(log::Level::info, "replication", "a node left: another one takes over its copy", {{"resource", key(res.stream, res.name)}, {"nodes", ids}});
      continue;
    }
    if (!res.stream || !res.moved) continue;
    auto rep = find_stream(res.name);
    if (!rep || !rep->sm->serving()) continue;
    auto cfg = rep->sm->s->config();
    auto n = jsonu::num<std::uint32_t>(res.config, "replicas", cfg.replicas);
    if (cfg.replicas == n) continue;
    cfg.replicas = n;
    std::string d;
    Writer w(d);
    w.u8(kSConfig);
    w.str(json::serialize(cfg.to_json()));
    (void)wait([&](Replication::Done done) { propose_stream(rep, std::move(d), std::move(done)); }, std::chrono::seconds(5));
  }
}

// Keeper thread: a copy that is not to be here any more, and that the group has let go of.
// Its leader has been saying so for a while, which it does only after the removal is committed.
void Replication::Impl::leave_groups() {
  std::vector<Resource> gone;
  auto left = [&](auto& rep) {
    auto& out = rep.sm->out;
    if (rep.sm->is_leader || !out.told() || mono_us() / 1000 - out.since_ms < 2'000) return false;
    return out.told_term >= rep.sm->term;
  };
  auto all_left = [&](const Resource& res) {  // with mu
    if (res.stream) {
      auto it = streams.find(res.name);
      if (it == streams.end()) return false;
      bool all = true, any = false;
      for (std::uint32_t k = 0; k < it->second->leaders(); ++k) {
        auto rep = group_of(it->second, k);
        all = all && (rep->sm->out.shell || left(*rep));
        any = any || !rep->sm->out.shell;
      }
      return all && any;
    }
    auto it = queues.find(res.name);
    return it != queues.end() && !it->second->sm->out.shell && left(*it->second);
  };
  {
    std::lock_guard lk(mu);
    for (auto& [_, res] : meta_state)
      if (!res.on(o.id) && all_left(res)) gone.push_back(res);
  }
  for (auto& x : gone) {
    if (!running) return;
    // Where queues and streams are opened and closed.
    meta->run([&, k = key(x.stream, x.name)] {
      Resource res;
      {
        std::lock_guard lk(mu);
        auto it = meta_state.find(k);
        if (it == meta_state.end() || it->second.group != x.group || it->second.on(o.id) || !all_left(it->second)) return;
        res = it->second;
      }
      log::emit(log::Level::info, "replication", "this node no longer holds a copy", {{"resource", k}});
      if (res.stream) close_stream(res.name, true);
      else close_queue(res.name, true);
      open(res);
    }, std::chrono::seconds(30));
  }
}

// ------------------------------------------------------------------ public API
Replication::Replication(Broker& broker, ReplicationOptions opts) : impl_(std::make_shared<Impl>(broker, std::move(opts))) {}
Replication::~Replication() { stop(); }

void Replication::start() {
  auto& I = *impl_;
  if (I.running.exchange(true)) return;
  std::filesystem::create_directories(I.o.dir);
  I.load_base_voters();
  I.load_sharing();
  {  // The metadata log can hold the credentials of federation links.
    std::error_code ec;
    auto meta = std::filesystem::path(I.o.dir) / "meta";
    std::filesystem::create_directories(meta, ec);
    std::filesystem::permissions(meta, std::filesystem::perms::owner_all, ec);
  }
  I.net = std::make_unique<Pool>(2);
  I.raftp = std::make_unique<Pool>(std::max(2, I.o.threads));
  I.metap = std::make_unique<Pool>(1);
  I.serve = std::make_unique<Pool>(2);
  I.forward = std::make_unique<Pool>(2);
  for (int i = 0; i < kForwarders; ++i) I.forwards.push_back(asio::make_strand(I.forward->io));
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
  I.meta = std::make_unique<raft::Group>(I.metap->io.get_executor(), *I.transport, I.group_opts(kMetaGroup, "meta", {}), I.meta_sm);
  std::weak_ptr<Impl> weak = impl_;
  I.broker.set_admin_extension([weak](const void* who, const json::object& req) -> std::optional<Result<json::value>> {
    auto self = weak.lock();
    if (!self) return std::nullopt;
    return self->admin(who, req);
  });
  I.meta_up = true;
  I.zones[I.o.id] = I.o.zone;
  I.news_timer = std::make_unique<asio::steady_timer>(I.serve->io);
  I.news_loop(true);
  I.keeper = std::thread([self = impl_] { self->keep_members(); });
  log::emit(log::Level::info, "replication", "replication started",
            {{"id", std::to_string(I.o.id)}, {"listen", I.transport->address()}, {"replicas", std::to_string(I.voters().size())}});
}

void Replication::stop() {
  auto& I = *impl_;
  if (!I.running.exchange(false)) return;
  I.broker.set_admin_extension(nullptr);
  {
    std::lock_guard lk(I.keeper_mu);
  }
  I.keeper_cv.notify_all();
  if (I.keeper.joinable()) I.keeper.join();
  // The metadata group first: nothing is opened or closed from here on.
  std::map<std::string, std::shared_ptr<QueueReplica>> qs;
  std::map<std::string, std::shared_ptr<StreamReplica>> ss;
  {
    std::lock_guard lk(I.mu);
    for (auto& [_, rep] : I.queues) rep->sm->stopping = true;
  }
  for (auto& rep : I.stream_groups()) rep->sm->stopping = true;
  if (I.meta) I.meta->stop();
  for (auto& rep : I.stream_groups()) rep->sm->stopping = true;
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
  for (auto& [_, rep] : ss)
    for (std::uint32_t k = 0; k < rep->leaders(); ++k) group_of(rep, k)->group->stop();
  {  // nobody will answer these any more
    std::vector<std::uint64_t> ids;
    {
      std::lock_guard lk(I.fetch_mu);
      I.asked_here = {};
      for (auto& [id, _] : I.asked) ids.push_back(id);
    }
    for (auto id : ids) I.answered(id, std::nullopt);
  }
  if (I.transport) I.transport->stop();
  if (I.serve) I.serve->stop();
  if (I.forward) I.forward->stop();
  // The stopped groups stay in place: a request thread may be about to propose on one and
  // must find it refusing. They go with the last reference to the replica.
  if (I.raftp) I.raftp->stop();
  if (I.metap) I.metap->stop();
  if (I.net) I.net->stop();
  I.transport.reset();
}

// The local copy is visible a moment before its group runs (and after it stopped): it is
// a replicated queue all the same, answered with a retryable not_leader.
// ------------------------------------------------------------------ backup of a running node
// Waits until this copy of a group has applied everything that any client was told is stored.
void Replication::Impl::catch_up(const raft::Group& g, const std::string& what, const std::function<bool()>& complete) {
  auto end = std::chrono::steady_clock::now() + std::chrono::seconds(30);
  std::optional<std::uint64_t> target;
  while (running) {
    auto st = g.status();
    if (st.stopped) throw std::runtime_error("backup: " + what + " is not running on this node");
    if (!target && st.leader && (st.leader != o.id || complete())) {
      // The leader's word counts, together with a majority: alone it might have been replaced.
      std::size_t heard = std::ranges::count(st.voters, o.id);
      bool leader = st.leader == o.id;
      std::uint64_t most = st.applied;
      for (auto v : st.voters) {
        if (v == o.id) continue;
        if (heard > st.voters.size() / 2 && leader) break;
        if (auto a = applied_on(v, st.group_id)) ++heard, leader |= v == st.leader, most = std::max(most, *a);
      }
      if (leader && heard > st.voters.size() / 2 && g.status().leader == st.leader) target = most;
    }
    if (target && g.status().applied >= *target && complete()) return;
    if (std::chrono::steady_clock::now() > end)
      throw std::runtime_error("backup: this node's copy of " + what + (target ? " does not catch up with the others: take the backup on another replica" : " has no leader and majority to compare itself with"));
    std::this_thread::sleep_for(std::chrono::milliseconds(target ? 5 : 100));
  }
  throw std::runtime_error("backup: the node is stopping");
}

std::vector<std::string> Replication::capture(storage::Capture& c) {
  using namespace std::chrono_literals;
  auto& I = *impl_;
  if (!I.running || !I.meta) throw std::runtime_error("backup: replication is not running");
  struct Part {
    std::shared_ptr<QueueReplica> q;
    std::shared_ptr<StreamReplica> s;
    std::string name, dir;
    std::uint64_t settled = 0;    // applied when "what is done" was captured
    std::uint32_t partitions = 0;
    bool log = false;             // the transaction log
    raft::Group& group() const { return q ? *q->group : *s->group; }
  };
  std::vector<Part> parts;
  std::vector<std::string> elsewhere;  // this node has no copy of these
  std::optional<Broker::Captured> own;
  struct Release {
    Impl& I;
    std::vector<Part>& parts;
    ~Release() {
      I.broker.release_capture();
      I.meta->release();
      for (auto& p : parts) {
        if (p.log)
          p.group().hold([sm = p.s->sm.get()](std::uint64_t) {
            sm->keep = false;
            for (auto& [part, upto] : sm->kept) sm->s->apply_truncate(part, upto);
            sm->kept.clear();
          }, 30s);
        p.group().release();
      }
    }
  } release{I, parts};
  const auto root = std::filesystem::path(I.o.dir);
  auto behind = [](const std::string& what) { return std::runtime_error("backup: " + what + " was replaced by a newer copy meanwhile, or is busy; try again"); };

  // 1. What exists, and what is done. Replicated queues and streams are created and deleted
  // on the metadata group's strand, so the list, its log and the node's journal agree.
  I.catch_up(*I.meta, "the cluster metadata", [&] { return !I.meta_sm.is_leader || I.meta_sm.serving(); });
  bool ok = I.meta->hold([&](std::uint64_t) {
    own = I.broker.capture_settled(c);
    std::lock_guard lk(I.mu);
    for (auto& [name, rep] : I.queues)
      if (rep->sm->out.outside()) elsewhere.push_back(Impl::key(false, name));
      else parts.push_back({rep, nullptr, "queue " + name, std::format("q-{}", rep->group_id), 0, 0, false});
    for (auto& [name, home] : I.streams) {
      auto res = I.meta_state.find(Impl::key(true, name));
      if (res == I.meta_state.end()) continue;
      bool here = true;
      for (std::uint32_t k = 0; k < home->leaders(); ++k) here = here && !group_of(home, k)->sm->out.outside();
      if (!here) {
        elsewhere.push_back(Impl::key(true, name));
        continue;
      }
      for (std::uint32_t k = 0; k < home->leaders(); ++k) {
        auto rep = group_of(home, k);
        parts.push_back({nullptr, rep, "stream " + label(*rep), Impl::stream_dir(res->second.group, k), 0, home->sm->s->partition_count(), name == kTransactionsStream});
      }
    }
  }, 30s);
  if (!ok || !I.meta->capture(c, nullptr, 30s)) throw behind("the cluster metadata");
  for (auto& p : parts)
    if (!p.group().hold([&](std::uint64_t applied) {
          p.settled = applied;
          if (p.q) p.q->sm->q->capture_settled(c);
          if (p.log) p.s->sm->keep = true;
        }, 30s))
      throw behind(p.name);

  // 2. The messages, the transaction log last: what a destination has is in it.
  std::ranges::stable_partition(parts, [](auto& p) { return !p.log; });
  for (auto& p : parts) {
    if (p.log) I.broker.capture_messages(c, *own);
    I.catch_up(p.group(), p.name, [&] {
      auto ready = [](auto& sm) { return sm.synced && (!sm.is_leader || sm.serving()); };
      return p.q ? ready(*p.q->sm) : ready(*p.s->sm);
    });
    auto stores = [&] {
      if (p.q) p.q->sm->q->capture_messages(c);
      else p.s->sm->s->capture(c, std::max(p.partitions, p.s->sm->s->partition_count()), p.s->sm->index, p.s->sm->count);
      c.file_if_exists(root / p.dir / "copied");
    };
    if (!p.group().capture(c, stores, 30s)) throw behind(p.name);
  }
  if (parts.empty() || !parts.back().log) I.broker.capture_messages(c, *own);

  // 3. The groups' logs reach further than what was captured as done. Later entries that say
  // so are taken out: what they followed from may be in another group, and missing there.
  for (auto& p : parts) {
    auto file = root / p.dir / "log";
    auto it = c.find(file);
    if (!it) continue;
    c.replace(file, raft::edit_log(it->from.string(), it->size, [&](raft::Entry& e) {
      if (e.index <= p.settled || e.type != raft::EntryType::normal || e.data.empty()) return;
      auto op = static_cast<std::uint8_t>(e.data[0]);
      if (p.q ? op == kSettle : op == kSCommit || op == kSDropGroup || (p.log && op == kSTruncate)) e.data.clear();
    }, I.o.crypt));
  }
  return elsewhere;
}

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

Replication::Leader Replication::partition_leader(const std::string& stream, std::uint32_t partition) const {
  Leader l;
  if (auto home = impl_->find_stream(stream)) {
    auto rep = group_of(home, partition);
    l.local = rep->sm->serving();
    if (l.local) l.id = impl_->o.id;
    else if (!rep->sm->is_leader) l.id = rep->sm->leader;
    l.fresh = !l.id && (!rep->sm->led || rep->sm->is_leader);
    l.address = impl_->client_addr(l.id);
  }
  return l;
}

std::uint32_t Replication::stream_leaders(const std::string& stream) const {
  auto rep = impl_->find_stream(stream);
  return rep ? rep->leaders() : 0;
}

Replication::Leader Replication::metadata_leader() const {
  Leader l;
  l.local = impl_->meta_sm.is_leader;
  l.id = l.local ? impl_->o.id : impl_->meta_sm.leader.load();
  l.address = impl_->client_addr(l.id);
  return l;
}

bool Replication::outside() const {
  auto& I = *impl_;
  if (!I.meta) return true;
  auto st = I.meta->status();
  return std::ranges::find(st.voters, I.o.id) == st.voters.end();
}

std::vector<std::uint64_t> Replication::members(const std::string& stream) const { return impl_->members_of(true, stream); }
std::uint64_t Replication::id() const { return impl_->o.id; }
std::map<std::uint64_t, std::string> Replication::clients() const { return [&] {
  std::map<std::uint64_t, std::string> out;
  for (auto& [id, m] : impl_->member_list())
    if (!m.client.empty()) out[id] = m.client;
  return out;
}(); }

Error Replication::not_leader(const std::string& queue) const {
  auto l = leader(queue);
  return not_leader_error("queue " + queue, l.id, l.address);
}

void Replication::create_queue(QueueConfig cfg, Done done) {
  auto& I = *impl_;
  if (!I.meta_sm.is_leader) return done(std::unexpected(not_leader_error("the cluster metadata", I.meta_sm.leader, I.client_addr(I.meta_sm.leader))));
  I.meta->propose(json::serialize(json::object{{"op", "create"}, {"config", cfg.to_json()}, {"voters", I.first_voters()}}), [done](const raft::Result& r) {
    if (r.ok()) done({});
    else done(err(Errc::unavailable, std::string("replication: ") + raft::to_string(r.status)));
  });
}

Result<void> Replication::create_stream(json::object config) {
  auto who = auth::Principal::allow_all("replication");
  auto r = impl_->admin(&who, json::object{{"op", "stream.create"}, {"config", std::move(config)}});
  if (!r) return err(Errc::invalid_argument, "not a replicated stream");
  if (!*r) return std::unexpected(r->error());
  return {};
}

void Replication::delete_queue(const std::string& name, Done done) {
  auto& I = *impl_;
  if (!I.meta_sm.is_leader) return done(std::unexpected(not_leader_error("the cluster metadata", I.meta_sm.leader, I.client_addr(I.meta_sm.leader))));
  I.meta->propose(json::serialize(json::object{{"op", "delete"}, {"name", name}}), [done](const raft::Result& r) {
    if (r.ok()) done({});
    else done(err(Errc::unavailable, std::string("replication: ") + raft::to_string(r.status)));
  });
}

void Replication::reload_tls() {
  auto& o = impl_->o;
  if (impl_->transport && !o.tls_cert.empty()) impl_->transport->set_tls({o.tls_cert, o.tls_key, o.tls_ca, o.tls_cn_prefix});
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
void put_acks(Writer& w, const std::vector<PublishAck>& acks) {
  for (auto& x : acks) w.varint((x.offset + 1) << 1 | (x.duplicate ? 1 : 0));  // 0: kTxnApplied
}
Result<std::vector<PublishAck>> get_acks(const Result<std::string>& a, const std::string& name, const std::vector<std::uint32_t>& ps) {
  if (!a) return std::unexpected(a.error());
  std::vector<PublishAck> acks;
  try {
    Reader r(*a);
    for (auto p : ps) {
      auto off = r.varint();
      acks.push_back({name, p, (off >> 1) - 1, (off & 1) != 0});
    }
  } catch (const std::exception&) {
    return err(Errc::unavailable, "outcome unknown: unreadable answer of a leader");
  }
  return acks;
}
struct StreamWriter final : Stream::Replicator {
  std::weak_ptr<Replication::Impl> impl;
  std::weak_ptr<StreamReplica> rep;
  Result<std::vector<PublishAck>> publish(std::vector<Message> ms, std::optional<std::uint32_t> partition) override;
  void truncate(std::vector<std::pair<std::uint32_t, std::uint64_t>> upto) override {
    auto self = impl.lock();
    auto rp = rep.lock();
    if (!self || !rp || !rp->group) return;
    self->truncate(rp, upto, [](Result<void>) {});
  }
  bool leading() const override {
    auto rp = rep.lock();
    return rp && rp->sm->serving();
  }
  bool leading(std::uint32_t p) const override {
    auto rp = rep.lock();
    return rp && group_of(rp, p)->sm->serving();
  }
  bool held() const override {
    auto rp = rep.lock();
    return rp && !rp->sm->out.outside();
  }
  std::optional<Error> read_refusal(std::optional<std::uint32_t> p) const override {
    auto self = impl.lock();
    auto rp = rep.lock();
    if (!self || !rp) return Error{Errc::unavailable, "replication is stopping on this node"};
    auto g = p ? group_of(rp, *p) : rp;
    if (g->sm->serving()) return std::nullopt;
    if (g->sm->out.outside()) return self->stream_not_leader(rp->sm->name, *g);  // no copy here
    // The stream's leader has consumer groups to serve, whoever leads the partition.
    if (!rp->sm->serving() && !rp->sm->s->config().follower_reads) return self->stream_not_leader(rp->sm->name, *g);
    if (g->sm->synced) return std::nullopt;
    return Error{Errc::unavailable, "this replica is copying the stream " + rp->sm->name + " from another one; retry"};
  }
  json::object describe() const override {
    auto self = impl.lock();
    auto rp = rep.lock();
    if (!self || !rp || !rp->group) return {};
    auto st = rp->group->status();
    auto l = rp->sm->leader.load();
    json::array replicas, in_sync;
    for (auto v : self->members_of(true, rp->sm->name)) replicas.push_back(v);
    json::object o{{"group", rp->group_id},
                   {"role", rp->sm->is_leader ? "leader" : "follower"},
                   {"serving", rp->sm->serving()},
                   {"synced", rp->sm->synced && !rp->sm->out.outside()},
                   {"held", !rp->sm->out.outside()},
                   {"leader", l},
                   {"leader_client", self->client_addr(l)},
                   {"replicas", std::move(replicas)}};
    if (rp->sm->is_leader) {  // only the leader knows how far the others are
      in_sync.push_back(self->o.id);
      for (auto& p : st.peers)
        if (p.active && p.match >= st.commit && std::ranges::find(st.learners, p.id) == st.learners.end()) in_sync.push_back(p.id);
      o["in_sync"] = std::move(in_sync);
    }
    if (!rp->more.empty()) {
      json::array ls;  // of partition p: element p % leaders
      for (std::uint32_t k = 0; k < rp->leaders(); ++k) ls.push_back(group_of(rp, k)->sm->leader.load());
      o["partition_leaders"] = std::move(ls);
    }
    return o;
  }
};
}  // namespace

void Replication::Impl::open_stream(const Resource& res) {
  auto& name = res.name;
  auto& cfgj = res.config;
  auto gid = res.group;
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
  std::weak_ptr<Impl> weak = weak_from_this();
  auto count = s->config().leaders;
  auto cfg_mu = std::make_shared<std::mutex>();
  auto make = [&](std::uint32_t k) {
    auto rep = std::make_shared<StreamReplica>();
    rep->group_id = gid + k * kPartGroupStep;
    rep->sm = std::make_unique<StreamSM>();
    auto& sm = *rep->sm;
    sm.name = name;
    sm.broker = &broker;
    sm.s = s;
    sm.self = o.id;
    sm.index = k;
    sm.count = count;
    sm.once->enabled = o.write_once;
    sm.once->stream = true;
    sm.once->store = [s](std::uint32_t p) { return s->store(p); };
    sm.once->mine = [k, count](std::uint32_t p) { return p % count == k; };
    sm.cfg_mu = cfg_mu;
    sm.next.assign(s->partition_count(), 0);
    sm.peers = [weak, name] {
      auto self = weak.lock();
      return self ? self->members_of(true, name) : std::vector<std::uint64_t>{};
    };
    sm.fetch = [weak, name](std::uint64_t peer, std::uint32_t p, std::uint64_t from, std::uint64_t until) -> std::optional<StreamSM::Chunk> {
      auto self = weak.lock();
      if (!self) return std::nullopt;
      return self->fetch_stream_chunk(peer, name, p, from, until);
    };
    bool waits = prepare_group(sm.out, res, stream_dir(gid, k));
    rep->group = std::make_unique<raft::Group>(raftp->io.get_executor(), *transport, group_opts(rep->group_id, stream_dir(gid, k), res.voters, waits), sm);
    sm.started = true;
    return rep;
  };
  auto rep = make(0);
  for (std::uint32_t k = 1; k < count; ++k) rep->more.push_back(make(k));
  auto writer = std::make_shared<StreamWriter>();
  writer->impl = weak;
  writer->rep = rep;
  {
    std::lock_guard lk(mu);
    streams[name] = rep;
  }
  s->set_replicator(std::move(writer));
  log::emit(log::Level::info, "replication", "replicated stream open",
            {{"stream", name}, {"group", std::to_string(gid)}, {"leaders", std::to_string(count)}, {"replicas", std::to_string(res.members.empty() ? voters().size() : res.members.size())}});
}

void Replication::Impl::close_stream(const std::string& name, bool moved) {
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
  for (std::uint32_t k = 0; k < rep->leaders(); ++k) group_of(rep, k)->sm->stopping = true;
  rep->sm->s->set_replicator(nullptr);
  std::error_code ec;
  for (std::uint32_t k = 0; k < rep->leaders(); ++k) group_of(rep, k)->group->stop();
  for (auto k = rep->leaders(); k-- > 0;) std::filesystem::remove_all(std::filesystem::path(o.dir) / stream_dir(rep->group_id, k), ec);
  broker.groups().drop_members(name);
  if (!moved) return (void)broker.delete_stream(name, true);
  broker.groups().replace_offsets(name, {});
  if (auto r = broker.empty_copy(true, name); !r) throw std::runtime_error("stream " + name + ": " + r.error().message);
}

Result<std::vector<PublishAck>> StreamWriter::publish(std::vector<Message> ms, std::optional<std::uint32_t> partition) {
  auto self = impl.lock();
  auto rp = rep.lock();
  if (!self || !rp) return err(Errc::unavailable, "replication is stopping on this node");
  if (Replication::internal(rp->sm->name)) return err(Errc::forbidden, "stream " + rp->sm->name + " is written by the server only");
  auto p = std::make_shared<std::promise<Result<std::vector<PublishAck>>>>();
  auto f = p->get_future();
  self->publish_stream(rp, std::move(ms), partition, [p](Result<std::vector<PublishAck>> r) { p->set_value(std::move(r)); }, {});
  if (f.wait_for(std::chrono::seconds(15)) != std::future_status::ready)
    return err(Errc::unavailable, "outcome unknown: no majority answered in time");
  return f.get();
}

void Replication::Impl::publish_stream(const std::shared_ptr<StreamReplica>& rep, std::vector<Message> ms,
                                       std::optional<std::uint32_t> partition, Replication::StreamDone done, std::function<bool()> admit, bool forward) {
  auto& name = rep->sm->name;
  forward = forward && !rep->sm->serving();
  if (rep->more.empty() && !rep->sm->serving() && !forward) return done(std::unexpected(stream_not_leader(name, *rep)));
  if (ms.empty()) return done(std::vector<PublishAck>{});
  for (auto& m : ms)
    if (m.subject.empty()) m.subject = name;
  auto parts = rep->sm->s->prepare_replicated(ms, partition);
  if (!parts) return done(std::unexpected(parts.error()));
  if (rep->more.empty() && !forward) return publish_part(rep, std::move(ms), std::move(*parts), std::move(done), std::move(admit));

  // Several leaders: each gets its messages, and the answers are put together.
  struct Split {
    std::mutex mu;
    std::vector<PublishAck> acks;
    std::size_t left = 0;
    bool stored = false, unknown = false;
    std::optional<Error> error;
    Replication::StreamDone done;
  };
  std::map<std::uint32_t, std::vector<std::size_t>> by;
  for (std::size_t i = 0; i < ms.size(); ++i) by[(*parts)[i] % rep->leaders()].push_back(i);
  auto split = std::make_shared<Split>();
  split->acks.resize(ms.size());
  split->left = by.size();
  split->done = std::move(done);
  for (auto& [k, idx] : by) {
    std::vector<Message> some;
    std::vector<std::uint32_t> ps;
    for (auto i : idx) some.push_back(std::move(ms[i])), ps.push_back((*parts)[i]);
    Replication::StreamDone part_done = [split, idx = std::move(idx)](Result<std::vector<PublishAck>> r) {
      std::unique_lock lk(split->mu);
      if (r && r->size() == idx.size()) {
        split->stored = true;
        for (std::size_t j = 0; j < idx.size(); ++j) split->acks[idx[j]] = std::move((*r)[j]);
      } else {
        auto e = r ? Error{Errc::internal, "incomplete answer of a partition's leader"} : r.error();
        split->unknown |= e.message.starts_with("outcome unknown");
        if (!split->error || e.message.starts_with("outcome unknown")) split->error = std::move(e);
      }
      if (--split->left) return;
      lk.unlock();
      if (!split->error) return split->done(std::move(split->acks));
      if (split->stored && !split->unknown) split->error->message = "outcome unknown: a part of the batch was stored, the rest not: " + split->error->message;
      if (split->stored) split->error->code = Errc::unavailable;
      split->done(std::unexpected(std::move(*split->error)));
    };
    auto g = group_of(rep, k);
    if (g->sm->serving()) {
      publish_part(g, std::move(some), std::move(ps), std::move(part_done), {});
      continue;
    }
    to_leader(g, kToPublish, [&](Writer& w) {
      w.varint(some.size());
      for (std::size_t j = 0; j < some.size(); ++j) {
        w.varint(ps[j]);
        encode_message(w, some[j]);
      }
    }, [name = rep->sm->name, ps, part_done = std::move(part_done)](Result<std::string> a) { part_done(get_acks(a, name, ps)); });
  }
}

void Replication::Impl::to_node(std::uint64_t to, std::uint32_t index, const std::string& name, std::uint8_t op, const std::function<void(Writer&)>& body,
                                std::function<void(Result<std::string>)> cb) {
  if (!running || !net || !transport || !transport->connected(to))
    return cb(err(Errc::unavailable, std::format("replication: no connection to replica {}, nothing was stored; retry", to)));
  auto id = next_fetch.fetch_add(1);
  auto timer = std::make_shared<asio::steady_timer>(net->io);
  {
    std::lock_guard lk(fetch_mu);
    asked[id] = [cb](std::optional<std::string> a) {
      if (!a) return cb(err(Errc::unavailable, "outcome unknown: the partition's leader did not answer in time"));
      try {
        Reader r(*a);
        if (auto code = r.u8()) return cb(std::unexpected(Error{static_cast<Errc>(code - 1), r.str()}));
        cb(a->substr(1));
      } catch (const std::exception&) {
        cb(err(Errc::unavailable, "outcome unknown: unreadable answer of a partition's leader"));
      }
    };
  }
  watch(id, to, timer, std::chrono::steady_clock::now(), std::chrono::seconds(10));
  std::string out;
  Writer w(out);
  w.fixed(id);
  w.varint(index);
  w.str(name);
  w.u8(op);
  body(w);
  if (transport->send_raw(to, kPartReq, out)) return;
  // Not sent. The entry may be answered by a node that is stopping: then it is gone.
  std::string no;
  Writer nw(no);
  nw.u8(static_cast<std::uint8_t>(Errc::unavailable) + 1);
  nw.str("replication: the link to the partition's leader is full, nothing was stored; retry");
  answered(id, std::move(no));
}

void Replication::Impl::on_part_request(std::uint64_t from, std::string_view bytes) {
  std::uint64_t id;
  std::uint32_t k;
  std::string stream;
  try {
    Reader r(bytes);
    id = r.fixed<std::uint64_t>();
    k = static_cast<std::uint32_t>(r.varint());
    stream = r.str();
  } catch (const std::exception&) {
    return;
  }
  if (forwards.empty()) return;
  asio::post(forwards[(std::hash<std::string>{}(stream) + k) % forwards.size()], [self = shared_from_this(), from, id, k, stream, req = std::string(bytes)] {
    auto reply = [self, from, id](Result<std::string> a) {
      std::string out;
      Writer w(out);
      w.fixed(id);
      w.u8(a ? 0 : static_cast<std::uint8_t>(a.error().code) + 1);
      if (a) out += *a;
      else w.str(a.error().message);
      if (self->running && self->transport) self->transport->send_raw(from, kAskResp, out);
    };
    auto stored = [reply](Result<std::vector<PublishAck>> a) {
      if (!a) return reply(std::unexpected(a.error()));
      std::string out;
      Writer w(out);
      put_acks(w, *a);
      reply(std::move(out));
    };
    if (k == kQueueTarget) {
      auto q = self->find(stream);
      if (!q) return reply(err(Errc::unavailable, "not_leader: this replica does not have the queue " + stream + " yet; retry"));
      std::vector<Message> ms;
      TxnBatch txn;
      try {
        Reader r(req);
        r.fixed<std::uint64_t>();
        r.varint();
        r.str();
        if (r.u8() != kToTxn) return reply(err(Errc::invalid_argument, "unknown request to a queue's leader"));
        txn.log = r.varint();
        txn.upto = r.varint();
        for (auto n = r.varint(); n > 0; --n) {
          txn.txns.push_back(r.varint());
          r.varint();
          ms.push_back(decode_message(r));
        }
      } catch (const std::exception& e) {
        return reply(err(Errc::unavailable, std::string("unreadable request to a queue's leader: ") + e.what()));
      }
      return self->publish_txn_jobs(q, std::move(ms), std::move(txn), stored);
    }
    auto home = self->find_stream(stream);
    if (!home || k >= home->leaders()) return reply(err(Errc::unavailable, "not_leader: this replica does not have the stream " + stream + " yet; retry"));
    auto rep = group_of(home, k);
    try {
      Reader r(req);
      r.fixed<std::uint64_t>();
      r.varint();
      r.str();
      auto op = r.u8();
      if (op == kToPublish || op == kToTxn) {
        std::optional<TxnBatch> txn;
        if (op == kToTxn) {
          txn.emplace().log = r.varint();
          txn->upto = r.varint();
        }
        std::vector<Message> ms;
        std::vector<std::uint32_t> ps;
        auto known = rep->sm->s->partition_count();
        for (auto n = r.varint(); n > 0; --n) {
          if (txn) txn->txns.push_back(r.varint());
          ps.push_back(static_cast<std::uint32_t>(r.varint()));
          if (ps.back() % home->leaders() != k) return reply(err(Errc::invalid_argument, "partition of another leader"));
          if (ps.back() >= known) return reply(err(Errc::unavailable, "replication: the partition's leader has not added it yet, nothing was stored; retry"));
          ms.push_back(decode_message(r));
        }
        self->publish_part(rep, std::move(ms), std::move(ps), stored, {}, std::move(txn));
      } else if (op == kToTruncate) {
        std::string d;
        Writer w(d);
        w.u8(kSTruncate);
        d += req.substr(req.size() - r.remaining());
        self->propose_stream(rep, std::move(d), [reply](Result<void> a) { a ? reply(std::string()) : reply(std::unexpected(a.error())); });
      } else if (op == kToPurge) {
        self->purge_part(rep, [reply](Result<void> a) { a ? reply(std::string()) : reply(std::unexpected(a.error())); });
      } else if (op == kToMirror || op == kToMirrorEnd) {
        std::string d(1, static_cast<char>(op == kToMirror ? kSMirror : kSMirrorEnd));
        d += req.substr(req.size() - r.remaining());
        auto done = [reply](Result<void> a) { a ? reply(std::string()) : reply(std::unexpected(a.error())); };
        if (op == kToMirror) self->propose_mirror(rep, std::move(d), done);
        else self->propose_stream(rep, std::move(d), done);
      } else if (op == kToPromote) {
        self->promote(home, [reply](Result<void> a) { a ? reply(std::string()) : reply(std::unexpected(a.error())); });
      } else {
        reply(err(Errc::invalid_argument, "unknown request to a partition's leader"));
      }
    } catch (const std::exception& e) {
      reply(err(Errc::unavailable, std::string("unreadable request to a partition's leader: ") + e.what()));
    }
  });
}

// Every group cuts its own partitions; `done` gets the first error.
void Replication::Impl::truncate(const std::shared_ptr<StreamReplica>& home, const std::vector<std::pair<std::uint32_t, std::uint64_t>>& upto,
                                 Replication::Done done) {
  std::map<std::uint32_t, std::string> by;
  std::map<std::uint32_t, std::uint64_t> n;
  for (auto [p, _] : upto) ++n[p % home->leaders()];
  for (auto& [k, c] : n) Writer(by[k]).varint(c);
  for (auto [p, at] : upto) {
    Writer w(by[p % home->leaders()]);
    w.varint(p);
    w.varint(at);
  }
  if (by.empty()) return done({});
  struct All {
    std::mutex mu;
    std::size_t left;
    Result<void> r;
    Replication::Done done;
  };
  auto all = std::make_shared<All>();
  all->left = by.size();
  all->done = std::move(done);
  auto one = [all](Result<void> r) {
    std::unique_lock lk(all->mu);
    if (!r && all->r) all->r = std::move(r);
    if (--all->left) return;
    lk.unlock();
    all->done(std::move(all->r));
  };
  for (auto& [k, body] : by) {
    auto g = group_of(home, k);
    if (g->sm->serving() || home->more.empty()) {
      propose_stream(g, std::string(1, static_cast<char>(kSTruncate)) + body, one);
    } else {
      to_leader(g, kToTruncate, [&](Writer& w) { w.raw(body); }, [one](Result<std::string> a) { a ? one({}) : one(std::unexpected(a.error())); });
    }
  }
}

void Replication::Impl::purge_part(const std::shared_ptr<StreamReplica>& rep, Replication::Done done) {
  if (!rep->sm->serving()) return done(std::unexpected(stream_not_leader(rep->sm->name, *rep)));
  auto& s = *rep->sm->s;
  std::string d;
  Writer w(d);
  w.u8(kSTruncate);
  std::vector<std::uint32_t> ps;
  for (std::uint32_t p = rep->sm->index, n = s.partition_count(); p < n; p += rep->sm->count) ps.push_back(p);
  w.varint(ps.size());
  for (auto p : ps) {
    w.varint(p);
    w.varint(s.end_offset(p));
  }
  propose_stream(rep, std::move(d), std::move(done));
}

// Streams with several leaders: a node that leads at least two groups more than another
// replica gives it one. The first group stays where it is; its members would have to move.
void Replication::Impl::balance() {
  std::vector<std::shared_ptr<StreamReplica>> homes;
  {
    std::lock_guard lk(mu);
    for (auto& [_, rep] : streams)
      if (!rep->more.empty()) homes.push_back(rep);
  }
  auto want = voters();
  for (auto& home : homes) {
    std::map<std::uint64_t, int> leads;
    for (auto v : want) leads[v] = 0;
    bool all = true;
    for (std::uint32_t k = 0; k < home->leaders(); ++k) {
      auto l = group_of(home, k)->sm->leader.load();
      if (l) ++leads[l];
      else all = false;
    }
    if (!all) continue;  // an election is going on
    for (auto& rep : home->more) {
      if (!rep->sm->serving()) continue;
      auto st = rep->group->status();
      if (now_ms() - st.last_leader_change_ms < 3'000) continue;
      std::uint64_t to = 0;
      for (auto& p : st.peers) {
        if (!leads.contains(p.id) || std::ranges::find(want, p.id) == want.end() || std::ranges::find(st.voters, p.id) == st.voters.end()) continue;
        if (!p.active || !p.can_vote || p.lag > kCaughtUp || leads[p.id] + 2 > leads[o.id]) continue;
        if (!to || leads[p.id] < leads[to]) to = p.id;
      }
      if (!to) continue;
      log::emit(log::Level::info, "replication", "moving the leadership of some partitions", {{"stream", label(*rep)}, {"to", std::to_string(to)}});
      rep->group->transfer_leadership(to);
      break;  // the next one at the next round, when this has settled
    }
  }
}

// Queues and streams with one leader: the node that leads the most gives one away, one at a
// time, as long as another one leads at least two fewer. A difference of one moves nothing.
void Replication::Impl::balance_all() {
  std::map<std::uint64_t, int> leads;
  auto want = voters();
  for (auto v : want) leads[v] = 0;
  std::vector<std::pair<raft::Group*, std::string>> mine;
  std::vector<std::shared_ptr<void>> hold;
  bool all = true;
  auto look = [&](auto& rep, const std::string& what, bool movable) {
    if (auto l = rep->sm->leader.load()) ++leads[l];
    else all = false;
    if (movable && rep->sm->serving()) mine.emplace_back(rep->group.get(), what), hold.push_back(rep);
  };
  {
    std::lock_guard lk(mu);
    for (auto& [n, rep] : queues) look(rep, "queue " + n, true);
    for (auto& [n, rep] : streams) {
      look(rep, "stream " + n, rep->more.empty() && !Replication::internal(n));
      for (auto& x : rep->more) look(x, "", false);  // balance() shares these
    }
  }
  if (!all) return;  // an election is going on
  for (auto& [g, what] : mine) {
    auto st = g->status();
    if (now_ms() - st.last_leader_change_ms < 3'000) continue;
    std::uint64_t to = 0;
    for (auto& p : st.peers) {
      if (!leads.contains(p.id) || std::ranges::find(want, p.id) == want.end() || std::ranges::find(st.voters, p.id) == st.voters.end()) continue;
      if (!p.active || !p.can_vote || p.lag > kCaughtUp || leads[p.id] + 2 > leads[o.id]) continue;
      if (!to || leads[p.id] < leads[to]) to = p.id;
    }
    if (!to) continue;
    log::emit(log::Level::info, "replication", "moving a leadership to share the load", {{"group", what}, {"to", std::to_string(to)}});
    g->transfer_leadership(to);
    return;  // the next one at the next round
  }
}

void Replication::Impl::publish_part(const std::shared_ptr<StreamReplica>& rep, std::vector<Message> ms, std::vector<std::uint32_t> parts,
                                     Replication::StreamDone done, std::function<bool()> admit, std::optional<TxnBatch> txn) {
  auto& sm = *rep->sm;
  auto& s = *sm.s;
  if (!sm.serving()) return done(std::unexpected(stream_not_leader(sm.name, *rep)));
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
      auto it = sm.inflight_seqs.find({parts[i], std::string(q->first)});
      busy = it != sm.inflight_seqs.end() && q->second <= it->second.max;
    } else {
      busy = window && sm.inflight_ids.contains(ms[i].msg_id);
    }
    if (!busy) continue;
    if (admit) {
      lk.unlock();
      return done(err(Errc::unavailable, "message id " + ms[i].msg_id + " is still being written by an earlier request; retry"));
    }
    sm.waiting.push_back([self = shared_from_this(), rep, ms = std::move(ms), parts = std::move(parts), txn = std::move(txn), done = std::move(done)]() mutable {
      self->publish_part(rep, std::move(ms), std::move(parts), std::move(done), {}, std::move(txn));
    });
    return;
  }
  // 2. Repeats of what is stored, or of an earlier message of this batch.
  std::map<std::string, std::size_t> first_of;                                   // window ids
  std::map<std::pair<std::uint32_t, std::string>, std::size_t> last_of;          // producer -> its last accepted
  std::uint64_t repeats = 0;
  for (std::size_t i = 0; i < ms.size(); ++i) {
    auto& m = ms[i];
    auto p = parts[i];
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
  if (pend->accepted.empty() && !txn) {  // a transaction is recorded even then: it has been applied
    lk.unlock();
    return done(std::move(pend->acks));
  }
  // 3. One entry for the batch.
  std::string data;
  Writer w(data);
  w.u8(txn ? kSTxn : kSPublish);
  w.svarint(now);
  w.varint(s.duplicates());
  if (txn) w.varint(txn->log), w.varint(txn->upto);
  w.varint(pend->accepted.size());
  for (auto i : pend->accepted) {
    if (txn) w.varint(txn->txns[i]);
    w.varint(parts[i]);
    encode_message(w, ms[i]);
    pend->acks[i] = {sm.name, parts[i], 0, false};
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

void Replication::Impl::publish_txn_jobs(const std::shared_ptr<QueueReplica>& rep, std::vector<Message> ms, TxnBatch txn, Replication::StreamDone done) {
  auto& name = rep->sm->name;
  if (!rep->sm->serving()) {
    auto l = rep->sm->is_leader ? 0 : rep->sm->leader.load();
    return done(std::unexpected(not_leader_error("queue " + name, l, client_addr(l))));
  }
  auto pre = rep->sm->q->prepare_replicated(ms, true);
  std::vector<PublishAck> acks(ms.size());
  std::vector<std::size_t> accepted;
  std::string body, data;
  Writer b(body), w(data);
  for (std::size_t i = 0; i < ms.size(); ++i) {
    acks[i].stream = name;
    if (pre[i]) {
      acks[i].duplicate = true;
      acks[i].offset = *pre[i] ? **pre[i] : Replication::kTxnApplied;  // the second of the same id
      continue;
    }
    b.varint(txn.txns[i]);
    encode_message(b, ms[i]);
    accepted.push_back(i);
  }
  w.u8(kTxn);
  w.varint(txn.log);
  w.varint(txn.upto);
  w.varint(accepted.size());
  w.raw(body);
  rep->group->propose(std::move(data), [rep, self = shared_from_this(), accepted = std::move(accepted), acks = std::move(acks), done = std::move(done)](const raft::Result& r) mutable {
    if (!r.ok()) return done(std::unexpected(write_error("queue " + rep->sm->name, r, self->client_addr(r.leader))));
    {
      std::lock_guard lk(rep->sm->mu);
      auto it = rep->sm->txn_seqs.find(r.index);
      for (std::size_t k = 0; k < accepted.size(); ++k)
        acks[accepted[k]].offset = it == rep->sm->txn_seqs.end() ? Replication::kTxnApplied : it->second[k];
      if (it != rep->sm->txn_seqs.end()) rep->sm->txn_seqs.erase(it);
    }
    done(std::move(acks));
  });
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
    // Everything that could fail on the replicas is checked here: they must all succeed.
    if (!Partitioners::instance().contains(c->partitioner)) return Out(err(Errc::invalid_argument, "unknown partitioner: " + c->partitioner));
    if (!storage::StorageBackends::instance().contains(c->storage)) return Out(err(Errc::invalid_argument, "unknown storage backend: " + c->storage));
    if (c->storage != "file") return Out(err(Errc::invalid_argument, "replicated streams use the file storage backend"));
    if (c->subjects.empty()) c->subjects = {name};
    if (auto s = broker.stream(name)) {
      if (!find_stream(name)) return Out(err(Errc::already_exists, "stream " + name + " already exists (not replicated)"));
      c->replicas = s->config().replicas;  // made when the cluster had another size: still the same stream
      c->mirror = s->config().mirror, c->epoch = s->config().epoch;  // not a setting
      if (s->config().to_json() == c->to_json()) return ok();
      return Out(err(Errc::already_exists, "stream " + name + " already exists with a different configuration"));
    }
    json::object entry{{"op", "stream.create"}, {"config", c->to_json()}, {"voters", first_voters()}};
    if (c->replicas != voters().size() || req.contains("nodes")) {
      auto on = place_new(req, c->replicas, key(true, name));
      if (!on) return Out(std::unexpected(on.error()));
      entry["voters"] = entry["members"] = json::array(on->begin(), on->end());
    }
    auto count = broker.streams().size();
    if (auto max = broker.config().max_streams; max && count >= max) return Out(err(Errc::limit_exceeded, "max_streams reached"));
    if (auto t = broker.tenants().owner_of(name); !t.empty()) {
      std::uint64_t n = 0;
      for (auto& x : broker.streams()) n += x->config().name.starts_with(t + ".");
      if (auto q = broker.tenants().check(t, "streams", n); !q) return Out(std::unexpected(q.error()));
    }
    if (auto r = meta_op(std::move(entry)); !r) return Out(std::unexpected(r.error()));
    // The stream's own group still has to elect its first leader; wait for it, so that a
    // publish right after the create finds one.
    for (int i = 0; i < 100; ++i) {
      auto rep = find_stream(name);
      bool led = rep != nullptr;
      for (std::uint32_t k = 0; led && k < rep->leaders(); ++k) {
        auto g = group_of(rep, k);
        led = g->sm->serving() || (g->sm->leader && g->sm->leader != o.id);
      }
      if (led) break;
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
      if (auto no = s.read_refusal(p)) return Out(std::unexpected(*no));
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
    if (auto no = rep->sm->s->write_refusal()) return Out(std::unexpected(*no));
    if (rep->sm->s->config().deny_purge) return Out(err(Errc::forbidden, "stream has deny_purge set"));
    if (!rep->sm->serving()) return Out(std::unexpected(stream_not_leader(name, *rep)));
    for (std::uint32_t k = 0; k < rep->leaders(); ++k) {
      auto g = group_of(rep, k);
      auto r = wait([&](Replication::Done done) {
        if (g->sm->serving()) return purge_part(g, std::move(done));
        to_leader(g, kToPurge, [](Writer&) {}, [done = std::move(done)](Result<std::string> a) { a ? done({}) : done(std::unexpected(a.error())); });
      });
      if (!r) return Out(std::unexpected(r.error()));
    }
    return ok();
  }
  if (op == "stream.update") {
    if (auto no = manage(name)) return no;
    auto c = StreamConfig::from_json(cfg);
    if (!c) return Out(std::unexpected(c.error()));
    auto cur = rep->sm->s->config();
    if (!cur.mirror.empty())
      return Out(err(Errc::rejected, "stream " + name + " is a copy kept by the federation link " + cur.mirror + ": its settings follow the source until it is promoted"));
    c->mirror.clear(), c->epoch = cur.epoch;
    if (c->subjects.empty()) c->subjects = {name};
    if (!cfg.contains("replicas")) c->replicas = cur.replicas;
    if (!cfg.contains("leaders")) c->leaders = cur.leaders;
    if (c->leaders != cur.leaders) return Out(err(Errc::invalid_argument, "leaders cannot change; create a new stream"));
    if (c->replicas != cur.replicas) return Out(err(Errc::invalid_argument, "replicas is changed with `rsxctl replicas place`"));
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
    auto v = members_of(true, name);
    if (!to || std::find(v.begin(), v.end(), to) == v.end()) return Out(err(Errc::invalid_argument, "to must be the id of a replica that holds it"));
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
                                 std::function<bool()> admit, bool forward) {
  auto rep = impl_->find_stream(stream);
  if (!rep) return done(err(Errc::not_found, "unknown replicated stream " + stream));
  impl_->publish_stream(rep, std::move(ms), partition, std::move(done), std::move(admit), forward);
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

void Replication::truncate_stream(const std::string& stream, std::uint32_t partition, std::uint64_t upto, Done done) {
  auto rep = impl_->find_stream(stream);
  if (!rep) return done(err(Errc::not_found, "unknown replicated stream " + stream));
  impl_->truncate(rep, {{partition, upto}}, std::move(done));
}

void Replication::apply_transactions(const TxnTarget& to, std::uint64_t log, std::uint64_t upto, std::vector<TxnPiece> pieces, StreamDone done) {
  auto& I = *impl_;
  TxnBatch txn{log, upto, {}};
  std::vector<Message> ms;
  std::vector<std::uint32_t> ps;
  for (auto& p : pieces) {
    txn.txns.push_back(p.txn);
    ps.push_back(p.partition);
    ms.push_back(std::move(p.msg));
  }
  auto body = [&](Writer& w) {
    w.varint(log);
    w.varint(upto);
    w.varint(ms.size());
    for (std::size_t i = 0; i < ms.size(); ++i) {
      w.varint(txn.txns[i]);
      w.varint(ps[i]);
      encode_message(w, ms[i]);
    }
  };
  if (to.queue) {
    auto rep = I.find(to.name);
    if (!rep) return done(err(Errc::not_found, "unknown replicated queue " + to.name));
    auto l = rep->sm->leader.load();
    if (rep->sm->is_leader || !l || l == I.o.id) return I.publish_txn_jobs(rep, std::move(ms), std::move(txn), std::move(done));
    return I.to_node(l, kQueueTarget, to.name, kToTxn, body, [name = to.name, ps, done = std::move(done)](Result<std::string> a) { done(get_acks(a, name, ps)); });
  }
  auto home = I.find_stream(to.name);
  if (!home || to.group >= home->leaders()) return done(err(Errc::not_found, "unknown replicated stream " + to.name));
  auto rep = group_of(home, to.group);
  for (auto p : ps)
    if (p >= rep->sm->s->partition_count()) return done(err(Errc::unavailable, "this replica has not added the partition yet; retry"));
  if (rep->sm->serving()) return I.publish_part(rep, std::move(ms), std::move(ps), std::move(done), {}, std::move(txn));
  I.to_leader(rep, kToTxn, body, [name = to.name, ps, done = std::move(done)](Result<std::string> a) { done(get_acks(a, name, ps)); });
}

std::uint64_t Replication::stream_group(const std::string& stream) const {
  auto rep = impl_->find_stream(stream);
  return rep ? rep->group_id : 0;
}

// ------------------------------------------------------------------ copies of another cluster's streams
void Replication::Impl::propose_mirror(const std::shared_ptr<StreamReplica>& rep, std::string entry, Replication::Done done) {
  if (!rep->sm->serving()) return done(std::unexpected(stream_not_leader(rep->sm->name, *rep)));
  rep->group->propose(std::move(entry), [done = std::move(done), rep, self = shared_from_this()](const raft::Result& r) {
    auto& sm = *rep->sm;
    auto it = r.ok() ? sm.results.find(r.index) : sm.results.end();
    if (it == sm.results.end()) return done(std::unexpected(write_error("stream " + sm.name, r, self->client_addr(r.leader))));
    bool stored = it->second.front() != Replication::kTxnApplied;
    sm.results.erase(it);
    if (stored) return done({});
    done(err(Errc::conflict, "stream " + sm.name + ": the copy ends elsewhere, or was promoted; nothing was stored"));
  });
}

// First every group stops taking what a link still sends, then the stream opens for writing.
// When this fails in between, the stream stays closed for both, and the call is repeated.
void Replication::Impl::promote(const std::shared_ptr<StreamReplica>& home, Replication::Done done) {
  auto cfg = home->sm->s->config();
  if (!home->sm->serving()) return done(std::unexpected(stream_not_leader(home->sm->name, *home)));
  if (cfg.mirror.empty()) return done({});
  cfg.mirror.clear();
  ++cfg.epoch;
  std::string config;
  Writer c(config);
  c.u8(kSConfig);
  c.str(json::serialize(cfg.to_json()));
  struct All {
    std::mutex mu;
    std::size_t left;
    std::optional<Error> error;
  };
  auto all = std::make_shared<All>();
  all->left = home->leaders();
  auto one = [all, home, config = std::move(config), done = std::move(done), self = shared_from_this()](Result<void> r) {
    std::unique_lock lk(all->mu);
    if (!r && !all->error) all->error = r.error();
    if (--all->left) return;
    lk.unlock();
    if (all->error) return done(std::unexpected(*all->error));
    self->propose_stream(home, config, done);
  };
  for (std::uint32_t k = 0; k < home->leaders(); ++k) {
    auto g = group_of(home, k);
    std::string body;
    Writer(body).varint(cfg.epoch);
    if (g->sm->serving()) propose_stream(g, std::string(1, static_cast<char>(kSMirrorEnd)) + body, one);
    else to_leader(g, kToMirrorEnd, [&](Writer& w) { w.raw(body); }, [one](Result<std::string> a) { a ? one({}) : one(std::unexpected(a.error())); });
  }
}

void Replication::mirror_append(const std::string& stream, MirrorBatch b, Done done) {
  auto home = impl_->find_stream(stream);
  if (!home) return done(err(Errc::not_found, "unknown replicated stream " + stream));
  if (auto r = impl_->level_reached("a mirror link", kMirrorLevel); !r) return done(std::move(r));
  auto body = [&](Writer& w) {
    w.varint(b.epoch);
    w.varint(b.partition);
    w.varint(b.from);
    w.varint(b.to);
    w.varint(b.ms.size());
    for (auto& m : b.ms) encode_message(w, m);
  };
  auto g = group_of(home, b.partition);
  if (g->sm->serving()) {
    std::string d;
    Writer w(d);
    w.u8(kSMirror);
    body(w);
    return impl_->propose_mirror(g, std::move(d), std::move(done));
  }
  impl_->to_leader(g, kToMirror, body, [done = std::move(done)](Result<std::string> a) { a ? done({}) : done(std::unexpected(a.error())); });
}

void Replication::mirror_offset(const std::string& link, const std::string& group, const std::string& stream, std::uint32_t partition,
                                std::uint64_t offset, Done done) {
  auto home = impl_->find_stream(stream);
  if (!home) return done(err(Errc::not_found, "unknown replicated stream " + stream));
  if (!home->sm->serving()) return done(std::unexpected(impl_->stream_not_leader(stream, *home)));
  std::string d;
  Writer w(d);
  w.u8(kSCommit);
  w.str(group);
  w.varint(partition);
  w.varint(offset);
  home->group->propose(std::move(d), [done = std::move(done), stream, self = impl_](const raft::Result& r) {
    r.ok() ? done({}) : done(std::unexpected(write_error("stream " + stream, r, self->client_addr(r.leader))));
  }, [s = home->sm->s, link] { return s->config().mirror == link; });
}

Result<void> Replication::mirror_config(const StreamConfig& cfg) {
  auto home = impl_->find_stream(cfg.name);
  if (!home) return err(Errc::not_found, "unknown replicated stream " + cfg.name);
  std::string d;
  Writer w(d);
  w.u8(kSConfig);
  w.str(json::serialize(cfg.to_json()));
  return impl_->wait([&](Done done) { impl_->propose_stream(home, std::move(d), std::move(done)); });
}

Result<void> Replication::promote_stream(const std::string& stream) {
  auto home = impl_->find_stream(stream);
  if (!home) return err(Errc::not_found, "unknown replicated stream " + stream);
  return impl_->wait([&](Done done) {
    if (home->sm->serving()) return impl_->promote(home, std::move(done));
    impl_->to_leader(home, kToPromote, [](Writer&) {}, [done = std::move(done)](Result<std::string> a) { a ? done({}) : done(std::unexpected(a.error())); });
  });
}

Result<void> Replication::put_link(const std::string& name, const json::value& link) {
  auto& I = *impl_;
  if (auto r = I.level_reached("a mirror link", kMirrorLevel); !r) return r;
  return I.wait([&](Done d) {
    if (!I.meta_sm.is_leader) return d(std::unexpected(not_leader_error("the cluster metadata", I.meta_sm.leader, I.client_addr(I.meta_sm.leader))));
    I.meta->propose(json::serialize(json::object{{"op", "federation.link"}, {"name", name}, {"link", link}}), [d, self = impl_](const raft::Result& r) {
      r.ok() ? d({}) : d(std::unexpected(write_error("the cluster metadata", r, self->client_addr(r.leader))));
    });
  });
}

std::map<std::string, json::object> Replication::links() const {
  std::lock_guard lk(impl_->mu);
  return impl_->fed_links;
}

void Replication::set_request_handler(Request h, Service s) {
  std::lock_guard lk(impl_->fetch_mu);
  impl_->asked_here[static_cast<std::size_t>(s)] = h ? std::make_shared<Request>(std::move(h)) : nullptr;
}

void Replication::ask(std::uint64_t replica, std::string request, std::chrono::milliseconds timeout,
                      std::function<void(std::optional<std::string>)> cb, Service s) {
  auto& I = *impl_;
  if (!I.running || !I.net || !I.transport) return cb(std::nullopt);
  auto id = I.next_fetch.fetch_add(1);
  auto timer = std::make_shared<asio::steady_timer>(I.net->io);
  {
    std::lock_guard lk(I.fetch_mu);
    I.asked[id] = std::move(cb);
  }
  I.watch(id, replica, timer, std::chrono::steady_clock::now(), timeout);
  std::string out;
  Writer(out).fixed(id);
  if (!I.transport->send_raw(replica, s == Service::kafka ? kAskReq : kTxnAskReq, out + request) || !I.running) I.answered(id, std::nullopt);
}

std::uint64_t Replication::max_follower_lag() const {
  std::uint64_t worst = 0;
  auto add = [&](const raft::GroupStatus& st) {
    // A follower that is down is not waited for: slowing producers would not help it. Nor is
    // a new replica that is still copying. One that a new leader has heard from, but whose
    // position it does not know yet, would count as missing the whole log.
    for (auto& p : st.peers)
      if (p.active && (p.match || p.state != "probe") && p.id != st.id && std::ranges::find(st.learners, p.id) == st.learners.end()) worst = std::max(worst, p.lag);
  };
  std::lock_guard lk(impl_->mu);
  for (auto& [_, rep] : impl_->queues) add(rep->group->status());
  for (auto& [_, home] : impl_->streams)
    for (std::uint32_t k = 0; k < home->leaders(); ++k) add(group_of(home, k)->group->status());
  return worst;
}

json::object Replication::status() const {
  auto p = auth::Principal::allow_all("replication");
  auto r = impl_->admin(&p, json::object{{"op", "replication.status"}});
  if (r && *r && (*r)->is_object()) return (*r)->as_object();
  return {};
}

}  // namespace rstratix
