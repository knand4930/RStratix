#include "rstratix/kafka/gateway.hpp"

#include <algorithm>
#include <cstring>
#include <deque>
#include <format>
#include <unordered_map>

#include "rstratix/auth/scram.hpp"
#include "rstratix/broker/admin.hpp"
#include "rstratix/common/clock.hpp"
#include "rstratix/common/exec.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/common/metrics.hpp"
#include "rstratix/kafka/groups.hpp"
#include "rstratix/kafka/protocol.hpp"
#include "rstratix/kafka/transactions.hpp"
#include "rstratix/kafka/async.hpp"
#include "rstratix/kafka/cluster_transactions.hpp"
#include "rstratix/net/session.hpp"
#include "rstratix/net/tcp_server.hpp"
#include "rstratix/node/replication.hpp"
#include "rstratix/ops/trace.hpp"
#include "rstratix/storage/sync.hpp"

namespace rstratix::kafka {

namespace asio = boost::asio;
namespace json = boost::json;
using asio::awaitable;
using asio::use_awaitable;
using tcp = asio::ip::tcp;

namespace {

auto& m_requests = metrics::Registry::global().counter("rstratix_kafka_requests_total", "", "Kafka protocol requests");
auto& m_errors = metrics::Registry::global().counter("rstratix_kafka_protocol_errors_total", "", "Kafka connections closed for a protocol error");
auto& m_in = metrics::Registry::global().counter("rstratix_kafka_records_in_total", "", "Records stored by Kafka producers");
auto& m_out = metrics::Registry::global().counter("rstratix_kafka_records_out_total", "", "Records sent to Kafka consumers");
auto& m_open = metrics::Registry::global().gauge("rstratix_kafka_connections", "", "Open Kafka connections");
auto& m_latency = metrics::Registry::global().histogram("rstratix_kafka_produce_us", "", "Kafka Produce request handling time");

constexpr std::size_t kMaxFrame = 100 << 20;       // Kafka's socket.request.max.bytes
constexpr std::size_t kMaxFrameLogin = 128 << 10;  // before a client has authenticated
constexpr std::size_t kMaxFetch = 50 << 20;
constexpr std::string_view kOffsetsTopic = "__kafka_offsets";  // clusters: committed offsets
constexpr std::int32_t kNoAuthorizedOps = std::numeric_limits<std::int32_t>::min();

bool internal(std::string_view topic) { return topic == kOffsetsTopic || topic == kTransactionsTopic; }
bool legal_topic(std::string_view n) {
  return !n.empty() && n.size() <= 249 && n != "." && n != ".." &&
         std::ranges::all_of(n, [](unsigned char c) { return std::isalnum(c) || c == '.' || c == '_' || c == '-'; });
}

std::int16_t code_of(const Error& e) {
  switch (e.code) {
    case Errc::not_found: return ec::unknown_topic;
    case Errc::forbidden: return ec::topic_authorization_failed;
    case Errc::limit_exceeded: return ec::message_too_large;
    case Errc::invalid_argument: return ec::invalid_record;
    case Errc::rejected: return ec::policy_violation;
    case Errc::unavailable:
      if (e.message.starts_with("outcome unknown")) return ec::request_timed_out;
      if (e.message.starts_with("not_leader")) return ec::not_leader;
      return ec::not_enough_replicas;
    default: return ec::storage_error;
  }
}

struct Endpoint {
  std::string host;
  std::uint16_t port = 0;
};
std::optional<Endpoint> parse_endpoint(const std::string& s) {
  auto c = s.rfind(':');
  if (c == std::string::npos || !c) return std::nullopt;
  auto host = s.substr(0, c);
  if (host.size() > 2 && host.front() == '[' && host.back() == ']') host = host.substr(1, host.size() - 2);
  int port = std::atoi(s.c_str() + c + 1);
  if (port <= 0 || port > 65535) return std::nullopt;
  return Endpoint{host, static_cast<std::uint16_t>(port)};
}

// Sequence numbers of idempotent producers, per stream partition. What is stored in the
// stream (producer_sequences) is the truth; this holds the recent part of it, and the
// offsets of the last batches, to answer a repeated request as the first time.
class Sequences {
 public:
  struct Verdict {
    std::int16_t error = 0;
    bool duplicate = false;
    std::int64_t offset = -1;  // of a duplicate
    std::int64_t first = 0;    // the batch's first number, beyond 32 bits
  };
  using Key = std::tuple<std::string, std::uint32_t, std::int64_t>;

  // Admits a batch; it must be followed by done() with the same key.
  Verdict begin(const std::shared_ptr<Stream>& s, const Key& k, const Batch& b) {
    if (b.base_sequence < 0 || b.producer_epoch < 0) return {ec::invalid_record, false, -1, 0};
    auto n = static_cast<std::int64_t>(b.messages.size());
    std::lock_guard lk(mu_);
    trim();
    auto [it, fresh] = map_.try_emplace(k);
    auto* st = &it->second;
    if (st->busy) return {ec::request_timed_out, false, -1, 0};  // sent again on another connection: retry
    if (!fresh && (st->stream.lock() != s || st->epoch < b.producer_epoch)) *st = {}, fresh = true;
    if (!fresh && st->epoch > b.producer_epoch) return {ec::invalid_producer_epoch, false, -1, 0};
    bool stored = s->config().producer_sequences;
    if (fresh) load(*st, s, k, b.producer_epoch);
    st->used = mono_us();
    auto check = [&]() -> std::optional<Verdict> {
      if (st->next < 0) return Verdict{0, false, -1, b.base_sequence};
      auto first = extend(b.base_sequence, st->next);
      if (first == st->next) return Verdict{0, false, -1, first};
      if (first + n <= st->next) {
        for (auto& [f, off] : st->recent)
          if (f == first) return Verdict{0, true, off, first};
        // Older than the batches remembered here. The client counts it as stored.
        return first + n == st->next && st->last_offset >= 0 ? Verdict{0, true, st->last_offset - n + 1, first}
                                                             : Verdict{ec::duplicate_sequence, true, -1, first};
      }
      return std::nullopt;
    };
    auto v = check();
    if (!v && (stored || s->replicated())) {  // written through another node meanwhile?
      load(*st, s, k, b.producer_epoch);
      v = check();
    }
    if (!v) return {ec::out_of_order_sequence, false, -1, 0};
    if (!v->error && !v->duplicate) st->busy = true;
    return *v;
  }
  void done(const Key& k, std::int64_t first, std::int64_t n, std::int64_t base) {
    std::lock_guard lk(mu_);
    auto it = map_.find(k);
    if (it == map_.end()) return;
    if (base < 0) return void(map_.erase(it));  // failed or unknown: ask the stream next time
    auto& st = it->second;
    st.busy = false;
    st.next = first + n;
    st.last_offset = base + n - 1;
    st.recent.emplace_back(first, base);
    if (st.recent.size() > 5) st.recent.pop_front();
  }

 private:
  struct State {
    std::weak_ptr<Stream> stream;
    std::int16_t epoch = -1;
    std::int64_t next = -1;  // -1 = nothing known
    std::int64_t last_offset = -1;
    std::deque<std::pair<std::int64_t, std::int64_t>> recent;  // first number, first offset
    std::int64_t used = 0;
    bool busy = false;
  };
  static std::int64_t extend(std::int32_t seq, std::int64_t next) {  // numbers wrap at 2^31
    constexpr std::int64_t k = std::int64_t{1} << 31;
    auto v = next / k * k + seq;
    if (v > next + k / 2 && v >= k) v -= k;
    else if (v < next - k / 2) v += k;
    return v;
  }
  static void load(State& st, const std::shared_ptr<Stream>& s, const Key& k, std::int16_t epoch) {
    st = {};
    st.epoch = epoch;
    st.stream = s;
    if (!s->config().producer_sequences) return;
    for (auto& p : s->producers(producer_name(std::get<2>(k), epoch)))
      if (p.partition == std::get<1>(k)) st.next = static_cast<std::int64_t>(p.sequence) + 1, st.last_offset = static_cast<std::int64_t>(p.offset);
  }
  void trim() {
    if (map_.size() < 100'000) return;
    auto old = mono_us() - 60'000'000;
    std::erase_if(map_, [&](auto& kv) { return !kv.second.busy && kv.second.used < old; });
  }
  std::mutex mu_;
  std::map<Key, State> map_;
};

// Topic settings with the Kafka name -> StreamConfig. Returns why one is refused.
std::optional<std::string> set_topic_config(json::object& c, const std::string& k, const std::string& v) {
  auto number = [&](std::int64_t lowest) -> std::optional<std::int64_t> {
    std::int64_t n = 0;
    auto [p, e] = std::from_chars(v.data(), v.data() + v.size(), n);
    if (e != std::errc{} || p != v.data() + v.size() || n < lowest) return std::nullopt;
    return n;
  };
  auto bad = [&] { return "invalid value for " + k + ": " + v; };
  if (k == "retention.ms" || k == "retention.bytes") {
    auto n = number(-1);
    if (!n) return bad();
    c[k == "retention.ms" ? "retention_ms" : "retention_bytes"] = *n < 0 ? 0 : std::max<std::int64_t>(1, *n);
  } else if (k == "segment.bytes" || k == "max.message.bytes") {
    auto n = number(1);
    if (!n) return bad();
    c[k == "segment.bytes" ? "segment_bytes" : "max_msg_size"] = *n;
  } else if (k == "rstratix.leaders") {
    auto n = number(1);
    if (!n) return bad();
    c["leaders"] = *n;
  } else if (k == "cleanup.policy") {
    if (v == "delete") c["compact"] = false;
    else if (v == "compact" || v == "compact,delete" || v == "delete,compact") c["compact"] = true;
    else return bad();
  } else if ((k == "compression.type" && (v == "producer" || v == "uncompressed")) || (k == "message.timestamp.type" && v == "CreateTime") ||
             (k == "min.insync.replicas" && v == "1")) {
    // what this server does anyway
  } else {
    return "topic setting " + k + "=" + v + " is not supported";
  }
  return std::nullopt;
}

}  // namespace

const std::vector<ApiRange>& supported_apis() {
  // Only versions before the "flexible" encoding, except where clients need a later one.
  // Produce is advertised from 0 because librdkafka looks for v0 to recognise a broker;
  // v0-2 carry message formats that are not supported and are refused.
  static const std::vector<ApiRange> v = {
      {Api::produce, 3, 8, 0},          {Api::fetch, 4, 11, 4},           {Api::list_offsets, 1, 5, 1},
      {Api::metadata, 0, 8, 0},         {Api::offset_commit, 2, 6, 2},    {Api::offset_fetch, 1, 7, 1},
      {Api::find_coordinator, 0, 2, 0}, {Api::join_group, 0, 4, 0},       {Api::heartbeat, 0, 2, 0},
      {Api::leave_group, 0, 2, 0},      {Api::sync_group, 0, 2, 0},       {Api::describe_groups, 0, 4, 0},
      {Api::list_groups, 0, 2, 0},      {Api::sasl_handshake, 0, 1, 0},   {Api::api_versions, 0, 3, 0},
      {Api::create_topics, 0, 4, 0},    {Api::delete_topics, 0, 3, 0},    {Api::init_producer_id, 0, 1, 0},
      {Api::add_partitions_to_txn, 0, 2, 0}, {Api::add_offsets_to_txn, 0, 2, 0}, {Api::end_txn, 0, 2, 0},
      {Api::txn_offset_commit, 0, 3, 0}, {Api::describe_configs, 0, 3, 0}, {Api::sasl_authenticate, 0, 1, 0},
      {Api::create_partitions, 0, 1, 0}, {Api::delete_groups, 0, 1, 0},
  };
  return v;
}

// ===================================================================== shared state
struct Gateway::Core : std::enable_shared_from_this<Gateway::Core> {
  Core(asio::io_context& i, net::TcpServer& s, std::shared_ptr<asio::ssl::context> t, GatewayOptions opt)
      : io(i), srv(s), b(s.broker()), tls(std::move(t)), o(std::move(opt)),
        txns(b, std::filesystem::path(b.config().data_dir) / "meta" / "kafka-transactions.log", {o.max_txn_bytes, o.max_txn_bytes * 8, 900'000}) {}

  asio::io_context& io;
  net::TcpServer& srv;
  Broker& b;
  std::shared_ptr<asio::ssl::context> tls;
  GatewayOptions o;
  std::shared_ptr<tcp::acceptor> acc;
  std::uint16_t port = 0;
  std::atomic<bool> stopped{false};
  Groups groups;
  Sequences seqs;
  Transactions txns;                         // one node
  std::shared_ptr<ClusterTransactions> ctxns;  // a cluster (made by the gateway)
  std::atomic<bool> ctxn_tick{false};
  std::map<std::uint64_t, Endpoint> advertised;  // broker id -> address (parsed option)

  // ---- brokers
  std::int32_t self_id() const {
    auto* R = srv.replication();
    return R ? static_cast<std::int32_t>(R->id()) : 1;
  }
  // `local`: the address the asking client used to get here.
  Endpoint address_of(std::int32_t id, const Endpoint& local) const {
    if (auto it = advertised.find(static_cast<std::uint64_t>(id)); it != advertised.end()) return it->second;
    if (auto* R = srv.replication()) {
      auto c = R->clients();
      if (auto it = c.find(static_cast<std::uint64_t>(id)); it != c.end())
        if (auto e = parse_endpoint(it->second)) return {e->host, port};
    }
    return local;
  }
  std::map<std::int32_t, Endpoint> brokers(const Endpoint& local) const {
    std::map<std::int32_t, Endpoint> m;
    if (auto* R = srv.replication())
      for (auto& [id, _] : R->clients()) m[static_cast<std::int32_t>(id)] = address_of(static_cast<std::int32_t>(id), local);
    m.try_emplace(self_id(), address_of(self_id(), local));
    return m;
  }

  // ---- committed offsets. One node: the broker's own group store. Cluster: a replicated,
  // compacted stream; the node that leads it coordinates every group.
  struct Offsets {
    std::mutex mu;
    std::map<std::string, std::map<std::pair<std::string, std::uint32_t>, std::uint64_t>> by_group;
    std::uint64_t applied = 0;
    bool leading = false, loading = false;
  } off;

  static Message offset_record(const std::string& group, const std::string& stream, std::uint32_t p, std::optional<std::uint64_t> at) {
    Message m;
    m.subject = kOffsetsTopic;
    Writer k(m.key);
    k.str(group);
    k.str(stream);
    k.varint(p);
    if (at) m.payload = std::to_string(*at);
    return m;
  }
  void lost_coordination() {
    {
      std::lock_guard lk(off.mu);
      if (!off.leading) return;
      off.leading = false;
      off.applied = 0;
      off.by_group.clear();
    }
    groups.drop_all();
  }
  void catch_up(Stream& s) {  // reads what was appended since the last call
    std::lock_guard lk(off.mu);
    auto end = s.end_offset(0);
    off.applied = std::max(off.applied, s.start_offset(0));
    while (off.applied < end) {
      auto ms = s.fetch(0, off.applied, 10'000, 8 << 20);
      if (!ms || ms->empty()) {
        if (ms) off.applied = end;
        break;
      }
      for (auto& m : *ms) {
        off.applied = m.offset + 1;
        try {
          Reader r(m.key);
          auto g = r.str(), st = r.str();
          auto p = static_cast<std::uint32_t>(r.varint());
          if (m.payload.empty()) {
            auto& x = off.by_group[g];
            x.erase({st, p});
            if (x.empty()) off.by_group.erase(g);
          } else {
            off.by_group[g][{st, p}] = std::stoull(m.payload);
          }
        } catch (const std::exception&) {  // not ours
        }
      }
    }
    off.leading = true;
  }
  // 0 = this node coordinates groups now.
  awaitable<std::int16_t> coordinator() {
    auto* R = srv.replication();
    if (!R) co_return ec::none;
    auto s = b.stream(std::string(kOffsetsTopic));
    if (!s) co_return ec::coordinator_not_available;
    if (!R->stream_leader(std::string(kOffsetsTopic)).local) {
      lost_coordination();
      co_return ec::not_coordinator;
    }
    std::uint64_t behind;
    {
      std::lock_guard lk(off.mu);
      behind = s->end_offset(0) - std::min(off.applied, s->end_offset(0));
    }
    if (behind > 2000) co_await exec::offload("kafka", [self = shared_from_this(), s] { self->catch_up(*s); });
    else if (behind || !off.leading) catch_up(*s);
    co_return ec::none;
  }
  std::map<std::pair<std::string, std::uint32_t>, std::uint64_t> committed(const std::string& group) {
    if (srv.replication()) {
      std::lock_guard lk(off.mu);
      auto it = off.by_group.find(group);
      return it == off.by_group.end() ? decltype(it->second){} : it->second;
    }
    std::map<std::pair<std::string, std::uint32_t>, std::uint64_t> m;
    for (auto& st : b.groups().streams_of(group))
      if (auto s = b.stream(st))
        for (std::uint32_t p = 0; p < s->partition_count(); ++p)
          if (auto c = b.groups().committed(group, st, p)) m[{st, p}] = *c;
    return m;
  }
  struct Commit {
    std::string stream;
    std::uint32_t partition;
    std::uint64_t offset;
  };
  awaitable<std::int16_t> commit(const std::string& group, const std::vector<Commit>& cs) {
    if (cs.empty()) co_return ec::none;
    if (auto* R = srv.replication()) {
      std::vector<Message> ms;
      for (auto& c : cs) ms.push_back(offset_record(group, c.stream, c.partition, c.offset));
      co_return co_await store(*R, std::move(ms));
    }
    for (auto& c : cs)
      if (auto r = b.groups().commit(group, c.stream, c.partition, c.offset); !r) co_return code_of(r.error());
    co_return ec::none;
  }
  awaitable<std::int16_t> store(Replication& R, std::vector<Message> ms) {
    auto r = co_await await_callback<Result<std::vector<PublishAck>>>(
        [&](auto cb) { R.publish_stream(std::string(kOffsetsTopic), std::move(ms), 0u, std::move(cb)); });
    if (r) co_return ec::none;
    co_return code_of(r.error()) == ec::not_leader ? ec::not_coordinator : ec::coordinator_not_available;
  }

  void create_transactions_topic() {
    auto* R = srv.replication();
    if (!R || !R->metadata_leader().local || b.stream(std::string(kTransactionsTopic))) return;
    json::object cfg{{"name", kTransactionsTopic}, {"partitions", 1}, {"replicas", R->clients().size()}, {"segment_bytes", 16 << 20},
                     {"dedup_window_ms", 0}, {"description", "transactions of Kafka clients"}};
    auto r = srv.admin(auth::Principal::allow_all("kafka-gateway"), {{"op", "stream.create"}, {"config", std::move(cfg)}}, {"", "", "", "kafka"});
    if (!r && r.error().code != Errc::already_exists)
      log::emit(log::Level::warn, "kafka", "cannot create the transactions stream yet", {{"error", r.error().message}});
  }
  // Offsets of a transaction that passed the generation check here and are on their way to
  // the transaction coordinator, per group.
  std::mutex sending_mu;
  std::map<std::string, int> sending;
  struct Sending {
    Core& c;
    std::string group;
    Sending(Core& k, std::string g) : c(k), group(std::move(g)) {
      std::lock_guard lk(c.sending_mu);
      ++c.sending[group];
    }
    ~Sending() {
      std::lock_guard lk(c.sending_mu);
      if (--c.sending[group] == 0) c.sending.erase(group);
    }
  };
  // none when no transaction can still change the group's offsets.
  awaitable<std::int16_t> group_settled(const std::string& group) {
    if (!srv.replication()) co_return txns.offsets_pending(group) ? ec::unstable_offset_commit : ec::none;
    {
      std::lock_guard lk(sending_mu);
      if (sending.contains(group)) co_return ec::unstable_offset_commit;
    }
    co_return co_await ctxns->group_settled(group);
  }

  void create_offsets_topic() {
    auto* R = srv.replication();
    if (!R || !R->metadata_leader().local || b.stream(std::string(kOffsetsTopic))) return;
    json::object cfg{{"name", kOffsetsTopic}, {"partitions", 1}, {"replicas", R->clients().size()}, {"compact", true}, {"segment_bytes", 16 << 20},
                     {"dedup_window_ms", 0}, {"description", "consumer offsets of Kafka clients"}};
    auto r = srv.admin(auth::Principal::allow_all("kafka-gateway"), {{"op", "stream.create"}, {"config", std::move(cfg)}}, {"", "", "", "kafka"});
    if (!r && r.error().code != Errc::already_exists)
      log::emit(log::Level::warn, "kafka", "cannot create the offsets stream yet", {{"error", r.error().message}});
  }

  awaitable<void> ticker() {
    asio::steady_timer t(co_await asio::this_coro::executor);
    for (unsigned n = 0; !stopped; ++n) {
      t.expires_after(std::chrono::milliseconds(100));
      boost::system::error_code e;
      co_await t.async_wait(asio::redirect_error(use_awaitable, e));
      if (stopped) break;
      groups.tick();
      try {
        if (n % 10 == 0) co_await exec::offload("kafka", [self = shared_from_this()] { self->txns.tick(); });
        if (n % 10 == 0 && srv.replication() && !ctxn_tick.exchange(true))  // on its own: it may wait for other replicas
          asio::co_spawn(co_await asio::this_coro::executor, ctxns->tick(), [self = shared_from_this()](std::exception_ptr) { self->ctxn_tick = false; });
        if (n % 10 == 0 && srv.replication() && !b.stream(std::string(kOffsetsTopic)))
          co_await exec::offload("kafka", [self = shared_from_this()] { self->create_offsets_topic(); });
      } catch (const std::exception& x) {
        log::warn("kafka: {}", x.what());
      }
    }
  }
  awaitable<void> accept();
};

// ===================================================================== one connection
namespace {

using Core = Gateway::Core;

template <class Stream>
class Conn final : public net::SessionBase {
  static constexpr bool kPlain = std::is_same_v<Stream, tcp::socket>;

 public:
  Conn(std::shared_ptr<Core> c, Stream s) : c_(std::move(c)), srv_(c_->srv), b_(c_->b), s_(std::move(s)), id_(b_.new_owner_id()), wait_(s_.get_executor()) {}

  void start() {
    boost::system::error_code e;
    auto rem = s_.lowest_layer().remote_endpoint(e);
    peer_ = e ? "?" : rem.address().to_string();
    auto loc = s_.lowest_layer().local_endpoint(e);
    if (!e) local_ = {loc.address().to_string(), c_->port};
    stats_ = b_.connections().open(id_, kPlain ? "kafka" : "kafka+tls", peer_);
    srv_.register_session(id_, weak_from_this());
    m_open.add(1);
    auto self = std::static_pointer_cast<Conn>(shared_from_this());
    asio::co_spawn(s_.get_executor(), [self]() -> awaitable<void> { co_await self->run(); }, asio::detached);
  }
  ~Conn() override { m_open.add(-1); }

  void close() override { close_with("server closed connection"); }
  void close_with(std::string reason) override {
    asio::post(s_.get_executor(), [self = std::static_pointer_cast<Conn>(shared_from_this()), reason = std::move(reason)] {
      if (self->reason_.empty()) self->reason_ = reason;
      self->shut();
    });
  }
  std::int64_t expires_at() const override { return expires_.load(std::memory_order_relaxed); }
  std::size_t pending_bytes() override { return 0; }
  void revalidate() override {
    asio::post(s_.get_executor(), [self = std::static_pointer_cast<Conn>(shared_from_this())] {
      if (!self->authed_ || self->srv_.principal_valid(self->principal_)) return;
      self->reason_ = "token revoked or expired";
      self->shut();
    });
  }

 private:
  using P = auth::Principal;

  void shut() {
    if (closed_) return;
    closed_ = true;
    boost::system::error_code e;
    s_.lowest_layer().shutdown(tcp::socket::shutdown_both, e);
    s_.lowest_layer().close(e);
    wait_.cancel();
    b_.on_disconnect(id_);
    if (!tenant_.empty()) b_.tenants().on_disconnect(tenant_), tenant_.clear();
    srv_.unregister_session(id_);
    b_.connections().close(id_, reason_.empty() ? "closed" : reason_);
  }

  awaitable<void> run() {
    try {
      if constexpr (!kPlain) {
        co_await s_.async_handshake(asio::ssl::stream_base::server, use_awaitable);
        tls_subject_ = net::peer_subject(s_.native_handle());
        if (!tls_subject_.empty() && srv_.policy("broker").allows("mtls")) {
          auth::Credentials c;
          c.tls_subject = tls_subject_;
          (void)co_await login(std::move(c), "mtls");
        }
      }
      while (!closed_ && !stop_) {
        std::uint32_t be = 0;
        co_await asio::async_read(s_, asio::buffer(&be, 4), use_awaitable);
        std::size_t n = std::byteswap(be);
        if (n > (may_send_much() ? kMaxFrame : kMaxFrameLogin)) throw DecodeError(std::format("request of {} bytes is over the limit", n));
        std::string in(n, '\0');
        co_await asio::async_read(s_, asio::buffer(in), use_awaitable);
        stats_->bytes_in.fetch_add(n + 4, std::memory_order_relaxed);
        stats_->frames_in.fetch_add(1, std::memory_order_relaxed);
        stats_->last_activity.store(now_ms(), std::memory_order_relaxed);
        m_requests.inc();
        out_.b.assign(4, '\0');
        bool answer = co_await handle(in);
        if (closed_) break;
        if (answer) {
          out_.patch32(0, static_cast<std::uint32_t>(out_.b.size() - 4));
          co_await asio::async_write(s_, asio::buffer(out_.b), use_awaitable);
          stats_->bytes_out.fetch_add(out_.b.size(), std::memory_order_relaxed);
          stats_->frames_out.fetch_add(1, std::memory_order_relaxed);
        }
        if (out_.b.capacity() > (1 << 20)) out_.b = {};
      }
    } catch (const boost::system::system_error& e) {
      if (reason_.empty()) reason_ = e.code() == asio::error::eof ? "client closed connection" : e.code().message();
    } catch (const std::exception& e) {
      m_errors.inc();
      if (reason_.empty()) reason_ = std::string("protocol error: ") + e.what();
      log::emit(log::Level::warn, "kafka", "protocol error, closing connection",
                {{"connection", std::to_string(id_)}, {"remote", peer_}, {"client_id", client_id_}, {"error", e.what()}});
    }
    shut();
  }

  // ------------------------------------------------------------- authentication
  const net::TcpServer::PolicySet& pols() {
    if (auto g = srv_.policy_generation(); !pol_ || g != pol_gen_) pol_ = srv_.policy_set(), pol_gen_ = g;
    return *pol_;
  }
  bool needs_login() {
    if (authed_) return false;
    for (auto* c : {"producer", "consumer"})
      if (pols().policy(c).mode != "required") return false;
    return true;
  }
  bool may_send_much() { return !needs_login(); }

  // Who the caller is for one class of operations. Without the credentials that class
  // demands: nobody, whom every permission check refuses.
  const P& who(const std::string& cls) {
    static const P nobody = [] {
      P p;
      p.name = "unauthenticated";
      return p;
    }();
    auto& ps = pols();
    if (!ps.serves(cls)) return nobody;
    auto& mode = ps.policy(cls).mode;
    if (mode != "none" && authed_) return principal_;
    if (mode == "required") return nobody;
    auto it = anon_.find(cls);
    if (it == anon_.end()) it = anon_.emplace(cls, auth::surface_principal(cls)).first;
    return it->second;
  }
  bool can_see(const std::string& topic) {
    return who("producer").can_publish(topic) || who("consumer").can_consume(topic) || who("management").can_manage(topic);
  }

  // `proof`: the outcome of a SCRAM exchange, instead of a secret to check.
  awaitable<std::optional<std::string>> login(auth::Credentials c, std::string method, std::optional<bool> proof = {}) {
    c.peer_ip = peer_;
    c.channel = "kafka";
    c.surface = "broker";
    auto refuse = [&](const std::string& subject, std::string why) {
      b_.connections().reject("authentication failed");
      log::audit(subject.empty() ? peer_ : subject, "connect", peer_, false, {{"protocol", "kafka"}});
      return why;
    };
    auto pol = srv_.policy("broker");
    if (pol.mode != "none" && !pol.allows(method)) co_return refuse(c.user, "authentication method '" + method + "' is not allowed");
    auto user = c.user;
    // hashing a password takes tens of milliseconds: not on an event loop
    auto res = co_await exec::offload("kafka", [srv = &srv_, c = std::move(c), proof] {
      return proof ? srv->auth().scram_login(c, *proof) : srv->auth().authenticate(c);
    });
    if (closed_) co_return "closed";
    if (!res) co_return refuse(user, "authentication failed");
    if (authed_ && (res->name != principal_.name || res->tenant != principal_.tenant)) co_return refuse(user, "a connection cannot change its user");
    auto confined = b_.tenants().confines(res->tenant);
    if (!confined) co_return refuse(user, confined.error().message);
    if (*confined) {
      res->confined = true;
      if (tenant_.empty()) {
        if (auto q = b_.tenants().on_connect(res->tenant); !q) co_return refuse(user, q.error().message);
        tenant_ = res->tenant;
      }
    }
    principal_ = std::move(*res);
    authed_ = true;
    expires_ = principal_.expires_at_ms;
    if (principal_.expires_at_ms) srv_.note_expiry(principal_.expires_at_ms);
    b_.connections().identify(stats_, principal_.name, client_id_, principal_.token_id, principal_.tenant);
    log::audit(principal_.name, "connect", peer_, true, {{"method", principal_.method}, {"token_id", principal_.token_id}, {"protocol", "kafka"}});
    co_return std::nullopt;
  }

  // PLAIN: authzid NUL user NUL password. An access token goes in the password, with the
  // user name "token".
  awaitable<std::optional<std::string>> sasl_plain(std::string_view m) {
    auto a = m.find('\0');
    auto e = a == std::string_view::npos ? a : m.find('\0', a + 1);
    if (e == std::string_view::npos) co_return "malformed SASL/PLAIN message";
    auth::Credentials c;
    c.user = m.substr(a + 1, e - a - 1);
    c.password = m.substr(e + 1);
    std::string method = "password";
    if (c.user == "token") c.token = std::exchange(c.password, {}), c.user.clear(), method = "token";
    if (c.user.empty() && c.token.empty()) co_return "empty user name";
    co_return co_await login(std::move(c), method);
  }

  // OAUTHBEARER (RFC 7628): "n,a=<user>," ^A "auth=Bearer <token>" ^A [name=value ^A]... ^A
  awaitable<std::optional<std::string>> sasl_bearer(std::string_view m) {
    auto cut = [&](char c) {
      auto at = m.find(c);
      if (at == m.npos) throw DecodeError("malformed SASL/OAUTHBEARER message");
      auto s = m.substr(0, at);
      m.remove_prefix(at + 1);
      return s;
    };
    auth::Credentials c;
    try {
      if (auto flag = cut(','); flag != "n" && flag != "y") throw DecodeError("channel binding is not offered");
      if (auto who = cut(','); who.starts_with("a=")) c.user = who.substr(2);  // must be the token's own
      else if (!who.empty()) throw DecodeError("malformed SASL/OAUTHBEARER message");
      if (!cut('\x01').empty()) throw DecodeError("malformed SASL/OAUTHBEARER message");
      for (auto kv = cut('\x01'); !kv.empty(); kv = cut('\x01'))
        if (kv.starts_with("auth=")) {
          kv.remove_prefix(5);
          if (!kv.starts_with("Bearer ") && !kv.starts_with("bearer ")) throw DecodeError("not a bearer token");
          kv.remove_prefix(std::min(kv.find_first_not_of(' ', 7), kv.size()));
          c.token = kv;
        }
    } catch (const DecodeError& e) {
      co_return e.what();
    }
    if (c.token.empty()) co_return "no token";
    co_return co_await login(std::move(c), "token");
  }

  // ------------------------------------------------------------- requests
  static const ApiRange* find_api(std::int16_t key) {
    for (auto& a : supported_apis())
      if (static_cast<std::int16_t>(a.key) == key) return &a;
    return nullptr;
  }

  // Fills out_ (after its 4 length bytes). false = no answer (acks=0, raw SASL).
  awaitable<bool> handle(std::string_view frame) {
    if (raw_sasl_) {  // SaslHandshake v0: the next frame is the bare mechanism message
      raw_sasl_ = false;
      if (scram_ || bearer_) throw DecodeError("SCRAM and OAUTHBEARER need SaslHandshake version 1");
      if (co_await sasl_plain(frame)) reason_ = "authentication failed", stop_ = true;
      co_return !stop_;
    }
    In in(frame);
    auto key = in.i16(), v = in.i16();
    auto corr = in.i32();
    auto cid = in.nstr();
    if (cid && client_id_ != *cid) {
      client_id_ = cid->substr(0, 256);
      if (!authed_) b_.connections().identify(stats_, "anonymous", client_id_, "", "");
    }
    out_.i32(corr);
    auto* api = find_api(key);
    if (api && api->key == Api::api_versions) {
      api_versions(v);
      co_return true;
    }
    // The answer's layout depends on the version, so there is none to give: Kafka brokers
    // close the connection as well.
    if (!api || v < api->min || v > api->max)
      throw DecodeError(std::format("UNSUPPORTED_VERSION: api {} version {}", key, v));
    bool sasl = api->key == Api::sasl_handshake || api->key == Api::sasl_authenticate;
    if (!sasl && needs_login()) throw DecodeError("credentials required: use SASL");
    switch (api->key) {
      case Api::sasl_handshake: sasl_handshake(in, v); break;
      case Api::sasl_authenticate: co_await sasl_authenticate(in, v); break;
      case Api::metadata: co_await metadata(in, v); break;
      case Api::produce: co_return co_await produce(in, v);
      case Api::fetch: co_await fetch(in, v); break;
      case Api::list_offsets: co_await list_offsets(in, v); break;
      case Api::find_coordinator: co_await find_coordinator(in, v); break;
      case Api::join_group: co_await join_group(in, v); break;
      case Api::sync_group: co_await sync_group(in, v); break;
      case Api::heartbeat: co_await heartbeat(in, v); break;
      case Api::leave_group: co_await leave_group(in, v); break;
      case Api::offset_commit: co_await offset_commit(in, v); break;
      case Api::offset_fetch: co_await offset_fetch(in, v); break;
      case Api::describe_groups: co_await describe_groups(in, v); break;
      case Api::list_groups: co_await list_groups(v); break;
      case Api::delete_groups: co_await delete_groups(in); break;
      case Api::create_topics: co_await create_topics(in, v); break;
      case Api::delete_topics: co_await delete_topics(in, v); break;
      case Api::create_partitions: co_await create_partitions(in); break;
      case Api::describe_configs: describe_configs(in, v); break;
      case Api::init_producer_id: co_await init_producer_id(in); break;
      case Api::add_partitions_to_txn: co_await add_partitions_to_txn(in); break;
      case Api::add_offsets_to_txn: co_await add_offsets_to_txn(in); break;
      case Api::end_txn: co_await end_txn(in); break;
      case Api::txn_offset_commit: co_await txn_offset_commit(in, v); break;
      default: throw DecodeError("unexpected request");
    }
    co_return true;
  }

  void api_versions(std::int16_t v) {
    bool known = v >= 0 && v <= 3;
    if (!known) v = 0;  // the client reads our range from a v0 answer and asks again
    out_.i16(known ? ec::none : ec::unsupported_version);
    std::vector<const ApiRange*> l;
    for (auto& a : supported_apis())
      l.push_back(&a);
    if (v == 3) out_.uvarint(l.size() + 1);
    else out_.count(l.size());
    for (auto* a : l) {
      out_.i16(static_cast<std::int16_t>(a->key));
      out_.i16(a->advertised_min);
      out_.i16(a->max);
      if (v == 3) out_.i8(0);
    }
    if (v >= 1) out_.i32(0);
    if (v == 3) out_.i8(0);
  }

  void sasl_handshake(In& in, std::int16_t v) {
    auto mech = in.str();
    std::vector<std::string> have{"PLAIN"};
    if (srv_.auth().scram_enabled()) have.insert(have.end(), {"SCRAM-SHA-256", "SCRAM-SHA-512"});
    if (srv_.auth().bearer_enabled()) have.push_back("OAUTHBEARER");
    bool ok = std::ranges::contains(have, mech);
    out_.i16(ok ? ec::none : ec::unsupported_sasl_mechanism);
    out_.count(have.size());
    for (auto& m : have) out_.str(m);
    scram_.reset();
    bearer_ = ok && mech == "OAUTHBEARER";
    if (ok && mech.starts_with("SCRAM-")) scram_.emplace(mech.ends_with("512")), challenged_ = false;
    raw_sasl_ = ok && v == 0;  // bare frames
    handshake_ = ok && v == 1;
  }
  awaitable<void> sasl_authenticate(In& in, std::int16_t v) {
    auto m = in.bytes();
    std::optional<std::string> why;
    std::int16_t code = ec::none;
    std::string reply;
    if (handshake_ && scram_) {
      if (!challenged_) {
        challenged_ = true;
        if (scram_->first(m)) {
          out_.i16(ec::none);
          out_.null_str();
          out_.bytes(scram_->challenge(srv_.auth().scram_verifier(scram_->user(), scram_->sha512())));
          if (v >= 1) out_.i64(0);
          co_return;
        }
        why = "malformed SCRAM message";
      } else {
        auth::Credentials c;
        c.user = scram_->user();
        bool ok = scram_->finish(m, reply);
        why = co_await login(std::move(c), "password", ok);
      }
      if (why) code = ec::sasl_authentication_failed;
      scram_.reset();
    } else if (!handshake_) why = "SaslHandshake is missing", code = ec::illegal_sasl_state;
    else if ((why = bearer_ ? co_await sasl_bearer(m) : co_await sasl_plain(m))) code = ec::sasl_authentication_failed;
    handshake_ = false;
    out_.i16(code);
    out_.nstr(why);
    out_.bytes(why ? std::string() : reply);
    if (v >= 1) out_.i64(authed_ && principal_.expires_at_ms ? std::max<std::int64_t>(1, principal_.expires_at_ms - now_ms()) : 0);
    if (why) reason_ = "authentication failed", stop_ = true;
  }

  // ------------------------------------------------------------- topics
  // The stream behind a topic name. In a cluster only replicated streams are topics: the
  // others exist on one node only and would come and go with the broker a client asks.
  std::shared_ptr<rstratix::Stream> topic(const std::string& name) {
    auto s = b_.stream(name);
    return s && (!srv_.replication() || s->replicated()) ? s : nullptr;
  }
  std::int32_t replica_count() const {
    auto* R = srv_.replication();
    return R ? static_cast<std::int32_t>(R->clients().size()) : 1;
  }
  awaitable<Result<json::value>> admin(json::object req) {
    auto p = who("management");
    AdminContext ctx{"", "", peer_, "kafka"};
    co_return co_await exec::offload("kafka", [srv = &srv_, p = std::move(p), req = std::move(req), ctx = std::move(ctx)] {
      return srv->admin(p, req, ctx);
    });
  }
  json::object new_topic(const std::string& name, std::int32_t partitions, std::int32_t replicas = -1) const {
    if (replicas < 0) replicas = c_->o.topic_replicas ? std::min(replica_count(), static_cast<std::int32_t>(c_->o.topic_replicas)) : replica_count();
    json::object o{{"name", name}, {"partitions", partitions}, {"replicas", replicas}, {"producer_sequences", true}, {"dedup_window_ms", 0}};
    if (auto n = std::min<std::int64_t>(c_->o.topic_leaders, partitions); n > 1 && replica_count() > 1 && !name.starts_with("__")) o["leaders"] = n;
    return o;
  }

  awaitable<void> metadata(In& in, std::int16_t v) {
    auto n = in.count();
    bool all = n < 0 || (v == 0 && n == 0);
    std::vector<std::string> names;
    for (std::int32_t i = 0; i < n; ++i) names.push_back(in.str());
    bool create = v < 4 || in.boolean();
    if (all) {
      for (auto& s : b_.streams())
        if (auto nm = s->config().name; legal_topic(nm) && can_see(nm) && topic(nm)) names.push_back(nm);
    } else if (create && c_->o.auto_create_partitions) {
      for (auto& nm : names)
        if (!b_.stream(nm) && legal_topic(nm) && !nm.starts_with("__") && who("management").can_manage(nm))
          (void)co_await admin({{"op", "stream.create"}, {"config", new_topic(nm, static_cast<std::int32_t>(c_->o.auto_create_partitions))}});
    }
    // A topic just created is there before its first leader is elected. Some clients that
    // list all topics fail as a whole when one of them has no leader (KafkaJS).
    if (auto* R = srv_.replication()) {
      auto fresh = [&](const std::string& nm) {
        auto s = topic(nm);
        for (std::uint32_t p = 0; s && p < s->partition_count(); ++p)
          if (R->partition_leader(nm, p).fresh) return true;
        return false;
      };
      for (auto until = mono_us() + 3'000'000; !closed_ && mono_us() < until && std::ranges::any_of(names, fresh);) co_await pause(20'000);
    }
    if (v >= 3) out_.i32(0);
    auto brokers = c_->brokers(local_);
    out_.count(brokers.size());
    for (auto& [id, a] : brokers) {
      out_.i32(id);
      out_.str(a.host);
      out_.i32(a.port);
      if (v >= 1) out_.null_str();
    }
    auto* R = srv_.replication();
    if (v >= 2) out_.str("rstratix");
    if (v >= 1) out_.i32(R ? (R->metadata_leader().id ? static_cast<std::int32_t>(R->metadata_leader().id) : -1) : c_->self_id());
    out_.count(names.size());
    for (auto& nm : names) {
      auto s = topic(nm);
      std::int16_t code = !legal_topic(nm) ? ec::invalid_topic : !can_see(nm) ? ec::topic_authorization_failed : !s ? ec::unknown_topic : ec::none;
      out_.i16(code);
      out_.str(nm);
      if (v >= 1) out_.boolean(internal(nm));
      std::uint32_t parts = code ? 0 : s->partition_count();
      out_.count(parts);
      auto holders = R && parts ? R->members(nm) : std::vector<std::uint64_t>{};
      for (std::uint32_t p = 0; p < parts; ++p) {
        auto leader = R ? static_cast<std::int32_t>(R->partition_leader(nm, p).id) : c_->self_id();
        out_.i16(leader > 0 ? ec::none : ec::leader_not_available);
        out_.i32(p);
        out_.i32(leader > 0 ? leader : -1);
        if (v >= 7) out_.i32(-1);  // leader epochs are not tracked
        for (int k = 0; k < 2; ++k) {  // replicas, in-sync replicas
          out_.count(R ? holders.size() : 1);
          if (!R) out_.i32(leader);
          else for (auto id : holders) out_.i32(static_cast<std::int32_t>(id));
        }
        if (v >= 5) out_.count(0);
      }
      if (v >= 8) out_.i32(kNoAuthorizedOps);
    }
    if (v >= 8) out_.i32(kNoAuthorizedOps);
  }

  std::optional<Error> admin_error(const Result<json::value>& r) const { return r ? std::nullopt : std::optional(r.error()); }
  static std::int16_t admin_code(const Error& e) {
    switch (e.code) {
      case Errc::already_exists: return ec::topic_already_exists;
      case Errc::forbidden: return ec::topic_authorization_failed;
      case Errc::not_found: return ec::unknown_topic;
      case Errc::limit_exceeded: return ec::policy_violation;
      case Errc::invalid_argument: return ec::invalid_request;
      case Errc::unavailable: return e.message.starts_with("not_leader") ? ec::not_controller : ec::request_timed_out;
      default: return ec::unknown;
    }
  }

  awaitable<void> create_topics(In& in, std::int16_t v) {
    struct T {
      std::string name;
      std::int32_t partitions;
      std::int16_t rf;
      std::vector<std::pair<std::string, std::string>> cfg;
      bool assigned;
      std::int16_t code = 0;
      std::string why;
    };
    std::vector<T> ts;
    for (auto n = in.count(); n > 0; --n) {
      T t;
      t.name = in.str();
      t.partitions = in.i32();
      t.rf = in.i16();
      auto a = in.count();
      t.assigned = a > 0;
      for (; a > 0; --a) {
        in.i32();
        for (auto k = in.count(); k > 0; --k) in.i32();
      }
      for (auto k = in.count(); k > 0; --k) {
        auto name = in.str();
        t.cfg.emplace_back(name, in.nstr().value_or(""));
      }
      ts.push_back(std::move(t));
    }
    const auto until = mono_us() + std::clamp<std::int64_t>(in.i32(), 0, 10'000) * 1000;
    bool validate = v >= 1 && in.boolean();
    for (auto& t : ts) {
      auto fail = [&](std::int16_t c, std::string w) { t.code = c, t.why = std::move(w); };
      auto cfg = new_topic(t.name, t.partitions < 0 ? std::max<std::int32_t>(1, static_cast<std::int32_t>(c_->o.auto_create_partitions)) : t.partitions, t.rf);
      std::optional<std::string> bad;
      for (auto& [k, val] : t.cfg)
        if (!bad) bad = set_topic_config(cfg, k, val);
      if (!legal_topic(t.name) || t.name.starts_with("__")) fail(ec::invalid_topic, "invalid or reserved topic name");
      else if (!who("management").can_manage(t.name)) fail(ec::topic_authorization_failed, "not permitted");
      else if (t.assigned) fail(ec::invalid_request, "replicas are placed by the server");
      else if (t.partitions == 0 || t.partitions > 10'000) fail(ec::invalid_partitions, "partitions must be 1 to 10000");
      else if (t.rf != -1 && t.rf != replica_count() && (t.rf < 2 || t.rf > replica_count()))
        fail(ec::invalid_replication_factor, std::format("the replication factor here can be {}", replica_count() > 2 ? std::format("2 to {}", replica_count()) : std::to_string(replica_count())));
      else if (bad) fail(ec::invalid_config, *bad);
      else if (b_.stream(t.name)) fail(ec::topic_already_exists, "topic " + t.name + " already exists");
      else if (!validate)
        if (auto e = admin_error(co_await admin({{"op", "stream.create"}, {"config", std::move(cfg)}}))) fail(admin_code(*e), e->message);
    }
    // The leaders of a replicated topic are elected after it was created. Clients take the
    // answer to mean that they can write, and some give up when there is no leader yet.
    if (auto* R = srv_.replication(); R && !validate) {
      auto led = [&](const T& t) {
        if (t.code) return true;
        auto s = b_.stream(t.name);
        for (std::uint32_t p = 0; s && p < s->partition_count(); ++p)
          if (!R->partition_leader(t.name, p).id) return false;
        return s != nullptr;
      };
      while (!closed_ && mono_us() < until && !std::ranges::all_of(ts, led)) co_await pause(20'000);
    }
    if (v >= 2) out_.i32(0);
    out_.count(ts.size());
    for (auto& t : ts) {
      out_.str(t.name);
      out_.i16(t.code);
      if (v >= 1) t.code ? out_.str(t.why) : out_.null_str();
    }
  }
  awaitable<void> delete_topics(In& in, std::int16_t v) {
    std::vector<std::pair<std::string, std::int16_t>> ts;
    for (auto n = in.count(); n > 0; --n) ts.emplace_back(in.str(), 0);
    for (auto& [name, code] : ts) {
      if (!who("management").can_manage(name) || internal(name)) code = ec::topic_authorization_failed;
      else if (!topic(name)) code = ec::unknown_topic;
      else if (auto e = admin_error(co_await admin({{"op", "stream.delete"}, {"name", name}}))) code = admin_code(*e);
    }
    if (v >= 1) out_.i32(0);
    out_.count(ts.size());
    for (auto& [name, code] : ts) out_.str(name), out_.i16(code);
  }
  awaitable<void> create_partitions(In& in) {
    struct T {
      std::string name;
      std::int32_t count;
      std::int16_t code = 0;
      std::string why;
    };
    std::vector<T> ts;
    for (auto n = in.count(); n > 0; --n) {
      T t;
      t.name = in.str();
      t.count = in.i32();
      for (auto a = in.count(); a > 0; --a)
        for (auto k = in.count(); k > 0; --k) in.i32();
      ts.push_back(std::move(t));
    }
    in.i32();
    bool validate = in.boolean();
    for (auto& t : ts) {
      auto s = topic(t.name);
      auto fail = [&](std::int16_t c, std::string w) { t.code = c, t.why = std::move(w); };
      if (!who("management").can_manage(t.name) || internal(t.name)) fail(ec::topic_authorization_failed, "not permitted");
      else if (!s) fail(ec::unknown_topic, "unknown topic");
      else if (t.count <= static_cast<std::int32_t>(s->partition_count()) || t.count > 10'000)
        fail(ec::invalid_partitions, std::format("the topic has {} partitions; the number can only grow", s->partition_count()));
      else if (!validate) {
        auto cfg = s->config().to_json();
        cfg["partitions"] = t.count;
        if (auto e = admin_error(co_await admin({{"op", "stream.update"}, {"name", t.name}, {"config", std::move(cfg)}}))) fail(admin_code(*e), e->message);
      }
    }
    out_.i32(0);
    out_.count(ts.size());
    for (auto& t : ts) {
      out_.str(t.name);
      out_.i16(t.code);
      t.code ? out_.str(t.why) : out_.null_str();
    }
  }
  void describe_configs(In& in, std::int16_t v) {
    struct R {
      std::int8_t type;
      std::string name;
      std::optional<std::vector<std::string>> keys;
    };
    std::vector<R> rs;
    for (auto n = in.count(); n > 0; --n) {
      R r;
      r.type = in.i8();
      r.name = in.str();
      if (auto k = in.count(); k >= 0) {
        r.keys.emplace();
        for (; k > 0; --k) r.keys->push_back(in.str());
      }
      rs.push_back(std::move(r));
    }
    out_.i32(0);
    out_.count(rs.size());
    for (auto& r : rs) {
      std::vector<std::tuple<std::string, std::string, bool>> cs;  // name, value, set on the topic
      std::int16_t code = ec::none;
      if (r.type == 2) {
        auto s = topic(r.name);
        if (!can_see(r.name)) code = ec::topic_authorization_failed;
        else if (!s) code = ec::unknown_topic;
        else {
          auto c = s->config();
          auto lim = [](auto x) { return x ? std::to_string(x) : std::string("-1"); };
          cs = {{"cleanup.policy", c.compact ? "compact" : "delete", c.compact},
                {"compression.type", "uncompressed", false},
                {"max.message.bytes", std::to_string(c.max_msg_size ? c.max_msg_size : srv_.limits().max_payload.load()), c.max_msg_size != 0},
                {"message.timestamp.type", "CreateTime", false},
                {"min.insync.replicas", std::to_string((srv_.replication() ? srv_.replication()->members(r.name).size() : 1) / 2 + 1), false},
                {"retention.bytes", lim(c.retention_bytes), c.retention_bytes != 0},
                {"retention.ms", lim(c.retention_ms), c.retention_ms != 0},
                {"rstratix.leaders", std::to_string(c.leaders), c.leaders != 1},
                {"segment.bytes", std::to_string(c.segment_bytes ? c.segment_bytes : b_.config().segment_bytes), c.segment_bytes != 0}};
        }
      } else if (r.type == 4) {
        cs = {{"auto.create.topics.enable", c_->o.auto_create_partitions ? "true" : "false", false},
              {"num.partitions", std::to_string(std::max(1u, c_->o.auto_create_partitions)), false},
              {"default.replication.factor", std::to_string(c_->o.topic_replicas ? std::min(replica_count(), static_cast<std::int32_t>(c_->o.topic_replicas)) : replica_count()), false}};
      } else {
        code = ec::invalid_request;
      }
      if (r.keys) std::erase_if(cs, [&](auto& c) { return !std::ranges::contains(*r.keys, std::get<0>(c)); });
      out_.i16(code);
      out_.null_str();
      out_.i8(r.type);
      out_.str(r.name);
      out_.count(cs.size());
      for (auto& [k, val, set] : cs) {
        out_.str(k);
        out_.str(val);
        out_.boolean(r.type == 4);  // read-only
        if (v == 0) out_.boolean(!set);
        else out_.i8(set ? 1 : 5);  // topic setting / default
        out_.boolean(false);
        if (v >= 1) out_.count(0);
        if (v >= 3) out_.i8(0), out_.null_str();
      }
    }
  }

  // ------------------------------------------------------------- produce
  awaitable<void> pause(std::uint64_t us) {
    if (!us) co_return;
    wait_.expires_after(std::chrono::microseconds(std::min<std::uint64_t>(us, 2'000'000)));
    boost::system::error_code e;
    co_await wait_.async_wait(asio::redirect_error(use_awaitable, e));
  }
  // The rate limits of RStratix's own producers: per tenant, and per connection.
  awaitable<void> throttle(std::uint64_t n) {
    if (principal_.confined) {
      auto m = b_.tenants().meter(principal_.tenant);
      while (m && !closed_ && m->publish.debt_us() > 2'000'000) co_await pause(1'000'000);  // as in net/tcp_server.cpp
      co_await pause(b_.tenants().publish_delay_us(principal_.tenant, n));
    }
    auto rate = static_cast<double>(srv_.limits().publish_rate.load(std::memory_order_relaxed));
    if (rate <= 0) co_return;
    auto burst = static_cast<double>(std::max<std::uint64_t>(1, srv_.limits().publish_burst.load()));
    auto now = mono_us();
    tokens_ = refill_ ? std::min(burst, tokens_ + static_cast<double>(now - refill_) * rate / 1e6) : burst;
    refill_ = now;
    tokens_ -= static_cast<double>(n);
    if (tokens_ < 0) co_await pause(static_cast<std::uint64_t>(-tokens_ * 1e6 / rate));
  }

  struct Slot {  // one partition of a Produce request
    std::int32_t index = 0;
    std::string_view records;
    std::int16_t code = 0;
    std::int64_t base = -1, start = -1;
    std::string why;
    void fail(std::int16_t c, std::string w) { code = c, base = -1, why = std::move(w); }
  };

  awaitable<bool> produce(In& in, std::int16_t v) {
    auto began = mono_us();
    auto tid = in.nstr();
    auto acks = in.i16();
    in.i32();  // timeout: replicated writes have their own
    std::vector<std::pair<std::string, std::vector<Slot>>> req;
    for (auto n = in.count(); n > 0; --n) {
      auto& [name, slots] = req.emplace_back(in.str(), std::vector<Slot>{});
      for (auto k = in.count(); k > 0; --k) {
        Slot s;
        s.index = in.i32();
        s.records = in.bytes();
        slots.push_back(std::move(s));
      }
    }
    std::vector<storage::SyncTicket> durable;
    bool failed = false;
    for (auto& [name, slots] : req)
      for (auto& s : slots) {
        co_await produce_one(name, s, tid, acks, durable);
        failed |= s.code != 0;
      }
    if (!durable.empty())
      if (int e = co_await storage::async_durable(std::move(durable), use_awaitable))
        for (auto& [name, slots] : req)
          for (auto& s : slots)
            if (!s.code) s.fail(ec::storage_error, std::string("durable write failed: ") + std::strerror(e)), failed = true;
    m_latency.observe_us(static_cast<std::uint64_t>(mono_us() - began));
    if (acks == 0) {
      // Nobody reads an answer; a closed connection is how the producer learns of it.
      if (failed) reason_ = "a produce request with acks=0 failed", stop_ = true;
      co_return false;
    }
    out_.count(req.size());
    for (auto& [name, slots] : req) {
      out_.str(name);
      out_.count(slots.size());
      for (auto& s : slots) {
        out_.i32(s.index);
        out_.i16(s.code);
        out_.i64(s.base);
        out_.i64(-1);  // log append time: records keep the producer's
        if (v >= 5) out_.i64(s.start);
        if (v >= 8) {
          out_.count(0);
          s.why.empty() ? out_.null_str() : out_.str(s.why);
        }
      }
    }
    out_.i32(0);
    co_return true;
  }

  awaitable<void> produce_one(const std::string& name, Slot& slot, const std::optional<std::string>& tid, std::int16_t acks,
                              std::vector<storage::SyncTicket>& durable) {
    if (acks != 0 && acks != 1 && acks != -1) co_return slot.fail(ec::invalid_required_acks, "acks must be 0, 1 or all");
    if (!who("producer").can_publish(name) || internal(name)) co_return slot.fail(ec::topic_authorization_failed, "not permitted");
    auto s = topic(name);
    if (!s || slot.index < 0 || static_cast<std::uint32_t>(slot.index) >= s->partition_count())
      co_return slot.fail(ec::unknown_topic, "unknown topic or partition");
    auto part = static_cast<std::uint32_t>(slot.index);
    auto& adm = b_.admission();
    if (auto g = adm.publish.load(std::memory_order_relaxed); g == PublishGate::reject) {
      adm.publishes_rejected.fetch_add(1, std::memory_order_relaxed);
      co_return slot.fail(ec::not_enough_replicas, "the node is under resource pressure; retry later");
    } else if (g == PublishGate::delay) {
      adm.publishes_delayed.fetch_add(1, std::memory_order_relaxed);
      co_await pause(adm.publish_delay_us.load(std::memory_order_relaxed));
    }
    std::vector<Batch> batches;
    auto decode = [&] { return decode_batches(slot.records, kMaxFrame, batches); };
    // Unpacking megabytes takes milliseconds: other connections share this event loop.
    std::optional<BatchError> bad;
    if (slot.records.size() > (256 << 10)) bad = co_await exec::offload("kafka", decode);
    else bad = decode();
    if (bad) co_return slot.fail(bad->code, bad->message);
    auto max = srv_.limits().max_payload.load(std::memory_order_relaxed);
    std::uint64_t count = 0, bytes = 0, largest = 0;
    for (auto& b : batches)
      for (auto& m : b.messages) ++count, bytes += m.approx_bytes(), largest = std::max<std::uint64_t>(largest, m.payload.size());
    if (!count) co_return slot.fail(ec::invalid_record, "no records");
    if (max && largest > max) co_return slot.fail(ec::message_too_large, std::format("a record is larger than {} bytes", max));
    co_await throttle(count);
    if (principal_.confined) {
      auto& ts = b_.tenants();
      if (auto r = ts.check(principal_.tenant, "message_bytes", largest, 0); !r) co_return slot.fail(ec::message_too_large, r.error().message);
      if (auto r = ts.check(principal_.tenant, "storage_bytes", ts.usage(principal_.tenant).storage_bytes, bytes); !r)
        co_return slot.fail(ec::policy_violation, r.error().message);
    }
    if (auto no = s->write_refusal()) co_return slot.fail(code_of(*no), no->message);
    for (auto& b : batches) {
      if (closed_) co_return slot.fail(ec::unknown, "closed");
      if (b.transactional) {
        if (!tid) co_return slot.fail(ec::invalid_txn_state, "a transactional batch without a transactional id");
        std::int16_t e;
        if (srv_.replication()) {
          if (auto why = refuses_txn(*s, b, part)) co_return slot.fail(why->first, why->second);
          e = co_await c_->ctxns->add_records(scoped(*tid), name, part, std::move(b));
        } else {
          e = c_->txns.add_records(scoped(*tid), name, part, std::move(b));
        }
        if (e) co_return slot.fail(e, "refused by the transaction");
        continue;  // no offset before the commit
      }
      co_await store(s, name, part, std::move(b), slot, durable);
      if (slot.code) co_return;
    }
    slot.start = static_cast<std::int64_t>(s->start_offset(part));
    m_in.inc(count);
  }

  // What the stream would refuse has to be found now: after the commit is decided it is too late.
  static std::optional<std::pair<std::int16_t, std::string>> refuses_txn(rstratix::Stream& s, const Batch& b, std::uint32_t part) {
    if (auto r = s.replicator(); !r || !r->leading(part)) return {{ec::not_leader, "another replica leads this topic"}};
    if (!s.config().producer_sequences)
      return {{ec::invalid_txn_state, "transactions on a cluster need a topic with producer_sequences (topics created by Kafka clients have it)"}};
    auto ms = b.messages;
    for (std::size_t i = 0; i < ms.size(); ++i) {
      ms[i].msg_id = sequence_id(b.producer_id, b.producer_epoch, b.base_sequence + static_cast<std::int64_t>(i));
      if (ms[i].subject.empty()) ms[i].subject = s.config().name;
    }
    if (auto r = s.prepare_replicated(ms, part); !r) return {{code_of(r.error()), r.error().message}};
    return std::nullopt;
  }

  awaitable<void> store(const std::shared_ptr<rstratix::Stream>& s, const std::string& name, std::uint32_t part, Batch b, Slot& slot,
                        std::vector<storage::SyncTicket>& durable) {
    auto n = static_cast<std::int64_t>(b.messages.size());
    for (auto& m : b.messages) m.subject = name;
    // The producer's sequence is checked against what the partition's leader knows.
    if (auto rep = s->replicator(); s->replicated() && (!rep || !rep->leading(part))) co_return slot.fail(ec::not_leader, "another replica leads this partition");
    std::int64_t base = -1;
    struct Claim {  // whatever happens, the producer's state is released
      Sequences& q;
      Sequences::Key k;
      std::int64_t first = 0, n = 0;
      std::int64_t& base;
      bool held = false;
      ~Claim() {
        if (held) q.done(k, first, n, base);
      }
    } claim{c_->seqs, {name, part, b.producer_id}, 0, n, base};
    if (b.producer_id >= 0) {
      auto v = c_->seqs.begin(s, claim.k, b);
      if (v.error) co_return slot.fail(v.error, "sequence " + std::to_string(b.base_sequence) + " of producer " + std::to_string(b.producer_id));
      if (v.duplicate) {
        if (slot.base < 0) slot.base = v.offset;
        co_return;
      }
      claim.held = true;
      claim.first = v.first;
      for (std::int64_t i = 0; i < n; ++i) b.messages[static_cast<std::size_t>(i)].msg_id = sequence_id(b.producer_id, b.producer_epoch, v.first + i);
    }
    auto span = trace::start_publish(name, b.messages);
    Result<std::vector<PublishAck>> r;
    if (auto* R = srv_.replication(); R && s->replicated()) {
      r = co_await await_callback<Result<std::vector<PublishAck>>>(
          [&](auto cb) { R->publish_stream(name, std::move(b.messages), part, std::move(cb)); });
    } else {
      storage::DeferScope ds;
      r = s->publish_batch(std::move(b.messages), part);
      for (auto& t : ds.take()) durable.push_back(std::move(t));
    }
    if (span) r ? span->ok() : span->fail(r.error().message);
    if (!r) co_return slot.fail(code_of(r.error()), r.error().message);
    base = static_cast<std::int64_t>(r->front().offset);
    if (slot.base < 0) slot.base = base;
  }

  // ------------------------------------------------------------- fetch
  struct Want {
    std::int32_t index;
    std::int64_t offset;
    std::int32_t max;
  };
  awaitable<void> fetch(In& in, std::int16_t v) {
    in.i32();  // replica id
    auto wait_ms = std::clamp(in.i32(), 0, 60'000);
    auto min_bytes = std::max(in.i32(), 0);
    auto max_bytes = static_cast<std::size_t>(std::clamp<std::int64_t>(in.i32(), 1, kMaxFetch));
    in.i8();  // isolation level: uncommitted records are never stored, both read the same
    std::int32_t session = 0;
    if (v >= 7) {
      session = in.i32();
      in.i32();
    }
    std::vector<std::pair<std::string, std::vector<Want>>> req;
    for (auto n = in.count(); n > 0; --n) {
      auto& [name, ps] = req.emplace_back(in.str(), std::vector<Want>{});
      for (auto k = in.count(); k > 0; --k) {
        Want w;
        w.index = in.i32();
        if (v >= 9) in.i32();
        w.offset = in.i64();
        if (v >= 5) in.i64();
        w.max = in.i32();
        ps.push_back(w);
      }
    }
    auto header = out_.b.size();
    if (session) {  // fetch sessions are not kept: the client falls back to full requests
      out_.i32(0);
      out_.i16(70);  // FETCH_SESSION_ID_NOT_FOUND
      out_.i32(0);
      out_.count(0);
      co_return;
    }
    // Rotates the first topic, so that a full answer does not always starve the same ones.
    if (req.size() > 1) std::rotate(req.begin(), req.begin() + static_cast<std::ptrdiff_t>(fetch_rr_++ % req.size()), req.end());
    auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(wait_ms);
    for (;;) {
      out_.b.resize(header);
      out_.i32(0);
      if (v >= 7) out_.i16(0), out_.i32(0);
      std::size_t got = 0, records = 0;
      bool error = false;
      std::uint64_t throttled_us = 0;  // a tenant above its delivery rate held records back
      out_.count(req.size());
      for (auto& [name, ps] : req) {
        bool allowed = who("consumer").can_consume(name) && !internal(name);
        auto s = allowed ? topic(name) : nullptr;
        out_.str(name);
        out_.count(ps.size());
        for (auto& w : ps) {
          std::int16_t code = !allowed ? ec::topic_authorization_failed
                              : !s || w.index < 0 || static_cast<std::uint32_t>(w.index) >= s->partition_count() ? ec::unknown_topic
                                                                                                                 : ec::none;
          auto p = static_cast<std::uint32_t>(w.index);
          std::int64_t start = -1, end = -1;
          std::vector<Message> ms;
          if (!code && !s->leads_or_follows(p)) code = ec::not_leader;
          if (!code) {
            start = static_cast<std::int64_t>(s->start_offset(p));
            end = static_cast<std::int64_t>(s->end_offset(p));
            if (w.offset < start || w.offset > end) code = ec::offset_out_of_range;
          }
          if (!code && w.offset < end && got < max_bytes) {
            auto meter = b_.tenants().meter_of(name);
            auto left = meter ? meter->delivery.available() : ~0ull;
            if (!left) {
              throttled_us = std::clamp<std::uint64_t>(meter->delivery.debt_us(), 5'000, 100'000);
              meter->held_back.fetch_add(1, std::memory_order_relaxed);
            }
            Result<std::vector<Message>> r;
            if (left) {
              auto read = [s, p, at = static_cast<std::uint64_t>(w.offset), n = std::min<std::uint64_t>(left, 100'000),
                           bytes = std::min<std::size_t>(max_bytes - got, static_cast<std::size_t>(std::max(w.max, 1)))] { return s->fetch(p, at, n, bytes); };
              if (s->slow(p, static_cast<std::uint64_t>(w.offset))) r = co_await exec::offload("tier_read", read);
              else r = read();
            }
            if (r) ms = std::move(*r), end = std::max(end, ms.empty() ? end : static_cast<std::int64_t>(ms.back().offset) + 1);
            else code = code_of(r.error());
            if (meter) meter->delivery.charge(ms.size()), meter->delivered.fetch_add(ms.size(), std::memory_order_relaxed);
          }
          error |= code != 0;
          out_.i32(w.index);
          out_.i16(code);
          out_.i64(end);
          out_.i64(end);  // last stable offset: transactions become visible as a whole
          if (v >= 5) out_.i64(start);
          out_.count(0);
          if (v >= 11) out_.i32(-1);
          auto at = out_.b.size();
          out_.i32(0);
          encode_batch(out_, ms);
          auto size = out_.b.size() - at - 4;
          out_.patch32(at, static_cast<std::uint32_t>(size));
          got += size;
          records += ms.size();
        }
      }
      auto now = std::chrono::steady_clock::now();
      if (error || (got && got >= static_cast<std::size_t>(min_bytes)) || now >= deadline || closed_) {
        m_out.inc(records);
        co_return;
      }
      if (throttled_us) {
        auto left = std::chrono::duration_cast<std::chrono::microseconds>(deadline - now).count();
        co_await pause(std::min(throttled_us, static_cast<std::uint64_t>(std::max<std::int64_t>(left, 1))));
        continue;
      }
      co_await wait_for_data(req, got > 0, deadline);
    }
  }
  // Until a partition grows past what was read, or the deadline.
  awaitable<void> wait_for_data(const std::vector<std::pair<std::string, std::vector<Want>>>& req, bool partial,
                                std::chrono::steady_clock::time_point deadline) {
    if (partial) co_return co_await pause(5'000);  // some records, fewer than fetch.min.bytes
    struct Waiters {
      Broker& b;
      std::vector<std::uint64_t> ids;
      ~Waiters() {
        for (auto id : ids) b.cancel_waiter(id);
      }
    } ws{b_, {}};
    // The broker only holds a weak reference: see do_fetch in net/tcp_server.cpp.
    auto timer = std::make_shared<asio::steady_timer>(s_.get_executor());
    timer->expires_at(deadline);
    fetch_timer_ = timer;
    auto ex = s_.get_executor();
    for (auto& [name, ps] : req)
      for (auto& w : ps)
        ws.ids.push_back(b_.add_waiter(name, static_cast<std::uint32_t>(w.index), static_cast<std::uint64_t>(w.offset), [wt = std::weak_ptr(timer), ex] {
          asio::post(ex, [wt] {
            if (auto t = wt.lock()) t->cancel();
          });
        }));
    boost::system::error_code e;
    if (!closed_) co_await timer->async_wait(asio::redirect_error(use_awaitable, e));
  }

  awaitable<void> list_offsets(In& in, std::int16_t v) {
    in.i32();
    if (v >= 2) in.i8();
    if (v >= 2) out_.i32(0);
    auto n = std::max(in.count(), 0);
    out_.count(static_cast<std::size_t>(n));
    for (; n > 0; --n) {
      auto name = in.str();
      bool allowed = who("consumer").can_consume(name);
      auto s = allowed ? topic(name) : nullptr;
      auto k = std::max(in.count(), 0);
      out_.str(name);
      out_.count(static_cast<std::size_t>(k));
      for (; k > 0; --k) {
        auto p = in.i32();
        if (v >= 4) in.i32();
        auto ts = in.i64();
        std::int16_t code = !allowed ? ec::topic_authorization_failed
                            : !s || p < 0 || static_cast<std::uint32_t>(p) >= s->partition_count() ? ec::unknown_topic
                                                                                                   : ec::none;
        if (!code && !s->leads_or_follows(static_cast<std::uint32_t>(p))) code = ec::not_leader;
        std::int64_t at = -1, t = -1;
        auto up = static_cast<std::uint32_t>(p);
        if (!code && ts == -1) at = static_cast<std::int64_t>(s->end_offset(up));
        else if (!code && ts == -2) at = static_cast<std::int64_t>(s->start_offset(up));
        else if (!code) {
          auto find = [s, up, ts]() -> Result<std::vector<Message>> {
            auto r = s->offset_for_timestamp(up, ts);
            if (!r) return std::unexpected(r.error());
            if (*r >= s->end_offset(up)) return std::vector<Message>{};
            return s->fetch(up, *r, 1, 1);
          };
          Result<std::vector<Message>> m;
          if (s->slow(up, s->start_offset(up))) m = co_await exec::offload("tier_read", find);
          else m = find();
          if (!m) code = code_of(m.error());
          else if (!m->empty()) at = static_cast<std::int64_t>(m->front().offset), t = m->front().timestamp_ms;
        }
        out_.i32(p);
        out_.i16(code);
        out_.i64(t);
        out_.i64(at);
        if (v >= 4) out_.i32(-1);
      }
    }
  }

  // ------------------------------------------------------------- consumer groups
  awaitable<void> find_coordinator(In& in, std::int16_t v) {
    in.str();
    auto type = v >= 1 ? in.i8() : 0;
    std::int16_t code = ec::none;
    std::int32_t id = c_->self_id();
    std::string why;
    if (auto* R = srv_.replication()) {
      if (type == 1) {
        if (id = static_cast<std::int32_t>(co_await c_->ctxns->coordinator()); id <= 0) code = ec::coordinator_not_available;
      } else if (id = static_cast<std::int32_t>(R->stream_leader(std::string(kOffsetsTopic)).id); id <= 0) code = ec::coordinator_not_available;
    }
    if (v >= 1) out_.i32(0);
    out_.i16(code);
    if (v >= 1) why.empty() ? out_.null_str() : out_.str(why);
    auto a = code ? Endpoint{} : c_->address_of(id, local_);
    out_.i32(code ? -1 : id);
    out_.str(a.host);
    out_.i32(code ? -1 : a.port);
  }
  awaitable<std::int16_t> group_check(const std::string& group) {
    if (group.empty()) co_return ec::invalid_group_id;
    if (!who("consumer").can_consume(group)) co_return ec::group_authorization_failed;
    co_return co_await c_->coordinator();
  }

  awaitable<void> join_group(In& in, std::int16_t v) {
    Groups::JoinRequest r;
    r.group = in.str();
    r.session_timeout_ms = in.i32();
    r.rebalance_timeout_ms = v >= 1 ? in.i32() : r.session_timeout_ms;
    r.member_id = in.str();
    r.protocol_type = in.str();
    for (auto n = in.count(); n > 0; --n) {
      auto name = in.str();
      r.protocols.emplace_back(name, std::string(in.bytes()));
    }
    r.client_id = client_id_;
    r.host = "/" + peer_;
    r.needs_known_id = v >= 4;
    Groups::JoinResult j;
    j.member_id = r.member_id;
    j.error = co_await group_check(r.group);
    // Members of RStratix's own group protocol already read with this name.
    if (!j.error && !srv_.replication() && b_.groups().has_members(r.group)) j.error = ec::inconsistent_protocol;
    if (!j.error)
      j = co_await await_callback<Groups::JoinResult>([&](auto cb) { c_->groups.join(std::move(r), std::move(cb)); });
    if (v >= 2) out_.i32(0);
    out_.i16(j.error);
    out_.i32(j.generation);
    out_.str(j.protocol);
    out_.str(j.leader);
    out_.str(j.member_id);
    out_.count(j.members.size());
    for (auto& [id, md] : j.members) out_.str(id), out_.bytes(md);
  }
  awaitable<void> sync_group(In& in, std::int16_t v) {
    auto group = in.str();
    auto gen = in.i32();
    auto member = in.str();
    std::map<std::string, std::string> as;
    for (auto n = in.count(); n > 0; --n) {
      auto m = in.str();
      as[m] = in.bytes();
    }
    Groups::SyncResult r;
    r.error = co_await group_check(group);
    if (!r.error)
      r = co_await await_callback<Groups::SyncResult>([&](auto cb) { c_->groups.sync(group, gen, member, std::move(as), std::move(cb)); });
    if (v >= 1) out_.i32(0);
    out_.i16(r.error);
    out_.bytes(r.assignment);
  }
  awaitable<void> heartbeat(In& in, std::int16_t v) {
    auto group = in.str();
    auto gen = in.i32();
    auto member = in.str();
    auto e = co_await group_check(group);
    if (!e) e = c_->groups.heartbeat(group, gen, member);
    if (v >= 1) out_.i32(0);
    out_.i16(e);
  }
  awaitable<void> leave_group(In& in, std::int16_t v) {
    auto group = in.str();
    auto member = in.str();
    auto e = co_await group_check(group);
    if (!e) e = c_->groups.leave(group, member);
    if (v >= 1) out_.i32(0);
    out_.i16(e);
  }

  struct Offs {
    std::string topic;
    std::vector<std::tuple<std::int32_t, std::int64_t, std::int16_t>> parts;  // partition, offset, error
  };
  // Marks what cannot be committed, returns the rest.
  std::vector<Core::Commit> committable(std::vector<Offs>& ts) {
    std::vector<Core::Commit> cs;
    for (auto& t : ts) {
      bool ok = who("consumer").can_consume(t.topic);
      auto s = ok ? topic(t.topic) : nullptr;
      for (auto& [p, o, e] : t.parts) {
        if (!ok) e = ec::topic_authorization_failed;
        else if (!s || p < 0 || static_cast<std::uint32_t>(p) >= s->partition_count() || o < 0) e = ec::unknown_topic;
        else cs.push_back({t.topic, static_cast<std::uint32_t>(p), static_cast<std::uint64_t>(o)});
      }
    }
    return cs;
  }
  static void refuse(std::vector<Offs>& ts, std::int16_t code) {
    for (auto& t : ts)
      for (auto& [p, o, e] : t.parts)
        if (!e) e = code;
  }

  awaitable<void> offset_commit(In& in, std::int16_t v) {
    auto group = in.str();
    auto gen = in.i32();
    auto member = in.str();
    if (v <= 4) in.i64();
    std::vector<Offs> ts;
    for (auto n = in.count(); n > 0; --n) {
      Offs t;
      t.topic = in.str();
      for (auto k = in.count(); k > 0; --k) {
        auto p = in.i32();
        auto o = in.i64();
        if (v >= 6) in.i32();
        in.nstr();  // metadata: not kept
        t.parts.emplace_back(p, o, 0);
      }
      ts.push_back(std::move(t));
    }
    auto e = co_await group_check(group);
    if (!e) e = c_->groups.check_commit(group, gen, member);
    if (!e) {
      auto cs = committable(ts);
      e = co_await c_->commit(group, cs);
    }
    if (e) refuse(ts, e);
    if (v >= 3) out_.i32(0);
    write_offsets(ts);
  }
  void write_offsets(const std::vector<Offs>& ts) {
    out_.count(ts.size());
    for (auto& t : ts) {
      out_.str(t.topic);
      out_.count(t.parts.size());
      for (auto& [p, o, e] : t.parts) out_.i32(p), out_.i16(e);
    }
  }

  // Fields of a request whose later versions are "flexible": lengths + 1 as varints, and
  // tagged fields, of which none is needed here.
  struct Flex {
    In& in;
    Out& out;
    bool on;
    void tags() {
      if (!on) return;
      for (auto n = in.uvarint(); n; --n) in.uvarint(), in.raw(in.uvarint());
    }
    std::optional<std::string> nstr() {
      if (!on) return in.nstr();
      auto n = in.uvarint();
      if (!n) return std::nullopt;
      return std::string(in.raw(n - 1));
    }
    std::string str() { return nstr().value_or(""); }
    std::int64_t count() {  // -1 = null
      if (!on) return in.count();
      auto n = in.uvarint();
      if (n > in.remaining() + 1) throw DecodeError("kafka: bad array length");
      return static_cast<std::int64_t>(n) - 1;
    }
    void out_tags() {
      if (on) out.i8(0);
    }
    void out_count(std::size_t n) { on ? out.uvarint(n + 1) : out.count(n); }
    void out_str(std::string_view s) {
      if (!on) return out.str(s);
      out.uvarint(s.size() + 1);
      out.b += s;
    }
  };

  // Version 7 adds `require_stable`; here every answer is stable, see below.
  awaitable<void> offset_fetch(In& in, std::int16_t v) {
    Flex f{in, out_, v >= 6};
    f.tags();  // of the request header
    auto group = f.str();
    auto n = f.count();
    std::vector<Offs> ts;
    for (std::int64_t i = 0; i < n; ++i) {
      Offs t;
      t.topic = f.str();
      for (auto k = f.count(); k > 0; --k) t.parts.emplace_back(in.i32(), -1, 0);
      f.tags();
      ts.push_back(std::move(t));
    }
    auto e = co_await group_check(group);
    // Offsets that a transaction is about to replace would make the reader process its
    // input twice: it asks again.
    std::int16_t moving = ec::none;
    if (!e) moving = co_await c_->group_settled(group);
    if (!e && moving != ec::none) {
      if (moving != ec::unstable_offset_commit || n < 0) e = ec::coordinator_loading;
      for (auto& t : ts)
        for (auto& [p, o, err] : t.parts) err = moving;
    } else if (!e && !(e = co_await c_->coordinator())) {  // what was committed until now
      auto have = c_->committed(group);
      if (n < 0)
        for (auto& [k, o] : have) {
          if (!who("consumer").can_consume(k.first)) continue;
          if (ts.empty() || ts.back().topic != k.first) ts.push_back({k.first, {}});
          ts.back().parts.emplace_back(static_cast<std::int32_t>(k.second), static_cast<std::int64_t>(o), 0);
        }
      else
        for (auto& t : ts)
          for (auto& [p, o, err] : t.parts) {
            if (!who("consumer").can_consume(t.topic)) err = ec::topic_authorization_failed;
            else if (auto it = have.find({t.topic, static_cast<std::uint32_t>(p)}); it != have.end()) o = static_cast<std::int64_t>(it->second);
          }
    }
    f.out_tags();  // of the response header
    if (v >= 3) out_.i32(0);
    f.out_count(ts.size());
    for (auto& t : ts) {
      f.out_str(t.topic);
      f.out_count(t.parts.size());
      for (auto& [p, o, err] : t.parts) {
        out_.i32(p);
        out_.i64(o);
        if (v >= 5) out_.i32(-1);
        f.out_str("");
        out_.i16(e ? e : err);
        f.out_tags();
      }
      f.out_tags();
    }
    if (v >= 2) out_.i16(e);
    f.out_tags();
  }

  // Groups with members here, plus those that only have offsets.
  std::map<std::string, Groups::Info> all_groups(bool members) {
    std::map<std::string, Groups::Info> m;
    for (auto& g : c_->groups.list(members)) m[g.group] = std::move(g);
    auto idle = [&](const std::string& n, bool native) {
      auto [it, fresh] = m.try_emplace(n);
      if (!fresh) return;
      it->second.group = n;
      it->second.state = native ? "Stable" : "Empty";
      it->second.protocol_type = native ? "rstratix" : "consumer";
    };
    if (srv_.replication()) {
      std::lock_guard lk(c_->off.mu);
      for (auto& [n, _] : c_->off.by_group) idle(n, false);
    } else {
      for (auto& g : b_.groups().list()) idle(jsonu::str(g.as_object(), "group"), jsonu::num<std::uint64_t>(g.as_object(), "members", 0) > 0);
    }
    return m;
  }
  awaitable<void> describe_groups(In& in, std::int16_t v) {
    std::vector<std::string> names;
    for (auto n = in.count(); n > 0; --n) names.push_back(in.str());
    auto e = co_await c_->coordinator();
    auto all = e ? decltype(all_groups(true)){} : all_groups(true);
    if (v >= 1) out_.i32(0);
    out_.count(names.size());
    for (auto& n : names) {
      std::int16_t code = !who("consumer").can_consume(n) ? ec::group_authorization_failed : e;
      Groups::Info g;
      g.state = "Dead";
      if (auto it = all.find(n); !code && it != all.end()) g = it->second;
      out_.i16(code);
      out_.str(n);
      out_.str(code ? "" : g.state);
      out_.str(g.protocol_type);
      out_.str(g.protocol);
      out_.count(g.members.size());
      for (auto& m : g.members) {
        out_.str(m.id);
        if (v >= 4) out_.null_str();
        out_.str(m.client_id);
        out_.str(m.host);
        out_.bytes(m.metadata);
        out_.bytes(m.assignment);
      }
      if (v >= 3) out_.i32(kNoAuthorizedOps);
    }
  }
  awaitable<void> list_groups(std::int16_t v) {
    auto e = co_await c_->coordinator();
    if (e == ec::not_coordinator) e = ec::none;  // asked of every broker: the others know none
    std::vector<std::pair<std::string, std::string>> l;
    if (!e && (!srv_.replication() || c_->off.leading))
      for (auto& [n, g] : all_groups(false))
        if (who("consumer").can_consume(n)) l.emplace_back(n, g.protocol_type);
    if (v >= 1) out_.i32(0);
    out_.i16(e);
    out_.count(l.size());
    for (auto& [n, t] : l) out_.str(n), out_.str(t);
  }
  awaitable<void> delete_groups(In& in) {
    std::vector<std::pair<std::string, std::int16_t>> gs;
    for (auto n = in.count(); n > 0; --n) gs.emplace_back(in.str(), 0);
    auto e = co_await c_->coordinator();
    for (auto& [g, code] : gs) {
      if (!who("management").can_manage(g)) code = ec::group_authorization_failed;
      else if (e) code = e;
      else if (auto all = all_groups(false); !all.contains(g)) code = ec::group_id_not_found;
      else if (!c_->groups.erase_empty(g)) code = ec::non_empty_group;
      else if (auto* R = srv_.replication()) {
        std::vector<Message> ms;
        for (auto& [k, _] : c_->committed(g)) ms.push_back(Core::offset_record(g, k.first, k.second, std::nullopt));
        if (!ms.empty()) code = co_await c_->store(*R, std::move(ms));
      } else if (b_.groups().has_members(g)) {
        code = ec::non_empty_group;
      } else {
        (void)b_.groups().delete_group(g);
      }
      if (!code) log::audit(who("management").name, "group.delete", g, true, {{"protocol", "kafka"}});
    }
    out_.i32(0);
    out_.count(gs.size());
    for (auto& [g, code] : gs) out_.str(g), out_.i16(code);
  }

  // ------------------------------------------------------------- idempotence, transactions
  awaitable<void> init_producer_id(In& in) {
    auto tid = in.nstr();
    auto timeout = in.i32();
    Transactions::Ids ids{ec::none, -1, -1};
    if (who("producer").perms.publish.empty() && !who("producer").is_admin()) ids.error = ec::cluster_authorization_failed;
    else if (!tid) ids.pid = new_producer_id(), ids.epoch = 0;
    else if (tid->empty()) ids.error = ec::invalid_request;
    else if (srv_.replication()) ids = co_await c_->ctxns->init(scoped(*tid), timeout);
    else ids = co_await exec::offload("transaction", [c = c_, t = scoped(*tid), timeout] { return c->txns.init(t, timeout); });
    out_.i32(0);
    out_.i16(ids.error);
    out_.i64(ids.pid);
    out_.i16(ids.epoch);
  }
  awaitable<std::int16_t> txn_touch(const std::string& tid, std::int64_t pid, std::int16_t epoch) {
    if (srv_.replication()) co_return co_await c_->ctxns->touch(tid, pid, epoch);
    co_return c_->txns.touch(tid, pid, epoch);
  }
  // Transactional ids of different tenants never meet.
  std::string scoped(const std::string& tid) const { return principal_.confined ? principal_.tenant + "/" + tid : tid; }

  awaitable<void> add_partitions_to_txn(In& in) {
    auto tid = scoped(in.str());
    auto pid = in.i64();
    auto epoch = in.i16();
    std::vector<Offs> ts;
    std::int16_t e = ec::none;
    for (auto n = in.count(); n > 0; --n) {
      Offs t;
      t.topic = in.str();
      bool ok = who("producer").can_publish(t.topic);
      auto s = topic(t.topic);
      for (auto k = in.count(); k > 0; --k) {
        auto p = in.i32();
        std::int16_t c = !ok ? ec::topic_authorization_failed : !s || p < 0 || static_cast<std::uint32_t>(p) >= s->partition_count() ? ec::unknown_topic : ec::none;
        if (c) e = -1;
        t.parts.emplace_back(p, 0, c);
      }
      ts.push_back(std::move(t));
    }
    if (e) refuse(ts, 55);  // OPERATION_NOT_ATTEMPTED: another partition of the request failed
    else if ((e = co_await txn_touch(tid, pid, epoch))) refuse(ts, e);
    out_.i32(0);
    write_offsets(ts);
  }
  awaitable<void> add_offsets_to_txn(In& in) {
    auto tid = scoped(in.str());
    auto pid = in.i64();
    auto epoch = in.i16();
    auto group = in.str();
    std::int16_t e = ec::group_authorization_failed;
    if (who("consumer").can_consume(group)) e = co_await txn_touch(tid, pid, epoch);
    out_.i32(0);
    out_.i16(e);
  }
  awaitable<void> end_txn(In& in) {
    auto tid = scoped(in.str());
    auto pid = in.i64();
    auto epoch = in.i16();
    bool commit = in.boolean();
    std::int16_t e;
    if (srv_.replication()) e = co_await c_->ctxns->end(tid, pid, epoch, commit);
    else e = co_await exec::offload("transaction", [c = c_, tid, pid, epoch, commit] { return c->txns.end(tid, pid, epoch, commit, nullptr); });
    out_.i32(0);
    out_.i16(e);
  }
  awaitable<void> txn_offset_commit(In& in, std::int16_t v) {
    Flex f{in, out_, v >= 3};
    f.tags();  // of the request header
    auto tid = scoped(f.str());
    auto group = f.str();
    auto pid = in.i64();
    auto epoch = in.i16();
    std::int32_t gen = -1;
    std::string member;
    if (v >= 3) {
      gen = in.i32();
      member = f.str();
      f.nstr();
    }
    std::vector<Offs> ts;
    for (auto n = f.count(); n > 0; --n) {
      Offs t;
      t.topic = f.str();
      for (auto k = f.count(); k > 0; --k) {
        auto p = in.i32();
        auto o = in.i64();
        if (v >= 2) in.i32();
        f.nstr();
        f.tags();
        t.parts.emplace_back(p, o, 0);
      }
      f.tags();
      ts.push_back(std::move(t));
    }
    std::int16_t e = who("consumer").can_consume(group) ? ec::none : ec::group_authorization_failed;
    std::optional<typename Core::Sending> sending;
    if (!e && srv_.replication()) {
      e = co_await c_->coordinator();
      if (!e) sending.emplace(*c_, group);
    }
    // Fences a member that lost its partitions; without a generation there is nothing to check.
    if (!e && gen >= 0) e = c_->groups.check_commit(group, gen, member);
    if (!e) {
      std::vector<Broker::TxnOffset> os;
      for (auto& c : committable(ts)) os.push_back({group, c.stream, c.partition, c.offset});
      if (srv_.replication()) e = co_await c_->ctxns->add_offsets(tid, pid, epoch, std::move(os));
      else e = c_->txns.add_offsets(tid, pid, epoch, std::move(os));
      // Another node may have become the group's coordinator meanwhile, with members of a
      // newer generation: then the producer has to ask there.
      if (!e && srv_.replication()) e = co_await c_->coordinator();
    }
    if (e) refuse(ts, e);
    f.out_tags();  // of the response header
    out_.i32(0);
    f.out_count(ts.size());
    for (auto& t : ts) {
      f.out_str(t.topic);
      f.out_count(t.parts.size());
      for (auto& [p, o, code] : t.parts) out_.i32(p), out_.i16(code), f.out_tags();
      f.out_tags();
    }
    f.out_tags();
  }

  std::optional<auth::ScramServer> scram_;
  bool bearer_ = false;  // the handshake chose OAUTHBEARER
  bool challenged_ = false;
  std::shared_ptr<Core> c_;
  net::TcpServer& srv_;
  Broker& b_;
  Stream s_;
  std::uint64_t id_;
  asio::steady_timer wait_;                      // pauses; cancelled on close
  std::weak_ptr<asio::steady_timer> fetch_timer_;
  std::shared_ptr<ConnectionStats> stats_;
  std::string peer_, client_id_, reason_, tls_subject_, tenant_;
  Endpoint local_;
  Out out_;
  bool closed_ = false, stop_ = false, raw_sasl_ = false, handshake_ = false, authed_ = false;
  P principal_;
  std::atomic<std::int64_t> expires_{0};
  std::map<std::string, P> anon_;
  std::shared_ptr<const net::TcpServer::PolicySet> pol_;
  std::uint64_t pol_gen_ = 0;
  double tokens_ = 0;
  std::int64_t refill_ = 0;
  std::size_t fetch_rr_ = 0;
};

}  // namespace

awaitable<void> Gateway::Core::accept() {
  for (;;) {
    tcp::socket sock(asio::make_strand(io));
    boost::system::error_code e;
    co_await acc->async_accept(sock, asio::redirect_error(use_awaitable, e));
    if (stopped || e == asio::error::operation_aborted || !acc->is_open()) break;
    if (e) {
      log::emit(log::Level::warn, "kafka", "accept failed", {{"error", e.message()}});
      continue;
    }
    auto ep = sock.remote_endpoint(e);
    if (e || !srv.address_allowed(ep.address().to_string())) {
      b.connections().reject("ip not in listener allowlist");
      continue;
    }
    if (srv.refuse_connection()) continue;  // closed: the protocol has no way to say why
    sock.set_option(tcp::no_delay(srv.limits().nodelay.load()), e);
    if (tls) std::make_shared<Conn<asio::ssl::stream<tcp::socket>>>(shared_from_this(), asio::ssl::stream<tcp::socket>(std::move(sock), *tls))->start();
    else std::make_shared<Conn<tcp::socket>>(shared_from_this(), std::move(sock))->start();
  }
}

Gateway::Gateway(asio::io_context& io, net::TcpServer& srv, std::shared_ptr<asio::ssl::context> tls, const std::string& host, GatewayOptions o)
    : core_(std::make_shared<Core>(io, srv, std::move(tls), std::move(o))) {
  auto& c = *core_;
  std::weak_ptr<Core> weak = core_;
  c.ctxns = std::make_shared<ClusterTransactions>(
      io, c.b,
      ClusterTransactions::Hooks{[weak]() -> Replication* {
                                   auto k = weak.lock();
                                   return k && !k->stopped ? k->srv.replication() : nullptr;
                                 },
                                 [weak] {
                                   if (auto k = weak.lock()) k->create_transactions_topic();
                                 },
                                 std::string(kOffsetsTopic),
                                 [](const Broker::TxnOffset& o) { return Core::offset_record(o.group, o.stream, o.partition, o.offset); }},
      ClusterTransactions::Options{{c.o.max_txn_bytes, c.o.max_txn_bytes * 8, 900'000}});
  if (auto* R = srv.replication())
    R->set_request_handler([weak](std::string request, std::function<void(std::string)> reply) {
      if (auto k = weak.lock(); k && !k->stopped) k->ctxns->handle(std::move(request), std::move(reply));
    });
  if (auto& a = c.o.advertised; !a.empty()) {
    if (a.find('=') == std::string::npos) {
      auto e = parse_endpoint(a);
      if (!e) throw std::runtime_error("kafka_advertised: expected host:port");
      c.advertised[static_cast<std::uint64_t>(c.self_id())] = *e;
    } else {
      auto m = parse_replica_map(a);
      if (!m) throw std::runtime_error("kafka_advertised: " + m.error().message);
      for (auto& [id, s] : *m) {
        auto e = parse_endpoint(s);
        if (!e) throw std::runtime_error("kafka_advertised: expected id=host:port");
        c.advertised[id] = *e;
      }
    }
  }
  c.acc = std::make_shared<tcp::acceptor>(asio::make_strand(io));
  tcp::endpoint ep(asio::ip::make_address(host), c.o.port);
  c.acc->open(ep.protocol());
  c.acc->set_option(asio::socket_base::reuse_address(true));
  c.acc->set_option(asio::detail::socket_option::boolean<SOL_SOCKET, SO_REUSEPORT>(true));
  c.acc->bind(ep);
  c.acc->listen();
  c.port = c.acc->local_endpoint().port();
  asio::co_spawn(c.acc->get_executor(), [core = core_]() -> awaitable<void> { co_await core->accept(); }, asio::detached);
  asio::co_spawn(asio::make_strand(io), [core = core_]() -> awaitable<void> { co_await core->ticker(); }, asio::detached);
}

Gateway::~Gateway() {
  core_->stopped = true;
  asio::post(core_->acc->get_executor(), [acc = core_->acc] {
    boost::system::error_code e;
    acc->close(e);
  });
  core_->groups.drop_all();
}

std::uint16_t Gateway::port() const { return core_->port; }

json::object Gateway::stats() const {
  return {{"port", core_->port}, {"groups", core_->groups.list().size()}, {"open_transactions", core_->txns.open_count() + core_->ctxns->open_count()}};
}

}  // namespace rstratix::kafka
