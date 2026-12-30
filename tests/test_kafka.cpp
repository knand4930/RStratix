// The Kafka protocol listener: decompression, record batches, group coordination, and the
// whole gateway through a small client that speaks the wire protocol.
#include <array>
#include <boost/asio.hpp>
#include <fstream>
#include <openssl/evp.h>
#include <openssl/hmac.h>
#include <future>
#include <set>

#include "fixture.hpp"
#include "rstratix/auth/scram.hpp"
#include "rstratix/common/crc32c.hpp"
#include "rstratix/common/decompress.hpp"
#include "rstratix/kafka/async.hpp"
#include "rstratix/kafka/cluster_transactions.hpp"
#include "rstratix/kafka/groups.hpp"
#include "rstratix/kafka/protocol.hpp"
#include "rstratix/kafka/transactions.hpp"
#include "rstratix/node/replication.hpp"
#include "trio_fixture.hpp"

using namespace rstratix;
using namespace rstratix::kafka;
using namespace std::chrono_literals;

namespace {
#include "compressed_samples.inc"

std::string sample() {
  std::string t;
  for (int i = 0; i < 150; ++i) t += std::format("line {} of the sample, {};", i * i, std::string(static_cast<std::size_t>(i % 17), "abc"[i % 3]));
  return t;
}
std::string unhex(std::string_view h) {
  std::string s;
  for (std::size_t i = 0; i + 1 < h.size(); i += 2) s.push_back(static_cast<char>(std::stoi(std::string(h.substr(i, 2)), nullptr, 16)));
  return s;
}

struct Rec {
  std::string key, value;
  bool null = false;
};
struct Producer {
  std::int64_t pid = -1;
  std::int16_t epoch = -1;
  std::int32_t seq = -1;
  bool txn = false;
};
// A producer's batch, built field by field (the server's encoder writes consumer batches).
std::string batch(const std::vector<Rec>& rs, Producer p = {}, int codec = 0, const std::function<std::string(std::string)>& pack = {}) {
  Out body;
  std::int32_t i = 0;
  for (auto& r : rs) {
    Out x;
    x.i8(0);
    x.svarint(i);
    x.svarint(i++);
    if (r.key.empty()) x.svarint(-1);
    else x.svarint(static_cast<std::int64_t>(r.key.size())), x.b += r.key;
    if (r.null) x.svarint(-1);
    else x.svarint(static_cast<std::int64_t>(r.value.size())), x.b += r.value;
    x.svarint(1);
    x.svarint(1), x.b += "h";
    x.svarint(2), x.b += "hv";
    body.svarint(static_cast<std::int64_t>(x.b.size()));
    body.b += x.b;
  }
  Out o;
  o.i64(0), o.i32(0), o.i32(-1), o.i8(2), o.i32(0);
  o.i16(codec | (p.txn ? 0x10 : 0));
  o.i32(static_cast<std::int64_t>(rs.size()) - 1);
  o.i64(1'700'000'000'000), o.i64(1'700'000'000'000 + i);
  o.i64(p.pid), o.i16(p.epoch), o.i32(p.seq);
  o.count(rs.size());
  o.b += pack ? pack(body.b) : body.b;
  o.patch32(8, static_cast<std::uint32_t>(o.b.size() - 12));
  o.patch32(17, crc32c(std::string_view(o.b).substr(21)));
  return o.b;
}
std::vector<Rec> recs(const std::string& prefix, int n) {
  std::vector<Rec> v;
  for (int i = 0; i < n; ++i) v.push_back({"k" + std::to_string(i), prefix + std::to_string(i)});
  return v;
}

class Kc {  // one connection
 public:
  explicit Kc(std::uint16_t port) : s_(io_) { s_.connect({boost::asio::ip::make_address("127.0.0.1"), port}); }
  std::string call(Api api, int v, const Out& body, bool flex = false) {
    Out o;
    o.i32(0), o.i16(static_cast<int>(api)), o.i16(v), o.i32(++corr_), o.str("test");
    if (flex) o.i8(0);
    o.b += body.b;
    o.patch32(0, static_cast<std::uint32_t>(o.b.size() - 4));
    boost::asio::write(s_, boost::asio::buffer(o.b));
    char h[8];
    boost::asio::read(s_, boost::asio::buffer(h));
    In in({h, 8});
    auto n = in.i32();
    CHECK_EQ(in.i32(), corr_);
    std::string r(static_cast<std::size_t>(n - 4), 0);
    boost::asio::read(s_, boost::asio::buffer(r));
    return r;
  }
  bool closed_after(Api api, int v, const Out& body) {
    try {
      call(api, v, body);
      return false;
    } catch (const boost::system::system_error&) {
      return true;
    }
  }

  std::int16_t create(const std::string& t, int parts, int rf = 1, std::vector<std::pair<std::string, std::string>> cfg = {}) {
    Out o;
    o.count(1), o.str(t), o.i32(parts), o.i16(rf), o.count(0), o.count(cfg.size());
    for (auto& [k, v] : cfg) o.str(k), o.str(v);
    o.i32(10'000), o.boolean(false);
    auto r = call(Api::create_topics, 4, o);
    In in(r);
    in.i32(), in.count(), in.str();
    return in.i16();
  }
  struct Acked {
    std::int16_t code;
    std::int64_t base;
  };
  Acked produce(const std::string& t, int part, const std::string& records, std::optional<std::string> tid = {}) {
    Out o;
    o.nstr(tid), o.i16(-1), o.i32(10'000), o.count(1), o.str(t), o.count(1), o.i32(part), o.bytes(records);
    auto r = call(Api::produce, 7, o);
    In in(r);
    in.count(), in.str(), in.count(), in.i32();
    Acked a;
    a.code = in.i16();
    a.base = in.i64();
    return a;
  }
  struct Got {
    std::int16_t code = 0;
    std::int64_t end = 0, start = 0;
    std::vector<Message> ms;
    std::string values() const {
      std::string s;
      for (auto& m : ms) s += (s.empty() ? "" : ",") + m.payload;
      return s;
    }
  };
  Got fetch(const std::string& t, int part, std::int64_t off, int wait_ms = 0, int max = 1 << 20) {
    Out o;
    o.i32(-1), o.i32(wait_ms), o.i32(1), o.i32(50 << 20), o.i8(1), o.i32(0), o.i32(-1);
    o.count(1), o.str(t), o.count(1), o.i32(part), o.i32(-1), o.i64(off), o.i64(-1), o.i32(max), o.count(0), o.str("");
    auto r = call(Api::fetch, 11, o);
    In in(r);
    in.i32(), in.i16(), in.i32(), in.count(), in.str(), in.count(), in.i32();
    Got g;
    g.code = in.i16();
    g.end = in.i64();
    in.i64();
    g.start = in.i64();
    in.count(), in.i32();
    std::vector<Batch> bs;
    auto raw = in.bytes();
    auto e = decode_batches(raw, 1 << 30, bs);
    CHECK(!e);
    In heads(raw);
    for (auto& b : bs) {
      auto offset = static_cast<std::uint64_t>(heads.i64());  // the decoder is for producers and leaves it out
      heads.raw(static_cast<std::size_t>(heads.i32()));
      for (auto& m : b.messages) g.ms.push_back(m), g.ms.back().offset = offset++;
    }
    return g;
  }
  std::pair<std::int64_t, std::int16_t> init(std::optional<std::string> tid, std::int16_t* code = nullptr) {
    Out o;
    o.nstr(tid), o.i32(60'000);
    auto r = call(Api::init_producer_id, 1, o);
    In in(r);
    in.i32();
    auto e = in.i16();
    if (code) *code = e;
    else CHECK_EQ(e, 0);
    auto pid = in.i64();
    return {pid, in.i16()};
  }
  std::int16_t add_partition(const std::string& tid, Producer p, const std::string& t, int part) {
    Out o;
    o.str(tid), o.i64(p.pid), o.i16(p.epoch), o.count(1), o.str(t), o.count(1), o.i32(part);
    auto r = call(Api::add_partitions_to_txn, 1, o);
    In in(r);
    in.i32(), in.count(), in.str(), in.count(), in.i32();
    return in.i16();
  }
  std::int16_t end(const std::string& tid, Producer p, bool commit) {
    Out o;
    o.str(tid), o.i64(p.pid), o.i16(p.epoch), o.boolean(commit);
    auto r = call(Api::end_txn, 1, o);
    In in(r);
    in.i32();
    return in.i16();
  }
  std::int16_t txn_offset(const std::string& tid, Producer p, const std::string& group, const std::string& t, std::int64_t off) {
    if (auto e = add_offsets(tid, p, group)) return e;
    return txn_offset_commit(tid, p, group, t, off);
  }
  std::int16_t add_offsets(const std::string& tid, Producer p, const std::string& group) {
    Out a;
    a.str(tid), a.i64(p.pid), a.i16(p.epoch), a.str(group);
    auto r = call(Api::add_offsets_to_txn, 1, a);
    In ai(r);
    ai.i32();
    return ai.i16();
  }
  std::int16_t txn_offset_commit(const std::string& tid, Producer p, const std::string& group, const std::string& t, std::int64_t off) {
    Out o;  // v3: the compact encoding
    auto s = [&](std::string_view x) { o.uvarint(x.size() + 1), o.b += x; };
    s(tid), s(group), o.i64(p.pid), o.i16(p.epoch), o.i32(-1), s(""), o.uvarint(0);
    o.uvarint(2), s(t), o.uvarint(2), o.i32(0), o.i64(off), o.i32(-1), o.uvarint(0), o.i8(0), o.i8(0), o.i8(0);
    auto r = call(Api::txn_offset_commit, 3, o, true);
    In in(r);
    in.i8(), in.i32(), in.uvarint(), in.raw(in.uvarint() - 1), in.uvarint(), in.i32();
    return in.i16();
  }
  std::pair<std::int16_t, std::int64_t> fetch_offset(const std::string& group, const std::string& t) {
    Out o;
    o.str(group), o.count(1), o.str(t), o.count(1), o.i32(0);
    auto r = call(Api::offset_fetch, 5, o);
    In in(r);
    in.i32(), in.count(), in.str(), in.count(), in.i32();
    auto at = in.i64();
    in.i32(), in.str();
    return {in.i16(), at};
  }
  // Version 7, compact encoding, as Kafka Streams asks. `all`: every partition of the group.
  std::pair<std::int16_t, std::int64_t> fetch_offset7(const std::string& group, const std::string& t, bool all = false) {
    Out o;
    auto str = [&](const std::string& s) { o.uvarint(s.size() + 1), o.b += s; };
    o.i8(0), str(group);
    if (all) o.uvarint(0);
    else o.uvarint(2), str(t), o.uvarint(2), o.i32(0), o.i8(0);
    o.boolean(true), o.i8(0);
    auto r = call(Api::offset_fetch, 7, o);
    In in(r);
    in.i8(), in.i32();
    if (in.uvarint() != 2) return {in.i16(), -2};
    CHECK_EQ(std::string(in.raw(in.uvarint() - 1)), t);
    CHECK_EQ(in.uvarint(), 2u);
    in.i32();
    auto at = in.i64();
    in.i32(), in.uvarint();
    auto code = in.i16();
    in.i8(), in.i8(), in.i16(), in.i8();
    CHECK_EQ(in.remaining(), 0u);
    return {code, at};
  }
  std::int64_t committed(const std::string& group, const std::string& t) {
    Out o;
    o.str(group), o.count(1), o.str(t), o.count(1), o.i32(0);
    auto r = call(Api::offset_fetch, 5, o);
    In in(r);
    in.i32(), in.count(), in.str(), in.count(), in.i32();
    return in.i64();
  }
  std::int16_t commit(const std::string& group, int gen, const std::string& member, const std::string& t, std::int64_t off) {
    Out o;
    o.str(group), o.i32(gen), o.str(member), o.count(1), o.str(t), o.count(1), o.i32(0), o.i64(off), o.i32(-1), o.null_str();
    auto r = call(Api::offset_commit, 6, o);
    In in(r);
    in.i32(), in.count(), in.str(), in.count(), in.i32();
    return in.i16();
  }
  std::int16_t sasl(const std::string& msg) {
    Out h;
    h.str("PLAIN");
    auto r = call(Api::sasl_handshake, 1, h);
    CHECK_EQ(In(r).i16(), 0);
    Out a;
    a.bytes(msg);
    r = call(Api::sasl_authenticate, 1, a);
    return In(r).i16();
  }

 private:
  boost::asio::io_context io_;
  boost::asio::ip::tcp::socket s_;
  int corr_ = 0;
};

struct KServer : TestServer {
  explicit KServer(GatewayOptions o = {}, std::function<void(Config&)> tweak = {}) : TestServer(std::move(tweak)) {
    tcp->stop();
    tcp->set_kafka(std::move(o));
    tcp->start("127.0.0.1", 0);
  }
  std::uint16_t port() const { return tcp->kafka_port(); }
};
}  // namespace

// ===================================================================== decoders
TEST("kafka/decompression: samples of the reference encoders, limits, damaged input") {
  auto want = sample();
  using Fn = std::string (*)(std::string_view, std::size_t);
  for (auto& [hex, fn] : std::vector<std::pair<const char*, Fn>>{{kGzip, gunzip}, {kSnappy, snappy_decompress}, {kLz4, lz4_decompress}, {kZstd, zstd_decompress}}) {
    auto in = unhex(hex);
    CHECK(fn(in, want.size()) == want);
    bool limited = false;
    try {
      fn(in, want.size() - 1);
    } catch (const DecompressLimit&) {
      limited = true;
    }
    CHECK(limited);
    for (std::size_t n = 0; n < in.size(); ++n) {  // cut short anywhere: an error, never a wrong success
      try {
        CHECK(fn(std::string_view(in).substr(0, n), 1 << 20) != want);
      } catch (const DecodeError&) {
      }
    }
    for (std::size_t i = 0; i < in.size(); ++i) {
      auto bad = in;
      bad[i] = static_cast<char>(bad[i] ^ 0x55);
      try {
        CHECK(fn(bad, 1 << 20).size() <= (1u << 20));
      } catch (const DecodeError&) {
      }
    }
  }
  auto x = unhex(kSnappy);  // the Java client's snappy framing
  Out o;
  o.b.assign("\x82SNAPPY\0\0\0\0\1\0\0\0\1", 16);
  o.bytes(x), o.bytes(x);
  CHECK(snappy_decompress(o.b, 1 << 20) == want + want);
}

TEST("kafka/record batches: round trip, null values, damage, limits") {
  std::vector<Batch> bs;
  auto rs = recs("v", 3);
  rs.push_back({"gone", "", true});
  rs.push_back({"", "no key"});
  auto wire = batch(rs, {7, 2, 40, true}) + batch(recs("w", 1));
  CHECK(!decode_batches(wire, 1 << 20, bs));
  CHECK_EQ(bs.size(), 2u);
  CHECK_EQ(bs[0].producer_id, 7);
  CHECK_EQ(bs[0].base_sequence, 40);
  CHECK(bs[0].transactional && !bs[1].transactional);
  CHECK_EQ(bs[0].messages.size(), 5u);
  CHECK_EQ(bs[0].messages[1].payload, "v1");
  CHECK_EQ(bs[0].messages[1].timestamp_ms, 1'700'000'000'001);
  CHECK(bs[0].messages[3].header(kNullValue) != nullptr);
  CHECK(bs[0].messages[4].key.empty());

  auto ms = bs[0].messages;  // back out, with a gap as compaction leaves them
  for (std::size_t i = 0; i < ms.size(); ++i) ms[i].offset = 100 + i * 3;
  Out o;
  encode_batch(o, ms);
  In in(o.b);
  CHECK_EQ(in.i64(), 100);
  CHECK_EQ(static_cast<std::size_t>(in.i32()), o.b.size() - 12);

  for (std::size_t i = 0; i < wire.size(); ++i) {  // every damaged byte the checksum covers is noticed
    auto bad = wire;
    bad[i] = static_cast<char>(bad[i] ^ 1);
    std::vector<Batch> x;
    auto e = decode_batches(bad, 1 << 20, x);
    auto first = batch(rs, {7, 2, 40, true}).size();
    auto at = i < first ? i : i - first;
    if (at >= 16) CHECK(e.has_value());
  }
  auto stored = [](std::string s) {  // gzip with one stored block
    std::string g("\x1f\x8b\x08\0\0\0\0\0\0\3\1", 11);
    auto n = static_cast<std::uint16_t>(s.size());
    for (auto v : {n, static_cast<std::uint16_t>(~n)}) g.push_back(static_cast<char>(v)), g.push_back(static_cast<char>(v >> 8));
    g += s + std::string(4, 0);  // the checksum is not looked at: the batch has its own
    for (int i = 0; i < 4; ++i) g.push_back(static_cast<char>(s.size() >> (8 * i)));
    return g;
  };
  bs.clear();
  auto packed = batch(recs("gz", 50), {}, 1, stored);
  CHECK(!decode_batches(packed, 1 << 20, bs));
  CHECK_EQ(bs[0].messages.back().payload, "gz49");
  bs.clear();
  auto e = decode_batches(packed, 100, bs);
  CHECK(e && e->code == ec::message_too_large);
}

TEST("kafka/await_callback: a quick answer does not resume before the start function is over") {
  boost::asio::thread_pool pool(2);
  std::atomic<bool> starting{false}, early{false};
  auto wait = [&]() -> boost::asio::awaitable<int> {
    // `later`: the answer comes after the start function, the usual order
    int sum = 0;
    for (bool later : {false, true}) {
      std::thread t;
      sum += co_await await_callback<int>([&](auto cb) {
        starting = true;
        t = std::thread([cb, later] {
          if (later) std::this_thread::sleep_for(std::chrono::milliseconds(30));
          cb(21);
        });
        if (!later) std::this_thread::sleep_for(std::chrono::milliseconds(30));  // answered long ago
        starting = false;
      });
      if (starting) early = true;
      t.join();
    }
    sum += co_await await_callback<int>([](auto cb) { cb(0); });  // answered by the start function itself
    co_return sum;
  };
  CHECK_EQ(boost::asio::co_spawn(pool, wait(), boost::asio::use_future).get(), 42);
  CHECK(!early);
  pool.join();
}

TEST("kafka/sequence ids survive the 32-bit wrap and name their producer") {
  auto id = sequence_id(0x1f, 3, (std::int64_t{1} << 31) + 5);
  auto p = Stream::parse_sequence(id);
  CHECK(p.has_value());
  CHECK_EQ(p->first, producer_name(0x1f, 3));
  CHECK_EQ(p->second, (std::uint64_t{1} << 31) + 5);
}

// ===================================================================== groups
TEST("kafka/groups: rebalance, assignment, fencing, expiry") {
  Groups g({100, 60'000, 0, 100});
  auto join = [&](const std::string& id, bool needs = false) {
    auto p = std::make_shared<std::promise<Groups::JoinResult>>();
    Groups::JoinRequest r;
    r.group = "g", r.member_id = id, r.client_id = "c", r.protocol_type = "consumer";
    r.session_timeout_ms = 400, r.rebalance_timeout_ms = 2000, r.protocols = {{"range", "meta-" + id}}, r.needs_known_id = needs;
    g.join(std::move(r), [p](auto x) { p->set_value(std::move(x)); });
    return p->get_future();
  };
  auto wait = [&](auto& f) {
    CHECK(rtest::eventually([&] { return g.tick(), f.wait_for(0s) == std::future_status::ready; }, 3s));
    return f.get();
  };
  auto f0 = join("", true);
  auto first = wait(f0);
  CHECK_EQ(first.error, ec::member_id_required);
  auto f1 = join(first.member_id);
  auto a = wait(f1);
  CHECK_EQ(a.error, 0);
  CHECK_EQ(a.leader, a.member_id);
  CHECK_EQ(a.members.size(), 1u);
  auto sync = [&](const std::string& id, int gen, std::map<std::string, std::string> as) {
    auto p = std::make_shared<std::promise<Groups::SyncResult>>();
    g.sync("g", gen, id, std::move(as), [p](auto x) { p->set_value(std::move(x)); });
    return p->get_future();
  };
  auto s1 = sync(a.member_id, a.generation, {{a.member_id, "all"}});
  CHECK_EQ(wait(s1).assignment, "all");
  CHECK_EQ(g.heartbeat("g", a.generation, a.member_id), 0);

  auto f2 = join("");  // a second member: the first is told by its heartbeat
  CHECK_EQ(g.heartbeat("g", a.generation, a.member_id), ec::rebalance_in_progress);
  auto f3 = join(a.member_id);
  auto a2 = wait(f3);
  auto b2 = wait(f2);
  CHECK_EQ(a2.generation, b2.generation);
  CHECK(a2.generation > a.generation);
  CHECK_EQ((a2.leader == a2.member_id ? a2 : b2).members.size(), 2u);
  auto& lead = a2.leader == a2.member_id ? a2 : b2;
  auto& other = a2.leader == a2.member_id ? b2 : a2;
  auto so = sync(other.member_id, other.generation, {});  // waits for the leader
  CHECK(so.wait_for(20ms) == std::future_status::timeout);
  auto sl = sync(lead.member_id, lead.generation, {{lead.member_id, "p0"}, {other.member_id, "p1"}});
  CHECK_EQ(wait(sl).assignment, "p0");
  CHECK_EQ(wait(so).assignment, "p1");
  CHECK_EQ(g.check_commit("g", a.generation, a.member_id), ec::illegal_generation);
  CHECK_EQ(g.check_commit("g", lead.generation, lead.member_id), 0);
  CHECK(g.check_commit("g", -1, "") != 0);  // an outsider, while the group has members
  CHECK(!g.erase_empty("g"));

  CHECK(rtest::eventually([&] {  // the other one goes silent
    g.tick();
    return g.heartbeat("g", lead.generation, lead.member_id) == ec::rebalance_in_progress;
  }, 3s));
  CHECK_EQ(g.heartbeat("g", other.generation, other.member_id), ec::unknown_member);
  CHECK_EQ(g.leave("g", lead.member_id), 0);
  CHECK(g.erase_empty("g"));
}

// ===================================================================== the gateway
TEST("kafka/gateway: versions, topics, produce, fetch, offsets by time") {
  KServer srv;
  Kc c(srv.port());
  auto r = c.call(Api::api_versions, 9, {});  // unknown version: a v0 answer that lists ours
  In in(r);
  CHECK_EQ(in.i16(), ec::unsupported_version);
  CHECK_EQ(static_cast<std::size_t>(in.count()), supported_apis().size());
  r = c.call(Api::api_versions, 0, {});
  CHECK_EQ(In(r).i16(), 0);

  CHECK_EQ(c.create("orders", 3), 0);
  CHECK_EQ(c.create("orders", 3), ec::topic_already_exists);
  CHECK_EQ(c.create("bad name", 1), ec::invalid_topic);
  CHECK_EQ(c.create("rf3", 1, 3), ec::invalid_replication_factor);
  CHECK_EQ(c.create("x", 1, -1, {{"no.such.setting", "1"}}), ec::invalid_config);
  CHECK_EQ(c.create("kept", 1, -1, {{"retention.ms", "60000"}, {"cleanup.policy", "compact"}}), 0);
  auto kept = srv.broker->stream("kept")->config();
  CHECK_EQ(kept.retention_ms, 60'000);
  CHECK(kept.compact && kept.producer_sequences);

  Out md;
  md.count(2), md.str("orders"), md.str("nope"), md.boolean(true);
  r = c.call(Api::metadata, 4, md);
  In m(r);
  m.i32();
  CHECK_EQ(m.count(), 1);
  m.i32();
  CHECK_EQ(m.str(), "127.0.0.1");
  CHECK_EQ(m.i32(), srv.port());
  m.nstr(), m.nstr(), m.i32();
  CHECK_EQ(m.count(), 2);
  CHECK_EQ(m.i16(), 0);
  m.str(), m.boolean();
  CHECK_EQ(m.count(), 3);

  auto a = c.produce("orders", 1, batch(recs("a", 5)));
  CHECK_EQ(a.code, 0);
  CHECK_EQ(a.base, 0);
  CHECK_EQ(c.produce("orders", 1, batch(recs("b", 2)) + batch({{"", "", true}})).base, 5);
  CHECK_EQ(c.produce("orders", 9, batch(recs("a", 1))).code, ec::unknown_topic);
  CHECK_EQ(c.produce("nope", 0, batch(recs("a", 1))).code, ec::unknown_topic);
  auto damaged = batch(recs("a", 1));
  damaged.back() ^= 1;
  CHECK_EQ(c.produce("orders", 1, damaged).code, ec::corrupt_message);
  CHECK_EQ(srv.broker->stream("orders")->end_offset(1), 8u);

  auto g = c.fetch("orders", 1, 3);
  CHECK_EQ(g.values(), "a3,a4,b0,b1,");
  CHECK_EQ(g.end, 8);
  CHECK_EQ(g.ms[0].key, "k3");
  CHECK_EQ(*g.ms[0].header("h"), "hv");
  CHECK(g.ms[4].header(kNullValue) != nullptr);
  CHECK_EQ(c.fetch("orders", 1, 9).code, ec::offset_out_of_range);
  CHECK_EQ(c.fetch("nope", 0, 0).code, ec::unknown_topic);
  CHECK_EQ(c.fetch("orders", 1, 0, 0, 1).ms.size(), 1u);  // one record even when it is larger than asked

  auto t0 = std::chrono::steady_clock::now();
  auto late = std::async(std::launch::async, [&] {
    std::this_thread::sleep_for(100ms);
    Message x;
    x.subject = "orders", x.payload = "native";
    REQUIRE_OK(srv.broker->stream("orders")->publish(std::move(x), 0u));
  });
  g = c.fetch("orders", 0, 0, 5000);  // waits, and wakes at once
  CHECK_EQ(g.values(), "native");
  auto took = std::chrono::steady_clock::now() - t0;
  CHECK(took >= 90ms && took < 3s);
  late.get();
  t0 = std::chrono::steady_clock::now();
  CHECK_EQ(c.fetch("orders", 0, 1, 150).ms.size(), 0u);
  CHECK(std::chrono::steady_clock::now() - t0 >= 140ms);

  auto at = [&](std::int64_t ts) {
    Out o;
    o.i32(-1), o.i8(0), o.count(1), o.str("orders"), o.count(1), o.i32(1), o.i32(-1), o.i64(ts);
    auto x = c.call(Api::list_offsets, 5, o);
    In i(x);
    i.i32(), i.count(), i.str(), i.count(), i.i32();
    CHECK_EQ(i.i16(), 0);
    i.i64();
    return i.i64();
  };
  CHECK_EQ(at(-1), 8);
  CHECK_EQ(at(-2), 0);
  CHECK_EQ(at(1'700'000'000'003), 3);
  CHECK_EQ(at(1'900'000'000'000), -1);

  CHECK(Kc(srv.port()).closed_after(Api::produce, 2, {}));  // advertised, but refused
  CHECK(Kc(srv.port()).closed_after(static_cast<Api>(999), 0, {}));
  Out cut;
  cut.i32(1000);
  CHECK(Kc(srv.port()).closed_after(Api::metadata, 1, cut));
  CHECK_EQ(c.fetch("orders", 0, 0).values(), "native");  // others are not disturbed
}

TEST("kafka/idempotent producer: repeats, gaps, an old epoch, and all of it after a restart") {
  rtest::TempDir dir;
  std::int64_t pid = 0;
  {
    KServer srv({}, [&](Config& c) { c.data_dir = dir.str(); });
    Kc c(srv.port());
    CHECK_EQ(c.create("t", 1), 0);
    pid = c.init(std::nullopt).first;
    CHECK_EQ(c.produce("t", 0, batch(recs("a", 3), {pid, 0, 0})).base, 0);
    CHECK_EQ(c.produce("t", 0, batch(recs("b", 2), {pid, 0, 3})).base, 3);
    auto d = c.produce("t", 0, batch(recs("a", 3), {pid, 0, 0}));  // the answer got lost
    CHECK_EQ(d.code, 0);
    CHECK_EQ(d.base, 0);
    CHECK_EQ(c.produce("t", 0, batch(recs("x", 1), {pid, 0, 9})).code, ec::out_of_order_sequence);
    CHECK_EQ(c.produce("t", 0, batch(recs("c", 1), {pid, 1, 0})).base, 5);
    CHECK_EQ(c.produce("t", 0, batch(recs("x", 1), {pid, 0, 5})).code, ec::invalid_producer_epoch);
    CHECK_EQ(srv.broker->stream("t")->end_offset(0), 6u);
  }
  KServer srv({}, [&](Config& c) { c.data_dir = dir.str(); });
  Kc c(srv.port());
  auto d = c.produce("t", 0, batch(recs("c", 1), {pid, 1, 0}));
  CHECK_EQ(d.code, 0);
  CHECK_EQ(d.base, 5);
  CHECK_EQ(c.produce("t", 0, batch(recs("x", 1), {pid, 1, 7})).code, ec::out_of_order_sequence);
  CHECK_EQ(c.produce("t", 0, batch(recs("e", 1), {pid, 1, 1})).base, 6);
  // A second connection repeating a batch while the first may still be writing it.
  std::vector<std::jthread> th;
  std::atomic<int> ok{0};
  for (int k = 0; k < 4; ++k) th.emplace_back([&] {
    Kc x(srv.port());
    for (int i = 0; i < 200; ++i)
      for (;;) {
        auto r = x.produce("t", 0, batch(recs("r", 1), {77, 0, i}));
        if (r.code == 0 || r.code == ec::duplicate_sequence) break;
        if (r.code != ec::request_timed_out && r.code != ec::out_of_order_sequence) return;
        std::this_thread::yield();
      }
    ++ok;
  });
  th.clear();
  CHECK_EQ(ok.load(), 4);
  CHECK_EQ(srv.broker->stream("t")->end_offset(0), 207u);
}

TEST("kafka/transactions: invisible before the commit, abort, fencing, offsets, restart") {
  rtest::TempDir dir;
  Producer p;
  {
    KServer srv({}, [&](Config& c) { c.data_dir = dir.str(); });
    Kc c(srv.port());
    CHECK_EQ(c.create("in", 1), 0);
    CHECK_EQ(c.create("a", 1), 0);
    CHECK_EQ(c.create("b", 1), 0);
    CHECK_EQ(c.produce("in", 0, batch(recs("i", 10))).code, 0);
    std::tie(p.pid, p.epoch) = c.init("tx");
    p.txn = true;
    auto with = [&](int seq) { auto q = p; q.seq = seq; return q; };
    CHECK_EQ(c.produce("a", 0, batch(recs("early", 1), with(0)), "tx").code, ec::invalid_txn_state);
    CHECK_EQ(c.add_partition("tx", p, "a", 0), 0);
    CHECK_EQ(c.add_partition("tx", p, "b", 0), 0);
    CHECK_EQ(c.produce("a", 0, batch(recs("x", 2), with(0)), "tx").code, 0);
    CHECK_EQ(c.produce("a", 0, batch(recs("x", 2), with(0)), "tx").code, 0);  // repeated request
    CHECK_EQ(c.produce("b", 0, batch(recs("y", 1), with(0)), "tx").code, 0);
    CHECK_EQ(c.txn_offset("tx", p, "g", "in", 7), 0);
    CHECK_EQ(c.fetch("a", 0, 0).end, 0);
    CHECK_EQ(c.fetch_offset("g", "in").first, ec::unstable_offset_commit);  // the transaction may still change it
    CHECK_EQ(c.fetch_offset("other", "in").first, 0);
    CHECK_EQ(c.end("tx", p, true), 0);
    CHECK_EQ(c.end("tx", p, true), 0);  // repeated request
    CHECK_EQ(c.fetch("a", 0, 0).values(), "x0,x1");
    CHECK_EQ(c.fetch("b", 0, 0).values(), "y0");
    CHECK_EQ(c.committed("g", "in"), 7);
    CHECK(c.fetch_offset7("g", "in") == (std::pair<std::int16_t, std::int64_t>{0, 7}));
    CHECK(c.fetch_offset7("g", "in", true) == (std::pair<std::int16_t, std::int64_t>{0, 7}));

    CHECK_EQ(c.add_partition("tx", p, "a", 0), 0);
    CHECK_EQ(c.produce("a", 0, batch(recs("gone", 3), with(2)), "tx").code, 0);
    CHECK_EQ(c.txn_offset("tx", p, "g", "in", 9), 0);
    CHECK_EQ(c.end("tx", p, false), 0);
    CHECK_EQ(c.fetch("a", 0, 0).end, 2);
    CHECK_EQ(c.committed("g", "in"), 7);

    CHECK_EQ(c.add_partition("tx", p, "a", 0), 0);
    CHECK_EQ(c.produce("a", 0, batch(recs("fenced", 1), with(5)), "tx").code, 0);
    auto old = p;
    std::tie(p.pid, p.epoch) = Kc(srv.port()).init("tx");  // a new instance takes over
    CHECK_EQ(p.pid, old.pid);
    CHECK(p.epoch > old.epoch);
    CHECK_EQ(c.end("tx", old, true), ec::invalid_producer_epoch);
    CHECK_EQ(c.fetch("a", 0, 0).end, 2);
    CHECK_EQ(c.add_partition("tx", p, "a", 0), 0);
    CHECK_EQ(c.produce("a", 0, batch(recs("open", 1), with(0)), "tx").code, 0);
  }
  KServer srv({}, [&](Config& c) { c.data_dir = dir.str(); });
  Kc c(srv.port());
  CHECK_EQ(c.fetch("a", 0, 0).values(), "x0,x1");  // the open transaction is gone
  CHECK_EQ(c.committed("g", "in"), 7);
  CHECK(c.end("tx", p, true) != 0);
  auto [pid, epoch] = c.init("tx");
  CHECK_EQ(pid, p.pid);
  CHECK(epoch > p.epoch);  // fencing holds across the restart
}

TEST("kafka/transactions: the size limit and the timeout abort") {
  KServer srv({0, "", 0, 4096});
  Kc c(srv.port());
  CHECK_EQ(c.create("a", 1), 0);
  auto [pid, epoch] = c.init("tx");
  Producer p{pid, epoch, 0, true};
  CHECK_EQ(c.add_partition("tx", p, "a", 0), 0);
  CHECK_EQ(c.produce("a", 0, batch({{"", std::string(5000, 'x')}}, p), "tx").code, ec::policy_violation);
  Transactions t(*srv.broker, srv.dir.path / "other.log", {});
  auto ids = t.init("quick", 1);
  CHECK_EQ(ids.error, 0);
  CHECK_EQ(t.touch("quick", ids.pid, ids.epoch), 0);
  std::this_thread::sleep_for(5ms);
  t.tick();
  CHECK_EQ(t.open_count(), 0u);
  CHECK_EQ(t.end("quick", ids.pid, ids.epoch, true, nullptr), ec::invalid_producer_epoch);
}

TEST("kafka/offsets are shared with RStratix's own groups") {
  KServer srv;
  Kc c(srv.port());
  CHECK_EQ(c.create("s", 1), 0);
  CHECK_EQ(c.produce("s", 0, batch(recs("a", 4))).code, 0);
  CHECK_EQ(c.committed("g", "s"), -1);
  CHECK_EQ(c.commit("g", -1, "", "s", 3), 0);
  CHECK_EQ(srv.broker->groups().committed("g", "s", 0).value_or(99), 3u);
  REQUIRE_OK(srv.broker->groups().commit("g", "s", 0, 4));
  CHECK_EQ(c.committed("g", "s"), 4);
  CHECK_EQ(c.commit("g", 5, "ghost", "s", 1), ec::unknown_member);
}

TEST("kafka/a copy of another cluster's stream takes no records until it is promoted") {
  KServer srv;
  Kc c(srv.port());
  StreamConfig sc;
  sc.name = "copy";
  sc.mirror = "dr";
  REQUIRE_OK(srv.broker->create_stream(sc));
  Message m;
  m.payload = "copied";
  REQUIRE_OK(srv.broker->stream("copy")->mirror_append("dr", 0, 0, 0, 1, {m}));
  CHECK_EQ(c.produce("copy", 0, batch(recs("a", 1))).code, ec::policy_violation);
  Producer p;
  std::tie(p.pid, p.epoch) = c.init("tx");
  p.txn = true;
  p.seq = 0;
  CHECK_EQ(c.add_partition("tx", p, "copy", 0), 0);
  CHECK_EQ(c.produce("copy", 0, batch(recs("x", 2), p), "tx").code, ec::policy_violation);
  CHECK_EQ(c.fetch("copy", 0, 0).values(), "copied");
  CHECK_EQ(REQUIRE_OK(srv.broker->promote_stream("copy")), 1u);
  CHECK_EQ(c.produce("copy", 0, batch(recs("a", 1))).base, 1);
  CHECK(!srv.broker->stream("copy")->mirror_append("dr", 0, 0, 2, 3, {}));
}

TEST("kafka/consumers read compressed segments, from any offset and by time") {
  KServer srv({}, [](Config& c) {
    c.segment_bytes = 100'000;
    c.storage_compression = "lz4";
  });
  Kc c(srv.port());
  CHECK_EQ(c.create("t", 1), 0);
  auto value = [](int i) { return std::format(R"({{"event":"order.created","number":{},"customer":"customer-{}","status":"pending"}})", i, i * 7919 % 1000); };
  for (int i = 0; i < 6000; i += 100) {
    std::vector<Rec> rs;
    for (int k = i; k < i + 100; ++k) rs.push_back({"k" + std::to_string(k), value(k)});
    CHECK_EQ(c.produce("t", 0, batch(rs)).base, i);
  }
  auto s = srv.broker->stream("t");
  for (int i = 0; i < 100 && !s->info().contains("compressed_bytes"); ++i) {
    std::this_thread::sleep_for(20ms);
    srv.broker->rewrite_segments({});
  }
  srv.broker->rewrite_segments({});
  auto info = s->info();
  CHECK(info.at("compressed_bytes").to_number<int>() * 10 < info.at("compressed_from_bytes").to_number<int>() * 4);
  for (int start : {0, 1, 777, 2999, 5990})
    for (int at = start; at < 6000;) {
      auto g = c.fetch("t", 0, at, 0, 50'000);
      CHECK(g.code == 0 && !g.ms.empty());
      if (static_cast<int>(g.ms.back().offset) < at) throw rtest::Failure(std::format("asked for {}, got {} to {}", at, g.ms.front().offset, g.ms.back().offset));
      for (auto& m : g.ms) {
        if (static_cast<int>(m.offset) < at) continue;  // the batch may begin before
        CHECK_EQ(static_cast<int>(m.offset), at);
        CHECK_EQ(m.payload, value(at));
        ++at;
      }
      if (start) break;
    }
}

TEST("kafka/authentication: SASL/PLAIN, permissions, refused logins") {
  rtest::TempDir d;
  auto file = d.path / "users.json";
  auto hash = auth::hash_secret("pw", 1000);
  std::ofstream(file) << boost::json::serialize(boost::json::object{
      {"users", {{{"name", "ann"}, {"password", hash}, {"roles", {"app"}}}}},
      {"roles", {{"app", {{"publish", {"app.>"}}, {"consume", {"app.*"}}, {"manage", {"app.*"}}}}}}});
  KServer srv({}, [&](Config& c) { c.auth_file = file.string(); });
  Out md;
  md.count(0);
  CHECK(Kc(srv.port()).closed_after(Api::metadata, 1, md));
  {
    Kc c(srv.port());
    CHECK_EQ(c.sasl(std::string("\0ann\0wrong", 10)), ec::sasl_authentication_failed);
    CHECK(c.closed_after(Api::metadata, 1, md));
  }
  Kc c(srv.port());
  CHECK_EQ(c.sasl(std::string("\0ann\0pw", 7)), 0);
  CHECK_EQ(c.create("other", 1), ec::topic_authorization_failed);
  CHECK_EQ(c.create("app.a", 1), 0);
  StreamConfig sc;
  sc.name = "other";
  REQUIRE_OK(srv.broker->create_stream(sc));
  CHECK_EQ(c.produce("app.a", 0, batch(recs("a", 1))).code, 0);
  CHECK_EQ(c.produce("other", 0, batch(recs("a", 1))).code, ec::topic_authorization_failed);
  CHECK_EQ(c.fetch("app.a", 0, 0).values(), "a0");
  CHECK_EQ(c.fetch("other", 0, 0).code, ec::topic_authorization_failed);
  CHECK_EQ(c.commit("app.g", -1, "", "app.a", 1), 0);
  CHECK_EQ(c.commit("g", -1, "", "app.a", 1), ec::group_authorization_failed);
}

TEST("kafka/cluster: producers, groups and offsets survive the loss of a leader") {
  trio::Trio t;
  auto conn = [&](int i) { return std::make_unique<Kc>(static_cast<std::uint16_t>(t.ports[6 + i])); };
  t.leader("__kafka_offsets");
  // Topics are created by the metadata leader; the others say so.
  CHECK(rtest::eventually([&] {
    for (int i = 0; i < 3; ++i)
      if (auto e = conn(i)->create("t", 2, 3); e == 0 || e == ec::topic_already_exists) return true;
    return false;
  }, 20s));
  CHECK_EQ(conn(0)->create("one", 1, 1), ec::invalid_replication_factor);

  // The answer came when the topic could be written: nothing to wait for.
  CHECK(std::ranges::any_of(std::array{0, 1, 2}, [&](int i) {
    auto s = t.stream(i, "t");
    auto r = s ? s->replicator() : nullptr;
    return r && r->leading();
  }));
  int l = t.leader("t");
  auto c = conn(l);
  CHECK_EQ(c->produce("t", 0, batch(recs("a", 3), {5, 0, 0})).base, 0);
  CHECK_EQ(c->produce("t", 0, batch(recs("b", 2), {5, 0, 3})).base, 3);
  int other = (l + 1) % 3;
  CHECK_EQ(conn(other)->produce("t", 0, batch(recs("x", 1))).code, ec::not_leader);
  CHECK_EQ(conn(other)->fetch("t", 0, 0).code, ec::not_leader);
  // Commit through whichever node coordinates.
  auto on_coordinator = [&](auto fn) {
    CHECK(rtest::eventually([&] {
      for (int i = 0; i < 3; ++i)
        if (t.rt[i] && fn(*conn(i))) return true;
      return false;
    }, 20s));
  };
  on_coordinator([&](Kc& k) { return k.commit("g", -1, "", "t", 4) == 0; });
  c.reset();
  t.stop(l);
  int n = t.leader("t");
  CHECK(n != l);
  c = conn(n);
  auto again = c->produce("t", 0, batch(recs("b", 2), {5, 0, 3}));  // recognised by the new leader
  CHECK_EQ(again.code, 0);
  CHECK_EQ(again.base, 3);
  CHECK_EQ(c->produce("t", 0, batch(recs("c", 1), {5, 0, 5})).base, 5);
  CHECK_EQ(c->fetch("t", 0, 0).values(), "a0,a1,a2,b0,b1,c0");
  on_coordinator([&](Kc& k) { return k.committed("g", "t") == 4; });
  t.start(l);
  CHECK(t.converged("t"));
  CHECK(t.converged("__kafka_offsets"));
}

TEST("kafka/cluster: a topic with fewer copies than nodes; brokers without one send clients on") {
  trio::Trio t(10'000, [](Config& c, int) { c.kafka_topic_replicas = 2; });
  t.start(3);
  REQUIRE_OK(t.client()->admin({{"op", "replicas.add"}, {"id", 4}, {"raft", t.raft_addr(3)}, {"client", t.client_addr(3)}}));
  CHECK(rtest::eventually([&] {
    for (int i = 0; i < 4; ++i) {
      auto l = REQUIRE_OK(t.direct(i)->admin({{"op", "replicas.list"}})).as_object();
      if (!l["finished"].as_bool() || l["replicas"].as_array().size() != 4) return false;
    }
    return true;
  }, 40s));
  auto conn = [&](int i) { return std::make_unique<Kc>(static_cast<std::uint16_t>(t.port(i, 2))); };
  auto create = [&](const std::string& name, int rf) {
    std::int16_t e = -1;
    rtest::eventually([&] {
      for (int i = 0; i < 4; ++i)
        if (e = conn(i)->create(name, 2, rf); e != ec::not_controller) return true;
      return false;
    }, 20s);
    return e;
  };
  CHECK_EQ(create("five", 5), ec::invalid_replication_factor);
  CHECK_EQ(create("one", 1), ec::invalid_replication_factor);
  CHECK_EQ(create("three", 3), 0);
  CHECK_EQ(create("two", -1), 0);  // the setting
  struct Part {
    int leader = -1;
    std::set<int> replicas, in_sync;
  };
  auto parts = [&](int i, const std::string& name) {  // as node i tells it
    Out o;
    o.count(1), o.str(name), o.boolean(false);
    auto r = conn(i)->call(Api::metadata, 4, o);
    In in(r);
    in.i32();
    for (auto n = in.count(); n > 0; --n) in.i32(), in.str(), in.i32(), in.nstr();
    in.str(), in.i32();
    CHECK_EQ(in.count(), 1);
    CHECK_EQ(in.i16(), 0);
    in.str(), in.boolean();
    std::vector<Part> out(static_cast<std::size_t>(in.count()));
    for (auto& p : out) {
      in.i16(), in.i32();
      p.leader = in.i32();
      for (auto n = in.count(); n > 0; --n) p.replicas.insert(in.i32());
      for (auto n = in.count(); n > 0; --n) p.in_sync.insert(in.i32());
    }
    return out;
  };
  auto agree = [&](const std::string& name, std::size_t copies) {
    CHECK(rtest::eventually([&] {
      std::optional<Part> first;
      for (int i = 0; i < 4; ++i) {
        if (!t.rt[i]) continue;
        for (auto& p : parts(i, name)) {
          if (p.leader < 1 || p.replicas.size() != copies || p.in_sync != p.replicas || !p.replicas.contains(p.leader)) return false;
          if (first && (first->leader != p.leader || first->replicas != p.replicas)) return false;
          first = p;
        }
      }
      return true;
    }, 20s));
  };
  agree("three", 3), agree("two", 2);
  int without = 0, l = -1;
  auto p = parts(0, "three")[0];
  while (p.replicas.contains(without + 1)) ++without;
  l = p.leader - 1;
  CHECK_EQ(conn(l)->produce("three", 0, batch(recs("a", 3), {5, 0, 0})).base, 0);
  // A client that asks a broker without a copy is told so, and finds the leader in its metadata.
  CHECK_EQ(conn(without)->produce("three", 0, batch(recs("x", 1))).code, ec::not_leader);
  CHECK_EQ(conn(without)->fetch("three", 0, 0).code, ec::not_leader);
  CHECK_EQ(t.stream(without, "three")->end_offset(0), 0u);
  t.stop(l);
  CHECK(rtest::eventually([&] {
    auto now = parts(without, "three")[0];
    return now.leader > 0 && now.leader != l + 1;
  }, 20s));
  int n = parts(without, "three")[0].leader - 1;
  CHECK(p.replicas.contains(n + 1));
  CHECK(rtest::eventually([&] { return conn(n)->produce("three", 0, batch(recs("b", 2), {5, 0, 3})).base == 3; }, 20s));
  CHECK_EQ(conn(n)->fetch("three", 0, 0).values(), "a0,a1,a2,b0,b1");
  // Offsets of groups are on every node, whatever is set for topics.
  CHECK(rtest::eventually([&] {
    for (int i = 0; i < 4; ++i)
      if (t.rt[i] && conn(i)->commit("g", -1, "", "three", 4) == 0) return true;
    return false;
  }, 20s));
  CHECK_EQ(parts(without, "__kafka_offsets")[0].replicas.size(), 4u);
}

namespace {
// Drives transactions against whichever nodes are up, asking again as Kafka's clients do.
struct TxClient {
  trio::Trio& t;
  std::string tid;
  Producer p{};
  std::map<std::string, std::int32_t> seq;  // per topic, partition 0
  TxClient(trio::Trio& x, std::string id) : t(x), tid(std::move(id)) {}

  static bool again(std::int16_t e) {
    return e == ec::not_coordinator || e == ec::coordinator_not_available || e == ec::coordinator_loading || e == ec::concurrent_transactions ||
           e == ec::not_leader || e == ec::not_enough_replicas || e == ec::request_timed_out || e == ec::unstable_offset_commit || e == ec::unknown_topic;
  }
  // fn on the first node that does not send the client elsewhere.
  template <class F>
  std::int16_t any(F fn) {
    std::int16_t last = -1;
    rtest::eventually([&] {
      for (int i = 0; i < 3; ++i) {
        if (!t.rt[i]) continue;
        try {
          Kc c(static_cast<std::uint16_t>(t.ports[6 + i]));
          last = fn(c);
        } catch (const std::exception&) {
          continue;
        }
        if (!again(last)) return true;
      }
      return false;
    }, 30s);
    return last;
  }
  void init() {
    std::int16_t e = 0;
    // Finding the coordinator creates the stream on first use.
    any([&](Kc& c) {
      Out o;
      o.str(tid), o.i8(1);
      auto r = c.call(Api::find_coordinator, 1, o);
      In in(r);
      in.i32();
      return in.i16();
    });
    e = any([&](Kc& c) {
      std::int16_t code = 0;
      std::tie(p.pid, p.epoch) = c.init(tid, &code);
      return code;
    });
    CHECK_EQ(e, 0);
    p.txn = true;
    seq.clear();
  }
  std::int16_t send(const std::string& topic, const std::string& prefix, int n) {
    auto q = p;
    q.seq = seq[topic];
    if (auto e = any([&](Kc& c) { return c.add_partition(tid, p, topic, 0); })) return e;
    auto e = any([&](Kc& c) { return c.produce(topic, 0, batch(recs(prefix, n), q), tid).code; });
    if (!e) seq[topic] += n;
    return e;
  }
  std::int16_t offset(const std::string& group, const std::string& topic, std::int64_t at) {
    // The coordinators of the transaction and of the group may be different nodes.
    if (auto e = any([&](Kc& c) { return c.add_offsets(tid, p, group); })) return e;
    return any([&](Kc& c) { return c.txn_offset_commit(tid, p, group, topic, at); });
  }
  std::int16_t end(bool commit) {
    return any([&](Kc& c) { return c.end(tid, p, commit); });
  }
};
std::string values(trio::Trio& t, const std::string& topic) {
  TxClient x(t, "");
  std::string v;
  CHECK_EQ(x.any([&](Kc& c) {
    auto g = c.fetch(topic, 0, 0);
    v = g.values();
    return g.code;
  }), 0);
  return v;
}
void make_topics(trio::Trio& t, std::initializer_list<std::string> names) {
  TxClient x(t, "");
  t.leader("__kafka_offsets");
  for (auto& n : names)
    CHECK(rtest::eventually([&] {
      for (int i = 0; i < 3; ++i)
        if (auto e = Kc(static_cast<std::uint16_t>(t.ports[6 + i])).create(n, 1, 3); e == 0 || e == ec::topic_already_exists) return true;
      return false;
    }, 20s));
  for (auto& n : names) t.leader(n);
}
std::int64_t offset_of(trio::Trio& t, const std::string& group, const std::string& topic) {
  TxClient x(t, "");
  std::int64_t at = -1;
  x.any([&](Kc& c) {
    auto [e, x] = c.fetch_offset(group, topic);
    at = x;
    return e;
  });
  return at;
}
}  // namespace

TEST("kafka/cluster transactions: commit, abort, fencing, repeats, offsets") {
  trio::Trio t;
  make_topics(t, {"in", "a", "b"});
  TxClient x(t, "tx");
  x.init();
  CHECK_EQ(x.send("a", "x", 2), 0);
  CHECK_EQ(x.send("b", "y", 1), 0);
  {  // the same batch again
    auto q = x.p;
    q.seq = 0;
    CHECK_EQ(x.any([&](Kc& c) { return c.produce("a", 0, batch(recs("x", 2), q), "tx").code; }), 0);
    q.seq = 5;  // a gap
    CHECK_EQ(x.any([&](Kc& c) { return c.produce("a", 0, batch(recs("x", 1), q), "tx").code; }), ec::out_of_order_sequence);
  }
  CHECK_EQ(x.offset("g", "in", 7), 0);
  CHECK_EQ(values(t, "a"), "");
  // Nobody may start from offsets that the open transaction is about to replace.
  int l = t.leader("__kafka_offsets");
  {
    Kc c(static_cast<std::uint16_t>(t.ports[6 + l]));
    CHECK_EQ(c.fetch_offset("g", "in").first, ec::unstable_offset_commit);
  }
  CHECK_EQ(offset_of(t, "other", "in"), -1);
  CHECK_EQ(x.end(true), 0);
  CHECK_EQ(x.end(true), 0);  // a repeat
  CHECK_EQ(values(t, "a"), "x0,x1");
  CHECK_EQ(values(t, "b"), "y0");
  CHECK_EQ(offset_of(t, "g", "in"), 7);

  CHECK_EQ(x.send("a", "gone", 3), 0);
  CHECK_EQ(x.offset("g", "in", 9), 0);
  CHECK_EQ(x.end(false), 0);
  CHECK_EQ(x.send("a", "z", 1), 0);  // the sequence numbers go on
  CHECK_EQ(x.end(true), 0);
  CHECK_EQ(values(t, "a"), "x0,x1,z0");
  CHECK_EQ(offset_of(t, "g", "in"), 7);

  CHECK_EQ(x.send("a", "fenced", 1), 0);
  TxClient y(t, "tx");
  y.init();  // a new instance takes over
  CHECK_EQ(y.p.pid, x.p.pid);
  CHECK(y.p.epoch > x.p.epoch);
  CHECK_EQ(x.end(true), ec::invalid_producer_epoch);
  CHECK_EQ(x.send("a", "late", 1), ec::invalid_producer_epoch);
  CHECK_EQ(values(t, "a"), "x0,x1,z0");
  CHECK(Kc(static_cast<std::uint16_t>(t.ports[6])).fetch("__kafka_transactions", 0, 0).code != 0);
  // A stream that cannot recognise repeats is refused before anything is written.
  REQUIRE_OK(t.client()->admin({{"op", "stream.create"}, {"config", {{"name", "plain"}, {"replicas", 3}}}}));
  t.leader("plain");
  CHECK_EQ(y.send("plain", "n", 1), ec::invalid_txn_state);
}

TEST("kafka/cluster transactions: any node may stop between any two steps") {
  trio::Trio t;
  make_topics(t, {"in", "a", "b"});
  TxClient x(t, "tx");
  x.init();
  std::string want_a, want_b;
  std::int64_t at = 0;
  auto bounce = [&](const std::string& stream) {
    int l = t.leader(stream);
    t.stop(l);
    return l;
  };
  // The coordinator, then the leader of a topic, then the group coordinator; at each step.
  for (std::string victim : {"__kafka_transactions", "a", "__kafka_offsets"})
    for (int when = 0; when < 4; ++when) {
      int down = -1;
      auto step = [&](int i) {
        if (when == i) down = bounce(victim);
      };
      auto tag = std::format("{}{}", victim.back(), when);
      step(0);
      CHECK_EQ(x.send("a", tag, 2), 0);
      step(1);
      CHECK_EQ(x.send("b", tag, 1), 0);
      CHECK_EQ(x.offset("g", "in", ++at), 0);
      step(2);
      CHECK_EQ(x.end(true), 0);
      step(3);
      want_a += std::format("{}{}0,{}1", want_a.empty() ? "" : ",", tag, tag);
      want_b += std::format("{}{}0", want_b.empty() ? "" : ",", tag);
      CHECK_EQ(offset_of(t, "g", "in"), at);
      CHECK_EQ(values(t, "a"), want_a);
      CHECK_EQ(values(t, "b"), want_b);
      if (down >= 0) t.start(down);
    }
  CHECK(t.converged("a"));
  CHECK(t.converged("b"));
  CHECK(t.converged("__kafka_transactions"));
}

TEST("kafka/cluster transactions: a decided commit is applied by the next coordinator") {
  trio::Trio t;
  make_topics(t, {"a"});
  TxClient x(t, "tx");
  x.init();
  CHECK_EQ(x.send("a", "v", 3), 0);
  int l = t.leader("__kafka_transactions");
  // The decision alone, as a coordinator leaves it that dies right after writing it.
  Message m;
  m.key = "tx";
  Writer w(m.payload);
  w.u8(4);
  w.svarint(x.p.pid);
  w.svarint(x.p.epoch);
  std::promise<bool> done;
  t.rt[l]->replication()->publish_stream("__kafka_transactions", {m}, 0u, [&](auto r) { done.set_value(r.has_value()); });
  CHECK(done.get_future().get());
  t.stop(l);
  CHECK(rtest::eventually([&] { return values(t, "a") == "v0,v1,v2"; }, 20s));
  CHECK_EQ(x.send("a", "w", 1), 0);
  CHECK_EQ(x.end(true), 0);
  CHECK_EQ(values(t, "a"), "v0,v1,v2,w0");
}

TEST("kafka/cluster transactions: checkpoints cut the stream and keep the state; timeouts abort") {
  trio::Trio t;
  make_topics(t, {"a"});
  t.client();
  TxClient x(t, "tx");
  x.init();
  CHECK_EQ(x.send("a", "v", 1), 0);
  CHECK_EQ(x.end(true), 0);
  int l = t.leader("__kafka_transactions");
  auto& b = t.rt[l]->broker();
  boost::asio::io_context io;
  auto* R = t.rt[l]->replication();
  auto c = std::make_shared<ClusterTransactions>(
      io, b,
      ClusterTransactions::Hooks{[R] { return R; }, [] {}, "__kafka_offsets", [](const Broker::TxnOffset&) { return Message{}; }},
      ClusterTransactions::Options{{}, /*checkpoint_bytes=*/1, 1'000'000'000});
  auto run = [&](auto aw) {
    auto f = boost::asio::co_spawn(io, std::move(aw), boost::asio::use_future);
    io.restart();
    io.run();
    return f.get();
  };
  auto s = b.stream("__kafka_transactions");
  auto before = s->end_offset(0);
  run(c->tick());  // writes a checkpoint
  CHECK_EQ(s->end_offset(0), before + 1);
  run(c->tick());  // cuts the stream at the previous one
  CHECK(rtest::eventually([&] { return s->start_offset(0) >= before; }));
  // Another node that takes over knows the producer, its epoch and its sequence numbers.
  t.stop(l);
  auto q = x.p;
  q.seq = 0;
  CHECK_EQ(x.any([&](Kc& k) { return k.produce("a", 0, batch(recs("v", 1), q), "tx").code; }), 0);  // a late repeat
  CHECK_EQ(x.send("a", "w", 1), 0);
  CHECK_EQ(x.end(true), 0);
  CHECK_EQ(values(t, "a"), "v0,w0");
  // A transaction nobody ends.
  TxClient y(t, "slow");
  y.init();
  auto o = y.p;
  CHECK_EQ(y.any([&](Kc& k) {
    Out r;
    r.nstr("slow"), r.i32(300);
    auto a = k.call(Api::init_producer_id, 1, r);
    In in(a);
    in.i32();
    auto e = in.i16();
    y.p.pid = in.i64();
    y.p.epoch = in.i16();
    return e;
  }), 0);
  CHECK(y.p.epoch > o.epoch);
  CHECK_EQ(y.send("a", "never", 1), 0);
  CHECK(rtest::eventually([&] { return y.any([&](Kc& k) { return k.add_partition("slow", y.p, "a", 0); }) == ec::invalid_producer_epoch; }, 10s));
  CHECK_EQ(y.end(true), ec::invalid_producer_epoch);
  CHECK_EQ(values(t, "a"), "v0,w0");
}

TEST("auth/SCRAM: the exchange of RFC 7677, wrong passwords, unknown users, tampering") {
  // The RFC's own example fixes the server's nonce, so its verifier is checked with the
  // client half computed here for our nonce.
  auto client_final = [](const std::string& pw, const std::string& bare, const std::string& server, bool s512) {
    auto field = [&](char k) {
      auto a = server.find(std::string(1, k) + "=") + 2;
      return server.substr(a, server.find(',', a) - a);
    };
    auto dec = [](std::string s) {
      std::string o(s.size(), 0);
      auto n = EVP_DecodeBlock(reinterpret_cast<unsigned char*>(o.data()), reinterpret_cast<const unsigned char*>(s.data()), static_cast<int>(s.size()));
      o.resize(static_cast<std::size_t>(n) - (s.ends_with("==") ? 2 : s.ends_with("=") ? 1 : 0));
      return o;
    };
    auto* h = s512 ? EVP_sha512() : EVP_sha256();
    auto size = static_cast<std::size_t>(EVP_MD_get_size(h));
    auto salt = dec(field('s'));
    std::string salted(size, 0), key(size, 0), stored(size, 0), sig(size, 0);
    auto u = [](std::string& s) { return reinterpret_cast<unsigned char*>(s.data()); };
    PKCS5_PBKDF2_HMAC(pw.data(), static_cast<int>(pw.size()), u(salt), static_cast<int>(salt.size()), std::stoi(field('i')), h, static_cast<int>(size), u(salted));
    unsigned n;
    HMAC(h, salted.data(), static_cast<int>(size), reinterpret_cast<const unsigned char*>("Client Key"), 10, u(key), &n);
    EVP_Digest(key.data(), size, u(stored), &n, h, nullptr);
    auto head = "c=biws,r=" + field('r');
    auto msg = bare + "," + server + "," + head;
    HMAC(h, stored.data(), static_cast<int>(size), reinterpret_cast<const unsigned char*>(msg.data()), msg.size(), u(sig), &n);
    for (std::size_t i = 0; i < size; ++i) key[i] = static_cast<char>(key[i] ^ sig[i]);
    std::string b(200, 0);
    b.resize(static_cast<std::size_t>(EVP_EncodeBlock(u(b), u(key), static_cast<int>(size))));
    return head + ",p=" + b;
  };
  // RFC 7677 section 3: user "user", password "pencil", its salt and 4096 rounds.
  const std::string rfc = "SCRAM-SHA-256$4096:W22ZaJ0SNY7soEsUEjb6gQ==$WG5d8oPm3OtcPnkdi4Uo7BkeZkBFzpcXkuLmtbsT4qY=:wfPLwcE6nTWhTAmQ7tl2KeoiWGPlZqQxSrmfPwDl2dU=";
  std::string bare = "n=user,r=rOprNGfwEbeRWgbNEkqO", reply;
  auth::ScramServer s(false);
  CHECK(s.first("n,," + bare));
  auto c = s.challenge(rfc);
  auto fin = client_final("pencil", bare, c, false);
  CHECK(s.finish(fin, reply));
  CHECK(reply.starts_with("v="));
  for (std::size_t i = 0; i < fin.size(); ++i) {
    auto bad = fin;
    bad[i] = bad[i] == 'A' ? 'B' : 'A';
    if (bad != fin) CHECK(!s.finish(bad, reply));
  }
  CHECK(!s.finish(client_final("pencils", bare, c, false), reply));
  for (bool s512 : {false, true}) {
    auto v = auth::make_scram_verifier("correct horse", s512, 4096);
    auth::ScramServer x(s512);
    CHECK(x.first("y,," + std::string("n=a=2Cb=3D,r=abc")));
    CHECK_EQ(x.user(), "a,b=");
    auth::ScramServer y(s512);
    CHECK(y.first("n,,n=ann,r=abc"));
    CHECK(y.finish(client_final("correct horse", "n=ann,r=abc", y.challenge(v), s512), reply));
    auth::ScramServer z(s512), z2(s512);
    CHECK(z.first("n,,n=ghost,r=abc") && z2.first("n,,n=ghost,r=abc"));
    auto a = z.challenge(""), b = z2.challenge("");
    CHECK_EQ(a.substr(a.find(",s=")), b.substr(b.find(",s=")));  // a stable salt, as a real user has
    CHECK(!z.finish(client_final("x", "n=ghost,r=abc", a, s512), reply));
  }
  for (auto* bad : {"", "n", "n,,", "p=tls-unique,,n=a,r=b", "n,,n=a", "n,,n=a=zz,r=b", "n,,r=b,n=a", "n,,n=,r=b"}) CHECK(!auth::ScramServer(false).first(bad));
}
