#include "mixedload.hpp"

#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <condition_variable>
#include <cstring>
#include <format>
#include <functional>
#include <iostream>
#include <map>
#include <mutex>
#include <random>
#include <thread>

#include "rstratix/client/cluster_client.hpp"
#include "rstratix/common/crc32c.hpp"
#include "rstratix/kafka/protocol.hpp"

namespace rstratix::tools {
namespace json = boost::json;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using u64 = std::uint64_t;

namespace {
constexpr int kPartitions = 6;

// Blocking socket on which nothing waits longer than its limit: a killed host answers nothing.
class Sock {
 public:
  Sock(const std::string& host, int port, int limit_ms = 15'000) : limit_(limit_ms) {
    addrinfo hints{}, *res = nullptr;
    hints.ai_family = AF_UNSPEC, hints.ai_socktype = SOCK_STREAM;
    if (::getaddrinfo(host.c_str(), std::to_string(port).c_str(), &hints, &res) != 0 || !res) throw std::runtime_error("cannot resolve " + host);
    fd_ = ::socket(res->ai_family, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    int rc = fd_ < 0 ? -1 : ::connect(fd_, res->ai_addr, res->ai_addrlen);
    if (rc != 0 && fd_ >= 0 && errno == EINPROGRESS) {
      pollfd p{fd_, POLLOUT, 0};
      int e = 0;
      socklen_t n = sizeof e;
      if (::poll(&p, 1, 3000) == 1 && ::getsockopt(fd_, SOL_SOCKET, SO_ERROR, &e, &n) == 0 && e == 0) rc = 0;
    }
    ::freeaddrinfo(res);
    if (rc != 0) {
      if (fd_ >= 0) ::close(fd_);
      throw std::runtime_error("cannot connect");
    }
    int one = 1;
    ::setsockopt(fd_, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
  }
  Sock(const Sock&) = delete;
  Sock& operator=(const Sock&) = delete;
  ~Sock() { ::close(fd_); }
  void write(std::string_view s) {
    while (!s.empty()) {
      auto n = ::send(fd_, s.data(), s.size(), MSG_NOSIGNAL);
      if (n > 0) s.remove_prefix(static_cast<std::size_t>(n));
      else if (n < 0 && errno == EINTR) continue;
      else if (n < 0 && errno == EAGAIN) wait(POLLOUT);
      else throw std::runtime_error("connection lost");
    }
  }
  std::string read(std::size_t want) {
    while (in_.size() - at_ < want) fill();
    auto r = in_.substr(at_, want);
    at_ += want;
    return r;
  }
  std::string line() {
    for (;;) {
      if (auto e = in_.find("\r\n", at_); e != std::string::npos) {
        auto r = in_.substr(at_, e - at_);
        at_ = e + 2;
        return r;
      }
      fill();
    }
  }

 private:
  void wait(short what) {
    pollfd p{fd_, what, 0};
    if (::poll(&p, 1, limit_) != 1) throw std::runtime_error("no answer in time");
  }
  void fill() {
    if (at_) in_.erase(0, at_), at_ = 0;
    wait(POLLIN);
    char b[64 * 1024];
    auto n = ::recv(fd_, b, sizeof b, 0);
    if (n > 0) in_.append(b, static_cast<std::size_t>(n));
    else if (n == 0 || (errno != EINTR && errno != EAGAIN)) throw std::runtime_error("connection lost");
  }
  int fd_ = -1, limit_;
  std::string in_;
  std::size_t at_ = 0;
};

// "<number>:<filler that depends on series and number>": a wrong byte is noticed.
std::string payload(int series, u64 v, std::size_t size = 300) {
  auto s = std::to_string(v) + ":";
  u64 x = v * 0x9E3779B97F4A7C15ull + static_cast<u64>(series) * 0xD1B54A32D192ED03ull;
  while (s.size() < size) s.push_back(static_cast<char>('a' + (x >> 58) % 26)), x = x * 6364136223846793005ull + 1442695040888963407ull;
  return s;
}
u64 number(const std::string& s) { return std::strtoull(s.c_str(), nullptr, 10); }

// ---------------------------------------------------------------- the Kafka protocol
struct Producer {
  std::int64_t pid = -1;
  std::int16_t epoch = -1;
  std::int32_t seq = -1;
  bool txn = false;
};
std::string batch(const std::vector<std::string>& values, Producer p) {
  kafka::Out body;
  std::int32_t i = 0;
  for (auto& v : values) {
    kafka::Out x;
    x.i8(0), x.svarint(0), x.svarint(i++), x.svarint(-1);
    x.svarint(static_cast<std::int64_t>(v.size())), x.b += v;
    x.svarint(0);
    body.svarint(static_cast<std::int64_t>(x.b.size())), body.b += x.b;
  }
  auto now = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
  kafka::Out o;
  o.i64(0), o.i32(0), o.i32(-1), o.i8(2), o.i32(0);
  o.i16(p.txn ? 0x10 : 0), o.i32(i - 1), o.i64(now), o.i64(now);
  o.i64(p.pid), o.i16(p.epoch), o.i32(p.seq);
  o.count(values.size());
  o.b += body.b;
  o.patch32(8, static_cast<std::uint32_t>(o.b.size() - 12));
  o.patch32(17, crc32c(std::string_view(o.b).substr(21)));
  return o.b;
}

// The uncompressed batches of a Fetch answer (the decoder of the server is for producers'
// batches, whose offsets do not count). False = damaged.
bool consume(std::string_view data, std::int64_t from, std::vector<Message>& out) try {
  kafka::In in(data);
  while (in.remaining() >= 17) {
    auto base = in.i64();
    auto len = in.i32();
    if (len < 49 || static_cast<std::size_t>(len) > in.remaining()) return static_cast<std::size_t>(std::max(len, 0)) > in.remaining();  // cut at the end: allowed
    auto body = in.raw(static_cast<std::size_t>(len));
    kafka::In h(body);
    h.i32(), h.i8();
    if (static_cast<std::uint32_t>(h.i32()) != crc32c(body.substr(9))) return false;
    if (h.i16() & 0x27) return false;  // compressed or a control batch: this server sends neither
    h.i32(), h.i64(), h.i64(), h.i64(), h.i16(), h.i32();
    for (auto n = h.i32(); n > 0; --n) {
      auto size = h.svarint();
      kafka::In r(h.raw(static_cast<std::size_t>(size)));
      r.i8(), r.svarint();
      auto at = base + r.svarint();
      if (auto k = r.svarint(); k > 0) r.raw(static_cast<std::size_t>(k));
      auto v = r.svarint();
      Message m;
      m.offset = static_cast<u64>(at);
      if (v > 0) m.payload = r.raw(static_cast<std::size_t>(v));
      if (at >= from) out.push_back(std::move(m));
    }
  }
  return true;
} catch (const DecodeError&) {
  return false;
}

namespace kec = kafka::ec;
bool again(std::int16_t e) {
  return e == kec::not_controller || e == kec::not_coordinator || e == kec::coordinator_not_available || e == kec::coordinator_loading || e == kec::concurrent_transactions || e == kec::not_leader ||
         e == kec::leader_not_available || e == kec::not_enough_replicas || e == kec::request_timed_out || e == kec::unstable_offset_commit || e == kec::unknown_topic;
}

// Asks one node after the other until one does not send the client elsewhere, as Kafka's
// clients do after they have looked up the leader.
class Kafka {
 public:
  Kafka(const MixOptions& o, const std::atomic<bool>& stop) : o_(o), stop_(stop), conn_(o.nodes.size()) {}
  std::string call(std::size_t node, kafka::Api api, int v, const kafka::Out& body, bool flex = false) {
    auto& c = conn_[node];
    try {
      if (!c) {
        c = std::make_unique<Sock>(o_.nodes[node].host, o_.nodes[node].kafka_port);
        if (!o_.token.empty()) login(node);
      }
      kafka::Out o;
      o.i32(0), o.i16(static_cast<int>(api)), o.i16(v), o.i32(++corr_), o.str("soak");
      if (flex) o.i8(0);
      o.b += body.b;
      o.patch32(0, static_cast<std::uint32_t>(o.b.size() - 4));
      c->write(o.b);
      auto h = c->read(8);
      kafka::In in(h);
      auto n = in.i32();
      if (in.i32() != corr_ || n < 4) throw std::runtime_error("answer to another request");
      return c->read(static_cast<std::size_t>(n - 4));
    } catch (...) {
      c.reset();
      throw;
    }
  }
  // fn(node) -> error code. -1: no node could answer within `limit`.
  template <class F>
  std::int16_t any(F fn, std::chrono::milliseconds limit = 60s) {
    std::int16_t last = -1;
    for (auto end = Clock::now() + limit; Clock::now() < end; std::this_thread::sleep_for(50ms)) {
      for (std::size_t k = 0; k < conn_.size(); ++k) {
        auto n = (at_ + k) % conn_.size();
        try {
          last = fn(n);
        } catch (const std::exception&) {
          continue;
        }
        if (again(last)) continue;
        at_ = n;
        return last;
      }
      if (stop_) break;
    }
    return last;
  }
  std::int16_t create(const std::string& topic, u64 retention) {
    return any([&](std::size_t n) {
      kafka::Out o;
      o.count(1), o.str(topic), o.i32(1), o.i16(static_cast<std::int64_t>(o_.nodes.size())), o.count(0), o.count(1), o.str("retention.bytes"), o.str(std::to_string(retention));
      o.i32(10'000), o.boolean(false);
      auto r = call(n, kafka::Api::create_topics, 4, o);
      kafka::In in(r);
      in.i32(), in.count(), in.str();
      auto e = in.i16();
      return e == kec::topic_already_exists ? kec::none : e;
    });
  }
  std::int16_t init(const std::string& tid, Producer& p) {
    if (!tid.empty())
      any([&](std::size_t n) {
        kafka::Out o;
        o.str(tid), o.i8(1);
        auto r = call(n, kafka::Api::find_coordinator, 1, o);
        kafka::In in(r);
        in.i32();
        return in.i16();
      });
    return any([&](std::size_t n) {
      kafka::Out o;
      o.nstr(tid.empty() ? std::nullopt : std::optional(tid)), o.i32(60'000);
      auto r = call(n, kafka::Api::init_producer_id, 1, o);
      kafka::In in(r);
      in.i32();
      auto e = in.i16();
      if (!e) p.pid = in.i64(), p.epoch = in.i16(), p.seq = 0, p.txn = !tid.empty();
      return e;
    });
  }
  std::int16_t produce(const std::string& topic, const std::vector<std::string>& values, Producer& p, const std::string& tid = {}) {
    if (p.txn)
      if (auto e = any([&](std::size_t n) {
            kafka::Out o;
            o.str(tid), o.i64(p.pid), o.i16(p.epoch), o.count(1), o.str(topic), o.count(1), o.i32(0);
            auto r = call(n, kafka::Api::add_partitions_to_txn, 1, o);
            kafka::In in(r);
            in.i32(), in.count(), in.str(), in.count(), in.i32();
            return in.i16();
          }))
        return e;
    auto records = batch(values, p);
    auto e = any([&](std::size_t n) {
      kafka::Out o;
      o.nstr(p.txn ? std::optional(tid) : std::nullopt), o.i16(-1), o.i32(10'000), o.count(1), o.str(topic), o.count(1), o.i32(0), o.bytes(records);
      auto r = call(n, kafka::Api::produce, 7, o);
      kafka::In in(r);
      in.count(), in.str(), in.count(), in.i32();
      return in.i16();
    });
    if (e == kec::duplicate_sequence) e = kec::none;  // the first one arrived
    if (!e) p.seq += static_cast<std::int32_t>(values.size());
    return e;
  }
  std::int16_t offsets(const std::string& tid, const Producer& p, const std::string& group, const std::string& topic, std::int64_t at) {
    if (auto e = any([&](std::size_t n) {
          kafka::Out o;
          o.str(tid), o.i64(p.pid), o.i16(p.epoch), o.str(group);
          auto r = call(n, kafka::Api::add_offsets_to_txn, 1, o);
          kafka::In in(r);
          in.i32();
          return in.i16();
        }))
      return e;
    return any([&](std::size_t n) {
      kafka::Out o;  // the compact encoding
      auto s = [&](std::string_view x) { o.uvarint(x.size() + 1), o.b += x; };
      s(tid), s(group), o.i64(p.pid), o.i16(p.epoch), o.i32(-1), s(""), o.uvarint(0);
      o.uvarint(2), s(topic), o.uvarint(2), o.i32(0), o.i64(at), o.i32(-1), o.uvarint(0), o.i8(0), o.i8(0), o.i8(0);
      auto r = call(n, kafka::Api::txn_offset_commit, 3, o, true);
      kafka::In in(r);
      in.i8(), in.i32(), in.uvarint(), in.raw(in.uvarint() - 1), in.uvarint(), in.i32();
      return in.i16();
    });
  }
  std::int16_t end(const std::string& tid, const Producer& p, bool commit) {
    return any([&](std::size_t n) {
      kafka::Out o;
      o.str(tid), o.i64(p.pid), o.i16(p.epoch), o.boolean(commit);
      auto r = call(n, kafka::Api::end_txn, 1, o);
      kafka::In in(r);
      in.i32();
      return in.i16();
    });
  }
  std::int16_t committed(const std::string& group, const std::string& topic, std::int64_t& at) {
    return any([&](std::size_t n) {
      kafka::Out o;
      o.str(group), o.count(1), o.str(topic), o.count(1), o.i32(0);
      auto r = call(n, kafka::Api::offset_fetch, 5, o);
      kafka::In in(r);
      in.i32(), in.count(), in.str(), in.count(), in.i32();
      at = in.i64();
      in.i32(), in.nstr();
      return in.i16();
    });
  }
  std::int16_t fetch(const std::string& topic, std::int64_t from, std::vector<Message>& ms, int max) {  // read_committed
    return any([&](std::size_t n) {
      kafka::Out o;
      o.i32(-1), o.i32(200), o.i32(1), o.i32(max), o.i8(1), o.i32(0), o.i32(-1);
      o.count(1), o.str(topic), o.count(1), o.i32(0), o.i32(-1), o.i64(from), o.i64(-1), o.i32(max), o.count(0), o.str("");
      auto r = call(n, kafka::Api::fetch, 11, o);
      kafka::In in(r);
      in.i32(), in.i16(), in.i32();
      if (in.count() < 1) return kec::not_leader;
      in.str(), in.count(), in.i32();
      auto e = in.i16();
      in.i64(), in.i64(), in.i64(), in.count(), in.i32();
      ms.clear();
      return e || consume(in.bytes(), from, ms) ? e : kec::corrupt_message;
    });
  }

 private:
  void login(std::size_t node) {
    kafka::Out h, a;
    h.str("PLAIN");
    auto raw = [&](kafka::Api api, const kafka::Out& body) {
      kafka::Out o;
      o.i32(0), o.i16(static_cast<int>(api)), o.i16(1), o.i32(++corr_), o.str("soak"), o.b += body.b;
      o.patch32(0, static_cast<std::uint32_t>(o.b.size() - 4));
      conn_[node]->write(o.b);
      auto head = conn_[node]->read(8);
      auto r = conn_[node]->read(static_cast<std::size_t>(kafka::In(head).i32() - 4));
      if (kafka::In(r).i16() != 0) throw std::runtime_error("login refused");
    };
    raw(kafka::Api::sasl_handshake, h);
    a.bytes(std::string("\0token\0", 7) + o_.token);
    raw(kafka::Api::sasl_authenticate, a);
  }
  const MixOptions& o_;
  const std::atomic<bool>& stop_;
  std::vector<std::unique_ptr<Sock>> conn_;
  std::size_t at_ = 0;
  std::int32_t corr_ = 0;
};
}  // namespace

struct MixedLoad::Impl {
  explicit Impl(MixOptions opts) : o(std::move(opts)) {
    auto n = [&](const char* s) { return std::format("mix-{}-{}", o.stamp, s); };
    s = n("s"), ta = n("ta"), tb = n("tb"), tq = n("tq"), kin = n("kin"), kout = n("kout");
  }
  MixOptions o;
  std::string s, ta, tb, tq, kin, kout;
  std::atomic<bool> stop_writers{false}, stop_readers{false};
  std::vector<std::thread> writers, readers;
  std::stop_source end_groups;

  std::mutex mu;
  std::vector<std::string> bad;  // the first of each kind, and how many
  std::map<std::string, u64> bad_count;
  void wrong(const std::string& kind, const std::string& what) {
    std::lock_guard lk(mu);
    if (bad_count[kind]++ < 5) {
      bad.push_back(kind + ": " + what);
      std::cerr << "WRONG " << kind << ": " << what << "\n";
    }
  }

  std::atomic<u64> stream_sent[kPartitions] = {}, stream_read[kPartitions] = {};
  std::atomic<u64> stream_again{0}, stream_errors{0}, reread{0}, reread_msgs{0}, group_errors{0};
  std::atomic<u64> txn_sent{0}, txn_a{0}, txn_b{0}, txn_errors{0}, jobs{0}, jobs_again{0};
  std::atomic<u64> k_sent{0}, k_done{0}, k_read{0}, k_aborted{0}, k_restarts{0}, k_errors{0};
  std::atomic<u64> c_ops{0}, c_hits{0}, c_reconnects{0};
  std::atomic<u64> worst_ms{0};  // slowest confirmed stream publish since the last counts()

  std::unique_ptr<client::ClusterClient> client() {
    client::ClusterOptions co;
    for (auto& n : o.nodes) co.endpoints.push_back(std::format("{}:{}", n.host, n.client_port));
    co.client.token = o.token;
    co.client.client_id = "mixedload";
    co.client.request_timeout = 5s;
    for (;;) {
      if (auto c = client::ClusterClient::connect(co)) return std::move(*c);
      if (stop_readers) return nullptr;
      std::this_thread::sleep_for(200ms);
    }
  }
  static void pace(Clock::time_point& next, std::chrono::microseconds step) {
    next += step;
    auto now = Clock::now();
    if (next < now - 1s) next = now;  // after an outage: go on at the rate, do not catch up in a burst
    else std::this_thread::sleep_until(next);
  }

  // ---- streams with several leaders
  void produce(int part) {
    auto c = client();
    auto next = Clock::now();
    for (u64 v = 0; !stop_writers; ++v) {
      pace(next, std::chrono::microseconds(1'000'000 / std::max(1, o.rate)));
      Message m;
      m.payload = payload(part, v);
      m.msg_id = std::format("{}-{}", part, v);
      auto t = Clock::now();
      // Until it is confirmed: the id makes a repeat harmless.
      while (!c->publish_stream(s, m, static_cast<std::uint32_t>(part))) {
        ++stream_errors;
        if (stop_readers) return;
        std::this_thread::sleep_for(100ms);
      }
      auto ms = static_cast<u64>(std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - t).count());
      for (auto w = worst_ms.load(); ms > w && !worst_ms.compare_exchange_weak(w, ms);) {}
      stream_sent[part] = v + 1;
    }
  }
  // Two members of one group. What is delivered again must be what was there before; what is
  // new must be the next number. The members share the state: partitions move between them.
  struct Seen {
    std::mutex mu;
    u64 next = 0;
    std::int64_t offset = -1;
  } seen[kPartitions];
  void group_member() {
    auto c = client();
    while (!stop_readers && c) {
      auto r = c->run_group_consumer({.group = "g-" + s, .streams = {s}}, [&](const Message& m, std::uint32_t p) {
        if (stop_readers) return false;
        auto& x = seen[p];
        std::lock_guard lk(x.mu);
        auto v = number(m.payload);
        if (m.payload != payload(static_cast<int>(p), v)) wrong("stream content", std::format("partition {} offset {}", p, m.offset));
        if (static_cast<std::int64_t>(m.offset) <= x.offset) {
          ++stream_again;
          if (v >= x.next) wrong("stream redelivery", std::format("partition {} offset {}: {} was never delivered", p, m.offset, v));
          return true;
        }
        if (v != x.next) wrong(v > x.next ? "stream gap" : "stream stored twice", std::format("partition {} offset {}: {} instead of {}", p, m.offset, v, x.next));
        x.next = std::max(x.next, v + 1);
        x.offset = static_cast<std::int64_t>(m.offset);
        stream_read[p] = x.next;
        return true;
      }, end_groups.get_token());
      if (!r) ++group_errors;
      std::this_thread::sleep_for(200ms);
    }
  }
  // Everything that is still stored, from the beginning: old segments may be on the second volume.
  bool read_all(client::ClusterClient& c, int part, const std::atomic<bool>& stop) {
    auto p = static_cast<std::uint32_t>(part);
    for (int attempt = 0; attempt < 20 && !stop; ++attempt) {
      auto of = c.offsets(s, p, -1);
      if (!of) {
        std::this_thread::sleep_for(500ms);
        continue;
      }
      auto at = of->start, end = of->end;
      std::optional<u64> next;
      bool again = false;
      while (at < end && !stop) {
        auto ms = c.fetch(s, p, at, 2000, 4 << 20);
        if (!ms || ms->empty()) {
          auto now = c.offsets(s, p, -1);
          if (now && now->start > at) {  // retention removed what was to be read next
            again = true;
            break;
          }
          if (ms && now) {
            wrong("stream reread", std::format("partition {}: nothing at offset {} of {}..{}", part, at, now->start, now->end));
            return false;
          }
          std::this_thread::sleep_for(200ms);
          continue;
        }
        for (auto& m : *ms) {
          auto v = number(m.payload);
          if (m.payload != payload(part, v)) wrong("stream reread", std::format("partition {} offset {}: wrong content", part, m.offset));
          if (next && v != *next) {
            auto now = c.offsets(s, p, -1);
            if (now && now->start > at) again = true;  // the gap is what retention removed
            else wrong("stream reread", std::format("partition {} offset {}: {} instead of {}", part, m.offset, v, *next));
          }
          next = v + 1;
          at = m.offset + 1;
          ++reread_msgs;
        }
        if (again) break;
      }
      if (!again) {
        ++reread;
        return true;
      }
    }
    if (!stop) wrong("stream reread", std::format("partition {}: could not be read to its end", part));
    return false;
  }
  void rereader() {
    auto c = client();
    auto due = Clock::now() + std::chrono::minutes(o.reread_minutes);
    while (!stop_writers && c) {
      std::this_thread::sleep_for(200ms);
      if (Clock::now() < due) continue;
      for (int p = 0; p < kPartitions && !stop_writers; ++p) read_all(*c, p, stop_writers);
      due = Clock::now() + std::chrono::minutes(o.reread_minutes);
    }
  }

  // ---- transactions over two streams and a queue
  void transactions() {
    auto c = client();
    auto next = Clock::now();
    for (u64 v = 0; !stop_writers; ++v) {
      pace(next, 20ms);
      std::vector<client::Client::TxnItem> items;
      auto item = [&](bool queue, const std::string& name, const char* id) {
        Message m;
        m.payload = payload(100, v, 100);
        m.msg_id = std::format("{}-{}", id, v);
        items.push_back({queue, name, queue ? -1 : 0, std::move(m)});
      };
      item(false, ta, "a"), item(false, tb, "b"), item(true, tq, "q");
      while (!c->publish_txn(items)) {
        ++txn_errors;
        if (stop_readers) return;
        std::this_thread::sleep_for(100ms);
      }
      txn_sent = v + 1;
    }
  }
  // Follows one stream from its beginning; the position is kept here, so nothing may repeat.
  void tail(const std::string& name, std::atomic<u64>& count) {
    auto c = client();
    u64 at = 0, next = 0;
    while (!stop_readers && c) {
      auto ms = c->fetch(name, 0, at, 1000, 1 << 20, 200);
      if (!ms) std::this_thread::sleep_for(100ms);
      if (!ms) continue;
      for (auto& m : *ms) {
        auto v = number(m.payload);
        if (m.payload != payload(100, v, 100)) wrong("transaction content", std::format("{} offset {}", name, m.offset));
        if (v != next) wrong(v > next ? "transaction gap" : "transaction stored twice", std::format("{} offset {}: {} instead of {}", name, m.offset, v, next));
        next = std::max(next, v + 1);
        at = m.offset + 1;
      }
      count = next;
      if (ms->empty()) std::this_thread::sleep_for(20ms);
    }
  }
  std::vector<bool> job_done;  // under mu
  void worker() {
    auto c = client();
    if (!c) return;
    (void)c->consume(tq, 50, [&](client::Delivery d, client::Client& on) {
      auto v = number(d.msg.payload);
      {
        std::lock_guard lk(mu);
        if (v >= job_done.size()) job_done.resize(v + 4096);
        if (job_done[v]) ++jobs_again;
        else job_done[v] = true, ++jobs;
      }
      (void)on.ack(tq, d.tag);
    });
    while (!stop_readers) std::this_thread::sleep_for(50ms);
  }

  // ---- the Kafka protocol: numbers go into one topic, a transactional processor copies them
  // to a second one together with its offsets. Exactly once = the copy has no gap and no repeat.
  void k_feed() {
    Kafka k(o, stop_readers);
    Producer p;
    while (k.init("", p) != 0 && !stop_writers) ++k_errors;
    auto next = Clock::now();
    for (u64 v = 0; !stop_writers;) {
      pace(next, 100ms);
      std::vector<std::string> vs;
      for (int i = 0; i < 20; ++i) vs.push_back(payload(200, v + static_cast<u64>(i), 100));
      std::int16_t e;
      while ((e = k.produce(kin, vs, p)) != 0) {
        ++k_errors;
        if (stop_readers) return;
        if (!again(e) && e != kec::unknown) {
          wrong("kafka producer", std::format("error {} at {}", e, v));
          return;
        }
      }
      v += 20;
      k_sent = v;
    }
  }
  void k_process() {
    Kafka k(o, stop_readers);
    const auto tid = "tx-" + kin, group = "pg-" + kin;
    std::mt19937 rng(11);
    Producer p;
    std::int64_t at = -1;
    bool fresh = true;
    while (!stop_readers) {
      if (fresh) {  // a new instance: ends what the old one left open, starts at the stored offset
        std::int64_t a = -1;
        if (k.init(tid, p) != 0 || k.committed(group, kin, a) != 0) {
          ++k_errors;
          std::this_thread::sleep_for(200ms);
          continue;
        }
        at = std::max<std::int64_t>(a, 0);
        fresh = false;
        ++k_restarts;
      }
      std::vector<Message> ms;
      if (auto e = k.fetch(kin, at, ms, 64 << 10); e != 0) {
        ++k_errors;
        continue;
      }
      if (ms.empty()) continue;
      std::vector<std::string> vs;
      for (auto& m : ms) vs.push_back(m.payload);
      auto to = static_cast<std::int64_t>(ms.back().offset) + 1;
      bool commit = rng() % 10 != 0;
      if (k.produce(kout, vs, p, tid) != 0 || k.offsets(tid, p, group, kin, to) != 0 || k.end(tid, p, commit) != 0) {
        ++k_errors;
        fresh = true;
        continue;
      }
      if (!commit) {
        ++k_aborted;
        continue;  // the same again
      }
      at = to;
      ++k_done;
      if (rng() % 500 == 0) fresh = true;  // a restarted application
    }
  }
  void k_check() {
    Kafka k(o, stop_readers);
    std::int64_t at = 0;
    u64 next = 0;
    while (!stop_readers) {
      std::vector<Message> ms;
      if (auto e = k.fetch(kout, at, ms, 1 << 20); e != 0) {
        if (e == kec::offset_out_of_range) wrong("kafka output", std::format("offset {} is gone", at));
        ++k_errors;
        std::this_thread::sleep_for(100ms);
        continue;
      }
      for (auto& m : ms) {
        auto v = number(m.payload);
        if (m.payload != payload(200, v, 100)) wrong("kafka content", std::format("offset {}", m.offset));
        if (v != next) wrong(v > next ? "kafka gap" : "kafka processed twice", std::format("offset {}: {} instead of {}", m.offset, v, next));
        next = std::max(next, v + 1);
        at = static_cast<std::int64_t>(m.offset) + 1;
      }
      k_read = next;
    }
  }

  // ---- the cache of every node: a key has its last value or, after its end or a restart, none
  void cache(std::size_t node) {
    constexpr u64 kKeys = 20'000;
    constexpr auto kLife = 120s;
    struct Key {
      u64 version = 0;
      Clock::time_point set;
    };
    std::vector<Key> keys;
    std::mt19937_64 rng(node + 1);
    std::unique_ptr<Sock> c;
    u64 generation = 0;
    auto next = Clock::now();
    auto cmd = [&](std::initializer_list<std::string> a) {
      auto r = std::format("*{}\r\n", a.size());
      for (auto& x : a) r += std::format("${}\r\n{}\r\n", x.size(), x);
      return r;
    };
    while (!stop_writers) {
      try {
        if (!c) {
          c = std::make_unique<Sock>(o.nodes[node].host, o.nodes[node].client_port, 5000);
          if (!o.token.empty()) {
            c->write(cmd({"AUTH", o.token}));
            if (c->line() != "+OK") throw std::runtime_error("login refused");
          }
          keys.assign(kKeys, {});  // new names: whether the last writes arrived is not known
          generation = rng();
          ++c_reconnects;
        }
        pace(next, 50ms);
        // one round: 50 commands in one write
        struct Op {
          u64 key;
          bool set;
        };
        std::vector<Op> ops;
        std::string out;
        std::vector<std::pair<u64, Clock::time_point>> want;
        for (int i = 0; i < 50; ++i) {
          Op x{rng() % kKeys, rng() % 3 == 0};
          auto& k = keys[x.key];
          auto name = std::format("soak:{}:{}:{}", o.stamp, generation, x.key);
          if (x.set) {
            ++k.version, k.set = Clock::now();
            out += cmd({"SET", name, payload(300 + static_cast<int>(x.key), k.version, 100), "EX", "120"});
          } else out += cmd({"GET", name});
          ops.push_back(x);
          want.emplace_back(k.version, k.set);
        }
        c->write(out);
        for (std::size_t i = 0; i < ops.size(); ++i) {
          auto l = c->line();
          ++c_ops;
          if (ops[i].set) {
            if (l != "+OK") wrong("cache", "SET: " + l);
            continue;
          }
          auto [version, set] = want[i];
          auto age = Clock::now() - set;
          if (l == "$-1") {
            if (version && age < kLife - 2s) wrong("cache", std::format("node {}: a key was gone before its end", node + 1));
            continue;
          }
          if (l.empty() || l[0] != '$') {
            wrong("cache", "GET: " + l);
            continue;
          }
          auto v = c->read(std::stoul(l.substr(1)));
          c->read(2);
          ++c_hits;
          if (!version || v != payload(300 + static_cast<int>(ops[i].key), version, 100)) wrong("cache", std::format("node {}: a key had another value than the last one", node + 1));
          else if (age > kLife + 5s) wrong("cache", std::format("node {}: a key lived longer than it should", node + 1));
        }
      } catch (const std::exception&) {
        c.reset();
        std::this_thread::sleep_for(200ms);
      }
    }
  }

  std::string setup() {
    auto c = client();
    auto n = o.nodes.size();
    auto make = [&](json::object req) -> std::string {
      std::string last;
      for (int i = 0; i < 30; ++i, std::this_thread::sleep_for(500ms)) {
        auto r = c->admin(req);
        if (r || r.error().code == Errc::already_exists) return "";
        last = r.error().message;
      }
      return std::string(req.at("op").as_string()) + ": " + last;
    };
    json::object cfg{{"name", s}, {"partitions", kPartitions}, {"leaders", kPartitions}, {"replicas", n}, {"dedup_window_ms", 600'000},
                     {"segment_bytes", o.segment_bytes}, {"retention_bytes", o.retention_bytes}};
    if (o.tiered) cfg["tier_after_bytes"] = o.tier_after_bytes;
    if (auto e = make({{"op", "stream.create"}, {"config", cfg}}); !e.empty()) return e;
    for (auto* name : {&ta, &tb})
      if (auto e = make({{"op", "stream.create"}, {"config", {{"name", *name}, {"replicas", n}, {"dedup_window_ms", 600'000}, {"retention_bytes", o.retention_bytes}}}}); !e.empty()) return e;
    if (auto e = make({{"op", "queue.create"}, {"config", {{"name", tq}, {"replicas", n}, {"ack_wait_ms", 30'000}, {"dedup_window_ms", 600'000}}}}); !e.empty()) return e;
    Kafka k(o, stop_readers);
    for (auto* t : {&kin, &kout})
      if (auto e = k.create(*t, o.retention_bytes)) return std::format("the Kafka topic {}: error {}", *t, e);
    return "";
  }
  void start() {
    for (int p = 0; p < kPartitions; ++p) writers.emplace_back([this, p] { produce(p); });
    writers.emplace_back([this] { transactions(); });
    writers.emplace_back([this] { k_feed(); });
    writers.emplace_back([this] { rereader(); });
    for (std::size_t i = 0; i < o.nodes.size(); ++i) writers.emplace_back([this, i] { cache(i); });
    for (int i = 0; i < 2; ++i) readers.emplace_back([this] { group_member(); });
    readers.emplace_back([this] { tail(ta, txn_a); });
    readers.emplace_back([this] { tail(tb, txn_b); });
    readers.emplace_back([this] { worker(); });
    readers.emplace_back([this] { k_process(); });
    readers.emplace_back([this] { k_check(); });
  }
  u64 sum(std::atomic<u64> (&a)[kPartitions]) {
    u64 n = 0;
    for (auto& x : a) n += x;
    return n;
  }
  json::object counts() {
    std::lock_guard lk(mu);
    u64 b = 0;
    for (auto& [_, n] : bad_count) b += n;
    return {{"stream_sent", sum(stream_sent)}, {"stream_read", sum(stream_read)}, {"stream_again", stream_again.load()}, {"stream_errors", stream_errors.load()},
            {"group_errors", group_errors.load()}, {"stream_worst_ms", worst_ms.exchange(0)}, {"rereads", reread.load()}, {"reread_messages", reread_msgs.load()},
            {"txn_sent", txn_sent.load()}, {"txn_read", std::min(txn_a.load(), txn_b.load())}, {"txn_jobs", jobs.load()}, {"txn_jobs_again", jobs_again.load()}, {"txn_errors", txn_errors.load()},
            {"kafka_sent", k_sent.load()}, {"kafka_read", k_read.load()}, {"kafka_commits", k_done.load()}, {"kafka_aborts", k_aborted.load()}, {"kafka_restarts", k_restarts.load()}, {"kafka_errors", k_errors.load()},
            {"cache_ops", c_ops.load()}, {"cache_hits", c_hits.load()}, {"cache_reconnects", c_reconnects.load()}, {"wrong", b}};
  }
  std::vector<std::string> finish(json::object& result) {
    stop_writers = true;
    for (auto& t : writers) t.join();
    writers.clear();
    auto behind = [&] {
      return sum(stream_read) < sum(stream_sent) || txn_a < txn_sent || txn_b < txn_sent || jobs < txn_sent || k_read < k_sent;
    };
    for (auto end = Clock::now() + 180s; behind() && Clock::now() < end;) std::this_thread::sleep_for(100ms);
    auto check = [&](const char* what, u64 got, u64 sent) {
      if (got != sent) wrong(what, std::format("{} confirmed, {} read", sent, got));
    };
    for (int p = 0; p < kPartitions; ++p) check("stream end", stream_read[p], stream_sent[p]);
    check("transaction end, first stream", txn_a, txn_sent);
    check("transaction end, second stream", txn_b, txn_sent);
    check("transaction end, queue", jobs, txn_sent);
    check("kafka end", k_read, k_sent);
    {
      std::vector<std::thread> all;  // everything stored once more
      for (int p = 0; p < kPartitions; ++p)
        all.emplace_back([this, p] {
          if (auto c = client()) read_all(*c, p, stop_readers);
        });
      for (auto& t : all) t.join();
    }
    stop_readers = true;
    end_groups.request_stop();
    for (auto& t : readers) t.join();
    readers.clear();
    if (o.tiered) {  // the run is about tiered storage only if something was moved
      u64 moved = 0;
      for (auto& n : o.nodes) {
        client::Options co;
        co.host = n.host, co.port = static_cast<std::uint16_t>(n.client_port), co.token = o.token;
        auto c = client::Client::connect(co);
        auto r = c ? (*c)->admin({{"op", "stream.info"}, {"name", s}}) : Result<json::value>(err(Errc::unavailable, ""));
        if (r)
          for (auto& [k, v] : r->as_object())
            if (k == "tiered_bytes" && v.is_number()) moved += v.to_number<u64>();
      }
      result["tiered_bytes"] = moved;
    }
    for (auto& [k, v] : counts()) result[k] = v;
    return bad;
  }
};

MixedLoad::MixedLoad(MixOptions o) : p_(std::make_unique<Impl>(std::move(o))) {}
MixedLoad::~MixedLoad() {
  p_->stop_writers = p_->stop_readers = true;
  p_->end_groups.request_stop();
  for (auto* v : {&p_->writers, &p_->readers})
    for (auto& t : *v)
      if (t.joinable()) t.join();
}
std::string MixedLoad::setup() { return p_->setup(); }
void MixedLoad::start() { p_->start(); }
json::object MixedLoad::counts() { return p_->counts(); }
std::vector<std::string> MixedLoad::finish(json::object& result) { return p_->finish(result); }

}  // namespace rstratix::tools
