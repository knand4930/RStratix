// brokerbench: neutral single-node broker benchmark, each broker through its own client.
//
//   brokerbench <broker> <workload> <mode>
//     broker:   kafka | redpanda (librdkafka) | nats-core | nats-js (nats.c) | rstratix (C++ client) |
//               rabbitmq (rabbitmq-c, quorum queues, publisher confirms) | pulsar (official C++ client)
//     workload: events (1 producer -> 2 independent subscribers; each receives every message)
//               jobs   (4 producers -> durable queue -> 4 competing workers, acknowledged)
//     mode:     throughput (N messages, pipelined, W unacknowledged per producer) |
//               latency    (fixed rate R msg/s for T seconds)
//   env: N (200000), W (1000), R (10000), T (5), SIZE (256), KAFKA (host:port),
//        NATS (nats://host:port), RSTRATIX_URL (host:port), RSTRATIX_TOKEN,
//        RSX_BATCH (1: queue jobs use the batching producer/acker), RSX_INFLIGHT (4),
//        RSX_SHARDS (queue shards, 1), RSX_PARTITIONS (event stream partitions, 1),
//        RABBITMQ (host:port, guest/guest), PULSAR (pulsar://host:port), PREFETCH (500),
//        P producers, C subscribers (events) or workers (jobs)
//        RF (1): copies of the topic, stream or queue in a cluster of several nodes. The addresses
//        may then be comma lists (RABBITMQ and RSTRATIX_URL: the first one that answers).
//        RStratix: a stream with RF copies is written and read at its leader (events), a queue too
//        (jobs). KAFKA_MIN_ISR (majority of RF)
//
// Every payload starts with its send time (µs since the epoch); delivery latency is
// measured at the consumer. Prints one line: RESULT {json}.
#include <nats.h>
#include <rdkafka.h>
#ifdef BB_RABBITMQ
#include <rabbitmq-c/amqp.h>
#include <rabbitmq-c/tcp_socket.h>
#endif
#ifdef BB_PULSAR
#include <pulsar/Client.h>
#include <pulsar/ConsoleLoggerFactory.h>
#endif

#include <algorithm>
#include <atomic>
#include <boost/json.hpp>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <format>
#include <iostream>
#include <memory>
#include <mutex>
#include <random>
#include <set>
#include <semaphore>
#include <string>
#include <thread>
#include <vector>

#include "rstratix/client/client.hpp"
#include "rstratix/common/bytes.hpp"
#include "rstratix/common/message.hpp"

namespace json = boost::json;
using namespace std::chrono_literals;

namespace {

std::uint64_t now_us() {
  return static_cast<std::uint64_t>(
      std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::system_clock::now().time_since_epoch()).count());
}
std::uint64_t env_n(const char* k, std::uint64_t d) {
  auto* v = std::getenv(k);
  return v && *v ? std::strtoull(v, nullptr, 10) : d;
}
std::string env_s(const char* k, std::string d) {
  auto* v = std::getenv(k);
  return v && *v ? std::string(v) : d;
}
int copies() {
  static const int n = static_cast<int>(env_n("RF", 1));
  return n;
}

// Delivered count + latency samples (identical recording cost for every broker).
struct Sink {
  std::atomic<std::uint64_t> got{0};
  // copies received per message id (bytes 8..15 of the payload): loss and duplicates
  std::unique_ptr<std::atomic<std::uint8_t>[]> copies;
  std::uint64_t ids = 0;
  std::mutex mu;
  std::vector<std::uint32_t> lat;
  // Samples slower than SLOW_US with their offset into the run (tail analysis).
  std::uint64_t slow_us = 0, t0_us = 0;
  std::vector<std::pair<std::uint64_t, std::uint32_t>> slow;
  void record(const void* data, std::size_t len) {
    if (len >= 8) {
      std::uint64_t sent;
      std::memcpy(&sent, data, 8);
      auto now = now_us();
      auto d = now - std::min(now, sent);
      std::lock_guard lk(mu);
      lat.push_back(static_cast<std::uint32_t>(std::min<std::uint64_t>(d, 0xffffffffu)));
      if (slow_us && d >= slow_us && slow.size() < 1000) slow.emplace_back((now - t0_us) / 1000, static_cast<std::uint32_t>(d));
    }
    if (len >= 16 && copies) {
      std::uint64_t id;
      std::memcpy(&id, static_cast<const char*>(data) + 8, 8);
      if (id < ids) copies[id].fetch_add(1, std::memory_order_relaxed);
    }
    got.fetch_add(1, std::memory_order_relaxed);
  }
};

std::atomic<std::uint64_t> g_next_id{0};
// [0,8) send time (µs), [8,16) unique message id, then padding
std::string payload(std::size_t size) {
  std::string p(std::max<std::size_t>(size, 16), 'x');
  auto t = now_us();
  auto id = g_next_id.fetch_add(1, std::memory_order_relaxed);
  std::memcpy(p.data(), &t, 8);
  std::memcpy(p.data() + 8, &id, 8);
  return p;
}

struct Plan {
  std::uint64_t total = 0, rate = 0;
  std::size_t window = 1000, size = 256;
};

using Sem = std::counting_semaphore<1 << 30>;

// Calls send(i) for this producer's share; paced when plan.rate > 0.
template <class F>
void paced(const Plan& plan, std::uint64_t producers, F&& send) {
  auto share = plan.total / producers;
  if (!plan.rate) {
    for (std::uint64_t i = 0; i < share; ++i) send(i);
    return;
  }
  double per_ms = static_cast<double>(plan.rate) / static_cast<double>(producers) / 1000.0;
  auto start = std::chrono::steady_clock::now();
  std::uint64_t sent = 0;
  while (sent < share) {
    auto ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count();
    auto due = std::min<std::uint64_t>(share, static_cast<std::uint64_t>(ms * per_ms) + 1);
    while (sent < due) send(sent++);
    std::this_thread::sleep_for(200us);
  }
}

bool wait_for(std::atomic<std::uint64_t>& got, std::uint64_t want, int secs) {
  auto end = std::chrono::steady_clock::now() + std::chrono::seconds(secs);
  while (got.load() < want) {
    if (std::chrono::steady_clock::now() > end) return false;
    std::this_thread::sleep_for(2ms);
  }
  return true;
}

json::value pct(std::vector<std::uint32_t>& v) {
  if (v.empty()) return nullptr;
  std::sort(v.begin(), v.end());
  auto p = [&](double q) { return v[std::min(v.size() - 1, static_cast<std::size_t>(q * static_cast<double>(v.size())))] / 1000.0; };
  return json::object{{"p50_ms", p(0.5)}, {"p95_ms", p(0.95)}, {"p99_ms", p(0.99)}, {"p999_ms", p(0.999)}, {"max_ms", v.back() / 1000.0}};
}

// ======================================================================= Kafka / Redpanda
namespace kafka {
std::string brokers() { return env_s("KAFKA", "127.0.0.1:9092"); }
rd_kafka_conf_t* conf(std::initializer_list<std::pair<const char*, std::string>> kv) {
  char err[512];
  auto* c = rd_kafka_conf_new();
  rd_kafka_conf_set(c, "bootstrap.servers", brokers().c_str(), err, sizeof err);
  for (auto& [k, v] : kv)
    if (rd_kafka_conf_set(c, k, v.c_str(), err, sizeof err) != RD_KAFKA_CONF_OK) {
      std::cerr << "kafka conf " << k << ": " << err << "\n";
      std::exit(2);
    }
  return c;
}
void admin_topic(const std::string& topic, int partitions, bool create) {
  char err[512];
  auto* rk = rd_kafka_new(RD_KAFKA_PRODUCER, conf({}), err, sizeof err);
  auto* q = rd_kafka_queue_new(rk);
  if (create) {
    auto* nt = rd_kafka_NewTopic_new(topic.c_str(), partitions, copies(), err, sizeof err);
    if (copies() > 1)
      rd_kafka_NewTopic_set_config(nt, "min.insync.replicas", std::to_string(env_n("KAFKA_MIN_ISR", static_cast<std::uint64_t>(copies() / 2 + 1))).c_str());
    rd_kafka_CreateTopics(rk, &nt, 1, nullptr, q);
    rd_kafka_NewTopic_destroy(nt);
  } else {
    auto* dt = rd_kafka_DeleteTopic_new(topic.c_str());
    rd_kafka_DeleteTopics(rk, &dt, 1, nullptr, q);
    rd_kafka_DeleteTopic_destroy(dt);
  }
  if (auto* ev = rd_kafka_queue_poll(q, 15000)) {
    std::size_t n = 0;
    if (auto* res = rd_kafka_event_CreateTopics_result(ev))
      if (auto** ts = rd_kafka_CreateTopics_result_topics(res, &n); n && rd_kafka_topic_result_error(ts[0])) {
        std::cerr << "kafka create topic: " << rd_kafka_topic_result_error_string(ts[0]) << "\n";
        std::exit(2);
      }
    rd_kafka_event_destroy(ev);
  }
  rd_kafka_queue_destroy(q);
  rd_kafka_destroy(rk);
}
struct Consumer {
  rd_kafka_t* rk = nullptr;
  std::thread th;
  std::atomic<bool> stop{false};
  Consumer(const std::string& topic, const std::string& group, Sink& sink) {
    char err[512];
    rk = rd_kafka_new(RD_KAFKA_CONSUMER,
                      conf({{"group.id", group}, {"auto.offset.reset", "earliest"}, {"enable.auto.commit", "true"},
                            {"fetch.wait.max.ms", "5"}, {"enable.partition.eof", "false"}}),
                      err, sizeof err);
    rd_kafka_poll_set_consumer(rk);
    auto* l = rd_kafka_topic_partition_list_new(1);
    rd_kafka_topic_partition_list_add(l, topic.c_str(), RD_KAFKA_PARTITION_UA);
    rd_kafka_subscribe(rk, l);
    rd_kafka_topic_partition_list_destroy(l);
    th = std::thread([this, &sink] {
      while (!stop) {
        auto* m = rd_kafka_consumer_poll(rk, 100);
        if (!m) continue;
        if (!m->err) sink.record(m->payload, m->len);
        rd_kafka_message_destroy(m);
      }
    });
  }
  ~Consumer() {
    stop = true;
    th.join();
    rd_kafka_consumer_close(rk);
    rd_kafka_destroy(rk);
  }
};
std::atomic<std::uint64_t> g_kafka_errors{0};
void dr_cb(rd_kafka_t*, const rd_kafka_message_t* m, void*) {
  if (m->err) g_kafka_errors.fetch_add(1);
  static_cast<Sem*>(m->_private)->release();
}
// Returns the number of messages the client or broker rejected.
std::uint64_t produce(const std::string& topic, const Plan& plan, std::uint64_t producers) {
  char err[512];
  auto* c = conf({{"acks", "all"}, {"linger.ms", "2"}, {"batch.size", "262144"}, {"compression.type", "none"},
                  {"queue.buffering.max.messages", "1000000"}, {"message.max.bytes", "2097152"}});
  rd_kafka_conf_set_dr_msg_cb(c, dr_cb);
  auto* rk = rd_kafka_new(RD_KAFKA_PRODUCER, c, err, sizeof err);
  std::atomic<bool> done{false};
  std::thread poller([&] {
    while (!done) rd_kafka_poll(rk, 1);
  });
  std::vector<std::thread> ts;
  std::vector<std::unique_ptr<Sem>> wins;
  for (std::uint64_t p = 0; p < producers; ++p) wins.push_back(std::make_unique<Sem>(static_cast<std::ptrdiff_t>(plan.window)));
  for (std::uint64_t p = 0; p < producers; ++p)
    ts.emplace_back([&, p] {
      auto* win = wins[p].get();
      paced(plan, producers, [&](std::uint64_t i) {
        win->acquire();
        auto pl = payload(plan.size);
        auto key = std::to_string(i);
        for (;;) {
          auto e = rd_kafka_producev(rk, RD_KAFKA_V_TOPIC(topic.c_str()), RD_KAFKA_V_VALUE(pl.data(), pl.size()),
                                     RD_KAFKA_V_KEY(key.data(), key.size()), RD_KAFKA_V_MSGFLAGS(RD_KAFKA_MSG_F_COPY),
                                     RD_KAFKA_V_OPAQUE(win), RD_KAFKA_V_END);
          if (e == RD_KAFKA_RESP_ERR__QUEUE_FULL) {
            std::this_thread::sleep_for(100us);
            continue;
          }
          if (e) {  // rejected locally (e.g. too large): no delivery report will come
            g_kafka_errors.fetch_add(1);
            win->release();
          }
          break;
        }
      });
      for (std::size_t k = 0; k < plan.window; ++k) win->acquire();  // all acknowledged
      for (std::size_t k = 0; k < plan.window; ++k) win->release();
    });
  for (auto& t : ts) t.join();
  rd_kafka_flush(rk, 30000);
  done = true;
  poller.join();
  rd_kafka_destroy(rk);
  return g_kafka_errors.load();
}
}  // namespace kafka

// ======================================================================= NATS
namespace nats {
std::string url() { return env_s("NATS", "nats://127.0.0.1:4222"); }
natsConnection* connect() {
  natsConnection* nc = nullptr;
  if (natsConnection_ConnectTo(&nc, url().c_str()) != NATS_OK) {
    std::cerr << "nats connect failed\n";
    std::exit(2);
  }
  return nc;
}
std::atomic<std::uint64_t> g_js_errors{0};
void pub_err(jsCtx*, jsPubAckErr* e, void*) {  // async publish rejected or timed out
  if (g_js_errors.fetch_add(1) == 0)
    std::cerr << "nats-js publish error: " << natsStatus_GetText(e->Err) << " (" << e->ErrCode << ") " << (e->ErrText ? e->ErrText : "") << "\n";
}
void on_msg(natsConnection*, natsSubscription*, natsMsg* m, void* closure) {
  static_cast<Sink*>(closure)->record(natsMsg_GetData(m), static_cast<std::size_t>(natsMsg_GetDataLength(m)));
  natsMsg_Destroy(m);
}
struct JS {
  natsConnection* nc = connect();
  jsCtx* js = nullptr;
  explicit JS(std::size_t max_pending = 1000) {
    jsOptions o;
    jsOptions_Init(&o);
    o.PublishAsync.MaxPending = static_cast<int64_t>(max_pending);
    o.PublishAsync.ErrHandler = pub_err;
    natsConnection_JetStream(&js, nc, &o);
  }
  ~JS() {
    jsCtx_Destroy(js);
    natsConnection_Destroy(nc);
  }
};
void add_stream(jsCtx* js, const std::string& name, const std::string& subject, bool work_queue) {
  jsStreamConfig cfg;
  jsStreamConfig_Init(&cfg);
  cfg.Name = name.c_str();
  const char* subs[1] = {subject.c_str()};
  cfg.Subjects = subs;
  cfg.SubjectsLen = 1;
  cfg.Storage = js_FileStorage;
  cfg.Replicas = copies();
  cfg.Retention = work_queue ? js_WorkQueuePolicy : js_LimitsPolicy;
  jsStreamInfo* si = nullptr;
  jsErrCode jerr = static_cast<jsErrCode>(0);
  if (js_AddStream(&si, js, &cfg, nullptr, &jerr) != NATS_OK) std::cerr << "js_AddStream failed (" << jerr << ")\n";
  if (si) jsStreamInfo_Destroy(si);
}
// Pull workers on one durable consumer (shared for jobs; one each for events).
struct PullWorkers {
  std::vector<std::thread> ts;
  std::atomic<bool> stop{false};
  std::vector<std::unique_ptr<JS>> conns;
  PullWorkers(const std::string& subject, const std::string& durable, bool ack, Sink& sink, int workers) {
    for (int w = 0; w < workers; ++w) {
      conns.push_back(std::make_unique<JS>());
      auto* js = conns.back()->js;
      jsSubOptions so;
      jsSubOptions_Init(&so);
      so.Config.AckPolicy = ack ? js_AckExplicit : js_AckNone;
      so.Config.MaxAckPending = 100000;
      natsSubscription* sub = nullptr;
      jsErrCode jerr = static_cast<jsErrCode>(0);
      if (js_PullSubscribe(&sub, js, subject.c_str(), durable.c_str(), nullptr, &so, &jerr) != NATS_OK) {
        std::cerr << "js_PullSubscribe failed (" << jerr << ")\n";
        std::exit(2);
      }
      // no client-side drop of large fetches (the default pending limit is 64 MiB / 65,536 msgs)
      natsSubscription_SetPendingLimits(sub, -1, -1);
      ts.emplace_back([this, sub, ack, &sink] {
        while (!stop) {
          natsMsgList list{};
          jsErrCode e = static_cast<jsErrCode>(0);
          // at most 500 messages and 16 MiB per pull: a 500 MiB pull of 1 MiB messages
          // overruns the connection and, without acks (events), the excess is never resent
          jsFetchRequest fr;
          jsFetchRequest_Init(&fr);
          fr.Batch = 500;
          fr.MaxBytes = 16ll << 20;
          fr.Expires = 200ll * 1000 * 1000;
          if (natsSubscription_FetchRequest(&list, sub, &fr) == NATS_OK) {
            for (int i = 0; i < list.Count; ++i) {
              auto* m = list.Msgs[i];
              sink.record(natsMsg_GetData(m), static_cast<std::size_t>(natsMsg_GetDataLength(m)));
              if (ack) natsMsg_Ack(m, nullptr);  // fire-and-forget ack (not AckSync)
            }
          }
          natsMsgList_Destroy(&list);
        }
        natsSubscription_Destroy(sub);
      });
    }
  }
  ~PullWorkers() {
    stop = true;
    for (auto& t : ts) t.join();
  }
};
}  // namespace nats

// ======================================================================= RStratix
namespace rsx {
using namespace rstratix;
// Where the resource is served: with copies on several nodes the leader's address.
std::string g_url;
std::atomic<std::uint64_t> g_errors{0};  // refused publishes
std::unique_ptr<client::Client> connect(const std::string& name) {
  client::Options o;
  auto url = g_url.empty() ? env_s("RSTRATIX_URL", "127.0.0.1:7420") : g_url;
  url = url.substr(0, url.find(','));
  auto colon = url.rfind(':');
  o.host = url.substr(0, colon);
  o.port = static_cast<std::uint16_t>(std::stoi(url.substr(colon + 1)));
  o.token = env_s("RSTRATIX_TOKEN", "");
  o.client_id = name;
  auto c = client::Client::connect(o);
  if (!c) {
    std::cerr << "rstratix connect: " << c.error().message << "\n";
    std::exit(2);
  }
  return std::move(*c);
}
// Creates a queue or stream; with several copies waits until it has a leader and connects there.
void create(std::unique_ptr<client::Client>& admin, const std::string& kind, json::object cfg) {
  std::string name(cfg.at("name").as_string());
  if (copies() > 1) cfg["replicas"] = copies();
  auto r = admin->admin({{"op", kind + ".create"}, {"config", cfg}});
  for (int i = 0; i < 20 && !r && r.error().message.find("not_leader") != std::string::npos; ++i) {
    // the leader of the cluster's metadata creates it; the error names that node
    auto at = r.error().message.rfind(" at ");
    if (at != std::string::npos) g_url = r.error().message.substr(at + 4), admin = connect("bench-admin");
    std::this_thread::sleep_for(100ms);
    r = admin->admin({{"op", kind + ".create"}, {"config", cfg}});
  }
  if (!r) {
    std::cerr << "rstratix create: " << r.error().message << "\n";
    std::exit(2);
  }
  if (copies() == 1) return;
  for (int i = 0; i < 200; ++i, std::this_thread::sleep_for(50ms)) {
    auto info = admin->admin({{"op", kind + ".info"}, {"name", name}});
    if (!info) continue;
    auto* rep = info->as_object().if_contains("replication");
    auto* at = rep && rep->is_object() ? rep->as_object().if_contains("leader_client") : nullptr;
    if (!at || !at->is_string() || at->as_string().empty()) continue;
    g_url = std::string(at->as_string());
    admin = connect("bench-admin");
    return;
  }
  std::cerr << "rstratix: no leader for " << name << "\n";
  std::exit(2);
}
// Reads a stream with several copies from its first message, long-polling at the leader.
struct Reader {
  std::unique_ptr<client::Client> c = connect("bench-sub");
  std::atomic<bool> stop{false};
  std::thread th;
  Reader(const std::string& stream, Sink& sink) {
    th = std::thread([this, stream, &sink] {
      std::uint64_t at = 0;
      while (!stop) {
        auto ms = c->fetch(stream, 0, at, 10000, 1 << 20, 200);
        if (!ms) {
          std::this_thread::sleep_for(5ms);
          continue;
        }
        for (auto& m : *ms) sink.record(m.payload.data(), m.payload.size()), at = m.offset + 1;
      }
    });
  }
  ~Reader() {
    stop = true;
    th.join();
  }
};
}  // namespace rsx

// ======================================================================= RabbitMQ
#ifdef BB_RABBITMQ
namespace rmq {
void check(amqp_rpc_reply_t r, const char* what) {
  if (r.reply_type != AMQP_RESPONSE_NORMAL) {
    std::cerr << "rabbitmq " << what << " failed (reply " << r.reply_type << ", " << amqp_error_string2(r.library_error) << ")\n";
    std::exit(2);
  }
}
struct Conn {
  amqp_connection_state_t c = amqp_new_connection();
  Conn() {
    auto url = env_s("RABBITMQ", "127.0.0.1:5672");
    url = url.substr(0, url.find(','));
    auto colon = url.rfind(':');
    auto* sock = amqp_tcp_socket_new(c);
    if (amqp_socket_open(sock, url.substr(0, colon).c_str(), std::stoi(url.substr(colon + 1))) != AMQP_STATUS_OK) {
      std::cerr << "rabbitmq connect failed\n";
      std::exit(2);
    }
    check(amqp_login(c, "/", 0, 131072, 0, AMQP_SASL_METHOD_PLAIN, "guest", "guest"), "login");
    amqp_channel_open(c, 1);
    check(amqp_get_rpc_reply(c), "channel.open");
  }
  ~Conn() {
    amqp_channel_close(c, 1, AMQP_REPLY_SUCCESS);
    amqp_connection_close(c, AMQP_REPLY_SUCCESS);
    amqp_destroy_connection(c);
  }
};
// Durable quorum queue (RabbitMQ's replicated, fsync-before-confirm queue type).
void declare_queue(Conn& k, const std::string& q) {
  amqp_table_entry_t e[2];
  e[0].key = amqp_cstring_bytes("x-queue-type");
  e[0].value.kind = AMQP_FIELD_KIND_UTF8;
  e[0].value.value.bytes = amqp_cstring_bytes("quorum");
  e[1].key = amqp_cstring_bytes("x-quorum-initial-group-size");
  e[1].value.kind = AMQP_FIELD_KIND_I32;
  e[1].value.value.i32 = copies();
  amqp_table_t args{2, e};
  amqp_queue_declare(k.c, 1, amqp_cstring_bytes(q.c_str()), 0, 1, 0, 0, args);
  check(amqp_get_rpc_reply(k.c), "queue.declare");
}
void declare_fanout(Conn& k, const std::string& ex, const std::vector<std::string>& queues) {
  amqp_exchange_declare(k.c, 1, amqp_cstring_bytes(ex.c_str()), amqp_cstring_bytes("fanout"), 0, 1, 0, 0, amqp_empty_table);
  check(amqp_get_rpc_reply(k.c), "exchange.declare");
  for (auto& q : queues) {
    declare_queue(k, q);
    amqp_queue_bind(k.c, 1, amqp_cstring_bytes(q.c_str()), amqp_cstring_bytes(ex.c_str()), amqp_empty_bytes, amqp_empty_table);
    check(amqp_get_rpc_reply(k.c), "queue.bind");
  }
}
// Manual acknowledgement, batched with the multiple flag (every 64 deliveries or when
// the socket buffer runs dry), prefetch PREFETCH.
struct Consumer {
  std::unique_ptr<Conn> k = std::make_unique<Conn>();
  std::thread th;
  std::atomic<bool> stop{false};
  Consumer(const std::string& q, std::uint16_t prefetch, Sink& sink) {
    amqp_basic_qos(k->c, 1, 0, prefetch, 0);
    check(amqp_get_rpc_reply(k->c), "basic.qos");
    amqp_basic_consume(k->c, 1, amqp_cstring_bytes(q.c_str()), amqp_empty_bytes, 0, 0, 0, amqp_empty_table);
    check(amqp_get_rpc_reply(k->c), "basic.consume");
    th = std::thread([this, &sink] {
      std::uint64_t last = 0;
      int pending = 0;
      timeval tv{0, 200000};
      while (!stop) {
        amqp_maybe_release_buffers(k->c);
        amqp_envelope_t env;
        auto r = amqp_consume_message(k->c, &env, &tv, 0);
        if (r.reply_type != AMQP_RESPONSE_NORMAL) {
          if (pending) amqp_basic_ack(k->c, 1, last, 1), pending = 0;
          if (r.reply_type == AMQP_RESPONSE_LIBRARY_EXCEPTION && r.library_error == AMQP_STATUS_UNEXPECTED_STATE) {
            amqp_frame_t f;
            amqp_simple_wait_frame(k->c, &f);
          }
          continue;
        }
        sink.record(env.message.body.bytes, env.message.body.len);
        last = env.delivery_tag;
        amqp_destroy_envelope(&env);
        if (++pending >= 64 || !amqp_data_in_buffer(k->c)) amqp_basic_ack(k->c, 1, last, 1), pending = 0;
      }
    });
  }
  ~Consumer() {
    stop = true;
    th.join();
  }
};
// Persistent messages (delivery mode 2) with publisher confirms; at most W unconfirmed
// per producer. Returns the number of nacked publishes.
std::uint64_t produce(const std::string& exchange, const std::string& key, const Plan& plan, std::uint64_t producers) {
  std::atomic<std::uint64_t> nacks{0};
  std::vector<std::thread> ts;
  for (std::uint64_t p = 0; p < producers; ++p)
    ts.emplace_back([&] {
      Conn k;
      amqp_confirm_select(k.c, 1);
      check(amqp_get_rpc_reply(k.c), "confirm.select");
      amqp_basic_properties_t props{};
      props._flags = AMQP_BASIC_DELIVERY_MODE_FLAG;
      props.delivery_mode = 2;
      std::uint64_t sent = 0, floor = 0;
      std::set<std::uint64_t> singles;
      auto read_confirm = [&] {
        amqp_frame_t f;
        if (amqp_simple_wait_frame(k.c, &f) != AMQP_STATUS_OK) {
          std::cerr << "rabbitmq: connection lost while waiting for confirms\n";
          std::exit(3);
        }
        if (f.frame_type != AMQP_FRAME_METHOD) return;
        std::uint64_t tag = 0;
        bool multiple = false;
        if (f.payload.method.id == AMQP_BASIC_ACK_METHOD) {
          auto* a = static_cast<amqp_basic_ack_t*>(f.payload.method.decoded);
          tag = a->delivery_tag, multiple = a->multiple;
        } else if (f.payload.method.id == AMQP_BASIC_NACK_METHOD) {
          auto* a = static_cast<amqp_basic_nack_t*>(f.payload.method.decoded);
          tag = a->delivery_tag, multiple = a->multiple;
          nacks.fetch_add(multiple ? tag - floor : 1);
        } else {
          return;
        }
        if (multiple) floor = std::max(floor, tag);
        else singles.insert(tag);
        while (!singles.empty() && *singles.begin() <= floor + 1) floor = std::max(floor, *singles.begin()), singles.erase(singles.begin());
      };
      paced(plan, producers, [&](std::uint64_t) {
        while (sent - floor >= plan.window) read_confirm();
        auto pl = payload(plan.size);
        amqp_basic_publish(k.c, 1, amqp_cstring_bytes(exchange.c_str()), amqp_cstring_bytes(key.c_str()), 0, 0, &props,
                           amqp_bytes_t{pl.size(), pl.data()});
        ++sent;
      });
      while (floor < sent) read_confirm();
    });
  for (auto& t : ts) t.join();
  return nacks.load();
}
}  // namespace rmq
#endif

// ======================================================================= Pulsar
#ifdef BB_PULSAR
namespace pul {
pulsar::Client client() {
  pulsar::ClientConfiguration cc;
  cc.setIOThreads(4);
  cc.setMessageListenerThreads(4);
  cc.setLogger(new pulsar::ConsoleLoggerFactory(pulsar::Logger::LEVEL_WARN));
  return pulsar::Client(env_s("PULSAR", "pulsar://127.0.0.1:6650"), cc);
}
// Events: one Exclusive subscription per subscriber. Jobs: one Shared subscription with
// competing consumers. Acknowledged per message (the client groups acks, 100 ms default).
pulsar::Consumer subscribe(pulsar::Client& c, const std::string& topic, const std::string& sub, bool shared, Sink& sink) {
  pulsar::ConsumerConfiguration conf;
  conf.setConsumerType(shared ? pulsar::ConsumerShared : pulsar::ConsumerExclusive);
  conf.setSubscriptionInitialPosition(pulsar::InitialPositionEarliest);
  conf.setReceiverQueueSize(static_cast<int>(env_n("PREFETCH", 1000)));
  conf.setMessageListener([&sink](pulsar::Consumer& cons, const pulsar::Message& m) {
    sink.record(m.getData(), m.getLength());
    cons.acknowledgeAsync(m.getMessageId(), [](pulsar::Result) {});
  });
  pulsar::Consumer cons;
  if (auto r = c.subscribe(topic, sub, conf, cons); r != pulsar::ResultOk) {
    std::cerr << "pulsar subscribe: " << pulsar::strResult(r) << "\n";
    std::exit(2);
  }
  return cons;
}
std::uint64_t produce(pulsar::Client& c, const std::string& topic, const Plan& plan, std::uint64_t producers) {
  std::atomic<std::uint64_t> errors{0};
  std::vector<std::thread> ts;
  for (std::uint64_t p = 0; p < producers; ++p)
    ts.emplace_back([&] {
      pulsar::ProducerConfiguration pc;
      pc.setBatchingEnabled(true);
      pc.setBatchingMaxPublishDelayMs(2);  // same 2 ms linger as the Kafka producer
      pc.setMaxPendingMessages(static_cast<int>(plan.window));
      pc.setBlockIfQueueFull(true);
      pulsar::Producer prod;
      if (auto r = c.createProducer(topic, pc, prod); r != pulsar::ResultOk) {
        std::cerr << "pulsar producer: " << pulsar::strResult(r) << "\n";
        std::exit(2);
      }
      Sem win(static_cast<std::ptrdiff_t>(plan.window));
      paced(plan, producers, [&](std::uint64_t) {
        win.acquire();
        auto pl = payload(plan.size);
        prod.sendAsync(pulsar::MessageBuilder().setContent(pl.data(), pl.size()).build(), [&win, &errors](pulsar::Result r, const pulsar::MessageId&) {
          if (r != pulsar::ResultOk) errors.fetch_add(1);
          win.release();
        });
      });
      prod.flush();
      for (std::size_t k = 0; k < plan.window; ++k) win.acquire();  // all acknowledged
      prod.close();
    });
  for (auto& t : ts) t.join();
  return errors.load();
}
}  // namespace pul
#endif

}  // namespace

int main(int argc, char** argv) {
  if (argc < 4) {
    std::cerr << "usage: brokerbench <kafka|redpanda|nats-core|nats-js|rstratix|rabbitmq|pulsar> <events|jobs> <throughput|latency>\n";
    return 2;
  }
  std::string broker = argv[1], workload = argv[2], mode = argv[3];
  bool latency_mode = mode == "latency";
  Plan plan;
  plan.rate = latency_mode ? env_n("R", 10000) : 0;
  plan.total = latency_mode ? plan.rate * env_n("T", 5) : env_n("N", 200000);
  plan.window = env_n("W", 1000);
  plan.size = env_n("SIZE", 256);
  // Unconfirmed messages per producer: W, but at most WINDOW_BYTES (16 MiB) of payload, so
  // large messages do not put hundreds of MiB in flight (same rule for every broker).
  plan.window = std::max<std::size_t>(1, std::min<std::size_t>(plan.window, env_n("WINDOW_BYTES", 16ull << 20) / std::max<std::size_t>(plan.size, 1)));
  std::mt19937_64 rng(std::random_device{}());
  auto run = std::format("{:012x}", rng() & 0xffffffffffffull);
  bool jobs = workload == "jobs";
  // P producers; C subscribers (events: each gets every message) or workers (jobs)
  std::uint64_t producers = std::max<std::uint64_t>(1, env_n("P", jobs ? 4 : 1));
  std::uint64_t consumers = std::max<std::uint64_t>(1, env_n("C", jobs ? 4 : 2));
  // Each producer sends total/producers: round the total down so every counted message is
  // actually sent (18,750 over 4 producers would otherwise wait forever for the last 2).
  plan.total -= plan.total % producers;
  std::uint64_t expect = jobs ? plan.total : plan.total * consumers;
  Sink sink;
  sink.lat.reserve(expect + 1024);  // no reallocation (and no copy under the lock) while measuring
  sink.slow_us = env_n("SLOW_US", 0);
  sink.ids = plan.total + 1024;
  sink.copies = std::make_unique<std::atomic<std::uint8_t>[]>(sink.ids);
  bool kafka_like = broker == "kafka" || broker == "redpanda";

  // ---- consumers first
  std::vector<std::unique_ptr<kafka::Consumer>> kcons;
  std::vector<natsConnection*> ncore;
  std::vector<natsSubscription*> nsubs;
  std::unique_ptr<nats::JS> js_admin;
  std::unique_ptr<nats::PullWorkers> npull;
  std::vector<std::unique_ptr<nats::PullWorkers>> npulls;
  std::vector<std::unique_ptr<rstratix::client::Client>> rcons;
  std::vector<std::shared_ptr<rstratix::client::Client::AckBatcher>> ackers;
  std::vector<std::unique_ptr<rsx::Reader>> rreaders;
  std::unique_ptr<rstratix::client::Client> radmin;
  std::string topic = (jobs ? "jobs-" : "ev-") + run, subject = (jobs ? "jobs." : "ev.") + run, queue = "jobs" + run;
  bool rsx_batch = env_n("RSX_BATCH", 1) != 0;
  std::uint64_t publish_errors = 0;  // nacked / failed publishes reported by the client
#ifdef BB_RABBITMQ
  std::unique_ptr<rmq::Conn> rmq_admin;
  std::vector<std::string> rmq_queues;
  std::vector<std::unique_ptr<rmq::Consumer>> rmq_cons;
#endif
#ifdef BB_PULSAR
  std::unique_ptr<pulsar::Client> pclient;
  std::vector<pulsar::Consumer> pcons;
#endif

  if (kafka_like) {
    kafka::admin_topic(topic, jobs ? 8 : 1, true);
    for (std::uint64_t i = 0; i < consumers; ++i) kcons.push_back(std::make_unique<kafka::Consumer>(topic, jobs ? "workers-" + run : std::format("g{}-{}", i, run), sink));
  } else if (broker == "nats-core") {
    for (std::uint64_t i = 0; i < consumers; ++i) {
      auto* nc = nats::connect();
      natsSubscription* s = nullptr;
      natsConnection_Subscribe(&s, nc, subject.c_str(), nats::on_msg, &sink);
      natsSubscription_SetPendingLimits(s, -1, -1);
      ncore.push_back(nc);
      nsubs.push_back(s);
    }
  } else if (broker == "nats-js") {
    js_admin = std::make_unique<nats::JS>();
    nats::add_stream(js_admin->js, (jobs ? "JOB" : "EV") + run, subject, jobs);
    if (jobs) npull = std::make_unique<nats::PullWorkers>(subject, "workers", true, sink, static_cast<int>(consumers));
    else
      for (std::uint64_t i = 0; i < consumers; ++i) npulls.push_back(std::make_unique<nats::PullWorkers>(subject, std::format("g{}", i), false, sink, 1));
  } else if (broker == "rstratix") {
    radmin = rsx::connect("bench-admin");
    if (jobs) {
      // RSX_SHARDS: shards of the queue (Kafka/Redpanda use an 8-partition topic here)
      rsx::create(radmin, "queue", {{"name", queue}, {"shards", env_n("RSX_SHARDS", 1)}});
      for (std::uint64_t i = 0; i < env_n("RSX_CONSUMERS", consumers); ++i) {
        auto c = rsx::connect("bench-worker");
        auto acker = c->ack_batcher(queue);
        acker->linger(std::chrono::microseconds(env_n("RSX_LINGER_US", 0)));
        auto* cp = c.get();
        (void)c->consume(queue, static_cast<std::uint32_t>(env_n("RSX_PREFETCH", 500)), [&sink, acker, cp, rsx_batch, queue](rstratix::client::Delivery d) {
          sink.record(d.msg.payload.data(), d.msg.payload.size());
          if (rsx_batch) acker->ack(d.tag);
          else (void)cp->ack(queue, d.tag);
        });
        ackers.push_back(acker);
        rcons.push_back(std::move(c));
      }
    } else if (copies() > 1) {
      rsx::create(radmin, "stream", {{"name", "ev" + run}, {"storage", "file"}, {"partitions", 1}});
      for (std::uint64_t i = 0; i < consumers; ++i) rreaders.push_back(std::make_unique<rsx::Reader>("ev" + run, sink));
    } else {
      // RSX_PARTITIONS: partitions of the capturing stream (default 1, like the Kafka topic here)
      (void)radmin->admin({{"op", "stream.create"}, {"config", {{"name", "ev" + run}, {"subjects", {subject}}, {"storage", "file"}, {"partitions", env_n("RSX_PARTITIONS", 1)}}}});
      for (std::uint64_t i = 0; i < consumers; ++i) {
        auto c = rsx::connect("bench-sub");
        (void)c->subscribe(subject, [&sink](rstratix::Message m) { sink.record(m.payload.data(), m.payload.size()); });
        (void)c->flush();
        rcons.push_back(std::move(c));
      }
    }
#ifdef BB_RABBITMQ
  } else if (broker == "rabbitmq") {
    rmq_admin = std::make_unique<rmq::Conn>();
    if (jobs) rmq::declare_queue(*rmq_admin, queue);
    else {
      for (std::uint64_t i = 0; i < consumers; ++i) rmq_queues.push_back(std::format("ev{}-{}", run, i));
      rmq::declare_fanout(*rmq_admin, "ev" + run, rmq_queues);
    }
    for (std::uint64_t i = 0; i < consumers; ++i)
      rmq_cons.push_back(std::make_unique<rmq::Consumer>(jobs ? queue : rmq_queues[i], static_cast<std::uint16_t>(env_n("PREFETCH", 500)), sink));
#endif
#ifdef BB_PULSAR
  } else if (broker == "pulsar") {
    pclient = std::make_unique<pulsar::Client>(pul::client());
    for (std::uint64_t i = 0; i < consumers; ++i) pcons.push_back(pul::subscribe(*pclient, topic, jobs ? "workers" : std::format("g{}", i), jobs, sink));
#endif
  } else {
    std::cerr << "unknown broker " << broker << " (rabbitmq/pulsar need the client library at build time)\n";
    return 2;
  }
  std::this_thread::sleep_for(kafka_like ? 6000ms : 500ms);  // Kafka consumer-group assignment

  // ---- produce
  auto t0 = std::chrono::steady_clock::now();
  sink.t0_us = now_us();
  if (kafka_like) {
    publish_errors = kafka::produce(topic, plan, producers);
  } else if (broker == "nats-core") {
    std::vector<std::thread> ts;
    for (std::uint64_t p = 0; p < producers; ++p)
      ts.emplace_back([&] {
        auto* nc = nats::connect();
        paced(plan, producers, [&](std::uint64_t) {
          auto pl = payload(plan.size);
          natsConnection_Publish(nc, subject.c_str(), pl.data(), static_cast<int>(pl.size()));
        });
        natsConnection_Flush(nc);
        natsConnection_Destroy(nc);
      });
    for (auto& t : ts) t.join();
#ifdef BB_RABBITMQ
  } else if (broker == "rabbitmq") {
    publish_errors = jobs ? rmq::produce("", queue, plan, producers) : rmq::produce("ev" + run, "", plan, producers);
#endif
#ifdef BB_PULSAR
  } else if (broker == "pulsar") {
    publish_errors = pul::produce(*pclient, topic, plan, producers);
#endif
  } else if (broker == "nats-js") {
    std::vector<std::thread> ts;
    for (std::uint64_t p = 0; p < producers; ++p)
      ts.emplace_back([&] {
        nats::JS j(plan.window);  // async publish window = W unacknowledged
        paced(plan, producers, [&](std::uint64_t) {
          auto pl = payload(plan.size);
          js_PublishAsync(j.js, subject.c_str(), pl.data(), static_cast<int>(pl.size()), nullptr);
        });
        js_PublishAsyncComplete(j.js, nullptr);
        publish_errors = nats::g_js_errors.load();
      });
    for (auto& t : ts) t.join();
  } else {  // rstratix
    std::vector<std::thread> ts;
    for (std::uint64_t p = 0; p < producers; ++p)
      ts.emplace_back([&] {
        auto c = rsx::connect("bench-pub");
        Sem win(static_cast<std::ptrdiff_t>(plan.window));
        if (!jobs && copies() > 1) {
          auto prod = c->stream_producer("ev" + run, 1000, env_n("RSX_INFLIGHT", 4));
          prod->linger(std::chrono::microseconds(env_n("RSX_LINGER_US", 0)));
          paced(plan, producers, [&](std::uint64_t) {
            win.acquire();
            rstratix::Message m;
            m.subject = subject;
            m.payload = payload(plan.size);
            prod->publish(std::move(m), [&](rstratix::Result<rstratix::proto::PubAckBody::StreamAck> r) {
              if (!r) rsx::g_errors.fetch_add(1);
              win.release();
            });
          });
        } else if (!jobs && rsx_batch) {  // events: adaptive subject batching (PUB_MULTI)
          auto prod = c->event_producer(1000, env_n("RSX_INFLIGHT", 4));
          prod->linger(std::chrono::microseconds(env_n("RSX_LINGER_US", 0)));
          paced(plan, producers, [&](std::uint64_t) {
            win.acquire();
            rstratix::Message m;
            m.subject = subject;
            m.payload = payload(plan.size);
            prod->publish(std::move(m), [&win](rstratix::Result<std::uint32_t>) { win.release(); });
          });
        } else if (jobs && rsx_batch) {
          auto prod = c->queue_producer(queue, 1000, env_n("RSX_INFLIGHT", 4));
          prod->linger(std::chrono::microseconds(env_n("RSX_LINGER_US", 0)));
          paced(plan, producers, [&](std::uint64_t) {
            win.acquire();
            rstratix::Message m;
            m.subject = queue;
            m.payload = payload(plan.size);
            prod->publish(std::move(m), [&win](rstratix::Result<std::uint64_t> r) {
              if (!r) rsx::g_errors.fetch_add(1);
              win.release();
            });
          });
        } else {
          paced(plan, producers, [&](std::uint64_t) {
            win.acquire();
            rstratix::Message m;
            m.subject = jobs ? queue : subject;
            m.payload = payload(plan.size);
            std::string body;
            rstratix::Writer w(body);
            if (jobs) w.str(queue);
            rstratix::encode_message(w, m);
            c->call_async(jobs ? rstratix::proto::Op::PUB_QUEUE : rstratix::proto::Op::PUB, body,
                          [&win](rstratix::Result<std::string>) { win.release(); });
          });
        }
        for (std::size_t k = 0; k < plan.window; ++k) win.acquire();  // all acknowledged
      });
    for (auto& t : ts) t.join();
    publish_errors = rsx::g_errors.load();
  }
  auto produce_s = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
  bool complete = wait_for(sink.got, expect, 120);
  auto total_s = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
  std::vector<std::uint32_t> lat;
  {
    std::lock_guard lk(sink.mu);
    lat = sink.lat;
  }
  std::cout << "RESULT "
            << json::serialize(json::object{{"broker", broker},
                                            {"workload", workload},
                                            {"mode", mode},
                                            {"messages", plan.total},
                                            {"producers", producers},
                                            {"subscribers", consumers},
                                            {"payload_bytes", plan.size},
                                            {"window", plan.window},
                                            {"copies", copies()},
                                            {"lost", [&] {
                                              std::uint64_t want = jobs ? 1 : consumers, lost = 0;
                                              for (std::uint64_t i = 0; i < plan.total; ++i) {
                                                auto c = sink.copies[i].load();
                                                if (c < want) lost += want - c;
                                              }
                                              return lost;
                                            }()},
                                            {"duplicates", [&] {
                                              std::uint64_t want = jobs ? 1 : consumers, dup = 0;
                                              for (std::uint64_t i = 0; i < plan.total; ++i) {
                                                auto c = sink.copies[i].load();
                                                if (c > want) dup += c - want;
                                              }
                                              return dup;
                                            }()},
                                            {"publish_errors", publish_errors},
                                            {"delivered", sink.got.load()},
                                            {"expected", expect},
                                            {"complete", complete},
                                            {"produce_rate_per_s", static_cast<double>(plan.total) / produce_s},
                                            {"end_to_end_rate_per_s", static_cast<double>(plan.total) / total_s},
                                            {"latency", pct(lat)},
                                            {"slow_samples", [&] {
                                              json::array a;
                                              std::lock_guard lk(sink.mu);
                                              for (auto [t, d] : sink.slow) a.push_back(json::array{t, d});
                                              return a;
                                            }()},
                                            {"harness", "c++"}})
            << std::endl;

  // ---- tear down and delete this run's topic / stream / queue
  kcons.clear();
  rreaders.clear();
  for (auto* s : nsubs) natsSubscription_Destroy(s);
  for (auto* nc : ncore) natsConnection_Destroy(nc);
  npull.reset();
  npulls.clear();
  if (kafka_like) kafka::admin_topic(topic, 0, false);
  if (js_admin) {
    jsErrCode jerr = static_cast<jsErrCode>(0);
    js_DeleteStream(js_admin->js, ((jobs ? "JOB" : "EV") + run).c_str(), nullptr, &jerr);
    js_admin.reset();
  }
  if (radmin) {
    if (jobs) (void)radmin->admin({{"op", "queue.delete"}, {"name", queue}});
    else (void)radmin->admin({{"op", "stream.delete"}, {"name", "ev" + run}});
  }
#ifdef BB_RABBITMQ
  rmq_cons.clear();
  if (rmq_admin) {
    if (jobs) amqp_queue_delete(rmq_admin->c, 1, amqp_cstring_bytes(queue.c_str()), 0, 0);
    for (auto& q : rmq_queues) amqp_queue_delete(rmq_admin->c, 1, amqp_cstring_bytes(q.c_str()), 0, 0);
    if (!jobs) amqp_exchange_delete(rmq_admin->c, 1, amqp_cstring_bytes(("ev" + run).c_str()), 0);
    rmq_admin.reset();
  }
#endif
#ifdef BB_PULSAR
  for (auto& c : pcons) c.unsubscribe();
  pcons.clear();
  if (pclient) pclient->close();
#endif
  ackers.clear();
  rcons.clear();
  radmin.reset();
  return 0;
}
