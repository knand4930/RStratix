// brokerbench: neutral single-node broker benchmark, each broker through its own client.
//
//   brokerbench <broker> <workload> <mode>
//     broker:   kafka | redpanda (librdkafka) | nats-core | nats-js (nats.c) | rstratix (C++ client)
//     workload: events (1 producer -> 2 independent subscribers; each receives every message)
//               jobs   (4 producers -> durable queue -> 4 competing workers, acknowledged)
//     mode:     throughput (N messages, pipelined, W unacknowledged per producer) |
//               latency    (fixed rate R msg/s for T seconds)
//   env: N (200000), W (1000), R (10000), T (5), SIZE (256), KAFKA (host:port),
//        NATS (nats://host:port), RSTRATIX_URL (host:port), RSTRATIX_TOKEN,
//        RSX_BATCH (1: queue jobs use the batching producer/acker), RSX_INFLIGHT (4)
//
// Every payload starts with its send time (µs since the epoch); delivery latency is
// measured at the consumer. Prints one line: RESULT {json}.
#include <nats.h>
#include <rdkafka.h>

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
    auto* nt = rd_kafka_NewTopic_new(topic.c_str(), partitions, 1, err, sizeof err);
    rd_kafka_CreateTopics(rk, &nt, 1, nullptr, q);
    rd_kafka_NewTopic_destroy(nt);
  } else {
    auto* dt = rd_kafka_DeleteTopic_new(topic.c_str());
    rd_kafka_DeleteTopics(rk, &dt, 1, nullptr, q);
    rd_kafka_DeleteTopic_destroy(dt);
  }
  if (auto* ev = rd_kafka_queue_poll(q, 15000)) rd_kafka_event_destroy(ev);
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
void dr_cb(rd_kafka_t*, const rd_kafka_message_t* m, void*) { static_cast<Sem*>(m->_private)->release(); }
void produce(const std::string& topic, const Plan& plan, std::uint64_t producers) {
  char err[512];
  auto* c = conf({{"acks", "all"}, {"linger.ms", "2"}, {"batch.size", "262144"}, {"compression.type", "none"},
                  {"queue.buffering.max.messages", "1000000"}});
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
        while (rd_kafka_producev(rk, RD_KAFKA_V_TOPIC(topic.c_str()), RD_KAFKA_V_VALUE(pl.data(), pl.size()),
                                 RD_KAFKA_V_KEY(key.data(), key.size()), RD_KAFKA_V_MSGFLAGS(RD_KAFKA_MSG_F_COPY),
                                 RD_KAFKA_V_OPAQUE(win), RD_KAFKA_V_END) == RD_KAFKA_RESP_ERR__QUEUE_FULL)
          std::this_thread::sleep_for(100us);
      });
      for (std::size_t k = 0; k < plan.window; ++k) win->acquire();  // all acknowledged
      for (std::size_t k = 0; k < plan.window; ++k) win->release();
    });
  for (auto& t : ts) t.join();
  rd_kafka_flush(rk, 30000);
  done = true;
  poller.join();
  rd_kafka_destroy(rk);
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
      ts.emplace_back([this, sub, ack, &sink] {
        while (!stop) {
          natsMsgList list{};
          jsErrCode e = static_cast<jsErrCode>(0);
          if (natsSubscription_Fetch(&list, sub, 500, 200, &e) == NATS_OK) {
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
std::unique_ptr<client::Client> connect(const std::string& name) {
  client::Options o;
  auto url = env_s("RSTRATIX_URL", "127.0.0.1:7420");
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
std::string encode(const Message& m) {
  std::string b;
  Writer w(b);
  encode_message(w, m);
  return b;
}
}  // namespace rsx

}  // namespace

int main(int argc, char** argv) {
  if (argc < 4) {
    std::cerr << "usage: brokerbench <kafka|redpanda|nats-core|nats-js|rstratix> <events|jobs> <throughput|latency>\n";
    return 2;
  }
  std::string broker = argv[1], workload = argv[2], mode = argv[3];
  bool latency_mode = mode == "latency";
  Plan plan;
  plan.rate = latency_mode ? env_n("R", 10000) : 0;
  plan.total = latency_mode ? plan.rate * env_n("T", 5) : env_n("N", 200000);
  plan.window = env_n("W", 1000);
  plan.size = env_n("SIZE", 256);
  std::mt19937_64 rng(std::random_device{}());
  auto run = std::format("{:012x}", rng() & 0xffffffffffffull);
  bool jobs = workload == "jobs";
  // P producers; C subscribers (events: each gets every message) or workers (jobs)
  std::uint64_t producers = std::max<std::uint64_t>(1, env_n("P", jobs ? 4 : 1));
  std::uint64_t consumers = std::max<std::uint64_t>(1, env_n("C", jobs ? 4 : 2));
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
  std::unique_ptr<rstratix::client::Client> radmin;
  std::string topic = (jobs ? "jobs-" : "ev-") + run, subject = (jobs ? "jobs." : "ev.") + run, queue = "jobs" + run;
  bool rsx_batch = env_n("RSX_BATCH", 1) != 0;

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
      (void)radmin->admin({{"op", "queue.create"}, {"config", {{"name", queue}, {"shards", env_n("RSX_SHARDS", 1)}}}});
      for (std::uint64_t i = 0; i < env_n("RSX_CONSUMERS", consumers); ++i) {
        auto c = rsx::connect("bench-worker");
        auto acker = c->ack_batcher(queue);
        auto* cp = c.get();
        (void)c->consume(queue, static_cast<std::uint32_t>(env_n("RSX_PREFETCH", 500)), [&sink, acker, cp, rsx_batch, queue](rstratix::client::Delivery d) {
          sink.record(d.msg.payload.data(), d.msg.payload.size());
          if (rsx_batch) acker->ack(d.tag);
          else (void)cp->ack(queue, d.tag);
        });
        ackers.push_back(acker);
        rcons.push_back(std::move(c));
      }
    } else {
      (void)radmin->admin({{"op", "stream.create"}, {"config", {{"name", "ev" + run}, {"subjects", {subject}}, {"storage", "file"}}}});
      for (std::uint64_t i = 0; i < consumers; ++i) {
        auto c = rsx::connect("bench-sub");
        (void)c->subscribe(subject, [&sink](rstratix::Message m) { sink.record(m.payload.data(), m.payload.size()); });
        (void)c->flush();
        rcons.push_back(std::move(c));
      }
    }
  } else {
    std::cerr << "unknown broker " << broker << "\n";
    return 2;
  }
  std::this_thread::sleep_for(kafka_like ? 6000ms : 500ms);  // Kafka consumer-group assignment

  // ---- produce
  auto t0 = std::chrono::steady_clock::now();
  sink.t0_us = now_us();
  if (kafka_like) {
    kafka::produce(topic, plan, producers);
  } else if (broker == "nats-core") {
    auto* nc = nats::connect();
    paced(plan, 1, [&](std::uint64_t) {
      auto p = payload(plan.size);
      natsConnection_Publish(nc, subject.c_str(), p.data(), static_cast<int>(p.size()));
    });
    natsConnection_Flush(nc);
    natsConnection_Destroy(nc);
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
      });
    for (auto& t : ts) t.join();
  } else {  // rstratix
    std::vector<std::thread> ts;
    for (std::uint64_t p = 0; p < producers; ++p)
      ts.emplace_back([&] {
        auto c = rsx::connect("bench-pub");
        Sem win(static_cast<std::ptrdiff_t>(plan.window));
        if (!jobs && rsx_batch) {  // events: adaptive subject batching (PUB_MULTI)
          auto prod = c->event_producer(1000, env_n("RSX_INFLIGHT", 4));
          paced(plan, producers, [&](std::uint64_t) {
            win.acquire();
            rstratix::Message m;
            m.subject = subject;
            m.payload = payload(plan.size);
            prod->publish(std::move(m), [&win](rstratix::Result<std::uint32_t>) { win.release(); });
          });
        } else if (jobs && rsx_batch) {
          auto prod = c->queue_producer(queue, 1000, env_n("RSX_INFLIGHT", 4));
          paced(plan, producers, [&](std::uint64_t) {
            win.acquire();
            rstratix::Message m;
            m.subject = queue;
            m.payload = payload(plan.size);
            prod->publish(std::move(m), [&win](rstratix::Result<std::uint64_t>) { win.release(); });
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
  ackers.clear();
  rcons.clear();
  radmin.reset();
  return 0;
}
