#include <map>
#include <mutex>
#include <set>

#include "rstratix/broker/queue.hpp"
#include "rstratix/common/clock.hpp"
#include "test.hpp"

using namespace rstratix;

namespace {
storage::LogConfig lc() {
  storage::LogConfig c;
  c.fsync = FsyncPolicy::never;
  c.segment_bytes = 64 * 1024;
  return c;
}
QueueConfig qc(std::string name, bool durable = false) {
  QueueConfig c;
  c.name = std::move(name);
  c.durable = durable;
  return c;
}
Message m(std::string p, std::uint8_t prio = 0) {
  Message x;
  x.subject = "q";
  x.payload = std::move(p);
  x.priority = prio;
  return x;
}
struct Sink {
  std::mutex mu;
  std::vector<Delivery> got;
  DeliverFn fn() {
    return [this](Delivery d) {
      std::lock_guard lk(mu);
      got.push_back(std::move(d));
    };
  }
  std::size_t size() {
    std::lock_guard lk(mu);
    return got.size();
  }
  Delivery at(std::size_t i) {
    std::lock_guard lk(mu);
    return got.at(i);
  }
};
}  // namespace

TEST("queue/competing consumers with prefetch and ack") {
  rtest::TempDir d;
  auto q = REQUIRE_OK(Queue::open(qc("work"), d.path, lc()));
  Sink a, b;
  q->add_consumer(1, 2, a.fn());
  q->add_consumer(2, 2, b.fn());
  for (int i = 0; i < 10; ++i) REQUIRE_OK(q->publish(m(std::to_string(i))));
  CHECK_EQ(a.size(), 2u);  // credit-limited
  CHECK_EQ(b.size(), 2u);
  CHECK_EQ(q->depth(), 6u);
  REQUIRE_OK(q->ack(a.at(0).tag));
  CHECK_EQ(a.size(), 3u);  // ack frees credit -> next message flows
  CHECK(!q->ack(a.at(0).tag));  // double ack rejected
}

TEST("queue/nack requeue, max deliveries, dead letter") {
  rtest::TempDir d;
  auto cfg = qc("jobs");
  cfg.max_deliveries = 3;
  auto q = REQUIRE_OK(Queue::open(cfg, d.path, lc()));
  std::vector<std::pair<Message, std::string>> dead;
  q->set_dead_letter([&](const QueueConfig&, Message msg, const std::string& why) { dead.emplace_back(msg, why); });
  Sink s;
  q->add_consumer(1, 1, s.fn());
  REQUIRE_OK(q->publish(m("poison")));
  for (int i = 0; i < 3; ++i) {
    CHECK_EQ(s.size(), static_cast<std::size_t>(i + 1));
    CHECK_EQ(s.at(i).delivery_count, static_cast<std::uint32_t>(i + 1));
    CHECK_EQ(s.at(i).redelivered, i > 0);
    REQUIRE_OK(q->nack(s.at(i).tag, true));
  }
  CHECK_EQ(dead.size(), 1u);
  CHECK_EQ(dead[0].second, "max_deliveries");
  CHECK_EQ(*dead[0].first.header("x-death-queue"), "jobs");
  CHECK_EQ(q->depth(), 0u);
  REQUIRE_OK(q->publish(m("reject-me")));
  REQUIRE_OK(q->nack(s.at(3).tag, false));
  CHECK_EQ(dead.size(), 2u);
  CHECK_EQ(dead[1].second, "rejected");
}

TEST("queue/priority ordering") {
  rtest::TempDir d;
  auto cfg = qc("prio");
  cfg.max_priority = 9;
  auto q = REQUIRE_OK(Queue::open(cfg, d.path, lc()));
  REQUIRE_OK(q->publish(m("low", 1)));
  REQUIRE_OK(q->publish(m("high", 9)));
  REQUIRE_OK(q->publish(m("mid", 5)));
  REQUIRE_OK(q->publish(m("clamped", 200)));
  auto got = q->pull(1, 10);
  CHECK_EQ(got.size(), 4u);
  CHECK_EQ(got[0].message().payload, "high");
  CHECK_EQ(got[1].message().payload, "clamped");
  CHECK_EQ(got[2].message().payload, "mid");
  CHECK_EQ(got[3].message().payload, "low");
}

TEST("queue/delayed delivery and ttl expiry") {
  rtest::TempDir d;
  auto cfg = qc("timed");
  cfg.message_ttl_ms = 50;
  auto q = REQUIRE_OK(Queue::open(cfg, d.path, lc()));
  std::vector<std::string> dead;
  q->set_dead_letter([&](const QueueConfig&, Message, const std::string& why) { dead.push_back(why); });
  auto later = m("later");
  later.deliver_at_ms = now_ms() + 80;
  later.expires_at_ms = now_ms() + 10'000;
  REQUIRE_OK(q->publish(later));
  REQUIRE_OK(q->publish(m("expires")));
  CHECK(q->pull(1, 10).empty() == false);  // "expires" is still live
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  REQUIRE_OK(q->publish(m("expires2")));
  std::this_thread::sleep_for(std::chrono::milliseconds(60));
  q->tick(now_ms());
  auto got = q->pull(1, 10);
  CHECK_EQ(got.size(), 1u);
  CHECK_EQ(got[0].message().payload, "later");
  CHECK_EQ(dead.size(), 1u);
  CHECK_EQ(dead[0], "expired");
}

TEST("queue/ack wait timeout redelivers with backoff") {
  rtest::TempDir d;
  auto cfg = qc("slow");
  cfg.ack_wait_ms = 30;
  cfg.backoff = "fixed";
  cfg.backoff_params = {{"delay_ms", 40}};
  auto q = REQUIRE_OK(Queue::open(cfg, d.path, lc()));
  Sink s;
  q->add_consumer(1, 0, s.fn());
  REQUIRE_OK(q->publish(m("x")));
  CHECK_EQ(s.size(), 1u);
  auto t0 = now_ms();
  CHECK(rtest::eventually([&] {
    q->tick(now_ms());
    return s.size() == 2;
  }));
  CHECK(now_ms() - t0 >= 60);  // ack_wait + backoff
  CHECK(s.at(1).redelivered);
  REQUIRE_OK(q->in_progress(s.at(1).tag));
  REQUIRE_OK(q->term(s.at(1).tag));
  CHECK_EQ(q->depth(), 0u);
}

TEST("queue/consumer cancel returns unacked messages") {
  rtest::TempDir d;
  auto q = REQUIRE_OK(Queue::open(qc("c"), d.path, lc()));
  Sink a, b;
  auto ca = q->add_consumer(1, 5, a.fn());
  for (int i = 0; i < 3; ++i) REQUIRE_OK(q->publish(m(std::to_string(i))));
  CHECK_EQ(a.size(), 3u);
  q->add_consumer(2, 5, b.fn());
  q->remove_consumer(ca);
  CHECK_EQ(b.size(), 3u);
  CHECK_EQ(b.at(0).message().payload, "0");  // original order preserved
  CHECK(b.at(0).redelivered);
}

TEST("queue/max length overflow policies") {
  rtest::TempDir d;
  auto cfg = qc("bounded");
  cfg.max_length = 3;
  auto q = REQUIRE_OK(Queue::open(cfg, d.path, lc()));
  for (int i = 0; i < 5; ++i) REQUIRE_OK(q->publish(m(std::to_string(i))));
  auto got = q->pull(1, 10);
  CHECK_EQ(got.size(), 3u);
  CHECK_EQ(got[0].message().payload, "2");  // drop_head discarded 0 and 1
  cfg.name = "bounded2";
  cfg.overflow = Overflow::reject_publish;
  rtest::TempDir d2;
  auto q2 = REQUIRE_OK(Queue::open(cfg, d2.path, lc()));
  for (int i = 0; i < 3; ++i) REQUIRE_OK(q2->publish(m("x")));
  auto r = q2->publish(m("y"));
  CHECK(!r);
  CHECK(r.error().code == Errc::rejected);
}

TEST("queue/key_shared keeps a key on one consumer") {
  rtest::TempDir d;
  auto cfg = qc("ks");
  cfg.dispatch = "key_shared";
  auto q = REQUIRE_OK(Queue::open(cfg, d.path, lc()));
  Sink a, b;
  q->add_consumer(1, 0, a.fn());
  q->add_consumer(2, 0, b.fn());
  for (int i = 0; i < 40; ++i) {
    auto x = m(std::to_string(i));
    x.key = "k" + std::to_string(i % 4);
    REQUIRE_OK(q->publish(x));
  }
  CHECK_EQ(a.size() + b.size(), 40u);
  std::map<std::string, std::set<int>> owner;
  for (std::size_t i = 0; i < a.size(); ++i) owner[a.at(i).message().key].insert(1);
  for (std::size_t i = 0; i < b.size(); ++i) owner[b.at(i).message().key].insert(2);
  for (auto& [k, s] : owner) CHECK_EQ(s.size(), 1u);
}

TEST("queue/durable recovery keeps only unacked") {
  rtest::TempDir d;
  std::uint64_t acked_tag;
  {
    auto q = REQUIRE_OK(Queue::open(qc("durable", true), d.path, lc()));
    for (int i = 0; i < 5; ++i) REQUIRE_OK(q->publish(m("m" + std::to_string(i))));
    auto got = q->pull(1, 2);
    acked_tag = got[0].tag;
    REQUIRE_OK(q->ack(got[0].tag));  // m0 acked, m1 in flight (unacked)
    q->flush();
  }
  auto q = REQUIRE_OK(Queue::open(qc("durable", true), d.path, lc()));
  CHECK_EQ(q->depth(), 4u);
  auto got = q->pull(1, 10);
  CHECK_EQ(got.size(), 4u);
  CHECK_EQ(got[0].message().payload, "m1");
  for (auto& g : got) CHECK(g.tag != acked_tag);
  for (auto& g : got) REQUIRE_OK(q->ack(g.tag));
  q->compact();
  auto seq = REQUIRE_OK(q->publish(m("next")));
  CHECK_EQ(seq, 5u);  // sequence continues after recovery
}

TEST("queue/retry state survives restart and compaction") {
  rtest::TempDir d;
  auto cfg = qc("retry", true);
  cfg.max_deliveries = 3;
  {
    auto q = REQUIRE_OK(Queue::open(cfg, d.path, lc()));
    REQUIRE_OK(q->publish(m("poison")));
    REQUIRE_OK(q->publish(m("fine")));
    for (int i = 0; i < 2; ++i) {
      auto got = q->pull(1, 1);
      CHECK_EQ(got.size(), 1u);
      if (got.size() != 1u) return;
      CHECK_EQ(got[0].message().payload, "poison");
      REQUIRE_OK(q->nack(got[0].tag, true, 0));
    }
    q->flush();
  }
  {
    auto q = REQUIRE_OK(Queue::open(cfg, d.path, lc()));
    q->compact();  // rewritten journal must keep the retry record
  }
  auto q = REQUIRE_OK(Queue::open(cfg, d.path, lc()));
  std::vector<std::string> dead;
  q->set_dead_letter([&](const QueueConfig&, Message msg, const std::string&) { dead.push_back(msg.payload); });
  auto got = q->pull(1, 2);
  CHECK_EQ(got.size(), 2u);
  for (auto& g : got) {
    if (g.message().payload == "poison") {
      CHECK_EQ(g.delivery_count, 3u);  // two attempts before the restart, not forgotten
      CHECK(g.redelivered);
      REQUIRE_OK(q->nack(g.tag, true));
    } else {
      CHECK_EQ(g.delivery_count, 1u);
      REQUIRE_OK(q->ack(g.tag));
    }
  }
  CHECK_EQ(dead.size(), 1u);
  CHECK_EQ(q->depth(), 0u);
}

TEST("queue/acks below the compaction floor stay settled after restart") {
  // compact() advances the store start logically; segments below it may remain on disk.
  // Regression: the rewritten journal dropped removals below the floor, so acked
  // messages in a still-present segment came back after a restart.
  rtest::TempDir d;
  auto log = lc();
  log.segment_bytes = 1 << 20;  // everything in one segment: nothing is deleted physically
  {
    auto q = REQUIRE_OK(Queue::open(qc("floor", true), d.path, log));
    for (int i = 0; i < 100; ++i) REQUIRE_OK(q->publish(m("m" + std::to_string(i))));
    auto got = q->pull(1, 60);
    for (auto& g : got) REQUIRE_OK(q->ack(g.tag));
    q->compact();
    q->compact();  // a second rewrite must keep the floor too
  }
  auto q = REQUIRE_OK(Queue::open(qc("floor", true), d.path, log));
  CHECK_EQ(q->depth(), 40u);
  auto got = q->pull(1, 100);
  CHECK_EQ(got.size(), 40u);
  if (!got.empty()) CHECK_EQ(got[0].message().payload, "m60");
  CHECK_EQ(REQUIRE_OK(q->publish(m("next"))), 100u);
}

TEST("queue/lazy durable queue serves payloads from disk") {
  rtest::TempDir d;
  auto cfg = qc("lazy", true);
  cfg.lazy = true;
  auto q = REQUIRE_OK(Queue::open(cfg, d.path, lc()));
  for (int i = 0; i < 100; ++i) REQUIRE_OK(q->publish(m(std::string(100, 'a' + i % 26))));
  auto got = q->pull(1, 100);
  CHECK_EQ(got.size(), 100u);
  CHECK_EQ(got[27].message().payload, std::string(100, 'b'));
}

TEST("queue/deduplication window") {
  rtest::TempDir d;
  auto cfg = qc("dedup");
  cfg.dedup_window_ms = 60'000;
  auto q = REQUIRE_OK(Queue::open(cfg, d.path, lc()));
  auto x = m("once");
  x.msg_id = "abc";
  auto s1 = REQUIRE_OK(q->publish(x));
  auto s2 = REQUIRE_OK(q->publish(x));
  CHECK_EQ(s1, s2);
  CHECK_EQ(q->depth(), 1u);
}

TEST("queue/publish_batch: one store write, per-message results, dedup, overflow, admission") {
  rtest::TempDir d;
  auto cfg = qc("batch", true);
  cfg.dedup_window_ms = 60'000;
  cfg.max_length = 6;
  cfg.overflow = Overflow::reject_publish;
  auto q = REQUIRE_OK(Queue::open(cfg, d.path, lc()));
  auto adm = std::make_shared<Admission>();
  adm->max_tasks = 5;  // node-wide limit lower than the queue's
  q->set_admission(adm);
  std::vector<Message> batch;
  for (int i = 0; i < 4; ++i) {
    auto x = m("j" + std::to_string(i));
    x.msg_id = "id" + std::to_string(i);
    batch.push_back(x);
  }
  auto dup = m("dup");
  dup.msg_id = "id1";  // duplicate inside the batch
  batch.push_back(dup);
  auto r = q->publish_batch(std::move(batch));
  CHECK_EQ(r.size(), 5u);
  for (int i = 0; i < 4; ++i) CHECK(r[i].has_value());
  CHECK(r[4].has_value() && *r[4] == *r[1]);  // duplicate resolves to the original
  CHECK_EQ(q->depth(), 4u);
  CHECK_EQ(adm->tasks.load(), 4u);
  // Next batch: 1 accepted (task limit 5), then refused with limit_exceeded.
  std::vector<Message> more{m("a"), m("b"), m("c")};
  more[0].msg_id = "id0";  // duplicate of an earlier batch
  auto r2 = q->publish_batch(std::move(more));
  CHECK(r2[0].has_value() && *r2[0] == *r[0]);
  CHECK(r2[1].has_value());
  CHECK(!r2[2].has_value() && r2[2].error().code == Errc::limit_exceeded);
  CHECK_EQ(q->depth(), 5u);
  // Survives a restart: the batch was written durably.
  q.reset();
  auto q2 = REQUIRE_OK(Queue::open(cfg, d.path, lc()));
  CHECK_EQ(q2->depth(), 5u);
}

TEST("queue/ack_batch: acks many tags, skips unknown or settled ones") {
  rtest::TempDir d;
  auto q = REQUIRE_OK(Queue::open(qc("acks", true), d.path, lc()));
  Sink s;
  q->add_consumer(1, 100, s.fn());
  std::vector<Message> ms;
  for (int i = 0; i < 20; ++i) ms.push_back(m(std::to_string(i)));
  for (auto& r : q->publish_batch(std::move(ms))) CHECK(r.has_value());
  CHECK_EQ(s.size(), 20u);
  std::vector<std::uint64_t> tags;
  for (std::size_t i = 0; i < 15; ++i) tags.push_back(s.at(i).tag);
  tags.push_back(999'999);         // unknown
  tags.push_back(s.at(0).tag);     // repeated
  CHECK_EQ(q->ack_batch(tags), 15u);
  CHECK_EQ(q->ack_batch(tags), 0u);  // idempotent
  q.reset();
  auto q2 = REQUIRE_OK(Queue::open(qc("acks", true), d.path, lc()));
  CHECK_EQ(q2->depth(), 5u);  // the 15 acks were journaled with one write and survive
}
