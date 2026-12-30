#include <algorithm>
#include <array>
#include <condition_variable>
#include <deque>
#include <format>
#include <iostream>
#include <map>
#include <mutex>
#include <queue>
#include <random>
#include <set>
#include <thread>

#include "encrypted.hpp"
#include "rstratix/broker/queue.hpp"
#include "rstratix/client/batch_window.hpp"
#include "rstratix/common/clock.hpp"
#include "rstratix/storage/sync.hpp"
#include "test.hpp"

using namespace rstratix;
using namespace std::chrono_literals;

namespace {
storage::LogConfig lc() {
  storage::LogConfig c;
  c.crypt = rtest::maybe_crypt();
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

TEST("queue/byte budget per consumer bounds unacknowledged payload bytes") {
  rtest::TempDir d;
  auto c = qc("big");
  c.prefetch_bytes = 10'000;
  auto q = REQUIRE_OK(Queue::open(c, d.path, lc()));
  Sink a;
  q->add_consumer(1, 100, a.fn());  // count prefetch is not the limit here
  for (int i = 0; i < 10; ++i) REQUIRE_OK(q->publish(m(std::string(4'000, 'x'))));
  CHECK_EQ(a.size(), 3u);  // the third job reaches the 10,000-byte budget
  REQUIRE_OK(q->ack(a.at(0).tag));
  CHECK_EQ(a.size(), 4u);  // an ack frees budget for one more
  for (std::size_t i = 1; i < a.size(); ++i) REQUIRE_OK(q->ack(a.at(i).tag));
  CHECK(a.size() >= 7u);
  // a single job larger than the whole budget is still delivered, alone
  rtest::TempDir d2;
  auto q2 = REQUIRE_OK(Queue::open(c, d2.path, lc()));
  Sink b;
  q2->add_consumer(1, 100, b.fn());
  for (int i = 0; i < 3; ++i) REQUIRE_OK(q2->publish(m(std::string(50'000, 'y'))));
  CHECK_EQ(b.size(), 1u);
  REQUIRE_OK(q2->ack(b.at(0).tag));
  CHECK_EQ(b.size(), 2u);
}

TEST("queue/nack requeue, max deliveries, dead letter") {
  rtest::TempDir d;
  auto cfg = qc("jobs");
  cfg.max_deliveries = 3;
  auto q = REQUIRE_OK(Queue::open(cfg, d.path, lc()));
  std::vector<std::pair<Message, std::string>> dead;
  q->set_dead_letter([&](const QueueConfig&, Message msg, const std::string& why, std::uint64_t) {
    dead.emplace_back(msg, why);
    return Queue::DeadResult::stored; });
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
  q->set_dead_letter([&](const QueueConfig&, Message, const std::string& why, std::uint64_t) {
    dead.push_back(why);
    return Queue::DeadResult::stored; });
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

TEST("queue/batch acks: one journal write, scattered and neighbouring tags survive a crash with fsync=always") {
  for (auto policy : {FsyncPolicy::interval, FsyncPolicy::always}) {
    rtest::TempDir d, crash;
    auto log = lc();
    log.fsync = policy;
    log.write_ahead_bytes = 64 << 10;
    std::set<std::string> want;
    {
      auto q = REQUIRE_OK(Queue::open(qc("batch", true), d.path, log));
      std::vector<Message> ms;
      for (int i = 0; i < 10'000; ++i) ms.push_back(m("m" + std::to_string(i))), want.insert("m" + std::to_string(i));
      for (auto& r : q->publish_batch(std::move(ms))) CHECK(r.has_value());
      auto got = q->pull(1, 10'000);
      CHECK_EQ(got.size(), 10'000u);
      std::vector<std::uint64_t> tags;
      auto send = [&] {
        storage::DeferScope ds;
        CHECK_EQ(q->ack_batch(tags, 1), tags.size());
        auto t = ds.take();
        CHECK_EQ(t.size(), policy == FsyncPolicy::always ? 1u : 0u);  // one flush for the whole batch
        for (auto& x : t) CHECK_EQ(storage::SyncService::instance().wait(x), 0);
        tags.clear();
      };
      for (std::size_t i = got.size(); i-- > 0;) {  // backwards, with holes: runs of 1 to 6
        if (i % 7 == 3 || (i / 100) % 5 == 4) continue;
        if (i > 9'000 && i % 2) continue;
        tags.push_back(got[i].tag);
        want.erase(got[i].message().payload);
        if (tags.size() == 250) send();
      }
      send();
      for (auto& e : std::filesystem::recursive_directory_iterator(d.path))  // the files as a crash leaves them
        if (e.is_regular_file()) {
          auto to = crash.path / std::filesystem::relative(e.path(), d.path);
          std::filesystem::create_directories(to.parent_path());
          std::filesystem::copy_file(e.path(), to);
        }
    }
    for (auto* dir : {&d, &crash}) {
      auto left_over = want;
      for (int round = 0; round < 3; ++round) {
        auto q = REQUIRE_OK(Queue::open(qc("batch", true), dir->path, log));
        CHECK_EQ(q->depth(), left_over.size());
        std::set<std::string> have;
        auto left = q->pull(1, 20'000);
        for (auto& g : left) have.insert(g.message().payload);
        CHECK(have == left_over);
        // acknowledgements written behind the recovered end of the journal count as well
        if (left.empty()) continue;
        REQUIRE_OK(q->ack(left.front().tag));
        left_over.erase(left.front().message().payload);
      }
    }
  }
}

TEST("queue/a purge over batch acks beyond the memory window leaves nothing behind") {
  rtest::TempDir d;
  auto cfg = qc("over", true);
  cfg.lazy = true;
  cfg.memory_window = 50;
  {
    auto q = REQUIRE_OK(Queue::open(cfg, d.path, lc()));
    for (int i = 0; i < 500; ++i) REQUIRE_OK(q->publish(m("p")));
    std::vector<std::uint64_t> beyond;
    for (std::uint64_t i = 200; i < 220; ++i) beyond.push_back(i);
    q->apply_settle(beyond);  // a range inside the one the purge writes
    CHECK_EQ(q->depth(), 480u);
    q->purge();
    CHECK_EQ(q->depth(), 0u);
  }
  auto q = REQUIRE_OK(Queue::open(cfg, d.path, lc()));
  CHECK_EQ(q->depth(), 0u);
  REQUIRE_OK(q->publish(m("next")));
  CHECK_EQ(q->pull(1, 10).size(), 1u);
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
  q->set_dead_letter([&](const QueueConfig&, Message msg, const std::string&, std::uint64_t) {
    dead.push_back(msg.payload);
    return Queue::DeadResult::stored; });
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

TEST("queue/lazy window: bounded memory, FIFO across refills, depth counts the disk backlog") {
  rtest::TempDir d;
  auto cfg = qc("win", true);
  cfg.lazy = true;
  cfg.memory_window = 100;
  auto q = REQUIRE_OK(Queue::open(cfg, d.path, lc()));
  std::vector<Message> batch;
  for (int i = 0; i < 1000; ++i) batch.push_back(m("w" + std::to_string(i)));
  for (auto& r : q->publish_batch(std::move(batch))) CHECK(r.has_value());
  CHECK_EQ(q->depth(), 1000u);
  auto info = q->info();
  CHECK_EQ(info.at("in_memory").to_number<std::uint64_t>(), 100u);
  CHECK_EQ(info.at("on_disk_backlog").to_number<std::uint64_t>(), 900u);
  CHECK_EQ(info.at("ready").to_number<std::uint64_t>(), 1000u);
  int next = 0;
  bool ordered = true;
  for (int round = 0; round < 100 && next < 1000; ++round) {
    auto got = q->pull(1, 37);
    for (auto& g : got) {
      ordered = ordered && g.message().payload == "w" + std::to_string(next);
      ++next;
      REQUIRE_OK(q->ack(g.tag));
    }
    CHECK(q->info().at("in_memory").to_number<std::uint64_t>() <= 100u);
  }
  CHECK_EQ(next, 1000);
  CHECK(ordered);
  CHECK_EQ(q->depth(), 0u);
}

TEST("queue/lazy window: restart keeps the backlog, acks and retries beyond the window") {
  rtest::TempDir d;
  auto cfg = qc("winr", true);
  cfg.lazy = true;
  cfg.memory_window = 50;
  cfg.max_deliveries = 5;
  std::set<std::string> acked;
  {
    auto q = REQUIRE_OK(Queue::open(cfg, d.path, lc()));
    for (int i = 0; i < 500; ++i) REQUIRE_OK(q->publish(m("r" + std::to_string(i))));
    // ack 120 (the window refills while draining), nack one for a retry record
    for (int k = 0; k < 4; ++k)
      for (auto& g : q->pull(1, 30)) {
        acked.insert(g.message().payload);
        REQUIRE_OK(q->ack(g.tag));
      }
    auto g = q->pull(1, 1);
    CHECK_EQ(g.size(), 1u);
    if (!g.empty()) REQUIRE_OK(q->nack(g[0].tag, true, 0));
    q->compact();
    q->flush();
  }
  {
    // recovery with a small window leaves most of the backlog on disk; acks below it,
    // then a restart with a larger window must agree
    auto q = REQUIRE_OK(Queue::open(cfg, d.path, lc()));
    CHECK_EQ(q->depth(), 380u);
    CHECK_EQ(q->info().at("in_memory").to_number<std::uint64_t>(), 50u);
    for (auto& g : q->pull(1, 10)) {
      if (g.message().payload == "r120") CHECK_EQ(g.delivery_count, 2u);  // retry state kept
      acked.insert(g.message().payload);
      REQUIRE_OK(q->ack(g.tag));
    }
    q->flush();
  }
  cfg.memory_window = 1000;
  auto q = REQUIRE_OK(Queue::open(cfg, d.path, lc()));
  CHECK_EQ(q->depth(), 370u);
  std::set<std::string> rest;
  for (auto& g : q->pull(1, 1000)) rest.insert(g.message().payload);
  CHECK_EQ(rest.size(), 370u);
  for (auto& a : acked) CHECK(!rest.contains(a));
  CHECK_EQ(acked.size() + rest.size(), 500u);
}

TEST("queue/lazy window: purge drops the disk backlog with one record") {
  rtest::TempDir d;
  auto cfg = qc("winp", true);
  cfg.lazy = true;
  cfg.memory_window = 10;
  {
    auto q = REQUIRE_OK(Queue::open(cfg, d.path, lc()));
    for (int i = 0; i < 300; ++i) REQUIRE_OK(q->publish(m("p")));
    CHECK_EQ(q->purge(), 300u);
    CHECK_EQ(q->depth(), 0u);
    REQUIRE_OK(q->publish(m("after")));
    q->flush();
  }
  auto q = REQUIRE_OK(Queue::open(cfg, d.path, lc()));
  CHECK_EQ(q->depth(), 1u);
  auto got = q->pull(1, 10);
  CHECK_EQ(got.size(), 1u);
  if (!got.empty()) CHECK_EQ(got[0].message().payload, "after");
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

TEST("queue/replication primitives: identical apply, snapshot import with tombstones") {
  rtest::TempDir d;
  auto cfg = qc("rq", true);
  cfg.replicas = 3;
  cfg.lazy = true;
  cfg.memory_window = 20;
  auto a = REQUIRE_OK(Queue::open(cfg, d.path / "a", lc()));
  auto b = REQUIRE_OK(Queue::open(cfg, d.path / "b", lc()));
  a->set_replicated([](std::vector<std::uint64_t>) {});
  b->set_replicated([](std::vector<std::uint64_t>) {});
  // plain publishes are refused on a replicated queue
  CHECK(!a->publish(m("direct")).has_value());
  auto batch = [](int from, int n) {
    std::vector<Message> v;
    for (int i = from; i < from + n; ++i) v.push_back(m("x" + std::to_string(i)));
    return v;
  };
  CHECK_EQ(a->apply_publish(batch(0, 50)), 0u);
  CHECK_EQ(b->apply_publish(batch(0, 50)), 0u);
  std::vector<std::uint64_t> settled;
  for (std::uint64_t s = 0; s < 50; s += 3) settled.push_back(s);
  settled.push_back(45);  // beyond the memory window: in the disk backlog
  a->apply_settle(settled);
  b->apply_settle(settled);
  CHECK_EQ(a->depth(), b->depth());
  CHECK_EQ(a->depth(), 33u);
  // a third replica restores from a's snapshot: same depth, same next sequence
  auto [next, msgs] = a->export_state();
  CHECK_EQ(next, 50u);
  CHECK_EQ(msgs.size(), 33u);
  auto c = REQUIRE_OK(Queue::open(cfg, d.path / "c", lc()));
  c->set_replicated([](std::vector<std::uint64_t>) {});
  c->import_state(next, std::move(msgs));
  CHECK_EQ(c->next_seq(), 50u);
  CHECK_EQ(c->depth(), 33u);
  // later entries keep identical sequences on every copy
  CHECK_EQ(a->apply_publish(batch(50, 5)), 50u);
  CHECK_EQ(c->apply_publish(batch(50, 5)), 50u);
  // drain both (in-flight messages count against the memory window, so in rounds)
  std::vector<std::pair<std::uint64_t, std::string>> da, dc;
  for (int round = 0; round < 10; ++round) {
    for (auto& g : a->pull(1, 100)) {
      da.emplace_back(g.tag, g.message().payload);
      a->apply_settle(std::vector<std::uint64_t>{g.tag});
    }
    for (auto& g : c->pull(1, 100)) {
      dc.emplace_back(g.tag, g.message().payload);
      c->apply_settle(std::vector<std::uint64_t>{g.tag});
    }
  }
  CHECK_EQ(da.size(), 38u);
  CHECK(da == dc);
  CHECK_EQ(c->depth(), 0u);
  // the restored copy survives a restart: tombstones and settlements stay settled
  CHECK_EQ(c->apply_publish(batch(55, 3)), 55u);
  c.reset();
  auto c2 = REQUIRE_OK(Queue::open(cfg, d.path / "c", lc()));
  CHECK_EQ(c2->depth(), 3u);
  CHECK_EQ(c2->next_seq(), 58u);
}

TEST("queue/ack_range: a multiple ack on a replicated queue covers this connection's earlier deliveries only") {
  rtest::TempDir d;
  auto cfg = qc("rm", true);
  cfg.replicas = 3;
  auto q = REQUIRE_OK(Queue::open(cfg, d.path, lc()));
  q->set_replicated([](std::vector<std::uint64_t>) {});
  std::vector<Message> v;
  for (int i = 0; i < 10; ++i) v.push_back(m("j" + std::to_string(i)));
  CHECK_EQ(q->apply_publish(std::move(v)), 0u);
  auto first = q->pull(/*owner=*/1, 5);   // tags 0..4 to connection 1
  auto second = q->pull(/*owner=*/2, 3);  // tags 5..7 to connection 2
  CHECK_EQ(first.size(), 5u);
  CHECK_EQ(second.size(), 3u);
  if (first.size() != 5 || second.size() != 3) return;
  auto r = q->ack_range(first.back().tag);
  std::sort(r.begin(), r.end());
  std::vector<std::uint64_t> want;
  for (auto& g : first) want.push_back(g.tag);
  std::sort(want.begin(), want.end());
  CHECK(r == want);  // all five of connection 1, none of connection 2
  CHECK_EQ(q->ack_range(second.front().tag).size(), 1u);  // nothing earlier on connection 2
  q->apply_settle(r);
  CHECK_EQ(q->depth(), 2u);  // ready; connection 2 still holds its 3 in flight
  CHECK_EQ(q->ack_range(second.back().tag).size(), 3u);
}

TEST("queue/purge plan: copies with other memory windows agree, also after a restart") {
  for (unsigned seed = 1; seed <= 12; ++seed) {
    rtest::TempDir d;
    std::mt19937 rnd(seed);
    auto cfg = qc("pp", true);
    cfg.replicas = 3;
    cfg.lazy = true;
    cfg.ack_wait_ms = 0;
    const std::uint64_t windows[] = {1000, 7, 40};
    std::array<std::unique_ptr<Queue>, 3> q;
    auto open = [&](int i) {
      cfg.memory_window = windows[i];
      q[i] = REQUIRE_OK(Queue::open(cfg, d.path / std::to_string(i), lc()));
      q[i]->set_replicated([](std::vector<std::uint64_t>) {});
    };
    for (int i = 0; i < 3; ++i) open(i);
    std::set<std::uint64_t> want;      // what must be there
    std::vector<std::uint64_t> taken;  // in flight at the first copy, which leads
    std::uint64_t next = 0;
    for (int step = 0; step < 60; ++step) {
      switch (rnd() % 6) {
        case 0:
        case 1: {
          auto n = 1 + rnd() % 60;
          for (auto& x : q) {
            std::vector<Message> v;
            for (std::uint64_t k = 0; k < n; ++k) v.push_back(m("j" + std::to_string(next + k)));
            CHECK_EQ(x->apply_publish(std::move(v)), next);
          }
          for (std::uint64_t k = 0; k < n; ++k) want.insert(next + k);
          next += n;
          break;
        }
        case 2:
          for (auto& g : q[0]->pull(1, rnd() % 10)) taken.push_back(g.tag);
          break;
        case 3: {  // settles some, in any order: gaps in the backlog of the others
          std::shuffle(taken.begin(), taken.end(), rnd);
          std::vector<std::uint64_t> s(taken.begin(), taken.begin() + static_cast<std::ptrdiff_t>(taken.size() / 2));
          for (auto it = want.begin(); it != want.end(); ++it)
            if (rnd() % 8 == 0 && std::ranges::find(taken, *it) == taken.end()) s.push_back(*it);
          for (auto& x : q) x->apply_settle(s);
          for (auto x : s) want.erase(x), std::erase(taken, x);
          break;
        }
        case 4: {
          auto plan = q[0]->begin_purge();
          CHECK(q[0]->pull(1, 5).empty());  // nothing is handed out meanwhile
          std::sort(taken.begin(), taken.end());
          CHECK(plan.keep == taken);
          CHECK_EQ(plan.upto, next);
          if (rnd() % 2) {  // publishes that were on their way come first, and stay
            for (auto& x : q) x->apply_publish([&] { std::vector<Message> v; v.push_back(m("late")); return v; }());
            want.insert(next++);
          }
          std::set<std::uint64_t> left(plan.keep.begin(), plan.keep.end());
          for (auto x : want)
            if (x >= plan.upto) left.insert(x);
          for (auto& x : q) CHECK_EQ(x->apply_purge(plan), want.size() - left.size());
          q[0]->end_purge();
          want = left;
          CHECK_EQ(q[1]->apply_purge(plan), 0u);  // replayed from the log after a restart
          break;
        }
        default: {
          int i = 1 + static_cast<int>(rnd() % 2);
          q[i].reset();
          open(i);
        }
      }
      for (auto& x : q) {
        std::set<std::uint64_t> have;
        for (auto& e : x->export_state().second) have.insert(e.offset);
        CHECK(have == want);
      }
    }
    for (int i = 1; i < 3; ++i) CHECK_EQ(q[i]->depth(), want.size());
    // a small window hands out exactly what is left
    std::set<std::uint64_t> got;
    for (;;) {
      auto g = q[1]->pull(1, 5);
      if (g.empty()) break;
      std::vector<std::uint64_t> s;
      for (auto& x : g) got.insert(x.tag), s.push_back(x.tag);
      q[1]->apply_settle(s);
    }
    CHECK(got == want);
  }
}

TEST("queue/chunked resync: empty and lagging replicas converge chunk by chunk, retry counts kept") {
  rtest::TempDir d;
  auto cfg = qc("rs", true);
  cfg.replicas = 3;
  cfg.lazy = true;
  cfg.memory_window = 30;
  auto open = [&](const char* n) {
    auto q = REQUIRE_OK(Queue::open(cfg, d.path / n, lc()));
    q->set_replicated([](std::vector<std::uint64_t>) {});
    return q;
  };
  auto leader = open("leader"), lag = open("lag"), empty = open("empty");
  auto batch = [](int from, int n) {
    std::vector<Message> v;
    for (int i = from; i < from + n; ++i) v.push_back(m("p" + std::to_string(i)));
    return v;
  };
  leader->apply_publish(batch(0, 300));
  lag->apply_publish(batch(0, 120));  // fell behind after 120
  std::vector<std::uint64_t> acked;
  for (std::uint64_t s = 0; s < 300; s += 4) acked.push_back(s);
  leader->apply_settle(acked);
  leader->apply_retry({5, 3, 0});    // in memory
  leader->apply_retry({250, 2, 0});  // in the disk backlog
  auto sync = [&](Queue& to) {
    auto pos = to.first_seq();
    int chunks = 0;
    while (pos < 300) {
      auto c = leader->export_range(pos, 300, to.next_seq(), 2000, 17);  // tiny chunks
      CHECK(c.to > pos);
      if (c.to <= pos) break;
      to.import_range(pos, c.to, std::move(c.items));
      pos = c.to;
      ++chunks;
    }
    return chunks;
  };
  CHECK(sync(*empty) > 5);
  CHECK(sync(*lag) > 5);
  for (Queue* q : {empty.get(), lag.get()}) {
    CHECK_EQ(q->next_seq(), 300u);
    CHECK_EQ(q->depth(), leader->depth());
  }
  auto drain = [](Queue& q) {
    std::vector<std::tuple<std::uint64_t, std::string, std::uint32_t>> out;
    for (int round = 0; round < 50; ++round)
      for (auto& g : q.pull(1, 100)) {
        out.emplace_back(g.tag, g.message().payload, g.delivery_count);
        q.apply_settle(std::vector<std::uint64_t>{g.tag});
      }
    return out;
  };
  auto a = drain(*leader), b = drain(*empty), c = drain(*lag);
  CHECK_EQ(a.size(), 225u);
  CHECK(a == b);
  CHECK(a == c);
  bool retry_kept = false;
  for (auto& [tag, p, dc] : b)
    if (tag == 250) retry_kept = dc == 3;  // 2 earlier attempts + this delivery
  CHECK(retry_kept);
}

TEST("queue/leases: only the lease owner settles or renews; max_lease_ms caps renewals") {
  rtest::TempDir d;
  auto cfg = qc("lease");
  cfg.ack_wait_ms = 60;
  cfg.max_lease_ms = 150;
  auto q = REQUIRE_OK(Queue::open(cfg, d.path, lc()));
  REQUIRE_OK(q->publish(m("job")));
  auto got = q->pull(/*owner*/ 7, 1);
  CHECK_EQ(got.size(), 1u);
  auto tag = got[0].tag;
  auto foreign = q->ack(tag, false, /*owner*/ 8);
  CHECK(!foreign && foreign.error().code == Errc::forbidden);
  CHECK(!q->in_progress(tag, 8));
  CHECK(!q->nack(tag, true, 0, 8));
  CHECK(!q->term(tag, 8));
  // the owner renews until the cap, then renewal is refused and the lease runs out
  auto start = now_ms();
  bool capped = false;
  while (now_ms() - start < 400) {
    if (!q->in_progress(tag, 7)) {
      capped = true;
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  CHECK(capped);
  CHECK(now_ms() - start >= 140);
  q->tick(now_ms() + 100);
  auto again = q->pull(9, 1);
  CHECK_EQ(again.size(), 1u);  // redelivered to someone else after the lease expired
  CHECK(!q->ack(tag, false, 7));  // the old owner's late ack does not settle it
  REQUIRE_OK(q->ack(again[0].tag, false, 9));
}

TEST("queue/cancellation: pending, in flight, backlog, ack race, durable") {
  rtest::TempDir d;
  auto cfg = qc("cancel", true);
  cfg.lazy = true;
  cfg.memory_window = 10;
  std::uint64_t in_flight_tag;
  {
    auto q = REQUIRE_OK(Queue::open(cfg, d.path, lc()));
    for (int i = 0; i < 40; ++i) REQUIRE_OK(q->publish(m("c" + std::to_string(i))));
    CHECK(q->cancel(3) == Queue::CancelOutcome::pending);
    CHECK(q->cancel(30) == Queue::CancelOutcome::pending);  // in the disk backlog
    CHECK(q->cancel(3) == Queue::CancelOutcome::not_found);
    auto got = q->pull(1, 1);
    in_flight_tag = got[0].tag;
    CHECK(q->cancel(in_flight_tag) == Queue::CancelOutcome::in_flight);
    auto renew = q->in_progress(in_flight_tag, 1);
    CHECK(!renew && renew.error().code == Errc::rejected);  // the worker learns of the cancel
    CHECK(!q->ack(in_flight_tag, false, 1));
    // ack wins the race: cancelling afterwards finds nothing
    auto g2 = q->pull(1, 1);
    REQUIRE_OK(q->ack(g2[0].tag, false, 1));
    CHECK(q->cancel(g2[0].tag) == Queue::CancelOutcome::not_found);
    CHECK_EQ(q->depth(), 36u);
    CHECK_EQ(q->info().at("cancelled").to_number<std::uint64_t>(), 3u);
    q->flush();
  }
  auto q = REQUIRE_OK(Queue::open(cfg, d.path, lc()));
  CHECK_EQ(q->depth(), 36u);  // cancellations survive a restart
  std::set<std::string> left;
  for (int r = 0; r < 10; ++r)
    for (auto& g : q->pull(1, 100)) {
      left.insert(g.message().payload);
      REQUIRE_OK(q->ack(g.tag));
    }
  CHECK(!left.contains("c3") && !left.contains("c30"));
  CHECK_EQ(left.size(), 36u);
}

TEST("queue/consumer lifecycle: pause, resume, consumer timeout releases held jobs") {
  rtest::TempDir d;
  auto cfg = qc("life");
  cfg.consumer_timeout_ms = 50;
  cfg.ack_wait_ms = 0;
  auto q = REQUIRE_OK(Queue::open(cfg, d.path, lc()));
  Sink a, b;
  auto ca = q->add_consumer(1, 5, a.fn());
  CHECK(!q->set_paused(ca, true, /*owner*/ 2));  // another connection cannot pause it
  CHECK_EQ(REQUIRE_OK(q->set_paused(ca, true, 1)), 0u);
  REQUIRE_OK(q->publish(m("one")));
  CHECK_EQ(a.size(), 0u);  // paused: nothing delivered
  REQUIRE_OK(q->set_paused(ca, false, 1));
  CHECK_EQ(a.size(), 1u);
  // a's job is held without any activity: after the timeout it goes to b
  auto cb = q->add_consumer(2, 5, b.fn());
  (void)cb;
  q->tick(now_ms() + 200);
  CHECK_EQ(b.size(), 1u);
  CHECK_EQ(b.at(0).message().payload, "one");
  bool paused = false;
  for (auto& c : q->consumers_info())
    if (c.as_object().at("consumer_id").to_number<std::uint64_t>() == ca) paused = c.as_object().at("state").as_string() == "paused";
  CHECK(paused);  // the stuck consumer gets nothing new until it resumes
}

namespace {
// A consumer with `threads` workers and `service` ms per job, `rtt` ms away from the queue,
// driven by an AdaptiveWindow. Returns the average window and the jobs done per second in
// the second half of `total` ms.
std::pair<double, double> simulate(int threads, double service, double rtt, double target, double total, std::uint32_t prefetch) {
  AdaptiveWindow w;
  struct Job {
    double delivered, done;
    bool operator<(const Job& o) const { return done > o.done; }
  };
  std::priority_queue<Job> flying;
  std::vector<double> free(static_cast<std::size_t>(threads), 0.0);
  double now = 1, windows = 0;
  std::uint64_t acks = 0, half = 0;
  auto us = [](double ms) { return static_cast<std::int64_t>(ms * 1000); };
  while (now < total) {
    while (flying.size() < w.limit(prefetch)) {
      auto t = std::min_element(free.begin(), free.end());
      *t = std::max(*t, now + rtt / 2) + service;
      if (flying.empty()) w.busy(us(now));
      flying.push({now, *t + rtt / 2});
    }
    auto j = flying.top();
    flying.pop();
    now = std::max(now, j.done);
    w.completed(us(now), us(j.delivered), us(target), prefetch);
    if (flying.empty()) w.idle(us(now));
    if (++acks; now > total / 2) ++half, windows += w.limit(prefetch);
  }
  return {windows / static_cast<double>(half), static_cast<double>(half) / (total / 2) * 1000};
}
}  // namespace

TEST("queue/adaptive prefetch finds what a consumer can work on, whatever its speed and threads") {
  auto [slow, slow_rate] = simulate(1, 1000, 1, 100, 120'000, 1000);
  CHECK(slow <= 2.1);  // one in work, one next
  CHECK(slow_rate > 0.95);
  auto [pool, pool_rate] = simulate(8, 1000, 1, 100, 240'000, 1000);
  CHECK(pool >= 8);
  CHECK(pool <= 12);
  CHECK(pool_rate > 7.2);  // 8 threads are kept busy
  auto [fast, fast_rate] = simulate(1, 0.05, 2, 20, 60'000, 5000);
  CHECK(fast_rate > 19'000);  // 20,000 per second: the round trip is hidden
  CHECK(fast < 700);          // 20,000/s x 22 ms = 440
  auto [capped, _] = simulate(8, 1000, 1, 100, 60'000, 4);
  CHECK(capped <= 4);  // never above the prefetch
}

namespace {
// `producers` that always have more to send, to a broker that stores everything that has
// arrived with one flush of `flush` ms plus `each` ms per message; the way there and back
// takes `rtt`. Returns the messages stored per second and their average time from sending
// to the reply in ms, over the second half of `total` ms.
std::pair<double, double> produce(int producers, double flush, double each, double rtt, std::uint32_t target, double total) {
  struct Batch {
    std::size_t from, n;
    double sent;
  };
  std::vector<client::BatchWindow> ws(static_cast<std::size_t>(producers), client::BatchWindow(1000, 4, target));
  std::multimap<double, Batch> arriving, replies;  // by time
  auto us = [](double ms) { return static_cast<std::int64_t>(ms * 1000); };
  auto send = [&](std::size_t i, double now) {
    while (auto n = ws[i].next(1'000'000)) {
      ws[i].sent(n);
      arriving.emplace(now + rtt / 2, Batch{i, n, now});
    }
  };
  for (std::size_t i = 0; i < ws.size(); ++i) send(i, 1);
  double broker = 1, waited = 0;
  std::size_t stored = 0;
  while (broker < total) {
    // Every reply up to the moment the broker looks for work, and what is sent on it.
    while (!replies.empty() && (arriving.empty() || replies.begin()->first <= std::max(broker, arriving.begin()->first))) {
      auto [now, b] = *replies.begin();
      replies.erase(replies.begin());
      ws[b.from].done(b.n, us(b.sent), us(now), true);
      if (now > total / 2) stored += b.n, waited += static_cast<double>(b.n) * (now - b.sent);
      send(b.from, now);
    }
    if (arriving.empty()) throw std::runtime_error("every producer stopped");
    broker = std::max(broker, arriving.begin()->first);
    std::vector<Batch> now;
    auto end = arriving.upper_bound(broker);
    for (auto it = arriving.begin(); it != end; ++it) now.push_back(it->second);
    arriving.erase(arriving.begin(), end);
    broker += flush;
    for (auto& b : now) broker += static_cast<double>(b.n) * each;
    for (auto& b : now) replies.emplace(broker + rtt / 2, b);
  }
  return {static_cast<double>(stored) / (total / 2) * 1000, waited / static_cast<double>(stored)};
}
}  // namespace

TEST("queue/a producer with a target keeps the broker busy without a long wait there") {
  struct Case {
    int producers;
    double flush, each, rtt;
    std::uint32_t target;
    double least_share, most_ms;  // of the rate of the fixed window; average wait
  };
  for (auto c : {Case{1, 5, 0.01, 1, 20, 0.7, 40}, Case{4, 5, 0.01, 1, 20, 0.7, 60},
                 // The flush alone takes longer than the target.
                 Case{1, 8, 0.01, 1, 5, 0.4, 25}, Case{4, 8, 0.01, 1, 5, 0.4, 35},
                 // 1,000 per second: here the fixed window makes a message wait for seconds.
                 Case{1, 0, 1, 1, 20, 0.9, 60},
                 // Far away, fast.
                 Case{1, 0.1, 0.001, 50, 20, 0.6, 80}}) {
    auto [fixed_rate, fixed_wait] = produce(c.producers, c.flush, c.each, c.rtt, 0, 60'000);
    auto [rate, wait] = produce(c.producers, c.flush, c.each, c.rtt, c.target, 60'000);
    std::cout << std::format("    {} producers, flush {} ms, {} us each, {} ms away, target {} ms: {:.0f}/s after {:.1f} ms (fixed {:.0f}/s after {:.1f} ms)\n",
                             c.producers, c.flush, c.each * 1000, c.rtt, c.target, rate, wait, fixed_rate, fixed_wait);
    CHECK(rate >= c.least_share * fixed_rate);
    CHECK(wait <= c.most_ms);
  }
}

TEST("queue/a producer cuts batches at the frame size, and never waits with nothing in flight") {
  std::deque<std::pair<Message, int>> q(10);
  for (auto& [m, _] : q) m.payload.assign(300 << 10, 'x');
  CHECK_EQ(client::BatchWindow::fit(q, 10), 3u);
  q[0].first.payload.assign(5 << 20, 'x');
  CHECK_EQ(client::BatchWindow::fit(q, 10), 1u);  // a large one goes alone
  for (std::uint32_t target : {0u, 1u, 50u}) {
    client::BatchWindow w(7, 3, target);
    std::int64_t now = 1;
    for (std::size_t waiting : {1u, 2u, 50u, 1u, 9u, 1000u}) {
      CHECK(w.next(waiting) > 0);
      std::vector<std::size_t> out;
      while (auto n = w.next(waiting)) {
        CHECK(n <= 7);
        w.sent(n);
        out.push_back(n);
        waiting -= n;
      }
      CHECK(out.size() <= 3);
      for (auto n : out) w.done(n, now, now + 900, true);
      now += 1000;
    }
  }
}

TEST("queue/adaptive prefetch leaves the work of a slow consumer to a fast one") {
  auto finish = [](std::uint32_t target) {
    rtest::TempDir d;
    QueueConfig c;
    c.name = "q";
    c.durable = false;
    c.prefetch_target_ms = target;
    auto q = std::move(*Queue::open(c, d.path, {}));
    std::vector<Message> ms(400);
    for (auto& m : ms) m.payload = "x";
    for (auto& r : q->publish_batch(std::move(ms))) CHECK(r.has_value());
    // The slow one needs 20 ms per job, the fast one 1 ms.
    std::mutex mu;
    std::condition_variable cv;
    std::deque<std::uint64_t> work[2];
    std::atomic<int> done{0};
    std::array<std::jthread, 2> ws;
    for (std::size_t k = 0; k < 2; ++k)
      ws[k] = std::jthread([&, k] {
        while (done < 400) {
          std::uint64_t tag;
          {
            std::unique_lock lk(mu);
            if (!cv.wait_for(lk, 5ms, [&] { return !work[k].empty(); })) continue;
            tag = work[k].front();
            work[k].pop_front();
          }
          std::this_thread::sleep_for(k ? 1ms : 20ms);
          CHECK(q->ack(tag).has_value());
          ++done;
        }
      });
    auto t0 = std::chrono::steady_clock::now();
    for (std::size_t k = 0; k < 2; ++k)
      q->add_consumer(k + 1, 100, [&, k](Delivery x) {
        std::lock_guard lk(mu);
        work[k].push_back(x.tag);
        cv.notify_all();
      });
    for (auto& t : ws) t.join();
    return std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
  };
  auto fixed = finish(0), adaptive = finish(50);
  CHECK(fixed > 1.8);  // the slow consumer took 100 jobs of 20 ms
  CHECK(adaptive < fixed / 2);
}

TEST("queue/dead letters wait in the queue until their target has them") {
  rtest::TempDir d;
  auto cfg = qc("jobs", true);
  cfg.dead_letter_queue = "dlq";
  constexpr std::size_t kJobs = 20'000;
  enum class Target { away, refuses, later, takes } target = Target::refuses;
  std::vector<std::uint64_t> asked;
  std::size_t stored = 0;
  auto open = [&] {
    auto q = REQUIRE_OK(Queue::open(cfg, d.path, lc()));
    q->set_dead_letter([&, p = q.get()](const QueueConfig&, Message msg, const std::string& why, std::uint64_t id) {
      CHECK_EQ(why, "rejected");
      CHECK(msg.header("x-death-queue") != nullptr);
      switch (target) {
        case Target::away: return Queue::DeadResult::retry;
        case Target::refuses: p->dead_letter_done(id, false); return Queue::DeadResult::waiting;  // before it returns
        case Target::later: asked.push_back(id); return Queue::DeadResult::waiting;
        case Target::takes: break;
      }
      ++stored;
      return Queue::DeadResult::stored;
    });
    return q;
  };
  auto waiting = [](Queue& q) { return q.info().at("dead_letters_waiting").to_number<std::size_t>(); };
  auto q = open();
  std::vector<Message> ms(kJobs, m("x"));
  for (auto& r : q->publish_batch(ms)) CHECK(r.has_value());
  target = Target::later;  // the answers come at once, but not from inside the call
  for (auto& g : q->pull(1, kJobs)) REQUIRE_OK(q->nack(g.tag, false));
  CHECK_EQ(waiting(*q), kJobs);
  CHECK_EQ(q->depth(), 0u);
  CHECK(q->pull(1, 10).empty());         // nobody gets them any more
  CHECK_EQ(asked.size(), std::size_t{1'000});  // no more than this at once
  target = Target::refuses;
  q->dead_letter_done(asked.front(), false);  // room for one: it is refused at once, so is the next, and so on
  CHECK_EQ(waiting(*q), kJobs);
  CHECK_EQ(stored, 0u);
  for (auto id : asked) q->dead_letter_done(id, true);
  CHECK_EQ(waiting(*q), kJobs - 1'000);
  q->purge();
  CHECK_EQ(waiting(*q), kJobs - 1'000);  // purge leaves those that are on their way
  target = Target::away;
  q->tick(now_ms() + 2'000);
  CHECK_EQ(waiting(*q), kJobs - 1'000);
  // a restart forgets how far they were: they are offered to consumers again, none is lost
  q.reset();
  q = open();
  CHECK_EQ(q->depth(), kJobs - 1'000);
  target = Target::takes;
  for (auto& g : q->pull(1, kJobs)) REQUIRE_OK(q->nack(g.tag, false));
  CHECK_EQ(stored, kJobs - 1'000);
  CHECK_EQ(waiting(*q), 0u);
  CHECK_EQ(q->next_seq(), kJobs);
}
