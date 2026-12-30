// Producer sequences, ordered publishing, counters across restarts, concurrent
// transactions and what a client learns when its connection is lost.
#include <set>

#include "encrypted.hpp"
#include "fixture.hpp"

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
Message m(std::string id, std::string payload = "p", std::string key = {}) {
  Message x;
  x.subject = "s";
  x.msg_id = std::move(id);
  x.payload = std::move(payload);
  x.key = std::move(key);
  return x;
}
StreamConfig seq_cfg(std::uint32_t parts = 1) {
  StreamConfig c;
  c.name = "s";
  c.partitions = parts;
  c.producer_sequences = true;
  c.dedup_window_ms = 1;  // whatever is recognised is so without the window
  return c;
}
}  // namespace

TEST("exactly once/producer sequences outlive the window, a restart and a lost state file") {
  rtest::TempDir d;
  {
    auto s = REQUIRE_OK(Stream::open(seq_cfg(), d.path, lc()));
    for (int i = 1; i <= 10; ++i) CHECK(!REQUIRE_OK(s->publish(m("sink:" + std::to_string(i * 10)))).duplicate);
    std::this_thread::sleep_for(5ms);
    CHECK(REQUIRE_OK(s->publish(m("sink:100"))).duplicate);
    CHECK(REQUIRE_OK(s->publish(m("sink:55"))).duplicate);   // below the highest: already covered
    CHECK(!REQUIRE_OK(s->publish(m("other:1"))).duplicate);  // each producer has its own
    CHECK(!REQUIRE_OK(s->publish(m("no number"))).duplicate);
    auto ps = s->producers("sink");
    CHECK(ps.size() == 1 && ps[0].sequence == 100 && ps[0].offset == 9);
    s->save_state();  // the broker does this every few seconds and when it stops
  }
  {
    auto s = REQUIRE_OK(Stream::open(seq_cfg(), d.path, lc()));
    CHECK(REQUIRE_OK(s->publish(m("sink:100"))).duplicate);
    CHECK(!REQUIRE_OK(s->publish(m("sink:101"))).duplicate);
    CHECK_EQ(s->duplicates(), 3u);  // the counter survived too
  }
  std::filesystem::remove(d.path / "state");
  auto s = REQUIRE_OK(Stream::open(seq_cfg(), d.path, lc()));
  CHECK(REQUIRE_OK(s->publish(m("sink:101"))).duplicate);  // read back from the log
  CHECK_EQ(s->end_offset(0), 13u);
}

TEST("exactly once/a sequence counts per partition") {
  rtest::TempDir d;
  auto s = REQUIRE_OK(Stream::open(seq_cfg(4), d.path, lc()));
  // a batch reached only some partitions; sent again, it fills in exactly the others
  REQUIRE_OK(s->publish(m("p:5"), 2));
  CHECK(!REQUIRE_OK(s->publish(m("p:3"), 1)).duplicate);
  CHECK(REQUIRE_OK(s->publish(m("p:5"), 2)).duplicate);
  std::vector<Message> batch;
  for (int i = 1; i <= 50; ++i) batch.push_back(m("q:" + std::to_string(i), "x", "k" + std::to_string(i % 9)));
  auto copy = batch;
  for (auto& a : REQUIRE_OK(s->publish_batch(std::move(batch)))) CHECK(!a.duplicate);
  for (auto& a : REQUIRE_OK(s->publish_batch(std::move(copy)))) CHECK(a.duplicate);
}

TEST("exactly once/a producer asks what is stored") {
  TestServer srv;
  auto cfg = seq_cfg();
  REQUIRE_OK(srv.broker->create_stream(cfg));
  auto w = cfg;
  w.name = "w";
  w.producer_sequences = false;
  w.dedup_window_ms = 60'000;
  REQUIRE_OK(srv.broker->create_stream(w));
  auto c = srv.client();
  for (int i = 1; i <= 3; ++i) REQUIRE_OK(c->publish_stream("s", m("sink:" + std::to_string(i))));
  auto ps = REQUIRE_OK(c->producers("s", "sink"));
  CHECK(ps.size() == 1 && ps[0].sequence == 3 && ps[0].offset == 2);
  CHECK(REQUIRE_OK(c->producers("s", "unknown")).empty());
  CHECK(!c->producers("w"));  // says that the stream does not track them
  REQUIRE_OK(c->publish_stream("w", m("a")));
  auto ids = REQUIRE_OK(c->lookup("w", {"a", "b"}));
  CHECK(ids.size() == 1 && ids[0].id == "a" && ids[0].offset == 0);
}

TEST("ordered publish/after a refusal everything behind it is refused until resumed") {
  TestServer srv;
  StreamConfig sc;
  sc.name = "s";
  sc.max_msg_size = 100;
  REQUIRE_OK(srv.broker->create_stream(sc));
  auto run = [&](bool ordered) {
    client::Options o;
    o.ordered_publish = ordered;
    auto c = srv.client(o);
    std::mutex mu;
    std::condition_variable cv;
    std::vector<int> r(10, -1);
    int answers = 0;
    for (int i = 0; i < 10; ++i) {
      std::string b;
      Writer w(b);
      w.str("s");
      w.svarint(-1);
      encode_message(w, m({}, std::string(i == 4 ? 200 : 10, 'x')));
      c->call_async(proto::Op::PUB_STREAM, b, [&, i](Result<std::string> x) {
        std::lock_guard lk(mu);
        r[i] = x.has_value();
        ++answers;
        cv.notify_all();
      });
    }
    std::unique_lock lk(mu);
    CHECK(cv.wait_for(lk, 5s, [&] { return answers == 10; }));
    int stored = 0;
    for (int x : r) stored += x;
    if (ordered) {
      for (int i = 0; i < 10; ++i) CHECK_EQ(r[i], i < 4 ? 1 : 0);
      auto halted = c->publish_batch("s", {m({})});
      CHECK(!halted && halted.error().message.starts_with("publish_halted"));
      REQUIRE_OK(c->resume_publish("s"));
      REQUIRE_OK(c->publish_batch("s", {m({})}));
    }
    return stored;
  };
  CHECK_EQ(run(false), 9);  // the default: only the refused one is missing
  CHECK_EQ(run(true), 4);
}

TEST("transactions/concurrent ones are atomic and leave no header behind") {
  TestServer srv([](Config& c) { c.fsync = FsyncPolicy::always; });
  for (auto* n : {"a", "b"}) {
    StreamConfig sc;
    sc.name = n;
    REQUIRE_OK(srv.broker->create_stream(sc));
  }
  QueueConfig q;
  q.name = "q";
  REQUIRE_OK(srv.broker->create_queue(q));
  std::vector<std::thread> ts;
  std::atomic<int> ok{0};
  for (int k = 0; k < 8; ++k)
    ts.emplace_back([&] {
      auto c = srv.client();
      for (int i = 0; i < 25; ++i)
        ok += c->publish_txn({{false, "a", -1, m({})}, {false, "b", -1, m({})}, {true, "q", -1, m({})}}).has_value();
    });
  for (auto& t : ts) t.join();
  CHECK_EQ(ok.load(), 200);
  CHECK_EQ(srv.broker->stream("a")->end_offset(0), 200u);
  CHECK_EQ(srv.broker->stream("b")->end_offset(0), 200u);
  CHECK_EQ(srv.broker->queue("q")->depth(), 200u);
  for (auto& x : REQUIRE_OK(srv.client()->fetch("a", 0, 0, 1000))) CHECK(x.headers.empty());
}

TEST("client/asynchronous requests are answered when the connection is lost") {
  auto srv = std::make_unique<TestServer>();
  StreamConfig sc;
  sc.name = "s";
  REQUIRE_OK(srv->broker->create_stream(sc));
  auto c = srv->client();
  std::atomic<int> answered{0};
  std::string b;
  Writer w(b);
  w.str("s");
  for (std::uint64_t v : {0, 0, 10, 1000, 60'000}) w.varint(v);  // a fetch that waits a minute
  c->call_async(proto::Op::FETCH, b, [&](Result<std::string> r) { answered += !r; });
  REQUIRE_OK(c->flush());
  srv->tcp->stop();
  CHECK(rtest::eventually([&] { return answered == 1; }));
  c->call_async(proto::Op::PING, {}, [&](Result<std::string> r) { answered += !r; });
  CHECK_EQ(answered.load(), 2);
}
