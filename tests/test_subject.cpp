#include "rstratix/broker/subject.hpp"
#include "rstratix/broker/subscription_index.hpp"
#include "test.hpp"

using namespace rstratix;

TEST("subject/wildcard matching") {
  CHECK(subject_matches("a.b.c", "a.b.c"));
  CHECK(subject_matches("a.*.c", "a.b.c"));
  CHECK(!subject_matches("a.*", "a.b.c"));
  CHECK(subject_matches("a.>", "a.b.c"));
  CHECK(!subject_matches("a.>", "a"));
  CHECK(subject_matches("a.#", "a"));
  CHECK(subject_matches("#", "x.y.z"));
  CHECK(subject_matches("a.#.z", "a.z"));
  CHECK(subject_matches("a.#.z", "a.b.c.z"));
  CHECK(!subject_matches("a.#.z", "a.b.c"));
  CHECK(subject_matches("*.*.z", "a.b.z"));
  CHECK(valid_subject("orders.eu-west.created"));
  CHECK(!valid_subject("a..b"));
  CHECK(!valid_subject("a.*"));
  CHECK(!valid_filter("a.>.b"));
  CHECK(valid_filter("a.*.>"));
}

TEST("subject/mapping transform") {
  CHECK_EQ(map_subject("orders.*.*", "regional.{{wildcard(2)}}.{{ wildcard(1) }}", "orders.created.eu"),
           "regional.eu.created");
  CHECK_EQ(map_subject("in.>", "out.{{wildcard(1)}}", "in.a.b"), "out.a.b");
  CHECK_EQ(map_subject("x.*", "y", "z.q"), "");
}

TEST("subject/index with wildcards and queue groups") {
  SubscriptionIndex idx;
  auto mk = [&](std::string f, std::string g = {}) {
    auto s = std::make_shared<Subscription>();
    s->filter = std::move(f);
    s->queue_group = std::move(g);
    s->deliver = [](const Message&) {};
    idx.add(s);
    return s;
  };
  auto a = mk("orders.*");
  auto b = mk("orders.>");
  auto c = mk("orders.eu");
  auto h = mk("orders.#");
  auto w1 = mk("jobs.run", "workers");
  auto w2 = mk("jobs.run", "workers");
  std::vector<SubscriptionPtr> out;
  idx.match("orders.eu", out);
  CHECK_EQ(out.size(), 4u);
  out.clear();
  idx.match("orders.eu.x", out);
  CHECK_EQ(out.size(), 2u);  // > and #
  // queue group: exactly one member per message, load spread across both
  int n1 = 0, n2 = 0;
  for (int i = 0; i < 100; ++i) {
    out.clear();
    idx.match("jobs.run", out);
    CHECK_EQ(out.size(), 1u);
    (out[0] == w1 ? n1 : n2)++;
  }
  CHECK(n1 > 20 && n2 > 20);
  CHECK(idx.remove(a->id));
  out.clear();
  idx.match("orders.eu", out);
  CHECK_EQ(out.size(), 3u);
  CHECK(!idx.remove(a->id));
  idx.remove(b->id), idx.remove(c->id), idx.remove(h->id);
  CHECK(!idx.has_interest("orders.eu"));
}
