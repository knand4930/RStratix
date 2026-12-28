// Cache engine: strings, expiry, eviction, memory accounting, concurrency.
#include <bit>
#include <cmath>
#include <limits>
#include <map>
#include <random>
#include <thread>

#include "rstratix/cache/algo.hpp"
#include "rstratix/cache/cache.hpp"
#include "rstratix/common/clock.hpp"
#include "test.hpp"

using namespace rstratix;
using namespace rstratix::cache;
using namespace std::chrono_literals;

namespace {
// RSTRATIX_TEST_CACHE=single: the same tests on a single-threaded cache.
const bool kSingle = [] {
  auto* m = std::getenv("RSTRATIX_TEST_CACHE");
  return m && std::string_view(m) == "single";
}();
std::optional<std::string> get(Cache& c, std::string_view k) {
  std::string v;
  if (!c.get(k, [&](std::string_view x) { v.assign(x); })) return std::nullopt;
  return v;
}
}  // namespace

TEST("cache/set get del exists, overwrite in place and with a new size") {
  Cache c(4, kSingle);
  CHECK(!get(c, "a"));
  CHECK(c.set("a", "1") == Status::ok);
  CHECK_EQ(*get(c, "a"), std::string("1"));
  CHECK(c.set("a", std::string(1000, 'x')) == Status::ok);  // grows: new block
  CHECK_EQ(get(c, "a")->size(), 1000u);
  CHECK(c.set("a", "22") == Status::ok);  // shrinks: new block (old one too large)
  CHECK_EQ(*get(c, "a"), std::string("22"));
  CHECK(c.set("a", "33") == Status::ok);  // same size: in place
  CHECK_EQ(*get(c, "a"), std::string("33"));
  CHECK(c.exists("a"));
  CHECK(c.del("a"));
  CHECK(!c.del("a"));
  CHECK(!c.exists("a"));
  CHECK(c.set("", "empty key") == Status::ok);
  CHECK_EQ(*get(c, ""), std::string("empty key"));
  CHECK(c.set("bin", std::string("a\0b\r\n", 5)) == Status::ok);
  CHECK_EQ(get(c, "bin")->size(), 5u);
}

TEST("cache/NX XX GET KEEPTTL options") {
  Cache c(4, kSingle);
  CHECK(c.set("k", "v", {.nx = true}) == Status::ok);
  CHECK(c.set("k", "w", {.nx = true}) == Status::not_set);
  CHECK(c.set("missing", "w", {.xx = true}) == Status::not_set);
  CHECK(!c.exists("missing"));
  std::string old;
  bool had = false;
  auto keep = [&](std::string_view x) { old.assign(x); };
  FnRef<void(std::string_view)> cb = keep;  // FnRef does not own: the lambda must outlive it
  CHECK(c.set("k", "w", {}, &cb, &had) == Status::ok);
  CHECK(had);
  CHECK_EQ(old, std::string("v"));
  auto at = now_ms() + 60'000;
  CHECK(c.set("t", "1", {.expire_at_ms = at}) == Status::ok);
  CHECK(c.set("t", "2", {.keep_ttl = true}) == Status::ok);
  CHECK_EQ(c.expire_time("t"), at);
  CHECK(c.set("t", "3") == Status::ok);  // plain SET clears the TTL
  CHECK_EQ(c.pttl("t"), -1);
}

TEST("cache/expiry: lazy, active, EXPIRE conditions, PERSIST") {
  Cache c(4, kSingle);
  CHECK(c.set("x", "1", {.expire_at_ms = now_ms() + 50}) == Status::ok);
  CHECK(c.pttl("x") > 0);
  std::this_thread::sleep_for(80ms);
  CHECK(!get(c, "x"));  // lazy
  CHECK_EQ(c.pttl("x"), -2);

  for (int i = 0; i < 1000; ++i) CHECK(c.set("e" + std::to_string(i), "v", {.expire_at_ms = now_ms() + 30}) == Status::ok);
  for (int i = 0; i < 100; ++i) CHECK(c.set("keep" + std::to_string(i), "v") == Status::ok);
  std::this_thread::sleep_for(60ms);
  for (int i = 0; i < 50; ++i) c.active_expire_cycle();
  CHECK_EQ(c.dbsize(), 100u);  // active expiry removed the expired keys without access
  CHECK_EQ(c.stats().keys_with_ttl, 0u);

  CHECK(c.set("p", "v") == Status::ok);
  CHECK(!c.expire("p", now_ms() + 10'000, ExpireCond::xx));  // no TTL yet
  CHECK(!c.expire("p", now_ms() + 10'000, ExpireCond::gt));  // no TTL = infinite
  CHECK(c.expire("p", now_ms() + 10'000, ExpireCond::nx));
  CHECK(!c.expire("p", now_ms() + 20'000, ExpireCond::nx));
  CHECK(c.expire("p", now_ms() + 20'000, ExpireCond::gt));
  CHECK(!c.expire("p", now_ms() + 30'000, ExpireCond::lt));
  CHECK(c.expire("p", now_ms() + 5'000, ExpireCond::lt));
  CHECK(c.pttl("p") <= 5'000);
  CHECK(c.persist("p"));
  CHECK(!c.persist("p"));
  CHECK_EQ(c.pttl("p"), -1);
  CHECK_EQ(*get(c, "p"), std::string("v"));  // value intact through the TTL changes
  CHECK(c.expire("p", now_ms() - 1));        // past: deleted
  CHECK(!c.exists("p"));
}

TEST("cache/INCR family, APPEND, STRLEN, GETRANGE, SETRANGE, GETDEL, GETEX") {
  Cache c(4, kSingle);
  std::int64_t r = 0;
  CHECK(c.incr_by("n", 5, r) == Status::ok && r == 5);
  CHECK(c.incr_by("n", -7, r) == Status::ok && r == -2);
  CHECK(c.set("s", "abc") == Status::ok);
  CHECK(c.incr_by("s", 1, r) == Status::not_integer);
  CHECK(c.set("z", "007") == Status::ok);
  CHECK(c.incr_by("z", 1, r) == Status::not_integer);  // leading zeros are not integers (Redis rules)
  CHECK(c.set("big", "9223372036854775807") == Status::ok);
  CHECK(c.incr_by("big", 1, r) == Status::overflow);
  std::string f;
  CHECK(c.incr_by_float("f", 10.5L, f) == Status::ok && f == "10.5");
  CHECK(c.incr_by_float("f", 0.1L, f) == Status::ok && f == "10.6");
  CHECK(c.incr_by_float("f", -10.6L, f) == Status::ok && f == "0");
  std::size_t n = 0;
  CHECK(c.append("ap", "hello", n) == Status::ok && n == 5);
  for (int i = 0; i < 200; ++i) CHECK(c.append("ap", " world", n) == Status::ok);
  CHECK_EQ(n, 5u + 200 * 6);
  CHECK(c.strlen("ap", n) == Status::ok && n == 1205);
  std::string part;
  CHECK(c.getrange("ap", 0, 4, [&](std::string_view x) { part.assign(x); }) == Status::ok);
  CHECK_EQ(part, std::string("hello"));
  CHECK(c.getrange("ap", -5, -1, [&](std::string_view x) { part.assign(x); }) == Status::ok);
  CHECK_EQ(part, std::string("world"));
  CHECK(c.setrange("sr", 5, "x", n) == Status::ok && n == 6);
  CHECK_EQ(*get(c, "sr"), std::string("\0\0\0\0\0x", 6));
  std::string got;
  CHECK(c.getdel("sr", [&](std::string_view x) { got.assign(x); }));
  CHECK(!c.exists("sr"));
  CHECK(c.getex("ap", now_ms() + 10'000, false, [&](std::string_view) {}));
  CHECK(c.pttl("ap") > 0);
  CHECK(c.getex("ap", std::nullopt, true, [&](std::string_view) {}));
  CHECK_EQ(c.pttl("ap"), -1);
  CHECK_EQ(get(c, "ap")->size(), 1205u);
}

TEST("cache/MSET MSETNX are atomic across shards") {
  Cache c(16, kSingle);
  bool done = false;
  std::vector<std::pair<std::string_view, std::string_view>> kv{{"a", "1"}, {"b", "2"}, {"c", "3"}, {"d", "4"}};
  CHECK(c.mset(kv, false, done) == Status::ok && done);
  CHECK_EQ(c.dbsize(), 4u);
  std::vector<std::pair<std::string_view, std::string_view>> kv2{{"x", "1"}, {"a", "9"}};
  CHECK(c.mset(kv2, true, done) == Status::ok && !done);  // a exists: nothing set
  CHECK(!c.exists("x"));
  CHECK_EQ(*get(c, "a"), std::string("1"));
}

TEST("cache/SCAN returns every key once without resizes; KEYS-style glob") {
  Cache c(8, kSingle);
  for (int i = 0; i < 5000; ++i) CHECK(c.set("user:" + std::to_string(i), "v") == Status::ok);
  for (int i = 0; i < 100; ++i) CHECK(c.set("order:" + std::to_string(i), "v") == Status::ok);
  std::map<std::string, int> seen;
  std::uint64_t cur = 0;
  do cur = c.scan(cur, "user:*", 100, [&](std::string_view k) { ++seen[std::string(k)]; });
  while (cur);
  CHECK_EQ(seen.size(), 5000u);
  for (auto& [k, n] : seen) CHECK_EQ(n, 1);
  CHECK(Cache::glob("h?llo", "hello"));
  CHECK(Cache::glob("h[ae]llo", "hallo"));
  CHECK(!Cache::glob("h[^e]llo", "hello"));
  CHECK(Cache::glob("h[a-b]llo", "hbllo"));
  CHECK(Cache::glob("*", ""));
  CHECK(Cache::glob("a*b*c", "aXXbYYc"));
  CHECK(!Cache::glob("a*b*c", "aXXbYY"));
  CHECK(Cache::glob("a\\*", "a*"));
  CHECK(!Cache::glob("a\\*", "ab"));
}

TEST("cache/memory accounting returns to the baseline; flush frees everything") {
  Cache c(8, kSingle);
  auto base = c.used_memory();
  for (int i = 0; i < 100'000; ++i) CHECK(c.set("k" + std::to_string(i), std::string(100, 'v')) == Status::ok);
  auto full = c.used_memory();
  CHECK(full > base + 100'000 * 100);
  auto st = c.stats();
  CHECK_EQ(st.keys, 100'000u);
  // per-key overhead: allocator block + table slots (key ~6 B, value 100 B)
  auto per_key = static_cast<double>(full - base) / 100'000.0;
  CHECK(per_key < 160);
  for (int i = 0; i < 100'000; ++i) CHECK(c.del("k" + std::to_string(i)));
  for (int i = 0; i < 20; ++i) c.active_expire_cycle();  // shrinks the tables
  CHECK(c.used_memory() <= base + 8 * 16384 + 8 * 1024);
  for (int i = 0; i < 1000; ++i) CHECK(c.set("k" + std::to_string(i), "v") == Status::ok);
  c.flush();
  CHECK_EQ(c.dbsize(), 0u);
  CHECK_EQ(c.used_memory(), base);
}

TEST("cache/eviction keeps memory under cache_max_memory; noeviction refuses") {
  for (auto pol : {Policy::allkeys_lru, Policy::allkeys_lfu, Policy::allkeys_random}) {
    Cache c(8, kSingle);
    Settings s;
    s.max_memory = 8 << 20;
    s.policy = pol;
    c.configure(s);
    for (int i = 0; i < 200'000; ++i) CHECK(c.set("key:" + std::to_string(i), std::string(200, 'x')) == Status::ok);
    CHECK(c.used_memory() <= s.max_memory + (1 << 20));
    auto st = c.stats();
    CHECK(st.evicted > 100'000);
    CHECK(st.keys > 10'000);
  }
  {  // LRU keeps a hot key that is read between writes
    Cache c(4, kSingle);
    Settings s;
    s.max_memory = 4 << 20;
    s.policy = Policy::allkeys_lru;
    c.configure(s);
    CHECK(c.set("hot", "h") == Status::ok);
    for (int i = 0; i < 100'000; ++i) {
      CHECK(c.set("cold:" + std::to_string(i), std::string(200, 'x')) == Status::ok);
      if (i % 64 == 0) {
        CHECK(get(c, "hot"));
        c.active_expire_cycle();  // advances the LRU clock
      }
    }
    CHECK(get(c, "hot"));
  }
  {  // volatile-ttl evicts the soonest-expiring keys and never a key without TTL
    Cache c(4, kSingle);
    Settings s;
    s.max_memory = 4 << 20;
    s.policy = Policy::volatile_ttl;
    c.configure(s);
    CHECK(c.set("forever", "f") == Status::ok);
    for (int i = 0; i < 50'000; ++i) CHECK(c.set("t:" + std::to_string(i), std::string(200, 'x'), {.expire_at_ms = now_ms() + 3'600'000 + i}) != Status::too_large);
    CHECK(get(c, "forever"));
    CHECK(c.stats().evicted > 0);
  }
  {
    Cache c(4, kSingle);
    Settings s;
    s.max_memory = 2 << 20;
    s.policy = Policy::noeviction;
    c.configure(s);
    int oom = 0;
    for (int i = 0; i < 50'000; ++i) oom += c.set("k" + std::to_string(i), std::string(200, 'x')) == Status::oom;
    CHECK(oom > 0);
    CHECK_EQ(c.stats().evicted, 0u);
    CHECK(c.used_memory() <= s.max_memory + (1 << 20));
    CHECK(c.del("k1"));  // deletes are still allowed
  }
}

TEST("cache/concurrent writers and readers agree with a per-thread reference") {
  Cache c(64, kSingle);
  constexpr int T = 8, N = 50'000;
  std::atomic<int> bad{0};
  std::vector<std::thread> ts;
  for (int t = 0; t < T; ++t)
    ts.emplace_back([&, t] {
      std::mt19937_64 rng(static_cast<unsigned>(t));
      std::map<std::string, std::string> ref;  // this thread's own keys
      for (int i = 0; i < N; ++i) {
        auto k = "t" + std::to_string(t) + ":" + std::to_string(rng() % 2000);
        switch (rng() % 4) {
          case 0:
          case 1: {
            auto v = std::to_string(rng()) + std::string(rng() % 300, 'v');
            if (c.set(k, v) != Status::ok) ++bad;
            ref[k] = v;
            break;
          }
          case 2: {
            auto g = get(c, k);
            auto it = ref.find(k);
            if ((it == ref.end()) != !g || (g && *g != it->second)) ++bad;
            break;
          }
          default:
            if (c.del(k) != (ref.erase(k) == 1)) ++bad;
        }
      }
      for (auto& [k, v] : ref)
        if (get(c, k) != v) ++bad;
    });
  for (auto& t : ts) t.join();
  CHECK_EQ(bad.load(), 0);
}

TEST("cache/randomized operations match a reference map (deletes exercise backward shifting)") {
  Cache c(1, kSingle);  // one shard: long probe chains
  std::map<std::string, std::string> ref;
  std::mt19937_64 rng(42);
  for (int i = 0; i < 300'000; ++i) {
    auto k = std::to_string(rng() % 5000);
    auto op = rng() % 3;
    if (op == 0) {
      auto v = std::to_string(i);
      CHECK(c.set(k, v) == Status::ok);
      ref[k] = v;
    } else if (op == 1) {
      CHECK_EQ(c.del(k), ref.erase(k) == 1);
    } else {
      auto g = get(c, k);
      auto it = ref.find(k);
      CHECK_EQ(static_cast<bool>(g), it != ref.end());
      if (g && it != ref.end()) CHECK_EQ(*g, it->second);
    }
  }
  CHECK_EQ(c.dbsize(), ref.size());
}

// ---------------------------------------------------------------- collections
#include <deque>
#include <map>
#include <set>

#include "rstratix/cache/types.hpp"

TEST("cache/hash and set objects match a reference map through both encodings") {
  std::uint64_t rng = 88172645463325252ULL;
  auto rnd = [&] {
    rng ^= rng << 13, rng ^= rng >> 7, rng ^= rng << 17;
    return rng;
  };
  for (int round = 0; round < 3; ++round) {
    cache::HashObj h;
    std::map<std::string, std::string> ref;
    std::size_t keyspace = round == 0 ? 50 : round == 1 ? 400 : 3000;  // compact, converted, large
    for (int i = 0; i < 20000; ++i) {
      auto k = "f" + std::to_string(rnd() % keyspace);
      switch (rnd() % 4) {
        case 0:
        case 1: {
          std::string v(rnd() % (round == 0 ? 40 : 120), static_cast<char>('a' + rnd() % 26));
          bool added = h.map().put(k, v);
          CHECK_EQ(added, !ref.contains(k));
          ref[k] = v;
          break;
        }
        case 2: CHECK_EQ(h.map().erase(k), ref.erase(k) == 1); break;
        default: {
          auto v = h.map().find(k);
          CHECK_EQ(v.has_value(), ref.contains(k));
          if (v) CHECK(*v == ref[k]);
        }
      }
      CHECK_EQ(h.size(), ref.size());
    }
    std::map<std::string, std::string> all;
    h.map().for_each([&](std::string_view k, std::string_view v) { all.emplace(k, v); });
    CHECK(all == ref);
    // cursor iteration visits every field once
    std::set<std::string> seen;
    std::uint64_t cur = 0;
    do cur = h.map().scan(cur, 7, [&](std::string_view k, std::string_view) { CHECK(seen.emplace(k).second); });
    while (cur);
    CHECK_EQ(seen.size(), ref.size());
    std::unique_ptr<cache::Obj> c(h.clone());
    CHECK_EQ(c->size(), h.size());
    CHECK(h.mem() > 0);
  }
  cache::SetObj s;
  for (int i = 0; i < 1000; ++i) s.map().put(std::to_string(i), {});
  CHECK(s.encoding() == "hashtable");
  for (int i = 0; i < 1000; i += 2) CHECK(s.map().erase(std::to_string(i)));
  CHECK_EQ(s.size(), 500u);
  CHECK(s.map().find("1").has_value() && !s.map().find("2").has_value());
}

TEST("cache/list object matches a reference deque (pushes, pops, set, insert, remove, trim, positions)") {
  std::uint64_t rng = 0x9E3779B97F4A7C15ULL;
  auto rnd = [&] {
    rng ^= rng << 13, rng ^= rng >> 7, rng ^= rng << 17;
    return rng;
  };
  cache::ListObj l;
  std::deque<std::string> ref;
  auto val = [&] {
    auto n = rnd() % 10 == 0 ? rnd() % 20000 : rnd() % 12;  // some elements larger than a chunk
    return std::string(n, static_cast<char>('a' + rnd() % 4));
  };
  for (int i = 0; i < 30000; ++i) {
    switch (rnd() % 12) {
      case 0:
      case 1: {
        auto v = val();
        l.push_back(v);
        ref.push_back(v);
        break;
      }
      case 2:
      case 3: {
        auto v = val();
        l.push_front(v);
        ref.push_front(v);
        break;
      }
      case 4: {
        std::string got;
        bool ok = l.pop_front([&](std::string_view v) { got = v; });
        CHECK_EQ(ok, !ref.empty());
        if (ok) {
          CHECK(got == ref.front());
          ref.pop_front();
        }
        break;
      }
      case 5: {
        std::string got;
        bool ok = l.pop_back([&](std::string_view v) { got = v; });
        CHECK_EQ(ok, !ref.empty());
        if (ok) {
          CHECK(got == ref.back());
          ref.pop_back();
        }
        break;
      }
      case 6:
        if (!ref.empty()) {
          auto idx = static_cast<std::int64_t>(rnd() % ref.size());
          auto v = val();
          CHECK(l.set(idx, v));
          ref[static_cast<std::size_t>(idx)] = v;
          CHECK(*l.index(-static_cast<std::int64_t>(ref.size()) + idx) == v);
        }
        break;
      case 7: {
        std::string pivot(rnd() % 3, 'a'), v = val();
        bool after = rnd() & 1;
        auto it = std::find(ref.begin(), ref.end(), pivot);
        CHECK_EQ(l.insert(pivot, v, after), it != ref.end());
        if (it != ref.end()) ref.insert(after ? it + 1 : it, v);
        break;
      }
      case 8: {
        std::string v(rnd() % 3, static_cast<char>('a' + rnd() % 2));
        std::int64_t count = static_cast<std::int64_t>(rnd() % 5) - 2;
        std::size_t want = 0;
        if (count >= 0) {
          std::size_t lim = count ? static_cast<std::size_t>(count) : SIZE_MAX;
          for (auto it = ref.begin(); it != ref.end() && want < lim;)
            if (*it == v) it = ref.erase(it), ++want;
            else ++it;
        } else {
          for (std::size_t k = ref.size(); k-- > 0 && want < static_cast<std::size_t>(-count);)
            if (ref[k] == v) ref.erase(ref.begin() + static_cast<std::ptrdiff_t>(k)), ++want;
        }
        CHECK_EQ(l.remove(v, count), want);
        break;
      }
      case 9:
        if (rnd() % 20 == 0 && ref.size() > 4) {
          std::int64_t a = static_cast<std::int64_t>(rnd() % 3), b = -1 - static_cast<std::int64_t>(rnd() % 3);
          l.trim(a, b);
          auto n = static_cast<std::int64_t>(ref.size());
          std::deque<std::string> t(ref.begin() + a, ref.begin() + std::max(a, n + b + 1));
          ref = t;
        }
        break;
      case 10: {
        std::string v(rnd() % 3, 'a');
        std::vector<std::int64_t> got, want;
        l.positions(v, -1, 0, 0, [&](std::int64_t p) { got.push_back(p); });
        for (std::size_t k = ref.size(); k-- > 0;)
          if (ref[k] == v) want.push_back(static_cast<std::int64_t>(k));
        CHECK(got == want);
        break;
      }
      default: {
        std::vector<std::string> got;
        l.range(1, -2, [&](std::string_view v) { got.emplace_back(v); });
        std::vector<std::string> want;
        for (std::size_t k = 1; k + 1 < ref.size(); ++k) want.push_back(ref[k]);
        CHECK(got == want);
      }
    }
    CHECK_EQ(l.size(), ref.size());
  }
  std::unique_ptr<cache::Obj> c(l.clone());
  CHECK_EQ(c->size(), ref.size());
}

TEST("cache/sorted set object matches a reference (ranks, score ranges, removal) through both encodings") {
  std::uint64_t rng = 0xD1B54A32D192ED03ULL;
  auto rnd = [&] {
    rng ^= rng << 13, rng ^= rng >> 7, rng ^= rng << 17;
    return rng;
  };
  for (std::size_t keyspace : {60u, 5000u}) {
    cache::ZSetObj z;
    std::map<std::string, double> sc;
    auto ordered = [&] {
      std::vector<std::pair<double, std::string>> v;
      for (auto& [m, s] : sc) v.emplace_back(s, m);
      std::sort(v.begin(), v.end());
      return v;
    };
    for (int i = 0; i < 20000; ++i) {
      auto m = "m" + std::to_string(rnd() % keyspace);
      auto op = rnd() % 10;
      if (op < 5) {
        double s = static_cast<double>(rnd() % 100);
        auto r = z.add(m, s, {});
        CHECK(r == (sc.contains(m) ? (sc[m] == s ? cache::ZSetObj::AddResult::unchanged : cache::ZSetObj::AddResult::updated)
                                   : cache::ZSetObj::AddResult::added));
        sc[m] = s;
      } else if (op < 7) {
        CHECK_EQ(z.remove(m), sc.erase(m) == 1);
      } else if (op == 7 && !sc.empty()) {
        auto o = ordered();
        auto it = std::find_if(o.begin(), o.end(), [&](auto& p) { return p.second == m; });
        auto r = z.rank(m, false);
        CHECK_EQ(r.has_value(), it != o.end());
        if (r) {
          CHECK_EQ(*r, static_cast<std::size_t>(it - o.begin()));
          CHECK_EQ(*z.rank(m, true), o.size() - 1 - *r);
        }
      } else if (op == 8 && !sc.empty()) {
        auto o = ordered();
        std::size_t a = rnd() % o.size(), b = a + rnd() % 300;
        bool rev = rnd() & 1;
        std::vector<std::pair<double, std::string>> got;
        z.range_rank(a, b, rev, [&](std::string_view mm, double s) { got.emplace_back(s, std::string(mm)); });
        std::vector<std::pair<double, std::string>> want;
        for (std::size_t k = a; k <= std::min(b, o.size() - 1); ++k) want.push_back(rev ? o[o.size() - 1 - k] : o[k]);
        CHECK(got == want);
      } else if (!sc.empty()) {
        cache::ScoreRange r{static_cast<double>(rnd() % 100), 0, (rnd() & 1) != 0, (rnd() & 1) != 0};
        r.max = r.min + static_cast<double>(rnd() % 30);
        std::size_t want = 0;
        for (auto& [mm, s] : sc) want += r.above_min(s) && r.below_max(s);
        CHECK_EQ(z.count(r), want);
      }
      CHECK_EQ(z.size(), sc.size());
    }
    CHECK(z.encoding() == (keyspace > 128 ? "skiplist" : "listpack"));
    std::unique_ptr<cache::Obj> c(z.clone());
    CHECK_EQ(c->size(), z.size());
    auto n = z.size();
    CHECK_EQ(z.remove_range(0, 9), std::min<std::size_t>(10, n));
  }
}

TEST("cache/collections: keys, wrong types, emptied keys disappear, memory is returned, RENAME and COPY") {
  cache::Cache c(4, kSingle);
  auto base = c.stats().used_memory;
  CHECK(c.with("h", cache::Type::hash, cache::Access::create, [&](cache::Obj* o) {
          for (int i = 0; i < 1000; ++i) static_cast<cache::HashObj*>(o)->map().put("f" + std::to_string(i), std::string(50, 'x'));
        }) == cache::Status::ok);
  CHECK(c.type("h") == cache::Type::hash);
  CHECK(c.stats().used_memory > base + 50000);
  CHECK(c.set("s", "v") == cache::Status::ok);
  CHECK(c.with("s", cache::Type::list, cache::Access::create, [](cache::Obj*) {}) == cache::Status::wrong_type);
  bool done = false;
  CHECK(c.copy("h", "h2", false, done) == cache::Status::ok && done);
  CHECK(c.rename("h2", "h3", false, done) == cache::Status::ok && done);
  CHECK(!c.exists("h2"));
  std::size_t n = 0;
  c.with("h3", cache::Type::hash, cache::Access::read, [&](cache::Obj* o) { n = o ? o->size() : 0; });
  CHECK_EQ(n, 1000u);
  CHECK(c.set("h3", "now a string") == cache::Status::ok);  // a string replaces the hash
  CHECK(c.type("h3") == cache::Type::string);
  c.with("h", cache::Type::hash, cache::Access::read, [&](cache::Obj* o) {
    std::vector<std::string> fs;
    static_cast<cache::HashObj*>(o)->map().for_each([&](std::string_view k, std::string_view) { fs.emplace_back(k); });
    for (auto& f : fs) static_cast<cache::HashObj*>(o)->map().erase(f);
  });
  CHECK(!c.exists("h"));  // emptied collections are deleted
  CHECK(c.del("s") && c.del("h3"));
  CHECK_EQ(c.stats().used_memory, base);
  // eviction frees collections too
  c.configure({.max_memory = base + 200000, .policy = cache::Policy::allkeys_lru});
  for (int k = 0; k < 200; ++k)
    c.with("z" + std::to_string(k), cache::Type::zset, cache::Access::create, [&](cache::Obj* o) {
      for (int i = 0; i < 200; ++i) {
        double s = i;
        static_cast<cache::ZSetObj*>(o)->add("member-" + std::to_string(i), s, {});
      }
    });
  CHECK(c.stats().evicted > 0);
  CHECK(c.stats().used_memory <= base + 200000 + 64 * 1024);
  c.flush();
  CHECK_EQ(c.stats().used_memory, base);
}

TEST("cache/entry blocks: every size class, growth past the slab limit, moves between shards") {
  Cache c(8, kSingle);
  auto base = c.used_memory();
  // every size from 1 byte to past the slab limit (224), with and without expiry
  for (std::size_t n = 1; n <= 1300; n += 7) {
    auto k = "k" + std::to_string(n);
    CHECK(c.set(k, std::string(n, static_cast<char>('a' + n % 26))) == Status::ok);
    if (n % 2) CHECK(c.expire(k, now_ms() + 600000));
  }
  for (std::size_t n = 1; n <= 1300; n += 7) {
    auto v = get(c, "k" + std::to_string(n));
    CHECK(v && v->size() == n && (*v)[n - 1] == static_cast<char>('a' + n % 26));
  }
  // APPEND grows one value from a small slab slot to a malloc block
  std::size_t len = 0;
  std::string want;
  for (int i = 0; i < 400; ++i) {
    std::string part(7, static_cast<char>('0' + i % 10));
    CHECK(c.append("grow", part, len) == Status::ok);
    want += part;
    CHECK_EQ(len, want.size());
  }
  CHECK_EQ(*get(c, "grow"), want);
  CHECK(c.expire("grow", now_ms() + 600000));
  CHECK(c.persist("grow"));
  CHECK_EQ(*get(c, "grow"), want);
  // RENAME and COPY build the new entry in the destination shard
  for (int i = 0; i < 200; ++i) {
    bool done = false;
    auto from = "k" + std::to_string(1 + 7 * (i % 150)), to = "moved" + std::to_string(i);
    auto before = get(c, from);
    if (!before) continue;
    CHECK(c.copy(from, "copy" + std::to_string(i), true, done) == Status::ok);
    CHECK(c.rename(from, to, false, done) == Status::ok && done);
    CHECK_EQ(*get(c, to), *before);
    CHECK_EQ(*get(c, "copy" + std::to_string(i)), *before);
  }
  // churn: overwrite with other sizes and delete, then everything is given back
  std::mt19937 rng(7);
  for (int i = 0; i < 20000; ++i) {
    auto k = "c" + std::to_string(rng() % 500);
    if (rng() % 4 == 0) c.del(k);
    else CHECK(c.set(k, std::string(rng() % 1500 + 1, 'z')) == Status::ok);
  }
  c.flush();
  CHECK_EQ(c.dbsize(), 0u);
  CHECK_EQ(c.used_memory(), base);
}

TEST("cache/large collections: fields of every size, rewrites, sorted-set ranks, RENAME and COPY") {
  Cache c(8, kSingle);
  auto base = c.used_memory();
  auto val = [](int i, int round) { return std::string(static_cast<std::size_t>((i * 37 + round * 101) % 1400 + 1), static_cast<char>('a' + (i + round) % 26)); };
  // fields from 1 byte to past 1 KiB
  for (int round = 0; round < 3; ++round)
    CHECK(c.with("h", Type::hash, Access::create, [&](Obj* o) {
            auto& m = static_cast<HashObj*>(o)->map();
            for (int i = 0; i < 600; ++i) m.put("field-" + std::to_string(i), val(i, round));
          }) == Status::ok);
  c.with("h", Type::hash, Access::read, [&](Obj* o) {
    auto& m = static_cast<HashObj*>(o)->map();
    CHECK_EQ(m.size(), 600u);
    for (int i = 0; i < 600; ++i) CHECK(m.find("field-" + std::to_string(i)) == std::optional<std::string_view>(val(i, 2)));
  });
  c.with("h", Type::hash, Access::write, [&](Obj* o) {
    auto& m = static_cast<HashObj*>(o)->map();
    for (int i = 0; i < 600; i += 2) CHECK(m.erase("field-" + std::to_string(i)));
  });
  bool done = false;
  CHECK(c.rename("h", "moved-hash", false, done) == Status::ok && done);
  CHECK(c.with("moved-hash", Type::hash, Access::write, [&](Obj* o) {
          auto& m = static_cast<HashObj*>(o)->map();
          CHECK_EQ(m.size(), 300u);
          for (int i = 1; i < 600; i += 2) CHECK(m.find("field-" + std::to_string(i)) == std::optional<std::string_view>(val(i, 2)));
          for (int i = 0; i < 600; i += 2) m.put("field-" + std::to_string(i), "back");
        }) == Status::ok);
  // a sorted set indexes its members by entry address: rewrites must keep ranks right
  CHECK(c.with("z", Type::zset, Access::create, [&](Obj* o) {
          auto* z = static_cast<ZSetObj*>(o);
          for (int i = 0; i < 1000; ++i) {
            double s = 1000 - i;
            z->add("m" + std::to_string(i), s, {});
          }
          for (int i = 0; i < 1000; i += 3) CHECK(z->remove("m" + std::to_string(i)));
          for (int i = 1; i < 1000; i += 3) {
            double s = i;
            z->add("m" + std::to_string(i), s, {});
          }
        }) == Status::ok);
  c.with("z", Type::zset, Access::read, [&](Obj* o) {
    auto* z = static_cast<ZSetObj*>(o);
    CHECK_EQ(z->size(), 666u);
    double prev = -1;
    std::size_t seen = 0;
    z->range_rank(0, z->size() - 1, false, [&](std::string_view, double s) {
      CHECK(s >= prev);
      prev = s;
      ++seen;
    });
    CHECK_EQ(seen, 666u);
    CHECK(z->score("m1") == std::optional<double>(1.0));
    CHECK(z->score("m2") == std::optional<double>(998.0));
  });
  CHECK(c.copy("z", "z2", false, done) == Status::ok && done);
  CHECK(c.with("s", Type::set, Access::create, [&](Obj* o) {
          for (int i = 0; i < 5000; ++i) static_cast<SetObj*>(o)->map().put("member-" + std::to_string(i), {});
        }) == Status::ok);
  CHECK(c.used_memory() > base + 5000 * 16);
  CHECK(c.del("moved-hash") && c.del("z") && c.del("z2") && c.del("s"));
  CHECK_EQ(c.used_memory(), base);
}

TEST("cache/algorithms: HyperLogLog error, geohash round trip and distances, bit-field overflow") {
  using namespace rstratix::cache::algo;
  // HyperLogLog: standard error 0.81%; allow 3% at each size, and merging two halves gives
  // the same registers as adding everything to one value
  std::string all = hll_empty(), a = hll_empty(), b = hll_empty();
  CHECK_EQ(all.size(), kHllDenseBytes);
  CHECK(hll_valid(all));
  CHECK(!hll_valid("HYLLnot a value"));
  std::vector<std::uint8_t> regs(kHllRegisters);
  std::size_t lo = 0, hi = 0;
  for (int i = 1; i <= 200000; ++i) {
    auto el = "el:" + std::to_string(i);
    hll_add(all, el, lo, hi);
    hll_add(i % 2 ? a : b, el, lo, hi);
    if (i == 10 || i == 1000 || i == 50000 || i == 200000) {
      CHECK(hll_registers(all, regs.data(), false));
      auto est = static_cast<double>(hll_count(regs.data()));
      CHECK(std::abs(est - i) <= 0.03 * i + 1);
    }
  }
  CHECK(!hll_add(all, "el:5", lo, hi));  // already counted: no register changes
  std::vector<std::uint8_t> m(kHllRegisters);
  CHECK(hll_registers(a, m.data(), false) && hll_registers(b, m.data(), true));
  CHECK(hll_registers(all, regs.data(), false));
  CHECK(m == regs);
  CHECK(hll_dense(m.data()).substr(kHllHeader) == all.substr(kHllHeader));

  // geohash: the cell centre is within a cell's size of the point; known distances
  for (auto [lon, lat] : {std::pair{13.361389, 38.115556}, {-122.4194, 37.7749}, {179.9, -85.0}, {-180.0, 85.05}, {0.0, 0.0}}) {
    CHECK(geo_valid(lon, lat));
    auto p = geo_decode(geo_encode(lon, lat));
    CHECK(std::abs(p.lon - lon) < 1e-5 && std::abs(p.lat - lat) < 1e-5);
  }
  CHECK(!geo_valid(10, 86) && !geo_valid(181, 0));
  auto d = geo_distance({13.361389, 38.115556}, {15.087269, 37.502669});
  CHECK(std::abs(d - 166274.15) < 1);
  CHECK_EQ(geo_hash_string(geo_encode(13.361389, 38.115556)), std::string("sqc8b49rny0"));
  CHECK_EQ(geo_unit("KM"), 1000.0);
  CHECK_EQ(geo_unit("parsec"), 0.0);
  std::vector<std::pair<std::uint64_t, std::uint64_t>> ranges;
  CHECK(geo_ranges({15, 37}, 200000, 200000, ranges));
  CHECK(!ranges.empty());
  for (auto [x, y] : {std::pair{13.361389, 38.115556}, {15.087269, 37.502669}}) {  // both inside 200 km boxes' cells
    auto s = geo_encode(x, y);
    bool in = false;
    for (auto [f, t] : ranges) in |= s >= f && s < t;
    CHECK(in || geo_distance({15, 37}, {x, y}) > 200000);
  }

  // bit fields
  BitType u8, i5, u63, i64;
  CHECK(parse_bit_type("u8", u8) && parse_bit_type("i5", i5) && parse_bit_type("u63", u63) && parse_bit_type("i64", i64));
  CHECK(!parse_bit_type("u64", u8) && !parse_bit_type("i0", u8) && !parse_bit_type("x8", u8));
  std::int64_t out = 0;
  CHECK(bf_fit(300, u8, Overflow::wrap, out) && out == 44);
  CHECK(bf_fit(300, u8, Overflow::sat, out) && out == 255);
  CHECK(!bf_fit(300, u8, Overflow::fail, out));
  CHECK(bf_fit(-17, i5, Overflow::wrap, out) && out == 15);
  CHECK(bf_fit(-17, i5, Overflow::sat, out) && out == -16);
  CHECK(bf_fit(i128(INT64_MAX) + 1, i64, Overflow::wrap, out) && out == INT64_MIN);
  CHECK(bf_fit(i128(INT64_MAX) + 1, i64, Overflow::sat, out) && out == INT64_MAX);
  std::string buf;
  bf_set(buf, 3, i5, -7);
  CHECK_EQ(buf.size(), 1u);
  CHECK_EQ(bf_get(buf, 3, i5), -7);
  CHECK_EQ(bf_get(buf, 100, u8), 0);  // past the end reads 0
  bf_set(buf, 70, u63, (std::int64_t(1) << 62) + 5);
  CHECK_EQ(bf_get(buf, 70, u63), (std::int64_t(1) << 62) + 5);
  CHECK_EQ(bf_get(buf, 3, i5), -7);
}

TEST("cache/sorted set scores keep every bit, in both encodings and through the change between them") {
  using cache::ZSetObj;
  const double inf = std::numeric_limits<double>::infinity();
  std::vector<double> scores{0.0, -0.0, 1, -1, 127, 128, -128, -129, 255, 32767, 32768, -32769, 8388607, 8388608, 1735689600, -1735689600,
                             1735689600123, 9007199254740991.0, -9007199254740991.0, 9007199254740992.0, 1e300, -1e300, 0.1, -2.5, 1e-310, inf, -inf};
  auto same = [](double a, double b) { return std::bit_cast<std::uint64_t>(a) == std::bit_cast<std::uint64_t>(b); };
  ZSetObj z;
  std::map<std::string, double> ref;
  auto check = [&] {
    CHECK_EQ(z.size(), ref.size());
    for (auto& [m, s] : ref) CHECK(z.score(m) && same(*z.score(m), s));
    std::size_t n = 0;
    double last = -inf;
    z.range_rank(0, z.size() - 1, false, [&](std::string_view m, double s) {
      CHECK(last <= s && same(ref.at(std::string(m)), s));
      last = s, ++n;
    });
    CHECK_EQ(n, ref.size());
  };
  auto put = [&](const std::string& m, double s) {
    double x = s;
    z.add(m, x, {});
    if (!ref.contains(m) || ref[m] != s) ref[m] = s;  // 0 and -0 are equal: nothing to update
  };
  for (std::size_t i = 0; i < scores.size(); ++i) put("m" + std::to_string(i), scores[i]);
  CHECK_EQ(z.encoding(), "listpack");
  check();
  for (std::size_t i = 0; i < scores.size(); ++i) put("m" + std::to_string(i), scores[(i + 1) % scores.size()]);  // other lengths
  check();
  for (int i = 0; i < 300; ++i) put("n" + std::to_string(i), i * 1.0);
  CHECK_EQ(z.encoding(), "skiplist");
  check();
  for (std::size_t i = 0; i < scores.size(); ++i) put("m" + std::to_string(i), scores[i]);
  check();
  std::unique_ptr<cache::Obj> copy(z.clone());
  CHECK_EQ(copy->size(), z.size());
  CHECK(copy->mem() >= sizeof(ZSetObj));
}
