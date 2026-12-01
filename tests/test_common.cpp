#include "rstratix/common/bytes.hpp"
#include "rstratix/common/config.hpp"
#include "rstratix/common/crc32c.hpp"
#include "rstratix/common/message.hpp"
#include "rstratix/common/metrics.hpp"
#include "test.hpp"

using namespace rstratix;

TEST("common/crc32c known vector") {
  CHECK_EQ(crc32c("123456789"), 0xE3069283u);
  CHECK_EQ(crc32c(""), 0u);
  std::string big(100'003, 'x');  // exercises 8-byte hardware loop + tail
  CHECK_EQ(crc32c(big), crc32c(0, big.data(), big.size()));
}

TEST("common/varint and fixed roundtrip") {
  std::string b;
  Writer w(b);
  for (std::uint64_t v : {0ull, 1ull, 127ull, 128ull, 300ull, ~0ull}) w.varint(v);
  for (std::int64_t v : std::initializer_list<std::int64_t>{0, -1, 1, -123456789, INT64_MIN, INT64_MAX}) w.svarint(v);
  w.fixed<std::uint32_t>(0xdeadbeef);
  Reader r(b);
  for (std::uint64_t v : {0ull, 1ull, 127ull, 128ull, 300ull, ~0ull}) CHECK_EQ(r.varint(), v);
  for (std::int64_t v : std::initializer_list<std::int64_t>{0, -1, 1, -123456789, INT64_MIN, INT64_MAX}) CHECK_EQ(r.svarint(), v);
  CHECK_EQ(r.fixed<std::uint32_t>(), 0xdeadbeefu);
  CHECK(r.empty());
  bool threw = false;
  try {
    r.u8();
  } catch (const DecodeError&) {
    threw = true;
  }
  CHECK(threw);
}

TEST("common/message encode decode") {
  Message m;
  m.subject = "orders.eu";
  m.key = "k1";
  m.payload = std::string("bin\0ary", 7);
  m.headers = {{"a", "1"}, {"b", ""}};
  m.reply_to = "_INBOX.x";
  m.msg_id = "id-1";
  m.timestamp_ms = 1234;
  m.deliver_at_ms = 99;
  m.expires_at_ms = -5;
  m.priority = 7;
  m.offset = 42;
  std::string b;
  Writer w(b);
  encode_message(w, m);
  Reader r(b);
  auto d = decode_message(r);
  CHECK_EQ(d.subject, m.subject);
  CHECK_EQ(d.key, m.key);
  CHECK_EQ(d.payload, m.payload);
  CHECK(d.headers == m.headers);
  CHECK_EQ(d.reply_to, m.reply_to);
  CHECK_EQ(d.msg_id, m.msg_id);
  CHECK_EQ(d.timestamp_ms, 1234);
  CHECK_EQ(d.deliver_at_ms, 99);
  CHECK_EQ(d.expires_at_ms, -5);
  CHECK_EQ(d.priority, 7);
  CHECK_EQ(d.offset, 42u);
  // truncated input must throw, never crash
  for (std::size_t cut = 0; cut < b.size(); ++cut) {
    Reader tr(std::string_view(b).substr(0, cut));
    bool threw = false;
    try {
      decode_message(tr);
    } catch (const DecodeError&) {
      threw = true;
    }
    CHECK(threw);
  }
}

TEST("common/config flags env and validation") {
  Config c;
  const char* argv[] = {"x", "--tcp-port=5000", "--fsync=always", "--max_payload=0", "--cpu_affinity=0-2,5"};
  CHECK(!Config::load(c, 5, argv));
  CHECK_EQ(c.tcp_port, 5000);
  CHECK(c.fsync == FsyncPolicy::always);
  CHECK_EQ(parse_cpu_list(c.cpu_affinity), (std::vector<int>{0, 1, 2, 5}));
  const char* bad[] = {"x", "--tcp_port=notanumber"};
  CHECK(Config::load(c, 2, bad).has_value());
  const char* unknown[] = {"x", "--nope=1"};
  CHECK(Config::load(c, 2, unknown).has_value());
  CHECK(Config::is_dynamic("publish_rate"));
  CHECK(!Config::is_dynamic("data_dir"));
  CHECK(!c.dump().contains("tls_key"));
}

TEST("common/metrics prometheus exposition") {
  auto& reg = metrics::Registry::global();
  reg.counter("test_counter_total", "k=\"v\"", "help text").inc(3);
  auto& h = reg.histogram("test_latency_seconds");
  for (int i = 1; i <= 100; ++i) h.observe_us(static_cast<std::uint64_t>(i));
  auto text = reg.render_prometheus();
  CHECK(text.find("test_counter_total{k=\"v\"} 3") != std::string::npos);
  CHECK(text.find("test_latency_seconds_count 100") != std::string::npos);
  CHECK(h.quantile_us(0.5) >= 32 && h.quantile_us(0.5) <= 64);
}
