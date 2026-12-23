// Trace contexts, span export to an OTLP collector, and latency quantiles.
#include <boost/asio.hpp>
#include <mutex>

#include "node_fixture.hpp"
#include "rstratix/client/client.hpp"
#include "rstratix/common/metrics.hpp"
#include "rstratix/net/http_client.hpp"
#include "rstratix/ops/trace.hpp"

using namespace rstratix;
using namespace std::chrono_literals;
namespace asio = boost::asio;
namespace json = boost::json;

namespace {
// Answers each HTTP request with `status` and keeps the bodies.
struct Collector {
  asio::io_context io;
  asio::ip::tcp::acceptor acc{io, {asio::ip::make_address("127.0.0.1"), 0}};
  std::mutex mu;
  std::vector<std::string> requests;
  std::atomic<int> fail_first{0};
  std::atomic<bool> stop{false};
  std::thread th{[this] {
    while (!stop) {
      asio::ip::tcp::socket s(io);
      boost::system::error_code e;
      acc.accept(s, e);
      if (e || stop) break;
      std::string in;
      auto n = asio::read_until(s, asio::dynamic_buffer(in), "\r\n\r\n", e);
      auto at = in.find("Content-Length: ");
      auto len = at == std::string::npos ? 0 : std::stoul(in.substr(at + 16));
      while (!e && in.size() < n + len) {
        char b[4096];
        auto k = s.read_some(asio::buffer(b), e);
        in.append(b, k);
      }
      bool bad = fail_first.load() > 0 && fail_first.fetch_sub(1) > 0;
      if (!bad) {
        std::lock_guard lk(mu);
        requests.push_back(in);
      }
      std::string out = std::string("HTTP/1.1 ") + (bad ? "503 Busy" : "200 OK") + "\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}";
      asio::write(s, asio::buffer(out), e);
    }
  }};
  ~Collector() {
    stop = true;
    asio::ip::tcp::socket s(io);
    boost::system::error_code e;
    s.connect(acc.local_endpoint(), e);
    th.join();
  }
  std::string url() const { return "http://127.0.0.1:" + std::to_string(acc.local_endpoint().port()) + "/v1/traces"; }
  std::vector<json::object> spans() {
    std::lock_guard lk(mu);
    std::vector<json::object> v;
    for (auto& r : requests) {
      auto b = json::parse(r.substr(r.find("\r\n\r\n") + 4));
      for (auto& s : b.at("resourceSpans").at(0).at("scopeSpans").at(0).at("spans").as_array()) v.push_back(s.as_object());
    }
    return v;
  }
  std::optional<json::object> find(const std::string& name) {
    for (auto& s : spans())
      if (s.at("name").as_string() == name) return s;
    return std::nullopt;
  }
};
const std::string kTrace = "4bf92f3577b34da6a3ce929d0e0e4736", kParent = "00f067aa0ba902b7";
}  // namespace

TEST("trace/traceparent: what the W3C recommendation accepts and refuses") {
  auto c = trace::parse_traceparent("00-" + kTrace + "-" + kParent + "-01");
  CHECK(c && c->sampled && c->trace_id == kTrace && c->span_id == kParent);
  CHECK_EQ(trace::to_traceparent(*c), "00-" + kTrace + "-" + kParent + "-01");
  CHECK(!trace::parse_traceparent("00-" + kTrace + "-" + kParent + "-00")->sampled);
  CHECK(trace::parse_traceparent("cc-" + kTrace + "-" + kParent + "-01-what-comes-later").has_value());
  for (auto& bad : {std::string(), "00-" + kTrace + "-" + kParent, "ff-" + kTrace + "-" + kParent + "-01", "00-" + std::string(32, '0') + "-" + kParent + "-01",
                    "00-" + kTrace + "-" + std::string(16, '0') + "-01", "00-" + kTrace + "-" + kParent + "-01-x", "00-" + std::string(32, 'G') + "-" + kParent + "-01",
                    "00_" + kTrace + "-" + kParent + "-01"})
    CHECK(!trace::parse_traceparent(bad));
}

TEST("trace/export: HTTP requests and stored messages become spans of the caller's trace") {
  Collector col;
  col.fail_first = 1;  // the first attempt is refused: sent again
  auto lost = trace::stats().dropped;
  {
    TestNode n([&](Config& c) {
      c.trace_endpoint = col.url();
      c.trace_headers = "x-key=abc";
      c.trace_sample_per_million = 0;  // only what the caller already traces
      c.auth_required = false;
    });
    net::HttpClientRequest r;
    r.url = "http://127.0.0.1:" + std::to_string(n.rt->http_port()) + "/api/v1/nothing?secret=1";
    CHECK(net::http_fetch(r).has_value());  // no context: not sampled
    r.headers = {{"traceparent", "00-" + kTrace + "-" + kParent + "-01"}};
    auto res = REQUIRE_OK(net::http_fetch(r));
    auto back = trace::parse_traceparent(res.headers["traceparent"]);
    CHECK(back && back->trace_id == kTrace && back->span_id != kParent);

    client::Options o;
    o.port = n.rt->tcp_port();
    auto c = REQUIRE_OK(client::Client::connect(o));
    StreamConfig sc;
    sc.name = "events";
    REQUIRE_OK(n.rt->broker().create_stream(sc));
    Message m;
    m.subject = "events", m.payload = "x";
    REQUIRE_OK(c->publish_stream("events", m));
    m.headers = {{"traceparent", "00-" + kTrace + "-" + kParent + "-01"}};
    REQUIRE_OK(c->publish_stream("events", m));
    CHECK(rtest::eventually([&] { return col.find("store events") && col.find("GET /api/v1/nothing"); }, 8s));
    CHECK_EQ(col.spans().size(), 2u);
    auto s = *col.find("store events");
    CHECK_EQ(s.at("traceId").as_string(), kTrace);
    CHECK_EQ(s.at("parentSpanId").as_string(), kParent);
    CHECK_EQ(s.at("status").at("code").as_int64(), 1);
    CHECK(std::stoll(std::string(s.at("endTimeUnixNano").as_string())) >= std::stoll(std::string(s.at("startTimeUnixNano").as_string())));
    CHECK(col.requests.front().find("x-key: abc") != std::string::npos);
  }
  CHECK(!trace::enabled());
  CHECK_EQ(trace::stats().dropped, lost);
}

TEST("trace/sampling ratio, and a missing collector only loses spans") {
  {
    Collector col;
    trace::configure({col.url(), "", "", 0.25, "n", "v"});
    int n = 0;
    for (int i = 0; i < 4000; ++i)
      if (auto s = trace::start("op", trace::Kind::internal, "")) s->ok(), ++n;
    CHECK(n > 800 && n < 1200);
    trace::shutdown();
    CHECK_EQ(col.spans().size(), static_cast<std::size_t>(n));
  }
  auto before = trace::stats();
  trace::configure({"http://127.0.0.1:1/v1/traces", "", "", 1, "n", "v", 100});
  auto t0 = std::chrono::steady_clock::now();
  for (int i = 0; i < 1000; ++i) trace::start("op", trace::Kind::internal, "")->ok();
  CHECK(std::chrono::steady_clock::now() - t0 < 1s);
  trace::shutdown();
  CHECK(std::chrono::steady_clock::now() - t0 < 6s);
  CHECK_EQ(trace::stats().dropped - before.dropped, 1000u);
}

TEST("metrics/histogram quantiles are at most a quarter above the true value") {
  metrics::Histogram h;
  for (std::uint64_t us = 0; us < 200'000; us += us < 100 ? 1 : us / 50) {
    auto b = metrics::Histogram::slot_bound_us(metrics::Histogram::slot_of(us));
    CHECK(b >= us);
    if (us > 4) CHECK(static_cast<double>(b) <= static_cast<double>(us) * 1.25 + 1);
  }
  for (std::uint64_t us = 1; us <= 100'000; ++us) h.observe_us(us);
  for (double q : {0.5, 0.95, 0.99, 0.999, 0.9999}) {
    auto v = static_cast<double>(h.quantile_us(q));
    CHECK(v >= q * 100'000 && v <= q * 100'000 * 1.25 + 1);
  }
  std::uint64_t total = 0;
  for (std::size_t i = 0; i <= metrics::Histogram::kBuckets; ++i) total += h.bucket(i);
  CHECK_EQ(total, 100'000u);
  CHECK_EQ(h.bucket(10), 512u);  // 513..1024, as before
}
