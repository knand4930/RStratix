#include "rstratix/ops/trace.hpp"

#include <algorithm>
#include <boost/json.hpp>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <mutex>
#include <thread>

#include "rstratix/common/clock.hpp"
#include "rstratix/common/ids.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/common/metrics.hpp"
#include "rstratix/net/http_client.hpp"

namespace rstratix::trace {

namespace json = boost::json;

namespace detail {
std::atomic<bool> on{false};
}

namespace {
auto& m_exported = metrics::Registry::global().counter("rstratix_trace_spans_exported_total", "", "Trace spans accepted by the collector");
auto& m_dropped = metrics::Registry::global().counter("rstratix_trace_spans_dropped_total", "", "Trace spans lost: queue full or collector unreachable");
auto& m_failed = metrics::Registry::global().counter("rstratix_trace_export_failures_total", "", "Failed requests to the trace collector");
std::atomic<double> g_ratio{0};

bool hex(std::string_view s) {
  return std::ranges::all_of(s, [](char c) { return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'); });
}
bool zero(std::string_view s) { return s.find_first_not_of('0') == s.npos; }
}  // namespace

std::optional<Context> parse_traceparent(std::string_view s) {
  if (s.size() < 55 || s[2] != '-' || s[35] != '-' || s[52] != '-') return std::nullopt;
  auto ver = s.substr(0, 2), tid = s.substr(3, 32), sid = s.substr(36, 16), fl = s.substr(53, 2);
  if (!hex(ver) || ver == "ff" || !hex(tid) || zero(tid) || !hex(sid) || zero(sid) || !hex(fl)) return std::nullopt;
  if (ver == "00" ? s.size() != 55 : s.size() > 55 && s[55] != '-') return std::nullopt;
  auto low = fl[1] <= '9' ? fl[1] - '0' : fl[1] - 'a' + 10;
  return Context{std::string(tid), std::string(sid), (low & 1) != 0};
}
std::string to_traceparent(const Context& c) { return "00-" + c.trace_id + "-" + c.span_id + (c.sampled ? "-01" : "-00"); }

struct Exporter {
  Settings s;
  std::mutex mu;
  std::condition_variable cv;
  std::deque<json::object> q;
  bool stop = false;
  std::thread th;

  explicit Exporter(Settings x) : s(std::move(x)) { th = std::thread([this] { run(); }); }
  ~Exporter() {
    {
      std::lock_guard lk(mu);
      stop = true;
    }
    cv.notify_all();
    th.join();
  }

  static json::object encode(const Span& sp, std::int64_t end_ns) {
    json::array at;
    for (auto& [k, v] : sp.attrs_) at.push_back(json::object{{"key", k}, {"value", {{"stringValue", v}}}});
    for (auto& [k, v] : sp.nums_) at.push_back(json::object{{"key", k}, {"value", {{"intValue", std::to_string(v)}}}});
    json::object o{{"traceId", sp.ctx_.trace_id}, {"spanId", sp.ctx_.span_id}, {"name", sp.name_}, {"kind", static_cast<int>(sp.kind_)},
                   {"startTimeUnixNano", std::to_string(sp.start_ns_)}, {"endTimeUnixNano", std::to_string(end_ns)}, {"attributes", std::move(at)}};
    if (!sp.parent_.empty()) o["parentSpanId"] = sp.parent_;
    o["status"] = sp.ok_ ? json::object{{"code", 1}} : json::object{{"code", 2}, {"message", sp.why_}};
    return o;
  }
  void add(const Span& sp, std::int64_t end_ns) {
    auto o = encode(sp, end_ns);
    bool wake;
    {
      std::lock_guard lk(mu);
      if (stop || q.size() >= s.queue_limit) return m_dropped.inc();
      q.push_back(std::move(o));
      wake = q.size() == 512;  // otherwise the sender's own rhythm is soon enough
    }
    if (wake) cv.notify_one();
  }

  bool send(json::array spans) {
    auto attr = [](const char* k, const std::string& v) { return json::object{{"key", k}, {"value", {{"stringValue", v}}}}; };
    json::object body{{"resourceSpans",
                       json::array{json::object{
                           {"resource", {{"attributes", {attr("service.name", "rstratix"), attr("service.version", s.version), attr("service.instance.id", s.node)}}}},
                           {"scopeSpans", json::array{json::object{{"scope", {{"name", "rstratix"}}}, {"spans", std::move(spans)}}}}}}}};
    net::HttpClientRequest r;
    r.url = s.endpoint;
    r.method = "POST";
    r.body = json::serialize(body);
    r.ca_file = s.ca_file;
    r.headers = {{"Content-Type", "application/json"}};
    for (std::size_t i = 0; i < s.headers.size();) {
      auto e = std::min(s.headers.find(',', i), s.headers.size());
      if (auto eq = s.headers.find('=', i); eq < e) r.headers.emplace_back(s.headers.substr(i, eq - i), s.headers.substr(eq + 1, e - eq - 1));
      i = e + 1;
    }
    r.timeout = std::chrono::milliseconds(2000);
    for (int tries = 0;; ++tries) {
      auto res = net::http_fetch(r);
      if (res && res->status / 100 == 2) return true;
      m_failed.inc();
      // Only what the OTLP specification calls retryable, and not while stopping.
      bool again = !res || res->status == 429 || res->status == 502 || res->status == 503 || res->status == 504;
      std::unique_lock lk(mu);
      if (!again || tries == 2 || stop || cv.wait_for(lk, std::chrono::milliseconds(250 << tries), [&] { return stop; })) {
        lk.unlock();
        auto now = mono_us();
        if (now - last_warn > 60'000'000) {
          last_warn = now;
          log::emit(log::Level::warn, "trace", "the trace collector does not accept spans",
                    {{"endpoint", s.endpoint}, {"error", res ? "HTTP status " + std::to_string(res->status) : res.error().message}});
        }
        return false;
      }
    }
  }
  std::int64_t last_warn = -60'000'001;

  void run() {
    log::set_thread_service("trace-export");
    for (;;) {
      json::array batch;
      bool last;
      {
        std::unique_lock lk(mu);
        cv.wait_for(lk, std::chrono::seconds(1), [&] { return stop || q.size() >= 512; });
        for (; !q.empty() && batch.size() < 512; q.pop_front()) batch.push_back(std::move(q.front()));
        last = stop && q.empty();
      }
      if (auto n = batch.size()) {
        if (send(std::move(batch))) {
          m_exported.inc(n);
        } else {
          m_dropped.inc(n);
          std::lock_guard lk(mu);
          if (stop) {  // no collector: do not hold up the shutdown
            m_dropped.inc(q.size());
            q.clear();
            last = true;
          }
        }
      }
      if (last) return;
    }
  }
};

namespace {
std::mutex g_mu;
std::shared_ptr<Exporter> g_exporter;
std::shared_ptr<Exporter> exporter() {
  std::lock_guard lk(g_mu);
  return g_exporter;
}
}  // namespace

void configure(const Settings& s) {
  shutdown();
  if (s.endpoint.empty()) return;
  g_ratio = std::clamp(s.sample_ratio, 0.0, 1.0);
  auto e = std::make_shared<Exporter>(s);
  std::lock_guard lk(g_mu);
  g_exporter = std::move(e);
  detail::on = true;
}

void shutdown() {
  std::shared_ptr<Exporter> e;
  {
    std::lock_guard lk(g_mu);
    detail::on = false;
    e = std::move(g_exporter);
    g_exporter.reset();
  }
}

Span::Span(std::string name, Kind kind, Context ctx, std::string parent)
    : name_(std::move(name)), parent_(std::move(parent)), kind_(kind), ctx_(std::move(ctx)),
      start_ns_(std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::system_clock::now().time_since_epoch()).count()),
      start_mono_(mono_us()) {}

Span::~Span() {
  // The duration comes from the monotonic clock: a clock step cannot make it negative.
  if (auto e = exporter()) e->add(*this, start_ns_ + (mono_us() - start_mono_) * 1000);
}

SpanPtr start(std::string name, Kind kind, std::string_view traceparent) {
  if (!enabled()) return nullptr;
  if (auto p = parse_traceparent(traceparent)) {
    if (!p->sampled) return nullptr;
    return std::make_shared<Span>(std::move(name), kind, Context{p->trace_id, random_hex(8), true}, p->span_id);
  }
  auto ratio = g_ratio.load(std::memory_order_relaxed);
  if (ratio <= 0) return nullptr;
  auto id = random_hex(16);
  if (ratio < 1 && static_cast<double>(std::stoull(id.substr(18), nullptr, 16) >> 3) >= ratio * static_cast<double>(1ull << 53)) return nullptr;
  return std::make_shared<Span>(std::move(name), kind, Context{std::move(id), random_hex(8), true}, "");
}

SpanPtr start_publish(const std::string& dest, const std::vector<Message>& ms) {
  if (!enabled()) return nullptr;
  for (auto& m : ms)
    if (auto sp = start_publish(dest, m)) {
      sp->attr("messaging.batch.message_count", static_cast<std::int64_t>(ms.size()));
      return sp;
    }
  return nullptr;
}
SpanPtr start_publish(const std::string& dest, const Message& m) {
  if (!enabled()) return nullptr;
  auto* tp = m.header("traceparent");
  if (!tp) return nullptr;
  auto c = parse_traceparent(*tp);
  if (!c || !c->sampled) return nullptr;
  auto sp = std::make_shared<Span>("store " + dest, Kind::server, Context{c->trace_id, random_hex(8), true}, c->span_id);
  sp->attr("messaging.system", "rstratix");
  sp->attr("messaging.destination.name", dest);
  return sp;
}

Stats stats() { return {m_exported.value(), m_dropped.value(), m_failed.value()}; }

}  // namespace rstratix::trace
