#pragma once
// Distributed tracing: spans in the OpenTelemetry format, sent to any OTLP/HTTP collector
// (JSON encoding, POST <endpoint>). Contexts travel as W3C `traceparent`, in HTTP headers
// and in message headers.
//
// Off (no endpoint), a call site costs one relaxed atomic load. On, only sampled requests
// make spans; they are queued without waiting and sent by one thread. A slow or missing
// collector loses spans (counted), never requests.
#include <array>
#include <atomic>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "rstratix/common/message.hpp"

namespace rstratix::trace {

struct Context {
  std::string trace_id, span_id;  // 32 and 16 lower-case hex digits
  bool sampled = false;
};
// Strict: version, lengths, hex digits, no all-zero ids.
std::optional<Context> parse_traceparent(std::string_view s);
std::string to_traceparent(const Context& c);

enum class Kind : int { internal = 1, server = 2, client = 3, producer = 4, consumer = 5 };

struct Settings {
  std::string endpoint;  // "" = off; e.g. http://127.0.0.1:4318/v1/traces
  std::string headers;   // extra request headers: "name=value,name=value"
  std::string ca_file;   // https
  double sample_ratio = 0.01;  // of requests that arrive without a trace context
  std::string node, version;
  std::size_t queue_limit = 8192;  // spans waiting to be sent
};

// Applies settings and starts or stops the sender. Stopping sends what is queued (up to 2 s).
void configure(const Settings& s);
void shutdown();

namespace detail {
extern std::atomic<bool> on;
}
inline bool enabled() noexcept { return detail::on.load(std::memory_order_relaxed); }

// One operation, from construction to destruction. Without ok() it counts as failed.
class Span {
 public:
  Span(std::string name, Kind kind, Context ctx, std::string parent);
  ~Span();
  Span(const Span&) = delete;
  Span& operator=(const Span&) = delete;
  void attr(std::string key, std::string value) { attrs_.emplace_back(std::move(key), std::move(value)); }
  void attr(std::string key, std::int64_t value) { nums_.emplace_back(std::move(key), value); }
  void ok() { ok_ = true; }
  void fail(std::string why) { ok_ = false, why_ = std::move(why); }
  const Context& context() const { return ctx_; }

 private:
  friend struct Exporter;
  std::string name_, parent_, why_ = "refused";
  Kind kind_;
  Context ctx_;
  bool ok_ = false;
  std::int64_t start_ns_, start_mono_;
  std::vector<std::pair<std::string, std::string>> attrs_;
  std::vector<std::pair<std::string, std::int64_t>> nums_;
};
using SpanPtr = std::shared_ptr<Span>;  // null = not traced

// Starts a span below `traceparent`, whose sampling decision is followed; without a valid
// one, a new trace is started for `sample_ratio` of the calls.
SpanPtr start(std::string name, Kind kind, std::string_view traceparent);
// Storing messages: traced when one of them carries a sampled `traceparent` header.
SpanPtr start_publish(const std::string& destination, const std::vector<Message>& ms);
SpanPtr start_publish(const std::string& destination, const Message& m);

struct Stats {
  std::uint64_t exported = 0, dropped = 0, failed_requests = 0;
};
Stats stats();

}  // namespace rstratix::trace
