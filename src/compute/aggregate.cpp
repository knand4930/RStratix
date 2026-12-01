// `aggregate` stream processor: tumbling-window numeric statistics over a JSON field.
//
// Params (JSON object):
//   field           dot path into the JSON payload ("metrics.latency_ms"; numeric segments
//                   index arrays). Empty/absent: the payload itself must be a JSON number.
//                   Missing or non-numeric values are counted as `skipped`.
//   window          count-based tumbling window: emit after N numeric samples (N > 0)
//   window_ms       time-based tumbling window aligned to multiples of window_ms on the
//                   message timestamp (timestamp_ms, or the wall clock when 0). A window
//                   closes when the first message of a later window arrives (no timers).
//                   At least one of window / window_ms is required; with both, whichever
//                   closes first. Late messages (older than the open window) join it.
//   group_by        "subject", "key" or a header name: independent windows per value
//   max_groups      bound on open windows (default 10000); the least recently updated
//                   window is evicted and emitted early with "partial": true
//   stats           subset of count,sum,mean,min,max,stddev,variance,p50,p90,p95,p99,
//                   ewma,slope,anomalies (default count,mean,min,max,p50,p95,p99)
//   ewma_alpha      default 0.2
//   slope_x         "time" (default; slope per second of message time) or "index"
//                   (per sample). `slope` also emits `intercept` (value at the window's
//                   first sample) and `r2`.
//   anomaly_k       `anomalies` = samples with |x - mean| > k * stddev (default 3)
//   output_subject  subject of the emitted message (default "<subject>.agg")
//
// Behaviour: input messages are consumed (empty result) until a window closes; then one
// message is emitted with payload
//   {"field", "group", "window_start_ms", "window_end_ms", "count", "skipped", <stats>}
// (statistics that are undefined, e.g. stddev of one sample, are null) and header
// `aggregate-engine: cpp|fortran`. The kernels run once per window over its contiguous
// std::vector<double> (batch calls only, never per message). Window state lives in memory:
// it is not checkpointed with the pipeline position, so a restart drops open windows.
#include "rstratix/compute/aggregate.hpp"

#include <algorithm>
#include <charconv>
#include <cmath>
#include <list>
#include <mutex>
#include <span>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "rstratix/common/clock.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/compute/engine.hpp"

namespace rstratix::compute {

namespace json = boost::json;

namespace {

enum class Stat { count, sum, mean, min, max, stddev, variance, p50, p90, p95, p99, ewma, slope, anomalies };

struct StatName {
  std::string_view name;
  Stat stat;
};
constexpr StatName kStats[] = {{"count", Stat::count},   {"sum", Stat::sum},     {"mean", Stat::mean},
                               {"min", Stat::min},       {"max", Stat::max},     {"stddev", Stat::stddev},
                               {"variance", Stat::variance}, {"p50", Stat::p50}, {"p90", Stat::p90},
                               {"p95", Stat::p95},       {"p99", Stat::p99},     {"ewma", Stat::ewma},
                               {"slope", Stat::slope},   {"anomalies", Stat::anomalies}};

double prob(Stat s) {
  switch (s) {
    case Stat::p50: return 0.50;
    case Stat::p90: return 0.90;
    case Stat::p95: return 0.95;
    case Stat::p99: return 0.99;
    default: return -1.0;
  }
}

json::value num_or_null(double v) { return std::isfinite(v) ? json::value(v) : json::value(nullptr); }

enum class GroupBy { none, subject, key, header };

struct Params {
  std::string field;
  std::vector<std::string> path;
  std::size_t window = 0;
  std::int64_t window_ms = 0;
  GroupBy group_by = GroupBy::none;
  std::string group_header;
  std::size_t max_groups = 10000;
  std::vector<std::pair<std::string, Stat>> stats;
  double alpha = 0.2;
  double anomaly_k = 3.0;
  bool slope_time = true;
  std::string output_subject;
  bool need_summary = false, need_ewma = false, need_slope = false, need_anomalies = false;
  std::vector<double> probs;  // distinct requested quantile probabilities
};

bool parse_params(const json::object& p, Params& c, std::string& error) {
  c.field = jsonu::str(p, "field");
  for (std::size_t b = 0; !c.field.empty();) {
    auto e = c.field.find('.', b);
    c.path.push_back(c.field.substr(b, e == std::string::npos ? std::string::npos : e - b));
    if (c.path.back().empty()) return error = "field: empty path segment", false;
    if (e == std::string::npos) break;
    b = e + 1;
  }
  auto window = jsonu::num<double>(p, "window", 0);
  auto window_ms = jsonu::num<double>(p, "window_ms", 0);
  if (window < 0 || window_ms < 0) return error = "window and window_ms must be > 0", false;
  c.window = static_cast<std::size_t>(window);
  c.window_ms = static_cast<std::int64_t>(window_ms);
  if (!c.window && !c.window_ms) return error = "window (sample count > 0) or window_ms (> 0) is required", false;
  if (auto g = jsonu::str(p, "group_by"); g == "subject")
    c.group_by = GroupBy::subject;
  else if (g == "key")
    c.group_by = GroupBy::key;
  else if (!g.empty())
    c.group_by = GroupBy::header, c.group_header = g;
  c.max_groups = jsonu::num<std::size_t>(p, "max_groups", 10000);
  if (!c.max_groups) return error = "max_groups must be > 0", false;
  auto names = p.contains("stats") ? jsonu::strs(p, "stats")
                                   : std::vector<std::string>{"count", "mean", "min", "max", "p50", "p95", "p99"};
  if (names.empty()) return error = "stats: expected a non-empty list of names", false;
  for (auto& n : names) {
    auto it = std::find_if(std::begin(kStats), std::end(kStats), [&](auto& s) { return s.name == n; });
    if (it == std::end(kStats)) return error = "stats: unknown statistic " + n, false;
    if (std::any_of(c.stats.begin(), c.stats.end(), [&](auto& s) { return s.second == it->stat; })) continue;
    c.stats.emplace_back(n, it->stat);
    switch (it->stat) {
      case Stat::p50: case Stat::p90: case Stat::p95: case Stat::p99: c.probs.push_back(prob(it->stat)); break;
      case Stat::ewma: c.need_ewma = true; break;
      case Stat::slope: c.need_slope = true; break;
      case Stat::anomalies: c.need_anomalies = c.need_summary = true; break;
      default: c.need_summary = true;
    }
  }
  c.alpha = jsonu::num<double>(p, "ewma_alpha", 0.2);
  if (!(c.alpha > 0 && c.alpha <= 1)) return error = "ewma_alpha must be in (0, 1]", false;
  c.anomaly_k = jsonu::num<double>(p, "anomaly_k", 3.0);
  if (!(c.anomaly_k >= 0)) return error = "anomaly_k must be >= 0", false;
  auto sx = jsonu::str(p, "slope_x", "time");
  if (sx != "time" && sx != "index") return error = "slope_x must be time|index", false;
  c.slope_time = sx == "time";
  c.output_subject = jsonu::str(p, "output_subject");
  return true;
}

// Extracts the numeric value at `path` from a JSON payload.
bool extract(std::string_view payload, const std::vector<std::string>& path, double& out) {
  unsigned char buf[4096];
  json::monotonic_resource mr(buf, sizeof buf);
  boost::system::error_code ec;
  auto doc = json::parse(payload, ec, &mr);
  if (ec) return false;
  const json::value* v = &doc;
  for (auto& seg : path) {
    if (auto* o = v->if_object()) {
      v = o->if_contains(seg);
    } else if (auto* a = v->if_array()) {
      std::size_t i = 0;
      auto [ptr, err] = std::from_chars(seg.data(), seg.data() + seg.size(), i);
      v = (err == std::errc{} && ptr == seg.data() + seg.size() && i < a->size()) ? &(*a)[i] : nullptr;
    } else {
      v = nullptr;
    }
    if (!v) return false;
  }
  if (v->is_double()) out = v->get_double();
  else if (v->is_int64()) out = static_cast<double>(v->get_int64());
  else if (v->is_uint64()) out = static_cast<double>(v->get_uint64());
  else return false;
  return true;
}

struct Window {
  std::vector<double> xs;
  std::vector<double> ts;  // seconds since first_ts (only when slope over time is requested)
  std::uint64_t skipped = 0;
  std::int64_t first_ts = 0, last_ts = 0;
  std::int64_t bucket = 0;  // time windows: aligned start
  std::string subject;      // subject of the latest message (default output subject)
  bool open = false;
  std::list<std::string>::iterator lru;
};

class Aggregate final : public StreamProcessor {
 public:
  explicit Aggregate(Params p) : p_(std::move(p)) {}

  std::vector<Message> process(Message m) override {
    std::lock_guard lk(mu_);
    std::vector<Message> out;
    const std::int64_t ts = m.timestamp_ms ? m.timestamp_ms : now_ms();
    std::string key = group_key(m);
    auto it = groups_.find(key);
    if (it == groups_.end()) {
      if (groups_.size() >= p_.max_groups) evict_oldest(out);
      it = groups_.emplace(key, Window{}).first;
      lru_.push_back(key);
      it->second.lru = std::prev(lru_.end());
    } else {
      lru_.splice(lru_.end(), lru_, it->second.lru);
    }
    Window& w = it->second;
    if (p_.window_ms && w.open && ts >= w.bucket + p_.window_ms) emit(w, key, false, out);
    if (w.subject != m.subject) w.subject = m.subject;
    if (!w.open) {
      w.open = true;
      w.first_ts = ts;
      w.bucket = p_.window_ms ? ts - (((ts % p_.window_ms) + p_.window_ms) % p_.window_ms) : ts;
    }
    w.last_ts = std::max(w.last_ts, ts);
    double v = 0;
    if (extract(m.payload, p_.path, v)) {
      w.xs.push_back(v);
      if (p_.need_slope && p_.slope_time) w.ts.push_back(static_cast<double>(ts - w.first_ts) / 1000.0);
      if (p_.window && w.xs.size() >= p_.window) emit(w, key, false, out);
    } else {
      ++w.skipped;
    }
    return out;
  }

 private:
  std::string group_key(const Message& m) const {
    switch (p_.group_by) {
      case GroupBy::subject: return m.subject;
      case GroupBy::key: return m.key;
      case GroupBy::header:
        if (auto* h = m.header(p_.group_header)) return *h;
        return {};
      default: return {};
    }
  }

  void evict_oldest(std::vector<Message>& out) {
    auto key = std::move(lru_.front());
    lru_.pop_front();
    auto node = groups_.extract(key);
    Window& w = node.mapped();
    if (w.open && (!w.xs.empty() || w.skipped)) emit(w, key, true, out);
  }

  void emit(Window& w, const std::string& key, bool partial, std::vector<Message>& out) {
    json::object o;
    o["field"] = p_.field;
    o["group"] = p_.group_by == GroupBy::none ? json::value(nullptr) : json::value(key);
    if (p_.window_ms) {
      o["window_start_ms"] = w.bucket;
      o["window_end_ms"] = w.bucket + p_.window_ms;
    } else {
      o["window_start_ms"] = w.first_ts;
      o["window_end_ms"] = w.last_ts;
    }
    o["count"] = static_cast<std::uint64_t>(w.xs.size());
    o["skipped"] = w.skipped;
    if (partial) o["partial"] = true;
    compute(w, o);

    Message r;
    r.subject = p_.output_subject.empty() ? w.subject + ".agg" : p_.output_subject;
    r.key = key;
    r.timestamp_ms = w.last_ts;
    r.headers.emplace_back("aggregate-engine", std::string(engine_name()));
    r.payload = json::serialize(o);
    out.push_back(std::move(r));

    w.xs.clear();  // keep capacity: the next window reuses the buffers
    w.ts.clear();
    w.skipped = 0;
    w.open = false;
    w.last_ts = 0;
  }

  void compute(Window& w, json::object& o) {
    const std::span<const double> x(w.xs);
    Summary s{};
    s.mean = s.min = s.max = s.variance = s.stddev = std::nan("");
    if (p_.need_summary)
      if (auto r = summary(x)) s = *r;
    double ew = std::nan("");
    if (p_.need_ewma)
      if (auto r = ewma(x, p_.alpha)) ew = *r;
    LinReg lr{0, std::nan(""), std::nan(""), std::nan("")};
    if (p_.need_slope)
      if (auto r = p_.slope_time ? linreg(w.ts, x) : linreg(x)) lr = *r;
    double anomalies = std::nan("");
    if (p_.need_anomalies)
      if (auto r = zscore_count(x, s.mean, s.stddev, p_.anomaly_k)) anomalies = static_cast<double>(*r);
    // quantiles last: they permute the window buffer in place
    double q[4] = {std::nan(""), std::nan(""), std::nan(""), std::nan("")};
    if (!p_.probs.empty()) (void)quantiles(x, w.xs, p_.probs, std::span<double>(q, p_.probs.size()));
    auto qv = [&](Stat st) {
      auto i = std::find(p_.probs.begin(), p_.probs.end(), prob(st)) - p_.probs.begin();
      return q[i];
    };
    for (auto& [name, st] : p_.stats) {
      switch (st) {
        case Stat::count: break;  // always present
        case Stat::sum: o[name] = s.sum; break;
        case Stat::mean: o[name] = num_or_null(s.mean); break;
        case Stat::min: o[name] = num_or_null(s.min); break;
        case Stat::max: o[name] = num_or_null(s.max); break;
        case Stat::stddev: o[name] = num_or_null(s.stddev); break;
        case Stat::variance: o[name] = num_or_null(s.variance); break;
        case Stat::p50: case Stat::p90: case Stat::p95: case Stat::p99: o[name] = num_or_null(qv(st)); break;
        case Stat::ewma: o[name] = num_or_null(ew); break;
        case Stat::slope:
          o["slope"] = num_or_null(lr.slope);
          o["intercept"] = num_or_null(lr.intercept);
          o["r2"] = num_or_null(lr.r2);
          break;
        case Stat::anomalies:
          o[name] = std::isfinite(anomalies) ? json::value(static_cast<std::int64_t>(anomalies)) : json::value(nullptr);
          break;
      }
    }
  }

  Params p_;
  std::mutex mu_;  // pipelines may drive one processor instance from several threads
  std::unordered_map<std::string, Window> groups_;
  std::list<std::string> lru_;  // least recently updated group first
};

}  // namespace

std::unique_ptr<StreamProcessor> make_aggregate(const json::object& params, std::string* error) {
  Params p;
  std::string e;
  if (!parse_params(params, p, e)) {
    if (error) *error = "aggregate: " + e;
    return nullptr;
  }
  return std::make_unique<Aggregate>(std::move(p));
}

void register_processors() {
  static std::once_flag once;
  std::call_once(once, [] {
    Processors::instance().add("aggregate", [](const json::object& p) { return make_aggregate(p); });
  });
}

}  // namespace rstratix::compute
