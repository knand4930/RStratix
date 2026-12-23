#include <algorithm>
#include <cmath>
#include <limits>
#include <numeric>

#include "rstratix/broker/broker.hpp"
#include "rstratix/compute/aggregate.hpp"
#include "rstratix/compute/engine.hpp"
#include "test.hpp"

using namespace rstratix;
using namespace rstratix::compute;
namespace json = boost::json;

// REQUIRE_OK for the compute facade's std::expected<T, int> (RSX_* status codes); more
// specialised than the generic rtest::unwrap, so it is chosen for compute results.
namespace rtest {
template <class T>
T unwrap(std::expected<T, int>&& r, const char* expr, const char* file, int line) {
  if (!r) throw Failure(std::format("{}:{}: {} failed: {}", file, line, expr, status_message(r.error())));
  if constexpr (!std::is_void_v<T>) return std::move(*r);
}
}  // namespace rtest

namespace {

constexpr double kNaN = std::numeric_limits<double>::quiet_NaN();

std::vector<Engine> engines() {
  std::vector<Engine> e{Engine::cpp};
  if (fortran_available()) e.push_back(Engine::fortran);
  return e;
}

bool near(double a, double b, double rel, double abs_tol = 0.0) {
  if (std::isnan(a) || std::isnan(b)) return std::isnan(a) && std::isnan(b);
  if (a == b) return true;
  return std::fabs(a - b) <= rel * std::max(std::fabs(a), std::fabs(b)) + abs_tol;
}
#define CHECK_NEAR(a, b, rel)                                                                                   \
  do {                                                                                                          \
    double va_ = (a), vb_ = (b);                                                                                \
    if (!near(va_, vb_, (rel), 1e-300))                                                                         \
      throw rtest::Failure(std::format("{}:{}: CHECK_NEAR({}, {}) failed: {} vs {}", __FILE__, __LINE__, #a, #b, \
                                       va_, vb_));                                                              \
  } while (0)

std::vector<double> normal_samples(std::size_t n, std::uint32_t seed, double offset = 0.0, double scale = 1.0) {
  std::mt19937_64 rng(seed);
  std::normal_distribution<double> d(0.0, scale);
  std::vector<double> v(n);
  for (auto& x : v) x = offset + d(rng);
  return v;
}

// Naive references in long double.
struct Ref {
  long double count = 0, sum = 0, mean = 0, var = 0, mn = 0, mx = 0;
};
Ref reference(const std::vector<double>& x) {
  Ref r;
  std::vector<double> v;
  for (double e : x)
    if (!std::isnan(e)) v.push_back(e);
  r.count = v.size();
  if (v.empty()) return r;
  for (double e : v) r.sum += e;
  r.mean = r.sum / r.count;
  long double ss = 0;
  for (double e : v) ss += (e - r.mean) * (e - r.mean);
  r.var = v.size() > 1 ? ss / (r.count - 1) : 0;
  r.mn = *std::min_element(v.begin(), v.end());
  r.mx = *std::max_element(v.begin(), v.end());
  return r;
}
double ref_quantile(std::vector<double> x, double p) {
  std::erase_if(x, [](double e) { return std::isnan(e); });
  if (x.empty()) return kNaN;
  std::sort(x.begin(), x.end());
  double h = (x.size() - 1) * p;
  auto lo = static_cast<std::size_t>(std::floor(h));
  double frac = h - lo;
  return frac > 0 ? x[lo] + frac * (x[lo + 1] - x[lo]) : x[lo];
}

const std::vector<std::size_t> kSizes{0, 1, 2, 3, 4, 5, 7, 255, 256, 257, 1000, 4099};

}  // namespace

// ------------------------------------------------------------------ kernels

TEST("compute/summary matches a long-double reference on both engines") {
  for (auto e : engines())
    for (auto n : kSizes) {
      auto x = normal_samples(n, 7 + static_cast<std::uint32_t>(n), 10.0, 3.0);
      auto s = REQUIRE_OK(summary(x, e));
      auto r = reference(x);
      CHECK_EQ(s.count, static_cast<std::int64_t>(n));
      CHECK_EQ(s.nan_count, 0);
      if (n == 0) {
        CHECK_EQ(s.sum, 0.0);
        CHECK(std::isnan(s.mean) && std::isnan(s.min) && std::isnan(s.max) && std::isnan(s.variance));
        continue;
      }
      CHECK_NEAR(s.sum, static_cast<double>(r.sum), 1e-12);
      CHECK_NEAR(s.mean, static_cast<double>(r.mean), 1e-13);
      CHECK_EQ(s.min, static_cast<double>(r.mn));
      CHECK_EQ(s.max, static_cast<double>(r.mx));
      if (n == 1) {
        CHECK(std::isnan(s.variance) && std::isnan(s.stddev));
      } else {
        CHECK_NEAR(s.variance, static_cast<double>(r.var), 1e-12);
        CHECK_NEAR(s.stddev, std::sqrt(static_cast<double>(r.var)), 1e-12);
      }
    }
}

TEST("compute/summary is accurate with a large offset (1e9 + noise)") {
  auto x = normal_samples(100'000, 42, 1e9, 1.0);
  auto r = reference(x);
  // a textbook one-pass sum-of-squares formula loses everything here
  double s = 0, s2 = 0;
  for (double e : x) s += e, s2 += e * e;
  const double n = static_cast<double>(x.size());
  double naive = (s2 - s * s / n) / (n - 1);
  CHECK(!near(naive, static_cast<double>(r.var), 1e-3));
  for (auto e : engines()) {
    auto sm = REQUIRE_OK(summary(x, e));
    CHECK_NEAR(sm.mean, static_cast<double>(r.mean), 1e-14);
    CHECK_NEAR(sm.variance, static_cast<double>(r.var), 1e-9);
  }
  // offset outlier first: no shifted-data pitfall either
  x.insert(x.begin(), 0.0);
  r = reference(x);
  for (auto e : engines()) CHECK_NEAR(REQUIRE_OK(summary(x, e)).variance, static_cast<double>(r.var), 1e-9);
}

TEST("compute/engines agree within 1e-12") {
  if (!fortran_available()) return;
  for (auto n : {64u, 1000u, 65536u}) {
    auto x = normal_samples(n, n, 5.0, 2.0);
    auto a = REQUIRE_OK(summary(x, Engine::cpp)), b = REQUIRE_OK(summary(x, Engine::fortran));
    CHECK_EQ(a.count, b.count);
    CHECK_NEAR(a.sum, b.sum, 1e-12);
    CHECK_NEAR(a.mean, b.mean, 1e-12);
    CHECK_NEAR(a.variance, b.variance, 1e-12);
    CHECK_EQ(a.min, b.min);
    CHECK_EQ(a.max, b.max);
    std::vector<double> p{0, 0.5, 0.95, 0.99, 1};
    CHECK(REQUIRE_OK(quantiles(x, p, Engine::cpp)) == REQUIRE_OK(quantiles(x, p, Engine::fortran)));
    CHECK_NEAR(REQUIRE_OK(ewma(x, 0.1, Engine::cpp)), REQUIRE_OK(ewma(x, 0.1, Engine::fortran)), 1e-12);
    auto la = REQUIRE_OK(linreg(x, Engine::cpp)), lb = REQUIRE_OK(linreg(x, Engine::fortran));
    CHECK_NEAR(la.slope, lb.slope, 1e-12);
    CHECK_NEAR(la.intercept, lb.intercept, 1e-12);
    CHECK_NEAR(la.r2, lb.r2, 1e-10);
    CHECK_EQ(REQUIRE_OK(anomaly_count(x, 2.0, Engine::cpp)), REQUIRE_OK(anomaly_count(x, 2.0, Engine::fortran)));
  }
}

TEST("compute/quantiles: type 7, selection and sort paths, edge probabilities") {
  std::vector<double> few{0, 0.01, 0.25, 0.5, 0.9, 0.99, 1};                         // selection (k <= 8)
  std::vector<double> many{1, 0.5, 0, 0.1, 0.2, 0.3, 0.4, 0.6, 0.7, 0.8, 0.95, 0.99};  // full sort (k > 8)
  for (auto e : engines())
    for (auto n : kSizes)
      for (auto* ps : {&few, &many}) {
        auto x = normal_samples(n, 99 + static_cast<std::uint32_t>(n));
        if (n > 3) x[n / 3] = x[n / 2];  // duplicates
        auto q = REQUIRE_OK(quantiles(x, *ps, e));
        // The samples are of size 1, so rounding is too, even where the quantile is close to 0
        // (a relative limit would depend on whether the compiler fuses multiply and add).
        for (std::size_t j = 0; j < ps->size(); ++j) CHECK(q[j] == ref_quantile(x, (*ps)[j]) || std::abs(q[j] - ref_quantile(x, (*ps)[j])) <= 2e-15 || !n);
        if (n) {
          CHECK_EQ(q[ps == &few ? 0 : 2], *std::min_element(x.begin(), x.end()));
          CHECK_EQ(q[ps == &few ? 6 : 0], *std::max_element(x.begin(), x.end()));
        }
      }
  // numpy: np.quantile([1, 2, 3, 4], [0.25, 0.5, 0.9]) == [1.75, 2.5, 3.7]
  for (auto e : engines()) {
    std::vector<double> x{4, 1, 3, 2}, p{0.25, 0.5, 0.9};
    auto q = REQUIRE_OK(quantiles(x, p, e));
    CHECK_NEAR(q[0], 1.75, 1e-15);
    CHECK_NEAR(q[1], 2.5, 1e-15);
    CHECK_NEAR(q[2], 3.7, 1e-15);
    // in place: scratch == x
    std::vector<double> qq(3);
    REQUIRE_OK(quantiles(x, x, p, qq, e));
    CHECK(qq == q);
    // sorted / reverse-sorted / constant inputs (worst cases for naive quickselect)
    std::vector<double> asc(5000), desc(5000), cst(5000, 7.0);
    std::iota(asc.begin(), asc.end(), 0.0);
    std::iota(desc.rbegin(), desc.rend(), 0.0);
    for (auto* v : {&asc, &desc}) CHECK_NEAR(REQUIRE_OK(quantiles(*v, std::vector<double>{0.5}, e))[0], 2499.5, 1e-15);
    CHECK_EQ(REQUIRE_OK(quantiles(cst, many, e))[3], 7.0);
  }
}

TEST("compute/NaN samples are skipped consistently") {
  std::vector<double> x{1, kNaN, 2, 3, kNaN, 4};
  std::vector<double> clean{1, 2, 3, 4};
  for (auto e : engines()) {
    auto s = REQUIRE_OK(summary(x, e));
    CHECK_EQ(s.count, 4);
    CHECK_EQ(s.nan_count, 2);
    CHECK_EQ(s.mean, 2.5);
    CHECK_EQ(s.min, 1.0);
    CHECK_EQ(s.max, 4.0);
    CHECK_NEAR(s.variance, 5.0 / 3.0, 1e-15);
    CHECK(REQUIRE_OK(quantiles(x, std::vector<double>{0, 0.5, 1}, e)) == (std::vector<double>{1, 2.5, 4}));
    CHECK_EQ(REQUIRE_OK(ewma(x, 0.5, e)), REQUIRE_OK(ewma(clean, 0.5, e)));
    std::vector<double> series(x.size());
    REQUIRE_OK(ewma_series(x, 0.5, series, e));
    CHECK_EQ(series[0], 1.0);
    CHECK_EQ(series[1], 1.0);  // NaN leaves the average unchanged
    CHECK_EQ(series[2], 1.5);
    std::vector<double> lead{kNaN, kNaN, 5};
    std::vector<double> ls(3);
    REQUIRE_OK(ewma_series(lead, 0.5, ls, e));
    CHECK(std::isnan(ls[0]) && std::isnan(ls[1]) && ls[2] == 5.0);
    auto lr = REQUIRE_OK(linreg(x, e));  // t = index; NaN pairs skipped
    CHECK_EQ(lr.count, 4);
    std::vector<double> all_nan{kNaN, kNaN};
    auto sn = REQUIRE_OK(summary(all_nan, e));
    CHECK_EQ(sn.count, 0);
    CHECK_EQ(sn.nan_count, 2);
    CHECK(std::isnan(sn.mean) && std::isnan(sn.min));
    CHECK(std::isnan(REQUIRE_OK(quantiles(all_nan, std::vector<double>{0.5}, e))[0]));
    CHECK(std::isnan(REQUIRE_OK(ewma(all_nan, 0.5, e))));
    CHECK_EQ(REQUIRE_OK(zscore_count(x, 2.5, 1.0, 1.0, e)), 2);  // 1 and 4; NaNs never count
  }
}

TEST("compute/ewma, linreg and zscore match references") {
  for (auto e : engines()) {
    auto x = normal_samples(1000, 5);
    double s = x[0];
    for (std::size_t i = 1; i < x.size(); ++i) s = 0.2 * x[i] + 0.8 * s;
    CHECK_NEAR(REQUIRE_OK(ewma(x, 0.2, e)), s, 1e-14);
    CHECK_EQ(REQUIRE_OK(ewma(x, 1.0, e)), x.back());
    // y = 3 + 0.5 t exactly
    std::vector<double> t, y;
    for (int i = 0; i < 100; ++i) t.push_back(1e6 + i * 2.0), y.push_back(3 + 0.5 * (1e6 + i * 2.0));
    auto lr = REQUIRE_OK(linreg(t, y, e));
    CHECK_EQ(lr.count, 100);
    CHECK_NEAR(lr.slope, 0.5, 1e-12);
    CHECK_NEAR(lr.intercept, 3.0, 1e-6);
    CHECK_NEAR(lr.r2, 1.0, 1e-12);
    // noisy: compare with the closed form in long double
    auto noise = normal_samples(500, 11);
    std::vector<double> yy(500);
    for (std::size_t i = 0; i < 500; ++i) yy[i] = 10 - 0.03 * i + noise[i];
    long double mt = 249.5L, my = 0, sxx = 0, sxy = 0, syy = 0;
    for (double v : yy) my += v;
    my /= 500;
    for (std::size_t i = 0; i < 500; ++i) sxx += (i - mt) * (i - mt), sxy += (i - mt) * (yy[i] - my), syy += (yy[i] - my) * (yy[i] - my);
    auto l2 = REQUIRE_OK(linreg(yy, e));
    CHECK_NEAR(l2.slope, static_cast<double>(sxy / sxx), 1e-12);
    CHECK_NEAR(l2.intercept, static_cast<double>(my - sxy / sxx * mt), 1e-12);
    CHECK_NEAR(l2.r2, static_cast<double>(sxy * sxy / (sxx * syy)), 1e-10);
    // degenerate
    CHECK(std::isnan(REQUIRE_OK(linreg(std::vector<double>{1.0}, e)).slope));
    auto flat = REQUIRE_OK(linreg(std::vector<double>{2, 2, 2}, e));
    CHECK_EQ(flat.slope, 0.0);
    CHECK_EQ(flat.r2, 1.0);
    auto same_t = REQUIRE_OK(linreg(std::vector<double>{1, 1}, std::vector<double>{1, 2}, e));
    CHECK(std::isnan(same_t.slope) && std::isnan(same_t.r2));
    // zscore
    auto sm = REQUIRE_OK(summary(x, e));
    std::int64_t ref = 0;
    for (double v : x) ref += std::fabs(v - sm.mean) > 2 * sm.stddev;
    CHECK_EQ(REQUIRE_OK(anomaly_count(x, 2.0, e)), ref);
    CHECK_EQ(REQUIRE_OK(zscore_count(x, sm.mean, sm.stddev, 0.0, e)), 1000);
  }
}

TEST("compute/error codes are identical across engines") {
  for (auto e : engines()) {
    const auto& k = *kernel_table(e);
    double x[4] = {1, 2, 3, 4}, sc[4], p[2] = {0.5, 1.5}, q[2];
    rsx_summary s;
    rsx_linreg l;
    std::int64_t c;
    double last;
    CHECK_EQ(k.summary(x, -1, &s), RSX_ELENGTH);
    CHECK_EQ(k.summary(nullptr, 3, &s), RSX_ENULL);
    CHECK_EQ(k.summary(x, 3, nullptr), RSX_ENULL);
    CHECK_EQ(k.summary(nullptr, 0, &s), RSX_OK);
    CHECK_EQ(s.count, 0);
    CHECK_EQ(k.quantiles(x, 4, sc, p, 2, q), RSX_EDOMAIN);
    p[1] = -0.0;
    CHECK_EQ(k.quantiles(x, 4, sc, p, 2, q), RSX_OK);
    p[1] = kNaN;
    CHECK_EQ(k.quantiles(x, 4, sc, p, 2, q), RSX_EDOMAIN);
    CHECK_EQ(k.quantiles(x, 4, nullptr, p, 1, q), RSX_ENULL);
    CHECK_EQ(k.quantiles(x, 4, sc, nullptr, 1, q), RSX_ENULL);
    CHECK_EQ(k.quantiles(x, -4, sc, p, 1, q), RSX_ELENGTH);
    CHECK_EQ(k.quantiles(x, 4, sc, p, -1, q), RSX_ELENGTH);
    CHECK_EQ(k.quantiles(nullptr, 0, nullptr, nullptr, 0, nullptr), RSX_OK);
    CHECK_EQ(k.ewma(x, 4, 0.0, nullptr, &last), RSX_EDOMAIN);
    CHECK_EQ(k.ewma(x, 4, 1.5, nullptr, &last), RSX_EDOMAIN);
    CHECK_EQ(k.ewma(x, 4, kNaN, nullptr, &last), RSX_EDOMAIN);
    CHECK_EQ(k.ewma(nullptr, 4, 0.5, nullptr, &last), RSX_ENULL);
    CHECK_EQ(k.ewma(nullptr, 0, 0.5, nullptr, &last), RSX_OK);
    CHECK(std::isnan(last));
    CHECK_EQ(k.ewma(x, 4, 0.5, nullptr, nullptr), RSX_OK);
    CHECK_EQ(k.linreg(nullptr, nullptr, 2, &l), RSX_ENULL);
    CHECK_EQ(k.linreg(nullptr, x, 4, nullptr), RSX_ENULL);
    CHECK_EQ(k.linreg(nullptr, x, -1, &l), RSX_ELENGTH);
    CHECK_EQ(k.linreg(nullptr, nullptr, 0, &l), RSX_OK);
    CHECK_EQ(l.count, 0);
    CHECK_EQ(k.zscore_count(x, 4, 0, 1, -1, &c), RSX_EDOMAIN);
    CHECK_EQ(k.zscore_count(x, 4, 0, 1, kNaN, &c), RSX_EDOMAIN);
    CHECK_EQ(k.zscore_count(x, 4, 0, 1, 1, nullptr), RSX_ENULL);
    CHECK_EQ(k.zscore_count(nullptr, 0, 0, 1, 1, &c), RSX_OK);
    CHECK_EQ(c, 0);
  }
  // facade-level span checks
  std::vector<double> x{1, 2, 3}, small(2), p{0.5}, q0;
  CHECK_EQ(quantiles(x, small, p, std::span<double>(q0)).error(), RSX_ELENGTH);
  CHECK_EQ(linreg(x, small).error(), RSX_ELENGTH);
  CHECK(std::string_view(status_message(RSX_EDOMAIN)) == "parameter out of domain");
}

TEST("compute/engine selection") {
  CHECK(set_engine("auto"));
  CHECK_EQ(engine_mode(), "auto");
  for (std::size_t i = 0; i < kKernelCount; ++i) CHECK(engine_for(static_cast<Kernel>(i)) == auto_engine(static_cast<Kernel>(i)));
  CHECK(!set_engine("gpu"));
  CHECK_EQ(engine_mode(), "auto");
  CHECK(set_engine("cpp"));
  CHECK_EQ(engine_name(), "cpp");
  CHECK(engine_for(Kernel::quantiles) == Engine::cpp);
#ifdef RSTRATIX_HAVE_FORTRAN
  CHECK(fortran_available());
  CHECK(kernel_table(Engine::fortran) != nullptr);
  CHECK(set_engine("fortran"));
  CHECK_EQ(engine_name(), "fortran");
  CHECK(engine_for(Kernel::summary) == Engine::fortran);
#else
  CHECK(!fortran_available());
  CHECK(kernel_table(Engine::fortran) == nullptr);
  CHECK(!set_engine("fortran"));
  CHECK_EQ(engine_mode(), "cpp");  // unchanged
  for (std::size_t i = 0; i < kKernelCount; ++i) CHECK(auto_engine(static_cast<Kernel>(i)) == Engine::cpp);
  CHECK_EQ(summary(std::vector<double>{1.0}, Engine::fortran).error(), RSX_EUNAVAIL);
#endif
  CHECK(set_engine("auto"));
}

// ------------------------------------------------------------------ aggregate processor

namespace {
Message metric(std::string subject, std::string payload, std::int64_t ts = 0) {
  Message m;
  m.subject = std::move(subject);
  m.payload = std::move(payload);
  m.timestamp_ms = ts;
  return m;
}
json::object payload_of(const Message& m) { return json::parse(m.payload).as_object(); }
std::unique_ptr<StreamProcessor> make(std::string_view params) {
  std::string err;
  auto p = make_aggregate(json::parse(params).as_object(), &err);
  if (!p) throw rtest::Failure("make_aggregate: " + err);
  return p;
}
}  // namespace

TEST("compute/aggregate emits one message per count window") {
  auto p = make(R"({"field": "metrics.latency_ms", "window": 5})");
  std::vector<Message> out;
  for (int i = 1; i <= 12; ++i) {
    auto r = p->process(metric("svc.api", std::format(R"({{"metrics": {{"latency_ms": {}}}}})", i), 1000 + i));
    if (i % 5) CHECK(r.empty());
    out.insert(out.end(), r.begin(), r.end());
  }
  CHECK_EQ(out.size(), 2u);
  auto& m = out[0];
  CHECK_EQ(m.subject, "svc.api.agg");
  CHECK(m.header("aggregate-engine") != nullptr);
  CHECK_EQ(*m.header("aggregate-engine"), std::string(engine_name()));
  auto o = payload_of(m);
  CHECK_EQ(o.at("field").as_string(), "metrics.latency_ms");
  CHECK(o.at("group").is_null());
  CHECK_EQ(o.at("count").to_number<int>(), 5);
  CHECK_EQ(o.at("skipped").to_number<int>(), 0);
  CHECK_EQ(o.at("window_start_ms").to_number<std::int64_t>(), 1001);
  CHECK_EQ(o.at("window_end_ms").to_number<std::int64_t>(), 1005);
  CHECK_EQ(o.at("mean").to_number<double>(), 3.0);
  CHECK_EQ(o.at("min").to_number<double>(), 1.0);
  CHECK_EQ(o.at("max").to_number<double>(), 5.0);
  CHECK_EQ(o.at("p50").to_number<double>(), 3.0);
  CHECK_NEAR(o.at("p95").to_number<double>(), 4.8, 1e-12);
  CHECK_NEAR(o.at("p99").to_number<double>(), 4.96, 1e-12);
  CHECK(!o.contains("stddev"));  // not in the default stat set
  auto o2 = payload_of(out[1]);
  CHECK_EQ(o2.at("mean").to_number<double>(), 8.0);
  CHECK_EQ(o2.at("window_start_ms").to_number<std::int64_t>(), 1006);
}

TEST("compute/aggregate stats subset, skipped values and output subject") {
  auto p = make(R"({"field": "v", "window": 4, "stats": ["sum", "stddev", "ewma", "slope", "p90", "anomalies"],
                    "ewma_alpha": 0.5, "output_subject": "stats.out"})");
  std::vector<Message> out;
  const char* payloads[] = {R"({"v": 2})", R"({"v": "x"})", "not json", R"({"w": 1})", R"({"v": 4})",
                            R"({"v": 6.5})", R"({"v": true})", R"({"v": 8})"};
  std::int64_t ts = 10'000;
  for (auto* pl : payloads) {
    auto r = p->process(metric("in", pl, ts));
    ts += 2000;
    out.insert(out.end(), r.begin(), r.end());
  }
  CHECK_EQ(out.size(), 1u);
  CHECK_EQ(out[0].subject, "stats.out");
  auto o = payload_of(out[0]);
  CHECK_EQ(o.at("count").to_number<int>(), 4);
  CHECK_EQ(o.at("skipped").to_number<int>(), 4);
  CHECK_EQ(o.at("sum").to_number<double>(), 20.5);
  for (auto k : {"mean", "min", "max", "p50"}) CHECK(!o.contains(k));
  std::vector<double> v{2, 4, 6.5, 8};
  auto s = REQUIRE_OK(summary(v));
  CHECK_NEAR(o.at("stddev").to_number<double>(), s.stddev, 1e-15);
  CHECK_NEAR(o.at("ewma").to_number<double>(), REQUIRE_OK(ewma(v, 0.5)), 1e-15);
  CHECK_NEAR(o.at("p90").to_number<double>(), ref_quantile(v, 0.9), 1e-15);
  // samples at t = 0, 8, 10, 14 s (relative to the first)
  auto lr = REQUIRE_OK(linreg(std::vector<double>{0, 8, 10, 14}, v));
  CHECK_NEAR(o.at("slope").to_number<double>(), lr.slope, 1e-12);
  CHECK_NEAR(o.at("intercept").to_number<double>(), lr.intercept, 1e-12);
  CHECK(o.contains("r2"));
  CHECK_EQ(o.at("anomalies").to_number<int>(), 0);
}

TEST("compute/aggregate group_by keeps independent windows and evicts the oldest") {
  auto p = make(R"({"field": "", "window": 3, "group_by": "host", "max_groups": 2, "stats": ["sum"]})");
  auto mk = [](const char* host, double v) {
    auto m = metric("cpu", std::format("{}", v), 1);
    m.headers.emplace_back("host", host);
    return m;
  };
  std::vector<Message> out;
  auto feed = [&](const char* h, double v) {
    auto r = p->process(mk(h, v));
    out.insert(out.end(), r.begin(), r.end());
  };
  feed("a", 1), feed("b", 10), feed("a", 2), feed("b", 20), feed("a", 3);
  CHECK_EQ(out.size(), 1u);
  auto o = payload_of(out[0]);
  CHECK_EQ(o.at("group").as_string(), "a");
  CHECK_EQ(o.at("sum").to_number<double>(), 6.0);
  CHECK_EQ(out[0].key, "a");
  // a third group evicts the least recently updated one (b), emitted as partial
  feed("c", 100);
  CHECK_EQ(out.size(), 2u);
  o = payload_of(out[1]);
  CHECK_EQ(o.at("group").as_string(), "b");
  CHECK(o.at("partial").as_bool());
  CHECK_EQ(o.at("count").to_number<int>(), 2);
  CHECK_EQ(o.at("sum").to_number<double>(), 30.0);
  // group_by subject
  auto ps = make(R"({"field": "x", "window": 2, "group_by": "subject", "stats": ["mean"]})");
  std::vector<Message> o2;
  for (auto [s, v] : {std::pair{"d1", 1}, {"d2", 5}, {"d1", 3}, {"d2", 7}}) {
    auto r = ps->process(metric(s, std::format(R"({{"x": {}}})", v), 5));
    o2.insert(o2.end(), r.begin(), r.end());
  }
  CHECK_EQ(o2.size(), 2u);
  CHECK_EQ(o2[0].subject, "d1.agg");
  CHECK_EQ(payload_of(o2[0]).at("mean").to_number<double>(), 2.0);
  CHECK_EQ(payload_of(o2[1]).at("group").as_string(), "d2");
  CHECK_EQ(payload_of(o2[1]).at("mean").to_number<double>(), 6.0);
}

TEST("compute/aggregate time windows and parameter validation") {
  auto p = make(R"({"field": "a.0", "window_ms": 1000, "stats": ["count", "max"]})");
  std::vector<Message> out;
  for (auto [ts, v] : {std::pair{5100, 1}, {5500, 4}, {5999, 2}, {6000, 9}, {6200, 1}, {8100, 3}}) {
    auto r = p->process(metric("t", std::format(R"({{"a": [{}, 0]}})", v), ts));
    out.insert(out.end(), r.begin(), r.end());
  }
  CHECK_EQ(out.size(), 2u);
  auto o = payload_of(out[0]);
  CHECK_EQ(o.at("window_start_ms").to_number<std::int64_t>(), 5000);
  CHECK_EQ(o.at("window_end_ms").to_number<std::int64_t>(), 6000);
  CHECK_EQ(o.at("count").to_number<int>(), 3);
  CHECK_EQ(o.at("max").to_number<double>(), 4.0);
  o = payload_of(out[1]);
  CHECK_EQ(o.at("window_start_ms").to_number<std::int64_t>(), 6000);
  CHECK_EQ(o.at("count").to_number<int>(), 2);
  // undefined statistics are null
  auto one = make(R"({"field": "v", "window": 1, "stats": ["stddev", "mean"]})");
  auto r = one->process(metric("s", R"({"v": 1})", 1));
  CHECK(payload_of(r.at(0)).at("stddev").is_null());
  CHECK_EQ(payload_of(r.at(0)).at("mean").to_number<double>(), 1.0);
  // invalid params
  std::string err;
  for (auto bad : {R"({"field": "v"})", R"({"field": "v", "window": 0})", R"({"field": "v", "window": -3})",
                   R"({"field": "v", "window": 5, "stats": ["p42"]})", R"({"field": "v", "window": 5, "ewma_alpha": 0})",
                   R"({"field": "v..w", "window": 5})", R"({"field": "v", "window": 5, "slope_x": "x"})"}) {
    CHECK(!make_aggregate(json::parse(bad).as_object(), &err));
    CHECK(!err.empty());
  }
  register_processors();
  CHECK(Processors::instance().contains("aggregate"));
  CHECK(Processors::instance().create("aggregate", json::parse(R"({"window": 2})").as_object()) != nullptr);
}

TEST("compute/aggregate step in a broker pipeline end to end") {
  register_processors();
  rtest::TempDir d;
  Config c;
  c.data_dir = d.str();
  c.fsync = FsyncPolicy::never;
  c.tick_interval_ms = 5;
  Broker b(c);
  b.start();
  StreamConfig src;
  src.name = "metrics";
  src.subjects = {"metrics.>"};
  REQUIRE_OK(b.create_stream(src));
  StreamConfig dst;
  dst.name = "rollups";
  dst.subjects = {"rollup.>"};
  REQUIRE_OK(b.create_stream(dst));
  auto pc = REQUIRE_OK(PipelineConfig::from_json(json::parse(R"({
    "name": "latency-rollup", "source_stream": "metrics",
    "steps": [{"processor": "aggregate", "params": {"field": "latency_ms", "window": 100,
               "group_by": "subject", "stats": ["count", "mean", "p99"], "output_subject": "rollup.latency"}}]
  })").as_object()));
  REQUIRE_OK(b.create_pipeline(pc));
  for (int i = 0; i < 250; ++i) {
    auto m = metric(i % 2 ? "metrics.api" : "metrics.db", std::format(R"({{"latency_ms": {}}})", i));
    REQUIRE_OK(b.publish(m));
  }
  // 125 samples per subject -> one closed window of 100 each
  CHECK(rtest::eventually([&] { return b.stream("rollups")->end_offset(0) == 2; }));
  auto out = REQUIRE_OK(b.fetch("rollups", 0, 0, 10, 1 << 20));
  CHECK_EQ(out.size(), 2u);
  double means[2];
  for (std::size_t i = 0; i < 2; ++i) {
    CHECK_EQ(out[i].subject, "rollup.latency");
    CHECK(out[i].header("aggregate-engine") != nullptr);
    auto o = payload_of(out[i]);
    CHECK_EQ(o.at("count").to_number<int>(), 100);
    means[i] = o.at("mean").to_number<double>();
  }
  std::sort(means, means + 2);
  CHECK_EQ(means[0], 99.0);   // db: 0, 2, ..., 198
  CHECK_EQ(means[1], 100.0);  // api: 1, 3, ..., 199
  b.stop();
}
