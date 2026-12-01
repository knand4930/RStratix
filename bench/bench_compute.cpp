// Compute-kernel benchmark: C++ vs Fortran engines (rstratix-bench --only=compute).
//   --reps=N       best-of-N samples per measurement (default 7)
//   --budget=N     elements processed per sample (default 4000000)
//   --messages=N   messages for the aggregate processor throughput run (default 300000)
#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstring>
#include <format>
#include <functional>
#include <iostream>
#include <random>
#include <string>
#include <string_view>
#include <vector>

#include "rstratix/compute/aggregate.hpp"
#include "rstratix/compute/engine.hpp"

using namespace rstratix;
using namespace rstratix::compute;

namespace {

using Clock = std::chrono::steady_clock;

volatile double g_sink = 0;  // defeats dead-code elimination

struct Opts {
  int reps = 7;
  std::size_t budget = 4'000'000;
  std::size_t messages = 300'000;
};

// Best-of-reps time of `iters` calls of fn, in ns per call.
double best_ns(int reps, std::size_t iters, const std::function<void()>& fn) {
  for (int w = 0; w < 2; ++w) fn();  // warmup
  double best = 1e300;
  for (int r = 0; r < reps; ++r) {
    auto t0 = Clock::now();
    for (std::size_t i = 0; i < iters; ++i) fn();
    double ns = std::chrono::duration<double, std::nano>(Clock::now() - t0).count() / static_cast<double>(iters);
    best = std::min(best, ns);
  }
  return best;
}

std::vector<double> data(std::size_t n) {
  std::mt19937_64 rng(12345);
  std::normal_distribution<double> d(100.0, 15.0);
  std::vector<double> v(n);
  for (auto& x : v) x = d(rng);
  return v;
}

// One kernel invocation on x through the engine's C ABI table.
std::function<void()> kernel_call(Kernel k, const KernelTable& t, const std::vector<double>& x, std::vector<double>& scratch) {
  const auto n = static_cast<std::int64_t>(x.size());
  static const double probs[4] = {0.5, 0.9, 0.95, 0.99};
  switch (k) {
    case Kernel::summary:
      return [&t, &x, n] {
        rsx_summary s;
        t.summary(x.data(), n, &s);
        g_sink = g_sink + s.variance;
      };
    case Kernel::quantiles:
      // includes the copy into the scratch buffer (the kernel permutes its input)
      return [&t, &x, &scratch, n] {
        double q[4];
        std::memcpy(scratch.data(), x.data(), x.size() * sizeof(double));
        t.quantiles(scratch.data(), n, scratch.data(), probs, 4, q);
        g_sink = g_sink + q[3];
      };
    case Kernel::ewma:
      return [&t, &x, n] {
        double last = 0;
        t.ewma(x.data(), n, 0.2, nullptr, &last);
        g_sink = g_sink + last;
      };
    case Kernel::linreg:
      return [&t, &x, n] {
        rsx_linreg r;
        t.linreg(nullptr, x.data(), n, &r);
        g_sink = g_sink + r.slope;
      };
    case Kernel::zscore:
      return [&t, &x, n] {
        std::int64_t c = 0;
        t.zscore_count(x.data(), n, 100.0, 15.0, 2.0, &c);
        g_sink = g_sink + static_cast<double>(c);
      };
  }
  return [] {};
}

double aggregate_throughput(std::size_t messages) {
  register_processors();
  auto p = make_aggregate(boost::json::parse(R"({"field": "metrics.latency_ms", "window": 1000})").as_object());
  std::vector<Message> in;
  in.reserve(4096);
  std::mt19937_64 rng(7);
  std::lognormal_distribution<double> d(3.0, 0.5);
  for (std::size_t i = 0; i < 4096; ++i) {
    Message m;
    m.subject = "svc.api";
    m.timestamp_ms = 1'700'000'000'000 + static_cast<std::int64_t>(i);
    m.payload = std::format(R"({{"host":"node-1","metrics":{{"latency_ms":{:.3f},"bytes":{}}}}})", d(rng), i * 17);
    in.push_back(std::move(m));
  }
  std::size_t emitted = 0;
  for (std::size_t i = 0; i < 20'000; ++i) emitted += p->process(in[i % in.size()]).size();  // warmup
  double best = 0;
  for (int r = 0; r < 3; ++r) {
    auto t0 = Clock::now();
    for (std::size_t i = 0; i < messages; ++i) emitted += p->process(in[i % in.size()]).size();
    double s = std::chrono::duration<double>(Clock::now() - t0).count();
    best = std::max(best, static_cast<double>(messages) / s);
  }
  g_sink = g_sink + static_cast<double>(emitted);
  return best;
}

// Same kernels on the same window buffer as the processor does, without JSON parsing.
double window_kernels_ns(Engine e, int reps) {
  auto x = data(1000);
  std::vector<double> w(1000);
  static const double probs[3] = {0.5, 0.95, 0.99};
  const auto& t = *kernel_table(e);
  return best_ns(reps, 2000, [&] {
    rsx_summary s;
    double q[3];
    t.summary(x.data(), 1000, &s);
    std::memcpy(w.data(), x.data(), sizeof(double) * 1000);
    t.quantiles(w.data(), 1000, w.data(), probs, 3, q);
    g_sink = g_sink + s.mean + q[2];
  });
}

}  // namespace

int bench_compute(int argc, char** argv) {
  Opts o;
  for (int i = 1; i < argc; ++i) {
    std::string_view a = argv[i];
    auto val = [&] { return std::string(a.substr(a.find('=') + 1)); };
    if (a.starts_with("--reps=")) o.reps = std::max(1, std::stoi(val()));
    else if (a.starts_with("--budget=")) o.budget = std::stoull(val());
    else if (a.starts_with("--messages=")) o.messages = std::stoull(val());
  }
  std::vector<Engine> engines{Engine::cpp};
  if (fortran_available()) engines.push_back(Engine::fortran);
  const std::size_t sizes[] = {64, 1024, 64 * 1024, 1024 * 1024};

  std::cout << std::format("compute kernels: ns/element, best of {} (Melem/s in parentheses); fortran {}\n", o.reps,
                           fortran_available() ? "built" : "NOT built (C++ only)");
  std::cout << std::format("{:<10} {:>8} {:>20} {:>20} {:>9}\n", "kernel", "n", "cpp", "fortran", "f/cpp");
  for (std::size_t ki = 0; ki < kKernelCount; ++ki) {
    auto k = static_cast<Kernel>(ki);
    for (auto n : sizes) {
      auto x = data(n);
      std::vector<double> scratch(n);
      double ns[2] = {0, 0};
      for (auto e : engines) {
        auto fn = kernel_call(k, *kernel_table(e), x, scratch);
        std::size_t iters = std::max<std::size_t>(1, o.budget / n);
        ns[static_cast<int>(e)] = best_ns(o.reps, iters, fn) / static_cast<double>(n);
      }
      auto cell = [](double v) { return v > 0 ? std::format("{:.3f} ({:7.1f})", v, 1e3 / v) : std::string("-"); };
      std::cout << std::format("{:<10} {:>8} {:>20} {:>20} {:>9}\n", kernel_name(k), n, cell(ns[0]), cell(ns[1]),
                               ns[1] > 0 ? std::format("{:.2f}", ns[1] / ns[0]) : std::string("-"));
    }
  }

  // cross-language call overhead: n = 1 summary through the C ABI vs the same work inline
  std::cout << "\ncall overhead (ns/call, n=1 summary):\n";
  {
    double one = 42.0;
    auto inline_ns = best_ns(o.reps, 2'000'000, [&] {
      double v = one;  // the work the kernel does for one sample, inlined
      rsx_summary s{1, 0, v, v, NAN, NAN, v, v};
      g_sink = g_sink + s.mean;
    });
    std::cout << std::format("  {:<28} {:8.2f}\n", "inline C++", inline_ns);
    for (auto e : engines) {
      auto* volatile fp = kernel_table(e)->summary;  // opaque call, as across a language boundary
      auto ns = best_ns(o.reps, 2'000'000, [&] {
        rsx_summary s;
        fp(&one, 1, &s);
        g_sink = g_sink + s.mean;
      });
      std::cout << std::format("  {:<28} {:8.2f}\n", std::format("C ABI -> {}", engine_name(e)), ns);
      auto fn0 = best_ns(o.reps, 2'000'000, [&] {
        rsx_summary s;
        fp(nullptr, 0, &s);
        g_sink = g_sink + static_cast<double>(s.count);
      });
      std::cout << std::format("  {:<28} {:8.2f}\n", std::format("C ABI -> {} (n=0)", engine_name(e)), fn0);
      auto facade = best_ns(o.reps, 2'000'000, [&] {
        auto s = summary(std::span<const double>(&one, 1), e);
        g_sink = g_sink + s->mean;
      });
      std::cout << std::format("  {:<28} {:8.2f}\n", std::format("facade summary() -> {}", engine_name(e)), facade);
    }
  }

  // end-to-end aggregate processor (JSON parse + window + kernels per 1000 messages)
  std::cout << std::format("\naggregate processor, window=1000, default stats, {} msgs:\n", o.messages);
  auto prev = std::string(engine_mode());
  for (auto e : engines) {
    set_engine(engine_name(e));
    double ns = window_kernels_ns(e, o.reps);
    double mps = aggregate_throughput(o.messages);
    std::cout << std::format("  {:<8} {:10.0f} msg/s   (window kernels: {:.1f} us/window = {:.1f} ns/msg)\n",
                             engine_name(e), mps, ns / 1e3, ns / 1000.0);
  }
  set_engine(prev);

  std::cout << "\nauto engine selection (fixed table, src/compute/engine.cpp):";
  for (std::size_t ki = 0; ki < kKernelCount; ++ki)
    std::cout << " " << kernel_name(static_cast<Kernel>(ki)) << "=" << engine_name(auto_engine(static_cast<Kernel>(ki)));
  std::cout << "\n";
  return 0;
}
