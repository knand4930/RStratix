#include "rstratix/compute/engine.hpp"

#include <array>
#include <atomic>
#include <cstdlib>

namespace rstratix::compute {

namespace {

enum class Mode : std::uint8_t { automatic, cpp, fortran };

constexpr KernelTable kCpp{rsx_cpp_summary, rsx_cpp_quantiles, rsx_cpp_ewma, rsx_cpp_linreg, rsx_cpp_zscore_count};
#ifdef RSTRATIX_HAVE_FORTRAN
constexpr KernelTable kFortran{rsx_f_summary, rsx_f_quantiles, rsx_f_ewma, rsx_f_linreg, rsx_f_zscore_count};
#endif

// What `auto` uses per kernel when the Fortran engine is built. Chosen from
// `rstratix-bench --only=compute` (GCC/gfortran 15.2, -O3, baseline x86-64, same
// algorithm and summation order in both engines). Rule: a kernel moves to Fortran only on
// a repeatable win of >= 10% at the sizes the aggregate processor uses (64 .. 64 Ki);
// anything else stays on C++ (no cross-toolchain dependency on the hot path, results
// identical to a C++-only build). Fortran/C++ time ratios over two runs, n = 64/1Ki/64Ki/1Mi:
//   summary    0.89-0.94 0.98-1.03 0.96-0.97 0.98   -> C++ (tie; run-to-run noise ~5-10%)
//   quantiles  0.97-1.00 1.35-1.38 0.95-1.05 0.91-0.99 -> C++ (std::nth_element wins at 1Ki)
//   ewma       0.97-1.00 0.96-1.00 0.97-1.00 0.99-1.00 -> C++ (tie: sequential recurrence)
//   linreg     1.00-1.01 1.01-1.07 1.01-1.03 0.97-1.02 -> C++ (tie)
//   zscore     1.41      1.12      1.12      1.15-1.16 -> C++ (gfortran's count() is slower)
// End to end the choice is irrelevant: the kernels cost ~5 ns per message of a 1000-sample
// window while JSON parsing costs ~250 ns per message.
constexpr std::array<Engine, kKernelCount> kAutoWithFortran{Engine::cpp, Engine::cpp, Engine::cpp, Engine::cpp,
                                                            Engine::cpp};

Mode parse(std::string_view s, bool& ok) {
  ok = true;
  if (s == "auto") return Mode::automatic;
  if (s == "cpp" || s == "c++") return Mode::cpp;
  if (s == "fortran") {
    ok = fortran_available();
    return Mode::fortran;
  }
  ok = false;
  return Mode::automatic;
}

std::atomic<Mode>& mode() {
  static std::atomic<Mode> m = [] {
    if (const char* env = std::getenv("RSTRATIX_COMPUTE_ENGINE")) {
      bool ok = false;
      auto v = parse(env, ok);
      if (ok) return v;
    }
    return Mode::automatic;
  }();
  return m;
}

const KernelTable& table_for(Kernel k, std::optional<Engine> e) {
  auto* t = kernel_table(e ? *e : engine_for(k));
  return t ? *t : kCpp;
}

bool usable(std::optional<Engine> e) { return !e || kernel_table(*e) != nullptr; }

}  // namespace

bool fortran_available() noexcept {
#ifdef RSTRATIX_HAVE_FORTRAN
  return true;
#else
  return false;
#endif
}

bool set_engine(std::string_view s) noexcept {
  bool ok = false;
  auto m = parse(s, ok);
  if (ok) mode().store(m, std::memory_order_relaxed);
  return ok;
}

std::string_view engine_mode() noexcept {
  switch (mode().load(std::memory_order_relaxed)) {
    case Mode::cpp: return "cpp";
    case Mode::fortran: return "fortran";
    default: return "auto";
  }
}

Engine auto_engine(Kernel k) noexcept {
  return fortran_available() ? kAutoWithFortran[static_cast<std::size_t>(k)] : Engine::cpp;
}

Engine engine_for(Kernel k) noexcept {
  switch (mode().load(std::memory_order_relaxed)) {
    case Mode::cpp: return Engine::cpp;
    case Mode::fortran: return Engine::fortran;
    default: return auto_engine(k);
  }
}

std::string_view engine_name(Engine e) noexcept { return e == Engine::fortran ? "fortran" : "cpp"; }

std::string_view engine_name() noexcept {
  auto first = engine_for(Kernel::summary);
  for (std::size_t i = 1; i < kKernelCount; ++i)
    if (engine_for(static_cast<Kernel>(i)) != first) return "mixed";
  return engine_name(first);
}

std::string_view kernel_name(Kernel k) noexcept {
  static constexpr std::array<std::string_view, kKernelCount> n{"summary", "quantiles", "ewma", "linreg", "zscore"};
  return n[static_cast<std::size_t>(k)];
}

const char* status_message(int rc) noexcept {
  switch (rc) {
    case RSX_OK: return "ok";
    case RSX_ENULL: return "null pointer";
    case RSX_ELENGTH: return "invalid length";
    case RSX_EDOMAIN: return "parameter out of domain";
    case RSX_EUNAVAIL: return "compute engine not available in this build";
    default: return "unknown error";
  }
}

const KernelTable* kernel_table(Engine e) noexcept {
  if (e == Engine::cpp) return &kCpp;
#ifdef RSTRATIX_HAVE_FORTRAN
  return &kFortran;
#else
  return nullptr;
#endif
}

// ------------------------------------------------------------------ wrappers

namespace {
inline std::int64_t len(std::size_t n) { return static_cast<std::int64_t>(n); }
}  // namespace

Res<Summary> summary(std::span<const double> x, std::optional<Engine> e) {
  if (!usable(e)) return std::unexpected(RSX_EUNAVAIL);
  Summary s{};
  if (int rc = table_for(Kernel::summary, e).summary(x.data(), len(x.size()), &s)) return std::unexpected(rc);
  return s;
}

Res<void> quantiles(std::span<const double> x, std::span<double> scratch, std::span<const double> p,
                    std::span<double> q, std::optional<Engine> e) {
  if (!usable(e)) return std::unexpected(RSX_EUNAVAIL);
  if (scratch.size() < x.size() || q.size() < p.size()) return std::unexpected(RSX_ELENGTH);
  if (int rc = table_for(Kernel::quantiles, e)
                   .quantiles(x.data(), len(x.size()), scratch.data(), p.data(), len(p.size()), q.data()))
    return std::unexpected(rc);
  return {};
}

Res<std::vector<double>> quantiles(std::span<const double> x, std::span<const double> p, std::optional<Engine> e) {
  std::vector<double> scratch(x.begin(), x.end()), q(p.size());
  if (auto r = quantiles(scratch, scratch, p, q, e); !r) return std::unexpected(r.error());
  return q;
}

Res<double> ewma(std::span<const double> x, double alpha, std::optional<Engine> e) {
  if (!usable(e)) return std::unexpected(RSX_EUNAVAIL);
  double last = 0;
  if (int rc = table_for(Kernel::ewma, e).ewma(x.data(), len(x.size()), alpha, nullptr, &last))
    return std::unexpected(rc);
  return last;
}

Res<void> ewma_series(std::span<const double> x, double alpha, std::span<double> out, std::optional<Engine> e) {
  if (!usable(e)) return std::unexpected(RSX_EUNAVAIL);
  if (out.size() < x.size()) return std::unexpected(RSX_ELENGTH);
  if (int rc = table_for(Kernel::ewma, e).ewma(x.data(), len(x.size()), alpha, out.data(), nullptr))
    return std::unexpected(rc);
  return {};
}

Res<LinReg> linreg(std::span<const double> y, std::optional<Engine> e) {
  if (!usable(e)) return std::unexpected(RSX_EUNAVAIL);
  LinReg r{};
  if (int rc = table_for(Kernel::linreg, e).linreg(nullptr, y.data(), len(y.size()), &r)) return std::unexpected(rc);
  return r;
}

Res<LinReg> linreg(std::span<const double> t, std::span<const double> y, std::optional<Engine> e) {
  if (!usable(e)) return std::unexpected(RSX_EUNAVAIL);
  if (t.size() != y.size()) return std::unexpected(RSX_ELENGTH);
  LinReg r{};
  if (int rc = table_for(Kernel::linreg, e).linreg(t.data(), y.data(), len(y.size()), &r)) return std::unexpected(rc);
  return r;
}

Res<std::int64_t> zscore_count(std::span<const double> x, double mean, double stddev, double k,
                               std::optional<Engine> e) {
  if (!usable(e)) return std::unexpected(RSX_EUNAVAIL);
  std::int64_t c = 0;
  if (int rc = table_for(Kernel::zscore, e).zscore_count(x.data(), len(x.size()), mean, stddev, k, &c))
    return std::unexpected(rc);
  return c;
}

Res<std::int64_t> anomaly_count(std::span<const double> x, double k, std::optional<Engine> e) {
  auto s = summary(x, e);
  if (!s) return std::unexpected(s.error());
  return zscore_count(x, s->mean, s->stddev, k, e);
}

}  // namespace rstratix::compute
