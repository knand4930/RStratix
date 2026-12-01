#pragma once
// C++ facade over the compute kernels (rstratix/compute/kernels.h).
//
// Two engines implement the same C ABI: `cpp` (always built) and `fortran` (only when the
// project was configured with a Fortran compiler, RSTRATIX_HAVE_FORTRAN). The engine used
// is a process-wide setting:
//   auto     per-kernel choice from a fixed table measured with
//            `rstratix-bench --only=compute` (see engine.cpp for the numbers). A fixed
//            table rather than a startup calibration keeps results bit-for-bit
//            reproducible between runs and hosts with the same binary; `cpp` whenever the
//            Fortran engine is not built.
//   cpp      always the C++ kernels
//   fortran  always the Fortran kernels (rejected when not built)
// The initial mode is `auto`, or the value of the RSTRATIX_COMPUTE_ENGINE environment
// variable when it names a valid, available mode. Switching is thread safe (atomic).
//
// All wrappers return std::expected<T, int> where the error is an RSX_* status code.
#include <cstdint>
#include <expected>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include "rstratix/compute/kernels.h"

namespace rstratix::compute {

enum class Engine : std::uint8_t { cpp, fortran };
enum class Kernel : std::uint8_t { summary, quantiles, ewma, linreg, zscore };
inline constexpr std::size_t kKernelCount = 5;

using Summary = rsx_summary;
using LinReg = rsx_linreg;
template <class T>
using Res = std::expected<T, int>;

bool fortran_available() noexcept;
// "auto" | "cpp" | "fortran". Returns false (setting unchanged) for an unknown mode or
// "fortran" when the Fortran engine is not built.
bool set_engine(std::string_view mode) noexcept;
std::string_view engine_mode() noexcept;      // current mode: auto | cpp | fortran
Engine engine_for(Kernel k) noexcept;          // engine the current mode uses for k
Engine auto_engine(Kernel k) noexcept;         // what `auto` picks for k on this build
std::string_view engine_name(Engine e) noexcept;  // cpp | fortran
// Engine used by the current mode: "cpp" or "fortran", or "mixed" when `auto` picks
// different engines for different kernels.
std::string_view engine_name() noexcept;
std::string_view kernel_name(Kernel k) noexcept;
const char* status_message(int rc) noexcept;

// Raw C ABI entry points of one engine (nullptr when that engine is not built).
struct KernelTable {
  int (*summary)(const double*, std::int64_t, rsx_summary*);
  int (*quantiles)(const double*, std::int64_t, double*, const double*, std::int64_t, double*);
  int (*ewma)(const double*, std::int64_t, double, double*, double*);
  int (*linreg)(const double*, const double*, std::int64_t, rsx_linreg*);
  int (*zscore_count)(const double*, std::int64_t, double, double, double, std::int64_t*);
};
const KernelTable* kernel_table(Engine e) noexcept;

// ---- convenience wrappers; `e` overrides the mode for this call ----
Res<Summary> summary(std::span<const double> x, std::optional<Engine> e = {});
// scratch.size() >= x.size() and q.size() >= p.size() (else RSX_ELENGTH); scratch may be
// the same memory as x (it is then permuted).
Res<void> quantiles(std::span<const double> x, std::span<double> scratch, std::span<const double> p,
                    std::span<double> q, std::optional<Engine> e = {});
Res<std::vector<double>> quantiles(std::span<const double> x, std::span<const double> p,
                                   std::optional<Engine> e = {});  // allocates scratch + result
Res<double> ewma(std::span<const double> x, double alpha, std::optional<Engine> e = {});
Res<void> ewma_series(std::span<const double> x, double alpha, std::span<double> out, std::optional<Engine> e = {});
Res<LinReg> linreg(std::span<const double> y, std::optional<Engine> e = {});  // t = 0, 1, 2, ...
Res<LinReg> linreg(std::span<const double> t, std::span<const double> y, std::optional<Engine> e = {});
Res<std::int64_t> zscore_count(std::span<const double> x, double mean, double stddev, double k,
                               std::optional<Engine> e = {});
// summary() + zscore_count(): samples more than k standard deviations from the mean.
Res<std::int64_t> anomaly_count(std::span<const double> x, double k, std::optional<Engine> e = {});

}  // namespace rstratix::compute
