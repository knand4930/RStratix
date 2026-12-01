/* RStratix numerical compute kernels: plain C ABI.
 *
 * Two interchangeable implementations export the same functions under different prefixes:
 *   rsx_cpp_*  C++ reference kernels (src/compute/kernels_cpp.cpp, always built)
 *   rsx_f_*    modern Fortran kernels (src/compute/kernels.f90, ISO_C_BINDING; only when
 *              RSTRATIX_HAVE_FORTRAN is defined)
 * Normal code goes through the C++ facade in rstratix/compute/engine.hpp, which picks
 * the implementation.
 *
 * Contract shared by every kernel and both engines:
 *  - Ownership: the caller owns every buffer. Kernels never allocate, never free and
 *    never retain a pointer after returning.
 *  - Thread safety: kernels are pure functions of their arguments (no global or static
 *    state); any number of threads may call them concurrently on distinct output buffers.
 *  - Lengths are int64_t element counts; n == 0 is valid. A pointer may be NULL only when
 *    its length is 0 or it is documented as optional.
 *  - NaN policy: NaN samples are SKIPPED (treated as missing), never propagated and never
 *    an error. rsx_summary reports how many were skipped. +-Inf are ordinary values.
 *  - Undefined results (statistics of too few samples) are reported as quiet NaN with
 *    status RSX_OK; error codes are reserved for invalid arguments.
 *  - Results of the two engines agree to ~1e-12 relative on well-conditioned data (same
 *    algorithms and summation order; differences come only from compiler code generation).
 */
#ifndef RSTRATIX_COMPUTE_KERNELS_H
#define RSTRATIX_COMPUTE_KERNELS_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* ---- status codes ---- */
#define RSX_OK 0
#define RSX_ENULL (-1)   /* required pointer is NULL while its length is > 0 */
#define RSX_ELENGTH (-2) /* negative length */
#define RSX_EDOMAIN (-3) /* parameter outside its domain (p not in [0,1], alpha not in (0,1], k < 0, NaN) */
#define RSX_EUNAVAIL (-4) /* (C++ facade only) the requested engine was not built */

/* ---- fixed-layout result structs (mirrored by bind(C) derived types in kernels.f90) ---- */

/* One-pass summary statistics over the non-NaN samples. 64 bytes. */
typedef struct rsx_summary {
  int64_t count;     /* non-NaN samples */
  int64_t nan_count; /* NaN samples skipped */
  double sum;
  double mean;       /* NaN when count == 0 */
  double variance;   /* sample variance (n-1); NaN when count < 2 */
  double stddev;     /* sqrt(variance) */
  double min;        /* NaN when count == 0 */
  double max;        /* NaN when count == 0 */
} rsx_summary;

/* Least-squares line y = intercept + slope * t. 32 bytes. */
typedef struct rsx_linreg {
  int64_t count;    /* pairs used (pairs with a NaN t or y are skipped) */
  double slope;     /* NaN when fewer than 2 distinct t */
  double intercept; /* NaN when fewer than 2 distinct t */
  double r2;        /* coefficient of determination; 1 when y is constant; NaN when slope is */
} rsx_linreg;

/* ---- kernels (the same set under both prefixes) ----
 *
 * summary(x, n, out)
 *   Count, sum, mean, sample variance, stddev, min, max in one pass over memory
 *   (blockwise compensated two-pass inside L1-sized blocks, merged with Chan's formula:
 *   accurate for data with a large offset such as 1e9 + noise).
 *
 * quantiles(x, n, scratch, p, k, q)
 *   q[j] = quantile of the non-NaN x at probability p[j] (j < k), linear interpolation
 *   between order statistics (Hyndman-Fan type 7, numpy's default). `scratch` holds n
 *   doubles and is overwritten; scratch == x is allowed (in-place, x is then permuted),
 *   any other overlap is not. Uses selection (quickselect), switching to a full sort when
 *   k > 8. p values outside [0,1] or NaN -> RSX_EDOMAIN (q untouched). No non-NaN
 *   samples -> q[j] = NaN.
 *
 * ewma(x, n, alpha, out, last)
 *   Exponentially weighted moving average s = alpha*x + (1-alpha)*s, seeded with the
 *   first non-NaN sample. NaN samples leave s unchanged. `out` (optional, n doubles)
 *   receives s after each sample (NaN before the first valid sample); `last` (optional)
 *   receives the final s. alpha must be in (0, 1].
 *
 * linreg(t, y, n, out)
 *   Simple linear regression of y on t (centered two-pass form). `t` is optional:
 *   NULL means t[i] = i.
 *
 * zscore_count(x, n, mean, stddev, k, count)
 *   Number of samples with |x - mean| > k * stddev (NaN samples never count). Pass mean
 *   and stddev from summary(). k must be >= 0 and not NaN.
 */
int rsx_cpp_summary(const double* x, int64_t n, rsx_summary* out);
int rsx_cpp_quantiles(const double* x, int64_t n, double* scratch, const double* p, int64_t k, double* q);
int rsx_cpp_ewma(const double* x, int64_t n, double alpha, double* out, double* last);
int rsx_cpp_linreg(const double* t, const double* y, int64_t n, rsx_linreg* out);
int rsx_cpp_zscore_count(const double* x, int64_t n, double mean, double stddev, double k, int64_t* count);

#ifdef RSTRATIX_HAVE_FORTRAN
int rsx_f_summary(const double* x, int64_t n, rsx_summary* out);
int rsx_f_quantiles(const double* x, int64_t n, double* scratch, const double* p, int64_t k, double* q);
int rsx_f_ewma(const double* x, int64_t n, double alpha, double* out, double* last);
int rsx_f_linreg(const double* t, const double* y, int64_t n, rsx_linreg* out);
int rsx_f_zscore_count(const double* x, int64_t n, double mean, double stddev, double k, int64_t* count);
#endif

#ifdef __cplusplus
}  /* extern "C" */
#endif

#endif /* RSTRATIX_COMPUTE_KERNELS_H */
