// C++ reference implementations of the compute kernel C ABI (rsx_cpp_*).
// The Fortran kernels (kernels.f90) implement the same algorithms with the same
// summation order, so the two engines agree to within a few ulps.
#include <algorithm>
#include <cmath>
#include <cstdint>
#include <limits>

#include "rstratix/compute/kernels.h"

namespace {

constexpr double kNaN = std::numeric_limits<double>::quiet_NaN();
constexpr double kInf = std::numeric_limits<double>::infinity();
constexpr std::int64_t kBlock = 256;  // summary block: 2 KiB, stays in L1 for the second pass
constexpr std::int64_t kSelectMax = 8;  // quantiles: more probabilities than this -> full sort

// Type-7 interpolation between the order statistics lo and lo+1 (shared formula).
inline double lerp7(double vlo, double vhi, double frac) { return frac > 0.0 ? vlo + frac * (vhi - vlo) : vlo; }

}  // namespace

extern "C" {

int rsx_cpp_summary(const double* x, std::int64_t n, rsx_summary* out) {
  if (n < 0) return RSX_ELENGTH;
  if (!out || (n > 0 && !x)) return RSX_ENULL;
  double count = 0.0, mean = 0.0, m2 = 0.0, sum = 0.0, mn = kInf, mx = -kInf;
  for (std::int64_t b = 0; b < n; b += kBlock) {
    const double* v = x + b;
    const std::int64_t len = std::min(kBlock, n - b);
    // pass 1 (4 independent lanes): sum, count, min, max of the non-NaN samples
    double s[4] = {0, 0, 0, 0}, c[4] = {0, 0, 0, 0}, lo[4] = {kInf, kInf, kInf, kInf}, hi[4] = {-kInf, -kInf, -kInf, -kInf};
    std::int64_t i = 0;
    for (; i + 4 <= len; i += 4)
      for (int j = 0; j < 4; ++j) {
        const double e = v[i + j];
        const bool ok = e == e;
        s[j] += ok ? e : 0.0;
        c[j] += ok ? 1.0 : 0.0;
        lo[j] = e < lo[j] ? e : lo[j];
        hi[j] = e > hi[j] ? e : hi[j];
      }
    for (; i < len; ++i) {
      const double e = v[i];
      const bool ok = e == e;
      s[0] += ok ? e : 0.0;
      c[0] += ok ? 1.0 : 0.0;
      lo[0] = e < lo[0] ? e : lo[0];
      hi[0] = e > hi[0] ? e : hi[0];
    }
    const double bc = (c[0] + c[1]) + (c[2] + c[3]);
    if (bc == 0.0) continue;
    const double bs = (s[0] + s[1]) + (s[2] + s[3]);
    for (int j = 0; j < 4; ++j) {
      mn = lo[j] < mn ? lo[j] : mn;
      mx = hi[j] > mx ? hi[j] : mx;
    }
    // pass 2 over the (cached) block: compensated sum of squared deviations
    double bm = bs / bc;
    double d[4] = {0, 0, 0, 0}, q[4] = {0, 0, 0, 0};
    i = 0;
    for (; i + 4 <= len; i += 4)
      for (int j = 0; j < 4; ++j) {
        const double e = v[i + j];
        const double dv = e == e ? e - bm : 0.0;
        d[j] += dv;
        q[j] += dv * dv;
      }
    for (; i < len; ++i) {
      const double e = v[i];
      const double dv = e == e ? e - bm : 0.0;
      d[0] += dv;
      q[0] += dv * dv;
    }
    const double bd = (d[0] + d[1]) + (d[2] + d[3]);
    const double bq = (q[0] + q[1]) + (q[2] + q[3]);
    const double bm2 = std::max(0.0, bq - bd * bd / bc);
    bm += bd / bc;
    // Chan et al. pairwise merge of (count, mean, M2)
    const double nn = count + bc;
    const double delta = bm - mean;
    mean += delta * (bc / nn);
    m2 += bm2 + delta * delta * (count * bc / nn);
    count = nn;
    sum += bs;
  }
  const auto cnt = static_cast<std::int64_t>(count);
  out->count = cnt;
  out->nan_count = n - cnt;
  out->sum = sum;
  out->mean = cnt > 0 ? mean : kNaN;
  out->variance = cnt > 1 ? m2 / (count - 1.0) : kNaN;
  out->stddev = std::sqrt(out->variance);
  out->min = cnt > 0 ? mn : kNaN;
  out->max = cnt > 0 ? mx : kNaN;
  return RSX_OK;
}

int rsx_cpp_quantiles(const double* x, std::int64_t n, double* scratch, const double* p, std::int64_t k, double* q) {
  if (n < 0 || k < 0) return RSX_ELENGTH;
  if ((n > 0 && (!x || !scratch)) || (k > 0 && (!p || !q))) return RSX_ENULL;
  for (std::int64_t j = 0; j < k; ++j)
    if (!(p[j] >= 0.0 && p[j] <= 1.0)) return RSX_EDOMAIN;
  std::int64_t m = 0;  // compact the non-NaN samples (safe in place: m <= i)
  for (std::int64_t i = 0; i < n; ++i)
    if (x[i] == x[i]) scratch[m++] = x[i];
  if (m == 0) {
    for (std::int64_t j = 0; j < k; ++j) q[j] = kNaN;
    return RSX_OK;
  }
  const double last = static_cast<double>(m - 1);
  if (k > kSelectMax) {
    std::sort(scratch, scratch + m);
    for (std::int64_t j = 0; j < k; ++j) {
      const double h = last * p[j];
      const auto lo = static_cast<std::int64_t>(std::floor(h));
      const double frac = h - static_cast<double>(lo);
      q[j] = lerp7(scratch[lo], frac > 0.0 ? scratch[lo + 1] : 0.0, frac);
    }
    return RSX_OK;
  }
  // Selection in ascending p order without allocating: O(k^2) scan for the next p.
  bool done[kSelectMax] = {};
  std::int64_t start = 0;
  for (std::int64_t r = 0; r < k; ++r) {
    std::int64_t j = -1;
    for (std::int64_t t = 0; t < k; ++t)
      if (!done[t] && (j < 0 || p[t] < p[j])) j = t;
    done[j] = true;
    const double h = last * p[j];
    const auto lo = static_cast<std::int64_t>(std::floor(h));
    const double frac = h - static_cast<double>(lo);
    std::nth_element(scratch + start, scratch + lo, scratch + m);
    start = lo;  // everything right of lo is >= scratch[lo]; later p never select left of it
    double hi = 0.0;
    if (frac > 0.0) hi = *std::min_element(scratch + lo + 1, scratch + m);
    q[j] = lerp7(scratch[lo], hi, frac);
  }
  return RSX_OK;
}

int rsx_cpp_ewma(const double* x, std::int64_t n, double alpha, double* out, double* last) {
  if (n < 0) return RSX_ELENGTH;
  if (n > 0 && !x) return RSX_ENULL;
  if (!(alpha > 0.0 && alpha <= 1.0)) return RSX_EDOMAIN;
  const double beta = 1.0 - alpha;  // alpha*v + beta*s: exact pass-through for alpha == 1
  double s = kNaN;
  bool started = false;
  for (std::int64_t i = 0; i < n; ++i) {
    const double v = x[i];
    if (v == v) {
      s = started ? alpha * v + beta * s : v;
      started = true;
    }
    if (out) out[i] = s;
  }
  if (last) *last = s;
  return RSX_OK;
}

int rsx_cpp_linreg(const double* t, const double* y, std::int64_t n, rsx_linreg* out) {
  if (n < 0) return RSX_ELENGTH;
  if (!out || (n > 0 && !y)) return RSX_ENULL;
  auto tv = [t](std::int64_t i) { return t ? t[i] : static_cast<double>(i); };
  double cnt = 0.0, st = 0.0, sy = 0.0;
  for (std::int64_t i = 0; i < n; ++i) {
    const double a = tv(i), b = y[i];
    if (a == a && b == b) cnt += 1.0, st += a, sy += b;
  }
  out->count = static_cast<std::int64_t>(cnt);
  out->slope = out->intercept = out->r2 = kNaN;
  if (cnt < 2.0) return RSX_OK;
  double mt = st / cnt, my = sy / cnt;
  double sdt = 0.0, sdy = 0.0, sxx = 0.0, syy = 0.0, sxy = 0.0;
  for (std::int64_t i = 0; i < n; ++i) {
    const double a = tv(i), b = y[i];
    if (a == a && b == b) {
      const double dt = a - mt, dy = b - my;
      sdt += dt, sdy += dy;
      sxx += dt * dt, syy += dy * dy, sxy += dt * dy;
    }
  }
  sxx -= sdt * sdt / cnt;
  syy -= sdy * sdy / cnt;
  sxy -= sdt * sdy / cnt;
  mt += sdt / cnt;
  my += sdy / cnt;
  if (!(sxx > 0.0)) return RSX_OK;
  out->slope = sxy / sxx;
  out->intercept = my - out->slope * mt;
  out->r2 = syy > 0.0 ? std::clamp(sxy * sxy / (sxx * syy), 0.0, 1.0) : 1.0;
  return RSX_OK;
}

int rsx_cpp_zscore_count(const double* x, std::int64_t n, double mean, double stddev, double k, std::int64_t* count) {
  if (n < 0) return RSX_ELENGTH;
  if (!count || (n > 0 && !x)) return RSX_ENULL;
  if (!(k >= 0.0)) return RSX_EDOMAIN;
  const double thr = k * stddev;
  std::int64_t c = 0;
  for (std::int64_t i = 0; i < n; ++i) c += std::fabs(x[i] - mean) > thr ? 1 : 0;
  *count = c;
  return RSX_OK;
}

}  // extern "C"
