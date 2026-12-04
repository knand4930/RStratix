#include "rstratix/cache/algo.hpp"

#include <algorithm>
#include <cctype>
#include <cmath>
#include <cstring>
#include <limits>

namespace rstratix::cache::algo {

// ================================================================ HyperLogLog
namespace {

constexpr unsigned kP = 14;                // register index bits
constexpr unsigned kQ = 64 - kP;           // bits left for the run length
constexpr std::uint64_t kSeed = 0xadc83b19ULL;
constexpr double kAlphaInf = 0.721347520444481703680;  // 1 / (2 ln 2)
constexpr std::uint8_t kDense = 0, kSparse = 1;

std::uint8_t dense_get(const unsigned char* r, std::size_t i) {
  std::size_t byte = i * 6 / 8;
  unsigned fb = static_cast<unsigned>(i * 6 & 7);
  unsigned b0 = r[byte];
  unsigned b1 = byte + 1 < kHllRegisters * 6 / 8 ? r[byte + 1] : 0;
  return static_cast<std::uint8_t>(((b0 >> fb) | (b1 << (8 - fb))) & 63);
}
void dense_set(unsigned char* r, std::size_t i, unsigned v) {
  std::size_t byte = i * 6 / 8;
  unsigned fb = static_cast<unsigned>(i * 6 & 7);
  r[byte] = static_cast<unsigned char>((r[byte] & ~(63u << fb)) | (v << fb));
  if (byte + 1 < kHllRegisters * 6 / 8)
    r[byte + 1] = static_cast<unsigned char>((r[byte + 1] & ~(63u >> (8 - fb))) | (v >> (8 - fb)));
}

// Register index and run length (position of the first 1 bit, counted from 1) of an element.
std::pair<std::size_t, unsigned> pat(std::string_view e) {
  auto h = murmur64a(e, kSeed);
  std::size_t index = h & (kHllRegisters - 1);
  h >>= kP;
  h |= std::uint64_t{1} << kQ;  // the run ends by bit kQ at the latest
  unsigned count = 1;
  for (std::uint64_t bit = 1; !(h & bit); bit <<= 1) ++count;
  return {index, count};
}

bool header_ok(std::string_view v) {
  return v.size() >= kHllHeader && std::memcmp(v.data(), "HYLL", 4) == 0 && static_cast<std::uint8_t>(v[4]) <= kSparse;
}

double sigma(double x) {
  if (x == 1.) return std::numeric_limits<double>::infinity();
  double z_prev, y = 1, z = x;
  do {
    x *= x;
    z_prev = z;
    z += x * y;
    y += y;
  } while (z_prev != z);
  return z;
}
double tau(double x) {
  if (x == 0. || x == 1.) return 0.;
  double z_prev, y = 1.0, z = 1 - x;
  do {
    x = std::sqrt(x);
    z_prev = z;
    y *= 0.5;
    z -= std::pow(1 - x, 2) * y;
  } while (z_prev != z);
  return z / 3;
}

}  // namespace

std::uint64_t murmur64a(std::string_view s, std::uint64_t seed) {
  constexpr std::uint64_t m = 0xc6a4a7935bd1e995ULL;
  constexpr int r = 47;
  auto len = s.size();
  std::uint64_t h = seed ^ (static_cast<std::uint64_t>(len) * m);
  auto* data = reinterpret_cast<const unsigned char*>(s.data());
  auto* end = data + (len - (len & 7));
  for (; data != end; data += 8) {
    std::uint64_t k = 0;
    for (int b = 7; b >= 0; --b) k = (k << 8) | data[b];  // little-endian load
    k *= m;
    k ^= k >> r;
    k *= m;
    h ^= k;
    h *= m;
  }
  switch (len & 7) {
    case 7: h ^= static_cast<std::uint64_t>(data[6]) << 48; [[fallthrough]];
    case 6: h ^= static_cast<std::uint64_t>(data[5]) << 40; [[fallthrough]];
    case 5: h ^= static_cast<std::uint64_t>(data[4]) << 32; [[fallthrough]];
    case 4: h ^= static_cast<std::uint64_t>(data[3]) << 24; [[fallthrough]];
    case 3: h ^= static_cast<std::uint64_t>(data[2]) << 16; [[fallthrough]];
    case 2: h ^= static_cast<std::uint64_t>(data[1]) << 8; [[fallthrough]];
    case 1:
      h ^= static_cast<std::uint64_t>(data[0]);
      h *= m;
  }
  h ^= h >> r;
  h *= m;
  h ^= h >> r;
  return h;
}

bool hll_registers(std::string_view v, std::uint8_t* regs, bool merge) {
  if (!header_ok(v)) return false;
  auto put = [&](std::size_t i, unsigned val) {
    if (!merge || val > regs[i]) regs[i] = static_cast<std::uint8_t>(val);
  };
  auto* p = reinterpret_cast<const unsigned char*>(v.data()) + kHllHeader;
  if (static_cast<std::uint8_t>(v[4]) == kDense) {
    if (v.size() != kHllDenseBytes) return false;
    for (std::size_t i = 0; i < kHllRegisters; ++i) put(i, dense_get(p, i));
    return true;
  }
  // sparse: ZERO 00xxxxxx (x+1 zeros), XZERO 01xxxxxx yyyyyyyy (x:y + 1 zeros),
  // VAL 1vvvvvxx (value v+1, x+1 times)
  auto* end = reinterpret_cast<const unsigned char*>(v.data()) + v.size();
  std::size_t idx = 0;
  while (p < end) {
    unsigned op = *p;
    std::size_t run;
    unsigned val = 0;
    if ((op & 0xc0) == 0) {
      run = (op & 0x3f) + 1;
      ++p;
    } else if ((op & 0xc0) == 0x40) {
      if (p + 1 >= end) return false;
      run = (((op & 0x3f) << 8) | p[1]) + 1;
      p += 2;
    } else {
      val = ((op >> 2) & 0x1f) + 1;
      run = (op & 3) + 1;
      ++p;
    }
    if (idx + run > kHllRegisters) return false;
    for (std::size_t k = 0; k < run; ++k, ++idx) put(idx, val);
  }
  if (idx != kHllRegisters) return false;
  return true;
}

bool hll_valid(std::string_view v) {
  if (!header_ok(v)) return false;
  if (static_cast<std::uint8_t>(v[4]) == kDense) return v.size() == kHllDenseBytes;
  std::vector<std::uint8_t> regs(kHllRegisters);
  return hll_registers(v, regs.data(), false);
}

std::string hll_empty() {
  std::string d(kHllDenseBytes, '\0');
  std::memcpy(d.data(), "HYLL", 4);
  return d;  // cached cardinality 0, valid
}

std::string hll_dense(const std::uint8_t* regs) {
  auto d = hll_empty();
  auto* r = reinterpret_cast<unsigned char*>(d.data()) + kHllHeader;
  for (std::size_t i = 0; i < kHllRegisters; ++i)
    if (regs[i]) dense_set(r, i, regs[i]);
  d[15] = static_cast<char>(0x80);  // cached cardinality stale
  return d;
}

bool hll_to_dense(std::string& v) {
  if (!header_ok(v)) return false;
  if (static_cast<std::uint8_t>(v[4]) == kDense) return v.size() == kHllDenseBytes;
  std::vector<std::uint8_t> regs(kHllRegisters);
  if (!hll_registers(v, regs.data(), false)) return false;
  v = hll_dense(regs.data());
  return true;
}

bool hll_add(std::string& dense, std::string_view element, std::size_t& lo, std::size_t& hi) {
  auto [index, count] = pat(element);
  auto* r = reinterpret_cast<unsigned char*>(dense.data()) + kHllHeader;
  if (dense_get(r, index) >= count) return false;
  dense_set(r, index, count);
  std::size_t byte = kHllHeader + index * 6 / 8;
  lo = std::min({lo, std::size_t{15}, byte});
  hi = std::max(hi, std::min(byte + 1, kHllDenseBytes - 1));
  dense[15] = static_cast<char>(static_cast<unsigned char>(dense[15]) | 0x80);  // cache stale
  return true;
}

std::uint64_t hll_count(const std::uint8_t* regs) {
  int histo[64] = {};
  for (std::size_t i = 0; i < kHllRegisters; ++i) ++histo[regs[i] & 63];
  double m = kHllRegisters;
  double z = m * tau((m - histo[kQ + 1]) / m);
  for (int j = kQ; j >= 1; --j) {
    z += histo[j];
    z *= 0.5;
  }
  z += m * sigma(histo[0] / m);
  return static_cast<std::uint64_t>(std::llroundl(kAlphaInf * m * m / z));
}

bool hll_cached(std::string_view v, std::uint64_t& card) {
  if (!header_ok(v) || (static_cast<unsigned char>(v[15]) & 0x80)) return false;
  card = 0;
  for (int b = 7; b >= 0; --b) card = (card << 8) | static_cast<unsigned char>(v[8 + b]);
  return true;
}

// ================================================================ geohash
namespace {

constexpr double kLonMax = 180.0;
constexpr unsigned kStep = 26;
constexpr double kMercatorMax = 20037726.37;
constexpr double kPi = 3.14159265358979323846;

double rad(double d) { return d * kPi / 180.0; }

// x into the even bits, y into the odd bits.
std::uint64_t interleave(std::uint32_t x, std::uint32_t y) {
  std::uint64_t r = 0;
  for (unsigned i = 0; i < 32; ++i) r |= (static_cast<std::uint64_t>((x >> i) & 1) << (2 * i)) | (static_cast<std::uint64_t>((y >> i) & 1) << (2 * i + 1));
  return r;
}
void deinterleave(std::uint64_t r, std::uint32_t& x, std::uint32_t& y) {
  x = y = 0;
  for (unsigned i = 0; i < 32; ++i) {
    x |= static_cast<std::uint32_t>((r >> (2 * i)) & 1) << i;
    y |= static_cast<std::uint32_t>((r >> (2 * i + 1)) & 1) << i;
  }
}
std::uint32_t cell_index(double v, double min, double max, unsigned step) {
  double off = (v - min) / (max - min) * static_cast<double>(std::uint64_t{1} << step);
  auto n = static_cast<std::int64_t>(off);
  auto top = static_cast<std::int64_t>((std::uint64_t{1} << step) - 1);
  return static_cast<std::uint32_t>(std::clamp<std::int64_t>(n, 0, top));
}
std::uint64_t encode(double lon, double lat, double lat_max, unsigned step) {
  return interleave(cell_index(lat, -lat_max, lat_max, step), cell_index(lon, -kLonMax, kLonMax, step));
}
double lat_distance(double lat1, double lat2) { return kGeoEarthRadius * std::fabs(rad(lat2) - rad(lat1)); }

unsigned steps_for(double range, double lat) {
  if (range == 0) return kStep;
  int step = 1;
  while (range < kMercatorMax) {
    range *= 2;
    ++step;
  }
  step -= 2;
  if (lat > 66 || lat < -66) {
    --step;
    if (lat > 80 || lat < -80) --step;
  }
  return static_cast<unsigned>(std::clamp(step, 1, static_cast<int>(kStep)));
}

}  // namespace

bool geo_valid(double lon, double lat) {
  return std::isfinite(lon) && std::isfinite(lat) && lon >= -kLonMax && lon <= kLonMax && lat >= -kGeoLatMax && lat <= kGeoLatMax;
}

std::uint64_t geo_encode(double lon, double lat) { return encode(lon, lat, kGeoLatMax, kStep); }

GeoPoint geo_decode(std::uint64_t bits) {
  std::uint32_t la, lo;
  deinterleave(bits, la, lo);
  double cells = static_cast<double>(std::uint64_t{1} << kStep);
  double lat_min = -kGeoLatMax + (2 * kGeoLatMax) * la / cells, lat_max = -kGeoLatMax + (2 * kGeoLatMax) * (la + 1.0) / cells;
  double lon_min = -kLonMax + (2 * kLonMax) * lo / cells, lon_max = -kLonMax + (2 * kLonMax) * (lo + 1.0) / cells;
  GeoPoint p{(lon_min + lon_max) / 2, (lat_min + lat_max) / 2};
  p.lon = std::clamp(p.lon, -kLonMax, kLonMax);
  p.lat = std::clamp(p.lat, -kGeoLatMax, kGeoLatMax);
  return p;
}

double geo_distance(GeoPoint a, GeoPoint b) {
  double v = std::sin((rad(b.lon) - rad(a.lon)) / 2);
  if (v == 0.0) return lat_distance(a.lat, b.lat);
  double u = std::sin((rad(b.lat) - rad(a.lat)) / 2);
  double x = u * u + std::cos(rad(a.lat)) * std::cos(rad(b.lat)) * v * v;
  return 2.0 * kGeoEarthRadius * std::asin(std::sqrt(x));
}

std::string geo_hash_string(std::uint64_t bits) {
  static constexpr char kAlphabet[] = "0123456789bcdefghjkmnpqrstuvwxyz";
  auto p = geo_decode(bits);
  auto h = encode(p.lon, p.lat, 90.0, kStep);
  std::string s(11, '0');
  for (int i = 0; i < 11; ++i) {
    unsigned idx = i == 10 ? 0 : static_cast<unsigned>((h >> (52 - (i + 1) * 5)) & 0x1f);
    s[static_cast<std::size_t>(i)] = kAlphabet[idx];
  }
  return s;
}

bool geo_ranges(GeoPoint c, double half_w, double half_h, std::vector<std::pair<std::uint64_t, std::uint64_t>>& out) {
  out.clear();
  double dlat = half_h / kGeoEarthRadius * 180.0 / kPi;
  double cosl = std::cos(rad(c.lat));
  if (cosl < 1e-6) return false;
  double dlon = half_w / (kGeoEarthRadius * cosl) * 180.0 / kPi;
  double lat_lo = c.lat - dlat, lat_hi = c.lat + dlat, lon_lo = c.lon - dlon, lon_hi = c.lon + dlon;
  if (lat_lo < -kGeoLatMax || lat_hi > kGeoLatMax || lon_lo < -kLonMax || lon_hi > kLonMax) return false;
  // the coarsest-but-one step whose 3 x 3 block of cells around the centre covers the area
  for (unsigned step = steps_for(std::max(half_w, half_h), c.lat); step >= 1; --step) {
    double cells = static_cast<double>(std::uint64_t{1} << step);
    double ch = 2 * kGeoLatMax / cells, cw = 2 * kLonMax / cells;
    auto la = cell_index(c.lat, -kGeoLatMax, kGeoLatMax, step), lo = cell_index(c.lon, -kLonMax, kLonMax, step);
    double b_lat_lo = -kGeoLatMax + (la - 1.0) * ch, b_lat_hi = -kGeoLatMax + (la + 2.0) * ch;
    double b_lon_lo = -kLonMax + (lo - 1.0) * cw, b_lon_hi = -kLonMax + (lo + 2.0) * cw;
    if (!(lat_lo >= b_lat_lo && lat_hi <= b_lat_hi && lon_lo >= b_lon_lo && lon_hi <= b_lon_hi)) continue;
    unsigned shift = 2 * (kStep - step);
    auto top = static_cast<std::int64_t>(cells) - 1;
    for (int dy = -1; dy <= 1; ++dy)
      for (int dx = -1; dx <= 1; ++dx) {
        std::int64_t y = static_cast<std::int64_t>(la) + dy, x = static_cast<std::int64_t>(lo) + dx;
        if (y < 0 || y > top || x < 0 || x > top) continue;
        auto cell = interleave(static_cast<std::uint32_t>(y), static_cast<std::uint32_t>(x));
        out.emplace_back(cell << shift, (cell + 1) << shift);
      }
    std::sort(out.begin(), out.end());
    std::vector<std::pair<std::uint64_t, std::uint64_t>> merged;
    for (auto& r : out)
      if (!merged.empty() && r.first <= merged.back().second) merged.back().second = std::max(merged.back().second, r.second);
      else merged.push_back(r);
    out = std::move(merged);
    return true;
  }
  return false;
}

bool geo_in_box(GeoPoint c, GeoPoint p, double width, double height, double& dist) {
  if (lat_distance(p.lat, c.lat) > height / 2) return false;
  if (geo_distance({c.lon, p.lat}, {p.lon, p.lat}) > width / 2) return false;
  dist = geo_distance(c, p);
  return true;
}

double geo_unit(std::string_view u) {
  auto is = [&](std::string_view w) {
    return u.size() == w.size() && std::equal(u.begin(), u.end(), w.begin(), [](char a, char b) {
             return std::tolower(static_cast<unsigned char>(a)) == b;
           });
  };
  if (is("m")) return 1;
  if (is("km")) return 1000;
  if (is("ft")) return 0.3048;
  if (is("mi")) return 1609.34;
  return 0;
}

// ================================================================ bit fields
bool parse_bit_type(std::string_view s, BitType& t) {
  if (s.size() < 2 || s.size() > 3) return false;
  char k = static_cast<char>(std::tolower(static_cast<unsigned char>(s[0])));
  if (k != 'i' && k != 'u') return false;
  unsigned n = 0;
  for (std::size_t i = 1; i < s.size(); ++i) {
    if (!std::isdigit(static_cast<unsigned char>(s[i]))) return false;
    n = n * 10 + static_cast<unsigned>(s[i] - '0');
  }
  bool sign = k == 'i';
  if (n < 1 || n > (sign ? 64u : 63u)) return false;
  t.sign = sign;
  t.bits = n;
  return true;
}

std::int64_t bf_get(std::string_view buf, std::uint64_t off, BitType t) {
  std::uint64_t v = 0;
  for (unsigned i = 0; i < t.bits; ++i) {
    std::uint64_t bit = off + i, byte = bit >> 3;
    unsigned b = byte < buf.size() ? (static_cast<unsigned char>(buf[byte]) >> (7 - (bit & 7))) & 1 : 0;
    v = (v << 1) | b;
  }
  if (t.sign && t.bits < 64 && (v >> (t.bits - 1)) & 1) v |= ~std::uint64_t{0} << t.bits;  // sign-extend
  return static_cast<std::int64_t>(v);
}

void bf_set(std::string& buf, std::uint64_t off, BitType t, std::int64_t value) {
  auto v = static_cast<std::uint64_t>(value);
  std::uint64_t last = (off + t.bits - 1) >> 3;
  if (buf.size() <= last) buf.resize(last + 1, '\0');
  for (unsigned i = 0; i < t.bits; ++i) {
    std::uint64_t bit = off + i;
    unsigned b = (v >> (t.bits - 1 - i)) & 1;
    auto& c = reinterpret_cast<unsigned char&>(buf[bit >> 3]);
    unsigned mask = 0x80u >> (bit & 7);
    c = static_cast<unsigned char>(b ? (c | mask) : (c & ~mask));
  }
}

bool bf_fit(i128 value, BitType t, Overflow o, std::int64_t& out) {
  i128 min, max;
  if (t.sign) {
    min = -(static_cast<i128>(1) << (t.bits - 1));
    max = (static_cast<i128>(1) << (t.bits - 1)) - 1;
  } else {
    min = 0;
    max = (static_cast<i128>(1) << t.bits) - 1;
  }
  if (value >= min && value <= max) {
    out = static_cast<std::int64_t>(value);
    return true;
  }
  switch (o) {
    case Overflow::fail: return false;
    case Overflow::sat: out = static_cast<std::int64_t>(value < min ? min : max); return true;
    case Overflow::wrap: {
      i128 span = static_cast<i128>(1) << t.bits;
      i128 r = value % span;
      if (r < 0) r += span;  // now in [0, span)
      if (t.sign && r > max) r -= span;
      out = static_cast<std::int64_t>(r);
      return true;
    }
  }
  return false;
}

}  // namespace rstratix::cache::algo
