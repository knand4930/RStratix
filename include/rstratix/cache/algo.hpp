#pragma once
// Algorithms behind some cache commands, kept apart from the protocol code so they can be
// tested on their own: HyperLogLog (PFADD / PFCOUNT / PFMERGE), geohash (GEO*), and bit
// fields (BITFIELD). All written for RStratix; formats follow Redis so values and replies
// match what Redis clients expect.
#include <cstdint>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace rstratix::cache::algo {

__extension__ typedef __int128 i128;

// ---------------------------------------------------------------- HyperLogLog
// Redis's dense layout: a 16-byte header ("HYLL", encoding, 3 unused bytes, 8-byte cached
// cardinality whose top bit marks it stale), then 16,384 six-bit registers. Values written
// here are always dense (12,304 bytes); sparse values written by Redis are read too.
inline constexpr std::size_t kHllRegisters = 16384;
inline constexpr std::size_t kHllHeader = 16;
inline constexpr std::size_t kHllDenseBytes = kHllHeader + kHllRegisters * 6 / 8;

std::uint64_t murmur64a(std::string_view s, std::uint64_t seed);

// True when v is a HyperLogLog value (dense or sparse) that decodes cleanly.
bool hll_valid(std::string_view v);
// Decodes v into one byte per register (regs has kHllRegisters bytes). With merge, keeps
// the larger of the existing and decoded register. False when v is not a valid value.
bool hll_registers(std::string_view v, std::uint8_t* regs, bool merge);
// A dense value holding regs, its cached cardinality marked stale.
std::string hll_dense(const std::uint8_t* regs);
// A dense value with every register 0.
std::string hll_empty();
// Adds an element to a dense value in place. Returns true when a register changed;
// lo / hi widen to the byte range written (the header's cache byte included).
bool hll_add(std::string& dense, std::string_view element, std::size_t& lo, std::size_t& hi);
// Converts any valid value to dense (in place).
bool hll_to_dense(std::string& v);
std::uint64_t hll_count(const std::uint8_t* regs);
// The cached cardinality of a dense or sparse value, when it is not stale.
bool hll_cached(std::string_view v, std::uint64_t& card);

// ---------------------------------------------------------------- geohash
// Positions are stored in sorted sets as 52-bit geohash scores (26 bits per axis), the
// same encoding Redis uses, so GEOHASH strings and scores agree with Redis.
inline constexpr double kGeoLatMax = 85.05112878;
inline constexpr double kGeoEarthRadius = 6372797.560856;  // metres

struct GeoPoint {
  double lon = 0, lat = 0;
};
bool geo_valid(double lon, double lat);
std::uint64_t geo_encode(double lon, double lat);
GeoPoint geo_decode(std::uint64_t bits);  // centre of the cell
double geo_distance(GeoPoint a, GeoPoint b);
// Standard 11-character geohash (latitude range +-90), as GEOHASH returns it.
std::string geo_hash_string(std::uint64_t bits);
// Score ranges [first, second) of cells that cover the area around c reaching half_w
// metres east and west and half_h north and south. False: scan every member instead
// (areas reaching the poles or the 180th meridian).
bool geo_ranges(GeoPoint c, double half_w, double half_h, std::vector<std::pair<std::uint64_t, std::uint64_t>>& out);
// BYBOX test of GEOSEARCH: inside the width x height box centred at c; dist is set.
bool geo_in_box(GeoPoint c, GeoPoint p, double width, double height, double& dist);
// Metres per unit: m, km, ft, mi (case-insensitive); 0 when unknown.
double geo_unit(std::string_view u);

// ---------------------------------------------------------------- bit fields
struct BitType {
  bool sign = false;
  unsigned bits = 0;  // i1..i64, u1..u63
};
bool parse_bit_type(std::string_view s, BitType& t);  // t unchanged when false
enum class Overflow : std::uint8_t { wrap, sat, fail };
// Reads `bits` bits at bit offset off (bit 0 = the first byte's most significant bit);
// bytes past the end read as 0. Signed types are sign-extended.
std::int64_t bf_get(std::string_view buf, std::uint64_t off, BitType t);
// Writes v's low `bits` bits at off, growing buf with zero bytes as needed.
void bf_set(std::string& buf, std::uint64_t off, BitType t, std::int64_t v);
// Applies the overflow rule to `value` (old + increment, or a SET value) for type t.
// False with FAIL when it does not fit.
bool bf_fit(i128 value, BitType t, Overflow o, std::int64_t& out);

}  // namespace rstratix::cache::algo
