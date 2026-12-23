#include <algorithm>

#include "rstratix/common/crc32c.hpp"
#include "rstratix/common/decompress.hpp"
#include "rstratix/kafka/protocol.hpp"

namespace rstratix::kafka {

namespace {
constexpr std::size_t kHeaderAfterLength = 49;  // leader epoch .. record count

std::string_view sized(In& in) {
  auto n = in.svarint();
  if (n < 0) return {};
  return in.raw(static_cast<std::size_t>(n));
}
}  // namespace

std::optional<BatchError> decode_batches(std::string_view records, std::size_t max_bytes, std::vector<Batch>& out) try {
  In in(records);
  std::size_t budget = max_bytes;
  while (in.remaining()) {
    if (in.remaining() < 17) return BatchError{ec::corrupt_message, "truncated batch header"};
    in.i64();  // base offset: assigned here
    auto len = in.i32();
    if (len < 0 || static_cast<std::size_t>(len) > in.remaining()) return BatchError{ec::corrupt_message, "truncated batch"};
    auto body = in.raw(static_cast<std::size_t>(len));
    In h(body);
    h.i32();  // partition leader epoch
    if (auto magic = h.i8(); magic != 2)
      return BatchError{ec::unsupported_for_message_format, "message format v" + std::to_string(magic) + " is not supported (only v2, Kafka 0.11 and later)"};
    if (body.size() < kHeaderAfterLength) return BatchError{ec::corrupt_message, "truncated batch header"};
    auto crc = static_cast<std::uint32_t>(h.i32());
    if (crc32c(body.substr(9)) != crc) return BatchError{ec::corrupt_message, "batch CRC-32C does not match"};
    auto attr = h.i16();
    auto last_delta = h.i32();
    auto base_ts = h.i64();
    h.i64();  // max timestamp
    Batch b;
    b.producer_id = h.i64();
    b.producer_epoch = h.i16();
    b.base_sequence = h.i32();
    b.transactional = attr & 0x10;
    if (attr & 0x20) return BatchError{ec::invalid_record, "control batches cannot be produced"};
    auto n = h.i32();
    auto data = h.raw(h.remaining());
    std::string plain;
    if (int codec = attr & 7) {
      if (codec == 1) plain = gunzip(data, budget);
      else if (codec == 2) plain = snappy_decompress(data, budget);
      else if (codec == 3) plain = lz4_decompress(data, budget);
      else if (codec == 4) plain = zstd_decompress(data, budget);
      else return BatchError{ec::unsupported_compression, "unknown compression codec " + std::to_string(codec)};
      budget -= plain.size();
      data = plain;
    }
    if (n <= 0 || static_cast<std::size_t>(n) > data.size() / 7 + 1 || last_delta != n - 1)
      return BatchError{ec::invalid_record, "bad record count"};
    b.messages.reserve(static_cast<std::size_t>(n));
    In r(data);
    for (std::int32_t i = 0; i < n; ++i) {
      In rec(sized(r));
      rec.i8();  // attributes (unused)
      Message m;
      m.timestamp_ms = std::max<std::int64_t>(0, base_ts + rec.svarint());
      if (rec.svarint() != i) return BatchError{ec::invalid_record, "record offsets are not consecutive"};
      m.key = sized(rec);
      auto vn = rec.svarint();
      if (vn >= 0) m.payload = rec.raw(static_cast<std::size_t>(vn));
      auto hn = rec.svarint();
      if (hn < 0 || static_cast<std::size_t>(hn) > rec.remaining()) return BatchError{ec::invalid_record, "bad header count"};
      for (; hn; --hn) {
        std::string k(sized(rec));
        m.headers.emplace_back(std::move(k), std::string(sized(rec)));
      }
      if (vn < 0) m.headers.emplace_back(kNullValue, "1");
      if (rec.remaining()) return BatchError{ec::invalid_record, "trailing bytes in a record"};
      b.messages.push_back(std::move(m));
    }
    if (r.remaining()) return BatchError{ec::invalid_record, "trailing bytes in a batch"};
    out.push_back(std::move(b));
  }
  return std::nullopt;
} catch (const DecompressLimit&) {
  return BatchError{ec::message_too_large, "decompressed records exceed the size limit"};
} catch (const DecodeError& e) {
  return BatchError{ec::corrupt_message, e.what()};
}

void encode_batch(Out& out, const std::vector<Message>& ms) {
  if (ms.empty()) return;
  auto& f = ms.front();
  std::int64_t max_ts = 0;
  for (auto& m : ms) max_ts = std::max(max_ts, m.timestamp_ms);
  out.i64(static_cast<std::int64_t>(f.offset));
  auto len_at = out.b.size();
  out.i32(0);
  out.i32(-1);  // partition leader epoch: not tracked
  out.i8(2);
  auto crc_at = out.b.size();
  out.i32(0);
  auto crc_from = out.b.size();
  out.i16(0);  // no compression, create time
  out.i32(static_cast<std::int64_t>(ms.back().offset - f.offset));
  out.i64(f.timestamp_ms);
  out.i64(max_ts);
  out.i64(-1);
  out.i16(-1);
  out.i32(-1);
  out.count(ms.size());
  auto vlen = [](std::int64_t v) {
    auto u = (static_cast<std::uint64_t>(v) << 1) ^ static_cast<std::uint64_t>(v >> 63);
    return static_cast<std::int64_t>(u ? (static_cast<std::size_t>(std::bit_width(u)) + 6) / 7 : 1);
  };
  auto field = [&](std::size_t n) { return vlen(static_cast<std::int64_t>(n)) + static_cast<std::int64_t>(n); };
  for (auto& m : ms) {
    bool null = false;
    std::size_t nh = 0;
    std::int64_t hs = 0;
    for (auto& [k, v] : m.headers) {
      if (k == kNullValue) null = true;
      else ++nh, hs += field(k.size()) + field(v.size());
    }
    auto dt = m.timestamp_ms - f.timestamp_ms;
    auto d = static_cast<std::int64_t>(m.offset - f.offset);
    auto size = 1 + vlen(dt) + vlen(d) + (m.key.empty() ? 1 : field(m.key.size())) + (null ? 1 : field(m.payload.size())) +
                vlen(static_cast<std::int64_t>(nh)) + hs;
    out.svarint(size);
    out.i8(0);
    out.svarint(dt);
    out.svarint(d);
    auto put = [&](std::string_view s) {
      out.svarint(static_cast<std::int64_t>(s.size()));
      out.b += s;
    };
    if (m.key.empty()) out.svarint(-1);  // RStratix does not tell an empty key from none
    else put(m.key);
    if (null) out.svarint(-1);
    else put(m.payload);
    out.svarint(static_cast<std::int64_t>(nh));
    for (auto& [k, v] : m.headers)
      if (k != kNullValue) put(k), put(v);
  }
  out.patch32(len_at, static_cast<std::uint32_t>(out.b.size() - len_at - 4));
  out.patch32(crc_at, crc32c(std::string_view(out.b).substr(crc_from)));
}

}  // namespace rstratix::kafka
