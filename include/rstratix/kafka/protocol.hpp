#pragma once
// Primitives of the Kafka wire protocol (big-endian) and record batches (format v2). The
// protocol is implemented from its public description; no Kafka code is used.
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "rstratix/common/bytes.hpp"
#include "rstratix/common/message.hpp"

namespace rstratix::kafka {

enum class Api : std::int16_t {
  produce = 0, fetch = 1, list_offsets = 2, metadata = 3, offset_commit = 8, offset_fetch = 9, find_coordinator = 10,
  join_group = 11, heartbeat = 12, leave_group = 13, sync_group = 14, describe_groups = 15, list_groups = 16,
  sasl_handshake = 17, api_versions = 18, create_topics = 19, delete_topics = 20, init_producer_id = 22,
  add_partitions_to_txn = 24, add_offsets_to_txn = 25, end_txn = 26, txn_offset_commit = 28, describe_configs = 32,
  sasl_authenticate = 36, create_partitions = 37, delete_groups = 42,
};

// The version ranges this gateway answers; anything else gets UNSUPPORTED_VERSION.
struct ApiRange {
  Api key;
  std::int16_t min, max;
  std::int16_t advertised_min;  // what ApiVersions says (see gateway.cpp on Produce)
};
const std::vector<ApiRange>& supported_apis();

namespace ec {
inline constexpr std::int16_t unknown = -1, none = 0, offset_out_of_range = 1, corrupt_message = 2, unknown_topic = 3,
                              leader_not_available = 5, not_leader = 6, request_timed_out = 7, message_too_large = 10,
                              coordinator_loading = 14, coordinator_not_available = 15, not_coordinator = 16, invalid_topic = 17,
                              not_enough_replicas = 19, invalid_required_acks = 21, illegal_generation = 22,
                              inconsistent_protocol = 23, invalid_group_id = 24, unknown_member = 25, invalid_session_timeout = 26,
                              rebalance_in_progress = 27, topic_authorization_failed = 29, group_authorization_failed = 30,
                              cluster_authorization_failed = 31, unsupported_sasl_mechanism = 33, illegal_sasl_state = 34,
                              unsupported_version = 35, topic_already_exists = 36, invalid_partitions = 37,
                              invalid_replication_factor = 38, invalid_config = 40, not_controller = 41, invalid_request = 42,
                              unsupported_for_message_format = 43, policy_violation = 44, out_of_order_sequence = 45,
                              duplicate_sequence = 46, invalid_producer_epoch = 47, invalid_txn_state = 48,
                              invalid_producer_id_mapping = 49, invalid_transaction_timeout = 50, concurrent_transactions = 51,
                              txn_id_authorization_failed = 53, storage_error = 56, sasl_authentication_failed = 58,
                              non_empty_group = 68, group_id_not_found = 69, unsupported_compression = 76,
                              member_id_required = 79, invalid_record = 87, unstable_offset_commit = 88;
}

class In {
 public:
  explicit In(std::string_view d) : d_(d) {}
  std::int8_t i8() { return static_cast<std::int8_t>(be<std::uint8_t>()); }
  std::int16_t i16() { return static_cast<std::int16_t>(be<std::uint16_t>()); }
  std::int32_t i32() { return static_cast<std::int32_t>(be<std::uint32_t>()); }
  std::int64_t i64() { return static_cast<std::int64_t>(be<std::uint64_t>()); }
  bool boolean() { return i8() != 0; }
  std::string str() {
    auto s = nstr();
    if (!s) throw DecodeError("kafka: unexpected null string");
    return std::move(*s);
  }
  std::optional<std::string> nstr() {
    auto n = i16();
    if (n < 0) return std::nullopt;
    return std::string(raw(static_cast<std::size_t>(n)));
  }
  std::string_view bytes() { return nbytes().value_or(std::string_view{}); }
  std::optional<std::string_view> nbytes() {
    auto n = i32();
    if (n < 0) return std::nullopt;
    return raw(static_cast<std::size_t>(n));
  }
  // Element count; -1 = null. Bounded by the bytes left: each element takes at least one.
  std::int32_t count() {
    auto n = i32();
    if (n > 0 && static_cast<std::size_t>(n) > remaining()) throw DecodeError("kafka: bad array length");
    return n < 0 ? -1 : n;
  }
  std::string_view raw(std::size_t n) {
    if (n > remaining()) throw DecodeError("kafka: truncated request");
    auto s = d_.substr(p_, n);
    p_ += n;
    return s;
  }
  std::uint64_t uvarint() {
    Reader r(d_.substr(p_));
    auto v = r.varint();
    p_ = d_.size() - r.remaining();
    return v;
  }
  std::int64_t svarint() {
    auto u = uvarint();
    return static_cast<std::int64_t>((u >> 1) ^ (~(u & 1) + 1));
  }
  std::size_t remaining() const { return d_.size() - p_; }

 private:
  template <class T>
  T be() {
    auto s = raw(sizeof(T));
    T v;
    std::memcpy(&v, s.data(), sizeof v);
    if constexpr (std::endian::native == std::endian::little) v = std::byteswap(v);
    return v;
  }
  std::string_view d_;
  std::size_t p_ = 0;
};

class Out {
 public:
  std::string b;
  void i8(std::int64_t v) { b.push_back(static_cast<char>(v)); }
  void i16(std::int64_t v) { be(static_cast<std::uint16_t>(v)); }
  void i32(std::int64_t v) { be(static_cast<std::uint32_t>(v)); }
  void i64(std::int64_t v) { be(static_cast<std::uint64_t>(v)); }
  void boolean(bool v) { i8(v); }
  void str(std::string_view s) {
    if (s.size() > 32767) s = s.substr(0, 32767);
    i16(static_cast<std::int64_t>(s.size()));
    b += s;
  }
  void nstr(const std::optional<std::string>& s) {
    if (s) str(*s);
    else i16(-1);
  }
  void null_str() { i16(-1); }
  void bytes(std::string_view s) {
    i32(static_cast<std::int64_t>(s.size()));
    b += s;
  }
  void count(std::size_t n) { i32(static_cast<std::int64_t>(n)); }
  void svarint(std::int64_t v) { Writer(b).svarint(v); }
  void uvarint(std::uint64_t v) { Writer(b).varint(v); }
  // Overwrites a value written earlier (lengths, counts, checksums).
  void patch32(std::size_t at, std::uint32_t v) {
    for (int i = 0; i < 4; ++i) b[at + static_cast<std::size_t>(i)] = static_cast<char>(v >> (24 - 8 * i));
  }

 private:
  template <class T>
  void be(T v) {
    if constexpr (std::endian::native == std::endian::little) v = std::byteswap(v);
    char t[sizeof v];
    std::memcpy(t, &v, sizeof v);
    b.append(t, sizeof t);
  }
};

// One decoded batch. Records map to messages: key, value, headers and timestamp. A null
// value (tombstone) is kept as the header kNullValue, because RStratix has no null.
inline constexpr std::string_view kNullValue = "kafka-null-value";

struct Batch {
  std::int64_t producer_id = -1;
  std::int16_t producer_epoch = -1;
  std::int32_t base_sequence = -1;
  bool transactional = false;
  std::vector<Message> messages;
};

struct BatchError {
  std::int16_t code;
  std::string message;
};

// Decodes the batches of one partition in a Produce request: lengths, CRC-32C, counts and
// offsets are checked, compressed batches are expanded up to `max_bytes` in total.
// Returns an error instead of throwing.
std::optional<BatchError> decode_batches(std::string_view records, std::size_t max_bytes, std::vector<Batch>& out);

// Encodes stored messages (ascending offsets, gaps allowed) as one uncompressed batch.
void encode_batch(Out& out, const std::vector<Message>& ms);

}  // namespace rstratix::kafka
