#pragma once
#include <cstdint>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "rstratix/common/bytes.hpp"

namespace rstratix {

using Headers = std::vector<std::pair<std::string, std::string>>;

// The unit of data across every messaging model (core pub/sub, streams, queues).
struct Message {
  std::string subject;   // subject / topic / routing key
  std::string key;       // partitioning + compaction key (optional)
  std::string payload;
  Headers headers;
  std::string reply_to;  // request/reply inbox
  std::string msg_id;    // deduplication id (Nats-Msg-Id / idempotent producer)
  std::int64_t timestamp_ms = 0;
  std::int64_t deliver_at_ms = 0;  // delayed/scheduled delivery; 0 = immediate
  std::int64_t expires_at_ms = 0;  // absolute TTL; 0 = never
  std::uint8_t priority = 0;       // 0 (lowest) .. 255
  std::uint64_t offset = 0;        // assigned by the log / queue sequence
  // Which transaction item wrote this record (0 = none). Kept in the stored record only,
  // for recovery: never sent to clients and never accepted from them.
  std::uint64_t txn_id = 0;
  std::uint32_t txn_item = 0;

  const std::string* header(std::string_view name) const {
    for (auto& [k, v] : headers)
      if (k == name) return &v;
    return nullptr;
  }
  std::size_t approx_bytes() const {
    std::size_t n = subject.size() + key.size() + payload.size() + reply_to.size() + msg_id.size() + 48;
    for (auto& [k, v] : headers) n += k.size() + v.size() + 2;
    return n;
  }
};

// Compact binary encoding shared by the storage engine and the wire protocol.
void encode_message(Writer& w, const Message& m);
// Everything encode_message writes except the payload bytes (it ends with the payload
// length): encode_message == encode_message_head + raw(payload). Lets a caller send a large
// payload from where it already is instead of copying it into the encoded record.
// `stored` = a record in a log: includes the transaction tag.
void encode_message_head(Writer& w, const Message& m, bool stored = false);
// elsewhere: the payload does not follow; only its length is read, into this.
Message decode_message(Reader& r, bool stored = false, std::size_t* elsewhere = nullptr);
// Passes over a message and returns its payload.
std::string_view skip_message(Reader& r);

}  // namespace rstratix
