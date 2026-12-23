#pragma once
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "rstratix/broker/errors.hpp"
#include "rstratix/common/bytes.hpp"
#include "rstratix/common/message.hpp"

namespace rstratix::proto {

// RStratix binary protocol v1 (see docs/PROTOCOL.md).
// Frame: [u32 len][u8 op][u32 corr][body]   (len counts op+corr+body, little-endian)
// corr = 0 means "no response wanted" for fire-and-forget operations.
inline constexpr std::uint32_t kVersion = 1;
inline constexpr std::size_t kFrameHeader = 9;
inline constexpr std::size_t kPreAuthMaxFrame = 64 * 1024;  // before CONNECT succeeds

enum class Op : std::uint8_t {
  CONNECT = 1, PING = 2, PONG = 3,
  PUB = 10, PUB_EXCHANGE = 11, PUB_STREAM = 12, PUB_QUEUE = 13, PUB_BATCH = 14, PUB_QUEUE_BATCH = 15, PUB_TXN = 16, PUB_MULTI = 17, PUB_RESUME = 18,
  SUB = 20, MSG = 21, UNSUB = 22,
  FETCH = 30, OFFSETS = 31,
  Q_CONSUME = 40, DELIVER = 41, Q_CANCEL = 42, Q_ACK = 43, Q_NACK = 44, Q_TERM = 45, Q_PROGRESS = 46,
  Q_GET = 47, Q_PREFETCH = 48, Q_ACK_BATCH = 49, Q_CANCEL_JOB = 55, Q_PAUSE = 56,
  G_JOIN = 50, G_HEARTBEAT = 51, G_LEAVE = 52, G_COMMIT = 53, G_OFFSET = 54,
  ADMIN = 60,
  OK = 100, ERR = 101,
};

struct FrameView {
  Op op;
  std::uint32_t corr;
  std::string_view body;
};

void append_frame(std::string& out, Op op, std::uint32_t corr, std::string_view body);
// Parses one frame from the front of `buf`; returns bytes consumed (0 if incomplete).
std::size_t parse_frame(std::string_view buf, FrameView& out);
inline std::uint32_t peek_length(std::string_view buf) {
  Reader r(buf.substr(0, 4));
  return r.fixed<std::uint32_t>();
}

// ---- shared body encodings
struct PubAckBody {
  std::uint32_t subscribers = 0;
  struct StreamAck {
    std::string stream;
    std::uint32_t partition;
    std::uint64_t offset;
    bool duplicate;
  };
  std::vector<StreamAck> streams;
  std::vector<std::pair<std::string, std::uint64_t>> queued;
};
void encode(Writer& w, const PubAckBody& a);
PubAckBody decode_puback(Reader& r);

struct DeliverBody {
  std::string queue;
  std::uint64_t consumer = 0, tag = 0;
  std::uint32_t delivery_count = 0;
  bool redelivered = false;
  Message msg;
};
void encode(Writer& w, const DeliverBody& d);
// Same wire format as DeliverBody, without building one (no copies on the hot path).
// encode_deliver without the message (the caller encodes it next).
void encode_deliver_head(Writer& w, std::string_view queue, std::uint64_t consumer, std::uint64_t tag, std::uint32_t delivery_count,
                         bool redelivered);
void encode_deliver(Writer& w, std::string_view queue, std::uint64_t consumer, std::uint64_t tag, std::uint32_t delivery_count,
                    bool redelivered, const Message& m);
DeliverBody decode_deliver(Reader& r);

void encode_error(Writer& w, Errc code, std::string_view message);
Error decode_error(Reader& r);

}  // namespace rstratix::proto
