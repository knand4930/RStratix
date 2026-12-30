#include "rstratix/common/message.hpp"

namespace rstratix {

namespace {
enum Flags : std::uint8_t {
  kHasKey = 1, kHasHeaders = 2, kHasReply = 4, kHasMsgId = 8, kHasDeliverAt = 16, kHasExpires = 32, kHasPrio = 64,
  kHasTxn = 128,  // stored records only
};
}

void encode_message_head(Writer& w, const Message& m, bool stored) {
  std::uint8_t f = 0;
  if (!m.key.empty()) f |= kHasKey;
  if (!m.headers.empty()) f |= kHasHeaders;
  if (!m.reply_to.empty()) f |= kHasReply;
  if (!m.msg_id.empty()) f |= kHasMsgId;
  if (m.deliver_at_ms) f |= kHasDeliverAt;
  if (m.expires_at_ms) f |= kHasExpires;
  if (m.priority) f |= kHasPrio;
  if (stored && m.txn_id) f |= kHasTxn;
  w.u8(f);
  w.varint(m.offset);
  w.svarint(m.timestamp_ms);
  w.str(m.subject);
  if (f & kHasKey) w.str(m.key);
  if (f & kHasHeaders) {
    w.varint(m.headers.size());
    for (auto& [k, v] : m.headers) {
      w.str(k);
      w.str(v);
    }
  }
  if (f & kHasReply) w.str(m.reply_to);
  if (f & kHasMsgId) w.str(m.msg_id);
  if (f & kHasDeliverAt) w.svarint(m.deliver_at_ms);
  if (f & kHasExpires) w.svarint(m.expires_at_ms);
  if (f & kHasPrio) w.u8(m.priority);
  if (f & kHasTxn) {
    w.fixed(m.txn_id);
    w.varint(m.txn_item);
  }
  w.varint(m.payload.size());
}

void encode_message(Writer& w, const Message& m) {
  encode_message_head(w, m);
  w.raw(m.payload);
}

Message decode_message(Reader& r, bool stored, std::size_t* elsewhere) {
  Message m;
  auto f = r.u8();
  if ((f & kHasTxn) && !stored) throw DecodeError("reserved message flag");
  m.offset = r.varint();
  m.timestamp_ms = r.svarint();
  m.subject = r.str();
  if (f & kHasKey) m.key = r.str();
  if (f & kHasHeaders) {
    auto n = r.varint();
    if (n > r.remaining() / 2) throw DecodeError("header count exceeds input");
    m.headers.reserve(n);
    for (std::uint64_t i = 0; i < n; ++i) {
      auto k = r.str();
      m.headers.emplace_back(std::move(k), r.str());
    }
  }
  if (f & kHasReply) m.reply_to = r.str();
  if (f & kHasMsgId) m.msg_id = r.str();
  if (f & kHasDeliverAt) m.deliver_at_ms = r.svarint();
  if (f & kHasExpires) m.expires_at_ms = r.svarint();
  if (f & kHasPrio) m.priority = r.u8();
  if (f & kHasTxn) {
    m.txn_id = r.fixed<std::uint64_t>();
    m.txn_item = static_cast<std::uint32_t>(r.varint());
  }
  if (elsewhere) *elsewhere = r.varint();
  else m.payload = r.str();
  return m;
}

std::string_view skip_message(Reader& r) {
  auto f = r.u8();
  if (f & kHasTxn) throw DecodeError("reserved message flag");
  auto str = [&] { return r.str_view(); };
  r.varint(), r.svarint(), str();
  if (f & kHasKey) str();
  if (f & kHasHeaders)
    for (auto n = r.varint(); n; --n) str(), str();
  if (f & kHasReply) str();
  if (f & kHasMsgId) str();
  if (f & kHasDeliverAt) r.svarint();
  if (f & kHasExpires) r.svarint();
  if (f & kHasPrio) r.u8();
  return str();
}

}  // namespace rstratix
