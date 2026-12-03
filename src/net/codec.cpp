#include "rstratix/net/protocol.hpp"

namespace rstratix::proto {

void append_frame(std::string& out, Op op, std::uint32_t corr, std::string_view body) {
  Writer w(out);
  w.fixed(static_cast<std::uint32_t>(5 + body.size()));
  w.u8(static_cast<std::uint8_t>(op));
  w.fixed(corr);
  w.raw(body);
}

std::size_t parse_frame(std::string_view buf, FrameView& out) {
  if (buf.size() < 4) return 0;
  auto len = peek_length(buf);
  if (len < 5) throw DecodeError("frame length too small");
  if (buf.size() < 4 + static_cast<std::size_t>(len)) return 0;
  Reader r(buf.substr(4, 5));
  out.op = static_cast<Op>(r.u8());
  out.corr = r.fixed<std::uint32_t>();
  out.body = buf.substr(kFrameHeader, len - 5);
  return 4 + len;
}

void encode(Writer& w, const PubAckBody& a) {
  w.varint(a.subscribers);
  w.varint(a.streams.size());
  for (auto& s : a.streams) {
    w.str(s.stream);
    w.varint(s.partition);
    w.varint(s.offset);
    w.u8(s.duplicate);
  }
  w.varint(a.queued.size());
  for (auto& [q, seq] : a.queued) {
    w.str(q);
    w.varint(seq);
  }
}

PubAckBody decode_puback(Reader& r) {
  PubAckBody a;
  a.subscribers = static_cast<std::uint32_t>(r.varint());
  auto n = r.varint();
  for (std::uint64_t i = 0; i < n; ++i) {
    PubAckBody::StreamAck s;
    s.stream = r.str();
    s.partition = static_cast<std::uint32_t>(r.varint());
    s.offset = r.varint();
    s.duplicate = r.u8() != 0;
    a.streams.push_back(std::move(s));
  }
  n = r.varint();
  for (std::uint64_t i = 0; i < n; ++i) {
    auto q = r.str();
    a.queued.emplace_back(std::move(q), r.varint());
  }
  return a;
}

void encode_deliver_head(Writer& w, std::string_view queue, std::uint64_t consumer, std::uint64_t tag, std::uint32_t delivery_count,
                         bool redelivered) {
  w.str(queue);
  w.varint(consumer);
  w.varint(tag);
  w.varint(delivery_count);
  w.u8(redelivered);
}

void encode_deliver(Writer& w, std::string_view queue, std::uint64_t consumer, std::uint64_t tag, std::uint32_t delivery_count,
                    bool redelivered, const Message& m) {
  encode_deliver_head(w, queue, consumer, tag, delivery_count, redelivered);
  encode_message(w, m);
}

void encode(Writer& w, const DeliverBody& d) {
  w.str(d.queue);
  w.varint(d.consumer);
  w.varint(d.tag);
  w.varint(d.delivery_count);
  w.u8(d.redelivered);
  encode_message(w, d.msg);
}

DeliverBody decode_deliver(Reader& r) {
  DeliverBody d;
  d.queue = r.str();
  d.consumer = r.varint();
  d.tag = r.varint();
  d.delivery_count = static_cast<std::uint32_t>(r.varint());
  d.redelivered = r.u8() != 0;
  d.msg = decode_message(r);
  return d;
}

void encode_error(Writer& w, Errc code, std::string_view message) {
  w.u8(static_cast<std::uint8_t>(code));
  w.str(message);
}

Error decode_error(Reader& r) {
  Error e;
  e.code = static_cast<Errc>(r.u8());
  e.message = r.str();
  return e;
}

}  // namespace rstratix::proto
