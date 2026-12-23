#pragma once
// Node-to-node Raft transport over TCP (Boost.Asio coroutines).
//
// Wire: every frame is  u32 len | payload  (little endian, len excludes itself).
//   hello (first frame on a connection, connecting side -> accepting side):
//     "RSRH" | u64 from | u64 to | i64 unix_ms | 32-byte HMAC-SHA256(secret, "rstratix-raft-hello" | from | to | unix_ms)
//     The accepting side checks the MAC (constant time), to == its own id and a ±30 s
//     clock window, then accepts Raft frames; otherwise it closes the connection.
//   raft frame:  u64 group_id | raft::Message::encode()
//     Messages whose `from` differs from the authenticated node id are dropped.
//
// Each peer has one persistent outgoing connection (lazy: opened when the first frame is
// queued; reconnect with backoff 100 ms -> 2 s). send() appends the frame to the peer's
// outbound buffer; a writer coroutine flushes everything queued with one async_write,
// so many Raft messages share one syscall. The per-peer queue is bounded
// (kMaxQueueBytes); frames beyond it, and frames queued when a connection fails, are
// dropped: Raft retransmits, so dropping is always safe. Inbound frames arrive on
// separate (accepted) connections and are handed to the handler registered for their
// group (or the fallback handler).
//
// The HMAC authenticates the connection, not each frame: on a network where an attacker
// can hijack TCP streams, run the transport inside TLS/WireGuard.
//
// Thread-safety: every public method may be called from any thread. Handlers are
// invoked on the transport's io_context threads and must not block.
#include <boost/asio/io_context.hpp>
#include <boost/json.hpp>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <string>

#include "rstratix/raft/raft.hpp"

namespace rstratix::raft {

class Transport {
 public:
  using Handler = std::function<void(std::uint64_t group, Message m)>;
  static constexpr std::size_t kMaxQueueBytes = 64ull << 20;
  static constexpr std::size_t kMaxFrameBytes = 1ull << 30;

  // `host`/`port` is the listen address (port 0 = ephemeral, see port()); `peers` maps
  // NodeId -> "host:port".
  Transport(boost::asio::io_context& io, NodeId self, std::string host, std::uint16_t port, std::string secret,
            std::map<NodeId, std::string> peers = {});
  ~Transport();  // stop()
  Transport(const Transport&) = delete;
  Transport& operator=(const Transport&) = delete;

  // TLS for every node-to-node connection (call before start()): TLS 1.2+, both sides
  // present certificates signed by `ca`. With node_cn_prefix (e.g. "rstratix-node-"),
  // node N's certificate must have CN "<prefix>N", so one node cannot pose as another.
  // The HMAC hello is still checked inside TLS. Throws on unreadable files.
  struct TlsOptions {
    std::string cert, key, ca, node_cn_prefix;
  };
  void set_tls(const TlsOptions& o);

  // Binds and starts accepting / sending. Throws boost::system::system_error on bind failure.
  void start();
  // Closes the listener and every connection; waits (when called from outside the
  // io_context threads) until all transport coroutines have finished.
  void stop();

  // Handler for frames of `group` (replaces any previous one).
  void register_group(std::uint64_t group, Handler h);
  void unregister_group(std::uint64_t group);
  // Handler for frames whose group has no registered handler.
  void set_handler(Handler h);

  void set_peer(NodeId id, std::string addr);  // add or change (reconnects on change)
  bool add_peer(NodeId id, std::string addr);  // only if unknown; true when added
  void remove_peer(NodeId id);
  bool has_peer(NodeId id) const;
  bool connected(NodeId id) const;  // the outgoing connection is open
  std::map<NodeId, std::string> peers() const;

  // Side channel on the same authenticated connections: opaque byte messages on a
  // channel number (< 2^63), e.g. bulk data transfer next to Raft. Delivered to the raw
  // handler with the authenticated sender id; best effort like Raft frames.
  static constexpr std::uint64_t kRawChannel = 1ull << 63;
  using RawHandler = std::function<void(NodeId from, std::uint64_t channel, std::string_view bytes)>;
  void set_raw_handler(RawHandler h);
  bool send_raw(NodeId to, std::uint64_t channel, std::string_view bytes);

  // Queues m for m.to (dropped when the peer is unknown or its queue is full).
  void send(std::uint64_t group, const Message& m);

  NodeId id() const;
  std::uint16_t port() const;  // bound port (after start())
  std::string address() const; // advertised "host:port" (listen host, or 127.0.0.1 for 0.0.0.0/::)
  boost::json::object stats() const;

  struct Impl;

 private:
  std::shared_ptr<Impl> impl_;
};

}  // namespace rstratix::raft
