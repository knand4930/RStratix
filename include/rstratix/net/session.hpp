#pragma once
#include <atomic>
#include <cstdint>
#include <memory>
#include <string>

namespace rstratix::net {

// One client connection as its listener sees it, whatever protocol it speaks.
class SessionBase : public std::enable_shared_from_this<SessionBase> {
 public:
  virtual ~SessionBase() = default;
  virtual void close() = 0;
  virtual void close_with(std::string reason) = 0;
  virtual void revalidate() = 0;
  virtual std::int64_t expires_at() const = 0;  // credential expiry (0 = none)
  // Outbound bytes not yet written to the socket (queued and in the current write); 0 once
  // the connection's output is closed.
  virtual std::size_t pending_bytes() = 0;
  // Set when this subscriber did not drain within subscriber_backpressure_ms: publishers no
  // longer wait for it (it overflows and slow_consumer_policy applies). Cleared once drained.
  std::atomic<bool> bp_ignored{false};
};

}  // namespace rstratix::net
