#pragma once
// Redis protocol (RESP2 / RESP3) front end of the cache engine. Transport-independent: the
// TCP listener detects RESP on the broker port (see docs/CACHE.md) and feeds bytes here.
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "rstratix/auth/auth.hpp"
#include "rstratix/cache/cache.hpp"

namespace rstratix::cache {

enum class Parse { ok, incomplete, error };

struct ParseLimits {
  std::size_t max_bulk = 512ull << 20;  // largest argument
  std::size_t max_args = 1u << 20;      // arguments per command
  std::size_t max_inline = 64u << 10;   // inline command line
};
// Unauthenticated connections get small limits (as Redis does), so they cannot make the
// server buffer large requests.
inline constexpr ParseLimits kPreAuthLimits{16384, 10, 16384};

// Parses one command from the front of `in` (multi-bulk "*N\r\n$len\r\n..." or an inline
// line). `argv` views point into `in`. On error, `error` holds the protocol error text.
Parse parse_command(std::string_view in, std::vector<std::string_view>& argv, std::size_t& used, std::string& error,
                    const ParseLimits& lim);

// Lowercase ASCII copy of a command name into buf (returns a view of buf).
std::string_view lower_name(std::string_view s, char (&buf)[32]);

class RespSession {
 public:
  struct Hooks {
    // Verifies AUTH / HELLO AUTH credentials (user may be empty: the password is then a
    // token). Returns the principal, or nullopt with `error` set.
    std::function<std::optional<auth::Principal>(const std::string& user, const std::string& password, std::string& error)> authenticate;
    // CONFIG SET maxmemory / maxmemory-policy: applies a node setting; false with error.
    std::function<bool(const std::string& key, const std::string& value, std::string& error)> config_set;
    std::function<std::string()> info_server;  // "key:value\r\n" lines of INFO server
    std::function<std::string()> info_clients;
    // Pub/Sub: queues an encoded message for this client. Called from publishers' threads,
    // possibly while they hold their own session's locks: it must only queue and post.
    // Unset: SUBSCRIBE is refused on this connection.
    std::function<void(std::string&&)> push;
    std::uint64_t client_id = 0;
    std::string peer;
  };

  // auth_required: commands other than AUTH / HELLO / QUIT need credentials first.
  // anonymous: the principal used until AUTH (all permissions on an open node).
  RespSession(Cache& cache, Hooks hooks, bool auth_required, auth::Principal anonymous);
  ~RespSession();  // ends its subscriptions
  RespSession(const RespSession&) = delete;
  RespSession& operator=(const RespSession&) = delete;
  // The connection has moved to another transport object. Not while subscribed.
  void set_hooks(Hooks h);

  // Executes one command and appends its reply to `out`. Returns false when the
  // connection must close after the reply (QUIT).
  bool execute(std::span<const std::string_view> argv, std::string& out);

  // Blocking commands (BLPOP, ...): when nothing could be served, execute() writes no
  // reply and blocked() is true. The transport then waits (Cache::add_waiter on
  // blocked_keys(), until block_deadline_ms(); 0 = forever) and calls execute() again
  // with the same command, or block_timeout() to answer that the wait timed out.
  bool blocked() const { return blocked_; }
  const std::vector<std::string>& blocked_keys() const { return blocked_keys_; }
  std::int64_t block_deadline_ms() const { return block_deadline_; }
  void block_timeout(std::string& out);
  bool in_transaction() const { return in_multi_; }
  // Channels + patterns subscribed (shard: shard channels).
  std::size_t subscriptions(bool shard = false) const;

  bool authenticated() const { return authed_; }
  int protocol() const { return proto_; }
  const auth::Principal& principal() const { return principal_; }
  const std::string& name() const { return name_; }
  std::uint64_t commands() const { return commands_; }

  struct Command;  // command table entry (src/cache/resp.cpp)

 private:
  friend struct RespImpl;
  Cache& c_;
  Hooks h_;
  bool auth_required_, authed_;
  bool via_auth_ = false;  // signed in with AUTH / HELLO: that principal's permissions apply
  auth::Principal principal_;
  // The principal's cache permissions, computed when it is set (AUTH / HELLO) so each
  // command checks bits instead of scanning capability strings.
  enum : std::uint8_t { kCapRead = 1, kCapWrite = 2, kCapAdmin = 4, kAdmin = 8 };
  std::uint8_t caps_ = 0;
  void cache_caps();
  int proto_ = 2;
  std::string name_;
  std::uint64_t commands_ = 0;
  std::int64_t created_ms_ = 0;
  // MULTI / EXEC / WATCH
  bool in_multi_ = false, multi_error_ = false, in_exec_ = false;
  std::vector<std::vector<std::string>> queued_;
  std::vector<std::pair<std::string, std::uint64_t>> watched_;
  // blocking commands
  bool blocked_ = false, block_retry_ = false;
  std::vector<std::string> blocked_keys_;
  std::int64_t block_deadline_ = 0;
  // Pub/Sub (created at the first SUBSCRIBE)
  struct SubSink;
  std::unique_ptr<SubSink> sink_;
  void unsubscribe_all();
  bool dispatch(std::span<const std::string_view> argv, std::string& out, bool& queued);
};

// Reply encoders (RESP2 / RESP3).
namespace reply {
void simple(std::string& o, std::string_view s);
void error(std::string& o, std::string_view s);  // s starts with the error code, e.g. "ERR ..."
void integer(std::string& o, std::int64_t v);
void bulk(std::string& o, std::string_view s);
void null(std::string& o, int proto);
void array(std::string& o, std::size_t n);
void push(std::string& o, std::size_t n, int proto);  // RESP3 push (">"), RESP2: array
void map(std::string& o, std::size_t n, int proto);  // RESP2: flat array of 2n
void dbl(std::string& o, double v, int proto);
}  // namespace reply

}  // namespace rstratix::cache
