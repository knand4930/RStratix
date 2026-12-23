#pragma once
// Stateful stream processing: windows, joins, or anything that keeps state per key. It
// runs in rstratix-connect, one worker per partition of the inputs, and every input message
// has its effect on state and output exactly once.
//
// How: everything a step does (how far each input was read, the changes of the state and the
// messages to send) is one message in a "state stream", numbered without gaps. The broker
// refuses a number it has (producer_sequences), so of two programs that run the same worker
// only one can take a step; the other notices and starts again from the stream. Only after a
// step is stored are its messages sent to the output, with sequence numbers of their own, and
// after a crash the messages of the last step are sent again and the broker drops the repeats.
#include <boost/json.hpp>
#include <deque>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "rstratix/broker/errors.hpp"
#include "rstratix/broker/strategies.hpp"
#include "rstratix/client/cluster_client.hpp"
#include "rstratix/common/message.hpp"

namespace rstratix::connect {

// What a processor sees and does in one step. The state is ordered by key; its keys and
// values are any bytes.
class Context {
 public:
  using State = std::map<std::string, std::string, std::less<>>;
  const State& state() const { return state_; }
  const std::string* get(std::string_view key) const {
    auto it = state_.find(key);
    return it == state_.end() ? nullptr : &it->second;
  }
  void put(std::string key, std::string value);
  void erase(std::string_view key);
  // To the output stream. Messages with the same key keep their order.
  void emit(Message m);
  // No message older than this is expected any more: the newest event time seen, less
  // grace_ms; with several inputs that of the one that is furthest behind. It never goes back.
  std::int64_t watermark() const { return watermark_; }
  void late() { ++late_; }        // counts a message that came after the watermark had passed it
  void skipped() { ++skipped_; }  // counts a message that cannot be used

 private:
  friend class Worker;
  State state_;
  std::size_t state_bytes_ = 0;
  std::int64_t watermark_ = std::numeric_limits<std::int64_t>::min();
  std::map<std::string, std::optional<std::string>, std::less<>> changes_;
  std::vector<Message> out_;
  std::size_t step_bytes_ = 0;
  std::uint64_t late_ = 0, skipped_ = 0;
};

struct Processor {
  virtual ~Processor() = default;
  virtual std::size_t inputs() const { return 1; }
  // `m.timestamp_ms` is the event time.
  virtual void on_message(const Message& m, std::size_t input, Context& c) = 0;
  // After every message: does one small piece of the work that the watermark made due.
  // true = there may be more.
  virtual bool on_time(Context&) { return false; }
};

using ProcessorKinds = StrategyRegistry<Processor>;  // built in: window, join, lookup
void register_builtin_stateful_processors();

struct ProcessorConfig {
  std::string name;
  std::string kind;
  boost::json::object settings;
  std::vector<std::string> inputs;  // streams with the same number of partitions
  std::string output;
  std::string state_stream;         // created when it does not exist
  std::string time_field;           // of the JSON payload, in ms; "" = the time the message was published
  std::int64_t grace_ms = 0;
  std::size_t batch = 500;          // messages per step, at most
  std::size_t max_state_bytes = 256 << 20;  // per partition; more is an error
};

// One partition of one processor. Not thread-safe.
class Worker {
 public:
  Worker(const ProcessorConfig& cfg, client::ClusterClient& c, std::uint32_t partition);
  Result<void> load();   // the state as the state stream has it; needed again after any error
  Result<bool> step();   // false = nothing new
  std::uint64_t late() const { return ctx_.late_; }
  std::uint64_t skipped() const { return ctx_.skipped_; }
  std::uint64_t consumed() const { return consumed_; }
  std::size_t state_bytes() const { return ctx_.state_bytes_; }

 private:
  struct Input {
    std::uint64_t next = 0;
    std::int64_t newest = std::numeric_limits<std::int64_t>::min();
    std::deque<Message> waiting;
    std::uint64_t fetch_at = 0;
  };
  void apply(std::string_view step_changes);
  void set(std::string_view key, const std::string* value);
  void advance();
  std::int64_t event_time(const Message& m, bool& ok) const;
  Result<void> append(std::string key, std::string body);
  Result<void> send(std::vector<Message> out, std::uint64_t first);
  Result<void> snapshot();
  void write_progress(Writer& w) const;
  void read_progress(Reader& r);

  const ProcessorConfig& cfg_;
  client::ClusterClient& c_;
  std::uint32_t partition_;
  std::string producer_;
  std::unique_ptr<Processor> proc_;
  Context ctx_;
  std::vector<Input> in_;
  std::uint64_t number_ = 0;     // of the last message in the state stream
  std::uint64_t last_step_ = 0;  // number of the last step
  std::uint64_t next_out_ = 1;   // sequence of the next output message
  std::uint64_t snapshots_ = 0, since_snapshot_ = 0;
  std::size_t bytes_since_snapshot_ = 0;
  std::uint64_t consumed_ = 0;
};

// Checks the streams of a processor and creates the state stream. Returns the partitions.
Result<std::uint32_t> prepare(const ProcessorConfig& cfg, client::ClusterClient& c);

}  // namespace rstratix::connect
