#pragma once
// Connectors move data between RStratix streams and other systems. They run in a program
// of their own (rstratix-connect), so that a slow or broken outside system never takes
// anything from a broker.
//
// A source reads records from somewhere, each with a position: a number that only grows and
// says where to go on after the record. The position becomes the producer sequence of the
// message ("connect-<name>:<position>"), in a stream with producer_sequences. So the stream
// itself knows how far the source got, nothing is stored elsewhere, and a record is stored exactly once however often the program is killed.
//
// A sink gets the messages of a stream through a consumer group and says what became of each.
// Delivery is at least once: after a crash the last messages are delivered again, with the
// same id, so that the receiver can recognise them.
//
// A processor turns streams into another stream and keeps state: see processor.hpp.
//
// Further kinds: implement Source or Sink and register a factory with Sources or Sinks.
#include <atomic>
#include <boost/json.hpp>
#include <chrono>
#include <memory>
#include <mutex>
#include <stop_token>
#include <string>
#include <thread>
#include <vector>

#include "rstratix/broker/errors.hpp"
#include "rstratix/broker/strategies.hpp"
#include "rstratix/client/cluster_client.hpp"
#include "rstratix/common/message.hpp"
#include "rstratix/connect/processor.hpp"

namespace rstratix::connect {

struct Record {
  Message message;
  std::uint64_t position = 0;  // > 0 and larger than that of the record before
};

struct Source {
  virtual ~Source() = default;
  // Goes on behind `position` (0 = from the beginning). Called again after an error.
  virtual Result<void> open(std::uint64_t position) = 0;
  // The next records, at most `max`; none when there is nothing new.
  virtual Result<std::vector<Record>> read(std::size_t max) = 0;
};

struct Delivered {
  enum class What { done, retry, refused } what = What::done;  // refused: trying again cannot help
  std::string why;
};
struct Sink {
  virtual ~Sink() = default;
  // `id` is the same whenever the same message is delivered.
  virtual Delivered deliver(const Message& m, const std::string& id) = 0;
};

using Sources = StrategyRegistry<Source>;  // built in: file
using Sinks = StrategyRegistry<Sink>;      // built in: http
void register_builtin_connectors();

struct ConnectorConfig {
  std::string name;
  std::string type;    // "source:<kind>", "sink:<kind>" or "process:<kind>"
  std::string stream;  // processors: the output
  boost::json::object settings;  // of the kind
  // sources
  std::string key;  // on a stream with several partitions: chooses the one that gets everything; default: the name
  std::size_t batch = 500;
  // processors; name, kind, settings, output and batch are set from the fields above
  ProcessorConfig process;
  // sinks
  std::string group;                // default: connect-<name>
  std::uint32_t tasks = 1;          // members of the group; processors: threads that share the partitions
  std::string dead_letter_stream;   // where refused messages go; without one the sink stops at them
  std::chrono::milliseconds retry_min{100}, retry_max{30'000};

  static Result<ConnectorConfig> from_json(const boost::json::object& o);
  bool source() const { return type.starts_with("source:"); }
  bool processor() const { return type.starts_with("process:"); }
  std::string kind() const { return type.substr(type.find(':') + 1); }
};

// Runs connectors against one node or a cluster. A connector that fails is started again,
// with growing pauses; the others are not affected.
class Runner {
 public:
  Runner(client::ClusterOptions brokers, std::vector<ConnectorConfig> connectors);  // throws on an unknown kind
  ~Runner();
  static void check(const std::vector<ConnectorConfig>& connectors);  // throws what the constructor would
  void stop();
  // [{name, type, state: running | failing, records, error, and
  //   sources, sinks: retries, refused, position; processors: late, skipped, state_bytes}]
  boost::json::array status() const;

 private:
  struct Task {
    ConnectorConfig cfg;
    std::atomic<std::uint64_t> records{0}, retries{0}, refused{0}, position{0}, late{0}, skipped{0}, state_bytes{0};
    mutable std::mutex mu;
    std::string error;  // "" = running
    std::vector<std::jthread> threads;
  };
  void supervise(Task& t, std::uint32_t number, std::stop_token st);
  Result<void> run_source(Task& t, client::ClusterClient& c, std::stop_token st);
  Result<void> run_sink(Task& t, client::ClusterClient& c, std::stop_token st);
  Result<void> run_processor(Task& t, std::uint32_t number, client::ClusterClient& c, std::stop_token st);
  static bool pause(std::chrono::milliseconds d, std::stop_token st);

  client::ClusterOptions brokers_;
  std::vector<std::unique_ptr<Task>> tasks_;
};

}  // namespace rstratix::connect
