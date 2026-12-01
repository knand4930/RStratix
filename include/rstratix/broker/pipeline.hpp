#pragma once
#include <boost/json.hpp>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "rstratix/broker/errors.hpp"
#include "rstratix/broker/strategies.hpp"
#include "rstratix/common/message.hpp"

namespace rstratix {

// A stateless (or plugin-stateful) per-message operator: filter, map, flat-map.
// Returning an empty vector drops the message.
struct StreamProcessor {
  virtual ~StreamProcessor() = default;
  virtual std::vector<Message> process(Message m) = 0;
};
using Processors = StrategyRegistry<StreamProcessor>;
// Built-ins: identity, filter (subject filter + header equality), set_headers,
// subject_map (NATS subject mapping), drop_headers.
void register_builtin_processors();

// Continuous processing job: reads a source stream from a checkpoint, applies a chain
// of processors and publishes results (to a subject — and therefore to any matching
// subscribers/streams/queues — or straight into a target stream). Used for stream
// processing, JetStream-style mirrors/sources and local stream replication.
struct PipelineConfig {
  std::string name;
  std::string source_stream;
  std::string start = "earliest";  // earliest | latest
  struct Step {
    std::string processor;
    boost::json::object params;
  };
  std::vector<Step> steps;
  std::string output_stream;       // direct append target, or else
  std::string output_subject;      // publish subject ("" = the message's own, possibly mapped, subject)
  std::size_t batch_size = 1000;
  bool exactly_once = true;        // derive deterministic msg ids for downstream dedup

  boost::json::object to_json() const;
  static Result<PipelineConfig> from_json(const boost::json::object& o);
};

}  // namespace rstratix
