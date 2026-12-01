#pragma once
// `aggregate`: stateful pipeline operator computing windowed numeric statistics over a
// JSON field of the messages flowing through a pipeline (see aggregate.cpp for params).
#include <boost/json.hpp>
#include <memory>
#include <string>

#include "rstratix/broker/pipeline.hpp"

namespace rstratix::compute {

// Registers the compute processors ("aggregate") into rstratix::Processors. Idempotent
// and thread safe.
void register_processors();

// Builds an aggregate processor from its params; nullptr (and *error, when given) if the
// params are invalid.
std::unique_ptr<StreamProcessor> make_aggregate(const boost::json::object& params, std::string* error = nullptr);

}  // namespace rstratix::compute
