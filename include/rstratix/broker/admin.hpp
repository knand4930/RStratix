#pragma once
#include <boost/json.hpp>

#include "rstratix/auth/auth.hpp"
#include "rstratix/broker/broker.hpp"

namespace rstratix {

struct AdminContext {
  std::string trace_id, request_id, peer_ip, channel;
};

// Single implementation of every management operation, shared by the HTTP API, the
// binary protocol's ADMIN op and therefore the CLI. Request: {"op": "...", ...}.
// Performs authorization and audit logging. See docs/API.md for the op catalogue.
Result<boost::json::value> admin_call(Broker& broker, const auth::Principal& who, const boost::json::object& req);

}  // namespace rstratix
