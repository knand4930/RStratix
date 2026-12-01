#pragma once
// RStratix plugin ABI.
//
// A plugin is a shared object placed in `plugin_dir`. At startup (before any stream or
// queue is opened) the broker dlopen()s every *.so in that directory and calls:
//
//     extern "C" int rstratix_plugin_init(rstratix::PluginHost* host);
//
// returning 0 on success. Inside, register implementations with the registries:
//
//   rstratix::Partitioners::instance().add("my_partitioner", factory);
//   rstratix::Assignors / Backoffs / Dispatchers / Processors::instance().add(...)
//   rstratix::storage::StorageBackends::instance().add("tiered", factory);
//   rstratix::auth::AuthProviders::instance().add("ldap", factory);
//
// and select them by name in stream/queue/group/pipeline configuration or with
// `auth_provider = <name>`. Plugins must be built against the same RStratix headers and
// compiler ABI as the server (`host->api_version` lets a plugin refuse a mismatch).
#include "rstratix/auth/auth.hpp"
#include "rstratix/broker/pipeline.hpp"
#include "rstratix/broker/strategies.hpp"
#include "rstratix/storage/partition_store.hpp"

#define RSTRATIX_PLUGIN_API_VERSION 1

namespace rstratix {

struct PluginHost {
  int api_version = RSTRATIX_PLUGIN_API_VERSION;
  const char* node_id = "";
  const char* data_dir = "";
};

}  // namespace rstratix

extern "C" {
typedef int (*rstratix_plugin_init_fn)(rstratix::PluginHost*);
}
