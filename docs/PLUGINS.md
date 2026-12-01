# Extending RStratix

Every execution policy is a named strategy in a registry. Built-ins register at startup;
your own can be registered in-process (when embedding the broker library) or from a
plugin shared object loaded from `plugin_dir`.

| Registry | Interface | Selected by | Built-ins |
|---|---|---|---|
| `Partitioners` | `Partitioner::select(msg, n)` | stream `partitioner` | `hash` (Kafka murmur2), `round_robin`, `random`, `header` |
| `Assignors` | `Assignor::assign(members, partitions)` | group join `assignor` | `range`, `round_robin`, `sticky`, `failover` |
| `Backoffs` | `BackoffPolicy::delay_ms(attempt)` | queue `backoff` | `fixed`, `linear`, `exponential`, `schedule` |
| `Dispatchers` | `DispatchPolicy::pick(msg, consumers)` | queue `dispatch` | `round_robin`, `least_loaded`, `key_shared`, `single_active` |
| `Processors` | `StreamProcessor::process(msg) → msgs` | pipeline `steps[].processor` | `identity`, `filter`, `subject_map`, `set_headers`, `drop_headers`, `aggregate` |
| `storage::StorageBackends` | `PartitionStore` | stream `storage` | `file`, `memory` |
| `auth::AuthProviders` | `AuthProvider::authenticate(creds)` | `auth_provider` | `none`, `file` |

Factories receive the JSON `*_params` object from the resource configuration, so a
strategy can be configured per stream, queue or pipeline.

## Writing a plugin

```cpp
#include "rstratix/plugin.hpp"

struct Uppercase : rstratix::StreamProcessor {
  std::vector<rstratix::Message> process(rstratix::Message m) override { /* ... */ return {std::move(m)}; }
};

extern "C" int rstratix_plugin_init(rstratix::PluginHost* host) {
  if (host->api_version != RSTRATIX_PLUGIN_API_VERSION) return 1;
  rstratix::Processors::instance().add("uppercase",
      [](const boost::json::object& params) { return std::make_unique<Uppercase>(); });
  return 0;
}
```

Build it as a `MODULE` library against the same headers and compiler as the server. See
`examples/plugins/uppercase_processor.cpp` and its CMake target
`rstratix_example_plugin`. Then:

```bash
rstratixd --plugin_dir=/opt/rstratix/plugins
rsxctl strategies          # the new names are listed
rsxctl pipeline create --json '{"name":"up","source_stream":"in","steps":[{"processor":"uppercase"}],"output_stream":"out"}'
```

Plugins load before any stream or queue is opened. If a plugin fails to initialise, the
server refuses to start, so a misconfigured node fails loudly rather than silently.

## Contracts

- **Thread safety.** Strategy objects are created per resource. `Partitioner`,
  `DispatchPolicy` and `BackoffPolicy` calls are serialised by their owning resource.
  `AuthProvider::authenticate` is called concurrently from I/O threads and must be
  thread-safe.
- **No blocking.** Partitioners, dispatchers and processors run on hot paths, so do not
  block in them. Auth providers that call remote services should cache results.
- **Storage backends** must implement the `PartitionStore` semantics: dense,
  monotonically increasing offsets assigned on append; `read` returns messages with
  `offset >= from`; `truncate_prefix` only moves the start forward.
