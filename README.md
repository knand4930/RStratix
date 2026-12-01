# RStratix

A messaging, task-distribution and event-streaming broker in C++23. RStratix puts the
main messaging models of NATS JetStream, Kafka/Redpanda, Pulsar and RabbitMQ on a
single routing core and storage engine:

| Model | What you get |
|---|---|
| **Core subjects** (NATS) | pub/sub, `*` / `>` / `#` wildcards, queue groups, request/reply with *no responders* |
| **Streams** (Kafka, Redpanda, Pulsar, JetStream) | partitioned durable logs, key ordering, consumer groups, replay by offset or time, compaction, dedup, interest retention |
| **Queues** (RabbitMQ, task queues) | individual ack/nack/term/in-progress, redelivery with backoff, DLQ, priorities, delays, TTL, max-length, competing consumers with prefetch |
| **Exchanges** (RabbitMQ) | direct, topic, fanout, headers, consistent-hash, alternate exchanges, exchange-to-exchange bindings |
| **Pipelines** | continuous stream processing (filter / map / route / mirror), effectively-once output |

One publish can reach subscribers, streams and queues at once. A stream or queue
declares which subjects it captures, so the same event can be fanned out live,
persisted for replay and queued for workers.

> **Status: v0.2.** Single-copy data plane: no replication yet. Full control plane:
> tokens, users and RBAC; per-service authentication; multi-node membership and
> management; logging; metrics; alerting; diagnostics. Native packages with systemd
> integration. Replication, transactions, schema registry and compression are still on
> the roadmap. [docs/FEATURES.md](docs/FEATURES.md) gives the per-feature status and
> [docs/AUDIT.md](docs/AUDIT.md) lists what changed.

## Quick start (native package + systemd)

```bash
sudo apt install ./rstratix_0.2.0_amd64.deb        # core only: broker + tasks + storage + CLI
sudo rstratix start                                 # systemctl start rstratix + health check
sudo rstratix generate --token --data-dir /var/lib/rstratix
sudo rstratix enable                                # start at boot
rstratix status
sudo apt install ./rstratix-dashboard_0.2.0_all.deb && sudo rstratix restart   # optional extras
```

A minimal node idles at about 14 MiB RSS with 8 threads. See [docs/INSTALL.md](docs/INSTALL.md)
for profiles, components, upgrades and measured sizing.

## Build from source

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
./build/rstratix_tests                      # 89 tests
./build/rstratixd --profile=full --data_dir=./data
./build/rsxctl stream create orders --subjects 'orders.>' --partitions 6
./build/rsxctl pub orders.eu.created '{"id":42}' --key customer-7
```

## Components

| Binary / library | Purpose |
|---|---|
| `rstratixd` | broker daemon |
| `rstratix` | administration CLI: install, lifecycle, tokens, users, auth policies, cluster, services, logs, metrics, alerts, diagnostics |
| `rsxctl` | messaging CLI: publish, subscribe, streams, queues, exchanges, groups, pipelines |
| `rstratix-bench` | throughput and latency benchmark |
| `rstratix_client` | C++ client SDK (`include/rstratix/client/client.hpp`) |
| `librstratix_example_plugin.so` | example plugin (custom processor + partitioner) |

## Documentation

| Document | Contents |
|---|---|
| [docs/INSTALL.md](docs/INSTALL.md) | packages, systemd, profiles, components, upgrades, uninstall, measured sizing |
| [docs/ADMIN.md](docs/ADMIN.md) | tokens, users, RBAC, per-service auth, listeners, CLI reference, logs, alerts, diagnostics |
| [docs/AUDIT.md](docs/AUDIT.md) | defects found and fixed, what v0.2 added, what is still missing |
| [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) | system design, threading, storage, networking, clustering and replication design |
| [docs/FEATURES.md](docs/FEATURES.md) | feature comparison with the five reference platforms, feature-to-module map, status |
| [docs/PROTOCOL.md](docs/PROTOCOL.md) | binary wire protocol specification |
| [docs/API.md](docs/API.md) | HTTP REST API, WebSocket gateway, admin operations |
| [docs/OPERATIONS.md](docs/OPERATIONS.md) | configuration, security, deployment (Docker/Kubernetes), monitoring, backup, tuning |
| [docs/PLUGINS.md](docs/PLUGINS.md) | extending RStratix: strategies, storage backends, auth providers, processors |
| [docs/TESTING.md](docs/TESTING.md) | test suites, fault injection, benchmarks and how to compare with other brokers |
| [docs/ROADMAP.md](docs/ROADMAP.md) | implementation phases |

## Design principles

- **Configurable, not restrictive.** Every limit is a setting, and `0` means unlimited.
  The only finite defaults are safeguards (the slow-consumer buffer, and a 64 KB cap on
  frames sent before authentication), and those are documented and configurable too.
- **Pluggable.** Partitioners, consumer-group assignors, retry/backoff, queue dispatch,
  stream processors, storage backends and auth providers are named strategies. You can
  replace them in-process or through `dlopen` plugins.
- **No lock-in.** No external services are required; Prometheus and Grafana are optional.
