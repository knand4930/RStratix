# Roadmap

Each phase ends with its features tested (unit, integration and fault injection) and
documented. Phase 1 is in this repository. Later phases are ordered by dependency:
replication needs the cluster layer, and transactions need replication.

## Phase 1: single-node engine (v0.1, done)
- Segmented CRC-checked WAL, crash recovery, retention (bytes / age / count / interest),
  key compaction, mmap reads, integrity verification.
- Streams: partitions, partitioners, dedup, batch append, replay by offset or time,
  memory storage.
- Queues: ack / nack / term / progress, ack-wait redelivery, backoff, DLQ / DLX,
  priorities, delays, TTL, max-length policies, durable / transient / lazy, dedup.
- Core subjects: wildcards, queue groups, request/reply.
- Exchanges: direct, topic, fanout, headers, consistent-hash, alternate exchanges,
  exchange-to-exchange bindings.
- Consumer groups with cooperative rebalancing; pipelines.
- Binary protocol, HTTP REST, WebSocket, TLS / mTLS, RBAC, audit, rate limiting,
  backpressure.
- Prometheus metrics, dashboard, CLI, C++ SDK, plugins, Docker / Compose / Kubernetes.

## Phase 2: data plane hardening (next)
- Per-batch compression (zstd, lz4, snappy) negotiated in `CONNECT`, stored compressed.
- Raw-batch fetch with `sendfile` / `splice` from sealed segments (true zero-copy).
- `io_uring` file I/O backend; `O_DIRECT` option for segments.
- Per-tenant quotas (connections, bytes/s, storage) and accounting.
- OpenTelemetry tracing: spans for publish, route, persist and deliver, with W3C
  context propagation.
- Schema registry: versioned subjects, JSON Schema / Avro / Protobuf, compatibility
  modes (backward, forward, full, transitive), enforcement at publish.
- Fuzzing of the protocol and record decoders (libFuzzer); 24-hour soak tests.

## Phase 3: clustering
- Raft metadata group (replaces `MetaStore` as the source of truth); node membership,
  health and gossip.
- Partition placement controller with rack / zone awareness; leader routing with
  `NOT_LEADER` redirects in the SDK.
- Cluster-aware admin API, CLI and dashboard; rolling upgrades.

## Phase 4: replication and HA
- Multi-Raft per partition and per queue (quorum queues and mirroring); acks levels
  `leader` and `quorum`.
- Leader election with pre-vote and leases; automatic failover; replica catch-up and
  learners; rebalancing by leadership transfer.
- Jepsen-style fault tests: partitions, clock skew, disk-full, slow disk.

## Phase 5: transactions and exactly-once
- Transaction coordinator; transactional producers with epochs; commit / abort
  markers; `read_committed` consumers.
- Atomic consume-transform-produce (offset commit inside the transaction).

## Phase 6: interoperability and ecosystem
- Protocol gateways onto the same core: Kafka wire protocol, AMQP 0-9-1 and 1.0, NATS
  client protocol, MQTT 3.1.1 / 5, STOMP.
- Cross-cluster mirrors and sources, active-active geo-replication.
- Tiered storage backend (S3-compatible) as a `PartitionStore` plugin.
- Stateful stream processing: windows, joins, aggregations with changelog streams;
  WASM processors.
- KV and object-store APIs on compacted streams.
- SDKs: Go, Java, Python, Rust, TypeScript; connectors framework.
