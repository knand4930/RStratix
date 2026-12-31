# Feature audit and implementation roadmap

Audience: RStratix engineers planning the next milestones. Every status below comes from
reading the code on `main` (2026-12-02, updated after the lease and cancellation work, and
checked again on 2026-12-30 for version 0.18.0), not from the documentation. File paths are
relative to `src/` or `include/rstratix/`.

[PRODUCTION-READINESS.md](PRODUCTION-READINESS.md) has the overall assessment, the gaps ordered by
risk with acceptance criteria, and the current order of work.

Status: **Exists** (implemented and tested), **Partial** (part of the feature is
implemented; the gap is named), **Missing** (nothing in the code).

## Messaging and queue engine

| Feature | Status | Evidence / gap |
|---|---|---|
| Exchange routing: direct, topic, fanout, headers | **Exists** | `broker/exchange.cpp`: `ExchangeType { direct, topic, fanout, headers, consistent_hash }`, alternate exchanges, exchange-to-exchange bindings; since 0.18 to replicated queues and streams, all of them or none (tests `replicated exchange/*`) |
| Dynamic consumer groups | **Exists** | `broker/consumer_group.cpp`: join, heartbeat, leave, expiry, committed offsets |
| Automatic partition assignment and reassignment | **Exists** | assignors in `broker/strategies.cpp`; cooperative rebalance with ownership fencing (test `groups/cooperative rebalance…`) |
| Consumer pause/resume | **Exists** | `Q_PAUSE` (56), client `pause_consumer` / `drain_consumer`; `consumer_timeout_ms` releases stuck consumers |
| Worker leases / visibility timeout | **Exists** | `ack_wait_ms` deadline per delivery, `Q_PROGRESS` renews it up to `max_lease_ms`, expiry redelivers with backoff; only the lease owner can settle or renew |
| Job cancellation | **Exists** | `Q_CANCEL_JOB` (55): pending and in-flight jobs, durable, replicated |
| Poison-job quarantine | **Partial** | `max_deliveries` dead-letters with `x-death-*` headers; retry counts survive restarts and failover; a job leaves its queue only after the dead-letter target has stored it. **Gap:** a quarantine view (why, when, how many attempts) and an API to inspect and replay |
| Per-domain rate limiting | **Partial** | token bucket per connection for publishing (`publish_rate`). **Gap:** delivery rate limits per key or domain inside a queue |
| Recurring job scheduling (cron) | **Missing** | only one-off delays (`deliver_at_ms`). No cron, calendar, timezone or misfire handling |
| Workflow DAG / task dependencies | **Missing** | — |

## Distributed architecture

| Feature | Status | Evidence / gap |
|---|---|---|
| Replicated queues | **Exists** | `node/replication.cpp`: Raft group per queue, metadata group, failover tested with real processes and on three separate machines ([benchmarks/multi-node-aws.md](benchmarks/multi-node-aws.md)); since 0.18 also over HTTP and WebSocket, and changed or emptied while in use |
| Exchanges, tenants and schemas shared by the cluster | **Exists** (0.18) | kept in the metadata group ([REPLICATION.md](REPLICATION.md#shared-exchanges)); tests `shared definitions/*`, `replicated exchange/*`. **Gap:** pipelines stay per node |
| Replicated stream storage | **Exists** (0.17) | one Raft group per stream (`node/replication.cpp`), test `replicated stream/*`; since 0.17 up to 64 per stream (`leaders`), test `partition leaders/*` |
| Dynamic cluster membership | **Exists** (0.17) | `rsxctl replicas add / remove` ([REPLICATION.md](REPLICATION.md#add-remove-and-replace-replicas)): new replicas copy first and vote later, one group at a time, through leader failures; tests `membership/*`, `rstratix-repltest --scenario membership`, and on separate machines with leader faults ([20 of 20 rounds](benchmarks/multi-node-aws.md#replacing-every-replica-with-4-gib-of-data)). For 0.19, not released: a spare node replaces a dead replica without a command (`replication_spare`). **Gap:** every replica holds every queue and stream |
| Automatic client reconnection and leader discovery | **Exists** (0.17, C++) | `client/cluster_client.cpp`: endpoint list, follows `not_leader`, bounded backoff with jitter, restores subscriptions, consumers and groups. **Gap:** other languages |
| Automatic failover | **Partial** | broker side: yes (about 0.8 s on one host; 1.1–1.7 s across machines after a leader kill, 2.5 s write pause after power loss of the leader's machine). The client detects a dead server within `dead_peer_timeout` (2 s); `ClusterClient` then reconnects |
| Chunked snapshot transfer and resync | **Exists** | manifest snapshots plus chunked pull (`Queue::export_range` / `import_range`); safe rejoin after disk loss in the Raft core |
| Geo-replication / broker federation | **Exists** | `node/federation.cpp`: links pull a remote stream or queue into a local one (TLS, tokens, reconnect with backoff and jitter, exact resume for stream mirrors, loop prevention, backpressure, metrics), since 0.18 also into replicated queues; see [FEDERATION.md](FEDERATION.md). Since 0.19 also a standby cluster (mirror mode). **Gap:** push mode |

## Storage

| Feature | Status | Evidence / gap |
|---|---|---|
| Storage engine abstraction | **Exists** | `storage/partition_store.hpp`: `StorageBackends` registry (`file`, `memory`, plugins via `plugin.hpp`) |
| Parallel queues (sharding) | **Exists** | `shards` on a queue: independent locks and stores, routing by message id or key, shard-aware tags ([PROTOCOL.md](PROTOCOL.md#sharded-queues)). **Gap:** sharded and replicated together |
| Efficient large backlogs | **Exists** | lazy queues with a memory window: 100M jobs in 143 MiB of heap (`docs/benchmarks/scale.md`) |
| Tiered storage (NVMe + object storage) | **Partial** (0.17) | full segments move to a second volume, verified before the local file is deleted or to an S3-compatible store ([OPERATIONS.md](OPERATIONS.md#tiered-storage)). **Gap:** segments are never shared between replicas; no instance roles |
| Built-in key-value store | **Missing** | compacted streams give last-value-per-key, but there is no KV API |
| Built-in object storage | **Missing** | — |

## Transactions and data integrity

| Feature | Status | Evidence / gap |
|---|---|---|
| Atomic multi-destination publish | **Exists** | `Broker::publish_txn`, op `PUB_TXN` (16) |
| Transaction recovery after a crash | **Exists** | transaction log replay, test `broker/transactions: recovery…` |
| Atomic transaction visibility | **Missing** | consumers can see part of a transaction before the rest is written |
| Kafka transactions on replicated streams | **Exists** (0.17) | `kafka/cluster_transactions.cpp`: replicated coordinator, epochs, offsets, applied by the next coordinator after a failure ([KAFKA.md](KAFKA.md#transactions-in-a-cluster)) |
| `publish_txn` on replicated streams and queues | **Exists** (0.17) | `node/transactions.cpp`: one record in a replicated log is the commit, applied by its leader or the next one; tests `cluster transactions/*`, `rstratix-repltest --scenario txn` |
| Idempotent publishing / duplicate detection | **Exists** | `broker/dedup.cpp`: message-id window, survives restarts, replicated; producer sequences without a time limit (0.17) |
| Replication ack semantics | **Exists** | majority commit before the reply; quorum loss refuses writes (tested) |

## Developer ecosystem

| Feature | Status | Evidence / gap |
|---|---|---|
| Binary protocol | **Exists** | length-prefixed binary frames with varints (`net/codec.cpp`); batch ops. **Gap:** no compression |
| Schema registry, versions, compatibility | **Partial** | JSON Schema: registry with versions, ids, compatibility policies (backward, forward, full, transitive, none), deletion, retention, broker-side and client-side validation ([SCHEMAS.md](SCHEMAS.md)); shared by the cluster since 0.18. **Gap:** Protocol Buffers, Avro |
| Client SDKs in other languages | **Missing** | C++ client only; the plan is a C ABI library for FFI bindings ([ECOSYSTEM.md](ECOSYSTEM.md)) |
| Kafka wire compatibility | **Exists** (0.17) | `kafka/`: produce, fetch, groups, administration, idempotence, transactions (one node and cluster), PLAIN and SCRAM; tested with Kafka 4.4's tools and Java client ([KAFKA.md](KAFKA.md)). also with Kafka Streams, librdkafka, kafka-python, franz-go, sarama, kafka-go and KafkaJS |
| Multi-tenant namespaces and quotas | **Exists** | registered tenants confine principals to `<tenant>.` in every authorization check; soft and hard quotas (connections, consumers, queues, streams, storage, message size, in-flight soft) and a per-tenant publish rate ([TENANTS.md](TENANTS.md)). Since 0.17 also memory and delivery rate, on every protocol; since 0.18 the tenants can be shared by the cluster. **Gap:** limits hold per node, not per cluster |
| Adaptive overload control | **Partial** | CPU, memory, disk space, descriptors, and since 0.17 disk latency and replica lag; the delay grows under critical pressure and is released gradually ([SCALING.md](SCALING.md)). Adaptive prefetch (`prefetch_target_ms`) and dynamic batching in the C++ client (`target_ms`) since 0.17. **Gap:** other client languages |

## Gap check by area (2026-12-31, version 0.19.0)

Each area of the platform checked against the code. "Planned" names the milestone below.

| Area | Status | Exists | Gap (planned) |
|---|---|---|---|
| Stream replication | **Partial** | since 0.17: one Raft group per stream, replicated offsets, group offsets and producer state, failover, resync from an empty disk, several leaders per stream and `publish_txn` | no subject capture on replicated streams |
| Failover and recovery | **Partial** | broker failover 0.8-1.7 s, tested on three AWS machines with partitions and power loss; a spare node takes over for a dead one since 0.19, off by default | the spare must be started and waiting; tested with up to 161 MB per node |
| Partition assignment and rebalancing | **Partial** | consumer-group assignment with cooperative rebalance; leaderships shared between the nodes since 0.18 (`rsxctl replicas rebalance`, `replication_balance_leaders`); since 0.19 fewer copies than nodes, spread over zones, moved by command | copies do not move by themselves to even out load |
| Multi-region and disaster recovery | **Partial** | federation pull links with exact stream resume; since 0.19 a standby cluster with equal offsets and group positions, promoted by command | no push mode; no automatic promotion; queues are not mirrored |
| Concurrent stream appends | **Exists** | per-partition append locks; since 0.15.0 messages with a `msg_id` no longer take a stream-wide lock (ids claimed in a 16-way sharded dedup window) | append pipeline still one `write` per batch per partition; no `io_uring` |
| Large payloads | **Partial** | in-place reads, copy-free writes, payloads shared across subscribers (0.7) | no chunked transfer for messages over `max_msg_size`; no `sendfile` from sealed segments; no compression between client and server (M15) |
| Storage and durability | **Partial** | CRC-checked segments, torn-tail and corrupt-record recovery, retention, compaction, disk-pressure refusal; since 0.19 backup of a running node, large replicated messages written once, LZ4 for closed stream segments | `O_DIRECT` and `io_uring` backends missing; segments on object storage are not shared between replicas |
| Distributed cache | **Partial** | Redis protocol RESP2/RESP3, collections, transactions, Pub/Sub, eviction, single- and multi-threaded modes with automatic choice; snapshots for warm restarts (0.19) | per node by design; no replication, failover or cluster key slots (`CLUSTER SLOTS`) |
| Task queues | **Partial** | leases, cancellation, retries with backoff, DLQ, priorities, delays, dedup, sharding | no cron (M4), worker manager (M5), quarantine API (M8) or DAGs (M11); sharded + replicated together not supported |
| Memory and resources | **Partial** | resource manager with memory and disk pressure, per-shard cache allocator, tenant quotas, optional pinning of I/O and cache threads (`cpu_affinity`) | no NUMA-aware allocation |
| Cluster networking | **Partial** | Raft links with keepalive, `TCP_USER_TIMEOUT`, coalesced writes, mutual TLS | no traffic classes or prioritisation between replication and client traffic |
| Security and governance | **Partial** | TLS / mTLS with certificate reload, RBAC, tenants, audit log, token rotation (`rotated_from`), HttpOnly dashboard sessions, encryption of stored messages (AES-256-GCM) and login with OpenID Connect tokens (0.19) | encryption at rest leaves names and settings readable, no external secret store (Vault, KMS) |
| Observability | **Partial** | Prometheus metrics with latency histogram buckets, p99 in the API, consumer-group lag in the dashboard, W3C `traceparent`, OTLP span export for requests and publishes, p99.9 and p99.99 (0.17), alerts, dashboard | no spans for delivery and replication |
| Benchmarking and validation | **Partial** | benchmark suite with published scripts and raw results, crash, scale, replication and chaos tools, AWS three-zone test | 24 h soaks with queues passed on 0.17.0 and 0.18.0 ([report](benchmarks/reliability.md#passed-0180)), none yet with streams or Kafka; 0.18.0 passed the fault tests on four machines ([report](benchmarks/multi-node-aws.md#the-code-for-018-on-four-machines-2026-12-29)); no multi-node benchmarks with 16-32 producers on streams |
| Stream processing and connectors | **Partial** | pipelines, compute kernels (C++ / Fortran), `rstratix-connect` (0.17): file source, HTTP sink, windows, joins and look-ups with exactly-once state ([CONNECTORS.md](CONNECTORS.md)) | other connectors; state larger than memory |
| Hardware acceleration | **Partial** | hand-written SSE4.2 CRC-32C; compute kernels auto-vectorized for baseline x86-64 | AVX2 and AVX-512 variants of the compute kernels were measured and rejected ([ENGINEERING.md](ENGINEERING.md#9-storage-and-processor-features-measured)) |

## Roadmap

Milestones in dependency order. The project builds and the full test suite passes after
each one. Each milestone ships with tests (unit, integration, failure), a benchmark where
performance matters, and documentation.

| # | Milestone | Depends on | Contents |
|---|---|---|---|
| M0 | Validation | — |  24-hour single-node soak and 24-hour three-node soak: **passed** on 0.17.0 on 2026-12-29 and on 0.18.0 on 2026-12-30 ([report](benchmarks/reliability.md#passed-0180)); three nodes with streams, Kafka transactions, tiering and the cache: **passed** on 0.19 on 2026-12-31 ([report](benchmarks/reliability.md#passed-019-mixed-load)) |
| M1 | Client failover — **done in 0.17 (C++)** | — | `ClusterClient`: endpoint list, reconnect with bounded backoff and jitter, follows `not_leader`, restores subscriptions and consumers, no silent duplicates of non-idempotent requests |
| M2 | Dynamic membership — **done in 0.17** | M1 | `replicas.add` / `replicas.remove` through the metadata group; every group moves by itself: copy without a vote, vote, then the old replica leaves |
| M3 | Replicated streams — **done in 0.17** | M2 | one Raft group per stream or up to 64 (`leaders`), replicated consumer-group offsets, resync of log segments; open: subject capture |
| M4 | Scheduler | M3 (ownership through Raft) | cron with seconds, timezones (IANA), calendars, misfire policies (fire once, skip, catch up), durable schedules, ownership by the metadata leader, cancel and pause |
| M5 | Worker manager | M1 | worker heartbeats, abandoned-job recovery tied to the worker session, capability matching (worker tags against job requirements), graceful drain, per-job execution trace |
| M6 | Overload controller (**done in 0.17**) | — | Normal, Throttle and Protect states from CPU, memory, disk, I/O latency, backlog and replica lag; producer throttling through the token bucket; adaptive prefetch; per-queue and per-tenant quotas; gradual recovery |
| M7 | Atomic transaction visibility | M3 | commit markers and `read_committed` consumers for streams; queue jobs released at commit; transactions on replicated queues |
| M8 | Quarantine and domain rate limits | M5 | quarantine view, inspect and replay API; per-key delivery rate limits in queue dispatch |
| M9 | ~~Namespaces and quotas~~ | – | done: [TENANTS.md](TENANTS.md) |
| M10 | Schema registry | – | JSON Schema done, shared by the cluster since 0.18; next: Protocol Buffers |
| M11 | Workflow DAG | M4, M5 | workflow definitions, dependency tracking, fan-out and fan-in, failure policies |
| M12 | KV and object store | M3 | KV on replicated compacted streams (get, put, watch, compare-and-set); objects as chunked streams |
| M13 | Tiered storage (**done in 0.17**) | M3 | sealed segments offloaded to S3-compatible storage, read-through cache, retention by tier |
| M14 | ~~Federation and geo-replication~~ | – | done: pull links with exact stream resume and loop prevention |
| M15 | Protocol compression | — | LZ4 or Zstandard per batch, negotiated at connect; benchmarked against uncompressed |

Already done in this cycle (no milestone needed):

- chunked snapshots and resync;
- replication TLS with per-node identity;
- replicated retry state;
- safe rejoin after disk loss;
- transactions with crash recovery;
- the disk-backed queue window;
- lease ownership enforcement, `max_lease_ms`, job cancellation, consumer pause, resume,
  drain and timeout;
- stream deduplication without a stream-wide lock: producers with different message ids append
  in parallel, and a repeated id inside one batch is stored once (0.15.0).
