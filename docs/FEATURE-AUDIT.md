# Feature audit and implementation roadmap

Audience: RStratix engineers planning the next milestones. Every status below comes from
reading the code on `main` (2026-12-02, updated after the lease and cancellation work), not from the documentation. File paths are
relative to `src/` or `include/rstratix/`.

Status: **Exists** (implemented and tested), **Partial** (part of the feature is
implemented; the gap is named), **Missing** (nothing in the code).

## Messaging and queue engine

| Feature | Status | Evidence / gap |
|---|---|---|
| Exchange routing: direct, topic, fanout, headers | **Exists** | `broker/exchange.cpp`: `ExchangeType { direct, topic, fanout, headers, consistent_hash }`, alternate exchanges, exchange-to-exchange bindings |
| Dynamic consumer groups | **Exists** | `broker/consumer_group.cpp`: join, heartbeat, leave, expiry, committed offsets |
| Automatic partition assignment and reassignment | **Exists** | assignors in `broker/strategies.cpp`; cooperative rebalance with ownership fencing (test `groups/cooperative rebalance…`) |
| Consumer pause/resume | **Exists** | `Q_PAUSE` (56), client `pause_consumer` / `drain_consumer`; `consumer_timeout_ms` releases stuck consumers |
| Worker leases / visibility timeout | **Exists** | `ack_wait_ms` deadline per delivery, `Q_PROGRESS` renews it up to `max_lease_ms`, expiry redelivers with backoff; only the lease owner can settle or renew |
| Job cancellation | **Exists** | `Q_CANCEL_JOB` (55): pending and in-flight jobs, durable, replicated |
| Poison-job quarantine | **Partial** | `max_deliveries` dead-letters with `x-death-*` headers; retry counts survive restarts and failover. **Gap:** a quarantine view (why, when, how many attempts) and an API to inspect and replay |
| Per-domain rate limiting | **Partial** | token bucket per connection for publishing (`publish_rate`). **Gap:** delivery rate limits per key or domain inside a queue |
| Recurring job scheduling (cron) | **Missing** | only one-off delays (`deliver_at_ms`). No cron, calendar, timezone or misfire handling |
| Workflow DAG / task dependencies | **Missing** | — |

## Distributed architecture

| Feature | Status | Evidence / gap |
|---|---|---|
| Replicated queues | **Exists** | `node/replication.cpp`: Raft group per queue, metadata group, failover tested with real processes and on three separate machines ([benchmarks/multi-node-aws.md](benchmarks/multi-node-aws.md)) |
| Replicated stream storage | **Missing** | streams are single-copy (`broker/stream.cpp`) |
| Dynamic cluster membership | **Partial** | the Raft core supports conf changes (`raft/raft.cpp`, test `raft/group: add a fourth voter`). **Gap:** not exposed; replicas are fixed by `replication_peers` |
| Automatic client reconnection and leader discovery | **Missing** | `client/client.cpp` has no reconnect logic and no multi-endpoint list; `not_leader` errors carry the leader address, but nothing acts on it |
| Automatic failover | **Partial** | broker side: yes (about 0.8 s on one host; 1.1–1.7 s across machines after a leader kill, 2.5 s write pause after power loss of the leader's machine). The client detects a dead server within `dead_peer_timeout` (2 s), but must reconnect itself (see above) |
| Chunked snapshot transfer and resync | **Exists** | manifest snapshots plus chunked pull (`Queue::export_range` / `import_range`); safe rejoin after disk loss in the Raft core |
| Geo-replication / broker federation | **Exists** | `node/federation.cpp`: links pull a remote stream or queue into a local one (TLS, tokens, reconnect with backoff and jitter, exact resume for stream mirrors, loop prevention, backpressure, metrics); see [FEDERATION.md](FEDERATION.md). **Gap:** push mode |

## Storage

| Feature | Status | Evidence / gap |
|---|---|---|
| Storage engine abstraction | **Exists** | `storage/partition_store.hpp`: `StorageBackends` registry (`file`, `memory`, plugins via `plugin.hpp`) |
| Parallel queues (sharding) | **Exists** | `shards` on a queue: independent locks and stores, routing by message id or key, shard-aware tags ([PROTOCOL.md](PROTOCOL.md#sharded-queues)). **Gap:** sharded and replicated together |
| Efficient large backlogs | **Exists** | lazy queues with a memory window: 100M jobs in 143 MiB of heap (`docs/benchmarks/scale.md`) |
| Tiered storage (NVMe + object storage) | **Missing** | no offload of sealed segments |
| Built-in key-value store | **Missing** | compacted streams give last-value-per-key, but there is no KV API |
| Built-in object storage | **Missing** | — |

## Transactions and data integrity

| Feature | Status | Evidence / gap |
|---|---|---|
| Atomic multi-destination publish | **Exists** | `Broker::publish_txn`, op `PUB_TXN` (16) |
| Transaction recovery after a crash | **Exists** | transaction log replay, test `broker/transactions: recovery…` |
| Atomic transaction visibility | **Missing** | consumers can see part of a transaction before the rest is written |
| Transactions on replicated queues | **Missing** | refused explicitly |
| Idempotent publishing / duplicate detection | **Exists** | `broker/dedup.cpp`: message-id window, survives restarts, replicated |
| Replication ack semantics | **Exists** | majority commit before the reply; quorum loss refuses writes (tested) |

## Developer ecosystem

| Feature | Status | Evidence / gap |
|---|---|---|
| Binary protocol | **Exists** | length-prefixed binary frames with varints (`net/codec.cpp`); batch ops. **Gap:** no compression |
| Schema registry, versions, compatibility | **Partial** | JSON Schema: registry with versions, ids, compatibility policies (backward, forward, full, transitive, none), deletion, retention, broker-side and client-side validation ([SCHEMAS.md](SCHEMAS.md)). **Gap:** Protocol Buffers, Avro, cluster replication of the registry |
| Client SDKs in other languages | **Missing** | C++ client only; the plan is a C ABI library for FFI bindings ([ECOSYSTEM.md](ECOSYSTEM.md)) |
| Kafka wire compatibility | **Missing** | assessment and plan in [ECOSYSTEM.md](ECOSYSTEM.md) |
| Multi-tenant namespaces and quotas | **Exists** | registered tenants confine principals to `<tenant>.` in every authorization check; soft and hard quotas (connections, consumers, queues, streams, storage, message size, in-flight soft) and a per-tenant publish rate ([TENANTS.md](TENANTS.md)). **Gap:** consumer delivery rate per tenant, tenant memory quota |
| Adaptive overload control | **Partial** | resource manager sets limits and refuses new work under critical memory or disk pressure; per-connection publish token bucket. **Gap:** throttling based on replica lag and I/O latency; adaptive prefetch; gradual recovery |

## Roadmap

Milestones in dependency order. The project builds and the full test suite passes after
each one. Each milestone ships with tests (unit, integration, failure), a benchmark where
performance matters, and documentation.

| # | Milestone | Depends on | Contents |
|---|---|---|---|
| M0 | Validation in progress | — | 100M-backlog replica resync (running); 24-hour single-node soak (running); 24-hour three-node soak next |
| M1 | Client failover | — | endpoint list, automatic reconnect with bounded backoff and jitter, follow `not_leader` to the leader, restore subscriptions and consumers, retryable vs permanent errors, no silent duplicates of non-idempotent requests |
| M2 | Dynamic membership | M1 | `replication.add_replica` / `remove_replica` through the metadata group, joint move of every queue group, catch-up through the chunked resync before voting |
| M3 | Replicated streams | M2 | one Raft group per partition, replicated consumer-group offsets, chunked resync of log segments |
| M4 | Scheduler | M3 (ownership through Raft) | cron with seconds, timezones (IANA), calendars, misfire policies (fire once, skip, catch up), durable schedules, ownership by the metadata leader, cancel and pause |
| M5 | Worker manager | M1 | worker heartbeats, abandoned-job recovery tied to the worker session, capability matching (worker tags against job requirements), graceful drain, per-job execution trace |
| M6 | Overload controller | — | Normal, Throttle and Protect states from CPU, memory, disk, I/O latency, backlog and replica lag; producer throttling through the token bucket; adaptive prefetch; per-queue and per-tenant quotas; gradual recovery |
| M7 | Atomic transaction visibility | M3 | commit markers and `read_committed` consumers for streams; queue jobs released at commit; transactions on replicated queues |
| M8 | Quarantine and domain rate limits | M5 | quarantine view, inspect and replay API; per-key delivery rate limits in queue dispatch |
| M9 | ~~Namespaces and quotas~~ | – | done: [TENANTS.md](TENANTS.md) |
| M10 | Schema registry | – | JSON Schema done; next: Protocol Buffers, registry replication |
| M11 | Workflow DAG | M4, M5 | workflow definitions, dependency tracking, fan-out and fan-in, failure policies |
| M12 | KV and object store | M3 | KV on replicated compacted streams (get, put, watch, compare-and-set); objects as chunked streams |
| M13 | Tiered storage | M3 | sealed segments offloaded to S3-compatible storage, read-through cache, retention by tier |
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
  drain and timeout.
