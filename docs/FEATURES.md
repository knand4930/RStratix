# Feature comparison and feature-to-module map

State of **version 0.19.0** (2026-12-31). Legend for the RStratix column: ✅ implemented and tested · 🟡 partial (limits stated) ·
⏳ planned (see [ROADMAP.md](ROADMAP.md)).
Reference columns show where each capability comes from (● native, ○ via plugin,
companion product or protocol extension, – not offered). They reflect the platforms'
documented feature sets in general terms, not a version-by-version audit.

## 1. Messaging models

| # | Capability | NATS JS | Kafka | Redpanda | Pulsar | RabbitMQ | RStratix | Module(s) |
|---|---|---|---|---|---|---|---|---|
| 1 | Publish / subscribe | ● | ● | ● | ● | ● | ✅ | `broker/broker`, `subscription_index` |
| 2 | Distributed task queues | ● | ○ | ○ | ● | ● | ✅ one node, or [replicated](REPLICATION.md) on several | `broker/queue`, `node/replication` |
| 3 | Work queues / competing consumers | ● | ● | ● | ● | ● | ✅ queues + core queue groups | `queue`, `subscription_index` |
| 4 | Pub/Sub fan-out | ● | ● | ● | ● | ● | ✅ | `subscription_index`, fanout exchange |
| 5 | Request/reply (+ no-responders) | ● | – | – | – | ○ | ✅ | `net/tcp_server`, `client` |
| 6 | Point-to-point | ● | ● | ● | ● | ● | ✅ default exchange / direct queue publish | `broker` |
| 7 | Topic-based messaging | ● | ● | ● | ● | ● | ✅ | `subject`, topic exchange |
| 8 | Partitioned topics | ● | ● | ● | ● | ○ | ✅ grow-only partition count | `broker/stream` |
| 9 | Consumer groups | ● | ● | ● | ● | – | ✅ server-side, cooperative | `consumer_group` |
| 10 | Ordering / sequencing | ● | ● | ● | ● | ● | ✅ per partition / per key / FIFO queue | `log`, partitioners |
| 50 | Exchange routing (direct/topic/fanout/headers) | – | – | – | – | ● | ✅ + consistent-hash, alternate, e2e; since 0.18 also to replicated queues and streams, and [shared by the whole cluster](REPLICATION.md#shared-exchanges) | `broker/exchange` |
| 51 | Wildcard subscriptions | ● | ○ regex | ○ | ● regex | ● | ✅ `*`, `>`, `#` | `subject` |
| 52 | Fanout | ● | ● | ● | ● | ● | ✅ | |
| 53 | Header-based routing | ● | – | – | – | ● | ✅ headers exchange, pipeline filter | `exchange`, `pipeline` |
| 49 | Message filtering | ● | – | ○ | – | ● | ✅ subject filters, header filter processor | `subject`, `pipeline` |
| – | Subject mapping / transforms | ● | – | ○ WASM | ○ Functions | – | ✅ `subject_map` processor | `pipeline` |
| – | Subscription types exclusive / shared / failover / key_shared | – | – | – | ● | ○ | ✅ `exclusive`, queues, `failover` assignor, `key_shared` dispatch | `consumer_group`, `strategies` |
| – | Single active consumer | – | – | – | ● | ● | ✅ | `strategies` |
| – | In-memory cache, Redis protocol (strings, bitmaps and bit fields, hashes, lists, sets, sorted sets, HyperLogLog, geospatial, SORT, Pub/Sub, MULTI/EXEC/WATCH, blocking pops, TTL, LRU/LFU/TTL eviction, memory limit) | ○ KV bucket | – | – | – | – | ✅ on the broker port and `/api/v1/cache` ([CACHE.md](CACHE.md)); since 0.19 [snapshots](CACHE.md#snapshots) for a warm restart, not durability | `cache/cache`, `cache/snapshot`, `cache/types`, `cache/resp`, `cache/algo`, `cache/pubsub` |

## 2. Delivery semantics and reliability

| # | Capability | NATS JS | Kafka | Redpanda | Pulsar | RabbitMQ | RStratix | Module(s) |
|---|---|---|---|---|---|---|---|---|
| 11 | Acknowledgements | ● | ● offsets | ● | ● | ● | ✅ ack / multiple / term / in-progress; offset commits | `queue`, `consumer_group` |
| 12 | Negative acks | ● | – | – | ● | ● | ✅ requeue, delay, or dead-letter | `queue` |
| – | Leases / visibility timeout | ● | – | ● ack wait | ● | ● | ✅ `ack_wait_ms`, renewal (`Q_PROGRESS`), `max_lease_ms`; only the lease owner can settle or renew | `queue`, `tcp_server` |
| – | Job cancellation | ○ | – | ○ | ○ | ○ | ✅ `Q_CANCEL_JOB`: pending removed, in-flight settled with the worker told; durable and replicated | `queue` |
| – | Consumer pause / resume / drain | ○ | ● | ● | ● | ○ | ✅ `Q_PAUSE`, `drain_consumer`, `consumer_timeout_ms` | `queue`, `client` |
| 13 | Redelivery (ack timeout) | ● | – | – | ● | ● | ✅ `ack_wait_ms` | `queue` |
| 14 | Retry with backoff | ● | ○ | ○ | ● | ○ | ✅ fixed / linear / exponential + jitter / schedule; pluggable. Delivery count and next attempt survive broker restarts, so `max_deliveries` still stops a poison job | `strategies`, `queue` |
| 15 | Dead-letter queues | ○ | ○ | ○ | ● | ● | ✅ DLQ or DLX + routing key, `x-death-*` headers; from replicated queues too ([REPLICATION.md](REPLICATION.md#dead-letters)) | `queue`, `broker` |
| 16 | Delayed / scheduled messages | ● | – | – | ● | ○ | ✅ per-message `deliver_at` | `queue` |
| 17 | Priorities | – | – | – | – | ● | ✅ 0..255 | `queue` |
| 18 | Deduplication | ● | ● idempotent producer | ● | ● | – | ✅ msg-id window; survives a restart for streams, and in queues for jobs that are not finished yet; producer sequences without a time limit | `dedup`, `stream`, `queue` |
| 19 | Exactly-once processing | ● | ● | ● | ● | – | 🟡 idempotent publish + deterministic pipeline ids (effectively-once); atomic multi-destination publish; consume-transform-produce transactions for Kafka clients, also on a cluster (0.17); windows and joins with exactly-once state ([CONNECTORS.md](CONNECTORS.md)) | `dedup`, `pipeline`, `broker` |
| 20 | At-least-once | ● | ● | ● | ● | ● | ✅ | queues, groups |
| 21 | At-most-once | ● | ● | ● | ● | ● | ✅ core subjects, fire-and-forget publish | |
| 47 | Transactional messaging | – | ● | ● | ● | ○ | ✅ atomic publish to several streams and queues (`publish_txn`, op 16): all-or-nothing, crash-safe through a transaction log. No read isolation; since 0.17 also on replicated streams and queues | `broker` |
| 48 | Distributed transactions | – | ● | ● | ● | – | ✅ (0.17) `publish_txn` over replicated streams and queues ([REPLICATION.md](REPLICATION.md#transactions)); Kafka clients on replicated topics ([KAFKA.md](KAFKA.md#transactions-in-a-cluster)) | `node/transactions`, `kafka/cluster_transactions` |
| – | Publisher confirms | ● | ● | ● | ● | ● | ✅ per-publish ack with offsets | `tcp_server` |

## 3. Storage and data lifecycle

| # | Capability | NATS JS | Kafka | Redpanda | Pulsar | RabbitMQ | RStratix | Module(s) |
|---|---|---|---|---|---|---|---|---|
| 22 | Persistent and non-persistent | ● | ● | ● | ● | ● | ✅ file / memory streams, durable / transient queues | `partition_store` |
| 23 | Retention policies | ● | ● | ● | ● | ○ | ✅ bytes / age / count / interest / compaction | `log`, `stream` |
| 24 | Replay / reprocessing | ● | ● | ● | ● | ● streams | ✅ by offset, by time, group offset reset | `log`, `admin` |
| 25 | Event streaming | ● | ● | ● | ● | ● | ✅ | `stream` |
| 26 | Event sourcing support | ● | ● | ● | ● | ○ | ✅ ordered per-key logs, compaction, replay by key/time | `stream` |
| 55 | Message TTL | ● | – | – | ● | ● | ✅ per-queue and per-message | `queue` |
| 56 | Queue expiration | – | – | – | ● | ● | ✅ idle `expires_ms`, `auto_delete` | `broker` |
| 57 | Persistent storage | ● | ● | ● | ● | ● | ✅ | `storage` |
| 58 | Write-ahead logging | ● | ● | ● | ● | ● | ✅ CRC-framed segment WAL + ack journal + metadata journal | `storage`, `queue` |
| 59 | Crash recovery | ● | ● | ● | ● | ● | ✅ tested with SIGKILL | `segment`, `queue`, `meta_store` |
| 60 | Data integrity verification | ● | ● | ● | ● | ● | ✅ CRC-32C per record, `verify` API | `segment`, `log` |
| 61 | Memory and disk queues | ● | – | – | ● | ● | ✅ transient, durable, lazy | `queue` |
| – | Log compaction | – | ● | ● | ● | – | ✅ | `log` |
| – | Max-length / overflow policies | ● | – | – | ● | ● | ✅ drop_head / reject_publish / reject_publish_dlx | `queue` |
| – | Sealed / deny-purge streams | ● | – | – | – | – | ✅ | `stream` |
| – | Tiered / object storage | ○ | ● | ● | ● | – | 🟡 second volume or S3-compatible store (0.17) ([OPERATIONS.md](OPERATIONS.md#tiered-storage)); [24 hours](benchmarks/reliability.md#passed-019-mixed-load) with a local tier, none with an object store | `log`, `object_store` |
| – | Encryption at rest | ● | – | – | – | – | ✅ AES-256-GCM for stored messages, keys changed while the node runs; off by default (since 0.19) ([OPERATIONS.md](OPERATIONS.md#encryption-at-rest)) | `keyring`, `coded_file` |
| – | KV / object store | ● | – | – | – | – | ⏳ (compacted streams cover keyed state today) | |

## 4. Distribution and scale

| # | Capability | NATS JS | Kafka | Redpanda | Pulsar | RabbitMQ | RStratix | Notes |
|---|---|---|---|---|---|---|---|---|
| 27 | Stream processing | ○ | ● Streams | ● transforms | ● Functions | – | 🟡 stateless pipelines (filter / map / route / mirror), plugins; windows, joins and look-ups in `rstratix-connect` ([CONNECTORS.md](CONNECTORS.md)). Pipelines are kept per node | `pipeline`, `connect` |
| 28 | Stream replication | ● mirrors | ● | ● | ● | ● | ✅ streams (since 0.17) and queues, replicated with Raft (`"replicas": 3`, [REPLICATION.md](REPLICATION.md)); up to 64 leaders per stream. No subject capture on replicated streams | `raft`, `node/replication` |
| 29 | Cross-cluster replication | ● | ○ MirrorMaker | ● | ● | ○ shovel/federation | ✅ federation links: stream mirror/source, queue shovel, TLS, loop prevention, exact resume; standby copies of streams with equal offsets, group positions and promotion (0.19) ([FEDERATION.md](FEDERATION.md)) | `node/federation`, `node/mirror` |
| 30 | Geo-replication | ● | ○ | ● | ● | ○ | 🟡 through federation links; a standby cluster takes over with one command (0.19); no push mode, no automatic switch to another region, queues are not mirrored | `node/federation`, `node/mirror` |
| 31 | High availability | ● | ● | ● | ● | ● | ✅ replicated queues and streams survive the loss of a whole machine (tested on three AWS machines in three zones: kills, partitions, power loss; [benchmarks/multi-node-aws.md](benchmarks/multi-node-aws.md)); node failure detection and systemd restart. For how far this has been tested, see [PRODUCTION-READINESS.md](PRODUCTION-READINESS.md) | `raft`, `node/cluster` |
| 32 | Leader election | ● Raft | ● KRaft | ● Raft | ● ZK/oxia | ● Raft | ✅ Raft election with pre-vote, check-quorum and leader lease; leads every replicated queue and stream and the cluster metadata | `raft`, `node/replication` |
| 33 | Partition rebalancing | ● | ● | ● | ● | ○ | 🟡 consumer groups ✅; leaderships shared between the nodes on request or all the time ([0.18](REPLICATION.md#share-the-leaderships-between-the-nodes)); [which nodes hold a copy](REPLICATION.md#which-nodes-hold-a-copy), with zones, is chosen when it is created and changed by command (since 0.19); copies do not move by themselves to a new node | `consumer_group`, `node/replication` |
| 34 | Automatic failover | ● | ● | ● | ● | ● | ✅ replicated queues: about 0.8 s after a kill of the leader on one host; 1.1–1.7 s on three machines, 1.6 s after a network partition, 2.5 s when the leader's machine loses power. Replicated streams on three machines, median: 1.3 s, 1.1 s and 2.5 s. Nothing acknowledged was lost; wiped replicas resynchronize in chunks. The C++ `ClusterClient` reconnects and follows the leader | `raft`, `node/replication` |
| 35 | Horizontal scaling | ● | ● | ● | ● | ● | ✅ leaders of a stream's partitions and of the queues can be on different nodes; with fewer copies than nodes more nodes add storage ([since 0.19](REPLICATION.md#which-nodes-hold-a-copy)) | `node/replication` |
| 54 | Queue mirroring / quorum queues | ● R3 | – | – | – | ● | ✅ replicated queues (Raft); change and empty them while in use, over TCP and HTTP (0.18) | `node/replication` |
| 68 | Cluster management | ● | ● | ● | ● | ● | ✅ membership, drain, remove, forwarding, cluster-wide logs; replicas added and removed while in use (0.17); exchanges, tenants and schemas shared by the cluster (0.18) | `node/cluster`, `control_plane` |

## 5. Flow control and performance

| # | Capability | RStratix | Module |
|---|---|---|---|
| 36 | Backpressure | ✅ TCP read pause on rate limit; bounded outbound buffers | `tcp_server` |
| 37 | Flow control | ✅ prefetch credit, long-poll fetch | `queue`, `tcp_server` |
| 38 | Rate limiting | ✅ per-connection token bucket, runtime-tunable | `tcp_server` |
| 39 | Consumer load balancing | ✅ 4 dispatch policies + 4 assignors, pluggable | `strategies` |
| 44 | Compression | 🟡 closed segments of streams are compressed with LZ4 since 0.19, off by default ([OPERATIONS.md](OPERATIONS.md#compression)); not yet between client and server | |
| 62 | Zero-copy transfer | 🟡 mmap sealed segments, coalesced writes; large payloads (≥ `zero_copy_min_bytes`) read in place, written with `pwritev` and shared by all subscribers with gathered writes; sendfile ⏳ | `segment`, `log`, `tcp_server`, `broker` |
| 63 | Batch processing | ✅ batch append (one write), batch fetch, pipeline batches; queue batch publish and batch ack; the C++ client batches automatically (`queue_producer`, `stream_producer`, `ack_batcher`), and sizes its batches by the measured delay with `target_ms` (0.17) | `log`, `PUB_BATCH`, `PUB_QUEUE_BATCH`, `Q_ACK_BATCH` |
| 64 | Asynchronous I/O | ✅ Asio + C++20 coroutines | `net`, `http` |
| 65 | Connection pooling / multiplexing | 🟡 one connection multiplexes all ops with correlation ids; client pool ⏳ | `client` |
| – | NUMA / CPU pinning | 🟡 `cpu_affinity`; NUMA-local memory ⏳ | `server/main` |

## 6. Security, operations, ecosystem

| # | Capability | RStratix | Module |
|---|---|---|---|
| 40 | Multi-tenancy | ✅ registered tenants confine credentials to `<tenant>.`; soft and hard quotas; publish and delivery rate and memory per tenant; tenants [shared by the cluster](REPLICATION.md#shared-tenants-and-schemas) (0.18). Limits hold per node ([TENANTS.md](TENANTS.md)) | `broker/tenants`, `auth` |
| 41 | Authentication | ✅ tokens (hashed, scoped, expiring, revocable, rotatable), Argon2id users with lockout, mTLS, per-service policies | `auth`, `token_store` |
| 41a | Login through OpenID Connect | ✅ JWT access tokens (RS256, ES256) of one issuer on every protocol, `OAUTHBEARER` for Kafka clients; claims give roles and tenant; key rotation without restart (since 0.19) ([OPERATIONS.md](OPERATIONS.md#login-through-openid-connect)) | `auth/oidc` |
| 42 | RBAC | ✅ roles, allow / deny on subjects and resources | `auth`, `admin` |
| 43 | TLS / mutual TLS | ✅ binary protocol, HTTP, and replication between nodes (mutual TLS with per-node certificate identity) | `tcp_server`, `http_server`, `raft/transport` |
| 45 | Schema registry | 🟡 JSON Schema: versions, ids, validation in broker and client; [shared by the cluster](REPLICATION.md#shared-tenants-and-schemas) (0.18). Avro and Protocol Buffers ⏳ ([SCHEMAS.md](SCHEMAS.md)) | `broker/schema` |
| 46 | Schema evolution | ✅ for JSON Schema: backward, forward, full, transitive and none | `broker/schema` |
| 66 | WebSocket | ✅ JSON gateway | `http_server` |
| 67 | HTTP management API | ✅ | `http_server`, `admin` |
| 69 | Metrics | ✅ Prometheus exposition | `metrics` |
| 70 | Distributed tracing | 🟡 request/trace ids (`traceparent`) propagated across nodes and searchable in logs; OTLP/HTTP span export for HTTP requests and publishes. Missing: spans for delivery and replication | `ops/trace`, `log`, `http_server`, `cluster` |
| 71 | Health checks | ✅ `/healthz`, `/readyz` | `http_server` |
| 72 | Audit logging | ✅ every admin mutation, denial and authentication | `log`, `control_plane` |
| 73 | Dynamic configuration | ✅ `PUT /api/v1/config/<key>` (keys marked dynamic) | `config`, `broker` |
| 74 | Plugin architecture | ✅ dlopen plugins, 7 registries | `plugin.hpp` |
| 75 | Dashboard | ✅ nine views: overview, cluster, services, messaging, logs, alerts, diagnostics, access, config; sign-in with an HttpOnly session cookie (idle and absolute expiry, ended on token revocation, listed and ended by administrators) | `dashboard` |
| 76 | CLI | ✅ `rsxctl` | `cli` |
| 77 | Client SDKs | 🟡 C++ SDK; Kafka clients through the [Kafka listener](KAFKA.md); any language via HTTP / WebSocket; others ⏳ | `client` |
| 78 | Kubernetes | ✅ optional package: manifests + Helm chart (single replica) | `deploy/k8s`, `deploy/helm` |
| 79 | Docker | ✅ optional package: image + Compose stack | `deploy/docker` |
| 80 | Prometheus + Grafana | ✅ metrics + provisioned dashboard | `deploy/` |
| – | Wire compatibility (Kafka API, AMQP 0-9-1, NATS, MQTT, STOMP) | 🟡 Kafka protocol listener ([KAFKA.md](KAFKA.md)); the others ⏳ | `kafka` |
| – | Connectors (Kafka Connect / Pulsar IO style) | 🟡 own framework with a file source and an HTTP sink ([CONNECTORS.md](CONNECTORS.md)); Kafka Connect plugins do not run in it | `connect` |
| – | Stateful stream processing (Kafka Streams style) | 🟡 windows, stream joins and table look-ups in `rstratix-connect`; state in memory, replicated as a stream | `connect` |

## 7. Installation and operations (v0.2)

| Capability | RStratix | Module |
|---|---|---|
| Native packages | ✅ `.deb` core + 6 optional components; RPM configured (untested here); Arch PKGBUILD | `CMakeLists.txt`, `packaging/` |
| systemd integration | ✅ units, reload via SIGHUP, CLI delegates to systemctl / journalctl | `packaging/systemd`, `rstratix_system.inc` |
| Profiles | ✅ minimal, standard, full, cluster, production, management, custom | `config_validate.cpp` |
| Install / uninstall / components | ✅ wizard, prefix installs, dry-run, levels, data preserved by default | `rstratix_system.inc` |
| Backup | ✅ of the running node, incremental, verified by checksums; a replica's backup restores as a new cluster (since 0.19) | `node/online_backup.cpp`, `ops/backup.cpp` |
| Upgrades | ✅ apt/dnf delegation; a running node is restarted on package upgrade; binary update with SHA-256, config pre-check, backup, health-checked rollback; storage format guard | `rstratix_system.inc`, `runtime.cpp`, `packaging/` |
| Service supervision | ✅ systemd for the process; in-process supervisor for worker threads | `ops/service` |
| Windows / macOS | ❌ not supported (Linux-specific runtime) | |
