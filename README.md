# RStratix

A messaging, task-distribution and event-streaming broker in C++23. RStratix puts the
main messaging models of NATS JetStream, Kafka/Redpanda, Pulsar and RabbitMQ on a
single routing core and storage engine, and ships as one small native package with a
built-in web dashboard.

| Model | What you get |
|---|---|
| **Core subjects** (NATS) | pub/sub, `*` / `>` / `#` wildcards, queue groups, request/reply with *no responders* |
| **Streams** (Kafka, Redpanda, Pulsar, JetStream) | partitioned durable logs, key ordering, consumer groups, replay by offset or time, compaction, dedup, interest retention |
| **Queues** (RabbitMQ, task queues) | individual ack/nack/term/in-progress, redelivery with backoff, DLQ, priorities, delays, TTL, max-length, competing consumers with prefetch |
| **Exchanges** (RabbitMQ) | direct, topic, fanout, headers, consistent-hash, alternate exchanges, exchange-to-exchange bindings |
| **Pipelines** | continuous stream processing (filter / map / route / mirror), effectively-once output |
| **Cache** (Redis protocol) | in-memory cache on the broker port (in memory, separate on each node, with optional [snapshots](docs/CACHE.md#snapshots) for a warm restart): strings, bitmaps, hashes, lists, sets and sorted sets, transactions (`MULTI` / `EXEC` / `WATCH`) and blocking pops; Redis clients work unchanged (`redis-cli -p 7420`), TTLs, memory limit with LRU / LFU / TTL eviction, HTTP access ([guide](docs/CACHE-GUIDE.md), [reference](docs/CACHE.md)) |

One publish can reach subscribers, streams and queues at once. A stream or queue
declares which subjects it captures, so the same event can be fanned out live,
persisted for replay and queued for workers.

> **Status: v0.19.0 is the latest release.** Queues and streams can be replicated across three
> nodes with Raft over mutual TLS. Full control plane: tokens, users
> and RBAC; multi-tenancy with quotas; schema registry; federation between brokers;
> per-service authentication; multi-node membership and management; logging; metrics;
> alerting; diagnostics. Native packages with systemd integration.
> A 24-hour run of 0.19 with queues, streams, transactions, Kafka and the cache passed on three nodes, 287 kills, nothing lost: read
> [docs/PRODUCTION-READINESS.md](docs/PRODUCTION-READINESS.md) before using it for data you cannot lose.
> [docs/FEATURES.md](docs/FEATURES.md) gives the per-feature status.
>
> **New in v0.19:** safer upgrades, replacement of dead nodes, backups of a running node, and
> encrypted storage. Read the [upgrade notes](docs/INSTALL.md#upgrading-to-019) first: a cluster cannot go back to 0.18.
> - **Upgrades that protect the data.** Replicas agree on what all of them understand, and a node never skips
>   an entry it does not know ([docs/REPLICATION.md](docs/REPLICATION.md#mixed-versions)).
> - **A spare node takes over for a dead one**, off by default
>   ([docs/REPLICATION.md](docs/REPLICATION.md#let-a-spare-node-replace-a-dead-one)).
> - **Backup of a running node**, also incremental ([docs/OPERATIONS.md](docs/OPERATIONS.md#backup-and-recovery)).
> - **Choose how many copies** a queue or stream has, spread over zones
>   ([docs/REPLICATION.md](docs/REPLICATION.md#which-nodes-hold-a-copy)).
> - **Large messages written once:** about twice the speed for batches of 4 KiB messages where the disk is the limit
>   ([docs/ENGINEERING.md](docs/ENGINEERING.md#large-messages-are-written-once)).
> - **A standby cluster** follows the streams of the first and can take over
>   ([docs/FEDERATION.md](docs/FEDERATION.md#a-standby-cluster-mirror-mode)).
> - **Login with OpenID Connect tokens** on every protocol
>   ([docs/OPERATIONS.md](docs/OPERATIONS.md#login-through-openid-connect)).
> - **Encryption and compression of stored data**, both off by default
>   ([encryption](docs/OPERATIONS.md#encryption-at-rest), [compression](docs/OPERATIONS.md#compression)).
> - **Snapshots of the cache**, so that it is warm after a restart; off by default
>   ([docs/CACHE.md](docs/CACHE.md#snapshots)).
>
> **v0.18.1 corrects two security faults and one memory fault of 0.18.0.** Upgrade if you use 0.18.0 or older:
> [what was wrong and who is affected](docs/INSTALL.md#upgrading-to-0181).
>
> **New in v0.18:** exchanges, tenants and schemas shared by the whole cluster, and corrected
> faults of replicated queues over HTTP and WebSocket. Read the
> [upgrade notes](docs/INSTALL.md#upgrading-to-018) first.
> - **Shared exchanges.** Declare an exchange once and every node has it with the same bindings
>   ([docs/REPLICATION.md](docs/REPLICATION.md#shared-exchanges)). Exchanges lead to replicated
>   queues and streams: all of them get a message, or none does.
> - **Shared tenants and schemas**, with schema ids given out once for the cluster
>   ([docs/REPLICATION.md](docs/REPLICATION.md#shared-tenants-and-schemas)).
> - **Replicated queues over HTTP:** publish through any node
>   ([docs/REPLICATION.md](docs/REPLICATION.md#replicated-queues-over-http-and-websocket)). Federation
>   writes into them too ([docs/FEDERATION.md](docs/FEDERATION.md)).
> - **Change and empty replicated queues** while they are in use
>   ([docs/REPLICATION.md](docs/REPLICATION.md#change-or-empty-a-queue)).
> - **Leaderships shared between the nodes:** `rsxctl replicas rebalance`
>   ([docs/REPLICATION.md](docs/REPLICATION.md#share-the-leaderships-between-the-nodes)).
> - **Fixed:** jobs of replicated queues acknowledged over HTTP or WebSocket could come back after a
>   failover or go to several workers; one busy client could hold up others; closing a C++ client
>   dropped its last acknowledgements ([all fixes](docs/ROADMAP.md)).
>
> **New in v0.17:** replicated streams, Kafka clients, transactions on a cluster, connectors,
> and faster flushes. It includes everything planned for 0.16, which was not released. Read the
> [upgrade notes](docs/INSTALL.md#upgrading-to-017) first.
> - **Replicated streams.** A stream created with `"replicas": 3` survives the loss of a
>   node, with its consumer-group offsets ([docs/REPLICATION.md](docs/REPLICATION.md#replicated-streams)).
>   Several nodes can take the writes of one stream
>   ([leaders](docs/REPLICATION.md#several-leaders-for-one-stream)).
> - **Replicas can be added, removed and replaced** while the cluster serves
>   ([docs/REPLICATION.md](docs/REPLICATION.md#add-remove-and-replace-replicas)).
> - **Kafka protocol.** Kafka's Java client, Kafka Streams, librdkafka and other clients connect to
>   `kafka_port`, with SCRAM and PLAIN logins ([docs/KAFKA.md](docs/KAFKA.md)).
> - **Transactions on a cluster:** `publish_txn` over replicated streams and queues
>   ([docs/REPLICATION.md](docs/REPLICATION.md#transactions)), and Kafka transactions with
>   consumer offsets ([docs/KAFKA.md](docs/KAFKA.md#transactions-in-a-cluster)).
> - **Faster flushes.** With `fsync=always`, 8 queue shards take 793,000 jobs/s instead of 169,000,
>   and 4 KiB events 91,000/s instead of 70,000
>   ([docs/ENGINEERING.md](docs/ENGINEERING.md#flushes-that-share-the-threads)).
> - **Less processor time at low load.** Network threads that are not needed rest: at 20,000
>   messages/s less than half of the processor time measured before.
> - **Cache threading.** One thread, several, or chosen by load (`cache_threading`); small
>   collections need less memory ([docs/CACHE.md](docs/CACHE.md#threading-modes)).
> - **Connectors.** `rstratix-connect` reads files, calls HTTP endpoints, and computes windows,
>   joins and look-ups ([docs/CONNECTORS.md](docs/CONNECTORS.md)).
> - **Tiered storage.** Old segments move to a second volume or an S3-compatible store and stay
>   readable ([docs/OPERATIONS.md](docs/OPERATIONS.md#tiered-storage)).
> - **Tenant limits** for memory and delivery rate, on every protocol
>   ([docs/TENANTS.md](docs/TENANTS.md)).
> - **Safe dead letters.** A job stays in its queue until the dead-letter target has stored it.
>   Before, a leader change could lose it.
> - **C++ client.** `ClusterClient` reconnects and finds the leader; `ordered_publish` leaves no
>   holes; `producer_sequences` prevent duplicates after any time; `linger` saves processor time.
> - **Operations.** Backup, check and restore of a stopped node; new TLS certificates without a
>   restart; trace export (OTLP).
> - **QUIC and UDP.** The binary protocol over QUIC (`quic_port`), and publish-only datagrams
>   (`udp_port`) ([docs/PROTOCOL.md](docs/PROTOCOL.md#quic)). QUIC needs OpenSSL 3.5: the PPA packages
>   for Ubuntu 26.04 and 26.10 have it, the downloaded files do not.
>
> **New in v0.15:** faster deduplicated stream publishing, and a dedup fix.
> - **Producers with message ids no longer wait for each other.** Before, every publish
>   with a `msg_id` on a stream with deduplication (the default) took one lock for the
>   whole stream, held across the append. Now each id is claimed only while its own
>   message is written, so producers with different ids append to different
>   partitions in parallel.
> - **Fix: a `msg_id` repeated inside one batch** was stored twice. It is now stored once,
>   and the repeats are answered as duplicates of the first, as queues already did.
>
> **New in v0.14:** replicated queues proven on separate machines, and faster recovery.
> - **Tested on three machines in three AWS zones.** Network partitions, power loss of a
>   whole machine, a wiped replica, mutual TLS and a 30-minute soak with a node killed
>   every 5 minutes: nothing acknowledged was lost and the three copies ended identical
>   every time ([report](docs/benchmarks/multi-node-aws.md)).
> - **Faster recovery from network faults**, measured against 0.13.0: writes resume
>   after 1.5 s instead of 4.5 s when one node is split away, and after 0.5 s instead of
>   1.5 s when the network heals. Dead links between nodes are detected in about 2 s.
> - **Fix: acks with `multiple` on replicated queues.** Every job up to the tag is now
>   settled on all replicas. Before, only the named job was, and the rest were redelivered.
> - **Client fails fast.** `connect_timeout` bounds the connect, and the new
>   `dead_peer_timeout` (2 s) ends a connection to a server whose machine died.
> - **Clusters:** the config check warns when a cluster node keeps HTTP on loopback, and
>   the cluster settings are documented in [docs/REPLICATION.md](docs/REPLICATION.md).
> - **Test tool:** `rstratix-chaostest --remote` drives installed nodes on other machines
>   (partitions, power loss, wiped disks).
> - Every release now has a version tag and a page under
>   [Releases](https://github.com/knand4930/RStratix/releases) with its downloads.
>
> **New in v0.13:** more of the Redis command set in the cache, written for RStratix.
> - **Pub/Sub.** `PUBLISH`, `SUBSCRIBE`, `PSUBSCRIBE`, sharded `SPUBLISH` / `SSUBSCRIBE`
>   and `PUBSUB`, with RESP3 push messages. Tenant tokens are kept to their own channels.
> - **HyperLogLog.** `PFADD`, `PFCOUNT`, `PFMERGE`: distinct counts in 12 KB per key,
>   0.81% standard error. Values use Redis's format.
> - **Geospatial.** `GEOADD`, `GEOPOS`, `GEOHASH`, `GEODIST`, `GEOSEARCH`,
>   `GEOSEARCHSTORE` and the `GEORADIUS` family, with the same geohash scores as Redis.
> - **Bits, sorting, strings.** `BITOP`, `BITFIELD` / `BITFIELD_RO`, `SORT` / `SORT_RO`
>   (`BY`, `GET`, `STORE`) and `LCS`.
> - See the [cache reference](docs/CACHE.md) and the patterns in the
>   [cache guide](docs/CACHE-GUIDE.md).
>
> **New in v0.12:** a faster cache, measured against 0.11.0
> ([benchmarks](docs/benchmarks/cache.md)).
> - **Event loops for cache connections.** Redis-protocol connections run on their own
>   event loops, one per core (`cache_io_threads`). Requests run without a coroutine
>   switch: 990k against 514k requests/s with 400 clients, and 7.7M against 4.6M with
>   pipelining. The four collection types gain the same 1.6–1.9×.
> - **Memory under eviction.** Each cache shard has its own allocator for small entries,
>   so with many threads evicting, memory stays near `cache_max_memory`.
> - **Authentication at full speed.** A token's cache permissions are resolved once, at
>   `AUTH`.
> - **`rstratix-cachebench`** in the cluster-tools package: a cache load generator with
>   string and collection workloads, a memory limit and authentication.
>
> **New in v0.11:** cache transactions, blocking commands and a user guide.
> - **Transactions.** `MULTI` / `EXEC` / `DISCARD` / `WATCH`; `EXEC` is atomic, so other
>   clients never see a half-applied transaction, and `WATCH` retry loops lose no updates.
>   `MGET` reads all its keys as one consistent snapshot.
> - **Blocking commands.** `BLPOP`, `BRPOP`, `BLMOVE`, `BRPOPLPUSH`, `BLMPOP`, `BZPOPMIN`,
>   `BZPOPMAX`, `BZMPOP`: workers wait for jobs without polling.
> - **More commands.** `ZUNION` / `ZINTER` / `ZDIFF` and their `*STORE` forms,
>   `ZINTERCARD`, `ZRANGESTORE`, lexicographic ranges, `LMPOP` / `ZMPOP`, bitmaps (`SETBIT`,
>   `GETBIT`, `BITCOUNT`, `BITPOS`). Checked reply by reply against Redis 8.
> - **Guide.** [docs/CACHE-GUIDE.md](docs/CACHE-GUIDE.md): connecting from Python, Node.js
>   and Go, common patterns, sizing, monitoring and troubleshooting.
> - **Fixes.** Tenant key checks now cover commands with a key count (`SINTERCARD`); a
>   shutdown race with background management work is gone.
>
> **New in v0.10:** a built-in cache that Redis clients use unchanged.
> - **Redis protocol on the broker port.** `redis-cli -p 7420` and any Redis client library
>   connect to the existing port (RESP2 and RESP3); the binary protocol on that port is
>   unchanged. No new port, no extra service. Written from scratch inside RStratix.
> - **Data types.** Strings and counters, hashes, lists, sets and sorted sets: about 140
>   commands, with TTLs, `SCAN`, `RENAME`, `COPY`, pipelining and atomic multi-key commands.
> - **Memory.** A memory limit (`cache_max_memory`, by default a quarter of the node's
>   memory budget) with eight eviction policies (LRU, LFU, random, TTL, `noeviction`), exact
>   accounting, and compact encodings for small collections.
> - **Access control and tools.** Tokens need `cache.read` / `cache.write` / `cache.admin`
>   (role `cache_client`); tenants are confined to their own key prefix. HTTP API at
>   `/api/v1/cache`, a *Cache* section in the dashboard, Prometheus metrics.
> - **Speed.** On 4 cores with 100 clients: SET 400k/s against Redis's 222k/s, LPUSH 490k/s
>   against 231k/s, pipelined GET 2.48M/s against 1.22M/s ([docs/CACHE.md](docs/CACHE.md)).
>
> **New in v0.9:** subscribers that fall behind are no longer dropped during bursts.
> - **Subscriber backpressure.** A subscriber more than half of `max_pending_bytes` behind
>   makes the publishers feeding it wait until it catches up, instead of being disconnected
>   as a slow consumer. 4 producers to 4 subscribers with 1 KiB messages: v0.8.0 delivered
>   8.1k msg/s and dropped 3.6M messages; v0.9.0 delivers 168k msg/s with none lost. A
>   subscriber that does not catch up within `subscriber_backpressure_ms` (default 2000;
>   `0` = never wait) is handled by `slow_consumer_policy` as before.
> - **Reused outbound buffers.** Busy connections keep their write buffers instead of
>   regrowing them for every write: events with 1–4 KiB messages +9 to +10 %
>   ([docs/benchmarks/improvements.md](docs/benchmarks/improvements.md)).
> - The setting is in `/etc/rstratix/rstratix.conf`, in [docs/OPERATIONS.md](docs/OPERATIONS.md#tuning),
>   and editable at runtime in the dashboard (*Resources → Performance and memory protection*).
> - **Dashboard sessions.** Sign in once per browser instead of once per tab: the dashboard
>   now holds an HttpOnly, `SameSite=Strict` session cookie and never the token itself.
>   *Keep me signed in* keeps it after the browser closes. Sessions end on log out, after
>   2 h idle or 24 h, and at once when the token is revoked; *Access → Active sessions*
>   lists and ends them. Settings: `session_idle_ms`, `session_ttl_ms`, `session_max`,
>   `session_cookie_secure` ([docs/API.md](docs/API.md#browser-sessions)).
>
> **New in v0.8:** installation and upgrade fixes (no change to the broker itself).
> - **Upgrades restart a running node.** Package upgrades (`.deb`, `.rpm`, Arch) restart
>   `rstratix.service` so the node runs the new version; a stopped node stays stopped.
>   Up to 0.7.0 the old version kept running until restarted by hand.
> - **Tarball reinstall over a running node works.** `rstratix install` replaced the running
>   `rstratixd` in place and failed with "Text file busy"; it also left out the bundled
>   jemalloc library. Both fixed, and a running node is restarted.
> - Upgrades print an upgrade message instead of the first-install steps.
> - Docker Compose and Kubernetes manifests name the matching image (`rstratix:0.8.0`).
> - Install, upgrade and tuning documentation for the 0.7 settings
>   ([docs/INSTALL.md](docs/INSTALL.md), [docs/OPERATIONS.md](docs/OPERATIONS.md#tuning)).
>
> **New in v0.7:**
> - **Faster large messages.** Payloads of 64 KiB and more are read straight into place,
>   written to the log without a copy, and shared by every subscriber and worker instead
>   of copied per connection (`zero_copy_min_bytes`). Against v0.6.0 on 4 cores: 64 KiB
>   jobs +107 %, 1 MiB jobs +106 %, 1 MiB events +86 %
>   ([docs/benchmarks/improvements.md](docs/benchmarks/improvements.md)).
> - **Parallel stream appends.** Each partition appends under its own lock, and the
>   default I/O thread count rises to min(cores, 4): 4 producers to 4 subscribers +50 %.
> - **Cheaper `fsync=always`.** Logs write zeros ahead of the appends, so a disk sync
>   needs no file-size journal commit (`fsync_write_ahead_bytes`): +17 to +31 % on events.
> - **Host memory shortage slows producers instead of refusing them.** Only the broker's
>   own memory use can make it refuse (`host_memory_low_pct`,
>   `host_memory_critical_own_pct`). This was the cause of both soak failures in
>   [docs/benchmarks/reliability.md](docs/benchmarks/reliability.md).
> - All new limits are settings with their defaults in `/etc/rstratix/rstratix.conf`.
> - **Dashboard.** Tables keep their scroll position (both directions) and keyboard focus
>   across refreshes, and can be scrolled with the arrow keys. The page behind the detail
>   panel and dialogs stays still, each section opens at the top, and a *Top* button
>   appears on long pages. On phones the page fits the screen and the section menu
>   scrolls sideways. *Resources → Performance and memory protection* shows the new
>   settings with live readings and edits them at runtime.
>
> **New in v0.6:**
> - **Replication over mutual TLS.** Each node has its own certificate identity
>   (`replication_tls_*`); a node presenting another node's certificate is refused.
> - **Chunked replica resynchronization.** A lagging or wiped replica copies the queue in
>   chunks of at most 4 MiB, without either side holding the backlog in memory. 100M
>   jobs resynchronized in 90–113 s while the leader kept serving, and drained exactly
>   ([docs/benchmarks/replication.md](docs/benchmarks/replication.md)).
> - **Safe rejoin after disk loss.** A replica that lost its disk cannot vote until it
>   has caught up. Retry counts are replicated.
> - **Job leases enforced.** Only the worker holding a job can ack, reject or renew it
>   (this fixed a bug). `max_lease_ms` caps renewals and `consumer_timeout_ms` frees jobs
>   held by stuck workers.
> - **Job cancellation** (`cancel_job`) and **consumer pause, resume and graceful drain**.
> - **Multi-tenancy.** Registered tenants confine their credentials to their namespace on
>   every surface. Soft and hard quotas cover connections, queues, streams, storage, message
>   size and consumers, and each tenant has its own publish-rate bucket so a noisy tenant
>   cannot slow the others ([docs/TENANTS.md](docs/TENANTS.md)). Sites carry a `region`;
>   cross-region replication is asynchronous through federation.
> - **Schema registry (JSON Schema).** Versions, compatibility policies (backward, forward,
>   full, transitive), and validation on streams, queues and transactions, with the schema id
>   stamped on every message ([docs/SCHEMAS.md](docs/SCHEMAS.md)).
> - **Federation between brokers.** Mirror or source a remote stream, or shovel a remote
>   queue, over TLS. Stream mirrors resume exactly, links never loop, and full destinations
>   apply backpressure ([docs/FEDERATION.md](docs/FEDERATION.md)).
> - **Leadership transfer** (`replication.transfer`), plus a code-checked feature audit
>   and roadmap: [docs/FEATURE-AUDIT.md](docs/FEATURE-AUDIT.md).
> - **Sharded queues** (`"shards": 1–64`). One logical queue is spread over independent
>   shards, so publishing and consuming are not serialized on one lock. Ordering holds
>   per message key.
> - **Faster publishing.** Batched subject publishing (`event_producer`), queue appends
>   outside the queue lock, jemalloc in `rstratixd`, and fewer copies in the client and
>   broker.
> - **Broker comparison across CPU and RAM limits.** RStratix, Kafka, Redpanda, RabbitMQ,
>   NATS (core and JetStream) and Pulsar, from 1 to 9 cores and 1 to 20 GB, grouped by
>   durability class, with the limits of each broker and of the method:
>   [docs/benchmarks/comparison.md](docs/benchmarks/comparison.md).
> - **Large jobs no longer stall workers.** Each consumer has a byte budget for
>   unacknowledged jobs (`prefetch_bytes`, default 16 MiB) as well as a count. Before,
>   256 KiB–1 MiB jobs could overrun a connection's outbound buffer, so workers were
>   disconnected as slow consumers and their jobs stayed leased.
> - **Event fan-out batching.** A subscriber receives each publish batch in one
>   delivery call, encoded straight into its connection buffer.
> - **Logs are kept for 3 hours by default** (`log_retention_ms`, configurable). Old
>   files and records are removed continuously, including after restarts; the file
>   being written is never removed while in use
>   ([docs/OPERATIONS.md](docs/OPERATIONS.md#log-retention)).
> - **Clearer first run.**
>   - `rstratix generate --token` says to use `sudo` when only the service can read the
>     bootstrap token.
>   - The dashboard explains how to enable monitoring or logging instead of showing a
>     404, and the 404 body itself carries the same hint.
>   - Package installs print the next steps.
>   - `rstratix install --prefix` copies its binaries even when the package is installed.
> - **Packaging.**
>   - The binary tarball ships the jemalloc library it needs.
>   - `rstratix-cluster-tools` declares its dependencies.
>
> **New in v0.5:**
> - **Replicated queues (Raft, 3 nodes).** A queue created with `"replicas": 3` is copied
>   to every node. A publish is acknowledged once a majority has it. When the leader dies,
>   another node takes over and redelivers what was in flight.
>   - Measured with three real processes ([docs/REPLICATION.md](docs/REPLICATION.md)):
>     failover in about 0.8 s, nothing acknowledged lost, no acked job returned.
>   - Measured on three separate machines in three AWS zones
>     ([docs/benchmarks/multi-node-aws.md](docs/benchmarks/multi-node-aws.md)): network
>     partitions, power loss of a whole machine, a wiped disk and a 30-minute soak, with
>     nothing acknowledged lost. Writes resume about 1.6 s after the leader is cut off
>     from the network and 2.5 s after its machine loses power.
>   - With two nodes down, writes are refused rather than split.
>   - 310–330k batched publishes/s on one shared disk.
> - **Transactions.** One atomic publish to several streams and queues. Either everything
>   is written or nothing is, and a committed transaction survives a crash
>   (`publish_txn`, protocol op 16).
> - **10M–100M queued jobs with flat memory.** `lazy` queues keep a bounded window in
>   memory and the rest on disk.
>   - Measured at 100M jobs ([docs/benchmarks/scale.md](docs/benchmarks/scale.md)): 143 MiB
>     of broker heap, against about 67 GB for the in-memory queue.
>   - Publishing ran at 2.3M jobs/s, a restart took 0.5 s, and draining ran at 467k jobs/s.
>   - Every job was delivered exactly once.
> - **100–1,000 concurrent producers and consumers.** Every job delivered exactly once and
>   spread evenly, with 18 MiB of broker heap at 2,000 connections.
> - **Crash-tested durability.** `rstratix-crashtest` kills the broker 20 times while it is
>   publishing and acknowledging. Nothing acknowledged was lost and no acked job came back
>   ([docs/ENGINEERING.md](docs/ENGINEERING.md#8-crash-testing)). The test found one bug,
>   now fixed: acked jobs could return after a restart that followed queue compaction.
> - **Durable retry state.** A failing job's delivery count survives broker restarts, so
>   `max_deliveries` still dead-letters it.
> - **Less CPU per message.** A job costs about as much broker CPU as in Kafka (0.92 against
>   0.71 core-seconds per 300k jobs), with batch publish and batch ack for queues
>   ([docs/PROTOCOL.md](docs/PROTOCOL.md)).
> - **Automatic batching in the C++ client.** It is used for queues, streams and acks
>   (`queue_producer`, `stream_producer`, `ack_batcher`).
> - **New tools** in `rstratix-cluster-tools`: `rstratix-crashtest`, `rstratix-scaletest`
>   (depth, concurrency, soak) and `rstratix-repltest`.
>
> **New in v0.4:**
> - Automatic resource management: detects capacity, sets safe limits, protects against
>   overload, and respects every limit you set ([docs/SCALING.md](docs/SCALING.md)).
> - About 5 KB per idle connection; 1,000,000 concurrent connections measured
>   ([docs/benchmarks/connections.md](docs/benchmarks/connections.md)).
>
> **New in v0.3:**
> - Durable (`fsync=always`) publishing uses group commit and never blocks network
>   threads: 8× the throughput with 16 producers on one partition.
> - Heavy management work runs on bounded worker pools.
> - Hardware CRC32C runs about 3× faster.
> - New `aggregate` stream processor with C++ and Fortran numeric kernels.
>
> See [docs/ENGINEERING.md](docs/ENGINEERING.md).

---

## How RStratix compares

Measured on 2026-12-28 with the code of 0.17: one AWS machine, each broker on 4 processors with
8 GB, compared only at the same durability. No broker lost or doubled a message. The
[full report](docs/benchmarks/comparison.md#comparison-of-2026-12-28) has the method, the
limits and every row.

| Messages per second | RStratix | Best other | |
|---|---|---|---|
| Events, 256 B | 1.13M | Kafka 347k | ahead |
| Events, 4 KiB | 181k | Kafka 237k | **behind** |
| Jobs, 256 B, one shard | 1.65M | Kafka, 8 partitions, 1.23M | ahead |
| Jobs, 4 KiB, one shard | 172k | Kafka, 8 partitions, 187k | **behind** |
| Events, 256 B, flushed before the confirmation | 217k | Redpanda 127k | ahead |
| Events, 4 KiB, flushed before the confirmation | 91k | Pulsar 76k | ahead |
| Jobs, 256 B, flushed before the confirmation | 523k | Redpanda 405k | ahead |
| Jobs, 4 KiB, flushed before the confirmation | 172k | Redpanda 154k | ahead |

- **Delay at 20,000 messages/s:** the lowest p50 and p99 among brokers with the same durability.
- **Memory at that rate:** 8 to 43 MiB, against 0.6 to 1.0 GiB for Kafka.
- **Processor time at that rate:** for 4 KiB messages about twice Kafka's, unless messages may
  wait up to 0.5 ms (`linger`); then the least.
- **Maturity:** Kafka, Redpanda and NATS are proven in production and have far more clients and
  connectors. RStratix is new, and every node of a cluster holds a copy of everything.

**In a real application.**
A web-crawling service moved from Kafka + NATS + Redis to one RStratix 0.11 process
([docs/benchmarks/application.md](docs/benchmarks/application.md)), measured through the
service's own code, 5 runs on one host, with shipped defaults.

- **Events and jobs:** every message was delivered on both stacks. Crawl events went
  28× faster, mostly because the old code mirrored each event to Kafka. Jobs were enqueued
  7–19× faster.
- **Resources:** RStratix used 42× less broker CPU, and 22 MiB of memory at peak against
  771 MiB.
- **Where the old stack was ahead:** job latency during a burst (p50 10.7 ms against
  1.6 ms), because RStratix accepted the burst 19× faster than one worker drained it. With
  one job at a time, RStratix took 0.05 ms against 0.50 ms.
- **Cache:** at parity with Redis on throughput. Redis used about half the CPU.

## 1. Download

There are three ways to get RStratix:

- **Ubuntu 24.04, 26.04, 26.10:** the PPA `ppa:knand4930/rstratix` ([Install](#2-install)).
  `apt upgrade` then brings new releases.
- **Any release, by version:** the
  [Releases page](https://github.com/knand4930/RStratix/releases). Each release has a
  tag (`v0.19.0`), its notes and its files. The newest is always at
  [releases/latest](https://github.com/knand4930/RStratix/releases/latest).
- **The current release, from this repository:** [`dist/v0.19.0/`](dist/v0.19.0/), the
  same files.

Most users need **one file**:

| File | For | Contains |
|---|---|---|
| [`rstratix_0.19.0_amd64.deb`](dist/v0.19.0/rstratix_0.19.0_amd64.deb) | Debian, Ubuntu, Mint (x86-64) | **everything you need**: daemon, CLIs, web dashboard, systemd units, config |
| [`rstratix-0.19.0-linux-x86_64.tar.gz`](dist/v0.19.0/rstratix-0.19.0-linux-x86_64.tar.gz) | any other Linux x86-64 distribution | the same binaries and dashboard, with a self-installer |
| [`SHA256SUMS`](dist/v0.19.0/SHA256SUMS) | everyone | checksums for verifying downloads |

Optional add-ons (small; install only if you want the feature):

| File | Adds |
|---|---|
| [`rstratix-monitoring_0.19.0_all.deb`](dist/v0.19.0/rstratix-monitoring_0.19.0_all.deb) | Prometheus `/metrics`, monitoring API, alert engine, Grafana dashboard + Prometheus config |
| [`rstratix-logging_0.19.0_all.deb`](dist/v0.19.0/rstratix-logging_0.19.0_all.deb) | searchable log store with live tail and export (without it, logs go to journald) |
| [`rstratix-cluster-tools_0.19.0_amd64.deb`](dist/v0.19.0/rstratix-cluster-tools_0.19.0_amd64.deb) | `rstratix-bench`, the cache benchmark `rstratix-cachebench`, the reliability tools `rstratix-crashtest`, `rstratix-scaletest`, `rstratix-repltest`, `rstratix-chaostest`, and a cluster configuration template |
| [`rstratix-docker_0.19.0_all.deb`](dist/v0.19.0/rstratix-docker_0.19.0_all.deb) | Dockerfile and Compose stack |
| [`rstratix-kubernetes_0.19.0_all.deb`](dist/v0.19.0/rstratix-kubernetes_0.19.0_all.deb) | Kubernetes manifests and Helm chart |

Download from the command line and verify:

```bash
cd /tmp       # a folder apt's download user can read (see Troubleshooting: _apt notice)
BASE=https://github.com/knand4930/RStratix/raw/main/dist/v0.19.0
curl -LO $BASE/rstratix_0.19.0_amd64.deb
curl -LO $BASE/SHA256SUMS
sha256sum --check --ignore-missing SHA256SUMS      # must print: rstratix_0.19.0_amd64.deb: OK
```

**Requirements:** Linux x86-64, glibc 2.38 or newer (Ubuntu 24.04+, Debian 13+, Fedora 39+)
and OpenSSL 3. Nothing else: no JVM, no ZooKeeper, no external database. Windows and
macOS are not supported (use Docker there).

## 2. Install

### Ubuntu 24.04, 26.04, 26.10 (PPA, updates with `apt upgrade`)

```bash
sudo add-apt-repository ppa:knand4930/rstratix
sudo apt update
sudo apt install rstratix          # add-ons: rstratix-monitoring rstratix-logging rstratix-cluster-tools ...
```

Launchpad builds these packages from source for each Ubuntu release; they hold the same
files as the `.deb` below.

### Debian / Ubuntu (downloaded package)

```bash
sudo apt install ./rstratix_0.19.0_amd64.deb
```

This installs the binaries in `/usr/bin`, the config in `/etc/rstratix/`, data in
`/var/lib/rstratix` and the `rstratix` systemd service (installed but not started).

### Any other Linux (tarball)

```bash
tar xzf rstratix-0.19.0-linux-x86_64.tar.gz
cd rstratix-0.19.0
sudo ./bin/rstratix install                         # interactive wizard
# or non-interactive:
sudo ./bin/rstratix install --profile minimal --enable --start
# or without root, into your home directory:
./bin/rstratix install --prefix ~/rstratix
```

Add `--dry-run` to see what would be installed. Add `--no-dashboard` to leave the web
dashboard out.

## 3. First start (5 minutes)

```bash
sudo rstratix start                                       # starts the service, waits until healthy
sudo rstratix generate --token --data-dir /var/lib/rstratix
sudo rstratix enable                                      # start automatically at boot
rstratix status
```

`generate --token` creates your **administrator token**, prints it **once** and saves it
for the CLI in `~/.config/rstratix/credentials.json` (mode 0600). Copy it somewhere
safe. On first start the node writes a one-time bootstrap token to
`/var/lib/rstratix/bootstrap.token`. `generate --token` uses it to create your token.
Revoke it afterwards, as the command tells you.

### Open the dashboard

```bash
rstratix dashboard open          # or browse to http://127.0.0.1:7480
```

Log in with the token from the previous step. The dashboard shows nodes, services,
queues, streams, consumers, logs, metrics, alerts and tokens, and can start, stop and
reconfigure services.

**Dashboard on a remote server?** It listens only on `127.0.0.1` by default. The safest
way to reach it is an SSH tunnel; you do not need to open any port:

```bash
ssh -L 7480:127.0.0.1:7480 user@your-server     # then browse to http://127.0.0.1:7480
```

### Send your first messages

```bash
export RSTRATIX_TOKEN='rsx_…'                    # the token from `generate --token`

rsxctl sub 'orders.>' &                           # live subscriber
rsxctl pub orders.eu.created '{"id":42}'

rsxctl stream create orders --subjects 'orders.>' --partitions 3     # durable, replayable
rsxctl stream read orders --from earliest

rsxctl queue create jobs --dlq jobs-dead --max-deliveries 5          # task queue with retries
rsxctl queue pub jobs '{"task":"resize","img":7}'
rsxctl queue consume jobs
```

Run `rsxctl --help` and `rstratix --help` to see every command.

### Use the cache

Any Redis client connects to the broker port. With authentication on, sign in with a
token that has the `cache_client` role (`rstratix token create --name app --role cache_client`):

```bash
redis-cli -p 7420 AUTH "$RSTRATIX_TOKEN"
redis-cli -p 7420 -a "$RSTRATIX_TOKEN" SET session:42 alice EX 3600
redis-cli -p 7420 -a "$RSTRATIX_TOKEN" GET session:42
curl -H "Authorization: Bearer $RSTRATIX_TOKEN" localhost:7480/api/v1/cache   # statistics
```

The [cache guide](docs/CACHE-GUIDE.md) has examples for Python, Node.js and Go, common
patterns (caching, sessions, rate limits, leaderboards, job queues, transactions), sizing
and troubleshooting.

## 4. Ports

| Port | Protocol | Used for | Default bind |
|---|---|---|---|
| **7420** | TCP (binary protocol, optional TLS) | clients and SDKs: publish, subscribe, streams, queues, consumer groups; `rsxctl`; Redis-protocol cache clients | `127.0.0.1` |
| **7480** | HTTP / WebSocket (optional TLS) | web dashboard `/`, REST management API `/api/v1/…`, health `/healthz`, Prometheus `/metrics` (with monitoring), WebSocket gateway `/ws`, node-to-node cluster RPC; `rstratix` CLI | `127.0.0.1` |
| 7421 | TCP | optional dedicated task-worker listener (`rstratix component install task-engine`) | off |

Every surface can have its own port and policy: `management_port`, `dashboard_port`,
`monitoring_port`, `logging_port`, `websocket_port`, `task_port` and `broker_port`. Each
has matching `_host`, `_allow` (IP allowlist) and `_tls` keys. Surfaces that share a
port share one listener. See [docs/ADMIN.md](docs/ADMIN.md#5-listeners-and-ports).

### Allowing other machines to connect

Everything binds to loopback until you change it. To accept clients from your network,
edit `/etc/rstratix/rstratix.conf`:

```ini
tcp_host  = 0.0.0.0          # client protocol (7420)
http_host = 0.0.0.0          # dashboard / API (7480); keep on 127.0.0.1 if you use SSH tunnels
auth_required = true         # default; exposed surfaces must require authentication
broker_allow = 10.0.0.0/8    # optional IP allowlist
```

Then apply the change and open the firewall:

```bash
sudo rstratix config validate && sudo rstratix restart
sudo ufw allow 7420/tcp                 # Ubuntu ufw
sudo firewall-cmd --permanent --add-port=7420/tcp && sudo firewall-cmd --reload   # RHEL/Fedora
```

The node **refuses to start** if a surface is exposed without authentication, an IP
allowlist or mutual TLS. This protects you from accidentally running an open broker on
the internet. For TLS set `tls_cert` and `tls_key` (and `tls_ca` +
`tls_verify_client=true` for mutual TLS).

## 5. Everyday commands

| Task | Command |
|---|---|
| start / stop / restart | `sudo rstratix start` · `stop` · `restart` (wraps `systemctl`) |
| apply config edits without restart | `sudo rstratix reload` |
| status and health | `rstratix status` · `rstratix health` |
| edit configuration (interactive, validated, backed up) | `sudo rstratix config` |
| logs | `rstratix logs --follow` · `journalctl -u rstratix -f` |
| tokens | `rstratix token list` · `rstratix generate --token --name ci --role operations --ttl 30d` · `rstratix token revoke ID` |
| users with passwords | `rstratix auth user add alice --role read_only` |
| queues and streams | `rstratix queue list` · `rstratix stream list` · `rstratix consumer list` |
| diagnose problems | `rstratix diagnostics` (each finding includes the cause and a fix) |
| capacity and limits | `rstratix resources` · `rstratix concurrency status` · `rstratix protection status` · `rstratix config set concurrency.max_connections 200000` |
| connect the CLI to another node | `rstratix login --server http://host:7480 --token -` |
| turn optional features on/off | `rstratix component list` · `sudo rstratix component install monitoring` |

## 6. Profiles and configuration

The package starts with the lightweight **minimal** profile: broker, task queues,
storage, management API and dashboard, all on loopback. An idle node uses about
**14 MiB of RAM and 8 threads**. Choose another profile in `/etc/rstratix/rstratix.conf`
(`profile = …`):

| Profile | Use it for |
|---|---|
| `minimal` | small servers and development (default) |
| `standard` | adds metrics, alerting and pipelines, using all CPU cores |
| `full` | every feature on |
| `cluster` / `production` | multi-node deployments (binds `0.0.0.0`, auth required, needs `cluster_secret`) |
| `management` | a dedicated management node without client traffic |

Settings are read in this order, later ones winning:

1. profile;
2. `/etc/rstratix/rstratix.conf`;
3. `/etc/rstratix/conf.d/*.conf`;
4. `RSTRATIX_*` environment variables;
5. command-line flags.

`rstratixd --help` lists every key. Limits default to `0` (unlimited).

## 7. Files and directories

| Path | Content |
|---|---|
| `/etc/rstratix/rstratix.conf` | main configuration (kept on upgrade) |
| `/etc/rstratix/conf.d/` | drop-ins (`50-dashboard.conf`, plus one per optional package) |
| `/var/lib/rstratix/` | message data, tokens, bootstrap token |
| `/var/log/rstratix/` | log files (with the logging package; otherwise journald) |
| `~/.config/rstratix/credentials.json` | your CLI login (mode 0600) |
| `/usr/share/rstratix/dashboard/` | dashboard page |

## 8. Troubleshooting

| Symptom | Fix |
|---|---|
| `rstratix start` fails | `rstratix diagnostics` and `journalctl -u rstratix -n 50`; `rstratixd --check-config --config=/etc/rstratix/rstratix.conf` validates without starting |
| `address already in use` | another program uses 7420/7480: `sudo ss -ltnp \| grep -E '7420\|7480'`, then set `tcp_port` / `http_port` |
| `401 unauthenticated` in CLI or dashboard | run `rstratix generate --token` or `rstratix login`; check the token has not expired (`rstratix whoami`) |
| `403 forbidden` | the token's role lacks the capability; create one with the right `--role` |
| clients on other machines cannot connect | `tcp_host` is still `127.0.0.1`, or the firewall blocks 7420 (see [Ports](#4-ports)) |
| node refuses config: "exposed without authentication" | keep `auth_required = true`, or add an `_allow` list or mutual TLS |
| apt: `Notice: Download is performed unsandboxed as root ... couldn't be accessed by user '_apt'` | harmless: the `.deb` is in a folder (such as your home) that apt's `_apt` user cannot read, so apt read it as root. The installation is not affected. To avoid the notice, install from `/tmp` |
| apt: `libc6 (>= 2.38)` not satisfiable | the distribution is too old: use a newer one or build from source |
| lost the admin token | any other `super_admin` token can create a new one. If no active `super_admin` token is left (all revoked or expired), `sudo rstratix restart` writes a fresh one-time `/var/lib/rstratix/bootstrap.token`; then run `generate --token` again |

## 9. Upgrade and uninstall

```bash
sudo apt install ./rstratix_<new-version>_amd64.deb    # upgrade: data, tokens and settings are kept
sudo apt remove rstratix                               # remove program, keep config + data
sudo apt purge rstratix                                # remove everything, including ALL message data
sudo rstratix uninstall [--purge]                      # for tarball installs (asks before deleting)
```

An upgrade restarts a running node so that it runs the new version, and leaves a stopped
node stopped. A changed `/etc/rstratix/rstratix.conf` is kept (apt asks whether to replace
it); an unchanged one is replaced by the new default. For tarball installs, run
`sudo ./bin/rstratix install` from the new tarball: it replaces the binaries, keeps the
existing configuration and restarts a running node.

## 10. Docker and Kubernetes (optional)

```bash
docker compose -f deploy/docker/docker-compose.yml up --build   # RStratix + Prometheus + Grafana
helm install rstratix deploy/helm/rstratix                      # Kubernetes
```

The container publishes 7420 and 7480. See [docs/OPERATIONS.md](docs/OPERATIONS.md).

## 11. Build from source

Needs a C++23 compiler (GCC 14+), CMake 3.25+, Ninja and OpenSSL 3 headers. Boost 1.83+
is used when installed; otherwise it is downloaded automatically.

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
ctest --test-dir build -j4                  # all tests, in four parts
./build/rstratixd --profile=full --data_dir=./data
```

Building release packages (the `.deb` files and the tarball in `dist/`):

```bash
cmake -S . -B build-pkg -G Ninja -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX=/usr \
      -DRSTRATIX_STATIC_LIBSTDCXX=ON -DRSTRATIX_BUILD_TESTS=OFF
cmake --build build-pkg && (cd build-pkg && cpack)
cmake --build build-pkg --target binary-tarball
```

## Components

| Binary / library | Purpose |
|---|---|
| `rstratixd` | broker daemon (includes the web dashboard) |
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
| [docs/OPERATIONS.md](docs/OPERATIONS.md) | configuration, security, OpenID Connect login, encryption, compression, tiered storage, deployment (Docker/Kubernetes), monitoring, backup, tuning |
| [docs/API.md](docs/API.md) | HTTP REST API, WebSocket gateway, admin operations |
| [docs/PROTOCOL.md](docs/PROTOCOL.md) | binary wire protocol specification (port 7420) |
| [docs/CACHE-GUIDE.md](docs/CACHE-GUIDE.md) | using the cache: connecting from applications, common patterns, transactions, sizing, monitoring, troubleshooting, what is not supported |
| [docs/CACHE.md](docs/CACHE.md) | the cache reference: Redis commands, expiry, eviction policies, memory limit, permissions, HTTP API, metrics, design, performance |
| [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) | system design, threading, storage, networking, clustering and replication design |
| [docs/FEATURES.md](docs/FEATURES.md) | feature comparison with the five reference platforms, feature-to-module map, status |
| [docs/PLUGINS.md](docs/PLUGINS.md) | extending RStratix: strategies, storage backends, auth providers, processors |
| [docs/TESTING.md](docs/TESTING.md) | test suites, fault injection, benchmarks |
| [docs/SCALING.md](docs/SCALING.md) | automatic resource limits, overload protection, autoscaling, consumer-scaling advice, sizing |
| [docs/benchmarks/comparison.md](docs/benchmarks/comparison.md) | every broker comparison, durability classes, limits, and which RStratix version each benchmark measured |
| [docs/benchmarks/cache.md](docs/benchmarks/cache.md) | (0.12.0) the cache against 0.11.0: strings, collections, eviction under a memory limit, authenticated clients; Redis 8.12 as a reference |
| [docs/benchmarks/application.md](docs/benchmarks/application.md) | (0.11.0) a web-crawling service on RStratix vs its old Kafka + NATS + Redis stack: events, jobs, cache, CPU, memory |
| [docs/benchmarks/improvements.md](docs/benchmarks/improvements.md) | release-to-release throughput changes (0.6 → 0.7, 0.8 → 0.9) and what 0.10 / 0.11 change |
| [docs/benchmarks/reliability.md](docs/benchmarks/reliability.md) | (0.6.0) crash, disk-full, fault injection, cluster partitions, soaks |
| [docs/benchmarks/connections.md](docs/benchmarks/connections.md) | (0.3.0) measured 10k → 1,000,000 concurrent connections: memory, CPU, latency |
| [docs/benchmarks/brokers.md](docs/benchmarks/brokers.md) | (0.5.0) RStratix vs Kafka vs Redpanda vs NATS: throughput, latency, CPU, memory |
| [docs/benchmarks/scale.md](docs/benchmarks/scale.md) | (0.5.0) 10M and 100M queued jobs, 100–1,000 producers and consumers, long-running soak |
| [docs/benchmarks/multi-node-aws.md](docs/benchmarks/multi-node-aws.md) | (0.14.0, against 0.13.0) three machines in three AWS zones: partitions, power loss, wiped replica, mutual TLS, soak, cluster control plane; six problems found and fixed |
| [docs/benchmarks/replication.md](docs/benchmarks/replication.md) | (0.5.0) replicated queues: throughput, commit latency, failover, quorum loss, resync with 1M–100M-job backlogs |
| [docs/CONNECTORS.md](docs/CONNECTORS.md) | `rstratix-connect`: files into streams, streams to HTTP receivers, windows and joins, writing further kinds |
| [docs/TENANTS.md](docs/TENANTS.md) | tenants: namespace confinement, quotas (soft/hard), fairness, administration |
| [docs/SCHEMAS.md](docs/SCHEMAS.md) | schema registry: JSON Schema, versions, compatibility, broker and client validation, cost |
| [docs/PRODUCTION-READINESS.md](docs/PRODUCTION-READINESS.md) | what is ready, what is not, gaps by risk with acceptance criteria |
| [docs/KAFKA.md](docs/KAFKA.md) | Kafka clients: supported APIs and versions, guarantees, differences from Kafka |
| [docs/ECOSYSTEM.md](docs/ECOSYSTEM.md) | client SDK plan (C ABI for other languages) and wire compatibility |
| [docs/FEDERATION.md](docs/FEDERATION.md) | links between brokers: a standby cluster, stream mirroring and sourcing, queue shoveling, loop prevention, monitoring |
| [docs/REPLICATION.md](docs/REPLICATION.md) | replicated queues and streams: setup, TLS between replicas, which nodes hold a copy, spare nodes, mixed versions, limits |
| [docs/FEATURE-AUDIT.md](docs/FEATURE-AUDIT.md) | code-checked status of every planned feature and the milestone roadmap |
| [docs/COMPETITIVE-GAPS.md](docs/COMPETITIVE-GAPS.md) | comparison with Kafka, Redpanda, NATS JetStream, RabbitMQ, Pulsar, Redis and Valkey: what is missing, what was closed, measured speed |
| [docs/ENGINEERING.md](docs/ENGINEERING.md) | language strategy, blocking-I/O audit, group commit, execution pools, CRC32C and Fortran kernels, measured results |
| [docs/AUDIT.md](docs/AUDIT.md) | defects found and fixed, what v0.2 added, what is still missing |
| [docs/ROADMAP.md](docs/ROADMAP.md) | implementation phases |

## Design principles

- **Secure by default.** Everything binds to loopback, authentication is required, and
  the node refuses to expose an unauthenticated surface.
- **Lightweight.** One process, about 14 MiB idle. Optional features cost nothing
  unless installed.
- **Configurable, not restrictive.** Every limit is a setting, and `0` means unlimited.
- **Pluggable.** Partitioners, assignors, retry/backoff, queue dispatch, processors,
  storage backends and auth providers are named strategies, replaceable in-process or
  through `dlopen` plugins.
- **No lock-in.** No external services are required; Prometheus and Grafana are optional.

## License

RStratix is licensed under the [Apache License, Version 2.0](LICENSE). See [NOTICE](NOTICE).
