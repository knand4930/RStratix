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
- `io_uring` and `O_DIRECT`: measured, no gain for appends
  ([ENGINEERING.md](ENGINEERING.md#9-storage-and-processor-features-measured)).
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

## Phase 4: replication and HA (queues done; streams in progress)

Done (v0.5):

- **Raft core** (`src/raft/raft.cpp`):
  - leader election with pre-vote, check-quorum and a leader lease, so a stale leader
    stops accepting writes;
  - majority commit of current-term entries;
  - batched, pipelined replication with fast conflict back-tracking;
  - one-at-a-time membership changes, snapshots and leadership transfer.
- **Durable Raft log, authenticated replication transport and group driver**
  (`src/raft/{storage,transport,group}.cpp`):
  - one fsync per batch of proposals;
  - coalesced network writes;
  - an HMAC-authenticated connection hello;
  - automatic compaction and snapshot install;
  - election, failover and commit-latency metrics.
- **Tests:**
  - deterministic simulation with message loss, reordering, partitions and crash/restart,
    checking election safety and state-machine safety after every step;
  - networked 3/4-node clusters on real disks: leader crash, failover, full restart,
    torn log tails, authentication, snapshot catch-up, adding a voter.

- **Replicated queues** (`src/node/replication.cpp`, v0.5):
  - a metadata group creates and deletes replicated queues on every replica;
  - one Raft group per queue replicates publishes and settlements (acks, expiry,
    dead-lettering), applied identically on every replica;
  - only the leader dispatches, and in-flight jobs are redelivered after a failover;
  - `not_leader` errors carry the leader's client address;
  - `replication.status` and `queue.info` show the role, leader, commit and lag;
  - snapshot install for lagging replicas;
  - the leader sends to followers before its own fsync.
- **v0.6:** mutual TLS between replicas with per-node certificate
  identity; manifest snapshots with chunked resynchronization (bounded memory, from any
  up-to-date replica); replicated retry state; safe rejoin after disk loss; leadership
  transfer. Tested with 1M, 10M and 100M-job backlogs and wiped followers.
- **v0.7 (performance):** large payloads read in place, written without a copy and shared
  across subscribers; per-partition stream appends; cheaper `fsync=always` through
  write-ahead zeroing; host memory shortage slows producers instead of refusing them
  ([benchmarks/improvements.md](benchmarks/improvements.md)).
- **v0.8 (installation):** package upgrades restart a running node; the tarball installer
  replaces running binaries safely and installs its bundled jemalloc. Next: rerun the
  24-hour soaks on 0.8.
- **v0.9 (flow control):** slow subscribers hold publishers back for up to
  `subscriber_backpressure_ms` instead of being disconnected during bursts; outbound buffers
  are reused while a connection is busy; the dashboard signs in with an HttpOnly session
  cookie (idle and absolute expiry, ended by token revocation, listed and ended by
  administrators). Next: rerun the 24-hour soaks on 0.9.
- **Multi-process tests** (`rstratix-repltest`): leader SIGKILL under load, rejoin and
  convergence, loss of quorum (writes refused), majority restored.
  See [REPLICATION.md](REPLICATION.md).
- **v0.14 (replication on separate machines):**
  - tested on three machines in three AWS zones (2026-12-22): network partitions, power
    loss, a wiped replica, mutual TLS, a 30-minute soak and the cluster control plane, with
    nothing acknowledged lost ([benchmarks/multi-node-aws.md](benchmarks/multi-node-aws.md));
  - acks with `multiple` on replicated queues settle every job up to the tag;
  - Raft links detect a dead peer in about 2 s (keepalive, `TCP_USER_TIMEOUT`) and
    reconnect with at most 500 ms backoff; check-quorum runs on every tick;
  - the client bounds its connect and detects a dead server (`dead_peer_timeout`);
  - the config check warns about a cluster node with HTTP on loopback;
  - `rstratix-chaostest --remote` with the power-loss, bench and resync scenarios;
  - version tags with a GitHub Release per version.
- **v0.15 (stream append concurrency):**
  - deduplicated stream publishes no longer take a stream-wide lock: message ids are
    claimed in a 16-way sharded window while their message is written;
  - a message id repeated inside one batch is stored once;
  - next: benchmark it against 0.14.0 on an idle machine.
- **v0.17 (replicated streams, Kafka, transactions on a cluster, faster flushes; 0.16 was not released):**
  - replicated streams: one Raft group per stream, with offsets, consumer-group offsets and
    producer state; failover and resynchronization ([REPLICATION.md](REPLICATION.md));
  - `ClusterClient` in the C++ client: reconnects, finds the leader, restores consumers;
  - producer sequences and `stream.producers` / `stream.lookup`: exactly-once publishing
    beyond the deduplication window;
  - `ordered_publish`: a refused publish cannot leave a hole;
  - the binary protocol over QUIC, and publish-only UDP datagrams
    ([PROTOCOL.md](PROTOCOL.md#quic));
  - tenant quotas for memory and delivery rate; quotas now also hold for HTTP, WebSocket and
    UDP publishes, which used to pass unlimited ([TENANTS.md](TENANTS.md));
  - prefetch that adapts to the consumer (`prefetch_target_ms`);
  - a second storage tier for old segments ([OPERATIONS.md](OPERATIONS.md#tiered-storage));
  - replicated streams and replica changes tested on separate machines;
  - state files survive a power loss at any moment;
  - Kafka transactions on a cluster ([KAFKA.md](KAFKA.md#transactions-in-a-cluster));
  - several leaders for one stream, and `publish_txn` on replicated streams and queues
    ([REPLICATION.md](REPLICATION.md#several-leaders-for-one-stream));
  - producers that size their batches by the measured delay
    ([SCALING.md](SCALING.md#6-producers-that-size-their-batches));
  - replicated writes wait about a third as long for the disk
    ([ENGINEERING.md](ENGINEERING.md#9-storage-and-processor-features-measured));
  - Kafka Streams with exactly-once processing (`OffsetFetch` 6 and 7), and KafkaJS while
    other clients create topics;
  - messages and acknowledgements that wait for others (`linger`, C++ client)
    ([SCALING.md](SCALING.md#letting-messages-wait-for-others));
  - fix: a commit of a Kafka transaction could crash the server, rarely;
  - the cache runs with one thread, with several, or chooses itself
    ([CACHE.md](CACHE.md));
  - dead letters stay in their queue until the target has stored them, also on another node
    ([REPLICATION.md](REPLICATION.md#dead-letters)); before, a leader change could lose them;
  - a login whose tenant the node does not know is refused ([TENANTS.md](TENANTS.md#model));
  - new TLS certificates without a restart ([OPERATIONS.md](OPERATIONS.md));
  - the Kafka protocol with groups, transactions and SCRAM ([KAFKA.md](KAFKA.md)); connectors, windows and
    joins ([CONNECTORS.md](CONNECTORS.md)); backup and restore; trace export;
  - any free thread flushes the next file, streams write on while a flush runs, and zeros are written
    ahead only while they pay ([ENGINEERING.md](ENGINEERING.md#flushes-that-share-the-threads));
  - network threads rest at low load (`io_threads_min`); small cache collections need less memory;
  - fix: a read could fail while retention deleted its segment (tiered storage);
  - fix: a consumer could start from offsets that an open transaction was about to replace;
  - transactions no longer share one lock and leave no header on messages; stream counters
    survive restarts; `--version`; documentation in the release tarball.
- **v0.18 (exchanges, tenants and schemas shared by the cluster; replicated queues over HTTP):**
  - `queue.update` and `queue.purge` on replicated queues
    ([REPLICATION.md](REPLICATION.md#change-or-empty-a-queue)); `rsxctl queue update`;
  - exchanges that lead to replicated queues and streams, over TCP, QUIC, HTTP and UDP
    ([REPLICATION.md](REPLICATION.md#exchanges-that-lead-to-replicated-queues-and-streams));
  - exchanges and bindings declared once for the whole cluster ([REPLICATION.md](REPLICATION.md#shared-exchanges)),
    and tenants and schemas too ([REPLICATION.md](REPLICATION.md#shared-tenants-and-schemas));
  - replicated queues over HTTP: publishing on every node
    ([REPLICATION.md](REPLICATION.md#replicated-queues-over-http-and-websocket)); federation into them;
  - fix: jobs of a replicated queue that were acknowledged over HTTP or WebSocket, or dropped with
    `term` over any protocol, came back after a failover;
  - fix: over HTTP and WebSocket, nodes that do not lead a replicated queue handed out its jobs too;
  - fix: over HTTP and WebSocket, only the first shard of a queue with several was read;
  - fix: with alternate exchanges, a dead letter could also reach a queue it was not meant for;
    one with two ways to the same deduplicating queue was never delivered;
  - fix: closing a C++ client dropped acks it had been given just before, so finished jobs were
    done again;
  - fix: a client that sent small requests without a pause could keep its thread: other clients of
    that thread waited for seconds, and `cache_threading = auto` added no threads;
  - fix: a background service that crashed in the moment of its start was shown as running and never
    restarted;
  - a node that starts or stops refuses what it cannot answer for the cluster
    ([REPLICATION.md](REPLICATION.md#while-a-node-starts-or-stops));
  - fix: publishing to an exchange whose destinations all refuse the message is an error (it was
    answered as if nothing had matched);
  - fix: after a leader change, a node that came back could count as missing the whole log, and all
    producers were slowed for 10 to 20 s;
  - fix: the downloaded `.deb` did not ask for `adduser`, so it did not install on minimal systems and
    in containers that lack it;
  - leaderships shared between the nodes: `rsxctl replicas rebalance`, `replication_balance_leaders`.
- **After v0.18.0 (0.19, not released yet):**
  - fix: a broker that was stopped without ending its process kept the file of its transaction log
    open. The server ends with its process, so only programs that embed the broker were affected.
  - fix: the overload protection counted the pages of mapped segment files as memory of the node. Reading much
    stored data could slow producers down or refuse them, although the system can take those pages back at any time.
    Now only the node's own memory counts, shown as `own_memory_bytes` next to `rss_bytes`. 0.18.0 has this fault;
  - replicas agree on a feature level; an entry that a node does not know stops the group instead of
    being skipped ([REPLICATION.md](REPLICATION.md#mixed-versions));
  - a spare node takes the place of a replica that stays down: `replication_spare`,
    `replication_replace_after_ms`, off by default ([REPLICATION.md](REPLICATION.md#let-a-spare-node-replace-a-dead-one));
  - backup of a running node, incremental, also as the start of a new cluster: `rstratix backup start`
    ([OPERATIONS.md](OPERATIONS.md#backup-and-recovery));
  - replicated messages from 1 KiB are written once per node instead of twice: about twice the speed for batches of
    4 KiB messages where the disk is the limit ([ENGINEERING.md](ENGINEERING.md#large-messages-are-written-once));
  - queues, streams and Kafka topics with fewer copies than the cluster has nodes, spread over zones and moved while in
    use: `rsxctl replicas place`, `replication_zone`, `kafka_topic_replicas`
    ([REPLICATION.md](REPLICATION.md#which-nodes-hold-a-copy));
  - a second cluster follows the streams of the first and can take over ([FEDERATION.md](FEDERATION.md#a-standby-cluster-mirror-mode));
  - login with OpenID Connect tokens on every protocol, `OAUTHBEARER` for Kafka clients
    ([OPERATIONS.md](OPERATIONS.md#login-through-openid-connect));
  - encryption of stored data with AES-256-GCM, with keys that change while the node runs
    ([OPERATIONS.md](OPERATIONS.md#encryption-at-rest));
  - compression of closed stream segments, `storage_compression = lz4`, off by default
    ([OPERATIONS.md](OPERATIONS.md#compression));
  - snapshots of the cache, so that it is warm after a restart ([CACHE.md](CACHE.md#snapshots));
  - **security fix:** with one surface set to `required` but neither `auth_required` nor `auth_file`, a node accepted
    everyone as administrator. Until 0.18.0, also set `auth_required = true`;
  - **security fix:** on a cluster, a tenant's user with a strong role could leave the tenant by sending a request
    through another node (`?node=`).

Next:

- 24-hour runs with replicated streams, Kafka transactions and tiering (those with queues
  [passed](benchmarks/reliability.md#passed-0180)).
- Faster replicated queues and streams when every message is flushed first: Redpanda is 19 to 113 % ahead
  ([measured](benchmarks/comparison.md#three-copies-on-three-machines-2026-12-30)). Candidates: go on while a flush runs, write small batches
  once, give workers new jobs before their acknowledgements are on a majority.
- Fewer, larger flushes for queues with many shards, `fsync=always` and large messages ([why](benchmarks/comparison.md#more-shards)).
- Queues that remember the ids of finished jobs across a restart ([API.md](API.md#configuration-objects)).
- Subject capture on replicated streams.
- Ack levels `leader` and `quorum`.
- The full ordered roadmap is in [FEATURE-AUDIT.md](FEATURE-AUDIT.md).
- Dashboard view of groups and lag.
- More fault injection: network partitions between processes, disk failure.

## Cache (v0.10 to v0.12)
- Done: in-memory key-value engine with the Redis protocol (RESP2/RESP3) on the broker
  port and an HTTP API; strings and counters, TTL with lazy and active expiry, a memory
  limit with eight eviction policies, capabilities `cache.read` / `cache.write` /
  `cache.admin`, tenant key prefixes, metrics and a dashboard view ([CACHE.md](CACHE.md)).
- Done: hashes, lists, sets and sorted sets with compact encodings; `RENAME`, `COPY`,
  `OBJECT ENCODING`.
- Done: atomic transactions (`MULTI` / `EXEC` / `DISCARD` / `WATCH`), blocking pops
  (`BLPOP`, `BRPOP`, `BLMOVE`, `BRPOPLPUSH`, `BLMPOP`, `BZPOPMIN`, `BZPOPMAX`,
  `BZMPOP`), sorted-set algebra (`ZUNION` / `ZINTER` / `ZDIFF` and `*STORE`,
  `ZINTERCARD`), lexicographic ranges, `ZRANGESTORE`, `LMPOP` / `ZMPOP`, bitmaps
  (`SETBIT`, `GETBIT`, `BITCOUNT`, `BITPOS`); a user guide ([CACHE-GUIDE.md](CACHE-GUIDE.md)).
- Done (v0.13): Pub/Sub on the cache connection (`PUBLISH`, `SUBSCRIBE`, `PSUBSCRIBE`,
  `SPUBLISH` / `SSUBSCRIBE`, `PUBSUB`; RESP3 pushes), HyperLogLog (`PFADD` / `PFCOUNT` /
  `PFMERGE`, Redis's value format), geospatial (`GEOADD`, `GEOSEARCH`, `GEORADIUS` and
  the rest), `BITOP`, `BITFIELD` / `BITFIELD_RO`, `SORT` / `SORT_RO`, `LCS`.
- In 0.19 (not released yet): snapshots for warm restarts, off by default
  ([CACHE.md](CACHE.md#snapshots)). Next: a warm standby copy; cache Pub/Sub bridged to subjects and
  forwarded between cluster members; sparse HyperLogLogs for small sets.
- Done (v0.12): cache connections on their own event loops (one per core,
  `cache_io_threads`), with no coroutine switch per request and per-thread counters; a
  per-shard entry allocator that keeps memory near the limit under eviction; permission
  checks resolved once per connection. 1.6–2.0× the throughput of 0.11.0 across strings,
  collections, eviction and authenticated clients. See
  [benchmarks/cache.md](benchmarks/cache.md).
- Next: longer eviction soaks (hours, not seconds) to confirm memory stays flat; tail
  latency with 2,000+ clients.

## Phase 5: transactions and exactly-once
- Done (v0.5): atomic publish to several streams and queues (`publish_txn`), crash-safe
  through a transaction log; recovery re-applies the missing part of a committed
  transaction.
- Done (v0.17): Kafka transactions with epochs and consumer offsets, on one node and on a
  cluster (replicated coordinator).
- Done (v0.17): `publish_txn` on replicated streams and queues.
- Next: read isolation for `publish_txn`.

## Phase 6: interoperability and ecosystem
- Done: Kafka wire protocol ([KAFKA.md](KAFKA.md)).
- Protocol gateways onto the same core: AMQP 0-9-1 and 1.0, NATS
  client protocol, MQTT 3.1.1 / 5, STOMP.
- Cross-cluster mirrors and sources, active-active geo-replication.
- Stateful processing beyond windows, joins and look-ups (0.17): session windows, state larger
  than memory; WASM processors.
- KV and object-store APIs on compacted streams.
- SDKs: Go, Java, Python, Rust, TypeScript.
- More connectors for the framework of 0.17 ([CONNECTORS.md](CONNECTORS.md)): databases, object
  stores, rotated log files.
