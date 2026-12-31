# RStratix architecture

Audience: engineers operating, extending or reviewing the broker. Each section says
what is implemented, and names what is only planned.

## 1. System overview

```
             clients: C++ SDK · rsxctl · HTTP · WebSocket · Kafka clients · (planned: AMQP/NATS/MQTT)
                    │                       │
     ┌──────────────▼─────────┐  ┌──────────▼────────────────────────┐
     │ net::TcpServer         │  │ http::HttpServer (Beast)           │
     │ binary protocol, TLS,  │  │ REST admin, publish/consume, /ws,  │
     │ rate limit, backpressure│ │ /metrics, /healthz, dashboard      │
     └──────────────┬─────────┘  └──────────┬────────────────────────┘
                    │  authn: auth::AuthProvider · authz: Principal (RBAC)
                    ▼                       ▼
     ┌──────────────────────────────────────────────────────────────────┐
     │ Broker (routing core)              admin_call(): one management  │
     │  SubscriptionIndex  ── core pub/sub, queue groups, request/reply │
     │  capture index      ── subject → streams / queues                │
     │  Exchanges          ── direct/topic/fanout/headers/consistent-hash│
     │  Streams ─ partitions ─ PartitionStore (file | memory | plugin)  │
     │  Queues  ─ ready/delayed/in-flight state ─ WAL + ack journal     │
     │  GroupCoordinator   ── membership, cooperative assignment, offsets│
     │  Pipelines          ── processor chains on stream tails           │
     │  MetaStore          ── durable metadata journal                  │
     │  tick thread (timers, fsync, retention) · processing thread      │
     └──────────────────────────────────────────────────────────────────┘
                    │
              data_dir/  streams/<name>/<partition>/*.log|.idx
                         queues/<name>/messages/*.log, acks.wal
                         meta/journal
```

### Mapping to the requested engines

| Requested engine | Module | Notes |
|---|---|---|
| Core Broker Engine | `broker/broker.*` | single routing core for all models |
| Task Distribution Engine | `broker/queue.*`, dispatch strategies | push (prefetch) + pull |
| Message Routing Engine | `broker/subscription_index.*`, `broker/exchange.*`, `broker/subject.*` | |
| Stream Processing Engine | `broker/pipeline.*` + processing thread | stateless operators; windows, joins and look-ups in `rstratix-connect` ([CONNECTORS.md](CONNECTORS.md)) |
| Persistent Storage Engine | `storage/segment.*`, `storage/log.*`, `storage/partition_store.*` | |
| Replication Engine | `raft/*`, `node/replication.*` | one Raft group per replicated queue, one or more per stream (§6) |
| Cluster Coordination Engine | `node/cluster.*`, metadata group in `node/replication.*` | membership, placement, feature level (§6) |
| Consumer Management Engine | `broker/consumer_group.*`, queue consumers | |
| Transaction Management Engine | `node/transactions.*`, `kafka/cluster_transactions.*` | one node and cluster (§6.5) |
| Authentication & Authorization Engine | `auth/auth.*` | |
| Monitoring & Observability Engine | `common/metrics.*`, `common/log.*` (audit), `ops/trace.*` | spans for requests and publishes; none yet for delivery and replication |
| Management API | `broker/admin.*` + HTTP routes + `ADMIN` op | |
| CLI | `src/cli/rsxctl.cpp` | |
| Web Dashboard | `src/http/dashboard.cpp` | |

The engines are separate libraries/modules linked into one process
(`rstratix_core`, `rstratix_server_lib`, `rstratix_client`). They talk to each other
only through the interfaces listed above. The broker itself has no knowledge of
transports.

## 2. Threading and concurrency

| Thread(s) | Work |
|---|---|
| I/O pool (`io_threads`, optionally pinned with `cpu_affinity`) | Asio `io_context`; every connection runs C++20 coroutines on its own strand. Threads the load does not need are parked (`io_threads_min`, [why](ENGINEERING.md#network-threads-that-rest)) |
| tick thread (`tick_interval_ms`) | queue timers (delays, ack-wait expiry, TTL), interval fsync, retention, compaction, group session expiry, queue auto-delete/expiry |
| processing thread | pipelines; woken by stream append hooks |

- **Hot path.** A publish is decoded on the connection strand and runs synchronously
  through the broker. The subscription trie takes a shared lock with a per-subject match
  cache. Each stream partition has its own lock (single writer, concurrent readers), and
  each queue has its own mutex.
- **Callbacks never run under a lock.** A queue collects deliveries and dead-letters
  while holding its mutex and runs them after unlocking. That is why a consumer can ack
  from inside its delivery callback, and why a queue can dead-letter into itself or into
  a DLQ that dead-letters back.
- **Outbound path.** Frames for a connection are appended to one per-connection buffer.
  A single writer coroutine swaps that buffer and writes it with one syscall per wake-up,
  so bursts are coalesced. The buffer is bounded by `max_pending_bytes`. A subscriber
  more than half full makes the publishing connection stop reading until it has drained
  to a quarter (`subscriber_backpressure_ms`, default 2 s); one that has not drained by
  then is no longer waited for. When a slow consumer hits the bound, the connection is
  disconnected, or its core messages are dropped (`slow_consumer_policy`). Busy
  connections keep their buffers; idle ones release them after one second.
- **Hot-path limits are atomics.** Runtime limits are cached in atomics and refreshed
  every second, so dynamic configuration changes apply without restarting and without
  taking the config mutex on the hot path.
- **Lock order.** Broker registry lock → object lock. The group coordinator may call the
  broker's partition lookup, so the broker never calls the coordinator while holding its
  registry lock.

## 3. Storage architecture (implemented)

### 3.1 Partition log (write-ahead log)

Every stream partition and every durable queue is a segmented append-only log:

```
<dir>/00000000000000000000.log   active or sealed segment, named by base offset
<dir>/00000000000000000000.idx   sparse index, written when the segment is sealed
```

Record framing: `[u32 body_len][u32 crc32c(body)][body]`. The body is the compact
message encoding (`flags, offset, timestamp, subject, [key], [headers], [reply],
[msg_id], [deliver_at], [expires_at], [priority], payload`, varint-packed). CRC-32C uses
the SSE4.2 instruction when the CPU has it.

- **Appends.** A batch is framed into one buffer and written with a single positional
  `pwrite` at the segment end, then indexed every `index_interval_bytes`. Segments roll
  at `segment_bytes`.
- **Changing segments.** A full segment is flushed and indexed by a sync thread while appends go
  on in the next one; at most two wait like this. A marker file, `<base>.rolling`, exists until
  the full segment is on disk.
- **Durability.** `fsync=always` calls `fdatasync` before acknowledging. `interval` starts one every
  `fsync_interval_ms` from the tick thread. If producers are faster than the disk, they wait once
  one segment (at most 256 MiB) is not flushed. `never`
  leaves flushing to the OS. Each stream and queue can override the policy.
- **Reads.** Sealed segments are `mmap`ed read-only (`MADV_SEQUENTIAL`); the active
  segment is read with `pread`. A read seeks through the sparse index, then scans a
  `read_chunk_bytes` chunk and verifies every record's CRC.
- **Crash recovery.** On open, the last segment is always rescanned. A torn or corrupt
  tail is truncated at the last intact record. Sealed segments trust their `.idx` only if
  its CRC and the recorded log size both match; otherwise they are rescanned.
  If a power failure took the end of a segment that still had its marker, the segments after it
  are renamed to `.log.lost`: a log never has a gap, and nothing in them had been reported as
  flushed. Interrupted index writes or compactions (`*.tmp`, `*.cleaned`) are removed. The
  SIGKILL test in `tests/test_fault.cpp` checks that no acknowledged append is lost.
- **Retention.** By bytes, by age, by message count (`max_msgs`), by consumer interest
  (`retention=interest` truncates below the slowest committed group offset), or by
  explicit purge. Only whole sealed segments are deleted; the logical start offset can
  sit in the middle of a segment.
- **Compaction (`compact=true`).** Kafka-style: keeps the newest record per key in sealed
  segments. Offsets are preserved, never reused. Segments are rewritten to
  `.log.cleaned`, fsynced and renamed into place.
- **Tiering (`tier_after_ms`, `tier_after_bytes`).** Full segments are copied to `tier_dir`,
  synced, read back, recorded in `tiered.json`, and only then deleted locally. Reads of
  sealed segments do not hold the partition's lock, so a slow second volume does not hold up
  writers.
- **Compression and encryption (since 0.19, both off by default).** Closed segments of streams can be rewritten with
  LZ4 ([how](OPERATIONS.md#compression)); stored messages can be encrypted with AES-256-GCM
  ([how](OPERATIONS.md#encryption-at-rest)). Offsets stay the same, and files with and without them can lie side by side.
- **Integrity checks.** `verify` (API/CLI) rescans every segment, checks CRCs and offset
  monotonicity, and reports errors.
- **Pluggable.** Storage sits behind `storage::PartitionStore`. `memory` gives
  non-persistent streams, and plugins can add backends (for example an object
  store).

### 3.2 Durable queues

A queue's messages go into its own partition log (sequence number = offset). Removals
(ack, term, expiry, dead-letter, drop) go into `acks.wal` as `[u64 seq][u32 crc]`
records. A batch of acknowledgements is one write, with neighbours merged into one range record.
With `fsync=always` the journal keeps 256 KiB of zeros ahead, as the log does. Recovery replays the log, skips removed sequence numbers and restores
everything else as ready (or delayed, if `deliver_at` is still in the future). Periodic
compaction truncates the log below the lowest live sequence and rewrites the ack
journal. In `lazy` mode only metadata stays in RAM; payloads are read back from the log
on dispatch.

### 3.3 Metadata

`data_dir/meta/journal` is a CRC-framed JSON journal of streams, queues, exchanges,
bindings, pipelines (with checkpoints) and consumer-group offsets. It is replayed at
startup, and a torn tail is truncated. It is compacted into a snapshot at startup, at
shutdown and every 100k entries (write temp file → fsync → rename → fsync directory).

## 4. Networking and communication (implemented)

| Interface | Transport | Use |
|---|---|---|
| Binary protocol ([PROTOCOL.md](PROTOCOL.md)) | TCP, optional TLS/mTLS | SDK and CLI; all messaging operations; `ADMIN` op |
| HTTP/1.1 REST ([API.md](API.md)) | Beast, keep-alive | management, publish, fetch, pull and ack |
| WebSocket `/ws` | Beast | JSON pub/sub, queue consumption, fetch, admin |
| `/metrics`, `/healthz`, `/readyz` | HTTP | Prometheus scraping, probes |

**Flow control and backpressure:**

- Queue push consumers use credit-based flow control: `prefetch` is the window, and acks
  return credit.
- Stream consumers pull, with long-poll `wait_ms`.
- Publishers are paced by an optional per-connection token bucket (`publish_rate`,
  `publish_burst`). When the bucket is empty, the server stops reading from that socket,
  so TCP pushes back on the producer.
- Slow consumers are bounded by `max_pending_bytes`.
- Until a client authenticates, frames are capped at 64 KB. After that the cap follows
  `max_payload` (0 = unlimited).

**Zero-copy status.** Sealed segments are mmapped, outbound frames are coalesced into one
write, and fetch replies are built directly from the log bytes after the CRC check.
`sendfile`/`splice` from segments to sockets is planned (it needs a raw-batch fetch
format; see the roadmap).

## 5. Consumer coordination (implemented)

- **Consumer groups.** The coordinator assigns partitions server-side (as in KIP-848)
  with a pluggable assignor: `range`, `round_robin`, `sticky`, or `failover` (Pulsar
  failover). Rebalancing is **cooperative**: a partition is released to its new owner
  only after the previous owner has heartbeated and dropped it. Commits are fenced by
  ownership, so two members never process the same partition at once (the integration
  test checks for zero duplicates). Sessions expire after `session_timeout_ms` without a
  heartbeat or a commit. The client's `run_group_consumer` commits its progress while a slow
  handler works, so the member keeps its place (at most `max_handler_ms` per message, default
  5 minutes). `exclusive` groups admit a single member (Pulsar exclusive subscription).
- **Queue dispatch.** A pluggable policy chooses among consumers that have credit:
  `round_robin`, `least_loaded`, `key_shared` (per-key affinity, Pulsar Key_Shared) or
  `single_active` (RabbitMQ single-active-consumer).
- **Retry.** `BackoffPolicy` (`fixed`, `linear`, `exponential` with jitter, or an
  explicit `schedule` like JetStream's `backoff` list) applies to nacks without an
  explicit delay and to ack-wait expiry. Once `max_deliveries` is reached the message is
  dead-lettered with `x-death-*` headers.

## 6. Distributed clustering and replication

Status in 0.19:

- **Implemented:** cluster membership and the control plane; a Raft metadata group;
  one Raft group per replicated queue (publishes, acks, retries, expiry), and one or up to 64
  per replicated stream, with mutual TLS, chunked resynchronization and leadership transfer.
  See [REPLICATION.md](REPLICATION.md).
- **Link health:** Raft links use keepalive and `TCP_USER_TIMEOUT`, so a peer whose
  machine vanished is detected in about 2 s. Reconnects back off to at most 500 ms. A
  leader checks quorum on every tick and steps down within one election timeout of
  losing its majority.
- **Tested on separate machines:** [benchmarks/multi-node-aws.md](benchmarks/multi-node-aws.md).
- **Since 0.17:** replicated streams, transactions across them and replicated queues, the
  cluster-aware client, and replicas that are added and removed at runtime
  ([REPLICATION.md](REPLICATION.md#add-remove-and-replace-replicas)).
- **Since 0.18:** [exchanges](REPLICATION.md#shared-exchanges), [tenants and
  schemas](REPLICATION.md#shared-tenants-and-schemas) kept once for the whole cluster in the
  metadata group, and [leaderships shared between the
  nodes](REPLICATION.md#share-the-leaderships-between-the-nodes).
- **Since 0.19:** [fewer copies than nodes](REPLICATION.md#which-nodes-hold-a-copy), spread over zones.
  The metadata group keeps the list of nodes per queue and stream. A node outside it opens the same objects, but empty and with
  a silent Raft group; the leaders tell it once a second who leads and who holds what.
- **Not implemented yet:** copies that move by themselves to even out load. Pipelines are kept per node.

### 6.1 Topology
- A cluster has one **Raft metadata group**. It holds the list of replicated queues and streams, the nodes that keep each
  of them, shared exchanges, tenants and schemas, and the [feature level](REPLICATION.md#mixed-versions) that all replicas
  understand.
- Every replicated queue has its own Raft group. A replicated stream has one, or up to 64 (`leaders`) that
  share its partitions.
- Objects that are not replicated, pipelines and the cache belong to one node.

### 6.2 Data replication
- The leader writes an entry to its Raft log and sends it to the other replicas. The producer gets its answer when a
  majority has the entry. There is no faster level that answers after the leader alone.
- Large payloads are [written once per node](ENGINEERING.md#large-messages-are-written-once) (since 0.19), smaller ones into the
  Raft log and the partition.
- Acknowledgements, retries and expiry of queues are log entries too, so a new leader goes on with the same state.
- **Leader election:** Raft with pre-vote, a quorum check and leader leases. **Failover:** the C++ `ClusterClient`
  reconnects and follows the leader.

### 6.3 Placement and replacement
- The nodes of a new queue or stream are chosen by zone and by how many queues and streams each node holds, and changed
  by command ([REPLICATION.md](REPLICATION.md#which-nodes-hold-a-copy)). A new copy is filled first and votes later.
- A [spare node](REPLICATION.md#let-a-spare-node-replace-a-dead-one) can take the place of a replica that stays down.
- **Planned:** copies that move by themselves when nodes are added.

### 6.4 Other clusters
- Federation links copy streams and queues from another broker or cluster. In
  [mirror mode](FEDERATION.md#a-standby-cluster-mirror-mode) (since 0.19) a second cluster keeps streams with equal offsets and
  the positions of their groups, and takes over with one command.
- **Planned:** links that push, and queues in mirror mode.

### 6.5 Transactions
- **One node** (`publish_txn`, and Kafka transactions): one record in the transaction log is
  the commit; recovery applies what is missing.
- **Kafka transactions on a cluster:** the replicated stream `__kafka_transactions` holds the
  records of open transactions, producer epochs and decisions. Its leader coordinates. Every
  coordinator derives its state by replaying the stream, and a request counts only if the
  replay accepts its record, so an outdated coordinator cannot decide anything.
- After the commit record the coordinator publishes to the topics and commits the offsets,
  then marks the transaction finished. Repeats are recognised by producer sequence numbers.
  No markers are written to the topics, and readers need no filter.
- Checkpoints of the state let the stream be cut off behind them.
- **`publish_txn` on a cluster:** the transaction is one record in the replicated stream
  `__transactions`, whose leader applies it to the destinations in the order of the log. Each
  destination keeps the log position of the last transaction applied in its replicated state,
  so a repeat by the next leader changes nothing.

## 7. Security (implemented)

- **Authentication.** PBKDF2-SHA256 hashed passwords and tokens (the server never stores
  secrets in plaintext), TLS 1.2+ and mTLS identity mapping (RFC 2253 subject →
  principal). Anonymous access is opt-in. JWT access tokens of an OpenID Connect
  issuer are checked in `auth/oidc`. Auth providers are pluggable (LDAP as a plugin) and
  hot-reloaded on `SIGHUP`.
- **Authorization.** Role-based: roles grant `publish` / `subscribe` (subject filters)
  and `consume` / `manage` (resource globs); `deny_*` rules always win; `admin` grants
  everything. A registered tenant confines its principals to its
  namespace and limits what they use ([TENANTS.md](TENANTS.md)).
- **Audit.** Every authentication attempt, admin mutation and denial is logged as a
  structured `AUDIT` line (`audit_log`).
