# Competitive gaps

This report compares the RStratix source code of 2026-12-24 (branch commit `df5240d`) with
Apache Kafka, Redpanda, NATS JetStream, RabbitMQ, Apache Pulsar, Redis and Valkey. It is for
people who choose what to build next.

**How it was made.** Every gap was checked in `src/` and `include/`. Line numbers are from
that commit and will move. Facts about other products link to their official documentation.
"Not checked" means exactly that. Defects marked **read, not reproduced** were found by
reading the code and need a failing test first. What was closed since is marked **closed**
or **partly closed**, with the tests that show it.

## Summary

- **Ahead in scope:** one server has streams, queues, exchanges, a Kafka gateway and a Redis-protocol cache. We know of no other product in this list that offers all of them in one server, but this was not checked feature by feature.
- **Level:** Raft replication, dynamic membership, several leaders per stream, Kafka transactions on a cluster, S3 tiering, tenant quotas, priorities, delays, retry backoff and deduplication all exist in the code.
- **Closed while this report was written:** batches that wait (`linger`), a crash of the Kafka transaction coordinator (below), dead letters for a replicated queue were lost (gap 1), a tenant's token was not confined on a node that did not know the tenant (first part of gap 2), and new certificates needed a restart (first part of gap 8).
- **Behind on cluster-wide state:** tenants, schemas, exchanges and bindings can be shared since 0.18; pipelines stay per node.
- **Operations:** the upgrade gate, the backup of a running node and the automatic replacement of a dead replica are done in 0.19 (gaps 4, 6, 7).
- **Scale-out:** since 0.19 a queue or stream can have fewer copies than the cluster has nodes (gap 9). Copies do not move to a new node by themselves.
- **Behind on ecosystem:** one native client library (C++), two built-in connectors, JSON schemas only.
- **Shown for 24 hours, not longer:** no loss, with queues on 0.17.0 and 0.18.0 and with queues, streams, Kafka transactions, tiering and the cache on 0.19 ([report](benchmarks/reliability.md#passed-019-mixed-load)).

## Measured performance

One machine per run, brokers on 4 processors with 8 GB, compared only at the same durability
([full report](benchmarks/comparison.md#comparison-of-2026-12-28), no message lost or
doubled by any broker). These are the numbers of 2026-12-28, after flushes and network threads were
reworked, with Kafka really flushing, which it did not in earlier runs
([why](benchmarks/comparison.md#two-corrections)). Cache: [report](benchmarks/cache.md#after-the-network-rework-2026-12-28).

| Measure | RStratix | Best other | Result |
|---|---|---|---|
| Events, 256 B | 1.13M/s | Kafka 347k/s | ahead, 3.3 times |
| Events, 4 KiB | 181k/s | Kafka 237k/s | **behind**, Kafka +31 %; +7 % over 5M messages |
| Jobs, 256 B, one shard / 8 shards | 1.65M/s / 2.36M/s | Kafka, 8 partitions, 1.23M/s | ahead, +34 % / +91 % |
| Jobs, 4 KiB, one shard / 8 shards | 172k/s / 211k/s | Kafka, 8 partitions, 187k/s | **behind**, Kafka +9 % / ahead, +13 % |
| Events, 256 B, flushed first | 217k/s | Redpanda 127k/s | ahead, +71 % |
| Events, 4 KiB, flushed first | 91k/s | Pulsar 76k/s | ahead, +19 % (was behind) |
| Jobs, 256 B, flushed first, one shard / 8 shards | 523k/s / 793k/s | Redpanda 405k/s | ahead, +29 % / +96 % (8 shards were behind) |
| Jobs, 4 KiB, flushed first | 172k/s | Redpanda 154k/s | ahead, +12 % (was behind); +3 % over 4M messages |
| Median delay, events at 20,000/s | 0.06 ms | Kafka 1.28 ms | ahead |
| Processor time per million at 20,000/s, 256 B: events / jobs | 15.7 s / 24.6 s | Kafka 9 to 20 s / 23.0 s | level or **behind**; ahead when messages wait 0.5 ms: 4.5 s / 14.2 s |
| The same, 4 KiB: events / jobs | 21.9 s / 42.8 s | Kafka 10.5 s / 23.8 s | **behind**; ahead when messages wait 0.5 ms: 9.2 s / 19.4 s |
| Cache, 200 connections, 4 threads | 565k/s | Valkey 449k/s, Redis 440k/s | ahead, +26 % and +28 % |
| Cache, one thread, 200 connections | 132k/s | Redis 130k/s | level (was behind) |
| Cache, one thread, under eviction | 123k/s | Redis 127k/s | **behind**, Redis +3 % |
| Cache, memory of sorted sets, one thread | 51 MiB | Valkey 38 MiB | **behind**, 1.3 times (was 1.9) |

**What causes the losses, and what would close them:**

- **Messages of 4 KiB that are confirmed first.** The disk is the limit. With `fsync=interval` producers wait
  once 256 MiB are not on disk, so that a power failure takes no more. Kafka has no such limit. We keep it. Where a flush comes
  first, the same disk now takes more from RStratix than from any other broker measured.
- **Processor time when messages leave one by one.** Each needs its own system calls; Kafka's client waits
  up to 2 ms and sends many in one. `linger` does the same and stays off by default, because the delay is what
  most users notice first.
- **Memory of small collections.** What is left is the broker in the same process, about 15 MiB.
- **Several leaders per stream** do not raise the throughput where the disk is the limit
  ([measured](benchmarks/multi-node-aws.md#write-throughput-with-several-leaders)): each message was
  written twice per node. Done in 0.19 for payloads from 1 KiB: 4 KiB messages in batches put 1.1 to 1.2 bytes
  on the disk for each byte sent, before 2.1 to 2.2
  ([how](ENGINEERING.md#large-messages-are-written-once)). Smaller messages are still written twice.

**A crash found on the way.** The full test suite crashed once in a Kafka transaction test. The
coordinator starts a commit for every partition from a loop, and the last commit could end, and
free what the loop goes through, before the loop was over. The whole server went down with it. It is
rare: 44 more runs of that test on the old code did not show it. The cause is known from the crash
dump. The fix is in the function that waits for such answers, so it covers every use, and
`kafka/await_callback…` fails without it every time.

## Main gaps

Risk is the risk of running production without it. Effort: **S** is up to a day or two, **M** is
up to about two weeks, **L** is longer. These are estimates for one developer.

| Order | Gap | Who has it | Risk | Effort |
|---|---|---|---|---|
| 1 | [Safe dead-lettering with replicated queues](#1-safe-dead-lettering-with-replicated-queues) | RabbitMQ | **closed** | – |
| 2 | [Tenants and schemas shared by the cluster](#2-tenants-and-schemas-shared-by-the-cluster) | Redpanda, Pulsar (schemas); RabbitMQ (definitions) | **closed** in 0.18 | M |
| 3 | [A passed endurance run](#3-a-passed-endurance-run) | others: not checked | high | S code, days of running |
| 4 | [Feature gate for rolling upgrades](#4-feature-gate-for-rolling-upgrades) | Kafka, RabbitMQ | **closed** in 0.19 | M |
| 5 | [Exchanges that reach replicated queues](#5-exchanges-that-reach-replicated-queues) | RabbitMQ | medium (**partly closed**: routing, shared exchanges) | M |
| 6 | [Automatic leader balancing and replica replacement](#6-automatic-leader-balancing-and-replica-replacement) | Redpanda, RabbitMQ, Kafka | medium (**partly closed**: leaders; replacement in 0.19) | M |
| 7 | [Backup of a running node](#7-backup-of-a-running-node) | NATS, Redis | **closed** in 0.19 | M |
| 8 | [Certificate reload and encryption at rest](#8-certificate-reload-and-encryption-at-rest) | Redpanda (reload), NATS (at rest) | low (**partly closed**: reload; encryption at rest in 0.19; names and settings stay readable) | L |
| 9 | [Replicas per queue and stream, with racks](#9-replicas-per-queue-and-stream-with-racks) | Kafka, NATS, RabbitMQ | **closed** in 0.19 | L |
| 10 | [Login through OIDC or OAuth](#10-login-through-oidc-or-oauth) | Kafka, RabbitMQ, Pulsar, Redpanda | **closed** in 0.19 | M |
| 11 | [Disaster recovery to a second cluster](#11-disaster-recovery-to-a-second-cluster) | Kafka, Pulsar, Redpanda | medium (**partly closed**: streams) | L |
| 12 | [Compression kept on disk and on the wire](#12-compression-kept-on-disk-and-on-the-wire) | Kafka, NATS | medium (**partly closed**: closed segments, in 0.19) | L |
| 13 | [Cache that survives a restart](#13-cache-that-survives-a-restart) | Redis, Valkey | medium (**partly closed**: snapshots, in 0.19) | replication L |
| 14 | [Client libraries](#14-client-libraries) | others: not checked | medium | L |
| 15 | [Avro and Protobuf schemas](#15-avro-and-protobuf-schemas) | Redpanda, Pulsar | low | M |

### 1. Safe dead-lettering with replicated queues

- **Status now:** **Closed.** The job stays in its queue, in a state of its own ("dead", delivered to nobody), until the target has stored it. Replicated targets are written through the transaction log, so the target's leader may be on any node, and an exchange with several replicated targets reaches all or none. Only the leader expires jobs. See [Dead letters](REPLICATION.md#dead-letters).
- **What it was:** The removal was replicated first, and the message was then published through the local path, which refuses replicated queues. Only a warning was logged. Each follower also expired jobs by itself.
- **Who does better:** RabbitMQ quorum queues have `dead-letter-strategy=at-least-once`. It needs `overflow=reject-publish`, and the default is at-most-once ([quorum queues](https://www.rabbitmq.com/docs/quorum-queues)).
- **Gap:** Functional. A dead letter for a replicated queue is lost. A crash between removal and write loses one for any queue. Expiry can put a copy in the local dead-letter queue of each replica.
- **Root cause:** Dead-lettering was written for one node. It is a callback after the removal, not a step with its own acknowledgement.
- **Tests:** `cluster dead letters/…` (three nodes; refused, expired and routed jobs, each node stopped once) failed before the change and passes now. `rstratix-repltest --scenario deadletter` kills leaders while jobs are refused and expire: 93,100 dead letters through 24 kills in 60 s, all in the target, none twice. Its first run crashed two servers: answers that came back at once nested the calls until the stack was full. That is fixed and has a test of its own.
- **Limits left:** At least once: a leader that dies between the two steps makes the next one send the job again, and the target recognises that by `msg_id` only. Exchanges are declared per node (gap 5).

### 2. Tenants and schemas shared by the cluster

- **Status now:** **Closed** in 0.18: `definitions.share` puts the tenants and schemas of all nodes together, refuses conflicts, and keeps them in the metadata group from then on ([REPLICATION.md](REPLICATION.md#shared-tenants-and-schemas); tests `shared definitions/…`). A login whose tenant the node does not know is refused on every protocol, on cluster members and wherever a tenant was ever registered (`unknown_tenant`, [TENANTS.md](TENANTS.md#model); test `tenants/a tenant this node does not know…`). Before, such a token was limited by its roles only. Still open: limits count per node, and sharing is not the default.
- **Who does better:** Redpanda stores schemas in a replicated topic and any broker accepts writes ([schema registry](https://docs.redpanda.com/current/manage/schema-reg/schema-reg-overview/)). RabbitMQ keeps users, virtual hosts and policies as cluster-wide [definitions](https://www.rabbitmq.com/docs/definitions). Pulsar has a built-in [registry](https://pulsar.apache.org/docs/next/admin-api-schemas/).
- **Gap:** Functional and security. Each tenant has to be created on every node. One schema id can mean different schemas on different nodes.
- **Root cause:** Both stores are older than the metadata Raft group.
- **Improvement:** Keep both in the metadata group.
- **Architecture change:** New record types in `MetaSM` (`src/node/replication.cpp:1225-1320`), including its snapshot. Ids are assigned when the entry is applied.
- **Plan:**
  1. Fail closed for unknown tenants on all surfaces (done).
  2. ~~Add tenant records to the metadata group.~~ Done in 0.18.
  3. ~~Add schema records and move id assignment.~~ Done in 0.18.
  4. ~~Import existing files once, and report conflicts instead of guessing.~~ Done in 0.18.
- **Dependencies and risks:** Unknown metadata records are ignored by older versions, so gap 4 should come first or together. Failing closed can lock out a token that works today by accident; name this in the release notes.
- **Tests:** Three nodes: create a tenant on one, log in on each other node over TCP, HTTP, UDP and Kafka. Register schemas on two nodes at once. Fail over and validate again.
- **Acceptance criteria:** A tenant token reads or writes nothing outside its tenant on any node. After 1,000 schema registrations spread over three nodes, every id gives the same schema everywhere, also after a restart.

### 3. A passed endurance run

- **Status now:** **Closed for 24 hours.** Queues passed on 0.17.0 and again on 0.18.0 (2026-12-30): one node, and three nodes with a SIGKILL every 5 minutes, 0 lost, memory within 2 % ([report](benchmarks/reliability.md#passed-0180)). With streams, Kafka transactions, tiering and the cache on three nodes it passed on 0.19 on 2026-12-31: 287 kills, 0 lost ([report](benchmarks/reliability.md#passed-019-mixed-load)). Open: a run of seven days.
- **Who does better:** Not checked. No comparable published run was looked up for the other products.
- **Gap:** Evidence, not a feature. Slow leaks, file growth and timer drift would not show in the short tests.
- **Root cause:** The first runs stopped on an admission rule, and much code was added after them.
- **Improvement:** One passed 24-hour run per release line, on separate machines, with the present feature set.
- **Architecture change:** None.
- **Plan:**
  1. ~~Repeat the runs.~~ Done on 2026-12-29.
  2. ~~Add Kafka transactions, streams with several leaders, tiering and the cache to the mix.~~ Done on 2026-12-31.
  3. Repeat before each minor release.
- **Dependencies and risks:** Needs machines that nothing else uses. A failure late in the run costs a full day.
- **Tests:** The existing `soak` scenarios of `rstratix-scaletest` and `rstratix-chaostest`.
- **Acceptance criteria:** 24 hours, three nodes, a SIGKILL every 5 minutes: 0 acknowledged messages lost, memory after hour 2 grows less than 5 %, no refused connections, open files stable.

### 4. Feature gate for rolling upgrades

- **Status now:** **Closed** in version 0.19, for upgrades from 0.19 on. The replicas agree on a feature level, kept in the metadata group; it rises when every replica has confirmed it. Changes that need more are refused, a replica that has not confirmed the level gets no data, and an entry that a node does not know stops the group instead of being skipped ([REPLICATION.md](REPLICATION.md#mixed-versions); test `membership/the feature level…`). Limit: versions up to 0.18 have none of this, so the step from 0.18 still needs the manual rule "upgrade every node first". Not yet tested with two released versions that both have it, because there is only one.
- **Who does better:** RabbitMQ has [feature flags](https://www.rabbitmq.com/docs/feature-flags). Kafka finishes an upgrade with `kafka-features.sh upgrade` ([upgrade guide](https://kafka.apache.org/42/getting-started/upgrade/)).
- **Gap:** Functional. If a new feature is used too early, an old replica skips the entry and its data differs from then on, without an error.
- **Root cause:** Entry types were added one release at a time, with a rule in the docs in place of a check.
- **Improvement:** A cluster feature level. New entry types are refused until every voter supports them. An unknown entry stops the replica instead of being skipped.
- **Architecture change:** A `feature_level` record in the metadata group. Supported levels in the Raft handshake.
- **Plan:**
  1. Give each entry type the level that introduced it.
  2. Exchange levels in the handshake.
  3. Check before proposing.
  4. Add `cluster features` and `cluster finalize` commands.
  5. Stop and report on an unknown entry.
- **Dependencies and risks:** Versions already released still skip silently, so the first gated release needs one last manual rule. Downgrade after finalizing is not possible.
- **Tests:** Mixed clusters built from the last release and the present code. Use each gated feature before and after finalizing.
- **Acceptance criteria:** In a mixed cluster every gated operation fails with a clear error. After an upgrade under load, checksums of all replicas are equal and 0 acknowledged messages are lost.

### 5. Exchanges that reach replicated queues

- **Status now:** **Partly closed** in 0.18. Exchanges reach replicated queues and streams from any node, over TCP, QUIC, HTTP and UDP: all replicated targets or none, through the transaction log ([REPLICATION.md](REPLICATION.md#exchanges-that-lead-to-replicated-queues-and-streams); tests `replicated exchange/…`, `transports/…`). `queue.update` and `queue.purge` work. [Shared exchanges](REPLICATION.md#shared-exchanges) are declared once for all nodes, with their bindings. HTTP publishes reach a replicated queue from any node, and federation links write into one (tests `http/replicated queue…`, `federation/into a replicated queue…`). Still open: pipelines are declared per node.
- **Who does better:** RabbitMQ replicates exchanges, bindings and policies to all nodes ([definitions](https://www.rabbitmq.com/docs/definitions)), and a client on any node reaches any queue ([clustering](https://www.rabbitmq.com/docs/clustering)).
- **Gap:** Functional. An application must choose between routing and replication.
- **Root cause:** Replication was added below the publish call for direct publishes only. `Broker` cannot reach the leader by itself.
- **Improvement:** One publish function that handles local and replicated targets, used by exchanges, HTTP, federation and dead-lettering. Topology in the metadata group.
- **Architecture change:** An asynchronous destination interface in `Broker`. Exchange, binding and pipeline records in `MetaSM`.
- **Plan:**
  1. Refuse the binding that cannot work, as a stopgap.
  2. Add the publish hook, shared with gap 1.
  3. Route replicated targets through it; use the transaction path when one message has several targets.
  4. ~~Replicate the topology.~~ Done in 0.18, except pipelines.
  5. ~~Add purge and update entries for queues, like those for streams.~~ Done in 0.18.
- **Dependencies and risks:** Gap 4 for the new entries. A partial fan-out needs a clear rule: all targets or an error.
- **Tests:** Direct, topic, fanout and headers exchanges with mixed targets. Leader change during fan-out. Declare on one node, publish on another.
- **Acceptance criteria:** All exchange types deliver to replicated queues from any node. 0 acknowledged messages lost with 20 leader kills. A binding is usable on every node within 1 second.

### 6. Automatic leader balancing and replica replacement

- **Status now:** **Partly closed** in 0.18. `rsxctl replicas rebalance` shares the leaderships of all queues and streams, and `replication_balance_leaders` does it all the time, off by default because a move interrupts attached consumers (test `replicated queue/rebalance…`). On `main` for version 0.19 a spare node replaces a dead replica after `replication_replace_after_ms`, off by default ([REPLICATION.md](REPLICATION.md#let-a-spare-node-replace-a-dead-one); tests `membership/a dead replica…`, `membership/without a spare…`). It worked in [six of six runs on separate machines](benchmarks/multi-node-aws.md#a-dead-machine-replaced-by-itself-and-a-backup-under-load-019-2026-12-30), 0 lost. Still open: replacing a replica with much data under load.
- **Who does better:** Kafka moves leaders back by default ([broker configs](https://kafka.apache.org/44/configuration/broker-configs/)). Redpanda balances leaders by default; continuous balancing after a failure needs its enterprise licence ([cluster balancing](https://docs.redpanda.com/current/manage/cluster-maintenance/cluster-balancing/)). RabbitMQ has `rabbitmq-queues rebalance` and membership reconciliation ([quorum queues](https://www.rabbitmq.com/docs/quorum-queues)).
- **Gap:** Functional. After a rolling restart, one node can lead most queues until a person acts. After a lost machine, the cluster runs with less safety.
- **Root cause:** Balancing was built for one feature. There is no component that owns the desired state of the cluster.
- **Improvement:** Balance all groups by leader count. Replace a replica after a set time if a spare node exists.
- **Architecture change:** A small controller on the metadata leader. It uses the existing transfer and membership steps.
- **Plan:**
  1. Include single-leader streams and queues in `balance()`.
  2. Limit to one move at a time, with a pause between moves.
  3. Add a switch and a metric.
  4. Add replacement with `replica_replace_after_ms`, off by default.
- **Dependencies and risks:** Moves cause short pauses for publishers. Moving too eagerly is worse than not moving, so a difference of one must not start a move. Replacement needs a spare node.
- **Tests:** 100 queues on three nodes, rolling restart, count leaders. Kill one node for good with a spare present. A node that flaps every 30 seconds.
- **Acceptance criteria:** Within 2 minutes after a rolling restart, leader counts differ by at most 10 %. A dead replica is replaced within 10 minutes of the limit, with 0 lost messages. A stable cluster makes 0 moves in an hour.

### 7. Backup of a running node

- **Status now:** **Closed** in version 0.19, except for single streams. `rstratix backup start` backs up the running node: local and replicated data at one consistent state, incremental in space, restored as a node or as a new cluster ([OPERATIONS.md](OPERATIONS.md#backup-and-recovery); tests `online backup/…`, under load, and on [separate machines](benchmarks/multi-node-aws.md#a-dead-machine-replaced-by-itself-and-a-backup-under-load-019-2026-12-30)). Still open: a backup of one stream or queue alone, and a schedule.
- **Who does better:** NATS takes a snapshot of a live stream with its consumers ([backup](https://docs.nats.io/learn/backup-recovery/stream-backup-restore)). Redis saves in the background ([persistence](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/)). RabbitMQ exports definitions from a running node, without messages ([definitions](https://www.rabbitmq.com/docs/definitions)).
- **Gap:** Functional. A consistent backup means downtime of the node, and of all nodes for a replicated cluster.
- **Root cause:** The tool copies files and knows nothing about open segments, journals and Raft state.
- **Improvement:** An online backup of one stream, one queue or the whole node, at a stated point in time.
- **Architecture change:** A backup job inside the server. It pins closed segments with hard links, copies the active one up to a known offset, and writes a manifest with checksums.
- **Plan:**
  1. Online backup of one local stream with group offsets.
  2. Queues, from a snapshot of their state.
  3. Metadata and security records.
  4. Replicated resources, from the leader at one commit index.
  5. Incremental: only segments not in the last manifest.
- **Dependencies and risks:** Hard links hold disk space until the backup ends. Security records in a backup need protection; see gap 8. Compaction must not rewrite pinned files.
- **Tests:** Backup during full-rate publishing, restore, compare checksums. Kill the server during a backup. Restore into an empty cluster.
- **Acceptance criteria:** Backup under load with 0 publish errors. The restored stream holds every record up to the manifest offset. An incremental backup copies only new segments.

### 8. Certificate reload and encryption at rest

- **Status now:** **Partly closed.** `SIGHUP` or `rstratix config reload` reads the certificate files of the listeners and of the replica connections again. Open connections stay, and unusable files leave the old ones active ([OPERATIONS.md](OPERATIONS.md#security); test `tls/new certificates without a restart…`, with clients connecting all the time). `rstratix_tls_certificate_expiry_seconds` shows the end date. Still open: QUIC needs a restart, files are not watched, and no key service support in `src/`.
- **Who does better:** Redpanda watches certificate files and reloads them without a restart ([rotation](https://docs.redpanda.com/streaming/current/manage/kubernetes/security/tls/k-rotate-certificates/)). NATS encrypts JetStream files with ChaCha20-Poly1305 or AES-GCM and rotates keys with `prev_key` ([encryption at rest](https://docs.nats.io/running-a-nats-service/nats_admin/jetstream_admin/encryption_at_rest)). Pulsar clients can encrypt payloads end to end ([encryption](https://pulsar.apache.org/docs/next/security-encryption/)). Dynamic keystores in Kafka: not checked.
- **Encryption at rest:** in 0.19. AES-256-GCM for segments, Raft logs and snapshots, the transaction log, the second tier and backups, with a key per file, master keys that can be changed while the node runs, and a rewrite of what is already stored ([OPERATIONS.md](OPERATIONS.md#encryption-at-rest), [design](ENGINEERING.md#10-encryption-at-rest)).
- **Gap:** Names of queues, streams and groups, settings, producer names and schemas are not encrypted. The master key comes from a file, not from Vault or a KMS.
- **Root cause:** The metadata journal and the small state files have formats of their own.
- **Improvement:** Encrypt segments and tier objects (done), then the metadata journal.
- **Architecture change:** One data key per segment, wrapped by a master key, with the key id in the segment header.
- **Plan:**
  1. Reload certificates on the listeners and between replicas, with an expiry metric (done).
  2. The same for QUIC.
  3. Watch the files.
  4. Design the encrypted segment format (done).
  5. Encrypt streams, then queues, then Raft logs (done).
  6. The metadata journal and the state files.
- **Dependencies and risks:** A lost master key means lost data. Encryption costs CPU and rules out direct file-to-socket sends.
- **Tests:** Search the disk for known plaintext. Rotate keys under load.
- **Acceptance criteria:** With encryption on, no payload text is found in any data file.

### 9. Replicas per queue and stream, with racks

- **Status now:** **Closed** in version 0.19. A queue or stream has 2 up to as many copies as the cluster has nodes. The cluster chooses nodes in different zones (`replication_zone`), or you name them; `rsxctl replicas place` moves copies while in use ([REPLICATION.md](REPLICATION.md#which-nodes-hold-a-copy)). Kafka clients see only the nodes that hold a topic. With three copies of everything, six nodes stored half as much each as three did (25.6 against 51.2 MB, `placement/twice as many nodes…`). Tests: `placement/…` with six nodes in three zones, which also stop a whole zone at a time under load, `kafka/cluster: a topic with fewer copies…`. Still open: copies do not move by themselves to a new node or away from a busy one.
- **What it was:** `replicas` had to equal the number of nodes, and could not change later.
- **Who does better:** RabbitMQ sets a group size per queue, 3 by default ([quorum queues](https://www.rabbitmq.com/docs/quorum-queues)). NATS sets replicas per [stream](https://docs.nats.io/nats-concepts/jetstream/streams) and places them by tag ([placement](https://docs.nats.io/learn/clustering/placement)). Kafka spreads replicas with `broker.rack` ([operations](https://kafka.apache.org/42/operations/basic-kafka-operations/)).
- **Gap:** Functional. Five nodes store five copies of everything. Adding nodes adds write cost and no capacity.
- **Root cause:** Each group takes its members from the cluster voter list, and every node is assumed to hold every resource.
- **Improvement:** A member list per group, chosen at creation, with zones taken into account.
- **Architecture change:** Large. Nodes must serve requests for resources they do not hold, by redirecting or forwarding. The metadata group stores placement.
- **Plan:**
  1. Store the member list in the metadata record; keep today's rule as the default.
  2. Open a resource only on its members.
  3. Redirect or forward everywhere else, including Kafka metadata.
  4. Add a `zone` setting and a placement rule.
  5. Allow a change of the replica count.
- **Dependencies and risks:** Gaps 4 and 6. Any code that assumes a local copy will break: consumer groups, transactions, tiering, statistics. Do not start before gap 3 is closed.
- **Tests:** Five nodes with three replicas: every operation from every node. Loss of a zone. Transactions across groups with different members.
- **Acceptance criteria:** With six nodes and three replicas, stored bytes per node are half of a three-node cluster holding the same data, within 15 %. Loss of one of three zones loses 0 acknowledged messages.

### 10. Login through OIDC or OAuth

- **Status now:** **Closed** in version 0.19, for JWT access tokens. A node checks RS256 and ES256 tokens of one issuer against its keys, from a file or fetched and cached, and maps claims to roles and tenant. HTTP, the native protocol, WebSocket, the cache and Kafka (`OAUTHBEARER`) take them, and connections end when the token expires ([OPERATIONS.md](OPERATIONS.md#login-through-openid-connect); tests `oidc/…`). Not there: several issuers, opaque tokens (introspection), the browser login flow of the dashboard, LDAP, Kerberos.
- **Who does better:** [Kafka](https://kafka.apache.org/44/security/authentication-using-sasl/) has OAUTHBEARER. [RabbitMQ](https://www.rabbitmq.com/docs/oauth2) has OAuth 2. [Pulsar](https://pulsar.apache.org/docs/next/security-openid-connect/) validates OIDC tokens in the broker. [Redpanda](https://docs.redpanda.com/current/manage/security/authentication/) has OIDC and Kerberos with an enterprise licence. NATS can delegate through [auth callout](https://docs.nats.io/running-a-nats-service/configuration/securing_nats/auth_callout).
- **Gap:** Functional. Companies with central login must manage a second set of accounts.
- **Root cause:** The account system was built to work with no outside service.
- **Improvement:** A built-in provider that checks signed tokens and maps claims to roles and tenants.
- **Architecture change:** A provider behind the existing plugin interface, with a background key fetch. OAUTHBEARER in the Kafka gateway.
- **Plan:**
  1. Check RS256 and ES256 signatures with OpenSSL against a local key file.
  2. Fetch and cache the issuer's keys.
  3. Map claims to roles and tenant.
  4. Add OAUTHBEARER.
  5. Close or renew connections when a token expires.
- **Dependencies and risks:** Gap 2, because a claim that names a tenant must be enforced on each node. Token checks are a common source of security bugs: fix the allowed algorithms, issuer and audience.
- **Tests:** Expired, wrong audience, wrong issuer, `none` algorithm, unknown key id, key rotation, issuer offline. A standard Kafka client with OAUTHBEARER.
- **Acceptance criteria:** All invalid tokens in the test set are refused. Logins continue for the cache time with the issuer offline. A key rotation needs no restart.

### 11. Disaster recovery to a second cluster

- **Status now:** **Closed for streams** in 0.19. A link with `"mode":"mirror"` keeps read-only copies of many streams with equal offsets, their settings and the positions of native and Kafka groups, on one node or on a cluster (`src/node/mirror.cpp`, [FEDERATION.md](FEDERATION.md#a-standby-cluster-mirror-mode)). `federation promote` opens one stream or all; an epoch keeps two active sides apart. The lag is shown in messages and seconds; messages stored after the last look at the source are covered only by the seconds. **Still open:** queues, exchanges, schemas, tenants and access rules are not copied. A returning old source is refused by the links, but it still takes messages from producers that reach it. The tests run on one machine, not between regions. The rest of this section describes 0.18.
- **Who does better:** Kafka's MirrorMaker 2 copies topics, settings, group offsets and access rules ([geo-replication](https://kafka.apache.org/42/operations/geo-replication-cross-cluster-data-mirroring/)). Pulsar has geo-replication with replicated subscriptions ([geo-replication](https://pulsar.apache.org/docs/next/administration-geo/)). Redpanda Shadowing keeps offsets and can fail over one topic or all; it needs an enterprise licence ([failover](https://docs.redpanda.com/current/manage/disaster-recovery/shadowing/failover/)).
- **Gap:** Functional. After a switch, consumers do not know where to continue.
- **Root cause:** Federation was built to move messages, not to keep a standby cluster.
- **Improvement:** A standby mode for a link: same offsets, read-only target, copied group positions, and one command to take over.
- **Architecture change:** A "mirror" state on a stream that refuses other writers. A group position feed next to the data feed.
- **Plan:**
  1. Add the mirror state and guarantee equal offsets.
  2. Copy group positions, never ahead of the copied data.
  3. Copy stream settings.
  4. Add `federation promote` for one stream or all.
  5. Report the lag in messages and seconds.
- **Dependencies and risks:** Asynchronous copying loses the last messages in a disaster; the docs must say so. Two active sides after a wrong promotion need an epoch check. Gap 2 for tenants and schemas.
- **Tests:** Cut the primary cluster under load, promote, resume consumers. Bring the old primary back. Compacted and trimmed streams.
- **Acceptance criteria:** Loss after a promotion is not more than the reported lag. A resumed group skips 0 copied messages. Promotion of 100 streams takes less than 60 seconds.

### 12. Compression kept on disk and on the wire

- **Status now:** **Partly closed** in version 0.19: closed segments of streams and tier objects are compressed with an in-house LZ4 encoder ([OPERATIONS.md](OPERATIONS.md#compression), [design and measurements](ENGINEERING.md#11-compression-of-closed-segments)). Still open: Kafka batches are unpacked on arrival (`src/kafka/record_batch.cpp:47-53`) and sent to consumers unpacked (`src/kafka/record_batch.cpp:103`). The active segment, queues, the native protocol and Raft traffic are not compressed.
- **Who does better:** Kafka keeps the producer's compressed batch on disk and sends it on unchanged ([design](https://kafka.apache.org/42/design/design/)). NATS has S2 compression per stream ([stream API](https://docs.nats.io/reference/2.12/jetstream/api/stream/create)).
- **Gap:** Functional. More network use, and more disk for what is not in closed segments. The cost of compressing closed segments: 5 % of publishing speed at full load, measured; the goal below was less than 5 %.
- **Root cause:** One record format for all protocols, stored one message at a time.
- **Improvement:** Start where data is cold: compress closed segments and tier objects. Then compressed blocks in the live log.
- **Architecture change:** A block format with a codec id and an index from offset to block. Offsets, indexes and compaction must work with blocks.
- **Plan:**
  1. Add LZ4 (done) and Zstandard encoders.
  2. Compress tier objects (done).
  3. Compress closed local segments in the background (done).
  4. Compress Raft append messages between nodes.
  5. Consider passing Kafka batches through unchanged.
- **Dependencies and risks:** Gap 4, because old versions cannot read the new blocks. Reading one message costs a block. In-house encoders need fuzzing. Many small independent payloads compress poorly.
- **Tests:** Round trips for each codec, fuzzing, crash during rewrite, random reads, a mix of old and new segments.
- **Acceptance criteria:** JSON test data uses at most 40 % of today's disk space. Publish speed falls less than 5 % with background compression. Damaged blocks are detected in 100 % of the fault tests.

### 13. Cache that survives a restart

- **Status now:** Partly closed in version 0.19: steps 1 to 3 of the plan. `SAVE`, `BGSAVE`, `LASTSAVE`, a timer and a snapshot at a clean stop write all keys with their expiry to one file with checksums; a node loads it at start ([CACHE.md](CACHE.md#snapshots)). It is off by default. It is not durability: after a crash, what changed since the last snapshot began is lost, and what was deleted since is back. Tested: all data types, SIGKILL during a snapshot, damage at every byte of a small file, heavy writes during a snapshot, expiry while the node is down. The median p99 during snapshots was 1.2 to 1.7 times the normal value with small values; single runs at a moderate load varied more. **Open:** step 4. The cache is still on one node: there is no standby copy, no `REPLICAOF`, `WAIT` or `CLUSTER`, and no append-only file (`BGREWRITEAOF` returns an error).
- **Who does better:** Redis has snapshots and an append-only file ([persistence](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/)), and asynchronous replicas ([replication](https://redis.io/docs/latest/operate/oss_and_stack/management/replication/)). Redis and Valkey clusters split keys over 16,384 slots. Acknowledged writes can be lost there ([cluster spec](https://valkey.io/topics/cluster-spec/)).
- **Gap:** Functional. Without snapshots a restart empties the cache, and the database behind it takes the full load. When the node is down, so is its cache. The cache is not suitable for data that exists nowhere else.
- **Root cause:** It was designed as a cache only.
- **Improvement:** Snapshots first. Then a warm standby copy.
- **Architecture change:** Snapshots: a per-shard writer that does not stop the shard. Replication: a change feed per shard. The broker's own streams could carry it.
- **Plan:**
  1. Write a snapshot file per shard with checksums. (Done, as one file for all shards, so their number may change.)
  2. Load at start; skip expired keys. (Done.)
  3. Support `SAVE`, `BGSAVE`, `LASTSAVE` and a timer. (Done.)
  4. Add a change feed and a read-only standby.
- **Dependencies and risks:** Memory use grows while a snapshot is written. Without `fork`, each shard needs its own consistent copy method. Users may take snapshots for durability; the docs must state the loss window.
- **Tests:** All data types, SIGKILL during a snapshot, damaged file, a snapshot during heavy writes, expiry across a restart.
- **Acceptance criteria:** After a clean restart 100 % of unexpired keys are back. After SIGKILL the last complete snapshot loads. The p99 latency during a snapshot is less than twice the normal value.

### 14. Client libraries

- **Status now:** The native protocol has a C++ client only ([ECOSYSTEM.md](ECOSYSTEM.md)). Other languages use Kafka clients, Redis clients, HTTP or WebSocket.
- **Who does better:** Not checked in official lists for this report. The Kafka and Redis protocols are open to those projects' clients, which is why the gateways matter.
- **Gap:** Functional. Queue features such as priorities, delays and per-message acknowledgement are out of reach of a Kafka client. Over HTTP and WebSocket, a replicated queue is read on its leader only, and the client has to find it.
- **Root cause:** One team and one language. The protocol has no specification that others can test against.
- **Improvement:** A C interface, then thin Python and Go packages. A set of protocol test vectors.
- **Architecture change:** None in the server. A stable C interface over `ClusterClient`.
- **Plan:**
  1. Write the protocol specification with test vectors.
  2. Build `librstratix` with a C interface.
  3. Python package in a separate repository.
  4. Go and Java, native, by demand.
- **Dependencies and risks:** Each library is a long-term duty. The repository allows only a few languages, so packages belong elsewhere. A wrong C interface is hard to change.
- **Tests:** The same conformance suite for each library: reconnect, leader change, redelivery, flow control.
- **Acceptance criteria:** Python passes 100 % of the suite. 1 million messages with 10 leader kills: 0 lost. Installing and sending a first message takes one command and fewer than 15 lines.

### 15. Avro and Protobuf schemas

- **Status now:** The registry accepts JSON schemas only (`src/broker/schema.cpp:638`). `src/` has no Avro or Protobuf code.
- **Who does better:** Redpanda has Avro, Protobuf and JSON ([schema registry](https://docs.redpanda.com/current/manage/schema-reg/schema-reg-overview/)). Pulsar has Avro, JSON and Protobuf ([schemas](https://pulsar.apache.org/docs/next/admin-api-schemas/)).
- **Gap:** Functional. Kafka users with Avro or Protobuf need a separate registry.
- **Root cause:** The registry was built for JSON payloads checked in the broker.
- **Improvement:** Store and version the other formats first, with compatibility rules. Payload checks can follow.
- **Architecture change:** A format interface in the registry: parse, compare, validate.
- **Plan:**
  1. Close gap 2, so ids are the same everywhere.
  2. Add the format field and the interface.
  3. Avro parsing and compatibility.
  4. Protobuf.
  5. The HTTP interface that common Kafka serializers expect.
- **Dependencies and risks:** Gap 2 is required. The project avoids outside code, so both parsers would be written here and need fuzzing.
- **Tests:** The public Avro and Protobuf compatibility cases. Standard serializers against the HTTP interface. Fuzzing.
- **Acceptance criteria:** Unmodified Avro and Protobuf serializers register and read schemas. All compatibility cases give the expected answer. 24 hours of fuzzing without a crash.

## Smaller gaps

| Gap | Evidence in RStratix | Who has it | Risk | Effort |
|---|---|---|---|---|
| Cache scripting | `EVAL`, `SCRIPT`, `FUNCTION`, `FCALL` refused (`src/cache/resp.cpp:3338-3342`) | [Redis](https://redis.io/docs/latest/develop/programmability/eval-intro/) | medium | L |
| `SLOWLOG` | not in the command table (`src/cache/resp.cpp:3136-3346`) | [Redis](https://redis.io/docs/latest/commands/slowlog/) | low | S |
| Expiry of single hash fields | no `HEXPIRE` family in the same table | [Valkey 9.0](https://valkey.io/blog/hash-fields-expiration/) | low | M |
| Cache access rules per user, keyspace notifications, client tracking | not in the same table | not checked | low | M |
| Cache answers that hide missing work | `CLIENT NO-EVICT` says OK and does nothing; `COMMAND` returns an empty list (`src/cache/resp.cpp:422-434`) | not applicable | low | S |
| Share groups | not in `supported_apis()` (`src/kafka/gateway.cpp:217-236`) | [Kafka 4.2](https://kafka.apache.org/blog/2026/02/17/apache-kafka-4.2.0-release-announcement/) | low | L |
| New consumer rebalance protocol | `ConsumerGroupHeartbeat` not in the same list | [Kafka 4.0](https://kafka.apache.org/43/operations/consumer-rebalance-protocol/) | medium | M |
| Changing topic settings and access rules from Kafka tools | `AlterConfigs` and the ACL calls are not in the same list | not checked | medium | M |
| Static group membership | absent from the join path (`src/kafka/gateway.cpp:1479`) | not checked | low | S |
| Kafka fetch sessions | not kept (`src/kafka/gateway.cpp:1293-1299`) | not checked | low | M |
| Reading from a nearby replica with Kafka clients | preferred replica is always -1 (`src/kafka/gateway.cpp:1356`) | not checked | low | S |
| Large Kafka transactions | held in memory until commit, one coordinator ([KAFKA.md](KAFKA.md), `src/node/transactions.cpp`) | not checked | medium | M |
| Read isolation for native transactions | noted as absent (`include/rstratix/node/transactions.hpp:16`) | not checked | low | M |
| Consumer group over several replicated streams | refused if different nodes lead them (`src/node/replication.cpp:2818-2830`) | not checked | medium | M |
| Leader count of a stream | fixed at creation (`src/broker/stream.cpp:651`) | not checked | medium | M |
| Compaction together with tiering | refused (`src/broker/stream.cpp:109`) | not checked | low | M |
| Subject capture on replicated queues, sharded replicated queues | refused (`src/broker/queue.cpp:123-128`) | not checked | medium | M |
| Dropping the oldest message on a full replicated queue | always rejects (`src/broker/queue.cpp:1633`) | not checked | low | S |
| Repeating scheduled messages | only one-time `deliver_at_ms` | not checked | low | M |
| MQTT | no gateway in `src/` | [RabbitMQ](https://www.rabbitmq.com/docs/mqtt) | low | L |
| Key-value API on streams | none; the cache is separate and not durable | [NATS](https://docs.nats.io/learn/key-value/under-the-hood) | low | M |
| Connectors | only `file` source and `http` sink (`src/connect/builtin.cpp:143-144`) | [Kafka Connect](https://kafka.apache.org/42/kafka-connect/overview/) is the framework; connector lists not checked | medium | L |
| State of windows and joins | in memory with a limit (`src/connect/processor.cpp:304`) | not checked | medium | L |
| Traces for delivery and replication | spans for HTTP requests and publishes only (`src/ops/trace.cpp:215-226`) | not checked | low | S |
| S3 login with instance roles | keys from a file or the environment only (`src/storage/object_store.cpp:54-73`) | not checked | medium | S |
| Quotas for the whole cluster | tenant quotas count per node | nobody confirmed; Kafka's are [per broker](https://kafka.apache.org/42/design/design/) too | low | M |
| Kubernetes operator, replicated Helm chart | the chart has one replica (`deploy/helm/rstratix/values.yaml:7-9`) | [RabbitMQ](https://www.rabbitmq.com/kubernetes/operator/operator-overview) | medium | M |

## What not to copy

- **A separate storage or coordination service.** One process with its own Raft is simpler to run. S3 tiering already separates cold data.
- **Redis Cluster as it is.** Its asynchronous copies can lose acknowledged writes ([cluster spec](https://valkey.io/topics/cluster-spec/)). If the cache gets replicas, use the broker's own log.
- **Redis stream commands (`XADD` and others).** RStratix has durable, replicated streams. A second kind of stream in memory would confuse users.
- **Numbered cache databases.** Key prefixes and tenants do the same job.
- **Connector plugins inside the broker process.** A faulty connector must not stop the broker. `rstratix-connect` is a separate program and should stay one.
- **A Java runtime for Kafka Connect plugins.** It breaks the single-binary install. Kafka Connect can run beside RStratix through the gateway, but this is untested.
- **Waiting for a distant region on each publish.** The round trip would be added to every acknowledgement. An asynchronous mirror with a visible lag fits better (gap 11).
- **Moving data at each small imbalance.** Copying competes with live traffic. Move leaders first; move data only on failure or by command.
- **All of AMQP.** It is a large protocol. Queues and exchanges are already open through the native protocol and HTTP. Decide again if users ask.

## Suggested sequence

1. **Correctness and safety:** gaps 1 to 4. No new features on the cluster before these.
2. **Daily operation:** gaps 5 to 8.
3. **Growth:** gap 9 after a passed endurance run, then 10 and 11.
4. **Reach:** gaps 12 to 15, in the order users ask for them.
