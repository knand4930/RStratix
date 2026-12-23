# Broker comparison: RStratix, Kafka, Redpanda, RabbitMQ, NATS and Pulsar

Audience: engineers choosing a broker, or checking how RStratix compares and where each
broker (including RStratix) is limited.

This page collects every comparison measured for RStratix, with each broker's limits and
the limits of the measurements themselves.

| File | Contents |
|---|---|
| [scaling.md](scaling.md) | method and reproduction of the CPU and RAM matrix |
| [scaling/REPORT.md](scaling/REPORT.md) | generated reports A–G, with charts |
| [scaling/results.csv](scaling/results.csv) | every run |
| [scaling/summary.json](scaling/summary.json) | medians and ranges per configuration |
| [brokers.md](brokers.md) | the earlier four-way run (RStratix, Kafka, Redpanda, NATS), with latency |
| [application.md](application.md) | a real service moved from Kafka + NATS + Redis to RStratix: events, jobs and cache through its own code |
| [cache.md](cache.md) | the cache, 0.12.0 against 0.11.0: strings, collections, memory limit and eviction, authentication; Redis 8.12 as a one-time reference |

> **Out of date.** The rows against Kafka, NATS and the other brokers were measured with
> RStratix 0.5.0 and 0.6.0 (2026-12-02/03) and have not been measured again. They are not a
> statement about the current release. The table below says what each page still describes.

**Latency is deliberately not reported.** No broker is declared the overall winner.

## Which RStratix version each page measured

The table compares with **0.14.0**. 0.15.0 and 0.16.0 have not been benchmarked. Benchmarks are not rerun for every release. Each page
gives the version it measured; this table collects them.

| Page | RStratix measured | Date | Still describes 0.14.0? |
|---|---|---|---|
| [multi-node-aws.md](multi-node-aws.md) | **0.14.0**, against 0.13.0 | 2026-12-22 | yes |
| [application.md](application.md) | **0.11.0** (c097e71) | 2026-12-04 | yes; 0.12.0 and 0.13.0 change only the cache, which is faster ([cache.md](cache.md)); 0.14.0 changes replication and the client's timeouts |
| [cache.md](cache.md) | **0.12.0**, against 0.11.0 | 2026-12-04 | for the commands it measured; 0.13.0 moved entries up to 224 bytes to 4 KiB shard pages, not re-measured |
| [improvements.md](improvements.md) | 0.6.0 → 0.7.0 and 0.8.0 → 0.9.0 A/B | 2026-12-03 | yes, as release-to-release changes |
| This page and [scaling/](scaling/) | 0.6.0 (fca4c2c or later) | 2026-12-02/03 | broker rows are lower bounds; see below |
| [reliability.md](reliability.md) | 0.6.0 (c036c8d or later) | 2026-12-02/03 | yes; the soaks failed on a rule changed in 0.7.0 and have not been rerun |
| [brokers.md](brokers.md) | 0.5.0 (bd9f606) | 2026-12-02 | superseded by this page for throughput; still the only latency comparison |
| [scale.md](scale.md) | 0.5.0 | 2026-12-02 | yes |
| [replication.md](replication.md) | 0.5.0 (2d450d9) | 2026-12-02 | for one host; 0.14.0 changes dead-link detection and check-quorum, measured on three machines in [multi-node-aws.md](multi-node-aws.md) |
| [connections.md](connections.md) | 0.3.0 | 2026-12-01 | yes; 0.6.0 re-measured 100k connections at the same cost |

**What changed between the measured versions and 0.14.0:**

| Release | Change | Effect on these numbers |
|---|---|---|
| 0.7.0 | large payloads written and shared without copies; stream partitions append under their own locks; cheaper `fsync=always`; I/O threads min(cores, 4) | measured A/B in [improvements.md](improvements.md): large jobs and events about 2× faster, events 4 → 4 +50 %, `fsync=always` rows +17 to +31 %, single-producer small messages −5 to −6 % |
| 0.7.0 | host memory short because of other processes slows producers instead of refusing them | the cause of both soak failures in [reliability.md](reliability.md#soaks) |
| 0.9.0 | subscriber backpressure; outbound buffers reused | events 1 → 2 +4 to +10 %; a slow subscriber is no longer disconnected during bursts ([improvements.md](improvements.md)) |
| 0.10.0, 0.11.0 | in-memory cache with the Redis protocol on the broker port; cache transactions and blocking commands | the stream, queue, subject, storage and Raft code is unchanged. A connection's first bytes are checked once to tell the two protocols apart. Cache results: [application.md](application.md), [CACHE.md](../CACHE.md#performance) |
| 0.12.0 | cache connections on their own event loops; per-shard cache entry allocator | cache 1.6–2.0× faster than 0.11.0 ([cache.md](cache.md)). Broker throughput measured unchanged against 0.11.0 ([cache.md](cache.md#what-changed-in-0120)) |
| 0.13.0 | cache Pub/Sub, HyperLogLog, geo, BITOP/BITFIELD, SORT and LCS; cache entries up to 224 bytes on 4 KiB shard pages; Ubuntu packages | not measured. The new commands have no rows here; the smaller pages target memory use with small values |
| 0.14.0 | replicated queues: acks with `multiple` settle every job; dead Raft links detected in about 2 s; check-quorum on every tick; client `connect_timeout` and `dead_peer_timeout` | single-node rows unchanged. Replication failover measured on three machines: [multi-node-aws.md](multi-node-aws.md) |

So the RStratix rows on this page understate 0.14.0 for large messages, events with
several producers and `fsync=always`. They have not been re-measured against the other
brokers, so the cross-broker ratios below are still the 0.6.0 ones.

## Brokers and versions

| Broker | Version | Client used | Durability class in these runs | Settings |
|---|---|---|---|---|
| RStratix | git commit in each result line | C++ client (this repository) | ack-then-fsync≤50ms | standard profile, fsync every 50 ms (default) |
| RStratix (`rstratix-sync`) | same | same | fsync-before-ack | `fsync=always` |
| Apache Kafka | 4.4.0 (KRaft, single node) | librdkafka 2.16.0 | ack-then-fsync≤50ms | `log.flush.interval.ms=50`; producer `acks=all`, `linger.ms=2`; heap min(1 GB, RAM/2) |
| Redpanda | 26.3.1 | librdkafka 2.16.0 | fsync-before-ack | its own instance in production mode; `--smp N --memory 80%` |
| RabbitMQ | 4.0.5 (Erlang 27) | rabbitmq-c 0.15.0 | fsync-before-ack | its own node; quorum queues, persistent messages, publisher confirms; `+S N:N` |
| NATS JetStream | 2.15.3 | nats.c 3.15.0 | ack-then-fsync≤50ms | file store, `sync_interval: 50ms` |
| NATS core | 2.15.3 | nats.c 3.15.0 | memory (no persistence) | none |
| Apache Pulsar | 5.0.1 standalone | official C++ client 4.2.0 | fsync-before-ack | `journalSyncData=true`; standalone's default `false` never fsyncs the journal |

**Durability classes.** Throughput is comparable only within one class:

- **ack-then-fsync≤50ms:** the broker confirms the publish, then writes it to disk within
  50 ms. A power loss can lose up to 50 ms of confirmed messages.
- **fsync-before-ack:** the broker confirms only after the data is on disk.
- **memory:** nothing is persisted.

## Results

These are single-node results on one host
([limits of the measurements](#limits-of-the-measurements)). Each cell is the median of 3
or more runs, with the min–max range in brackets.

The RStratix rows come from 0.6.0: commit fca4c2c or later, with batched fan-out and
per-consumer byte budgets ([what changed since](#which-rstratix-version-each-page-measured)). **The fsync-before-ack rows are provisional.**
They were measured while two 24-hour soaks wrote to the same disk, and every
acknowledgement in that class waits for a disk sync. They will be re-measured on a quiet
disk.

### Reference configuration: 4 CPUs, 8 GB RAM, 256-byte messages

Workload names:

- **events:** 1 producer, 2 subscribers.
- **events 4→4:** 4 producers, 4 subscribers.
- **events 1→8:** fan-out to 8 subscribers.
- **jobs:** 4 producers, 4 workers.
- **jobs 1→1:** 1 producer, 1 worker.

Rates are messages published per second. Each event reaches every subscriber.

| Broker | Class | events | events 4→4 | events 1→8 | jobs | jobs 1→1 |
|---|---|---|---|---|---|---|
| RStratix | ack-then-fsync≤50ms | **933k** [879k–976k] | 425k [419k–456k] | **483k** [459k–521k] | 818k [741k–943k] | **870k** [751k–934k] |
| Kafka | ack-then-fsync≤50ms | 300k [270k–349k] | **631k** [235k–786k] | 292k [267k–309k] | **1.11M** [950k–1.16M] | 261k [109k–320k] |
| NATS JetStream | ack-then-fsync≤50ms | 114k [109k–116k] | 105k [91k–112k] | 45k [34k–56k] | 96k [91k–102k] | 102k [102k–103k] |
| RStratix `fsync=always` (provisional) | fsync-before-ack | 45k [45k–47k] | 138k [136k–142k] | 45k [45k–45k] | 116k [114k–118k] | 35k [35k–36k] |
| Redpanda (provisional) | fsync-before-ack | **149k** [145k–153k] | **430k** [394k–433k] | 24k [20k–111k] | **325k** [299k–349k] | **87k** [25k–91k] |
| RabbitMQ (provisional) | fsync-before-ack | 19k [6k–19k] | 13k [7k–14k] | 7k | 42k [39k–43k] | 16k |
| Pulsar (provisional) | fsync-before-ack | 114k [108k–116k] | 117k [112k–118k] | **62k** [61k–62k] | 242k [233k–273k] | 80k [80k–81k] |
| NATS core | memory | 1.13M [1.10M–1.22M] | 637k [637k–671k] | 264k [236k–265k] | unsupported | unsupported |

**Broker resource use, events (reference configuration):**

| Broker | Broker CPU-s per million events | Peak memory (MiB) |
|---|---|---|
| RStratix | 1.00 | 103 |
| Kafka | 7.46 | 864 |
| NATS JetStream | 14.1 | 196 |
| RStratix `fsync=always` | 1.21 | 98 |
| Redpanda | 1.49 | 927 |
| RabbitMQ | 84.3 | 587 |
| Pulsar | 4.15 | 1,848 |
| NATS core | 1.61 | 17 |

Jobs follow the same pattern: RStratix 1.79 CPU-s per million against Kafka's 2.57.

### Scaling from 1 to 9 CPUs (8 GB)

| Broker | events, 1 → 9 CPUs | events 4→4, 1 → 9 CPUs | jobs, 1 → 9 CPUs |
|---|---|---|---|
| RStratix | 867k → 961k | 390k → 522k | 689k → 912k |
| Kafka | 264k → 316k | 557k → 236k (bimodal runs, see limits) | 442k → 1.18M |
| NATS JetStream | 131k → 117k | 95k → 115k | 86k → 98k |
| RStratix `fsync=always` | 47k → 45k | 172k → 136k | 130k → 116k |
| Redpanda | 29k → 150k | 406k → 422k | 104k → 320k |
| RabbitMQ | 12k → 15k | 7k → 18k | 25k → 44k |
| Pulsar | 107k → 117k | 116k → 121k | 230k → 72k [60k–237k] |
| NATS core | 944k → 1.18M | 541k → 625k | unsupported |

- **RStratix's broker uses well under its CPU allotment** with these client counts (0.3–0.6
  of a core with one producer), so its curve mostly shows client limits, not broker limits.
- **Redpanda gains most from cores** (×5.1 on events), because it pins one shard per core.

### Memory limit (4 CPUs)

The results barely change between 1 GB and 20 GB for every broker except these:

- **Pulsar jobs fail at 1 GB.** The broker stops accepting connections: its JVM heap plus
  direct memory do not fit the limit.
- **Redpanda does not start with 8 CPUs and 1 GB.** It needs a minimum of memory per
  core.
- **RStratix `fsync=always`** events vary at 1 GB (10k–45k). That class is disk-bound
  (see the provisional note above).

The full tables and charts are in [scaling/REPORT.md](scaling/REPORT.md) (report B).

### Large messages (4 CPUs, 8 GB)

| Broker | jobs 64 KiB | events 1 MiB | jobs 1 MiB |
|---|---|---|---|
| RStratix | 7k | 341 | 450 |
| Kafka | **12k** [11k–14k] | **756** | 486 |
| NATS JetStream | 10k | 463 | **591** |
| RStratix `fsync=always` | 2k | 247 | 468 |
| Redpanda | 7k | 144 | 493 |
| RabbitMQ | 7k | 230 | 555 |
| Pulsar | 2k | 396 | 422 |

**RStratix 0.6.0 was behind Kafka and NATS JetStream with large messages.** Every
producer sends with at most 16 MiB unconfirmed. At these sizes the copy and encode path
dominates, while RStratix's lead at small sizes comes from per-message overhead.

0.7.0 removed most of those copies. In its A/B against 0.6.0, 64 KiB jobs went from 8.4k
to 17.3k/s, 1 MiB jobs from 547 to 1,126/s and 1 MiB events from 421 to 782/s
([improvements.md](improvements.md)). The A/B used a different run than this table, so
its absolute numbers are not comparable with the other brokers' rows. The cross-broker
large-message comparison has not been rerun.

### Leaders per category

These are at the reference configuration, within each durability class. There is no
overall winner. [scaling/REPORT.md](scaling/REPORT.md) has the full table.

| Category | ack-then-fsync≤50ms | fsync-before-ack (provisional) |
|---|---|---|
| Event throughput, 1 producer | RStratix | Redpanda |
| Event throughput, 4 producers | Kafka | Redpanda |
| Fan-out, 8 subscribers | RStratix | Pulsar |
| Job throughput, 4 → 4 | Kafka | Redpanda |
| Job throughput, 1 → 1 | RStratix | Redpanda |
| Large messages (64 KiB – 1 MiB) | Kafka / NATS JetStream | Redpanda / RabbitMQ |
| CPU and memory efficiency | RStratix (all efficiency rows) | RStratix `fsync=always` (most rows) |
| Persistence: zero loss and zero duplicates in every run | RStratix, Kafka, NATS JetStream | RStratix `fsync=always`, Redpanda, RabbitMQ, Pulsar |

Failover, crash and disk-full reliability are measured for RStratix only
([reliability.md](reliability.md)).

## What each broker supports (workloads in the spec)

This table describes the brokers, not these measurements. "Measured" says whether this
harness ran the workload on that broker.

| Workload | RStratix | Kafka / Redpanda | RabbitMQ 4.0 | NATS JetStream | NATS core | Pulsar |
|---|---|---|---|---|---|---|
| Events, 1 → N subscribers, fanout | yes (measured) | yes, one consumer group per subscriber (measured) | yes, fanout exchange with one queue per subscriber (measured) | yes, one consumer per subscriber (measured) | yes (measured) | yes, one subscription per subscriber (measured) |
| Competing job consumers | yes (measured) | yes, through partitions; parallelism is capped by the partition count (measured, 8 partitions) | yes (measured) | yes, work-queue stream (measured) | **no persistent queue: unsupported** | yes, Shared subscription (measured) |
| Per-message acknowledgement | yes | no: offsets are committed per partition | yes | yes | – | yes |
| Prefetch | yes | fetch sizes | yes (`basic.qos`) | `MaxAckPending` / pull batch | – | receiver queue |
| Batched acknowledgements | yes | offset commits | yes (`multiple` flag) | `AckAll` policy | – | ack grouping |
| Event replay | yes (streams) | yes | only with RabbitMQ streams (not used here) | yes | no | yes |
| Delayed jobs | yes | no | community plugin only | not measured | no | yes (`deliverAfter`, Shared subscriptions) |
| Retry with backoff | yes | no, client-side | via dead-letter + TTL | redelivery with `BackOff` | no | yes (retry-letter topic) |
| Priority | yes, up to `max_priority` levels | no | classic queues; quorum queues have 2 levels | no | no | no (consumer priority only) |
| Dead-letter queue | yes | no | yes (DLX) | no built-in DLQ (advisories) | no | yes (client DLQ policy) |
| Lazy / disk-backed backlog | yes (`lazy` with a memory window) | log on disk | quorum queues on disk | file store | no | BookKeeper on disk |

The harness measures only the first two rows (events, competing jobs) for every broker.
Delayed, retry, priority, dead-letter and lazy-backlog workloads were measured for
RStratix only (`rstratix-scaletest`; see [scale.md](scale.md)). No equivalent runs exist
for the other brokers, so there is no cross-broker comparison for those rows.

## Limits of each broker found in these runs

| Broker | Limit observed | Where |
|---|---|---|
| RStratix | **Large messages (0.6.0):** behind Kafka and NATS JetStream at 64 KiB to 1 MiB. About 2× faster since 0.7.0, not re-measured against them. Before commit 6aeac43, 256 KiB–1 MiB jobs stalled workers (slow-consumer disconnects); fixed in 0.6.0 by `prefetch_bytes` | Large messages |
| RStratix | **Events with 4 producers (0.6.0)** reach 425k/s against Kafka's 631k/s: appends to one stream were serialized. 0.7.0 appends per partition (+50 % in its A/B), not re-measured against Kafka | Reference table |
| RStratix | **Before commit f44b121, a full disk never recovered**: the active segment was not freed. Fixed in 0.6.0 | [reliability.md](reliability.md) |
| RStratix | **Up to 0.6.0, without its own memory limit, admission control watched host memory:** other processes' memory use could make it refuse publishes. Since 0.7.0 a host short of memory only slows producers | [reliability.md](reliability.md#soaks) |
| Kafka | **Results split between two levels** (about 700k or 230k/s for events 4→4) at the same configuration. The 6 s consumer-group assignment, and the soak's disk writes, are the likely causes | CPU scaling |
| Kafka | **Rejects 1 MiB payloads with its defaults**: `message.max.bytes` was raised to 2 MiB | Settings |
| Redpanda | **Does not start with 8 cores under 1 GB** (memory per core) | RAM matrix |
| Redpanda | **Rejects 1 MiB payloads with its defaults**: `kafka_batch_max_bytes` was raised to 2 MiB | Settings |
| RabbitMQ | **Lowest persistent throughput** (quorum queues, confirms) and the highest CPU per message | Reference table |
| NATS JetStream | **Refuses async publishes beyond its pending limit** ("too many requests", 10167) when the client keeps 256 MiB in flight. Pulls larger than the connection buffer lose events (no acks); both avoided with 16 MiB bounds | Harness notes |
| Pulsar | **Jobs fail under 1 GB** (connection refused; JVM heap plus direct memory exceed the limit) | RAM matrix |
| Pulsar | **Standalone does not fsync its journal by default** (`journalSyncData=false`); measured with `true` | Settings |
| NATS core | **No persistence, no work queue**: jobs unsupported | All |

## Limits of the measurements

- **One host.** All brokers and clients run on one machine (i7-12700F, 30 GB RAM, NVMe,
  ext4), over loopback. The results show neither network-bound behaviour nor real
  replication.
- **Single-node brokers only.** Replicated runs (Raft, ISR, quorum queues with 3
  replicas, BookKeeper ensembles) are not part of this matrix. RStratix replication is
  measured separately in [replication.md](replication.md).
- **CPU pinning uses `taskset`, not a cgroup cpuset**, because the user session does not
  delegate cpuset. There is no CPU quota, so throttling is always 0 (recorded anyway).
  The broker's logical CPUs share physical cores' caches with the client CPUs.
- **The host is not idle.** A desktop session, an editor and a 24-hour RStratix soak
  (pinned to CPUs 18–19) ran during the matrix, and the governor is `powersave`. The
  run-to-run ranges show the resulting noise. Configurations with a spread above 30 %
  were repeated, and every run counts in the median.
- **RAM limits above about 13 GB were not binding.** The host had about 13 GB free, so
  the 16 and 20 GB limits were run but did not constrain anything. Reports mark them
  with †.
- **Client-bound runs.** With one producer, some brokers use well under their CPU
  allotment. The "cores consumed" table shows this. The `p4c4` events runs use four
  producers to load the broker harder.
- **Short runs carry setup costs.** CPU seconds per million include connection setup
  and consumer-group joins. Kafka and Redpanda clients wait 6 s for partition
  assignment before measuring; that wait is in the broker CPU window but not in the
  throughput.
- **Clients differ.** Each broker uses its own official or standard C/C++ client. Client
  efficiency is part of what is measured.
- **Some workloads are RStratix-only.** Crash recovery, failover, backlog drain and
  disk-full behaviour have been measured for RStratix only.
- **Superseded runs are kept but not reported.** The raw JSON lines in `/var/tmp` (not in
  the repository) also contain runs made before harness or broker fixes. The report
  ([scaling/](scaling/)) excludes them:
  - 64 KiB–1 MiB runs before the byte-bounded producer window and JetStream fetches;
  - RStratix large-job runs before the byte budget;
  - Kafka and Redpanda 1 MiB runs before the 2 MiB message limit;
  - RabbitMQ large-message runs that overlapped a harness rebuild;
  - RStratix grid runs blocked by an installed RStratix service on the same port.

  Every replacement run used the current harness. Each result line records its broker
  configuration and the hash of the `rstratixd` binary.
