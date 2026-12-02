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
| [brokers.md](brokers.md) | the earlier four-way run (RStratix, Kafka, Redpanda, NATS) |

**Latency is deliberately not reported.** No broker is declared the overall winner.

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

<!-- RESULTS -->
Results will be added when the matrix completes.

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

<!-- BROKER-LIMITS -->
Results will be added when the matrix completes.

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
