# RStratix vs Kafka vs Redpanda vs NATS: neutral single-node benchmark

Audience: engineers choosing a broker. Every number below was measured; nothing is
extrapolated.

Each broker is driven by its **standard client with throughput-friendly settings**, not
through any particular application. The harness is `brokerbench`
([bench/compare/brokerbench.cpp](../../bench/compare/brokerbench.cpp)), one C++ program:

- Kafka and Redpanda through `librdkafka` 2.16;
- NATS through `nats.c` 3.15;
- RStratix through its C++ client, with automatic batching (`queue_producer`,
  `ack_batcher`).

> **Out of date.** Not measured again since; no statement about the current release.
>
> **Version.** This page measured RStratix **0.5.0**. For throughput it is superseded by
> [comparison.md](comparison.md) (0.6.0, every broker, CPU and memory limits). It is kept
> because it is the only page that compares **latency** across brokers. RStratix has
> changed since in ways that affect these rows: 0.6.0 batched fan-out and added byte
> budgets, 0.7.0 doubled large-message throughput, and 0.9.0 added subscriber
> backpressure ([what changed](comparison.md#which-rstratix-version-each-page-measured)).
> The 0.10 to 0.13 releases added and extended the cache, and 0.14.0 changed replication
> and the client's timeouts. They did not change the single-node message paths. None of
> this has been re-measured against the other brokers here.

Measured on 2026-12-02, evening run, with RStratix 0.5.0 built from `main` (commit `bd9f606`:
batched event publishing, sharded queues, jemalloc). The machine was also running a 24-hour
RStratix soak test at 10,000 messages/s, about one core. That load applied equally to
every broker, because all runs were interleaved.

## Setup

| | |
|---|---|
| Machine | i7-12700F (20 threads), 30 GB RAM, NVMe ext4, Ubuntu 26.04; everything on loopback, one broker under load at a time, data on the same disk. Desktop machine with other work running: tail latencies (p99.9) carry noise for every broker |
| Kafka 4.4.0 | KRaft single node, defaults (`-Xmx1G`); flushing left to the OS |
| Redpanda 26.3.1 | installed from its apt repository, `rpk redpanda mode dev` (all 20 cores, overprovisioned). Dev mode runs with `--unsafe-bypass-fsync=true`: no disk syncs |
| Kafka/Redpanda clients | producer `acks=all`, `linger.ms=2`, `batch.size=256 KiB`, no compression; consumers auto-commit, `fetch.wait.max.ms=5` |
| NATS 2.15.3 | defaults. **core**: plain subjects (no persistence). **JetStream**: file storage (syncs every 2 min by default); async publish; pull consumers, batches of 500; fire-and-forget `ack()` for jobs |
| RStratix | `standard` profile (20 network threads), authentication off, `fsync` every 50 ms. Events: a stream captures the subject, plus 2 subscribers; the producer batches (`event_producer`). Jobs: a queue with 4 consumers, prefetch 500 per shard, batched acks; shown unsharded and with 8 shards (the Kafka and Redpanda topic has 8 partitions) |
| Messages | 256 bytes; send timestamp in the payload |
| Throughput mode | 300,000 messages, pipelined (1,000 unacknowledged publishes per producer) |
| Latency mode | fixed 10,000 messages/s for 5 s; delivery latency at the consumers |
| Runs | 3 rounds interleaved across all brokers; every run deletes its topic/stream/queue; medians shown, throughput range in brackets |

Workloads:

- **events:** 1 producer, 2 independent subscribers; each subscriber receives every
  message (fan-out). Persistent, except core NATS.
- **jobs:** 4 producers feed a durable queue (a topic with 8 partitions for Kafka and
  Redpanda). 4 competing workers process every message once from the group's point of view.

**Every run of every broker delivered 100% of messages.**

## Results

### Jobs (4 producers → 4 workers)

| | Kafka | Redpanda | NATS JetStream | RStratix, 1 queue | RStratix, 8 shards |
|---|---|---|---|---|---|
| Throughput, end to end | 1,134k/s [1,114–1,305k] | 1,099k/s [376–1,167k] | 78k/s | 841k/s [773–918k] | **1,204k/s** [1,102–1,230k] |
| Broker CPU per 300k messages | **0.36 core-s** | 10.25 | 9.12 | 0.69 | 0.91 |
| Latency at 10k/s, p50 | 2.13 ms | 2.13 ms | 0.12 ms | **0.06 ms** | **0.06 ms** |
| Latency at 10k/s, p99 | 105.9 ms | 4.90 ms | 0.77 ms | **0.33 ms** | 0.34 ms |
| Latency at 10k/s, p99.9 | 150.8 ms | 6.28 ms | 1.88 ms | **1.71 ms** | 2.55 ms |
| Broker CPU at 10k/s (% of one core) | **19%** | 210% | 144% | 102% | 96% |
| Broker memory, idle / peak | 1,246 / 1,246 MiB | 5,869 / 5,871 MiB ¹ | 66 / 98 MiB | **32** / 134 MiB ² | 41 / 55 MiB |

### Events (1 → 2 subscribers)

| | Kafka | Redpanda | NATS JetStream | RStratix | NATS core ³ |
|---|---|---|---|---|---|
| Throughput, end to end | 361k/s | 308k/s | 95k/s | 768k/s [597–912k] | **866k/s** |
| Broker CPU per 300k messages | **0.56 core-s** | 4.75 | 5.90 | 0.67 | 0.75 |
| Latency at 10k/s, p50 | 1.23 ms | 1.18 ms | 0.10 ms | 0.06 ms | **0.04 ms** |
| Latency at 10k/s, p99 | 2.33 ms | 2.35 ms | 0.97 ms | 0.36 ms | **0.23 ms** |
| Latency at 10k/s, p99.9 | 2.78 ms | 8.98 ms | 1.98 ms | **1.10 ms** | 1.15 ms |
| Broker CPU at 10k/s (% of one core) | **9%** | 64% | 62% | 69% | 23% |
| Broker memory, idle / peak | 1,245 / 1,245 MiB | 5,861 / 5,863 MiB ¹ | 28 / 137 MiB | 80 / 80 MiB ⁴ | **31 / 31 MiB** |

¹ Redpanda reserves most of the memory it is given at start-up (Seastar). It can run
with far less, using `--memory`.

² The single-queue peak is the queue's backlog held in memory during the 300k-message
burst.

³ Core NATS stores nothing: a subscriber that falls behind loses messages, by design. It is
the reference for "no persistence", not a like-for-like competitor.

⁴ One RStratix broker served every RStratix run in turn. jemalloc returns freed memory to
the system gradually, so the idle figure includes memory kept from the previous runs (a
fresh RStratix node idles at 18–31 MiB).

Kafka's CPU and memory figures come from a second interleaved set of 3 rounds (Kafka and
RStratix with 8 shards). The first set sampled Kafka's shell wrapper instead of the JVM.
Its Kafka throughput and latency were consistent with the second set (events 372k/s, jobs
906k/s; p50 1.25 / 2.15 ms).

### Jobs throughput, follow-up (same evening)

After this run, three further changes landed:

- The C++ client encodes producer batches straight into the frame, with no intermediate
  copies, and hands deliveries to the callback without copying the handler per message.
  The client does 23% less work per job (instruction count, 100k jobs).
- Broker deliveries no longer carry an empty message object.
- Batches pass through to the queue shard without per-message moves. The broker does 12%
  less work per job.

Kafka and RStratix were then run alternately, 300,000 jobs each, with Kafka warm:

| Jobs throughput | Runs | Median |
|---|---|---|
| Kafka (8 partitions) | 844k, 1,112k, 1,150k, 1,167k | 1,131k/s |
| RStratix, 16 shards | 1,200k, 1,235k, 1,295k, 1,343k | **1,265k/s** |
| RStratix, 8 shards (previous alternating set) | 1,049k–1,252k | 1,098k/s |

Every RStratix 16-shard run was above Kafka's best run, about 12% ahead at the median.
With 8 shards it is level with Kafka. Broker CPU per 300k jobs in this set: Kafka 0.82
core-s (including JVM GC), RStratix 0.97. All runs delivered 100%.

The machine was busy throughout: an IDE indexer and a browser at about one core each,
plus the soak test. Absolute numbers are lower than on a quiet machine. Only the
alternating comparison is meaningful.

## What this means

| Row | Leader |
|---|---|
| Jobs throughput | **RStratix with 16 shards** (1,265k/s median, every run above Kafka's best; see the follow-up below); with 8 shards on par with Kafka |
| Jobs latency (p50, p99, p99.9) | **RStratix**: p50 0.06 ms against 0.12 (JetStream) and 2.1 ms (Kafka, Redpanda) |
| Jobs and events CPU per message | **Kafka**: 0.36 and 0.56 core-s per 300k, against 0.69–0.91 and 0.67 for RStratix |
| Jobs memory | **RStratix** (32–41 MiB idle) |
| Events throughput | **NATS core** (no persistence), then **RStratix** (768k/s), ahead of Kafka (361k/s) and Redpanda (308k/s) |
| Events latency | NATS core for p50 and p99 (no persistence); **RStratix** for p99.9, and the lowest at every percentile among persistent brokers |
| CPU at a steady 10k/s | **Kafka** (9–19% of a core); RStratix uses 69–102% |

- **What changed since the first run.**
  - Events publishing is batched: RStratix went from 252k/s to 768k/s, and its CPU per
    message fell five-fold.
  - Queues can be sharded for parallelism like Kafka partitions, reaching Kafka's jobs
    throughput.
  - A queue writes a batch to disk outside its lock.
  - The daemon uses jemalloc.
- **Where RStratix still trails.** CPU, both per message under load and at a steady
  10k/s. Kafka batches far more per request and per disk write. RStratix's per-message
  bookkeeping (acks, leases, delivery tracking) is the next optimisation target.
- **Durability: RStratix was the strictest configuration in this test.** It flushed
  every 50 ms. Kafka leaves flushing to the OS, Redpanda dev mode bypasses `fsync`
  entirely, and JetStream syncs every 2 minutes. Crash testing (SIGKILL while publishing
  and acknowledging) is described in [docs/ENGINEERING.md](../ENGINEERING.md).

## Choosing

| Priority | Best fit |
|---|---|
| Maximum throughput at very high volume | **Kafka** or **RStratix with sharded queues** (on par for jobs; Kafka uses about half the CPU per message); Redpanda: Kafka API, no JVM, much more CPU and memory by default |
| Job queues: lowest latency with persistence, small memory, acks/retries/delays/priorities/DLQ built in | **RStratix** |
| Lowest latency without persistence | **NATS core** |
| Balanced latency and memory with persistence, mature ecosystem | **NATS JetStream** |
| Replication across nodes, surviving a node loss | Kafka, Redpanda, NATS JetStream clusters. RStratix replicates queues (3 nodes, Raft; [replication.md](replication.md)); its streams are still single-copy |
| Maturity, ecosystem, managed offerings | Kafka, then NATS and Redpanda. RStratix is new and not yet proven in production |

**Not covered:**

- multi-node clusters and failover (for RStratix alone, see
  [multi-node-aws.md](multi-node-aws.md));
- large messages;
- long-running soak tests;
- tuning beyond the settings above.

These single-node results should not be read as a general ranking.

## Reproduce

```bash
# start each broker (see the setup table), then:
# build the harness (fetches librdkafka and nats.c):
cmake -S . -B build-compare -G Ninja -DCMAKE_BUILD_TYPE=Release -DRSTRATIX_BUILD_COMPARE=ON
ninja -C build-compare brokerbench
build-compare/brokerbench <kafka|redpanda|nats-core|nats-js|rstratix> <events|jobs> <throughput|latency>
# env: N (300000), R (10000), T (5), W (1000), SIZE (256); KAFKA=host:port for Kafka/Redpanda;
#      NATS=url; RSTRATIX_URL / RSTRATIX_TOKEN for RStratix; RSX_BATCH / RSX_INFLIGHT tune the
#      RStratix client's batching; RSX_SHARDS shards the jobs queue; RSX_PREFETCH, RSX_CONSUMERS; SLOW_US=n lists every delivery slower than n µs with its time
```
