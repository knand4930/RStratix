# RStratix vs Kafka vs Redpanda vs NATS: neutral single-node benchmark

Audience: engineers choosing a broker. Every number below was measured; nothing is
extrapolated.

Each broker is driven by its **standard client with throughput-friendly settings**, not
through any particular application. The harness is `brokerbench`:

- Kafka and Redpanda through `rdkafka` 0.39;
- NATS through `async-nats` 0.49;
- RStratix through its Rust client.

Measured on 2026-12-01, before the CPU-per-message work that followed: up to 68% less broker
CPU per job and new batch operations. The RStratix columns will be re-measured once the
clients batch automatically.

## Setup

| | |
|---|---|
| Machine | i7-12700F (20 threads), 30 GB RAM, NVMe ext4, Ubuntu 26.04; everything on loopback, one broker under load at a time, data on the same disk |
| Kafka 4.4.0 | KRaft single node, defaults (`-Xmx1G`); flushing left to the OS |
| Redpanda 26.3.1 | installed from its apt repository, `rpk redpanda mode dev` (all 20 cores, overprovisioned). Dev mode runs with `--unsafe-bypass-fsync=true`: no disk syncs |
| Kafka/Redpanda clients | producer `acks=all`, `linger.ms=2`, `batch.size=256 KiB`, no compression; consumers auto-commit, `fetch.wait.max.ms=5` |
| NATS 2.15.3 | defaults. **core**: plain subjects (no persistence). **JetStream**: file storage (syncs every 2 min by default); async publish; pull consumers, batches of 500; fire-and-forget `ack()` for jobs |
| RStratix 0.4.0 | from the `.deb`, `standard` profile (20 network threads), authentication on, `fsync` every 50 ms. Events: a stream captures the subject, plus 2 subscribers. Jobs: a queue with 4 consumers, prefetch 500, acks without waiting for a reply |
| Messages | 256 bytes; send timestamp in the payload |
| Throughput mode | 300,000 messages, pipelined (1,000 unacknowledged publishes per producer) |
| Latency mode | fixed 10,000 messages/s for 5 s; delivery latency at the consumers |
| Runs | 3 rounds interleaved across all brokers; every run deletes its topic/stream/queue; brokers start from empty data; medians shown, throughput range in brackets |

Workloads:

- **events:** 1 producer, 2 independent subscribers; each subscriber receives every
  message (fan-out). Persistent, except core NATS.
- **jobs:** 4 producers feed a durable queue (a topic with 8 partitions for Kafka and
  Redpanda). 4 competing workers process every message once from the group's point of view.

**Every run of every broker delivered 100% of messages.**

## Results

### Events (1 → 2 subscribers)

| | Kafka | Redpanda | NATS JetStream | RStratix | NATS core ³ |
|---|---|---|---|---|---|
| Throughput, end to end | 249k/s ¹ | 249k/s ¹ | 75k/s | 109k/s | **525k/s** |
| Broker CPU per 300k messages | **0.89 core-s** | 1.33 | 8.07 | 13.24 | 1.01 |
| Latency at 10k/s, p50 | 2.20 ms | 2.18 ms | 0.38 ms | **0.13 ms** | 0.26 ms |
| Latency at 10k/s, p99 | 3.13 ms | 3.06 ms | 1.32 ms | 0.54 ms | **0.45 ms** |
| Latency at 10k/s, p99.9 | 3.59 ms | 3.39 ms | 3.06 ms | 0.92 ms | **0.59 ms** |
| Broker CPU at 10k/s (% of one core) | **15%** | 19% | 50% | 68% | 19% |
| Broker memory, idle / peak | 1,091 / 1,095 MiB | 4,996 / 5,081 MiB ² | 102 / 212 MiB | **28 / 33 MiB** | 28 / 31 MiB |

### Jobs (4 producers → 4 workers)

| | Kafka | Redpanda | NATS JetStream | RStratix |
|---|---|---|---|---|
| Throughput, end to end | 548k/s | **598k/s** | 63k/s | 53k/s |
| Broker CPU per 300k messages | **0.71 core-s** | 3.01 | 11.14 | 16.38 |
| Latency at 10k/s, p50 | 2.53 ms | 2.53 ms | 0.36 ms | **0.16 ms** |
| Latency at 10k/s, p99 | 104.9 ms | 3.48 ms | 1.41 ms | **0.56 ms** |
| Latency at 10k/s, p99.9 | 149.2 ms | 4.17 ms | 3.13 ms | **1.53 ms** |
| Broker CPU at 10k/s (% of one core) | **23%** | 54% | 81% | 126% |
| Broker memory, idle / peak | 1,092 / 1,097 MiB | 5,029 / 5,083 MiB ² | 90 / 107 MiB | **30 / 36 MiB** |

¹ Kafka and Redpanda land on the same events figure. With one producer and 1,000
messages in flight, the shared test client is probably the limit here, not either broker.
Their jobs figures, with 4 producers, are 2.2–2.4× higher.

² Redpanda reserves most of the memory it is given at start-up (Seastar). It can run
with far less, using `--memory`.

³ Core NATS stores nothing: a subscriber that falls behind loses messages, by design.
In this session nothing was lost; in an earlier session it lost 2–12% at full speed.

## What this means

- **Throughput per CPU: Kafka and Redpanda, by a wide margin.**
  - They batch thousands of messages per request and per disk write.
  - For jobs they moved 548k–598k msg/s against 53k–63k for RStratix and NATS JetStream.
  - Kafka used 18–23× less broker CPU per message than RStratix.
- **Latency: RStratix is the lowest of the persistent brokers.**
  - Median 0.13–0.16 ms, against about 0.37 ms for NATS JetStream and about 2.2–2.5 ms
    for Kafka and Redpanda.
  - Its tail stayed short as well: p99.9 under about 1.5 ms.
  - Kafka's competing-consumer tail was long: p99 105 ms. Redpanda avoided that
    (p99 3.5 ms).
- **Memory: RStratix and NATS core are smallest** (about 30 MB). Then NATS JetStream
  (about 100–200 MB), Kafka (about 1.1 GB) and Redpanda (about 5 GB, configurable).
- **Durability: RStratix was the strictest configuration in this test.** It flushed
  every 50 ms. Kafka leaves flushing to the OS, Redpanda dev mode bypasses `fsync`
  entirely, and JetStream syncs every 2 minutes.
- **RStratix's weakness is CPU per message.** It processes each message as its own frame,
  write and delivery; batching is the planned fix. A second issue found here: about
  0.5 MB of memory per stream or queue, even when empty, which matters with thousands of
  them.

## Choosing

| Priority | Best fit |
|---|---|
| Maximum throughput per CPU at very high volume | **Kafka** or **Redpanda** (Redpanda: same API, no JVM, shorter latency tail; much more memory by default) |
| Lowest latency with persistence, tiny memory, built-in job queue with acks/retries/DLQ | **RStratix** |
| Lowest latency without persistence | **NATS core** |
| Balanced latency and memory with persistence, mature ecosystem | **NATS JetStream** |
| Replication across nodes, surviving a node loss | Kafka, Redpanda, NATS JetStream clusters. RStratix does not replicate yet |
| Maturity, ecosystem, managed offerings | Kafka, then NATS and Redpanda. RStratix is new and not yet proven in production |

**Not covered:**

- multi-node clusters and failover;
- large messages;
- long-running soak tests;
- tuning beyond the settings above.

These single-node results should not be read as a general ranking.

## Reproduce

```bash
# start each broker (see the setup table), then:
brokerbench <kafka|redpanda|nats-core|nats-js|rstratix> <events|jobs> <throughput|latency>
# env: N (300000), R (10000), T (5), W (1000), SIZE (256); KAFKA=host:port for Kafka/Redpanda;
#      RSTRATIX_URL / RSTRATIX_TOKEN for RStratix
```
