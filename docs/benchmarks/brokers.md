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

Measured on 2026-12-02 with RStratix built from `main` (commit `f175f33`).

> **Update after this run (RStratix only, same harness and settings, 2026-12-02):**
>
> - **Events:** batched subject publishing (`PUB_MULTI`, used by `event_producer`) raised
>   RStratix from 252k/s to **536k–587k/s**. That is ahead of Kafka (363k/s) and Redpanda
>   (318k/s) in the table below. Broker CPU dropped from 3.33 to **0.87–0.92 core-s** per
>   300k messages (Kafka: 0.64).
> - **Jobs:** the queue now writes a batch to disk outside its lock, so consumers keep
>   running meanwhile. That raised jobs from 495k/s to **545k–638k/s**. Kafka still leads
>   with 1,195k/s over 8 partitions.
>   - Remaining limit: one queue serializes its publishes, deliveries and acks. With publish
>     alone at 1.37M/s and consume alone at 908k/s, one lock caps the mix near 550k/s.
>   - The next step is sharded queues, to process in parallel as Kafka partitions do.
>
> The other brokers were not re-run with these changes; the table below is the original
> interleaved run. A full four-way re-run on a quiet machine will replace it.

## Setup

| | |
|---|---|
| Machine | i7-12700F (20 threads), 30 GB RAM, NVMe ext4, Ubuntu 26.04; everything on loopback, one broker under load at a time, data on the same disk. Desktop machine with other work running: tail latencies (p99.9) carry noise for every broker |
| Kafka 4.4.0 | KRaft single node, defaults (`-Xmx1G`); flushing left to the OS |
| Redpanda 26.3.1 | installed from its apt repository, `rpk redpanda mode dev` (all 20 cores, overprovisioned). Dev mode runs with `--unsafe-bypass-fsync=true`: no disk syncs |
| Kafka/Redpanda clients | producer `acks=all`, `linger.ms=2`, `batch.size=256 KiB`, no compression; consumers auto-commit, `fetch.wait.max.ms=5` |
| NATS 2.15.3 | defaults. **core**: plain subjects (no persistence). **JetStream**: file storage (syncs every 2 min by default); async publish; pull consumers, batches of 500; fire-and-forget `ack()` for jobs |
| RStratix | `standard` profile (20 network threads), authentication off, `fsync` every 50 ms. Events: a stream captures the subject, plus 2 subscribers. Jobs: a queue with 4 consumers, prefetch 500, batched acks |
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

| | Kafka | Redpanda | NATS JetStream | RStratix |
|---|---|---|---|---|
| Throughput, end to end | **1,195k/s** [1,190–1,238k] | 1,097k/s [923–1,221k] | 88k/s | 495k/s [479–495k] |
| Broker CPU per 300k messages | **0.71 core-s** | 11.57 | 8.23 | 0.92 |
| Latency at 10k/s, p50 | 2.12 ms | 2.11 ms | 0.10 ms | **0.05 ms** |
| Latency at 10k/s, p99 | 105.6 ms | 5.74 ms | 0.40 ms | **0.31 ms** |
| Latency at 10k/s, p99.9 | 150.1 ms | 8.11 ms | **0.90 ms** | 1.92 ms |
| Broker CPU at 10k/s (% of one core) | **20%** | 190% | 108% | 78% |
| Broker memory, idle / peak | 830 / 895 MiB | 5,514 / 5,544 MiB ¹ | 65 / 97 MiB | **31** / 181 MiB ² |

### Events (1 → 2 subscribers)

| | Kafka | Redpanda | NATS JetStream | RStratix | NATS core ³ |
|---|---|---|---|---|---|
| Throughput, end to end | 363k/s | 318k/s | 97k/s | 252k/s [194–267k] | **919k/s** |
| Broker CPU per 300k messages | **0.64 core-s** | 4.65 | 5.74 | 3.33 | 0.70 |
| Latency at 10k/s, p50 | 1.25 ms | 1.29 ms | 0.09 ms | 0.06 ms | **0.04 ms** |
| Latency at 10k/s, p99 | 2.37 ms | 3.98 ms | 0.52 ms | **0.17 ms** | **0.17 ms** |
| Latency at 10k/s, p99.9 | 2.67 ms | 6.42 ms | 2.00 ms | 1.87 ms | **1.41 ms** |
| Broker CPU at 10k/s (% of one core) | **11%** | 57% | 58% | 40% | 21% |
| Broker memory, idle / peak | 790 / 829 MiB | 5,318 / 5,500 MiB ¹ | 27 / 122 MiB | 31 / 33 MiB | 32 / 32 MiB |

¹ Redpanda reserves most of the memory it is given at start-up (Seastar). It can run
with far less, using `--memory`.

² The jobs peak is the queue's backlog held in memory during the 300k-message burst.

³ Core NATS stores nothing: a subscriber that falls behind loses messages, by design.

The C++ harness drives every broker harder than the earlier Rust one: Kafka's jobs figure
went from 548k/s to 1,195k/s with the same broker settings. Compare brokers within this
page, not with older figures.

## What this means

- **Jobs: RStratix is now close to Kafka on CPU per message** (0.92 against 0.71 core-s
  per 300k jobs; it was 23× in the previous run).
  - It moves about 0.4× Kafka's jobs throughput, about 5.6× NATS JetStream's, with the
    lowest median and p99 latency of the persistent brokers.
  - Kafka still leads raw throughput. Redpanda in dev mode matches it, at 16× Kafka's CPU.
- **Latency: RStratix has the lowest median and p99 of the persistent brokers.**
  - Median 0.05–0.06 ms, against 0.09–0.10 ms for NATS JetStream and about 1.2–2.1 ms for
    Kafka and Redpanda.
  - At p99.9 it lands at 1.9 ms, with NATS JetStream and core NATS at 0.9–2.0 ms on the same
    machine. Tail latency still needs a quiet-machine and long-run study.
  - Kafka's competing-consumer tail is long: p99 106 ms.
- **Events (fan-out): RStratix is behind Kafka and Redpanda.** Each subscriber delivery is
  still a separate frame; batching that path is the next CPU target.
- **Memory: RStratix and NATS are smallest** (about 30 MB idle). Kafka uses about 0.8 GB and
  Redpanda about 5.5 GB (configurable).
- **Durability: RStratix was the strictest configuration in this test.** It flushed
  every 50 ms. Kafka leaves flushing to the OS, Redpanda dev mode bypasses `fsync`
  entirely, and JetStream syncs every 2 minutes. Crash testing (SIGKILL while publishing
  and acknowledging) is described in [docs/ENGINEERING.md](../ENGINEERING.md).

## Choosing

| Priority | Best fit |
|---|---|
| Maximum throughput at very high volume | **Kafka** (or Redpanda: same API, no JVM, much more CPU and memory by default) |
| Job queues: lowest latency with persistence, small memory, acks/retries/delays/priorities/DLQ built in | **RStratix** |
| Lowest latency without persistence | **NATS core** |
| Balanced latency and memory with persistence, mature ecosystem | **NATS JetStream** |
| Replication across nodes, surviving a node loss | Kafka, Redpanda, NATS JetStream clusters. RStratix replicates queues (3 nodes, Raft; [replication.md](replication.md)); its streams are still single-copy |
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
# build the harness (fetches librdkafka and nats.c):
cmake -S . -B build-compare -G Ninja -DCMAKE_BUILD_TYPE=Release -DRSTRATIX_BUILD_COMPARE=ON
ninja -C build-compare brokerbench
build-compare/brokerbench <kafka|redpanda|nats-core|nats-js|rstratix> <events|jobs> <throughput|latency>
# env: N (300000), R (10000), T (5), W (1000), SIZE (256); KAFKA=host:port for Kafka/Redpanda;
#      NATS=url; RSTRATIX_URL / RSTRATIX_TOKEN for RStratix; RSX_BATCH / RSX_INFLIGHT tune the
#      RStratix client's batching; SLOW_US=n lists every delivery slower than n µs with its time
```
