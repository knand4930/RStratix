# Queue depth and connection-count scale

Audience: engineers sizing RStratix for deep backlogs or many clients. Every number below
was measured with `rstratix-scaletest` against a real `rstratixd` (release build,
`standard` profile, `fsync` every 50 ms) on one machine: i7-12700F, 30 GB RAM, NVMe ext4.
Measured on 2026-12-02 with RStratix **0.5.0**.

> **Version.** Not re-measured for 0.14.0. Since 0.5.0, the queue path gained per-consumer
> byte budgets (0.6.0) and copy-free large payloads (0.7.0), and 0.10.0 added the cache.
> 0.14.0 changes replication only; these are single-node runs.
> Lazy queues, the memory window and recovery work as described here. The 0.6.0 backlog
> runs in [reliability.md](reliability.md#backlog-and-recovery) found similar figures:
> 140 MiB of heap and a 0.75 s restart at 100M jobs, against 143 MiB and 0.50 s here.

Memory figures are the broker's own heap (anonymous resident memory). The message log is
memory-mapped; those pages are page cache the kernel reclaims under pressure, and are not
counted.

## 10M and 100M queued jobs

One queue, 256-byte jobs, 4 producers (adaptive batching), then a broker restart, then 4
consumers draining with batched acks.

```bash
rstratix-scaletest --daemon /usr/bin/rstratixd --data /var/tmp/rsx-scale --scenario depth --messages 100000000
```

| | 1M (in-memory queue) | 1M (`lazy`) | 10M (`lazy`) | 100M (`lazy`) |
|---|---|---|---|---|
| Publish rate | 1.37M/s | 2.74M/s | 2.33M/s | 2.28M/s |
| Broker heap with every job queued | 675 MiB | 29 MiB | 46 MiB | 143 MiB |
| Restart until the queue is back | 0.50 s | 0.12 s | 0.34 s | 0.50 s |
| Drain rate | 908k/s | 476k/s | 685k/s | 467k/s |
| Peak heap while draining | 676 MiB | 76 MiB | 110 MiB | 198 MiB |
| Disk | 0.26 GiB | 0.26 GiB | 2.6 GiB | 26.5 GiB |
| Delivered exactly once | yes | yes | yes | yes |

**How it works.** A `lazy` queue keeps at most `memory_window` jobs (default 100,000)
indexed in memory; the rest wait on disk. As the window drains, they are read back in
batches, in order. A restart reads only the window, not the whole backlog.

An in-memory queue at 100M jobs would need about 67 GB. Priorities and per-message TTL
apply within the window.

## 100–1,000 concurrent producers and consumers

Each producer has its own connection and publishes 1,000 jobs, one at a time (no
batching), each waiting for its acknowledgement. Each consumer has its own connection,
with prefetch 10 and batched acks.

```bash
rstratix-scaletest --daemon /usr/bin/rstratixd --data /var/tmp/rsx-conc --scenario concurrency --producers 1000 --consumers 1000
```

| Producers / consumers | 100 / 100 | 500 / 500 | 1,000 / 1,000 |
|---|---|---|---|
| Jobs | 100,000 | 500,000 | 1,000,000 |
| Throughput | 53.9k/s | 53.0k/s | 48.7k/s |
| Delivery latency p50 / p99 / p99.9 | 1.5 / 2.6 / 3.6 ms | 9.0 / 11.4 / 12.4 ms | 19.5 / 27.1 / 33.6 ms |
| Jobs per consumer, min / max | 1,000 / 1,000 | 1,000 / 1,000 | 1,000 / 1,000 |
| Broker heap, connected / peak | 3 / 4 MiB | 7 / 9 MiB | 12 / 18 MiB |
| Delivered exactly once, nothing left | yes | yes | yes |

Every job arrived exactly once and the work was spread perfectly evenly.

Throughput stays around 50k jobs/s whatever the client count. Each producer sends one
message per round trip, and the clients ran on the same 20 threads as the broker, so
latency grows with the number of waiting producers. With batching (`queue_producer`) one
producer moves hundreds of thousands of jobs per second
([brokers.md](brokers.md)).

## Long-running soak

```bash
rstratix-scaletest --daemon /usr/bin/rstratixd --data /var/tmp/rsx-soak/data --scenario soak --minutes 1440 --rate 10000 --out soak.jsonl
```

This runs a steady 10,000 jobs/s through 4 producers and 4 consumers. Every minute it
writes one JSON line with:

- throughput;
- delivery latency (p50, p99, p99.9, p99.99, max);
- broker CPU and heap;
- queue depth;
- publish errors and redeliveries.

**The first 74 minutes of a 24-hour run** started on 2026-12-02 (release build, single
node). The run finished all 1,440 minutes. Its final result is in
[reliability.md](reliability.md#single-node-24-hours): 864M messages sent and every accepted
message delivered, with flat memory. The run counts as failed because 934,905 publishes in
5 minutes were refused by host-memory admission control, a rule changed in 0.7.0. It has
not been rerun since. The table below is the first 74 minutes.

| | Median of the minutes | Worst minute |
|---|---|---|
| Delivered | 10,000 jobs/s | 10,000 jobs/s |
| Delivery latency p50 | 0.07 ms | – |
| Delivery latency p99 | 0.45 ms | – |
| Delivery latency p99.9 | 5.4 ms | 450 ms |
| Maximum latency | – | 509 ms |
| Broker CPU | 97% of one core | – |
| Broker heap | 26–29 MiB after warm-up, no growth | 29 MiB |
| Queue depth | ≤ 6 | – |
| Totals | 44,400,204 sent, 44,400,204 delivered, 0 errors, 0 redeliveries | |

Heap memory stays flat and nothing is lost or redelivered. The tail is not representative
yet: the same machine was compiling, running the test suite and the 100M-job replication
test at the same time. The worst minutes line up with those jobs. A clean measurement
needs a quiet host.
