# Application benchmark: a web-crawling service on RStratix vs Kafka + NATS + Redis

Audience: engineers deciding whether to move an existing service from Kafka, NATS and Redis
to RStratix, and anyone checking what that move changes in practice.

The other pages in this directory measure brokers with a neutral C++ harness. This page
measures a real application instead: a web-crawling service (Rust, tokio) that moved from
Kafka + NATS JetStream + Redis to a single RStratix process. Both versions of the service
run the same workload through their own messaging and cache code. Only the stack under
them changes.

Measured 2026-12-04 with RStratix 0.11.0 (the release tarball, commit c097e71).

> **Version.** Not re-measured for 0.14.0. 0.12.0 made the cache 1.6–2.0× faster and 0.13.0
> added cache commands ([cache.md](cache.md)). 0.14.0 changes replication and the client's
> timeouts; this single-node service does not use either path.

**Summary**

- **Events and jobs.** RStratix delivered every message, as did the old stack. It sent
  crawl events 28× faster and enqueued jobs 7–19× faster. It used 2.4% of the old stack's
  broker CPU and 3% of its memory.
- **One result goes the other way.** When a burst of jobs is enqueued faster than the
  worker drains it, RStratix's job latency under load is higher (median 10.7 ms against
  1.6 ms). This is because RStratix accepts the burst about 19× faster, so the worker
  starts with a backlog. With one job at a time, RStratix is about 10× faster (0.05 ms
  against 0.50 ms).
- **Cache.** Through the service's own cache code, RStratix and Redis are at parity on
  throughput (within ±10%). Redis uses about half the CPU and about two-thirds of the
  memory.

## What the service does with each stack

| Path | Old stack | RStratix |
|---|---|---|
| Crawl progress events (`send_crawl_event`) | publish to NATS JetStream, then mirror to the Kafka topic `crawl_events` (`acks=all`, gzip). Both are awaited on every event. | one publish to a subject |
| Event fan-out | 2 API replicas each hold a plain NATS subscription on `crawl.events.>` | 2 API replicas each hold a plain subscription |
| Crawl jobs (`send_crawl_job`) | Kafka topic `crawl_jobs`, consumer group `crawler-workers`, offsets auto-committed (no per-job ack) | durable queue `crawl_jobs`. The worker acks each job, failed jobs are retried, and after 3 failures a job goes to `crawl_jobs.dead`. |
| Sitemap sessions (`SitemapSessionStore`) | Redis | RStratix cache (Redis protocol, same port as the broker) |
| Crawl control: the key a worker polls for a user's cancel or stop | Redis | RStratix cache |

The old code is the service at the commit before the migration. Its messaging code is
unchanged. The bench only adds a driver around `send_crawl_event`, `send_crawl_job` and the
consumer settings the service used in production.

## Setup

| | |
|---|---|
| Host | Intel i7-12700F (20 hardware threads), 30 GB RAM, NVMe, Ubuntu 26.04, Linux 7.0 |
| Servers | pinned to CPUs 0–3 with `taskset` |
| Benchmark clients | pinned to CPUs 4–11, started with a clean environment (`env -i`) |
| RStratix | 0.11.0 release tarball; the packaged `rstratix.conf` + `conf.d/50-dashboard.conf` (what a `.deb` install of the core package runs); ports and data directory changed only |
| Kafka | Apache Kafka 4.4.0, KRaft, single node, the shipped `server.properties` (ports and log dir changed only), OpenJDK 21 |
| NATS | nats-server 2.15.3, `-js` (JetStream file store), default settings |
| Redis | Redis 8.12.0, default settings |
| Clients | the service's own: RStratix wire client; rdkafka 0.39 (librdkafka 2.12.1); async-nats 0.49.1; redis-rs 0.32.7 |

**Method.**

- 5 runs.
- Every run starts fresh servers with empty data directories.
- The order alternates: RStratix goes first in odd runs, the old stack in even runs.
- Each cell is the **median of the 5 runs**, with the **[min–max]** range in brackets.
- **Server CPU** is user + system time from `/proc/<pid>/stat`, measured from the start of
  the benchmark to its end. For the old stack it is the sum of Kafka and NATS.
- **RSS idle** is measured 2 s after startup.
- **RSS peak** is the kernel's high-water mark (`VmHWM`).

The host carried unrelated background load (load average about 4–5). This affects both
stacks, and it is why the ranges are wide in places.

**Workload.**

- **Events:** 20,000 crawl events, sent one after another the way a crawl worker sends them.
  Each event is received by 2 replicas, 40,000 deliveries in all.
- **Jobs:**
  - 1 warm-up job. The worker is long-running in production, so the consumer group join
    is not timed.
  - 1,000 jobs enqueued one at a time. Each is drained before the next phase, which gives
    the "idle" latency.
  - 8,992 jobs from 16 concurrent producers.
  - Every job is consumed by one worker.
- **Cache:**
  - 800 sitemap sessions sequentially, then 800 from 16 tasks. Each session is 16 cache
    calls: create, 10 progress updates, read, set status, store result, read result, and
    a cancel check.
  - 20,000 crawl-control reads sequentially, then 20,000 operations from 16 tasks
    (10% writes).

## Results: events and jobs

| Measure | RStratix 0.11.0 | Kafka 4.4 + NATS 2.15 | |
|---|---|---|---|
| Events delivered to both replicas | 40,000 / 40,000 | 40,000 / 40,000 | same |
| Events end to end, events/s | **163,000** [156k–166k] | 5,881 [3,715–6,008] | 28× |
| `send_crawl_event` call, p50 / p99 | **0.005 / 0.026 ms** | 0.137 / 0.635 ms | 27× / 24× |
| Event delivery latency, p50 / p99 | **0.026** / 0.273 ms | 0.066 / **0.223** ms | see below |
| Jobs consumed | 9,992 / 9,992 | 9,992 / 9,992 | same |
| Jobs enqueued one at a time, jobs/s | **28,200** [20.3k–36.7k] | 3,921 [795–4,401] | 7.2× |
| `send_crawl_job` call, p50 / p99 | **0.030 / 0.090 ms** | 0.179 / 1.31 ms | 6× / 15× |
| Jobs from 16 producers, jobs/s | **186,600** [177k–190k] | 9,674 [6,718–10,430] | 19× |
| Enqueue → worker, all jobs, jobs/s | **92,600** [79.9k–97.4k] (until ack) | 8,370 [3,836–9,095] (until receive) | 11× |
| Enqueue → worker latency, idle (one at a time), p50 / p99 | **0.050 / 0.143 ms** | 0.502 / 3.14 ms | 10× / 22× |
| Enqueue → worker latency, under the 16-producer burst, p50 / p99 | 10.7 / 18.9 ms | **1.58 / 5.16 ms** | old stack lower; see below |
| Broker CPU during the benchmark | **0.37 s** [0.36–0.39] | 15.7 s [15.3–20.9] | 42× less |
| Broker RSS, idle | **18.9 MiB** | 417 MiB (Kafka + NATS) | 22× less |
| Broker RSS, peak | **22.2 MiB** | 771 MiB (Kafka 716, NATS 53) | 35× less |

The old event path costs two sends per event. For comparison, the NATS half on its own
(`publish_crawl_event`, without the Kafka mirror) gave:

| Measure | NATS JetStream publish only |
|---|---|
| Events end to end, events/s | 163,900 [106k–168k] |
| Publish call, p50 / p99 | 0.003 / 0.013 ms |
| Delivery latency, p50 / p99 | 24.1 / 32.9 ms |

## Results: cache

The same service binary, its `SitemapSessionStore` and `CacheManager`, pointed at each
server.

| Measure | RStratix 0.11.0 | Redis 8.12 |
|---|---|---|
| Sessions, sequential, calls/s | 14,780 [13.8k–15.2k] | **16,250** [13.9k–16.9k] |
| Sessions, sequential, call p50 / p99 | 0.059 / **0.157** ms | **0.048** / 0.177 ms |
| Sessions, 16 tasks, calls/s | 13,340 | 13,360 |
| Sessions, 16 tasks, call p50 / p99 | 0.974 / **9.54** ms | **0.805** / 10.4 ms |
| Crawl control, sequential, reads/s | 55,600 [51.6k–60.6k] | **58,800** [54.1k–61.4k] |
| Crawl control, sequential, p50 / p99 | 0.016 / 0.034 ms | **0.015 / 0.023** ms |
| Crawl control, 16 tasks, ops/s | **541,800** [427k–562k] | 509,500 [445k–562k] |
| Crawl control, 16 tasks, p50 / p99 | **0.028 / 0.043** ms | 0.029 / 0.056 ms |
| Server CPU during the benchmark | 1.64 s | **0.84 s** |
| Server RSS, idle / peak | 18.9 / 36.9 MiB | **13.7 / 25.0 MiB** |

The RStratix cache is the same process that serves the broker. Its RSS includes the broker,
and the queues and streams left over from the broker benchmark of the same run.

## How to read these numbers

**The events gap is mostly the Kafka mirror.**

- The old `send_crawl_event` awaits a NATS publish and then a Kafka produce with
  `acks=all`. The Kafka round trip sets the rate: 5,900 events/s.
- Without the mirror, NATS publishes as fast as RStratix (about 164k events/s). The large
  gap is therefore what the double write cost the service, not a broker-for-broker result.
- For broker-for-broker numbers, see [comparison.md](comparison.md).

**Delivery latency depends on whether the subscribers keep up.**

- In the full old path, sends are slowed by Kafka to about 5,900/s. NATS delivers each
  event in 0.07 ms (p50) because the subscribers are never behind.
- When NATS is publishing at full speed (164k/s), its two subscribers fall behind, and
  delivery p50 rises to 24 ms.
- RStratix publishes at the same rate and keeps p50 at 0.026 ms. Its p99 (0.27 ms) is close
  to the throttled NATS path's (0.22 ms). The two p99 values overlap across runs.

**Job latency under a burst is a queueing effect.**

- During the burst, RStratix accepts jobs at about 187k/s and the worker acks about 93k/s.
  The burst lasts about 50 ms, so the last jobs wait about 10–19 ms in the queue.
- Kafka accepts the same burst at about 9.7k/s, slower than its consumer can read. The
  consumer is never far behind, so each job waits 1.6 ms (p50).
- Neither number is the broker's delivery time. That is the idle row: 0.05 ms against
  0.50 ms.
- The two stacks also measure different end points:
  - RStratix: until the worker's **ack** is processed. The job is then removed from the
    queue for good.
  - Kafka: until the consumer **receives** the job, with no per-job commitment. Offsets are
    auto-committed every few seconds, so a crashed worker can lose jobs or receive them
    twice.
- If a service needs a lower worst case under bursts, add workers or shard the queue (see
  [SCALING.md](../SCALING.md)).

**Durability settings differ, and they are the shipped defaults.**

- RStratix writes data to disk at least every 50 ms.
- Kafka 4.4 leaves flushing to the operating system.
- NATS JetStream syncs every 2 minutes.

None of the three waits for a disk sync before it acknowledges. [comparison.md](comparison.md)
equalizes durability and is the page to use for broker-for-broker throughput.

**CPU and memory.**

- Most of the old stack's CPU is Kafka: 17.5 s over the process lifetime, including JVM
  start-up. It is 15.7 s for both servers inside the benchmark window.
- Kafka's peak RSS of 716 MiB is mostly the JVM heap that the default `kafka-server-start.sh`
  reserves (1 GB maximum).
- With smaller heaps, Kafka runs in less memory, but it was measured as shipped.

**Cache at parity.**

- Sequential session calls are 9% slower on RStratix. The session store opens a new
  connection for every call (a choice in the service, not in either server), and RStratix
  also checks a token (`AUTH`) on each new connection.
- With 16 tasks, both servers are limited by the same per-call connection cost, and the two
  are equal.
- On the pooled crawl-control path, RStratix is 5% slower sequentially and 6% faster with
  16 tasks. All of these differences are inside the run-to-run ranges.
- Redis uses about half the CPU. This matches [CACHE.md](../CACHE.md#performance): RStratix
  spends about twice the CPU per request in its shared network layer, and reducing that is
  on the [roadmap](../ROADMAP.md).

**Recommendations for the service, independent of the stack:**

- Pool the session store's connections, as `CacheManager` already does. That removes a TCP
  connect (and, on RStratix, an `AUTH`) from every one of the 16 calls per session.
- Run more than one worker if bursts of jobs need a tight p99.

## What changes operationally

| | Old stack | RStratix |
|---|---|---|
| Processes to run and monitor | 3 (Kafka with JVM, NATS, Redis) | 1 |
| Ports | 3+ (9092/9093, 4222, 6379) | 2 (binary protocol and Redis protocol share one; HTTP API) |
| Job acknowledgement, retries, dead letters | written in the service | built in |
| Credentials | separate per server | one token, with per-namespace permissions |
| Replication across machines | Kafka partitions, JetStream replicas, Redis replicas | queues (3 nodes, Raft, see [REPLICATION.md](../REPLICATION.md)); streams and cache keys are not replicated yet |
| Maturity and ecosystem | large, proven in production | new |

## Limits of this benchmark

- **One host, one node of each server.** Clients and servers share a machine, on separate
  CPUs, and there is no network between them. Over a real network, every call that waits
  for a reply gains a round trip on both stacks, which narrows the latency ratios.
- **One application.** These results describe this service's call pattern: sequential
  sends, one worker, and a connection per session call. A different application can see
  different ratios.
- **Shipped defaults.** No server was tuned. A Kafka consumer with a different
  `fetch.wait.max.ms`, or a producer with batching, changes the old stack's numbers. The
  service had neither.
- **Background load** on the host widened some ranges, for example old-stack sequential
  enqueue at 795–4,401 jobs/s and RStratix event p99 at 0.22–1.75 ms. An earlier 5-run
  pass reached the same conclusions; it lacked the worker warm-up, so its Kafka job
  latency included the consumer group join and is not used here.
- **The cache comparison includes the broker.** The RStratix process also held the broker
  benchmark's data, so its memory is not a cache-only figure. A Redis-to-RStratix cache
  benchmark across value sizes and client counts is planned (see [ROADMAP.md](../ROADMAP.md)).

## Reproducing

The harness lives in the service repository, not here:

- a driver per stack (`broker_bench` and `cache_bench` on the current code;
  `kafka_nats_bench` built from a snapshot of the code before the migration);
- a runner script that starts the servers, pins CPUs, alternates the order and appends one
  JSON line per stack and part to a `results.jsonl`.

It needs:

- the RStratix release tarball;
- an unpacked Kafka 4.4;
- the nats-server binary;
- `redis-server`, `cargo` and `taskset`.

To run it against another service, keep the same rules: fresh servers per run, alternate
the order, pin servers and clients to separate CPUs, use shipped defaults, and report
medians with ranges.
