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
| [cache.md](cache.md) | the cache: threading modes against Redis and Valkey (2026-12-24); 0.12.0 against 0.11.0: strings, collections, memory limit and eviction, authentication; Redis 8.12 as a one-time reference |

The newest measurements come first. The [older matrix](#results) (0.6.0, 2026-12-02/03)
covers more processor and memory limits and larger messages.

## Comparison of 2026-12-24

RStratix (development version 0.17) and five other brokers on one kind of AWS machine, NATS with and
without JetStream. RStratix, Kafka and Redpanda were measured again in the evening (120 runs), after
RStratix's storage was made faster and **a mistake in Kafka's setup was corrected** ([below](#two-corrections)).
The other rows are from the morning (180 runs in all).
**No broker lost or doubled a message.**

**Where RStratix is ahead**

- Small events: 1.13M/s, 3.3 times Kafka. With every write flushed before the confirmation,
  211,000/s, 65 % more than Redpanda.
- Small jobs through one queue: 1.72M/s, Kafka's topic with 8 partitions 1.27M. Flushed before the
  confirmation 426,000/s, Redpanda with 8 partitions 402,000.
- Delay at 20,000 messages/s: the lowest p50 and p99 of its class in all four workloads.
- Memory at that rate: 6 to 23 MiB, against 0.7 to 1.1 GiB for Kafka and 1.5 to 5.4 GiB for Redpanda
  (given 6.4 GiB).

**Where it is behind**

- **4 KiB events:** Kafka is 37 % faster. Both were set to flush every 50 ms, but RStratix makes
  producers wait once 256 MiB are not on disk, and this disk takes about 150,000 such messages per
  second. If neither flushes, the gap is 3 % (events) and 12 % (jobs).
- **4 KiB jobs that are flushed before the confirmation:** Redpanda is 25 % faster.
- **4 KiB events that are flushed first:** Pulsar is 8 % faster.
- **Several shards with `fsync=always`** are slower than one ([below](#more-shards)).
- **Processor time at a steady, moderate rate:** about 2 to 5 times Kafka's, because messages leave one
  by one. The `linger` option trades this for delay ([below](#letting-messages-wait)).

### Two corrections

- **Kafka did not flush.** The earlier runs set only `log.flush.interval.ms=50`. Kafka checks that
  time only as often as `log.flush.scheduler.interval.ms` says, and its default is never. A trace of
  its flush calls showed none for the topic's files. The new runs set both, and start after the 30 s
  that Kafka waits before the first check. All older Kafka rows on this page and in
  [scaling/](scaling/) are therefore **not flushed** rows.
- **RStratix changed** between the two runs. Full segments are flushed in the background, a batch of
  acknowledgements is one write, and locks are held for less time. A flush that takes long
  because it is large no longer counts as a slow disk. What a power failure can take did not
  grow ([tests](../ENGINEERING.md#power-cuts)).

| Messages per second | Morning | Evening | |
|---|---|---|---|
| jobs, 256 B | 1.17M | 1.72M | +47 % |
| jobs, 256 B, `fsync=always` | 253k | 426k | +68 % |
| events, 256 B, `fsync=always` | 171k | 211k | +24 % |
| jobs, 4 KiB | 168k | 179k | +7 % |
| jobs, 4 KiB, `fsync=always` | 119k | 123k | +3 % |
| events, 4 KiB | 178k | 181k | +2 % |
| events, 4 KiB, `fsync=always` | 71k | 70k | −1 % |

### Setup

- **Machine:** 8 processors (AMD EPYC 9R14, one thread per core), 16 GB, one gp3 volume (set to
  600 MB/s and 8,000 operations/s; one direct writer gets 281 MB/s), Ubuntu 26.04. Broker on
  processors 0–3 with 8 GB, clients on 4–7, over loopback.
- **Versions:** Kafka 4.4.0, Redpanda 26.3.1, NATS 2.15.3, RabbitMQ 4.0.5, Pulsar 5.0.1.
- **Durability:** brokers are compared only within a class. The first confirms and flushes within
  50 ms (Kafka and NATS set to that). A third, measured for RStratix and Kafka only, never flushes by itself. The second flushes before it confirms (RabbitMQ with
  quorum queues, Pulsar with `journalSyncData`). One node each, no copies.
- **Workloads:** *events* are 1 producer and 2 subscribers that each get everything; *jobs* 4 producers
  and 4 workers that share. Up to 1,000 unconfirmed messages per producer.
- **Clients:** each broker's own. Kafka's and Pulsar's wait up to 2 ms to fill a batch; RStratix's
  does not unless told to. Kafka and Redpanda have 8 partitions for jobs, RStratix one shard.
- Median of 3 runs of 1M messages (throughput) or 8 s (delay). Best of a class in bold.

### Throughput

Messages per second, lowest and highest run in brackets.

| Broker | events, 256 B | events, 4 KiB | jobs, 256 B | jobs, 4 KiB |
|---|---|---|---|---|
| *Confirmed first, on disk within 50 ms* | | | | |
| RStratix | **1.13M [1.13M–1.14M]** | 181k [176k–183k] | **1.72M [1.66M–1.77M]** | 179k [178k–181k] |
| Kafka | 344k [341k–351k] | **248k [233k–248k]** | 1.27M [1.17M–1.31M] | 177k [175k–215k] |
| NATS JetStream | 110k [110k–111k] | 58k [57k–59k] | 76k [75k–76k] | 46k [45k–46k] |
| *On disk before the confirmation* | | | | |
| RStratix `fsync=always` | **211k [208k–214k]** | 70k [69k–70k] | **426k [422k–427k]** | 123k [119k–126k] |
| Redpanda | 128k [125k–129k] | 50k [50k–51k] | 402k [401k–406k] | **153k [144k–154k]** |
| RabbitMQ | 19k [19k–19k] | 13k [13k–14k] | 44k [44k–44k] | 32k [32k–32k] |
| Pulsar | 119k [117k–119k] | **75k [75k–75k]** | 242k [241k–249k] | 81k [81k–83k] |
| *Confirmed first, never flushed by the broker* | | | | |
| RStratix `fsync=never` | **1.14M [1.14M–1.15M]** | 202k [202k–204k] | **1.78M [1.77M–1.84M]** | 202k [202k–204k] |
| Kafka, its defaults | 366k [344k–366k] | **209k [206k–220k]** | 1.60M [1.58M–1.66M] | **226k [213k–238k]** |
| *Memory only* | | | | |
| NATS core | 1.67M [1.55M–1.73M] | 409k [403k–413k] | – | – |

### Delay at 20,000 messages/s

From sending to the consumer: p50 / p99 / p99.9 in ms.

| Broker | events, 256 B | events, 4 KiB | jobs, 256 B | jobs, 4 KiB |
|---|---|---|---|---|
| *Confirmed first, on disk within 50 ms* | | | | |
| RStratix | **0.06 / 0.24 / 1.27** | **0.07 / 0.67 / 1.59** | **0.05 / 0.88 / 1.60** | **0.06 / 1.32 / 1.87** |
| Kafka | 1.29 / 3.50 / 6.61 | 1.36 / 4.21 / 7.88 | 1.97 / 78 / 150 | 2.09 / 77 / 150 |
| NATS JetStream | 13 / 25 / 29 | 14 / 29 / 32 | 50 / 99 / 183 | 50 / 103 / 183 |
| *On disk before the confirmation* | | | | |
| RStratix `fsync=always` | **0.49 / 1.51 / 5.47** | **0.97 / 5.92 / 12** | **0.58 / 3.35 / 9.08** | **1.07 / 9.72 / 13** |
| Redpanda | 4.43 / 6.60 / 7.88 | 7.80 / 13 / 21 | 7.12 / 75 / 146 | 7.59 / 75 / 147 |
| RabbitMQ | 50 / 64 / 81 † | 75 / 98 / 110 † | 6.83 / 10 / 12 | 15 / 38 / 72 |
| Pulsar | 12 / 18 / 22 | 15 / 24 / 31 | 12 / 18 / 21 | 15 / 23 / 29 |
| *Memory only* | | | | |
| NATS core | 0.05 / 0.07 / 0.34 | 0.06 / 0.09 / 0.33 | – | – |

† did not reach 20,000/s. Kafka's and Redpanda's p99 for jobs includes the first moments after their
consumers were given partitions.

### Processor time and memory

Processor seconds of the broker per million messages, at 20,000 messages/s:

| Broker | events, 256 B | events, 4 KiB | jobs, 256 B | jobs, 4 KiB |
|---|---|---|---|---|
| *Confirmed first, on disk within 50 ms* | | | | |
| RStratix | 37.2 | 49.9 | 50.6 | 57.7 |
| Kafka | **22.1** | **10.5** | **22.1** | **24.2** |
| NATS JetStream | 30.2 | 38.6 | 53.9 | 64.6 |
| *On disk before the confirmation* | | | | |
| RStratix `fsync=always` | 9.4 | **12.1** | 21.6 | 19.8 |
| Redpanda | 10.9 | 14.5 | 33.9 | 37.0 |
| RabbitMQ | 72.6 | 114.8 | 67.1 | 75.9 |
| Pulsar | **8.9** | 15.1 | **11.7** | **17.9** |
| *Memory only* | | | | |
| NATS core | 11.7 | 13.4 | – | – |

The same at full speed:

| Broker | events, 256 B | events, 4 KiB | jobs, 256 B | jobs, 4 KiB |
|---|---|---|---|---|
| *Confirmed first, on disk within 50 ms* | | | | |
| RStratix | **1.1** | **6.3** | 1.3 | 7.3 |
| Kafka | 2.3 | 6.7 | 1.3 | **5.9** |
| NATS JetStream | 13.5 | 29.1 | 22.1 | 37.7 |
| *On disk before the confirmation* | | | | |
| RStratix `fsync=always` | **1.3** | **7.4** | 1.7 | **7.2** |
| Redpanda | 1.7 | 8.8 | 1.8 | 9.4 |
| RabbitMQ | 73.0 | 115.0 | 39.3 | 60.0 |
| Pulsar | 2.6 | 12.6 | **1.6** | 11.5 |
| *Memory only* | | | | |
| NATS core | 1.1 | 4.1 | – | – |

Peak memory at 20,000 messages/s in MiB, without the page cache. Kafka's heap was set to
1 GiB:

| Broker | events, 256 B | events, 4 KiB | jobs, 256 B | jobs, 4 KiB |
|---|---|---|---|---|
| *Confirmed first, on disk within 50 ms* | | | | |
| RStratix | **8** | **15** | **6** | **14** |
| Kafka | 714 | 1,121 | 1,117 | 1,125 |
| NATS JetStream | 111 | 1,315 | 34 | 94 |
| *On disk before the confirmation* | | | | |
| RStratix `fsync=always` | **7** | **23** | **7** | **19** |
| Redpanda | 1,500 | 4,589 | 1,600 | 5,536 |
| RabbitMQ | 309 | 429 | 342 | 644 |
| Pulsar | 539 | 1,763 | 813 | 1,877 |
| *Memory only* | | | | |
| NATS core | 8 | 192 | – | – |

### More shards

A queue with 8 shards, like Kafka's 8 partitions (messages per second):

| | 1 shard | 8 shards | 8 shards, `linger` 2 ms | Kafka, 8 partitions | Redpanda, 8 partitions |
|---|---|---|---|---|---|
| 256 B | 1.72M | **2.40M** [2.39M–2.42M] | 2.42M [2.36M–2.42M], morning | 1.27M | |
| 4 KiB | 179k | **227k** [224k–229k] | not measured | 177k | |
| 256 B, `fsync=always` | **426k** | 169k | not measured | | 402k |
| 4 KiB, `fsync=always` | 123k | 71k | not measured | | **153k** |

- Shards let more processors work on one queue. Order then holds per key, not for the whole queue.
- **With `fsync=always` use one shard.** Each shard flushes a file of its own, and the volume can only
  do so many flushes.
  One flush for all shards of a node would remove that limit; it is planned, not built.

### Letting messages wait

These rows are all from the morning, so Kafka was not flushing. `linger` lets a message, or an acknowledgement, wait up to 2 ms for others, as Kafka's client
does ([how](../SCALING.md#letting-messages-wait-for-others)). 256 B at 20,000 messages/s:

| | Events: processor s per million | p50 / p99 / p99.9, ms | Jobs: processor s per million | p50 / p99 / p99.9, ms |
|---|---|---|---|---|
| RStratix, at once (default) | 37.6 | **0.06 / 0.34 / 1.32** | 51.2 | **0.05 / 0.88 / 1.55** |
| RStratix, `linger` 2 ms | **3.9** | 1.12 / 2.12 / 2.39 | **11.9** | 1.09 / 2.21 / 2.91 |
| Kafka, `linger.ms` 2 | 10.0 | 1.22 / 2.27 / 3.39 | 17.9 | 1.87 / 76 / 148 |

### Limits

- One machine and loopback: no network delay and no replication. Replicated writes of RStratix are in
  [multi-node-aws.md](multi-node-aws.md); the other brokers were not measured with copies.
- A network volume. Local disks flush faster, which helps the second class most.
- Four broker processors. Brokers that spread work over many cores gain more on larger machines.
- Raw data is not kept in the repository. Reproduce with
  [bench/matrix/run_matrix.sh](../../bench/matrix/run_matrix.sh).

> **Older pages.** The rows below against Kafka, NATS and the other brokers were measured with
> RStratix 0.5.0 and 0.6.0 (2026-12-02/03). They are not a statement about the current
> release. The table says what each page still describes.

## Which RStratix version each page measured

The table compares with **0.14.0**. 0.15.0 and 0.16.0 have not been benchmarked; the development version 0.17 is measured [above](#comparison-of-2026-12-24). Benchmarks are not rerun for every release. Each page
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
| Apache Kafka | 4.4.0 (KRaft, single node) | librdkafka 2.16.0 | meant as ack-then-fsync≤50ms, in fact never flushed ([why](#two-corrections)) | `log.flush.interval.ms=50`; producer `acks=all`, `linger.ms=2`; heap min(1 GB, RAM/2) |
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
