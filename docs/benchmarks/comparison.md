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
| [cache.md](cache.md) | the cache: threading modes against Redis and Valkey (2026-12-28); 0.12.0 against 0.11.0: strings, collections, memory limit and eviction, authentication; Redis 8.12 as a one-time reference |

The newest measurements come first. The [older matrix](#results) (0.6.0, 2026-12-02/03)
covers more processor and memory limits and larger messages.

## Three copies on three machines, 2026-12-30

The first comparison with replication: every message is on three machines, and a majority must have it before the
producer gets its confirmation. RStratix is the code for 0.19.

**Result**

- **Flushed on a majority first** (the default of RStratix, Redpanda and RabbitMQ): **Redpanda is faster than RStratix in all four
  throughput tests**, by 19 % and 34 % for events and by 113 % and 40 % for jobs. RStratix is 2 to 6 times as fast as RabbitMQ.
- **In the memory of a majority, flushed later** (the default of Kafka and NATS): RStratix has 2.3 and 2.8 times Kafka's throughput for
  events. For small jobs Kafka is 35 % ahead, for 4 KiB jobs they are equal.
- **Delay at 10,000 messages/s:** with flushes RStratix has the lowest p50 and p99 for small events. For small jobs RabbitMQ's
  p99 is lower, for 4 KiB events Redpanda's p50 and p99, for 4 KiB jobs RabbitMQ's. Without flushes RStratix has the lowest p50 and p99 in all four.
- **Processor time at that rate:** with flushes RStratix needs a fifth of Redpanda's. Without, it needs 2 to 4.5 times Kafka's.
- **Nothing was lost, doubled or refused** by any broker, except that NATS with `sync_interval: always` did not finish (†).

### Throughput with three copies

Messages per second, median of 4 runs, lowest and highest in brackets.

| Broker | events, 256 B | events, 4 KiB | jobs, 256 B | jobs, 4 KiB |
|---|---|---|---|---|
| *Flushed on a majority before the confirmation* | | | | |
| RStratix | 137k [135k–140k] | 51k [50k–52k] | 216k [210k–218k] | 61k [59k–63k] |
| Redpanda | **163k [160k–166k]** | **68k [67k–70k]** | **460k [445k–478k]** | **85k [84k–87k]** |
| RabbitMQ | 24k [24k–24k] | 16k [16k–16k] | 46k [46k–47k] | 28k [27k–28k] |
| NATS JetStream, `sync_interval: always` | 59k [55k–64k] | 14k [3.1k–16k] † | 6.1k [6.1k–6.3k] † | 3.0k [3.0k–11k] † |
| Kafka, `log.flush.interval.messages=1` | 38k [37k–38k] | 6.8k [6.7k–6.9k] | 1.5k [1.0k–1.9k] | 16k [16k–17k] |
| *In the memory of a majority before the confirmation* | | | | |
| RStratix, `replication_fsync = false` | **495k [448k–536k]** | **98k [97k–103k]** | 488k [461k–502k] | 77k [76k–82k] |
| Kafka, its defaults | 215k [202k–224k] | 35k [34k–36k] | **658k [486k–707k]** | **78k [77k–81k]** |
| NATS JetStream, its defaults | 181k [161k–201k] | 58k [52k–61k] | 117k [107k–124k] | 52k [49k–57k] |

† In some or all runs a few of the messages (at most some hundred of a million) had not been delivered 120 s after the last one was sent. We stopped waiting; this
does not show that they were lost. The rate of such a run includes these 120 s, so without them it would be several times higher. Nobody runs Kafka with this setting for speed: Kafka relies on copies in memory.

### Delay at 10,000 messages/s with three copies

From sending to the consumer: p50 / p99 / p99.9 in ms.

| Broker | events, 256 B | events, 4 KiB | jobs, 256 B | jobs, 4 KiB |
|---|---|---|---|---|
| *Flushed on a majority before the confirmation* | | | | |
| RStratix | **2.3 / 4.6 / 6.1** | 5.1 / 13 / 28 | **3.0** / 6.6 / 14 | 6.3 / 37 / 63 |
| Redpanda | 3.6 / 6.2 / 17 | **4.4 / 7.2 / 17** | 4.1 / 84 / 152 | 6.6 / 85 / 155 |
| RabbitMQ | 4.6 / 8.5 / 24 | 6.7 / 54 / 66 | 4.0 / **5.6 / 7.1** | **4.8 / 14 / 40** |
| NATS JetStream, `sync_interval: always` ‡ | 52 / 110 / 199 | 104 / 249 / 279 | 143 / 267 / 301 | 159 / 299 / 331 |
| *In the memory of a majority before the confirmation* | | | | |
| RStratix, `replication_fsync = false` | **0.43 / 1.8 / 9.4** | **0.54 / 28 / 50** | **0.38 / 1.1 / 2.7** | **0.50 / 18 / 38** |
| Kafka, its defaults | 1.7 / 4.4 / 23 | 2.2 / 35 / 59 | 2.6 / 85 / 157 | 2.7 / 83 / 155 |
| NATS JetStream, its defaults | 25 / 50 / 50 | 26 / 50 / 51 | 96 / 189 / 191 ‡ | 97 / 190 / 193 ‡ |

‡ below 9,900 messages/s. Kafka with a flush per message did not reach the rate and is left out. The p99 of Kafka and Redpanda for jobs includes
the first moments after their consumers were given partitions.

Processor time of the three nodes together, in seconds, for these 80,000 messages (the whole machines, so the operating system is in it):

| Broker | events, 256 B | events, 4 KiB | jobs, 256 B | jobs, 4 KiB |
|---|---|---|---|---|
| RStratix | 5.4 | 6.9 | 6.2 | 8.2 |
| Redpanda (it polls instead of sleeping) | 27.9 | 29.3 | 44.9 | 45.0 |
| RabbitMQ | 19.1 | 24.9 | 15.7 | 20.0 |
| RStratix, `replication_fsync = false` | 20.1 | 22.6 | 25.4 | 24.4 |
| Kafka, its defaults | 5.8 | 5.1 | 9.5 | 11.1 |
| NATS JetStream, its defaults | 25.2 | 26.6 | 25.5 | 26.6 |

### Why RStratix is behind Redpanda here

Read from the code, not yet proven by a change:

- A replicated queue or partition waits for one flush at a time, and a confirmation that arrives meanwhile is only looked at afterwards.
- Payloads below 1 KiB are still written twice on each node ([ENGINEERING.md](../ENGINEERING.md#large-messages-are-written-once)).
- A worker gets new jobs only when its acknowledgements are stored on a majority.
- Redpanda had 8 partitions for jobs, with leaders on all three machines. The RStratix queue had one leader.

### Setup with three copies

- **Machines:** three nodes with 2 processors (AMD EPYC 9V45) and 8 GB, clients on a fourth with 4 processors and 16 GB. Azure, one zone, Ubuntu 24.04. TCP round trip 0.14 ms.
- **Disk of each node:** Premium SSD v2 with 8,000 operations/s and 234 MB/s. We measured 2.0 ms for a small flushed write and 339 MB/s for one direct writer.
- **Versions:** Kafka 4.4.0, Redpanda 26.3.1, RabbitMQ 4.4.2 (official container image), NATS 2.15.3. Pulsar was not measured.
- **Settings:** three copies, two must have a message. Kafka `acks=all`, `min.insync.replicas=2`; RabbitMQ quorum queues.
- **Workloads and clients** as [below](#setup). 1M messages of 256 B, 500,000 of 4 KiB; a tenth of it for Kafka with a flush per message. RStratix's events are a stream that is written and read at its leader.
- **Order:** all brokers one after the other, 2 runs each, then again in reverse. Every broker started on an empty disk.
- **Repeat it:** `bench/matrix/run_cluster.sh`.

## Comparison of 2026-12-28

RStratix (the code of 0.17.0) and five other brokers on one kind of AWS machine, NATS with and
without JetStream. RStratix, Kafka, Redpanda and Pulsar were measured on 2026-12-28, after RStratix's flushes and
network threads were reworked ([what changed](../ENGINEERING.md#flushes-that-share-the-threads)). The rows of
NATS and RabbitMQ are from 2026-12-24.
**No broker lost or doubled a message.**

**Where RStratix is ahead**

- **Every write flushed before the confirmation:** first in all four workloads: small events 217,000/s (Redpanda
  127,000), 4 KiB events 91,000 (Pulsar 76,000), small jobs 523,000 (Redpanda 405,000), 4 KiB jobs 172,000 (Redpanda 154,000).
- **Small messages:** events 1.13M/s, 3.3 times Kafka; jobs through one queue 1.65M/s, Kafka's topic with 8
  partitions 1.23M.
- **Delay at 20,000 messages/s:** the lowest p50 and p99 of its class in all four workloads.
- **Memory at that rate:** 8 to 43 MiB, against 0.6 to 1.0 GiB for Kafka and 0.9 to 3.0 GiB for Redpanda
  (given 6.4 GiB).

**Where it is behind**

- **4 KiB messages that are confirmed first:** Kafka is ahead by 31 % (events) and 9 % (jobs) over 1M messages. Over 5M
  messages, when neither can keep the data in memory, 7 % remain ([below](#a-longer-run)). Both flush every 50 ms, but RStratix makes
  producers wait once 256 MiB are not on disk, so that a power failure takes no more. We keep that limit. If neither
  flushes, Kafka leads by 9 % and 17 %.
- **Processor time at a moderate rate, messages sent at once:** for 4 KiB events twice Kafka's, for 4 KiB jobs
  1.8 times. Small jobs cost 7 % more. For small events it depends on Kafka's run: 15.7 s against 9 to 20. With messages that wait up to 0.5 ms
  RStratix needs the least in all four ([below](#letting-messages-wait)).
- **4 KiB jobs on 8 shards with `fsync=always`** are slower than on one ([below](#more-shards)).

### What changed since 2026-12-24

| | 24 December | 28 December | |
|---|---|---|---|
| jobs, 256 B, `fsync=always`, 8 shards | 169k/s | 793k/s | 4.7 times |
| jobs, 4 KiB, `fsync=always` | 123k/s | 172k/s | +40 % |
| events, 4 KiB, `fsync=always` | 70k/s | 91k/s | +30 % |
| jobs, 256 B, `fsync=always` | 426k/s | 523k/s | +23 % |
| processor time per million events at 20,000/s, 256 B | 37.2 s | 15.7 s | −58 % |
| processor time per million jobs at 20,000/s, 256 B | 50.6 s | 24.6 s | −51 % |
| jobs, 256 B | 1.72M/s | 1.65M/s | −4 %; side by side on one machine 2 to 3 % |

### Two corrections

- **Kafka did not flush in runs before 24 December in the evening.** They set only `log.flush.interval.ms=50`. Kafka checks that
  time only as often as `log.flush.scheduler.interval.ms` says, and its default is never. A trace of
  its flush calls showed none for the topic's files. The new runs set both, and start after the 30 s
  that Kafka waits before the first check. All older Kafka rows on this page and in
  [scaling/](scaling/) are therefore **not flushed** rows.
- **A full disk.** Some 4 KiB runs of 28 December (never flushed, 8 shards, Pulsar's jobs, the long run) began on a disk that earlier
  runs had almost filled. They were thrown away and repeated on an empty one.

### Setup

- **Machine:** 8 processors (AMD EPYC 9R14, one thread per core), 16 GB, one gp3 volume (set to
  600 MB/s and 8,000 operations/s; one direct writer gets 281 MB/s), Ubuntu 26.04. Broker on
  processors 0–3 with 8 GB, clients on 4–7, over loopback.
- **Versions:** Kafka 4.4.0, Redpanda 26.3.1, NATS 2.15.3, RabbitMQ 4.0.5, Pulsar 5.0.1.
- **Durability:** brokers are compared only within a class. The first confirms and flushes within
  50 ms (Kafka and NATS set to that). The second flushes before it confirms (RabbitMQ with
  quorum queues, Pulsar with `journalSyncData`). A third, measured for RStratix and Kafka only, never flushes by itself. One node each, no copies.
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
| RStratix | **1.13M [1.10M–1.14M]** | 181k [177k–183k] | **1.65M [1.58M–1.70M]** | 172k [165k–175k] |
| Kafka | 347k [337k–359k] | **237k [227k–277k]** | 1.23M [1.16M–1.36M] | **187k [178k–212k]** |
| NATS JetStream | 110k [110k–111k] | 58k [57k–59k] | 76k [75k–76k] | 46k [45k–46k] |
| *On disk before the confirmation* | | | | |
| RStratix `fsync=always` | **217k [212k–226k]** | **91k [90k–92k]** | **523k [515k–532k]** | **172k [172k–174k]** |
| Redpanda | 127k [126k–128k] | 51k [50k–52k] | 405k [400k–412k] | 154k [146k–156k] |
| RabbitMQ | 19k [19k–19k] | 13k [13k–14k] | 44k [44k–44k] | 32k [32k–32k] |
| Pulsar | 120k [119k–120k] | 76k [75k–76k] | 244k [241k–251k] | 82k [81k–83k] |
| *Confirmed first, never flushed by the broker* | | | | |
| RStratix `fsync=never` | **1.18M [1.13M–1.18M]** | 195k [194k–196k] | **1.74M [1.71M–1.80M]** | 194k [190k–195k] |
| Kafka, its defaults | 354k [352k–366k] | **213k [192k–214k]** | 1.69M [1.69M–1.79M] | **227k [213k–244k]** |
| *Memory only* | | | | |
| NATS core | 1.67M [1.55M–1.73M] | 409k [403k–413k] | – | – |

### A longer run

1M messages of 4 KiB are 4 GB, which partly fit in memory. With more data the disk decides:

| 4 KiB | RStratix | Other | |
|---|---|---|---|
| events, on disk within 50 ms, 5M messages, 3 runs in turns | 157k [157k–158k] | **Kafka 168k [168k–170k]** | Kafka +7 % |
| jobs, flushed before the confirmation, 4M messages, 2 runs | **154k [153k–154k]** | Redpanda 149k [149k–150k] | RStratix +3 % |

### Delay at 20,000 messages/s

From sending to the consumer: p50 / p99 / p99.9 in ms.

| Broker | events, 256 B | events, 4 KiB | jobs, 256 B | jobs, 4 KiB |
|---|---|---|---|---|
| *Confirmed first, on disk within 50 ms* | | | | |
| RStratix | **0.06 / 0.14 / 0.66** | **0.08 / 0.59 / 1.31** | **0.05 / 0.72 / 1.29** | **0.07 / 1.15 / 1.65** |
| Kafka | 1.28 / 3.32 / 6.39 | 1.36 / 4.07 / 7.50 | 1.94 / 80 / 152 | 2.10 / 79 / 152 |
| NATS JetStream | 13 / 25 / 29 | 14 / 29 / 32 | 50 / 99 / 183 | 50 / 103 / 183 |
| *On disk before the confirmation* | | | | |
| RStratix `fsync=always` | **0.50 / 1.54 / 5.38** | **1.03 / 5.96 / 7.57** | **0.37 / 1.80 / 5.85** | **0.90 / 7.33 / 9.18** |
| Redpanda | 4.54 / 6.83 / 8.58 | 7.93 / 14 / 22 | 7.01 / 74 / 145 | 7.55 / 76 / 148 |
| RabbitMQ | 50 / 64 / 81 † | 75 / 98 / 110 † | 6.83 / 10 / 12 | 15 / 38 / 72 |
| Pulsar | 12 / 19 / 22 | 15 / 23 / 29 | 12 / 18 / 21 | 15 / 23 / 26 |
| *Memory only* | | | | |
| NATS core | 0.05 / 0.07 / 0.34 | 0.06 / 0.09 / 0.33 | – | – |

† did not reach 20,000/s. Kafka's and Redpanda's p99 for jobs includes the first moments after their
consumers were given partitions.

### Processor time and memory

Processor seconds of the broker per million messages, at 20,000 messages/s:

| Broker | events, 256 B | events, 4 KiB | jobs, 256 B | jobs, 4 KiB |
|---|---|---|---|---|
| *Confirmed first, on disk within 50 ms* | | | | |
| RStratix | **15.7** | 21.9 | 24.6 | 42.8 |
| Kafka | 20.0 | **10.5** | **23.0** | **23.8** |
| NATS JetStream | 30.2 | 38.6 | 53.9 | 64.6 |
| *On disk before the confirmation* | | | | |
| RStratix `fsync=always` | **5.9** | **9.6** | 16.3 | **14.3** |
| Redpanda | 13.8 | 15.9 | 33.4 | 39.1 |
| RabbitMQ | 72.6 | 114.8 | 67.1 | 75.9 |
| Pulsar | 16.9 | 16.1 | **15.0** | 18.3 |
| *Memory only* | | | | |
| NATS core | 11.7 | 13.4 | – | – |

Kafka's value for small events varies: a warm server needed 9 to 10 s in a separate run on the same machine type.

The same at full speed:

| Broker | events, 256 B | events, 4 KiB | jobs, 256 B | jobs, 4 KiB |
|---|---|---|---|---|
| *Confirmed first, on disk within 50 ms* | | | | |
| RStratix | **0.9** | **6.2** | **1.4** | 7.7 |
| Kafka | 2.3 | 6.7 | 1.5 | **6.2** |
| NATS JetStream | 13.5 | 29.1 | 22.1 | 37.7 |
| *On disk before the confirmation* | | | | |
| RStratix `fsync=always` | **1.1** | **6.9** | **1.4** | **7.0** |
| Redpanda | 1.7 | 8.9 | 1.9 | 9.2 |
| RabbitMQ | 73.0 | 115.0 | 39.3 | 60.0 |
| Pulsar | 2.6 | 13.5 | 2.0 | 12.4 |
| *Memory only* | | | | |
| NATS core | 1.1 | 4.1 | – | – |

Peak memory at 20,000 messages/s in MiB, without the page cache. Kafka's heap was set to
1 GiB:

| Broker | events, 256 B | events, 4 KiB | jobs, 256 B | jobs, 4 KiB |
|---|---|---|---|---|
| *Confirmed first, on disk within 50 ms* | | | | |
| RStratix | **11** | **21** | **10** | **29** |
| Kafka | 585 | 998 | 993 | 1,002 |
| NATS JetStream | 111 | 1,315 | 34 | 94 |
| *On disk before the confirmation* | | | | |
| RStratix `fsync=always` | **8** | **30** | **9** | **43** |
| Redpanda | 903 | 2,263 | 1,044 | 3,030 |
| RabbitMQ | 309 | 429 | 342 | 644 |
| Pulsar | 408 | 850 | 564 | 1,000 |
| *Memory only* | | | | |
| NATS core | 8 | 192 | – | – |

### More shards

A queue with 8 shards, like Kafka's 8 partitions (messages per second):

| | 1 shard | 8 shards | Kafka, 8 partitions | Redpanda, 8 partitions |
|---|---|---|---|---|
| 256 B | 1.65M | **2.36M** [2.30M–2.36M] | 1.23M | |
| 4 KiB | 172k | **211k** [177k–233k] | 187k | |
| 256 B, `fsync=always` | 523k | **793k** [790k–816k] | | 405k |
| 4 KiB, `fsync=always` | **172k** | 96k [95k–96k] | | 154k |

- Shards let more processors work on one queue. Order then holds per key, not for the whole queue.
- With `fsync=always` and large messages use one shard: each shard flushes a file of its own, and eight smaller
  flushes use the volume worse than one large one.

### Letting messages wait

`linger` lets a message, or an acknowledgement, wait for others, as Kafka's client
does for up to 2 ms ([how](../SCALING.md#letting-messages-wait-for-others)). At 20,000 messages/s, processor seconds per
million messages, then p50 / p99 in ms:

| | events, 256 B | events, 4 KiB | jobs, 256 B | jobs, 4 KiB |
|---|---|---|---|---|
| RStratix, at once (default) | 15.7<br>**0.06 / 0.14** | 21.9<br>**0.08 / 0.59** | 24.6<br>**0.05 / 0.72** | 42.8<br>**0.07 / 1.15** |
| RStratix, `linger` 0.5 ms | 4.5<br>0.35 / 0.61 | 9.2<br>0.41 / 0.97 | 14.2<br>0.34 / 0.98 | 19.4<br>0.37 / 1.58 |
| RStratix, `linger` 2 ms | **2.5**<br>1.14 / 2.15 | **7.4**<br>1.32 / 2.34 | **6.4**<br>1.09 / 2.15 | **10.3**<br>1.15 / 2.56 |
| Kafka, `linger.ms` 2 | 20.0<br>1.28 / 3.32 | 10.5<br>1.36 / 4.07 | 23.0<br>1.94 / 80 | 23.8<br>2.10 / 79 |

### Limits

- One machine and loopback: no network delay and no replication. Replicated writes of RStratix are in
  [multi-node-aws.md](multi-node-aws.md); the other brokers were measured with copies on 2026-12-30 ([above](#three-copies-on-three-machines-2026-12-30)).
- A network volume. Local disks flush faster, which helps the second class most.
- Four broker processors. Brokers that spread work over many cores gain more on larger machines.
- Raw data is not kept in the repository. Reproduce with
  [bench/matrix/run_matrix.sh](../../bench/matrix/run_matrix.sh).

> **Older pages.** The rows below against Kafka, NATS and the other brokers were measured with
> RStratix 0.5.0 and 0.6.0 (2026-12-02/03). They are not a statement about the current
> release. The table says what each page still describes.

## Which RStratix version each page measured

The table compares with **0.14.0**. 0.15.0 has not been benchmarked and 0.16 was not released; 0.17.0 is measured [above](#comparison-of-2026-12-28). Benchmarks are not rerun for every release. Each page
gives the version it measured; this table collects them.

| Page | RStratix measured | Date | Still describes 0.14.0? |
|---|---|---|---|
| [multi-node-aws.md](multi-node-aws.md) | **0.14.0**, against 0.13.0 | 2026-12-22 | yes |
| [application.md](application.md) | **0.11.0** (c097e71) | 2026-12-04 | yes; 0.12.0 and 0.13.0 change only the cache, which is faster ([cache.md](cache.md)); 0.14.0 changes replication and the client's timeouts |
| [cache.md](cache.md) | **0.12.0**, against 0.11.0 | 2026-12-04 | for the commands it measured; 0.13.0 moved entries up to 224 bytes to 4 KiB shard pages, not re-measured |
| [improvements.md](improvements.md) | 0.6.0 → 0.7.0 and 0.8.0 → 0.9.0 A/B | 2026-12-03 | yes, as release-to-release changes |
| This page and [scaling/](scaling/) | 0.6.0 (fca4c2c or later) | 2026-12-02/03 | broker rows are lower bounds; see below |
| [reliability.md](reliability.md) | 0.6.0 (c036c8d or later) | 2026-12-02/03 | yes; the soaks failed on a rule changed in 0.7.0 and passed on 0.17.0 |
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
