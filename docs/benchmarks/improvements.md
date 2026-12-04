# Throughput improvements

Audience: operators and engineers comparing RStratix versions.

## v0.12.0 compared with v0.11.0

0.12.0 changes the cache only. It was measured A/B against the 0.11.0 package on the same
host, 3 runs each ([cache.md](cache.md#0120-against-0110)):

| Cache workload, 400 clients | 0.11.0 | 0.12.0 |
|---|---|---|
| `GET` / `SET` 10:1, no pipelining | 514k ops/s | **990k** |
| `GET` / `SET` 10:1, pipeline 16 | 4.62M | **7.67M** |
| `LPUSH` / `RPOP` | 546k | **982k** |
| `ZADD` / `ZPOPMIN` | 485k | **843k** |
| 128 MiB limit, every write evicts | 524k | **959k** |

Broker throughput, alternating runs of the two builds, was unchanged: jobs 4 → 4 1.02M/s
against 1.03M/s, events 1 → 2 1.18M/s for both.

## v0.10.0 and v0.11.0

No throughput A/B was run for these releases. They add an in-memory cache with the Redis
protocol on the broker port (0.10.0), then cache transactions, blocking commands,
sorted-set algebra and bitmaps (0.11.0).

The message paths are unchanged since 0.9.0: the stream, queue, subject, storage and Raft
code. Two changes touch every node:

- **Each new connection's first bytes are checked once** to tell the RStratix protocol from
  the Redis protocol. There is no per-message cost.
- **The cache runs a background expiry task** (`cache_expiry_interval_ms`). It can be turned
  off with `cache_enabled = false`.

0.11.0 also makes a stopping node wait up to 60 s for work it has handed to background
pools. This affects shutdown only.

The broker numbers measured for 0.9.0 below therefore still describe 0.11.0. What 0.11.0
was measured on:

- an application benchmark against Kafka + NATS + Redis
  ([application.md](application.md));
- the cache against Redis ([CACHE.md](../CACHE.md#performance)).

## v0.9.0 compared with v0.8.0

Measured on the same machine as the [comparison](comparison.md) (i7-12700F, NVMe, ext4).
The broker ran with its defaults on 4 CPUs (0–3) and the clients on CPUs 8–15, with the
data on disk. Each row is the mean of 2 runs (small-message rows: median of 3), alternating
v0.8.0 and v0.9.0. Raw lines: [improvements/ab-0.9.txt](improvements/ab-0.9.txt).
Reproduce with
`bench/matrix/ab_versions.sh <old-rstratixd> <new-rstratixd> out.txt 2 bench/matrix/ab_0.9.txt`.

| Durability | Workload | Payload | v0.8.0 msg/s | v0.9.0 msg/s | Change |
|---|---|---|---|---|---|
| fsync ≤ 50 ms | events 4 → 4 | 1 KiB | 8.1k, **3.6M lost** (subscribers disconnected) | 168k, 0 lost | fixed |
| fsync ≤ 50 ms | events 1 → 2 | 4 KiB | 176k | 193k | +10 % |
| fsync ≤ 50 ms | events 1 → 2 | 1 KiB | 618k | 675k | +9 % |
| fsync ≤ 50 ms | events 1 → 2 | 256 B | 1.14M | 1.19M | +4 % |
| fsync ≤ 50 ms | events 1 → 8 | 256 B | 563k | 582k | +3 % |
| fsync ≤ 50 ms | events 1 → 2 | 1 MiB | 804 | 794 | −1 % (noise) |
| fsync ≤ 50 ms | jobs 1 → 1 | 1 KiB | 675k¹ | 682k | +1 % |
| fsync ≤ 50 ms | jobs 4 → 4 | 1 KiB | 673k² | 676k² | 0 % |
| fsync ≤ 50 ms | jobs 4 → 4 | 4 KiB | 226k | 228k | +1 % |
| fsync before ack | events 1 → 2 | 1 KiB | 107k | 106k | −1 % (noise) |
| fsync before ack | jobs 4 → 4 | 1 KiB | 204k | 204k | 0 % |

¹ The faster of two runs; the other measured 332k. ² Rerun on its own. In the full run it
came right after the v0.8.0 events 4 → 4 runs, whose disconnected subscribers left
gigabytes of disk writeback, and both versions measured about 160k.

Apart from the events 4 → 4 row, every run delivered every message: 0 lost, 0 duplicates.

### What changed, and the setting for each

| Change | Effect | Setting (default) |
|---|---|---|
| Subscriber backpressure: a subscriber more than half of `max_pending_bytes` behind makes the publishers that feed it wait until it has caught up to a quarter | bursts faster than a subscriber reads are delivered instead of the subscriber being disconnected as a slow consumer (the events 4 → 4 row). A subscriber that does not catch up within the wait is handled by `slow_consumer_policy` as before, and publishers no longer wait for it | `subscriber_backpressure_ms` (2000; 0 = publishers never wait) |
| Outbound buffers are reused while a connection is busy and released after one idle second (they were freed after every write) | no buffer regrowth per write on busy subscriber and reply connections: events 1 → 2 +9 to +10 % | — |

New metrics: `rstratix_publish_backpressure_waits_total` (publishes held back) and
`rstratix_publish_backpressure_timeouts_total` (subscribers not waited for any more).

## v0.7.0 compared with v0.6.0

Measured on the same machine as the [comparison](comparison.md) (i7-12700F, NVMe, ext4).
The broker ran with its defaults on 4 CPUs (0–3) and the clients on CPUs 8–15, with the
data on disk. Each row is the median of 3 runs, alternating v0.6.0 and v0.7.0.
Every run delivered every message: 0 lost, 0 duplicates. Raw lines:
[improvements/ab.txt](improvements/ab.txt). Reproduce with
`bench/matrix/ab_versions.sh <old-rstratixd> <new-rstratixd> out.txt`.

| Durability | Workload | Payload | v0.6.0 msg/s | v0.7.0 msg/s | Change |
|---|---|---|---|---|---|
| fsync ≤ 50 ms | jobs 4 → 4 | 64 KiB | 8.4k | 17.3k | +107 % |
| fsync ≤ 50 ms | jobs 4 → 4 | 1 MiB | 547 | 1,126 | +106 % |
| fsync ≤ 50 ms | events 1 → 2 | 1 MiB | 421 | 782 | +86 % |
| fsync ≤ 50 ms | events 4 → 4 | 256 B | 554k | 830k | +50 % |
| fsync ≤ 50 ms | jobs 4 → 4 | 256 B | 966k | 998k | +3 % |
| fsync ≤ 50 ms | events 1 → 2 | 256 B | 1.18M | 1.10M | −6 % |
| fsync ≤ 50 ms | events 1 → 8 | 256 B | 598k | 568k | −5 % |
| fsync ≤ 50 ms | jobs 1 → 1 | 256 B | 1.12M | 1.05M | −6 % |
| fsync before ack | events 1 → 2 | 256 B | 98k | 129k | +31 % |
| fsync before ack | events 1 → 8 | 256 B | 97k | 124k | +28 % |
| fsync before ack | events 4 → 4 | 256 B | 273k | 321k | +17 % |
| fsync before ack | jobs 1 → 1 | 256 B | 75k | 82k | +9 % |
| fsync before ack | jobs 4 → 4 | 256 B | 225k | 225k | 0 % |

The single-producer rows with small messages are 5–6 % lower. That is the cost of the new
I/O thread default (4 instead of 2 on 4 cores); `io_threads = 2` restores it.

### What changed, and the setting for each

| Change | Effect | Setting (default) |
|---|---|---|
| I/O threads: min(cores, 4), a quarter of the cores above 16 (was cores / 4, at least 2) | several producers and subscribers are served in parallel | `io_threads` (0 = automatic) |
| A queue's shard count and name are read without the queue lock (every publish and ack batch used to copy the whole queue configuration under it) | less lock contention on job queues | — |
| Large payloads written to the log from where they are (`pwritev`), not copied into a record buffer | shorter log-lock hold times | — |
| Large incoming frames read straight into their final buffer | one copy fewer, no buffer regrowth | `zero_copy_min_bytes` (65536) |
| Large payloads shared by every subscriber and worker and written with gathered writes, not copied per connection | one copy for all subscribers instead of one each | `zero_copy_min_bytes` (65536; 0 = always copy) |
| Stream partitions append under their own locks; only messages with ids share the deduplication lock | producers on different partitions no longer wait for each other | — |
| `fsync=always` logs keep zeros written ahead of the appends | each disk sync flushes data without a file-size journal commit: 4.5 ms instead of 7.3 ms per `fdatasync` here | `fsync_write_ahead_bytes` (4194304; 0 = off) |
| Host memory short because of other processes slows producers instead of refusing them | the cause of both soak failures in [reliability.md](reliability.md#soaks) | `host_memory_low_pct` (5), `host_memory_critical_own_pct` (40) |

All settings are in `/etc/rstratix/rstratix.conf` (installed packages) and
[config/rstratix.conf](../../config/rstratix.conf), with their defaults shown.

The matrix results in [comparison.md](comparison.md) and [scaling/](scaling/) were measured
with v0.6.0 and have not been re-measured with v0.7.0 or any later release.
