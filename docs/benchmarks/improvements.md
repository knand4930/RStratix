# Throughput improvements after v0.6.0

Audience: operators and engineers comparing the current build with the v0.6.0 release.

Measured on the same machine as the [comparison](comparison.md) (i7-12700F, NVMe, ext4).
The broker ran with its defaults on 4 CPUs (0–3) and the clients on CPUs 8–15, with the
data on disk. Each row is the median of 3 runs, alternating v0.6.0 and the current build.
Every run delivered every message: 0 lost, 0 duplicates. Raw lines:
[improvements/ab.txt](improvements/ab.txt). Reproduce with
`bench/matrix/ab_versions.sh <old-rstratixd> <new-rstratixd> out.txt`.

| Durability | Workload | Payload | v0.6.0 msg/s | Current msg/s | Change |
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

## What changed, and the setting for each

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
with v0.6.0 and have not been re-measured with this build.
