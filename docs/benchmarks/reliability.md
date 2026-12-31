# Reliability and scalability validation

Audience: engineers deciding whether RStratix is reliable enough to run, and anyone
reproducing the tests.

> **Version.** Measured with RStratix **0.6.0** (commit `c036c8d` or later) on
> 2026-12-02/03. Of these tests, only the soaks were rerun for later releases: **both passed on
> 0.17.0 and on 0.18.0** ([below](#passed-0180)). The two bugs found here were fixed in 0.6.0. The
> admission rule both soaks failed on was changed in 0.7.0. Later releases changed
> large-payload handling (0.7.0), subscriber backpressure (0.9.0) and added the cache
> (0.10.0, 0.11.0). 0.14.0 to 0.17.0 changed Raft
> link handling, stream appends, transactions and replication (streams), which these runs do
> not cover.

Every test ran against the **release build** of `rstratixd` (0.6.0 code, commit `c036c8d`
or later), as **real processes over real TCP**. Nothing is mocked. "Pass" means the test's
own checks held: no acknowledged message lost, no job whose ack was confirmed delivered
again, exactly-once delivery where the test counts it, and equal replica copies.
Numbers are medians with the min–max range in brackets. Only measured values are shown;
nothing is extrapolated.

| Item | Location |
|---|---|
| Raw output of every run | [reliability/raw/](reliability/raw/), one log per run |
| Output of the runs | [reliability/raw/](reliability/raw/) |
| Soak data, one JSON line per minute | [reliability/soak/](reliability/soak/) |
| Reproduce everything | `bench/reliability/run_reliability.sh <out-dir> [test ...]`; test names are in its header |

## Environment

| Item | Value |
|---|---|
| CPU | Intel i7-12700F: 8 performance cores with hyper-threading, plus 4 efficiency cores (20 logical CPUs) |
| RAM | 30 GiB; about 8–11 GiB was free during the runs |
| Disk | Crucial P2 NVMe (CT1000P2SSD8), ext4 |
| OS | Ubuntu 26.04.1, kernel 7.0.0-44 |
| Build | Release, `-O2`, static libstdc++, jemalloc |
| Network | loopback only; there is no second machine |
| Broker settings | `--profile=standard`; fsync every 50 ms by default (`fsync=interval`); authentication off |
| Pinning | tests on CPUs 0–15; the two soaks on CPUs 16–17 and 18–19 |

The soaks ran during all the other tests. They shared the disk and the memory with them,
but not the CPUs.

## Summary

All 51 runs of 23 tests passed. The campaign also found and fixed two bugs before these
runs:

- **Large jobs stalled workers.** Fixed in commit 6aeac43 by a per-consumer byte budget
  (`prefetch_bytes`).
- **Disk space was never reclaimed after the disk filled.** A fully settled log kept its
  active segment. Fixed in commit f44b121.

| Area | Test | Runs | Result | Verdict |
|---|---|---|---|---|
| Backlog | 1M, 10M and 100M jobs: lazy queue, restart, drain | 3 / 3 / 1 | every job delivered exactly once; restart 0.10 / 0.32 / 0.75 s | pass |
| Backlog | 10M-job resync onto a wiped replica | 1 | 17.9 s; copies equal; 0 acked jobs returned | pass |
| Connections | 1k / 10k / 100k established and held, active probe | 1 each | 100,000 established in 1.46 s, 0 failed; 5.2 KB broker memory per connection | pass |
| Concurrency | 1,000 producers + 1,000 consumers | 3 | 45.8k jobs/s; exactly once; even spread across consumers | pass |
| Queues | 1,000 / 10,000 queues | 3 / 1 | exactly once; 4 file descriptors per queue | pass, with a limit (see below) |
| Workload mix | priorities, TTLs, nack-retry, dead-lettering, large unacked backlog | 3 | every job acked, expired or dead-lettered; 0 acked twice | pass |
| Connection churn | 50 clients, 60 s; half of the disconnects abrupt | 3 | 813 connections/s; 0 jobs lost; 0 leaked file descriptors | pass |
| Worker crashes | a worker SIGKILLed every 300 ms | 3 | every job delivered; only in-flight jobs reprocessed | pass |
| Broker crash | 20 SIGKILLs per scenario (stream, queue) | 1 | 0 lost, 0 acked jobs returned | pass |
| Disk full | real ENOSPC on a 256 MiB tmpfs | 3 | broker up; every acknowledged job readable; publishing resumes 34 s after space is freed | pass |
| I/O faults | EIO and ENOSPC injected, then slow storage (200 ms per write and fsync) | 3 | refused cleanly; broker up; recovers; 0 acknowledged jobs lost after restart | pass |
| Cold restart | 5M jobs, page cache dropped, 256 MiB memory limit | 1 | 0.32 s restart; 481k/s drain; exactly once | pass |
| Cluster, 3 nodes | leader SIGKILL; follower rejoin; loss of the majority | 3 | failover 573 ms [559–799]; 0 lost, 0 acks returned | pass |
| Cluster, 3 / 5 nodes | network partitions (isolated leader, minority split, full cut) | 3 / 3 | isolated node and minority refuse writes; majority resumes in 911 / 840 ms | pass |
| Cluster, 3 / 5 nodes | leader SIGKILL while acks are being confirmed | 3 / 3 | new leader in 778 / 680 ms; 0 lost, 0 acks returned | pass |
| Soak | 24 h, single node, 10,000 msg/s | 1 | 864M sent, every accepted message delivered, memory flat; 934,905 publishes refused in 5 minutes by host-memory admission | **fail** (fixed since: [Soaks](#soaks)) |
| Soak | 24 h, three nodes, mixed workload with SIGKILLs | 1 | 13.4 h with 160 SIGKILLs: 4.89M published, 4.89M acked, memory flat; then every node refused new connections under host-memory pressure and the run stopped | **fail** after 804 min (fixed since: [Soaks](#soaks)) |

## Backlog and recovery

Tool: `rstratix-scaletest --scenario depth`. One lazy durable queue, 256-byte jobs. The
test publishes N jobs, SIGTERMs the broker, restarts it and drains everything,
checking every job id. Logs: `raw/backlog-*.log`.

| Jobs | Publish rate | Broker memory (anonymous), loaded | Disk | Restart | Drain rate | Delivered exactly once |
|---|---|---|---|---|---|---|
| 1M | 2.46M/s [2.30–2.50M] | 33 MiB | 0.26 GiB | 0.10 s | 666k/s [666–714k] | 1,000,000 |
| 10M | 2.64M/s [2.47–2.67M] | 47 MiB | 2.6 GiB | 0.32 s [0.32–0.34] | 934k/s [909–943k] | 10,000,000 |
| 100M | 1.26M/s | 140 MiB | 26.5 GiB | 0.75 s | 706k/s | 100,000,000 |

- **Memory stays flat.** A lazy queue keeps only a 100,000-job window in memory, so heap
  grows from 33 MiB to 140 MiB over a 100-fold larger backlog. Mapped log pages (up to
  4.1 GiB at 100M) are page cache, which the kernel reclaims under pressure. They are
  reported separately in the logs.
- **Replica resync** (`rstratix-repltest --scenario resync --backlog 10000000 --wipe 1`):
  a follower's disk is wiped while 10M jobs are published, then the follower rejoins.
  - It caught up in **17.9 s**, and its copy was equal to the leader's.
  - The leader kept serving: publish p50 73.5 ms during the resync, maximum 380 ms.
  - The full drain afterwards returned 9,980,188 of 9,980,188 jobs, with 0 acked jobs
    returned and 40,000 of 40,000 retry counts kept.
  - The earlier 100M-job wiped-replica resync is in [replication.md](replication.md).

## Connections and concurrency

Tool: `tools/scale-test.sh N` (1 broker, `--profile=minimal`; clients bound to 20
loopback source addresses). It ramps to N connections, holds them idle for 10 s, then
probes with one active client for 5 s. Logs: `raw/conn-*.log`.

| Connections | Established | Ramp | Broker memory | Per connection (broker) | Kernel slab per connection (both ends) | Active client while held: PING p50 / p99 | PUB p99 |
|---|---|---|---|---|---|---|---|
| 1,000 | 1,000 | 0.06 s | 18 → 25 MiB | 6.5 KB | 3.0 KB | 19.6 / 33.4 µs | 36.5 µs |
| 10,000 | 10,000 | 0.21 s | 18 → 72 MiB | 5.3 KB | 4.9 KB | 19.6 / 32.0 µs | 34.8 µs |
| 100,000 | 100,000 | 1.46 s (68,446/s) | 18 → 517 MiB | 5.2 KB | 8.8 KB | 20.8 / 32.9 µs | 35.4 µs |

Idle connections cost about 1 % CPU while held, and the active client's latency does not
change with their number. Earlier runs, recorded in [connections.md](connections.md),
held 500,000 and 1,000,000 idle connections on this host.

**Concurrency** (`rstratix-scaletest --scenario concurrency`): 1,000 producer
connections and 1,000 consumer connections on one queue, 100,000 jobs.
- Throughput 45.8k jobs/s [44.0–46.3k].
- Delivery latency p50 17.8 ms, p99 22.3 ms, p99.9 23.5 ms.
- Exactly once, and every consumer received exactly 100 jobs.
- Broker memory 19 MiB at peak.

**Connection churn** (`rstratix-loadtest --scenario churn --clients 50 --seconds 60`):
each client loops: connect, publish 10 jobs, take some, disconnect.
- Half the disconnects are abrupt, with deliveries left unacknowledged.
- 813 connections/s [813–817]; about 49,000 connections and 24,500 abrupt disconnects
  per run; 0 connection errors.
- 0 of about 489,000 jobs lost. Jobs held by dropped connections come back and are acked.
- **Open file descriptors were 21 before and 21 after**, so nothing leaks.
- Broker memory grew from 20 MiB to 71 MiB [68–72] over the minute. That is consistent
  with the allocator keeping freed memory, but this test cannot rule out a slow leak. A
  long churn soak is listed under [Not yet measured](#not-yet-measured).

## Queue and payload scale

Tool: `rstratix-loadtest --scenario queues`. N durable queues are created; 16 producer
connections publish M jobs to each, and 16 consumer connections each consume many
queues. The test checks exactly-once delivery.

| Queues × jobs | Creation | Broker memory: empty → created → loaded | Open file descriptors | Publish | Drain | Result |
|---|---|---|---|---|---|---|
| 1,000 × 100 | 4.0 s | 19 → 32 → 97 MiB | 4,000 | 1.44M/s [1.40–1.47M] | 1.00M/s [0.88–1.03M] | exactly once |
| 10,000 × 10 | 46.2 s | 19 → 140 → 207 MiB | 40,001 | 2.9k/s | 196k/s | exactly once |

**Measured limits:**

- **4 file descriptors per durable queue**: message log, index, ack journal and
  directory. With the host's 524,288-descriptor limit, about 130,000 durable queues
  would exhaust it. This number was not tested.
- **Queue creation takes about 4.6 ms per queue**, mostly creating files and fsyncing the
  metadata.
- The 10,000-queue publish rate (2.9k/s) mostly measures this harness: each producer
  creates and closes a batching producer per queue for only 10 jobs. It is not a broker
  limit. The 1,000-queue run, with 100 jobs per queue, shows the batched rate.

Payload sizes from 64 B to 1 MiB are measured in the broker comparison
([comparison.md](comparison.md), [scaling.md](scaling.md)). There, the byte budget
(`prefetch_bytes`) lets workers receive 1 MiB jobs without overrunning their connections.

**Mixed workload** (`rstratix-loadtest --scenario mixed --messages 200000`). One durable
queue with these settings:

| Setting | Value |
|---|---|
| Priorities | 0, 5 and 9, at 70 / 20 / 10 % |
| TTL | 20 % of jobs, 0.2–5 s |
| Consumers | 8; each acks 70 %, nack-retries 20 % (100 ms delay) and holds 10 % unacknowledged for 5 s |
| `ack_wait_ms` | 3,000 |
| `max_deliveries` | 5, then the dead-letter queue |

| Outcome (median of 3) | Count |
|---|---|
| Acked | 184,352 |
| Expired (TTL) | 15,283 |
| Dead-lettered | 382 |
| Acked, expired or dead-lettered | every job, in every run |
| Acked twice | 0 |
| Nacks (retries) | 52,819 |
| Peak unacknowledged | 23,379 |
| Mean position of first delivery: priority 9 / 5 / 0 | 9,593 / 41,742 / 147,249 |

## Failure handling

**Worker crashes** (`--scenario worker-crash --messages 200000 --workers 8`): one worker
process is SIGKILLed every 300 ms and replaced (14 kills per run).
- Every job was delivered.
- 10–14 jobs per run were processed twice: the jobs a killed worker held unacknowledged.
  That is at-least-once delivery as designed.
- The queue ended empty.

**Broker SIGKILL** (`rstratix-crashtest --scenario all --iterations 20`):
- 20 random-time SIGKILLs per scenario. Over 1.16M publishes: 0 acknowledged lost,
  0 acked jobs returned.
- A file-size limit (`RLIMIT_FSIZE`) stands in for a full disk: 3,931 accepted and 4,069
  refused, the broker stayed up, and all 3,931 accepted jobs were present with valid
  CRCs after a restart.

**Real disk full** (`--scenario disk-full --mib 256`): the broker's data directory is a
256 MiB tmpfs in a private user and mount namespace, so the test needs no root.

| Step | Result |
|---|---|
| Publishing 16 KiB jobs | 16,357 accepted (255.6 MiB), then `No space left on device` |
| While full | the broker stays up, and all 16,357 acknowledged jobs read back |
| After acking them all | publishing resumes after **34.0 s** [34.018–34.024]: one housekeeping cycle (`retention_check_ms`, 30 s) |
| Before the fix (f44b121) | publishing never resumed: the active segment was never freed |

**Injected storage faults** (`--scenario io-faults`, using `librstratix_faultfs.so` via
LD_PRELOAD):

| Phase | Result |
|---|---|
| EIO on every write and fsync for 3 s | about 100,000 publishes refused with `Input/output error`, 0 acknowledged; the broker stays up; publishing resumes as soon as the fault clears |
| ENOSPC for 3 s | the same, with `No space left on device` |
| Slow storage: 200 ms per write and fsync, 5 s | publish p99 200 ms; only 58 publishes in 5 s; nothing refused |
| Restart without the fault library | about 352,000 acknowledged jobs, **0 lost** |

The slow-storage phase shows that broker throughput is tied directly to storage latency:
a 200 ms device allows about a dozen synchronous publishes a second per connection.

**Cold restart and page-cache pressure** (`--scenario cold --messages 5000000
--memory-mib 256`): a 5M-job lazy queue is restarted warm, then cold (data files
dropped from the page cache with `posix_fadvise`), then cold under a 256 MiB memory
limit (`systemd-run --user --scope -p MemoryMax=256M`).

| Restart | Recovery | Drain | Resident memory at the end |
|---|---|---|---|
| Warm | 0.24 s | 527k/s | 1,382 MiB (mostly mapped log pages) |
| Cold | 0.30 s | 491k/s | 1,379 MiB |
| Cold, 256 MiB limit | 0.32 s | 481k/s | 188 MiB |

Under the limit the kernel reclaims the mapped pages, and the drain is 9 % slower.
Every run delivered 5,000,000 jobs, exactly once.

## Distributed cluster

All cluster tests run real `rstratixd` processes on one host. Raft links run through
in-process proxies, which can cut a link in either direction. Clients connect to the
nodes directly.

**3-node failover** (`rstratix-repltest`, default scenario, 3 runs):
- Throughput 339k publishes/s, majority-acknowledged; commit p50 6.4 ms, p99 11.8 ms.
- After the leader is SIGKILLed, publishing resumes in **573 ms** [559–799].
- The killed node rejoins, and the copies converge in 617 ms [578–890].
- With two nodes down, writes are refused. When the majority is back, they resume in
  413 ms [359–516].
- 0 lost, 0 acks returned, equal depths at the end.

**Network partitions** (`rstratix-chaostest --scenario partition`):

| Step | 3 nodes | 5 nodes |
|---|---|---|
| Leader isolated from every peer: majority elects and resumes writes | 911 ms [847–1381] | 840 ms [838–889] |
| The isolated old leader accepts a write | never | never |
| Minority / majority split (minority 1 of 3, 2 of 5): majority resumes | 711 ms [629–985] | 765 ms [700–987] |
| Every link cut: writes refused everywhere | yes | yes |
| Links healed: writes resume | 193 ms [70–441] | 99 ms [54–512] |
| Lost / acks returned / replica depths equal (see the note below) | 0 / 0 / yes | 0 / 0 / yes |

**Leader SIGKILL while acks are being confirmed** (`--scenario ack-kill --backlog
200000`):
- The leader is killed after 2,000 confirmed acks.
- A new leader was elected in **778 ms** [777–786] on 3 nodes, and **680 ms** [626–731]
  on 5 nodes.
- 0 of 200,000 jobs lost; 0 jobs whose ack was confirmed delivered again; equal depths.
- Acks resumed after 8.4 / 9.5 s. That figure is mostly the test consumer's reconnect:
  a 3 s request timeout, then probing the nodes, the dead one included. It is not the
  cluster's failover time.

**Not covered here** (see [Not yet measured](#not-yet-measured)):
- **Membership changes and node replacement under a new identity:** not supported
  operationally (the replica set is fixed by configuration).
- **Cross-machine replication:** measured later on three AWS machines, see
  [multi-node-aws.md](multi-node-aws.md).

> **Correction (2026-12-22).** The "equal depths" checks in this section compared a stats
> field that does not exist, so they compared zeros. They did not prove that the replicas
> matched. `rstratix-chaostest` now compares jobs held and the next sequence on every
> replica (0.14.0). The partition, ack-kill and resync scenarios pass that check, locally
> and on three machines. The loss and duplicate counts above were always measured correctly.

## Release check of 0.19.0 (2026-12-31)

On one AWS machine (c7a.2xlarge, 8 processors), with packages built on Ubuntu 24.04 with GCC 13.

| Check | Result |
|---|---|
| Full suite: release build, build with the system's Boost, AddressSanitizer, encryption at rest | 465 of 465 each |
| Suites that store messages, with LZ4; cache suites in both fixed modes | passed |
| Clean Ubuntu 24.04 and 26.04: install, start, remove; the archive for other systems | passed |
| One node with 5,000 stream messages and 200 waiting jobs: 0.18.1 to 0.19.0, back, and up again | everything there after every step |
| Three nodes, 0.18.1 to 0.19.0 one after the other under load, a node killed every 15 s | 18 kills, 12 of them of the leader; 35,623 jobs, 135,782 stream messages, 9,267 transactions, 60,020 Kafka messages: none lost, none wrong, copies equal |
| One of three nodes to 0.19.0 with `replication_write_once = false` and back to 0.18.1 | all messages on every copy, also those written in between |
| The same without that setting | 0.18.1 does not start on that data and names the storage format |

The upgrade under load was done twice, the first time before the last two fixes: also 18 kills, nothing lost.

**Found and fixed on the way,** both only with the new compression:

- A node with a slow object store uploaded all waiting segments before it stopped: 22 s in the test, now 2.3 s.
- After `storage_rewrite_mb_per_s` was lowered, a change of a stream waited up to 3.5 s, now 0.1 s.

**Not explained:** in one run of the suite with compression forced on, four acknowledgements of a replicated queue were refused while it was
emptied under load. 408 repeats passed, also on an overloaded machine. A change of the leader would explain it; the test now
prints the reason.

## Soaks

Both soaks ran at the same time as every other test in this report, on the same disk and
memory. Data: [reliability/soak/](reliability/soak/) (one JSON line per minute).

**Both soaks failed for the same reason: admission control reacted to host memory used by
other processes.** That rule has been changed (see [After the soaks](#after-the-soaks)).
Rerun on 0.17.0, both passed.

### Passed (0.19, mixed load)

2026-12-30/31, the first long run with everything at once: a replicated queue, a stream with six partitions and tiering,
transactions, Kafka transactions and the cache. Three nodes (Standard_F2as_v7 in Azure: 2 processors, 8 GB) in one zone, the load from
a fourth machine. Every 5 minutes one node was killed with SIGKILL and started again. The nodes were set up differently on
purpose: node 1 plain, node 2 with LZ4 and encryption at rest, node 3 with LZ4. Final line:
[results-0.19.0.txt](reliability/soak/results-0.19.0.txt).

**The code was commit `73b3944`, not the released packages.** The server of 0.19.0 differs from it
in two fixes, both for compression ([above](#release-check-of-0190-2026-12-31)). Those two have no long run yet.

| Measure | Result |
|---|---|
| Length | 1,440 minutes |
| SIGKILLs | 287, 157 of them of the queue's leader |
| Queue | 84,221,874 messages confirmed; **0 lost, 0 confirmed acks that came back**; 9.4 million deliveries retried on purpose |
| Stream | 103,387,859 messages sent and read; what was stored was read again from its beginning every hour, 429 million messages |
| Transactions (one stream message and one job each) | 4,304,577, every one complete |
| Kafka | 17,255,040 messages, each delivered once; 861,587 transactions committed, 95,683 aborted and not visible |
| Cache | 257 million operations, 0 wrong values |
| Wrong content, order or duplicates | 0 |
| Copies at the end | identical |
| Failed publishes to the queue | 314, 2 at every leader kill: the requests in flight |
| Queue latency, p99 | median minute 4.0 ms, worst minute 4.4 ms |
| Slowest stream request | 96 ms in the median minute; up to 5.0 s in the minutes with a kill, never over 1 s in the others |
| Resident memory, last 6 hours against hours 2 to 8 | 483, 679 and 663 MiB; −0.6 %, −0.5 %, −8.0 %; highest reading 1,484 MiB |
| Open files | median 115 to 117 in hours 2 to 8, 122 to 131 in the last 6 hours; at most 210 |

- **Open files rose with the stored data.** A node keeps two open per stored segment, and two of the streams had not
  yet reached their limit of 1 GiB.
- **What the run cannot show:** each node was started again about every 15 minutes, so a leak that needs days in one process would
  not be seen.
- **Not covered:** three zones, a remote object store (the tier was a local directory), connectors, OpenID Connect,
  mirroring and the replacement of dead nodes for 24 hours; higher rates.

### Passed (0.18.0)

2026-12-29/30, with the released 0.18.0 packages (`1e93b1b`), the same test on the same kind of machines as
[for 0.17.0](#passed-0170): one node, and three nodes in three availability zones. Final lines:
[results-0.18.0.txt](reliability/soak/results-0.18.0.txt).

| Measure | Single node, 2,000 msg/s | Three nodes, 2 producers and 3 consumers, 10 % of deliveries retried |
|---|---|---|
| Length | 1,440 minutes | 1,440 minutes |
| SIGKILLs | none | 96 leaders, 192 followers |
| Messages | 172,800,008 sent and delivered | 42,517,697 confirmed |
| Lost / confirmed acks that came back | 0 / 0 | **0 / 0**, the copies identical |
| Failed publishes | 0 | 192, 2 at every leader kill: the requests in flight |
| Latency, median minute | delivery p50 0.23 ms, p99 1.03 ms, p99.9 1.38 ms | publish p50 4.3 ms, p99 5.8 ms, p99.9 7.3 ms |
| Worst | 13.0 ms, a single message | p99 of one minute 6.5 ms (0.17.0: 44 ms) |
| Memory, last 6 hours against hours 2 to 8 | heap 10 to 11 MiB | resident 35 to 36 MiB per node; −0.3 %, −1.8 %, +0.6 % |
| Open files | 30 to 31 | at most 42, no growth |

- **No slow minutes.** The slowest one published 447 messages/s, the median is 494. The three slow minutes of 0.17.0 did not come back.
- **`max_replication_lag` in the final line is not a real lag.** Right after a leader is killed, the new one counts its whole
  log for a node it has not heard from. Since 0.18 this no longer slows producers.
- **Not covered:** replicated streams, Kafka, tiered storage and the cache for 24 hours (done [for 0.19](#passed-019-mixed-load)); higher rates.

### Passed (0.17.0)

2026-12-28/29, with the released 0.17.0 packages (commit `631a58b`) on machines used for nothing
else: m7a.medium in AWS (1 vCPU, 4 GB, gp3 disk), Ubuntu 24.04; the three nodes in three availability
zones, the load from a fourth machine. Final lines: [results-0.17.0.txt](reliability/soak/results-0.17.0.txt).
The readings of every minute are not in the repository.

| Measure | Single node, 2,000 msg/s | Three nodes, 2 producers and 3 consumers, 10 % of deliveries retried |
|---|---|---|
| Length | 1,440 minutes | 1,440 minutes |
| SIGKILLs | none | 96 leaders, 192 followers |
| Messages | 172,800,008 sent, 172,800,006 delivered | 42,487,927 confirmed |
| Lost / confirmed acks that came back | 0 / 0 | **0 / 0**, the copies identical |
| Failed publishes | 0 in all 1,440 minutes; 2 when the test stopped (see below) | 192, 2 at every leader kill: the requests in flight |
| Latency, median minute | delivery p50 0.23 ms, p99 1.04 ms, p99.9 1.36 ms | publish p50 4.3 ms, p99 5.9 ms, p99.9 7.8 ms |
| Worst | 14.5 ms, a single message | p99 of one minute 44 ms |
| Memory, last 6 hours against hours 2 to 8 | heap 10 MiB, no change | resident 35 MiB per node; −2.0 %, −1.2 %, +1.7 % |
| Open files | 30 throughout | 35 to 43, no growth |

- **The single node's final line says `"ok": false`.** The test closed its four producers without
  waiting for the answers to their last messages, and counted two of those as errors. Six runs of one
  minute showed the same, always at the stop. The test is corrected (after 0.17.0).
- **Three slow minutes.** In minutes 166, 316 and 1,071, 356, 367 and 426 messages/s were published instead of
  about 490. Each came after a node was started again. The new leader does not know at first how far such a node is, took
  the whole log for its lag, and slowed all producers for 10 to 20 s. Nothing was refused or lost.
  Corrected in 0.18 ([SCALING.md](../SCALING.md#3-control-loop-and-protection)). The
  `max_replication_lag` of 89,695,493 in the final line is the same wrong measurement.
- **Not covered:** replicated streams, Kafka clients and transactions, tiered storage and the cache
  under load for 24 hours; higher rates.

The two runs of 0.6.0, both failed:

### Single node, 24 hours

`rstratix-scaletest --scenario soak --minutes 1440 --rate 10000`, 1,440 minutes completed.
Final line ([single-node-result.txt](reliability/soak/single-node-result.txt)):
`sent 864,000,419, delivered 863,065,512, publish_errors 934,905, ok: false`.

| Measure | Result |
|---|---|
| Messages accepted and delivered | sent − refused = 863,065,514; delivered 863,065,512 (2 in flight at the end) |
| Broker heap | 4 MiB at start, 24–32 MiB over the last 10 hours |
| Delivery p99 per minute | median 1.9 ms, 95th percentile 25.6 ms, worst 2.9 s |
| Queue depth | at most 1,016 |
| Redeliveries | 2 |
| Publishes refused | 934,905, in 5 minutes only: 188, 465–466, 575, 1377 |

Each refusal burst coincides with a memory-heavy test elsewhere on the host. Minute 1377
(11:37) matches the three-node soak's own log line `memory pressure critical value_pct=92.0`
at 06:06Z, with the broker's own memory at 0.1 % of its budget. **Result: fail.** No accepted
message was lost; producers were refused while the broker itself used almost no memory.

### Three nodes, 24 hours planned

`rstratix-chaostest --scenario soak --minutes 1440`: 2 producers and 3 consumers, 10 % of
deliveries nack-retried, producers pause above 50,000 outstanding jobs, a follower
SIGKILL every 5 minutes and a leader SIGKILL every 15.

For the first **803 minutes (13.4 h):**

| Measure | Result |
|---|---|
| SIGKILLs | 53 leaders, 107 followers |
| Published / acknowledged | 4,893,766 / 4,893,765 |
| Publish errors | 116, almost all 2 per leader kill (the in-flight publishes at the kill) |
| Queue depth | at most 6 |
| Replication lag outside kill minutes | median 3, p99 6, max 7 entries |
| Node memory | median of the largest node 31.6–35.8 MiB in every 100-minute window: no growth |
| Memory at a restart | 3 readings of 388–818 MiB, each in the minute the node was killed and restarted (recovery peak; not investigated further) |

At **07:28Z (minute 804)** host memory ran short. All three nodes logged
`memory pressure critical value_pct=92.0` (their own memory was about 0.1 % of their
budget), stayed critical, and refused every new connection. After the next kill the soak's
clients could not reconnect, publishing stopped (minutes 805–808), and the run ended.
Raft peers use their own listener and were not gated by this. Node logs:
[three-node-logs/](reliability/soak/three-node-logs/). **Result: fail.**

An earlier attempt was aborted. Its single consumer could not keep up, so the queue grew by
about 2,300 jobs a minute (raw data not in the repository;
only its first 30 minutes are valid).

### After the soaks

The rule both soaks hit was: host available memory under 5 % → memory pressure critical →
publishes refused and new connections closed, whoever used the memory. It now is
(`memory_pressure_pct`, [SCALING.md](../SCALING.md)): a host short of memory raises the
level to **elevated** (producers slowed, no refusals), and to critical only while the broker
itself holds at least 40 % of its budget. Both thresholds are settings
(`host_memory_low_pct`, `host_memory_critical_own_pct`). Covered by the test "resources/host short of
memory". The change shipped in **v0.7.0** and is in every release since, including
0.11.0. With it, both soaks passed on [0.17.0](#passed-0170) and [0.18.0](#passed-0180).

## Not yet measured

| Item | Why |
|---|---|
| Corruption injected into a running broker | covered by unit tests only (torn tails, mid-record corruption, repair) |
| Power loss of a single node (unsynced page cache lost) | SIGKILL keeps the page cache; on a standalone node `fsync=interval` can lose up to 50 ms of acknowledged writes on power loss, by design. Use `fsync=always` where that is not acceptable. Replicated queues were power-cycled on three machines with no acknowledged loss ([multi-node-aws.md](multi-node-aws.md)) |
| A long churn soak (broker memory under hours of reconnections) | the 60 s test showed growth from 20 to 71 MiB without leaked descriptors |
| Interrupted moves to the second storage tier | tested in-process at each step ([OPERATIONS.md](../OPERATIONS.md#tiered-storage)), not with SIGKILL of a running node |
| 1,000,000+ connections on several hosts; more than 100,000 queues | beyond this host. Measured limits: 1M idle connections on one host ([connections.md](connections.md)); 4 descriptors per durable queue. Beyond these, nodes must be added; no number is claimed |

## Reproduce

```bash
cmake --build build-pkg --target rstratixd rstratix-scaletest rstratix-loadtest rstratix_faultfs \
  rstratix-crashtest rstratix-repltest rstratix-chaostest rstratix-bench
bench/reliability/run_reliability.sh /var/tmp/rsx-rel                      # every test, 3 runs where listed
bench/reliability/run_reliability.sh /var/tmp/rsx-rel partition-5 ackkill-5  # selected tests
build-pkg/rstratix-chaostest --daemon build-pkg/rstratixd --nodes 3 --scenario soak --minutes 1440 --out soak3.jsonl
build-pkg/rstratix-scaletest --daemon build-pkg/rstratixd --scenario soak --minutes 1440 --rate 10000 --out soak1.jsonl
```

`CPUS` (default 0-15) and `REPEATS` (default 3) are environment variables of the runner.
