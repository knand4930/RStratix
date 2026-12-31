# Production readiness

Audience: people deciding whether to run RStratix, and engineers choosing what to build next.
State of version 0.19.0 (2026-12-31). [FEATURE-AUDIT.md](FEATURE-AUDIT.md)
has the feature-by-feature evidence.

## Verdict

**Not ready to be the only copy of data you cannot lose.** The 24-hour runs with queues passed on
0.17.0 and again on 0.18.0 (2026-12-30): one node, and three nodes with 288 kills, nothing lost
([reliability.md](benchmarks/reliability.md#passed-0180)). What stands in the way:

- **Known faults in 0.17.0**, corrected in 0.18: over HTTP and WebSocket, jobs
  of replicated queues can come back after they were acknowledged, or go to several workers
  ([details](REPLICATION.md#replicated-queues-over-http-and-websocket)). Other fixes are in the
  [roadmap](ROADMAP.md).
- **Known faults in 0.18.0**, corrected in 0.18.1: a node with one surface set to `required`, but neither
  `auth_required` nor `auth_file`, lets everyone in as administrator (set `auth_required = true`); on a cluster, a
  tenant's user with a strong role can leave the tenant; reading much stored data can slow or refuse producers ([roadmap](ROADMAP.md)).
- **0.19 is new** and changes how replicated messages are stored. 24 hours with queues, streams, Kafka transactions, tiering and the
  cache passed with 287 kills, nothing lost ([report](benchmarks/reliability.md#passed-019-mixed-load)), on the code shortly before the release.
- **No run longer than 24 hours**, no long run of connectors, and none in which a node runs for days without a restart under
  the mixed load.

Suitable today: development, evaluation, and single-node or three-node use where the data can
be produced again or is backed up.

| Use | Assessment |
|---|---|
| Single node, durable streams and queues | Crash recovery is tested with SIGKILL and full disks. 24 hours passed with a queue; streams only on three nodes |
| Three nodes, replicated queues | Tested on three machines with kills, partitions and power loss (0.14). 24 hours with kills passed (0.17, 0.18 and 0.19). Up to 0.17, use TCP for the workers |
| Three nodes, replicated streams | Tested on three machines with kills, partitions and power loss (0.17). [24 hours](benchmarks/reliability.md#passed-019-mixed-load) with 287 kills passed (0.19) |
| Kafka clients | Tested with Kafka 4.4's tools, Java client and Kafka Streams, and with librdkafka, kafka-python, franz-go, sarama, kafka-go and KafkaJS ([KAFKA.md](KAFKA.md#tested-with)). Kafka Connect is untested |
| Kafka transactions | Tested on three separate machines with kills, cut-off nodes and power loss. [24 hours](benchmarks/reliability.md#passed-019-mixed-load) with 287 kills passed (0.19) |
| Exactly-once processing | Shown for consume-transform-produce with Kafka's Java client, and for Kafka Streams (`exactly_once_v2`), on three machines while nodes are killed, cut off and lose power; and for the windows and joins of `rstratix-connect` ([CONNECTORS.md](CONNECTORS.md)) under the same faults |

## Classification

- **Verified**: implemented, with automated tests that include failures.
- **Lightly tested**: implemented, but a named kind of test is missing.
- **Partial**: part of it exists. **Missing**: nothing in the code.
- **Limited by design**: the present architecture excludes it.

| Area | Class | Detail |
|---|---|---|
| Streams, queues, exchanges, consumer groups (one node) | Verified | crash, corruption and disk-full tests |
| Queue replication | Verified | three machines |
| Stream replication | Verified | three machines, 27 leader faults |
| Several leaders per stream | Verified | up to 64 (`leaders`, set at creation); 17 leader faults on three machines. No faster than one leader where the disk is the limit (G5). All partitions of a stream still have the same replicas |
| Adding, removing and replacing replicas | Verified | on four machines with 4 GiB per copy and 15 leader faults (G2); one pause of 18.5 s. Replacing a dead machine is a command; by itself since 0.19, with a spare node ([6 of 6 runs](benchmarks/multi-node-aws.md#a-dead-machine-replaced-by-itself-and-a-backup-under-load-019-2026-12-30)) |
| Kafka protocol | Verified | seven client libraries, Kafka Streams and Kafka's tools; throughput measured only on a busy machine |
| Kafka SCRAM and PLAIN logins | Verified | unit tests and `tools/kafka-interop.sh` |
| Transactions, one node | Verified | SIGKILL during commit |
| Kafka transactions, cluster | Verified | servers stopped between every two steps; three machines with 43 faults. A rare crash of the coordinator was found and fixed on 2026-12-24, after those runs |
| RStratix's own transactions (`publish_txn`), cluster | Verified | all or nothing on every copy; three machines, 20 leader faults. No read isolation: a reader may see one stream's part before another's |
| Overload control: CPU, memory, disk space, descriptors | Verified | |
| Overload control: disk latency, replica lag | Lightly tested | disk latency tested with injected values; replica lag not tested with a slow replica |
| Adaptive prefetch | Verified | `prefetch_target_ms`, off by default |
| Dynamic batching | Lightly tested | `target_ms` and `linger` of the C++ client, off by default; measured on one machine |
| Cache threading: `auto`, `single`, `multi` | Verified | every cache test in each mode, and no data race reported by ThreadSanitizer in any mode ([CACHE.md](CACHE.md#threading-modes)); 45 minutes under eviction with level memory, no run of a day |
| Dead letters | Verified | stay in their queue until the target has them, also a replicated one; 93,100 through 24 leader kills on one machine, none lost or doubled. At least once |
| Tenant isolation | Verified | a login whose tenant the node does not know is refused; tenants are created on each node |
| TLS certificates | Verified | reloaded without a restart, except QUIC |
| Tenant quotas | Verified | connections, consumers, storage, memory, message size, publish and delivery rate; per node, not per cluster |
| Metrics, alerts, p50 to p99.99 | Verified | quantiles are bucket bounds, at most 25 % too high |
| Trace export (OTLP) | Lightly tested | requests and publishes; tested against a stub, not a real collector. No delivery or replication spans |
| Backup, verify, restore | Verified | node stopped; since 0.19 also online and incremental: tested under load in one process and on [separate machines](benchmarks/multi-node-aws.md#a-dead-machine-replaced-by-itself-and-a-backup-under-load-019-2026-12-30) (5 of 5 restores right, up to 161 MB) |
| Tiered storage, second volume | Lightly tested | crash at each step of a move, damaged copy, missing volume; not yet under SIGKILL or on a slow volume |
| Tiered storage, S3-compatible store | Lightly tested | failures, outage, damage and lost objects against a small store in the tests; 100 MB in Amazon S3 with 8 kills during uploads, all read back right; [24 hours](benchmarks/reliability.md#passed-019-mixed-load) with a local tier, none with an object store |
| Stream processing | Lightly tested | stateless pipelines in the broker; windows, joins and look-ups in `rstratix-connect`, state in memory; tested on three machines with faults; no long run |
| Connectors ([CONNECTORS.md](CONNECTORS.md)) | Lightly tested | file source (exactly once) and HTTP sink (at least once), 1,034 kills on one machine and 197 on three with node faults; no other kinds, no long run |
| Runtime CPU selection | Partial | CRC-32C only; AVX2 and AVX-512 versions of the other kernels were measured and rejected ([ENGINEERING.md](ENGINEERING.md#9-storage-and-processor-features-measured)) |
| `io_uring`, `O_DIRECT` | Rejected | measured: no gain over the present log, which writes zeros ahead |
| NUMA placement | Missing | no machine with several memory nodes to measure on |
| Endurance | Lightly tested | 24 hours passed for queues, on one node and on three with 288 kills, for 0.17.0 and 0.18.0 ([report](benchmarks/reliability.md#passed-0180)); with streams, Kafka transactions, tiering and the cache on three nodes for 0.19 ([report](benchmarks/reliability.md#passed-019-mixed-load)); no longer run, none of connectors |

## Gap report

Ordered by risk to a user's data and service, highest first.

### G1. No passed endurance run: closed for 24 hours

- **Impact:** slow leaks, fragmentation and disk growth would show first in production.
- **Cause:** the failed runs shared a machine whose memory other programs used up, and the
  broker then refused publishes. That rule has changed; nobody has repeated the runs.
- **State: met on 2026-12-29** for queues on 0.17.0: 172.8 million messages on one node; 42.5
  million on three nodes with a kill every 5 minutes; nothing lost, memory within 2 %
  ([report](benchmarks/reliability.md#passed-0170)). The same again on 0.18.0 on 2026-12-30 ([report](benchmarks/reliability.md#passed-0180)).
- **Found on the way:** a node that came back could slow all producers for 10 to 20 s; corrected in 0.18.
- **Met on 2026-12-31** for replicated streams, Kafka transactions, tiering and the cache together, on 0.19 ([report](benchmarks/reliability.md#passed-019-mixed-load)): nothing lost,
  memory no higher at the end. One node's memory was 8 % lower at the end, outside the 5 % below, which is meant to find growth.
- **Open:** seven days, with nodes that run for hours between two kills.
- **Tests:** `rstratix-scaletest --scenario soak` and `rstratix-chaostest --scenario soak`.
- **Accepted when:** 24 hours each; no acknowledged message lost; no publish refused
  (requests in flight when a leader is killed may fail); memory
  in the last 6 hours within 5 % of hours 2 to 8.

### G2. Replicas fixed at start: closed, one check open

- **Done:** `rsxctl replicas add / remove` ([REPLICATION.md](REPLICATION.md#add-remove-and-replace-replicas)).
- **Accepted when:** 3 to 4 to 3 replicas under load, 20 times, with leader kills: nothing
  acknowledged lost, and equal copies. **Met on 2026-12-23** in 9 of 9 runs on one host, and
  over 12 rounds on four machines, there also with partitions and power loss
  ([evidence](#reproducing-the-evidence)).
- **Found and fixed on the way:**
  - A replica copying under a high write rate could need one snapshot after another without
    end, because the leader dropped its log too early. This also affected a plain restart.
  - A node restarted with an unfinished queue copy, whose known replicas were all gone,
    blocked for ever and could not be stopped.
- **With 4 GiB per copy:** 20 of 20 rounds with 15 leader kills on one machine, nothing lost or
  doubled.
- **The same on four separate machines, met on 2026-12-24:** 20 of 20 rounds with 15 leader faults
  (kill, cut off, power loss), 5.9 million messages, nothing lost or doubled
  ([report](benchmarks/multi-node-aws.md#replacing-every-replica-with-4-gib-of-data)).
- **Open:** the longest pause in writes was 18.5 s. It is not explained yet.

### G3. Replicated streams not tested on separate machines: closed

- **Accepted when:** no acknowledged record lost, equal copies, and writes resume within 5 s.
  **Met on 2026-12-23:** 27 leader faults, 3.5 M messages, none lost or doubled, longest pause
  3.1 s ([report](benchmarks/multi-node-aws.md#replicated-streams-and-replica-changes-0170)).
- **Found and fixed on the way:** a power loss could leave a node with an empty `FORMAT` file,
  and it then refused to start.

### G4. Transactions in a cluster: closed

- **Done:** Kafka transactions on replicated topics, with consumer offsets
  ([KAFKA.md](KAFKA.md#transactions-in-a-cluster)). Records of an open transaction and the
  commit decision are in one replicated stream; its leader applies commits, and its successor
  goes on where it stopped.
- **Accepted when:** the crash test used for one node passes on three with leader kills.
  **Met on 2026-12-23**, with three server processes on one machine
  ([evidence](#reproducing-the-evidence)). The unit tests also stop the transaction
  coordinator, the group coordinator and a topic's leader between every two steps.
- **Found and fixed on the way:** a consumer that took over from another one could read the
  group's offsets while the other one's transaction was still open, and then process the same
  input again. This also affected a single node.
- **Open:**
  - All transactions pass through one node: on three machines with one CPU each, `publish_txn`
    carried 112 transactions/s from the test's 4 producers, faults included. More was not tried.
- **On separate machines, met on 2026-12-24:** Kafka transactions through 43 faults and
  `publish_txn` through 20 leader faults, with kills, cut-off nodes and power loss: nothing
  lost, doubled or partly applied.

### G5. One leader for all partitions of a stream: implemented, target not met

- **Done:** `leaders` spreads the partitions over up to 64 leaders, balanced over the nodes
  ([REPLICATION.md](REPLICATION.md#several-leaders-for-one-stream)). A batch is then atomic per
  leader; `publish_txn` makes it atomic across them.
- **Accepted when:** write throughput of a 12-partition stream on three machines is at least
  twice that of one leader. **Not met on 2026-12-24:** with 100-byte messages, one leader takes
  466,000 messages/s, 3 take 401,000–422,000 and 6 take 378,000
  ([numbers](benchmarks/multi-node-aws.md#write-throughput-with-several-leaders)).
- **Cause:** the disks (125 MB/s) were the limit, not the leader's processor. Every message is
  written twice on each node, to the Raft log and to the partition.
- **Next:** measure on machines with fast disks, where the leader's processor or network is the
  limit; then let a partition be read from the Raft log, so that a message is written once.
- **Until then:** keep `leaders = 1` unless one machine's processor is full.

### G6. Overload control: closed

- **Done:** tenant quotas for memory and delivery rate, on every protocol; prefetch that
  adapts to the consumer ([TENANTS.md](TENANTS.md)).
- **Accepted when:** with one tenant at 10 times its quota, the others' p99 rises by less
  than 20 %. **Met on 2026-12-23:** +0.9 %, against a tenant sending without pause.
- **Found and fixed on the way:** publishes over HTTP and WebSocket passed every tenant quota.
- **Open:** quotas hold per node. A quota for a whole cluster is not planned yet.

### G7. Tiered storage needs a long run

- **Impact:** implemented; 24 hours passed with a tier in a local directory, 17 GB moved ([report](benchmarks/reliability.md#passed-019-mixed-load)). No evidence from days of use, or with an object store.
- **Done:** full segments move to `tier_dir`, a volume or an S3-compatible store ([OPERATIONS.md](OPERATIONS.md#tiered-storage)).
- **Accepted when:** every offset stays readable through the moves, and no segment is deleted
  locally before its copy has been verified. **Met** by tests that stop at each step
  of a move, damage the copy and take the volume or the store away.
- **S3-compatible stores: implemented**, with a read-back check before the local file is deleted
  and a read cache in memory. Tested with Amazon S3, MinIO,
  SeaweedFS, Garage and Zenko CloudServer. Open: a run of days, credentials from an instance role.

### G8. Few connectors, state of processors in memory only

- **State: mostly closed.** `rstratix-connect` has a file source, an HTTP sink, windows, joins in
  time and look-ups ([CONNECTORS.md](CONNECTORS.md)).
- **Impact:** other systems need a connector written in C++; Kafka Connect is untested; the state of a partition must fit into memory; the last windows of a quiet partition
  wait for its next message.
- **Accepted when:** results equal a batch computation over the same input after 100 random
  kills. **Met,** also on three machines with node faults (2026-12-24). Open: a run of 24 hours.
- **Found and fixed on the way:** a group consumer whose handler was slower than its session lost
  its place, its commit was refused, and it got the same messages again without end; every
  WebSocket connection leaked 191 bytes.

### G9. Use of the hardware: measured, one change made

- **Impact:** performance only.
- **Rule:** a variant is added only where a benchmark gains at least 10 %.
- **Done:** the log of replicated streams and queues writes zeros ahead: 2.8 times the messages
  per second for a single publisher, 2.5 % fewer in bulk
  ([ENGINEERING.md](ENGINEERING.md#9-storage-and-processor-features-measured)).
- **Open:** NUMA placement, for want of a machine to measure on.

## Roadmap

| Order | Work | Gaps | Why here |
|---|---|---|---|
| 1 | 24-hour soaks with queues, streams, Kafka and tiering: **done**; seven days: open; streams on three machines: **done** | G1, G3 | largest unknown |
| 2 | Dynamic membership: **done** | G2 | the cluster work below needs it |
| 3 | Tenant memory and delivery quotas, adaptive prefetch: **done** | G6 | independent |
| 4 | Second volume: **done**; object storage: **done** | G7 | independent |
| 5 | Replicated transactions: **done** | G4 | needs 2 |
| 6 | Connectors, stateful processing: **done**; more connectors | G8 | exactly-once state needs 5 |
| 7 | Several leaders per stream: **implemented** | G5 | needs 2 and 5 |

## Reproducing the evidence

| Check | Command | Result on 2026-12-23 to 31 |
|---|---|---|
| Unit and integration tests | `ctest --test-dir build -j4` | 465 of 465 on 0.19.0, also with encryption at rest |
| Memory errors and leaks, all tests | AddressSanitizer and UndefinedBehaviorSanitizer, see [TESTING.md](TESTING.md) | 465 of 465 on 0.19.0, nothing reported |
| Upgrade of a cluster from 0.18.1 to 0.19.0 under load, one machine | `rstratix-chaostest --scenario mixed --kill-every 15`, the server exchanged during the run | two runs, 36 kills, 22 of them of the leader: none lost or wrong, copies equal ([report](benchmarks/reliability.md#release-check-of-0190-2026-12-31)) |
| Power cuts at full load, one node | `bench/reliability/run_power_cut.sh` | `fsync=always`, 39 cuts: 17.0 M confirmed messages, none lost, and none of 2.1 M confirmed jobs came back. `fsync=interval`, 13 cuts: none lost that was older than the documented window |
| Replacing all replicas under load | `rstratix-repltest --scenario membership --rounds 20` | 9 of 9 runs: 180 replacements, 135 leader kills, 4.1 M messages and 83 k jobs: none lost or doubled, copies equal. Longest pause for a publisher 2.0 to 3.5 s |
| Replicated stream, three machines | `rstratix-repltest --scenario stream --remote ... --faults kill,power,partition` | 27 leader faults, 3,543,280 messages: none lost or doubled, copies equal |
| Replacing replicas, four machines | `rstratix-repltest --scenario membership --remote ... --rounds 12 --preload 512` | 12 of 12 rounds, 9 leader faults: none lost or doubled, copies equal, longest pause 5.6 s |
| Replacing replicas, one machine, 4 GiB per copy | `rstratix-repltest --scenario membership --rounds 20 --preload 4096` | 20 of 20 rounds, 15 leader kills, 4,547,660 messages and 142,976 jobs: none lost or doubled, copies equal, longest pause 3.2 s, slowest round 125 s |
| Connectors, three local nodes | file → stream → HTTP receiver that fails 4 % of the requests; connector and nodes killed (test programs not in the repository) | 1,034 kills, 236,860 lines: all stored once and in order, all received; 6,662 received again with the same id |
| Windows, three local nodes | two programs run the same processor; programs and nodes killed | 705 and 88 kills, 186,828 messages, 146,011 results: none missing, wrong or doubled | |
| Stream with 6 leaders, three machines | `rstratix-repltest --scenario stream --leaders 6 --remote ... --faults kill,power,partition` | 17 leader faults, 2,755,520 messages: none lost or doubled, copies equal, longest pause 4.0 s |
| `publish_txn`, three machines | `rstratix-repltest --scenario txn --leaders 3 --remote ... --faults kill,power,partition` | 20 leader faults, 28,801 transactions of 4 messages: none lost, doubled or partial, longest pause 4.9 s |
| Kafka transactions, three machines | external Java program; nodes killed, cut off for 5 s or powered off | 43 faults, 477,822 records, 25,139 commits, 24 worker restarts: none lost, doubled or partial |
| Kafka Streams 4.4, three machines | external Java program, `exactly_once_v2`, joins, windows and a repartition | 18 faults, 30 instance restarts: 71,600 results for 71,600 records |
| Connectors, three machines | as above, on three machines | 15 node faults, 197 connector kills, 47,900 lines: stored once and in order, all received; 26 received again with the same id |
| Windows, three machines | as above, on three machines | 14 node faults, 243 program kills, 166,864 messages, 130,189 results: none missing, wrong or doubled |
| A flooding tenant | `rstratix-scaletest --scenario tenants` | p99 of the other tenant +0.9 % with a limit, +447 % without |
| Kafka's own tools | `KAFKA_HOME=... tools/kafka-interop.sh` | 25 of 25 |
| Kafka transactions while the server is killed | external Java program, not in the repository | 5 kills, 10,786 transactions: none lost, doubled or partial |
| Exactly-once on three nodes while a random one is killed every 4 to 6 s | the same program: consume, write to two topics, commit offsets; every 7th transaction aborted | 3 runs, 24 kills, 148,703 records in 2,998 commits: none lost, doubled, partial or left over |
| Kafka producer, one client, 100-byte records | `kafka-producer-perf-test.sh`, defaults but `linger.ms=5`, `batch.size=65536` | 374k to 430k records/s on a busy machine; indicative only |

Deployment, upgrades and recovery: [INSTALL.md](INSTALL.md), [OPERATIONS.md](OPERATIONS.md).
