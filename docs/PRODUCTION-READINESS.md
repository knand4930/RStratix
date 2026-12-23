# Production readiness

Audience: people deciding whether to run RStratix, and engineers choosing what to build next.
State of the code on 2026-12-23 (0.17, unreleased). [FEATURE-AUDIT.md](FEATURE-AUDIT.md)
has the feature-by-feature evidence.

## Verdict

**Not ready to be the only copy of data you cannot lose.** One thing stands in the way: **no
long run has passed.** Both 24-hour soaks failed on 0.6.0. The cause was changed in 0.7.0. Both
were started again on separate machines on 2026-12-23 and have not finished
([reliability.md](benchmarks/reliability.md)).

Suitable today: development, evaluation, and single-node or three-node use where the data can
be produced again or is backed up.

| Use | Assessment |
|---|---|
| Single node, durable streams and queues | Crash recovery is tested with SIGKILL and full disks. Needs a passed soak |
| Three nodes, replicated queues | Tested on three machines with kills, partitions and power loss (0.14). Needs a passed soak |
| Three nodes, replicated streams | Tested on three machines with kills, partitions and power loss (0.17). Needs a passed soak |
| Kafka clients, single node | Tested with Kafka 4.4's tools and Java client. Other client libraries are untested |
| Kafka transactions | Tested with SIGKILL of servers, on one node and on three (one machine). Three separate machines are untested |
| Exactly-once processing | Shown for consume-transform-produce with Kafka's Java client, on one node and on three nodes on one machine, while servers are killed; and for the windows and joins of `rstratix-connect` ([CONNECTORS.md](CONNECTORS.md)), while it and the nodes are killed on one machine. Kafka Streams is untested |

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
| Leader and replica placement per partition | Limited by design | one Raft group per stream: its partitions share a leader and a replica set |
| Adding, removing and replacing replicas | Lightly tested | on four machines with 512 MiB per copy, on one machine with 4 GiB (G2). Replacing a dead machine is a command, not automatic |
| Kafka protocol | Lightly tested | Java client and tools only; throughput measured only on a busy machine |
| Kafka SCRAM and PLAIN logins | Verified | unit tests and `tools/kafka-interop.sh` |
| Transactions, one node | Verified | SIGKILL during commit |
| Kafka transactions, cluster | Lightly tested | servers killed at every step; not on separate machines |
| RStratix's own transactions, cluster | Missing | refused with an error |
| Overload control: CPU, memory, disk space, descriptors | Verified | |
| Overload control: disk latency, replica lag | Lightly tested | disk latency tested with injected values; replica lag not tested with a slow replica |
| Adaptive prefetch | Verified | `prefetch_target_ms`, off by default |
| Dynamic batching | Missing | |
| Tenant quotas | Verified | connections, consumers, storage, memory, message size, publish and delivery rate; per node, not per cluster |
| Metrics, alerts, p50 to p99.99 | Verified | quantiles are bucket bounds, at most 25 % too high |
| Trace export (OTLP) | Lightly tested | requests and publishes; tested against a stub, not a real collector. No delivery or replication spans |
| Backup, verify, restore | Verified | node stopped; no online or incremental backup |
| Tiered storage, second volume | Lightly tested | crash at each step of a move, damaged copy, missing volume; not yet under SIGKILL or on a slow volume |
| Tiered storage, S3-compatible store | Lightly tested | failures, outage, damage and lost objects against a small store in the tests; 100 MB in Amazon S3 with 8 kills during uploads, all read back right; no long run |
| Stream processing | Lightly tested | stateless pipelines in the broker; windows, joins and look-ups in `rstratix-connect`, state in memory; killed on one machine only, no long run |
| Connectors ([CONNECTORS.md](CONNECTORS.md)) | Lightly tested | file source (exactly once) and HTTP sink (at least once), 1,034 kills; no other kinds, no long run |
| Runtime CPU selection | Partial | CRC-32C only |
| NUMA placement, `io_uring`, `O_DIRECT` | Missing | |
| Endurance | Missing | no passed 24-hour run; two are running |

## Gap report

Ordered by risk to a user's data and service, highest first.

### G1. No passed endurance run

- **Impact:** slow leaks, fragmentation and disk growth would show first in production.
- **Cause:** the failed runs shared a machine whose memory other programs used up, and the
  broker then refused publishes. That rule has changed; nobody has repeated the runs.
- **State:** both runs started on 2026-12-23 on machines used for nothing else.
- **Plan and tests:** `rstratix-scaletest --scenario soak` and `rstratix-chaostest soak`,
  with a kill every 10 minutes.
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
  doubled. **Open:** the same on separate machines with power loss and partitions; an earlier
  run there stopped after 10 of 30 rounds because of the test's client, which is fixed.

### G3. Replicated streams not tested on separate machines: closed

- **Accepted when:** no acknowledged record lost, equal copies, and writes resume within 5 s.
  **Met on 2026-12-23:** 27 leader faults, 3.5 M messages, none lost or doubled, longest pause
  3.1 s ([report](benchmarks/multi-node-aws.md#replicated-streams-and-replica-changes-0170-unreleased)).
- **Found and fixed on the way:** a power loss could leave a node with an empty `FORMAT` file,
  and it then refused to start.

### G4. Transactions in a cluster: done for Kafka clients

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
  - The same on separate machines, with partitions and power loss.
  - RStratix's own transactions (`publish_txn`) still cover streams and queues of one node only.
  - Throughput has not been measured. All transactions pass through one node.

### G5. One leader for all partitions of a stream

- **Impact:** a busy stream cannot use more than one machine for writes.
- **Cause:** chosen so that a batch across partitions is atomic.
- **Depends on:** G2 and G4 (cross-partition atomicity then needs markers).
- **Plan:** optional groups per partition range, a placement controller, leader balancing.
- **Accepted when:** write throughput of a 12-partition stream on three machines is at least
  twice that of one leader.

### G6. Overload control: closed

- **Done:** tenant quotas for memory and delivery rate, on every protocol; prefetch that
  adapts to the consumer ([TENANTS.md](TENANTS.md)).
- **Accepted when:** with one tenant at 10 times its quota, the others' p99 rises by less
  than 20 %. **Met on 2026-12-23:** +0.9 %, against a tenant sending without pause.
- **Found and fixed on the way:** publishes over HTTP and WebSocket passed every tenant quota.
- **Open:** quotas hold per node. A quota for a whole cluster is not planned yet.

### G7. Tiered storage needs a long run

- **Impact:** implemented, but no evidence from days of use.
- **Done:** full segments move to `tier_dir`, a volume or an S3-compatible store ([OPERATIONS.md](OPERATIONS.md#tiered-storage)).
- **Accepted when:** every offset stays readable through the moves, and no segment is deleted
  locally before its copy has been verified. **Met** by tests that stop at each step
  of a move, damage the copy and take the volume or the store away.
- **S3-compatible stores: implemented**, with a read-back check before the local file is deleted
  and a read cache in memory. Open: a run of days, stores other than Amazon's, credentials from an
  instance role.

### G8. Few connectors, state of processors in memory only

- **State: mostly closed.** `rstratix-connect` has a file source, an HTTP sink, windows, joins in
  time and look-ups ([CONNECTORS.md](CONNECTORS.md)).
- **Impact:** other systems need a connector written in C++; Kafka Streams and Connect are
  untested; the state of a partition must fit into memory; the last windows of a quiet partition
  wait for its next message.
- **Accepted when:** results equal a batch computation over the same input after 100 random
  kills. **Met on one machine;** open: separate machines, and a run of 24 hours.
- **Found and fixed on the way:** a group consumer whose handler was slower than its session lost
  its place, its commit was refused, and it got the same messages again without end; every
  WebSocket connection leaked 191 bytes.

### G9. Little use of the hardware beyond CRC-32C

- **Impact:** performance only.
- **Plan:** measure first; add a variant only where a benchmark gains at least 10 %.

## Roadmap

| Order | Work | Gaps | Why here |
|---|---|---|---|
| 1 | 24-hour soaks: **running**; streams on three machines: **done** | G1, G3 | no new code, largest unknown |
| 2 | Dynamic membership: **done** | G2 | the cluster work below needs it |
| 3 | Tenant memory and delivery quotas, adaptive prefetch: **done** | G6 | independent |
| 4 | Second volume: **done**; object storage: **done** | G7 | independent |
| 5 | Replicated transactions: **done for Kafka clients** | G4 | needs 2 |
| 6 | Connectors, stateful processing: **done**; more connectors | G8 | exactly-once state needs 5 |
| 7 | Leaders per partition range | G5 | needs 2 and 5 |

## Reproducing the evidence

| Check | Command | Result on 2026-12-23 |
|---|---|---|
| Unit and integration tests | `ctest --test-dir build -j4` | 301 of 301 |
| Memory errors and leaks, all tests | AddressSanitizer and UndefinedBehaviorSanitizer, see [TESTING.md](TESTING.md) | 301 of 301, nothing reported |
| Replacing all replicas under load | `rstratix-repltest --scenario membership --rounds 20` | 9 of 9 runs: 180 replacements, 135 leader kills, 4.1 M messages and 83 k jobs: none lost or doubled, copies equal. Longest pause for a publisher 2.0 to 3.5 s |
| Replicated stream, three machines | `rstratix-repltest --scenario stream --remote ... --faults kill,power,partition` | 27 leader faults, 3,543,280 messages: none lost or doubled, copies equal |
| Replacing replicas, four machines | `rstratix-repltest --scenario membership --remote ... --rounds 12 --preload 512` | 12 of 12 rounds, 9 leader faults: none lost or doubled, copies equal, longest pause 5.6 s |
| Replacing replicas, one machine, 4 GiB per copy | `rstratix-repltest --scenario membership --rounds 20 --preload 4096` | 20 of 20 rounds, 15 leader kills, 4,547,660 messages and 142,976 jobs: none lost or doubled, copies equal, longest pause 3.2 s, slowest round 125 s |
| Connectors, three local nodes | file → stream → HTTP receiver that fails 4 % of the requests; connector and nodes killed (test programs not in the repository) | 1,034 kills, 236,860 lines: all stored once and in order, all received; 6,662 received again with the same id |
| Windows, three local nodes | two programs run the same processor; programs and nodes killed | 705 and 88 kills, 186,828 messages, 146,011 results: none missing, wrong or doubled | |
| A flooding tenant | `rstratix-scaletest --scenario tenants` | p99 of the other tenant +0.9 % with a limit, +447 % without |
| Kafka's own tools | `KAFKA_HOME=... tools/kafka-interop.sh` | 25 of 25 |
| Kafka transactions while the server is killed | external Java program, not in the repository | 5 kills, 10,786 transactions: none lost, doubled or partial |
| Exactly-once on three nodes while a random one is killed every 4 to 6 s | the same program: consume, write to two topics, commit offsets; every 7th transaction aborted | 3 runs, 24 kills, 148,703 records in 2,998 commits: none lost, doubled, partial or left over |
| Kafka producer, one client, 100-byte records | `kafka-producer-perf-test.sh`, defaults but `linger.ms=5`, `batch.size=65536` | 374k to 430k records/s on a busy machine; indicative only |

Deployment, upgrades and recovery: [INSTALL.md](INSTALL.md), [OPERATIONS.md](OPERATIONS.md).
