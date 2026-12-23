# Production readiness

Audience: people deciding whether to run RStratix, and engineers choosing what to build next.
State of the code on 2026-12-23 (0.17, unreleased). [FEATURE-AUDIT.md](FEATURE-AUDIT.md)
has the feature-by-feature evidence.

## Verdict

**Not ready to be the only copy of data you cannot lose.** Two things stand in the way:

1. **No long run has passed.** Both 24-hour soaks failed, on 0.6.0. The cause was changed in
   0.7.0, and neither has been repeated ([reliability.md](benchmarks/reliability.md)).
2. **Replicated streams, and changing a cluster's replicas, have been tested on one host
   only**, not on separate machines.

Suitable today: development, evaluation, and single-node or three-node use where the data can
be produced again or is backed up.

| Use | Assessment |
|---|---|
| Single node, durable streams and queues | Crash recovery is tested with SIGKILL and full disks. Needs a passed soak |
| Three nodes, replicated queues | Tested on three machines with kills, partitions and power loss (0.14). Needs a passed soak |
| Three nodes, replicated streams | Tested on one host. Needs separate machines, then as above |
| Kafka clients, single node | Tested with Kafka 4.4's tools and Java client. Other client libraries are untested |
| Kafka transactions | Single node only; atomic across SIGKILL of the server. Refused in a cluster |
| Exactly-once processing | Shown for consume-transform-produce with Kafka's Java client on one node. Not claimed for clusters |

## Classification

- **Verified**: implemented, with automated tests that include failures.
- **Lightly tested**: implemented, but a named kind of test is missing.
- **Partial**: part of it exists. **Missing**: nothing in the code.
- **Limited by design**: the present architecture excludes it.

| Area | Class | Detail |
|---|---|---|
| Streams, queues, exchanges, consumer groups (one node) | Verified | crash, corruption and disk-full tests |
| Queue replication | Verified | three machines |
| Stream replication | Lightly tested | not on separate machines |
| Leader and replica placement per partition | Limited by design | one Raft group per stream: its partitions share a leader and a replica set |
| Adding, removing and replacing replicas | Lightly tested | under load with leader kills, on one host. Replacing a dead machine is a command, not automatic |
| Kafka protocol | Lightly tested | Java client and tools only; throughput measured only on a busy machine |
| Kafka SCRAM and PLAIN logins | Verified | unit tests and `tools/kafka-interop.sh` |
| Transactions, one node | Verified | SIGKILL during commit |
| Transactions, cluster | Missing | refused with an error |
| Overload control: CPU, memory, disk space, descriptors | Verified | |
| Overload control: disk latency, replica lag | Lightly tested | disk latency tested with injected values; replica lag not tested with a slow replica |
| Adaptive prefetch, dynamic batching | Missing | fixed prefetch with a byte budget |
| Tenant quotas | Partial | connections, consumers, storage, message size and publish rate; no memory or delivery-rate quota |
| Metrics, alerts, p50 to p99.99 | Verified | quantiles are bucket bounds, at most 25 % too high |
| Trace export (OTLP) | Lightly tested | requests and publishes; tested against a stub, not a real collector. No delivery or replication spans |
| Backup, verify, restore | Verified | node stopped; no online or incremental backup |
| Tiered storage | Missing | |
| Stream processing | Partial | stateless pipelines; no windows, joins or state |
| Connector framework | Missing | |
| Runtime CPU selection | Partial | CRC-32C only |
| NUMA placement, `io_uring`, `O_DIRECT` | Missing | |
| Endurance | Missing | no passed 24-hour run |

## Gap report

Ordered by risk to a user's data and service, highest first.

### G1. No passed endurance run

- **Impact:** slow leaks, fragmentation and disk growth would show first in production.
- **Cause:** the failed runs shared a machine whose memory other programs used up, and the
  broker then refused publishes. That rule has changed; nobody has repeated the runs.
- **Depends on:** a machine that is idle for 24 hours.
- **Plan and tests:** `rstratix-scaletest --scenario soak` and `rstratix-chaostest soak`,
  with a kill every 10 minutes.
- **Accepted when:** 24 hours each; no acknowledged message lost; no publish refused; memory
  in the last 6 hours within 5 % of hours 2 to 8.

### G2. Replicas fixed at start: closed on one host

- **Done:** `rsxctl replicas add / remove` ([REPLICATION.md](REPLICATION.md#add-remove-and-replace-replicas)).
- **Accepted when:** 3 to 4 to 3 replicas under load, 20 times, with leader kills: nothing
  acknowledged lost, and equal copies. **Met on 2026-12-23** in 9 of 9 runs
  ([evidence](#reproducing-the-evidence)).
- **Found and fixed on the way:**
  - A replica copying under a high write rate could need one snapshot after another without
    end, because the leader dropped its log too early. This also affected a plain restart.
  - A node restarted with an unfinished queue copy, whose known replicas were all gone,
    blocked for ever and could not be stopped.
- **Open:** the same on separate machines (with G3).

### G3. Replicated streams not tested on separate machines

- **Impact:** latency, failover time and partition behaviour are unknown for real networks.
- **Cause:** the three-machine run predates stream replication.
- **Depends on:** three machines.
- **Plan and tests:** `rstratix-chaostest --remote` extended to streams: leader kill,
  isolated leader, power loss.
- **Accepted when:** no acknowledged record lost, equal copies, and writes resume within 5 s.

### G4. No transactions in a cluster

- **Impact:** exactly-once pipelines cannot survive the loss of a machine.
- **Cause:** a transaction is one log record on one node; streams on different Raft groups
  have no common commit.
- **Depends on:** G2, for a movable coordinator.
- **Plan:** coordinator state in a replicated stream, commit markers in every group, and
  `read_committed` readers that stop at the oldest open transaction.
- **Tests:** kill the coordinator, a participant and the client between every two steps.
- **Accepted when:** the crash test used for one node passes on three with leader kills.

### G5. One leader for all partitions of a stream

- **Impact:** a busy stream cannot use more than one machine for writes.
- **Cause:** chosen so that a batch across partitions is atomic.
- **Depends on:** G2 and G4 (cross-partition atomicity then needs markers).
- **Plan:** optional groups per partition range, a placement controller, leader balancing.
- **Accepted when:** write throughput of a 12-partition stream on three machines is at least
  twice that of one leader.

### G6. Overload control is incomplete

- **Impact:** one tenant can still use most of the memory; consumers with a too large
  prefetch hold work others could do.
- **Depends on:** nothing.
- **Plan:** memory and delivery-rate quotas per tenant; prefetch adapted to the time between
  delivery and acknowledgement.
- **Accepted when:** with one tenant at 10 times its quota, the others' p99 rises by less
  than 20 %.

### G7. No tiered storage

- **Impact:** retention is limited by local disks.
- **Cause:** the storage interface exists, but sealed segments cannot live elsewhere.
- **Depends on:** nothing on one node; G2 for clusters.
- **Plan:** move sealed segments to a second directory first (warm), then to an
  S3-compatible store (cold), with checksums and a read cache.
- **Tests:** kill during every step of a move; a missing or damaged remote object.
- **Accepted when:** every offset stays readable through the moves, and no segment is deleted
  locally before its copy has been verified.

### G8. No stateful stream processing, no connectors

- **Impact:** such jobs need an external engine; Kafka Streams and Connect are untested.
- **Depends on:** G4 for exactly-once state.
- **Plan:** a connector interface outside the core with a file source and an HTTP sink first;
  then keyed state on compacted streams, windows and joins.
- **Accepted when:** results equal a batch computation over the same input after 100 random
  kills.

### G9. Little use of the hardware beyond CRC-32C

- **Impact:** performance only.
- **Plan:** measure first; add a variant only where a benchmark gains at least 10 %.

## Roadmap

| Order | Work | Gaps | Why here |
|---|---|---|---|
| 1 | 24-hour soaks; streams on three machines | G1, G3 | no new code, largest unknown |
| 2 | Dynamic membership: **done** | G2 | the cluster work below needs it |
| 3 | Tenant memory and delivery quotas, adaptive prefetch | G6 | independent |
| 4 | Warm tier on a second volume, then object storage | G7 | independent |
| 5 | Replicated transactions | G4 | needs 2 |
| 6 | Connector interface, stateful processing | G8 | exactly-once state needs 5 |
| 7 | Leaders per partition range | G5 | needs 2 and 5 |

## Reproducing the evidence

| Check | Command | Result on 2026-12-23 |
|---|---|---|
| Unit and integration tests | `ctest --test-dir build -j4` | 267 of 267 |
| Memory errors and leaks, all tests | AddressSanitizer and UndefinedBehaviorSanitizer, see [TESTING.md](TESTING.md) | 267 of 267, nothing reported |
| Replacing all replicas under load | `rstratix-repltest --scenario membership --rounds 20` | 9 of 9 runs: 180 replacements, 135 leader kills, 4.1 M messages and 83 k jobs: none lost or doubled, copies equal. Longest pause for a publisher 2.0 to 3.5 s |
| Kafka's own tools | `KAFKA_HOME=... tools/kafka-interop.sh` | 25 of 25 |
| Kafka transactions while the server is killed | external Java program, not in the repository | 5 kills, 10,786 transactions: none lost, doubled or partial |
| Kafka producer, one client, 100-byte records | `kafka-producer-perf-test.sh`, defaults but `linger.ms=5`, `batch.size=65536` | 374k to 430k records/s on a busy machine; indicative only |

Deployment, upgrades and recovery: [INSTALL.md](INSTALL.md), [OPERATIONS.md](OPERATIONS.md).
