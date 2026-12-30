# Three separate machines: replication, failover and cluster tests on AWS

Audience: engineers deciding whether RStratix replicated queues survive the loss of a real
machine, and operators setting up a cluster.

Earlier replication results ([replication.md](replication.md),
[reliability.md](reliability.md#distributed-cluster)) ran three processes on one host.
This report runs them on **three separate virtual machines in three availability zones**.
The network is real, each node has its own disk, and whole machines lose power.

Measured on 2026-12-22 with two builds:

- **0.13.0**: the release from the PPA.
- **0.14.0**: 0.13.0 plus the fixes listed under
  [Problems found and fixed](#problems-found-and-fixed). The tests ran this code before
  it was given the version number 0.14.0.

## Summary

- **Nothing was lost.**
  - 46 repeated failure runs: leader isolated, minority split, every link cut, power loss
    of the leader's machine, power loss of a follower's machine, leader SIGKILL during acks.
  - Plus single runs with mutual TLS, a 1M-job resynchronization of a wiped replica, and a
    30-minute soak.
  - No acknowledged publish was lost, no confirmed ack was delivered again, and the three
    replicas ended identical every time.
- **Six problems were found and fixed in 0.14.0.** The most serious: on replicated queues, acking
  with `multiple = true` settled only one job. The others came back after `ack_wait`.
- **Recovery after network faults is faster in 0.14.0 than in 0.13.0.** Median time until writes
  resume on the majority:
  - Leader isolated: 2.0 s → 1.6 s.
  - Minority split: 4.5 s → 1.5 s.
  - Network healed: 1.5 s → 0.5 s.
- **Throughput across zones:**
  - 395k–514k majority-acknowledged publishes/s in batches.
  - One publish at a time: p50 4.3–5.6 ms, p99 5–6 ms.
  - Mutual TLS: 374k/s.
- **Control plane:** the cluster checks passed 19/19. Membership, token replication,
  forwarding, drain, failure detection and rejoin all work across machines.

## Setup

| | |
|---|---|
| Region | AWS ap-northeast-1, one node per zone (1a, 1c, 1d) |
| Nodes | 3 × m7a.medium (1 vCPU, 4 GiB), Ubuntu 24.04, 40 GB gp3 disk each |
| Client | c7i.large (2 vCPU) in zone 1a, Ubuntu 26.04, running `rstratix-chaostest` |
| Network | round trip between nodes about 1.7 ms across zones |
| Install | `ppa:knand4930/rstratix`: `rstratix`, `rstratix-cluster-tools`, `rstratix-logging`, `rstratix-monitoring`; systemd unit, data in `/var/lib/rstratix` |
| Replication | `replicas: 3`, heartbeat 100 ms, election timeout 10 ticks, Raft log fdatasync on (defaults) |

These nodes are small. Absolute throughput is bounded by one vCPU per node and gp3 disk
latency. Compare runs with each other, not with the single-host numbers.

The test setup is a set of local scripts, kept outside this repository because it holds
cloud credentials and state:

- Terraform: creates the VPC, the nodes and the client.
- A first-boot script: installs the packages from the PPA and writes the cluster
  configuration ([REPLICATION.md](../REPLICATION.md#configure-three-nodes)).
- `cluster-test.sh`: the control-plane checks, with `curl` and `jq` against port 7480.
- Wrappers around `rstratix-chaostest --remote`: repeat the failure scenarios, alternate
  two daemon builds, and switch the replicas to mutual TLS with a rolling restart.

`rstratix-chaostest` itself ships in `rstratix-cluster-tools`, so the failure tests can be
rerun against any three installed nodes.

Every machine of this report was destroyed after the measurements.

### How the failures are made

`rstratix-chaostest --remote 1=host1,2=host2,3=host3 --ssh "ssh {host}"` drives installed
nodes over ssh instead of starting local processes. Every run uses a new queue.

| Failure | How |
|---|---|
| Network partition | iptables `DROP` on the Raft port (7490), both directions, in a dedicated chain `RSXCHAOS` |
| Power loss | `echo b > /proc/sysrq-trigger`: immediate reboot, no sync, unsynced page cache lost |
| Process crash | `systemctl kill -s SIGKILL rstratix` |
| Disk loss | stop the node, erase `/var/lib/rstratix`, start it |

## Failure recovery: 0.13.0 against 0.14.0

Five runs of each scenario on each build, plus eight more leader-SIGKILL runs per build
(46 runs). Medians, with ranges in brackets.
Times are in milliseconds from the failure to the first write the client sees
acknowledged.

| Scenario | 0.13.0 | 0.14.0 |
|---|---|---|
| Leader isolated from both peers: majority resumes writes | 2010 [1994–2024] | **1622** [1205–1946] |
| The isolated old leader accepts a write | never | never |
| Minority of one cut off: majority resumes writes | 4498 [4476–4745] | **1501** [1084–1655] |
| Every link cut: writes refused everywhere | yes | yes |
| Links healed: writes resume | 1477 [1433–1841] | **474** [126–1094] |
| Leader's machine loses power: longest pause in acknowledged writes | 2538 [2511–2557] | **2517** [2493–2542] |
| Follower's machine loses power: longest pause | 11 [10–12] | 11 [9–16] |
| Crashed machine back and serving | 15.3 s [14.6–16.8] | 14.1 s [13.9–15.9] |
| Leader SIGKILL during acks: new leader (13 runs each) | 1538 [1069–1663] | 1584 [1069–1661] |
| Lost / confirmed acks returned / replicas identical | 0 / 0 / 23 of 23 | 0 / 0 / 23 of 23 |

The leader-SIGKILL time is the same on both builds. It is the randomized election timeout
(1–2 s) and none of the fixes touches it. The first five runs per build suggested a
difference (1214 against 1599 ms). Eight more runs per build, alternating the two daemons
on the same nodes, gave the same spread for both.

What the numbers mean:

- **Minority split went from 4.5 s to 1.5 s.**
  - The leader keeps one peer and loses the other. The cut-off follower times out and
    campaigns, and pre-vote correctly refuses it.
  - In 0.13.0, the leader's links to the cut-off peer waited on kernel TCP
    retransmission (exponential backoff), and its reconnect backoff grew to 2 s. Writes
    needing a fresh path waited for both.
  - Dead links are now detected within about 2 s (`TCP_USER_TIMEOUT`, keepalive), and
    reconnects back off to at most 500 ms.
- **Leader isolation went from 2.0 s to 1.6 s.**
  - The old leader now checks quorum on every tick instead of once per election timeout.
    It steps down within one election timeout of losing its peers, not up to two.
  - It refused writes in both builds: Raft never let it commit. The change makes it give
    up leadership, and point clients elsewhere, sooner.
- **Power loss of the leader's machine costs about 2.5 s.**
  - That is one election timeout (1–2 s), plus the client noticing the dead server and
    finding the new leader.
  - The client now detects a dead server within `dead_peer_timeout` (2 s by default).
    Before, it waited for its request timeout, 10 s by default.
  - Losing a follower's machine is invisible to writers: an 11 ms pause.
- **The power-loss runs lose the page cache.**
  - The leader's machine was writing when it lost power. It came back and rejoined as a
    follower.
  - No acknowledged write was missing from the surviving replicas or from the restarted
    one: the Raft log is fdatasync'ed before a publish is acknowledged.

The raw results (one JSON line per run) are kept with the local test scripts, not in
this repository.

## Throughput and latency across zones

`rstratix-chaostest --scenario bench`: 200,000 batched publishes, then 1,000 single
publishes, then consume and ack everything. 64-byte jobs, three replicas, majority
acknowledgement.

| Measure | Plain (3 runs) | Mutual TLS |
|---|---|---|
| Batched publish | 395k–514k /s | 374k /s |
| One publish at a time p50 / p99 / p99.9 | 4.3–5.6 / 4.9–6.2 / 5.6–9.2 ms | 4.7 / 5.1 / 6.8 ms |
| Consume + ack | 171k–209k /s | 160k /s |

- Single-publish latency is two zone crossings (client → leader, leader → nearest
  follower and back) plus an fdatasync on gp3.
- On one host with a shared NVMe disk it was 6.5 ms p50. Separate disks beat the shared
  disk even with the network in between.

## Resynchronizing a wiped replica

`--scenario resync --backlog 1000000`:

1. Stop a follower.
2. Publish 1M jobs to the other two.
3. Erase the follower's data directory and start it.
4. Keep publishing during the catch-up.

| Measure | Run 1 | Run 2 |
|---|---|---|
| Backlog published to two replicas | 1M at about 396k/s | 1M at about 396k/s |
| Wiped replica caught up (1M jobs over the network) | 2.8 s | 3.5 s |
| Leader publish p50 / p99 during the catch-up | 4.9 / 6.1 ms | 5.8 / 12.0 ms |
| Drained exactly, duplicates | yes, 0 | yes, 0 |

The wiped replica did not vote until it was caught up. Leader latency barely moved while
it caught up.

## Mutual TLS between replicas

`enable-tls.sh on` creates a cluster CA and one certificate per node (CN
`rstratix-node-N`, checked with `replication_tls_cn_prefix`), then restarts the nodes one
at a time.

| Check (0.14.0, TLS on) | Result |
|---|---|
| `replication.status` | `transport.tls = true` on every node |
| Leader isolated / minority split / healed: writes resume | 1947 / 1039 / 198 ms, replicas identical |
| Leader / follower machine power loss: longest write pause | 2513 / 19 ms |
| Lost / confirmed acks returned | 0 / 0 |

About `tls_failures`:

- `tls_failures` counts handshakes that did not complete. It rises while a peer is down or
  rebooting: the TCP connect succeeds, but the peer never finishes the handshake.
- After the power-loss run, only the node that was never rebooted showed a count (10).
- No certificate-name mismatch was logged.

## Soak

`--scenario soak --minutes 30` on 0.14.0 with mutual TLS. Two producers and
three consumers run throughout; about 10 % of deliveries are nacked and retried. A
follower is SIGKILLed every 5 minutes and the leader every 15 minutes.

| Measure | Result |
|---|---|
| Kills | 4 followers, 2 leaders (leadership moved 2 → 1 → 3) |
| Published and acknowledged / acks confirmed | 451,353 / 451,350 (the last few were still queued when the test stopped) |
| Lost / confirmed acks returned | 0 / 0 |
| Nacks and redeliveries | 50,249 / 50,250 (retries, as intended) |
| Publish errors | 4, all during the two leader kills |
| Worst minute's publish p99 | 14 ms (p50 about 7.5 ms at this rate) |
| Memory per node | flat at 820–840 MiB for 30 minutes |
| Replicas at the end | identical: `held=0 next_seq=451356` |

- The 820–840 MiB is the state of every earlier test queue, which stayed on the nodes. A
  restarted node goes back to the same size once it has reloaded that state, so it is
  not a leak.
- `max_replication_lag` peaked in the minute of each kill, while the killed replica
  caught up, and was 0 again at the next one-minute sample. The last kill fell in the
  final minute, so it has no later sample.

## Cluster control plane

The `cluster-test.sh` script runs 19 checks against the three nodes' HTTP API (port
7480), signed with a bootstrap token. All 19 passed on 0.14.0, first without TLS
and again with mutual TLS at the end of the tests:

| Check | Result |
|---|---|
| Three alive members seen from every node; one agreed coordinator | pass |
| Token created on node 1 is accepted by nodes 2 and 3 | pass, replicated in 1.06 s |
| Request forwarded by node 1 to node 2; unknown node → 404 | pass |
| Node-scoped token: allowed on its node (200), refused elsewhere (403) | pass |
| Drain and undrain node 2 through node 1 | pass |
| Log query fans out to every node | pass |
| Token revoked on node 2 is refused by node 1 | pass, 1.03 s |
| Unsigned internal RPC refused (401) | pass |
| Node 3 stopped: marked dead, node-down alert raised, forwarding to it → 503 | pass, detected in 14.8 s |
| Node 3 restarted: alive again, tokens still valid, events recorded | pass, rejoined in 1.0 s (5.6 s in the final run, when the node held every earlier test queue) |

Failure detection takes about 15 s because of `dead_after_ms` (default 15 s). Lower it for
faster alerts. Replicated queues do not wait for it: Raft fails over in seconds.

## Problems found and fixed

Each problem below was found by these tests and is fixed in 0.14.0.

1. **Acking with `multiple = true` on a replicated queue settled only the named job.**
   - What happened: the server replicated a settle for the one tag only. The other jobs
     the consumer had acked stayed in flight on every replica and were redelivered after
     `ack_wait`.
   - How it showed: after a full drain, 196,406 jobs remained held.
   - Fix: the leader expands the ack to every in-flight job of that consumer up to the tag
     (`Queue::ack_range`) and replicates that list.
   - Test: `queue/ack_range`. After the fix, `held = 0` on every replica after every run.
2. **A Raft link to a machine that vanished stayed "connected" for a long time.**
   - What happened: kernel TCP retransmission backoff kept the dead link open, and the
     reconnect backoff grew to 2 s.
   - Fix: Raft sockets now use keepalive (2 s idle, 1 s interval, 2 probes) and
     `TCP_USER_TIMEOUT` = 2 s on outbound links. Reconnect backoff is capped at 500 ms.
   - Effect: minority split 4.5 s → 1.5 s, healed partition 1.5 s → 0.5 s.
3. **An isolated leader checked quorum only once per election timeout.** It could take up
   to two timeouts to step down. It now tracks how long each peer has been silent and
   checks on every tick.
4. **The client's connect ignored `connect_timeout`.**
   - What happened: a connect to a powered-off machine blocked until the kernel gave up,
     more than 2 minutes.
   - Fix: the connect is now bounded by `connect_timeout`.
   - Test: `integration/client: connect to an unreachable host ends within connect_timeout`.
5. **The client did not notice a server whose machine died.** A request waited for the
   full request timeout. New `Options::dead_peer_timeout` (default 2 s) sets keepalive and
   `TCP_USER_TIMEOUT` on client connections.
6. **A cluster with the HTTP listener on loopback failed silently.**
   - What happened: the packaged configuration binds HTTP (7480) to 127.0.0.1, so peers
     could not reach the control plane. The cluster never formed and nothing said why.
   - Fix: config validation now warns when `cluster_seeds` or `advertise_url` names
     another host while the internal listener is on loopback.

The test tool had bugs too:

- `rstratix-chaostest` read a `depth` field that the queue stats do not have. Its "replica
  depths equal" check therefore compared zeros.
- It now compares the replicated state on each replica: jobs held and next sequence.
  Every run in this report passed that stricter check.
- Earlier results that reported `final_depths_equal` did not really verify the depths.

## Not covered

- **Membership changes** in the 0.14 runs. Covered [below](#replicated-streams-and-replica-changes-0170) since 0.17.
- **Five nodes across machines:** the account's vCPU quota allowed three nodes.
- **Larger instances and sustained high load:** the nodes had one vCPU each.
- **Ubuntu 26.04 nodes:**
  - The test instances ran 24.04. On 26.04, c7i/m7a instances use the `amd64v3` apt
    architecture, and the PPA currently builds only `amd64`, so apt finds no package.
  - Enable `amd64v3` in the PPA's processor list to fix it.

## Replicated streams and replica changes (0.17.0)

2026-12-23, `rstratix-repltest --remote`, Ubuntu 24.04, one machine per replica, three
availability zones in the same region. Three kinds of fault, each aimed at the current leader:

- **kill:** SIGKILL of the server; systemd starts it again.
- **partition:** a firewall rule cuts the machine off from the other replicas, then is lifted.
- **power:** the kernel is rebooted at once, without a sync, so the page cache is lost.

**A replicated stream under faults.** Producers wait for each answer; afterwards every copy
is read back and compared.

| | |
|---|---|
| Faults | 27: 9 of each kind |
| Messages acknowledged | 3,543,280 (8,186/s) |
| Lost / doubled | 0 / 0 |
| The three copies | equal |

| Fault | Pause in acknowledged writes, median | Longest |
|---|---|---|
| kill | 1.31 s | 1.59 s |
| partition | 1.06 s | 2.06 s |
| power | 2.52 s | 3.06 s |

**Replacing replicas under load.** Four machines, three replicas. In each round the spare
joins empty and the oldest leaves.

| Data copied to each new replica | Rounds | Leader faults | Lost / doubled | Copies | Slowest round | Longest pause |
|---|---|---|---|---|---|---|
| 512 MiB | 12 of 12 | 9 | 0 / 0 (661,580 messages, 11,622 jobs) | equal | 16.0 s | 5.6 s |
| 4 GiB | **stopped after 10 of 30** | | not checked: the run ended early | | 76 s | |

The 4 GiB run stopped because the test's client used a connection to a machine that had just
lost power, and gave up on `replicas.add`. The servers were healthy. `ClusterClient` now
repeats `replicas.add` and `replicas.remove`, which is safe because repeating them changes
nothing. It was then repeated on **one** machine, with
kills only: 20 of 20 rounds, 15 leader kills, 4,547,660 messages and 142,976 jobs, none lost or
doubled, copies equal, longest pause 3.2 s. Repeated on separate machines on 2026-12-24: [below](#several-leaders-transactions-kafka-and-connectors-under-faults-0170).

**Found and fixed:** after a power loss, a node could be left with an empty `FORMAT` file and
refuse to start. Small state files are now written to a temporary file, synced, renamed, and
their directory synced. A node that finds an empty `FORMAT` from an older version starts
with a warning.

## Several leaders, transactions, Kafka and connectors under faults (0.17.0)

2026-12-24. Three m7a.medium (1 vCPU, 4 GB, gp3 disk with 125 MB/s), Ubuntu 24.04, one per
availability zone, and a fourth machine for the clients. About every 6 s one node, chosen at
random (in the first two rows: the leader), is killed, cut off from the network for some
seconds, or loses power.

| Test | Faults | Work | Lost | Doubled or partial |
|---|---|---|---|---|
| Stream with 6 leaders | 17 | 2,755,520 messages | 0 | 0 |
| `publish_txn` over two streams and a queue | 20 | 28,801 transactions, 115,204 messages | 0 | 0 |
| Kafka transactions: consume, write, commit offsets; one leader per topic | 24, and 14 worker restarts | 238,921 records, 13,328 commits, 2,219 aborts | 0 | 0 |
| The same with `kafka_topic_leaders=3` | 19, and 10 worker restarts | 238,901 records, 11,811 commits, 1,966 aborts | 0 | 0 |
| Kafka Streams 4.4, `exactly_once_v2` | 18, and 30 instance restarts | 71,600 records, 71,600 results | 0 | 0 |
| File source to HTTP sink | 15, and 197 connector kills | 47,900 lines | 0 | 26 sent again with the same id, as documented |
| Windows, two instances | 14, and 243 program kills | 166,864 messages, 130,189 results | 0 | 0 |

Longest pause in acknowledged writes: 4.0 s for the stream, 4.9 s for transactions, both after a
power loss.

### Replacing every replica with 4 GiB of data

Four machines of the same type; the stream has 6 leaders and starts with 4 GiB. In every round
an empty node joins and the oldest one is removed. In 15 rounds the leader was also killed, cut
off or lost power in the middle.

| Rounds | Leader faults | Messages | Jobs | Lost | Doubled | Slowest round | Longest pause in writes |
|---|---|---|---|---|---|---|---|
| 20 of 20 | 15 | 5,928,140 | 164,306 | 0 | 0 | 70.6 s | **18.5 s** |

The 18.5 s are too long and not explained yet: elsewhere on this page writes resume within 5 s.
A fault that comes while a new node is still copying leaves fewer nodes that can form a
majority, which is the first thing to look at.

### Write throughput with several leaders

**One leader is the fastest on these machines; the target of twice the throughput with several
is not met.** 12 partitions, 12 producer connections, batches of 500, up to 4 batches under way
on each, every write flushed to disk on two nodes before the answer. Messages per second:

| Payload | Leaders | Before | Zeros limited |
|---|---|---|---|
| 100 B | 1 | 456,000–476,000 | 465,000–467,000 |
| 100 B | 3 | 333,000–342,000 | **401,000–422,000** |
| 100 B | 6 | 316,000–319,000 | **378,000** |
| 1 KiB | 1 | 60,400–62,900 | not measured |
| 1 KiB | 3 | 59,800–61,200 | not measured |
| 1 KiB | 6 | 57,300–59,600 | not measured |

- **The disk is the limit, not the processor.** During the runs the disks wrote 150–175 MB/s and
  were busy all the time; the processors were 34–58 % busy. Each message is written twice on every
  node, to the Raft log and to the partition. More leaders do not add disk bandwidth.
- **Several leaders cost some.** Each has its own log, so there are more and smaller flushes.
  With `replication_fsync=false`, 1 and 3 leaders reach the same 551,000 messages/s.
- **Found and changed:** each log also writes zeros ahead of its end, which makes small flushes
  cheap ([ENGINEERING.md](../ENGINEERING.md#9-storage-and-processor-features-measured)). At
  full load those zeros took bandwidth from the data. They are now limited to 16 MiB/s per node
  ("Zeros limited"): on average +22 % with 3 leaders and +19 % with 6, no change with one. The latency of single
  messages did not change either (one at a time: 260/s, p50 3.8 ms; 24 at a time over 3
  leaders: 3,950/s, p50 6.0 ms).
- **When several leaders do help:** when the leader's processor or network is the limit rather
  than the disk. This was not measured here.

## The code for 0.18 on four machines (2026-12-29)

With the code of 0.18.0 before its release. The same kind of machines: three nodes (m7a.medium, one per zone), a fourth as a separate
broker or fourth replica, and one for the clients. Faults hit random nodes or, in the tests of
streams and transactions, the leader: kill, network cut, power loss.

### What is new in 0.18, under faults

At the same time: publishing over HTTP on every node, publishing through a shared exchange, federation
from the fourth machine into a replicated queue, workers over HTTP and WebSocket, and new tenants
and schemas all the time.

| Run | Faults | Messages confirmed | Lost | Came back after a confirmed ack | Tenants and schemas |
|---|---|---|---|---|---|
| 1, before the fixes below | 20 | 82,626 | **about 1,560** | 0 | **3 schemas lost, 1 id given twice** |
| 2 | 13 | 61,061 | 0 | 0 | 940, all on every node |
| 3 | 11 | 66,521 | 0 | 0 | 916, all on every node |

**Found and fixed:** for about a tenth of a second after its start, and while stopping, a node confirmed
messages to a shared exchange that it stored nowhere, and changes of tenants and schemas that only it had
([what it does now](../REPLICATION.md#while-a-node-starts-or-stops)). 0.17.0 has neither feature. A
node could also hang while stopping. The tests in one process had not shown any of this.

### Everything else again

| Test | Faults | Work | Lost or doubled | Longest pause in writes |
|---|---|---|---|---|
| Queue: leader cut off, minority split, all links cut | 3 | 8,749 messages | 0 | 1.9 s until a new leader |
| Queue: leader killed while acks are confirmed, 3 runs | 3 | 3 × 200,000 messages | 0 | 1.2–1.6 s until a new leader |
| Queue: power loss of the leader, then of another node | 2 | 27,276 messages | 0 | 2.5 s |
| Queue: a node with an empty disk copies 1 million jobs in 50.7 s | | 1,002,127 messages | 0 | none; p99 4.6 ms meanwhile |
| Stream, 1 leader | 7 | 1,683,120 messages | 0 | 3.0 s |
| Stream, 6 leaders | 8 | 1,153,380 messages | 0 | 3.8 s |
| `publish_txn` over two streams and a queue | 8 | 15,289 transactions | 0 | 2.6 s |
| Every replica replaced in turn, 8 rounds, 256 MiB each | 6 | 916,840 messages, 18,673 jobs | 0 | 2.5 s |
| **Upgrade from 0.17.0 while in use**, one node after the other | 3 restarts | 54,470 messages | 0 | not measured; 4 publishes failed and were reported |

Speed of a queue: 465,000 messages/s published in batches; one at a time p50 2.8 ms, p99 3.4 ms;
336,000/s consumed and acknowledged. The control-plane checks passed 19 of 19.

**Not covered:** these runs take minutes. The 24-hour runs of 0.18.0 [passed](reliability.md#passed-0180) the day after.

## A dead machine replaced by itself, and a backup under load (0.19, 2026-12-30)

With the code of 0.19 before its release (`591a2ed`): three nodes and a spare (m7a.medium, all in one zone), a fifth
machine for the clients. All nodes had `replication_replace_after_ms = 60000`, the spare `replication_spare = true`.

Each run took about four minutes, with two publishers on a replicated queue, two on a replicated stream and one worker, about
1,700 messages a second together:

1. An online backup of one node.
2. A power cut of the machine that led the queue. Its service was switched off, so it never came back.
3. Nobody did anything. The spare had to take its place.
4. A second online backup, copied to the dead machine after it had started again, and restored there as a new cluster.
5. Every message read from both clusters and compared with a list of what had been confirmed, and when.

| | Result |
|---|---|
| Replaced without a command | 6 of 6 runs; the spare was a full member 65–70 s after the power cut, so 5–10 s after the limit |
| Confirmed messages missing after the replacement | 0 of 2,510,187 |
| Longest pause in writes | 2.5–3.5 s, from the power cut |
| Backups | 12 made, up to 161 MB in under a second; the second one of each run was verified, 6 of 6 intact |
| Restored from the second backup | 5 of 5: everything confirmed before the backup was there |
| Doubled or damaged messages | 0 in both clusters |

In one more run the restore could not be checked, and another one was not valid: the cloud provider took a machine back.

**Not covered:** more than 161 MB per node, so the time to copy a large replica to the spare and what that costs the running load; machines
in several zones; encrypted nodes.
