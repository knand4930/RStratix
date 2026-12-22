# Replicated queues: throughput, failover and resynchronization

Audience: engineers evaluating RStratix replication. Every number below was measured with
`rstratix-repltest`, which starts three real `rstratixd` processes, on 2026-12-02, with
RStratix **0.5.0** (commit `2d450d9`).

> **Version.** Not re-measured on one host since 0.5.0. The Raft and replication code was
> unchanged up to 0.13.0. 0.14.0 detects dead links faster, checks quorum on every tick
> and fixes acks with `multiple`; it was measured on three machines
> ([multi-node-aws.md](multi-node-aws.md)). The queue path that the replicas apply has changed: sharded queues (0.5.0),
> per-consumer byte budgets (0.6.0) and copy-free large payloads (0.7.0). Cache keys
> (0.10.0, 0.11.0) are not replicated. The 0.6.0 failover and resync runs in
> [reliability.md](reliability.md#distributed-cluster) passed the same checks: no loss, no
> confirmed ack returned, equal copies. Their timings differ (failover 573 ms, a 10M resync
> in 17.9 s) because they ran on a busier host alongside two soaks.

**Read this first.**

- All three replicas ran on **one machine** (i7-12700F, 20 threads, one shared NVMe ext4
  disk), talking over loopback.
- This proves the replication logic: no acknowledged loss, no split brain, correct resync.
- It is **not** proof of host-level high availability: a real deployment loses a whole
  machine, its network or its disk. That was measured separately on three AWS machines:
  [multi-node-aws.md](multi-node-aws.md).
- Sharing one disk also makes commit latency worse than on separate machines, because the
  three replicas' fsyncs queue behind each other.

Settings: heartbeat 50 ms, election timeout 10 ticks, Raft log fdatasync on
(`replication_fsync = true`), queue `fsync` every 50 ms, 64-byte jobs.

## Throughput and commit latency

```bash
rstratix-repltest --daemon /usr/bin/rstratixd --data /var/tmp/rsx-repl --seconds 10
```

| | Result |
|---|---|
| Batched publishing through the leader, majority-acknowledged | 308k–329k jobs/s |
| With mutual TLS between replicas | 265k jobs/s |
| One publish at a time: commit latency p50 / p99 | 6.4–6.5 ms / 11.4 ms |
| Draining with batched acks (each batch committed through Raft) | 80k jobs/s |

The fdatasync on this disk takes about 3.5 ms. Two changes cut the p50 commit latency
from 15.4 ms to 6.5 ms:

- The leader sends entries to followers before its own fsync, so the writes run in
  parallel.
- A commit-index change is written without an extra fsync.

## Failover, rejoin and quorum loss

The same run continues with producers and a confirming consumer. Then:

1. The leader is killed with SIGKILL during traffic.
2. The killed node is restarted.
3. Two of the three nodes are killed.
4. They are restarted.

| Check | Result (five runs, one over mutual TLS) |
|---|---|
| Publishing resumes after the leader's SIGKILL | 0.77–1.37 s |
| All three copies converge after the killed node restarts | 1.8–2.2 s |
| Two of three nodes down | writes refused (no majority); no split brain |
| Writes resume once a majority is back | 0.7–0.8 s |
| Acknowledged publishes lost | 0 |
| Jobs whose ack was confirmed and came back | 0 |
| Replica depths equal at the end | yes |

After a failover, jobs that were in flight on the old leader are delivered again
(at-least-once). Retry counts are replicated, so they continue from the right value.

## Resynchronizing a replica with a large backlog

```bash
rstratix-repltest --daemon /usr/bin/rstratixd --data /var/tmp/rsx-resync --scenario resync --backlog 10000000 --wipe 1
```

What the scenario does:

1. A follower is killed.
2. A backlog is published.
3. A third of the first 60,000 jobs is acked. The other 40,000 get a retry, because the
   consumer leaves without acking them.
4. Optionally, the follower's data directory is deleted (`--wipe 1`, a replaced disk).
5. The follower restarts behind the leader's compacted log and resynchronizes in chunks.
6. Leadership is then moved to it (`replication.transfer`), and its copy is drained and
   checked job by job.

| Backlog | Follower disk | Resync time | Leader publish p50 / max during the resync | Drained from the resynced replica | Acked jobs returned | Retry counts kept |
|---|---|---|---|---|---|---|
| 20,000 | wiped | 0.55–0.70 s (3 runs) | – | exact (13,354–13,361) | 0 | all |
| 1,000,000 | kept | 2.1 s | 6.6 / 14.8 ms | 980,079 of 980,079 | 0 | 40,000 / 40,000 |
| 1,000,000 | wiped | 2.8 s | 7.0 / 20.6 ms | 980,103 of 980,103 | 0 | 40,000 / 40,000 |
| 10,000,000 | wiped | 7.6 s | 6.8 / 63.6 ms | 9,980,273 of 9,980,273 | 0 | 40,000 / 40,000 |
| 100,000,000 | wiped | 90–113 s (2 runs) | 10.0–11.9 / 412–610 ms | 99,982,518 of 99,982,518 | 0 | 40,000 / 40,000 |

**100M jobs.** The wiped follower rebuilt 100 million jobs (about 26 GB of queue data per
replica) without either side holding the backlog in memory, while the leader kept
serving. After leadership moved to it, every expected job was drained from its copy
exactly once.

An earlier run stopped its final drain after 1.84M jobs. The test loop had treated a
temporary empty read (the replica refilling its memory window) as the end of the queue.
The loop was fixed, and the rerun above passed every check.

**How the resync works.**

- A queue's Raft snapshot is a manifest (the source replica and the next sequence), not
  the data.
- The lagging replica pulls the state in chunks of at most 4 MiB from any up-to-date
  replica, over the authenticated (optionally TLS) replication connection.
- For sequences it already stores, only the unsettled sequence numbers travel, not the
  payloads.
- Neither side ever holds the backlog in memory.

A replica that lost its disk:

- stays out of elections until it has caught up to the leader's commit index;
- is repaired from its real log position: its heartbeat responses report its last log
  index.

## Reproduce

```bash
rstratix-repltest --daemon /usr/bin/rstratixd --data DIR [--seconds 10] [--pki DIR]
rstratix-repltest --daemon /usr/bin/rstratixd --data DIR --scenario resync --backlog N [--wipe 1] [--snapshot-every 2000]
```

`--pki` expects `ca.pem` and `node<N>.pem` / `node<N>.key` with CN `rstratix-node-<N>`.
The tool prints one `RESULT` JSON line and exits non-zero if any check failed.
