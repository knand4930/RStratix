# Replicated queues

Audience: operators running RStratix on three nodes who need queues to survive the loss of
a node.

A queue created with `"replicas": 3` is kept on every replica of the cluster. Raft decides
which node leads it:

- The leader serves the queue: publishes, consumers and acks go to it.
- A publish is acknowledged once a majority of nodes has written it.
- An ack is confirmed once a majority has recorded it.

When the leader fails, another replica takes over within about a second. It redelivers
the jobs that were in flight on the old leader, so delivery is at-least-once.

Streams are not replicated yet.

## Configure three nodes

Each node uses the same settings, except `replication_id`, `data_dir` and the addresses.

```ini
# /etc/rstratix/conf.d/60-replication.conf on node 1 (ids 2 and 3 on the others)
cluster_secret       = <the same long random secret on every node>
replication_id       = 1
replication_port     = 7490
replication_peers    = 1=10.0.0.1:7490,2=10.0.0.2:7490,3=10.0.0.3:7490
replication_clients  = 1=10.0.0.1:7420,2=10.0.0.2:7420,3=10.0.0.3:7420
tcp_host             = 0.0.0.0
```

| Setting | Meaning |
|---|---|
| `replication_id` | this node's id (1, 2, 3). `0` turns replication off |
| `replication_peers` | every replica's Raft listener, including this node |
| `replication_clients` | where clients reach each replica. Used in `not_leader` errors to point at the leader |
| `cluster_secret` | authenticates the Raft connections (HMAC). Required |
| `replication_tick_ms`, `replication_election_ticks` | heartbeat period (default 100 ms) and election timeout in ticks (default 10) |
| `replication_fsync` | `true` (default): the Raft log is fdatasync'ed before a write is acknowledged |

Port 7490 must be reachable between the nodes only. The transport authenticates each
connection but does not encrypt it, so run it on a private network or inside WireGuard.

## Create and use a replicated queue

```bash
rsxctl admin '{"op":"queue.create","config":{"name":"jobs","replicas":3}}'
rsxctl admin '{"op":"queue.info","name":"jobs"}'      # "replication": role, leader, leader_client
rsxctl admin '{"op":"replication.status"}'            # every group: term, commit, peers, lag
```

Send `queue.create` to any node; it is replicated through the cluster's metadata group.
Producers and consumers connect to the leader. Every other replica answers with an error
that names the leader:

```
not_leader: queue jobs is served by replica 2 at 10.0.0.2:7420
```

Clients retry against the address in that error.

## What is replicated

- Publishes, acks, and removals decided on the leader (expiry, dead-lettering,
  `max_deliveries`).
- Every node applies them in the same order, so sequence numbers (delivery tags) are the
  same on every replica.
- A replica that falls too far behind receives a snapshot: the unsettled jobs and the next
  sequence.

Limits in this release:

- **Overflow:** a full replicated queue refuses publishes (`reject_publish`), whatever
  `overflow` is set to.
- **Subject capture:** replicated queues take direct publishes only.
- **Not yet supported:** `queue.update`, `queue.purge`, and transactions on replicated
  queues.
- **Retry counts:** a job's delivery count is not replicated. After a failover it starts
  again from the new leader's copy.
- **Consumers after failover:** a consumer still attached to an old leader that lost
  leadership gets errors on ack. It should reconnect to the leader named in the error.
- **Membership:** the replica set is fixed by configuration (three nodes in the tests).

## Measured

`rstratix-repltest` runs three real `rstratixd` processes on one machine (i7-12700F, one
shared NVMe), with a 50 ms heartbeat and a 10-tick election timeout:

```bash
rstratix-repltest --daemon /usr/bin/rstratixd --data /var/tmp/rsx-repl --seconds 10
```

| Check | Result (two runs) |
|---|---|
| Batched publishing through the leader, majority-acknowledged | 308k–329k jobs/s |
| One publish at a time, commit latency p50 / p99 | 6.5 ms / 11.4 ms |
| Leader killed with SIGKILL during traffic: publishing resumes after | 0.79–1.35 s |
| Killed node restarts: all three copies converge after | 1.8–2.1 s |
| Two of three nodes down | writes refused (no majority), no split brain |
| Majority back: writes resume after | 0.7–0.8 s |
| Acknowledged publishes lost / acked jobs returned | 0 / 0 |
| Copies equal at the end | yes |

The fsync on this desktop disk takes about 3.5 ms. The leader sends entries to followers
before its own fsync, so the leader and followers write in parallel. The commit index is
written without an extra fsync. On one shared disk the three nodes' syncs queue behind
each other; on separate machines the commit latency should be close to one fsync.
