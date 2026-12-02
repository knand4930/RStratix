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
| `replication_snapshot_every` | Raft entries between snapshots (default 20,000). A replica further behind resynchronizes in chunks |
| `replication_tls_cert`, `replication_tls_key`, `replication_tls_ca` | mutual TLS between replicas (TLS 1.2+); every node's certificate must be signed by the cluster CA |
| `replication_tls_cn_prefix` | e.g. `rstratix-node-`: node N must present a certificate with CN `rstratix-node-N`, so one node cannot impersonate another |

Port 7490 must be reachable between the nodes only. Without the TLS settings, each
connection is authenticated (HMAC with `cluster_secret`) but not encrypted. In that case
the node logs a warning when it listens beyond loopback. Use TLS on any network you do not
fully control.

### TLS between replicas

```bash
# cluster CA (keep ca.key offline), then one certificate per node
openssl req -x509 -newkey rsa:3072 -nodes -keyout ca.key -out ca.pem -days 3650 -subj /CN=rstratix-cluster-ca
openssl req -newkey rsa:3072 -nodes -keyout node1.key -out node1.csr -subj /CN=rstratix-node-1
openssl x509 -req -in node1.csr -CA ca.pem -CAkey ca.key -CAcreateserial -out node1.pem -days 825
```

```ini
replication_tls_cert      = /etc/rstratix/tls/node1.pem
replication_tls_key       = /etc/rstratix/tls/node1.key
replication_tls_ca        = /etc/rstratix/tls/ca.pem
replication_tls_cn_prefix = rstratix-node-
```

The HMAC hello is still checked inside TLS. `replication.status` reports
`transport.tls` and `transport.tls_failures`. A node presenting another node's
certificate, or connecting without TLS, is refused (both tested).

## Create and use a replicated queue

```bash
rsxctl admin '{"op":"queue.create","config":{"name":"jobs","replicas":3}}'
rsxctl admin '{"op":"queue.info","name":"jobs"}'      # "replication": role, leader, leader_client
rsxctl admin '{"op":"replication.status"}'            # every group: term, commit, peers, lag, resyncs
rsxctl admin '{"op":"replication.transfer","name":"jobs","to":3}'   # move leadership (on the leader)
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
- Retry counts and retry delays decided on the leader (nack, lease expiry) are replicated
  too, so `max_deliveries` and backoff continue correctly after a failover.
- A replica that falls behind the leader's compacted log installs a snapshot.
  - The snapshot is a small manifest: the source replica and the next sequence.
  - The replica then pulls the queue state in chunks of at most 4 MiB from any up-to-date
    replica. Sequences it already stores travel as numbers only.
  - The backlog is never built in memory on either side; 100M jobs resynchronized in 90 s.
- A replica whose disk was lost or replaced starts with empty Raft state. It does not vote
  or campaign until a leader has brought it up to the commit index, so it can never help
  elect a leader that lacks committed data.

Limits in this release:

- **Overflow:** a full replicated queue refuses publishes (`reject_publish`), whatever
  `overflow` is set to.
- **Subject capture:** replicated queues take direct publishes only.
- **Not yet supported:** `queue.update`, `queue.purge`, and transactions on replicated
  queues.
- **Consumers after failover:** a consumer still attached to an old leader that lost
  leadership gets errors on ack. It should reconnect to the leader named in the error.
- **Membership:** the replica set is fixed by configuration (three nodes in the tests).

## Leases and cancellation

Only the connection holding a delivery can ack, nack, renew or cancel-acknowledge it, on
replicated queues as on local ones. Cancelling a job (`Q_CANCEL_JOB`) on a replicated
queue settles it on every replica once committed.

## Measured

Full results, including resynchronization with 1M, 10M and 100M-job backlogs, are in
[benchmarks/replication.md](benchmarks/replication.md). In short, three processes on one
machine with one shared NVMe disk:

| Check | Result |
|---|---|
| Batched publishing through the leader, majority-acknowledged | 308k–329k jobs/s (265k/s with mutual TLS) |
| One publish at a time, commit latency p50 / p99 | 6.5 ms / 11.4 ms |
| Leader killed with SIGKILL during traffic: publishing resumes after | 0.77–1.37 s |
| Two of three nodes down | writes refused (no majority), no split brain |
| Wiped follower resynchronized: 1M / 10M / 100M-job backlog | 2.8 s / 7.6 s / 90–113 s, drained exactly |
| Acknowledged publishes lost / acked jobs returned | 0 / 0 |

This is one machine with one shared disk. It validates the replication logic, not
host-level high availability, which needs separate machines.
