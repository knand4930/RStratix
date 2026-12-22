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

### Cluster membership and the control plane

The control plane (members, tokens, forwarding, drain, failure detection) runs over the
HTTP port, 7480. Add these settings to the same file:

```ini
node_id        = node-1
cluster_name   = prod
advertise_url  = http://10.0.0.1:7480
cluster_seeds  = http://10.0.0.1:7480,http://10.0.0.2:7480,http://10.0.0.3:7480
http_host      = 0.0.0.0
```

- **`http_host` is required.** The packaged `rstratix.conf` binds HTTP to `127.0.0.1`.
  - Peers cannot reach a node that keeps that default. The cluster does not form, and the
    replicated queues still work.
  - `rstratixd --check-config` warns when `cluster_seeds` or `advertise_url` names another
    host while HTTP listens on loopback.
- **Restrict port 7480 to the nodes and your admin network.** Internal calls are always
  signed with `cluster_secret`, but the port also serves the admin API.
- **`dead_after_ms`** (default 15 s) sets when a silent node is reported dead and alerted.
  Replicated queues do not wait for it: Raft fails over in seconds.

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

If the leader's machine dies, it sends no TCP reset. The C++ client
(`rstratix::client::Options`) detects that within `dead_peer_timeout` (default 2 s): it
uses keepalive and `TCP_USER_TIMEOUT`. Pending requests then fail with "connection lost",
so the application can reconnect to another replica.

- Without `dead_peer_timeout` (`0`), a request waits out `request_timeout` (10 s).
- `connect_timeout` (5 s) bounds a connect to a machine that does not answer.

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

### Three machines (AWS, 0.14.0, 2026-12-22)

Three VMs in three availability zones, about 1.7 ms apart. Full report:
[benchmarks/multi-node-aws.md](benchmarks/multi-node-aws.md).

| Check | Result |
|---|---|
| Batched publishing, majority-acknowledged | 395k–514k jobs/s (374k/s with mutual TLS) |
| One publish at a time, p50 / p99 | 4.3–5.6 ms / 4.9–6.2 ms |
| Leader isolated by a network partition: writes resume on the majority | 1.6 s median (5 runs); the old leader accepts nothing |
| Minority split / every link cut, then healed | resume after 1.5 s / 0.5 s median |
| Power loss of the leader's machine: longest pause in acknowledged writes | 2.5 s; a follower's machine: 11 ms |
| Leader SIGKILL: new leader | 1.1–1.7 s |
| Wiped replica resynchronized over the network, 1M jobs | 2.8–3.5 s, drained exactly |
| 30-minute soak with mutual TLS, a node killed every 5 minutes | 451k jobs, 0 lost, memory flat |
| Acknowledged publishes lost / confirmed acks returned, over 46 failure runs and the soak | 0 / 0, replicas identical every time |

The power-loss runs reboot the machine without syncing, so its page cache is lost. No
acknowledged write was missing afterwards.

### One machine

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

This setup validates the replication logic. The three-machine results above cover the
loss of a whole host.
