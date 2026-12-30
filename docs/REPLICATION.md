# Replicated queues and streams

Audience: operators running RStratix on three nodes who need queues and streams to survive
the loss of a node.

A queue or stream created with `"replicas": 3` is kept on three nodes. In a cluster of three these are
all nodes; a larger one [chooses three](#which-nodes-hold-a-copy). Raft decides which of them leads it:

- The leader serves the queue: publishes, consumers and acks go to it.
- A publish is acknowledged once a majority of the nodes that hold it has written it.
- An ack is confirmed once a majority has recorded it.

When the leader fails, another replica takes over within about a second. It redelivers
the jobs that were in flight on the old leader, so delivery is at-least-once.

Streams work the same way; [what differs](#replicated-streams) is described below.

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
| `replication_balance_leaders` | keep the leaderships of queues and streams shared between the nodes (default false, [more](#share-the-leaderships-between-the-nodes)) |
| `replication_zone` | where this node is: a rack, a building or an availability zone, any name (since 0.19). [Copies are spread over the zones](#which-nodes-hold-a-copy) |
| `replication_fsync` | `true` (default): the Raft log is fdatasync'ed before a write is acknowledged |
| `replication_write_once` | `true` (default, since 0.19): large payloads are written once per node, not also into the Raft log ([how](ENGINEERING.md#large-messages-are-written-once)). `false` writes new ones twice, as before; what is on the disk stays readable |
| `replication_spare` | `true` on an empty node that waits to take the place of a dead replica ([below](#let-a-spare-node-replace-a-dead-one)). Implies `replication_join` |
| `replication_replace_after_ms` | How long a replica must be down, without a break, before a spare replaces it (default `0`: never by itself). Set it on every replica, to well above the time of a restart, e.g. `600000` |
| `replication_join` | `true` on a node that is [added to a running cluster](#add-remove-and-replace-replicas). It waits to be added instead of starting a cluster. Only the first start looks at it |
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

`queue.create`, `stream.create` and the deletes go to the node that leads the cluster's
metadata group. Any other node answers with an error that names it. Producers and consumers
connect to the leader of the queue or stream. Every other replica answers with an error
that names the leader:

```
not_leader: queue jobs is served by replica 2 at 10.0.0.2:7420
```

Clients retry against the address in that error. The C++ `ClusterClient` does it by itself:

```cpp
rstratix::client::ClusterOptions o;
o.endpoints = {"10.0.0.1:7420", "10.0.0.2:7420", "10.0.0.3:7420"};
auto c = rstratix::client::ClusterClient::connect(o);
(*c)->publish_stream("orders", msg);          // finds the leader, retries through a failover
(*c)->consume("jobs", 10, [](auto d, auto& on) { on.ack("jobs", d.tag); });   // attached again after one
```

- It reconnects with growing, randomized pauses, for up to `retry_timeout` (30 s) per call.
- Stream publishes get a `msg_id` if they have none, so one that is sent again is stored once.
- A queue publish without a `msg_id` whose outcome is unknown reports an error instead of
  risking a second copy, unless `retry_ambiguous` is set.
- Subscriptions, queue consumers and group consumers are restored.

If the leader's machine dies, it sends no TCP reset. The C++ client
(`rstratix::client::Options`) detects that within `dead_peer_timeout` (default 2 s): it
uses keepalive and `TCP_USER_TIMEOUT`. Pending requests then fail with "connection lost".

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
  Through an exchange, over HTTP, from a federation link or in a transaction, the node that takes
  the message judges by its own copy of the queue. That copy can be a moment behind the leader, so
  `max_length` can be passed by the few messages on their way.
- **Subject capture:** replicated queues take direct publishes only.
- **Consumers after failover:** a consumer still attached to an old leader that lost
  leadership gets errors on ack, and on `Q_PREFETCH`. It should reconnect to the leader
  named in the error (`ClusterClient` does).
- **Placement:** every replica of the cluster keeps a copy of every replicated queue and
  stream. There is no way to choose a subset.

### Change or empty a queue

Since 0.18.

```bash
rsxctl queue update jobs --max-length 50000      # what is not named keeps its value
rsxctl queue purge jobs                          # answers with the number of jobs removed
```

- **Update** goes to the leader of the cluster metadata, **purge** to the queue's leader.
  Another node answers `not_leader` with the address to use.
- **An update** reaches every replica. One that is down gets it when it is back, and a new
  replica starts with it. `name`, `durable`, `lazy`, `replicas`, `shards` and `max_priority`
  cannot change. `queue.update` in the API replaces the whole configuration: send every
  setting that is not at its default.
- **A purge** removes what was in the queue when it began, on every replica alike. Jobs that
  a worker holds stay and can be acknowledged; so do dead letters on their way. The queue
  hands out no jobs until a majority has the purge, normally a few milliseconds.
- **During a rolling upgrade** both are refused until every connected replica runs 0.18. An
  older one would skip the change, and its copy would then differ. A replica that is down
  cannot be asked: do not use them while one that still has an older version is down.

### Share the leaderships between the nodes

Since 0.18. After a rolling restart one node may lead most queues
and streams.

```bash
rsxctl replicas rebalance      # through any node; needs the capability cluster.write
```

- Each node that leads at least two more than another one gives leaderships away, one per
  second, for up to 10 minutes. A difference of one moves nothing.
- `replication_balance_leaders = true` does this all the time. It is off by default: a move
  interrupts the consumers attached to the old leader (`ClusterClient` follows by itself), and
  it undoes what you arranged with `replication.transfer`.

### Dead letters

- A job that is rejected, expired or out of deliveries stays in its queue until its
  dead-letter queue (or everything its dead-letter exchange leads to) has stored it. Only
  then is it removed. Nobody receives it meanwhile. `dead_letters_waiting` in the queue's
  information counts such jobs.
- The target may be replicated and led by another node. The message goes there through the
  [transaction log](#transactions), so an exchange that leads to several replicated
  destinations reaches all of them or none.
- **At least once:** if the leader fails between the two steps, the new one sends the job
  again. A message id (`msg_id`) lets the target recognise the repeat, within its
  deduplication window.
- If the target does not exist or has no leader, the job is offered again every second. A
  target that will never take it (for example, the message is too large) drops it with a
  warning.
- A **local** dead-letter queue of a replicated queue is filled on the node that leads at that
  moment. Create the target with `replicas` too, so that it is the same everywhere.
- An exchange is kept per node unless it is [shared](#shared-exchanges): share a dead-letter
  exchange, or declare it on every node.

### Exchanges that lead to replicated queues and streams

Since 0.18.

- **An exchange may lead to replicated queues and streams**, on whichever nodes their leaders
  are. A publish works through any node that has the exchange, over TCP, QUIC, HTTP and UDP.
- **All replicated targets get the message, or none does.** It goes through the
  [transaction log](#transactions). If one of them refuses it, for example because it is full,
  the publish fails and nothing is stored.
- **Local targets follow** after the replicated ones have the message. They are the queues and
  streams of the node that took the publish. A failure there is not undone elsewhere.
- **If the answer is lost** in a failover, publish again with the same `msg_id`. Queues and
  streams with a deduplication window store it once.
- **Each target gets a message once**, also when several bindings or exchanges lead to it.
- **One target costs no more than a publish to the queue itself**, when the node that receives
  the message leads that queue or stream (one with a single leader) and the message has no id.
  It then goes straight to the target. If the leadership moves at that moment, the publisher
  can get `outcome unknown`, as with a direct publish.
- Everything else (several targets, another node, a message id) needs one more write that a
  majority confirms.
- Measured with three nodes on one machine, 256-byte messages, flushed:

  | Connections | To the queue | Exchange, one target, on the leader | Exchange, through the log |
  |---|---|---|---|
  | 1 | 637/s, median 1.5 ms | 650/s, 1.4 ms | 352/s, 2.6 ms |
  | 64 | 14,900/s, median 4.3 ms | 14,900/s, 4.2 ms | 10,000/s, 5.9 ms |

### Replicated queues over HTTP and WebSocket

Since 0.18.

- **Publishing works on every node** (`POST /api/v1/queues/{name}/messages`). The answer comes
  when a majority has the message. On a node that does not lead the queue, or with a message id,
  it takes the [transaction log](#transactions), which is one more write.
- **Reading and settling work on the queue's leader only**, as over TCP. Another node answers 503
  with `not_leader` and the leader's address for the binary protocol.
- **An acknowledgement is answered when a majority has it.** A job that was acknowledged does not
  come back after a failover.
- **A WebSocket consumer hears of a new leader**: it gets
  `{"type":"canceled","queue":...,"consumer":...,"message":...}` within about half a second.
  Connect to the new leader and consume again.

**Up to 0.17** publishing over HTTP was refused. Acknowledgements over HTTP and WebSocket, and
`term` over every protocol, reached the leader's copy only: after a failover, those jobs were handed
out again. Every node also handed out jobs over HTTP and WebSocket, so a job could be worked on
several times. With 0.17 or older, use TCP for the workers of replicated queues, and `ack` in place
of `term`.

### Shared exchanges

Since 0.18. A shared exchange is declared once, and every node has it with
the same bindings:

```bash
rsxctl exchange declare orders topic --shared
rsxctl exchange bind orders queue:billing --key 'order.#'
rsxctl exchange ls                     # on any node; shared exchanges show "shared": true
```

Over TCP or HTTP, add `"shared": true` to the configuration of `exchange.declare`.

- **Changes need a majority** of the nodes and go to the node that leads the cluster's metadata.
  `rsxctl` and the cluster client find it; another node answers `not_leader` with its address.
- **A node that was down** gets the current definitions when it is back. Each node also keeps a
  copy, so routing works at once after a restart.
- **Targets** are replicated queues and streams and other shared exchanges. A queue that only one
  node has is refused. The alternate exchange must be shared as well.
- **Declaring it again** with the same settings is accepted on any node, with or without
  `shared`, so programs that declare their exchanges at the start keep working.
- **Nothing is dropped without notice**: a node that is still opening a target refuses the
  message, and the publisher can try again.
- **Deleting a queue, stream or exchange** removes the bindings to it on every node.
- **A node's own exchange of the same name** is set aside with a warning in the log. It is used
  again when the shared one is deleted. On the node that leads the metadata, the declaration is
  refused instead.
- **Move from exchanges declared per node:** upgrade every node first; older versions are detected
  and the change is refused. Then declare a shared exchange under a new name, bind it, let the
  publishers use it, and delete the old ones.
- `durable: false` and `auto_delete` do not exist for shared exchanges. Pipelines are still kept per
  node.

### While a node starts or stops

Since 0.18. A node that is starting listens a moment before it has read what the
cluster shares; one that is stopping loses touch with the others first. During that time it answers
publishes to exchanges and replicated queues, acknowledgements on them, and every change of
definitions with `unavailable` (HTTP 503) and "nothing was stored; retry". Reading works. It takes
about a tenth of a second. A new node, or one whose disk was replaced, also refuses changes of tenants
and schemas until it has heard from the cluster.

### Shared tenants and schemas

Since 0.18. [Tenants](TENANTS.md) and [schemas](SCHEMAS.md) are kept per node
until an administrator makes the cluster share them, once:

```bash
rsxctl definitions share        # all nodes must be running and upgraded
rsxctl definitions              # "shared": true
```

- **What the nodes have is put together.** Tenants and schemas that only one node has reach all.
- **Conflicts are listed and nothing is changed**: a tenant with other limits on another node, or a
  schema id that means something else there. Make them equal and run the command again.
- `--force` takes the definitions of the node that leads the metadata. Ids are stored in messages
  (`x-schema-id`), so messages that carry an id of another node may then name another schema.
- A node whose own definitions are replaced keeps them in `definitions-before-sharing.json` in its
  replication directory.
- **From then on** a change needs a majority of the nodes, goes to the node that leads the metadata,
  and reaches every node, also one that was down. Schema ids are given out once for the cluster.
- Registering a schema that exists already is answered by any node.
- `tenant.delete` with `purge` also deletes the tenant's replicated queues and streams, and on each
  node its local ones.
- While sharing is being switched on, changes are refused with `retry` for a moment.
- Tenant limits still count per node ([TENANTS.md](TENANTS.md)). Sharing cannot be switched off.

## Replicated streams

```bash
rsxctl admin '{"op":"stream.create","config":{"name":"orders","partitions":3,"replicas":3}}'
rsxctl admin '{"op":"stream.info","name":"orders"}'      # "replication": role, leader, in_sync
rsxctl admin '{"op":"replication.transfer","kind":"stream","name":"orders","to":3}'
```

- **One leader per stream, unless [you ask for more](#several-leaders-for-one-stream).** One
  Raft group and one node lead all its partitions. A batch is stored completely or not at
  all, across partitions, and offsets are the same on every node.
- **Acknowledged** means a majority has the message in its Raft log. An acknowledged message
  survives the loss of any one of three nodes.
- **Duplicates** are recognised after a failover as before it. A new leader first applies
  everything its predecessor had committed, and answers `not_leader ... retry` until then.
- **Reads** go to the leader. With `follower_reads: true` every replica answers fetches from
  its own copy, which may lag.
- **Consumer groups** are coordinated by the stream's leader and their offsets are
  replicated. After a failover members join again and go on from the last commit. A group
  that reads several replicated streams needs them led by the same node; otherwise the join
  is refused with an explanation. Use one group per stream, or `replication.transfer`.
- **Also replicated:** `stream.update`, `stream.purge`, `stream.delete`,
  `group.reset_offset`, `group.delete`, producer sequences, and the truncation done by
  `interest` retention. Retention by age, size and count runs on each node by itself, so
  the oldest offset can differ between nodes for a short time.
- **Catching up.** A node that was down replays the log. One that is too far behind, or has
  lost its disk, copies the missing records from another replica in chunks.

Limits of replicated streams:

- `replicas` is 2 up to the number of nodes. With exactly that number the stream
  [follows the cluster](#which-nodes-hold-a-copy). An unreplicated stream cannot be converted: create a new one and copy.
- `storage` must be `file`.
- They take direct publishes only: no subject capture. Pipelines, federation links,
  [transactions](#transactions) and, since 0.18, [exchanges](#exchanges-that-lead-to-replicated-queues-and-streams)
  can write to them.
- **Every node must run 0.17 or later before the first replicated stream is created.** Older
  versions do not know the entries.

## Several leaders for one stream

Since 0.17. With one leader, one machine takes all writes of a stream. `leaders` spreads
its partitions over several:

```bash
rsxctl admin '{"op":"stream.create","config":{"name":"events","partitions":12,"leaders":6,"replicas":3}}'
rsxctl admin '{"op":"stream.info","name":"events"}'      # "replication": "partition_leaders"
```

- **When to use it:** when the leader's processor or network is the limit. Where the disk is the
  limit, one leader is faster
  ([measured](benchmarks/multi-node-aws.md#write-throughput-with-several-leaders)).
- **How it works.** Partition `p` belongs to Raft group `p mod leaders`. Each group has its own
  leader. The nodes spread the leaders evenly, also after a failure. Group 0 keeps the
  configuration and the consumer groups.
- **When it helps:** when one machine's processor, disk or network is the limit. A stream that
  one machine can handle gets no faster.
- **Clients** may publish to any replica, which passes each part on to its leader.
  `ClusterClient` and Kafka clients go to the right leader directly.
- **A batch is stored completely or not at all per leader, not across leaders.** If a part
  fails, the error says that a part of the batch was stored. Give messages a `msg_id` and send
  the batch again: what is there is not stored twice.
- **Messages with a `msg_id` but no key** go to a partition chosen by the id, so that a repeat
  finds the first one.
- **Ordered publishing** (`ordered_publish`) waits for each publish on such a stream.
- **Fixed at creation:** 1 (default) to 64, and at most the number of partitions.

> **Upgrade every node first.** Older versions do not know these streams.

## Transactions

Since 0.17. `publish_txn` stores messages in several replicated streams and queues: all of
them or none.

- **How it works.** The whole transaction is one record in the replicated stream
  `__transactions`; when a majority has it, it is decided. The node leading that stream then
  writes the parts to their destinations. If it fails, the next one goes on. Every
  destination remembers the last transaction it applied, so none is applied twice.
- **Answer:** the client is told when every part is stored. If the leader changes meanwhile,
  the result is an error that says the outcome is unknown. Give the messages a `msg_id` and
  send the transaction again: it is stored once.
- **No read isolation.** The parts become readable one after another, normally within
  milliseconds.
- **Limits:** 10,000 messages and 16 MiB for one transaction. All destinations must be replicated: a
  transaction cannot mix them with queues or streams of one node.
- **Cost:** every message is replicated twice, and all transactions go through one node.
- An offset of 2^64−1 in the answer means: stored, but the position is not known, because
  an earlier attempt stored it.

> **Upgrade every node first.** Older versions do not understand the entries.

Kafka clients have transactions of their own ([KAFKA.md](KAFKA.md#transactions-in-a-cluster)).

## Which nodes hold a copy

Since 0.19 a queue or stream can have fewer copies than the cluster has nodes. More nodes then
store and carry more, instead of all storing the same.

```bash
rsxctl stream create orders --partitions 3 --replicas 3        # in a cluster of six: the cluster chooses three
rsxctl admin '{"op":"queue.create","config":{"name":"jobs","replicas":3},"nodes":[1,3,5]}'   # you choose
rsxctl replicas place stream orders --nodes 2,4,6              # move it; also: --replicas 5, --all
rsxctl admin '{"op":"stream.info","name":"orders"}'            # "replication": who holds it, "held": this node does
```

- **How the cluster chooses:** nodes that are up; then zones (`replication_zone`) without a copy yet; then the
  nodes that hold the fewest replicated queues and stream leaders. It does not look at how much
  data or traffic each one has.
- **Set `replication_zone` on every node** if a whole zone may fail. With three copies in three zones a majority
  stays when one zone stops. With two zones, one of them holds two of three copies, and its loss stops the queue
  until it is back: use three zones.
- **As many copies as nodes means "all nodes".** Such a queue or stream follows the cluster: it gets a
  copy on every node that is added. This is what every version before 0.19 did, and what existing ones keep doing after
  the upgrade. `replicas place NAME --replicas N` changes it, `--all` brings it back.
- **Every node takes every request.** A node without a copy knows who leads and sends clients there,
  as a follower does. It holds the settings, but no messages.
- **A move happens while in use.** The new nodes copy first, then get their votes; only then the others lose theirs
  and delete their copy, about two seconds later. `rsxctl replicas` says `"finished": true` when every group is where it is to be.
  Consumers are interrupted once if the leader moves.
- **When a node is removed** from the cluster, or [replaced by a spare](#let-a-spare-node-replace-a-dead-one), another node
  takes over the copies that it held. The other copies stay where they are.
- **A node that is added** gets new queues and streams, and those that follow the cluster. Others are not moved to it by
  themselves: use `replicas place`.
- **A backup of one node holds only what that node has**
  ([OPERATIONS.md](OPERATIONS.md#backup-and-recovery)).
- **Two copies** do not survive the loss of one for writing: both are needed for a majority. Use three.
- The streams that RStratix keeps for itself (names beginning with `__`) are always on every node.
- `replicas place` needs the `cluster.write` capability. All of this needs 0.19 on every node
  ([mixed versions](#mixed-versions)).

## Add, remove and replace replicas

Since 0.17. Replicas join and leave while the cluster serves.

> **Upgrade every node first.** Older versions do not understand the entries that a change
> writes. A cluster whose replicas were never changed stays readable for them.

**Add a replica.** Give the new node an id that was never used, an empty `data_dir`, the
same `cluster_secret`, and the current replicas plus itself:

```ini
replication_id       = 4
replication_join     = true
replication_port     = 7490
replication_peers    = 1=10.0.0.1:7490,2=10.0.0.2:7490,3=10.0.0.3:7490,4=10.0.0.4:7490
replication_clients  = 1=10.0.0.1:7420,2=10.0.0.2:7420,3=10.0.0.3:7420,4=10.0.0.4:7420
```

Start it, then announce it. Any node can be asked:

```bash
rsxctl replicas add 4 --raft 10.0.0.4:7490 --client 10.0.0.4:7420
rsxctl replicas            # "finished": true once node 4 votes in every group
```

**Remove a replica**, whether it is running or dead:

```bash
rsxctl replicas remove 1
rsxctl replicas            # wait for "finished": true, then stop node 1
```

**Replace a dead machine:** add the new one, then remove the dead one. The writes go on
throughout, as long as a majority is up.

### Let a spare node replace a dead one

Since 0.19, off by default. Start an empty node with its own unused id, the replicas plus itself in
`replication_peers` and `replication_clients`, and `replication_spare = true`. Set
`replication_replace_after_ms` on the replicas. `rsxctl replicas` lists the spare under `spares`.

When a replica was down for that long without a break, the leader of the metadata group gives
its place to a spare. It is the same change as `replicas add` and `replicas remove` in one: the
dead replica loses its votes only after the spare has all data.

- **It waits** while more than one replica is down, while another change is unfinished, and without a
  spare. The time begins again when the metadata group gets a new leader.
- **Two replicas down at once are not replaced.** That is more often a network or power problem than
  two dead machines; decide it yourself.
- **The dead machine** is not used any more when it comes back, and does not offer itself: it has old
  data. Empty its `data_dir` and give it a new id to make it the next spare.
- `down_ms` in `rsxctl replicas` shows how long a replica has been away.

What happens during a change:

- The new replica first copies the data without a vote, so a slow or absent one never holds
  up a write. It gets its vote, one group at a time, when it is up to date.
- An old replica loses its votes only after every wanted replica has them. A leader hands
  over its leadership first.
- If a leader fails halfway, its successor goes on. The wanted list is kept in the metadata
  group, and every group is moved towards it.
- To cancel a join, remove the new id again.

What to know:

- **The configuration files are only the starting point.** After a change the cluster uses
  the replicated list, and nodes restart correctly with their old files. Update the files
  anyway, for whoever reads them next.
- **Do not use an id again** for another machine while the old one could come back.
- **Three or five replicas are best.** Four survive one failure, like three.
- **Refused:** fewer than two replicas, more than nine, an address already in use, and a
  removal after which no majority of the rest would be up. A machine that has just died
  counts as up for about one election timeout.
- **Clients:** `ClusterClient` asks the cluster for its current replicas every 5 s and after
  an error, so it goes on when every address it was given is gone. A client that starts
  later needs a current address: update its configuration. `kafka_advertised` needs the new id on every node
  if you list addresses there.
- **The control plane is separate:** set `cluster_seeds` on the new node as well
  ([above](#cluster-membership-and-the-control-plane)).
- `replicas add` and `replicas remove` need the `cluster.write` capability.

## Mixed versions

Since 0.19 the replicas agree on a **feature level**: the entries that all of them understand.
`feature_level` in `rsxctl replicas` shows it, `supported_level` what this node could do.

- It rises by itself once every replica runs the newer version and has said so. It never falls.
- A change that needs a higher level is refused until then, with the reason. Level 4 brings
  [copies of another cluster's streams](FEDERATION.md#a-standby-cluster-mirror-mode).
- **Once it has risen, an older version cannot join.** A new replica is given data only after it has
  confirmed the level.
- **A node never skips an entry it does not know.** It stops the group concerned, without marking the entry as
  done, and says so in the log; with the right version it goes on from there.
- These rules protect upgrades from 0.19 on. Versions up to 0.18 ignore what they do not know: upgrade such a
  cluster completely before you use new features, and do not go back to 0.18 afterwards.

## Leases and cancellation

Only the connection holding a delivery can ack, nack, renew or cancel-acknowledge it, on
replicated queues as on local ones. Cancelling a job (`Q_CANCEL_JOB`) on a replicated
queue settles it on every replica once committed.

## Measured

### Streams and replica changes on separate machines (AWS, 0.17 before its release, 2026-12-23)

Machines in three availability zones, durable disks. Every few seconds the leader is killed
(SIGKILL), cut off by a firewall, or its machine loses power (reboot without a sync).
Full report: [benchmarks/multi-node-aws.md](benchmarks/multi-node-aws.md#replicated-streams-and-replica-changes-0170).

| Test | Faults | Published | Lost | Doubled | Copies equal |
|---|---|---|---|---|---|
| Replicated stream, three machines | 27 | 3,543,280 messages | 0 | 0 | yes |
| Replicas replaced 12 times, four machines | 9 | 661,580 messages, 11,622 jobs | 0 | 0 | yes |

Pause in acknowledged writes, median / longest: leader killed 1.3 / 1.6 s, cut off
1.1 / 2.1 s, power lost 2.5 / 3.1 s.

### Replacing every machine under load: one busy machine (0.17 before its release, 2026-12-23)

`rstratix-repltest --scenario membership --rounds 20`: in each round an empty node joins and
the oldest leaves, while four producers write a stream and one writes a queue. Leaders are
killed with SIGKILL during half of the changes. Nine runs, three at a time:

| Rounds | Leader kills | Messages / jobs | Lost | Doubled | Copies equal | Longest pause | Slowest round |
|---|---|---|---|---|---|---|---|
| 180 | 135 | 4.1 M / 83 k | 0 | 0 | yes | 2.0–3.5 s | 4.8 s |

The amount of data is small, so a round says nothing about how long a large copy takes.

### Replicated streams: three processes on one busy machine (0.17 before its release, 2026-12-23)

`rstratix-repltest --scenario stream`: producers publish numbered batches of 20 and wait
for each answer while the stream's leader is killed with SIGKILL every few seconds.

| Data directory | Published | Leader kills | Lost | Doubled | Copies equal | Longest pause | Rate |
|---|---|---|---|---|---|---|---|
| memory (tmpfs) | 1,950,700 | 6 | 0 | 0 | yes | 4.5 s | 78k messages/s |
| disk (about 6 ms per sync) | 126,640 | 8 | 0 | 0 | yes | 2.3 s | 3.9k messages/s |

The rates only describe this test (few producers, one batch in flight each, a machine busy
with other work): on a disk each batch waits for its sync.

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
