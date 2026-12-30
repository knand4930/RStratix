# Federation: sourcing, mirroring and shoveling between brokers

Audience: operators connecting RStratix clusters or sites. For a standby cluster that can take over,
read [mirror mode](#a-standby-cluster-mirror-mode).

A federation link runs on the **receiving** broker. It connects to a remote RStratix broker
as an ordinary authenticated client, with a token or user and password, and optionally
TLS. It pulls one remote stream or queue into one local stream or queue.

| Source → destination | Use | Guarantee |
|---|---|---|
| stream → stream (same partition count) | mirror a stream to another site | every message exactly once, same partition, same order |
| stream → stream (different partition count) or stream → queue | source a stream into another layout or into jobs | at-least-once; exactly-once when the destination has a dedup window (deterministic message ids) |
| many streams → standby copies ([mirror mode](#a-standby-cluster-mirror-mode)) | keep a second cluster ready to take over | same messages at the same offsets, read-only until promoted, with the positions of the consumer groups |
| queue → queue or queue → stream | shovel jobs from a remote queue | at-least-once; each remote job is acked only after it is stored locally |

## Create a link

```bash
rsxctl admin '{"op":"federation.create","config":{
  "name":"orders-from-eu",
  "host":"eu-broker.internal","port":7420,"token":"<a token with consume rights on the remote>",
  "tls":true,"tls_ca":"/etc/rstratix/tls/eu-ca.pem",
  "source_kind":"stream","source":"orders",
  "destination_kind":"stream","destination":"orders-eu",
  "start":"earliest","subjects":["orders.>"],"batch":500}}'

rsxctl admin '{"op":"federation.status"}'
rsxctl admin '{"op":"federation.delete","name":"orders-from-eu"}'
```

| Field | Meaning |
|---|---|
| `host`, `port`, `token` / `user` + `password` | remote broker and credentials. The remote principal needs consume permission on the source |
| `tls`, `tls_ca`, `tls_verify` | TLS to the remote broker |
| `source_kind`, `source` | `stream` or `queue` on the remote |
| `destination_kind`, `destination` | `stream` or `queue` here; it must exist |
| `start` | remote streams: `earliest` copies the history first, `latest` only new messages |
| `subjects` | remote streams: forward only matching subjects (`*`, `>`) |
| `batch` | messages per fetch or prefetch window (1–10,000) |

Creating or deleting a link needs manage permission on the destination. Links and their
positions are stored in `<data_dir>/meta/federation.json` (mode 0600, because it contains
the credentials). They restart with the node.

## A standby cluster: mirror mode

Since 0.19. A link with `"mode":"mirror"` keeps copies of streams on a second cluster, or on a
single node, that can take over when the first one is lost.

> **The last messages before a disaster are lost.** Copying is asynchronous: the source
> acknowledges a message before the standby has it. What was not copied yet is gone with the source:
> as much as the [lag](#how-far-behind-is-it) says. Nothing switches by itself: a person, or your own tool,
> decides and calls `promote`.

```bash
# on the standby
rsxctl federation create --json '{
  "name":"dr","mode":"mirror",
  "host":"eu-1.internal","port":7420,"hosts":["eu-2.internal:7420","eu-3.internal:7420"],
  "token":"<token>","tls":true,"tls_ca":"/etc/rstratix/tls/eu-ca.pem",
  "source":"orders.*"}'

rsxctl federation status
rsxctl federation promote orders.eu      # one stream
rsxctl federation promote --link dr      # all streams of one link
rsxctl federation promote --all          # everything
```

| Field | Meaning |
|---|---|
| `mode` | `mirror` |
| `source` | a stream name, or a pattern in which `*` stands for any characters, dots included: `orders.*`, `*`. New streams that match are picked up. Names that begin with `__` are never copied |
| `destination` | only when `source` is one name: the name of the copy. Default: the same name |
| `host`, `port`, `hosts` | nodes of the source to begin with. The other nodes are learned from them |
| `replicas` | of the copies, when the standby is a cluster. `0` (default): replicated on all its nodes. `2` and more: on that many of them ([which ones](REPLICATION.md#which-nodes-hold-a-copy)). `1`: this node only, see below |
| `poll_ms` | how often the source is asked what it has (default 200) |
| `batch` | messages per fetch (default 5,000) |

`source_kind`, `destination_kind`, `subjects` and `start` do not go with this mode.

The remote principal needs consume permission on the streams. A stream that it may not read is not
copied and does not appear in the status. Here you need manage permission on `source` (the pattern) to
create the link, and on each stream to promote it.

### What is copied

- **Messages at their offsets.** Every partition has the same messages at the same offsets as the
  source, with time, key, headers and id. Where the source begins later (retention) or has holes
  (compaction), so has the copy.
- **Settings.** The link creates the streams. When settings change at the source, partitions
  included, the copy follows. The number of replicas, the leaders and the storage tier settings are the
  standby's own: tiering is not switched on by the link.
- **Positions of consumer groups**, native and Kafka, about once a second. A position is never
  beyond the copied messages. So a group that goes on here gets every copied message that it had
  not committed at the source. It can get some again: those it handled after its last copied
  position.

### While it is a copy

The stream refuses every other writer: native clients, HTTP, Kafka, transactions and
subject capture, also purges and changes of its settings. The error says `read-only copy kept by the
federation link …`. Kafka clients get `POLICY_VIOLATION`. Reading works. Use other group names for it than at the
source: a position committed here for a group of the same name is replaced by the source's.

### On a cluster

The link belongs to the cluster: create it on any node, and all nodes know it. The node that leads a
stream copies it. When that node stops or the leader moves, the next leader goes on at the offset
where the copy ends.

- Every node of the standby must be able to reach the source, and must run 0.19 or later: until then the link is refused
  ([feature level](REPLICATION.md#mixed-versions) 4).
- With fewer copies than nodes, a node without a copy shows the stream as `elsewhere`, without a lag: ask a node that holds it.
- The credentials of the link are stored in the metadata log of every node (directory mode 0700).
- With `"replicas": 1` the link and its copies belong to one node only. They stop with it.

### How far behind is it

`federation.status` shows for the link and for each stream:

| Field | Meaning |
|---|---|
| `lag` | messages that the source had when it was last seen and that are not here |
| `seen_at_ms` | when the source was last seen |
| `synced_at_ms` | everything that was stored at the source before this time is here |
| `lag_ms` | now minus `synced_at_ms`; `null` until the first copy is complete. It goes on growing while the source cannot be reached |
| `state` | `copying`, `waiting`, `failed`, `refused` (with `error`), `promoted`, or `elsewhere`: this node of the cluster has no copy of it |
| `settings_error` | the reason when changed settings of the source cannot be used here |

**Messages stored after `seen_at_ms` are not in `lag`**, because nobody here has heard of them. To
judge a loss, use both: `lag` messages, plus everything that was stored after `seen_at_ms`. `lag_ms` covers
both. The times are compared between messages and this node's clock: keep the clocks synchronised.

Prometheus: `rstratix_federation_lag`, `rstratix_federation_lag_seconds` (both per `link`),
`rstratix_federation_stream_lag`, `rstratix_federation_stream_lag_seconds` and `rstratix_federation_stream_copying`
(per `link` and `stream`). The seconds are `+Inf` until the first copy is complete. Set an alert on
`rstratix_federation_lag_seconds` and on `rstratix_federation_stream_copying == 0`.

### Promotion, and two active sides

`promote` ends the copying, opens the streams for writing and counts up the **epoch** of
each stream. All of it is durable. The answer lists `promoted` (with the epoch and the lag at that moment)
and `failed`. `rsxctl` ends with status 1 when a stream failed: repeat the call, promoted streams stay as
they are. `--all` and `--link` also end the links for good.

Two sides that both took messages cannot be merged. A link therefore refuses, with the reason in the status:

- to copy into a stream that is not its own copy, or that was promoted (state `promoted`);
- to copy from a stream that was promoted since the copy was made;
- to go on when the source has fewer messages than the copy, or another message at the last copied offset.

**The old source is not stopped.** It does not know of the promotion. When it comes back, it accepts
messages from producers that still know its address, and those never reach the new side.

### Runbook: the source is lost

1. Make sure that it is lost, or cut it off from its producers. Otherwise both sides take messages.
2. `rsxctl federation status` on the standby. Write down `lag`, `seen_at_ms` and `synced_at_ms`.
3. `rsxctl federation promote --all`. Repeat it until `failed` is empty.
4. Point producers and consumers at the standby. Consumers keep their group names and go on from
   their positions.
5. Producers send again what they stored after `synced_at_ms`, if they can. With message ids and a
   `dedup_window_ms` that is still open, messages that were copied are recognised.
6. Create what the link does not copy: see the limits below. Better: do it before you need it.

### Runbook: a planned change of sides

1. Stop the producers. Let the consumers finish, and stop them.
2. Wait until `lag` is 0 and `synced_at_ms` is later than the moment they stopped. Wait two seconds more, for the last
   positions.
3. Promote, and start the clients on the new side.

### Runbook: back to the old side

1. Keep producers away from the old side. If it has messages that the new side lacks, export them
   now: the next step deletes them.
2. On the old side, delete the streams, and links of its own that would create them again.
3. On the old side, create a mirror link to the new side. It copies everything from the beginning.
4. When the lag is small, do the planned change above in the other direction.
5. The first link was ended by the promotion. Delete it, and the streams, before you create a new one there.

### What mirror mode does not do

- **Queues are not copied**, nor exchanges, bindings, pipelines, schemas, tenants, users and access rules.
- No automatic switch, and no redirection of clients.
- The source must run 0.19 or later as well.
- Streams with `"storage":"memory"` are refused.
- A stream that captures `subjects` other than its own name cannot become a replicated copy, because
  replicated streams do not capture. The status shows it as `failed`. A standby of one node can hold it.
- A consumer group that is deleted at the source stays here.
- A copy that you delete while its link runs is made again.
- A Kafka position that a cluster link was just writing when the stream was promoted can still arrive
  shortly afterwards. Start consumers after `promote` has answered.

## Behaviour

Of links without `"mode":"mirror"`.

- **History and live data.** A stream link fetches every partition from its position,
  then keeps long-polling. Messages arrive in each partition's order.
- **Exact resume.** With equal partition counts, the resume position comes from the local
  stream itself: the last message this link wrote carries its remote offset in
  `x-fed-src`. A crash or restart neither loses nor duplicates a message, even if the
  saved positions are lost.
- **Reconnects.** A broken connection or an unreachable remote is retried with bounded
  exponential backoff (100 ms to 5 s) with jitter. The status shows `retrying`,
  `last_error`, `reconnects` and `failures`.
- **Backpressure.** A full destination (for example `max_length` with `reject_publish`)
  stops the link (`blocked`). For queue links, the unacked jobs hold the remote prefetch
  window, so the remote queue keeps the rest. Jobs already written are acked at once, so
  a restart never copies them again.
- **Replicated queues as destination** (since 0.18): the link writes on any node of
  the cluster, whichever one leads the queue, and goes on when the leader changes. Create the link on
  one node only: it is not shared, and it stops while that node is down. Give the queue a
  `dedup_window_ms`: a step whose outcome was lost in a failover is written again.
- **No loops.** Every forwarded message carries:
  - `x-fed-link`: the link name;
  - `x-fed-src`: remote node, source, partition and offset;
  - `x-fed-path`: the node ids it passed through.

  A message whose path already contains this node is dropped and counted in
  `loops_prevented`. Links in both directions between two sites are therefore safe.
- **Message ids.** A message without a `msg_id` gets
  `fed:<link>:<partition>:<offset>`, or `fed:<link>:q:<seq>` for queues. A destination
  with `dedup_window_ms` then suppresses duplicates after a crash.

## Monitoring

`federation.status` lists, per link:

- state: `connecting`, `running`, `blocked`, `retrying` or `stopped`;
- the remote node id and the positions per partition;
- `forwarded`, `filtered`, `loops_prevented`, `reconnects` and `failures`;
- `lag` (remote messages not yet copied), `last_error` and `last_forward_ms`.

Prometheus series (with the monitoring component): `rstratix_federation_up`,
`rstratix_federation_forwarded_total`, `rstratix_federation_lag`,
`rstratix_federation_reconnects_total`, `rstratix_federation_loops_prevented_total`,
each labelled `link`.

## Tests

`tests/test_federation.cpp` runs two real brokers in one process over TCP:

- a 3-partition mirror (history, live data, identical partitions and order, exact resume
  after a restart without the saved positions);
- links in both directions with a subject filter (no loops; counts checked);
- a queue shovel into a bounded local queue (backpressure, each job moved exactly once,
  remote queue emptied);
- an unreachable remote (retry, error reporting, prompt removal).

`tests/test_http_replicated.cpp` links a queue and a stream into a replicated queue on three nodes:
from a node that does not lead it, while it is full and while its leader is stopped.

`tests/test_mirror.cpp` tests mirror mode on one node, from one node to a cluster of three, and from cluster to
cluster: equal offsets for trimmed and compacted streams, refused writers, the source stopped under load with the loss
compared to the reported lag, groups that go on, the old source coming back, the copying node stopped or
its disk emptied, and the promotion of 100 streams. All of it runs in one process on one machine: it was not
tested between regions.

## Limits

- Pull-based only: the receiving broker runs the link.
- One source and one destination per link, except in mirror mode.
- Exactly-once across a crash holds for stream mirrors with equal partition counts. Other
  layouts need a destination dedup window.
- Queue links forward every job: subject filters are for stream sources.

## Geo-replication across regions

Federation links are the cross-region mechanism. Give each site a `region` (configuration,
for example `region = eu-west`). `ping` and every link's status show `local_region` and
`remote_region`.

| Aspect | What RStratix provides |
|---|---|
| Replication mode | **Asynchronous.** A publish is acknowledged by its own region only; links copy it afterwards |
| RPO (data at risk when a region is lost) | the link's `lag` at the moment of failure: messages acknowledged in the lost region but not yet copied |
| RTO | operational: point producers and consumers at the surviving region (DNS or client endpoint lists). There is no automatic cross-region failover. With [mirror mode](#a-standby-cluster-mirror-mode), `federation promote` opens the copies and consumer groups go on from their positions |
| Direction | one-way (one link) or two-way (a link in each region); loops are prevented |
| Checkpoints | per-link positions, plus the local data itself for stream mirrors (exact resume) |
| History | `start: earliest` copies the existing history first |
| Security | TLS and tokens per link; the remote token needs only consume rights |
| Conflicts | streams are append-only: both regions' messages are kept, each with its origin (`x-fed-path`, `x-fed-src`). There is no last-writer-wins and no global ordering across regions |

**There are no globally consistent writes.** Within one region, replicated queues are
consistent (Raft majority, [REPLICATION.md](REPLICATION.md)). Across regions, ordering
holds per source partition only.
