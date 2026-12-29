# Federation: sourcing, mirroring and shoveling between brokers

Audience: operators connecting RStratix clusters or sites.

A federation link runs on the **receiving** broker. It connects to a remote RStratix broker
as an ordinary authenticated client, with a token or user and password, and optionally
TLS. It pulls one remote stream or queue into one local stream or queue.

| Source → destination | Use | Guarantee |
|---|---|---|
| stream → stream (same partition count) | mirror a stream to another site | every message exactly once, same partition, same order |
| stream → stream (different partition count) or stream → queue | source a stream into another layout or into jobs | at-least-once; exactly-once when the destination has a dedup window (deterministic message ids) |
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

## Behaviour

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
- **Replicated queues as destination** (from 0.18, not released yet): the link writes on any node of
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

## Limits

- Pull-based only: the receiving broker runs the link.
- One source and one destination per link.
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
| RTO | operational: point producers and consumers at the surviving region (DNS or client endpoint lists). There is no automatic cross-region failover |
| Direction | one-way (one link) or two-way (a link in each region); loops are prevented |
| Checkpoints | per-link positions, plus the local data itself for stream mirrors (exact resume) |
| History | `start: earliest` copies the existing history first |
| Security | TLS and tokens per link; the remote token needs only consume rights |
| Conflicts | streams are append-only: both regions' messages are kept, each with its origin (`x-fed-path`, `x-fed-src`). There is no last-writer-wins and no global ordering across regions |

**There are no globally consistent writes.** Within one region, replicated queues are
consistent (Raft majority, [REPLICATION.md](REPLICATION.md)). Across regions, ordering
holds per source partition only.
