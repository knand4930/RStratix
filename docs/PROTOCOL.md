# RStratix binary protocol v1

Audience: client-library authors. The C++ SDK (`src/client/client.cpp`) is the
reference implementation; `include/rstratix/net/protocol.hpp` holds the constants.

## Framing

All integers are little-endian. `varint` is unsigned LEB128, `svarint` is zig-zag
LEB128, and `str` is `varint length` followed by raw bytes.

```
frame = u32 len | u8 op | u32 corr | body        (len = 5 + |body|)
```

- `corr` (correlation id) pairs a request with its reply (`OK` or `ERR`, same `corr`).
  `corr = 0` means "no reply wanted" (fire-and-forget). The server pushes `MSG` and
  `DELIVER` frames with `corr = 0`.
- Requests on one connection are processed in order, except `FETCH` with `wait_ms > 0`,
  which completes asynchronously. Clients may pipeline any number of requests.
- Before `CONNECT` succeeds, only `CONNECT` and `PING` are accepted and frames are capped
  at 64 KB. After that the cap follows `max_payload` (0 = unlimited).
- A protocol violation closes the connection after the final `ERR` frame is flushed.

### Message encoding (`msg`)

```
u8 flags | varint offset | svarint timestamp_ms | str subject
[str key]                      flags & 0x01
[varint n, n × (str k, str v)] flags & 0x02   headers
[str reply_to]                 flags & 0x04
[str msg_id]                   flags & 0x08   dedup id
[svarint deliver_at_ms]        flags & 0x10   delayed delivery (absolute ms)
[svarint expires_at_ms]        flags & 0x20   TTL (absolute ms)
[u8 priority]                  flags & 0x40
str payload
```

The same encoding is used on disk, inside CRC-framed records.

### Errors

`ERR` body: `u8 code | str message`. Codes: 1 not_found, 2 already_exists,
3 invalid_argument, 4 limit_exceeded, 5 forbidden, 6 conflict, 7 no_responders,
8 rejected, 9 unavailable, 10 internal, 11 unauthenticated.

## Operations

| Op | Code | Request body | `OK` reply body |
|---|---|---|---|
| CONNECT | 1 | JSON `{user, password, token, client_id, protocol}` | JSON server info `{server, version, protocol, node_id, principal, connection_id, max_payload, tls}` |
| PING / PONG | 2 / 3 | – | PONG |
| PUB | 10 | `msg` | `puback` |
| PUB_EXCHANGE | 11 | `str exchange, msg` (subject = routing key; `""` = default exchange) | `puback` |
| PUB_STREAM | 12 | `str stream, svarint partition (-1 = partitioner), msg` | `puback` |
| PUB_QUEUE | 13 | `str queue, msg` | `puback` |
| PUB_BATCH | 14 | `str stream, varint n, n × msg` | `varint n, n × (varint partition, varint offset, u8 duplicate)` |
| PUB_QUEUE_BATCH | 15 | `str queue, varint n, n × msg` | `varint n, n × (u8 code, varint seq)`: per message, `code` 0 = enqueued (or a duplicate of `seq`), otherwise an error code (e.g. 4 limit_exceeded, 8 rejected) |
| PUB_TXN | 16 | `varint n, n × (u8 kind (0 stream, 1 queue), str name, svarint partition (-1 = by key), msg)` | `varint n, n × (varint partition, varint offset, u8 duplicate)`. All or nothing: any invalid item, unknown destination or full queue refuses the whole transaction with ERR. A committed transaction survives a crash. Messages carry an `x-txn` header |
| PUB_MULTI | 17 | `varint n, n × msg` (each message carries its subject) | `varint n, n × (u8 code, varint subscribers)`. Batched subject publishing: each distinct subject is matched once, stream and queue captures get one batched write, subscribers get every message. Subjects the caller may not publish to are refused individually |
| SUB | 20 | `str filter, str queue_group, varint max_msgs, varint sid` | – |
| MSG (push) | 21 | – | `varint sid, msg` |
| UNSUB | 22 | `varint sid` | – |
| FETCH | 30 | `str stream, varint partition, varint offset, varint max_msgs, varint max_bytes, varint wait_ms` | `varint n, n × msg` |
| OFFSETS | 31 | `str stream, varint partition, svarint ts (-1 earliest, -2 latest, else time)` | `varint start, varint end, varint at, varint partitions` |
| Q_CONSUME | 40 | `str queue, varint prefetch (0 = unlimited)` | `varint consumer_id` |
| DELIVER (push) | 41 | – | `str queue, varint consumer, varint tag, varint delivery_count, u8 redelivered, msg` |
| Q_CANCEL | 42 | `str queue, varint consumer_id` | – |
| Q_ACK | 43 | `str queue, varint tag, u8 multiple` | – |
| Q_NACK | 44 | `str queue, varint tag, u8 requeue, svarint delay_ms (-1 = backoff policy)` | – |
| Q_TERM | 45 | `str queue, varint tag` | – |
| Q_PROGRESS | 46 | `str queue, varint tag` (renews the lease: resets the ack deadline, never past `max_lease_ms`) | – |
| Q_GET | 47 | `str queue, varint max` | `varint n, n × deliver-body` |
| Q_PREFETCH | 48 | `str queue, varint consumer_id, varint prefetch` | – |
| Q_ACK_BATCH | 49 | `str queue, varint n, n × varint tag` | `varint acked` (unknown or already-settled tags are skipped) |
| Q_CANCEL_JOB | 55 | `str queue, varint seq` | `u8 outcome`: 0 = pending job removed, 1 = job was in flight (settled; the worker's next renewal, ack or nack fails with "job cancelled"), 2 = not found (already completed or cancelled). Needs publish or manage permission |
| Q_PAUSE | 56 | `str queue, varint consumer, u8 paused` | `varint in_flight`: no new deliveries while paused; leases continue. Graceful drain = pause, wait for 0, `Q_CANCEL` |
| G_JOIN | 50 | JSON `{group, member_id?, client_id, streams[], session_timeout_ms, assignor, exclusive}` | JSON group state |
| G_HEARTBEAT | 51 | JSON `{group, member_id}` | JSON group state |
| G_LEAVE | 52 | JSON `{group, member_id}` | – |
| G_COMMIT | 53 | `str group, str stream, varint partition, varint offset, varint generation, str member_id` | – |
| G_OFFSET | 54 | `str group, str stream, varint partition` | `u8 has, varint offset` |
| ADMIN | 60 | JSON admin request ([API.md](API.md#admin-operations)) | JSON result |

`puback` = `varint subscribers, varint n, n × (str stream, varint partition, varint
offset, u8 duplicate), varint m, m × (str queue, varint seq)`.

Group state JSON: `{group, member_id, generation, assignment: [{stream, partition}],
members: [...]}`. `assignment` contains only partitions the member owns *now*. With
cooperative rebalancing, newly assigned partitions appear in a later heartbeat, once
the previous owner has released them. Members should commit with their `member_id`;
commits for partitions they no longer own fail with `conflict`.

## Semantics notes

- **Request/reply.** The requester subscribes to an inbox (`_INBOX.<random>.*`) and
  publishes with `reply_to` set. If a request matches no subscriber, stream or queue,
  the server publishes a message with header `status: 503` to `reply_to`.
- **Queue groups.** Within one core subscription group, each message goes to exactly
  one member.
- **Delivery tags** are unique per queue and are equal to the queue sequence number.
- **Ordering.** A partition and a FIFO queue (per priority level) preserve publish
  order. Redelivered messages keep their original position.

### Batching

`PUB_QUEUE_BATCH` and `Q_ACK_BATCH` carry many jobs or acks in one frame. The broker
handles each batch under one lock, with one store write (or one ack-journal write) and
one durability wait. Each message still gets its own result: dedup, overflow policy and
the node's `max_tasks` limit apply per message. Clients should accumulate briefly (for
example 1 ms or 500 messages) and send one batch. This is the same trade-off as Kafka's
`linger.ms`.


## Leases

A delivery is a lease held by the connection that received it. Only that connection can
ack, nack, term, renew (`Q_PROGRESS`) or batch-ack it; another connection gets
`forbidden`, including on replicated queues. When the lease expires (`ack_wait_ms`), or the
connection closes, the job is requeued. A late ack from the old holder then fails and does
not settle the redelivered job. `Q_CANCEL`, `Q_PREFETCH` and `Q_PAUSE` act only on
consumers of the calling connection.


## Sharded queues

A queue created with `"shards": N` (2–64) is N independent queues behind one name, each
with its own lock and store.

- **Routing:** a job goes to a shard chosen by its message id (so deduplication works),
  else by its key (so order holds per key), else round-robin per batch.
- **Delivery tags:** a tag carries the shard in its low 6 bits (`tag = seq << 6 | shard`),
  so acks, nacks, renewals and `Q_CANCEL_JOB` find their shard. Clients pass tags back
  unchanged.
- **Consumers:** a consumer attaches to every shard under one consumer id; prefetch
  applies per shard.
- **Unsharded queues:** tags are plain sequences, as before.
