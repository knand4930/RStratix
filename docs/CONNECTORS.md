# Connectors and stateful processing

Audience: operators who move data between RStratix and other systems, and developers who add
a kind of connector.

`rstratix-connect` is a program of its own that runs **sources** (something else → a stream),
**sinks** (a stream → something else) and **processors** (streams → a stream, with state). It is
a client: it can run on any machine, against one node or a cluster, and a slow or broken
outside system takes nothing from a broker.

| Kind | Does | Guarantee |
|---|---|---|
| `source:file` | one message per line of a file that only grows | every complete line is stored **exactly once and in order**, however often the program or a node is killed |
| `sink:http` | one request per message | **at least once**: after a crash or a missing answer a message is sent again, with the same `Idempotency-Key` |
| `process:window` | counts, sums, minima, maxima and averages per key and window of time | every input message counts **exactly once**, every result is stored once |
| `process:join` | pairs of messages of two streams with the same key and close times | the same |
| `process:lookup` | adds the newest value of a second stream, kept like a table | the same |

More kinds are written in C++ ([below](#another-kind)). Kafka Connect plugins do not run in it.

## Start

```bash
rsxctl stream create access --partitions 1 --producer-sequences

cat > connect.json <<'X'
{
  "endpoints": ["10.0.0.1:7420", "10.0.0.2:7420", "10.0.0.3:7420"],
  "token_file": "/etc/rstratix/connect.token",
  "connectors": [
    {"name": "access-log", "type": "source:file", "stream": "access",
     "settings": {"path": "/var/log/app/access.log"}},
    {"name": "billing", "type": "sink:http", "stream": "orders", "tasks": 2,
     "dead_letter_stream": "orders-refused",
     "settings": {"url": "https://billing.example/events"}}
  ]
}
X
rstratix-connect connect.json --check     # reads the file, connects to nothing
rstratix-connect connect.json
```

It runs until SIGINT or SIGTERM and prints the state of all connectors as one JSON line per
minute: `state` (`running` or `failing`), `records`, `error`, for sources and sinks
`retries`, `refused`, `position`, for processors `late`, `skipped`, `state_bytes`. Errors go to the log at once. A connector that fails is started again with growing
pauses; the others go on. No service unit is installed for it: run it under systemd or
another supervisor that starts it again.

## Settings

At the top: `endpoints` (default `127.0.0.1:7420`), `token` or `token_file`, `user` and
`password_file`, `tls`, `tls_ca`, `tls_cert`, `tls_key`, `connectors`. An unknown setting is an
error, here and below.

| Connector | Default | Meaning |
|---|---|---|
| `name` | needed | keeps the connector's place: **do not rename a running connector**, it would begin again |
| `type`, `stream` | needed | the stream is what a source writes, a sink reads, a processor writes |
| `batch` | 500 | messages per publish or fetch, at most 10,000 |
| `key` | the name | sources, stream with several partitions: decides the partition, always the same one |
| `group` | `connect-<name>` | sinks: the consumer group |
| `tasks` | 1 | sinks: members of the group; processors: threads that share the partitions; at most 64, more than there are partitions is no use |
| `dead_letter_stream` | none | sinks: where refused messages go |
| `retry_min_ms`, `retry_max_ms` | 100, 30000 | pauses between attempts; doubled each time |
| `settings` | `{}` | those of the kind |

Permissions: a source needs publish and consume on its stream (it asks how far it got); a sink
needs consume on the stream and the group, and publish on the dead letter stream. A processor
needs consume on the inputs, publish and consume on the output and the state stream, and
manage on the state stream if it is to create it.

## `source:file`

`path`, `max_line_bytes` (1 MiB).

- The stream needs `producer_sequences`. The offset behind each line is its sequence number,
  so the stream itself knows how far the source got and nothing is stored elsewhere.
  Deleting the stream, or forgetting the producer (`max_producers`), starts the file again.
- Empty lines are skipped. The last line is read once its line break is written.
- All lines go to one partition, which keeps their order.
- **The file must only grow.** If it is replaced or cut, the source stops with an error, as it
  cannot know what it missed. For rotated logs, write each file under a new name and give it a
  connector with a new name. Following a rotation automatically is not supported. A file that
  is cut and has grown past the old position again is not noticed.

## `sink:http`

`url`, `method` (`POST`), `headers` (object), `timeout_ms` (10000), `ca_file`, `verify_tls`
(true). The body is the payload; `X-Message-Key` is the key; `Idempotency-Key` is
`stream/partition/offset`. A receiver that must not act twice remembers these keys.

| Answer | Then |
|---|---|
| 2xx | done |
| no answer, 3xx, 5xx, 401, 403, 404, 407, 408, 421, 425, 429 | sent again, without limit |
| any other 4xx | the message is refused: it goes to the dead letter stream with the headers `x-connect-source` and `x-connect-error`. **Without a dead letter stream the sink stops there** and tries again later |

- Messages of a partition are sent one after the other, so the order is kept and one that has
  to wait holds up its partition. More partitions and `tasks` give more requests at a time.
- Each request opens a connection. This is no sink for tens of thousands of messages a second.
- While the receiver is away the sink keeps its place in the group.

## Processors

```json
{"name": "sales", "type": "process:window", "inputs": ["orders"], "stream": "sales-per-minute",
 "time_field": "at", "grace_ms": 5000, "tasks": 3,
 "settings": {"size_ms": 60000, "aggregates": [{"op": "count"}, {"op": "sum", "field": "amount"}]}}
```

sends, for every key and minute, `{"key":"7","start":...,"end":...,"count":12,"sum_amount":340}`.

| Setting | Default | Meaning |
|---|---|---|
| `inputs` | needed | one stream for `window`, two for `join` (left, right) and `lookup` (messages, table), **with the same number of partitions** |
| `time_field` | none | the event time: a number of ms in the JSON payload. Without it, the time of publishing |
| `grace_ms` | 0 | how far messages may be out of order |
| `state_stream` | `<stream>-state-<name>` | created when missing, with the replicas of the inputs |
| `max_state_bytes` | 268435456 | per partition; more state is an error. The state is kept in memory |

- **`window`:** `size_ms`, `advance_ms` (less than the size gives overlapping windows), `aggregates`
  with `op` `count`, `sum`, `min`, `max` or `avg`, `field`, and `as` for the name of the result.
- **`join`:** `within_ms`, `type` `inner` or `left`. Sends `{"key","left","right"}` for every pair.
  With `left`, a left message without a partner is sent with `"right":null` once none can come.
- **`lookup`:** `type` `left` or `inner`. An empty payload deletes a table entry. Which value
  applies is decided by the order in which the two messages are read, not strictly by time.

**What to know**

- Messages are grouped by their **message key**. To group by a field, publish with that field
  as the key.
- **Time comes from messages.** A window is sent when a later message *of the same
  partition* passes its end by `grace_ms`; in a join both inputs must go on. While a
  partition is quiet, its last windows wait. Messages that come later than that are left out and
  counted as `late`; those without the time or with a broken payload as `skipped`.
- The output needs `producer_sequences`; do not change its number of partitions, or that of the
  inputs, while a processor uses it.
- A changed `size_ms`, aggregate or join needs a new `name`: it begins with an empty state.
- Input messages must be kept (retention) until they are processed. If some were deleted, the
  processor stops with an error rather than leave them out.
- All results of one message are stored in one step, which must fit into `max_payload`, if set.
  A join in which one message has very many partners makes large steps.

**How it is exactly once.** Everything a step does (how far the inputs were read, the changes of
the state, the results) is **one message** in the state stream, numbered without gaps, and the
broker refuses a number it already has. So the step is stored entirely or not at all, and when
two programs run the same processor by mistake, only one of them can take each step. Results
are sent after that, with sequence numbers of their own; after a crash those of the last step are
sent again and the broker drops the repeats. The state stream is compacted and holds a snapshot at
least every 1,000 steps.

This is the guarantee of these processors, up to and including the output stream. What a
consumer does with the results is its own matter, and Kafka Streams programs are untested.

## Another kind

Implement `Source` or `Sink` of `include/rstratix/connect/connector.hpp`, register it and run
it with `Runner`:

```cpp
connect::Sinks::instance().add("print", [](const json::object&) { return std::make_unique<Print>(); });
connect::Runner r(brokers, {config});   // "type": "sink:print"
```

- A **source** gives every record a position that only grows and always means the same record,
  and can go on behind any position. Restarting without loss or repetition follows from that.
- A **sink** answers `done`, `retry` or `refused` for each message.
- A **processor** (`Processor` of `processor.hpp`, registered with `ProcessorKinds`) keeps everything it
  must remember in the state of its `Context`, and nothing in its own members.

The library is `rstratix_connect_lib` in this source tree; it is not installed as a package.

## Tested

`rstratix_tests connect/` covers restarts, unfinished lines, a cut file, a receiver that fails or
hangs up, refused messages and the loss of a leader; for processors it compares windows and
joins with a batch computation over the same input, with interruptions, two programs at once,
compaction of the state and lost leaders.

With real processes on one machine (three nodes and the program, killed with SIGKILL; the
test programs are not in the repository):

- file → stream → HTTP receiver that fails 4 % of the requests, three runs of 7 minutes:
  908 kills of the program and 126 of nodes; 236,860 lines, all stored once and in order. The
  receiver got every message; 6,662 came more than once, always with the same key.
- windows, two programs running the same processor, two runs of 7 minutes: 705 kills of a
  program and 88 of nodes; 186,828 messages, 146,011 results: none missing, wrong or doubled.

Not tested: nodes on separate machines, receivers over TLS, files on network file systems,
runs of days, states of gigabytes, limits of throughput.
