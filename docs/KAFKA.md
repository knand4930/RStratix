# Kafka clients

Audience: engineers who want to connect existing Kafka applications to RStratix, and
operators who run the listener.

RStratix speaks the Kafka wire protocol on a port of its own. The protocol is implemented
in this repository; no Kafka code is embedded, linked or needed. A Kafka topic **is** an
RStratix stream: the same data can be written by a Kafka producer and read by an RStratix
consumer, and the other way round.

It covers the APIs listed below, not all of Kafka. Check [what differs](#what-differs-from-kafka)
before moving an application.

## Turn it on

```
kafka_port = 9092
```

| Setting | Default | Meaning |
|---|---|---|
| `kafka_port` | 0 (off) | TCP port, on `tcp_host`. Uses TLS when the broker listener does |
| `kafka_advertised` | automatic | the address clients are told to use: `host:port`, or in a cluster `1=host:port,2=host:port,3=host:port` by `replication_id` |
| `kafka_auto_create_partitions` | 0 (never) | topics created on first use get this many partitions |
| `kafka_topic_leaders` | 1 | in a cluster: leaders of a new topic, see [below](#several-leaders-for-one-topic) |
| `kafka_topic_replicas` | 0 (every node) | in a cluster: copies of a new topic whose creator names no replication factor (-1), and of topics created on first use (since 0.19) |
| `kafka_max_txn_bytes` | 64 MiB | largest open transaction; its records are held in memory until the commit |
| `auth_scram_iterations` | 0 (off) | SCRAM logins, see [below](#authentication) |
| `oidc_issuer`, `oidc_audience` | empty (off) | OAUTHBEARER logins, see [below](#authentication) |

`kafka_advertised` is needed when clients reach the server through NAT, a proxy or a name:
a Kafka client connects first to its `bootstrap.servers`, then to the advertised address.
In a cluster it is also needed when the nodes use different `kafka_port`s: without it a node
assumes that the others use its own port.

## Supported APIs and versions

A request for any other API or version closes the connection, as a Kafka broker does (the
log says `UNSUPPORTED_VERSION` with the API and version). An unknown version of
`ApiVersions` is answered with error 35 and the list, from which clients pick.

| API | Versions | | API | Versions |
|---|---|---|---|---|
| Produce | 3–8 ¹ | | CreateTopics | 0–4 |
| Fetch | 4–11 | | DeleteTopics | 0–3 |
| ListOffsets | 1–5 | | CreatePartitions | 0–1 |
| Metadata | 0–8 | | DescribeConfigs | 0–3 |
| ApiVersions | 0–3 | | SaslHandshake | 0–1 |
| FindCoordinator | 0–2 | | SaslAuthenticate | 0–1 |
| JoinGroup | 0–4 | | InitProducerId | 0–1 |
| SyncGroup | 0–2 | | AddPartitionsToTxn ² | 0–2 |
| Heartbeat | 0–2 | | AddOffsetsToTxn ² | 0–2 |
| LeaveGroup | 0–2 | | EndTxn ² | 0–2 |
| OffsetCommit | 2–6 | | TxnOffsetCommit ² | 0–3 |
| OffsetFetch | 1–7 | | DescribeGroups | 0–4 |
| ListGroups | 0–2 | | DeleteGroups | 0–1 |

¹ Advertised from 0, because librdkafka looks for version 0 to recognise a broker;
versions 0–2 are refused.
² In a cluster, see [below](#transactions-in-a-cluster).

Record batches must have format v2 (Kafka 0.11 and later). Their CRC-32C is checked.
gzip, snappy, lz4 and zstd batches are decompressed by RStratix's own decoders.

## Tenant limits

A Kafka client logged in as a tenant is held to the tenant's quotas ([TENANTS.md](TENANTS.md)).
Over the publish or delivery rate its requests are answered later. The delay is not reported in
the response (`throttle_time_ms` stays 0).

## How things map

| Kafka | RStratix |
|---|---|
| topic, partition, offset | stream, partition, offset |
| record key, value, headers, timestamp | message key, payload, headers, timestamp |
| null value (tombstone) | empty payload with the header `kafka-null-value` |
| committed offsets | the offsets of the RStratix consumer group with that name (single node); the replicated stream `__kafka_offsets` (cluster) |
| `cleanup.policy=compact` | `compact` |
| `retention.ms`, `retention.bytes`, `segment.bytes`, `max.message.bytes` | `retention_ms`, `retention_bytes`, `segment_bytes`, `max_msg_size` |

Topics created by Kafka clients track producer sequences (`producer_sequences`). A stream
created another way works too; without that setting, repeats of an idempotent producer are
recognised only within its deduplication window.

## Delivery guarantees

- **`acks`**: 1 and `all` mean the same: stored on this node according to its `fsync`
  policy, or on a majority of the cluster for a replicated topic. With `acks=0` a failed
  request closes the connection.
- **Idempotent producers** (`enable.idempotence=true`): a repeated batch is not stored
  again and gets its first offset back; a gap is refused. This holds across a restart and
  a change of leader.
- **Transactions, one node:** records are held in memory and written to the partitions
  only by the commit, together with the consumer offsets, through one record in the
  transaction log. No consumer, not even `read_uncommitted`, sees a record of an open or
  aborted transaction. A new instance with the same `transactional.id` fences the old one,
  also across a restart. A transaction that was open when the broker stopped is aborted.
  Within the commit, records of different partitions appear one after another, not at the
  same instant.
- After a commit whose answer was lost **because the broker crashed**, the transaction is
  either complete or absent, but the producer is not told which: it gets a fatal error, as
  when it is fenced, and must continue from the committed offsets.
- **Transactions, cluster:** see [below](#transactions-in-a-cluster).
- **Reading offsets while a transaction is open:** a consumer that asks for its group's
  offsets, while an open transaction may still change them, is told to ask again
  (`UNSTABLE_OFFSET_COMMIT`). So a consumer that takes over from a dead one waits until the
  dead one's transaction ends, at the latest at its timeout. Kafka does this only for
  clients that ask for it; here it holds for all. Very old clients may not know the error.

## In a cluster

- Topics are replicated streams. The replication factor can be 2 up to the number of nodes
  (before 0.19: only that number). A topic with as many copies as nodes also gets one on nodes that are
  added later; with fewer, the cluster [chooses the nodes](REPLICATION.md#which-nodes-hold-a-copy).
- Clients see every node as a broker, and in a topic's metadata only the nodes that hold it. The list
  of in-sync replicas is that same list: it does not show a follower that is behind or down.
- `kafka-reassign-partitions.sh` is not supported; use `rsxctl replicas place stream TOPIC`.
- Streams that exist on one node only are not shown to Kafka clients.
- All partitions of a topic have the same leader, unless it was created with
  [several](#several-leaders-for-one-topic).
- Creating a topic is answered when its leaders are elected (after 10 s at the latest), and a
  list of topics waits up to 3 s for the first leader of a new one.
- The node leading `__kafka_offsets` coordinates every consumer group. When it fails, the
  committed offsets are on the others; members join again.

### Several leaders for one topic

With one leader, one node takes all writes of a topic. `kafka_topic_leaders = N` spreads the
partitions of new topics over up to N leaders on different nodes. For one topic, set
`rstratix.leaders` when creating it:

```bash
kafka-topics.sh --bootstrap-server n1:9092 --create --topic events --partitions 12 --config rstratix.leaders=6
```

- Clients need no change: they send to the leader of each partition, as with Kafka.
- The number cannot be changed later, and is at most the number of partitions.
- What it costs, and what else changes: [REPLICATION.md](REPLICATION.md#several-leaders-for-one-stream).

### Transactions in a cluster

A transaction can write to any topics and commit offsets, and survives the loss of a node at
any point.

- **How it works.** The records and offsets of an open transaction are kept in a replicated
  stream of their own, `__kafka_transactions`. The node leading it coordinates all
  transactions. The commit is one record in it. After that the coordinator writes the records
  to their topics. If it fails, the next one goes on; topics recognise what they have by the
  producer's sequence numbers.
- **No consumer sees a record of an open or aborted transaction**, not even with
  `read_uncommitted`. After a commit, partitions become readable one after another. If the
  coordinator fails right after a commit, the rest follows when the next one has taken over.
- **Topics need `producer_sequences`**, which topics created by Kafka clients have. Others are
  refused with `INVALID_TXN_STATE`.
- **Size:** `kafka_max_txn_bytes` for one transaction, eight times that for all open ones
  together. They are held in the coordinator's memory.
- **Cost:** every record is replicated twice, and all transactions go through one node. Use
  them where they are needed, not for every topic.
- **A transactional id that nobody uses for seven days is forgotten.**
- **Upgrade every node first.** Older versions do not answer the coordinator's requests, and
  transactions then wait.

## Authentication

Kafka clients use the accounts, roles, tenants, quotas and allowlist of the broker
listener. Producing needs publish permission on the topic, fetching consume permission on
the topic, groups consume permission on the group's name, topic administration manage
permission.

- `SASL/PLAIN`: RStratix user and password. For an access token use the user name `token`
  and the token as the password. PLAIN sends the secret itself: use it with TLS.
- `SASL/SCRAM-SHA-256` and `SCRAM-SHA-512`: set `auth_scram_iterations` (4096 or more,
  for example 16384). The server then stores SCRAM verifiers next to the password hash,
  when a password is set and at the next password login of an existing user. A verifier is
  cheaper to attack than the Argon2id hash if the user file is stolen; that is why SCRAM
  is off by default. Users of a static `auth_file` cannot use SCRAM.
- `SASL/OAUTHBEARER` (on the development branch for 0.19): JWT access tokens of the issuer in
  `oidc_issuer`, see [OPERATIONS.md](OPERATIONS.md#login-through-openid-connect). Offered only
  when an issuer is configured. The answer to a login tells the client how long it lasts, and
  clients that support it (KIP-368) log in again on the open connection before that; other
  connections are closed when the token expires. A connection cannot change its user or tenant.
  Tokens can be replayed until they expire: use TLS.
- Mutual TLS: the certificate's subject, as on the broker listener.

## What differs from Kafka

- No fetch sessions, static group membership (`group.instance.id`), leader epochs,
  delegation tokens, ACL administration, log directories, or changing topic settings
  through Kafka tools (use `rstratix` or the API).
- The new consumer protocol (`group.protocol=consumer`) and share groups are not
  available; the classic protocol, the default, is.
- Fetched batches are not compressed, and keep no producer id.
- An empty key is read back as no key. A null header value becomes an empty one.
- The metadata string of a committed offset is not kept.
- `retention.ms` is unlimited unless set; Kafka's default is seven days.
- Topic settings that are not in the table above are refused, instead of ignored.
- Kafka Connect is untested.

## Tested with

Kafka 4.4's own tools and Java client, as external test programs:
`KAFKA_HOME=... tools/kafka-interop.sh build/rstratixd` creates and changes topics, sends
5,000 records with each codec, runs an idempotent and a transactional producer, reads with
two group members, inspects, resets and deletes a group, and logs in with PLAIN and SCRAM. The unit tests
(`rstratix_tests kafka/`) cover the protocol without Java, including damaged input,
restarts, the loss of a leader, and transactions on three nodes. Exactly-once processing was
tested with the Java client and with Kafka Streams on three machines, while nodes were killed,
cut off or powered off every few seconds ([evidence](PRODUCTION-READINESS.md#reproducing-the-evidence)).

Other clients, each on 2026-12-24 against three nodes with replicated topics (test programs not
in the repository):

| Client | Version | Tried |
|---|---|---|
| librdkafka, through confluent-kafka for Python | 2.16.0 | all five codecs, groups (also `cooperative-sticky`), transactions with offsets |
| kafka-python | 3.0.13 | produce, groups, admin |
| franz-go | 1.22.5 | produce, groups, consume-transform-produce transactions |
| sarama | current on that day | produce, groups |
| segmentio/kafka-go | 0.4.51 | produce, groups |
| KafkaJS | 2.2.4 | produce, groups, transactions |
| Kafka Streams | 4.4.0 | `exactly_once_v2`: repartition, table join, windows, state restored after kills |

## Watching it

Metrics: `rstratix_kafka_connections`, `rstratix_kafka_requests_total`,
`rstratix_kafka_records_in_total`, `rstratix_kafka_records_out_total`,
`rstratix_kafka_protocol_errors_total`, `rstratix_kafka_produce_us`. Connections appear in
the connection list with the channel `kafka` or `kafka+tls`.
