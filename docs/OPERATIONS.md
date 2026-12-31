# Operating RStratix

> Installation, systemd, profiles, components, upgrades and sizing: see [INSTALL.md](INSTALL.md).
> Tokens, users, per-service authentication and the `rstratix` CLI: see [ADMIN.md](ADMIN.md).
> Note: since v0.2 listeners bind `127.0.0.1` by default; expose them explicitly with authentication or an allowlist.

## Configuration

Sources, from lowest to highest precedence: built-in defaults → `--config=FILE`
(`key = value`) → `RSTRATIX_<KEY>` environment variables → `--key=value` flags.
`rstratixd --help` lists every key with its description and marks the ones that can
change at runtime. See [`config/rstratix.conf`](../config/rstratix.conf) for an example.

- **Unlimited by default.** Every limit uses `0` for unlimited: `max_connections`,
  `max_payload`, `max_record_bytes`, `max_streams`, `max_queues`, `max_exchanges`,
  `max_subscriptions` and `publish_rate`.
- **The finite defaults are safeguards.** `max_pending_bytes = 64 MiB` bounds the
  per-connection outbound buffer so one slow consumer cannot exhaust memory. Set it to
  `0` to disable. Frames sent before authentication are capped at 64 KB, so
  unauthenticated peers cannot make the server allocate large buffers.
- **Runtime changes.** Dynamic keys (log level, rate limits, buffer limits, fsync
  policy for new logs, and others) can be changed without a restart:
  `rsxctl config set publish_rate 5000` or `PUT /api/v1/config/publish_rate`. The
  network layer picks them up within one second.
- **Per-object overrides.** Each stream and queue can override `segment_bytes`, `fsync`,
  retention, deduplication and its strategies.

### Durability levels

| `fsync` | Guarantee when the ack is sent | Typical use |
|---|---|---|
| `always` | on stable storage (`fdatasync`) before the ack | financial, ledger, task queues that must not lose work |
| `interval` (default, `fsync_interval_ms=50`) | in the OS page cache; a power failure loses about the last 50 ms, and never more than one segment (at most 256 MiB) when producers outrun the disk. A process crash loses nothing | general streaming |
| `never` | page cache only, flushed by the OS | caches, metrics, replayable data |

A process crash (SIGKILL, OOM) never loses acknowledged data in any mode, because the
data is already in the kernel page cache. Only a power or kernel failure can lose the
unsynced window.

**Files named `*.log.lost`** after a power failure hold messages written after a part of the log that
did not reach the disk. RStratix sets them aside, logs a warning and does not read them. With
`fsync=always` none of them had been confirmed. Delete them when you do not want to examine them.

## Security

1. **Authentication.** Create users and roles from
   [`config/auth.example.json`](../config/auth.example.json). Generate secret hashes
   with `rsxctl hash-password '<secret>'`, then start with `auth_file=/path/auth.json`.
   Without an `auth_file` the broker runs open and logs a warning at startup.
2. **TLS.** Set `tls_cert`, `tls_key` (PEM). For mutual TLS also set
   `tls_ca` and `tls_verify_client=true`, then map certificate subjects to users with
   `"tls_subject": "O=acme,CN=device-17"` (RFC 2253, most specific attribute first).
   Both listeners share the TLS context.
   **New certificates need no restart:** replace the files and send `SIGHUP` (or call
   `rstratix config reload`). The next handshakes use them; open connections stay as they are.
   This covers the listeners and the connections between replicas
   (`replication_tls_*`). If the files are not usable, for example a key that does not fit,
   an error is logged and the old ones stay in use. QUIC (`quic_port`) still needs a restart.
   `rstratix_tls_certificate_expiry_seconds` is the end of the certificate in use, for an
   alert.
3. **Rotating users or keys.** Edit the auth file and send `SIGHUP`, or `kill -HUP
   $(pidof rstratixd)`. Open connections keep their session; new ones use the new rules.
4. **Multi-tenancy.** Give each tenant a role scoped to its own subject prefix
   (`acme.>`) and resource glob (`acme-*`). Add `deny_*` entries for reserved prefixes.
5. **Audit.** `AUDIT principal=… action=… target=… result=allow|deny` lines go to
   stderr. Ship them with your log pipeline.
6. **Central login.** Access tokens of an OpenID Connect or OAuth 2 server are accepted next
   to RStratix's own accounts, see [below](#login-through-openid-connect).

### Login through OpenID Connect

Since 0.19. RStratix checks JWT access tokens of one issuer
itself, with the issuer's public keys. Tokens, users, certificates and `auth_file` keep
working as before: only a JWT whose `iss` is `oidc_issuer` goes this way. It was tested with
an issuer made for the tests, not yet with a particular identity product. As Kafka clients,
librdkafka and the Java client of Kafka 4.1 logged in and renewed tokens of 8 seconds on open
connections.

```ini
auth_required     = true
oidc_issuer       = https://id.example.com/realms/prod   # exactly as in the tokens
oidc_audience     = rstratix
oidc_roles_claim  = realm_access.roles
oidc_role_map     = mq-admins=cluster_admin, mq-apps=app
oidc_tenant_claim = org                                  # optional
```

| Setting | Default | Meaning |
|---|---|---|
| `oidc_issuer` | empty (off) | the issuer. `https://`, or `http://` on this machine only |
| `oidc_audience` | none, required | comma list; a token must be for one of them |
| `oidc_algorithms` | `RS256,ES256` | accepted signatures. There are no others |
| `oidc_jwks_file` | empty | read the public keys from this file; the issuer is then never contacted |
| `oidc_ca` | system | CA bundle for the connection to the issuer |
| `oidc_name_claim` | `sub` | the user's name. Take a claim that users cannot change themselves |
| `oidc_roles_claim` | `roles` | an array, or words in one string such as `scope`. `a.b` means `b` inside `a` |
| `oidc_role_map` | empty | `claim value=role,...`; other values then give nothing. Without it the values are names of roles |
| `oidc_default_role` | empty | the role of a token that gives none. Empty: it is refused |
| `oidc_tenant_claim` | empty | the tenant. A token without it is refused |
| `oidc_tenant_optional` | `false` | accept such tokens. Their users are in no tenant and **not confined** |
| `oidc_clock_skew_ms` | 30000 | tolerated clock difference, at most 5 minutes |
| `oidc_refresh_ms` | 300000 | how often the keys are read again |
| `oidc_cache_ms` | 86400000 | how long they stay in use when the issuer does not answer |
| `oidc_kid_refresh_ms` | 10000 | see "Key rotation" |

All of them need a restart. Set them on every node of a cluster.

- **Sending the token.** Where an RStratix token goes: `Authorization: Bearer`, the token of
  the native protocol and of UDP, `?token=` or `connect` on a WebSocket, `AUTH` for the cache,
  the sign-in of the dashboard, `rstratix login`, and
  [`OAUTHBEARER`](KAFKA.md#authentication) for Kafka clients. It is allowed where the method `token` is. The limit is 12 KiB, and 16 KiB for all
  headers of an HTTP request.
- **Roles** are the built-in ones and those made with `rstratix role create`, not those of an
  `auth_file`. Without `oidc_role_map` whoever controls the claim can give out
  `super_admin`: use the map unless the claim holds roles made for RStratix only.
- **Tenants** confine as always ([TENANTS.md](TENANTS.md)): register the tenant first. On a
  single node where no tenant was ever registered, the default `unknown_tenant = auto` takes the
  name as a label that confines nobody. Set `unknown_tenant = refuse` to rule that out.
- **Expiry.** Connections of the native protocol, WebSocket, cache and Kafka are closed within
  about a second after the token expires (plus `oidc_clock_skew_ms`). A Kafka client renews by
  itself. A client of the native protocol may send `CONNECT` again on the open connection
  with a new token; the client library does not, so connect again with it.
- **No revocation.** A token is valid until it expires, also when the issuer has blocked the
  user. Let the issuer give tokens a short life.
- **Key rotation** needs no restart. The keys are read every `oidc_refresh_ms`. A token with an
  unknown key id is refused and has them read early, at most once per `oidc_kid_refresh_ms`,
  so that the next attempt succeeds. `SIGHUP` reads them at once. A key that the issuer has
  removed is no longer accepted; open connections stay until their token expires.
- **Issuer offline.** A thread of its own fetches the keys, a login never waits for it. Logins go
  on for `oidc_cache_ms`. The keys are kept in memory only: a node that starts while the issuer
  is away refuses these tokens until it is back. `oidc_jwks_file` avoids that.
- **A refused token** gets the same short answer whatever is wrong. The reason is in
  `rstratix auth history --failures` and in the log, without the token.
- **Metrics.** `rstratix_oidc_keys` (0: nobody can log in this way),
  `rstratix_oidc_key_reads_total`, `rstratix_oidc_key_read_errors_total`.

## Deployment

### Bare metal / VM
```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release && cmake --build build
sudo install build/rstratixd build/rsxctl /usr/local/bin/
rstratixd --config=/etc/rstratix/rstratix.conf
```
Raise the file-descriptor limit (`LimitNOFILE=1048576` in systemd) for large connection
counts. Put `data_dir` on a dedicated XFS or ext4 volume.

### Docker
`docker compose -f deploy/docker/docker-compose.yml up --build` starts RStratix with
Prometheus (`:9090`) and Grafana (`:3000`, with the "RStratix overview" dashboard
provisioned). The image runs as non-root UID 10001, uses `tini` as PID 1, keeps data in
the `/data` volume and has a `/healthz` health check. Settings can be overridden with
`RSTRATIX_*` environment variables.

### Kubernetes
`kubectl apply -f deploy/k8s/rstratix.yaml` (and `servicemonitor.yaml` if you run the
Prometheus Operator) creates:
- a StatefulSet with a persistent volume, readiness and liveness probes, and a hardened
  security context (read-only root filesystem, all capabilities dropped);
- the config as a ConfigMap and the auth file as a Secret;
- client and headless Services, and a PodDisruptionBudget.

**Keep `replicas: 1` with this manifest.** It does not set the replication settings, so
extra pods would be independent brokers. With one pod, availability comes from fast,
crash-safe restarts on durable storage. For replicated queues and streams, configure three nodes as
in [Three-node cluster](#three-node-cluster). `terminationGracePeriodSeconds: 60` gives the broker time to flush and compact
its metadata on SIGTERM.

### Three-node cluster

Replicated queues and streams need three machines. See [REPLICATION.md](REPLICATION.md#configure-three-nodes)
for the settings, including `http_host = 0.0.0.0`: the packaged config binds HTTP to
loopback, and the nodes cannot form a cluster with that default. The settings were tested
on three AWS machines in separate zones ([benchmarks/multi-node-aws.md](benchmarks/multi-node-aws.md)).

Open these ports between the nodes only:

- 7490: Raft.
- 7480: cluster API and admin.

Clients need 7420.

To add a node, or replace one that is lost for good, see
[Add, remove and replace replicas](REPLICATION.md#add-remove-and-replace-replicas).

## Monitoring

Main metrics (`/metrics`):

| Metric | Type | Meaning |
|---|---|---|
| `rstratix_messages_published_total`, `rstratix_bytes_published_total` | counter | ingress |
| `rstratix_publish_latency_seconds` | histogram | broker-side publish processing |
| `rstratix_core_deliveries_total` | counter | core pub/sub deliveries |
| `rstratix_connections`, `rstratix_websocket_sessions` | gauge | open sessions |
| `rstratix_net_bytes_in_total`, `_out_total` | counter | network I/O |
| `rstratix_queue_depth{queue}`, `rstratix_queue_unacked{queue}` | gauge | backlog / in-flight |
| `rstratix_stream_messages{stream}`, `rstratix_stream_bytes{stream}` | gauge | retained data |
| `rstratix_slow_consumers_total`, `rstratix_auth_failures_total`, `rstratix_dead_lettered_total`, `rstratix_unroutable_total` | counter | protection and error signals |
| `rstratix_publish_backpressure_waits_total`, `rstratix_publish_backpressure_timeouts_total` | counter | publishes held back for a lagging subscriber; subscribers that did not catch up within `subscriber_backpressure_ms` |
| `rstratix_cache_keys`, `rstratix_cache_memory_bytes`, `rstratix_cache_max_memory_bytes`, `rstratix_cache_connections` | gauge | cache size, memory against its limit, Redis-protocol connections |
| `rstratix_cache_hits_total`, `rstratix_cache_misses_total`, `rstratix_cache_commands_total`, `rstratix_cache_evicted_total`, `rstratix_cache_expired_total`, `rstratix_cache_oom_rejections_total` | counter | cache hit ratio, load, evictions, writes refused at the memory limit ([CACHE.md](CACHE.md#metrics)) |
| `rstratix_connections_total`, `rstratix_connections_rejected_total`, `rstratix_http_requests_total` | counter | connections accepted and refused (limits, login), HTTP requests |
| `rstratix_messages_consumed_total`, `rstratix_messages_acked_total`, `rstratix_messages_nacked_total`, `rstratix_ack_timeouts_total`, `rstratix_messages_expired_total` | counter | messages delivered, acknowledged, returned, not acknowledged in time, expired |
| `rstratix_delivery_latency_seconds`, `rstratix_processing_time_seconds` | histogram | queues: from publish to delivery, and from delivery to acknowledgement |
| `rstratix_fsync_seconds`, `rstratix_disk_latency_seconds` | histogram | flushes of log segments; the second counts large flushes per 16 MiB and decides whether the disk is under pressure |
| `rstratix_group_commit_requests_total`, `rstratix_group_commit_syncs_total` (counter), `rstratix_group_commit_sync_seconds` (histogram) | | durable writes, the flushes they shared, and how long those took |
| `rstratix_exec_wait_seconds` | histogram | time that work waited for a thread |
| `rstratix_cluster_transactions_total`, `rstratix_cluster_transaction_retries_total` | counter | `publish_txn` on a cluster: transactions stored at all destinations, steps that had to be repeated |
| `rstratix_kafka_cluster_commits_total`, `rstratix_kafka_cluster_timeouts_total` | counter | Kafka transactions on a cluster: applied, aborted by their timeout |
| `rstratix_udp_datagrams_total`, `rstratix_udp_datagrams_dropped_total`, `rstratix_udp_refused_total` | counter | UDP: received; dropped (malformed, address not allowed); refused (permission, quota, pressure, unknown destination) |
| `rstratix_trace_spans_exported_total`, `rstratix_trace_export_failures_total` | counter | spans accepted by the collector, failed requests to it |

Suggested alerts:
- `rstratix_queue_depth` growing for more than 10 minutes;
- `rate(rstratix_dead_lettered_total[5m]) > 0`;
- `rate(rstratix_slow_consumers_total[5m]) > 0`;
- `rate(rstratix_auth_failures_total[5m])` spikes;
- p99 of `rstratix_publish_latency_seconds` above your SLO;
- the volume more than 80% full;
- `rate(rstratix_cache_oom_rejections_total[5m]) > 0` (cache full with `noeviction`), or a falling cache hit ratio.

### Traces

Set `trace_endpoint` to the OTLP/HTTP address of any OpenTelemetry collector, for example
`http://127.0.0.1:4318/v1/traces`, and restart. RStratix then sends spans for HTTP requests
and for stream and queue publishes (native protocol), JSON-encoded.

- A request with a W3C `traceparent` (HTTP header, or message header on a publish) keeps its
  trace and its sampling decision. Of the others, `trace_sample_per_million` start a trace.
- `trace_headers` adds request headers such as an API key (never shown by the config API);
  `trace_ca` names a CA bundle for `https`.
- Spans are queued and sent by one thread. A slow or missing collector loses spans, counted
  by `rstratix_trace_spans_dropped_total`; it never delays a request.
- Not traced yet: delivery to consumers and replication.

## Log retention

By default a node keeps only the last **3 hours** of logs (`log_retention_ms =
10800000`). That applies to both the log files and the records the log store keeps in
memory:

- **Queries never return records older than the retention period**, including the
  dashboard's Logs page, `rstratix logs` and the logs API.
- **Expired log files are deleted continuously**, by the housekeeping loop
  (`retention_check_ms`). Cleanup also runs at every file rotation and resumes after a
  restart, because each file's start time is in its name.
- **The active file rotates by age**, after one twelfth of the retention period (between
  1 minute and 1 hour; 15 minutes for 3 hours). Expired records therefore always sit in
  closed files, which are removed whole.
- **The file being written is never deleted while in use.** It is closed and removed
  only if nothing was written to it for the whole retention period, so every record in
  it has expired.
- **`log_max_files` still limits the file count.**

To keep logs longer, set `log_retention_ms` in a `conf.d` drop-in and restart. For
example, `log_retention_ms = 604800000` keeps 7 days; `0` keeps logs forever.

## Tiered storage

Since 0.17. Old segments of a stream move to a second, larger and cheaper volume, or to an
S3-compatible object store, and stay readable at the same offsets.

```ini
tier_dir = /mnt/big/rstratix      # a directory for this node alone; read at start
```

```bash
rsxctl admin '{"op":"stream.update","config":{"name":"orders","tier_after_ms":86400000}}'
```

- **When a segment moves:** when it is full and older than `tier_after_ms`, or when the
  partition holds more than `tier_after_bytes` on the fast volume. Either is enough. The
  segment being written never moves.
- **How:** it is copied, synced, read back and compared. Only then is the local file
  deleted. A crash at any step leaves at least one complete copy, and the move is repeated.
- **Its own service:** `tiering` moves segments (`rstratix service status tiering`), so a slow volume
  or store does not hold up retention or anything else.
- **Retention** covers both volumes: expired segments are deleted from the second one too.
- **If the second volume is missing**, publishing and recent messages go on. Reads of moved
  messages fail with an error, never with a silent gap, and work again when the volume is
  back. `stream.info` shows how many segments are unreachable (`tiered_unreachable`).
  Failed moves are counted in `rstratix_tier_errors_total`: alert on it.
- **Backups** (`rstratix backup create`) include moved segments. A restore puts them back on
  the local volume, so it needs room for all of them.
- **Not possible:** with `compact`, and with storage other than `file`.
- **Going back:** once `tier_dir` has been set, versions before 0.17 refuse the data
  directory ([INSTALL.md](INSTALL.md)).

### In an object store

```ini
tier_dir = s3://my-bucket/node-1                 # bucket and prefix; the prefix is for this node alone
tier_s3_region = eu-central-1
tier_s3_credentials_file = /etc/rstratix/s3.keys # aws_access_key_id = ...  aws_secret_access_key = ...
# tier_s3_endpoint = https://minio.example:9000  # for a store other than Amazon S3
# tier_s3_ca_file = /etc/rstratix/ca.pem
# tier_cache_bytes = 268435456                   # memory for blocks of 4 MiB that were read
```

Everything above applies, and:

- **Credentials** need `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject` and
  `s3:AbortMultipartUpload` on the prefix, and `s3:ListBucket` on the bucket (without it S3 answers
  403 instead of 404 for an object that is not there, and the first start fails). The file is
  read again for every request, so keys can be replaced while the node runs. Without a file the
  `AWS_*` environment variables are used. Roles of an instance are not supported.
- **One prefix, one node.** The first start leaves an object `RSTRATIX-OWNER` there, and a second
  node is refused. In a cluster every replica keeps its own copy in its own prefix.
- **Moves** upload a segment (in parts of 16 MiB when larger), read all of it back and compare it.
- **Reads** come through a cache and run outside the event loops; expect tens of milliseconds
  for a block that is not cached. A WebSocket `fetch` of such messages is refused: use HTTP or
  the binary protocol.
- **Outage:** requests are tried three times; then reads of moved messages fail with an error and
  segments stay local until the store answers. The node also starts without it, except the first
  time with a new `tier_dir`.
- **Deleting:** expired segments leave the stream at once, and their objects are deleted soon after,
  again and again if the store does not answer. A node that stops or is killed before that leaves
  them behind: they only cost space.
- **Unfinished uploads** stay when a node is killed during one: give the bucket a rule that aborts incomplete multipart uploads after a day. Do **not** let bucket
  rules delete objects: retention belongs to the stream.
- **Backups:** `rstratix backup create DIR --file CONF` downloads the segments (the file
  says how to reach the store). A restored node needs a new prefix.
- **Losing the node's disk** loses the list of its segments (`tiered.json`) with everything else:
  the store is no backup. A replica that is replaced copies everything from the others.

**Tested** with Amazon S3 (100 MB, node killed 8 times during uploads), with MinIO, SeaweedFS,
Garage and Zenko CloudServer (move, read back, delete), and with a small store in the tests that
fails, hangs up and damages.

Metrics: `rstratix_tier_moved_segments_total`, `rstratix_tier_moved_bytes_total`,
`rstratix_tier_errors_total`, `rstratix_tier_requests_total`,
`rstratix_tier_request_errors_total`, `rstratix_tier_read_bytes_total`.

## Compression

Since 0.19, off by default. Closed segments of streams are compressed in the background with LZ4. Messages keep their offsets,
and every protocol reads them as before.

```bash
rsxctl stream update orders --compression lz4    # one stream
```

```ini
storage_compression = lz4         # streams that do not say `off` or `lz4` themselves; can be set at runtime
# storage_rewrite_mb_per_s = 50   # how fast segments are read for it; 0 = no limit
```

- **When:** after a segment is full (`segment_bytes`, 256 MiB). The one being written is never compressed, so a small stream does not
  shrink. The service `segment-rewriter` does it with low priority.
- **How:** the segment is written to a new file, forced to disk, read back and compared. Then the new file takes the place of the old one in one step.
  It needs free space for one segment.
- **It holds nothing up:** a change or deletion of the stream, a move to the second tier and a stop of the node do not wait for it. What
  was not finished is done later.
- **Data that does not shrink** by a tenth, such as images or messages that the producer compressed, is left as it is.
- **What it saves:** `stream.info` shows `compressed_bytes` and `compressed_from_bytes`. Measurements: [ENGINEERING.md](ENGINEERING.md#11-compression-of-closed-segments).
- **`retention_bytes` counts bytes on disk,** so a stream keeps more messages when it is compressed. Replicas compress at different moments, so
  for a while they may have deleted different old segments.
- **Second tier:** a segment is compressed before it moves. Segments that moved earlier stay as they are.
- **Encryption:** compressed first, then encrypted. The size of a block then says how well it compressed. If somebody can publish
  text of their choice next to a secret in one stream and also watch the file sizes, leave compression off for that stream.
- **Reading one message** reads and unpacks a block of 64 KiB.
- **Queues** are not compressed: their segments go when the messages are acknowledged.
- **Turning it off** stops it; compressed segments stay as they are and readable.
- **Going back:** once a segment was compressed, versions before 0.19 refuse the data directory.

## Encryption at rest

Since 0.19, off by default. RStratix encrypts stored messages with AES-256-GCM. Use it when a rule demands encryption by the
application, or when backups and buckets are kept by somebody else. Against a stolen disk alone, an encrypted volume (LUKS, EBS) does the same.

```bash
rstratix encryption new-key /etc/rstratix/keys     # writes the file, mode 600; run it as the node's user
```

```ini
encryption_key_file = /etc/rstratix/keys           # read at start and by `rstratix reload`
encryption_rewrite = true                          # also encrypt what is already stored (can be set at runtime)
# storage_rewrite_mb_per_s = 50                    # how fast; 0 = no limit
```

> **Without the key nobody can read the data, RStratix neither.** Keep a copy of the key file in another place, and not with the backups.

- **The key file** has one key per line, 64 hexadecimal digits; `#` starts a comment. The first key is for new files; the others only read
  older ones. A file that other users can read is refused. Keep it outside `data_dir`.
- **Turning it on:** new files are encrypted from the next start; older ones stay readable. With `encryption_rewrite`, the service
  `segment-rewriter` writes closed segments again. Raft logs are written again at the start. The segment that was being written is closed at the start.
- **What is encrypted:** messages with their keys, headers and subjects, in streams, durable queues, Raft logs, the transaction log, the second storage
  tier and backups. **Not encrypted:** names of queues, streams and groups, settings, offsets, producer names, schemas, users and logs.
  The [full list](ENGINEERING.md#what-is-encrypted-and-what-is-not) and [how it works](ENGINEERING.md#10-encryption-at-rest).
- **How far it is:** `rstratix encryption status` (`GET /api/v1/encryption`) counts files and bytes per key, and those that are not encrypted.
  Overwritten files leave traces on a disk until their blocks are used again.
- **Segments that moved to the second tier** before are not written again; they expire by retention.
- **Change the key:**
  1. `rstratix encryption new-key /etc/rstratix/keys` puts a new key before the old one.
  2. `rstratix reload`. New files use the new key; every open segment is closed at its next write. An unusable file changes nothing.
  3. Set `encryption_rewrite = true` and wait until `rstratix encryption status` shows no files with the old key. Raft logs and snapshots
     change to the new key when the group takes its next snapshot, or when the node starts.
  4. Remove the old key from the file and reload. The node refuses that while a file still needs it. Older **backups** still need it: keep it with them.
- **Turning it off:** `encryption_new_files = false`, keep the keys, set `encryption_rewrite = true`, restart. Remove `encryption_key_file` when no file is encrypted any more.
- **A key is missing or wrong:** the node does not start, names the key it needs and changes nothing.
- **In a cluster** each node has its own setting and its own keys. Turn it on node by node; replicas may differ. Traffic between nodes is protected by TLS, not by this.
- **Going back:** once it was on, versions before 0.19 refuse the data directory.

Metrics: `rstratix_storage_rewrite_errors_total` (it also counts failed compressions).

## Backup and recovery

- **Backup of a running node** (since 0.19). Set `backup_dir`, best on another disk, then:

  ```bash
  rstratix backup start [NAME] --wait     # without --wait: rstratix backup status
  rstratix backup list
  rstratix backup verify DIR/NAME         # reads every file again
  ```

  The node goes on serving. It pauses one queue or partition at a time, for as long as it takes to
  note and link its files; the copying comes afterwards, at most `backup_max_mb_per_s` (200).
  - **What it holds:** everything confirmed before the backup began, and part of what came during it. A
    transaction is in it as a whole or not at all. An acknowledgement or a group offset is in it only
    together with what was published before it. So after a restore some jobs may be done a second time, as after
    a crash.
  - **Later backups** in the same directory link the segments that the latest one already holds, so they take
    little space. Every backup is complete by itself; any of them can be deleted. A damaged
    shared segment is damaged in all of them: keep copies on another machine.
  - **Space:** the links keep segments on the disk that retention deletes meanwhile, until the backup ends.
  - **In a cluster** back up one replica. It first catches up with the others. The backup restores
    as a **new cluster**, not as a member of the old one:

    ```bash
    rstratix backup restore DIR/NAME --data-dir /var/lib/rstratix --new-cluster
    ```

    Start that node with its old `replication_id` and only itself in `replication_peers` and `replication_clients`, then
    [add the other nodes](REPLICATION.md#add-remove-and-replace-replicas), which start empty. The
    old cluster may still run: the new one does not contact it. Clients must not reach both.
  - **A node that does not hold every queue and stream** ([fewer copies than nodes](REPLICATION.md#which-nodes-hold-a-copy))
    backs up only what it has. `rstratix backup status` and the manifest name the rest under `elsewhere`, and
    the new cluster starts without it. Back up as many nodes as it takes to have each one once; they restore as separate clusters.
  - The cache is not in it, nor its snapshot (`cache/` in the data directory).
  - **The files are as the node has them:** encrypted if [encryption](#encryption-at-rest) is on, otherwise not. Of an
    encrypted node, `rstratix backup list -o json`, `verify` and the manifest name the master keys that the backup needs. The keys are not in it.
  - Segments in a `held/` directory of a replicated queue or partition are part of it: the Raft log still needs
    payloads that are in them. The node deletes them itself; do not delete them by hand.
- **Consistent cold backup.** Stop the node (SIGTERM flushes everything), then
  `rstratix backup create DIR` (`--data-dir` or `--file` names the node). It copies the data
  directory and writes a manifest with the size and CRC-32C of every file. A running node
  refuses it. Logs and crash reports are left out. The backup holds password verifiers and
  token hashes: it is readable by its owner only, keep it that way.
  - `rstratix backup verify DIR` re-reads every file and names each one that is missing,
    changed or unexpected. The checksums detect damage, not tampering: they are not signed.
  - `rstratix backup restore DIR` copies into an empty data directory and checks every file
    on the way. A node refuses to start on a restore that did not finish. Files belong to the
    user that runs the command: run it as the service's user, or `chown` them.
  - **Replicated nodes:** stop every replica, back up every replica, and restore them all
    together. Never bring back one replica from an older backup: it would forget writes it
    has acknowledged. To replace one replica, start it with an empty data directory; it copies
    the data from the others.
- **Volume snapshot.** Snapshot the volume (LVM, ZFS, EBS or CSI snapshot). On restore, crash
  recovery truncates any torn tails, the same way it would after a power loss. Then run
  `rsxctl verify`.
- **Integrity check.** `rsxctl verify` re-reads every segment and checks CRCs and offset
  order. Run it after restores or storage incidents.
- **Logical export.** `rsxctl stream read <name> --from earliest`, or a pipeline whose
  output is another stream or subject.

## Tuning

| Goal | Settings |
|---|---|
| Lowest latency | `tcp_nodelay=true` (default), `io_threads` ≈ physical cores, `cpu_affinity` to isolated cores, small batches |
| Many producers and subscribers | `io_threads = 0` (default: min(cores, 4), a quarter of the cores above 16); one fast producer on a small machine can be faster with `io_threads = 2`. Needs a restart |
| Little processor time at low load | `io_threads_min = 1` (default): I/O threads the load does not need rest, and return within about 20 ms. `0` keeps all awake. Metric: `rstratix_io_threads_active`. Clients can add [`linger`](SCALING.md#letting-messages-wait-for-others) |
| Bursts faster than subscribers read | `subscriber_backpressure_ms` (default 2000): a subscriber more than half of `max_pending_bytes` behind makes publishers wait for it to catch up, so short bursts are delivered instead of the subscriber being disconnected; after this long `slow_consumer_policy` applies. `0` never slows publishers. Metrics: `rstratix_publish_backpressure_waits_total`, `rstratix_publish_backpressure_timeouts_total` |
| Large messages (64 KiB and up) | `zero_copy_min_bytes` (default 65536): messages at least this large are read in place and shared by all subscribers and workers instead of copied per connection; `0` always copies |
| `fsync=always` throughput | `fsync_write_ahead_bytes` (default 4 MiB): logs keep zeros written ahead so each disk sync avoids a file-size journal commit; `0` turns it off. Logs with large flushes measure whether the zeros pay on this disk and leave them out if not ([how](ENGINEERING.md#zeros-only-while-they-pay)). Applies to logs opened after a change |
| Shared hosts (other programs use memory) | `host_memory_low_pct` (default 5): below this share of available host memory producers are slowed, not refused; `0` ignores host memory. `host_memory_critical_own_pct` (default 40): refusals start only once the broker holds this share of its own budget |
| Highest throughput | `PUB_BATCH` / `publish_batch`, larger `read_chunk_bytes`, `fsync=interval`, larger `socket_*_buffer` |
| Many idle connections | lower `read_buffer_bytes` (per-connection read buffer) |
| Very large queues | `lazy=true` (payloads stay on disk) |
| Strict durability | `fsync=always` per stream or queue, on NVMe with power-loss protection. Group commit shares one disk flush among concurrent writers, so more producers, partitions or queue shards raise throughput. `sync_threads` is how many files are flushed at once (default 0: one per core, 4 to 16) |
| Keep event loops responsive | heavy management work (diagnostics, log search, backups, webhooks, forwarding) runs on the `blocking` pool: size it with `exec_blocking_threads`, bound it with `exec_queue_limit`, re-route with `exec_routes`; inspect with `rstratix metrics exec` |
| Cache memory and eviction | `cache_max_memory` (default 0 = a quarter of `max_memory`): the cache's own limit, excluded from the broker's memory protection. `cache_eviction_policy` (default `allkeys-lru`; `noeviction` refuses writes instead). `cache_eviction_samples` (default 5): more samples evict closer to exact LRU for more CPU. All change at runtime, also by `CONFIG SET maxmemory` / `maxmemory-policy`. See [CACHE.md](CACHE.md#configuration) |
| Kernel selection | `compute_engine` (auto/cpp/fortran) and `crc32c_impl` (auto/sw/hw1/hw3/asm3); `auto` is the fastest measured, see [ENGINEERING.md](ENGINEERING.md) |
