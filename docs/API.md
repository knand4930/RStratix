# HTTP, WebSocket and admin API

Base URL `http://<host>:7480` (HTTPS when `tls_cert` is set). When authentication is
enabled, send `Authorization: Bearer <token>` or HTTP Basic credentials. Browsers'
WebSocket clients can pass `?token=` instead. The dashboard signs in once and then uses a
session cookie ([Browser sessions](#browser-sessions)). Errors are returned as
`{"error": "<code>", "message": "..."}` with these HTTP statuses: 400 invalid_argument,
401 unauthenticated, 403 forbidden, 404 not_found, 409 conflict/already_exists,
413 limit_exceeded, 429 rejected, 503 unavailable/no_responders.

## Cache

The cache's keys are also served over HTTP: `GET /api/v1/cache` (statistics),
`GET /api/v1/cache/keys?match=&cursor=&count=` (scan), `GET|PUT|DELETE
/api/v1/cache/keys/<key>` and `POST /api/v1/cache/flush`. See
[CACHE.md](CACHE.md#http-api) for bodies, TTLs and the capabilities each one needs.

## Browser sessions

`POST /api/v1/session` with `{"token": "<access token>", "remember": false}` checks the
token and sets an HttpOnly, `SameSite=Strict` cookie `rstratix_session_<http port>`
(`Secure` on TLS listeners, or always with `session_cookie_secure = true`). The cookie
holds a random 256-bit session id; the token stays on the node, in memory, and only the
SHA-256 of the id is stored. With `"remember": true` the cookie outlives the browser
session (`Max-Age`).

A cookie authenticates a request only together with the header `X-RStratix-Session: 1`
(other sites cannot send it), and a WebSocket upgrade only when its `Origin` equals its
`Host`. Each request re-checks the session's token like a Bearer request, so revocation,
expiry, role changes and IP rules apply at once. A session ends on sign-out, after
`session_idle_ms` (default 2 h) without a request, `session_ttl_ms` (default 24 h) after
sign-in, at the token's expiry, or when the node restarts (sessions are not persisted).
At most `session_max` (default 10000) are kept; the least recently used ends first.

| Method | Path | Capability | |
|---|---|---|---|
| POST | `/session` | a valid token | sign in; sets the cookie |
| GET | `/session` | the cookie | this browser's session (401 when none) |
| DELETE | `/session` | the cookie | sign out; clears the cookie |
| GET | `/auth/web-sessions` | `audit.read` | sessions on this node (`current` marks the caller's) |
| DELETE | `/auth/web-sessions/<id>` | `token.manage` | end a session |

## Probes and metrics (no authentication)

| Method | Path | |
|---|---|---|
| GET | `/healthz` | process is alive |
| GET | `/readyz` | accepting traffic (503 while shutting down) |
| GET | `/metrics` | Prometheus text format |
| GET | `/` | web dashboard (`dashboard_enabled`) |

## REST resources (`/api/v1`)

| Method | Path | Body / query | Action |
|---|---|---|---|
| GET | `/overview` | | everything (admin) |
| GET | `/whoami` | | principal and permissions |
| GET | `/strategies` | | registered partitioners, assignors, backoff, dispatch, processors, storage, auth providers |
| GET / PUT | `/config`, `/config/{key}` | `{"value": "..."}` | read config / change a dynamic key (admin) |
| POST | `/verify` | | CRC-verify all persistent logs (admin) |
| GET / POST | `/streams` | stream config | list / create |
| GET / PUT / DELETE | `/streams/{name}` | stream config | info / update / delete |
| POST | `/streams/{name}/purge`, `/compact` | | |
| GET | `/streams/{name}/messages` | `partition, offset, since_ms, max, max_bytes` | read |
| POST | `/streams/{name}/messages` | raw body or `{"data"\|"data_b64", "headers", "key", "msg_id"}`; `?partition=` | append |
| GET / POST | `/queues` | queue config | list / declare |
| GET / PUT / DELETE | `/queues/{name}` | | info / update / delete |
| POST | `/queues/{name}/purge` | | |
| POST | `/queues/{name}/messages` | message | enqueue; a replicated queue on any node |
| GET | `/queues/{name}/messages?max=N` | | pull (deliveries must be acked); a [replicated queue](REPLICATION.md#replicated-queues-over-http-and-websocket) on its leader |
| POST | `/queues/{name}/ack/{tag}` (`?multiple=true`), `/nack/{tag}` (`?requeue=&delay_ms=`), `/term/{tag}`, `/progress/{tag}` | | settle |
| GET / POST | `/exchanges` | exchange config | list / declare |
| DELETE | `/exchanges/{name}` | | |
| POST / DELETE | `/exchanges/{name}/bindings` | binding | bind / unbind |
| POST | `/exchanges/{name}/publish?routing_key=` | message | publish via exchange |
| GET | `/groups`, `/groups/{group}` | | list / describe |
| DELETE | `/groups/{group}` | | delete (no active members) |
| POST | `/groups/{group}/offsets` | `{"stream", "partition", "to": "earliest"\|"latest"}` or `"offset"` or `"timestamp_ms"` | reset offset |
| GET / POST / DELETE | `/pipelines`, `/pipelines/{name}` | pipeline config | |
| POST | `/publish/{subject}` | message | core publish (subscribers + capturing streams/queues) |
| POST | `/admin` | `{"op": ...}` | any admin operation (below) |

Metadata for raw-body publishes comes from these headers: `X-RStratix-Key`,
`X-RStratix-Msg-Id`, `X-RStratix-Reply-To`, `X-RStratix-Priority`,
`X-RStratix-Delay-Ms`, `X-RStratix-TTL-Ms`. Any `X-Header-<Name>: v` header becomes the
message header `<Name>: v`.

A publish is answered with `streams` and `queues`: where the message was stored. Empty lists mean that
nothing matched it. When every destination refused it (for example a full queue), the answer is an error.
When only some did, it is 200 with an `errors` list. **Up to 0.17**, publishing to an exchange whose
destinations all refused the message was answered with 200 and empty lists.

### Configuration objects

**Stream**: `name`, `description`, `subjects[]`, `partitions`, `storage`
(`file`|`memory`|plugin), `tier_after_ms`, `tier_after_bytes` (move old segments to the
node's `tier_dir`, [OPERATIONS.md](OPERATIONS.md#tiered-storage)), `compression` (`off`|`lz4`, empty = the
node's `storage_compression`), `retention_bytes`, `retention_ms`, `max_msgs`,
`max_msg_size`, `retention` (`limits`|`interest`), `compact`, `dedup_window_ms`,
`dedup_max_entries`, `partitioner`, `partitioner_params`, `segment_bytes`, `fsync`,
`deny_purge`, `sealed`, `producer_sequences`, `max_producers`, `replicas`, `follower_reads`,
`leaders` ([several leaders](REPLICATION.md#several-leaders-for-one-stream)).

Stream deduplication: a message with a `msg_id` seen within `dedup_window_ms` is not stored
again, and its result carries `duplicate: true` with the original partition and offset. This
also applies to a `msg_id` repeated inside one batch. Producers with different ids append in
parallel; only producers of the same id wait for each other. `dedup_max_entries` caps the ids
kept. The cap is enforced in 16 shards of `ceil(dedup_max_entries / 16)` ids each (oldest
first within a shard), so the total stays within 15 of the setting.

The window is 120 s by default, because every id in it costs memory. A producer that may be
away for longer has two ways to stay exactly-once:

- **Producer sequences** (`producer_sequences: true`). A `msg_id` of the form
  `<producer>:<number>` is a duplicate when its number is not higher than the highest one
  stored for that producer **in the same partition**. There is no time limit: the broker
  keeps one entry per producer and partition (at most `max_producers` per partition,
  default 10,000, the longest idle go first), and it survives restarts.
  - The producer sends its numbers in increasing order. Gaps are fine (a log position works).
  - With several partitions, a message must go to the same partition when it is sent again:
    use a key with the default partitioner, or name the partition. Do not add partitions
    while a producer has unconfirmed messages.
  - Ids of any other form still use the time window.
- **Ask first.** `stream.producers` returns the highest number stored per producer and
  partition; `stream.lookup` returns which of a list of ids are stored (within the window).

```bash
rsxctl admin '{"op":"stream.producers","name":"changes","producer":"sink-7"}'
#   {"producers":[{"producer":"sink-7","partition":0,"sequence":48210,"offset":9120,"timestamp_ms":...}]}
rsxctl admin '{"op":"stream.lookup","name":"changes","ids":["a-1","a-2"]}'
#   {"window_ms":120000,"stored":[{"id":"a-1","partition":0,"offset":17}]}
```

`published` (the sum of the partitions' end offsets) and `duplicates` in `stream.info`
continue across restarts. After a crash, `duplicates` may miss the last few seconds.

`replicas` is 1 (this node only) or the cluster's replica count
([REPLICATION.md](REPLICATION.md)). `follower_reads` lets every replica of a replicated
stream answer fetches; its copy may lag behind the leader's.

**Queue**: `name`, `durable`, `lazy`, `auto_delete`, `subjects[]`, `message_ttl_ms`,
`expires_ms`, `max_length`, `max_length_bytes`, `overflow`
(`drop_head`|`reject_publish`|`reject_publish_dlx`), `dead_letter_queue`,
`dead_letter_exchange`, `dead_letter_routing_key`, `max_deliveries`, `ack_wait_ms`, `max_lease_ms` (cap on lease renewals), `consumer_timeout_ms` (a consumer holding jobs without acting is released, its jobs requeued, and it stays paused until it resumes), `prefetch_bytes` (byte budget per consumer, default 16 MiB, 0 = count only: no more jobs while its unacknowledged jobs hold this many payload bytes; one job always fits), `prefetch_target_ms` (0 = off: adapts each consumer's prefetch, up to its configured value, so that a job waits about this long at the consumer before it is worked on; `prefetch_effective` in the consumer list shows the current value), `memory_window` (lazy queues), `replicas`, `shards` (2–64: the queue is split into independent shards for parallel throughput; order holds per shard, and jobs with the same message id or key always go to the same shard),
`backoff`, `backoff_params`, `max_priority`, `dispatch`, `dispatch_params`,
`dedup_window_ms`, `dispatch_scan_limit`, `segment_bytes`, `fsync`.

Queue deduplication: a job with a `msg_id` seen within `dedup_window_ms` (default 0: off) is not stored again.
**After a restart, a queue only remembers the ids of jobs that are not finished.** A producer that repeats
a job after it was done and the node (with replicas: the node that now leads) has restarted since gets it stored a second time.

**Exchange**: `name`, `type` (`direct`|`topic`|`fanout`|`headers`|`consistent_hash`),
`durable`, `auto_delete`, `internal`, `alternate_exchange`, `shared`
([the same on every node](REPLICATION.md#shared-exchanges)).
**Binding**: `kind` (`queue`|`stream`|`exchange`), `destination`, `key` (routing key,
pattern, or weight for `consistent_hash`), `args` (headers match; an empty value means
"header present"), `match` (`all`|`any`).

**Pipeline**: `name`, `source_stream`, `start` (`earliest`|`latest`),
`steps: [{processor, params}]`, `output_stream` or `output_subject` (if both are
omitted, each message is republished under its own, possibly mapped, subject; a loop
back into the source stream is refused), `batch_size`, `exactly_once`.

Built-in processors: `identity`; `filter {subject, headers, invert}`;
`subject_map {from, to}` (`{{wildcard(n)}}`); `set_headers {headers}`;
`drop_headers {names}`; `aggregate` (below).

`aggregate` computes windowed statistics over a numeric JSON field. It consumes the
input messages and emits one result message per closed window.

| Parameter | Meaning | Default |
|---|---|---|
| `field` | dot path to the number, e.g. `metrics.latency_ms` (array indices allowed; empty = the whole payload is a number) | required |
| `window` | tumbling window by count of numeric samples | `window` or `window_ms` is required |
| `window_ms` | tumbling window by message time | `window` or `window_ms` is required |
| `group_by` | `subject`, `key`, or a header name; each group has independent windows | none |
| `max_groups` | bound on groups; when exceeded, the oldest is emitted early with `"partial": true` | 10000 |
| `stats` | any of `count, sum, mean, min, max, stddev, variance, p50, p90, p95, p99, ewma, slope, anomalies` | `count, mean, min, max, p50, p95, p99` |
| `ewma_alpha` | smoothing factor for `ewma` | 0.2 |
| `anomaly_k` | `anomalies` counts samples more than `k` standard deviations from the mean | 3 |
| `slope_x` | x axis for `slope`: `time` or `index` | `time` |
| `output_subject` | subject of the result messages | `<subject>.agg` |

The output payload is `{"field", "group", "window_start_ms", "window_end_ms", "count",
"skipped", <stats>…}`. Non-numeric or missing values are counted in `skipped`.
Undefined statistics are `null`. The header `aggregate-engine` names the kernel engine
used (`compute_engine`, see [ENGINEERING.md](ENGINEERING.md#5-fortran-compute-engine)).

Limitations: window state is not checkpointed, so a pipeline restart starts a fresh
window. Time windows close when a later message arrives.

Strategy parameters:
- `backoff_params`: `fixed {delay_ms}`, `linear {base_ms, step_ms, max_ms}`,
  `exponential {base_ms, factor, max_ms, jitter}`, `schedule {steps_ms: []}`.
- `partitioner_params`: `header {header}`.

## Admin operations

Used by `POST /api/v1/admin`, the binary `ADMIN` op and `rsxctl admin`. Each operation
is checked against the caller's permissions and audit-logged.

| op | Arguments | Permission |
|---|---|---|
| `ping`, `whoami`, `strategies.list` | | any |
| `stream.create` / `stream.update` | `config` | manage(name) |
| `stream.delete` / `purge` / `compact` | `name` | manage(name) |
| `stream.info` / `stream.list` | `name` | consume or manage |
| `queue.create` / `update` / `delete` / `purge` | `config` or `name` | manage(name) |
| `queue.info` / `queue.list` | | consume or manage |
| `replication.status` | | messaging read or manage. Returns the metadata group and every queue group: role, leader, term, commit, applied, peers and lag, resyncs, transport (TLS, failures) and chunk transfer counters |
| `replication.transfer` | `name`, `to` (replica id) | manage(name); sent to the queue's leader |
| `replicas.place` | `kind` (`queue` or `stream`), `name`, and one of `replicas` (a number), `nodes` (ids), `all` (true) | cluster.write. Moves the copies while in use, answers with the nodes. `queue.create` and `stream.create` take `nodes` too. See [REPLICATION.md](REPLICATION.md#which-nodes-hold-a-copy) |
| `federation.create` / `federation.delete` | `config` / `name` | manage(destination). See [FEDERATION.md](FEDERATION.md) |
| `federation.status` / `federation.list` | | messaging read |
| `federation.promote` | `stream`, or `link`, or `"all": true` | manage on each stream. Ends the copying of a [mirror link](FEDERATION.md#a-standby-cluster-mirror-mode) and opens the copies for writing. Returns `promoted`, `failed` and `ms`, or `already` for a stream promoted before |
| `federation.source` | `streams` (patterns) | consume, manage or messaging read on each stream; others are left out. Used by mirror links: settings, offsets and group positions of the streams on this node |
| `tenant.create` / `tenant.update` / `tenant.delete` | `name`, `quotas`, `description`, `purge` | admin. See [TENANTS.md](TENANTS.md) |
| `tenant.info` / `tenant.list` | `name` | admin, messaging read, or the tenant's own principal (`info`) |
| `schema.register` / `schema.delete` / `schema.config` (set) | `subject`, `schema`, `version`, `permanent`, `compatibility`, `max_versions` | manage(subject). See [SCHEMAS.md](SCHEMAS.md) |
| `schema.get` / `schema.versions` / `schema.subjects` / `schema.check` / `schema.validate` / `schema.config` (get) | `subject`, `id`, `version`, `schema`, `payload` | any authenticated |
| `exchange.declare` / `exchange.delete` / `exchange.list` | | manage(name) |
| `bind` / `unbind` | `exchange`, `binding` | manage(exchange) and manage(destination) |
| `pipeline.create` / `delete` / `list` | | manage(name) and consume(source) |
| `group.list` / `describe` / `delete` / `reset_offset` | `group`, … | consume or manage(group) |
| `overview`, `verify`, `metadata.compact`, `config.get`, `config.set` | | admin |

## WebSocket gateway (`/ws`)

Messages are JSON text frames. Optional `id` fields are echoed back in replies.

```jsonc
→ {"op":"connect","token":"..."}                       // only if not authenticated via HTTP
→ {"op":"sub","subject":"chat.>","sid":1,"queue_group":"","max_msgs":0}
← {"type":"msg","sid":1,"subject":"chat.room","data":"hi","headers":{...},"offset":0,...}
→ {"op":"unsub","sid":1}
→ {"op":"pub","subject":"chat.room","data":"hi","headers":{"k":"v"},"key":"...","msg_id":"...","delay_ms":0,"ttl_ms":0}
→ {"op":"consume","queue":"jobs","prefetch":10}
← {"type":"deliver","queue":"jobs","tag":7,"delivery_count":1,"redelivered":false,"data":"..."}
→ {"op":"ack"|"nack"|"term"|"progress","queue":"jobs","tag":7,"requeue":true,"delay_ms":-1}
→ {"op":"fetch","stream":"orders","partition":0,"offset":0,"max":100}
→ {"op":"admin","request":{"op":"stream.list"}}
← {"type":"canceled","queue":"jobs","consumer":1,"message":"..."}   // replicated queue: its leader changed
← {"type":"ok"|"error",...}
```

Binary payloads use `data_b64` in both directions.

## Control-plane endpoints (v0.2)

Each endpoint maps to one management operation. The same operations are reachable over
`POST /api/v1/admin {"op": ...}`, the binary `ADMIN` op and the WebSocket `admin` op.
Add `?node=<id>` to run a node-scoped operation on another cluster member: the call is
forwarded over signed internal RPC.

| Method | Path | Operation | Capability |
|---|---|---|---|
| GET | `/whoami` | `whoami` | any |
| GET | `/system` | `system.info` (version, storage format, paths, profile) | node.read |
| GET | `/encryption` | `encryption.status` (stored files per master key, those that are not encrypted) | config.read |
| GET | `/cluster`, `/cluster/members`, `/cluster/events`, `/cluster/inspect` | `cluster.*` | cluster.read |
| GET | `/nodes`, `/nodes/health`, `/nodes/{id}` | `node.list/health/inspect` | node.read |
| POST | `/nodes/{id}/drain`, `/undrain`, `/shutdown` | `node.drain/undrain/shutdown` | node.write |
| POST, DELETE | `/nodes/{id}/remove`, `/nodes/{id}` | `node.remove` | cluster.write |
| GET | `/services`, `/services/health`, `/services/events`, `/services/{name}` | `service.*` | service.read |
| POST | `/services/{name}/{start\|stop\|restart\|enable\|disable\|recover}` (aliases: broker, task-distribution, dashboard, management, ...) | `service.*` | service.control |
| GET | `/logs` (`service, node, component, level, search, trace_id, request_id, since, until, after_seq, limit, history`), `/logs/stats`, `/logs/export` | `logs.*` | logs.read |
| GET | `/metrics/{overview\|history\|throughput\|latency\|consumers\|storage\|replication\|errors\|tasks\|connections}` | `metrics.*` | metrics.read |
| GET | `/consumers`, `/consumers/{id}`, `/connections`, `/partitions`, `/partitions/{id}`, `/topics`, `/topics/{name}` | inspection | messaging.read / metrics.read |
| GET, POST | `/tokens`; `/tokens/{id}`; POST `/tokens/{id}/{revoke\|rotate}`; DELETE `/tokens/{id}` | `token.*` | token.read / token.manage |
| GET, POST | `/roles`; PUT, DELETE `/roles/{name}` | `role.*` | token.read / role.manage |
| GET, POST | `/users`; GET, PUT, DELETE `/users/{name}`; POST `/users/{name}/{disable\|enable\|password}` | `user.*` | token.read / token.manage |
| GET | `/auth/status`, `/auth/methods`, `/auth/history?failures=true`, `/auth/sessions` | `auth.*` | token.read / audit.read |
| PUT | `/auth/policies/{surface}` `{"mode": "required\|optional\|none", "methods": [...]}` | `auth.policy.set` | config.write |
| GET | `/endpoints` | `endpoints.list` (listeners, URLs) | config.read |
| GET, POST | `/alerts`, `/alerts/history`, `/alerts/{id}`, POST `/alerts/{id}/{ack\|resolve}`, `/alerts/rules`, `/alerts/channels`, POST `/alerts/channels/{name}/test` | `alerts.*` | alerts.read / alerts.manage |
| GET | `/diagnostics?verify_storage=&probe_peers=`, `/diagnostics/report?download=true`, `/diagnostics/crashes`, `/diagnostics/connectivity` | `diagnostics.*` | diagnostics.run |
| GET, PUT | `/config`, `/config/{key}`, `/config/validate`, `/config/history`, `/config/overrides`; DELETE `/config/overrides/{key}`; POST `/config/backup`, `/config/restore`, `/config/reload`; GET `/config/backups` | `config.*` | config.read / config.write |
| GET, POST | `/backups`; GET `/backups/status`; POST body `{"name": "..."}` (optional) starts a backup of the running node | `backup.create`, `backup.status`, `backup.list` | config.read / config.write |
| GET | `/plugins` | `plugins.list` | config.read |
| POST | `/internal/v1/gossip`, `/internal/v1/admin` | node-to-node (HMAC-signed, never user credentials) | — |
