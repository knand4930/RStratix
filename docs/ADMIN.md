# Administration: control plane, security and CLI reference

Audience: RStratix administrators and operators.

The dashboard, the `rstratix` CLI, the REST API, the WebSocket gateway and the binary
`ADMIN` operation all call **one management implementation** (`Runtime::call`). Every
operation is authorized by capability, scoped by cluster and node, and audit-logged.

## 1. Access tokens

- **Format.** `rsx_<16 hex id>_<43 char secret>`. Only `SHA-256(secret)` is stored. The
  secret is shown exactly once, at creation or rotation, and never appears in logs, API
  responses, listings or diagnostics. Tests check the data directory and log files for
  leaked secrets.
- **Properties.** Name, description, roles, expiry (`ttl`), cluster scope, node scope, IP
  allowlist (CIDRs) and tenant. Usage is tracked: last used, last IP and use count.
- **Revocation.** Takes effect immediately for HTTP. Open binary-protocol and WebSocket
  sessions using the token are closed within about one second, also when it expires.
- **Tokens of an identity provider** (JWT) are accepted in the same places when `oidc_issuer`
  is set: [OPERATIONS.md](OPERATIONS.md#login-through-openid-connect).
- **Rotation.** Issues a new token with the same scopes. The old one is revoked
  immediately, or after an optional grace period.
- **No privilege escalation.** A token can only grant capabilities its creator holds, only
  a `super_admin` can mint `super_admin` tokens, and node or cluster scope never widens.
- **Cluster replication.** Tokens, roles and users replicate between nodes by
  last-writer-wins over the HMAC-authenticated gossip channel. Revocations propagate
  within a few heartbeats.

```bash
rstratix generate --token [--name N] [--role admin|readonly|operations|...] [--ttl 30d]
#   An existing CLI token triggers the menu: [1] use existing  [2] replace (new token
#   stored, old revoked)  [3] additional token  [4] cancel;  --choice N for automation.
rstratix login --server https://mgmt:7480 --token -      # paste a token generated in the dashboard
rstratix auth token list|inspect|revoke|rotate ID [--grace 1h]   (also: rstratix token ...)
rstratix logout [--revoke]
```

### Dashboard sessions

The dashboard signs in with a token once and then holds only an HttpOnly session cookie;
the token never stays in the browser. *Access → Active sessions* lists the sign-ins on the
node and can end them. Sessions follow their token: revoking or expiring it ends them at
the next request. Settings (dynamic): `session_idle_ms` (2 h), `session_ttl_ms` (24 h),
`session_max` (10000), `session_cookie_secure` (false; set it behind a TLS proxy). Details:
[API.md](API.md#browser-sessions).

## 2. Roles and capabilities

| Role | Capabilities |
|---|---|
| `super_admin` | everything |
| `cluster_admin` | everything except `role.manage` |
| `node_admin` | node and service control, logs, metrics, config read, diagnostics (combine with node scope) |
| `operations` | services, alerts, diagnostics, logs, metrics, messaging management |
| `monitoring_admin` | read everything, manage alerts |
| `read_only` | read cluster, nodes, services, logs, metrics, config, alerts, messaging state |
| custom | `rstratix role create NAME --cap service.* --cap logs.read --consume 'jobs-*'` |

Capabilities: `cluster.read/write`, `node.read/write`, `service.read/control`,
`logs.read`, `metrics.read`, `config.read/write`, `token.read/manage`, `role.manage`,
`alerts.read/manage`, `diagnostics.run`, `audit.read`, `messaging.read/manage`.
Data-plane permissions (`publish`, `subscribe`, `consume`, `manage`, plus `deny_*`) are
separate. `messaging.read` lets a principal inspect queues and streams; it does **not**
let it read message data.

## 3. Users (username / password)

- Passwords are hashed with **Argon2id** (OpenSSL, PHC format,
  `password_memory_kib` / `password_iterations`). New passwords need at least 12
  characters and two character classes.
- After `auth_lockout_failures` failed attempts a user is locked for `auth_lockout_ms`.
- A user can be restricted to specific services (`--service task`), so a worker account
  cannot log in to the management API.

```bash
rstratix auth user add task_worker --role read_only --service task      # prompts twice (or --password-stdin)
rstratix auth user permissions task_worker --consume 'jobs-*' --publish 'jobs-*'
rstratix auth user list | inspect U | passwd U | disable U | enable U | delete U
```

## 4. Per-service authentication policies

Each surface has its own policy, `required`, `optional` or `none`, and its own allowed
methods (`token`, `password`, `mtls`):

| Surface | Covers |
|---|---|
| `management` | REST management API, CLI, TCP `ADMIN` op |
| `dashboard` | the web page (static; its data comes from `management`) |
| `monitoring` | `/metrics`, `/api/v1/metrics/*` |
| `logging` | `/api/v1/logs*` |
| `websocket` | `/ws` |
| `broker` | binary protocol default for: |
| `producer` / `consumer` / `task` | publish ops / subscribe-fetch-group ops / queue ops |
| `internal` | node-to-node RPC: **always** HMAC-SHA256 with `cluster_secret` and a 30 s replay window; cannot be disabled |
| `replication` | not a configurable surface: Raft links (port 7490) always authenticate with HMAC (`cluster_secret`) and can use mutual TLS ([REPLICATION.md](REPLICATION.md#tls-between-replicas)) |

```bash
rstratix auth status                 # policies, listeners, endpoints, TLS, allowlists, users, tokens
rstratix auth enable monitoring --methods token
rstratix auth disable producer       # validated: refused if the listener is exposed without allowlist/mTLS
rstratix auth configure              # interactive
rstratix auth methods
```

`required` on one surface is enough: it holds without `auth_required` and without a users file, and
only tokens and accounts of this node (or of an OIDC issuer) open that surface. *Up to 0.18.0 this
was broken:* without both of these settings such a surface let every caller in as an administrator. Use
`auth_required = true` there.

Policies change live, are validated as a whole first, and are persisted. **Exposure
rule:** a surface with `none` or `optional` must be on loopback, have an IP allowlist,
or use mutual TLS. Otherwise the node refuses the configuration, unless
`allow_unauthenticated_exposure=true` is set deliberately.

## 5. Listeners and ports

Every surface has `<surface>_enabled`, `_host`, `_port`, `_allow` and `_tls`. Surfaces on
the same host:port share one listener; different ports give separate listeners, each its
own supervised service. Example of a dedicated management port with the dashboard and
monitoring on another:

```ini
management_port = 9090
dashboard_port = 9091
monitoring_port = 9091
logging_port = 9093
task_enabled = true      # dedicated task-distribution listener
task_port = 9095
broker_allow = 10.0.0.0/8
```

Data-plane listeners never depend on management listeners. Stopping, disabling or losing
the management listener (or a separate management node) does not affect publishing,
consuming or task execution, and tokens are validated locally from the replicated store.

## 6. CLI reference (`rstratix`)

| Area | Commands |
|---|---|
| Login | `login`, `logout`, `whoami`, `context list\|use` |
| Tokens and users | `generate --token`, `token …`, `auth token …`, `auth user …`, `role …`, `auth history [--failures]`, `auth sessions` |
| Policies | `auth status\|enable\|disable\|configure\|methods` |
| Install and lifecycle | `install`, `uninstall`, `component list\|install\|remove`, `start`, `stop`, `restart`, `reload`, `enable`, `disable`, `status [--all]`, `update [--check\|--rollback\|--history]`, `version`, `recover` |
| Cluster | `cluster list\|status\|inspect\|health\|members\|events`, `node list\|inspect\|status\|health\|drain\|undrain\|remove` |
| Services | `service list\|health\|events\|status\|inspect\|start\|stop\|restart\|enable\|disable\|recover` (`--node ID`) |
| Messaging | `queue`, `stream`, `topic`, `partition`, `consumer`, `connection`, `group` … `list\|inspect` |
| Observability | `metrics overview\|throughput\|latency\|consumers\|storage\|replication\|errors\|tasks`, `health [--deep]`, `diagnostics [report\|crashes\|connectivity]`, `logs [SERVICE] [--follow] [--level] [--since 1h] [--search] [--trace-id] [--request-id] [--node ID\|all] [--tail N]` |
| Alerts | `alerts list\|history\|inspect\|ack\|resolve\|rules\|rule-set\|rule-delete\|channels\|channel-add\|channel-test` |
| Config | `config`, `config init\|file\|show\|validate\|set\|get\|history\|overrides\|reset\|backup\|restore` |
| Resources | `resources`, `scaling status\|enable\|disable`, `concurrency status`, `workers status`, `distribution status`, `protection status`, `metrics resources` ([SCALING.md](SCALING.md)) |
| Dashboard | `dashboard open\|url` |

Output is a table by default; `-o json` gives JSON. Errors include the HTTP request id,
so `rstratix logs --request-id ID` finds the matching server-side log lines.

## 7. Logs

Every component writes structured records containing time, level, node, service,
component, thread id, trace id, request id and fields.

- **Without the logging component**, records go to stderr, which systemd sends to
  journald. `rstratix logs` then reads journald.
- **With it**, records are written once to an in-memory ring and rotated JSONL files
  under `log_dir` (configurable size, count and age), with search, export, live tail and
  cluster-wide `--node all` queries.
- **Request tracing.** HTTP requests honour or create `X-Request-Id` and `traceparent`,
  which propagate through forwarded calls to other nodes, so one id finds a request's
  log lines on every node.

## 8. Monitoring, alerts and diagnostics

- **Metrics.** Sampled from real instrumentation, `/proc` included: throughput, latency
  p50/p95/p99, connections, consumers and workers, tasks, queues, streams, storage,
  network, errors, services and cluster state.
- **Alert rule types:** `node_down`, `node_suspect`, `service_failed`, `service_down`,
  `queue_backlog`, `queue_oldest_age_ms`, `consumer_lag`, `message_failure_rate`,
  `delivery_failure_rate`, `auth_failure_rate`, `disk_usage_pct`, `memory_pct`,
  `cpu_pct`, `publish_latency_p99_ms`, `delivery_latency_p99_ms`, `error_rate`,
  `cluster_inconsistent`, `connections_rejected_rate`.
- **Incident lifecycle:** firing, then acknowledged, then resolved (automatically when
  the condition clears, or manually), with escalation for unacknowledged incidents.
- **Notification channels:** webhook or log.
- **Diagnostics checks:** services, disk, memory, file descriptors, CPU, storage CRC
  verification, configuration, queue backlog root causes, consumer lag, delivery
  failures, connections, cluster consistency and peer connectivity, threads and
  bottlenecks (including fsync latency), recent errors, crash reports. Each check
  carries a root cause and a recommended fix.
- **Crash dumps.** Fatal signals write a backtrace to `data_dir/crash/`. An unclean
  previous shutdown is detected and reported.
