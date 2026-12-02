# Audit of v0.1 and what v0.2 changed

Audience: engineers and reviewers following the platform's maturity.

## Defects found and fixed

| Area | Finding | Fix |
|---|---|---|
| Security | The HTTP auth audit line logged the full request target, including a `?token=` WebSocket credential | Only the surface is logged; secrets never reach logs (tests scan logs and data files) |
| Security | `TokenStore::authenticate` held its mutex while recording a failure. A well-formed but unknown token **deadlocked the I/O thread** (remote DoS) | Lookup and recording separated; regression test |
| Security | When auth was disabled, presented credentials were ignored (a revoked token looked valid) | Credentials are always verified on `required` and `optional` surfaces |
| Security | `messaging.read` (inspection) also allowed consuming any queue's data | Inspection and consumption separated |
| Security | Listeners bound `0.0.0.0` by default with no auth | Default bind is `127.0.0.1`; validation refuses unauthenticated exposed surfaces |
| Storage | Segment writes used the file offset, which is 0 after reopening: **appends after a restart overwrote the head of the segment** | Positional `pwrite` at the logical end (v0.1 fix, kept under test) |
| Consumer groups | Rebalancing let two members read the same partition | Cooperative rebalancing with ownership-fenced commits (zero duplicates under test) |
| Logging | Rotated log files sorted wrongly within one second; history before a restart was unreachable | Zero-padded names; sequence numbers continue across restarts |
| HTTP | `+` in URL paths was decoded as a space; typed query parameters (`limit`, `all`, `cascade`) were ignored | Path decoding fixed; numeric and boolean accessors accept strings |
| Config | Two keys were both named `dashboard_enabled`; drop-ins could not enable the dashboard listener | Unified |
| Operations | Background threads were unsupervised; a crashed loop silently stopped working | Every worker is a supervised service: heartbeat, health, restart with backoff and limit |
| Operations | No protection against two daemons on one data directory; no storage-format guard | `flock` lock + `FORMAT` file |
| Memory | Freed memory was never returned to the OS after connection spikes | `malloc_trim` in housekeeping, `MALLOC_ARENA_MAX=2` in the systemd unit |

## Added in v0.2 (all tested)

- **Control plane.** Tokens; Argon2id users; capability RBAC with six built-in roles and
  custom roles; per-surface auth policies; separate listeners and ports; structured
  centralized logging with trace and request ids; OS-level service supervision;
  multi-node membership (HMAC gossip, failure detection, coordinator election, forwarding,
  drain and remove, token replication); real metrics; alerting with incidents and
  webhooks; diagnostics with root causes; config persistence, history, backup, restore
  and reload; and the dashboard.
- **Native installation.** `.deb` packages (core plus six optional components), RPM
  configuration, an Arch `PKGBUILD`, systemd units, the `rstratix install`, `uninstall`,
  `component`, lifecycle and `update`/`rollback` commands, and lightweight profiles.
- **Test suite.** 89 tests: unit, integration, three-node cluster, CLI binary end-to-end,
  SIGKILL crash recovery, fault injection, TLS/mTLS and installation.

## Not implemented (unchanged from the roadmap)

- *(Since done: queue replication with Raft, leader election and failover in v0.5;
  atomic multi-destination transactions in v0.5. Stream replication is still missing; see
  [FEATURE-AUDIT.md](FEATURE-AUDIT.md) for the current status.)*
- Schema registry.
- Compression.
- OpenTelemetry span export. Trace ids are propagated and logged, but no spans are
  exported.
- Per-tenant quotas.
- Kafka, AMQP, NATS and MQTT protocol gateways.
- Windows and macOS builds.

Not verified in this environment:

- RPM packages (no `rpmbuild` on the build host).
- The Helm chart (no `helm`).
- The Docker image build (no Docker daemon).
- Installation from the `.deb` as root on a clean host. The package contents, metadata
  and dependencies were inspected, and the same install logic ran under a prefix.
