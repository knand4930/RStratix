# Multi-tenancy

Audience: operators hosting several teams or customers on one RStratix deployment.

## Model

A **tenant** is a registered name (for example `acme`) that owns the **namespace**
`acme.`. That means every queue, stream, exchange, consumer group and subject whose name
starts with `acme.`.

**Credentials.** Tokens, users and roles carry a `tenant` field. When a principal logs in
with the tenant of a **registered** tenant, it is confined:

- **Resources and subjects:** it can only publish, subscribe, consume and manage inside
  `acme.`, **whatever its roles grant**. A role with `"manage": ["*"]` still cannot touch
  `globex.orders`. Listings only show its own resources.
- **Reply inboxes:** it may answer requests (publish to `_INBOX.<id>…`) and subscribe to
  its own inbox. It may not subscribe to `_INBOX.>` or `_INBOX.*`, which would expose other
  tenants' replies.
- **Control plane:** it holds no capability (configuration, users, tokens, cluster, logs,
  metrics) and is never an administrator.
- **Its own tenant:** it may read its tenant's definition and usage (`tenant.info`).

Confinement is enforced in the authorization checks themselves (`auth::Principal`), so
every surface applies it: binary protocol, HTTP, WebSocket and admin operations.

**Tenants a node does not know.** Tenants are registered per node: on a cluster, create each
tenant on every node, or let the cluster
[share them](REPLICATION.md#shared-tenants-and-schemas) (from 0.18, not released yet). A login whose tenant is not registered on the node it reaches is
**refused** when

- the node belongs to a cluster (`cluster_secret` or `replication_peers` is set), or
- a tenant was ever registered on it. So the tokens of a deleted tenant do not become free.

On a single node that never had a tenant, the `tenant` of a token stays a label for
statistics, without confinement. `unknown_tenant` changes the rule: `refuse` always refuses,
`label` never does (the behaviour before 0.17: on a node without the tenant's record, only
the token's roles limit it). Confinement starts at the principal's next login after its
tenant is created.

## Lifecycle

```bash
rsxctl admin '{"op":"tenant.create","name":"acme","description":"ACME Corp",
  "quotas":{"queues":{"soft":40,"hard":50},"streams":10,"connections":200,
            "storage_bytes":{"soft":8000000000,"hard":10000000000},
            "message_bytes":1048576,"consumers":500,"inflight":{"soft":100000},
            "publish_rate":20000,"publish_burst":2000,
            "delivery_rate":20000,"memory_bytes":{"soft":400000000,"hard":500000000}}}'
rsxctl admin '{"op":"tenant.update","name":"acme","quotas":{...}}'
rsxctl admin '{"op":"tenant.info","name":"acme"}'     # quotas and live usage
rsxctl admin '{"op":"tenant.list"}'
rsxctl admin '{"op":"tenant.delete","name":"acme","purge":true}'   # purge: delete acme.* resources

rstratix token create --name acme-app --tenant acme --role operations   # tenant credential
```

Tenant administration needs an administrator; a confined principal can never create,
change or delete tenants. Every tenant operation, and every refused access by a tenant
principal, is audit-logged with a `tenant` field.

Deleting a tenant refuses new logins for it. Revoke its tokens to close sessions that are
already open (revocation closes them immediately).

## Quotas

Every quota takes either a number (the hard limit) or `{"soft": S, "hard": H}`; 0 means
unlimited.

- **Soft limit exceeded:** a warning is logged (at most once a minute) and
  `usage.soft_exceeded` is counted.
- **Hard limit exceeded:** the operation is refused with `limit_exceeded`, naming the
  tenant and the quota, and `usage.refused` is counted.

| Quota | Enforced when | Counted from |
|---|---|---|
| `connections` | login (binary protocol) | live sessions of the tenant |
| `queues`, `streams` | `queue.create` / `stream.create` in the namespace, by anyone | live resources in the namespace |
| `consumers` | a consumer attaches | consumers on the tenant's queues |
| `message_bytes` | every publish path (single, batch, transaction, HTTP, WebSocket, UDP, Kafka) | payload size |
| `storage_bytes` | every publish path | bytes held by the tenant's queues and streams |
| `inflight` | soft only (warning) | unacknowledged deliveries |
| `memory_bytes` | every publish path | payloads of the tenant's queues held in memory, plus output waiting on its connections (binary protocol) |
| `publish_rate`, `publish_burst` | every publish | messages per second, one budget per tenant (see Fairness) |
| `delivery_rate`, `delivery_burst` | queue deliveries, stream reads, Kafka fetches | messages per second, one budget per tenant (see Fairness) |

Usage that comes from data (storage, memory, in-flight, consumers) is refreshed every
second. These limits can therefore run up to one second behind a burst.

`tenant.info` also reports `memory_bytes`, `delivered` and `deliveries_held_back` (how often
a delivery had to wait for the tenant's rate).

Limits of these quotas:

- **They hold per node.** On a cluster of three nodes a tenant can use up to three times its
  rate, if it spreads its connections.
- **Not counted:** deliveries of plain publish/subscribe (no queue, no stream), and output
  waiting on Kafka and HTTP connections. The whole node is protected by the resource manager
  ([SCALING.md](SCALING.md)).

## Fairness and isolation

- **Publishing.** The publish rate is one budget per tenant, shared by all its connections.
  A tenant above its rate is slowed down, not refused: its binary and Kafka connections wait,
  so its producers feel it and others do not. HTTP, WebSocket and UDP publishes cannot wait:
  over the rate they are refused with `limit_exceeded`.
  Tested: a tenant limited to 2,000 messages/s needed more than 1.2 s for 3,000 messages,
  while another tenant published 3,000 messages in under half that time.
- **Delivery.** Over `delivery_rate`, queue deliveries and reads wait for the budget. A
  `pull` may return no messages although the queue has some; ask again. Jobs that wait stay
  ready and are not counted as delivered.
- **Bursts.** A budget allows at least a tenth of a second of its rate at once, even with a
  smaller `*_burst`.
- **Measured** (8 cores, 60 s, 2026-12-23, `rstratix-scaletest --scenario tenants`). One
  tenant sends steadily; another one sends as fast as it can.

  | The other tenant | p99 of the steady tenant | Change |
  |---|---|---|
  | absent | 0.767 ms | |
  | limited to 2,000 messages/s | 0.774 ms | +0.9 % |
  | not limited (249k messages/s) | 4.199 ms | +447 % |

- **Storage and queues.** Queues and streams are separate objects with their own locks and
  stores. A tenant at its storage or queue limit is refused without slowing the others.
- **Node limits.** Limits such as `max_connections` and resource-pressure protection still
  apply to the whole node, and protect every tenant from a node-wide overload.

## Tests

`tests/test_tenants.cpp` covers:

- **Confinement rules:** namespaces, prefix boundary, inboxes, no capabilities, no admin.
- **Admin:** lifecycle, queue and stream quotas (soft and hard), namespace counting,
  cross-tenant refusal (create, info, delete, purge, listings), tenant info, deletion with
  purge.
- **Network:** connection quota and slot release, message size, storage limit, cross-tenant
  data access, publish-rate fairness between two tenants, delivery rate, memory limit, and
  the same limits over HTTP and WebSocket.
