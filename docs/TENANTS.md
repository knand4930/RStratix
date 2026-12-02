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

**Compatibility.** A `tenant` label that does not match a registered tenant keeps its old
meaning: a label for statistics, with no confinement. Confinement starts at the
principal's next login after its tenant is created.

## Lifecycle

```bash
rsxctl admin '{"op":"tenant.create","name":"acme","description":"ACME Corp",
  "quotas":{"queues":{"soft":40,"hard":50},"streams":10,"connections":200,
            "storage_bytes":{"soft":8000000000,"hard":10000000000},
            "message_bytes":1048576,"consumers":500,"inflight":{"soft":100000},
            "publish_rate":20000,"publish_burst":2000}}'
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
| `message_bytes` | every publish path (single, batch, transaction) | payload size |
| `storage_bytes` | every publish path | bytes held by the tenant's queues and streams |
| `inflight` | soft only (warning) | unacknowledged deliveries |
| `publish_rate`, `publish_burst` | every publish | per-tenant token bucket (see Fairness) |

Usage that comes from data (storage, in-flight, consumers) is refreshed every second.
Storage enforcement can therefore run up to one second behind a burst.

Not covered by tenant quotas:

- **Memory:** protected node-wide by the resource manager (`docs/SCALING.md`).
- **Consumer delivery rate:** use prefetch and the queue's own limits.

## Fairness and isolation

- **Publishing.** The publish rate is one token bucket per tenant, shared by all its
  connections. A tenant above its rate is slowed: its connections stop reading until
  tokens accrue, so backpressure reaches its producers. Other tenants are not affected.
  Tested: a tenant limited to 2,000 messages/s needed more than 1.2 s for 3,000 messages,
  while another tenant published 3,000 messages in under half that time.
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
  data access, publish-rate fairness between two tenants.
