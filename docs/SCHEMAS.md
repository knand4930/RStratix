# Schema registry

Audience: developers and operators who want producers and consumers to agree on message
formats, and the broker to enforce them.

RStratix has a built-in schema registry for **JSON Schema**.

- Schemas live under **subjects** (for example `orders-value`), with numbered versions.
- Every version has a global **id**.
- A stream or queue can name a subject. The broker then validates every message published
  to it and stamps the schema id into the message header `x-schema-id`, so consumers know
  exactly which version a message was written with.

Protocol Buffers and Avro are not supported yet (see [Limits](#limits)).

## Register and evolve a schema

```bash
rsxctl admin '{"op":"schema.register","subject":"orders-value","schema":{
  "type":"object",
  "properties":{"id":{"type":"integer"},"name":{"type":"string"}},
  "required":["id"],"additionalProperties":false}}'
# -> {"id":1,"subject":"orders-value","version":1,...}

rsxctl admin '{"op":"schema.check","subject":"orders-value","schema":{...}}'   # before registering
rsxctl admin '{"op":"schema.get","subject":"orders-value","version":"latest"}'
rsxctl admin '{"op":"schema.get","id":1}'
rsxctl admin '{"op":"schema.versions","subject":"orders-value"}'
rsxctl admin '{"op":"schema.config","subject":"orders-value","compatibility":"FULL"}'
```

- **Registering:** registering the same schema again returns the existing version.
- **Changes:** a new version is checked against the subject's compatibility policy, and
  refused with the reasons (path and rule) when it is incompatible.
- **Deleting:** `schema.delete` soft-deletes a version or a whole subject. Soft-deleted
  versions stay resolvable by id, so consumers can still read old messages. Producers can
  no longer use them. Deleting with `"permanent":true` (after a soft delete) forgets them.
- **Retention:** `schema.config` with `"max_versions": N` keeps the newest N versions
  live.

Registering, deleting and changing the policy need manage permission on the subject name.
The registry is stored in `<data_dir>/meta/schemas.json`.

## Compatibility policies

| Policy | A new version must... |
|---|---|
| `BACKWARD` (default) | read data written with the latest version (upgrade consumers first) |
| `BACKWARD_TRANSITIVE` | read data written with every live version |
| `FORWARD` | be readable by the latest version (upgrade producers first) |
| `FORWARD_TRANSITIVE` | be readable by every live version |
| `FULL` / `FULL_TRANSITIVE` | both directions, against the latest / every live version |
| `NONE` | no check |

The check is structural and conservative: whenever it cannot prove that a reader schema
accepts everything a writer schema allows, it reports an incompatibility. Typical results:

| Change | Backward | Forward |
|---|---|---|
| add an optional property to a closed object (`additionalProperties: false`) | yes | no (old readers forbid it) |
| make a property required | no | yes |
| widen `integer` to `number` | yes | no |
| add values to an `enum` | yes | no |
| tighten `maxLength`, `maximum`, `pattern`, … | no | yes |
| add a constrained property to an **open** object | no | – |

The last row is the "open content model": an open object may already contain that property
with any value.

## Broker-side validation

```bash
rsxctl admin '{"op":"stream.create","config":{"name":"orders","schema_subject":"orders-value"}}'
rsxctl admin '{"op":"queue.create","config":{"name":"billing","schema_subject":"orders-value"}}'
```

- A message with an `x-schema-id` header is validated against that version, which must
  belong to the subject and not be deleted.
- A message without the header is validated against the latest version, and that version's
  id is added to the header.

Where validation applies:

- Single publishes, stream batches (all or nothing), queue batches (one result per
  message), transactions (checked before the commit point), and replicated queues (checked
  on the leader).

Errors name the failing location, for example:

```
schema validation failed (subject orders-value, version 2, id 7): $.items[0].sku: does not match pattern ^[A-Z]{3}-[0-9]+$
```

Validation runs outside the queue and stream locks, on the publishing connection's thread.
Schemas are compiled once: patterns become regex objects and `$ref` becomes direct links,
so the hot path only parses the payload and walks the compiled tree.

**Cost**, measured with `rstratix-scaletest --scenario schema` (release build, a 5-field
order with nested items and a pattern, about 150 bytes):

| | Plain queue | With validation |
|---|---|---|
| One producer connection, batched | 1.35–1.46M jobs/s | 490k–544k jobs/s |
| Broker CPU per job | 0.36–0.39 µs | 1.58–1.65 µs |

In process (`--scenario schema-micro`), JSON parsing takes 0.4 µs per message and
validation 0.5–0.7 µs. Throughput scales with the number of producer connections, because
each connection validates on its own thread.

## Client side (C++)

```cpp
rstratix::client::SchemaCache schemas(*client);
Message m;
m.payload = R"({"id":7,"name":"x"})";
if (auto id = schemas.validate("orders-value", m); !id) { /* id.error().message names the path */ }
client->publish_stream("orders", m);   // carries x-schema-id; the broker skips no checks

// consumers: the schema a message was written with
auto schema = schemas.by_id(std::stoull(*msg.header("x-schema-id")));
```

`SchemaCache` fetches each schema once, keeps it compiled, and validates with the same code
as the broker, so producers catch errors before sending.

## Supported JSON Schema keywords

- **Types and values:** `type` (including `integer`), `enum`, `const`.
- **Objects:** `properties`, `required`, `additionalProperties` (boolean or schema),
  `minProperties` / `maxProperties`.
- **Arrays:** `items` (schema or tuple), `prefixItems`, `minItems` / `maxItems`,
  `uniqueItems`.
- **Strings:** `minLength` / `maxLength` (Unicode characters), `pattern` (ECMAScript).
- **Numbers:** `minimum`, `maximum`, `exclusiveMinimum`, `exclusiveMaximum`, `multipleOf`.
- **Combinators and references:** `allOf`, `anyOf`, `oneOf`, `not`, local `$ref`
  (`#/$defs/…`, `#/definitions/…`, recursion allowed).
- **Ignored:** annotations such as `title`, `description` and `format`.
- **Refused at registration:** `patternProperties`, `dependentSchemas`, `if`/`then`/`else`
  and `unevaluated*`, so a schema never silently means less than it says.

## Limits

- JSON Schema only. **Protocol Buffers** support (a `.proto` parser, field-number
  compatibility rules, wire-format validation) is the next step. **Avro** would need a
  dependency the project does not have yet.
- The registry is per node, unless the cluster
  [shares its schemas](REPLICATION.md#shared-tenants-and-schemas) (from 0.18, not released yet).
  Otherwise register the same schemas on every node.
- Consumers do not validate automatically: `SchemaCache::by_id` gives them the exact
  schema of each message.

## Tests

`tests/test_schema.cpp` covers:

- validation: nested `$ref` recursion, patterns, enums, numbers, `oneOf`, closed objects,
  error paths, invalid schemas;
- the compatibility rules in the table above;
- the registry: idempotence, policies, transitive checks after a `NONE` period, deletion,
  retention, persistence across restarts;
- enforcement on streams, queue batches and transactions, the client-side cache, and
  foreign ids being refused.
