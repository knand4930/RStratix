# Client SDKs and Kafka interoperability: assessment

Audience: engineers deciding how applications in other languages, and existing Kafka
applications, should connect to RStratix. This page records what exists, what was decided,
and what is planned. Nothing here claims support that has not been tested.

## Client libraries today

| Client | Status |
|---|---|
| **C++** (`include/rstratix/client/client.hpp`) | Complete. It covers: publish, batch publish, adaptive producers (`queue_producer`, `stream_producer`); stream fetch, offsets, subscriptions; queue consume, `get`, ack, nack, term, renew, batch ack (`ack_batcher`), cancel, pause, drain; consumer groups; transactions (`publish_txn`); the schema cache; admin calls; TLS and mutual TLS; tokens and passwords |
| HTTP / WebSocket | Complete for management and simple publishing and consuming (`docs/API.md`); usable from any language |
| Other languages | None in this repository |

**Repository language rule.** This repository contains only C++, C, CMake, Shell, Fortran
and Assembly. Native SDKs in Python, Go, Java or Rust therefore do not live here.

The plan that fits the rule is a **C client library** (`librstratix`, C ABI) wrapping the
C++ client. Every major language can call a C library through its standard foreign-function
interface:

- Python: `ctypes` or `cffi`;
- Go: `cgo`;
- Rust: `bindgen`;
- Java: Panama FFM;
- .NET: P/Invoke;
- Node: N-API.

Language packages can then live in separate repositories as thin wrappers.

C API surface (planned; it mirrors the C++ client):

- connect with options (multiple endpoints, TLS, credentials) and close;
- publish, batch publish, transactions;
- consume with a callback, ack, nack, batch ack, renew, cancel, pause;
- stream fetch, consumer groups;
- schema register, get and validate;
- error codes and messages.

**Reconnection and leader discovery** is not implemented in the C++ client yet (milestone
M1 in [FEATURE-AUDIT.md](FEATURE-AUDIT.md)). The C library will inherit it. The client
does fail fast: `connect_timeout` bounds a connect, and `dead_peer_timeout` (default 2 s)
ends a connection to a server whose machine died. The application then reconnects to the
leader named in the `not_leader` error ([REPLICATION.md](REPLICATION.md)).

## Kafka wire-protocol compatibility

**Status: not implemented. RStratix is not Kafka-compatible.** Kafka-like concepts (topics
→ streams, partitions, consumer groups, offsets) exist, but Kafka clients cannot connect.

What a compatibility layer requires:

- A separate listener speaking the Kafka binary protocol.
- `ApiVersions`, `Metadata`, `Produce` (record batch v2: varints, CRC-32C, optional
  compression codecs), `Fetch`, `ListOffsets`.
- The group protocol: `FindCoordinator`, `JoinGroup`, `SyncGroup`, `Heartbeat`,
  `LeaveGroup`, `OffsetCommit`, `OffsetFetch`.
- SASL (PLAIN, SCRAM) mapped to RStratix principals.
- Idempotent producers (producer ids and epochs) and transactions, if claimed.

| Area | Fit with RStratix |
|---|---|
| Topics, partitions, offsets | direct mapping to streams |
| Record batches | the batch must be decoded into individual messages (RStratix stores messages, not Kafka batches); CRC-32C is available in hardware |
| Consumer groups | RStratix groups exist, but the Kafka client-side assignment protocol (`JoinGroup`/`SyncGroup` with member metadata) has to be implemented |
| Compression (gzip, snappy, lz4, zstd) | needs the codecs, or rejecting compressed batches |
| Transactions and idempotence | different model; would be documented as unsupported first |

Plan, when scheduled:

1. A listener supporting `ApiVersions`, `Metadata`, `Produce` and `Fetch` (v4+ record
   batches) without compression.
2. Tests with real clients: librdkafka (already built in `build-compare` for the broker
   comparison), plus `kcat` produce/consume round trips.
3. Groups and offset commits, then SASL.
4. Every supported request and version listed in this document; everything else answered
   with `UNSUPPORTED_VERSION`.

Until those tests pass, the supported way to bridge is **federation in reverse**: run
RStratix alongside Kafka and move data with a small consumer/producer, or with Kafka
Connect over the HTTP API.
