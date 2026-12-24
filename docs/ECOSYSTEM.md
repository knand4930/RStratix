# Client SDKs and Kafka interoperability: assessment

Audience: engineers deciding how applications in other languages, and existing Kafka
applications, should connect to RStratix. This page records what exists, what was decided,
and what is planned. Nothing here claims support that has not been tested.

## Client libraries today

| Client | Status |
|---|---|
| **C++** (`include/rstratix/client/client.hpp`) | Complete. It covers: publish, batch publish, adaptive producers (`queue_producer`, `stream_producer`; `target_ms` [limits the delay](SCALING.md#6-producers-that-size-their-batches)); stream fetch, offsets, subscriptions; queue consume, `get`, ack, nack, term, renew, batch ack (`ack_batcher`), cancel, pause, drain; consumer groups; transactions (`publish_txn`); the schema cache; admin calls; TLS and mutual TLS; tokens and passwords |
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

**Reconnection and leader discovery** is in the C++ client since 0.16 (`ClusterClient`,
[REPLICATION.md](REPLICATION.md#create-and-use-a-replicated-queue)); the C library will
inherit it. Clients in other languages follow the address in the `not_leader` error
([PROTOCOL.md](PROTOCOL.md#leaders-and-unknown-outcomes)).

## Kafka clients

RStratix has a Kafka protocol listener (`kafka_port`): the classic produce, fetch, group,
administration and transaction APIs that the Kafka 4.4 tools and Java client use, tested
with those. [KAFKA.md](KAFKA.md) lists every API and version, the guarantees, and what
differs from Kafka.
