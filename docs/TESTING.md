# Testing and benchmarking

## Test suites

`./build/rstratix_tests [filter]` runs everything (more than 430 tests). The optional argument is a
substring filter, for example `./build/rstratix_tests queue`. `--shard=i/n` runs every n-th
test, so that parts can run side by side; `ctest --test-dir build -j4` does so with four. Set `RSTRATIX_TEST_LOG=1`
for debug and audit output.

| Suite | File | Covers |
|---|---|---|
| common | `tests/test_common.cpp` | CRC-32C vectors, varint / zig-zag, message codec (including every truncation point), config precedence and validation, metrics exposition |
| storage | `tests/test_storage.cpp` | multi-segment append/read, reopen, torn-tail truncation, full segments flushed in the background, a power failure in the middle of that, mid-record corruption, size/age retention, prefix truncation, compaction (and recovery of compacted segments), time index, memory backend, metadata journal, second storage tier (moves, crash at each step, damaged copy, missing volume) |
| subject | `tests/test_subject.cpp` | `*` `>` `#` matching, subject mapping, trie with queue groups |
| queue | `tests/test_queue.cpp` | prefetch / credit, nack → max-deliveries → DLQ, priorities, delays, TTL, ack-wait redelivery with backoff, consumer cancel, overflow policies, key_shared, durable and lazy recovery, batches of acknowledgements after a crash, dedup |
| stream | `tests/test_stream.cpp` | key partitioning and order, dedup across restart, batch, limits, sealed, purge, partition growth, memory streams |
| exchange | `tests/test_exchange.cpp` | direct / topic / fanout / headers (all / any / presence), consistent-hash stability and weighting |
| groups | `tests/test_consumer_group.cpp` | assignor balance, sticky, failover, cooperative rebalance, ownership fencing, session expiry, exclusive groups, offset persistence |
| broker | `tests/test_broker.cpp` | unified routing, exchanges with alternate and cyclic e2e bindings, DLQ wiring, restart persistence, pipelines (filter / map / headers, loop guard), interest retention, admin RBAC |
| auth | `tests/test_auth.cpp` | globs, PBKDF2 hashing, file provider roles / deny / tokens / TLS subject |
| integration | `tests/test_integration.cpp` | real TCP / HTTP / WS listeners: pub/sub, queue groups, request/reply, no responders, streams and long-poll, queues end to end, two-member consumer group (zero duplicates), auth over TCP and HTTP, REST, metrics, dashboard, WebSocket, rate limiting |
| fault | `tests/test_fault.cpp` | SIGKILL of a writer process with `fsync=always` (every acked message recovered), garbage / oversized / undecodable frames, slow-consumer disconnect, a stalled subscriber holding publishers back without losing messages, consumer death returning in-flight work, on-disk corruption repair |
| cache | `tests/test_cache.cpp`, `tests/test_cache_resp.cpp` | engine: string commands, SET options, lazy and active expiry, INCR family, atomic MSET, SCAN, exact memory accounting, every eviction policy and `noeviction`, concurrent writers, randomized comparison against a reference map; RESP parser (every partial prefix), RESP and the binary protocol on one port, 1000-command pipelines, 5 MB values, a slow reader of 300 MB of replies, `cache_enabled = false`, AUTH / NOAUTH / NOPERM by role and tenant (including numkeys commands), the HTTP cache API; MULTI / EXEC / DISCARD / WATCH and EXECABORT, EXEC atomicity under concurrent WATCH loops and readers, blocking pops (wake-up by another client, timeouts, pipelined commands behind a blocked one, a client hanging up while blocked), sorted-set algebra, lexicographic ranges, LMPOP / ZMPOP, bitmaps and concurrent SETBIT; HyperLogLog error at 10 to 200,000 elements and merge equal to a single value, the cached estimate and its invalidation, geohash round trips, distances and GEOHASH strings against Redis's, cell search equal to a full scan over 500 points, BITFIELD types and every overflow mode, BITOP, SORT with BY / GET / STORE and inside MULTI, LCS with IDX; Pub/Sub delivery to channels, patterns and shard channels, RESP2 subscribed-mode limits, RESP3 pushes, two sessions publishing to each other concurrently (lock order), subscribers disconnecting mid-delivery, a slow subscriber disconnected at `max_pending_bytes`, tenant confinement of channels and SORT patterns |
| cache-snapshot | `tests/test_cache_snapshot.cpp` | snapshots of the cache in both threading modes: every type, encoding and binary data round trip into another number of shards, random contents, expiry while the node is down, the directory as it is at every write step (the snapshot before or the new one), a failing write at every step, every byte of a small file damaged and every length cut, damage behind blocks that were loaded already, a snapshot during heavy writes with resizes and renames (each value is one its key had during the snapshot), memory limit and eviction policies at load, `FLUSHALL` before and during a snapshot, `LOADING`, commands and permissions, clean restart, timer, backups, SIGKILL of `rstratixd` during a snapshot |
| tls | `tests/test_tls.cpp` | TLS with CA verification, mandatory client certificates, cert subject → RBAC principal, wrong-CA rejection |
| tokens | `tests/test_tokens.cpp` | create/verify/expire/revoke, secrets never on disk, rotation with grace, IP and cluster scope, custom roles, LWW replication |
| logging | `tests/test_logging.cpp` | structured records, filters, trace scope, async rotating files, history beyond the ring, live subscription |
| services | `tests/test_services.cpp` | lifecycle, dependencies, cascade, disable, crash detection and backoff restart with limit, a crash during the start, /proc introspection |
| control-plane | `tests/test_control_plane.cpp` | bootstrap token, RBAC, privilege escalation, revocation closes sessions, logs by request id, metrics, diagnostics, alerts + webhook, CLI binary |
| cluster | `tests/test_cluster.cpp` | three nodes: membership, coordinator, token replication + revocation, forwarding, node scope, drain, log fan-out, failure detection, removal, forged RPC |
| auth-policies | `tests/test_auth_policies.cpp` | Argon2id, users + lockout, config validation, per-surface policies, separate listeners, persisted config + restore, `generate --token` menu |
| install | `tests/test_install.cpp` | data-dir lock, storage format guard, conf.d + reload, minimal profile, `--check-config`, CLI install/component/uninstall |
| raft | `tests/test_raft.cpp`, `tests/test_raft_group.cpp` | deterministic simulation (loss, reordering, partitions, crash/restart) with election and state-machine safety checks; real TCP and disk groups: failover, restart, torn tails, snapshots, membership, mutual TLS (impersonation and plain peers refused), a replica that lost its disk |
| replicated streams | `tests/test_replicated_stream.cpp` | three complete nodes: publish, dedup and identical copies, leader loss under load, a wiped node, snapshots, group offsets across a leader change, purge / update / delete with a node down, a node stopping under full load; `ClusterClient` consumers through a failover |
| membership | `tests/test_membership.cpp` | three to five complete nodes: growing and shrinking under load, replacing a dead machine, leaders stopped during a change, refused requests, a cancelled join, a client whose addresses are all replaced, a node that missed every change |
| transports | `tests/test_transports.cpp` | QUIC: publishes, pushes, multi-megabyte messages, parallel producers, certificate checks, mutual TLS identity, allowlist, listener stop; UDP: answers, repeats, fragments, garbage, answer size, permissions |
| exactly-once | `tests/test_exactly_once.cpp` | producer sequences (window expired, restart, lost state file, per partition), `stream.producers` / `stream.lookup`, ordered publishing, concurrent transactions |
| partition leaders | `tests/test_partition_leaders.cpp` | streams with several leaders: publishing through any node, failover, balance, consumer groups |
| replicated queues | `tests/test_replicated_queue.cpp` | three complete nodes: purge on every copy, jobs in work stay, failover, purge under load; update with a node down, a snapshot and a restart; exchanges with replicated and local targets while nodes stop, alternate exchanges, two ways to one queue, one target in order and once while its leader moves, shared exchanges through a snapshot, a restart and a deleted queue; leaderships shared; a node that is back does not count as missing the whole log |
| HTTP and federation on replicated queues | `tests/test_http_replicated.cpp` | three complete nodes: publishes over HTTP on every node, reads and acknowledgements on the leader only and on every copy, nothing settled comes back after a failover; repeated ids, a full queue; WebSocket consumers told of a new leader; sharded queues over HTTP and WebSocket; federation into a replicated queue while it is full and its leader stops |
| standby cluster | `tests/test_mirror.cpp` | federation links in mirror mode, on one node and on three: equal offsets, other writers refused, the source lost under load, positions of groups, two active sides, leader changes and an emptied disk, promotion of 100 streams |
| shared definitions | `tests/test_shared_definitions.cpp` | tenants and schemas shared by three nodes: conflicts refused, 1,000 registrations through all nodes with unique ids, changes while sharing begins, a node that was down, restart, purge |
| placement | `tests/test_placement.cpp` | six nodes in three zones, three copies: requests through every node, a zone stops under load, copies move under load, a removed node, bytes on each disk, backup of a node without all of it |
| cluster transactions | `tests/test_cluster_txn.cpp` | `publish_txn` over replicated streams and queues: all or nothing, leader changes, limits |
| kafka | `tests/test_kafka.cpp` | Kafka protocol without Java: batches and codecs, damaged input, groups, idempotence, transactions on one node and on three (every coordinator and leader stopped between any two steps, checkpoints, timeouts), restarts, leader loss, SCRAM; `tools/kafka-interop.sh` runs Kafka's own tools |
| oidc | `tests/test_oidc.cpp` | JWT logins: forged, altered, expired and foreign tokens, `none` and HMAC with the public key, key rotation, an issuer that is offline or hangs, HTTPS, claims to roles and tenants, sessions that end with their token on each protocol, Kafka OAUTHBEARER, a tenant's call passed on to another node |
| trace | `tests/test_trace.cpp` | `traceparent` parsing, sampling, OTLP export, a missing collector |
| encryption | `tests/test_encryption.cpp` | no payload, key or header of a message in any file of the data directory, the second tier or a backup; no nonce twice; cut and changed at every byte; wrong and missing keys change nothing; new keys under load; clusters where only some nodes encrypt. `RSTRATIX_TEST_ENCRYPT=1` runs every other suite with encryption on |
| compression | `tests/test_compression.cpp` | LZ4 round trips and damaged input, checked with the separate decoder for Kafka clients; JSON at most 40 %; every byte changed; a rewrite that ends at any point; `held/`, second tier, backup, clusters, encryption. `RSTRATIX_TEST_COMPRESS=1` makes the nodes of every other suite compress |
| backup | `tests/test_backup.cpp` | a restored node serves the same data; tiered segments, changed, missing and extra files, a damaged manifest, an unfinished restore, a running node |

**Process-level tools** (installed with `rstratix-cluster-tools`; each prints one
`RESULT` JSON line and exits non-zero on a failed check):

| Tool | Scenarios |
|---|---|
| `rstratix-powertest` | not installed, built with the sources; used by [run_power_cut.sh](../bench/reliability/run_power_cut.sh): power cuts at full load; with `fsync=always` nothing confirmed is lost and no confirmed ack comes back, with `interval` the log has no gap |
| `rstratix-crashtest` | SIGKILL during stream publishing, queue publishing and acking, and disk full (`RLIMIT_FSIZE`): nothing acknowledged lost, no acked job returned |
| `rstratix-scaletest` | `depth` (10M–100M queued jobs, restart, exactly-once drain), `concurrency` (100–1,000+ connections), `soak` (per-minute stats for hours), `tenants` (latency of a steady tenant while another one floods the broker, with and without a limit; fails above `--max-rise`) |
| `rstratix-cachebench` | load generator for the RStratix cache (Redis protocol): threads × connections, pipelining, SET:GET ratio, value size, skewed keys, collection workloads, authentication; reports ops/s, p50/p99/p99.9, GET hit rate and server CPU per request. `bench/cache/run.sh` runs builds side by side, for example the last release against the current one, with optional memory limit and eviction policy ([benchmarks/cache.md](benchmarks/cache.md)) |
| `rstratix-chaostest` | 3- or 5-node clusters: `partition` (leader isolated, minority split, every link cut, healed), `ack-kill` (leader SIGKILL while acks are confirmed), `soak` (mixed load with periodic kills), `bench` (batched and single publishes, consume + ack), `resync` (wiped follower catches up a backlog), `mixed` (a stream with six leaders and tiering, transactions, Kafka exactly-once, the cache and a queue at the same time, with a node SIGKILLed every `--kill-every` seconds: every series is numbered, so a lost, doubled or wrong message is seen), `power-loss` (remote only). Each run checks: nothing acknowledged lost, no confirmed ack returned, identical replica state (jobs held, next sequence). `--remote 1=host1,2=host2,3=host3 --ssh "ssh {host}"` drives installed nodes on separate machines: systemd for start and kill, iptables for partitions, sysrq for power loss. Set `CHAOS_PROBE=1` to print replication status every 200 ms |
| `rstratix-repltest` | three real processes: throughput, leader SIGKILL, rejoin, quorum loss, verification (`--pki` for mutual TLS); `--scenario resync` with a large backlog and an optionally wiped follower; `--scenario stream` SIGKILLs stream leaders in turn while producers publish, then compares every copy record by record; `--scenario membership --rounds N` replaces every machine in turn under load, killing leaders during the changes, then compares the copies and drains the queue. `--preload MIB` makes each copy large. `--scenario txn` publishes transactions over two streams and a queue while leaders are killed, then checks that each is whole. `--scenario deadletter` moves jobs to a replicated dead-letter queue while leaders are killed, then looks for lost and doubled ones. `--scenario throughput --size BYTES --batch N --producers N` measures publishing, reading, single publishes and the bytes that reach the disk, for a queue and a stream. `--leaders N` gives the streams several leaders. `--server KEY=VALUE,...` adds settings to every node. `--remote HOST,...` runs the scenarios stream, txn, membership and throughput against installed nodes, with `--faults kill,power,partition` |

**Separate machines.** `rstratix-chaostest --remote` and `rstratix-repltest --remote` run the
failure scenarios against installed nodes. The three-machine report used it on AWS, one node per availability
zone, together with a script of 19 control-plane checks (membership, token replication,
forwarding, drain, failure detection, rejoin). The cloud setup scripts are local and not
part of this repository.

Results: [benchmarks/multi-node-aws.md](benchmarks/multi-node-aws.md) (three machines),
[benchmarks/scale.md](benchmarks/scale.md),
[benchmarks/replication.md](benchmarks/replication.md),
[benchmarks/application.md](benchmarks/application.md) (a real service, against Kafka + NATS + Redis),
[ENGINEERING.md](ENGINEERING.md#8-crash-testing).

**Cache threading modes.** `ctest` runs the cache suites three times: with `cache_threading`
`auto`, `single` and `multi` (`RSTRATIX_TEST_CACHE=<mode> rstratix_tests cache`).

**Encrypted and compressed storage.** `ctest` runs the suites that store messages again with encryption at rest
(`RSTRATIX_TEST_ENCRYPT=1`) and with LZ4 (`RSTRATIX_TEST_COMPRESS=1`).

**Data races.** `cmake -B build-tsan -DRSTRATIX_TSAN=ON` builds with ThreadSanitizer.
On 2026-12-24 the groups cache (each mode), queue, stream, broker, tenants, exec, partition,
replicated, cluster, group, raft, federation and kafka ran with it. It found four faults, all
fixed: a federation callback that used memory after its function had returned, two plain
counters shared by threads, and a test's own object lifetime. The only reports left are inside
OpenSSL, which is not built with ThreadSanitizer.

**Sanitizers.**
`cmake -B build-asan -DRSTRATIX_SANITIZE=ON -DCMAKE_BUILD_TYPE=Debug && cmake --build build-asan && ./build-asan/rstratix_tests`
runs the suite under AddressSanitizer + UndefinedBehaviorSanitizer (with leak
detection). All 465 tests passed clean on 2026-12-31 with GCC 13 (Ubuntu 24.04), and 355 with GCC 15 earlier.
Run it with GCC 13 before a release: up to GCC 14, `for (auto& x : make().items())` frees what
`make()` returned before the loop starts. A backup of a node with tiered storage crashed that way.

**Processor load.** `cache-resp/modes: auto adds loops under load` needs a cache thread that is more than
70 % busy. Its commands cost the server much and the clients little, so two processors are enough.
`cache-resp/fairness` has one client that never pauses, and another one that must still get answers.

**Stress and soak.** `rstratix-bench` with large `--msgs` drives sustained load through
the full network path. `rstratix-scaletest --scenario soak` runs for hours with per-minute statistics.
Still planned: libFuzzer harnesses for `parse_frame` and `decode_message`.

## Benchmarks

`rstratix-bench` starts an in-process node on loopback (or targets `--server=host:port`)
and measures:

- core fire-and-forget publish and end-to-end delivery;
- acked batch stream appends and replay;
- synchronous queue publish and consume + ack;
- request/reply and persisted-publish latency percentiles.

Reference run (v0.1, 12th Gen Intel i7-12700F, 20 hardware threads, NVMe, Linux,
`fsync=interval`, 128-byte payloads, client and server on the same host):

| Scenario | Result |
|---|---|
| core publish, at-most-once | 1.03 M msg/s |
| core publish → subscriber, end to end | 0.84 M msg/s |
| stream publish, acked batches of 500, 4 partitions | 1.39 M msg/s (178 MB/s) |
| stream replay (fetch) | 1.98 M msg/s (253 MB/s) |
| queue publish, one synchronous request per message | 31 k msg/s (round-trip bound) |
| queue consume + ack, prefetch 1000 | 400 k msg/s |
| request/reply round trip | p50 90 µs · p99 119 µs · p99.9 166 µs |
| persisted publish ack (single message) | p50 28 µs · p99 65 µs · p99.9 102 µs |

These numbers come from one machine with client and broker sharing its CPUs. They are a
baseline for spotting regressions, not a competitive claim.

### Comparing with NATS JetStream, Redpanda, Kafka, Pulsar and RabbitMQ

Head-to-head runs: [benchmarks/brokers.md](benchmarks/brokers.md) and
[COMPETITIVE-GAPS.md](COMPETITIVE-GAPS.md#measured-performance). `bench/matrix/run_matrix.sh`
starts each broker with the same processors and memory and records its settings, its durability
class and every failed start. Compare only runs of the same durability class. For a comparison
on several machines:

1. **Use the same hardware.** Dedicated broker hosts, separate load-generator hosts,
   the same disks, and a 10/25 GbE network. Pin versions.
2. **Match durability.** Compare `fsync=always` against Kafka/Redpanda
   `acks=all` + `flush.messages=1` (Redpanda fsyncs by default), JetStream file storage
   with `sync_interval: always`, Pulsar `journalSyncData=true`, and RabbitMQ quorum
   queues with publisher confirms. Compare `fsync=interval` against those systems'
   default (page-cache) settings. Note that the others replicate (R=3) while RStratix
   v0.1 is a single node; compare against their R=1 setups until phase 4.
3. **Use the same workloads.** Use the OpenMessaging Benchmark workloads (1 KB / 100 B
   payloads; 1 / 16 / 100 partitions; 1–16 producers and consumers; fixed-rate runs for
   latency, max-rate runs for throughput). OMB's Kafka
   driver has not been tried against the Kafka listener ([KAFKA.md](KAFKA.md)); drive RStratix with
   `rstratix-bench --server=...` using matching payload sizes and producer counts.
4. **Report the whole picture.** Throughput at saturation, p50 / p99 / p99.9 / max
   latency at 50% and 80% of saturation, CPU and RSS per broker, and recovery time after
   SIGKILL.
