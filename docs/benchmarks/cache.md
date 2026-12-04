# Cache benchmark: RStratix 0.12.0

Audience: engineers choosing a cache, or sizing the RStratix cache.

Measured 2026-12-04 on RStratix 0.12.0, which gives cache connections their own event loops
and each cache shard its own entry allocator ([CACHE.md, Design](../CACHE.md#design)).
Every number below was measured. [0.12.0 against 0.11.0](#0120-against-0110) covers
strings, collections, a memory limit with eviction, and authenticated clients. The Redis
tables further down are a one-time reference. They were measured with the same tool on a
development build of 0.12.0, before the per-shard entry allocator was added.

## Summary

- **Against 0.11.0.** 0.12.0 served 1.6–2.0× the requests per second in every scenario:
  strings, all four collection types, a memory limit with eviction, and authenticated
  clients. p99 was lower in all but one row, where it was level.
- **Memory under eviction** stays near the limit: 173 MiB peak for a 128 MiB limit
  (0.11.0: 166 MiB).

Against Redis 8.12, as a one-time reference:

- **Throughput.** On 8 server CPUs, RStratix served more requests per second than Redis
  8.12 with 8 I/O threads in every scenario:
  - +15 % to +49 % without pipelining;
  - 3.4–3.5× with pipelining.
- **CPU.** RStratix used less server CPU per request: 8.0 µs against 9.3 µs at 400 clients.
- **One core.** Without pipelining it is level with single-threaded Redis. With pipelining
  it is faster.
- **Memory.** 1M 64-byte keys took 139 MiB peak against Redis's 146 MiB. The RStratix
  figure includes the broker.
- **Where Redis is ahead.** p99 latency with 2,000 clients (4.8 against 5.1 ms) and with
  1 KiB values (0.88 against 0.92 ms). Both differences are inside the run-to-run ranges.

## 0.12.0 against 0.11.0

Both builds were run with the same tool and setup ([Setup](#setup)): 400 clients, no
pipelining unless stated, 3 runs each, medians shown. The 0.11.0 binary is the released
package.

**Strings**, 1M keys, 64-byte values, 1 SET per 10 GETs unless stated:

| Scenario | 0.11.0 ops/s | 0.12.0 ops/s | p99 ms, 0.11.0 → 0.12.0 |
|---|---|---|---|
| 64 clients | 541k | **1,014k** | 0.155 → 0.086 |
| 400 clients | 514k | **990k** | 1.03 → 0.73 |
| 2,000 clients | 443k | **850k** | 5.87 → 4.69 |
| 64 clients, pipeline 16 | 4.74M | **7.91M** | 0.30 → 0.27 |
| 400 clients, pipeline 16 | 4.62M | **7.67M** | 1.70 → 1.19 |
| SET:GET 1:1 | 520k | **999k** | 1.01 → 0.77 |
| 1 KiB values | 519k | **890k** | 1.03 → 0.82 |
| 90 % of requests on 1 % of keys | 511k | **1,007k** | 1.04 → 0.81 |

**Collections**, half writes and half reads or pops. "1,000 keys" spreads the requests over
1,000 collections; "one key" sends every request to the same collection, so all of them
take the same shard lock.

| Workload | Commands | 1,000 keys, 0.11.0 → 0.12.0 | one key, 0.11.0 → 0.12.0 |
|---|---|---|---|
| list | `LPUSH` / `RPOP` | 546k → **982k** | 531k → **977k** |
| set | `SADD` / `SPOP` | 521k → **990k** | 503k → **814k** |
| hash | `HSET` / `HGET` | 528k → **968k** | 543k → **976k** |
| sorted set | `ZADD` / `ZPOPMIN` | 485k → **843k** | 495k → **817k** |
| counter | `INCR` | 559k → **1,006k** | |
| list read | `LRANGE key 0 99` (100 × 64 B) | 312k → **530k** | |

p99 was lower on 0.12.0 in every collection row, for example 0.95 → 0.67 ms for lists and
1.60 → 1.24 ms for `LRANGE`. The one-key set row is the exception: p99 was level (1.17 →
1.16 ms). `LRANGE` replies are about 7 KiB each, so at 0.12.0's rate the client needs more
than 8 CPUs to read them. That row used 12 client threads on CPUs 8–19. With 8, the client
was the bottleneck and its own queueing added about 2 ms to p99.

**Memory limit and eviction.** `cache_max_memory` 128 MiB, 64-byte values, keys drawn from
4M, so most writes evict:

| Scenario | 0.11.0 | 0.12.0 | Peak RSS, 0.11.0 → 0.12.0 | GET hit rate |
|---|---|---|---|---|
| uniform keys, SET:GET 1:1, `allkeys-lru` | 524k ops/s | **959k** | 166 → 173 MiB | 31.0 % both |
| same, pipeline 16 | 3.81M | **6.13M** | 167 → 174 MiB | 31.0 % both |
| 90 % on 1 % of keys, 1:10, `allkeys-lru` | 554k | **1,017k** | 166 → 172 MiB | 88.1 → **92.0 %** |
| same, `allkeys-lfu` | 549k | **1,006k** | 165 → 172 MiB | 88.5 → **92.0 %** |

The resident size stays within about 45 MiB of the limit, which is the same as 0.11.0
apart from the event loops' fixed cost (see [Memory](#memory)). The eviction policies did not
change in 0.12.0. The higher hit rate in the skewed rows is most likely because 0.12.0
served twice as many requests in the same 5 seconds, so the hot keys spent a larger share
of the run already cached. This was not isolated.

**Authenticated clients.** With `auth_required=true` and a token holding only
`cache.read` and `cache.write`, rates match the unauthenticated runs: 1,006k ops/s
(0.11.0: 548k), and 7.95M with pipeline 16 (0.11.0: 4.68M). The token is checked once per
connection. 0.12.0 resolves the token's cache permissions into bits at `AUTH` time, so each
command's permission check is a bit test.

### Memory

0.12.0 uses about 8–10 MiB more resident memory than 0.11.0 at the same data size: each
cache event loop has its own thread stack and buffers. With 1M 64-byte keys, the peak was
147 MiB, against 137 MiB on 0.11.0.

Under eviction, entries are freed by whichever loop's write evicts them. Before 0.12.0,
each entry was a general allocator block, and a block freed on one thread was not reused
by an insert on another. With 8 loops writing and evicting, the process grew to 249 MiB
for a 128 MiB limit, measured on a development build. 0.12.0 places entries up to 1 KiB in
16 KiB pages owned by the entry's shard. An entry is created and freed only while its
shard's lock is held, so a freed slot is reused by that shard's next insert, whichever
thread makes it. Larger values still use the general allocator.

In the hash rows, 0.12.0 made twice as many writes in the same 5 seconds and ended with
88 MiB of hash data against 68 MiB. Peak RSS was 130 against 94 MiB.

## What changed in 0.12.0

Before 0.12.0, cache connections were served by the broker's I/O pool. On 8 CPUs that
was 4 threads sharing one scheduler queue. Measured with the same tool, single runs:

| 8 CPUs | 0.11.0 | 0.12.0 | change |
|---|---|---|---|
| 64 clients, no pipelining | 660k ops/s | 1.01M | +53 % |
| 400 clients, no pipelining | 469k | 985k | +110 % |
| 2,000 clients, no pipelining | 388k | 825k | +113 % |
| 400 clients, pipeline 16 | 4.58M | 7.77M | +70 % |
| 400 clients, 1 KiB values | 251k | 916k | +265 % |
| one core, 50 clients, server CPU per request | 4.95 µs | 4.2–4.9 µs | Redis: 3.8–4.6 µs |

The changes:

1. **One event loop per core for cache connections** (`cache_io_threads`, default one per
   core of the node's budget). A connection whose first bytes are the Redis protocol is
   moved, socket and already-read bytes, to the next loop. Each loop is single-threaded and
   shares no scheduler queue. Broker connections stay on `io_threads`, so the broker is
   unaffected.
2. **No coroutine switch per request.** The reader runs the commands it has read
   synchronously. A connection suspends only for a blocking pop or a client that is not
   reading its replies.
3. **Per-thread counters.** Process-wide metric counters are striped over 16 cache lines,
   so loops bumping them on every request do not contend.
4. **No configuration lock per request.** The value-size limit is read from an atomic.
5. **Per-shard entry allocator.** Entries up to 1 KiB live in pages owned by their shard;
   see [Memory](#memory).
6. **Permission bits.** A connection's cache permissions are resolved once, at `AUTH`.

**Broker check.** Broker throughput is unchanged, old against new rstratixd, alternating
runs:

| Workload | 0.11.0 | 0.12.0 |
|---|---|---|
| events 1→2, 256 B | 1.18M/s | 1.18M/s |
| jobs 4→4, 256 B (5 runs) | 1.02M/s | 1.03M/s |
| events 4→4, 1 KiB | 483k/s | 492k/s |

## Setup

| | |
|---|---|
| Host | i7-12700F (8 performance cores with hyper-threading + 4 efficiency cores), 30 GB RAM, Ubuntu 26.04, Linux 7.0; loopback |
| Server CPUs | 0–7 (4 performance cores, both hyper-threads), `taskset` |
| Client CPUs | 8–15 (the other 4 performance cores) |
| Client | `rstratix-cachebench`, 8 threads, each with its own epoll loop; connections per thread × 8 = clients |
| RStratix | `--profile=standard --auth_required=false`, otherwise defaults: `cache_io_threads` = 8 (the CPUs it may use) |
| Redis | 8.12.0, `--save '' --appendonly no --io-threads 8` |
| Keys | 1,000,000, written once before each run (`--prefill`); uniform random access unless "skewed" |
| Requests | `SET key value` and `GET key`, 1 SET per 10 GETs unless stated |
| Runs | fresh server per scenario; 1 s warm-up, 5 s measured; 3 runs; medians shown |

**Latency** is per request: the time from sending a batch to receiving the reply that
completes it, the way memtier_benchmark counts it. **Server CPU** is the server process's
user + system time during the measured 5 s (`/proc/<pid>/stat`), divided by the requests.
**Memory** is the process's peak RSS (`VmHWM`). It includes the 1M keys and, for RStratix,
the broker (about 20 MiB idle).

## Results: 8 server CPUs

| Scenario | RStratix ops/s | p50 / p99 ms | µs CPU per req | Redis ops/s | p50 / p99 ms | µs CPU per req |
|---|---|---|---|---|---|---|
| 64 clients | **1,009k** | 0.061 / 0.106 | 7.82 | 676k | 0.091 / 0.220 | 9.77 |
| 400 clients | **985k** | 0.383 / 0.750 | 8.03 | 830k | 0.457 / 0.897 | 9.27 |
| 2,000 clients | **825k** | 2.245 / 5.145 | 9.59 | 710k | 2.310 / **4.751** | 10.00 |
| 64 clients, pipeline 16 | **7,846k** | 0.124 / 0.247 | 1.01 | 2,224k | 0.453 / 0.725 | 1.24 |
| 400 clients, pipeline 16 | **7,773k** | 0.790 / 1.253 | 1.02 | 2,279k | 2.703 / 4.227 | 1.26 |
| 400 clients, SET:GET 1:1 | **1,002k** | 0.375 / 0.758 | 7.90 | 837k | 0.457 / 0.823 | 9.31 |
| 400 clients, 1 KiB values | **916k** | 0.399 / 0.922 | 8.64 | 798k | 0.481 / **0.881** | 9.70 |
| 400 clients, skewed (90 % on 1 % of keys) | **1,016k** | 0.375 / 0.692 | 7.78 | 842k | 0.457 / 0.823 | 9.23 |

| Peak memory with 1M keys | RStratix | Redis |
|---|---|---|
| 64-byte values | 139 MiB [136–149] | 146 MiB [142–154] |
| 1 KiB values | 1,286 MiB | 1,299 MiB |

Without `--io-threads`, Redis runs commands and I/O on one thread. With 400 clients it then
served about 222k requests/s (redis-benchmark, same host), a quarter of RStratix's rate.

## Results: one server CPU

Server on CPU 0, client with 2 threads × 25 connections, 3 runs, each run's value shown:

| Scenario | RStratix | Redis (single-threaded) |
|---|---|---|
| no pipelining, ops/s | 231k, 202k, 233k | 220k, 213k, 257k |
| no pipelining, µs CPU per request | 4.24, 4.87, 4.23 | 4.47, 4.62, 3.85 |
| pipeline 16, ops/s | **1.60M, 1.86M, 1.88M** | 1.31M, 1.48M, 1.40M |

At one request per round trip, both servers spend most of each request in the kernel: one
`epoll_wait`, one `read`, one `write`. The difference is within the noise of this host.

## How to read these numbers

- **Scaling with cores is the main difference.** RStratix runs commands on every loop at
  once: keys are spread over 64+ independently locked shards. Redis 8 with `io-threads`
  offloads reading and writing to threads but executes every command on its main thread.
  The pipelined rows show that ceiling most clearly.
- **Latency follows from throughput** at a fixed number of clients: with 2,000 clients
  each waiting for its reply, p50 is about clients ÷ throughput. The p99 differences
  between the two servers are small, and in two rows they favour Redis.
- **The host was not idle.** A desktop session and other work ran during the runs. The
  ranges across the 3 runs are in the raw output. Throughput varied by up to about 15 %
  between runs, p99 by more.

## Limits

- **One host, loopback.** There is no network: real deployments add a round trip to every
  request, and the client and server share caches and memory bandwidth.
- **5-second runs.** Long runs, where fragmentation and eviction reach a steady state, were
  not measured. The eviction rows cover 5 seconds after writing 4M keys into a 128 MiB
  limit.
- **No persistence.** RStratix has no cache persistence. Redis, in the reference tables,
  had RDB and AOF turned off.
- **The Redis reference predates the final 0.12.0 build.** The string rows of
  [0.12.0 against 0.11.0](#0120-against-0110) show the final build is within the
  run-to-run ranges of that development build.

## Reproduce

```bash
cmake --build build-pkg --target rstratixd rstratix-cachebench
# 8 string scenarios, 3 runs, the released 0.11.0 against this build
RUNS=3 bench/cache/run.sh results.jsonl old=/usr/bin/rstratixd new=build-pkg/rstratixd
# collections, eviction and authentication
RUNS=3 SCENARIOS="50 1 1:1 64 0 list 1000
50 1 1:1 64 0 zset 1
50 1 1:1 64 0 kv 4000000 128 allkeys-lru
50 1 1:10 64 90 kv 4000000 128 allkeys-lfu
50 16 1:10 64 0 kv 1000000 0 allkeys-lru 1" bench/cache/run.sh more.jsonl new=build-pkg/rstratixd
# LRANGE: the client needs more CPUs to read 7 KiB replies
RUNS=3 CLIENT_CPUS=8-19 THREADS=12 SCENARIOS="33 1 1:1 64 0 lrange 1000" bench/cache/run.sh lrange.jsonl
```

`bench/cache/run.sh` starts each rstratixd fresh for every scenario. It then runs
`rstratix-cachebench` and appends one JSON line per run:

- the build label and the server's CPU count;
- its peak RSS and the cache's own byte count (`/metrics`);
- the memory limit, eviction policy and whether authentication was on;
- the tool's `RESULT`: ops/s, p50/p99/p99.9, errors, GET hit rate, server CPU seconds and
  µs per request.

Scenarios are lines of `<connections per thread> <pipeline> <SET:GET> <value bytes>
<hot %> [workload] [keys] [memory limit MiB] [policy] [auth 0|1]`. Workloads are `kv`
(GET/SET), `list`, `set`, `hash`, `zset`, `lpush`, `sadd`, `hset`, `zadd`, `lrange` and
`incr`. With auth 1 the server requires authentication and the client uses a token with
`cache.read` and `cache.write` only. Other variables: `SERVER_CPUS`, `CLIENT_CPUS`,
`THREADS`, `DURATION`, `RUNS`, `RSX_ARGS`.

Against any running server:

```bash
rstratix-cachebench --port 7420 --threads 8 --conns 50 --pipeline 1 --ratio 1:10 \
  --keys 1000000 --value 64 --prefill --seconds 10 [--workload kv] [--auth TOKEN] [--server-pid PID]
```
