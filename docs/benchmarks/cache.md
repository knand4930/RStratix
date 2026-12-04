# Cache benchmark: RStratix vs Redis (and Dragonfly)

Audience: engineers choosing a cache, or sizing the RStratix cache.

Measured 2026-12-04 on the build after 0.11.0 that gives cache connections their own event
loops ([CACHE.md, Design](../CACHE.md#design)). Every number below was measured. Dragonfly
is not in the tables: its binary was not installed on the measuring host. The harness
supports it (see [Reproduce](#reproduce)), and those runs are the next step.

## Summary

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

## What changed

Before this build, cache connections were served by the broker's I/O pool. On 8 CPUs that
was 4 threads sharing one scheduler queue. Measured with the same tool, single runs:

| 8 CPUs | 0.11.0 | this build | change |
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

**Broker check.** Broker throughput is unchanged, old against new rstratixd, alternating
runs:

| Workload | 0.11.0 | this build |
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
- **Dragonfly was not run.** Its binary was not available on this host. The runner
  supports it (`DRAGONFLY=/path/to/dragonfly`).
- **Strings only.** These runs use `GET` and `SET`. Collection commands were last measured
  in 0.10.0 ([CACHE.md](../CACHE.md#performance)).
- **No memory limit or eviction in these runs**, and no persistence on either side.
  RStratix has no cache persistence. Redis had RDB and AOF turned off.
- **Clients were not authenticated.** With authentication on, RStratix checks a token once
  per connection and permissions per command; that cost is not included.

## Reproduce

```bash
cmake --build build-pkg --target rstratixd rstratix-cachebench
bench/cache/run.sh results.jsonl rstratix redis-io                    # 8 scenarios, one run each
RUNS=3 bench/cache/run.sh results.jsonl rstratix redis-io
DRAGONFLY=/path/to/dragonfly bench/cache/run.sh results.jsonl rstratix redis-io dragonfly
SERVER_CPUS=0 THREADS=2 SCENARIOS="25 1 1:10 64 0" bench/cache/run.sh one-core.jsonl rstratix redis
```

`bench/cache/run.sh` starts each server fresh with persistence off. It then runs
`rstratix-cachebench --prefill` per scenario and appends one JSON line per run:

- the server and its CPU count;
- its peak RSS;
- the tool's `RESULT`: ops/s, p50/p99/p99.9, errors, server CPU seconds and µs per
  request.

Scenarios are lines of `<connections per thread> <pipeline> <SET:GET> <value bytes>
<hot %>`. Other variables: `SERVER_CPUS`, `CLIENT_CPUS`, `THREADS`, `DURATION`, `KEYS`,
`RSX_ARGS`.

Against any running server:

```bash
rstratix-cachebench --port 7420 --threads 8 --conns 50 --pipeline 1 --ratio 1:10 \
  --keys 1000000 --value 64 --prefill --seconds 10 [--auth TOKEN] [--server-pid PID]
```
