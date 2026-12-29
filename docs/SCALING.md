# Resource management, automatic scaling and overload protection

Audience: operators running RStratix nodes.

You configure the workload. RStratix works out how much the machine can safely carry, and
keeps the node within that. Any limit you set yourself is a hard upper bound: RStratix
optimises underneath it and never raises it.

```bash
rstratix resources            # what was detected, the effective limits and why, usage, pressure
rstratix concurrency status   # connections / workers / tasks against their limits
rstratix protection status    # pressure per resource, admission gates, rejection counters
rstratix scaling status       # control loop, worker pools, consumer-scaling advice, decisions
rstratix distribution status  # cluster nodes ordered by spare capacity
```

The dashboard's **Resources** page shows the same data and can change the limits at runtime.

## 1. What is detected

| Resource | Source |
|---|---|
| CPU | online cores, CPU affinity, the cgroup v2 quota (`cpu.max`) |
| Memory | RAM, `MemAvailable`, the cgroup limit (`memory.max`) |
| Disk | size and free space of the volume holding `data_dir` |
| File descriptors | `RLIMIT_NOFILE` (soft and hard), `fs.nr_open`, `fs.file-max` |
| Network | ephemeral port range, `somaxconn`, link speeds of the interfaces that are up |
| Pressure | Linux PSI (`/proc/pressure/*`), when the kernel provides it |
| Load | process CPU, memory, connections, descriptors, network and disk throughput |

Detection repeats every 5 s, so a changed cgroup limit or `ulimit` is picked up without a
restart.

## 2. Limits: automatic unless you set them

| Key (dotted alias) | Automatic value | When you set it |
|---|---|---|
| `max_cores` (`resources.cpu.max_cores`) | cores available to the process (affinity, cgroup quota) | I/O threads and pools size from it; capped at what exists |
| `max_memory` (`resources.memory.max_memory`) | RAM or cgroup limit minus `memory_reserve_pct` (15%) | the budget memory pressure is measured against; accepts `4GB`, `512MB` |
| `max_connections` (`concurrency.max_connections`, `networking.max_connections_per_node`) | the smaller of: file descriptors minus a reserve, and 60% of the memory budget at the *measured* bytes per connection | enforced exactly at accept; a value above the descriptor limit is capped, and the reason is shown |
| `max_workers` (`concurrency.max_workers`) | no fixed cap | queue consumers on this node, enforced exactly |
| `max_tasks` (`concurrency.max_tasks`) | no fixed cap (memory and disk pressure protect the node) | messages held by queues on this node, enforced exactly across all queues |
| `exec_blocking_threads` | follows the core budget (2–32) | maximum threads of the blocking pool |

Values:

- `auto` or `null` restores automatic calculation.
- `unlimited` removes a limit.
- Byte sizes take binary units with a `B` suffix (`4GB` = 4 GiB). Counts take plain
  numbers only, so `1M` is refused rather than silently meaning 1,048,576 connections.

`rstratix config set` prints the effective value with its source and any warning:

```text
$ rstratix config set concurrency.max_connections 2000000
concurrency.max_connections = 2000000
effective connections: 513803 (configured) - configured max_connections = 2,000,000
warning: requested 2,000,000 but RLIMIT_NOFILE is 524,288: at most 513,803 connections are possible.
         Raise LimitNOFILE (systemd) / ulimit -n (and fs.nr_open) or add nodes
```

Limits are enforced with compare-and-swap reservations, so concurrent requests cannot
overshoot them.

When a limit refuses work, nothing that was accepted is lost:

- The client gets `limit_exceeded` or `unavailable` and can retry.
- A new connection gets an explicit error frame before it is closed.

## 3. Control loop and protection

Every `resource_interval_ms` (1 s), each dimension is rated **ok**, **elevated** or
**critical**:

| Dimension | Measure | Elevated / critical (defaults) |
|---|---|---|
| memory | RSS as a share of the memory budget. A host with < 5% available raises it to elevated (producers slowed), and to critical only while the broker itself is at `host_memory_critical_own_pct` (40) % or more of its budget: memory other processes hold never makes it refuse publishes. `host_memory_low_pct` (5) sets the host threshold; 0 ignores host memory | `memory_high_pct` 80 / `memory_critical_pct` 92 |
| cpu | process CPU as a share of the core budget (smoothed) | `cpu_high_pct` 85 / `cpu_critical_pct` 97 |
| disk | free space on the data volume | `disk_free_low_pct` 10 / `disk_free_critical_pct` 3 |
| fds | descriptors as a share of `RLIMIT_NOFILE` | `fd_high_pct` 85 / `fd_critical_pct` 95 |
| connections | open connections as a share of the effective limit | `connections_high_pct` 90 / 100 |
| network | traffic as a share of link speed (when known) | 85 / 95 |
| disk_latency | 90th percentile of durable writes (`fdatasync`), smoothed; a flush of more than 16 MiB counts with its time per 16 MiB, because it takes long on a fast disk too; intervals with fewer than 4 are treated as quiet | `disk_latency_high_ms` 250 / `disk_latency_critical_ms` 1000 (0 = off) |
| replica_lag | Raft entries the slowest *live* follower is behind, over the queues and streams this node leads; the smaller of the last two measurements, so a node that catches up at once after a restart does not count | `replica_lag_high` 10000 / `replica_lag_critical` 50000 (0 = off) |

- **Rising:** a level rises immediately, because protection must not wait.
- **Falling:** a level drops one step only when the value is `scaling_hysteresis_pct` (5)
  below the threshold and `scaling_cooldown_ms` (10 s) has passed since the last change.
  This prevents flapping.

| Condition | Action |
|---|---|
| memory, disk, CPU, disk latency or replica lag elevated (policy `backpressure`) | producers are slowed: each publish waits `backpressure_delay_ms` before the next frame is read, so TCP flow control pushes back |
| one of them critical | the wait doubles every interval, up to `backpressure_max_delay_ms` (100). Slow disks and lagging replicas only ever slow producers; they never refuse publishes |
| pressure over | the wait halves every interval until it is gone, so producers do not all return at once |
| memory or disk critical | publishes are refused with a retryable `unavailable` (HTTP 503 + `Retry-After`); acks, consumption and the management API keep working |
| memory or descriptors critical | new client connections are refused with an explicit error; existing ones continue |
| memory elevated or CPU critical | worker pools stop adding threads; queued work waits and is not lost |
| any dimension elevated | optional background work is reduced (stream key-compaction is deferred; retention keeps freeing space) |

Every change is recorded in the resource history (`rstratix resources`, dashboard) and logged.

`rstratix scaling disable` (or `resources_auto_scaling = false`) stops the automatic gates
and automatic limits. Pressure is still measured and reported, and only the limits you
configured are enforced.

## 4. What scales automatically

| Component | Behaviour |
|---|---|
| Networking | Connections are multiplexed on event-loop threads, one per core of the core budget, never one per connection. Idle connections hold no read buffer: about 5.1 KB of server memory each, measured from 10k to 1M (see [benchmarks/connections.md](benchmarks/connections.md)). |
| Worker pools | The blocking and compute pools add a thread when work is queued and all threads are busy, up to their maximum. Threads idle for 30 s retire. Unused pools hold no threads. |
| Durability | Group commit batches `fdatasync` across all concurrent writers, so the batch grows with load ([ENGINEERING.md](ENGINEERING.md)). |
| Queues and consumers | Per queue, RStratix computes the consumers needed: arrival rate × processing time (Little's law), plus enough to drain the backlog in about a minute, bounded by `consumers_min` / `consumers_max`. |
| Cluster | Each node gossips a capacity score (headroom on its most constrained resource). `rstratix distribution status` orders nodes by it. |
| Monitoring and logging | The log writer and metrics sampler are asynchronous. Connection counts are O(1), and connection listings are bounded (1,000 by default). |

**Consumers are your processes.** RStratix does not start them. The consumer-scaling advice
is published:

- as the metric `rstratix_queue_desired_consumers{queue}`;
- through `GET /api/v1/scaling`.

So systemd templates, a Kubernetes HPA or KEDA can scale your workers from it.

## 5. Sizing beyond one machine

One node is bounded by its process and kernel limits. The measured costs:

- about 5.1 KB of server memory per idle connection;
- about 4.6 KB of kernel memory per socket;
- one file descriptor per connection.

| Connections | Needs |
|---|---|
| 500,000 on one node | 2.4 GiB RSS; `LimitNOFILE` ≥ 524,288 |
| 1,000,000 | two nodes here (descriptor limit), or one node with `LimitNOFILE=2000000` and `fs.nr_open` raised; ~5 GiB RSS + ~4.6 GiB kernel |
| 10,000,000 | ~10–20 nodes; ~50 GiB of application memory in total |

Connections scale out across nodes. Queued work does not need a connection per task, so
millions of tasks are held by queues and streams, not by sockets.

## 6. Producers that size their batches

Since 0.17, C++ client. A busy batching producer keeps `max_batch × max_in_flight`
messages (4,000 by default) at the broker, and each waits for all those before it. Most of that
wait gains nothing. With a target the producer finds the right amount itself:

```cpp
auto p = client->queue_producer("jobs", 1000, 4, /*target_ms=*/20);
```

- `target_ms` is how long a message may wait behind others, on top of the time the broker needs
  anyway. `max_batch × max_in_flight` stays the upper limit. `0` (default) keeps the fixed size.
- The producer measures the time to the reply. It doubles or halves the amount now and then, to
  tell its own queue from a slow disk or a long way.
- `in_flight_limit()` tells an application how many messages are useful now.
- It works for `queue_producer`, `stream_producer` and `event_producer`.
- With many producers on one busy broker each sees little effect of its own changes, and adapts slowly.

Three nodes on one virtual machine, replicated queue, producers that always have more to send
(2026-12-24). Delay is from `publish()` to the confirmation:

| Producers, message size | Batches | Messages/s | Median delay | p99 |
|---|---|---|---|---|
| 4, 200 B | fixed | 95,214 | 187 ms | 324 ms |
| 4, 200 B | `target_ms = 20` | 90,317 | 52 ms | 173 ms |
| 4, 200 B | `target_ms = 5` | 89,585 | 42 ms | 117 ms |
| 1, 10 kB | fixed | 2,166 | 2,237 ms | 2,439 ms |
| 1, 10 kB | `target_ms = 20` | 2,035 | 52 ms | 343 ms |

Producers now also end a batch at 960 KiB. Before, a batch of large messages could exceed what
a broker with `max_payload` accepts, and lose the connection.

### Letting messages wait for others

At rates that do not fill batches by themselves, each message travels alone: the lowest delay,
and the most processor time per message. `linger` (0.17, C++ client) trades one for the
other, as Kafka's `linger.ms` does:

```cpp
p->linger(std::chrono::milliseconds(2));      // queue, stream and event producers
acker->linger(std::chrono::milliseconds(2));  // ack_batcher
```

- A message waits at most that long. A full batch leaves at once. `0` is the default.
- Closing the client refuses what still waits. A producer that is dropped still sends it.
- With `ack_batcher`, the prefetch must cover what arrives while acknowledgements wait.

At 20,000 messages/s of 256 B, `linger` of 2 ms ([measured](benchmarks/comparison.md#letting-messages-wait)):
events need 2.5 instead of 15.7 processor seconds per million on the broker, jobs 6.4 instead of 24.6. The
median delay rises from 0.06 to 1.1 ms.
