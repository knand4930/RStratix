# Idle-connection capacity: 10k to 1M connections

This report measures how many concurrent client connections an `rstratixd` node can hold and what each
one costs: server memory per connection, kernel memory, how fast connections are accepted, server CPU
while connections are opened and while they sit idle, and the latency seen by an active client while
the idle connections are held.

All numbers below come from real runs on the machine described below (2026-12-01, RStratix
**0.3.0**). Nothing is extrapolated unless it says so.

> **Version.** Not re-measured for 0.11.0. The per-second session sweep found here was
> removed the same day (see the update below) and is still gone in 0.11.0: sessions are
> re-validated only when credentials change or a token expiry is due. The `minimal`
> profile still uses 2 I/O threads. 0.6.0 re-measured 1k–100k connections at the same
> cost, about 5.2 KB of broker memory each ([reliability.md](reliability.md#connections-and-concurrency)).
> Since 0.10.0 a connection may also speak the Redis protocol: its first bytes are checked
> once, and only cache connections carry a cache session.

## Summary

| Target | Nodes | Established | Ramp time | Conn/s | Server RSS (total) | RSS / conn | Kernel slab / conn ¹ | Server CPU, ramp ² | Server CPU, idle hold ² | Active PING p50 / p95 / p99 | Active PUB ack p50 / p95 / p99 | Notes |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|---|
| 10,000 | 1 | 10,000 | 0.25 s | 40,486 | 13 → 63 MiB | 5,252 B | 5,977 B | 76 % | 0.5 % | 22.6 / 45.9 / 68.4 µs | 23.8 / 49.6 / 75.1 µs | target reached |
| 100,000 | 1 | 100,000 | 1.80 s | 55,525 | 13 → 503 MiB | 5,139 B | 8,823 B | 172 % | 2.7 % | 20.2 / 37.7 / 48.9 µs | 21.1 / 40.5 / 52.5 µs | target reached |
| 500,000 | 1 | 500,000 | 7.52 s | 66,516 | 13 → 2,447 MiB | 5,104 B | 9,157 B | 183 % | 12.9 % | 22.1 / 41.4 / 51.1 µs | 23.2 / 44.6 / 55.2 µs | target reached; 2 client processes |
| 1,000,000 | 2 | 1,000,000 | 10.95 s | 91,316 | 27 → 4,887 MiB (2 × 2.4 GiB) | 5,096 B | 9,200 B | 382 % (both nodes) | 29.0 % (both nodes) | 30.5 / 58.1 / 79.2 µs | 30.1 / 60.4 / 81.1 µs | target reached; 3 client processes; 37 MiB swapped out |

¹ Growth of `Slab` in `/proc/meminfo` divided by connections. On loopback this covers **both** socket ends
(client and server), so roughly half of it belongs to the server. See [Kernel memory](#kernel-memory).
² Percent of one CPU core: (utime + stime) of the server process(es) over the window. 100 % = one core busy.

Maximum latency (single worst sample) in the same runs: PING 2.5–3.4 ms; PUB ack 1.6 ms (10k), 10 ms
(100k), 54 ms (500k), 70 ms (1M). See [Observations](#observations).

What this shows:

- **Server memory is linear and flat at about 5.1 KB of RSS per idle connection**, from 10k to 1M.
- **One node held 500,000 connections**; 1,000,000 were held by two nodes on the same host. The per-process
  fd limit (524,288, no root to raise it) caps one node at about 523k. Memory was not the limit for one node.
- **Accept rate**: 55–67k connections/s per node with the `minimal` profile (2 I/O threads; the ~180 % ramp
  CPU is those two threads saturated), 91k/s across two nodes.
- **Active-client latency stays flat**: p99 stays under 82 µs with up to 1M idle connections open.
- **Idle connections are not free in CPU**: about 0.026 % of a core per 1,000 idle connections
  (12.9 % of a core at 500k). The cause is identified below.

### Update: per-second session sweep removed (same day, same machine)

The idle-CPU cost and the rare multi-millisecond PUB-ack spikes above came from the TCP listener
re-validating every session once per second. Sessions are now re-validated only when tokens, users,
roles or policies change, or when a session's token expiry comes due. Re-run of the 500,000 target:

| Target | Established | Conn/s | RSS / conn | Server CPU, idle hold | PING p50 / p95 / p99 / max | PUB ack p50 / p95 / p99 / max |
|---:|---:|---:|---:|---:|---|---|
| 500,000 (before) | 500,000 | 66,516 | 5,104 B | 12.9 % | 22.1 / 41.4 / 51.1 µs / – | 23.2 / 44.6 / 55.2 µs / **54 ms** |
| 500,000 (after) | 500,000 | 65,946 | 5,070 B | **5.8 %** | 22.1 / 40.6 / 50.4 µs / 3.5 ms | 23.1 / 43.9 / 54.3 µs / **2.5 ms** |

## Test system

| | |
|---|---|
| CPU | 12th Gen Intel Core i7-12700F: 12 cores (8 P + 4 E), 20 hardware threads |
| RAM | 30.4 GiB (`MemTotal` 31,903,300 kB), 8 GiB swap, `vm.swappiness` 60 |
| OS / kernel | Ubuntu 26.04.1 LTS, Linux 7.0.0-44-generic, x86_64 |
| Disk for server data | ext4 (`build/scale-test/data-node*`); the test does not write messages to disk |
| Other load | Shared desktop machine: IDE, browser, ClickHouse and parallel compile jobs were running. `MemAvailable` before the final runs was 16.1–16.6 GiB and moved by several hundred MiB on its own. |

### OS limits in effect

| Setting | Value | Effect on this test |
|---|---|---|
| `RLIMIT_NOFILE` (soft = hard) | 524,288 | Hard cap per process; one node can hold about 523k connections. Raising it needs root (`LimitNOFILE=` in systemd, or `/etc/security/limits.conf`). |
| `fs.nr_open` | 2,147,483,584 | Not limiting |
| `net.ipv4.ip_local_port_range` | 32768–60999 (28,232 ports) | Ports per (source IP, destination IP:port). Clients bind to 127.0.0.2, 127.0.0.3, … to get more. |
| `net.core.somaxconn` | 4,096 | Accept backlog cap; the server asks for `listen_backlog` = 4,096 |
| `net.ipv4.tcp_max_syn_backlog` | 2,048 | |
| `net.ipv4.tcp_mem` (pages) | 371,220 / 494,963 / 742,440 (1.42 / 1.89 / 2.83 GiB) | Counts only queued socket *buffers*. Idle connections use almost none (395–996 pages during the runs). |
| `net.ipv4.tcp_rmem` / `tcp_wmem` | 4096 131072 33554432 / 4096 16384 4194304 | Not allocated while idle |
| `net.ipv4.tcp_tw_reuse` | 2 (loopback only) | |
| conntrack | not loaded | |

## Method

### Server

`build/rstratixd` copied into `build/scale-test/bin/`, one process per node:

```
rstratixd --profile=minimal --node_id=scale-nodeN --data_dir=build/scale-test/data-nodeN \
          --tcp_port=17420 (node 2: 27420) --http_port=17421 (node 2: 27421) \
          --auth_required=false --log_stderr=false
```

The `minimal` profile means 2 I/O threads, a 4 KiB initial read buffer, and no dashboard, WebSocket or
log store. Authentication is off. Connections are plain TCP (no TLS).
The 1M run uses **two independent standalone nodes** on the same host. They are not clustered;
the test measures connection capacity, not replication.
The server's `ulimit -n` is raised to the hard limit (524,288).

### Idle clients

`rstratix-bench --only=connections` (`bench/bench.cpp`) opens connections asynchronously
(Boost.Asio coroutines, up to `--inflight` connects in flight, 4 client threads). Each connection:

1. binds to a source address from `--source-ips` (round-robin, with `IP_BIND_ADDRESS_NO_PORT` so the
   kernel picks the port per 4-tuple at `connect()`),
2. connects to a node from `--servers` (round-robin),
3. sends `CONNECT` and `PING`, and waits for the `CONNECT` reply and the `PONG`. The session is then fully
   set up on the server.
4. After that the socket stays silent. The client keeps only the file descriptor (4 bytes); the Asio
   socket object is released.

Sockets are closed with `SO_LINGER {1, 0}` (RST), so runs do not leave TIME_WAIT entries behind.
Each client process keeps at most 450,000 sockets. Source IPs are disjoint between client processes,
with at most 5,000 connections per (source IP, node) pair. Above about half of the 28k port range,
the kernel's port search in `connect()` slows down noticeably. In a trial of 60k connections over 3
source IPs, the rate fell from 21k/s to 7.5k/s.

### Measurements

Collected by `tools/scale-test.sh`:

- **Baseline**: server RSS (`VmRSS`), `Slab`, `SUnreclaim`, `MemAvailable` and `pswpout`, taken 1 s
  after the nodes start listening and before any client connects.
- **Ramp**: all client processes start together. Ramp time is the slowest client's time from start to
  its last established session. Conn/s = established ÷ ramp time.
  Ramp CPU = server CPU ticks between the start and the moment the last client reported.
- **Idle hold**: 10 s with every connection open and silent. Server CPU is sampled over this window.
- **Active client**: after the hold, a separate process connects from 127.0.0.1 with one
  `client::Client` per node. For 5 s it alternates a PING round trip (`flush()`) and a publish of a
  64-byte message with broker ack (`publish()`), one request outstanding at a time. The table reports
  the percentiles of those samples (61k–104k samples per run).
- **Final readings**: server RSS, `Slab`, `SUnreclaim`, `MemAvailable` and swap-out are read again
  after the probe, while the connections are still open. Then every process is stopped.
  RSS per connection = (RSS after − RSS baseline) ÷ established.

### Memory protection

Each client process reads `MemAvailable` every 100 ms and stops opening connections when it falls
below `--mem-guard-mb` (default 2,048 MiB). The result is then reported as `stop: memory guard`.
A client also stops when it reaches its fd limit.
The orchestrator aborts and kills everything if `MemAvailable` falls below half the guard, or if the
kernel swaps out more than `SWAP_GUARD_MB` (default 4,096 MiB) during the run.
Before starting, it refuses a target whose estimated memory (14,500 B per connection) exceeds
`MemAvailable` minus the guard, unless `FORCE=1` is set.

The guard was checked deliberately by setting the guard 2.5 GiB below the current `MemAvailable`
with a 500k target. Both clients stopped at **311,004 connections**
(`stop: memory guard: MemAvailable 13511 MiB < guard 13547 MiB`). The run still completed its
hold, probe and cleanup normally.

## Kernel memory

Socket memory lives in the kernel, not in the server's RSS: `struct tcp_sock`, the socket inode and
dentry, the `struct file`, and epoll entries. On loopback **both ends of every connection are on this
host**, so the slab growth below counts a client socket and a server socket for each connection.

| Connections | `Slab` growth | `SUnreclaim` growth | Slab per connection (both ends) |
|---:|---:|---:|---:|
| 10,000 | 57 MiB | 44 MiB | 5,977 B |
| 100,000 | 841 MiB | 577 MiB | 8,823 B |
| 500,000 | 4,366 MiB | 2,975 MiB | 9,157 B |
| 1,000,000 | 8,774 MiB | 5,975 MiB | 9,200 B |

That works out to about **4.6 KB of kernel slab per socket end**. For 1M connections on this host the
total was 4.8 GiB of server RSS plus 8.6 GiB of slab, about 13.3 GiB. `MemAvailable` fell from
16.4 GiB to 5.5 GiB.
These deltas are host-wide, so other processes on the machine add noise of a few hundred MiB.
The 10k figure is low because slab caches already had free objects.

**Planning estimate for a dedicated server** (extrapolated, not measured on a separate client host):
about 5.1 KB of RSS plus about 4.6 KB of kernel memory, or about **10 KB per idle connection**.
That is roughly 10 GB for 1M connections on one host, plus the fd limit raised above 1M.

## Observations

1. **Idle CPU grows linearly with connections**: 0.5 % → 2.7 % → 12.9 % of one core at
   10k → 100k → 500k, and 29 % across two nodes at 1M. Even with zero traffic, the server does
   O(connections) work every second.
   `TcpServer::refresh_loop` (`src/net/tcp_server.cpp`) wakes every second, copies a
   `shared_ptr` to every session under the session mutex, and calls `revalidate()` on each one.
   Doing this only when credentials or ACLs actually change (or only for authenticated sessions)
   would make idle connections almost free in CPU. **Since done:** see
   [the update](#update-per-second-session-sweep-removed-same-day-same-machine). Idle CPU at
   500k fell from 12.9 % to 5.8 % of a core.
2. **Rare multi-millisecond PUB-ack outliers at high counts**: the maximum was 54 ms at 500k and 70 ms
   at 1M, but p99 stayed under 82 µs. This is likely related to the per-second sweep in point 1 (the
   sweep and its 500k-entry vector run on the server's threads), but that has **not** been confirmed
   by profiling.
3. **Accept rate is bounded by the I/O threads**: about 180 % server CPU during the ramp, which is the
   2 I/O threads of the `minimal` profile running flat out. Two nodes (4 I/O threads in total) reached
   91k/s. The client processes ran on the same CPUs.
4. **Earlier 1M attempt with less free memory**: at 18:57, `MemAvailable` was 10.2 GiB at the start
   and the planning check refused the target. With `FORCE=1` the run still reached 1,000,000 in 13.7 s
   (73k/s, 5,101 B/conn, 8,581 B slab/conn). `MemAvailable` bottomed out at 2.34 GiB, 0.34 GiB above
   the guard. The kernel kept it there by swapping out other processes: free swap fell to 0.9 GiB of
   8 GiB. That version of the harness did not yet measure swap-out, so the amount is not known
   exactly. After that run, swap-out measurement and `SWAP_GUARD_MB` were added.
   **Lesson: on a shared host, `MemAvailable` alone does not prevent swapping.**
5. No connection failed in any run (0 connect, handshake or refused-session errors).

## What loopback testing does and does not show

- **Kernel memory is doubled.** Both socket ends are charged to the same host. A real server host
  carries only its own end (about 4.6 KB per connection), so the server host needs about half the
  slab measured here.
- **Client and server share the CPU.** The ramp rate includes the client's own connect work on the
  same 20 threads. Separate client hosts would remove that contention.
- **No network.** Loopback has no NIC, no interrupts or RSS/RPS queues, no MTU-sized packets, no RTT
  and no packet loss. Real accept rates are bounded by RTT and SYN processing over the wire, and
  active latency adds the network round trip (the 20–30 µs p50 here is software-only).
- **No middleboxes.** There is no conntrack, firewall or load balancer. With conntrack loaded, each
  connection also uses a conntrack entry (`nf_conntrack_max` would need raising).
- **Port and address limits.** Port exhaustion is handled here by binding to many 127.x addresses.
  A multi-host test gets source diversity from multiple client hosts or multiple IPs per client.
- **fd limits.** Beyond about 523k connections per node, raise `LimitNOFILE` / `fs.nr_open` (root).
  The server itself has no per-node limit (`max_connections` = 0).

A real multi-host capacity test would run the nodes on a dedicated host with `LimitNOFILE` above 1M,
the clients on 2+ other hosts, and measure server-host `Slab` and RSS only.

## Reproduce

```bash
cmake --build build -j8 --target rstratixd rstratix-bench
tools/scale-test.sh 10000
tools/scale-test.sh 100000
tools/scale-test.sh 500000
tools/scale-test.sh 1000000          # 2 nodes; add FORCE=1 if the memory pre-check refuses
```

The script copies the binaries to `build/scale-test/bin`. It writes per-run logs and every client's
`RESULT` line to `build/scale-test/run-<target>-<timestamp>/` and appends one `SUMMARY` JSON line per run
to `build/scale-test/results.jsonl`. It kills all servers and clients on exit, error, Ctrl-C or TERM.
Knobs: `GUARD_MB`, `SWAP_GUARD_MB`, `HOLD_SEC`, `ACTIVE_SEC`, `CLIENT_MAX`, `PAIR_MAX`, `INFLIGHT`,
`EST_BYTES`, `SERVER_ARGS`, `BASE_PORT` (documented at the top of the script).

Single client process against a running node (ports and pid are examples):

```bash
rstratix-bench --only=connections --connections=100000 \
  --servers=127.0.0.1:17420 --server-pids=$(pgrep -n rstratixd) \
  --source-ips=127.0.0.2-127.0.0.21 --inflight=2000 --mem-guard-mb=2048 --hold-sec=10 --active-sec=5
```

It prints a human summary and a `RESULT {json}` line with established, failed, stop reason, ramp time,
conn/s, per-node RSS and CPU, `MemAvailable` (before, after and minimum), Slab/SUnreclaim/TCP-mem
deltas, swap-out, and PING/PUB percentiles.
With several concurrent client processes, the per-node `bytes_per_conn` inside one client's `RESULT`
divides the whole node's growth by that client's share and is not meaningful. Use the orchestrator's
`SUMMARY` instead.
