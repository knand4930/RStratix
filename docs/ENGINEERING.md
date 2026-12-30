# Engineering strategy: languages, concurrency and performance

Audience: engineers changing the RStratix runtime.

RStratix picks a language and an execution model **per workload, by measurement**. A
component is moved to another language only when a benchmark on real hardware shows a
gain. When the measurement shows no gain, it stays in C++, and this document says so.

| Language | Used for | Where |
|---|---|---|
| **C++23** | everything on the platform: networking (Asio/Beast coroutines), broker, scheduling, storage, cluster, auth, management | `src/` |
| **x86-64 assembly** | the 3-way CRC32C kernel (every stored record is checksummed) | `src/common/crc32c_x86_64.S` |
| **Fortran 2018** | numeric kernels for stream aggregation (statistics, quantiles, EWMA, regression, anomaly counts) | `src/compute/kernels.f90` |
| **C** | the ABI between languages (`include/rstratix/compute/kernels.h`) and the POSIX system interface | — |

No other language or runtime dependency is introduced. The gfortran runtime is linked
statically, so packages gain no new dependency.

## 1. Where the time went: audit of blocking operations

All of the following ran on Asio event-loop threads, so they stalled every connection
served by that thread. Each now runs elsewhere.

| Blocking operation | Before | Now |
|---|---|---|
| `fdatasync` for `fsync=always` publishes | on the I/O thread, **inside the partition's exclusive lock**, once per publish | group commit on sync threads, outside all locks; the reply is sent when durability completes (§2) |
| `fdatasync` for `fsync=always` queue acks | on the I/O thread, inside the queue lock, once per ack | same group commit |
| `fdatasync` for `fsync=interval` | on the scheduler thread inside the log/queue lock: publishers to that partition waited | handed to the sync threads; nobody waits |
| diagnostics (disk checks, **full storage CRC scan**, connectivity probes) | on the I/O thread of the HTTP / TCP `ADMIN` request | `blocking` pool |
| log search, trace lookup, export (reads rotated files) | I/O thread | `blocking` pool |
| configuration backup / restore (file I/O + fsync) | I/O thread | `blocking` pool |
| management calls forwarded to other nodes (`--node`, `node=all`) | **synchronous HTTP client on the I/O thread** | `blocking` pool |
| alert webhooks (5 s timeout per channel) | on the alert-evaluation thread: one slow endpoint delayed all rules | `blocking` pool, fire-and-forget |
| webhook channel test | I/O thread | `blocking` pool |

Still synchronous, deliberately:

- **Waiting for a disk that is too slow.** An append waits when two full segments are still being
  flushed or, with `fsync=interval`, when one segment (at most 256 MiB) is not flushed.
- **Metadata journal writes.** Stream or queue creation and token changes write a
  small `fsync`ed record. These are rare administrative events.
- **The storage engine's `pwrite`.** It goes to the page cache and costs about a
  microsecond per batch. Moving it to another thread would cost more than it saves.

## 2. Group commit (`storage/sync.hpp`)

- Each durable file has a `SyncHandle` holding a write counter and a durable counter.
- A writer appends under its own lock, then increments the write counter.
- A sync thread reads the counter, calls `fdatasync` once, and marks everything up
  to that count durable. Every publisher that wrote before the call shares it.
- Network handlers open a `DeferScope` around the synchronous broker call. Durable
  writes register **tickets** instead of waiting.
- The reply (publish ack, queue ack, HTTP response, WebSocket reply) is sent from the
  completion. The event loop never waits for the disk.
- Files are flushed side by side, each by one thread at a time. Files with waiting writes stand in
  one line, and any free sync thread takes the next. What arrives during a file's flush shares that
  file's next one.
- While a stream's log is flushed and no other file is, what is appended meanwhile is already handed
  to the disk (`start_ahead`). This only shortens the next flush: a confirmation still waits for the
  `fdatasync` that covers it.
- Callers without a scope (internal pipelines, tests) still block. Even then, they block
  outside the log lock and share syncs with everyone else.

Guarantees are unchanged:

- With `fsync=always`, an acknowledgement is sent only after the data is on stable
  storage. If `fdatasync` fails, the client gets an error instead of an ack.
- Messages can be *delivered* to consumers up to one sync window (one device flush)
  before they are durable. Only a power or kernel failure inside that window can lose
  them. That message was never acknowledged to its producer.

Measured on Ubuntu 26.04 with an i7-12700F, consumer NVMe (ext4, `fdatasync` ≈ 3.3 ms),
`fsync=always`, 1 partition, 2 I/O threads, 128-byte messages. Each producer waits for
every ack (`rstratix-bench --only=durable`):

| Producers | Throughput before | Throughput after | Ack p50 after | **PING p50 on an unrelated connection**, before → after |
|---|---|---|---|---|
| 1 | 309 msg/s | 292 msg/s | 3.3 ms | 31 µs → 35 µs |
| 16 | 298 msg/s | **2,441 msg/s** (8.2×) | 6.5 ms | **49 ms → 31 µs** |
| 64 | — | **9,152 msg/s** | 6.6 ms | 25 µs |

A single producer cannot go faster than one device flush per message; that is physics,
not code. More producers, more partitions or `PUB_BATCH` raise throughput. An NVMe drive
with power-loss protection flushes in microseconds instead of milliseconds.

> Benchmarking note: `/tmp` is tmpfs on many systems, where `fsync` is free. The
> benchmark's default data directory is now `./rstratix-bench-data` on the real disk;
> pass `--data-dir` to choose the device under test.

## 3. Execution router (`common/exec.hpp`)

| Pool | Threads (default) | Runs |
|---|---|---|
| event loops (`io_threads`) | min(cores, 4); a quarter of the cores above 16, at most 8 (minimal profile: 2) | network, protocol, routing, delivery |
| `blocking` | cores/4, 2–4 (minimal: 1) | workloads `diagnostics`, `storage_verify`, `log_query`, `log_export`, `config_backup`, `webhook`, `forward` |
| `compute` | cores/2, 1–8 (minimal: 1) | no default workload (see §5); available as a routing target |
| `sync` | one per core, 4–16; minimal: 1 (they wait for the disk, not for a processor) | group-commit `fdatasync` |

- Pools start their threads on first use, so an idle node keeps its thread count.
- Queues are bounded by `exec_queue_limit`. When a pool is saturated, new work gets
  HTTP 503 with `Retry-After` (or `unavailable` on the binary protocol) instead of
  growing memory without limit.
- Administrators re-route workloads with
  `exec_routes = log_query=inline,aggregate=blocking`. Routes and the queue limit
  change live; thread counts apply at the next start.
- `rstratix metrics exec` and `GET /api/v1/metrics/exec` report, per pool:
  - threads, queued, running, completed and rejected work;
  - average and maximum wait and run times;
  - for the sync pool, writes per `fdatasync` and the average sync time.

  Each workload also shows its count, rejections and current route.

A single bounded FIFO per pool is enough: these tasks take milliseconds, so queue
contention is negligible compared to the work. Work stealing and NUMA placement would
add complexity without a measurable benefit at this granularity. If a fine-grained
workload ever appears, that would change.

## 4. CRC32C: assembly versus compiler intrinsics

Every record is checksummed on write, recovery, reads that verify, and `rsxctl verify`.

- **Before:** a single chain of the SSE4.2 `crc32` instruction. Each step waits for the
  previous one (3-cycle latency), which caps it near 10 GB/s.
- **Now:** three independent chains over adjacent 8 KiB (or 256 B) blocks, recombined
  with precomputed GF(2) shift operators. It is implemented twice:
  - hand-written x86-64 assembly (`crc32c_x86_64.S`, 4× unrolled, CET-compatible);
  - C++ intrinsics.

| Size | software | 1 chain (old) | 3-way intrinsics | 3-way assembly |
|---|---|---|---|---|
| 64 B | 0.40 GB/s | 7.9 GB/s | 7.9 GB/s | 8.2 GB/s |
| 1 KiB | 0.44 GB/s | 9.5 GB/s | 16.8 GB/s | 17.2 GB/s |
| 64 KiB | 0.44 GB/s | 9.7 GB/s | 25.9 GB/s | 25.2 GB/s |
| 1 MiB | 0.44 GB/s | 9.5 GB/s | 27.2 GB/s | 27.9 GB/s |

(`rstratix-bench --only=crc`, best of 15 interleaved runs. Quieter runs reached
30–35 GB/s for both 3-way versions.)

**Decision:**

- The 3-way algorithm is about **3× faster** from 1 KiB upwards.
- Across seven runs, the assembly and the intrinsics stayed within ±3% of each other with
  no consistent winner. Both saturate the CPU's CRC unit.
- So the default (`auto`) is the **intrinsics**. The compiler can inline and schedule
  them, and they need no hand maintenance.
- The assembly stays in the tree, tested against the reference on every build, and
  selectable with `RSTRATIX_CRC32C=asm3`. It will become the default on any CPU where it
  measures faster.
- Inputs under 768 bytes use the single chain, so small messages don't regress.
- On ARM64 the software path is used; a native `crc32cx` kernel is planned but not built
  yet, because it can't be tested here.

## 5. Fortran compute engine

**What it is.** The `aggregate` pipeline processor computes windowed statistics over a
numeric JSON field: count, sum, mean, min, max, stddev, variance, p50/p90/p95/p99,
EWMA, trend slope and anomaly count. It works per subject, header or key group, over
count or time windows. Its kernels exist twice, behind one C ABI
(`include/rstratix/compute/kernels.h`):

- `src/compute/kernels_cpp.cpp`: C++.
- `src/compute/kernels.f90`: Fortran 2018, `ISO_C_BINDING`, `bind(C)` types, `pure` and
  `elemental` helpers, `do concurrent`, no saved state.

The interface is the same for both:

- The caller owns every buffer, and nothing is copied across the boundary.
- One call covers a whole window, never one message.
- Both engines use the same algorithms in the same summation order. Their results agree
  within 1e-12, and quantiles are bit-identical (tested).

**Measured** (`rstratix-bench --only=compute`, ns per element, best of 7):

| Kernel | n = 1 Ki: C++ | n = 1 Ki: Fortran | n = 1 Mi: C++ | n = 1 Mi: Fortran |
|---|---|---|---|---|
| summary (one-pass, compensated) | 1.09 | 1.13 | 1.05 | 1.03 |
| quantiles (selection) | 2.82 | 3.81 | 14.7 | 13.3 |
| EWMA | 1.74 | 1.67 | 1.87 | 1.84 |
| linear regression | 1.79 | 1.91 | 1.85 | 1.79 |
| z-score anomaly count | 0.25 | 0.28 | 0.27 | 0.32 |

| Path | Measured cost |
|---|---|
| a C ABI call (n = 1), C++ | 9 ns |
| a C ABI call (n = 1), Fortran | 10 ns |
| `aggregate` end to end, window 1000, C++ | 4.41 M msg/s |
| `aggregate` end to end, window 1000, Fortran | 4.44 M msg/s |

In the end-to-end path, the kernels cost about 4 ns per message. Parsing the JSON
message costs about 230 ns.

**Decision.**

- A kernel moves to Fortran only on a repeatable win of 10% or more. None did.
  - Summary, EWMA and regression tie.
  - C++ `std::nth_element` beats the Fortran selection at 1 Ki.
  - gfortran's `count()` reduction is about 12–40% slower.
- So `compute_engine = auto` uses **C++ for every kernel**. The selection is a fixed
  table in `src/compute/engine.cpp` with the measurements next to it, not a startup
  timing, so results are reproducible on every host.
- The Fortran engine stays built, tested and selectable with `compute_engine = fortran`.
  That covers hosts where it measures faster, and future heavy kernels where Fortran's
  array semantics or BLAS/LAPACK would matter. This one-pass, vector-sized work needs no
  BLAS.
- The numbers also show that running these kernels on a separate `compute` pool would
  cost more in the thread hop than the kernel takes, so the processor runs them in place.

**Build.**

- `-DRSTRATIX_FORTRAN=AUTO|ON|OFF`; AUTO uses Fortran when a compiler is found. Without
  one, everything builds and works with C++ only.
- The gfortran runtime is linked statically, so `ldd rstratixd` shows no libgfortran.
- Fortran is compiled with `-O3`, without `-ffast-math` (it would break NaN handling and
  the fixed summation order) and without `-march` (packages must stay portable).

## 6. Why there is no separate C module

C is the interoperability boundary: `kernels.h` is a plain C ABI with explicit
ownership (callers own every buffer, kernels never allocate or keep pointers, results
come back as status codes). It is the system interface, too: the runtime calls POSIX
(`pwrite`, `fdatasync`, `mmap`, `epoll` through Asio) directly from C++ with zero
overhead.

Writing those calls in separate `.c` files would add a translation unit and no speed.
The brief's rule applies: *do not use C simply because an operation involves I/O.* The
blocking behaviour that mattered was a scheduling problem (§1–2), not a language one.

## 7. Reproducing the numbers

```bash
rstratix-bench --only=durable --fsync=always --producers=16 --io-threads=2 --data-dir=/var/lib/bench
rstratix-bench --only=crc
rstratix-bench --only=compute
rstratix metrics exec           # live pool, group-commit, kernel-engine and CRC32C statistics

# engines are configuration, applied live:
rstratix config set compute_engine fortran     # auto | cpp | fortran
rstratix config set crc32c_impl asm3           # auto | sw | hw1 | hw3 | asm3
rstratix config set exec_routes log_query=inline
```

## 8. Crash testing

`rstratix-crashtest` ([tools/crashtest.cpp](../tools/crashtest.cpp)) starts `rstratixd`,
loads it, kills it with `SIGKILL` at a random moment between 0.2 and 1.5 s, restarts it on
the same data directory and checks what survived. It repeats this for each scenario:

| Scenario | Load | Pass condition |
|---|---|---|
| `stream` | 3 producers publishing to a stream | every acknowledged publish is present after restart, with a valid CRC; no duplicates |
| `queue` | 3 producers plus a worker that acknowledges and waits for confirmation | no acknowledged-as-published job is lost; no job whose ack was confirmed comes back |
| `diskfull` | publishing under a 4 MiB file-size limit (`RLIMIT_FSIZE`) | writes past the limit are refused, the broker stays up, and accepted data survives |

An ack that was sent but whose reply never arrived (the broker died in between) is
counted as unknown: that job may legitimately be either settled or still queued.

```bash
rstratix-crashtest --daemon build/rstratixd --data /var/tmp/rsx-crash --scenario all --iterations 20 --fsync interval
```

Results on 2026-12-02, 20 kills per scenario:

| `fsync` | Stream: acknowledged publishes, lost | Queue: lost / resurrected | Disk full |
|---|---|---|---|
| `interval` (50 ms) | 1,646,492, lost 0 | 0 / 0 | refused at the limit, broker up |
| `always` | 1,063,565, lost 0 | 0 / 0 | refused at the limit, broker up |

`SIGKILL` keeps the page cache, so these runs prove crash consistency of the process, not
survival of a power loss. [Power cuts](#power-cuts) covers that.

**Bug found and fixed.** The first run found acknowledged jobs coming back after a
restart:

1. Queue compaction moved the log's start offset only logically; whole segments are
   deleted later.
2. It then rewrote the ack journal without the removals below that start.
3. After a restart the start fell back to the first segment still on disk, and acked jobs
   in it returned.

The journal now records the compaction floor, and recovery restores it (regression test
`queue/acks below the compaction floor stay settled after restart`).

The same work made retry state durable: a queue's delivery count and next attempt time
are journaled on every requeue. A job that keeps failing across broker restarts is still
dead-lettered at `max_deliveries`.

### Power cuts

[bench/reliability/run_power_cut.sh](../bench/reliability/run_power_cut.sh) takes a device-mapper
snapshot of the disk while the server writes at full load, without flushing anything first. The
snapshot holds what a power cut at that moment would have left. A second server starts on it, and
`rstratix-powertest` ([tools/powertest.cpp](../tools/powertest.cpp)) compares it with what the
clients had been told.

Results on 2026-12-28 with the flush queue and writing ahead of [section 9](#flushes-that-share-the-threads),
messages of 200 and 5,000 bytes, small segments (4 and 16 MiB) so that many cuts hit a change of segment.
Of the cuts with `always`, 19 had only the stream under load (`SHARDS=0`), so that it was written ahead, and
10 a queue with 8 shards; of those with `interval`, 3 had 8 shards:

| `fsync` | Cuts | Confirmed messages (stream and queue) | Lost | Confirmed acks | Jobs back | Gaps, wrong order, doubles |
|---|---|---|---|---|---|---|
| `always` | 39 | 16.96M | **0** | 2.06M | **0** | 0 |
| `interval` (50 ms) | 13 | 19.07M | 0, see below | 5.21M | 0, see below | 0 |
| `never` (control) | 1 | 2.81M | 0 | 0.82M | **all 0.82M** | 0 |

- The control shows that the test sees damage when there is some.
- With `interval` a cut may lose the last moments. The test notes what was confirmed shortly
  before the snapshot, so it does not measure that window. It shows that nothing older is lost
  and that the log stays whole.
- In 7 of 47 cuts a segment written after one that was not complete yet had to be set aside (`.log.lost`).
- The cut is simulated on one kind of network volume (AWS gp3, ext4). A disk that reports a flush
  before it has done it is not covered.

## 9. Storage and processor features, measured

Since 0.17. Rule: a variant is added only where a benchmark gains at least 10 %.
Measured on 2026-12-24.

### Appends that must reach the disk

One writer appends and flushes; flushes per second (test program not in the repository):

| Method | 4 KiB, gp3 | 64 KiB, gp3 | 4 KiB, NVMe | 64 KiB, NVMe |
|---|---|---|---|---|
| file grows, `fdatasync` | 261 | 290 | 306 | 303 |
| space reserved with `fallocate` | 225 | 307 | 311 | 293 |
| **zeros written ahead** | **1,246** | **1,004** | **421** | **428** |
| zeros ahead and `O_DIRECT` | 1,278 | 1,046 | 441 | 435 |
| zeros ahead and `io_uring` (linked write and flush) | 896 | 419 | 436 | 417 |

gp3 is a network volume of an AWS virtual machine (ext4), NVMe the disk of a workstation (ext4).

- **Adopted: zeros written ahead in the Raft log.** A flush that makes a file longer also
  commits the file system's journal; one that overwrites written blocks does not. Segments
  already did this with `fsync=always`; the Raft log, for which every replicated write
  waits, did not. It now writes 64 KiB to 1 MiB ahead, and nothing for appends from 256 KiB,
  which gain nothing.
- **Limited: at most 16 MiB of zeros per second and node.** At full load with several leaders the
  zeros took disk bandwidth from the data; the limit gained about 20 % there and changed nothing
  at low load
  ([measured](benchmarks/multi-node-aws.md#write-throughput-with-several-leaders)).
- **Rejected: `O_DIRECT`** (3 to 5 % more) **and `io_uring`** (no gain, or slower). There is one
  append per flush, so there are no system calls to save.

Effect on a replicated queue, three nodes on one virtual machine with one gp3 volume, 200-byte jobs:

| | Before | After |
|---|---|---|
| One publisher, one job at a time: median | 2.66 ms | 0.96 ms |
| 16 publishers, one job at a time each | 1,650 jobs/s | 5,400 jobs/s |
| Batches of 1,000 | 96,000 jobs/s | 93,700 jobs/s (the zeros are written too) |

### Flushes that share the threads

Measured on 2026-12-28, one AWS machine, broker on 4 processors, one gp3 volume. "Before" is commit `2bf719d`.

**A mistake was found.** Each file was tied to one sync thread by its address in memory. Addresses are
multiples of 16, so with 2, 4 or 8 threads every file got the same thread, and files were flushed one after
the other. That is why several shards with `fsync=always` were slower than one. The line described in
[section 2](#2-group-commit-storagesynchpp) replaced it.

| `fsync=always`, messages per second | Before | After |
|---|---|---|
| jobs, 256 B, one shard | 430k | 496k–523k |
| jobs, 256 B, 8 shards | 168k | **795k–810k** |
| events, 4 KiB, without writing ahead | – | 65k–73k |
| events, 4 KiB, writing ahead | 70k | **78k–81k** |

- **Writing ahead is off for queues.** They flush a second file, the acknowledgements, so the disk is
  already busy. Tried there, it cost 4 KiB jobs a tenth of their speed.

**An older fault, found by the tests.** With tiered storage, a read could end with "cannot be read" when retention
deleted its segment between the choice of the segment and the opening of the file (about 1 of 130 runs of
`storage/tier: readers and writers…` under load). The read now goes on at the new start of the log; 480 runs passed.

### Zeros only while they pay

Zeros written ahead save a commit of the file system's journal per flush, but then every byte is written twice.
For 4 KiB events that was 1.8 bytes per payload byte, and the volume's 600 MB/s was the limit.
Measured with the zeros on and off (`fsync=always`, messages per second):

| | Bytes per flush, about | With zeros | Without | The rule |
|---|---|---|---|---|
| events, 256 B | 90 KB | **231k** | 106k | zeros |
| events, 1 KiB | 350 KB | **162k** | 98k | zeros |
| jobs, 1 KiB | 0.7–1.2 MB | **250k** | 169k | **248k–256k** |
| events, 4 KiB | 1.3 MB | 80k | **93k** | **91k** |
| jobs, 4 KiB | over 1.3 MB | 124k | **149k** | **151k–168k** |

- A limit on the flush size does not work: 1 KiB jobs and 4 KiB events are close in size and need
  opposite answers. What counts is whether the disk is full, and that depends on the disk.
- So each file measures (`ZerosRule` in `storage/sync.hpp`). With flushes from 512 KiB it writes 48 MiB each way,
  keeps the way that took less flush time per byte, and tries the other again after 4 GiB. Smaller flushes
  always get zeros.
- What a confirmation means does not change. A log without zeros is what `fsync_write_ahead_bytes=0` always wrote.

### Large messages are written once

A replicated message used to reach each node's disk twice: in the Raft log before it was decided, and in the
queue's or partition's segment after that. The disk was the limit for messages of 1 KiB and more.
Since 0.19 (`replication_write_once`, on by default):

1. When a node writes a Raft entry, payloads from 1 KiB go straight into the active segment, as one *block*.
   The Raft log holds the rest of the entry and where the block is, with its CRC-32C.
2. Both files are flushed before the node confirms the entry, as before. What a confirmation means does not change.
3. When the entry is decided, the segment gets the messages without these payloads: each record says how far
   back its payload is and has the payload's CRC. Readers skip blocks and never see an undecided message.

- **Two flushes instead of one** take longer than writing a little twice. So a file gets a block only when one write
  of the Raft log has at least 128 KiB for it. With 32 KiB, a single message of 64 KiB took 7 ms instead of 2.4 ms.
- **The Raft log needs the file for longer** than retention, compaction or tiering may keep it. Before one of them
  removes such a segment, the node links it into `held/`, and deletes the link once a snapshot covers the entry.
- **An entry whose block is not complete** after a power failure ends the Raft log there, like a torn record.
- **Unused space:** entries that a new leader replaces leave their block in the segment until retention removes it.

Measured with `rstratix-repltest --scenario throughput`: three nodes on one AWS machine with 4 processors and one gp3
volume, which was also compiling. Every pair of runs was made one after the other; range of two or three runs each:

| Messages, senders × batch | Queue, off | Queue, on | Stream, off | Stream, on | Bytes on disk per byte, off / on |
|---|---|---|---|---|---|
| 1 KiB, 8 × 64 | 16.3k–16.6k/s | **27.0k–29.4k/s** | 15.5k–16.0k/s | **25.7k–29.5k/s** | 4.4–4.8 / 2.4–3.1 |
| 4 KiB, 8 × 64 | 5.3k–5.7k/s | **10.9k–12.3k/s** | 6.0k/s | **11.3k–11.9k/s** | 2.1–2.2 / 1.1–1.2 |
| 4 KiB, 64 × 1 | 3.0k–3.3k/s | 2.5k–3.5k/s | 3.3k/s | 3.3k–3.6k/s | 4.9–5.5 / 2.0–2.7 |
| 64 KiB, 8 × 8 | 305–317/s | **609–625/s** | 139–346/s | **612–635/s** | 2.0–2.2 / 1.0 |

Three nodes on one volume need three times the bandwidth, so these numbers compare the two ways; they are not
what a cluster on separate machines reaches. Messages below 1 KiB are written as before.

### Network threads that rest

Threads that share one event loop wake each other for almost every message: strace counted about 16
wake-ups per message at 20,000 messages/s with four threads. The node now parks threads that the load does not need
(`common/io_governor.hpp`) and brings all back within two ticks of 10 ms when the others are busy, or when
a posted task did not run in time. `io_threads_min` sets how many always stay awake (default 1, 0 = park none).

A connection that sends small requests also waits without a system call (`net/read_wait.hpp`): the kernel
says with each read whether more is there (`TCP_INQ`), so asking again is not needed.

| Processor time per message, 256 B at 20,000/s | Before | After | Median delay |
|---|---|---|---|
| events | 37 µs | **15 µs** | 0.06 ms, as before |
| jobs | 49 µs | **24 µs** | 0.05–0.06 ms, as before |

- At full speed events are as fast as before, for about 15 % less processor time. **Jobs at full speed are 2 to 3 %
  slower** (1.65M/s against 1.70M/s). Parking is not the cause: it is the same with `io_threads_min=0`.
- Large reads keep the ordinary wait. Tried: treating a short read as the end of the data for bulk
  streams too. Jobs became 9 % slower, so it was removed.

### Compute kernels with AVX2 and AVX-512

The same C++ kernels, compiled for each instruction set, results identical bit for bit
(AVX2). Time per call at 1,000 samples, AMD Zen 4:

| Kernel | baseline | AVX2 | AVX-512 |
|---|---|---|---|
| summary | 1,408 ns | 1,409 ns | 1,326 ns |
| linreg | 2,498 ns | 2,512 ns | 2,169 ns |
| zscore | 100 ns | 102 ns | 103 ns |
| ewma | 1,589 ns | 1,588 ns | 1,591 ns |
| quantiles | 2,888 ns | 2,795 ns | 2,980 ns |

**Rejected.** Only `linreg` gains 13 % with AVX-512. A kernel takes about 5 ns of the 250 ns that a
message costs in the `aggregate` processor, so nobody would notice.

### Memory of the nearest processor (NUMA)

**Not done:** no machine with more than one NUMA node was available, and nothing is added
without a measurement. `cpu_affinity` pins the I/O and cache threads.

## 10. Encryption at rest

Since 0.19, off by default (`encryption_key_file`, [OPERATIONS.md](OPERATIONS.md#encryption-at-rest)). The code is
in `storage/coded_file.hpp` (format), `storage/keyring.hpp` (keys) and `storage/survey.hpp` (which keys a directory needs).

### What it has to withstand

Somebody gets the files: a stolen or returned disk, a copy of a volume, a backup, a bucket. They must not learn a
payload, a key or a header of a message, and what they change must be noticed. It does not protect against
somebody who can read the memory of the running node or its key file.

### Positions stay what they were

Every position in RStratix (index files, the Raft log's references to payloads, `held/`, the distance from a record to
its payload) counts bytes of a segment. An encrypted file is an envelope around these bytes, and all positions
keep counting the bytes inside. So a file can be written again, with another key or none, and nothing that points into it changes.

```text
header   128 bytes: magic, cipher, file id (16 random bytes), id of the master key, the file key wrapped by it, CRC-32C
frame    [u32 kind and stored length][u32 length][u64 counter] ciphertext [16 bytes tag]    at most 64 KiB of contents
epoch    a frame whose contents are 32 random bytes, and the position where the contents go on
```

A write becomes one frame, or several when it is larger than 64 KiB. Reading one message decrypts the frames that it is in.
The magic can begin neither a segment nor a Raft log without encryption, so both kinds are told apart by their first bytes.

### Keys and nonces

- **Master key:** 32 bytes from the operator's file. It encrypts no data. Its name in file headers is the first 8 bytes of
  HMAC-SHA-256 over a fixed text, so a wrong key is recognised before anything is decrypted.
- **File key:** 32 random bytes for every file, encrypted (AES-256-GCM) with a key that HKDF-SHA-256 derives from the master
  key and the file's id. The rest of the header is authenticated with it.
- **Epoch key:** derived by HKDF-SHA-256 from the file key and the 32 random bytes of the epoch. It encrypts the frames.
- **Nonce:** the frame's counter, which starts at 1 in every epoch and only rises.

AES-GCM fails badly when one key meets the same nonce with different contents. A position in the file is
therefore no nonce, and neither is a counter that is continued from what the file holds: after a crash, the end of the file may be
gone although it was on the disk, and an observer may have it. The rule instead: **every process that opens a file to append begins an epoch, with a
new random key.** This covers all of these cases:

| Case | Why no key meets a nonce twice |
|---|---|
| A crash cuts off the end, the same positions are written again | the new process writes with a new epoch key |
| An append fails half-way | counters that were used are not used again; if it was the first frame of an epoch, a new epoch begins |
| The end is cut off on purpose (a new leader replaces Raft entries) | a new epoch begins |
| A disk snapshot is restored, or a copy or hard link of a file goes on in two places | each process begins its own epoch |
| Compaction, rewriting, a new key, a restored backup | a new file has a new file key |
| Two files have the same contents | their keys are different |

A random epoch key of 256 bits does not repeat. A counter of 64 bits does not run out, and one epoch
key encrypts at most one file of `segment_bytes`, or one Raft log between two snapshots.

**One case remains:** a snapshot of a virtual machine **with its memory**, resumed twice. Both copies then go on with the same
epoch key and counter. Do not resume such a snapshot twice; restart the node in the copy.

### What is noticed

The additional data of a frame are its head and its position in the contents. A changed byte, a frame at another place, a missing, repeated or
foreign frame, and a header of another file all make a read fail, as a wrong CRC does without encryption. The tests change every byte of a file.

**Not noticed**, because nothing outside the file says what it should be: a whole file replaced by an older copy of itself, a file
removed, and a file cut off exactly at the end of a frame. The last one looks like a crash.

### A missing key is not damage

Recovery cuts off what it cannot read after a crash. With the wrong key it could read nothing. So:

1. At the start, before anything is written, the node looks at the header of every file and compares the names of the keys. If one is missing, it refuses to
   start, names the key and changes nothing.
2. `storage::KeyMissing` and `storage::Damaged` are different errors. A file whose key is missing is never cut.
3. A damaged header makes the whole file unreadable, as its key is there. The file is refused and left as it is; the other replicas have the data.
4. `data_dir/FORMAT` becomes 4 before the first encrypted file is written, so versions before 0.19 refuse the directory instead of cutting its files.

### What is encrypted and what is not

| Encrypted | Not encrypted |
|---|---|
| segments of streams and durable queues, with payloads written once and `held/` | names, settings, exchanges and bindings, group offsets, users' password verifiers, token hashes (`meta/`) |
| Raft logs and snapshots of all groups, the metadata group included | `state` of a stream: names and sequence numbers of idempotent producers |
| the transaction log (`meta/txn.wal`) | acknowledgements of a queue (`acks.wal`, numbers) and index files (offsets, times, positions) |
| the snapshot of the cache (`cache/snapshot.rsc`) | |
| segments on a second volume or in an object store | schemas, `tiered.json`, server logs |
| all of these in a backup | sizes and times of files, and the length of every write |

Subjects, keys and headers of messages are part of the segments, so they are encrypted. If a name must be secret, do not put it into the name of a stream, a queue or a group.

## 11. Compression of closed segments

Since 0.19, off by default (`storage_compression`, or `compression` of a stream, [OPERATIONS.md](OPERATIONS.md#compression)).
A compressed segment has the format of [chapter 10](#positions-stay-what-they-were): a header, and frames of up to 64 KiB of contents. The
frame says which codec it uses. Positions count the contents, so indexes, the Raft log's references and `held/` stay right.

- **Codec:** the LZ4 block format, with an encoder of our own (`common/lz4.hpp`): hash chains of 24 steps and one step of looking ahead. The
  decoder checks every length before it reads or writes. Both were compared with the reference library: each reads what the other writes.
- **Checksums:** every frame has a CRC-32C of what is stored, or the tag of AES-GCM. It is checked before anything is unpacked.
  Each message still has its own CRC.
- **Blocks of 64 KiB** do not depend on each other. The index file says where they are, so reading one message costs one block, or two when it lies across a border.
- **A block that does not shrink** by a sixteenth is stored as it is. Eight blocks of a segment are tried first; if they do not
  shrink by a tenth, the segment is left alone.
- **Crash safety:** the new file is forced to disk, read back and compared by checksum. The old index file is removed, then a rename puts the new file
  in place. Whenever the process ends, there is one complete segment under its name; a copy that was not finished is deleted at the next start.
- **A backup, a reader or `held/`** that has the old file open or linked keeps it.
- **Not compressed:** the active segment, queues, Raft logs, and traffic between nodes.
- **Turns:** each stream and queue gives one segment per partition and turn. One that is written to all the time does not keep the others waiting.

Measured on 2026-12-30 with 5 million JSON events of 393 bytes on average (order events with ids, times and prices that differ), on three
machines with 2 processors and an SSD volume each. Median of 9 runs each, taken in turns:

| | off | `lz4` | |
|---|---|---|---|
| space on disk, once the closed segments are done | 2,010 MB | 704 MB | 35 % |
| publishing at full speed, compression at work | 895k/s | 850k/s | −5 % |
| reading everything at full speed meanwhile | 2.00M/s | 1.90M/s | −5 % |
| processor time of the node for all of it | 4.7 s | 17 s | about 6 s per GB of events |

With `segment_bytes` of 64 MiB; at the default limit of 50 MB/s the work took 42 s. Data of another kind shrinks more or less than this.
Repeat it: `rstratix-bench --only=stream --json --compression=lz4`.
