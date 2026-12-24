# CPU and memory scaling benchmark

Audience: engineers comparing RStratix with other brokers on throughput and resource use.

This page covers the method, how to reproduce it, and its limits. Generated results go
in `docs/benchmarks/scaling/`:

- `REPORT.md`: reports A–G;
- `results.csv`: every run;
- `summary.json`: medians and ranges;
- `charts/*.svg`.

**Latency is not reported here.** The raw JSON lines keep the client's latency
percentiles for diagnosis only.

> **Version.** The generated results in `scaling/` were measured with RStratix **0.6.0**
> and have not been regenerated since. Release-to-release changes are in
> [improvements.md](improvements.md). Which numbers they move is in
> [comparison.md](comparison.md#which-rstratix-version-each-page-measured). The method and
> scripts on this page are current: rerunning them with a 0.14.0 `rstratixd` regenerates the
> reports.

## What is measured

| Axis | Levels |
|---|---|
| CPU | 1–9 logical CPUs (broker pinned with `taskset` to CPUs `0..N-1`, the performance-core hardware threads) |
| RAM | 1, 2, 4, 6, 8, 10, 12 GB (cgroup v2 `MemoryMax`, swap disabled for the broker with `MemorySwapMax=0`) |
| Combined | a CPU × RAM grid (heatmaps in report C) |
| Payload | 64 B to 1 MB; runs above 4 KB send fewer messages (bytes per run stay bounded, minimum 2,000 messages) |
| Workloads | events: 1 producer → 2 subscribers (each message delivered twice); jobs: 1 producer → competing consumers, each job processed once. `P` and `C` set the producer and consumer counts |

Each sample records:

- **Throughput:** messages per second, end to end.
- **Broker CPU:** cgroup `cpu.stat` CPU time, converted to cores consumed and to CPU
  seconds per million messages.
- **Memory:** cgroup peak memory, peak anonymous memory (heap) and peak page cache, plus
  OOM kills from `memory.events`.
- **Disk:** bytes read and written by the broker processes (`/proc/<pid>/io`) and device
  I/O operations (`/sys/block/<dev>/stat`).
- **Network:** loopback bytes.
- **Correctness:** lost and duplicated messages. Every payload carries a unique id, and
  the client counts copies per id.
- **Status:** `ok`, `failed`, `incomplete` or `unsupported`, with the reason.

## Fairness rules

- **Equal durability profile, "fsync ≤ 50 ms":**
  - RStratix: fsync every 50 ms (its default);
  - Kafka: `log.flush.interval.ms=50`. In the runs of December 2 and 3 this had no effect, because
    `log.flush.scheduler.interval.ms` was missing: Kafka did not flush
    ([details](comparison.md#two-corrections)). The script now sets both;
  - NATS JetStream: `sync_interval: 50ms`;
  - Redpanda: runs its default, fsync on every write. That is stricter, and the
    reports note it.
  - Core NATS keeps nothing on disk. Its rows are a reference for a non-durable broker,
    not a like-for-like comparison.
- **Settings and versions:** every non-default setting is written to the run's
  `broker_config`, and the broker versions are in `meta`.
  - No unsafe settings are used, such as `--unsafe-bypass-fsync` or disabling
    replication acknowledgements.
  - Kafka gets a heap of min(1 GB, half the RAM limit) and `-XX:ActiveProcessorCount=N`.
  - Redpanda gets `--smp N --memory 80%`.
  - NATS gets `GOMEMLIMIT` at 85 % of the limit.
- **Repetitions:** three runs per configuration. Reports show the median with the
  min–max range. Each broker configuration starts fresh and gets an unrecorded warm-up.
- **Unsupported workloads** are recorded as `unsupported` (for example, core NATS has
  no persistent job queue). Nothing is estimated or extrapolated: a configuration that
  was not run shows "not run".
- **No overall winner.** Leaders are named per category, at one reference
  configuration.

## Reproduce

```bash
cmake --build build-pkg --target rstratixd rstratix-benchreport
cmake --build build-compare --target brokerbench    # see bench/compare/README

# CPU scaling at 8 GB
bench/matrix/run_matrix.sh results/cpu.jsonl CPUS="1 2 3 4 5 6 7 8 9" RAMS="8" RUNS=3 N=300000
# RAM scaling at 4 CPU
bench/matrix/run_matrix.sh results/ram.jsonl CPUS="4" RAMS="1 2 4 6 8 10 12" RUNS=3 N=300000
# combined grid
bench/matrix/run_matrix.sh results/grid.jsonl CPUS="1 2 4 8" RAMS="1 4 12" RUNS=3 N=300000
# payload sizes
bench/matrix/run_matrix.sh results/size.jsonl CPUS="4" RAMS="4" SIZES="64 256 1024 4096 65536 262144 1048576" RUNS=3

build-pkg/rstratix-benchreport docs/benchmarks/scaling results/*.jsonl --ref-cpus 4 --ref-ram 4
```

The runner needs:

- a cgroup v2 systemd user session (`systemd-run --user --scope`);
- the broker binaries from `bench/compare/README`.

Other settings are environment variables: `BROKERS`, `WORKLOADS`, `P`, `C`,
`CLIENT_CPUS`, `RSX_SHARDS` and `DATA`.

## Limits of this setup

- **One host.** Brokers and clients share one machine (i7-12700F, 30 GB, NVMe ext4).
  The network is loopback, so network-bound behaviour is not measured. Clients run on
  CPUs 10–17, outside the broker's set. The broker's set includes hyper-threads whose
  sibling cores the client also uses, so the clients still compete with the broker for
  shared caches and memory bandwidth.
- **CPU pinning uses `taskset`, not a cgroup cpuset.** The user session does not
  delegate the cpuset controller. Pinning still bounds where threads run, and CPU time
  is still measured from the cgroup.
- **The host is not idle.** A desktop session, an editor and a separate long-running
  soak test (pinned to CPUs 18–19) were active, and the CPU governor is `powersave`.
  The min–max ranges show how much results varied between runs.
- **RAM levels of 16 and 20 GB were not run.** The host has about 14 GB available, so
  those limits would not actually constrain anything.
- **RabbitMQ and Pulsar were not run.** They are not installed on this host. Their
  reports show "not run". Adding them needs a broker entry in `run_matrix.sh` and a
  client in `brokerbench`.
- **Short runs carry setup costs.** CPU seconds per million include connection setup
  and consumer-group joins, so short runs at small N overstate per-message cost. This
  matters most for Kafka, whose group join takes several seconds.
- **Some results come from other tools.** Crash, replica failure, failover, long
  backlog and soak results are RStratix-only, from `rstratix-crashtest`,
  `rstratix-repltest` and `rstratix-scaletest` (see [replication.md](replication.md)
  and [scale.md](scale.md)). Equivalent tests have not been run for the other brokers.
