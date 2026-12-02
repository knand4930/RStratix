#!/usr/bin/env bash
# Full scaling and comparison plan, one configuration at a time (phases run in order).
#
#   bench/matrix/run_all.sh <results-dir> [phase ...]
#
# Phases (default: all, in this order):
#   cpu       CPU scaling 1-9 cores at 8 GB, every broker, events + jobs
#   cpu-p4    events with 4 producers / 4 subscribers, 1-9 cores at 8 GB (multi-producer load)
#   repeat    repeats of RStratix 5-7 cores (run-to-run spread above 30 % in the first pass)
#   ram       RAM scaling 1-20 GB at 4 cores, every broker, events + jobs
#   grid      combined subset: 1, 2 and 8 cores x 1 and 2 GB
#   size      payload sizes 64 B - 1 MB at 4 cores / 8 GB
#   variants  1 producer -> 1 worker (jobs) and 1 producer -> 8 subscribers (fanout) at 4 cores / 8 GB
# Then: rstratix-benchreport <results-dir>/report <results-dir>/*.jsonl --ref-cpus 4 --ref-ram 8
set -u
RES=${1:?usage: run_all.sh <results-dir> [phase ...]}
shift
PHASES=${*:-"cpu cpu-p4 repeat ram grid size variants"}
HERE=$(cd "$(dirname "$0")" && pwd)
M=$HERE/run_matrix.sh
ALL="rstratix rstratix-sync kafka redpanda nats-js nats-core rabbitmq pulsar"
mkdir -p "$RES"
for ph in $PHASES; do
  echo "##### phase $ph $(date '+%F %T')"
  case $ph in
    cpu)      "$M" "$RES/cpu.jsonl" BROKERS="$ALL" CPUS="1 2 3 4 5 6 7 8 9" RAMS=8 RUNS=3 N=300000 ;;
    cpu-p4)   "$M" "$RES/cpu-p4c4.jsonl" BROKERS="$ALL" CPUS="1 2 3 4 5 6 7 8 9" RAMS=8 WORKLOADS=events P=4 C=4 RUNS=3 N=300000 ;;
    repeat)   "$M" "$RES/cpu-repeat.jsonl" BROKERS="rstratix" CPUS="5 6 7" RAMS=8 RUNS=3 N=300000 ;;
    ram)      "$M" "$RES/ram.jsonl" BROKERS="$ALL" CPUS=4 RAMS="1 2 4 6 8 10 12 16 20" RUNS=3 N=300000 ;;
    grid)     "$M" "$RES/grid.jsonl" BROKERS="$ALL" CPUS="1 2 8" RAMS="1 2" RUNS=3 N=300000 ;;
    size)     "$M" "$RES/size.jsonl" BROKERS="$ALL" CPUS=4 RAMS=8 SIZES="64 1024 4096 65536 262144 1048576" RUNS=3 N=300000 ;;
    variants) "$M" "$RES/var-jobs-p1c1.jsonl" BROKERS="$ALL" CPUS=4 RAMS=8 WORKLOADS=jobs P=1 C=1 RUNS=3 N=300000
              "$M" "$RES/var-events-p1c8.jsonl" BROKERS="$ALL" CPUS=4 RAMS=8 WORKLOADS=events P=1 C=8 RUNS=3 N=300000 ;;
    *) echo "unknown phase $ph" ;;
  esac
done
echo "##### done $(date '+%F %T')"
