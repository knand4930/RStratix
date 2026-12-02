#!/usr/bin/env bash
# Reliability and scalability campaign against the release build (real processes, no mocks).
#
#   bench/reliability/run_reliability.sh <out-dir> [test ...]
#
# Every test runs REPEATS times (default 3; the long ones once). Raw output of each run is
# kept in <out-dir>/<test>-<run>.log; the tool's RESULT line is appended to
# <out-dir>/results.jsonl as {"test", "run", "command", "rc", "result"}.
# Tests (default: all, in this order):
#   backlog-1m backlog-10m backlog-100m      scaletest depth (lazy queue, restart, drain)
#   conn-1k conn-10k conn-100k               tools/scale-test.sh (idle + active probe)
#   concurrency                              scaletest: 1,000 producers + 1,000 consumers
#   queues-1k queues-10k                     loadtest queues
#   mixed churn worker-crash                 loadtest workloads
#   disk-full io-faults cold                 loadtest storage scenarios
#   crash                                    crashtest: 20 SIGKILLs per scenario, disk-full guard
#   failover resync-wipe                     repltest (3 nodes)
#   partition-3 partition-5 ackkill-3 ackkill-5   chaostest
# CPUs: everything runs on CPUS (default 0-15); the soaks keep 16-19.
set -u
OUT=${1:?usage: run_reliability.sh <out-dir> [test ...]}
shift
TESTS=${*:-"backlog-1m backlog-10m backlog-100m conn-1k conn-10k conn-100k concurrency queues-1k queues-10k mixed churn worker-crash disk-full io-faults cold crash failover resync-wipe partition-3 partition-5 ackkill-3 ackkill-5"}
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
B=${BUILD:-$ROOT/build-pkg}
CPUS=${CPUS:-0-15}
REPEATS=${REPEATS:-3}
WORK=${WORK:-/var/tmp/rsx-rel-work}
mkdir -p "$OUT" "$WORK"
OUT=$(cd "$OUT" && pwd)
D="$B/rstratixd"
cd "$WORK" || exit 1  # tools that default to a data dir in the current directory write here

run() {  # run <test> <times> <command...>
  local t=$1 n=$2
  shift 2
  for r in $(seq 1 "$n"); do
    local log="$OUT/$t-$r.log"
    echo "== $t run $r $(date +%T)"
    rm -rf "$WORK/$t"
    taskset -c "$CPUS" "$@" > "$log" 2>&1
    local rc=$?
    local res
    res=$(grep -m1 '^RESULT ' "$log" | cut -c8-)
    # tools/scale-test.sh appends its JSON line to $SCALE_DIR/results.jsonl instead
    [ -z "$res" ] && [ -s "$WORK/$t/results.jsonl" ] && res=$(tail -1 "$WORK/$t/results.jsonl")
    [ -z "$res" ] && res='null'
    printf '{"test":"%s","run":%s,"rc":%s,"command":"%s","result":%s}\n' "$t" "$r" "$rc" "$(echo "$*" | sed 's/"/\\"/g')" "$res" >> "$OUT/results.jsonl"
    echo "   rc=$rc $(echo "$res" | cut -c1-200)"
  done
}

for t in $TESTS; do
  case $t in
    backlog-1m)   run $t "$REPEATS" "$B/rstratix-scaletest" --daemon "$D" --scenario depth --messages 1000000 --lazy 1 --data "$WORK/$t" --port 18520 ;;
    backlog-10m)  run $t "$REPEATS" "$B/rstratix-scaletest" --daemon "$D" --scenario depth --messages 10000000 --lazy 1 --data "$WORK/$t" --port 18520 ;;
    backlog-100m) run $t 1 "$B/rstratix-scaletest" --daemon "$D" --scenario depth --messages 100000000 --lazy 1 --data "$WORK/$t" --port 18520 ;;
    conn-1k|conn-10k|conn-100k)
      n=${t#conn-}; n=${n/k/000}
      run $t 1 env SCALE_DIR="$WORK/$t" BUILD_DIR="$B" BASE_PORT=21420 "$ROOT/tools/scale-test.sh" "$n" ;;
    concurrency)  run $t "$REPEATS" "$B/rstratix-scaletest" --daemon "$D" --scenario concurrency --producers 1000 --consumers 1000 --per-producer 100 --data "$WORK/$t" --port 18520 ;;
    queues-1k)    run $t "$REPEATS" "$B/rstratix-loadtest" --daemon "$D" --scenario queues --queues 1000 --messages 100 --data "$WORK/$t/data" --port 18720 ;;
    queues-10k)   run $t 1 "$B/rstratix-loadtest" --daemon "$D" --scenario queues --queues 10000 --messages 10 --data "$WORK/$t/data" --port 18720 ;;
    mixed)        run $t "$REPEATS" "$B/rstratix-loadtest" --daemon "$D" --scenario mixed --messages 200000 --data "$WORK/$t/data" --port 18720 ;;
    churn)        run $t "$REPEATS" "$B/rstratix-loadtest" --daemon "$D" --scenario churn --seconds 60 --clients 50 --data "$WORK/$t/data" --port 18720 ;;
    worker-crash) run $t "$REPEATS" "$B/rstratix-loadtest" --daemon "$D" --scenario worker-crash --messages 200000 --workers 8 --data "$WORK/$t/data" --port 18720 ;;
    disk-full)    run $t "$REPEATS" "$B/rstratix-loadtest" --daemon "$D" --scenario disk-full --mib 256 --data "$WORK/$t/data" --port 18720 ;;
    io-faults)    run $t "$REPEATS" "$B/rstratix-loadtest" --daemon "$D" --scenario io-faults --faultlib "$B/librstratix_faultfs.so" --data "$WORK/$t/data" --port 18720 ;;
    cold)         run $t 1 "$B/rstratix-loadtest" --daemon "$D" --scenario cold --messages 5000000 --memory-mib 256 --data "$WORK/$t/data" --port 18720 ;;
    crash)        run $t 1 "$B/rstratix-crashtest" --daemon "$D" --scenario all --iterations 20 --port 18620 ;;
    failover)     run $t "$REPEATS" "$B/rstratix-repltest" --daemon "$D" --data "$WORK/$t" --port 18820 --seconds 20 ;;
    resync-wipe)  run $t 1 "$B/rstratix-repltest" --daemon "$D" --data "$WORK/$t" --port 18820 --scenario resync --backlog 10000000 --wipe 1 ;;
    partition-3)  run $t "$REPEATS" "$B/rstratix-chaostest" --daemon "$D" --nodes 3 --scenario partition --data "$WORK/$t" --port 19700 ;;
    partition-5)  run $t "$REPEATS" "$B/rstratix-chaostest" --daemon "$D" --nodes 5 --scenario partition --data "$WORK/$t" --port 19700 ;;
    ackkill-3)    run $t "$REPEATS" "$B/rstratix-chaostest" --daemon "$D" --nodes 3 --scenario ack-kill --backlog 200000 --data "$WORK/$t" --port 19700 ;;
    ackkill-5)    run $t "$REPEATS" "$B/rstratix-chaostest" --daemon "$D" --nodes 5 --scenario ack-kill --backlog 200000 --data "$WORK/$t" --port 19700 ;;
    *) echo "unknown test $t" ;;
  esac
done
echo "##### done $(date '+%F %T')"
