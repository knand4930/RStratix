#!/usr/bin/env bash
# RStratix cache soak: one rstratixd under a memory limit, with several clients running
# together for a long time, sampling the process's memory and the cache's own counters.
# Shows whether resident memory stays flat while keys are evicted and rewritten.
#
#   bench/cache/soak.sh <out.csv> [rstratixd]          default: build-pkg/rstratixd
#
# Clients (rstratix-cachebench, each with its own key prefix), all at once:
#   64-byte strings over 4M keys, SET:GET 1:1          (4 threads x 25 connections)
#   700-byte strings over 1M keys, SET:GET 1:1         (2 threads x 25 connections)
#   hashes: HSET / HGET over 1,000 keys of up to 1,000 fields  (2 threads x 25 connections)
# Environment: MINUTES (60)  MAX_MIB (256)  POLICY (allkeys-lru)  EVERY (30 s)
#   SERVER_CPUS (0-7)  CLIENT_CPUS (8-15)  PORT (17831)  WORK (/var/tmp/rsx-cachesoak)
# CSV columns: seconds, rss_kib, cache_bytes, keys, evicted, commands, oom_rejections
set -euo pipefail

OUT=${1:?usage: soak.sh <out.csv> [rstratixd]}
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
RSX=${2:-$ROOT/build-pkg/rstratixd}
CB=${CB:-$ROOT/build-pkg/rstratix-cachebench}
MINUTES=${MINUTES:-60}
MAX_MIB=${MAX_MIB:-256}
POLICY=${POLICY:-allkeys-lru}
EVERY=${EVERY:-30}
SERVER_CPUS=${SERVER_CPUS:-0-7}
CLIENT_CPUS=${CLIENT_CPUS:-8-15}
PORT=${PORT:-17831}
W=${WORK:-/var/tmp/rsx-cachesoak}
SECS=$((MINUTES * 60))

rm -rf "$W/data" && mkdir -p "$W/data"
taskset -c "$SERVER_CPUS" "$RSX" --profile=standard --auth_required=false --data_dir="$W/data" --log_dir="$W/data" \
  --tcp_port=$PORT --http_port=$((PORT + 1)) --log_stderr=false \
  --cache_max_memory=$((MAX_MIB * 1048576)) --cache_eviction_policy="$POLICY" >"$W/server.log" 2>&1 &
PID=$!
CLIENTS=()
cleanup() {
  for c in "${CLIENTS[@]}"; do kill "$c" 2>/dev/null || true; done
  kill "$PID" 2>/dev/null || true
}
trap cleanup EXIT
for _ in $(seq 200); do (exec 3<>"/dev/tcp/127.0.0.1/$((PORT + 1))") 2>/dev/null && break; sleep 0.05; done

client() {  # client <name> <cachebench args...>
  local name=$1
  shift
  taskset -c "$CLIENT_CPUS" "$CB" --port $PORT --seconds "$SECS" "$@" >"$W/$name.out" 2>&1 &
  CLIENTS+=($!)
}
client small --threads 4 --conns 25 --ratio 1:1 --value 64 --keys 4000000 --prefix s:
client large --threads 2 --conns 25 --ratio 1:1 --value 700 --keys 1000000 --prefix b:
client hash --threads 2 --conns 25 --workload hash --value 64 --keys 1000 --prefix h:

echo "seconds,rss_kib,cache_bytes,keys,evicted,commands,oom_rejections" >"$OUT"
start=$(date +%s)
while kill -0 "${CLIENTS[0]}" 2>/dev/null; do
  m=$(curl -s "http://127.0.0.1:$((PORT + 1))/metrics" || true)
  get() { awk -v k="$1" '$1 == k { printf "%d", $2 }' <<<"$m"; }
  rss=$(awk '/^VmRSS/ { print $2 }' "/proc/$PID/status")
  echo "$(($(date +%s) - start)),$rss,$(get rstratix_cache_memory_bytes),$(get rstratix_cache_keys),$(get rstratix_cache_evicted_total),$(get rstratix_cache_commands_total),$(get rstratix_cache_oom_rejections_total)" >>"$OUT"
  sleep "$EVERY"
done
wait "${CLIENTS[@]}" 2>/dev/null || true
grep -h '^RESULT' "$W"/{small,large,hash}.out | sed 's/^RESULT /# /' >>"$OUT"
echo "# peak RSS: $(awk '/^VmHWM/ { print $2, $3 }' "/proc/$PID/status")" | tee -a "$OUT"
