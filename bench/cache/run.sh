#!/usr/bin/env bash
# RStratix cache benchmark: one or more rstratixd builds (for example the last release and
# the current tree) under the same scenarios, with rstratix-cachebench.
#
#   bench/cache/run.sh <out.jsonl> [label=/path/to/rstratixd[@args] ...]   default: new=build-pkg/rstratixd
#
# @args are options for that server, comma separated: single=build/rstratixd@--cache_threading=single
# A redis-server or valkey-server binary can be compared too (persistence off):
#   redis8=/usr/bin/redis-server@--io-threads,8
#
# Every scenario starts a fresh node on SERVER_CPUS (standard profile); the load generator
# runs on CLIENT_CPUS. Builds alternate within each scenario. Environment:
#   SERVER_CPUS (0-7)  CLIENT_CPUS (8-15)  THREADS (8)  DURATION (5)  RUNS (1)  RSX_ARGS
#   CB_ARGS (options for rstratix-cachebench, for example --rate 50000)
#   SCENARIOS: lines of
#     <conns per thread> <pipeline> <SET:GET> <value bytes> <hot %> [workload] [keys] [max MiB] [policy] [auth]
#   workload: kv (default) or a data-type workload of rstratix-cachebench (list, set, hash, zset,
#   lrange, ...); keys default 1000000; max MiB 0 = no cache memory limit; policy default
#   allkeys-lru; auth 1 = authentication on, clients use a cache_client token.
set -u
OUT=${1:?usage: run.sh <out.jsonl> [label=rstratixd ...]}
shift
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
BUILDS=${*:-"new=$ROOT/build-pkg/rstratixd"}
CB=${CB:-$ROOT/build-pkg/rstratix-cachebench}
SERVER_CPUS=${SERVER_CPUS:-0-7}
CLIENT_CPUS=${CLIENT_CPUS:-8-15}
THREADS=${THREADS:-8}
DURATION=${DURATION:-5}
RUNS=${RUNS:-1}
PORT=${PORT:-17811}
W=${WORK:-/var/tmp/rsx-cachebench}
NCPU=$(taskset -c "$SERVER_CPUS" nproc)
SCENARIOS=${SCENARIOS:-"8 1 1:10 64 0
50 1 1:10 64 0
250 1 1:10 64 0
8 16 1:10 64 0
50 16 1:10 64 0
50 1 1:1 64 0
50 1 1:10 1024 0
50 1 1:10 64 90"}
mkdir -p "$W"

wait_port() { for _ in $(seq 200); do (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null && return 0; sleep 0.05; done; return 1; }
start() {  # start <server[@args]> <max MiB> <policy> <auth>; sets PID and TOKEN
  rm -rf "$W/data" && mkdir -p "$W/data"
  local own=()
  [[ $1 == *@* ]] && IFS=, read -ra own <<<"${1#*@}"
  set -- "${1%%@*}" "${@:2}"
  TOKEN=
  if [[ $(basename "$1") == *redis-server || $(basename "$1") == *valkey-server ]]; then
    [[ $4 == 0 ]] || return 1
    (( $2 > 0 )) && own+=(--maxmemory "$2mb" --maxmemory-policy "$3")
    (cd "$W/data" && exec taskset -c "$SERVER_CPUS" "$1" --port $PORT --save '' --appendonly no "${own[@]}") >"$W/server.log" 2>&1 &
    PID=$!
    wait_port $PORT
    return
  fi
  local extra=()
  (( $2 > 0 )) && extra+=(--cache_max_memory=$(( $2 * 1048576 )) --cache_eviction_policy="$3")
  taskset -c "$SERVER_CPUS" "$1" --profile=standard --auth_required="$([[ $4 == 1 ]] && echo true || echo false)" \
    --data_dir="$W/data" --log_dir="$W/data" --tcp_port=$PORT --http_port=$((PORT + 1)) --log_stderr=false \
    "${extra[@]}" "${own[@]}" ${RSX_ARGS:-} >"$W/server.log" 2>&1 &
  PID=$!
  wait_port $PORT && wait_port $((PORT + 1)) || return 1
  if [[ $4 == 1 ]]; then
    local boot
    boot=$(cat "$W/data/bootstrap.token")
    TOKEN=$(curl -s -X POST -H "Authorization: Bearer $boot" -H 'Content-Type: application/json' \
      -d '{"name":"bench","roles":["cache_client"]}' "http://127.0.0.1:$((PORT + 1))/api/v1/tokens" |
      sed -n 's/.*"token":"\([^"]*\)".*/\1/p')
    [[ -n $TOKEN ]] || { echo "could not create a token" >&2; return 1; }
  fi
}
stop() { kill "$PID" 2>/dev/null; while kill -0 "$PID" 2>/dev/null; do sleep 0.05; done; }

for run in $(seq "$RUNS"); do
  while read -r conns pipe ratio size hot workload keys maxmb policy auth; do
    [[ -z $conns ]] && continue
    workload=${workload:-kv} keys=${keys:-1000000} maxmb=${maxmb:-0} policy=${policy:-allkeys-lru} auth=${auth:-0}
    for b in $BUILDS; do
      label=${b%%=*} bin=${b#*=}
      start "$bin" "$maxmb" "$policy" "$auth" || { stop; continue; }
      args=(--port $PORT --threads "$THREADS" --conns "$conns" --pipeline "$pipe" --ratio "$ratio" --value "$size" --hot "$hot"
            --workload "$workload" --keys "$keys" --prefill --warmup 2 --seconds "$DURATION" --server-pid "$PID" ${CB_ARGS:-})
      [[ -n $TOKEN ]] && args+=(--auth "$TOKEN")
      r=$(taskset -c "$CLIENT_CPUS" "$CB" "${args[@]}" | sed -n 's/^RESULT //p')
      rss=$(awk '/^VmHWM/{print $2}' "/proc/$PID/status")
      cache_bytes=$(curl -s "http://127.0.0.1:$((PORT + 1))/metrics" 2>/dev/null | awk '/^rstratix_cache_memory_bytes /{print $2}')
      stop
      printf '{"run":%d,"build":"%s","server_cpus":%d,"max_mib":%d,"policy":"%s","auth":%d,"rss_peak_kib":%s,"cache_bytes":%s,"result":%s}\n' \
        "$run" "$label" "$NCPU" "$maxmb" "$policy" "$auth" "${rss:-0}" "${cache_bytes:-0}" "${r:-null}" >>"$OUT"
      echo "$label c$((conns * THREADS)) P$pipe $workload $ratio ${size}B hot$hot keys$keys max${maxmb}MiB auth$auth: $(echo "$r" |
        sed -n 's/.*"get_hit_pct":\([-0-9.]*\).*"ops_per_s":\([0-9]*\).*"p99_ms":\([0-9.]*\).*"server_us_per_op":\([0-9.]*\).*/\2 ops\/s p99 \3 ms \4 us\/op hit \1/p')"
    done
  done <<<"$SCENARIOS"
done
