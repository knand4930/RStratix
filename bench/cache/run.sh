#!/usr/bin/env bash
# Cache comparison: RStratix against Redis and Dragonfly with rstratix-cachebench.
#
#   bench/cache/run.sh <out.jsonl> [server ...]     servers: rstratix redis redis-io dragonfly
#
# Every server starts fresh on SERVER_CPUS with persistence off; the load generator runs on
# CLIENT_CPUS. Each scenario prefills KEYS keys, then measures SECONDS. Environment:
#   RSXD (build-pkg/rstratixd)  RSX_ARGS (extra rstratixd flags)  DRAGONFLY (dragonfly binary)
#   SERVER_CPUS (0-7)  CLIENT_CPUS (8-15)  THREADS (8)  DURATION (5)  KEYS (1000000)  RUNS (1)
#   SCENARIOS: lines of "<conns per thread> <pipeline> <SET:GET> <value bytes> <hot %>"
set -u
OUT=${1:?usage: run.sh <out.jsonl> [server ...]}
shift
SERVERS=${*:-"rstratix redis-io dragonfly"}
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
RSXD=${RSXD:-$ROOT/build-pkg/rstratixd}
CB=${CB:-$ROOT/build-pkg/rstratix-cachebench}
DRAGONFLY=${DRAGONFLY:-$(command -v dragonfly || true)}
SERVER_CPUS=${SERVER_CPUS:-0-7}
CLIENT_CPUS=${CLIENT_CPUS:-8-15}
THREADS=${THREADS:-8}
DURATION=${DURATION:-5}
KEYS=${KEYS:-1000000}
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

wait_port() { for _ in $(seq 200); do (exec 3<>"/dev/tcp/127.0.0.1/$PORT") 2>/dev/null && return 0; sleep 0.05; done; return 1; }
start() {  # start <server>; sets PID
  rm -rf "$W/data" && mkdir -p "$W/data"
  case $1 in
    rstratix) taskset -c "$SERVER_CPUS" "$RSXD" --profile=standard --auth_required=false --data_dir="$W/data" --log_dir="$W/data" \
                --tcp_port=$PORT --http_port=$((PORT + 1)) --log_stderr=false ${RSX_ARGS:-} >"$W/server.log" 2>&1 & ;;
    redis) taskset -c "$SERVER_CPUS" redis-server --port $PORT --bind 127.0.0.1 --save '' --appendonly no --dir "$W/data" >"$W/server.log" 2>&1 & ;;
    redis-io) taskset -c "$SERVER_CPUS" redis-server --port $PORT --bind 127.0.0.1 --save '' --appendonly no --io-threads "$NCPU" \
                --dir "$W/data" >"$W/server.log" 2>&1 & ;;
    dragonfly) [[ -x $DRAGONFLY ]] || { echo "dragonfly binary not found (set DRAGONFLY)" >&2; return 1; }
               taskset -c "$SERVER_CPUS" "$DRAGONFLY" --port $PORT --bind 127.0.0.1 --proactor_threads "$NCPU" --dbfilename '' \
                 --dir "$W/data" --logtostderr=false --log_dir "$W/data" >"$W/server.log" 2>&1 & ;;
  esac
  PID=$!
  wait_port
}
stop() { kill "$PID" 2>/dev/null; while kill -0 "$PID" 2>/dev/null; do sleep 0.05; done; }

for run in $(seq "$RUNS"); do
  while read -r conns pipe ratio size hot; do
    [[ -z $conns ]] && continue
    for s in $SERVERS; do
      start "$s" || continue
      r=$(taskset -c "$CLIENT_CPUS" "$CB" --port $PORT --threads "$THREADS" --conns "$conns" --pipeline "$pipe" --ratio "$ratio" \
            --value "$size" --hot "$hot" --keys "$KEYS" --prefill --seconds "$DURATION" --server-pid "$PID" | sed -n 's/^RESULT //p')
      rss=$(awk '/^VmHWM/{print $2}' "/proc/$PID/status")
      stop
      printf '{"run":%d,"server":"%s","server_cpus":%d,"rss_peak_kib":%s,"result":%s}\n' "$run" "$s" "$NCPU" "${rss:-0}" "${r:-null}" >>"$OUT"
      echo "$s c$((conns * THREADS)) P$pipe $ratio ${size}B hot$hot: $(echo "$r" | sed -n 's/.*"ops_per_s":\([0-9]*\).*"p99_ms":\([0-9.]*\).*"server_us_per_op":\([0-9.]*\).*/\1 ops\/s p99 \2 ms \3 us\/op/p')"
    done
  done <<<"$SCENARIOS"
done
