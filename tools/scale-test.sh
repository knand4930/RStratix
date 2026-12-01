#!/usr/bin/env bash
# scale-test.sh — idle-connection capacity test for rstratixd on one machine (loopback).
#
#   tools/scale-test.sh TOTAL            e.g. 10000, 100000, 500000, 1000000
#
# Starts 1 node (TOTAL <= NODE_MAX) or 2 nodes, K client processes (rstratix-bench
# --only=connections, each <= CLIENT_MAX sockets, bound round-robin to their own 127.x.y.z
# source addresses), waits until every client has finished its ramp, holds the connections idle,
# measures server RSS / CPU / host kernel memory and the latency of an active client, then stops
# everything and prints a summary table. One JSON line per run is appended to $SCALE_DIR/results.jsonl.
#
# Environment knobs (defaults in brackets):
#   SCALE_DIR       work dir for binaries, data, logs [build/scale-test]  (data must be on a real disk)
#   BUILD_DIR       where rstratixd / rstratix-bench are copied from [build]
#   GUARD_MB        stop opening connections when MemAvailable drops below this [2048]
#   HOLD_SEC        idle hold used to sample server CPU [10]
#   ACTIVE_SEC      active-client latency probe duration [5]
#   CLIENT_MAX      max sockets per client process [450000]
#   PAIR_MAX        max connections per (source IP, node) pair; connect() port search slows when
#                   the 28k ephemeral range fills up, so stay well below it [5000]
#   INFLIGHT        total connects in flight per node, split across clients [3000]
#   EST_BYTES       planning estimate of host memory per connection (server RSS + kernel, both ends) [14500]
#   SWAP_GUARD_MB   abort the run if the kernel swaps out more than this much during it [4096]
#   FORCE=1         run even if the memory estimate says the target will not fit (the guard still stops it)
#   SERVER_ARGS     extra rstratixd flags [--profile=minimal]
#   BASE_PORT       node k listens on BASE_PORT + k*10000 (tcp) and +1 (http) [17420]
set -euo pipefail

TOTAL=${1:-}
if [[ -z "$TOTAL" || ! "$TOTAL" =~ ^[0-9]+$ || "$TOTAL" -lt 1 ]]; then
  echo "usage: $0 TOTAL_CONNECTIONS   (e.g. 10000, 100000, 500000, 1000000)" >&2
  exit 2
fi

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
SCALE_DIR=${SCALE_DIR:-$ROOT/build/scale-test}
BUILD_DIR=${BUILD_DIR:-$ROOT/build}
GUARD_MB=${GUARD_MB:-2048}
HOLD_SEC=${HOLD_SEC:-10}
ACTIVE_SEC=${ACTIVE_SEC:-5}
CLIENT_MAX=${CLIENT_MAX:-450000}
PAIR_MAX=${PAIR_MAX:-5000}
INFLIGHT=${INFLIGHT:-3000}
EST_BYTES=${EST_BYTES:-14500}
FORCE=${FORCE:-0}
SWAP_GUARD_MB=${SWAP_GUARD_MB:-4096}
SERVER_ARGS=${SERVER_ARGS:---profile=minimal}
BASE_PORT=${BASE_PORT:-17420}

die() { echo "scale-test: $*" >&2; exit 1; }
log() { echo "[scale-test $(date +%H:%M:%S)] $*" >&2; }
meminfo() { awk -v k="$1:" '$1 == k { print $2 }' /proc/meminfo; }      # kB
rss_of() { awk '/^VmRSS:/ { print $2 * 1024 }' "/proc/$1/status" 2>/dev/null || echo 0; }
swapout_mib() { awk '$1 == "pswpout" { printf "%d", $2 * 4 / 1024 }' /proc/vmstat; }  # 4 KiB pages
ticks_of() { sed 's/.*) //' "/proc/$1/stat" 2>/dev/null | awk '{ print $12 + $13 }' || echo 0; }  # utime+stime
now() { date +%s.%N; }
calc() { awk "BEGIN { printf \"%.${2:-0}f\", $1 }"; }
jnum() { grep -o "\"$1\":[-0-9.]*" | head -1 | cut -d: -f2; }  # first numeric field from a JSON line

# ---- prerequisites --------------------------------------------------------------------------
NOFILE=$(ulimit -Hn)
[[ "$NOFILE" == unlimited ]] && NOFILE=1048576
ulimit -n "$NOFILE" || die "cannot raise the soft fd limit to the hard limit $NOFILE"
NODE_MAX=$((NOFILE - 1024))           # one fd per connection plus listeners, log segments, epoll...
PORTS=$(awk '{ print $2 - $1 + 1 }' /proc/sys/net/ipv4/ip_local_port_range)
SOMAXCONN=$(cat /proc/sys/net/core/somaxconn)
TCP_MEM=$(cat /proc/sys/net/ipv4/tcp_mem)
AVAIL_KB=$(meminfo MemAvailable)

NODES=1
((TOTAL > NODE_MAX)) && NODES=2
((TOTAL > 2 * NODE_MAX)) && die "impossible here: $TOTAL connections need more than 2 nodes; RLIMIT_NOFILE hard limit is $NOFILE per process (needs root to raise)"
((CLIENT_MAX > NOFILE - 256)) && CLIENT_MAX=$((NOFILE - 256))
((PAIR_MAX > PORTS)) && die "PAIR_MAX=$PAIR_MAX exceeds the ephemeral port range ($PORTS ports)"
PER_NODE=$(((TOTAL + NODES - 1) / NODES))
K=$(((TOTAL + CLIENT_MAX - 1) / CLIENT_MAX))
NEED_KB=$((TOTAL * EST_BYTES / 1024))
USABLE_KB=$((AVAIL_KB - GUARD_MB * 1024))
log "target $TOTAL connections: $NODES node(s) x ~$PER_NODE, $K client process(es); nofile=$NOFILE, ports=$PORTS, somaxconn=$SOMAXCONN, tcp_mem=[$TCP_MEM]"
log "memory: MemAvailable $((AVAIL_KB / 1024)) MiB, guard $GUARD_MB MiB, estimated need $((NEED_KB / 1024)) MiB (${EST_BYTES} B/conn)"
if ((NEED_KB > USABLE_KB)); then
  FIT=$((USABLE_KB > 0 ? USABLE_KB * 1024 / EST_BYTES : 0))
  msg="estimated $((NEED_KB / 1024)) MiB needed but only $((USABLE_KB / 1024)) MiB usable above the ${GUARD_MB} MiB guard (~$FIT connections fit)"
  if [[ "$FORCE" == 1 ]]; then
    log "WARNING: $msg; FORCE=1 so running anyway — the memory guard will stop the ramp"
  else
    die "refusing: $msg. Free memory, lower the target, or set FORCE=1 to run until the memory guard stops it."
  fi
fi

# ---- set up ---------------------------------------------------------------------------------
RUN="$SCALE_DIR/run-$TOTAL-$(date +%Y%m%d-%H%M%S)"
BIN="$SCALE_DIR/bin"
mkdir -p "$BIN" "$RUN"
# Copy the binaries: build/ may be rebuilt while the test runs.
cp "$BUILD_DIR/rstratixd" "$BUILD_DIR/rstratix-bench" "$BIN/" || die "missing $BUILD_DIR/rstratixd or rstratix-bench (build them first)"
RELEASE="$RUN/release"
SERVER_PIDS=()
CLIENT_PIDS=()

cleanup() {
  local rc=$?
  trap - EXIT INT TERM
  touch "$RELEASE" 2>/dev/null || true
  for p in "${CLIENT_PIDS[@]}"; do kill "$p" 2>/dev/null || true; done
  for p in "${SERVER_PIDS[@]}"; do kill "$p" 2>/dev/null || true; done
  for p in "${CLIENT_PIDS[@]}" "${SERVER_PIDS[@]}"; do
    for _ in $(seq 50); do kill -0 "$p" 2>/dev/null || break; sleep 0.2; done
    kill -9 "$p" 2>/dev/null || true
  done
  wait 2>/dev/null || true
  rm -rf "$SCALE_DIR"/data-node*
  exit $rc
}
trap cleanup EXIT
trap 'log "interrupted"; exit 130' INT TERM

SERVERS=""
for ((n = 0; n < NODES; n++)); do
  TPORT=$((BASE_PORT + n * 10000))
  HPORT=$((TPORT + 1))
  if ss -Hltn "sport = :$TPORT or sport = :$HPORT" | grep -q .; then die "port $TPORT or $HPORT already in use"; fi
  DATA="$SCALE_DIR/data-node$n"
  rm -rf "$DATA"
  mkdir -p "$DATA"
  # shellcheck disable=SC2086
  "$BIN/rstratixd" $SERVER_ARGS --node_id="scale-node$n" --data_dir="$DATA" --tcp_port="$TPORT" --http_port="$HPORT" \
    --auth_required=false --log_stderr=false >"$RUN/node$n.log" 2>&1 &
  SERVER_PIDS+=($!)
  SERVERS+="${SERVERS:+,}127.0.0.1:$TPORT"
done
for ((n = 0; n < NODES; n++)); do
  TPORT=$((BASE_PORT + n * 10000))
  for i in $(seq 100); do
    ss -Hltn "sport = :$TPORT" | grep -q . && break
    kill -0 "${SERVER_PIDS[$n]}" 2>/dev/null || die "node$n exited; see $RUN/node$n.log"
    sleep 0.1
    ((i == 100)) && die "node$n did not start listening on $TPORT"
  done
done
PIDLIST=$(IFS=,; echo "${SERVER_PIDS[*]}")
sleep 1  # let the nodes settle before the baseline

RSS0=0; for p in "${SERVER_PIDS[@]}"; do RSS0=$((RSS0 + $(rss_of "$p"))); done
NODE_RSS0=(); for p in "${SERVER_PIDS[@]}"; do NODE_RSS0+=("$(rss_of "$p")"); done
SLAB0=$(meminfo Slab); SUNR0=$(meminfo SUnreclaim); AVAIL0=$(meminfo MemAvailable); SWAP0=$(swapout_mib)
TICKS0=(); for p in "${SERVER_PIDS[@]}"; do TICKS0+=("$(ticks_of "$p")"); done

# ---- ramp: K clients in parallel, each with its own source addresses -----------------------
ip_of() { local x=$((0x7f000000 + $1)); echo "$((x >> 24 & 255)).$((x >> 16 & 255)).$((x >> 8 & 255)).$((x & 255))"; }
NEXT_IP=2  # 127.0.0.2 onwards; 127.0.0.1 stays free for the probe client
CLIENT_INFLIGHT=$((INFLIGHT * NODES / K))
((CLIENT_INFLIGHT > 2000)) && CLIENT_INFLIGHT=2000
T0=$(now)
for ((c = 0; c < K; c++)); do
  SHARE=$((TOTAL / K + (c < TOTAL % K ? 1 : 0)))
  PER_PAIR=$(((SHARE + NODES - 1) / NODES))
  NIPS=$(((PER_PAIR + PAIR_MAX - 1) / PAIR_MAX))
  SRC="$(ip_of $NEXT_IP)-$(ip_of $((NEXT_IP + NIPS - 1)))"
  NEXT_IP=$((NEXT_IP + NIPS))
  log "client$c: $SHARE connections from $SRC ($NIPS source IPs), $CLIENT_INFLIGHT in flight"
  "$BIN/rstratix-bench" --only=connections --label="client$c" --connections="$SHARE" --servers="$SERVERS" \
    --server-pids="$PIDLIST" --source-ips="$SRC" --inflight="$CLIENT_INFLIGHT" --mem-guard-mb="$GUARD_MB" \
    --hold-sec=0 --active-sec=0 --hold-until-file="$RELEASE" >"$RUN/client$c.out" 2>"$RUN/client$c.err" &
  CLIENT_PIDS+=($!)
done

# Wait for every client to print its RESULT (ramp finished) — with an emergency brake below half the guard.
while :; do
  done_n=0
  for ((c = 0; c < K; c++)); do
    if grep -q '^RESULT ' "$RUN/client$c.out" 2>/dev/null; then
      done_n=$((done_n + 1))
    elif ! kill -0 "${CLIENT_PIDS[$c]}" 2>/dev/null; then
      die "client$c exited without a result; see $RUN/client$c.err"
    fi
  done
  ((done_n == K)) && break
  A=$(meminfo MemAvailable)
  if ((A < GUARD_MB * 512)); then
    die "EMERGENCY: MemAvailable $((A / 1024)) MiB fell below half the guard; aborting the run"
  fi
  if (($(swapout_mib) - SWAP0 > SWAP_GUARD_MB)); then
    die "EMERGENCY: the kernel swapped out more than $SWAP_GUARD_MB MiB of other processes during the ramp; aborting the run"
  fi
  sleep 0.2
done
T1=$(now)
TICKS1=(); for p in "${SERVER_PIDS[@]}"; do TICKS1+=("$(ticks_of "$p")"); done
RAMP_WALL=$(calc "$T1 - $T0" 3)

EST=0; FAILED=0; RAMP_MAX=0; STOPS=""
for ((c = 0; c < K; c++)); do
  L=$(grep '^RESULT ' "$RUN/client$c.out")
  EST=$((EST + $(jnum established <<<"$L")))
  FAILED=$((FAILED + $(jnum failed <<<"$L")))
  R=$(jnum ramp_sec <<<"$L")
  RAMP_MAX=$(awk -v a="$RAMP_MAX" -v b="$R" 'BEGIN { print (b > a ? b : a) }')
  S=$(grep -o '"stop":"[^"]*"' <<<"$L" | cut -d'"' -f4)
  STOPS+="client$c: $S; "
done
CPU_RAMP=0
for ((n = 0; n < NODES; n++)); do
  CPU_RAMP=$(calc "$CPU_RAMP + (${TICKS1[$n]} - ${TICKS0[$n]}) / $(getconf CLK_TCK) / $RAMP_WALL * 100" 1)
done
log "ramp done: $EST established, $FAILED failed in ${RAMP_MAX}s (wall ${RAMP_WALL}s); $STOPS"

# ---- idle hold + active probe (a separate client on 127.0.0.1) -------------------------------
log "holding $EST idle connections for ${HOLD_SEC}s, then probing for ${ACTIVE_SEC}s"
"$BIN/rstratix-bench" --only=connections --label=probe --connections=0 --servers="$SERVERS" --server-pids="$PIDLIST" \
  --hold-sec="$HOLD_SEC" --active-sec="$ACTIVE_SEC" --mem-guard-mb=0 >"$RUN/probe.out" 2>"$RUN/probe.err" &
CLIENT_PIDS+=($!)  # background + wait, so INT/TERM traps run immediately
wait "$!" || die "probe failed; see $RUN/probe.err"
P=$(grep '^RESULT ' "$RUN/probe.out")
CPU_HOLD=$(jnum cpu_hold_pct <<<"$P")
PING=$(grep -o '"ping_us":{[^}]*}' <<<"$P")
PUB=$(grep -o '"pub_us":{[^}]*}' <<<"$P")

RSS1=0; NODE_INFO=""
for ((n = 0; n < NODES; n++)); do
  r=$(rss_of "${SERVER_PIDS[$n]}")
  RSS1=$((RSS1 + r))
  NODE_INFO+="node$n RSS $((NODE_RSS0[n] / 1048576))->$((r / 1048576)) MiB; "
done
SLAB1=$(meminfo Slab); SUNR1=$(meminfo SUnreclaim); AVAIL1=$(meminfo MemAvailable); SWAPPED=$(($(swapout_mib) - SWAP0))
TCPMEM=$(awk '/^TCP:/ { for (i = 1; i <= NF; i++) if ($i == "mem") print $(i + 1) }' /proc/net/sockstat)
PER_CONN=$( ((EST > 0)) && calc "($RSS1 - $RSS0) / $EST" || echo 0)
KPER=$( ((EST > 0)) && calc "($SLAB1 - $SLAB0) * 1024 / $EST" || echo 0)
RATE=$(calc "$EST / $RAMP_MAX")

touch "$RELEASE"
for p in "${CLIENT_PIDS[@]}"; do wait "$p" 2>/dev/null || true; done
CLIENT_PIDS=()

# ---- summary --------------------------------------------------------------------------------
pf() { jnum "$1" <<<"$2"; }
printf '\n%-12s %-6s %-12s %-9s %-10s %-13s %-10s %-9s %-9s %-26s %-26s\n' target nodes established ramp_s conn/s server_RSS_MiB B/conn cpu_ramp cpu_hold "PING p50/p95/p99 us" "PUB p50/p95/p99 us"
printf '%-12s %-6s %-12s %-9s %-10s %-13s %-10s %-9s %-9s %-26s %-26s\n' "$TOTAL" "$NODES" "$EST" "$RAMP_MAX" "$RATE" \
  "$((RSS0 / 1048576))->$((RSS1 / 1048576))" "$PER_CONN" "${CPU_RAMP}%" "${CPU_HOLD}%" \
  "$(pf p50 "$PING")/$(pf p95 "$PING")/$(pf p99 "$PING")" "$(pf p50 "$PUB")/$(pf p95 "$PUB")/$(pf p99 "$PUB")"
echo "per node: $NODE_INFO"
echo "host: MemAvailable $((AVAIL0 / 1024)) -> $((AVAIL1 / 1024)) MiB; Slab +$(((SLAB1 - SLAB0) / 1024)) MiB (SUnreclaim +$(((SUNR1 - SUNR0) / 1024)) MiB) = ~$KPER B kernel slab per connection (client + server socket ends); TCP mem $TCPMEM pages; swapped out during run: $SWAPPED MiB"
echo "stop reasons: $STOPS"
SUMMARY=$(printf '{"target":%d,"nodes":%d,"clients":%d,"established":%d,"failed":%d,"ramp_sec":%s,"ramp_wall_sec":%s,"conn_per_sec":%s,"server_rss_before":%d,"server_rss_after":%d,"bytes_per_conn":%s,"cpu_ramp_pct":%s,"cpu_hold_pct":%s,%s,%s,"memavail_before_kb":%d,"memavail_after_kb":%d,"slab_delta_kb":%d,"sunreclaim_delta_kb":%d,"kernel_slab_bytes_per_conn":%s,"swapout_mib":%d,"stop":"%s","run_dir":"%s"}' \
  "$TOTAL" "$NODES" "$K" "$EST" "$FAILED" "$RAMP_MAX" "$RAMP_WALL" "$RATE" "$RSS0" "$RSS1" "$PER_CONN" "$CPU_RAMP" "$CPU_HOLD" "$PING" "$PUB" \
  "$AVAIL0" "$AVAIL1" $((SLAB1 - SLAB0)) $((SUNR1 - SUNR0)) "$KPER" "$SWAPPED" "$STOPS" "$RUN")
echo "SUMMARY $SUMMARY"
echo "$SUMMARY" >>"$SCALE_DIR/results.jsonl"
