#!/usr/bin/env bash
# Before/after comparison of two rstratixd binaries on the same machine, interleaved.
#
#   bench/matrix/ab_versions.sh <old-rstratixd> <new-rstratixd> <out.txt> [runs] [workloads-file]
#
# workloads-file: lines of <workload> <P> <C> <size> <N> <fsync> (default: the list at the end;
# bench/matrix/ab_0.9.txt is the list used for v0.9.0). PORT / HTTP_PORT (17420 / 17480) set
# the broker ports.
#
# Each workload runs `runs` times (default 3), alternating old and new, so slow drifts of
# the machine (page cache, other processes) hit both alike. The broker runs with its
# defaults (standard profile) on BROKER_CPUS (default 0-3), the brokerbench clients on
# CLIENT_CPUS (default 8-15), data on DATA (default /var/tmp/rsx-ab). One output line per
# run: <old|new> <workload> <P> <C> <size> <fsync> <run> <msgs/s end to end> <lost> <dup>
set -u
OLD=${1:?usage: ab_versions.sh <old-rstratixd> <new-rstratixd> <out.txt> [runs]}
NEW=${2:?}
OUT=${3:?}
RUNS=${4:-3}
SPECS_FILE=${5:-}
PORT=${PORT:-17420}
HTTP_PORT=${HTTP_PORT:-17480}
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
BB=${BB:-$ROOT/build-compare/brokerbench}
BROKER_CPUS=${BROKER_CPUS:-0-3}
CLIENT_CPUS=${CLIENT_CPUS:-8-15}
DATA=${DATA:-/var/tmp/rsx-ab}
: > "$OUT"

one() {  # one <rstratixd> <workload> <P> <C> <size> <N> <fsync>
  local d=$1 w=$2 p=$3 c=$4 s=$5 n=$6 fs=$7
  if (exec 3<>/dev/tcp/127.0.0.1/$PORT) 2>/dev/null; then echo "port $PORT busy" >&2; return 1; fi
  rm -rf "$DATA"; mkdir -p "$DATA"
  taskset -c "$BROKER_CPUS" "$d" --profile=standard --fsync="$fs" --data_dir="$DATA" --tcp_port=$PORT --http_port=$HTTP_PORT \
    --auth_required=false --log_stderr=false > "$DATA/out.log" 2>&1 &
  local bp=$!
  for _ in $(seq 100); do (exec 3<>/dev/tcp/127.0.0.1/$PORT) 2>/dev/null && break; sleep 0.1; done
  sleep 0.5
  RSTRATIX_URL=127.0.0.1:$PORT P=$p C=$c N=$n SIZE=$s taskset -c "$CLIENT_CPUS" timeout 300 "$BB" rstratix "$w" throughput 2>&1 |
    grep -o '"end_to_end_rate_per_s":[0-9.E+-]*\|"lost":[0-9]*\|"duplicates":[0-9]*' | sed 's/.*://' | tr '\n' ' ' |
    awk '{ printf "%.0f %s %s\n", $3, $1, $2 }'
  kill "$bp"; wait "$bp" 2>/dev/null
}

run_specs() {
while read -r w p c size n fs; do
  [ -z "$w" ] && continue
  for k in $(seq 1 "$RUNS"); do
    for b in old new; do
      bin=$OLD; [ $b = new ] && bin=$NEW
      echo "$b $w $p $c $size $fs $k $(one "$bin" "$w" "$p" "$c" "$size" "$n" "$fs")" | tee -a "$OUT"
    done
  done
done
}
DEFAULT_SPECS=$(cat <<'SPECS'
events 1 2 256 300000 interval
events 4 4 256 300000 interval
events 1 8 256 300000 interval
jobs 4 4 256 300000 interval
jobs 1 1 256 300000 interval
jobs 4 4 65536 30000 interval
events 1 2 1048576 1500 interval
jobs 4 4 1048576 1500 interval
events 1 2 256 100000 always
events 4 4 256 100000 always
events 1 8 256 100000 always
jobs 4 4 256 100000 always
jobs 1 1 256 100000 always
SPECS
)
if [ -n "$SPECS_FILE" ]; then grep -v '^#' "$SPECS_FILE" | run_specs; else echo "$DEFAULT_SPECS" | run_specs; fi
rm -rf "$DATA"
