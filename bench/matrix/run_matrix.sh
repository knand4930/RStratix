#!/usr/bin/env bash
# CPU / RAM scaling matrix for RStratix and the comparison brokers.
#
# Each configuration starts the broker fresh, confined to:
#   CPU  taskset onto logical CPUs 0..N-1 (performance-core hardware threads, like cloud vCPUs)
#   RAM  a systemd user scope with MemoryMax=<GB>G and MemorySwapMax=0 (cgroup v2)
# The benchmark clients run pinned to CLIENT_CPUS (outside the broker's set).
# Every run appends one JSON line (benchmark result + resources + configuration) to $OUT.
#
#   bench/matrix/run_matrix.sh <out.jsonl> \
#       BROKERS="rstratix kafka nats-js nats-core redpanda" CPUS="1 2 4 8" RAMS="4" \
#       WORKLOADS="events jobs" SIZES="256" RUNS=3 N=300000
#
# Durability profile "fsync<=50ms" (all persistent brokers): RStratix fsync every 50 ms
# (default), Kafka log.flush.interval.ms=50, NATS JetStream sync_interval 50ms, Redpanda
# its default (fsync per write: stricter). Every non-default setting is recorded in the
# run's "broker_config" field. Failed starts and runs are recorded, never skipped.
set -u
OUT=${1:?usage: run_matrix.sh <out.jsonl> [VAR=value ...]}
shift
for kv in "$@"; do export "$kv"; done
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
BROKERS=${BROKERS:-"rstratix kafka nats-js nats-core redpanda"}
CPUS=${CPUS:-"1 2 4 8"}
RAMS=${RAMS:-"4"}
WORKLOADS=${WORKLOADS:-"events jobs"}
SIZES=${SIZES:-"256"}
RUNS=${RUNS:-3}
N=${N:-300000}
CLIENT_CPUS=${CLIENT_CPUS:-"10-17"}
DATA=${DATA:-/var/tmp/rsx-matrix}
BB=${BB:-$ROOT/build-compare/brokerbench}
RSXD=${RSXD:-$ROOT/build-pkg/rstratixd}
KAFKA_HOME=${KAFKA_HOME:-$ROOT/.deps/compare/kafka_2.13-4.4.0}
KAFKA_PROPS=${KAFKA_PROPS:-$ROOT/build/compare/server.properties}
KAFKA_DATA=${KAFKA_DATA:-$ROOT/build/compare/kafka-data}  # formatted KRaft storage
NATS_BIN=${NATS_BIN:-$ROOT/.deps/compare/nats-server-v2.15.3-linux-amd64/nats-server}
RSX_SHARDS=${RSX_SHARDS:-1}
mkdir -p "$DATA" "$(dirname "$OUT")"

json_escape() {  # JSON string literal (backslash, quote, control characters)
  printf '"%s"' "$(printf '%s' "$1" | tr '\n\r\t' '   ' | sed -e 's/\\/\\\\/g' -e 's/"/\\"/g' | tr -d '\000-\037')"
}

meta() {  # machine and build metadata, once per run file
  local commit kernel cpu disk fs compiler
  commit=$(git -C "$ROOT" rev-parse --short HEAD 2>/dev/null)
  kernel=$(uname -r)
  cpu=$(lscpu | sed -n 's/^Model name: *//p' | head -1)
  disk=$(lsblk -dno MODEL "$(findmnt -no SOURCE --target "$DATA" | sed 's/p[0-9]*$//')" 2>/dev/null | head -1)
  fs=$(findmnt -no FSTYPE --target "$DATA")
  compiler=$(grep -m1 CMAKE_CXX_COMPILER: "$ROOT/build-pkg/CMakeCache.txt" | cut -d= -f2)
  printf '{"git_commit":"%s","kernel":"%s","cpu_model":"%s","ram_total_gib":%s,"disk":"%s","filesystem":"%s","governor":"%s","compiler":"%s","rstratix_build":"Release, jemalloc=%s","kafka":"4.4.0","nats":"2.15.3","redpanda":"%s"}' \
    "$commit" "$kernel" "$cpu" "$(free -g | awk '/Mem:/{print $2}')" "$disk" "$fs" \
    "$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null)" "$compiler" \
    "$(ldd "$RSXD" | grep -q jemalloc && echo yes || echo no)" "$(redpanda --version 2>/dev/null | cut -d' ' -f1)"
}
META=$(meta)

cpuset() { [ "$1" -le 1 ] && echo 0 || echo "0-$(($1 - 1))"; }

UNIT=""
BPID=""
CFG=""
# start_broker <broker> <cpus> <ram_gb>: sets BPID, UNIT, CFG; returns non-zero on failure
start_broker() {
  local b=$1 n=$2 gb=$3 dir="$DATA/$1" mb=$(($3 * 1024)) cs
  cs=$(cpuset "$n")
  UNIT="rsxbench-$b-$n-$gb-$$"
  rm -rf "$dir" && mkdir -p "$dir"
  local run=(systemd-run --user --scope -q --unit="$UNIT" -p MemoryMax="${gb}G" -p MemorySwapMax=0 taskset -c "$cs")
  case $b in
    rstratix)
      CFG="standard profile, fsync interval 50 ms, auth off, shards=$RSX_SHARDS"
      "${run[@]}" "$RSXD" --profile=standard --data_dir="$dir" --tcp_port=7420 --http_port=7480 --auth_required=false --log_stderr=false \
        > "$dir/out.log" 2>&1 &
      wait_port 7420 ;;
    kafka)
      local heap=$((mb / 2 < 1024 ? mb / 2 : 1024))
      CFG="KRaft single node, heap ${heap}m, ActiveProcessorCount=$n, log.flush.interval.ms=50"
      rm -rf "$dir"
      (cd "$ROOT/build/compare" && KAFKA_HEAP_OPTS="-Xms${heap}m -Xmx${heap}m" KAFKA_OPTS="-XX:ActiveProcessorCount=$n" \
        "${run[@]}" "$KAFKA_HOME/bin/kafka-server-start.sh" "$KAFKA_PROPS" --override log.flush.interval.ms=50 > "$DATA/kafka.log" 2>&1 &)
      wait_port 19092 60 ;;
    nats-js|nats-core)
      local lim=$((mb * 85 / 100))
      CFG="GOMEMLIMIT ${lim}MiB$([ "$b" = nats-js ] && echo ', JetStream file store, sync_interval 50ms')"
      printf 'port: 4222\nhost: 127.0.0.1\njetstream { store_dir: "%s", sync_interval: "50ms" }\n' "$dir" > "$DATA/nats.conf"
      GOMEMLIMIT="${lim}MiB" "${run[@]}" "$NATS_BIN" -c "$DATA/nats.conf" > "$dir/out.log" 2>&1 &
      wait_port 4222 ;;
    redpanda)
      local mem=$((mb * 80 / 100))
      CFG="own instance (production mode: fsync on), --smp $n --memory ${mem}M --reserve-memory 0M"
      mkdir -p "$dir/data"
      cat > "$dir/redpanda.yaml" <<YAML
redpanda:
  data_directory: $dir/data
  node_id: 0
  rpc_server: {address: 127.0.0.1, port: 33245}
  kafka_api: [{address: 127.0.0.1, port: 29092}]
  admin: [{address: 127.0.0.1, port: 9745}]
  developer_mode: false
rpk: {tune_aio_events: false}
YAML
      "${run[@]}" redpanda --redpanda-cfg "$dir/redpanda.yaml" --smp "$n" --memory "${mem}M" --reserve-memory 0M \
        --overprovisioned --unsafe-bypass-fsync=false > "$dir/out.log" 2>&1 &
      wait_port 29092 60 ;;
  esac
  local rc=$?
  BPID=$(systemctl --user show -p MainPID --value "$UNIT.scope" 2>/dev/null)
  return $rc
}

wait_port() {
  local port=$1 secs=${2:-20}
  for _ in $(seq 1 $((secs * 10))); do
    (exec 3<>/dev/tcp/127.0.0.1/"$port") 2>/dev/null && sleep 0.5 && return 0
    sleep 0.1
  done
  return 1
}

stop_broker() {
  systemctl --user stop "$UNIT.scope" 2>/dev/null
  sleep 1
}

cg() { echo "/sys/fs/cgroup$(systemctl --user show -p ControlGroup --value "$UNIT.scope" 2>/dev/null)"; }
cg_cpu_us() { awk '/^usage_usec/{print $2}' "$(cg)/cpu.stat" 2>/dev/null || echo 0; }
cg_stat() { awk -v k="$1" '$1==k{print $2}' "$(cg)/memory.stat" 2>/dev/null || echo 0; }
cg_oom() { awk '/^oom_kill/{print $2}' "$(cg)/memory.events" 2>/dev/null || echo 0; }
proc_io() {  # read_bytes write_bytes of every process in the scope
  local r=0 w=0
  for p in $(cat "$(cg)/cgroup.procs" 2>/dev/null); do
    read -r a b < <(awk '/^read_bytes/{r=$2} /^write_bytes/{w=$2} END{print r+0, w+0}' "/proc/$p/io" 2>/dev/null) || continue
    r=$((r + a)); w=$((w + b))
  done
  echo "$r $w"
}
dev_ios() { local d; d=$(findmnt -no SOURCE --target "$DATA" | xargs basename | sed 's/p[0-9]*$//'); awk '{print $1+$5}' "/sys/block/$d/stat"; }
lo_bytes() { awk '/ lo:/{gsub(":"," "); print $2+$10}' /proc/net/dev; }

# run_one <broker> <workload> <size> <cpus> <ram> <run#>
run_one() {
  local b=$1 w=$2 size=$3 n=$4 gb=$5 r=$6 kafka_addr=- out res
  [ "$b" = kafka ] && kafka_addr=127.0.0.1:19092
  [ "$b" = redpanda ] && kafka_addr=127.0.0.1:29092
  if [ "$b" = nats-core ] && [ "$w" = jobs ]; then
    printf '{"broker":"%s","workload":"%s","cpus":%s,"ram_gb":%s,"payload_bytes":%s,"run":%s,"status":"unsupported","reason":"core NATS has no persistent work queue","meta":%s}\n' \
      "$b" "$w" "$n" "$gb" "$size" "$r" "$META" >> "$OUT"
    return
  fi
  local msgs=$N
  [ "$size" -gt 4096 ] && msgs=$((N * 4096 / size)) && [ $msgs -lt 2000 ] && msgs=2000
  local c0 io0 d0 l0 oom0 t0 t1 peak=0 anon_peak=0 file_peak=0
  c0=$(cg_cpu_us); read -r rb0 wb0 < <(proc_io); d0=$(dev_ios); l0=$(lo_bytes); oom0=$(cg_oom); t0=$(date +%s.%N)
  env KAFKA=$kafka_addr NATS=nats://127.0.0.1:4222 RSTRATIX_URL=127.0.0.1:7420 N=$msgs SIZE="$size" RSX_SHARDS="$RSX_SHARDS" \
    taskset -c "$CLIENT_CPUS" timeout 300 "$BB" "$b" "$w" throughput > "$DATA/bench.out" 2>&1 &
  local bp=$!
  while kill -0 $bp 2>/dev/null; do
    local cur a f
    cur=$(cat "$(cg)/memory.current" 2>/dev/null || echo 0); a=$(cg_stat anon); f=$(cg_stat file)
    [ "${cur:-0}" -gt "$peak" ] && peak=$cur
    [ "${a:-0}" -gt "$anon_peak" ] && anon_peak=$a
    [ "${f:-0}" -gt "$file_peak" ] && file_peak=$f
    sleep 0.1
  done
  wait $bp
  local rc=$?
  t1=$(date +%s.%N)
  local c1 d1 l1 oom1
  c1=$(cg_cpu_us); read -r rb1 wb1 < <(proc_io); d1=$(dev_ios); l1=$(lo_bytes); oom1=$(cg_oom)
  res=$(grep -m1 '^RESULT ' "$DATA/bench.out" | cut -c8-)
  local status=ok reason=""
  if [ -z "$res" ]; then status=failed; reason=$(tail -c 300 "$DATA/bench.out" | tr '\n"\\' '   '); res='{}'; fi
  [ $((oom1 - oom0)) -gt 0 ] && status=failed && reason="broker OOM-killed under ${gb}G"
  [ "$status" = ok ] && echo "$res" | grep -q '"complete":false' && status=incomplete
  printf '{"broker":"%s","workload":"%s","cpus":%s,"cpuset":"%s","ram_gb":%s,"payload_bytes":%s,"run":%s,"status":"%s","reason":%s,"wall_s":%s,"broker_cpu_s":%s,"mem_peak_bytes":%s,"anon_peak_bytes":%s,"page_cache_peak_bytes":%s,"oom_kills":%s,"disk_read_bytes":%s,"disk_write_bytes":%s,"device_ios":%s,"loopback_bytes":%s,"broker_config":%s,"client_cpus":"%s","result":%s,"meta":%s}\n' \
    "$b" "$w" "$n" "$(cpuset "$n")" "$gb" "$size" "$r" "$status" "$(json_escape "$reason")" \
    "$(awk -v a="$t0" -v b="$t1" 'BEGIN{printf "%.6f", b-a}')" "$(awk -v a="$c0" -v b="$c1" 'BEGIN{printf "%.6f", (b-a)/1e6}')" "$peak" "$anon_peak" "$file_peak" "$((oom1 - oom0))" \
    "$((rb1 - rb0))" "$((wb1 - wb0))" "$((d1 - d0))" "$((l1 - l0))" "$(json_escape "$CFG")" "$CLIENT_CPUS" "$res" "$META" >> "$OUT"
  echo "  $b $w ${size}B cpus=$n ram=${gb}G run $r: $status $(echo "$res" | grep -o '"end_to_end_rate_per_s":[0-9.e+E]*' | cut -d: -f2)"
}

for b in $BROKERS; do
  for gb in $RAMS; do
    for n in $CPUS; do
      echo "== $b cpus=$n ram=${gb}G $(date +%T)"
      if ! start_broker "$b" "$n" "$gb"; then
        printf '{"broker":"%s","cpus":%s,"ram_gb":%s,"status":"failed","reason":%s,"broker_config":%s,"meta":%s}\n' \
          "$b" "$n" "$gb" "$(json_escape "did not start: $(tail -c 300 "$DATA/$b/out.log" 2>/dev/null "$DATA/kafka.log" 2>/dev/null | tr '\n' ' ')")" \
          "$(json_escape "$CFG")" "$META" >> "$OUT"
        echo "  start failed"; stop_broker; continue
      fi
      # warm-up (not recorded)
      env KAFKA=$([ "$b" = redpanda ] && echo 127.0.0.1:29092 || echo 127.0.0.1:19092) RSTRATIX_URL=127.0.0.1:7420 N=30000 \
        taskset -c "$CLIENT_CPUS" timeout 120 "$BB" "$b" events throughput > /dev/null 2>&1
      for size in $SIZES; do
        for w in $WORKLOADS; do
          for r in $(seq 1 "$RUNS"); do run_one "$b" "$w" "$size" "$n" "$gb" "$r"; done
        done
      done
      stop_broker
    done
  done
done
