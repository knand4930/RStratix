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
#       BROKERS="rstratix rstratix-sync kafka nats-js nats-core redpanda rabbitmq pulsar" CPUS="1 2 4 8" RAMS="4" \
#       WORKLOADS="events jobs" SIZES="256" RUNS=3 N=300000 MODES="throughput latency" R=20000 T=8
#
# MODES: throughput (as fast as each client goes) and latency (R messages/s for T seconds, the
# same rate for every broker; delivery latency is in the result).
#
# Durability classes (recorded per run in "durability"; reports keep them apart):
#   ack-then-fsync<=50ms  RStratix (fsync interval 50 ms, its default), Kafka
#                         (log.flush.interval.ms=50 and log.flush.scheduler.interval.ms=50:
#                         without the second one Kafka never flushes on time), NATS JetStream (sync_interval 50ms)
#   fsync-before-ack      rstratix-sync (fsync=always), Redpanda (default), RabbitMQ quorum
#                         queues (default), Pulsar (journalSyncData=true; standalone's
#                         default false would never fsync the journal)
#   ack-no-fsync          rstratix-nosync (fsync=never), kafka-nosync (Kafka's defaults): the
#                         system writes the data when it likes; a power failure loses it
#   memory                NATS core (no persistence)
# RStratix options: RSX_SHARDS (shards of the queue), RSX_LINGER_US (how long its client lets
# messages and acknowledgements wait for others, like the 2 ms of the Kafka and Pulsar clients).
# Every non-default setting is recorded in the run's "broker_config" field. Failed starts
# and runs are recorded, never skipped. P and C (producers, consumers) pass through to
# brokerbench and are recorded.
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
MODES=${MODES:-throughput}
export R=${R:-10000} T=${T:-5}
N=${N:-300000}
CLIENT_CPUS=${CLIENT_CPUS:-"10-17"}
DATA=${DATA:-/var/tmp/rsx-matrix}
BB=${BB:-$ROOT/build-compare/brokerbench}
RSXD=${RSXD:-$ROOT/build-pkg/rstratixd}
KAFKA_HOME=${KAFKA_HOME:-$ROOT/.deps/compare/kafka_2.13-4.4.0}
KAFKA_PROPS=${KAFKA_PROPS:-$ROOT/build/compare/server.properties}
KAFKA_DATA=${KAFKA_DATA:-$ROOT/build/compare/kafka-data}  # formatted KRaft storage
NATS_BIN=${NATS_BIN:-$ROOT/.deps/compare/nats-server-v2.15.3-linux-amd64/nats-server}
PULSAR_HOME=${PULSAR_HOME:-$ROOT/.deps/compare/apache-pulsar-5.0.1}
RABBIT_SBIN=${RABBIT_SBIN:-$(ls -d /usr/lib/rabbitmq/lib/rabbitmq_server-*/sbin 2>/dev/null | tail -1)}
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
  printf '{"git_commit":"%s","kernel":"%s","cpu_model":"%s","ram_total_gib":%s,"disk":"%s","filesystem":"%s","governor":"%s","compiler":"%s","rstratix_build":"Release, jemalloc=%s","rstratixd_sha256":"%s","kafka":"4.4.0","nats":"2.15.3","redpanda":"%s","rabbitmq":"%s","pulsar":"5.0.1","pulsar_client_cpp":"4.2.0","rabbitmq_c":"0.15.0","network":"loopback","os":"%s"}' \
    "$commit" "$kernel" "$cpu" "$(free -g | awk '/Mem:/{print $2}')" "$disk" "$fs" \
    "$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null)" "$compiler" \
    "$(ldd "$RSXD" | grep -q jemalloc && echo yes || echo no)" "$(sha256sum "$RSXD" | cut -c1-16)" "$(redpanda --version 2>/dev/null | cut -d' ' -f1)" \
    "$(dpkg-query -W -f '${Version}' rabbitmq-server 2>/dev/null)" "$(. /etc/os-release && echo "$PRETTY_NAME")"
}
META=$(meta)

cpuset() { [ "$1" -le 1 ] && echo 0 || echo "0-$(($1 - 1))"; }

UNIT=""
BPID=""
CFG=""
DUR=""
# start_broker <broker> <cpus> <ram_gb>: sets BPID, UNIT, CFG; returns non-zero on failure
start_broker() {
  local b=$1 n=$2 gb=$3 dir="$DATA/$1" mb=$(($3 * 1024)) cs
  cs=$(cpuset "$n")
  UNIT="rsxbench-$b-$n-$gb-$$"
  rm -rf "$dir" && mkdir -p "$dir"
  local run=(systemd-run --user --scope -q --unit="$UNIT" -p MemoryMax="${gb}G" -p MemorySwapMax=0 taskset -c "$cs")
  # A process already on the broker's port (e.g. an installed system service) would be
  # measured instead of the confined instance: refuse and record the reason.
  local port
  # RStratix uses 17420, not 7420: an installed RStratix service may hold the default port
  case $b in rstratix|rstratix-*sync) port=17420 ;; kafka|kafka-nosync) port=19092 ;; nats-*) port=4222 ;; redpanda) port=29092 ;; rabbitmq) port=5772 ;; pulsar) port=26650 ;; esac
  if (exec 3<>/dev/tcp/127.0.0.1/"$port") 2>/dev/null; then
    CFG="port $port already in use by another process"
    echo "port $port already in use by another process (not started)" > "$dir/out.log"
    return 1
  fi
  case $b in
    rstratix|rstratix-*sync)
      local fs=interval
      DUR='ack-then-fsync<=50ms'
      [ "$b" = rstratix-sync ] && fs=always && DUR=fsync-before-ack
      [ "$b" = rstratix-nosync ] && fs=never && DUR=ack-no-fsync
      CFG="standard profile, fsync=$fs$([ $fs = interval ] && echo ' (50 ms)'), auth off, shards=$RSX_SHARDS, client linger ${RSX_LINGER_US:-0} us"
      "${run[@]}" "$RSXD" --profile=standard --fsync=$fs --data_dir="$dir" --tcp_port=17420 --http_port=17480 --auth_required=false --log_stderr=false \
        > "$dir/out.log" 2>&1 &
      wait_port 17420 ;;
    kafka|kafka-nosync)
      local heap=$((mb / 2 < 1024 ? mb / 2 : 1024))
      local flush=(--override log.flush.interval.ms=50 --override log.flush.scheduler.interval.ms=50) how='flushed every 50 ms'
      DUR='ack-then-fsync<=50ms'
      [ "$b" = kafka-nosync ] && flush=() how='never flushed on time (default)' && DUR=ack-no-fsync
      CFG="KRaft single node, heap ${heap}m, ActiveProcessorCount=$n, $how, message.max.bytes=2097152, producer acks=all"
      rm -rf "$dir"
      (cd "$ROOT/build/compare" && KAFKA_HEAP_OPTS="-Xms${heap}m -Xmx${heap}m" KAFKA_OPTS="-XX:ActiveProcessorCount=$n" \
        "${run[@]}" "$KAFKA_HOME/bin/kafka-server-start.sh" "$KAFKA_PROPS" "${flush[@]}" --override message.max.bytes=2097152 > "$DATA/kafka.log" 2>&1 &)
      wait_port 19092 60 || return 1
      [ "$b" = kafka-nosync ] || sleep 32 ;;  # Kafka's flush schedule starts 30 s after the broker
    nats-js|nats-core)
      local lim=$((mb * 85 / 100))
      DUR=$([ "$b" = nats-js ] && echo 'ack-then-fsync<=50ms' || echo memory)
      CFG="GOMEMLIMIT ${lim}MiB$([ "$b" = nats-js ] && echo ', JetStream file store, sync_interval 50ms')"
      printf 'port: 4222\nhost: 127.0.0.1\njetstream { store_dir: "%s", sync_interval: "50ms" }\n' "$dir" > "$DATA/nats.conf"
      GOMEMLIMIT="${lim}MiB" "${run[@]}" "$NATS_BIN" -c "$DATA/nats.conf" > "$dir/out.log" 2>&1 &
      wait_port 4222 ;;
    redpanda)
      local mem=$((mb * 80 / 100))
      DUR=fsync-before-ack
      CFG="own instance (production mode: fsync on), --smp $n --memory ${mem}M --reserve-memory 0M, kafka_batch_max_bytes=2097152"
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
      # cluster properties read at first start: allow 1 MiB payloads (default batch limit is 1 MiB)
      printf 'kafka_batch_max_bytes: 2097152\n' > "$dir/.bootstrap.yaml"
      "${run[@]}" redpanda --redpanda-cfg "$dir/redpanda.yaml" --smp "$n" --memory "${mem}M" --reserve-memory 0M \
        --overprovisioned --unsafe-bypass-fsync=false > "$dir/out.log" 2>&1 &
      wait_port 29092 60 ;;
    rabbitmq)
      DUR=fsync-before-ack
      CFG="own node, quorum queues, persistent messages, publisher confirms, Erlang schedulers +S $n:$n, memory ${mb}MB"
      mkdir -p "$dir/home"
      printf 'listeners.tcp.default = 5772\nloopback_users = none\ntotal_memory_available_override_value = %sMB\ndisk_free_limit.absolute = 1GB\n' "$mb" > "$dir/rabbitmq.conf"
      echo '[].' > "$dir/enabled_plugins"
      HOME="$dir/home" RABBITMQ_NODENAME=rsxbench@localhost RABBITMQ_DIST_PORT=35772 RABBITMQ_BASE="$dir" RABBITMQ_MNESIA_BASE="$dir/mnesia" \
        RABBITMQ_LOG_BASE="$dir/log" RABBITMQ_CONFIG_FILE="$dir/rabbitmq.conf" RABBITMQ_ENABLED_PLUGINS_FILE="$dir/enabled_plugins" \
        RABBITMQ_PID_FILE="$dir/pid" RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS="+S $n:$n" \
        "${run[@]}" "$RABBIT_SBIN/rabbitmq-server" > "$dir/out.log" 2>&1 &
      wait_port 5772 90 ;;
    pulsar)
      local heap=$((mb / 2 < 1024 ? mb / 2 : 1024)) direct=$((mb / 4 < 1024 ? mb / 4 : 1024))
      DUR=fsync-before-ack
      CFG="standalone, journalSyncData=true, heap ${heap}m, direct ${direct}m, ActiveProcessorCount=$n, no functions worker or stream storage"
      sed -e 's/^brokerServicePort=.*/brokerServicePort=26650/' -e 's/^webServicePort=.*/webServicePort=28080/' \
        -e 's/^journalSyncData=.*/journalSyncData=true/' -e 's/^bindAddress=.*/bindAddress=127.0.0.1/' \
        -e 's/^advertisedAddress=.*/advertisedAddress=127.0.0.1/' "$PULSAR_HOME/conf/standalone.conf" > "$dir/standalone.conf"
      (cd "$dir" && PULSAR_STANDALONE_CONF="$dir/standalone.conf" PULSAR_LOG_DIR="$dir/logs" \
        PULSAR_MEM="-Xms${heap}m -Xmx${heap}m -XX:MaxDirectMemorySize=${direct}m" PULSAR_EXTRA_OPTS="-XX:ActiveProcessorCount=$n" \
        "${run[@]}" "$PULSAR_HOME/bin/pulsar" standalone --no-functions-worker --no-stream-storage \
        --bookkeeper-dir "$dir/bookkeeper" --metadata-dir "$dir/metadata" > "$dir/out.log" 2>&1 &)
      wait_port 26650 180 && wait_http 28080 /admin/v2/namespaces/public/default 120 ;;  # standalone creates public/default after it starts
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

wait_http() {  # Pulsar opens its port before it can serve topics
  for _ in $(seq 1 $(($3 * 2))); do
    curl -sf "http://127.0.0.1:$1$2" > /dev/null 2>&1 && return 0
    sleep 0.5
  done
  return 1
}

bench_env() {  # broker addresses for brokerbench
  local k=127.0.0.1:19092
  [ "$1" = redpanda ] && k=127.0.0.1:29092
  echo KAFKA=$k NATS=nats://127.0.0.1:4222 RSTRATIX_URL=127.0.0.1:17420 RABBITMQ=127.0.0.1:5772 PULSAR=pulsar://127.0.0.1:26650
}
bb_name() { case $1 in rstratix-*) echo rstratix ;; kafka-*) echo kafka ;; *) echo "$1" ;; esac; }

stop_broker() {
  systemctl --user stop "$UNIT.scope" 2>/dev/null
  sleep 1
}

cg() { echo "/sys/fs/cgroup$(systemctl --user show -p ControlGroup --value "$UNIT.scope" 2>/dev/null)"; }
cg_cpu_us() { awk '/^usage_usec/{print $2}' "$(cg)/cpu.stat" 2>/dev/null || echo 0; }
cg_stat() { awk -v k="$1" '$1==k{print $2}' "$(cg)/memory.stat" 2>/dev/null || echo 0; }
cg_oom() { awk '/^oom_kill/{print $2}' "$(cg)/memory.events" 2>/dev/null || echo 0; }
cg_throttled() { awk '/^nr_throttled/{print $2}' "$(cg)/cpu.stat" 2>/dev/null || echo 0; }
cg_swap() { cat "$(cg)/memory.swap.current" 2>/dev/null || echo 0; }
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

# run_one <broker> <workload> <size> <cpus> <ram> <run#> <mode>
run_one() {
  local b=$1 w=$2 size=$3 n=$4 gb=$5 r=$6 mode=$7 out res
  if [ "$b" = nats-core ] && [ "$w" = jobs ]; then
    printf '{"broker":"%s","workload":"%s","cpus":%s,"ram_gb":%s,"payload_bytes":%s,"run":%s,"status":"unsupported","reason":"core NATS has no persistent work queue","meta":%s}\n' \
      "$b" "$w" "$n" "$gb" "$size" "$r" "$META" >> "$OUT"
    return
  fi
  local msgs=$N
  [ "$size" -gt 4096 ] && msgs=$((N * 4096 / size)) && [ $msgs -lt 2000 ] && msgs=2000
  local c0 io0 d0 l0 oom0 thr0 t0 t1 peak=0 anon_peak=0 file_peak=0 swap_peak=0
  c0=$(cg_cpu_us); read -r rb0 wb0 < <(proc_io); d0=$(dev_ios); l0=$(lo_bytes); oom0=$(cg_oom); thr0=$(cg_throttled); t0=$(date +%s.%N)
  env $(bench_env "$b") N=$msgs SIZE="$size" RSX_SHARDS="$RSX_SHARDS" \
    taskset -c "$CLIENT_CPUS" timeout 300 "$BB" "$(bb_name "$b")" "$w" "$mode" > "$DATA/bench.out" 2>&1 &
  local bp=$!
  while kill -0 $bp 2>/dev/null; do
    local cur a f s
    cur=$(cat "$(cg)/memory.current" 2>/dev/null || echo 0); a=$(cg_stat anon); f=$(cg_stat file)
    [ "${cur:-0}" -gt "$peak" ] && peak=$cur
    [ "${a:-0}" -gt "$anon_peak" ] && anon_peak=$a
    [ "${f:-0}" -gt "$file_peak" ] && file_peak=$f
    s=$(cg_swap); [ "${s:-0}" -gt "$swap_peak" ] && swap_peak=$s
    sleep 0.1
  done
  wait $bp
  local rc=$?
  t1=$(date +%s.%N)
  local c1 d1 l1 oom1
  c1=$(cg_cpu_us); read -r rb1 wb1 < <(proc_io); d1=$(dev_ios); l1=$(lo_bytes); oom1=$(cg_oom)
  local thr1; thr1=$(cg_throttled)
  res=$(grep -m1 '^RESULT ' "$DATA/bench.out" | cut -c8-)
  local status=ok reason=""
  if [ -z "$res" ]; then status=failed; reason=$(tail -c 300 "$DATA/bench.out" | tr '\n"\\' '   '); res='{}'; fi
  [ $((oom1 - oom0)) -gt 0 ] && status=failed && reason="broker OOM-killed under ${gb}G"
  [ "$status" = ok ] && echo "$res" | grep -q '"complete":false' && status=incomplete
  printf '{"broker":"%s","workload":"%s","mode":"%s","cpus":%s,"cpuset":"%s","ram_gb":%s,"payload_bytes":%s,"run":%s,"status":"%s","reason":%s,"wall_s":%s,"broker_cpu_s":%s,"mem_peak_bytes":%s,"anon_peak_bytes":%s,"page_cache_peak_bytes":%s,"oom_kills":%s,"disk_read_bytes":%s,"disk_write_bytes":%s,"device_ios":%s,"loopback_bytes":%s,"cpu_throttled_periods":%s,"swap_peak_bytes":%s,"durability":"%s","producers":"%s","consumers":"%s","broker_config":%s,"client_cpus":"%s","result":%s,"meta":%s}\n' \
    "$b" "$w" "$mode" "$n" "$(cpuset "$n")" "$gb" "$size" "$r" "$status" "$(json_escape "$reason")" \
    "$(awk -v a="$t0" -v b="$t1" 'BEGIN{printf "%.6f", b-a}')" "$(awk -v a="$c0" -v b="$c1" 'BEGIN{printf "%.6f", (b-a)/1e6}')" "$peak" "$anon_peak" "$file_peak" "$((oom1 - oom0))" \
    "$((rb1 - rb0))" "$((wb1 - wb0))" "$((d1 - d0))" "$((l1 - l0))" "$((thr1 - thr0))" "$swap_peak" "$DUR" "${P:-default}" "${C:-default}" \
    "$(json_escape "$CFG")" "$CLIENT_CPUS" "$res" "$META" >> "$OUT"
  echo "  $b $w $mode ${size}B cpus=$n ram=${gb}G run $r: $status $(echo "$res" | grep -o '"end_to_end_rate_per_s":[0-9.e+E]*' | cut -d: -f2)"
}

for b in $BROKERS; do
  for gb in $RAMS; do
    for n in $CPUS; do
      echo "== $b cpus=$n ram=${gb}G $(date +%T)"
      if ! start_broker "$b" "$n" "$gb"; then
        printf '{"broker":"%s","cpus":%s,"ram_gb":%s,"status":"failed","reason":%s,"broker_config":%s,"meta":%s}\n' \
          "$b" "$n" "$gb" "$(json_escape "did not start: $(tail -c 300 "$DATA/$b/out.log" 2>/dev/null "$DATA/kafka.log" 2>/dev/null | tr '\n' ' ')")" \
          "$(json_escape "$CFG")" "$META" >> "$OUT"
        echo "  $b start failed cpus=$n ram=${gb}G"; stop_broker; continue
      fi
      # warm-up (not recorded)
      env $(bench_env "$b") N=30000 taskset -c "$CLIENT_CPUS" timeout 120 "$BB" "$(bb_name "$b")" events throughput > /dev/null 2>&1
      for size in $SIZES; do
        for w in $WORKLOADS; do
          for mode in $MODES; do
            for r in $(seq 1 "$RUNS"); do run_one "$b" "$w" "$size" "$n" "$gb" "$r" "$mode"; done
          done
        done
      done
      stop_broker
    done
  done
done
