#!/usr/bin/env bash
# Brokers with three copies on three machines, one after the other, driven from a fourth.
#
#   bench/matrix/run_cluster.sh <out.jsonl> NODES="10.0.0.1 10.0.0.2 10.0.0.3" \
#       BROKERS="rstratix rstratix-mem kafka kafka-mem redpanda rabbitmq nats-js nats-js-mem" \
#       WORKLOADS="events jobs" SIZES="256 4096" MODES="throughput latency" RUNS=3 N=1000000 R=10000 T=10
#
# Runs on the client machine; needs ssh with sudo to every node. On the nodes: a disk mounted
# at /data, /opt/rstratixd, /opt/kafka, /opt/nats-server, redpanda, docker with $RABBIT_IMAGE.
#
# Classes ("durability" in the result). A confirmed message is
#   majority-disk    flushed to disk on a majority: rstratix (default), redpanda (default), rabbitmq
#                    quorum queues, kafka with log.flush.interval.messages=1, nats-js with sync_interval always
#   majority-memory  in the memory of a majority, flushed later: kafka, nats-js (their defaults),
#                    rstratix-mem (replication_fsync = false)
# Every broker starts with an empty disk directory. The processor time of all three nodes
# (whole machine, from /proc/stat) and of the client machine is recorded with each run.
set -u
OUT=${1:?usage: run_cluster.sh <out.jsonl> NODES="a b c" [VAR=value ...]}
shift
for kv in "$@"; do export "$kv"; done
read -r -a NODE <<< "${NODES:?NODES=\"a b c\"}"
BROKERS=${BROKERS:-"rstratix rstratix-mem kafka kafka-mem redpanda rabbitmq nats-js nats-js-mem"}
WORKLOADS=${WORKLOADS:-"events jobs"}
SIZES=${SIZES:-"256 4096"}
MODES=${MODES:-"throughput latency"}
RUNS=${RUNS:-3}
N=${N:-1000000}
export R=${R:-10000} T=${T:-10} RF=3
BB=${BB:-build-compare/brokerbench}
RABBIT_IMAGE=${RABBIT_IMAGE:-rabbitmq:4}
LOGS=${LOGS:-/tmp/run_cluster}
mkdir -p "$LOGS"

on() { ssh -o LogLevel=ERROR -o StrictHostKeyChecking=accept-new "$1" "sudo bash -s" <<< "$2"; }
all() { for i in 0 1 2; do on "${NODE[$i]}" "ID=$((i + 1)) IP=${NODE[$i]} A=${NODE[0]} B=${NODE[1]} C=${NODE[2]}; $1" & done; wait; }
port_up() {  # port seconds
  for n in "${NODE[@]}"; do
    for _ in $(seq $(($2 * 5))); do (exec 3<>"/dev/tcp/$n/$1") 2>/dev/null && continue 2; sleep 0.2; done
    echo "port $1 of $n does not answer" >&2
    return 1
  done
}
stop_all() { all 'systemctl stop bench 2>/dev/null; docker rm -f bench >/dev/null 2>&1; systemctl reset-failed bench 2>/dev/null; rm -rf /data/bench /data/bench.log; sync; fstrim /data 2>/dev/null; echo 3 > /proc/sys/vm/drop_caches; mkdir -p /data/bench'; }
unit='systemd-run -q --unit=bench -p LimitNOFILE=1000000 -p StandardOutput=append:/data/bench.log -p StandardError=append:/data/bench.log'

start() {
  case $1 in
    rstratix|rstratix-mem)
      local f=true; DUR=majority-disk
      [ "$1" = rstratix-mem ] && f=false DUR=majority-memory
      CFG="standard profile, replication_fsync=$f, auth off"
      all "$unit /opt/rstratixd --profile=standard --data_dir=/data/bench --tcp_host=0.0.0.0 --tcp_port=7420 --auth_required=false --allow_unauthenticated_exposure=true --cluster_secret=benchmark-only-not-a-secret --replication_id=\$ID --replication_port=7490 \
        --replication_peers=1=\$A:7490,2=\$B:7490,3=\$C:7490 --replication_clients=1=\$A:7420,2=\$B:7420,3=\$C:7420 --replication_fsync=$f"
      port_up 7420 30 && sleep 5 ;;
    kafka|kafka-mem)
      local f=log.flush.interval.messages=1; DUR=majority-disk
      [ "$1" = kafka-mem ] && f= DUR=majority-memory
      CFG="KRaft, 3 combined nodes, heap 1g, acks=all, min.insync.replicas=2, ${f:-never flushed by the broker (default)}"
      all "cat > /data/kafka.properties <<P
process.roles=broker,controller
node.id=\$ID
controller.quorum.voters=1@\$A:9093,2@\$B:9093,3@\$C:9093
listeners=PLAINTEXT://\$IP:9092,CONTROLLER://\$IP:9093
advertised.listeners=PLAINTEXT://\$IP:9092
controller.listener.names=CONTROLLER
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
log.dirs=/data/bench/kafka
offsets.topic.replication.factor=3
transaction.state.log.replication.factor=3
message.max.bytes=2097152
replica.fetch.max.bytes=2097152
$f
P
        /opt/kafka/bin/kafka-storage.sh format -t MkU3OEVBNTcwNTJENDM2Qk -c /data/kafka.properties > /data/bench.log 2>&1
        $unit --setenv=KAFKA_HEAP_OPTS='-Xms1g -Xmx1g' --setenv=LOG_DIR=/data/bench/logs /opt/kafka/bin/kafka-server-start.sh /data/kafka.properties"
      port_up 9092 60 && sleep 10 ;;
    redpanda)
      DUR=majority-disk
      CFG="production mode, --smp 2 --memory 5G, acks=all, write caching off (default)"
      all "mkdir -p /data/bench/data; cat > /data/bench/redpanda.yaml <<P
redpanda:
  data_directory: /data/bench/data
  empty_seed_starts_cluster: false
  seed_servers: [{host: {address: \$A, port: 33145}}, {host: {address: \$B, port: 33145}}, {host: {address: \$C, port: 33145}}]
  rpc_server: {address: \$IP, port: 33145}
  advertised_rpc_api: {address: \$IP, port: 33145}
  kafka_api: [{address: \$IP, port: 9092}]
  advertised_kafka_api: [{address: \$IP, port: 9092}]
  admin: [{address: 127.0.0.1, port: 9644}]
  developer_mode: false
P
        printf 'kafka_batch_max_bytes: 2097152\ninternal_topic_replication_factor: 3\n' > /data/bench/.bootstrap.yaml
        $unit \$(command -v redpanda || echo /opt/redpanda/bin/redpanda) --redpanda-cfg /data/bench/redpanda.yaml --smp 2 --memory 5G --reserve-memory 0M --unsafe-bypass-fsync=false"
      port_up 9092 60 && sleep 10 ;;
    nats-js|nats-js-mem)
      local s='sync_interval: always'; DUR=majority-disk
      [ "$1" = nats-js-mem ] && s= DUR=majority-memory
      CFG="JetStream file store, 3 replicas, ${s:-sync_interval 2 min (default)}"
      all "cat > /data/nats.conf <<P
port: 4222
server_name: n\$ID
max_payload: 2097152
jetstream { store_dir: \"/data/bench\"
$s }
cluster { name: bench, port: 6222, routes: [nats://\$A:6222, nats://\$B:6222, nats://\$C:6222] }
P
        $unit --setenv=GOMEMLIMIT=6GiB /opt/nats-server -c /data/nats.conf"
      port_up 4222 30 && sleep 8 ;;
    rabbitmq)
      DUR=majority-disk
      CFG="$RABBIT_IMAGE, quorum queues of 3, persistent messages, publisher confirms, client on the leader's node"
      all "printf 'loopback_users = none\ndisk_free_limit.absolute = 1GB\ncluster_formation.peer_discovery_backend = classic_config\ncluster_formation.classic_config.nodes.1 = rabbit@bench1\ncluster_formation.classic_config.nodes.2 = rabbit@bench2\ncluster_formation.classic_config.nodes.3 = rabbit@bench3\n' > /data/bench/rabbitmq.conf
        mkdir -p /data/bench/lib; chown -R 999:999 /data/bench
        docker run -d --name bench --network host --hostname bench\$ID --add-host bench1:\$A --add-host bench2:\$B --add-host bench3:\$C --ulimit nofile=1000000 \
          -e RABBITMQ_ERLANG_COOKIE=benchbenchbench -e RABBITMQ_NODENAME=rabbit@bench\$ID -v /data/bench/lib:/var/lib/rabbitmq -v /data/bench/rabbitmq.conf:/etc/rabbitmq/conf.d/99-bench.conf $RABBIT_IMAGE > /dev/null"
      port_up 5672 120 && sleep 15 && [ "$(on "${NODE[0]}" 'docker exec bench rabbitmqctl -q cluster_status --formatter json' | grep -o 'rabbit@bench[123]' | sort -u | wc -l)" = 3 ] ;;
    *) echo "unknown broker $1" >&2; return 1 ;;
  esac
}

name() { case $1 in rstratix-*) echo rstratix ;; kafka*) echo kafka ;; nats-js*) echo nats-js ;; *) echo "$1" ;; esac; }
bench() {  # broker workload mode
  local b; b=$(name "$1")
  KAFKA="${NODE[0]}:9092,${NODE[1]}:9092,${NODE[2]}:9092" NATS="nats://${NODE[0]}:4222" RABBITMQ="${NODE[0]}:5672" RSTRATIX_URL="${NODE[0]}:7420" \
    timeout 300 "$BB" "$b" "$2" "$3"
}
busy() { awk '/^cpu /{print ($2+$3+$4+$7+$8+$9)/100}' /proc/stat; }  # seconds of all processors, without waiting for the disk
nodes_busy() { for n in "${NODE[@]}"; do on "$n" "$(declare -f busy); busy"; done | paste -sd' '; }

for b in $BROKERS; do
  echo "== $b $(date +%T)"
  stop_all
  if ! start "$b"; then
    printf '{"broker":"%s","status":"failed","reason":"the cluster did not start"}\n' "$b" >> "$OUT"
    continue
  fi
  N=50000 bench "$b" events throughput > "$LOGS/$b-warm-up.txt" 2>&1
  N=50000 bench "$b" jobs throughput >> "$LOGS/$b-warm-up.txt" 2>&1
  for size in $SIZES; do
    for w in $WORKLOADS; do
      for mode in $MODES; do
        # fewer large messages (the same for every broker); Kafka that flushes every message is very slow
        n=$N
        [ "$size" -gt 2048 ] && n=$((N * 2048 / size))
        [ "$b" = kafka ] && n=$((n / 10))
        for r in $(seq "$RUNS"); do
          read -r a1 a2 a3 < <(nodes_busy); c0=$(busy)
          SIZE=$size N=$n bench "$b" "$w" "$mode" > "$LOGS/last.txt" 2>&1
          rc=$?
          c1=$(busy); read -r b1 b2 b3 < <(nodes_busy)
          res=$(grep -m1 '^RESULT ' "$LOGS/last.txt" | cut -c8-)
          st=ok; why=
          [ -z "$res" ] && res=null st=failed why="exit $rc: $(tail -c 200 "$LOGS/last.txt" | tr -d '"\\' | tr '\n\t' '  ')"
          [[ $res == *'"complete":false'* ]] && st=incomplete
          printf '{"broker":"%s","workload":"%s","mode":"%s","payload_bytes":%s,"run":%s,"status":"%s","reason":"%s","durability":"%s","broker_config":"%s","node_cpu_s":[%s],"client_cpu_s":%s,"result":%s}\n' \
            "$b" "$w" "$mode" "$size" "$r" "$st" "$why" "$DUR" "$CFG" \
            "$(awk "BEGIN{printf \"%.2f,%.2f,%.2f\", $b1-$a1, $b2-$a2, $b3-$a3}")" "$(awk "BEGIN{printf \"%.2f\", $c1-$c0}")" "$res" >> "$OUT"
          echo "  $b $w $mode ${size}B run $r: $st $(grep -o '"end_to_end_rate_per_s":[0-9.e+E]*' <<< "$res" | cut -d: -f2) $why"
        done
      done
    done
  done
done
stop_all
