#!/bin/sh
# Checks the Kafka listener with the original Kafka command-line tools, as external test
# clients. Nothing of Kafka is needed to build or run RStratix.
#
#   KAFKA_HOME=/opt/kafka tools/kafka-interop.sh [path/to/rstratixd]
#
# Starts its own server on a temporary data directory and stops it at the end.
# Needs Java. PORT chooses the first of six free ports (default 21092).
set -u
: "${KAFKA_HOME:?set KAFKA_HOME to an unpacked Kafka distribution}"
K=$KAFKA_HOME/bin
D=${1:-build/rstratixd}
PORT=${PORT:-21092}
B=127.0.0.1:$PORT
T=$(mktemp -d)
FAILS=$T/fails
: >"$FAILS"
export KAFKA_HEAP_OPTS="${KAFKA_HEAP_OPTS:--Xmx256m}" LOG_DIR="$T/kafka-logs"

"$D" --data_dir="$T/data" --tcp_port=$((PORT + 1)) --http_port=$((PORT + 2)) --kafka_port="$PORT" \
  --auth_required=false --allow_unauthenticated_exposure=true >"$T/server.log" 2>&1 &
SRV=$!
SRV2=
trap 'kill $SRV $SRV2 2>/dev/null; wait $SRV $SRV2 2>/dev/null; rm -rf "$T"' EXIT
i=0
until grep -q 'Kafka protocol listening' "$T/server.log" 2>/dev/null; do
  i=$((i + 1))
  if [ $i -gt 100 ] || ! kill -0 $SRV 2>/dev/null; then
    echo "server did not start:"
    tail -20 "$T/server.log"
    exit 1
  fi
  sleep 0.1
done

# check <name> <expected> <actual>
check() {
  if [ "$2" = "$3" ]; then
    echo "ok    $1"
  else
    echo "FAIL  $1"
    printf '      expected: %s\n      got:      %s\n' "$2" "$3" | head -c 1500
    echo "$1" >>"$FAILS"
  fi
}
has() { # <name> <text> <file>
  if grep -q -- "$2" "$3"; then check "$1" yes yes; else check "$1" "a line with $2" "$(tail -8 "$3")"; fi
}
topics() { "$K/kafka-topics.sh" --bootstrap-server "$B" "$@" 2>&1; }

topics --create --topic plain --partitions 3 >"$T/create"
has "create a topic" 'Created topic plain' "$T/create"

codec() {
  c=$1
  topics --create --topic "c-$c" --partitions 1 >/dev/null
  seq 1 5000 | sed "s/^/$c-value-/" >"$T/in.$c"
  "$K/kafka-console-producer.sh" --bootstrap-server "$B" --topic "c-$c" --compression-codec "$c" <"$T/in.$c" >"$T/p.$c" 2>&1
  "$K/kafka-console-consumer.sh" --bootstrap-server "$B" --topic "c-$c" --from-beginning --max-messages 5000 --timeout-ms 20000 >"$T/out.$c" 2>"$T/e.$c"
  check "produce and consume 5000 records, $c" "$(cksum <"$T/in.$c")" "$(cksum <"$T/out.$c")"
}
admin() {
  topics --describe --topic plain >"$T/describe"
  has "describe a topic" 'PartitionCount: 3' "$T/describe"
  topics --alter --topic plain --partitions 5 >/dev/null
  topics --describe --topic plain >"$T/describe5"
  has "add partitions" 'PartitionCount: 5' "$T/describe5"
  topics --create --topic short --config retention.ms=60000 >/dev/null
  "$K/kafka-configs.sh" --bootstrap-server "$B" --describe --topic short >"$T/configs" 2>&1
  has "topic settings" 'retention.ms=60000' "$T/configs"
  topics --create --topic doomed >/dev/null
  topics --delete --topic doomed >/dev/null
  check "delete a topic" "" "$(topics --list | grep doomed)"
  "$K/kafka-broker-api-versions.sh" --bootstrap-server "$B" >"$T/apis" 2>&1
  has "list API versions" 'Produce(0): 0 to 8' "$T/apis"
}
group() {
  topics --create --topic grouped --partitions 4 >/dev/null
  # 20,000 records with idempotence, read by two members of one group
  "$K/kafka-producer-perf-test.sh" --topic grouped --num-records 20000 --record-size 100 --throughput -1 \
    --producer-props bootstrap.servers="$B" enable.idempotence=true acks=all >"$T/perf" 2>&1
  has "idempotent producer, 20000 records" '20000 records sent' "$T/perf"
  for m in 1 2; do
    "$K/kafka-console-consumer.sh" --bootstrap-server "$B" --topic grouped --group g1 --from-beginning --timeout-ms 8000 >"$T/m$m" 2>/dev/null &
    eval "M$m=\$!"
  done
  wait $M1 $M2
  check "two group members read every record once" 20000 "$(cat "$T/m1" "$T/m2" | wc -l | tr -d ' ')"
  "$K/kafka-consumer-groups.sh" --bootstrap-server "$B" --describe --group g1 >"$T/lag" 2>&1
  check "committed offsets add up" 20000 "$(awk '$1 == "g1" {s += $4} END {print s + 0}' "$T/lag")"
  "$K/kafka-consumer-groups.sh" --bootstrap-server "$B" --list >"$T/groups" 2>&1
  has "list groups" '^g1$' "$T/groups"
  "$K/kafka-consumer-groups.sh" --bootstrap-server "$B" --group g1 --topic grouped --reset-offsets --to-earliest --execute >"$T/reset" 2>&1
  "$K/kafka-consumer-groups.sh" --bootstrap-server "$B" --describe --group g1 >"$T/lag" 2>&1
  check "reset offsets" 0 "$(awk '$1 == "g1" {s += $4} END {print s + 0}' "$T/lag")"
  "$K/kafka-consumer-groups.sh" --bootstrap-server "$B" --delete --group g1 >"$T/delete" 2>&1
  has "delete a group" 'successful' "$T/delete"
}
txn() {
  topics --create --topic tx --partitions 2 >/dev/null
  "$K/kafka-producer-perf-test.sh" --topic tx --num-records 5000 --record-size 100 --throughput -1 \
    --producer-props bootstrap.servers="$B" --transactional-id t1 --transaction-duration-ms 50 >"$T/txperf" 2>&1
  has "transactional producer, 5000 records" '5000 records sent' "$T/txperf"
  "$K/kafka-console-consumer.sh" --bootstrap-server "$B" --topic tx --from-beginning --isolation-level read_committed \
    --max-messages 5000 --timeout-ms 20000 >"$T/txout" 2>/dev/null
  check "read_committed consumer" 5000 "$(wc -l <"$T/txout" | tr -d ' ')"
}
# Logins: a second server that requires them
"$D" --data_dir="$T/data2" --tcp_port=$((PORT + 4)) --http_port=$((PORT + 5)) --kafka_port=$((PORT + 3)) \
  --auth_required=true --auth_scram_iterations=4096 >"$T/server2.log" 2>&1 &
SRV2=$!
i=0
until grep -q 'Kafka protocol listening' "$T/server2.log" 2>/dev/null || [ $i -gt 100 ]; do
  i=$((i + 1))
  sleep 0.1
done
curl -s -o "$T/user" -H "Authorization: Bearer $(head -1 "$T/data2/bootstrap.token")" -H 'Content-Type: application/json' \
  -d '{"username":"kay","password":"Interop-pass-1!","roles":["super_admin"]}' "http://127.0.0.1:$((PORT + 5))/api/v1/users"
login() { # <mechanism> <module> <password> <expected text> <name>
  cat >"$T/login.$5" <<EOF
security.protocol=SASL_PLAINTEXT
sasl.mechanism=$1
sasl.jaas.config=org.apache.kafka.common.security.$2 required username="kay" password="$3";
default.api.timeout.ms=8000
request.timeout.ms=5000
EOF
  "$K/kafka-topics.sh" --bootstrap-server "127.0.0.1:$((PORT + 3))" --command-config "$T/login.$5" --create --topic "l-$5" >"$T/l.$5" 2>&1
  has "login $5" "$4" "$T/l.$5"
}
login_pair() {
  login "$1" "$2" 'Interop-pass-1!' 'Created topic' "$1-right"
  login "$1" "$2" wrong 'authentication failed' "$1-wrong"
}
# Independent parts side by side.
P=""
login_pair PLAIN plain.PlainLoginModule & P="$P $!"
login_pair SCRAM-SHA-256 scram.ScramLoginModule & P="$P $!"
login_pair SCRAM-SHA-512 scram.ScramLoginModule & P="$P $!"
(codec none; codec gzip) & P="$P $!"
(codec snappy; codec lz4) & P="$P $!"
(codec zstd; txn) & P="$P $!"
admin & P="$P $!"
group & P="$P $!"
wait $P
if [ -s "$FAILS" ]; then
  echo "$(wc -l <"$FAILS" | tr -d ' ') check(s) failed; server log:"
  grep -iE 'warn|error' "$T/server.log" | tail -20
  exit 1
fi
echo "all checks passed"
