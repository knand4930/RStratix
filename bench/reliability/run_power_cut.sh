#!/usr/bin/env bash
# Power cuts on one machine: the server writes at full load to a device-mapper device; a
# copy-on-write snapshot of that device, taken without freezing the file system or flushing
# anything, holds what a power cut at that instant would have left. A second server is started
# on the snapshot and checked by rstratix-powertest.
#
#   bench/reliability/run_power_cut.sh [VAR=value ...]
#     BIN=build        directory of rstratixd and rstratix-powertest
#     FSYNC=always     always: nothing confirmed may be missing; interval: no gap, no disorder
#     ROUNDS=10  BYTES=200  SEGMENT=4194304 (small, so that many cuts hit a change of segment)
#     SHARDS=1         shards of the queue; 0: only the stream is written, so that one file is
#                      flushed at a time and its next part is written ahead
#     STRICT=          1: demand what fsync=always promises. With FSYNC=never this must fail:
#                      the control that shows the test can see a loss
#     WORK=/var/tmp/rstratix-powertest   needs 9 GB; PORT=18420 and the three ports after it
#
# Needs root (sudo) for losetup, dmsetup, mkfs.ext4 and mount. It only touches devices it
# creates itself, on two files in WORK. Exit code 0: every round passed.
set -u
for kv in "$@"; do export "${kv?}"; done
BIN=${BIN:-build} FSYNC=${FSYNC:-always} ROUNDS=${ROUNDS:-10} BYTES=${BYTES:-200} SEGMENT=${SEGMENT:-4194304} SHARDS=${SHARDS:-1}
WORK=${WORK:-/var/tmp/rstratix-powertest} PORT=${PORT:-18420}
STRICT=${STRICT:-$([ "$FSYNC" = always ] && echo 1 || echo 0)}
DEV=rsxpower-$$ SNAP=rsxpower-$$-cut
A=$WORK/live B=$WORK/cut
server="" load="" origin="" cow="" failed=0

cleanup() {
  [ -n "$load$server" ] && kill -9 $load $server 2>/dev/null
  wait 2>/dev/null
  sudo umount "$B" "$A" 2>/dev/null
  sudo dmsetup remove "$SNAP" 2>/dev/null
  sudo dmsetup remove "$DEV" 2>/dev/null
  [ -n "$origin" ] && sudo losetup -d "$origin"
  [ -n "$cow" ] && sudo losetup -d "$cow"
  rm -f "$WORK/disk.img" "$WORK/cow.img"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

start_server() {  # <directory> <port> <log>
  "$BIN/rstratixd" --profile=standard --auth_required=false --log_stderr=false --fsync="$FSYNC" --segment_bytes="$SEGMENT" \
    --tcp_port="$2" --http_port=$(($2 + 1)) --data_dir="$1" > "$3" 2>&1 &
  server=$!
}
await() { while [ ! -f "$1" ]; do kill -0 "$load" 2>/dev/null || { echo "the load stopped"; exit 1; }; sleep 0.01; done; }

mkdir -p "$A" "$B" || exit 1
fallocate -l 6G "$WORK/disk.img" && fallocate -l 3G "$WORK/cow.img" || exit 1
origin=$(sudo losetup -f --show "$WORK/disk.img") && cow=$(sudo losetup -f --show "$WORK/cow.img") || exit 1
sectors=$(sudo blockdev --getsz "$origin")

for round in $(seq "$ROUNDS"); do
  rm -f "$WORK"/confirmed*
  sudo dmsetup create "$DEV" --table "0 $sectors linear $origin 0" && sudo mkfs.ext4 -q -F "/dev/mapper/$DEV" &&
    sudo mount "/dev/mapper/$DEV" "$A" && sudo chown "$(id -u)" "$A" || exit 1
  start_server "$A/data" "$PORT" "$WORK/live.log"
  "$BIN/rstratix-powertest" load "$PORT" "$WORK/confirmed" "$BYTES" "$SHARDS" & load=$!
  sleep "$((RANDOM % 3 + 2)).$((RANDOM % 900 + 100))"
  kill -USR1 "$load"; await "$WORK/confirmed"
  sudo dd if=/dev/zero of="$cow" bs=1M count=4 conv=notrunc status=none
  sudo dmsetup suspend --noflush --nolockfs "$DEV" && sudo dmsetup create "$SNAP" --table "0 $sectors snapshot $origin $cow P 16" &&
    sudo dmsetup load "$DEV" --table "0 $sectors snapshot-origin $origin" && sudo dmsetup resume "$DEV" || exit 1
  kill -USR1 "$load"; await "$WORK/confirmed.sent"
  kill -9 "$load" "$server"; wait "$load" "$server" 2>/dev/null; load="" server=""
  sudo umount "$A"  # what the dead server left in the page cache goes to the live device only
  sudo mount "/dev/mapper/$SNAP" "$B" || exit 1
  rolling=$(find "$B/data" -name '*.rolling' | wc -l)
  start_server "$B/data" $((PORT + 2)) "$WORK/cut.log"
  "$BIN/rstratix-powertest" verify $((PORT + 2)) "$WORK/confirmed" "$STRICT" || failed=$((failed + 1))
  echo "     round $round: segments being flushed at the cut: $rolling, set aside: $(find "$B/data" -name '*.lost' | wc -l)"
  kill "$server"; wait "$server" 2>/dev/null; server=""
  sudo umount "$B"; sudo dmsetup remove "$SNAP"; sudo dmsetup remove "$DEV"
done
echo "RESULT fsync=$FSYNC strict=$STRICT rounds=$ROUNDS failed=$failed"
[ "$failed" = 0 ]
