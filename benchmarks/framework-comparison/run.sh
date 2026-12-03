#!/usr/bin/env bash
# Run the three servers one at a time and load each with the same driver.
# Meant to run INSIDE the Linux container, after `cargo build --release`.
#
#   CONC=32 SECS=5 FILE_MIB=32 PAYLOAD_MIB=8 ./run.sh
#   MODES="json plaintext" CONC=64 SECS=10 ./run.sh
#
# SERVER_CPUS / LOAD_CPUS (taskset lists, e.g. 0-5 and 6-11) pin the server and
# the load driver to disjoint cores, so the driver does not steal the server's
# CPU; by default the cores are split in half. Set SPLIT=0 to share them.
#
# One server runs at a time (no cross-server CPU contention); each is loaded on
# every mode, then killed before the next starts.
set -u

BIN=target/release
CONC=${CONC:-32}         # concurrent keep-alive connections
SECS=${SECS:-5}          # seconds per mode
FILE_MIB=${FILE_MIB:-32} # size of the /download file
PAYLOAD_MIB=${PAYLOAD_MIB:-8}  # upload / multipart body size
MODES=${MODES:-download upload multipart json plaintext}
WARM=${WARM:-1}          # seconds of discarded warm-up per mode

NCPU=$(nproc)
if [ "${SPLIT:-1}" = 1 ] && command -v taskset >/dev/null && [ "$NCPU" -ge 2 ]; then
  HALF=$((NCPU / 2))
  SERVER_CPUS=${SERVER_CPUS:-0-$((HALF - 1))}
  LOAD_CPUS=${LOAD_CPUS:-$HALF-$((NCPU - 1))}
  ON_SERVER="taskset -c $SERVER_CPUS"
  ON_LOAD="taskset -c $LOAD_CPUS"
else
  SERVER_CPUS=all; LOAD_CPUS=all; ON_SERVER=""; ON_LOAD=""
fi

wait_ready() { # $1=port
  for _ in $(seq 1 200); do
    if (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; then exec 3>&- 3<&-; return 0; fi
    sleep 0.05
  done
  return 1
}

bench_one() { # $1=label $2=binary $3=port
  BENCH_FILE_MIB=$FILE_MIB PORT=$3 $ON_SERVER "$BIN/$2" >"/tmp/$2.log" 2>&1 &
  local pid=$!
  if ! wait_ready "$3"; then
    echo "!! $1 failed to start — see /tmp/$2.log"; cat "/tmp/$2.log"; kill "$pid" 2>/dev/null; return
  fi
  for mode in $MODES; do
    if [ "$WARM" -gt 0 ]; then
      $ON_LOAD "$BIN/load" "127.0.0.1:$3" "$mode" "$CONC" "$WARM" "$PAYLOAD_MIB" >/dev/null
    fi
    $ON_LOAD "$BIN/load" "127.0.0.1:$3" "$mode" "$CONC" "$SECS" "$PAYLOAD_MIB" \
      | sed "s/^RESULT mode=/$1 /"
  done
  kill "$pid" 2>/dev/null; sleep 1; kill -9 "$pid" 2>/dev/null; wait "$pid" 2>/dev/null
}

echo "== framework comparison =="
echo "cores=$NCPU server_cpus=$SERVER_CPUS load_cpus=$LOAD_CPUS modes=[$MODES] conc=$CONC secs=$SECS download_file=${FILE_MIB}MiB upload/mp_payload=${PAYLOAD_MIB}MiB"
echo
bench_one kernway serve_kernway 8080
bench_one axum    serve_axum    8081
bench_one actix   serve_actix   8082
