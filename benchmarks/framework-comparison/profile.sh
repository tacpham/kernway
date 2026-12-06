#!/usr/bin/env bash
# Profile one workload on each server: where the server's CPU goes (perf, call
# graphs by frame pointer), how busy each of its threads is (pidstat), and the
# driver's result. For finding why a ratio moves with the runner's CPU, before
# changing any code.
#
#   MODE=upload CONC=64 SECS=8 ./profile.sh      # after a release build with
#                                                 # frame pointers (see profile.yml)
#   TLS=1 MODE=download ./profile.sh              # the same over HTTPS
#
# Output goes to $OUT (default profile-out/): <server>.result, <server>.pidstat,
# <server>.perf.txt (flat, by symbol) and <server>.callers.txt (call graph).
set -u
cd "$(dirname "$0")"
BIN=${BIN:-target/release}
MODE=${MODE:-upload}
CONC=${CONC:-64}
SECS=${SECS:-8}
PAYLOAD_MIB=${PAYLOAD_MIB:-8}
# kernway_buffers: Kernway with splice off (pipes capped below the size it
# splices with, so bodies are read into buffers and written), to compare paths.
SERVERS=${SERVERS:-kernway kernway_buffers actix axum}
OUT=${OUT:-profile-out}
mkdir -p "$OUT"
NCPU=$(nproc)
HALF=$((NCPU / 2))
ON_SERVER="taskset -c 0-$((HALF - 1))"
ON_LOAD="taskset -c $HALF-$((NCPU - 1))"

# TLS=1: servers and driver speak HTTPS, as in interleave.sh.
if [ "${TLS:-0}" = 1 ]; then
  CERTS=$(mktemp -d)
  "$BIN/gen_cert" "$CERTS"
  export TLS=1 TLS_CERT=$CERTS/cert.pem TLS_KEY=$CERTS/key.pem
fi

wait_ready() {
  for _ in $(seq 1 200); do
    if (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; then exec 3>&- 3<&-; return 0; fi
    sleep 0.05
  done
  return 1
}

for name in $SERVERS; do
  bin=serve_$name
  soft=""
  case $name in
    kernway) port=8080 ;; axum) port=8081 ;; actix) port=8082 ;;
    kernway_buffers) port=8083; bin=serve_kernway
      soft=$(cat /proc/sys/fs/pipe-user-pages-soft); sudo sysctl -qw fs.pipe-user-pages-soft=1 ;;
  esac
  BENCH_FILE_MIB=32 PORT=$port $ON_SERVER "$BIN/$bin" >"$OUT/$name.log" 2>&1 &
  pid=$!
  wait_ready "$port" || { echo "!! $name failed to start"; kill "$pid"; continue; }
  # Warm up, then measure once unobserved and once under perf + pidstat.
  $ON_LOAD "$BIN/load" "127.0.0.1:$port" "$MODE" "$CONC" 2 "$PAYLOAD_MIB" >/dev/null
  $ON_LOAD "$BIN/load" "127.0.0.1:$port" "$MODE" "$CONC" "$SECS" "$PAYLOAD_MIB" | sed "s/^RESULT/$name plain/" | tee "$OUT/$name.result"
  pidstat -t -u -w -p "$pid" 1 "$SECS" >"$OUT/$name.pidstat" 2>&1 &
  ps_pid=$!
  mpstat -P ALL 1 "$SECS" >"$OUT/$name.mpstat" 2>&1 &
  mp_pid=$!
  sudo perf record -F 1999 -g -p "$pid" -o "$OUT/$name.perf.data" -- sleep "$SECS" 2>"$OUT/$name.perf.err" &
  perf_pid=$!
  $ON_LOAD "$BIN/load" "127.0.0.1:$port" "$MODE" "$CONC" "$SECS" "$PAYLOAD_MIB" | sed "s/^RESULT/$name perf/" | tee -a "$OUT/$name.result"
  wait "$perf_pid" "$ps_pid" "$mp_pid"
  kill "$pid" 2>/dev/null; sleep 1; kill -9 "$pid" 2>/dev/null; wait "$pid" 2>/dev/null
  [ -n "$soft" ] && sudo sysctl -qw fs.pipe-user-pages-soft="$soft"
  sudo chown "$(id -u)" "$OUT/$name.perf.data"
  perf report -i "$OUT/$name.perf.data" --stdio --no-children -g none --sort comm,dso,symbol --percent-limit 0.3 2>/dev/null | grep -E '^ +[0-9]' | head -60 >"$OUT/$name.perf.txt"
  perf report -i "$OUT/$name.perf.data" --stdio --children --percent-limit 2 -G 2>/dev/null | head -600 >"$OUT/$name.callers.txt"
  rm -f "$OUT/$name.perf.data"
done
