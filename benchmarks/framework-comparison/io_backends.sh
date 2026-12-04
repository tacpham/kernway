#!/usr/bin/env bash
# Kernway on epoll against Kernway on io_uring (KEP-0014's gate): one binary,
# the driver picked by KW_SERVER_IO_BACKEND, interleaved round by round so a
# noisy machine weighs on both alike. Run it on the machine to judge; the
# ratio (io_uring / epoll), not the absolute numbers, is the result.
#
#   ROUNDS=7 SECS=5 ./io_backends.sh          # plain HTTP
#   TLS=1 ./io_backends.sh                    # HTTPS
#   OUT=ratios.txt ...                        # also write "scheme variant mode ratio" lines
#   VARIANTS="epoll=epoll=target/release/serve_kernway uring=uring=target/release/serve_kernway \
#             uring-base=uring=../base/target/release/serve_kernway" ./io_backends.sh
#                                             # name=driver=binary; the first is the baseline
#
# Prints one RESULT line per (round, driver, mode) with the server's CPU per
# request, then the medians and the io_uring / epoll ratio per workload.
# Fails if io_uring was asked for but the shard fell back to epoll.
set -u
cd "$(dirname "$0")"
BIN=${BIN:-target/release}
ROUNDS=${ROUNDS:-7}
SECS=${SECS:-5}
CONC=${CONC:-64}
WARM=${WARM:-1}
FILE_MIB=${FILE_MIB:-32}
PAYLOAD_MIB=${PAYLOAD_MIB:-8}
TLS=${TLS:-0}
DEFAULT_MODES="plaintext json download upload multipart"
[ "$TLS" = 1 ] && DEFAULT_MODES="plaintext json download upload"
MODES=${MODES:-$DEFAULT_MODES}
PORT=8090
NCPU=$(nproc)
HALF=$((NCPU / 2))
ON_SERVER="taskset -c 0-$((HALF - 1))"; ON_LOAD="taskset -c $HALF-$((NCPU - 1))"
TCK=$(getconf CLK_TCK)
scheme=$([ "$TLS" = 1 ] && echo https || echo http)

if [ "$TLS" = 1 ]; then
  CERTS=$(mktemp -d)
  "$BIN/gen_cert" "$CERTS" >/dev/null
  export TLS=1 TLS_CERT=$CERTS/cert.pem TLS_KEY=$CERTS/key.pem
fi

wait_ready() {
  for _ in $(seq 1 200); do
    if (exec 3<>"/dev/tcp/127.0.0.1/$PORT") 2>/dev/null; then exec 3>&- 3<&-; return 0; fi
    sleep 0.05
  done
  return 1
}
cpu() { awk '{print $14 + $15}' "/proc/$1/stat"; }

RES=$(mktemp)
echo "cores=$NCPU rounds=$ROUNDS modes=[$MODES] conc=$CONC secs=$SECS scheme=$scheme kernel=$(uname -r)"
VARIANTS=${VARIANTS:-epoll=epoll=$BIN/serve_kernway uring=uring=$BIN/serve_kernway}
for round in $(seq 1 "$ROUNDS"); do
  for variant in $VARIANTS; do
    name=${variant%%=*}; rest=${variant#*=}; driver=${rest%%=*}; server=${rest#*=}
    LOG=$(mktemp)
    KW_SERVER_IO_BACKEND=$driver BENCH_FILE_MIB=$FILE_MIB PORT=$PORT $ON_SERVER "$server" >"$LOG" 2>&1 &
    pid=$!
    wait_ready || { echo "!! $driver failed to start"; cat "$LOG"; exit 1; }
    if [ "$driver" = uring ] && ! grep -q "I/O driver: uring" "$LOG"; then
      echo "!! io_uring was requested but did not run:"; cat "$LOG"; kill "$pid"; exit 1
    fi
    for mode in $MODES; do
      [ "$WARM" -gt 0 ] && $ON_LOAD "$BIN/load" "127.0.0.1:$PORT" "$mode" "$CONC" "$WARM" "$PAYLOAD_MIB" >/dev/null
      a=$(cpu "$pid")
      line=$($ON_LOAD "$BIN/load" "127.0.0.1:$PORT" "$mode" "$CONC" "$SECS" "$PAYLOAD_MIB" | grep '^RESULT')
      b=$(cpu "$pid")
      reqs=$(echo "$line" | grep -oE ' reqs=[0-9]+' | cut -d= -f2)
      cpu_us=$(awk -v a="$a" -v b="$b" -v t="$TCK" -v r="${reqs:-0}" 'BEGIN { if (r > 0) printf "%.2f", (b - a) / t * 1e6 / r; else print 0 }')
      echo "$name round=$round ${line#RESULT } cpu_us=$cpu_us" | tee -a "$RES"
    done
    kill "$pid" 2>/dev/null; sleep 0.5; kill -9 "$pid" 2>/dev/null; wait "$pid" 2>/dev/null
    rm -f "$LOG"
  done
done

echo
echo "== median over $ROUNDS rounds ($scheme), each variant / ${VARIANTS%%=*} =="
awk -v scheme="$scheme" -v out="${OUT:-}" '
  { for (i = 2; i <= NF; i++) { split($i, kv, "="); v[kv[1]] = kv[2] }
    m = v["mode"]; d = $1
    if (!(d in dseen)) { dseen[d] = 1; dorder[++nd] = d }
    k = (m == "download" || m == "upload" || m == "multipart") ? "mbps" : "rps"
    val[d, m] = val[d, m] " " v[k]; p99[d, m] = p99[d, m] " " v["p99_us"]; cpu[d, m] = cpu[d, m] " " v["cpu_us"]
    unit[m] = k; if (!(m in seen)) { seen[m] = 1; order[++n] = m } }
  function median(list,   c, a, i, j, t) { c = split(list, a, " ")
    for (i = 1; i <= c; i++) for (j = i + 1; j <= c; j++) if (a[j] + 0 < a[i] + 0) { t = a[i]; a[i] = a[j]; a[j] = t }
    return a[int((c + 1) / 2)] }
  END {
    base = dorder[1]
    printf "%-10s %-12s %-5s %12s %7s %8s %8s\n", "workload", "variant", "unit", "median", "ratio", "p99_us", "cpu_us"
    for (i = 1; i <= n; i++) { m = order[i]; e = median(val[base, m])
      for (j = 1; j <= nd; j++) { d = dorder[j]; u = median(val[d, m]); r = (e > 0) ? u / e : 0
        printf "%-10s %-12s %-5s %12s %7.3f %8s %8s\n", m, d, unit[m], u, r, median(p99[d, m]), median(cpu[d, m])
        if (out != "" && j > 1) printf "%s %s %s %.4f\n", scheme, d, m, r >> out } } }' "$RES"
rm -f "$RES"
