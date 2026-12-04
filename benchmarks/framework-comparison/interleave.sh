#!/usr/bin/env bash
# Interleaved rounds: kernway, actix, axum, kernway, actix, axum, ... so a
# background load that comes and goes lands on all three alike. Prints one
# RESULT line per (round, server, mode) and the per-server median at the end.
#
#   ROUNDS=3 MODES="json plaintext" CONC=64 SECS=10 ./interleave.sh
#   TLS=1 ...   — the same over HTTPS (each server's usual rustls setup, ring)
#
# Same pinning as run.sh: server on the first half of the cores, driver on the
# second (SPLIT=0 to share).
set -u
BIN=${BIN:-target/release}
ROUNDS=${ROUNDS:-3}
MODES=${MODES:-json plaintext}
CONC=${CONC:-64}
SECS=${SECS:-10}
WARM=${WARM:-1}
FILE_MIB=${FILE_MIB:-32}       # /download file size
PAYLOAD_MIB=${PAYLOAD_MIB:-8}  # upload / multipart body size
NCPU=$(nproc 2>/dev/null || sysctl -n hw.ncpu)
if [ "${SPLIT:-1}" = 1 ] && command -v taskset >/dev/null && [ "$NCPU" -ge 2 ]; then
  HALF=$((NCPU / 2))
  ON_SERVER="taskset -c 0-$((HALF - 1))"; ON_LOAD="taskset -c $HALF-$((NCPU - 1))"
else
  ON_SERVER=""; ON_LOAD=""
fi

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

OUT=$(mktemp)
echo "cores=$NCPU rounds=$ROUNDS modes=[$MODES] conc=$CONC secs=$SECS"
for round in $(seq 1 "$ROUNDS"); do
  for entry in "kernway serve_kernway 8080" "actix serve_actix 8082" "axum serve_axum 8081"; do
    set -- $entry
    BENCH_FILE_MIB=$FILE_MIB PORT=$3 $ON_SERVER "$BIN/$2" >/dev/null 2>&1 &
    pid=$!
    wait_ready "$3" || { echo "!! $1 failed to start"; kill "$pid"; continue; }
    for mode in $MODES; do
      [ "$WARM" -gt 0 ] && $ON_LOAD "$BIN/load" "127.0.0.1:$3" "$mode" "$CONC" "$WARM" "$PAYLOAD_MIB" >/dev/null
      $ON_LOAD "$BIN/load" "127.0.0.1:$3" "$mode" "$CONC" "$SECS" "$PAYLOAD_MIB" | sed "s/^RESULT mode=/$1 round=$round mode=/" | tee -a "$OUT"
    done
    kill "$pid" 2>/dev/null; sleep 1; kill -9 "$pid" 2>/dev/null; wait "$pid" 2>/dev/null
  done
done

echo
echo "== median over $ROUNDS rounds =="
awk '{ for (i = 1; i <= NF; i++) { split($i, kv, "="); v[kv[1]] = kv[2] }
       key = $1 " " v["mode"]; rps[key] = rps[key] " " v["rps"]; p99[key] = p99[key] " " v["p99_us"]; p50[key] = p50[key] " " v["p50_us"]; mb[key] = mb[key] " " v["mbps"] }
     function median(list,   n, a, i, j, t) { n = split(list, a, " ");
       for (i = 1; i <= n; i++) for (j = i + 1; j <= n; j++) if (a[j] + 0 < a[i] + 0) { t = a[i]; a[i] = a[j]; a[j] = t }
       return a[int((n + 1) / 2)] }
     END { for (k in rps) printf "%-18s rps=%-8s mbps=%-8s p50_us=%-6s p99_us=%s\n", k, median(rps[k]), median(mb[k]), median(p50[k]), median(p99[k]) }' "$OUT" | sort
rm -f "$OUT"
