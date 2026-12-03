#!/usr/bin/env bash
# Soak Kernway: mixed and partly hostile traffic for SOAK_SECS (default 600),
# the server's memory, descriptors, threads and spool files sampled each
# round. Linux (reads /proc). Exit 1 on a failed request or a resource trend.
#
#   SOAK_SECS=3600 SOAK_CONNS=64 ./soak.sh
set -euo pipefail
cd "$(dirname "$0")"
SECS=${SOAK_SECS:-600}
CONNS=${SOAK_CONNS:-32}
PORT=${PORT:-8090}
cargo build --release -q --bin serve_kernway --bin soak
spool=$(mktemp -d)
trap 'kill $server 2>/dev/null || true; rm -rf "$spool"' EXIT
# The server's temp dir is its own, so every file in it is a spool file
# (and the download file it writes at startup, which the warm-up counts).
TMPDIR=$spool PORT=$PORT BENCH_FILE_MIB=2 target/release/serve_kernway >/dev/null 2>&1 &
server=$!
for _ in $(seq 50); do (exec 3<>/dev/tcp/127.0.0.1/$PORT) 2>/dev/null && break; sleep 0.1; done
target/release/soak 127.0.0.1:$PORT $server "$SECS" "$CONNS" "$spool"
kill -0 $server || { echo "SOAK FAIL: the server died"; exit 1; }
