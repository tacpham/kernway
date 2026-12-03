#!/usr/bin/env bash
# CI wrapper around interleave.sh: run every workload, write a Markdown table
# (to $GITHUB_STEP_SUMMARY when set, else stdout), and fail if Kernway does not
# lead on the gated workloads.
#
#   ROUNDS=3 SECS=5 GATE="download upload" ./ci.sh
#
# Only workloads whose lead is far outside runner noise are gated (file
# download and upload: 2-6x on every machine measured). Small-request
# throughput on a shared 4-vCPU runner swings tens of percent between rounds,
# so json / plaintext / multipart are reported, not gated.
set -euo pipefail
cd "$(dirname "$0")"
export ROUNDS=${ROUNDS:-3} SECS=${SECS:-5} CONC=${CONC:-64}
export MODES=${MODES:-download upload multipart json plaintext}
GATE=${GATE:-download upload}
LOG=${LOG:-bench.log}

./interleave.sh | tee "$LOG"

# "kernway download   rps=1741 mbps=55702.4 p50_us=34209 p99_us=87586"
MED=$(sed -n '/== median/,$p' "$LOG" | grep -E '^(kernway|axum|actix) ')
val() { echo "$MED" | awk -v s="$1" -v m="$2" -v k="$3" '$1==s && $2==m { for (i=3;i<=NF;i++) { split($i,a,"="); if (a[1]==k) print a[2] } }'; }

{
  echo "### Kernway vs axum vs actix-web (median of $ROUNDS interleaved rounds, $CONC connections, ${SECS}s each)"
  echo
  echo "Runner: $(nproc) vCPU, $(uname -sr). Server and load driver pinned to separate halves of the cores."
  echo
  echo "| Workload | Kernway | axum | actix-web | Kernway / best other | Kernway p99 |"
  echo "|---|---|---|---|---|---|"
  for m in $MODES; do
    case $m in download|upload|multipart) k=mbps; unit=" MB/s" ;; *) k=rps; unit=" req/s" ;; esac
    kw=$(val kernway "$m" $k); ax=$(val axum "$m" $k); ac=$(val actix "$m" $k)
    ratio=$(awk -v a="$kw" -v b="$ax" -v c="$ac" 'BEGIN { m = (b > c ? b : c); if (m > 0) printf "%.2fx", a / m; else print "-" }')
    echo "| \`$m\` | ${kw}${unit} | ${ax}${unit} | ${ac}${unit} | $ratio | $(val kernway "$m" p99_us) µs |"
  done
  echo
  echo "Gated (Kernway must lead): \`$GATE\`. The rest is reported only: shared-runner noise."
} > summary.md
cat summary.md
[ -n "${GITHUB_STEP_SUMMARY:-}" ] && cat summary.md >> "$GITHUB_STEP_SUMMARY"

fail=0
for m in $GATE; do
  case $m in download|upload|multipart) k=mbps ;; *) k=rps ;; esac
  kw=$(val kernway "$m" $k); ax=$(val axum "$m" $k); ac=$(val actix "$m" $k)
  if [ -z "$kw" ] || awk -v a="$kw" -v b="$ax" -v c="$ac" 'BEGIN { if (a + 0 <= b + 0 || a + 0 <= c + 0) exit 0; exit 1 }'; then
    echo "::error::Kernway does not lead on $m: kernway=$kw axum=$ax actix=$ac"
    fail=1
  fi
done
exit $fail
