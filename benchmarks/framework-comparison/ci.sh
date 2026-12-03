#!/usr/bin/env bash
# CI wrapper around interleave.sh: run every workload, write a Markdown table
# (to $GITHUB_STEP_SUMMARY when set, else stdout), and fail if Kernway's lead
# over any other framework falls below its floor in floors.txt.
#
#   ROUNDS=3 SECS=5 ./ci.sh            # plain HTTP
#   TLS=1 ./ci.sh                      # HTTPS
#   RATCHET=1 ./ci.sh                  # also raise floors.txt where measured higher
#
# A floor is a ratio, not a number of requests: the runner's speed varies
# from machine to machine, the frameworks measured side by side move together.
set -euo pipefail
cd "$(dirname "$0")"
export ROUNDS=${ROUNDS:-3} SECS=${SECS:-5} CONC=${CONC:-64}
TLS=${TLS:-0}
export TLS
DEFAULT_MODES="download upload multipart json plaintext"
[ "$TLS" = 1 ] && DEFAULT_MODES="download upload json plaintext"
export MODES=${MODES:-$DEFAULT_MODES}
LOG=${LOG:-bench.log}
SUMMARY=${LOG%.log}.md
FLOORS=${FLOORS:-floors.txt}
MARGIN=${MARGIN:-0.90}   # floor = measured ratio x this

# SKIP_RUN=1: judge an existing log (to test this script, or re-read a run).
[ "${SKIP_RUN:-0}" = 1 ] || ./interleave.sh | tee "$LOG"

# "kernway download   rps=1741 mbps=55702.4 p50_us=34209 p99_us=87586"
MED=$(sed -n '/== median/,$p' "$LOG" | grep -E '^(kernway|axum|actix) ')
val() { echo "$MED" | awk -v s="$1" -v m="$2" -v k="$3" '$1==s && $2==m { for (i=3;i<=NF;i++) { split($i,a,"="); if (a[1]==k) print a[2] } }'; }
floor_of() { awk -v m="$1" -v t="$TLS" -v o="$2" '!/^#/ && $1==m && $2==t && $3==o { print $4 }' "$FLOORS"; }
ratio() { awk -v a="$1" -v b="$2" 'BEGIN { if (b > 0) printf "%.2f", a / b; else print "0" }'; }

fail=0
raise=""
scheme=$([ "$TLS" = 1 ] && echo HTTPS || echo HTTP)
{
  echo "### Kernway vs axum vs actix-web over $scheme (median of $ROUNDS interleaved rounds, $CONC connections, ${SECS}s each)"
  echo
  echo "Runner: $(nproc) vCPU, $(uname -sr). Server and load driver pinned to separate halves of the cores."
  echo
  echo "| Workload | Kernway | axum | actix-web | vs axum (floor) | vs actix (floor) | Kernway p99 |"
  echo "|---|---|---|---|---|---|---|"
  for m in $MODES; do
    case $m in download|upload|multipart) k=mbps; unit=" MB/s" ;; *) k=rps; unit=" req/s" ;; esac
    kw=$(val kernway "$m" $k); row="| \`$m\` | ${kw}${unit} | $(val axum "$m" $k)${unit} | $(val actix "$m" $k)${unit} |"
    for other in axum actix; do
      r=$(ratio "${kw:-0}" "$(val $other "$m" $k)")
      f=$(floor_of "$m" "$other")
      mark=""
      if [ -n "$f" ] && awk -v r="$r" -v f="$f" 'BEGIN { exit !(r < f) }'; then
        mark=" ❌"; fail=1
        echo "::error::$scheme $m: Kernway / $other = ${r}x, below the floor ${f}x" >&2
      elif [ -n "$f" ] && awk -v r="$r" -v f="$f" -v g="$MARGIN" 'BEGIN { exit !(r * g > f + 0.02) }'; then
        new=$(awk -v r="$r" -v g="$MARGIN" 'BEGIN { printf "%.2f", r * g }')
        raise="$raise$m $other $f -> $new (measured ${r}x)\n"
      fi
      row="$row ${r}x (${f:-none})$mark |"
    done
    echo "$row $(val kernway "$m" p99_us) µs |"
  done
  echo
  echo "Floors from \`floors.txt\`: a ratio below its floor fails the job."
  if [ -n "$raise" ]; then
    echo
    echo "Measured well above these floors — raise them (\`RATCHET=1 ./ci.sh\`, or edit floors.txt):"
    echo
    printf '%b' "$raise" | sed 's/^/- /'
  fi
} > "$SUMMARY"
cat "$SUMMARY"
[ -n "${GITHUB_STEP_SUMMARY:-}" ] && cat "$SUMMARY" >> "$GITHUB_STEP_SUMMARY"

if [ "${RATCHET:-0}" = 1 ] && [ -n "$raise" ]; then
  printf '%b' "$raise" | while read -r m other _ _ new _; do
    awk -v m="$m" -v t="$TLS" -v o="$other" -v n="$new" -v r="$(echo "$new" | awk -v g="$MARGIN" '{ printf "%.2f", $1 / g }')" -v w="${RATCHET_WHERE:-$(git rev-parse --short HEAD 2>/dev/null || echo local)}" \
      'BEGIN { OFS = "    " } !/^#/ && $1==m && $2==t && $3==o { printf "%-12s %-4s %-6s %-6s %-9s %s\n", $1, $2, $3, n, r, w; next } { print }' "$FLOORS" > "$FLOORS.new"
    mv "$FLOORS.new" "$FLOORS"
  done
  echo "floors raised:"; printf '%b' "$raise"
fi
exit $fail
