#!/usr/bin/env bash
# SQLite's official sqllogictest suite (https://www.sqlite.org/sqllogictest/,
# 622 scripts, ~7.4 million records, 1 GB), pinned to one check-in and
# fetched at test time with fossil (the project's own VCS; its web tarballs
# sit behind a bot check). Needs `fossil` (brew / apt / choco install fossil).
#
#   crates/kernway-orm-sql/tests/support/slt-fetch.sh [dir]
#
# Prints KERNWAY_SLT_DIR=<dir>/<check-in>/test.
set -euo pipefail
CHECKIN="${SLT_CHECKIN:-ab599cbdd0976a63c5cfc7755588f716a7621f27}"
DIR="${1:-$(cd "$(dirname "$0")/../../../.." && pwd)/target/sqllogictest}"
mkdir -p "$DIR"
DIR="$(cd "$DIR" && pwd)"
if [ ! -f "$DIR/$CHECKIN/.complete" ]; then
  command -v fossil >/dev/null || { echo "slt-fetch: fossil is not installed" >&2; exit 1; }
  [ -f "$DIR/slt.fossil" ] || fossil clone https://www.sqlite.org/sqllogictest/ "$DIR/slt.fossil" >&2
  rm -rf "$DIR/$CHECKIN"
  mkdir -p "$DIR/$CHECKIN"
  (cd "$DIR/$CHECKIN" && fossil open --force "$DIR/slt.fossil" "$CHECKIN" >/dev/null)
  touch "$DIR/$CHECKIN/.complete"
fi
OUT="$DIR/$CHECKIN/test"
# Git Bash on Windows: a path the test binary (a Windows program) can open.
if command -v cygpath >/dev/null; then OUT="$(cygpath -m "$OUT")"; fi
echo "KERNWAY_SLT_DIR=$OUT"
echo "KERNWAY_SLT_CHECKIN=$CHECKIN"
