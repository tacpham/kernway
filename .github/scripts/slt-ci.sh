#!/usr/bin/env bash
# The sqllogictest suite for a CI job: installs fossil, fetches the pinned
# check-in into $RUNNER_TEMP/slt (the fossil clone is cached by the job), and
# picks the scripts CI runs — select1-4 (the core SELECT scripts, 9 270
# records) and evidence/ (SQLite's language evidence); acceptance/run.sh runs
# all 622. Prints the environment for the tests to $GITHUB_ENV.
#
# The record timeout is 60 s here, not the default 5 s: these scripts have no
# join a server cannot plan, so every record must answer, and a timed-out one
# is a hang (the job fails on it) — a slow runner's DDL must not count as one.
set -euo pipefail
if ! command -v fossil >/dev/null; then
  case "$RUNNER_OS" in
    Linux) sudo apt-get install -y -qq fossil >/dev/null ;;
    macOS) brew install fossil >/dev/null ;;
    Windows) choco install fossil -y --no-progress >/dev/null ;;
  esac
fi
{
  crates/kernway-orm-sql/tests/support/slt-fetch.sh "$RUNNER_TEMP/slt"
  echo "KERNWAY_SLT_FILTER=select1.test,select2.test,select3.test,select4.test,evidence/"
  echo "KERNWAY_SLT_TIMEOUT=60"
} >> "$GITHUB_ENV"
