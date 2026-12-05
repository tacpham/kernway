#!/usr/bin/env bash
# Remove the simulated cloud: its containers, network, DB volume and image.
# `--all` also drops joy-pos's build cache (the kw-joypos-target volume).
set -euo pipefail
cd "$(dirname "$0")"
docker compose down -v --rmi local
[ "${1:-}" = "--all" ] && docker volume rm kw-joypos-target 2>/dev/null || true
