#!/usr/bin/env bash
# Chaos restoration: unpause a Compose service if it is paused. Idempotent.
#   unpause.sh <service>
set -euo pipefail
cd "$(dirname "$0")/.."
id=$(docker compose ps -q "${1:?service}")
[ -n "$id" ] || exit 0
if [ "$(docker inspect -f '{{.State.Paused}}' "$id")" = true ]; then
  docker compose unpause "$1"
fi
