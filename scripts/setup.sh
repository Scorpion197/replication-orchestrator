#!/usr/bin/env bash
# Fresh start: wipes and restarts the databases, builds the binaries, prepares the source.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; source config/local.env.example; set +a
docker compose down -v --remove-orphans >/dev/null 2>&1 || true
docker compose up -d --wait
cargo build -q -p ro-worker -p ro-controller
./target/debug/ro-worker prepare-source --config config/demo.toml \
  --admin-user postgres --admin-password-env RO_SOURCE_ADMIN_PASSWORD 2>/dev/null
echo "Setup done."
