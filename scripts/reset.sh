#!/usr/bin/env bash
# Destroys and recreates the local stack, including all volumes: source data,
# replication slots, ETL durable state and ClickHouse data. Use for a fresh run.
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose down -v --remove-orphans
docker compose up -d --wait
