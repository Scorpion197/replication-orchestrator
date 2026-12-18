#!/usr/bin/env bash
# Cuts or restores the controller -> worker-a management link only (Toxiproxy).
# ETL connections are direct and unaffected.
#   partition.sh off    cut the link
#   partition.sh on     restore it
#   partition.sh        show the current state
set -euo pipefail
API=http://127.0.0.1:8474/proxies/worker-a-rpc
case "${1:-}" in
  off) curl -sS -X POST "$API" -d '{"enabled":false}' >/dev/null; echo "worker-a management link: CUT" ;;
  on)  curl -sS -X POST "$API" -d '{"enabled":true}' >/dev/null; echo "worker-a management link: restored" ;;
  "")  curl -sS "$API" | python3 -c 'import sys,json; print("enabled" if json.load(sys.stdin)["enabled"] else "CUT")' ;;
  *)   sed -n '2,7p' "$0"; exit 2 ;;
esac
