#!/usr/bin/env bash
# Small client for the control-plane API.
#   cp.sh create <orders|customers|events>
#   cp.sh start|stop <name>
#   cp.sh retry <name> [generation]     (default: the current generation)
#   cp.sh status [name]                 (one line per pipeline)
#   cp.sh ready
set -uo pipefail
BASE=${BASE:-http://127.0.0.1:8080}
cmd=${1:-status}; name=${2:-}

call() {  # method path [body]
  if [ -n "${3:-}" ]; then
    curl -sS -X "$1" "$BASE$2" -H 'Content-Type: application/json' -d "$3" -w '\nHTTP %{http_code}\n'
  else
    curl -sS -X "$1" "$BASE$2" -w '\nHTTP %{http_code}\n'
  fi
}

case "$cmd" in
  create)
    state=etl-state-local
    [ "$name" = "events" ] && state=etl-state-alt
    body="{\"id\":\"$name\",\"etl_identity\":\"cp_$name\",\"source_profile\":\"source-local\",\"publication\":\"${name}_pub\",\"destination_profile\":\"clickhouse-local\",\"destination_namespace\":\"cp_$name\",\"state_profile\":\"$state\"}"
    out=$(curl -sS -X POST "$BASE/v1/pipelines" -H 'Content-Type: application/json' -d "$body" -w '\n%{http_code}') || exit 1
    echo "HTTP ${out##*$'\n'}"
    echo "${out%$'\n'*}" | python3 -c '
import sys, json
d = json.load(sys.stdin)
if "error" in d: print(d["error"])
else: print("%s: desired=%s generation=%s" % (d["id"], d["desired_state"], d["generation"]))' ;;
  start|stop) call POST "/v1/pipelines/$name/$cmd" ;;
  retry)
    gen=${3:-$(curl -sS "$BASE/v1/pipelines/$name" | python3 -c 'import sys,json; print(json.load(sys.stdin)["generation"])')}
    call POST "/v1/pipelines/$name/retry" "{\"expected_generation\":$gen}" ;;
  ready) call GET /readyz ;;
  status)
    path=/v1/pipelines; [ -n "$name" ] && path="/v1/pipelines/$name"
    out=$(curl -sS "$BASE$path" -w '\n%{http_code}') || exit 1
    code=${out##*$'\n'}; body=${out%$'\n'*}
    if [ "$code" != "200" ]; then echo "HTTP $code $body"; exit 1; fi
    echo "$body" | python3 -c '
import sys, json
d = json.load(sys.stdin)
for p in d.get("pipelines", [d]):
    run = (p.get("run") or {}).get("run_id", "-")
    print("%-10s desired=%-8s observed=%-9s condition=%-21s reason=%-30s generation=%-3s run=%s" % (
        p["id"], p["desired_state"], p["observed_state"], p["condition"], p["reason"], p["generation"], run))
    if p.get("detail"): print(" " * 11 + "detail: " + " ".join(p["detail"].split())[:200])
' ;;
  *) sed -n '2,8p' "$0"; exit 2 ;;
esac
