#!/usr/bin/env bash
# Small client for the control-plane API.
#   cp.sh create <orders|customers|events> [west]   (west: on pg-west, id west-<table>)
#   cp.sh assign <name> <worker-a|worker-b|worker-c>
#   cp.sh start|stop <name>
#   cp.sh retry <name> [generation]     (default: the current generation)
#   cp.sh declare <name> <slot_demand>  (pipelines created before M4)
#   cp.sh status [name]                 (one line per pipeline)
#   cp.sh workers                       (one line per worker)
#   cp.sh budgets                       (source slot budgets)
#   cp.sh queue                         (running intents not executing yet)
#   cp.sh recover <worker> <old-incarnation> <new-incarnation> "<reason>"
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
    id=$name; key=$name; source=source-local
    if [ "${3:-}" = "west" ]; then id="west-$name"; key="west_$name"; source=source-west; fi
    # One table per publication: 1 apply + 1 table-sync slot unit.
    body="{\"id\":\"$id\",\"etl_identity\":\"cp_$key\",\"source_profile\":\"$source\",\"publication\":\"${name}_pub\",\"destination_profile\":\"clickhouse-local\",\"destination_namespace\":\"cp_$key\",\"state_profile\":\"$state\",\"tables\":1}"
    out=$(curl -sS -X POST "$BASE/v1/pipelines" -H 'Content-Type: application/json' -d "$body" -w '\n%{http_code}') || exit 1
    echo "HTTP ${out##*$'\n'}"
    echo "${out%$'\n'*}" | python3 -c '
import sys, json
d = json.load(sys.stdin)
if "error" in d: print(d["error"])
else: print("%s: desired=%s generation=%s" % (d["id"], d["desired_state"], d["generation"]))' ;;
  declare) call PUT "/v1/pipelines/$name/resources" "{\"slot_demand\":${3:?slot demand}}" ;;
  budgets)
    curl -sS "$BASE/v1/source-budgets" | python3 -c '
import sys, json
for b in json.load(sys.stdin)["source_budgets"]:
    print("%-8s budget=%-3s reserved=%-3s available=%-3s bindings=%-3s over_budget=%s profiles=%s" % (
        b["cluster_id"], b["managed_slot_budget"], b["reserved_slot_units"], b["available_slot_units"],
        b["bindings"], b["over_budget"], ",".join(b["profiles"])))
' ;;
  queue)
    curl -sS "$BASE/v1/scheduling/queue" | python3 -c '
import sys, json
q = json.load(sys.stdin)
print("waiting: %s" % q["total"])
for e in q["entries"]:
    print("%-16s gen=%-3s pos=%-4s worker=%-9s wait=%5.1fs reason=%s" % (
        e["id"], e["generation"], e["queue_position"], e["worker_id"] or "-",
        (e["wait_age_ms"] or 0) / 1000, e["reason"]))
    if e.get("message"): print(" " * 17 + e["message"][:200])
' ;;
  assign) call PUT "/v1/pipelines/$name/assignment" "{\"worker_id\":\"${3:?worker id}\"}" ;;
  start|stop) call POST "/v1/pipelines/$name/$cmd" ;;
  recover)
    call POST "/v1/workers/$name/recover" "{\"expected_incarnation\":\"${3:?old}\",\"replacement_incarnation\":\"${4:?new}\",\"previous_process_terminated\":true,\"acknowledge_uncertainty\":true,\"reason\":\"${5:-operator verified the old process exited}\"}" ;;
  workers)
    curl -sS "$BASE/v1/workers" | python3 -c '
import sys, json
for w in json.load(sys.stdin)["workers"]:
    cap = w.get("capacity") or {}
    b = w["budget"]
    print("%-9s status=%-18s authorized=%-18s observed=%-18s active=%s/%s reserved=%s/%s (configured %s) pipelines=%s" % (
        w["id"], w["status"], w.get("authorized_incarnation") or "-", w.get("observed_incarnation") or "-",
        cap.get("active_executions", "-"), cap.get("max_active_executions", "-"),
        b["reserved_executions"], b["effective_limit"], b["configured_limit"],
        ",".join(w["assigned_pipelines"]) or "-"))
    print(" " * 10 + "sources=%s over_budget=%s blocker=%s" % (
        ",".join(b["capabilities"]["sources"]) or "-", b["over_budget"], b["placement_blocker"] or "-"))
    if b.get("inconsistent"): print(" " * 10 + "inconsistent: " + b["inconsistent"])
    if w.get("condition"): print(" " * 10 + "condition: " + w["condition"])
' ;;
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
    a = p.get("assignment") or {}
    s = p["scheduling"]
    units = "exec" if s["execution_reserved"] else "-"
    print("%-14s worker=%-9s origin=%-9s desired=%-8s observed=%-9s condition=%-26s reason=%-26s gen=%-3s units=%s run=%s" % (
        p["id"], a.get("worker_id", "-"), a.get("origin", "-"), p["desired_state"], p["observed_state"],
        p["condition"], p["reason"], p["generation"], units, run))
    if p.get("detail"): print(" " * 11 + "detail: " + " ".join(p["detail"].split())[:200])
' ;;
  *) sed -n '2,14p' "$0"; exit 2 ;;
esac
