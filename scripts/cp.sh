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
#   cp.sh handover <name> [worker|auto] [planned|recovery]   (move off the current worker)
#   cp.sh handovers [all]               (active ones; "all" includes finished)
#   cp.sh handover-status <handover-id> (phase, blocker, evidence, events)
#   cp.sh cancel <handover-id>          (only before retirement is sent)
#   cp.sh evidence <handover-id> <old-incarnation>   (assisted recovery; asks to confirm)
#   cp.sh history <name>                (current and retired assignments)
#   cp.sh drain|undrain <worker> ["<reason>"]
#   cp.sh controllers                   (replicas, heartbeats, config revisions)
#   cp.sh outbox [all]                  (pending commands; "all" includes settled)
#   cp.sh ready
# Every POST/PUT sends an Idempotency-Key: $KEY if set (to retry the same
# request), otherwise a fresh one. A replayed answer prints "replayed".
set -uo pipefail
BASE=${BASE:-http://127.0.0.1:8080}
cmd=${1:-status}; name=${2:-}
KEY=${KEY:-cli-$(date +%s)-$$-$RANDOM}

call() {  # method path [body]
  local args=(-sS -X "$1" "$BASE$2" -w '\nHTTP %{http_code}\n') headers
  headers=$(mktemp)
  [ "$1" != "GET" ] && args+=(-H "Idempotency-Key: $KEY")
  [ -n "${3:-}" ] && args+=(-H 'Content-Type: application/json' -d "$3")
  curl -D "$headers" "${args[@]}"
  grep -qi '^idempotent-replayed: true' "$headers" && echo "replayed (key $KEY)"
  rm -f "$headers"
}

case "$cmd" in
  create)
    state=etl-state-local
    [ "$name" = "events" ] && state=etl-state-alt
    id=$name; key=$name; source=source-local
    if [ "${3:-}" = "west" ]; then id="west-$name"; key="west_$name"; source=source-west; fi
    # One table per publication: 1 apply + 1 table-sync slot unit.
    body="{\"id\":\"$id\",\"etl_identity\":\"cp_$key\",\"source_profile\":\"$source\",\"publication\":\"${name}_pub\",\"destination_profile\":\"clickhouse-local\",\"destination_namespace\":\"cp_$key\",\"state_profile\":\"$state\",\"tables\":1}"
    out=$(curl -sS -X POST "$BASE/v1/pipelines" -H "Idempotency-Key: $KEY" -H 'Content-Type: application/json' -d "$body" -w '\n%{http_code}') || exit 1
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
    if w.get("maintenance"): print(" " * 10 + "MAINTENANCE since %s: %s holds=%s" % (w.get("maintenance_since"), w.get("maintenance_reason"), ",".join(w.get("target_holds") or []) or "-"))
    print(" " * 10 + "sources=%s over_budget=%s blocker=%s" % (
        ",".join(b["capabilities"]["sources"]) or "-", b["over_budget"], b["placement_blocker"] or "-"))
    if b.get("inconsistent"): print(" " * 10 + "inconsistent: " + b["inconsistent"])
    if w.get("condition"): print(" " * 10 + "condition: " + w["condition"])
' ;;
  retry)
    gen=${3:-$(curl -sS "$BASE/v1/pipelines/$name" | python3 -c 'import sys,json; print(json.load(sys.stdin)["generation"])')}
    call POST "/v1/pipelines/$name/retry" "{\"expected_generation\":$gen}" ;;
  ready) call GET /readyz ;;
  controllers)
    curl -sS "$BASE/v1/controllers" | python3 -c '
import sys, json
for c in json.load(sys.stdin)["controllers"]:
    print("%-10s %-34s seen=%6.1fs ago stopped=%-19s config=%s" % (
        c["replica_id"], c["incarnation"], c["last_seen_age_ms"] / 1000,
        (c.get("stopped_at") or "-")[:19], c["config_revision"]))
' ;;
  outbox)
    q=""; [ "$name" = "all" ] && q="?all=true"
    curl -sS "$BASE/v1/outbox$q" | python3 -c '
import sys, json
d = json.load(sys.stdin)
print("stats: " + json.dumps(d["stats"]))
for c in d["commands"]:
    print("%-8s %-16s gen=%-3s state=%-22s attempt=%-2s escaped=%-5s claimed_by=%s outcome=%s" % (
        c["kind"], c["pipeline_id"], c["generation"], c["state"], c["attempt"],
        c["may_have_escaped"], c.get("claimed_by") or "-", c.get("last_outcome") or "-"))
' ;;
  handover)
    target=${3:-auto}; mode=${4:-planned}
    t=null; [ "$target" != "auto" ] && t="\"$target\""
    body=$(curl -sS "$BASE/v1/pipelines/$name" | python3 -c '
import sys, json, time
p = json.load(sys.stdin); a = p["assignment"]
print(json.dumps({"mode": sys.argv[2], "target_worker_id": json.loads(sys.argv[1]),
  "expected_assignment_id": a["assignment_id"], "expected_assignment_generation": a["assignment_generation"],
  "request_id": "cli-%s-%s-%d" % (p["id"], a["assignment_generation"], time.time()), "reason": "operator request"}))' "$t" "$mode")
    call POST "/v1/pipelines/$name/handover" "$body" ;;
  handovers)
    q="?active=true"; [ "$name" = "all" ] && q=""
    curl -sS "$BASE/v1/handovers$q" | python3 -c '
import sys, json
for h in json.load(sys.stdin)["handovers"]:
    t = h.get("target") or {}
    b = h.get("blocker") or {}
    print("%-40s %-10s mode=%-8s phase=%-18s %s -> %s blocker=%s" % (
        h["handover_id"], h["pipeline_id"], h["mode"], h["phase"], h["origin"]["worker_id"],
        t.get("worker_id", "auto"), b.get("code", "-")))
    if b.get("message"): print(" " * 41 + b["message"][:200])
' ;;
  handover-status)
    curl -sS "$BASE/v1/handovers/$name" | python3 -c '
import sys, json
h = json.load(sys.stdin)
if "error" in h: print(h["error"]); sys.exit(1)
o, t, b = h["origin"], h.get("target") or {}, h.get("blocker") or {}
print("handover %s (%s) pipeline=%s phase=%s desired=%s" % (h["handover_id"], h["mode"], h["pipeline_id"], h["phase"], h["desired_state"]))
print("origin  %s %s gen=%s incarnation=%s observed=%s" % (o["worker_id"], o["assignment_id"], o["assignment_generation"], o["incarnation"], h["origin_observed_state"]))
print("target  %s incarnation=%s hold=%s authorized=%s" % (t.get("worker_id", "auto"), t.get("incarnation"), t.get("capacity_held"), t.get("execution_authorized")))
print("blocker %s %s" % (b.get("code", "-"), b.get("message") or ""))
print("cancellable=%s safe_to_cutover=%s" % (h["cancellable"], h["safe_to_cutover"]))
if h.get("new_assignment"): print("new assignment %s gen=%s" % (h["new_assignment"]["assignment_id"], h["new_assignment"]["assignment_generation"]))
if h.get("evidence"): print("evidence " + json.dumps(h["evidence"]))
for e in h.get("events") or []: print("  %s %-18s %s" % (e["at"][:19], e["phase"], e["message"]))
' ;;
  cancel) call POST "/v1/handovers/$name/cancel" ;;
  evidence)
    old=${3:?old incarnation}
    echo "Confirm each item for incarnation $old (see docs/manual-testing-m5.md):"
    for q in "the old worker process is terminated" "nothing can restart it" \
             "no active slot for the pipeline (scripts/slots.sh)" \
             "no ClickHouse query on its database (scripts/slots.sh)" \
             "no ETL state-store session of the old process"; do
      read -r -p "  $q? [y/N] " a; [ "$a" = "y" ] || { echo "not confirmed; nothing sent"; exit 1; }
    done
    body="{\"expected_origin_incarnation\":\"$old\",\"process_identity\":\"worker process of $old\",\"process_terminated\":true,\"restart_prevented\":true,\"procedure\":\"docs/manual-testing-m5.md#test-5-crash-recovery-with-evidence\",\"checks\":{\"source_sessions\":{\"verified\":true,\"detail\":\"slots.sh: no active slot\"},\"destination_writes\":{\"verified\":true,\"detail\":\"slots.sh: no ClickHouse query\"},\"state_store_writes\":{\"verified\":true,\"detail\":\"process terminated\"}},\"operator\":\"${USER:-operator}\",\"reason\":\"operator-verified crash recovery\"}"
    call POST "/v1/handovers/$name/recovery-evidence" "$body" ;;
  history) call GET "/v1/pipelines/$name/assignments" ;;
  drain) call POST "/v1/workers/$name/drain" "{\"reason\":\"${3:-operator drain}\"}" ;;
  undrain) call POST "/v1/workers/$name/undrain" ;;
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
    h = p.get("handover")
    if h: units += " handover=%s(%s)" % (h["phase"], h["handover_id"])
    print("%-14s agen=%-2s worker=%-9s origin=%-9s desired=%-8s observed=%-9s condition=%-26s reason=%-26s gen=%-3s units=%s run=%s" % (
        p["id"], a.get("assignment_generation", "-"), a.get("worker_id", "-"), a.get("origin", "-"), p["desired_state"], p["observed_state"],
        p["condition"], p["reason"], p["generation"], units, run))
    if p.get("detail"): print(" " * 11 + "detail: " + " ".join(p["detail"].split())[:200])
' ;;
  *) sed -n '2,25p' "$0"; exit 2 ;;
esac
