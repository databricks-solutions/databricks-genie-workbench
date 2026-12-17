#!/usr/bin/env bash
# After the pilot run is terminal (qa's run_r6_reads.sh, ported): every read (SELECTs, MLflow reads, GETs, the browser),
# then F-046's and F-049's checks. Starts no run and writes nothing on dev.
#
#   run_reads.sh <run-dir outside the repo> <run_id> <job_run_id> [<earlier run_id for the no-report tab>]
#
# Workspace values are resolved at run time and land only in <run-dir> or the environment of this process: catalog,
# schema and warehouse from the job run's parameters; the app SP from `apps get`; the workspace ID from the app URL;
# the asking group (the run's eval_principal), experiment and MLflow run from the run's Delta row. Stdout carries counts and verdicts.
# browser/launch_panel.json (E-73) is captured before the start with browser_capture.sh and launch_f046.js.
set -uo pipefail
D=${1:?run-dir}; RUN=${2:?run_id}; JOB=${3:?job_run_id}; EARLIER=${4:-}
REPO=$(cd "$(dirname "$0")/../../../.." && pwd)
case "$(cd "$D" 2>/dev/null && pwd)/" in "$REPO"/*) echo "run-dir must be outside the repo"; exit 2;; esac
P="<dev-profile>"
K=$REPO/tests/e2e/g1e/pilot
PY=(uv run --frozen --extra dev python -I)
export PYTHONDONTWRITEBYTECODE=1
step() { echo "== $*"; }
cd "$REPO" || exit 2

"${PY[@]}" "$K/watch_run.py" read "$JOB" --profile $P --out "$D/job-run.json" || { echo "jobs get-run: no known answer"; exit 1; }
eval "$(/usr/bin/python3 -I - "$D/job-run.json" <<'EOF'
import json, shlex, sys
r = json.load(open(sys.argv[1]))
p = {x["name"]: x.get("value", x.get("default")) for x in r.get("job_parameters") or []}
for k, env in (("catalog", "G1E_CATALOG"), ("schema", "G1E_SCHEMA"), ("warehouse_id", "G1E_WAREHOUSE_ID"),
               ("experiment_folder", "G1E_FOLDER")):
    print(f"export {env}={shlex.quote(p.get(k) or '')}")
EOF
)"
APPJ=$(databricks apps get genie-workbench --profile $P -o json) || { echo "apps get failed"; exit 1; }
export G1E_APP_SP=$(printf '%s' "$APPJ" | /usr/bin/python3 -c 'import json,sys; print(json.load(sys.stdin)["service_principal_client_id"])')
export G1E_WORKSPACE_ID=$(printf '%s' "$APPJ" | /usr/bin/python3 -c 'import json,re,sys; print(re.search(r"-(\d{10,})\.", json.load(sys.stdin)["url"]).group(1))')
APP_URL=$(printf '%s' "$APPJ" | /usr/bin/python3 -c 'import json,sys; print(json.load(sys.stdin)["url"])')
for v in G1E_CATALOG G1E_WAREHOUSE_ID G1E_APP_SP G1E_WORKSPACE_ID; do [ -n "${!v}" ] || { echo "could not resolve $v"; exit 1; }; done

step "Delta rows";             "${PY[@]}" "$K/delta_read.py" "$RUN" "$D/delta"
eval "$(/usr/bin/python3 -I - "$D/delta/runs.json" <<'EOF'
import json, shlex, sys
r = (json.load(open(sys.argv[1])) or [{}])[0]
c = json.loads(r.get("config_json") or "{}")
for env, v in (("G1E_ASKING_GROUP", c.get("eval_principal")), ("EXP", r.get("mlflow_experiment_id")), ("MRUN", r.get("mlflow_run_id"))):
    print(f"export {env}={shlex.quote(str(v or ''))}")
EOF
)"
for v in G1E_ASKING_GROUP EXP MRUN; do [ -n "${!v}" ] || { echo "the run row has no $v"; exit 1; }; done
step "task outputs and files"; "${PY[@]}" "$K/collect_outputs.py" "$D/outputs" "$RUN" "$JOB" "$EXP" "$MRUN"
step "qa's SQL reads";         "${PY[@]}" "$K/r6_reads.py" "$RUN" "$D"
step "MLflow";                 "${PY[@]}" "$K/mlflow_read.py" "$D/mlflow" "$EXP" "$MRUN" "$RUN" "$G1E_FOLDER"
step "split the traces";       "${PY[@]}" "$K/split_traces.py" "$D"
step "draft traces";           "${PY[@]}" "$K/draft_read.py" "$D" "$EXP" "$RUN"

step "API, through the token proxy"
/usr/bin/python3 -I tests/e2e/g1e/browser/proxy.py --upstream "$APP_URL" --port 4197 --log "$D/api.requests.log" --max-seconds 300 &
PROXY=$!
for _ in $(seq 1 15); do /usr/bin/curl -s -o /dev/null "http://127.0.0.1:4197/" && break; sleep 1; done
B=http://127.0.0.1:4197
QREF=$(/usr/bin/python3 -I -c "import json,sys; print(json.load(open(sys.argv[1]))[0]['question_set_ref'])" "$D/delta/runs.json")
"${PY[@]}" "$K/live_api.py" "$B" "$D/api" get report "/runs/$RUN/report"
"${PY[@]}" "$K/live_api.py" "$B" "$D/api" get scorecard "/runs/$RUN/scorecard"
"${PY[@]}" "$K/live_api.py" "$B" "$D/api" get runs_list "/runs" "question_set_ref=$QREF" limit=100
[ -n "$EARLIER" ] && "${PY[@]}" "$K/live_api.py" "$B" "$D/api" get r5_report "/runs/$EARLIER/report"
PREV=$(/usr/bin/python3 -I "$K/previous_run.py" "$D/api/runs_list.json" "$RUN")
[ -n "$PREV" ] && "${PY[@]}" "$K/live_api.py" "$B" "$D/api" get compare "/runs/$RUN/compare" "with=$PREV"
echo "previous run for compare: $([ -n "$PREV" ] && echo found || echo none)"
kill $PROXY 2>/dev/null; wait $PROXY 2>/dev/null

step "browser: the run's Report tab"
"$K/browser_capture.sh" "$D" report_tab.js "$RUN" ready report_tab
[ -n "$EARLIER" ] && "$K/browser_capture.sh" "$D" report_tab.js "$EARLIER" no_report r5_tab

step "token scan over everything the run wrote"
/usr/bin/python3 -I tests/e2e/g1e/browser/scan.py --real "$D/outputs" "$D/mlflow" "$D/delta" "$D/api" "$D/qa_reads"; echo "scan exit: $?"

step "F-046 (E-70..E-74)"
"${PY[@]}" "$K/check_f046.py" "$D" "$RUN" > "$D/check_f046.txt"; echo "check_f046 exit $?"
grep -E "^(PASS|FAIL|BLOCKED|NOT)" "$D/check_f046.txt"
step "the run's rows, F-049's E-51..E-55 among them"
G1E_QUESTIONS=50 G1E_REPEATS=2 "${PY[@]}" "$K/check_r6.py" "$D" "$RUN" > "$D/check_r6.txt"; echo "check_r6 exit $?"
grep -E "^(PASS|FAIL|BLOCKED|NOT)" "$D/check_r6.txt"
