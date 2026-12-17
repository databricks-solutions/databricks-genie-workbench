#!/usr/bin/env bash
# Before the F-046 pilot (read-only): /config first (E-35), /runs, /question-sets and the unknown-route control through
# the 127.0.0.1 token proxy; both apps' deployed source and the job's wheel vs <sha>; no active job run.
#
#   G1E_JOB_ID=<numeric-id> tests/e2e/g1e/pilot/preflight.sh <sha> <new out-dir outside the repo>
#
# Workspace values are read at run time (the app URL from `apps get`) or from the environment (the job ID), and
# land only in <out-dir>. Stdout carries states and counts, never a URL, ID, principal or question text.
set -uo pipefail
SHA=${1:?usage: preflight.sh <sha> <out-dir>}
O=${2:?usage: preflight.sh <sha> <out-dir>}
JOB=${G1E_JOB_ID:?set G1E_JOB_ID}
P="<dev-profile>"
PORT=${G1E_PROXY_PORT:-4192}
REPO=$(cd "$(dirname "$0")/../../../.." && pwd)
case "$(cd "$(dirname "$O")" 2>/dev/null && pwd)/" in "$REPO"/*) echo "out-dir must be outside the repo"; exit 2;; esac
mkdir "$O" || { echo "$O exists"; exit 2; }
cd "$REPO"
PY=(uv run --frozen --extra dev python -I)
K=tests/e2e/g1e/pilot

for app in genie-workbench genie-workbench-gw; do
  databricks apps get $app --profile $P -o json > "$O/apps-get-$app.json" || { echo "apps get $app failed"; exit 1; }
  "${PY[@]}" -c "
import json, sys
d = json.load(open(sys.argv[1]))
a = d.get('active_deployment') or {}
print(sys.argv[2], '| app:', (d.get('app_status') or {}).get('state'), '| compute:', (d.get('compute_status') or {}).get('state'),
      '| active deployment:', (a.get('status') or {}).get('state'), '| pending deployment:', bool(d.get('pending_deployment')))
" "$O/apps-get-$app.json" $app
done
APP_URL=$("${PY[@]}" -c "import json, sys; print(json.load(open(sys.argv[1]))['url'])" "$O/apps-get-genie-workbench.json")

echo "== $(date -u +%H:%M:%SZ) proxy, then /config first (E-35)"
/usr/bin/python3 -I tests/e2e/g1e/browser/proxy.py --upstream "$APP_URL" --port "$PORT" --log "$O/proxy.log" --max-seconds 300 &
PROXY=$!
for _ in 1 2 3 4 5 6 7 8 9 10; do
  /usr/bin/curl -s -o /dev/null "http://127.0.0.1:$PORT/" && break
  sleep 1
done
B=http://127.0.0.1:$PORT
"${PY[@]}" $K/live_api.py $B "$O" get config /config
"${PY[@]}" $K/live_api.py $B "$O" get runs /runs limit=20
"${PY[@]}" $K/live_api.py $B "$O" get question-sets /question-sets
"${PY[@]}" $K/live_api.py $B "$O" get unknown-route /runs/00000000-0000-0000-0000-000000000000
kill $PROXY 2>/dev/null
wait $PROXY 2>/dev/null
echo "== proxy log (METHOD PATH STATUS)"
sed -E 's#/runs/[0-9a-f-]{36}#/runs/<run_id>#' "$O/proxy.log"

echo "== runs, question sets and /config (counts only)"
"${PY[@]}" -c "
import collections, json, sys
o = sys.argv[1]
d = json.load(open(o + '/runs.json'))
runs = d.get('runs', d) if isinstance(d, dict) else d
print('runs listed:', len(runs), '| by status:', dict(collections.Counter(r.get('status') for r in runs)))
live = [r for r in runs if r.get('status') in ('queued', 'pending', 'running')]
print('runs not finished:', len(live))
done = [r for r in runs if r.get('status') in ('succeeded', 'partial') and r.get('eval_identity') == 'group']
open(o + '/newest_group_run.txt', 'w').write(done[0]['run_id'] if done else '')
q = json.load(open(o + '/question-sets.json'))
qs = q.get('question_sets', q) if isinstance(q, dict) else q
print('question sets listed:', len(qs))
c = json.load(open(o + '/config.json'))
print('enabled', c.get('enabled'), '| configured', c.get('configured'), '| can_start', c.get('can_start'),
      '| grants by status:', dict(collections.Counter(g.get('status') for g in c.get('grants') or [])))
" "$O"
echo "== E-35 (no eval_sp or secret-scope row; the newest finished group run is named)"
"${PY[@]}" $K/e35.py "$O/config.json" after "$(cat "$O/newest_group_run.txt")" > "$O/e35.out"
echo "e35 exit: $?"
grep -E '^(PASS|FAIL) ' "$O/e35.out" | sed -E 's/\(([0-9a-f-]{36})\)/(<run_id>)/'

for app in genie-workbench genie-workbench-gw; do
  echo "== $app: deployed source vs $SHA (check_source.py)"
  mkdir -p "$O/src-$app"
  "${PY[@]}" tests/e2e/g1e/check_source.py "$SHA" "$O/apps-get-$app.json" "$O/src-$app" \
    app.yaml backend/main.py backend/models.py backend/routers/genie_one_eval.py backend/services/genie_one_eval_results.py \
    backend/services/genie_one_eval_store.py packages/genie-one-eval/src/genie_one_eval/pipeline.py \
    packages/genie-one-eval/src/genie_one_eval/report/cost.py packages/genie-one-eval/src/genie_one_eval/report/markdown.py \
    packages/genie-one-eval/src/genie_one_eval/scorers/ai.py packages/genie-one-eval/src/genie_one_eval/store/reader.py \
    packages/genie-one-eval/src/genie_one_eval/recommend/__init__.py packages/genie-one-eval/src/genie_one_eval/recommend/owners.py \
    packages/genie-one-eval/src/genie_one_eval/tracing/draft.py
  echo "check_source exit: $?"
  echo "-- app.yaml env names set on $app (values not shown)"
  "${PY[@]}" -c "
import sys, yaml
env = {e.get('name'): e.get('value') for e in (yaml.safe_load(open(sys.argv[1])) or {}).get('env') or []}
print(sorted(env))
" "$O/src-$app/app.yaml"
done

echo "== jobs get (the runner job)"
databricks jobs get "$JOB" --profile $P -o json > "$O/job-get.json" || { echo "jobs get failed"; exit 1; }
"${PY[@]}" -c "
import json, sys
s = json.load(open(sys.argv[1])).get('settings') or {}
print('tasks:', [t.get('task_key') for t in s.get('tasks') or []], '| max_concurrent_runs:', s.get('max_concurrent_runs'),
      '| schedule/trigger:', bool(s.get('schedule') or s.get('trigger')), '| environments:', len(s.get('environments') or []))
" "$O/job-get.json"
echo "== the job's wheel and requirements vs $SHA"
"${PY[@]}" $K/wheel_cmp.py "$O/job-get.json" "$SHA" "$O/wheel"
echo "wheel_cmp exit: $?"
echo "== active runs of the runner job (an empty list is none)"
databricks jobs list-runs --job-id "$JOB" --active-only --profile $P -o json > "$O/job-active.json"
"${PY[@]}" -c "import json, sys; d = json.load(open(sys.argv[1])); print('active runs:', len(d) if isinstance(d, list) else len(d.get('runs') or []))" "$O/job-active.json"
