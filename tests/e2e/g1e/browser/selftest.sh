#!/usr/bin/env bash
# Self-test of the browser rows' plumbing, with no deployed app and no real token.
#
#   HARNESS=<harness workspace> perl -e 'alarm 600; exec @ARGV' bash tests/e2e/g1e/browser/selftest.sh
#   Output: <harness>/work/genie-one-eval/scratch/qa/e2e-browser/selftest/<stamp>/ (never inside the repo).
#
# 1. Clean failures: the runner, the checker, the proxy and the scan each stop with a clear message
#    on a missing input (APP_URL, a run id, a token variable in the environment, a folder).
# 2. Proxy: a fake upstream answers 401 without a planted fake token. Through proxy.py (fake token
#    from a file), the headless browser loads the page and its fetch, with tracing on. The upstream
#    saw the token; then scan.py finds the fake token in no file the run wrote (.playwright-cli,
#    the trace, snapshots, logs).
# 3. Scan: the fake token planted raw, inside a longer base64 blob, URL-encoded and inside a zip
#    is found in each file, and the scan exits 1.
# Prints PASS/FAIL per check; exit 1 on any FAIL.
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd -P)"
[[ -n "${HARNESS:-}" && -x "${HARNESS:-}/bin/pw.sh" ]] || { echo "selftest: HARNESS is unset or has no bin/pw.sh" >&2; exit 2; }
export HARNESS
QA_SCRATCH="$HARNESS/work/genie-one-eval/scratch/qa"
LOGS="$QA_SCRATCH/e2e-browser/logs"
mkdir -p "$LOGS"
PY="python3 -I"
ST_REL="e2e-browser/selftest/$(date +%Y%m%dT%H%M%S)"
ST="$QA_SCRATCH/$ST_REL"
mkdir -p "$ST/plant"
fails=0
ok() { echo "PASS selftest $1"; }
bad() { echo "FAIL selftest $1"; fails=$((fails + 1)); }
expect_exit() {  # expect_exit <name> <code> <message regex> <command...>
  local name="$1" code="$2" re="$3"; shift 3
  "$@" >"$ST/$name.out" 2>&1
  local got=$?
  if [[ "$got" == "$code" ]] && grep -Eq "$re" "$ST/$name.out"; then ok "$name: exit $got, \"$(grep -Eo "$re" "$ST/$name.out" | head -1)\""
  else bad "$name: exit $got (want $code), output: $(head -c 300 "$ST/$name.out")"; fi
}
pw() { HARNESS_PROJECT=genie-one-eval "$HARNESS/bin/pw.sh" qa "$@"; }

# ---- 1. clean failures
expect_exit runner-no-app-url 2 "APP_URL is unset" env -u APP_URL bash "$HERE/browser_run.sh" E-02
expect_exit runner-no-run-id 2 "R1 is unset" env -u R1 -u G1E_R1 APP_URL=https://app.invalid bash "$HERE/browser_run.sh" E-02
expect_exit runner-token-var 2 "DATABRICKS_TOKEN is set" env DATABRICKS_TOKEN=x APP_URL=https://app.invalid R1=11111111-1111-4111-8111-111111111111 bash "$HERE/browser_run.sh" E-02
expect_exit runner-bad-row 2 "usage" bash "$HERE/browser_run.sh" E-99
expect_exit runner-mock-remote 2 "MOCK=1 takes a http://127.0.0.1" env MOCK=1 APP_URL=https://app.invalid R1=11111111-1111-4111-8111-111111111111 bash "$HERE/browser_run.sh" E-02
expect_exit checker-no-folder 2 "is not a folder" $PY "$HERE/browser_check.py" E-02 "$ST/none"
expect_exit proxy-no-app-url 2 "APP_URL is unset" env -u APP_URL $PY "$HERE/proxy.py" --log "$ST/p.log"
expect_exit proxy-token-var 2 "DATABRICKS_TOKEN is set" env DATABRICKS_TOKEN=x APP_URL=https://app.invalid $PY "$HERE/proxy.py" --log "$ST/p.log"
expect_exit proxy-fake-remote 2 "loopback self-test only" env APP_URL=https://app.invalid $PY "$HERE/proxy.py" --log "$ST/p.log" --fake-token-file "$ST/none"
expect_exit scan-no-args 2 "usage" $PY "$HERE/scan.py"

# ---- 2. proxy with a fake token
$PY -c 'import secrets; print("dapiFAKE" + secrets.token_hex(24))' >"$ST/fake-token.txt"
UP=4191; PX=4192
: >"$ST/upstream-hits.txt"
$PY "$HERE/fake_upstream.py" "$UP" "$ST/fake-token.txt" "$ST/upstream-hits.txt" --max-seconds 300 &
UP_PID=$!
APP_URL="http://127.0.0.1:$UP" $PY "$HERE/proxy.py" --port "$PX" --log "$ST/proxy-requests.log" --max-seconds 300 \
  --fake-token-file "$ST/fake-token.txt" >"$ST/proxy.out" 2>&1 &
PX_PID=$!
trap 'kill $UP_PID $PX_PID 2>/dev/null; pw close >/dev/null 2>&1' EXIT
for _ in $(seq 1 40); do curl -s -o /dev/null "http://127.0.0.1:$PX/api/ping" && break; sleep 0.25; done
direct="$(curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:$UP/")"
[[ "$direct" == 401 ]] && ok "upstream-gate: the fake upstream answers 401 without the token" || bad "upstream-gate: got $direct"
pw close >/dev/null 2>&1
pw open "about:blank" >"$ST/cli.log" 2>&1
pw tracing-start >>"$ST/cli.log" 2>&1
pw goto "http://127.0.0.1:$PX/" >>"$ST/cli.log" 2>&1
pw --raw run-code "async page => { await page.getByText('authorized: {\"ok\": true}').waitFor({timeout: 15000}); const r = await page.request.get('http://127.0.0.1:$PX/api/ping?via=page.request'); console.error('page.request status ' + r.status()); return r.status() }" >"$ST/probe-request.json" 2>>"$ST/cli.log"
pw snapshot --filename="$ST_REL/selftest-page.yml" >>"$ST/cli.log" 2>&1
pw tracing-stop >>"$ST/cli.log" 2>&1
pw close >>"$ST/cli.log" 2>&1
if grep -Eq 'heading "authorized: \{(\\)?"ok(\\)?": true\}"' "$ST/selftest-page.yml" 2>/dev/null; then ok "proxy-page: the browser loaded the page and its fetch through the proxy"
else bad "proxy-page: the page didn't show the authorized text (see $ST_REL/selftest-page.yml)"; fi
n_ok="$(grep -c 'auth-ok' "$ST/upstream-hits.txt")"
[[ "$n_ok" -ge 3 ]] && ok "proxy-adds-token: the upstream saw the token on $n_ok requests (page, fetch, page.request)" || bad "proxy-adds-token: $n_ok"
grep -q '^200$' "$ST/probe-request.json" && ok "page-request: page.request through the proxy answered 200" || bad "page-request: $(cat "$ST/probe-request.json")"
traces="$(find "$QA_SCRATCH/.playwright-cli" -newer "$ST/fake-token.txt" -type f | wc -l | tr -d ' ')"
echo "selftest: $traces files written to .playwright-cli during the run (trace included)"
$PY "$HERE/scan.py" --token-file "$ST/fake-token.txt" "$ST" "$QA_SCRATCH/.playwright-cli" "$LOGS" >"$ST/scan-run.txt" 2>&1
[[ $? == 0 ]] && ok "scan-clean: $(tail -1 "$ST/scan-run.txt")" || bad "scan-clean: $(cat "$ST/scan-run.txt")"

# ---- 3. planted copies must be found
$PY "$HERE/plant_token.py" "$ST/fake-token.txt" "$ST/plant"
$PY "$HERE/scan.py" --token-file "$ST/fake-token.txt" "$ST/plant" >"$ST/scan-plant.txt" 2>&1
code=$?
hits="$(grep -c 'TOKEN FOUND' "$ST/scan-plant.txt")"
planted="$(find "$ST/plant" -type f | wc -l | tr -d ' ')"
[[ $code == 1 && "$hits" -ge "$planted" && "$planted" -ge 4 ]] && ok "scan-plant: $hits hits in $planted planted files, exit 1" \
  || bad "scan-plant: exit $code, $hits hits, $planted planted: $(cat "$ST/scan-plant.txt")"

echo "selftest: $([[ $fails == 0 ]] && echo PASS || echo "FAIL ($fails)") (out: $ST_REL)"
exit $(( fails > 0 ))
