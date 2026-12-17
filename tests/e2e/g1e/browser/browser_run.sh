#!/usr/bin/env bash
# qa's slice-004 browser rows on the dev app: E-02, E-03, E-04 (Report tab part), E-10, E-11.
#
#   HARNESS=<harness workspace> perl -e 'alarm 600; exec @ARGV' bash tests/e2e/g1e/browser/browser_run.sh <row>
#     <row>: E-02 | E-03 | E-04 | E-10 | E-11 | all
#   HARNESS is the folder with bin/pw.sh. Output goes to <harness>/work/genie-one-eval/scratch/qa/e2e-browser/,
#   never into the repo (bin/pw.sh runs the CLI from scratch/qa).
#
# Inputs (environment; values come from .harness/sprints/004/platform/deploy.md and qa's runs, never a file):
#   APP_URL   {app_url}. Live: the https app URL; the runner starts proxy.py, and the browser sees only
#             http://127.0.0.1:$PROXY_PORT. MOCK=1: a 127.0.0.1 URL of mock_api.py, no proxy, no token.
#   R1 R2 R3  run ids (G1E_R1.. accepted too). E-02, E-03, E-11 need R1; E-10 needs R1 and R2; E-04 needs R3.
#   Optional: PROXY_PORT, REPEATS, E02_QUESTION_ID (default: the first row whose outcome is fail).
#
# Writes scratch/qa/e2e-browser/browser-out/<stamp>/<row>/: snapshots <row>-<step>.yml, probe-*.json, api-*.json, cli.log,
# result.txt; requests.log (proxy or mock request lines). Then browser_check.py prints PASS / FAIL /
# BLOCKED per condition, and in live mode scan.py --real scans the output, logs and .playwright-cli
# for the token. Exit 0 only when no condition failed and the scan is clean.
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd -P)"
PY="python3 -I"

die() { echo "browser_run: $*" >&2; exit 2; }

[[ -n "${HARNESS:-}" && -x "${HARNESS:-}/bin/pw.sh" ]] || die "HARNESS is unset or has no bin/pw.sh: export HARNESS=<harness workspace>"
QA_SCRATCH="$HARNESS/work/genie-one-eval/scratch/qa"   # bin/pw.sh runs the CLI from here
OUT_REL="e2e-browser"                                  # under QA_SCRATCH; never inside the repo
LOGS="$QA_SCRATCH/$OUT_REL/logs"
mkdir -p "$LOGS"

ROW="${1:-}"
case "$ROW" in E-02|E-03|E-04|E-10|E-11|F-068|all) ;; *) die "usage: browser_run.sh E-02|E-03|E-04|E-10|E-11|F-068|all" ;; esac

for v in DATABRICKS_TOKEN DATABRICKS_ACCESS_TOKEN DATABRICKS_CLIENT_SECRET BEARER_TOKEN APP_TOKEN; do
  [[ -z "${!v:-}" ]] || die "$v is set in the environment; unset it (only proxy.py reads the token)"
done
[[ -n "${APP_URL:-}" ]] || die "APP_URL is unset: export APP_URL={app_url} from deploy.md (or a mock_api.py URL with MOCK=1)"
R1="${R1:-${G1E_R1:-}}"; R2="${R2:-${G1E_R2:-}}"; R3="${R3:-${G1E_R3:-}}"
UUID='^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$'
need() { for n in "$@"; do [[ "${!n:-}" =~ $UUID ]] || die "$n is unset or not a run id (export $n=<run id>)"; done; }
case "$ROW" in
  E-02|E-03|E-11) need R1 ;;
  E-10) need R1 R2 ;;
  E-04) need R3 ;;
  F-068) need R1 R2 R3 ;;   # slice 005: R1 a run whose deep_links is expired, R2 live, R3 unknown
  all) need R1 R2 R3 ;;
esac
REPEATS="${REPEATS:-2}"
if [[ -n "${E02_QUESTION_ID:-}" && ! "$E02_QUESTION_ID" =~ ^[A-Za-z0-9._-]+$ ]]; then die "E02_QUESTION_ID has odd characters"; fi

STAMP="$(date +%Y%m%dT%H%M%S)"
RUN_REL="$OUT_REL/browser-out/$STAMP"               # relative to QA_SCRATCH, for pw.sh --filename
RUN_DIR="$QA_SCRATCH/$RUN_REL"
mkdir -p "$RUN_DIR"
REQLOG="$RUN_DIR/requests.log"
PROXY_PID=""

cleanup() {
  pw close >/dev/null 2>&1
  [[ -n "$PROXY_PID" ]] && kill "$PROXY_PID" 2>/dev/null
  return 0
}
trap cleanup EXIT

pw() { HARNESS_PROJECT=genie-one-eval "$HARNESS/bin/pw.sh" qa "$@"; }

if [[ "${MOCK:-}" == 1 ]]; then
  [[ "$APP_URL" =~ ^http://127\.0\.0\.1:[0-9]+/?$ ]] || die "MOCK=1 takes a http://127.0.0.1:<port> APP_URL only"
  BASE="${APP_URL%/}"
  MODE=mock
  REQLOG="${MOCK_LOG:?MOCK=1 needs MOCK_LOG=<the mock_api.py --log file>}"
else
  [[ "$APP_URL" =~ ^https:// ]] || die "APP_URL must be https (live) or set MOCK=1 for a local mock"
  PROXY_PORT="${PROXY_PORT:-4190}"
  $PY "$HERE/proxy.py" --port "$PROXY_PORT" --log "$REQLOG" --max-seconds 900 >"$RUN_DIR/proxy.out" 2>&1 &
  PROXY_PID=$!
  BASE="http://127.0.0.1:$PROXY_PORT"
  MODE=live
  for _ in $(seq 1 60); do
    kill -0 "$PROXY_PID" 2>/dev/null || { cat "$RUN_DIR/proxy.out" >&2; die "proxy.py exited"; }
    curl -s -o /dev/null "$BASE/api/genie-one-eval/config" -H 'X-QA-Oracle: 1' && break
    sleep 0.5
  done
  # The app must answer through the proxy (a login redirect or 401 means the bearer was refused)
  pre="$(curl -s -o /dev/null -w '%{http_code}' -H 'X-QA-Oracle: 1' "$BASE/api/genie-one-eval/config")"
  [[ "$pre" == 200 ]] || die "preflight: GET /api/genie-one-eval/config through the proxy answered $pre (want 200); see $RUN_REL/requests.log"
fi
echo "browser_run: mode=$MODE row=$ROW out=$RUN_REL"
# The request log is shared by all rows of this invocation; each row notes where its lines start.
touch "$REQLOG"

# ---------- helpers (each takes the row's output folder from $OUT / $REL) ----------
snap() { pw snapshot --filename="$REL/$ROWN-$1.yml" >>"$OUT/cli.log" 2>&1 || echo "snapshot $1 failed" >>"$OUT/errors.txt"; }
# probe <name> <run-code function>: the function's return value, as JSON, into probe-<name>.json
probe() { pw --raw run-code "$2" >"$OUT/probe-$1.json" 2>>"$OUT/cli.log" || echo "probe $1 failed" >>"$OUT/errors.txt"; }
evalp() { pw --raw eval "$2" >"$OUT/probe-$1.json" 2>>"$OUT/cli.log" || echo "probe $1 failed" >>"$OUT/errors.txt"; }
# wait_for <css>: the first element matching appears (60 s)
wait_for() {
  pw --raw run-code "async page => { await page.locator('$1').first().waitFor({timeout: 60000}); return 'ok' }" >>"$OUT/cli.log" 2>&1 \
    || echo "wait for $1 timed out" >>"$OUT/errors.txt"
}
# api <name> <path>: the oracle's own read of an API route, through the same base (marked in the log)
api() {
  curl -sS -H 'X-QA-Oracle: 1' -o "$OUT/api-$1.json" -w '%{http_code}' "$BASE$2" >"$OUT/api-$1.status" 2>>"$OUT/cli.log"
}
urlq() { $PY -c 'import sys, urllib.parse; print(urllib.parse.quote(sys.argv[1], safe=""))' "$1"; }
jget() { $PY -c 'import json, sys; d = json.load(open(sys.argv[1])); print(eval(sys.argv[2], {}, {"d": d}))' "$1" "$2"; }
start_row() {
  ROWN="$1"; REL="$RUN_REL/$ROWN"; OUT="$RUN_DIR/$ROWN"; mkdir -p "$OUT"
  wc -l <"$REQLOG" | tr -d ' ' >"$OUT/reqlog-start.txt"
  pw close >/dev/null 2>&1
  pw open "$BASE/?view=genie-one-eval" >>"$OUT/cli.log" 2>&1 || echo "open failed" >>"$OUT/errors.txt"
}
end_row() {
  wc -l <"$REQLOG" | tr -d ' ' >"$OUT/reqlog-end.txt"
  cp "$REQLOG" "$OUT/requests.log"
}
SETTLED_REPORT='[data-testid=g1e-report][data-state=ready],[data-testid=g1e-report-not-built],[data-testid=g1e-report-pending],[data-testid=g1e-report-error],[data-testid=g1e-report-upstream]'
COMPARE_SETTLED='async page => { const b = page.getByTestId("g1e-report-compare"); if (await b.count() === 0) return "absent"; await page.waitForFunction(() => { const x = document.querySelector("[data-testid=g1e-report-compare]"); return x && (!x.disabled || x.hasAttribute("title")) }, null, {timeout: 30000}).catch(() => null); return "ok" }'
COMPARE_PROBE='() => { const b = document.querySelector("[data-testid=g1e-report-compare]"); const w = document.querySelector("[data-testid=g1e-report-compare-wrap]"); return b ? {present: true, text: b.textContent, disabled: b.disabled, title: b.getAttribute("title"), wrapTitle: w && w.getAttribute("title")} : {present: false} }'
REPORT_PROBE='() => { const r = document.querySelector("[data-testid=g1e-report]"); const body = document.querySelector("[data-testid=g1e-report-text]"); const lead = document.querySelector("[data-testid=g1e-report-title]"); const other = document.querySelector("[data-testid=g1e-report-not-built],[data-testid=g1e-report-pending],[data-testid=g1e-report-error],[data-testid=g1e-report-upstream]"); const enc = s => btoa(String.fromCharCode(...new TextEncoder().encode(s))); return {state: r ? r.getAttribute("data-state") : null, bodyTag: body ? body.tagName : null, tags: body ? [...new Set([...body.querySelectorAll("*")].map(e => e.tagName.toLowerCase()))].sort() : null, h1B64: body && body.querySelector("h1") ? enc(body.querySelector("h1").textContent) : null, shownB64: body ? enc(body.innerText) : null, leadB64: lead ? enc(lead.textContent) : null, other: other ? {testid: other.getAttribute("data-testid"), text: other.innerText} : null, buttons: [...document.querySelectorAll("[data-testid=g1e-detail-panel-report] button")].map(b => b.textContent.trim())} }'
BODY_TEXT='() => document.body.innerText'

# ---------- E-02: question drawer (F-051 AC-22.1, 22.2) ----------
row_e02() {
  start_row E-02
  api run "/api/genie-one-eval/runs/$R1"
  pw goto "$BASE/?view=genie-one-eval&run=$R1&tab=questions" >>"$OUT/cli.log" 2>&1
  wait_for '[data-testid=g1e-questions-row]'
  snap questions
  local want="${E02_QUESTION_ID:-}"
  probe pick "async page => { const rows = await page.locator('[data-testid=g1e-questions-row]').evaluateAll(rs => rs.map(r => ({id: r.getAttribute('data-question-id'), outcome: (r.querySelectorAll('td')[2] || {}).innerText}))); const want = '$want'; const fail = rows.find(r => (r.outcome || '').trim() === 'fail'); const picked = want || (fail ? fail.id : (rows[0] || {}).id); return {picked, why: want ? 'E02_QUESTION_ID' : (fail ? 'first fail row' : 'no fail row: first row'), rows} }"
  local qid; qid="$(jget "$OUT/probe-pick.json" 'd["picked"]')"
  api question "/api/genie-one-eval/runs/$R1/questions/$qid"
  # open the drawer from the row's own button, as a user does
  pw click "[data-testid=g1e-questions-row][data-question-id=\"$qid\"] [data-testid=g1e-questions-open]" >>"$OUT/cli.log" 2>&1
  wait_for '[data-testid=g1e-drawer]:not([data-state=loading])'
  snap drawer
  pw snapshot --filename="$REL/F-051-drawer.yml" >>"$OUT/cli.log" 2>&1   # the plan's evidence name
  evalp drawer-text '() => (document.querySelector("[role=dialog]") || {}).innerText || null'
  evalp body-open "$BODY_TEXT"
  evalp focus-open '() => { const d = document.querySelector("[role=dialog]"); const f = d ? [...d.querySelectorAll("a[href], button:not([disabled]), input:not([disabled]), select, textarea, [tabindex]:not([tabindex=\"-1\"])")] : []; const a = document.activeElement; const id = e => e.getAttribute("data-testid") || e.getAttribute("aria-label") || (e.tagName + ":" + (e.textContent || "").trim().slice(0, 30)); return {inside: !!(d && d.contains(a)), active: a ? id(a) : null, focusable: f.map(id)} }'
  local n; n="$(jget "$OUT/probe-focus-open.json" 'min(len(d["focusable"]) + 2, 60)')"
  local FOCUS_NOW='() => { const d = document.querySelector("[role=dialog]"); const a = document.activeElement; return {inside: !!(d && d.contains(a)), active: a ? (a.getAttribute("data-testid") || a.getAttribute("aria-label") || (a.tagName + ":" + (a.textContent || "").trim().slice(0, 30))) : null} }'
  for i in $(seq 1 "$n"); do
    pw press Tab >>"$OUT/cli.log" 2>&1
    evalp "tab-$(printf %02d "$i")" "$FOCUS_NOW"
  done
  # Shift+Tab from the first focusable element must wrap to the last
  pw --raw eval '() => { document.querySelector("[data-testid=g1e-drawer-close]").focus(); return true }' >>"$OUT/cli.log" 2>&1
  pw press Shift+Tab >>"$OUT/cli.log" 2>&1
  evalp shift-tab "$FOCUS_NOW"
  # the second repeat's path
  pw click '[role=group][aria-label=Repeat] button >> nth=1' >>"$OUT/cli.log" 2>&1
  evalp repeat2 '() => { const t = document.querySelector("[data-testid=g1e-drawer-timeline]"); const b = [...document.querySelectorAll("[role=group][aria-label=Repeat] button")]; return {timelineRepeat: t ? t.getAttribute("data-repeat") : null, pressed: b.map(x => x.getAttribute("aria-pressed"))} }'
  snap repeat2
  evalp body-repeat2 "$BODY_TEXT"
  pw press Escape >>"$OUT/cli.log" 2>&1
  evalp focus-closed "() => { const a = document.activeElement; const row = a && a.closest('[data-testid=g1e-questions-row]'); return {drawerOpen: !!document.querySelector('[data-testid=g1e-drawer]'), activeTestid: a && a.getAttribute('data-testid'), activeRow: row && row.getAttribute('data-question-id'), picked: '$qid'} }"
  snap closed
  end_row
}

# ---------- F-068: deep links by deep_links (openapi 1.10) ----------
# For each of R1 (expired), R2 (live) and R3 (unknown): the Questions tab, then the first row's drawer. The probes
# count the link and the two texts by their testids, and keep the visible text of each; the API's own deep_links
# for the run is read beside them.
DEEP_PROBE='() => { const q = s => [...document.querySelectorAll(s)]; return {links: q("a").filter(a => (a.textContent || "").trim().startsWith("Open in Genie One")).length, expired: q("[data-testid$=-expired]").map(e => e.innerText), unknown: q("[data-testid$=-unknown]").map(e => e.innerText), drawerLink: q("[data-testid=g1e-drawer-deep-link]").length, drawerExpired: q("[data-testid=g1e-drawer-deep-link-expired]").map(e => e.innerText), drawerUnknown: q("[data-testid=g1e-drawer-deep-link-unknown]").map(e => e.innerText)} }'
row_f068() {
  start_row F-068
  local name run
  for name in expired live unknown; do
    case "$name" in expired) run=$R1 ;; live) run=$R2 ;; unknown) run=$R3 ;; esac
    api "run-$name" "/api/genie-one-eval/runs/$run"
    pw goto "$BASE/?view=genie-one-eval&run=$run&tab=questions" >>"$OUT/cli.log" 2>&1
    wait_for '[data-testid=g1e-questions-row]'
    snap "questions-$name"
    evalp "table-$name" "$DEEP_PROBE"
    pw click "[data-testid=g1e-questions-row] [data-testid=g1e-questions-open] >> nth=0" >>"$OUT/cli.log" 2>&1
    wait_for '[data-testid=g1e-drawer]:not([data-state=loading])'
    snap "drawer-$name"
    evalp "drawer-$name" "$DEEP_PROBE"
    pw press Escape >>"$OUT/cli.log" 2>&1
  done
  end_row
}

# ---------- E-03: Recommendations tab (F-051 AC-22.5) ----------
row_e03() {
  start_row E-03
  api recs "/api/genie-one-eval/runs/$R1/recommendations"
  pw goto "$BASE/?view=genie-one-eval&run=$R1&tab=recommendations" >>"$OUT/cli.log" 2>&1
  wait_for '[data-testid=g1e-recs-empty],[data-testid=g1e-recs-not-built],[data-testid=g1e-recs],[data-testid=g1e-recs-error],[data-testid=g1e-recs-pending],[data-testid=g1e-recs-upstream]'
  snap recs
  evalp recs '() => { const e = document.querySelector("[data-testid=g1e-recs-empty],[data-testid=g1e-recs-not-built],[data-testid=g1e-recs],[data-testid=g1e-recs-error],[data-testid=g1e-recs-pending],[data-testid=g1e-recs-upstream]"); return e ? {testid: e.getAttribute("data-testid"), text: e.innerText} : null }'
  evalp body "$BODY_TEXT"
  end_row
}

# ---------- E-04 (browser part): R3's Compare with previous is disabled (F-055 AC-26.3) ----------
row_e04() {
  start_row E-04
  api run3 "/api/genie-one-eval/runs/$R3"
  local ref; ref="$(jget "$OUT/api-run3.json" 'd["run"]["question_set_ref"]')"
  api runs3 "/api/genie-one-eval/runs?limit=100&question_set_ref=$(urlq "$ref")"
  api report3 "/api/genie-one-eval/runs/$R3/report"
  pw goto "$BASE/?view=genie-one-eval&run=$R3&tab=report" >>"$OUT/cli.log" 2>&1
  wait_for "$SETTLED_REPORT"
  pw --raw run-code "$COMPARE_SETTLED" >"$OUT/probe-compare-wait.json" 2>>"$OUT/cli.log"
  snap report
  evalp report "$REPORT_PROBE"
  evalp compare "$COMPARE_PROBE"
  end_row
}

# ---------- E-10: R2's Report tab (F-055 AC-26.1, 26.2, 26.4) ----------
row_e10() {
  start_row E-10
  api run2 "/api/genie-one-eval/runs/$R2"
  local ref; ref="$(jget "$OUT/api-run2.json" 'd["run"]["question_set_ref"]')"
  api runs2 "/api/genie-one-eval/runs?limit=100&question_set_ref=$(urlq "$ref")"
  api report2 "/api/genie-one-eval/runs/$R2/report"
  api compare21 "/api/genie-one-eval/runs/$R2/compare?with=$R1"
  echo "$R1" >"$OUT/expected-with.txt"
  wc -l <"$REQLOG" | tr -d ' ' >"$OUT/reqlog-start.txt"     # the view's own calls start here
  pw goto "$BASE/?view=genie-one-eval&run=$R2&tab=report" >>"$OUT/cli.log" 2>&1
  wait_for "$SETTLED_REPORT"
  pw --raw run-code "$COMPARE_SETTLED" >"$OUT/probe-compare-wait.json" 2>>"$OUT/cli.log"
  snap report
  evalp report "$REPORT_PROBE"
  evalp compare-before "$COMPARE_PROBE"
  evalp body "$BODY_TEXT"
  if [[ "$(jget "$OUT/probe-report.json" 'd["state"]')" == ready ]]; then
    local dl="$RUN_DIR/E-10/download.md"
    probe copy-download "async page => { await page.context().grantPermissions(['clipboard-read', 'clipboard-write'], {origin: new URL(page.url()).origin}); const c = page.getByTestId('g1e-report-copy'); await c.click(); const label = await page.waitForFunction(() => { const t = document.querySelector('[data-testid=g1e-report-copy]').textContent; return t !== 'Copy' && t }, null, {timeout: 5000}).then(h => h.jsonValue()).catch(() => 'no change'); const clip = await page.evaluate(() => navigator.clipboard.readText()); const dp = page.waitForEvent('download', {timeout: 15000}); await page.getByTestId('g1e-report-download').click(); await page.getByTestId('g1e-report-download-md').click(); const d = await dp; await d.saveAs('$dl'); return {copyLabel: label, clipB64: Buffer.from(clip, 'utf8').toString('base64'), filename: d.suggestedFilename()} }"
    if [[ "$(jget "$OUT/probe-compare-before.json" 'd.get("disabled")')" == False ]]; then
      pw click "[data-testid=g1e-report-compare]" >>"$OUT/cli.log" 2>&1
      wait_for '[data-testid=g1e-compare][data-state=done],[data-testid=g1e-compare-not-built],[data-testid=g1e-compare-conflict],[data-testid=g1e-compare-error]'
      snap compare
      evalp compare '() => { const s = document.querySelector("[data-testid=g1e-compare],[data-testid=g1e-compare-not-built],[data-testid=g1e-compare-conflict],[data-testid=g1e-compare-error]"); const q = id => [...document.querySelectorAll("[data-testid=" + id + "-question]")].map(x => x.textContent); return {testid: s && s.getAttribute("data-testid"), state: s && s.getAttribute("data-state"), heading: (document.querySelector("[data-testid=g1e-compare-heading]") || {}).textContent || null, nothing: (document.querySelector("[data-testid=g1e-compare-nothing]") || {}).textContent || null, measures: [...document.querySelectorAll("[data-testid=g1e-compare-measure]")].map(m => ({id: m.getAttribute("data-measure"), label: m.firstElementChild.textContent, delta: m.querySelector("[data-testid=g1e-compare-measure-delta]").textContent, coverage: m.querySelector("[data-testid=g1e-compare-measure-coverage]").textContent})), toPass: q("g1e-compare-flipped-pass"), toFail: q("g1e-compare-flipped-fail"), text: s && s.innerText} }'
      evalp body-compare "$BODY_TEXT"
    fi
  fi
  end_row
}

# ---------- E-11: R1's Summary, Questions tab and the setup checklist (F-064 re-verify) ----------
row_e11() {
  start_row E-11
  api scorecard "/api/genie-one-eval/runs/$R1/scorecard"
  api run "/api/genie-one-eval/runs/$R1"
  api recommendations "/api/genie-one-eval/runs/$R1/recommendations"
  api config "/api/genie-one-eval/config"
  pw goto "$BASE/?view=genie-one-eval&run=$R1&tab=overview" >>"$OUT/cli.log" 2>&1
  # the Summary: settled once its answers and causes blocks are past loading, or the run has no headline
  wait_for '[data-testid=g1e-summary-none],[data-testid=g1e-answers-ai],[data-testid=g1e-answers-pending],[data-testid=g1e-answers-not-built],[data-testid=g1e-answers-error],[data-testid=g1e-answers-upstream]'
  wait_for '[data-testid=g1e-summary-none],[data-testid=g1e-causes-rows],[data-testid=g1e-causes-none],[data-testid=g1e-causes-unplaced],[data-testid=g1e-causes-not-built],[data-testid=g1e-causes-error],[data-testid=g1e-causes-upstream]'
  snap overview
  # clean(): an element's text without the glossary ⓘ and its explanation ([data-term]), as a reader sees the words
  evalp overview '() => { const clean = e => { if (!e) return null; const c = e.cloneNode(true); c.querySelectorAll("[data-term]").forEach(x => x.remove()); return c.textContent }; const t = id => clean(document.querySelector("[data-testid=" + id + "]")) || null; return {none: t("g1e-summary-none"), headline: {pct: t("g1e-headline-pct"), count: t("g1e-headline-count"), notEvaluable: t("g1e-headline-not-evaluable"), nothing: t("g1e-headline-none"), partial: !!document.querySelector("[data-testid=g1e-headline] [data-testid=g1e-partial-tag]")}, measures: [...document.querySelectorAll("[data-testid^=g1e-answers-]")].filter(r => r.tagName === "DIV" && r.querySelector("dt")).map(r => ({id: r.getAttribute("data-testid").replace("g1e-answers-", ""), label: clean(r.querySelector("dt")), value: clean(r.querySelector("dd"))})), answersPending: t("g1e-answers-pending"), uncalibrated: t("g1e-answers-uncalibrated"), notMeasured: t("g1e-not-measured"), causeRows: [...document.querySelectorAll("[data-testid=g1e-causes-row]")].map(b => ({category: b.getAttribute("data-category"), count: clean(b.querySelector("[data-testid=g1e-causes-count]"))})), causesWrong: t("g1e-causes-wrong"), causesNone: t("g1e-causes-none"), causesUnplaced: t("g1e-causes-unplaced")} }'
  pw click "getByRole('tab', { name: 'Questions' })" >>"$OUT/cli.log" 2>&1
  wait_for '[data-testid=g1e-questions-row],[data-testid=g1e-detail-panel-questions] p'
  snap questions
  evalp questions '() => ({selected: (document.querySelector("[role=tab][aria-selected=true]") || {}).textContent, rows: [...document.querySelectorAll("[data-testid=g1e-questions-row]")].map(r => r.getAttribute("data-question-id"))})'
  # The checklist lives on Setup and access (?setup=1), not on Home.
  pw goto "$BASE/?view=genie-one-eval&setup=1" >>"$OUT/cli.log" 2>&1
  wait_for '[data-testid=g1e-setup][data-state=ready],[data-testid=g1e-setup][data-state=needed],[data-testid=g1e-setup][data-state=failed]'
  # The groups open only when they need attention, and the SQL sits behind an admin's Show
  # SQL or, for anyone else, Request access. Open every group, then every Show SQL and Request access, so the code
  # blocks are on the page.
  pw --raw eval '() => { const g = [...document.querySelectorAll("[data-testid^=g1e-setup-group-][data-testid$=-toggle][aria-expanded=false]")]; g.forEach(t => t.click()); return g.length }' >"$OUT/probe-setup-expand.json" 2>>"$OUT/cli.log"
  pw --raw eval '() => { const b = [...document.querySelectorAll("[data-testid^=g1e-setup-show-sql-][aria-expanded=false], [data-testid=g1e-setup-request-access][aria-expanded=false]")]; b.forEach(t => t.click()); return b.length }' >"$OUT/probe-setup-reveal.json" 2>>"$OUT/cli.log"
  snap setup
  evalp setup '() => { const s = document.querySelector("[data-testid=g1e-setup]"); return {state: s && s.getAttribute("data-state"), admin: s && s.getAttribute("data-admin"), showSql: document.querySelectorAll("[data-testid^=g1e-setup-show-sql-]").length, request: (document.querySelector("[data-testid=g1e-setup-request-sql] pre") || {}).textContent || null, blocks: [...document.querySelectorAll("[data-testid^=g1e-setup-sql-]")].map(b => ({testid: b.getAttribute("data-testid"), pre: (b.querySelector("pre") || {}).textContent || null, button: (b.querySelector("button") || {getAttribute: () => null}).getAttribute("aria-label")}))} }'
  probe setup-copy "async page => { const b = page.locator('[data-testid^=g1e-setup-sql-] button, [data-testid=g1e-setup-request-sql] button').first(); if (await b.count() === 0) return {clicked: false}; await page.context().grantPermissions(['clipboard-read', 'clipboard-write'], {origin: new URL(page.url()).origin}); await b.click(); const clip = await page.evaluate(() => navigator.clipboard.readText()); const pre = await page.locator('[data-testid^=g1e-setup-sql-] pre, [data-testid=g1e-setup-request-sql] pre').first().textContent(); return {clicked: true, same: clip === pre, clipLen: clip.length} }"
  end_row
}

rows=("$ROW"); [[ "$ROW" == all ]] && rows=(E-02 E-03 E-04 E-10 E-11)
for r in "${rows[@]}"; do
  case "$r" in E-02) row_e02 ;; E-03) row_e03 ;; E-04) row_e04 ;; E-10) row_e10 ;; E-11) row_e11 ;; F-068) row_f068 ;; esac
done
pw close >/dev/null 2>&1

status=0
for r in "${rows[@]}"; do
  $PY "$HERE/browser_check.py" "$r" "$RUN_DIR/$r" --repeats "$REPEATS" | tee "$RUN_DIR/$r/result.txt"
  [[ "${PIPESTATUS[0]}" == 0 ]] || status=1
done
if [[ "$MODE" == live ]]; then
  kill "$PROXY_PID" 2>/dev/null; PROXY_PID=""
  $PY "$HERE/scan.py" --real "$RUN_DIR" "$QA_SCRATCH/.playwright-cli" "$LOGS" | tee "$RUN_DIR/scan.txt"
  [[ "${PIPESTATUS[0]}" == 0 ]] || { echo "browser_run: TOKEN SCAN FAILED: treat this run as failed and its files as secret"; status=1; }
  $PY "$HERE/redact.py" "$RUN_DIR" --app-url "$APP_URL" --run R1="$R1" --run R2="$R2" --run R3="$R3"
fi
echo "browser_run: $( [[ $status == 0 ]] && echo PASS || echo FAIL ) (out: $RUN_REL)"
exit $status
