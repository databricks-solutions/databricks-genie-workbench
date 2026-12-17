#!/usr/bin/env bash
# One read-only capture of the deployed app (qa's e60_browser.sh, ported): headless Chromium through the 127.0.0.1
# token proxy, with the pinned Playwright CLI, then a token scan of everything written. Starts nothing.
#
#   browser_capture.sh <run-dir outside the repo> <js: launch_f046.js | report_tab.js> <arg> <mode> <out-name>
#
# <arg> replaces __RUN_ID__ (a run_id for report_tab.js, the question_set_ref for launch_f046.js); <mode> replaces
# __MODE__ (report_tab.js: ready | no_report | running). Writes <run-dir>/browser/<out-name>.{json,yml,cli.log} and the
# proxy's request log (paths only). The CLI's own folder is created in <run-dir>, never in the repo.
set -uo pipefail
D=${1:?run-dir}; JS=${2:?js}; ARG=${3:?arg}; MODE=${4:?mode}; NAME=${5:?out-name}
REPO=$(cd "$(dirname "$0")/../../../.." && pwd)
case "$(cd "$D" 2>/dev/null && pwd)/" in "$REPO"/*) echo "run-dir must be outside the repo"; exit 2;; esac
OUT=$D/browser; PORT=${G1E_CAPTURE_PORT:-4196}
mkdir -p "$OUT"
[ -e "$OUT/$NAME.json" ] && { echo "$OUT/$NAME.json exists; use a new name"; exit 1; }
APP_URL=$(databricks apps get genie-workbench --profile "<dev-profile>" -o json | /usr/bin/python3 -c 'import json,sys; print(json.load(sys.stdin)["url"])')
CODE=$(sed -e "s|__RUN_ID__|$ARG|" -e "s|__MODE__|$MODE|" "$REPO/tests/e2e/g1e/pilot/$JS" | grep -v '^//')
pw() { npx -y @playwright/cli@0.1.22 -s=qa "$@"; }
cd "$D" || exit 2
/usr/bin/python3 -I "$REPO/tests/e2e/g1e/browser/proxy.py" --upstream "$APP_URL" --port "$PORT" --log "$OUT/$NAME.requests.log" --max-seconds 400 &
PROXY=$!
for _ in $(seq 1 15); do /usr/bin/curl -s -o /dev/null "http://127.0.0.1:$PORT/" && break; sleep 1; done
pw close > /dev/null 2>&1
pw open "http://127.0.0.1:$PORT/?view=genie-one-eval" > "$OUT/$NAME.cli.log" 2>&1 || echo "open failed"
pw --raw run-code "$CODE" > "$OUT/$NAME.json" 2>> "$OUT/$NAME.cli.log" || echo "capture failed (see $NAME.cli.log)"
pw snapshot --filename="browser/$NAME.yml" >> "$OUT/$NAME.cli.log" 2>&1
pw close >> "$OUT/$NAME.cli.log" 2>&1
kill $PROXY 2>/dev/null; wait $PROXY 2>/dev/null
/usr/bin/python3 -I -c "import json,sys; json.load(open(sys.argv[1])); print('capture is JSON')" "$OUT/$NAME.json" \
  || echo "capture isn't JSON: the row is BLOCKED"
/usr/bin/python3 -I "$REPO/tests/e2e/g1e/browser/scan.py" --real "$OUT" "$D/.playwright-cli"; echo "scan exit: $?"
