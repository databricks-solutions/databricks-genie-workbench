#!/usr/bin/env bash
# Dry run of browser_run.sh against mock_api.py (the trunk's built frontend + openapi examples). No proxy, no token.
#
#   HARNESS=<harness workspace> perl -e 'alarm 600; exec @ARGV' bash tests/e2e/g1e/browser/browser_dryrun.sh <dist> <openapi.yaml> [report] [recs] [rows]
#     <dist>      the trunk's frontend/dist, built in a git-archive copy (README "Dry run")
#     report      text (default) | null | 501      recs  empty (default) | example | 501
#     rows        all (default) or one row
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd -P)"
DIST="${1:?usage: browser_dryrun.sh <dist> <openapi.yaml> [report] [recs] [rows]}"
OPENAPI="${2:?usage: browser_dryrun.sh <dist> <openapi.yaml> [report] [recs] [rows]}"
REPORT="${3:-text}"; RECS="${4:-empty}"; ROWS="${5:-all}"
PORT="${MOCK_PORT:-4180}"
[[ -n "${HARNESS:-}" && -x "${HARNESS:-}/bin/pw.sh" ]] || { echo "browser_dryrun: HARNESS is unset or has no bin/pw.sh" >&2; exit 2; }
export HARNESS
LOGS="$HARNESS/work/genie-one-eval/scratch/qa/e2e-browser/logs"   # never inside the repo
mkdir -p "$LOGS"
LOG="$LOGS/mock-$(date +%Y%m%dT%H%M%S)-$REPORT-$RECS.log"
python3 -I "$HERE/mock_api.py" --dist "$DIST" --openapi "$OPENAPI" --port "$PORT" --log "$LOG" \
  --report "$REPORT" --recs "$RECS" --max-seconds 600 &
MOCK_PID=$!
trap 'kill $MOCK_PID 2>/dev/null' EXIT
for _ in $(seq 1 40); do curl -s -o /dev/null "http://127.0.0.1:$PORT/" && break; sleep 0.25; done
env -u R1 -u R2 -u R3 MOCK=1 MOCK_LOG="$LOG" APP_URL="http://127.0.0.1:$PORT" \
  R1=11111111-1111-4111-8111-111111111111 R2=22222222-2222-4222-8222-222222222222 R3=33333333-3333-4333-8333-333333333333 \
  bash "$HERE/browser_run.sh" "$ROWS"
