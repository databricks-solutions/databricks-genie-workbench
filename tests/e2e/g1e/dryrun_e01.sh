#!/usr/bin/env bash
# E-01's self-test: tests/e2e/g1e/test_dev_api_contract.py against stub_api.py, which serves openapi's own
# examples. The clean stub must pass; each plant must fail it.
#
#   perl -e 'alarm 600; exec @ARGV' bash tests/e2e/g1e/dryrun_e01.sh [<python>]
#   <python>: the qa venv's python (default: <repo>/.venv/bin/python). Output: $TMPDIR, never the repo.
set -u
HERE="$(cd "$(dirname "$0")" && pwd -P)"
QA="$(cd "$HERE/../../.." && pwd -P)"                 # tests/e2e/g1e -> the repo root
PY="${1:-$QA/.venv/bin/python}"
OUT="$(mktemp -d "${TMPDIR:-/tmp}/g1e-dryrun-e01.XXXXXX")"
PORT="${STUB_PORT:-18741}"
export G1E_DEV_BASE_URL="http://127.0.0.1:$PORT" G1E_R1=3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b G1E_R2=3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b
export G1E_QUESTION_SET_REF=/Volumes/main/genie_one_eval/question_sets/finance.yaml
fails=0
for plant in none drop_run_status bad_datetime unknown_200; do
  if [ "$plant" = none ]; then "$PY" -I "$HERE/stub_api.py" "$QA/contracts/api/openapi.yaml" "$PORT" &
  else "$PY" -I "$HERE/stub_api.py" "$QA/contracts/api/openapi.yaml" "$PORT" --plant "$plant" & fi
  STUB=$!
  sleep 1
  (cd "$QA" && perl -e 'alarm 300; exec @ARGV' "$PY" -m pytest -p no:cacheprovider -p no:randomly -q -rs \
     tests/e2e/g1e/test_dev_api_contract.py > "$OUT/e01-$plant.txt" 2>&1)
  code=$?
  echo "plant=$plant: pytest exit $code; $(tail -1 "$OUT/e01-$plant.txt")"
  if [ "$plant" = none ] && [ "$code" -ne 0 ]; then fails=$((fails + 1)); echo "  FAIL: the clean stub must pass"; fi
  if [ "$plant" != none ] && [ "$code" -eq 0 ]; then fails=$((fails + 1)); echo "  FAIL: plant $plant wasn't caught"; fi
  kill "$STUB"
  wait "$STUB" 2>/dev/null
done
echo "dryrun_e01: $([ "$fails" -eq 0 ] && echo PASS || echo "FAIL ($fails)") (logs: $OUT)"
exit $(( fails > 0 ))
