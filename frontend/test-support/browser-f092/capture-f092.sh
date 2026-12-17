#!/usr/bin/env bash
# F-092 browser check: runs capture-f092.js once per view (light and dark,
# 1280 and 860 px) through a Playwright CLI, then splits and checks the results.
#
#   F092_PW="<playwright-cli command>" capture-f092.sh <new, empty out folder> [script] [views]
#
# F092_PW is the CLI to run, word-split: in the harness,
#   F092_PW="env HARNESS_PROJECT=genie-one-eval <harness>/bin/pw.sh app-frontend"
# The app must be on http://localhost:5173 (vite) with the api mock behind it.
# script defaults to this folder's capture-f092.js (a plant run passes its own copy,
# as an absolute path); views is a space-separated list of theme:width, default all
# four. Views can be captured in separate calls into one folder, but a view already
# captured there is refused: nothing is ever overwritten or deleted, so use a new
# folder for a new run. The split and the checks read every run in the folder.
# Exit 1 when a state errors, overflows, shows a raw detail, or a probe or stale
# state fails its check (probes-f092.mjs).
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd -P)"
[[ -n "${F092_PW:-}" ]] || { echo "error: set F092_PW to the Playwright CLI command" >&2; exit 2; }
read -r -a PW_CMD <<< "$F092_PW"
pw() { "${PW_CMD[@]}" "$@"; }
OUT="${1:?usage: capture-f092.sh <out folder> [script] [views]}"
SCRIPT="${2:-$HERE/capture-f092.js}"
VIEWS="${3:-light:1280 dark:1280 light:860 dark:860}"
mkdir -p "$OUT"
OUT="$(cd "$OUT" && pwd -P)"
for view in $VIEWS; do
  if [[ -e "$OUT/run-${view%%:*}-${view#*:}.txt" ]]; then echo "error: $view is already captured in $OUT; use a new folder" >&2; exit 2; fi
done
pw close > /dev/null 2>&1 || true
pw open "http://localhost:5173/?view=genie-one-eval" > /dev/null
for view in $VIEWS; do
  theme="${view%%:*}"; width="${view#*:}"
  pw set-color-scheme "$theme" > /dev/null
  pw resize "$width" 900 > /dev/null
  pw run-code --filename="$SCRIPT" > "$OUT/run-$theme-$width.txt" 2>&1
  pw console error > "$OUT/console-$theme-$width.txt" 2>&1 || true
  echo "captured $theme $width"
done
pw close > /dev/null 2>&1 || true
status=0
node "$HERE/split-f092.mjs" "$OUT/screens" "$OUT"/run-*.txt || status=1
node "$HERE/probes-f092.mjs" "$OUT"/run-*.txt > "$OUT/probes.txt" || status=1
tail -1 "$OUT/probes.txt"
exit "$status"
