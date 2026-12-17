#!/usr/bin/env bash
# Run the project's regular checks, and stop at the first failure. Steps are numbered as the messages name them:
#   0. the quick guards: scripts/guards/conflict_markers.py (no committed merge-conflict marker in a tracked file) and
#      scripts/guards/contracts_changelog.py (every contract version has its CHANGELOG entry, and none were lost)
#   1. ./scripts/test.sh (backend, GSO, Genie One Eval and the g1e contract suites)
#   2. cd frontend && npm test (vitest over frontend/src)
#   3. the page specs in tests/frontend, run against frontend/src with their own
#      config: npx vitest run --config ../tests/frontend/vitest.config.ts
#   4. cd frontend && npm run lint
#   5. cd frontend && npm run build
#   6. the journeys' screens half: npx vitest run --config ../tests/journeys/vitest.config.ts, which
#      renders the route replies step 1's tests/journeys recorded (tests/journeys/.out)
# They run in the order 0, 2, 3, 4, 5, 1, 6: the quick guards and the frontend steps first, then the python suites,
# then the screens half, which needs the replies the python suites' journeys just wrote.
# Usage: ./scripts/check.sh [--full]   (--full runs steps 1-6 even when the ledger has a green run of this hash)
#
# Steps 2-6 need frontend/node_modules (cd frontend && npm ci) and must not install anything. A checkout without them
# skips those steps and says so.
#
# One run at a time: a lock in the git common dir (scripts/check_lock.sh) refuses a second run while the first holds it.
#
# The ledger (scripts/check_ledger.py) records which test-input hashes had every step green. Step 0 always runs.
# Then, if the ledger has a green run of this input hash and the tree has frontend/node_modules, steps 1-6 are
# reused: skipped, and the commit of that green run is printed. Otherwise, or with --full, every step runs, and a
# green run is recorded. A run without frontend/node_modules never records green and never reuses.
set -euo pipefail
cd "$(dirname "$0")/.."

full=0
for arg in "$@"; do
    case "$arg" in
        --full) full=1 ;;
        *) printf 'usage: scripts/check.sh [--full]\n' >&2; exit 2 ;;
    esac
done

step() { printf '\n== check: %s\n' "$*"; }

. scripts/check_lock.sh
lock="$(git rev-parse --git-common-dir)/g1e-check.lock"
check_lock_acquire "$lock" || exit 2
trap 'check_lock_release "$lock"' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

input_hash="$(python3 -I scripts/check_ledger.py hash)"

# A committed merge-conflict marker fails here, before any suite: YAML parsers can let one through.
step "no conflict markers: scripts/guards/conflict_markers.py"
python3 -I scripts/guards/conflict_markers.py

# The contracts CHANGELOG is whole: every version has its entry, it has no fewer entries than at main's merge base or
# HEAD, and no heading still reads vX.next.
step "contracts changelog: scripts/guards/contracts_changelog.py"
python3 -I scripts/guards/contracts_changelog.py

frontend=0
if [ -d frontend/node_modules ]; then
    frontend=1
fi

green_at=""
if [ "$frontend" = 1 ] && [ "$full" = 0 ]; then
    green_at="$(python3 -I scripts/check_ledger.py lookup "$input_hash" || true)"
fi

if [ -n "$green_at" ]; then
    printf '\n== check: steps 1-6 green at %s for input hash %s; reused\n' "$green_at" "$input_hash"
    printf '\n== check: all steps passed\n'
    exit 0
fi

if [ "$frontend" = 1 ]; then
    step "frontend: npm test"
    (cd frontend && npm test)

    step "qa page specs: tests/frontend"
    (cd frontend && npx vitest run --config ../tests/frontend/vitest.config.ts)

    step "frontend: npm run lint"
    (cd frontend && npm run lint)

    step "frontend: npm run build"
    (cd frontend && npm run build)
fi

step "scripts/test.sh"
./scripts/test.sh -q

if [ "$frontend" = 1 ]; then
    step "MVP journeys, the screens half: tests/journeys"
    (cd frontend && npx vitest run --config ../tests/journeys/vitest.config.ts)

    python3 -I scripts/check_ledger.py record-green "$input_hash" "$(git rev-parse HEAD)"
    printf '\n== check: all steps passed\n'
else
    printf '\n== check: SKIPPED frontend steps 2-6: no frontend/node_modules here (cd frontend && npm ci)\n'
fi
