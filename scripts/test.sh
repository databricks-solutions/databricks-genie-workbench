#!/usr/bin/env bash
# Run the offline suites: backend/tests, packages/genie-space-optimizer/tests,
# packages/genie-one-eval/tests, the Genie One Eval contract tests in
# tests/contract/g1e, the installer tests in scripts/tests, and the MVP journeys
# in tests/journeys (they record the route replies check.sh's screens
# step renders, in tests/journeys/.out). The rest of tests/ (deployed e2e) is
# not run by default.
# Usage: ./scripts/test.sh [pytest args...]
#   ./scripts/test.sh                          # run all six suites
#   ./scripts/test.sh -v                       # verbose
#   ./scripts/test.sh -k scanner               # run only scanner tests
#   ./scripts/test.sh backend/tests            # run one suite
#   G1E_TEST_SERIAL=1 ./scripts/test.sh        # run serial
#   G1E_TEST_WORKERS=2 ./scripts/test.sh       # run with 2 xdist workers
#
# Every run ends by printing its 30 slowest tests (--durations=30).
# Parallel by default: `-n 6 --dist loadfile`, with pytest-xdist from the dev
# extra. G1E_TEST_WORKERS sets the worker count (a positive integer, default 6);
# G1E_TEST_SERIAL=1 wins over it and runs serial. No test imports xdist. Serial
# and parallel give the same counts.
#
# Runs through `uv run --frozen --extra dev` so the lockfile is enforced and the
# dev extra is present. The `--extra dev` is NOT optional: the root pytest config
# sets `asyncio_mode = "auto"`, which needs pytest-asyncio. Without the extra,
# pytest warns "Unknown config option: asyncio_mode" and every async backend test
# fails on an uncollectable coroutine — failures that look like code defects
# and are not. Invoke the suites through this script rather than calling pytest
# directly, so that flag cannot be forgotten.

set -euo pipefail
cd "$(dirname "$0")/.."

# MLflow decides at import whether to start its telemetry thread, and its own test detection
# (PYTEST_CURRENT_TEST) isn't set yet during collection, so every test process would send usage
# events over HTTPS from a daemon thread, into whatever test is running when it flushes.
export MLFLOW_DISABLE_TELEMETRY=true

# Root pyproject pins testpaths to backend/tests only, so name every suite unless
# the caller chose paths of their own. Keyed on "did an argument name something
# that exists on disk", not on "were there any arguments" — otherwise a bare flag
# like -q suppresses the defaults and silently runs the backend suite alone.
caller_chose_paths=0
for arg in "$@"; do
    if [ -e "$arg" ]; then
        caller_chose_paths=1
        break
    fi
done

workers="${G1E_TEST_WORKERS:-6}"
case "$workers" in
    ''|*[!0-9]*|0)
        echo "G1E_TEST_WORKERS must be a positive integer, got '$workers'" >&2
        exit 2
        ;;
esac

xdist=(-n "$workers" --dist loadfile)
if [ "${G1E_TEST_SERIAL:-}" = "1" ]; then
    xdist=()
fi

# Expanded as two separate branches rather than an array that may be empty:
# bash 3.2 (still the /bin/bash on macOS) treats "${empty[@]}" as an unbound
# variable under `set -u`, so the arrays that may be empty expand as
# ${a[@]+"${a[@]}"}.
if [ "$caller_chose_paths" -eq 1 ]; then
    exec uv run --frozen --extra dev python -m pytest ${xdist[@]+"${xdist[@]}"} --durations=30 "$@"
fi
exec uv run --frozen --extra dev python -m pytest ${xdist[@]+"${xdist[@]}"} \
    backend/tests packages/genie-space-optimizer/tests packages/genie-one-eval/tests \
    tests/contract/g1e scripts/tests tests/journeys --durations=30 "$@"
