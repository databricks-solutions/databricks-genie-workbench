---
sidebar_position: 5
description: "How to check a change to Genie One Eval: scripts/check.sh step by step, the test suites and layers, the guards, the planted-fault runs, and the opt-in live tests."
---

# Contributing and testing

Everything here runs offline, with no workspace, unless it says otherwise. Install from the lockfiles first:

```bash
uv sync --frozen --extra dev --all-packages     # from the repo root
cd frontend && npm ci && npm --prefix lint ci   # the app's packages, then the lint tools
```

## `scripts/check.sh`

`./scripts/check.sh` is the one command that says a change is ready. It stops at the first failure.

| Step | Runs | Why |
|---|---|---|
| 0 | `scripts/guards/conflict_markers.py` | No tracked file holds a committed merge-conflict marker. YAML parsers can let one through, so a test wouldn't catch it. |
| 0 | `scripts/guards/contracts_changelog.py` | Every contract version in `contracts/` has its `CHANGELOG.md` entry, the CHANGELOG has no fewer entries than at main's merge base or `HEAD`, and no heading still reads `vX.next`. |
| 2 | `cd frontend && npm test` | Vitest over `frontend/src`. |
| 3 | `npx vitest run --config ../tests/frontend/vitest.config.ts` | The page specs in `tests/frontend/`, run against `frontend/src`. |
| 4 | `cd frontend && npm run lint` | ESLint, from `frontend/lint/`. |
| 5 | `cd frontend && npm run build` | The production build (`tsc -b`, then Vite). |
| 1 | `./scripts/test.sh -q` | The six Python suites below. |
| 6 | `npx vitest run --config ../tests/journeys/vitest.config.ts` | The journeys' screens: renders the route replies step 1's journeys recorded in `tests/journeys/.out`. |

The steps run in the order 0, 2, 3, 4, 5, 1, 6: the quick guards and the frontend first, then the Python suites, then
the screens that need the replies the Python journeys just wrote.

- **The ledger.** `scripts/check_ledger.py` hashes the tracked files a check reads (everything under `backend/`,
  `packages/`, `frontend/`, `tests/`, `scripts/` and `contracts/`, plus the root config and lockfiles). After a green
  run with `frontend/node_modules` present it records that hash, and the next run of the same hash reuses steps 1 to
  6 (step 0 always runs). Docs-only changes keep the hash. `./scripts/check.sh --full` runs everything regardless.
- **The lock.** `scripts/check_lock.sh` allows one check at a time per repository (the lock is in the git common
  directory, so it covers every worktree).
- **Without `frontend/node_modules`,** steps 2 to 6 are skipped, the run says so, and nothing is recorded.
- **Node.** CI runs Node 20. On newer Node (seen on v25) the built-in `localStorage` shadows jsdom's and the release
  check's tests fail; run `NODE_OPTIONS=--no-experimental-webstorage ./scripts/check.sh` to match CI.

## The Python suites: `scripts/test.sh`

```bash
./scripts/test.sh                        # all six suites
./scripts/test.sh -k scope_check         # a selection
./scripts/test.sh packages/genie-one-eval/tests/unit/test_wi_m3g_25_scope_check.py   # naming a path runs only it
G1E_TEST_WORKERS=2 ./scripts/test.sh     # xdist worker count (default 6)
G1E_TEST_SERIAL=1 ./scripts/test.sh      # serial; wins over G1E_TEST_WORKERS
```

The suites are `backend/tests`, `packages/genie-space-optimizer/tests`, `packages/genie-one-eval/tests` (`unit/`,
`fixtures/`, `hygiene/`), `tests/contract/g1e`, `scripts/tests` and `tests/journeys`. They run in parallel
(`-n 6 --dist loadfile`) and end by printing the 30 slowest tests. Use the script, or call pytest as
`uv run --frozen --extra dev pytest`: without the dev extra, `pytest-asyncio` is missing and every async backend test
fails, which is an invocation problem, not a code one.

## Test layers

| Layer | Where | What it proves |
|---|---|---|
| Unit | `packages/genie-one-eval/tests/unit/`, `backend/tests/`, `scripts/tests/` | One module's rules, with fakes injected at its I/O boundary (`store/fake.py` is an in-memory SQL engine; `targets/fake.py` answers from recorded fixtures). |
| Property | Tests that use Hypothesis (`@given`) | An invariant over generated inputs, for rules where examples are too few. |
| Contract parity | `tests/contract/g1e/`, and parity tests in `backend/tests/` and `frontend/src/` | The backend's models, the frontend's types, the DDL and the routes agree with `contracts/`. See [Contracts](./contracts.md). |
| Fixtures and hygiene | `packages/genie-one-eval/tests/fixtures/`, `packages/genie-one-eval/tests/hygiene/` | Recorded Genie One replies replay offline; no committed fixture holds a real host, email, workspace ID or identifier. |
| Journeys | `tests/journeys/` | A whole journey through the real routes and the real job phases on the in-memory store, with stand-ins only at the workspace boundary; it records the route replies the screens step renders. |
| Page specs | `tests/frontend/` | Screens rendered against recorded replies. |
| Live (opt-in) | `tests/e2e/`, `tests/test_e2e_deployed.py`, `packages/genie-one-eval/tests/unit/test_task7_trial_live.py` | Real workspace behaviour. Never part of `check.sh` or CI. |

## Guards

Besides step 0's two guards, `scripts/guards/no_generated_benchmarks.py` refuses a committed generated benchmark: a
benchmark item may sit only in `contracts/` (the contracts' own examples) or `packages/genie-one-eval/tests/fixtures/`,
and only with `main.demo` references. Its tests are `scripts/tests/test_wi_m3g_20_no_generated_benchmarks.py`.

## Planted faults

A passing test only proves something if it can fail. The plant modules make one deliberate change to one source file
in a throwaway copy and require a named test to fail on an assertion, with clean controls before and after. They
aren't part of `check.sh`; run them when you change a check a plant covers:

```bash
uv run --frozen --extra dev python -I scripts/run_plants.py /tmp/plants-run            # every plant module
uv run --frozen --extra dev python -I scripts/run_plants.py /tmp/plants-run plants_chat_runtime
```

`tests/mutation/README.md` lists the families and how to add a plant.

## Live tests

| Test | Needs | Run |
|---|---|---|
| `tests/e2e/` (marked `e2e`; `slow` ones spend workspace budget) | The env vars each test names | `uv run --frozen --extra dev python -m pytest tests/e2e -m e2e` |
| `tests/test_e2e_deployed.py` | `GENIE_E2E_APP_URL`, `GENIE_E2E_PROFILE` | `uv run --frozen python tests/test_e2e_deployed.py` |
| `test_task7_trial_live.py` (the structured-judge trial; it spends) | `G1E_TASK7_PROFILE`, `G1E_TASK7_ENDPOINT`, `G1E_TASK7_WAREHOUSE`, `G1E_TASK7_CAP_USD`, `G1E_TASK7_OUT` | See the test's docstring |

Everything else needs a deployed app: deploy with `./scripts/deploy.sh --update` (or rerun `notebooks/install.py`)
and check in the app. There's no local dev server.

## Changing things safely

- **An API, a table or a record:** follow [Contracts](./contracts.md#change-an-api-safely).
- **A dependency:** follow the Dependency Security Policy in `AGENTS.md` (exact pins, the lockfiles, `requirements.txt`
  regenerated from `uv.lock`, and each job's `requirements-job.txt`).
- **A check that a plant covers:** rerun its plant module.
- **Docs:** the pages under `docs/docs/platform/genie-one-eval/` are the documentation. `backend/tests/test_wi_m1_17_genie_one_eval_grants.py`
  reads [Permissions](./permissions.md)' section 3, `tests/contract/g1e/test_s004_qa_invariant.py` reads the
  not-evaluable reasons in [Architecture](./architecture.md), and `frontend/src/components/genie-one-eval/v2/shell/shell.test.tsx`
  reads the terms table in the [reference](./guide/reference.md), so keep those structures when you edit them.
