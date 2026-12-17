---
sidebar_position: 4
description: "The contracts/ folder: the versioned shapes the backend, the frontend and the engine share, the CHANGELOG rule, the parity tests that hold each side to them, and how to change an API safely."
---

# Contracts

The backend, the frontend and the engine agree on the shapes they exchange through versioned files in `contracts/`
at the repository root. Each side is tested against those files, so a change on one side that the others haven't
followed shows up as a failing test, not as a bug on a workspace. The files are read by tests only; neither installer
copies `contracts/` to the workspace (`scripts/deploy_lib/workspace_source.py`, `databricks.yml`).

## The files

| File | Defines | Mirrored in |
|---|---|---|
| `api/openapi.yaml` | The app's HTTP API under `/api/genie-one-eval` (OpenAPI 3.1): every route, its request and response schemas, and an example for each | `backend/models.py` (Pydantic), `frontend/src/types/index.ts` (TypeScript), `backend/routers/genie_one_eval*.py` |
| `uc/genie_one_eval.yaml` | The Unity Catalog tables and volumes of the engine's schema: columns, types, nullability, keys | `packages/genie-one-eval/src/genie_one_eval/store/ddl.py` |
| `package/question_set.yaml` | A question set (a benchmark's questions, expectations and personas) | `genie_one_eval/contracts/question_set.py` |
| `package/observation.yaml` | One repeat's recorded answer, citations, steps, SQL, results and hand-off | `genie_one_eval/contracts/observation.py` |
| `package/diagnosis.yaml` | The check IDs, the steps, the categories and the label rule | `genie_one_eval/contracts/diagnosis.py`, `attribution/rules.py` |
| `package/recommendation.yaml` | Recommendations, levers, the draft brief and the firewall gate | `genie_one_eval/contracts/recommendation.py`, `recommend/` |
| `package/fix_catalogue.yaml` | One row per kind of fix | `genie_one_eval/contracts/fix_catalogue.py` |
| `package/scope.yaml` | Scopes, their semantics records and the scope check | `genie_one_eval/contracts/scope.py` |
| `package/benchmark.yaml` | Benchmark items, golden routes, answer-key levels, qualification | `genie_one_eval/contracts/benchmark.py` |
| `package/job_params.yaml` | The runner's and the generate job's parameters, with defaults | `genie_one_eval/jobs/params.py`, `databricks.yml`, `scripts/deploy_lib/g1e_job.py` |
| `package/mlflow_conventions.yaml` | Every MLflow name the engine writes or reads: experiments, runs, traces, spans, tags, assessments, prompts | `genie_one_eval/contracts/mlflow_conventions.py` |
| `package/seeded_defects.yaml` | The seeded defects of the offline end-to-end check | `tests/e2e/g1e/seeded/` |
| `serving/genie_one_mcp.yaml` | Genie One's MCP wire format, as the engine calls it | `genie_one_eval/targets/genie_one_mcp.py` |
| `serving/genie_one_api.yaml` | The Genie One API calls the engine uses | `genie_one_eval/targets/genie_one_api.py` |
| `serving/eval_advisor.yaml` | The Eval Advisor agent's request and reply | `genie_one_eval/targets/eval_advisor.py`, `backend/services/genie_one_eval_chat/review*.py` |
| `consumers.yaml` | Which major version each reader pins, per file | the pin tests |
| `CHANGELOG.md` | One entry per version of every file | `scripts/guards/contracts_changelog.py` |

## Versions

Every file has a version: `info.version` in `api/openapi.yaml`, a top-level `version:` in the others. The rules
(also in `contracts/README.md`):

- **Any content change bumps the version** and adds a `CHANGELOG.md` entry headed with the file and the new version,
  for example `## api/openapi.yaml v1.228 (2026-12-17)`, saying what changed.
- **A breaking change bumps the major:** removing or renaming a table, column, route or field; changing a type or
  nullability; adding a required request field. Adding an optional field or a new route is a minor bump.
- **Readers pin a major.** `consumers.yaml` lists, per file, the major each reader was written for (`app-backend` is
  the backend, `app-frontend` the frontend, `ai-engineer` the engine, `qa` the contract tests); a package file may
  carry the same list inline as `consumers`. After a major bump, each reader adapts and then moves its pin.

`scripts/guards/contracts_changelog.py` runs first in `scripts/check.sh`. It fails when a file's version has no
CHANGELOG entry, when the CHANGELOG has fewer entries than it had at main's merge base or at `HEAD` (a script that
truncated it), when a heading still reads `vX.next`, or when `contracts/` is missing.

## What holds each side to the contracts

- **Loading.** Python tests load a contract through `tests/contract/g1e/_contracts.py` (`load_contract`, with a strict
  `date-time` check) or `backend/tests/_g1e_fakes.py` (`contract`); TypeScript tests through
  `frontend/test-support/g1e-contract.ts` (`loadContract`, `contractFiles`). A missing or malformed contract fails the
  test; nothing skips.
- **Every file parses.** `frontend/src/lib/g1e-contracts-parse.test.ts` parses every contract with js-yaml, the
  strictest of the parsers in use.
- **The API.** `tests/contract/g1e/test_api_contract_v1.py` checks the OpenAPI file itself; the backend's route tests
  (for example `backend/tests/test_wi_m2_28_genie_one_eval_m2_contracts.py`) validate each route's replies against its
  schema; the frontend's type tests compare `frontend/src/types/index.ts` with the schemas.
- **The tables.** `tests/contract/g1e/test_uc_contract_v1.py` and the store tests compare `store/ddl.py` with
  `uc/genie_one_eval.yaml`.
- **The package shapes.** `tests/contract/g1e/test_question_set_contract_v1.py`,
  `test_observation_contract_v1.py`, `test_m2_package_contracts_v1.py`, `test_m3_package_contracts_v1.py` and
  `test_job_params_contract_v1.py` compare the engine's models with their package files.
- **Pins.** `tests/contract/g1e/test_pin_rule.py` and `_contracts.py`'s `PINS` fail when a file's major moves past the
  version the tests were written for.

## Change an API safely

1. **Contract first.** Edit `contracts/api/openapi.yaml`: the route or schema, with an example. Bump `info.version`
   (major if breaking) and add the `CHANGELOG.md` entry.
2. **Backend models.** Mirror the schema in `backend/models.py`, field for field; the class name is the schema name.
3. **Frontend types.** Mirror it in `frontend/src/types/index.ts`; a `?` marks a property the schema doesn't require.
4. **Routes and services.** Implement the route in `backend/routers/genie_one_eval.py` (or `genie_one_eval_chat.py`)
   over a service in `backend/services/`, and the client call in `frontend/src/lib/`.
5. **Tests.** Add or update the route's test in `backend/tests/` and the screen's test in `frontend/src/`. Run
   `./scripts/check.sh`.
6. **Pins.** If you bumped a major, move the pins in `consumers.yaml` (and `PINS` in `tests/contract/g1e/_contracts.py`)
   once every reader has adapted.

A table change is the same with `contracts/uc/genie_one_eval.yaml` and `store/ddl.py`, and it is additive only: add a
nullable column, never drop or rename one, so an older job or app still works against the newer schema. A job
parameter change follows `contracts/package/job_params.yaml` and must reach both installers at once: `databricks.yml`
for the terminal install and `scripts/deploy_lib/g1e_job.py` for the notebook install. Deploy the job before the app
that sends the new key, because `run_now` refuses a key the job doesn't declare.
