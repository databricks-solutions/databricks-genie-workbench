# Genie One Eval: how the pieces meet

Genie One Eval asks Genie One a scoped set of known questions, records how each answer was produced, and grades the answer and its path. It also turns every miss into one ready-to-apply recommendation for the owner of the fix. It only reads the customer's workspace and writes only to its own schema and volume.

This page is a builder's map showing the main components and their responsibilities. The diagram is [diagram.svg](./diagram.svg).

## Components

**Genie One Eval view** (`frontend/src/pages/GenieOneEval.tsx`, `frontend/src/components/genie-one-eval/`; role app-frontend). A top-level view in the Genie Workbench app, shown only when the feature flag is on and the user has access. It includes the setup checklist, the runs list with a launch panel, run progress and a per-question table, scorecard tiles, the question drawer with the observed path, recommendation cards, the report and run comparison. Its types in `frontend/src/types/index.ts` mirror `backend/models.py` field for field.

**Eval API** (`backend/routers/genie_one_eval.py`, `backend/models.py`; role app-backend). FastAPI routes under `/api/genie-one-eval/*`. Every route passes `require_eval_access`: workspace admins and members of the optional `GENIE_ONE_EVAL_GROUP`, 403 for anyone else, 404 when `GENIE_ONE_EVAL_ENABLED` is off. It starts the job with `jobs.run_now`, reads results from Delta through the SQL warehouse, and probes grants for the setup checklist ([Permissions](../docs/platform/genie-one-eval/permissions.md)). It doesn't import the engine's evaluation logic.

**Evaluation job** (`genie-one-eval-runner`; `packages/genie-one-eval/src/genie_one_eval/jobs/`; role ai-engineer). One serverless job in the root bundle with four notebook tasks: prepare, ask, grade, publish. Each task reads and writes Delta rows keyed by `run_id`, so any task can be re-run without repeating finished work.

**Genie One target** (`genie_one_eval/targets/genie_one_mcp.py`; role ai-engineer). The only place that calls Genie One MCP, through Unity Gateway at `/ai-gateway/mcp-services/system.ai.genie_one_mcp`. It polls to completion, fetches rows per query item, backs off on HTTP 429, refreshes tokens, keeps at most 4 asks in flight per identity, and tags every request with a `User-Agent` run marker that joins gateway and audit rows later. Tests replace it with `FakeGenieOneTarget` over recorded, scrubbed fixtures.

**Graders and diagnosis** (`genie_one_eval/scorers/`, `attribution/`; role ai-engineer). Exact checks run first: rows against the reference query, citations against expected sources, then facts, sources, freshness and missing-versus-hidden. AI graders run through the gateway route and are labelled uncalibrated. Repeats are combined, and each miss gets one rule-based diagnosis.

**Recommendations and report** (`genie_one_eval/recommend/`, `report/`; role ai-engineer). One recommendation per diagnosis, with owner lookup, P0 lever artifacts and the leakage firewall, then a Markdown report with the 6 measures and the run's cost.

**Run store** (`genie_one_eval/store/`, Delta in `<catalog>.genie_one_eval`; role ai-engineer). `runs`, `questions`, `observations`, `scores`, `diagnoses` and `recommendations` tables. DDL is additive only. Question-set YAML and raw payloads live in volumes in the same schema.

**MLflow** (`genie_one_eval/tracing/`, `datasets/`, `versions/`; role ai-engineer). One experiment per scope, question sets as evaluation datasets, one trace per ask built after the fact, `mlflow.genai.evaluate` over recorded traces, and a context snapshot per scope. Delta stays the system of record; a tracing failure never fails a repeat (see [MLflow practices](../docs/platform/genie-one-eval/mlflow-practices.md)).

**Platform sources, read only.** Unity Catalog metadata, system tables (`system.access.audit`, `system.ai_gateway.usage`, `system.query.history`, `system.billing.usage`) and the Genie Agents Conversation API for hand-offs (M2).

**Install paths** (role platform, applied by a person). The bundle job and app settings, the notebook installer's job, and the schema, volumes and grants are human-gated changes. A person deploys the system through both the terminal deploy script and the notebook installer.

## How a run flows

1. An admin opens the view. `GET /config` reports whether the job and schema are configured and probes every grant. A missing required grant disables **Start**.
2. The admin picks a question set and repeats (default 2) and starts the run. `POST /runs` checks access and grants again, writes a `runs` row, and calls `jobs.run_now` with the declared job parameters.
3. **prepare** loads and validates the question set and snapshots it into `questions`.
4. **ask** asks every question the configured number of times through the Genie One target and writes one observation per repeat.
5. **grade** runs the checks, combines repeats and writes `scores` (M2: also joins gateway and audit rows and writes diagnoses).
6. **publish** marks the run finished (M2: writes recommendations, the report and its cost).
7. The view polls `GET /runs/{run_id}/progress` every 5 seconds while the run is in progress, then shows the per-question table from `GET /runs/{run_id}`.

## Security

| Call | Runs as | Why |
|---|---|---|
| User to the Eval API | The signed-in user, checked by `require_eval_access` | Only admins and the optional group see answers, which can hold business data |
| Eval API to the SQL warehouse, Jobs API and grant probes | App service principal | The engine's schema is granted only to that principal; users get no grant on it |
| Job tasks to Genie One MCP | Asking identity (the group chosen at run start) | Jobs can't run on behalf of a user; Genie One answers as the group, using that group's access |
| Metadata lookups | App service principal, as the metadata reader | Tells context that is missing from context hidden from the asking identity |

No code path writes outside `<catalog>.genie_one_eval` and its volumes, and a guard test checks every SQL statement the engine can issue.

