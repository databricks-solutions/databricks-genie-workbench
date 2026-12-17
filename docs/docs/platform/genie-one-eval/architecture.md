---
sidebar_position: 2
description: "How Genie One Eval works end to end: the components, one run from scope to retest, grading and diagnosis, identity and access, tracing, Chat, the Eval Advisor, storage, and why it's built this way."
---

# Architecture

Genie One Eval asks Genie One a known set of questions about your data, as a group you choose, and grades each
answer and the path Genie One took to it. Every miss gets one cause and one proposed fix, addressed to the person
who owns the asset that needs it. The app never applies a fix: an owner applies it, and a retest shows whether it
helped.

This page explains how that works in the code. The [user guide](./guide/overview.md) explains it from the screens;
the [module map](./module-map.md) lists every module; [Contracts](./contracts.md) covers the shapes the parts
exchange.

## 1. The parts

```mermaid
flowchart LR
  subgraph App["Databricks App (FastAPI + React)"]
    UI["React screens<br/>frontend/src/components/genie-one-eval"]
    R["Routers<br/>backend/routers/genie_one_eval*.py"]
    SV["Services<br/>backend/services/genie_one_eval_*"]
    UI --> R --> SV
  end
  SV -->|"Jobs API, as the app service principal"| RUN["genie-one-eval-runner<br/>prepare → ask → grade → publish"]
  SV -->|"Jobs API"| GEN["genie-one-eval-generate<br/>generate"]
  RUN -->|"one-time asking run,<br/>run_as the asking group"| ASK["run_ask_as_group"]
  ASK -->|"MCP through Unity AI Gateway"| G1["Genie One"]
  RUN --> DELTA[("Delta tables<br/>&lt;catalog&gt;.genie_one_eval")]
  GEN --> DELTA
  RUN --> MLF[("MLflow experiment<br/>per benchmark")]
  SV --> DELTA
  SV --> LB[("Lakebase<br/>genie schema")]
```

| Part | Where | What it does |
|---|---|---|
| Screens | `frontend/src/components/genie-one-eval/` (current screens under `v2/`), `frontend/src/pages/GenieOneEval*.tsx`, `frontend/src/lib/genie-one-eval*.ts` | Scopes, benchmarks, runs, results, fixes, Setup and Chat. Display rules that compute a number a person reads live in `frontend/src/lib/`, next to their tests. |
| Routers | `backend/routers/genie_one_eval.py` (`/api/genie-one-eval/*`), `backend/routers/genie_one_eval_chat.py` (`/api/genie-one-eval/chat/*`) | Thin HTTP layer over the services, following `contracts/api/openapi.yaml`. Every route runs the access gate first. |
| Services | `backend/services/genie_one_eval_*.py`, `backend/services/genie_one_eval_chat/` | Reads and writes the engine's tables, starts jobs, checks access and grants, redacts, and runs Chat and the Eval Advisor. |
| Engine | `packages/genie-one-eval/src/genie_one_eval/` | The evaluation itself: generating benchmarks, asking, tracing, grading, diagnosing, recommending, verifying. Built as a wheel the jobs install. |
| Jobs | `genie-one-eval-runner`, `genie-one-eval-generate` | Serverless jobs whose notebook tasks call the engine (`jobs/run_*.py`, `jobs/entry.py`). |
| Contracts | `contracts/` | Versioned shapes of the API, the tables, the package records and the serving endpoints. Read by tests only. |

The engine is a separate package from Auto-Optimize (`packages/genie-space-optimizer/`) and imports nothing from
it. Auto-Optimize tunes one Genie Agent; Genie One Eval evaluates Genie One across a scope of assets.

## 2. One run, end to end

### Scope

A scope names the assets to test: domains, catalogs, schemas, tables, views, metric views, Genie Agents and
dashboards (`contracts/package/scope.yaml`). `generate/scope.py` resolves it to a closed asset list with a reason
for each asset, and `generate/scope_check.py` grades its readiness as Ready, Thin or Can't plan. The backend service
is `backend/services/genie_one_eval_scopes.py`.

### Benchmark

A benchmark is a versioned set of questions with known good answers. It's either written by a person (in Chat, or
as a YAML question set in the `question_sets` volume) or generated from the scope by the `genie-one-eval-generate`
job (`generate/`):

1. **Read semantics.** Each asset's own definitions: a metric view's measures and dimensions
   (`generate/semantics.py`), a table's columns and keys (`generate/table_semantics.py`), a Genie Agent's curated
   SQL (`generate/curated_sql.py`), a dashboard's datasets (`generate/dashboard_semantics.py`).
2. **Plan.** `generate/plan.py` chooses the cells to cover and estimates their cost.
3. **Route.** `generate/route.py` computes each answer key from the scope's own assets: a read-only `MEASURE`
   query over a metric view (`generate/measure_sql.py`) or a `SELECT` over one table (`generate/table_sql.py`),
   with no model call. The key's level (Certified, Defined or Inferred, `generate/levels.py`) says how much the key
   can be trusted.
4. **Phrase.** `generate/phrase.py` writes the question from the route's meaning, never from the key, so the
   question can't leak the answer.
5. **Qualify.** `generate/qualify.py` and `generate/qualify_checks.py` set aside questions whose key isn't stable or
   whose wording is ambiguous.
6. **Store.** `generate/store.py` writes the benchmark version; each version is also an MLflow evaluation dataset
   (`datasets/mlflow_uc.py`).

### Start

`POST /api/genie-one-eval/runs` checks access, chooses the asking group (`genie_one_eval_asking.choose`: the named
group, else the scope's last one, else the default group `G1E_DEFAULT_ASK_GROUP`), writes the `runs` row and starts
`genie-one-eval-runner` through the Jobs API as the app's service principal (`genie_one_eval_jobs.py`). The job's
parameters are `contracts/package/job_params.yaml`: `run_id`, `catalog`, `schema`, `question_set_ref`, `repeats`
(default 2), `concurrency` (default 4), `warehouse_id`, `llm_endpoint`, `experiment_folder` and `clear_history`
(default true). The router sends only keys the job declares, because `run_now` fails on an undeclared key.

### Prepare, ask, grade, publish

`pipeline.py` runs the four phases. Each phase reads what it needs from the tables, so any phase can be re-run on
its own: prepare and grade upsert by key, and ask skips repeats already answered. A phase failure sets
`runs.status = failed` with the phase's name and message; nothing is swallowed.

- **Prepare** validates the question set, creates the benchmark's MLflow experiment if it's missing
  (`tracing/experiment.py`) and records the run's pins (`pins.py`: timezone and warehouse).
- **Ask** never asks as the app. For each asking group, the ask task (the service principal) submits one one-time
  run with `run_as.group_name` (`group_ask.py`). That run clears the group's Genie One history (`history.py`), then
  asks the questions in slices that never overlap, through `jobs/run_ask_as_group.py`. The child writes no table: it
  exits with its observations, and the submitter reads them back and writes them. The child gets only the question
  texts, repeats and order, never expectations, reference SQL or result shapes. Each question is asked `repeats`
  times through Genie One's MCP server on Unity AI Gateway (`targets/genie_one_mcp.py`); one observation per repeat
  records the answer, citations, progress steps, SQL, result rows and any hand-off to a Genie Agent
  (`contracts/observation.py`).
- **Grade** runs the checks (section 3), joins the traces and system tables (section 5), combines repeats and
  diagnoses each miss.
- **Publish** drafts the recommendations (section 4), computes the scorecard (`report/scorecard.py`), the cost
  (`report/cost.py`) and the Markdown report (`report/markdown.py`), and, while publishing is on (by default: the
  `app_settings` key `publication_writer` is unset or `single_install`), writes the run's evaluation results through the staged-then-committed
  writer in `store/publication.py` (a committed run is never overwritten, and a reader never falls back to unverified
  rows).

### Fix and retest

An owner applies a fix outside the app and marks it applied (`POST /recommendations/{recommendation_id}/applied`,
`genie_one_eval_fixes.py`). A retest asks the fix's target questions again, with a control set of questions the
fix doesn't target (`verify/control.py`), and `verify/verdict.py` gives the fix's verdict: helped, no effect or
regressed.

## 3. Grading

The grading cascade is in `scorers/`. Exact checks run first and decide whenever the evidence allows; AI judges run
only for what exact checks can't decide.

- **Exact checks** are code: the row match against the reference query's result (`scorers/exact.py`, matching by
  projection, with cell normalisation and row hashing shared with the target in `contracts/rows.py`), the cited
  sources against the expected sources (`scorers/sources.py`, `rules/sources.py`), missing versus hidden assets
  (`scorers/exists.py`), freshness and definition agreement (`scorers/freshness.py`), and the facts check
  (`scorers/facts.py`), which checks the numbers and quoted values an expected fact names
  (`contracts/checkable.py`).
- **AI judges** are MLflow judges inside `mlflow.genai.evaluate` (`scorers/judges.py`, `scorers/feedback.py`). Each
  is built with `make_judge` on the Unity AI Gateway route (`scorers/ai.py`), with the grader prompts versioned in
  code and pinned in the Prompt Registry (`scorers/prompts/`). A judge's result is `uncalibrated` until the judge
  passes calibration against value-level exact checks (`scorers/calibration.py`, `scorers/calibrate_run.py`).
- **Repeats** are combined by `attribution/combine.py`: a check passes for a question only when it passes on every
  evaluable repeat, and the question is inconsistent when repeats disagree on any check, their headline values or
  their citations of stable assets. The combined verdict is stored as `repeat = 0`.
- **Not evaluable** is never a pass. Evidence that is truncated, missing, unknown, unread, duplicated, ambiguous or
  unfinished makes a check not evaluable, with a reason code.

**Not-evaluable reasons.** A check passes or fails only on evidence shown to be complete and comparable. Every not-evaluable outcome carries one reason code in `scores.reason`, shown to users in plain words:

| Code | Meaning |
|---|---|
| `not_built` | The check's step slot exists but the check isn't built yet |
| `no_access:<grant id>` | A grant the check needs is missing (see [Permissions](./permissions.md)) |
| `no_metadata_access` | The metadata reader can't look the asset up |
| `no_expected_facts` | The question has no expected facts to check against |
| `values_found` | Every value the expected facts name appears in the answer. That doesn't show the answer states the facts, so the Correctness grader decides, uncalibrated |
| `no_expected_values` | The expected facts name no number or quoted string to look for, so the Correctness grader decides, uncalibrated |
| `no_expected_sources` | The question has no expected sources, so the citation check has nothing to compare |
| `no_llm_endpoint` | The run has no `llm_endpoint`, so no AI grader runs (AI checks) |
| `grader_error` | The AI grader gave no usable verdict after one retry; the evidence holds the error's class only (AI checks) |
| `no_key_terms` | The question has no `key_terms`, so `defined_term_cited` has nothing to look for |
| `no_citations` | The answer cites no source, so `context_sufficiency` and `groundedness` have nothing to read; a query-result link isn't a source. For `freshness`: nothing cited has an update time (only snippets, query results or agents) |
| `rows_matched` | The rows matched the reference, so `reference_wrong` doesn't run. It also passes the row check's own not-evaluable reason through (`no_result`, `handoff_unread`, ...) |
| `no_answer_sql` | The row check failed `no_sql`: the answer has no SQL to set against the reference, so `reference_wrong` makes no judge call (diagnosis 1.8) |
| `single_repeat` | The run asked each question once (`repeats = 1`), so `consistency` has nothing to compare. Nothing errored; `repeat_error` is kept for runs where repeats errored and fewer than 2 are left |
| `no_sql` | A fail reason, not a not-evaluable one (diagnosis 1.8): neither the answer nor a hand-off has SQL where the reference has rows |
| `no_reference_sql` | The question has no reference query |
| `projection_too_large` | The answer has more rows than its 200-row sample and a different column count, so projection can't be checked |
| `reference_no_access` | The app service principal can't read the reference query's data; the object is in the evidence (`evidence_json.object`) |
| `reference_failed` | The reference query failed for another reason; the error is in the score's evidence (`evidence_json.error`) |
| `no_result` | The answer has SQL, but no result rows were recorded for any of its query items |
| `no_baseline` | There's no earlier run to compare with |
| `handoff_ambiguous` | Neither time nor the answer's table proves whose the agent conversation is. Time doesn't when two unclaimed conversations were created while the ask was in flight, or another ask of the run was in flight or another run of the evaluation identity was going when it was created. The table doesn't unless it gives a one-to-one account: the answer's tables (two cells or more, none from its own queries, and none at all unless each of its own queries kept its result) show exactly one unclaimed conversation of its window, in order, and no other one even re-sorted, each one read; no other run was going when it was created; every other unclaimed conversation in the window is shown so by another ask in flight then; and every other ask in flight when it was created owns a different conversation, each its own, claimed or shown by its own answer and no other. An ask whose answer shows no table is never ruled out. When another run with no start, no finish, or a start after its finish is what keeps it ambiguous, `path_reasons` also gets `handoff_other_run_open` |
| `handoff_unread` | Row check: the answer cites a Genie Agent, but no completed hand-off has been read: it hasn't arrived, the read failed, or the agent's first message isn't completed (`FAILED`, `CANCELLED`, still running, or no status). The agent's rows are unknown, and the hand-off is read again on the next grade |
| `handoff_result_incomplete` | Row check: the hand-off's SQL is known but its result isn't shown to be complete: truncated, an unknown or different row count, missing data, a failed read, or too large to hash again. A manifest with no `truncated` field counts as truncated |
| `result_set_incomplete` | Row check: the answer's own query results aren't shown to be complete, and no complete result matches on its own. Some query item has no result, two results share an item ID, or a Genie One result is truncated or has no `truncated` field. A result the ask left out is marked in `path_reasons`, so it's this code even when it was the only one. `no_result` stays for an answer that returned no result at all |
| `repeat_not_completed` | `consistency`: a compared repeat is `failed` or `incomplete`, so it has no full answer to compare |
| `no_answer_evidence` | `consistency`: a repeat has no headline value, so agreement can't be shown |
| `page_time_unknown` | `freshness`: a cited or expected Page has no `pages` audit change event within the audit's retention, so its update time is unknown |
| `source_text_unreadable` | The cited source's text can't be read (for example a Page, until a Pages read API exists) |
| `quick_verdict_m3` | The check needs a quick verdict, which isn't built |
| `leakage` | The proposed text failed the leakage firewall, so no recommendation was issued |
| `repeat_error` | The repeat errored before the check could run |

## 4. Diagnosis and recommendations

**Diagnosis is rules first.** `attribution/rules.py` walks the answer's path in a fixed order of steps (finding
sources, routing, the agent's query and so on, as `contracts/package/diagnosis.yaml` lists them): the first step with
a failing check is the diagnosis. Within a step an exact finding beats an AI one, and the context step runs Hidden,
Missing, Stale, Conflicting and Vague in that order. A failure places a diagnosis only through a listed rule; a
check or reason the table doesn't list places nothing (`no_rule`), so a miss never gets a guessed cause. A question
with no failure gets `no_miss`, and one with no evaluable check gets `no_evaluable_step`.

**One fix per diagnosis.** `recommend/` turns each diagnosis into one recommendation through a lever, chosen by the
diagnosis's category and the asset it names (`recommend/levers/`):

| Lever | Proposes | For |
|---|---|---|
| `comment.py` | A Unity Catalog comment, extended and never replaced | The table or metric view owner |
| `page.py` | A Genie One Page in Markdown | The domain's curators |
| `domain.py` | Putting an asset in a domain | The domain's curators |
| `access.py`, `grant_sql.py`, `revoke_sql.py` | The GRANT (or, for too much access, REVOKE) statements a person runs | The platform admin |
| `auto_optimize_seeds.py` | The question's shape as a seed for Auto-Optimize, never its text | The Genie Agent's author |
| `gso_handoff.py` | A pre-selected Auto-Optimize run for the agent's cause | The agent's `CAN_MANAGE` holder |
| `repeatability_note.py` | A note that an answer changes across repeats with nothing changed | The Genie Agent's author |

The owner comes from `recommend/owners.py`: the Unity Catalog owner of a table or metric view, the author of a Page
from the audit log, the principals with `CAN_MANAGE` on a Genie Agent, a domain's curators, or the platform admin
with a stated reason. A lookup never fails the run.

**The firewall.** Every text bound for Genie's context, for Genie One or for an asset owner passes
`recommend/firewall.py`'s one gate, which refuses any text that carries a value from the run's benchmark corpus
(`recommend/corpus.py`). That keeps the benchmark's answers out of the context it evaluates. An AI-drafted text sees
only the closed draft brief (`recommend/brief.py`). The gate fails closed.

**Nothing is applied.** The engine writes only to its own schema; `store/guard.py` refuses any statement outside it.

## 5. Identity and access

| Who | Does what | Where |
|---|---|---|
| The signed-in person (on-behalf-of token) | Every screen's reads that depend on what that person can see; starting runs; Chat's live ask; the Eval Advisor | `backend/services/genie_one_eval_identity.py`, `genie_one_eval_live_ask.py` |
| The app's service principal | Starting jobs, reading and writing the engine's tables, reading system tables, owner lookups | `genie_one_eval_jobs.py`, `genie_one_eval_store.py` |
| An asking group | Asking Genie One in a run, so the answer uses exactly that group's access | `group_ask.py`, `jobs/run_ask_as_group.py` |

- **The access gate.** `backend/services/genie_one_eval_access.py` runs before every route reads its body: 404 when
  `GENIE_ONE_EVAL_ENABLED` is off, a pass for a workspace admin or a member of `GENIE_ONE_EVAL_GROUP`, 403 for anyone
  else.
- **Asking groups.** A person may start a run only as a group they're a member of, read from their own identity
  (`genie_one_eval_asking.py`); the app never reads a group's rule set. The installer gives the app's service
  principal Act-as on the default asking group (`scripts/deploy_lib/g1e_access.py`).
- **Grants.** Setup's checklist probes each grant the engine needs (`genie_one_eval_grants.py`), and a scope's
  missing grants can be run by an admin through the app ("Run these grants as me", `genie_one_eval_grant_runs.py`).
  [Permissions](./permissions.md) lists every grant per identity.
- **Scope ownership and redaction.** `scope_ownership.py` decides who sees a scope's results in full: an admin, a
  principal on the scope's owners list, or the creator of a generated benchmark. Everyone else sees redacted results
  (`genie_one_eval_redaction.py`), and a failed read check redacts. Nothing is cached between two views.

## 6. Tracing, joins and cost

- **One trace per ask.** `tracing/build.py` builds each ask's MLflow trace after the fact from the recorded
  observation, with explicit spans (the ask, each progress step, citations, a hand-off, each SQL item, the model
  turn and each tool Genie One called). Tracing is never on the call path to Genie One and never fails a repeat; a
  failed build is recorded and grade rebuilds it.
- **The unified trace table.** When an admin sets the trace table (Setup, or `GENIE_G1E_TRACE_TABLE` at install,
  saved as the `app_settings` key `trace_table`), grade reads Genie One's own turn spans from it as the app service
  principal and joins each ask to its turn by the ask's response ID (`tracing/unified_trace.py`). That gives the
  tools Genie One called and the hand-offs. Empty means off.
- **System-table joins.** `tracing/gateway_join.py` fills in the gateway, audit and query-history evidence during
  grade.
- **Cost.** Every model call the engine makes goes through Unity AI Gateway with the
  `Databricks-Ai-Gateway-Request-Tags` header (`contracts/mlflow_conventions.py`, `scorers/ai.py`), so
  `system.ai_gateway.usage` shows each run's cost by component; `report/cost.py` records the run's counts in
  `runs.cost_json`.

## 7. Chat

Chat is an agent on the shared agent runtime (`backend/services/agent_runtime/`, which Create Agent also uses),
defined in `backend/services/genie_one_eval_chat/agent.py`. Its sessions are rows of kind `g1e_chat` in the shared
`agent_sessions` table in Lakebase.

- **Drafting a benchmark.** The agent's draft tools edit a draft (`genie_one_eval_drafts.py`), held in Lakebase
  only. Each edit names the revision it read, so a stale edit is refused, and only the draft's owner can read it.
  Saving validates the draft as a question set and writes a benchmark version.
- **Live asks.** A question asked in Chat goes to Genie One as the person, with their own token
  (`genie_one_eval_live_ask.py`), in the session's interactive run. The person's Right or Wrong is an MLflow
  assessment with a human source on the answer's trace (`tracing/verdict.py`); a write MLflow has acknowledged but
  the trace store doesn't show yet is held in Lakebase (`genie_one_eval_pending_verdicts.py`).
- **Facts from a Right answer.** After a Right verdict, `contracts/fact_proposals.py` proposes up to four checkable
  facts taken word for word from the answer's lead, so the saved question checks those facts rather than every
  sentence. Nothing is saved until the person confirms.

## 8. The Eval Advisor

The Eval Advisor answers questions about a run's results in Chat, from a bounded packet of that run's evidence. It
is on once an installation is bound to an Advisor agent, which a full install does: the `app_settings` key
`advisor_binding`, written by `scripts/deploy_lib/g1e_advisor.py` after the app's first start and installed at the
next start by `backend/services/genie_one_eval_chat/review_single_install.py`. Without a binding it stays off.

- It runs only as the viewer, never as the service principal (`review.py`).
- Each turn is reserved durably per owner, run and turn in Lakebase (`review_session.py`), and fails closed when
  that store is unavailable.
- The reply is checked against the evidence it was given; facts the app states officially are rendered by the
  server, and anything unverifiable falls back to a neutral answer (`review_reply.py`).
- The Advisor reads only governed views over the engine's tables (`store/advisor_views.py`).

## 9. Storage

**Unity Catalog** (`<catalog>.genie_one_eval`, defined in `store/ddl.py` and `contracts/uc/genie_one_eval.yaml`) holds
everything a run produces and every benchmark: `runs`, `questions`, `observations`, `scores`, `diagnoses`,
`recommendations`, `fix_applications`, `verifications`, `baselines`, `calibrations`, `map_snapshots`, the scope and
benchmark tables (`scopes`, `benchmarks`, `benchmark_items`, `benchmark_decisions`, `question_set_versions`,
`generate_runs`, `generate_progress`), personas (`personas`, `memory_results`, `persona_assume_checks`),
`scope_owner_entries`, `grant_runs`, `app_settings`, and the published results (`question_evaluation_results`,
`run_evaluation_results`), plus the `question_sets` and `raw` volumes. The DDL is additive only: a column is added,
never dropped or renamed, so old runs stay readable. The app applies it at startup
(`backend/services/genie_one_eval_schema.py`) and the job's prepare applies it too. Writes are idempotent `MERGE`s
by primary key (`store/writer.py`).

**Lakebase** (the app's `genie` schema) holds what is interactive and per person: Chat sessions, drafts, pending
verdicts and the Eval Advisor's sessions and reservations. Runs and their results never depend on Lakebase; Chat's
drafts do.

**MLflow** holds one experiment per benchmark (`tracing/experiment.py`), with the traces, the judges' assessments
and the people's verdicts, the benchmark versions as evaluation datasets, and the grader prompts in the Prompt
Registry.

## 10. Jobs and installation

Both jobs run notebook tasks from `packages/genie-one-eval/src/genie_one_eval/jobs/` on serverless compute, with the
engine's wheel. The terminal install deploys them as bundle resources (`databricks.yml`); the notebook install
creates them through the Jobs API (`scripts/deploy_lib/g1e_job.py`). Both paths declare the same parameters. On a full install, both installers also run the access steps in
`scripts/deploy_lib/g1e_access.py`: the default asking group (after confirmation), the installing admin as a member
(after a second confirmation), the app's Act-as on that group, read access to the code folder, the engine schema
check, and the trace view and setting. Each step is idempotent, never revokes, and prints what it left for someone
else to do. The [deployment guide](../../getting-started/deployment-guide.md) and
[Permissions and setup](./guide/permissions-and-setup.md) cover them for an installer.

## Why it's built this way

1. **Grade known questions, not production traffic.** A benchmark has known good answers, so a miss is a fact,
   not an opinion; production signals only suggest questions to add (`signals/`).
2. **Ask as a group, not as the app.** An answer depends on who asks. Asking as a chosen group shows what that
   group's people get, and a person can only test a group they belong to.
3. **Exact checks first.** A deterministic check is cheap, repeatable and explainable. AI judges decide only what
   code can't, and stay labelled uncalibrated until they're calibrated.
4. **Not evaluable is never a pass.** Incomplete evidence gets a named reason instead of a verdict, so a figure
   never counts what wasn't shown.
5. **Rules-first diagnosis.** A fixed walk over the answer's path gives one cause per miss, the same every time; a
   case the rules don't cover gets no cause rather than a guess.
6. **Recommend only.** Owners know their assets and own their changes. The app drafts the change and checks it
   afterwards, but it never writes outside its own schema.
7. **The benchmark never leaks into the context.** The firewall stops any proposed text that carries a benchmark
   answer, so a fix can't pass the test by teaching Genie the answer key.
8. **MLflow first.** Traces, judges, datasets, assessments and prompts are MLflow's. MLflow's built-in judges can't
   be pointed at the gateway route, so each judge is a `make_judge` on that route using the built-in's own
   instructions.
9. **Every model call through the gateway, with tags.** One route for every call gives one place for limits and
   retries, and the tags make each component's cost visible in `system.ai_gateway.usage`.
10. **Traces built after the ask.** Building the trace from the recorded observation keeps tracing off the call
    path, so a tracing failure never loses an answer, and the trace is the same whichever transport asked.
11. **Delta for results, Lakebase for interaction.** Runs are analytical records that Unity Catalog governs and
    other tools can query; drafts and chat sessions are small, per-person and write-heavy.
12. **Contracts first.** The API, tables and records are versioned files that the backend, the frontend and the
    engine are each tested against, so a change to one side shows up as a failing test on the other.
13. **Additive schema only.** Adding columns and never dropping or renaming them lets a new app read old runs and
    an old job write to a newer schema.
