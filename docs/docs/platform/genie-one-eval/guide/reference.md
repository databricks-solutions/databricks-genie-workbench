---
sidebar_position: 6
description: "Reference for Genie One Eval: every setting on both install paths and the app, the two jobs and their parameters, and where the contracts that define them live."
---

# Reference

## Settings

Each setting is set at install. The terminal path reads it from `.env.deploy` or the environment. The notebook path reads its widget. Both render the `app.yaml` value the app reads. The trace table is the one setting an admin can change later, in the app. A value the installer doesn't render stays as its placeholder, which the app reads as off or empty.

### Set by you, at install

| Terminal (`.env.deploy`) | Notebook widget | `app.yaml` | Default | What it does |
|---|---|---|---|---|
| `GENIE_ONE_EVAL_ENABLED` | `genie_one_eval_enabled` | `GENIE_ONE_EVAL_ENABLED` | `true` | Turns the feature off with `false`: every Genie One Eval route then returns 404 and the page is hidden. On `--update`, unset keeps the deployed value, and an app installed before Genie One Eval stays off until a full install. |
| `GENIE_ONE_EVAL_GROUP` | `genie_one_eval_group` | `GENIE_ONE_EVAL_GROUP` | empty | A workspace group that may open the feature, besides admins. Empty: admins only. |
| `GENIE_G1E_DEFAULT_ASK_GROUP` | `g1e_default_ask_group` (with `g1e_confirm_default_ask_group`) | `G1E_DEFAULT_ASK_GROUP` | `Genie One Eval tester` | The default asking group. The installer creates it and adds you as its member after two questions that default to yes (`g1e_confirm_default_ask_group` and `g1e_confirm_ask_group_member` on the notebook); other testers are added by its manager. Empty: no default. The group is created only after a yes. |
| `GENIE_G1E_ACCOUNT_ID` | `g1e_account_id` | `DATABRICKS_ACCOUNT_ID` | empty | The account's UUID. The installer uses it to set the app's Act-as on the default group, so runs can submit as it. Empty: Act-as isn't set and runs can't submit. |
| `GENIE_G1E_TRACE_TABLE` | `g1e_trace_table` | `G1E_TRACE_TABLE` | empty (off) | `catalog.schema.table` of the unified trace table, or of a view over it. The installer creates the filtered view for a table. The primary source of Genie One's tool calls, SQL attempts and hand-offs; empty, the system tables are used instead (see Permissions and setup). The starting value only: the setting is saved in the engine's `app_settings` table, and an admin changes it in the app, under Setup and access, Trace table. |
| `GENIE_G1E_EXPERIMENT_FOLDER` | `g1e_experiment_folder` | `G1E_EXPERIMENT_FOLDER` | `/Users/<app-sp-application-id>/genie-one-eval` | The workspace folder for one MLflow experiment per scope. Never under `/Shared`. |

### Rendered by the installers

| `app.yaml` | Value | What it does |
|---|---|---|
| `G1E_JOB_ID` | the runner job's ID | Finds the runner job by ID. Both installers patch it. |
| `G1E_GENERATE_JOB_ID` | the generate job's ID | Finds the generate job by ID. Both installers patch it. |
| `G1E_LLM_ENDPOINT` | empty (falls back to `LLM_MODEL`) | The model route for AI judges, and for generate's writer. Empty uses the app's model. |
| `G1E_ROUND_TRIP_ENDPOINT` | the round-trip model (set in `scripts/deploy_lib/config.py`) | The model that runs the round-trip check on each generated question. It must be a different family from the writer. Empty: no generated question qualifies. |

### Set in `app.yaml`

| `app.yaml` | Value | What it does |
|---|---|---|
| `G1E_SCHEMA` | `genie_one_eval` | The engine's schema, `<catalog>.genie_one_eval`. Fixed: the installers don't change it. |
| `G1E_RUN_GRANTS_AS_ME` | `"true"` | The ship guard for **Run these grants as me**. Off, only **Copy** is shown. |

### Optional, not in `app.yaml`

| Environment variable | Default | What it does |
|---|---|---|
| `G1E_SQL_TRANSPORT` | `connector` | How the app reads the engine's tables. `connector` reads over a small pool of open Databricks SQL connector sessions, about 2.5 times faster a statement than the REST Statement Execution API. A read it can't run exactly as REST does (a NULL parameter, a column type it can't render as REST's text), and any session or network failure, goes over REST instead. Writes and schema checks always use REST. `rest` turns the connector off. |

### Not a setting

The Prompt Registry has no setting. When it's on in the workspace, the engine registers and reads the pinned prompts there. When it's off, the pinned prompts run. See [What the app needs turned on](./permissions-and-setup.md#what-the-app-needs-turned-on).

### Retired

- `GENIE_G1E_EVAL_SECRET_SCOPE`, `g1e_eval_secret_scope` and `G1E_EVAL_SECRET_SCOPE`: retired as the app no longer uses an evaluation identity or a secret. A new install never sets them.

## Jobs

Two jobs run the engine. Both are serverless, use environment version 4, and carry the tags `component=genie-one-eval`. The terminal path deploys them as bundle resources; the notebook path creates them through the Jobs API. The app finds each job by its ID. On the terminal path the names are `genie-one-eval-runner` and `genie-one-eval-generate`. The notebook path prefixes the app's name, so the two paths don't yet share job names.

### The runner: `genie-one-eval-runner`

One run of a question set. Four notebook tasks, in order: **prepare** (runs each question's calculation again for its expected rows, builds the ask list, leaving out questions that wait for approval or whose pattern was rejected, and clears each group's history), **ask** (submits one asking run per group, as that group, and reads back its observations), **grade** (grades each answer with exact checks and judges, and combines the repeats) and **publish** (writes the verdicts and recommendations).

| Parameter | Required | Default | Meaning |
|---|---|---|---|
| `run_id` | yes | | The run's UUID, written to the runs table before the job starts. |
| `catalog` | yes | | The Unity Catalog catalog of the engine. |
| `schema` | no | `genie_one_eval` | The engine's schema. |
| `question_set_ref` | yes | | A question set's YAML in a volume, a dataset, or a generated benchmark version's dataset. |
| `repeats` | yes | `2` | How many times each question is asked. |
| `concurrency` | yes | `4` | How many asks run at once. |
| `warehouse_id` | yes | | The SQL warehouse for reference queries and writes. |
| `llm_endpoint` | no | empty | The model route for AI judges. Empty: no AI judges; their checks read not evaluable. |
| `experiment_folder` | no | empty | The folder for the MLflow experiment. Empty: no MLflow. |
| `clear_history` | no | `"true"` | Clears each asking group's Genie One history before any ask. `"false"` opts a run out. |

The runner takes no identity and no secret. Each run's asking groups are recorded on the run, so the job never names one.

### The generate job: `genie-one-eval-generate`

Builds a benchmark version for a scope: it plans the question cells, writes and phrases the questions, round-trip checks them, runs their calculations (reference queries) as the app, and stores each version as a dataset. One notebook task, **generate**.

| Parameter | Required | Default | Meaning |
|---|---|---|---|
| `generate_run_id` | yes | | The generate run's UUID, written before the job starts. |
| `catalog` | yes | | The engine's catalog. |
| `schema` | no | `genie_one_eval` | The engine's schema. |
| `scope_id` | yes | | The scope's ID. |
| `scope_version` | yes | | The locked scope version. |
| `plan_version` | yes | | The coverage plan's version. |
| `warehouse_id` | yes | | Runs the reference answers, as the app. |
| `llm_endpoint` | no | empty | The writer, planning and judge route. Empty: generation fails in its phrasing step with `no_llm_endpoint`. |
| `round_trip_endpoint` | no | empty | The round-trip route. Empty, or the same family as the writer: no question qualifies. |
| `experiment_folder` | no | empty | The scope's experiment folder. |
| `holdout_seed` | no | `"0"` | The seed for the held-out slice. |
| `holdout_share` | no | `"0.2"` | The held-out share, from 0 to under 1. |

Generate's Genie One asks run as the generate run's asking group, which the app chooses at start. No job parameter names a secret scope.

## How storage updates work

Keep the existing engine schema when updating. App startup and the jobs use the same
schema check. It creates missing runtime tables, checks existing column types and adds
missing columns as nullable. It reads each changed table back before changing the next
one. It does not remove extra columns, replace saved rows, backfill results or turn on
publication. No reset is needed for a compatible additive upgrade.

If a column type conflicts or the warehouse returns incomplete metadata, the check stops.
The app keeps benchmark writes and job starts on hold. A statement already sent at timeout
may still finish. Wait for it to settle, resolve the failure and restart the compatible app.
It checks storage again and adds only what is still missing. This check does not pause
other job runners or verify their versions. Drain those separately before schema changes.

## Updating an installation that predates calculation corrections

Use two builds from the same release. Keep the compatible reader build (`WRITERS_ENABLED = False`
in `genie_one_eval_schema.py`) as the rollback target. The writer build changes only this release
guard. It isn't an install setting.

1. Arrange an approved maintenance window. Pause submissions, including direct job triggers, and
   let existing runs, generation, retries and saves finish. Record the current app and both job
   package revisions. Stop if an older app instance or job could still write.
2. Deploy the reader build using the installation's normal update path. Confirm that all app
   instances have switched. The app can read old and new records, but won't publish versions,
   decide patterns, mark fixes applied or start evaluation, retest or generation jobs.
3. Wait for **benchmark storage confirmed; writers held** in the startup log. Startup checks
   `benchmark_decisions.coverage_json` and `fix_applications.proposal_hash` are nullable strings.
   If startup fails or times out, leave writes paused. Resolve the cause and restart the reader;
   the additive schema step can be repeated without replacing saved rows.
4. Check the actual installed runner and generate job packages against the reader release.
   Confirm that existing benchmarks, decisions and applications reopen correctly. A successful
   schema check alone doesn't establish job compatibility. Keep submissions paused if a revision
   can't be verified.
5. Only after approval, roll out the matching writer build. Wait for **benchmark storage confirmed;
   writers ready** on every instance before resuming submissions. Check a saved correction against
   its original version; a changed calculation shouldn't inherit approval without matching evidence.

**Rollback:** Pause submissions again, drain active work and redeploy the compatible reader with
the matching job packages. Check for **writers held** and reopen both versions and their fix history.
Keep the columns and records. Don't restore the older, pre-correction app or jobs: they can lose the
calculation or its approval and verification evidence. Check for an existing publication before
retrying a save whose confirmation was lost.

## Publishing evaluation results

Publication is separate from the benchmark correction switch above. New publication writes are on by default on an installation with one app and one runner (see [On a single installation](#on-a-single-installation)). An unmarked run uses the legacy reader. A marked run needs a complete, committed revision; a missing table, conflicting batch or unsupported version must never select the legacy reader. Version 1 is read-only. Version 2 also records which questions supported each suggestion, their confidence, and the exact original and retest revisions behind a comparison.

### When preparation can mark a new run

A standard installation marks new runs through its `app_settings` setting ([below](#on-a-single-installation)). A protected deployment can instead pin its runner with a rollout file: `run_task("prepare")` looks for `genie_one_eval/jobs/publication_rollout.json` inside the installed runner wheel. The ordinary wheel omits it. A job parameter, notebook widget or environment flag can't supply that evidence. An invalid rollout file stops preparation; it doesn't select legacy mode.

The deployment provider (`jobs/deployed_rollout.py`) supports one isolated installation. The following are prerequisites, not changes the provider makes:

- **One reader and runner.** One running app with a successful active deployment and no pending deployment. The runner and executing identity must match the app service principal. Set `max_concurrent_runs` to 1, with queuing off and no schedule, trigger, continuous mode or Git source. The standard bundle allows four concurrent runs and queues work, so it doesn't qualify. This limit is on job runs, not the number of parallel asks within a run.
- **One build.** All four workspace notebook tasks must share one environment, with no task libraries, retries or retry on timeout. The environment must reference exactly one Workspace `genie_one_eval` wheel (at most 10 MiB). The provider compares its digest and package bytes with both the unpacked installation in Python's `purelib` and the resources Python loaded.
- **One original execution.** Notebook context, current identity, app deployment, effective job settings and task snapshot must agree. The only active run must be the original Jobs run, with zero queue time, no repair and the original **prepare** attempt. Missing or partial metadata doesn't qualify.

### On a single installation

Publication is on by default. Nothing needs setting: with no `publication_writer` row in the engine's `app_settings` table, the app creates the publication tables and columns at startup, in the engine schema with its other tables and owned by the app, and at **prepare** the runner marks each new run. A row with the value `single_install` means the same. A protected wheel's rollout file, when present, is still checked.

To turn it off, for example where more than one app or runner writes to the engine schema, add a newer row with any other value, as the admin who owns the schema:

```sql
INSERT INTO <catalog>.genie_one_eval.app_settings (setting_key, value, reads, source, set_by, set_at)
VALUES ('publication_writer', 'off', NULL, 'installer', current_user(), current_timestamp())
```

The newest row wins, and an unreadable setting is off. Runs marked before stay published.

### Evidence for the deployment provider

Keep the installation record in protected, installation-specific build staging, outside the repository. All three records below are strict UTF-8 JSON objects, at most 16 KiB each, for the same workspace, catalog and schema. Duplicate or extra fields are refused.

1. **Installation** (`Installation`): the runner wheel pins the app name, job ID, `enabled: true` and two distinct, pre-existing Workspace files by canonical absolute `.json` API path and object ID. Neither path starts with `/Shared` or `/Workspace`. Recreating a file requires a new pin and approval.
2. **Operator freeze** (`_Freeze`): the operator identifies the exact app deployment, reader artifact, runner wheel and effective job settings, with a fresh freeze ID for every generation, including rollback. The operator must have drained the queue and excluded other readers and writers, including old starts, retries and repairs, through drain.
3. **Independent qualification** (`_Review`): a separate reviewer verifies the reader and wheel digests, complete inventory, current publication schema, compatible revision storage, exclusion of pre-marker jobs and single-writer enforcement. `generation` is the SHA-256 of the exact freeze file bytes. Observing a deployment isn't approval of it.

Both validity windows use UTC epoch seconds, inclusive start and exclusive end, and last at most 15 minutes. The qualification must fit inside the freeze, start no later than dispatch and cover both checks. The provider reads inventory and approval twice; they must remain identical and the checks must finish within 60 seconds.

**External controls are required.** The administrator must independently tie the app deployment to the reader digest and protect the wheel, notebooks, environment, installed code and file locations. Only the operator may change the freeze and only the independent reviewer may change the qualification. Object IDs don't prove authorship. A Jobs listing isn't a lock: exclude other installations, cross-workspace writers, manual starts, queued work, retries and repairs until all work drains, even after the admission window expires. If that isolation can't be established, leave publication off.

### Reading results and rolling back

New publications pin the report's file digest and the retest revision. The job checks both before committing. An interrupted attempt can leave files and rows in storage, but they aren't results. If a pinned report is missing or changed, the app withholds it. Only older publications without output pins use `report.md` and the original unversioned verification rows. Verify saved results independently before opening the writer to new runs.

To roll back, stop new starts and isolate unfinished marked runs. Keep the compatible reader and freeze until work drains, then use the runner build without the installation record. Don't invalidate a record as an off switch. Preparation records that it started before attempting the marker. A running or failed preparation with no phase or snapshot is not a fresh queue entry. If the marker didn't land, that retry stays paused until the writer is enabled and the checks pass. Keep the recorded revisions. Don't clear markers or republish historical runs.

An identical regrade checks the existing report and retest evidence. It doesn't rewrite the report or move its finish time. A failed read during that check doesn't add the retry's statements to the published cost. Use the job history to investigate the failed attempt.

## Estimating the cost of the AI checks

Every AI check is a call through the AI Gateway, tagged with its run, purpose and prompt. Exact tokens per run are in [`system.ai_gateway.usage`](https://docs.databricks.com/aws/en/ai-gateway/usage-tracking):

```sql
SELECT request_tags['prompt'] AS prompt, count(*) AS calls,
       sum(input_tokens) AS input_tokens, sum(output_tokens) AS output_tokens
FROM system.ai_gateway.usage
WHERE request_tags['component'] = 'genie-one-eval' AND request_tags['run_id'] = '<run id>'
GROUP BY 1
```

As a guide, a December 2026 trial of 342 judge calls on Claude Opus 5.5 averaged about 630 input and 80 output tokens for a correctness check, and about 630 input and 220 output tokens for a groundedness check. At USD 15 per million input tokens and USD 75 per million output tokens (assumed rates, not a quote), that is about USD 0.016 and USD 0.026 per call. Multiply by questions, repeats and the checks that apply. Use your workspace's actual model prices.

## Contracts

The shapes above are defined in the repository's `contracts/` folder: the job parameters in `package/job_params.yaml`, the Unity Catalog tables in `uc/genie_one_eval.yaml`, the app's API in `api/openapi.yaml`, and the model endpoints in `serving/`. Each file has a version; a change bumps it and adds a changelog line. A change that adds a required field, or removes or renames one, is a major bump. [Contracts](../contracts.md) has the details.

## Terms the app explains

Terms people may not know carry an info icon (ⓘ) on their first appearance on each screen. It opens a short plain-words explanation on hover, click or keyboard focus, and closes on Esc. The explanations are the same everywhere:

| Term | Explanation |
|---|---|
| Expected answer | What you expect Genie One to say. If a calculation decides the score, this text doesn't replace it |
| Ground truth level | What the ground truth is based on: Certified, Defined or Inferred. The level doesn't guarantee the answer is right |
| Certified | Based on a certified definition: a certified metric view or a calculation shown to match one |
| Certified in Unity Catalog | An owner marked the asset as certified in Unity Catalog, and Genie One prefers it. On its own it never sets a question's level |
| Defined | Based on an owner's definition that isn't certified, such as a metric view, a Genie Agent's measure or calculation, or a dashboard field |
| Inferred | The calculation or source needs confirmation. Shown apart from the headline |
| Not scored | Not a level: the answer isn't checked and doesn't count toward answer accuracy |
| Hand-off check | Not a level: it checks that Genie One handed off to the right Genie Agent and relayed its answer, not whether the agent is right |
| Certified or Defined | The headline counts only Certified or Defined questions that could be checked and weren't held out |
| Held out | Questions kept aside and never used to choose fixes, so you can tell whether fixes really help or just fit the benchmark |
| Held-out rotation | Generating questions again can change which ones are held out. Saving corrections keeps the same questions held out |
| Not evaluable | We couldn't check this question, for the reason shown. It's left out of the percentage, never counted as wrong |
| Baseline | The earlier run every change is measured against. You choose it; it's never changed silently |
| Regressed, Improved | Regressed: right on the baseline, wrong now. Improved: wrong on the baseline, right now |
| Must never break | A small set of questions that must stay right. Every fix is retested against them |
| Off-route | Genie One answered from a source other than the Certified or Defined source. On-route means it reached that source. The route is a requirement: an off-route answer is wrong, even when what it says is right |
| Golden route | The path Genie One should have taken to the Certified or Defined source |
| Path, as observed | Built from what Genie One showed: its steps, citations, hand-offs and SQL. Not its internal reasoning |
| Typical user group | A group whose access matches a typical user of this scope. Genie One answers as this group, so results don't depend on who runs them |
| Open in Genie One | Members of the asking group can open its conversations in Genie One. Chats they start there are remembered until the next run clears them |
| Asking group | A group you belong to. Genie One answers with the group’s access, not your personal access |
| Quick start | Asks as the app's own identity. It can usually see more than your users, so scores may look better than reality |
| Likely, Possible | How sure the diagnosis is. Likely: an exact check placed it. Possible: only an AI judge did, so treat it as a lead |
| Redacted | Hidden because it cites data you can't read. Counts still include it |
| Route | A Genie Agent Genie One may hand off to. Agents are routes, never scored on their own here |
| Pattern | Questions built the same way. Approval applies to the whole pattern but doesn't confirm the calculation or change the ground truth level |
| Clear history | Before each run, the asking group's earlier Genie One chats are deleted so old answers can't shape new ones. A scope's runs always clear them |
| Repeats | How many times each question is asked. Answers can vary between asks; two catches most of that at half the cost of five |
| Verified, No effect | After a fix is applied and retested. If any must-never-break question breaks, the fix is Worse, even if its own questions improved. The fix's questions are compared with a control: the same number of questions that failed before the fix and that it doesn't touch, read in the same two runs. Verified needs the fix to recover clearly more than its control (a one-sided exact Fisher test, p ≤ 0.10), at least 4 questions of each group read in both runs, more of its own questions improved than regressed, and no must-never-break break. Worse (stored as regressed) when a must-never-break question breaks, when the fix recovers clearly less than its control, or when more of its own questions went wrong than right. Held-out questions are reported and never decide the verdict; Inferred questions are shown apart and not counted. Otherwise No effect, or Not enough evidence yet |
| Benchmark | A set of questions and their ground truth. Saving a new version leaves earlier versions and results unchanged |
| Persona | A further role Genie One answers as, to see how results differ for another kind of user, such as an analyst who sees finance only (M3-A) |
| Owner role | Who a fix goes to: an asset's owner (shown by name), the scope's curator, or a Genie Agent's author |
| Page, Pages seen | A Page holds business context Genie One reads, such as definitions. "Pages seen" are the Pages Genie One cited in this scope's runs |
| Fiscal calendar | When your organisation's financial year starts and how its quarters fall. "Last quarter" and fixes that name a period depend on it |
| From certified sources | The share of answers that cited a certified metric view or table |
| Consistent across repeats | The share of evaluable questions whose repeats agree on the verdict, the headline figures and the sources cited |
| Grounded | An AI judge's check that the answer only states what its sources support. Its verdict counts, with its reason shown |
| Out-of-scope | A question this scope can't answer. Genie One should say so, not guess |
| Ambiguous | A question that can be read two ways. Genie One should ask which you mean |
| Follow-up | A second question that builds on the first, asked in the same chat |
| What we want | Your own questions, scored with the generated ones |
| Rubric | Rules every answer must follow. Each adds one AI judge call per answer when you run |
| Set aside | A generated question we couldn't check well enough to ask, for the reason shown. It's kept, never asked |
| Couldn't check | We couldn't confirm either way whether Genie One can read it, for the reason shown. It isn't counted as a missing grant |
| Answer inventory | What an answer uses, line by line: facts stated, Pages cited, snippets returned, tables and metric views read, queries run, Genie Agents handed to, tools called, and whether it answers, asks or declines. The same lines say what we expect and what Genie One did |
| Lookup | A question that asks for specific values or a list, such as which regions there are |
| Aggregation | A question that asks for one total, count or average, such as total revenue last quarter |
| Comparison | A question that sets two periods or groups side by side, such as this quarter against last |
| Top N | A question that asks for the largest or smallest few, such as the five carriers with the most delays |
| Time filter | A question about a figure within a time window or per period, such as orders per month |
| Rejected | A pattern you rejected in review. Its questions are retired: never asked or scored again, and kept for the record |
| Retired | A question kept for the record but no longer asked or scored. For example, its calculation may have stopped working or its pattern was rejected |
| Cost limit | The most a plan may ask: a limit on asks and on AI model calls. A plan over it isn't generated. Only an admin changes it, in the scope's Settings |
| Coverage gap | An asset in the scope that no question in the run touched, marked Not tested on the estate map. It shows where the benchmark doesn't reach |
| Estate map | The scope's domains, sub-domains and assets on one map, from its newest run that has one, with the coverage gaps marked. Only the scope's owners and admins see it |
| Path map | One run's map: the assets its questions touched and each question's path, as observed |
| Retest | A run of only the questions a fix should change, plus the must-never-break questions, to see whether the fix worked |
| Ground truth | What the benchmark expects from Genie One. It can include an expected answer, facts, a calculation, sources or how Genie One should respond |
| Ready | A Ready scope has enough data to plan questions. A Ready question needs no further approval but may still be skipped or left out of the score |
| Thin | A scope whose scope check found only a few questions to plan. It still runs, but its results rest on few questions |
| Can't plan | A scope the scope check can't plan questions for, for the reason shown. Change the scope, then resolve it again |
| Not resolved | A scope whose domains and assets haven't been read yet, so nothing in it is counted. Resolve it to see what it holds |
| Not checked | A scope resolved before the scope check existed, so whether it can be planned isn't known. Resolve it again to check it |
| A real question | A question someone asked Genie One, taken from the workspace's usage rather than generated. It's checked the same way |
