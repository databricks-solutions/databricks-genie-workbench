---
sidebar_position: 11
description: "How to run Genie One Eval day to day: check its setup, place a question set, start a run as an asking group, read the results and the fixes, re-run a failed task, and turn the feature off."
---

# Runbook

This page is for the workspace admin, and the person who runs evaluations, once Genie One Eval is installed. For what each step means, see [Getting started](./guide/getting-started.md) and [Core journeys](./guide/journeys.md). For who may do what, see [Permissions and setup](./guide/permissions-and-setup.md). The settings are in the [reference](./guide/reference.md#settings).

## Before you start

- **Who.** Workspace admins, and members of `GENIE_ONE_EVAL_GROUP`, can open the feature. A run asks Genie One as a group you belong to. Grants on a scope's assets are run by that scope's owner or curator, or by you with **Run these grants as me**.
- **The feature is on.** `GENIE_ONE_EVAL_ENABLED` is `true`. Off, the page is hidden and every route returns 404.
- **Both install paths are the same.** Every change on this page is made by the installer on either path, through `scripts/deploy.sh` or `notebooks/install.py`.

## 1. Check the setup

The install leaves a setup checklist. Each row is one grant, and each links to its own row in [Permissions](./permissions.md) for what it's for and who grants it.

1. Open **Genie One Eval**, then **Setup**.
2. Read each row. A green row is done. Any other row says what's missing, and gives the statement or the request to send.
3. Check the workspace preview **Genie One API** is on. Each run clears its asking group's Genie One history first, and a run that can't clear stops before it asks anything.
4. For each scope you'll run, make sure its grants are done: the grant statements on the Setup page, run by the scope's owner, or run by you with **Run these grants as me**.
5. If you're not a member of a group a run needs, the row says so and gives the request for its manager. Membership is the only way to run as a group.

| Grant | Blocks Start | Why it's checked |
|---|---|---|
| [`app_sp.catalog.use_catalog`](./permissions.md#app_sp.catalog.use_catalog) | Yes | Reach the engine's schema |
| [`app_sp.engine_schema.read_write`](./permissions.md#app_sp.engine_schema.read_write) | Yes | Create, write and read the run tables |
| [`app_sp.engine_schema.create_volume`](./permissions.md#app_sp.engine_schema.create_volume) | Yes | Create the question-set and raw-payload volumes |
| [`app_sp.engine_volumes.read_write`](./permissions.md#app_sp.engine_volumes.read_write) | Yes | Read question sets; write raw payloads |
| [`app_sp.sql_warehouse.can_use`](./permissions.md#app_sp.sql_warehouse.can_use) | Yes | Run reference SQL and the engine's writes |
| [`asking_group.code_read`](./permissions.md#asking_group.code_read) | Yes | Let the asking group read the run's workspace folders (the notebook folder and the dependency folders such as the engine wheel); a run with one missing is refused at start |
| [`eval_identity.app_sp.act_as_default`](./permissions.md#eval_identity.app_sp.act_as_default) | No | The app can act as the default asking group; choose another group for a scope on its Access step |
| [`user_authorization.scopes`](./permissions.md#user_authorization.scopes) | Yes | Declare `genie` and `sql` in the app's `user_api_scopes` (Chat and Run these grants as me need them) and deploy the app again |
| [`app_sp.lakebase.pool`](./permissions.md#app_sp.lakebase.pool) | No | Attach a Lakebase instance: only Chat's drafts need it |
| [`app_sp.ai_gateway.route`](./permissions.md#app_sp.ai_gateway.route) | No | Enable the AI Gateway route for the app, or set `GENIE_LLM_ROUTE` to classic |
| [`app_sp.job.can_manage`](./permissions.md#app_sp.job.can_manage) | Yes | Start runs of the runner job |
| [`app_sp.system_catalog.use_catalog`](./permissions.md#app_sp.system_catalog.use_catalog) | No | Reach the system tables |
| [`eval_identity.genie_one_mcp.access`](./permissions.md#eval_identity.genie_one_mcp.access) | No (the run checks it) | Ask Genie One; the run checks it before asking |
| [`eval_identity.genie_one_api.preview`](./permissions.md#eval_identity.genie_one_api.preview) | Yes, while history clearing is on (the default) | Clear each asking group's Genie One history before a run, to avoid earlier conversation affecting the benchmark |
| [`app_sp.system_access_audit.select`](./permissions.md#app_sp.system_access_audit.select) | No | Join audit rows to each ask |
| [`app_sp.system_ai_gateway_usage.select`](./permissions.md#app_sp.system_ai_gateway_usage.select) | No | Join gateway usage rows; Genie usage cost |
| [`app_sp.system_query_history.select`](./permissions.md#app_sp.system_query_history.select) | No | Match Genie One's SQL to warehouse statements |
| [`app_sp.system_billing.select`](./permissions.md#app_sp.system_billing.select) | No | Cost per run |
| [`app_sp.system_table_lineage.select`](./permissions.md#app_sp.system_table_lineage.select) | No | Tables Genie One's SQL reads |
| [`app_sp.trace_table.select`](./permissions.md#app_sp.trace_table.select) | No | Read the trace table or view named by `G1E_TRACE_TABLE` |
| [`app_sp.experiment_folder.can_manage`](./permissions.md#app_sp.experiment_folder.can_manage) | No | One MLflow experiment per scope |
| [`app_sp.trace_store.write`](./permissions.md#app_sp.trace_store.write) | No | Save answer traces, so a Right or Wrong can be recorded |
| [`app_sp.trace_tables.read_write`](./permissions.md#app_sp.trace_tables.read_write) | No | MLflow's trace tables in the engine schema |
| [`app_sp.scope_catalog.browse`](./permissions.md#app_sp.scope_catalog.browse) | No | Find expected assets in a scope's catalog |
| [`app_sp.table_tags.select`](./permissions.md#app_sp.table_tags.select) | No | Domain membership from governed tags |
| [`app_sp.domains_api.read`](./permissions.md#app_sp.domains_api.read) | No | Domain names and descriptions |
| [`app_sp.effective_permissions.read_metadata`](./permissions.md#app_sp.effective_permissions.read_metadata) | No | Tell a hidden asset from a missing one |
| [`app_sp.reference_data.select`](./permissions.md#app_sp.reference_data.select) | No | Run each question's reference query |
| [`app_sp.genie_agents.can_manage`](./permissions.md#app_sp.genie_agents.can_manage) | No | Read a hand-off's answer in each Genie Agent the run's hand-offs reach, so its row check can grade it |
| [`app_sp.engine_schema.prompt_registry`](./permissions.md#app_sp.engine_schema.prompt_registry) | No | Register the engine's pinned prompts in the Prompt Registry, when it's on. Off, the pinned prompts run without it |

"No" means the run goes ahead, and the checks that need the grant read "not evaluable", with the grant named.

## 2. Place a question set

A question set is one YAML file: a scope, a kind (`target` or `must_never_break`), and the questions, each with what a good answer looks like (expected facts, a reference query, expected sources). Generated benchmarks don't need one; they're built from a scope on the Scope page.

1. **Write it.** Give each question a unique `id`. A reference query must be a single read-only `SELECT`, `WITH` or `VALUES` statement. Anything else is never run, and that row check reads "not evaluable".
2. **Keep it out of Git.** A question set names your catalogs and tables. Store it in the volume, not in the repo.
3. **Upload it** to `/Volumes/<catalog>/genie_one_eval/question_sets/<name>.yaml`, from Catalog Explorer (the volume's **Upload to this volume**) or with the CLI:

   ```bash
   databricks fs cp ./finance-core.yaml dbfs:/Volumes/<catalog>/genie_one_eval/question_sets/
   ```

   Users have no grant on the engine's volume by default, so the upload is done by someone with `WRITE VOLUME` on it, such as the catalog owner.
4. **Let the app read the reference data.** Each reference query runs as the app's service principal, so it needs read access to what the queries read ([`app_sp.reference_data.select`](./permissions.md#app_sp.reference_data.select)). Without it, that row check reads "not evaluable" with the object named; the run still goes ahead.

The set's version is the SHA-256 of the file's bytes, so any edit makes a new version. Comparison only works between runs of the same set and version. Edit a set when you mean to; a typo fix starts a new baseline.

A file that doesn't load fails on its first bad entry, with an error naming the field, for example `questions[0].id: required`. Unknown keys are errors too, so a typo doesn't pass silently.

## 3. Start a run

1. Open **Genie One Eval** in the app. If the setup checklist shows above the launch panel, fix what it lists first.
2. Pick the question set or benchmark version. Each is listed with its question count and version.
3. Pick the **asking group** from the groups you belong to. The scope's last group is pre-selected when you're a member of it. A group you're not in is shown with the request for its manager.
4. Leave **repeats** at 2 unless you have a reason. Two repeats are what the consistency check compares.
5. Read the estimate: calls are questions × repeats, and the time before grading is about calls ÷ 7.6 minutes. 50 questions at 2 repeats is about 13 minutes.
6. Click **Start run**. A `409` names the required grants that are missing; fix them from the checklist, then start again.

The run moves through four phases: `prepare` → `ask` → `grade` → `publish`. Run detail shows the phase, how many asks are done, and a link to the job run. It refreshes itself every 5 seconds.

Two rules:

- **One run at a time per group.** A group's Genie One history is one history. If another run is still asking as the same group, the new run stops before asking anything, rather than deleting that run's conversations. Start it again when the other finishes.
- **History clearing is on by default.** You can start a run with it off. Its answers may then be shaped by earlier conversations, and the scorecard says so when it sees an answer cite one.

## 4. Read the results and the fixes

A finished run has a status: `succeeded`, `partial` (some repeats errored), `failed` or `cancelled`. Run detail has these tabs.

**Overview.** Six measures, each a percentage with "n of N evaluable" under it, then misses by layer.

- **Answer accuracy** counts questions whose rows match the reference query on every repeat, over the questions where that check could run.
- A question that can't be checked is **not evaluable**, with a reason in plain words, and stays out of the percentage. That's different from a fail: it usually means a missing grant or a missing expectation.
- Click a measure or a layer to open **Questions** filtered to the questions behind it.

**Questions.** One row per question, with the outcome of each check as text. Open a row to see both repeats: the answer, what it cited, the SQL it ran, and its path. **Compare** shows that path against the one it should have taken.

**Recommendations.** One card per fix, with its owner, its cause and the questions it came from. Each card is labelled **Likely** or **Possible**. The app recommends only; a person applies each fix. After you apply one, **Mark applied**, wait about ten minutes, then **Retest**. The verdict is Verified, No effect, Worse or Not enough evidence, and the evidence is on the card.

**Report.** The run as Markdown, to copy or download. **Compare with previous** shows only what moved since the last finished run of the same question set and version.

## 5. Re-run a failed task

Each task reads and writes only the rows for its own run, so you can repeat one task without redoing the ones before it.

1. In Run detail, open the **Job run** link.
2. In the job run, click **Repair run**. A repair re-runs the failed phase and the phases after it, so the results are published again:
   - `prepare` checks the reference calculations again and rebuilds the list of questions to ask. It doesn't clear history a second time.
   - `ask` skips repeats that already completed, so Genie One isn't asked those questions again.
   - `grade` fills in gateway and audit rows that weren't there the first time. System tables lag, so re-running `grade` later is how late rows get joined.
   - `publish` overwrites the run's recommendations; it never duplicates them.
3. When the repair finishes, reload Run detail.

Start a **new run** instead when the question set changed (it's a new version), or when the run stopped before asking anything (a missing grant, the Genie One API preview off, another run of the same group in progress). Fix the cause first; the error card on Run detail names it.

## 6. Turn the feature off

- **Hide it.** Set `GENIE_ONE_EVAL_ENABLED: "false"` for the app: in `.env.deploy` as `GENIE_ONE_EVAL_ENABLED=false`, or in the installer's `genie_one_eval_enabled` widget, and install again. The page disappears and every route returns 404. Nothing is deleted.
- **Remove the jobs.** Delete `genie-one-eval-runner` and `genie-one-eval-generate` in the workspace. The next install brings them back.
- **Keep or drop the data.** The schema `<catalog>.genie_one_eval`, its tables and volumes, the experiment folder, the trace view and the default group are left in place, for an admin to drop if they choose. The stored answers can include business data, so decide deliberately.

## 7. Known items

- **Four old experiments at the job notebooks' paths.** Workspaces that ran the job before November 2026 may have four MLflow experiments named after the job's notebooks, ending `genie_one_eval/jobs/run_prepare`, `run_ask`, `run_grade` and `run_generate`. Runs no longer write to them; each run logs only to its scope's experiment in the experiment folder. MLflow's API won't delete a notebook experiment, so remove them from the workspace UI if you want them gone. Nothing reads them.
- **Evaluation identity leftovers.** Older installs may have a secret scope and an evaluation service principal. Nothing reads them now. They can be removed by an admin.
