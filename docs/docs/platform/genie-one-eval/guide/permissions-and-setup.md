---
sidebar_position: 5
description: "Permissions and setup for Genie One Eval: who can start a run and as which group, which identity does what and holds no secret, what the installer creates, the per-scope grants, the trace view, and what a person must still do by hand."
---

# Permissions and setup

Genie One Eval asks Genie One **as one group's identity**. It never asks as a service account with a secret, and it never asks as the person who started the run. Everything it needs is one of the platform's own permissions: group membership, a grant, or a job's run-as. No identity in the design holds a secret, and the app never mints a token. The full grant list is in [Permissions](../permissions.md).

## Who can start a run

- A run asks Genie One as **one group's identity**. It's never the person's identity, and never the app's.
- A person may start a run, or choose a persona, **only as a group they're a member of**. The app reads membership from the person's own identity. It never reads a group's rule set, so there is no Assume check and no fallback to one.
- **The person's full permissions are what Chat tests.** Chat runs with your own access, so it shows what you can get. A run shows what the group can get, which is what its members get.
- **A persona that needs several groups' access is a nested group.** An admin nests the groups once, in the workspace's own group management. The nested group is the identity a run asks as, so the app never has to combine access itself.
- **Per-scope access is granted in the app.** Each scope's assets are granted to the asking group and to the app by its statements. You run them with **Run these grants as me**, with your own privilege, or the asset's owner runs them. The app can't change group membership.
- **The shared default group collects grants from every scope it's used for.** Prefer a group per audience, and use the default group for simple cases.

## Who can use it

- The feature is off until `GENIE_ONE_EVAL_ENABLED` is `true`. Off, every route returns 404.
- When it's on, **workspace admins** and members of `GENIE_ONE_EVAL_GROUP` can open it. An empty group means admins only.
- The **owners of a scope** see its results unredacted. Its owners are the scope's `owners` list, the technical and business owners of its domains, owners an admin adds per domain, and a generated benchmark's creator. Anyone else sees "redacted" for an answer that cites an asset they can't read, without the asset's name.

## What the app needs turned on

Some of what Genie One Eval uses is a Databricks preview, or a feature a workspace may not have. Turn on the required ones before you install. The optional ones degrade quietly: a check that needs one reads not evaluable, with its reason, and nothing else stops.

**Required: turn these on first**

- **Genie One API (Beta preview).** It's the product under test, and each run clears its group's Genie One history through it. A workspace admin turns it on under **Previews**. Without it, a run stops before it asks anything.
- **Genie One MCP endpoint.** The asking run's target. It's generally available, so there's no toggle; the asking group needs workspace access to it.
- **Apps on-behalf-of-user authorization (Public Preview).** Chat's live asks, the owner's reads and **Run these grants as me** act as you through the app. The app asks for these user scopes when you first open it.
- **Act-as for the app.** The installer gives the app's service principal Act-as on the default group (`roles/group.assumer`), so the one-time run can submit as that group. It needs `GENIE_G1E_ACCOUNT_ID`. Without it, runs can't submit as the group.
- **Serverless compute.** The runner and each asking run are serverless jobs (environment version 4). There's nothing to turn on, but the workspace must offer serverless jobs.

**Optional: the app works without these, and this is what you lose**

- **Unified trace table (Beta, off by default).** The primary source of each ask's turn, Genie One's tool calls, its SQL attempts and its hand-offs. Set it at install with `GENIE_G1E_TRACE_TABLE`, or later in the app (see [Changing the trace table](#changing-the-trace-table)). For a table, the filtered view is created and the app's service principal gets `USE CATALOG`, `USE SCHEMA` and `SELECT` on it. Without it, the system tables below are used instead.
- **Domains API (Beta).** Without it, domain names come from the governed tag names.
- **`system.access.audit` (Public Preview).** The fallback for Genie One's tool calls when the trace table is off or hasn't delivered the turn, and the source of Pages, hand-off and change signals. It ingests late, so a later run's grade fills the tool calls in. Without both it and the trace table, Genie One's tool calls aren't shown or checked (they read not evaluable).
- **The other system tables:** `ai_gateway.usage` (the fallback's latency and status for each tool call, and Genie usage cost), `query.history` (a hand-off's SQL), `billing`, `access.table_lineage` and `information_schema.table_tags`. Each needs `USE SCHEMA` and `SELECT`; without one, what it gives reads not evaluable, with its reason.
- **Lakebase.** Needed for Chat's drafts and sessions, and for durable turn reservations in the optional Advisor. Running a benchmark and reading its results don't require Lakebase.
- **AI Gateway.** It's the default model route. With the classic route (`llm_route=classic` on the notebook, `GENIE_LLM_ROUTE=classic` in the terminal), the app calls serving endpoints directly. Nothing falls back to classic on its own.
- **The Prompt Registry (MLflow).** Optional. When it's on, the engine's prompts are registered there. When it's off, the package's pinned prompts run, and Setup reads the row "Not turned on (optional)" with "Prompt Registry: off (optional)". Nothing stops.
- **Unity Catalog trace location.** Without it, traces go to the default storage.

**Not used**

- Genie Ontology, `ai_decide` and OpenJev. The code doesn't call them. Older design pages mention them as history.

## The identities

| Identity | What it does | What it never does |
|---|---|---|
| **The signed-in person** | Picks the scope and a group they belong to, starts runs, reads results, opens a run and its chats. Each action runs with their own access. | Ask Genie One as themselves through a run, or grant anything the app wouldn't let them grant themselves. |
| **The app's service principal** | Runs the app and the two jobs. Calculates expected results, grades answers and publishes the results. Submits each asking run as its group, which needs Act-as on that group. Reads each scope's assets for the access checks. | Ask Genie One as itself. Grant anything. Read a group's rule set. Hold or use a secret. |
| **The asking group** | Asks Genie One in its own run. Its grants decide what Genie One can read and cite. Its Genie One history is cleared before each run. | Read the engine's tables. The group inherits `users` and `account users`, so the installer checks that neither holds a grant on the engine schema. |
| **The group's members** | People in the group. They start runs as it, and open its chats in Genie One from a result. | Nothing beyond the group's own access. |
| **The Jobs service** | Runs each job, and is recorded as `run_by` in the audit log. | Anything of the app's. |

The evaluation service principal, its OAuth secret, the secret scope, the role token and any Unity Catalog secret are gone. A new install never sets `G1E_EVAL_SECRET_SCOPE` (retired).

## What the installer does

The installer runs once, as the installing admin, on a full install. Each step is idempotent, says what it did in words, and never revokes. The terminal path runs these in `scripts/deploy_lib/g1e_access.py` from `scripts/deploy.sh`; the notebook path runs the same module from `notebooks/install.py`. A `--update` runs none of them (it renders the settings and applies the app's existing grants only).

1. **The default asking group.** It's named by `GENIE_G1E_DEFAULT_ASK_GROUP`, "Genie One Eval tester" by default. An existing group is used as it is: its members and access aren't changed. If it doesn't exist, the installer says it will create the account group with no members and no data access, and asks first (yes by default: the terminal's `[Y/n]`, the notebook's `g1e_confirm_default_ask_group` widget, which starts at true). On a yes it creates the group, assigns it to the workspace, and gives it workspace access and Databricks SQL access.
2. **You, as a member.** After a second yes (also the default), the installer adds the installing admin as a member of the default group. If the group already exists, it asks whether to add you. The terminal asks each question separately; on the notebook path, the `g1e_confirm_ask_group_member` widget answers this one.
3. **Act-as for the app.** With `GENIE_G1E_ACCOUNT_ID` set, the installer adds the app's service principal to Act-as (`roles/group.assumer`) on the group, keeping every other rule. The one-time run needs this to submit as the group. Without the account ID, Act-as isn't set and runs can't submit until you set it and install again.
4. **Read access to the code.** `users` gets CAN_READ on the folder that holds the job's notebooks. The code isn't secret, and a group run has to read it. The installer never grants CAN_VIEW on it.
5. **The engine-schema check.** `users` and `account users` must hold none of USE SCHEMA, SELECT, MODIFY or ALL PRIVILEGES on the engine schema. Any such grant is printed as "left for the catalog owner", with the REVOKE text. The installer doesn't revoke it.
6. **The trace view.** When `GENIE_G1E_TRACE_TABLE` names a table, the installer creates a filtered view over it, `<catalog>.genie_one_eval.g1e_genie_one_trace`, which holds only Genie One Eval's own turns, selected by conversation ID. It gives the installing admin SELECT on the engine's `observations` first, because the view runs with its owner's rights, and the app's service principal USE CATALOG, USE SCHEMA and SELECT on the view. If the trace setting names a view, the installer uses it as given and grants the same three on it. Any statement the admin can't run is printed as "left for" its owner, and the rest still run. The installer then saves the setting in the engine's `app_settings` table, which is what the app and the job read.
7. **The Eval Advisor.** Once the app is running with the new code, the installer sets up the Advisor (`scripts/deploy_lib/g1e_advisor.py`, the same module on both paths). It waits for the engine tables the Advisor reads, which the app creates at its first start and owns, and gives the installing admin SELECT on each, because the views read with their owner's rights. It then creates the serving schema and its views, the guide volume and the dedicated Genie Agent, gives the app's service principal read access, and saves the `advisor_binding` setting. With an access group set, it also gives that group CAN RUN on the Agent, CAN USE on the warehouse, and USE CATALOG, USE SCHEMA, SELECT and READ VOLUME on the serving schema and guide. It then deploys the app once more so the app reads the binding. A step it can't take is printed as "left for" its owner, with the command to run it again, and the rest of the app works without the Advisor. See [The Advisor on one installation](#the-advisor-on-one-installation).

The `app.yaml` values, `G1E_DEFAULT_ASK_GROUP`, `DATABRICKS_ACCOUNT_ID` and `G1E_TRACE_TABLE`, are rendered by both installers. `G1E_DEFAULT_ASK_GROUP` is only a starting value: once a default asking group is saved in the app, it wins, and a reinstall doesn't change it. `G1E_TRACE_TABLE` is a starting value too, but a full install saves it as the trace table setting, replacing one changed in the app (see [Changing the default asking group](#changing-the-default-asking-group) and [Changing the trace table](#changing-the-trace-table)). The engine's own tables are in `<catalog>.genie_one_eval`, created by the install and by the app at its first start, including the publication tables: publishing is on by default (see [Publishing evaluation results](./reference.md#publishing-evaluation-results)).

### Changing the trace table

The trace table setting lives in the engine's `app_settings` table, not in `app.yaml`. `G1E_TRACE_TABLE` is only the starting value: when no setting is saved yet, the app saves it once, and from then on the saved setting wins.

To set, change or clear it without reinstalling, open **Setup and access**, then **Trace table**. Only an admin can change it.

- **Save** checks the name's shape (`catalog.schema.name`, a table or a view over it), saves it, and checks Setup's trace table row again. The next run reads the new value.
- Setup's row says what arrived in the table, as the newest run saw it: its grade reads the view and records the last span of the engine's asks and whether a Genie One turn was among them. Setup doesn't scan the view itself, so the row says "not checked yet" until a run has been graded on the table.
- **Turn off** clears it. Runs then read the system tables instead.
- When the setting names a table, Setup shows the statements that create the filtered view and grant the app `SELECT` on it. They come from the same template the installer uses. Run them yourself, or choose **Run these grants as me** to run them with your own access. Each such run is logged in the engine's `grant_runs` table.

A full install saves the value of `GENIE_G1E_TRACE_TABLE` as the setting, so it replaces a setting changed in the app. A `--update` doesn't change the setting.

Lakebase keeps Chat's drafts and sessions. The installer's `lakebase_mode` creates a project, uses an existing one, or skips it.

### Changing the default asking group

The default asking group is the group a run asks as when it names none and has no last-used one. Its setting lives in the engine's `app_settings` table, beside the trace table. `G1E_DEFAULT_ASK_GROUP` in `app.yaml` is only its starting value: when no setting is saved, the app saves it once, and from then on the saved setting wins. A reinstall doesn't change a setting already saved in the app.

To change it, open **Setup and access**, then **Default asking group**, beside **Act as this group**. Only an admin can change it.

- **Save** checks the name's shape: an account group's display name, up to 255 characters, with no control characters, quotes, backslashes or placeholder text. Clear leaves no default, and a run then names its group.
- The save checks that Genie One Eval can act as the group, with the same check a run's start makes. If it can't, the reply says what's missing, in words. Act as is an account-console step: open the group in the account console and give the app's service principal **Act as** on it. The app can't do that step for you, and there's no SQL for it. If the group has never been asked as, the reply says the first run checks it.
- Setup shows the current default, its source (set here by a person, from `app.yaml` at install, or set by the installer) and the group's Act as row.

## What to grant

**What to grant** is one section on **Setup and access**. It gathers what the app and the default group need, from the same generators the rows use, so no statement is written twice:

- **The app's service principal.** Each grant row that isn't in place, with its statement. The statements are the ones each row shows under **Show SQL**. Words are shown as words, and never copied.
- **The trace table.** When it's set, the statements that create its filtered view and grant the app `SELECT` on it. When it's off, a line says what turning it on needs: `SELECT` on the trace table for the admin, and then the view's statements, which Setup shows once a table is set.
- **The default asking group.** Its role steps, as words: **Act as** in the account console, and the workspace access and Databricks SQL access the group needs to use Genie One and the warehouse.
- **Each scope's Access step.** One link per scope. A scope's data grants (its tables, views and Genie Agents) are one combined block on its Access step, and the section doesn't repeat it.

**Copy the SQL lines** copies the SQL lines only: the app's statements and the trace table's, each once. Only an admin sees the SQL and the copy; anyone else sees the words and the links.

## Owners

A scope's owners are on its **Settings** tab: its owners list, and its benchmark's creator, each with where it comes from. Owners can edit the scope's benchmark and see it unredacted, and each of its fixes goes to them. Setup has no Owners panel.

Domain owners aren't used. The app's sign-in can't read the Unity Catalog domains (Databricks Apps offers no user-authorization scope for them), and no grant changes that, so no screen shows domain owners.

## Getting members into a group

- **You** are added by the installer, after the second yes (the default).
- **Other testers** are added to the group by its manager, once. The app shows a row that says you're not a member, and a request that names you by email and asks the manager for **membership**.
- A group whose members you can't read says so in its row. The app doesn't guess.

## Asking as a group

When you start a run, the picker lists the groups you belong to. The app checks, with your own identity, that you are a member, and that the group is an account group assigned to the workspace and not `admins`, `users` or `account users`. Then:

- the run submits one asking run per group, as that group, through the same engine code;
- the group's Genie One history is cleared first, so earlier answers can't shape new ones. A run that can't clear its history stops before asking anything;
- Genie One is asked, and each answer's observation is recorded.

The asking run never asks who it is, because a group can't call the current-user API. It reads its workspace from its own context. The run's page can be opened by the person who started it and by the group's members. The group's chats in Genie One open from a result for its members.

## Per scope: the scope's grants

Each scope's readers need access to its assets: the asking group and the app's service principal each need USE CATALOG, USE SCHEMA and SELECT on the scope's Unity Catalog assets. Genie Agents get CAN_RUN and the warehouse CAN_USE.

The scope's grants form one list. It holds the SQL GRANTs that the asking group and each of the scope's persona groups lack, each to its own group, with no line repeated. After them come the shares: each Genie Agent in the scope needs the app's service principal at **CAN MANAGE**. A hand-off to an agent needs that share, or its answer can't be read, so its check reads not evaluable and Setup's row names the agent. The share is a workspace permission, not SQL. It's optional: the run still starts without it.

**Check access** shows the checked group's missing privileges and exact SQL under each owner. The owner is the person or group to ask; the group after `TO` is the one that would receive access. If the check doesn't return every statement, ask the owner to verify the listed permissions. An unconfirmed read is not a request to grant access.

Extra persona grants appear separately. **Show all SQL**, when available, combines the groups' statements and any manual shares. Each share names the Genie Agent's **Share** dialog and the command for the app's service principal. The app never runs a share: Databricks Apps offers no permissions scope for a person's token, so **Run these grants as me** runs the GRANTs only. That option is about who grants access, not who asks the benchmark questions.

- **The asset's owner or a domain curator runs the scope's grant statements.** The app shows each one (**Copy**), and they're the statements the app itself wrote for the scope.
- **Or run them as yourself**, with **Run these grants as me**. The app shows each statement in words ("Let `<group>` read `<table>`"), asks you to confirm, and runs each on its own, and reads the access back. The app runs only Unity Catalog GRANTs on a catalog, schema or table. It never runs a share: give each Genie Agent's CAN MANAGE by hand, in its Share dialog or with the CLI command the access step shows. A statement you can't grant is refused with the owner's name and the text to send them. The app's own identity never grants. Each run is logged in the engine schema.

The grant widens real access, and the check says so: a group grant gives everyone in the group that access, not only the evaluation.

## Per run

Starting a run checks, with your own identity:

- you're a member of the chosen group;
- the group is an account group assigned to the workspace, and isn't `admins`, `users` or `account users`;
- no other run is asking as that group now.

A run with no group can't start: the app says which group is missing and how to name one.

A run also doesn't start when the asking group is confirmed unable to read one of the scope's assets. The refusal (`asking_group_cannot_read`) names the first asset and its GRANT, says how many more need one, and shows the scope's whole grant list in one block: the GRANTs of the asking group and of the persona groups, then the shares, the same block the Access step shows. The block has **Run these grants as me** when the refusal names its scope. Only a missing SQL GRANT refuses the start; a share alone never does. A read that fails or can't tell doesn't stop the run.

**Blocked** is a question the asking group couldn't answer because it can't read the data, not a wrong answer. A question is Blocked when every repeat that could be graded was refused for access (the answer says access was denied, or a permission error) and the scope's access read shows the asset missing for the group. Its line reads "Blocked: `<group>` can't read `<asset>`" with the GRANT that fixes it. A persona's question names that persona's role group, and the scope's Access for that group decides it. The questions list has a Blocked filter with its count; Blocked questions are counted apart from wrong answers and from Not evaluable, and they are not evaluable until the grant is in place.

## The trace view

Genie One's turns are read from the unified trace table, through the filtered view the installer creates. The view shows only Genie One Eval's own turns, so the app never reads other traffic. The trace table is the primary source: when it holds an ask's turn, its tool calls are the ask's tool calls, and the audit log only corroborates them. Without a trace table, or before it delivers a turn, the app uses `system.access.audit` and `system.ai_gateway.usage` instead. They ingest later than the run grades, so a later run's grade of the same asking group fills the tool calls in. Without either source, the checks that need tool calls read not evaluable.

## What a person must still do

- **Answer both default-group questions.** Say yes to create the group (or name an existing one), and yes to become a member. Nothing is created or added without them.
- **Ask the group's manager** to add you as a member of any group you need to run as. The app writes the request for you.
- **Run each scope's grants**, or have its owner or curator run them. You can run them yourself with **Run these grants as me**. The app never does.
- **Have the catalog owner** run any statement the installer printed as "left for" them: a REVOKE of a broad grant on the engine schema, or a trace-table grant an admin couldn't make.
- **Check the Genie One API preview is on** for the workspace. Each run clears its group's Genie One history first, so earlier conversations can't colour the answers, and a run can't clear without it.
- **Read the Setup page** after install. Every row should read as done, or name the step left.

## Data visibility and retention

For a published retest, access to the original suggestion isn't enough. The comparison can depend on other questions, including controls and held-out questions. The app checks your access to the supporting evidence in both runs. If a must-never-break check used an earlier baseline that the saved pair can't identify, the comparison stays unavailable. The change can still be recorded as applied.

**Ask about this run** is a separate pilot. **It stays disabled in a standard installation.** Access to a benchmark and [publication of its results](./reference.md#publishing-evaluation-results) don't enable it. It requires an approved Agent, caller-filtered views and durable turn storage. Guide citations also require access to the approved guide files. The app rechecks delegated membership and Advisor access before sending a question, saving or displaying a reply, and restoring history. A cached group list or a one-time availability check isn't enough. Don't grant access to the underlying engine tables to make an answer appear.

The adapter uses [Agent mode](https://docs.databricks.com/api/genie/v1/agent-mode-create-response) with the viewer's delegated access. The warehouse belongs to the approved Agent configuration, not the request. Workbench sends one user message per turn and doesn't reuse the upstream conversation or forward previous messages. It ignores managed SQL output and refuses connector or sign-in prompts. [Stop](https://docs.databricks.com/api/genie/v1/genie-cancel-response) needs a matching terminal response for that Agent, conversation and message. Stopping the browser stream alone doesn't stop the request. Expiry in Workbench doesn't delete upstream history.

The browser doesn't save permission to use the Advisor. If the app can't confirm availability for the current viewer, the review screens still work without it. Only **Send** requests a new answer. Opening a run, following an evidence link and restoring a conversation don't. A wording example doesn't edit the benchmark or change a grade.

Answers can include business data, and the stored results keep them. Redaction applies per scope, as above. Deleting the feature leaves the engine's schema, its tables and volumes, and the experiment folder in place for an admin to drop if they choose ([runbook](../runbook.md#6-turn-the-feature-off)).

### Checking an Advisor installation

An administrator checks the dedicated Advisor during a change freeze. None of these checks creates resources or runs when a user opens a benchmark.

Check membership in the workspace where the views will be queried. `admins` is a workspace group: `is_member('admins')` can be true when `is_account_group_member('admins')` is false. For a configured access group, the views require both workspace and account membership. Neither check replaces current evidence permissions. Keep the serving namespace restricted to the approved workspace and audience.

1. Prepare the approved definition and guide from the release. Record their hashes independently of the workspace. `serialized_advisor_space` converts the definition to the Genie configuration format. It includes only four serving views and one dedicated managed volume. Column lists in this format are **not** access controls.
2. Before attaching the volume, call `check_guide_before_attachment` with the administrator's explicit workspace client and the pinned release inputs. The check reads the whole directory and compares each approved file byte for byte. Stop if any file is missing, extra, nested or different. [Attaching a volume starts billable indexing](https://docs.databricks.com/aws/en/genie-agents/volumes).
3. After approved provisioning, `inspect_advisor_binding` checks the workspace, warehouse, installed Agent configuration, serving view definitions and columns, and the complete guide. It requires a caller-entitlement source. Reading the [full configuration](https://docs.databricks.com/api/workspace/genie/getspace) requires **CAN EDIT** on the Advisor. Don't give viewers edit access for this check.
4. Keep the returned revision in the restricted deployment record. Compare it with the independently approved revision. Missing evidence or a mismatch blocks use. Replacing a view or volume, or changing the Agent revision, invalidates prior conversation evidence even if the names stay the same.

This readback identifies installed objects. It doesn't prove current entitlements, direct SQL isolation, effective tool restrictions, retrieval quality, retention or who can read a result. Verify those independently, along with costs, revocation and concurrent turn handling. Never run the administrator's inspection on the viewer's behalf.

### What the Advisor needs at startup

Workbench doesn't supply an authority for current permissions, policy changes or revocation. Apart from the single-installation binding below, which a full install writes, there is no installer option, environment switch or HTTP request that enables the Advisor. Without an independent authority that can meet the requirements below, leave the deployment input absent.

Before FastAPI startup, trusted deployment code outside Workbench can supply an immutable `AdvisorDeployment` on `app.state.advisor_deployment` for each worker. After Lakebase initialization, `install_review_runtime` checks the deployment locally. It rebuilds the canonical definition from the serving catalog, schema and volume location, verifies the complete versioned guide against the approved hashes and checks the inspected revision against the approval. The active Eval configuration must match the approved engine catalog, fixed schema and access group.

Missing or invalid inputs leave the Advisor disabled. Correct the deployment input and restart the workers to repeat installation. This check provisions nothing. The existing Lakebase pool must be available, and each new turn still needs a durable PostgreSQL reservation before inference. A pool alone doesn't prove that the reservation store is ready.

### The Advisor on one installation

A full install sets up a dedicated Advisor and binds it to the installation (step 7 of [What the installer does](#what-the-installer-does)). To set it up again, for example after a step was left for its owner, run this from a checkout of the installed commit, as the admin:

```bash
.venv/bin/python -I -m scripts.deploy_lib.g1e_advisor --profile <profile> --catalog <engine catalog> \
  --warehouse-id <warehouse> --app-sp <app service principal application ID> [--access-group <group>]
```

It creates the serving schema `genie_one_eval_advisor` with its four views, uploads the guide to the managed volume `advisor_guide`, creates the Genie Agent (or updates the one already bound) and grants the app's principal read access. It then saves the `advisor_binding` setting and gives the access group what each viewer's check needs. It prints `restart` when the binding is new or changed: deploy the app again (`./scripts/deploy.sh --update`) so it reads the binding. The views have no caller-entitlement table: rows are limited to the Eval access group, or admins when no group is set, so everyone in that group can see every published result.

At its next start the app downloads the guide, rebuilds the definition and reads every object back exactly. It also creates the Advisor's turn tables in its Lakebase schema. The binding is read back again every five minutes and each viewer's access is checked live; any mismatch turns the Advisor off. To remove it, clear the `advisor_binding` setting and restart the app.

### Evidence required outside Workbench

- **Approval.** `AdvisorApproval` pins the expected Agent configuration and managed revision, engine catalog, access group and separate decisions on retention, delegated caller policy and data ownership. Those decisions must cover this release, its data, upstream history, permitted use and revocation. Their SHA-256 digests identify the decisions; they don't authenticate them.
- **Current installation.** `current_binding()` must return the active approval and an independent administrator's inspection result for the exact Agent revision, views and guide volume. Never construct this evidence from the expected values.
- **Current viewer.** `current_viewer(obo)` must provide evidence for the exact request's delegated client and viewer, under the same approval and revision. It must establish the delegated `genie` scope, Agent, warehouse and serving-view access, and caller policy. A definite denial of volume access suppresses guide citations; an unknown decision isn't sufficient. Admin status, group membership, benchmark ownership and the app's service principal can't substitute for delegated rights.

Both readers must be synchronous and local. Use the source observation time, not the time of the read. The observation must fall within the approval window, can't be in the future and must be younger than the approved `max_age_seconds`. Use UTC epoch seconds for timestamps. Access ends when either the evidence or the approval expires. There is no default lifetime or grace period. Withdraw evidence immediately on change, revocation, failed synchronization or uncertainty.

The Advisor availability hint in `/config` adds no workspace probe or Agent call. It doesn't authorize a send. Changing the approved release or a decision prevents reuse of earlier replies; refreshing evidence under the same approval doesn't by itself invalidate them. Losing access doesn't erase history or cancel a request. See [stopping an Advisor question](../chat.md#stopping-an-advisor-question).
