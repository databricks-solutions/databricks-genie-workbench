---
sidebar_position: 9
description: "Permissions for Genie One Eval: who may start a run as which group, which identity does what and holds no secret, every grant each identity holds, how grants are checked and run, and who can see the results."
---

import Link from '@docusaurus/Link';

# Permissions

This page is the reference for who can do what in Genie One Eval, and which grants make it work. The guide's [Permissions and setup](./guide/permissions-and-setup.md) explains the same model in the order a person meets it. Where the two differ, this page is the detail.

A person may start a run only as a group they're a member of. The app never holds or mints a secret. It replaces an earlier design where the app asked Genie One as a dedicated evaluation service principal with an OAuth secret. That identity, its secret, its secret scope, and its role token are retired. When you read design records mentioning the evaluation service principal, they describe that earlier design and are kept as history.

## At a glance

- The feature is off until `GENIE_ONE_EVAL_ENABLED` is `true`. Off, every route returns 404.
- When on, workspace admins and members of `GENIE_ONE_EVAL_GROUP` can open it. An empty group means admins only.
- A run asks Genie One **as one group's identity**: never the person's, never the app's, never a service principal with a secret.
- A person may start a run, or choose a persona, only as a group they're a member of. Membership is read from the person's own identity. No rule set is read by the app.
- The app never grants anything. A person runs a grant with their own privilege, or the owner of the asset runs it.
- The engine writes only to `<catalog>.genie_one_eval`. Its schema is never readable by any group: `users` and `account users` hold nothing on it.
- `GET /config` checks each grant in [section 3](#3-grants-per-identity) and returns its status, and the statement or request that fixes it.

## 1. Identities

| Identity | What it does | What it never does |
|---|---|---|
| **The signed-in person** | Opens the view. Starts runs with their own token, as a group they belong to; picks the scope; reads results; opens a run and its chats. | Ask Genie One as themselves through a run. Read the engine's tables except through the app. |
| **The app's service principal** | Runs the app and the two jobs. Calculates expected results, grades answers and publishes the results. Submits each asking run as its group, with Act-as on that group. Holds the engine schema, reads each scope's assets, and reads the trace view. | Ask Genie One as itself. Grant anything. Read a group's rule set. Hold or use a secret. |
| **The asking group** | Asks Genie One in its own run. Its grants decide what Genie One can read and cite. | Read the engine schema. Its members and access are a real persona's, so the installer changes neither. |
| **The group's members** | Start runs as the group, and open its chats in Genie One from a result. | Anything beyond the group's own access. |
| **The Jobs service** | Runs each job. Recorded as `run_by` in the audit log. | Anything of the app's. |

**Dropped.** The evaluation service principal and its OAuth secret; the secret scope and its two keys; the role token minted from it; any Unity Catalog secret; the rule-set reads the app used to verify Assume. Nothing in the design holds a secret, and nothing mints a token.

## 2. Who can do what

- **Open the feature**: workspace admins, and members of `GENIE_ONE_EVAL_GROUP`, with the flag on.
- **Start a run, or choose a persona**: a member of the chosen group, where the group is an account group assigned to the workspace and not `admins`, `users` or `account users`. No other run may be asking as that group.
- **Read a run**: the person who started it, and the group's members, with Can View on the run's job.
- **Open a group's chat in Genie One**: members of the group, with `aid` in the link. Everyone else keeps the stored replay, redacted as in section 6.
- **Grant a scope's assets**: the asset's owner, or a domain curator, through the scope's grant statements. Or a person with the privilege, through **Run these grants as me**, which lets you run grants you wrote with your own identity.
- **Set up the default group**: the installing admin, through the installer's two confirmations. Other members are added by the group's manager.

### The access check

The check that gates a run uses the person's own identity, and only that. It asks whether the person is a member of the chosen group. If the membership can't be read, the check says so in its row, and the run doesn't start. It never assumes membership, and it never reads the group's rule set.

## 3. Grants per identity

"Granted by" says which path applies the grant: the terminal's `scripts/grant_permissions.py`, the notebook installer's `scripts/deploy_lib/`, "Installer" for the access steps in `g1e_access.py`, or "Human" when a person does it by hand with the statements in [section 4](#4-copy-paste-grant-sql). "Required" grants block **Start**. "Optional" grants never block a run; the checks that need them read not evaluable, with the reason ([section 5](#5-detect-and-explain)). Each row with a grant ID has an anchor named after that ID, so a link such as `permissions#app_sp.catalog.use_catalog` opens that row. The [runbook](./runbook.md) links to them.

### App service principal

| Object | Privilege | Why | Required | Milestone | Granted by | How probed |
|---|---|---|---|---|---|---|
| Catalog `<catalog>` | `USE CATALOG` | <Link id="app_sp.catalog.use_catalog" />Reach the engine's schema | Required | M1 | `grant_permissions.py`, notebook installer | `catalogs.get` as the app service principal |
| Schema `<catalog>.genie_one_eval` | `USE SCHEMA`, `CREATE TABLE`, `SELECT`, `MODIFY` | <Link id="app_sp.engine_schema.read_write" />Create and write the run tables, and read results | Required | M1 | `grant_permissions.py`, notebook installer | `grants.get_effective` on the schema |
| Schema `<catalog>.genie_one_eval` | `CREATE VOLUME` | <Link id="app_sp.engine_schema.create_volume" />Create the question-set and raw-payload volumes | Required | M1 | `grant_permissions.py`, notebook installer | `grants.get_effective` on the schema |
| Volumes in `<catalog>.genie_one_eval` | `READ VOLUME`, `WRITE VOLUME` | <Link id="app_sp.engine_volumes.read_write" />Read question sets; write uploads and raw payloads | Required | M1 | `grant_permissions.py`, notebook installer (granted on the schema) | `volumes.list` and `grants.get_effective` on each volume |
| SQL warehouse | `CAN_USE` | <Link id="app_sp.sql_warehouse.can_use" />Run reference SQL and the engine's writes; read results | Required | M1 | The existing `sql-warehouse` app resource | A `SELECT 1` statement on the warehouse |
| Job `genie-one-eval-runner` | `CAN_MANAGE` | <Link id="app_sp.job.can_manage" />Start runs of the runner job | Required | M1 | `deploy.sh` after the bundle deploy; notebook installer (`g1e_job.py`) | `jobs.get` and `jobs.get_permissions` |
| `system` catalog | `USE CATALOG` | <Link id="app_sp.system_catalog.use_catalog" />Reach the system tables | Optional | M1 | Already in `WATCH_SYSTEM_GRANTS` | Covered by the table probes below |
| Reference data: every object a question set's `reference_sql` reads | `USE CATALOG`, `USE SCHEMA`, `SELECT` | <Link id="app_sp.reference_data.select" />The row check runs each reference query as the app's service principal before each run to verify access | Optional | M1 | Human, from the statements in [section 4](#4-copy-paste-grant-sql) | `prepare` runs `EXPLAIN` on each reference query on each run; the Setup page shows it from M2 |
| Each Genie Agent a run's hand-offs reach | `CAN_MANAGE` | <Link id="app_sp.genie_agents.can_manage" />Read the asking group's hand-off conversation, so the row check can grade a handed-off answer. The Genie API lists another principal's conversations only at Can Manage | Optional | M2 | Human, in the agent's Share (a workspace permission, not SQL) | Grade records each agent's hand-off read on the run; the Setup page shows the newest run's |
| `system.access` schema; `system.access.audit` | `USE SCHEMA`, `SELECT` | <Link id="app_sp.system_access_audit.select" />Join audit rows to each ask | Optional | M2 | `WATCH_SYSTEM_GRANTS` | `SELECT 1 FROM system.access.audit LIMIT 0` |
| `system.ai_gateway` schema; `system.ai_gateway.usage` | `USE SCHEMA`, `SELECT` | <Link id="app_sp.system_ai_gateway_usage.select" />Join gateway usage rows; Genie usage cost | Optional | M2 | `WATCH_SYSTEM_GRANTS` | `SELECT 1 FROM system.ai_gateway.usage LIMIT 0` |
| `system.query` schema; `system.query.history` | `USE SCHEMA`, `SELECT` | <Link id="app_sp.system_query_history.select" />Match Genie One's SQL to warehouse statements | Optional | M2 | `WATCH_SYSTEM_GRANTS` | `SELECT 1 FROM system.query.history LIMIT 0` |
| `system.billing.usage`, `system.billing.list_prices` | `USE SCHEMA`, `SELECT` | <Link id="app_sp.system_billing.select" />Cost per run | Optional | M2 | `WATCH_SYSTEM_GRANTS` | `SELECT 1 FROM system.billing.usage LIMIT 0` |
| `system.access.table_lineage` | `SELECT` | <Link id="app_sp.system_table_lineage.select" />Tables Genie One's SQL reads, for the observed path | Optional | M2 | `WATCH_SYSTEM_GRANTS` | `SELECT 1 FROM system.access.table_lineage LIMIT 0` |
| The trace table or view named by `G1E_TRACE_TABLE` | `USE CATALOG`, `USE SCHEMA`, `SELECT` | <Link id="app_sp.trace_table.select" />Read Genie One's turns for each ask | Optional | M2 | Installer's trace step | `SELECT 1` from the trace value, as the app's service principal |
| MLflow experiment folder `<experiment-folder>` | `CAN_MANAGE` | <Link id="app_sp.experiment_folder.can_manage" />One MLflow experiment per scope | Optional | M2 | Installer, the folder's ACL | `workspace.get_permissions` on the folder |
| MLflow trace storage | write and read a trace | <Link id="app_sp.trace_store.write" />Save answer traces, so a Right or Wrong can be recorded | Optional | M2 | No grant: the app's outbound access to the storage host | One probe trace written and read back |
| `<catalog>.genie_one_eval.g1e_trace_otel_*` (MLflow's trace tables) | `MODIFY`, `SELECT` | <Link id="app_sp.trace_tables.read_write" />MLflow's trace tables in the engine schema, for storing and reading answer traces | Optional | M2 | Installer | Read after the trace-store probe |
| Scope catalogs | `BROWSE` | <Link id="app_sp.scope_catalog.browse" />Find expected and defining assets, even ones a group can't see | Optional | M2 | Human, one per scope catalog | `tables.get` with browse on each object |
| `system.information_schema.table_tags` | none beyond catalog access | <Link id="app_sp.table_tags.select" />Domain membership from governed tags | Optional | M2 | `WATCH_SYSTEM_GRANTS` | `SELECT 1 FROM system.information_schema.table_tags LIMIT 0` |
| Domains API | domain read (`MANAGE DISCOVER`, or `MANAGE DOMAIN` on chosen domains) | <Link id="app_sp.domains_api.read" />Domain names and descriptions | Optional | M2 | Human | One `GET /api/2.0/domains` |
| Checked assets | `READ METADATA` | <Link id="app_sp.effective_permissions.read_metadata" />Tell a hidden asset from a missing one | Optional | M2 | Human, per catalog | Read as the app's service principal on each checked asset |
| Schema `<catalog>.genie_one_eval` | `CREATE FUNCTION`, `EXECUTE`, `MANAGE` | <Link id="app_sp.engine_schema.prompt_registry" />Register and load the engine's prompts in the Prompt Registry, when it's on. Optional (PR-1): when it's off, the package's pinned prompts run without it, and nothing stops | Optional | M3-G | Human, when the registry is on | Read-only search of the engine schema's prompts; "feature disabled" reads as Off (optional) |
| Each asking group | `roles/group.assumer` (Act-as) | Lets the one-time run submit as the group | Required to submit | M2 | Installer, with `GENIE_G1E_ACCOUNT_ID` set | The submit is refused without it |

### Evaluation service principal (retired: these rows are now the asking group's)

The two rows below keep their grant IDs, which the setup checklist and the runbook still use. The identity they're named for is retired: Genie One is asked as the run's asking group.

| Object | Privilege | Why | Required | Milestone | Granted by | How probed |
|---|---|---|---|---|---|---|
| Genie One MCP service | No grant beyond workspace access | <Link id="eval_identity.genie_one_mcp.access" />Ask Genie One; the run checks it before its first ask | Required | M1 | Nothing to grant | Run-free, as the app's service principal: initialize and list tools, never an ask. Missing blocks Start; the words confirm the app's access was tested, and the asking group's own access is verified when the run starts |
| Workspace preview Genie One API (Beta) | preview on | <Link id="eval_identity.genie_one_api.preview" />Clear each asking group's Genie One history before a run, to avoid the group's earlier conversation affecting the benchmark | Required, while history clearing is on (the default) | M2 | Human: a workspace admin turns on the preview under Previews | Run-free, as the app's service principal: one read of the conversations, never an ask. 404 is the preview off (missing, and blocks Start); the words confirm the app's access was tested |

### Asking group

These rows are the asking group's own access, set by the installer and by each scope's statements. Their grants are checked on the Access step of each scope, not on the Setup checklist. The asking group has no grant on the engine schema.

| Object | Privilege | Why | Required | Milestone | Granted by | How probed |
|---|---|---|---|---|---|---|
| Workspace access and Databricks SQL access, on the default group | Workspace access; Databricks SQL access | The group must use Genie One and the warehouse | Required | M2 | Installer, when it creates the default group | The group's entitlements |
| Scope assets: each table, view and metric view in the scope | `USE CATALOG`, `USE SCHEMA`, `SELECT` | Genie One reads what the scope exposes | Required | M2 | Human, or the asset's owner: the scope's statements | `SHOW GRANTS` read on each asset, by name |
| Genie Agents in scope | `CAN_RUN` | Genie One can route to the agents | Required | M2 | Human: the scope's sharing steps | The agent's permissions |
| SQL warehouse | `CAN_USE` | The group runs its SQL on the warehouse | Required | M2 | Human: the scope's sharing steps | The warehouse's permissions |
| The job's code folders (the notebook folder and each workspace folder the job's dependencies read, such as the engine wheel and requirements file) | `CAN_READ`, for `users` | <Link id="asking_group.code_read" />The group's run reads these folders to run the job; a run with one missing is refused at start, and the words name each missing folder. A volume path in the job's dependencies needs `READ VOLUME` (Unity Catalog), which this check doesn't read, so the row stays unknown until it's confirmed | Required | M2 | Installer on a full install (not `--update`); otherwise a workspace admin or the folder's owner | The app service principal reads each folder's permissions: `users` holds `CAN_READ` or more on every one |
| The deployment's default asking group (`G1E_DEFAULT_ASK_GROUP`) | `Act-as` | <Link id="eval_identity.app_sp.act_as_default" />The app acts as the default group for a scope that doesn't choose one. Not applicable with no default group; the scope's Access step names the group for any other | Optional | M2 | Human: set `G1E_DEFAULT_ASK_GROUP`, or choose a group for each scope on its Access step | The same check as the scope's Access step: the newest asking run of that group |
| The app's user API scopes | `genie`, `sql` | <Link id="user_authorization.scopes" />Chat (`genie`) and Run these grants as me (`sql`) | Required | M2 | Human: declare them in the app's `user_api_scopes` and deploy the app again | The app reads its own `user_api_scopes` from the Apps API, as its service principal; cached 60 s |
| Lakebase, the app's database | `connected` | <Link id="app_sp.lakebase.pool" />Chat's drafts only; runs don't need it | Optional | M2 | Human: attach a Lakebase instance to the app | The app's own Lakebase pool state; no network read |
| The AI Gateway route | `query the gateway` | <Link id="app_sp.ai_gateway.route" />The AI checks and drafts; the classic serving endpoints are the fallback (`GENIE_LLM_ROUTE=classic`) | Optional | M2 | Human: enable the AI Gateway route for the app, or set `GENIE_LLM_ROUTE` to classic | No probe: states the configured LLM route (`GENIE_LLM_ROUTE`, gateway by default); ok when a route is configured; never blocks Start |
| The engine schema | None: `users` and `account users` hold no grant on it | Every group inherits `users`; a grant there would expose the benchmark's ground truth | Required | M2 | Checked by the installer and never granted; a grant found is listed for the catalog owner | The installer's engine-schema check |
| Default group membership | Member | A person may start a run only as a group they belong to | Required to start a run as it | M2 | Installer, after a second yes (the default); other members by the group's manager | The person's own membership |

## 4. Copy-paste grant SQL

The statements are generated per scope, and the Setup page shows each one. **Run these grants as me** runs the same statements, and only them. The first block is the reference-data grants that `prepare` checks on each run. The second is a scope's grants, with placeholders. Each GRANT names one principal. Genie Agents and the warehouse aren't Unity Catalog objects, so their shares are made in their own sharing dialogs. The grant widens real access: granting a scope to a group gives everyone in the group that access.

```sql
-- Reference data: each catalog and schema a question set's reference SQL reads (prepare checks it each run)
GRANT USE CATALOG ON CATALOG `<reference-catalog>` TO `<app-sp-application-id>`;
GRANT USE SCHEMA, SELECT ON SCHEMA `<reference-catalog>`.`<reference-schema>`
  TO `<app-sp-application-id>`;

-- A scope's assets: the asking group, then the app's service principal
GRANT USE CATALOG ON CATALOG `<catalog>` TO `<asking-group>`;
GRANT USE SCHEMA, SELECT ON SCHEMA `<catalog>`.`<schema>` TO `<asking-group>`;
GRANT USE CATALOG ON CATALOG `<catalog>` TO `<app-sp-application-id>`;
GRANT USE SCHEMA, SELECT ON SCHEMA `<catalog>`.`<schema>` TO `<app-sp-application-id>`;
```

## The trace view

The unified trace table is read through `<catalog>.genie_one_eval.g1e_genie_one_trace`, a view the installer creates over the table, with only Genie One Eval's own turns, selected by conversation ID. The installer gives the installing admin SELECT on the engine's `observations` first, because the view runs with its owner's rights, and the app's service principal the view's grants (the trace row in [section 3](#app-service-principal)). Without a trace table, the app reads answers without it, and the checks that need tool calls read not evaluable.

## 5. Detect and explain

- `GET /config` checks each grant on the Setup page as `ok`, `missing` or `unknown`. A missing required grant blocks **Start**, with the reason in words.
- The Access step reads each asset's effective privileges for the asking group, by name. A row turns ready only from that read, never from a GRANT's own success.
- A missing grant is shown as the statement to run, or the request to send. The app never writes it.
- A group the person isn't in is shown as "not a member", with the request to the group's manager. It isn't shown as a missing grant.
- Hidden is told from missing: a source the group can't see but the metadata shows is **hidden from this identity**, and its fix is an access request, not a new asset.

## 6. Data visibility and retention

- Results show each answer's citations. A citation to an asset the viewer can't read shows as **redacted**, without the asset's name.
- A scope's **owners** see its results unredacted. The owners are the scope's `owners` list, the technical and business owners of its domains, owners an admin adds per domain, and a generated benchmark's creator. Each source fails closed.
- Stored answers keep the business data Genie One returned. Deleting the feature leaves them in place.

## 7. Threats and mitigations

| Threat | Mitigation |
|---|---|
| A secret leaks from a job or a table | There is no secret. Nothing is minted, and the group's run holds no grant on the engine schema. |
| The app grants more access than a person intended | The app never grants. A person runs each statement with their own privilege and a confirmation. Too-broad access is shown as a REVOKE for the owner to run. |
| An asking group can read the benchmark's ground truth | The engine schema is checked for grants to `users` and `account users` at install, and any found is listed for the catalog owner. |
| A group's earlier chats shape a run's answers | The run clears its group's Genie One history first, and stops before asking if it can't. One run at a time per group. |
| A person runs as a group they aren't in | The membership check uses the person's own identity and refuses. The app never asks as itself as a fallback. |
| Trace data from other traffic is read | The app reads the filtered view, which holds only Genie One Eval's own turns. |

## Persona roles (M3)

A persona is a group. A persona that needs several groups' access is a nested group, which an admin sets up once in the workspace's group management; the nested group is the identity a run asks as. A scope's personas add their asking groups, each checked the same way as a run's group, with the same membership rule. There is nothing to create per persona beyond the group and its grants. Each persona gets its own asking run, and its results are labelled by group.

## Open items

- **Other testers' membership** is added by each group's manager. The app can show who's missing, not add them.
- **Non-admin Can View on a submitted run's page** is a check done when the app is built. Until it passes, the app shows the run's error it reads itself, and offers the page link to admins.
- **`DATABRICKS_ACCOUNT_ID`** is set in `app.yaml`. Whether Apps already injects it was not verified; if it does, the entry can go.
- **The notebook's second default-group answer** uses the same widget as the first. Its own widget is a deploy-file change for the lead.
- **The retired identity's name** is still the backend's table name for the two rows above (`_EVAL_TABLE` in `backend/services/genie_one_eval_grants.py`). Renaming it is a backend change.
