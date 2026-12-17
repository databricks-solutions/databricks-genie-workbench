# Genie Workbench

Genie Workbench is a Databricks App for creating, scoring, and optimizing Databricks Genie Agents. It combines a FastAPI backend, React/Vite frontend, Databricks On-Behalf-Of auth, Lakebase persistence, and the Genie Space Optimizer (GSO) benchmark pipeline.

Use it to:

- Create Genie Agents from business requirements and Unity Catalog data sources
- Score Genie Agent quality with an instant rule-based IQ scan
- Run benchmark-driven optimization through the Auto-Optimize pipeline
- Track scan history, starred spaces, sessions, and optimization state

## Quick Start

The recommended install path is the Databricks notebook installer.

### Databricks Notebook Installer

1. Clone this repo into a Databricks Git folder.
2. Open `notebooks/install.py`.
3. Attach a serverless compute session on Python 3.11 or later. The jobs the installer creates run on serverless environment version 4.
4. Set the notebook widgets:
   - `app_name`
   - `catalog`
   - `warehouse_id`
   - `lakebase_mode` (`create` / `existing` / `skip`)
   - `lakebase_project_name`
   - `llm_route` (optional; `gateway` by default)
5. Run the notebook from the top.

The notebook uses notebook-native `WorkspaceClient()` auth, creates a generated deployment source folder under `/Workspace/Users/<you>/.genie-workbench-deploy/<app-name>/app`, patches `app.yaml` there, provisions UC/Lakebase/GSO resources, and deploys the Databricks App from that generated source. The Git folder remains unchanged.

For widget details, prerequisites, Lakebase behavior, updates, and troubleshooting, see [the Deployment Guide](docs/docs/getting-started/deployment-guide.md).

### Local Terminal Installer

The local terminal path is still supported for users who want CLI-based deployment:

```bash
git clone <repo-url>
cd databricks-genie-workbench
databricks auth login --profile <workspace-profile>
./scripts/install.sh
```

For subsequent local terminal updates:

```bash
./scripts/deploy.sh --update
```

Do not run `databricks bundle init`; this project already has its bundle configuration.

### Genie One Eval (optional)

Before you install Genie One Eval, a workspace admin turns on:

- **Genie One API** (Beta preview, under Previews): the product under test. Without it, a run stops before it asks.
- **Apps on-behalf-of-user authorization** (Public Preview): Chat and the owner's reads act as you.
- **The app's Act-as on the default group**, which the installer sets. It needs `GENIE_G1E_ACCOUNT_ID`.
- **Serverless jobs**: the runner and each asking run.

Everything else is optional and degrades to "not evaluable" with its reason: the trace table, the Domains API, the audit and other system tables, Lakebase (Chat's drafts only), and the Prompt Registry (the pinned prompts run without it). The full list is in [What the app needs turned on](docs/docs/platform/genie-one-eval/guide/permissions-and-setup.md#what-the-app-needs-turned-on).

Genie One Eval is installed by both paths, and stays off until you turn it on. Set these as notebook widgets, or for the terminal path in `.env.deploy` or the environment. `scripts/install.sh` rewrites `.env.deploy` each time it runs, so add these lines after it runs, not before:

| Notebook widget | Terminal setting | Default | What it sets |
|---|---|---|---|
| `genie_one_eval_enabled` | `GENIE_ONE_EVAL_ENABLED` | `false` | Turns the feature on. Off, its page and routes are hidden. |
| `genie_one_eval_group` | `GENIE_ONE_EVAL_GROUP` | empty | A workspace group that may open it, besides admins. Empty: admins only. |
| `g1e_default_ask_group` (and `g1e_confirm_default_ask_group`) | `GENIE_G1E_DEFAULT_ASK_GROUP` | `Genie One Eval tester` | The default asking group. Empty: none. |
| `g1e_account_id` | `GENIE_G1E_ACCOUNT_ID` | empty | The account's ID (a UUID). The installer uses it to set the app's Act-as on the default group, so runs can submit as it. Empty: runs can't submit as that group. |
| `g1e_trace_table` | `GENIE_G1E_TRACE_TABLE` | empty | `catalog.schema.table` of the unified trace table, or of a view over it. Empty: off. |
| `g1e_experiment_folder` | `GENIE_G1E_EXPERIMENT_FOLDER` | `/Users/<app-sp-application-id>/genie-one-eval` | The MLflow folder for each scope's experiment. Never under `/Shared`. |

When it's enabled, a full install:

1. Creates the engine schema `<catalog>.genie_one_eval`, its tables and volumes, and two jobs: `genie-one-eval-runner` and `genie-one-eval-generate`.
2. Creates the default asking group if it doesn't exist, after a first yes. The terminal asks y/N; on the notebook, `g1e_confirm_default_ask_group` must be `true`. Without a yes, nothing is created. If you can't create account groups, it asks for an existing group's name instead. Once created, the group has workspace access and Databricks SQL access, and no members.
3. After a second yes, adds you as a member of the default group. If the group already exists, it asks whether to add you. The notebook answers both questions with the one widget. Other testers are added by the group's manager. A person may start a run only as a group they belong to.
4. Gives the app's service principal Act-as on the default group, when `g1e_account_id` is set, so the one-time run can submit as the group.
5. Gives `users` CAN_READ on the code folder, so the group's asking runs can read the job code.
6. Checks that `users` and `account users` hold no grant on the engine schema. Any grant it finds is printed with its REVOKE, for the catalog owner. The installer never revokes.
7. If a trace table is set, creates the view `<catalog>.genie_one_eval.g1e_genie_one_trace`, with Genie One Eval's own turns only, and gives the app read on it. The trace table itself must already exist.

Each step is idempotent, and prints what it did. Lakebase is optional for Genie One Eval: Chat's drafts and sessions need it, and runs don't.

What a person must still do by hand:

- Answer both default-group questions, and name an existing group if you can't create one.
- Ask a group's manager to add you as a member of any group you need to run as, and to add other testers. The app writes the request.
- Run each scope's grants on its assets, or have the scope's owner or curator run them. You can run them yourself with **Run these grants as me**, if you hold the privilege.
- Have the catalog owner run any statement the installer printed as "left for" them.
- Check that the workspace preview **Genie One API** is on. Each run clears its group's Genie One history first.

The settings, the access steps and the permissions model are in [Permissions and setup](docs/docs/platform/genie-one-eval/guide/permissions-and-setup.md), and every setting and job parameter is in the [reference](docs/docs/platform/genie-one-eval/guide/reference.md).

## Demo Data

If you do not have a dataset ready, `notebooks/demo-data/` includes standalone Databricks notebooks that generate synthetic Unity Catalog datasets for banking, healthcare, retail, SaaS churn, talent advisory, and wind turbine maintenance demos. See [notebooks/demo-data/README.md](notebooks/demo-data/README.md) for the available schemas, configuration variables, and permissions.

## Prerequisites

Notebook installer:

- Databricks workspace with Apps enabled
- Unity AI Gateway available in the workspace's region (see [LLM calls](#llm-calls))
- SQL Warehouse
- Unity Catalog with permission to create the GSO schema
- Repo cloned into a Databricks Git folder
- Databricks compute that can run `%pip install`

Local terminal installer additionally requires:

- Databricks CLI v0.297.2+
- Python 3.11+
- uv
- Node.js and npm

Lakebase is optional, but without it scan history, starred spaces, and agent sessions are stored in memory only.

### Installer permissions

The installer creates a Databricks App, UC schema/volume/tables, a Lakebase Autoscaling project, an optional MLflow experiment, and a Jobs-managed optimization job, and grants the app's service principal across all of them. **Most installers will need workspace-admin equivalents.** At minimum, the installer needs:

- Apps create entitlement and `CAN_MANAGE` on the resulting app
- `CAN_USE` on the SQL warehouse
- `USE CATALOG` + `CREATE SCHEMA` on the target catalog (and ownership / `MANAGE` to grant the SP)
- Lakebase Autoscaling project creation and ownership (to create the Postgres role and run database `GRANT`s)
- Workspace files write for `databricks sync` and the MLflow experiment path
- Jobs create entitlement and `CAN_MANAGE` on the GSO job
- `CAN_MANAGE` on any Genie Agents being granted to the app SP (optional step)

For the full entitlement list, see [Installer permissions](docs/docs/getting-started/deployment-guide.md#installer-permissions) and [Authentication & Permissions](docs/docs/platform/authentication.md).

### LLM calls

Every LLM call the app and the optimization job make goes through Unity AI Gateway by default, tagged so its cost shows up per feature in `system.ai_gateway.usage`. Both installers send one test request to the gateway and stop with guidance if it fails. To call model serving endpoints directly instead, install with `llm_route=classic` (notebook) or `GENIE_LLM_ROUTE=classic` (terminal); nothing falls back to classic on its own.

The installers grant nothing on the gateway models. If your workspace restricts who can use them, both the app's users and the app's service principal need access. See [Model access for LLM calls](docs/docs/platform/authentication.md#model-access-for-llm-calls).

## Documentation

Start with the [Introduction](docs/docs/getting-started/introduction.md); the canonical documentation is the Docusaurus site under [`docs/docs/`](docs/docs/).

Common references:

- [Deployment Guide](docs/docs/getting-started/deployment-guide.md): notebook and local installer flows, Lakebase setup, updates, teardown
- [Upgrading](docs/docs/getting-started/upgrading.md): find your version, upgrade steps, what changes between versions, troubleshooting
- [Architecture Overview](docs/docs/getting-started/architecture-overview.md): backend, frontend, persistence, deployment design
- [Authentication & Permissions](docs/docs/platform/authentication.md): OBO vs service principal behavior and required grants
- [Auto-Optimize](docs/docs/features/auto-optimize.md): GSO optimization pipeline
- [Operations Guide](docs/docs/platform/operations.md): Lakebase, MLflow, app logs, GSO job operations
- [Troubleshooting](docs/docs/reference/troubleshooting.md): common install and runtime failures
- [Environment Variables](docs/docs/reference/environment-variables.md): `app.yaml`, `.env.deploy`, and notebook widget variable flow

## Development Notes

This app runs only on Databricks Apps. Do not run a local `uvicorn` server for app testing; OBO auth, Lakebase, app resources, and Unity AI Gateway are Databricks-managed runtime dependencies.

Dependency lock files are the source of truth and should be committed when changed:

- `uv.lock`
- `frontend/package-lock.json`

Do not edit `requirements.txt` manually. It is generated from `uv.lock` and excluded from Databricks App deployment so the platform uses `uv sync` from `pyproject.toml` and `uv.lock`.

## Help

Databricks support does not cover this project. For questions or bugs, open a GitHub issue and the team will help on a best-effort basis.

## License

&copy; 2025 Databricks, Inc. All rights reserved. The source in this repository is provided subject to the Databricks License [https://databricks.com/db-license-source]. All included or referenced third party libraries are subject to the licenses set forth below.

| library | description | license | source |
|---|---|---|---|
| asyncpg | Fast PostgreSQL client for asyncio | Apache-2.0 | https://pypi.org/project/asyncpg/ |
| class-variance-authority | CSS class name composition utility | Apache-2.0 | https://github.com/joe-bell/cva |
| clsx | Utility for constructing className strings | MIT | https://github.com/lukeed/clsx |
| databricks-sdk | Databricks SDK for Python | Apache-2.0 | https://pypi.org/project/databricks-sdk/ |
| fastapi | Modern async web framework for APIs | MIT | https://pypi.org/project/fastapi/ |
| httpx | Async/sync HTTP client | BSD-3-Clause | https://pypi.org/project/httpx/ |
| lucide-react | Icon library for React | ISC | https://github.com/lucide-icons/lucide |
| mlflow | ML experiment tracking and model registry | Apache-2.0 | https://pypi.org/project/mlflow/ |
| pandas | Data manipulation and analysis | BSD-3-Clause | https://pypi.org/project/pandas/ |
| prism-react-renderer | Syntax highlighting with Prism for React | MIT | https://github.com/FormidableLabs/prism-react-renderer |
| psycopg | PostgreSQL database adapter (v3) | LGPL-3.0 | https://pypi.org/project/psycopg/ |
| pydantic | Data validation using Python type hints | MIT | https://pypi.org/project/pydantic/ |
| pydantic-settings | Settings management with Pydantic | MIT | https://pypi.org/project/pydantic-settings/ |
| python-dotenv | Load environment variables from .env files | BSD-3-Clause | https://pypi.org/project/python-dotenv/ |
| pyyaml | YAML parser and emitter | MIT | https://pypi.org/project/PyYAML/ |
| react | Library for building user interfaces | MIT | https://github.com/facebook/react |
| react-diff-viewer-continued | Text diff viewer component for React | MIT | https://github.com/aeolun/react-diff-viewer-continued |
| react-dom | React DOM rendering | MIT | https://github.com/facebook/react |
| react-markdown | Render Markdown as React components | MIT | https://github.com/remarkjs/react-markdown |
| recharts | Charting library for React | MIT | https://github.com/recharts/recharts |
| remark-gfm | GitHub Flavored Markdown support for remark | MIT | https://github.com/remarkjs/remark-gfm |
| requests | HTTP library for Python | Apache-2.0 | https://pypi.org/project/requests/ |
| sql-formatter | SQL query formatter | MIT | https://github.com/sql-formatter-org/sql-formatter |
| sqlglot | SQL parser, transpiler, and optimizer | MIT | https://pypi.org/project/sqlglot/ |
| sqlmodel | SQL databases with Python and Pydantic | MIT | https://pypi.org/project/sqlmodel/ |
| tailwind-merge | Merge Tailwind CSS classes without conflicts | MIT | https://github.com/dcastil/tailwind-merge |
| uvicorn | ASGI web server | BSD-3-Clause | https://pypi.org/project/uvicorn/ |
