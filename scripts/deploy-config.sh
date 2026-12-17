#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# deploy-config.sh — shared configuration for deploy.sh
#
# Sourced (not executed) by deploy scripts. Reads deployment settings from
# environment variables with sensible defaults and validates required values.
#
# Environment variables (set these before running deploy.sh):
#
#   GENIE_WAREHOUSE_ID       (required)  SQL Warehouse ID for query execution
#   GENIE_CATALOG            (required)  Unity Catalog name (must have CREATE SCHEMA permission)
#   GENIE_APP_NAME           (optional)  Databricks App name          [default: genie-workbench]
#   GENIE_DEPLOY_PROFILE     (optional)  Databricks CLI profile       [default: DEFAULT]
#   GENIE_LLM_MODEL          (optional)  Default LLM serving endpoint [default: databricks-claude-opus-5-5]
#   GENIE_LLM_ROUTE          (optional)  gateway | classic            [default: gateway]
#   GENIE_BYOK_ENABLED       (optional)  true | false (gateway only)  [default: false]
#   GENIE_LAKEBASE_INSTANCE  (optional)  Lakebase instance name       [default: none]
#   GENIE_MLFLOW_EXPERIMENT_ID (optional) MLflow experiment ID for agent tracing [default: disabled]
#   GENIE_ONE_EVAL_ENABLED   (optional)  true | false: false turns Genie One Eval off [default: true]
#   GENIE_ONE_EVAL_GROUP     (optional)  Genie One Eval access group  [default: none, admins only]
#   GENIE_G1E_EXPERIMENT_FOLDER (optional) Genie One Eval experiment folder, never under /Shared
#                            [default: /Users/<app-sp-application-id>/genie-one-eval]
#   GENIE_G1E_DEFAULT_ASK_GROUP (optional) The default asking group's display name (ADR-118, ID-6). The
#                            full install creates it after a Y/n confirmation (yes by default) when it's missing [default:
#                            "Genie One Eval tester"; set empty for none]
#   GENIE_G1E_ACCOUNT_ID     (optional) The account ID (a UUID) for the Act-as rule-set read (ADR-118).
#                            [default: none; the app fails closed to membership]
#   GENIE_G1E_LLM_ENDPOINT   (optional) The writer and judge model's serving endpoint (ADR-056, ADR-057). Empty
#                            keeps the app on LLM_MODEL [default: none]
#   GENIE_G1E_TRACE_TABLE    (optional) catalog.schema.table of the unified trace table (UT-1, TT-1). The full
#                            install creates a filtered view over it and the app reads the view [default: off]
#   GENIE_UPDATE_CHECK       (optional)  true | false | empty (ask users on the Admin tab) [default: empty]
#
# After sourcing, the following variables are available:
#   APP_NAME, CATALOG, GSO_SCHEMA, WAREHOUSE_ID, PROFILE, LLM_MODEL, LLM_ROUTE,
#   BYOK_ENABLED, MLFLOW_EXPERIMENT_ID, UPDATE_CHECK, G1E_EXPERIMENT_FOLDER,
#   G1E_DEFAULT_ASK_GROUP, G1E_ACCOUNT_ID, G1E_TRACE_TABLE;
#   and G1E_ENABLED, G1E_GROUP after _g1e_check_settings
# ---------------------------------------------------------------------------

# ── Load .env.deploy if present (in project root) ─────────────────────────
_PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
_DEPLOY_ENV="$_PROJECT_DIR/.env.deploy"
if [ -f "$_DEPLOY_ENV" ]; then
    set -a
    # shellcheck disable=SC1090
    source "$_DEPLOY_ENV"
    set +a
fi

# ── Resolve config from env vars ─────────────────────────────────────────
APP_NAME="${GENIE_APP_NAME:-genie-workbench}"
CATALOG="${GENIE_CATALOG:-}"
GSO_SCHEMA="genie_space_optimizer"  # Fixed default — matches GSO convention
WAREHOUSE_ID="${GENIE_WAREHOUSE_ID:-}"
PROFILE="${GENIE_DEPLOY_PROFILE:-DEFAULT}"
LLM_MODEL="${GENIE_LLM_MODEL:-databricks-claude-opus-5-5}"
LLM_ROUTE="$(echo "${GENIE_LLM_ROUTE:-gateway}" | tr '[:upper:]' '[:lower:]')"
BYOK_ENABLED="$(echo "${GENIE_BYOK_ENABLED:-false}" | tr '[:upper:]' '[:lower:]')"
LAKEBASE_INSTANCE="${GENIE_LAKEBASE_INSTANCE:-}"
MLFLOW_EXPERIMENT_ID="${GENIE_MLFLOW_EXPERIMENT_ID:-}"
# Empty means the default under the app service principal's home, which
# deploy.sh fills in once it knows the principal (WI-M2-15).
G1E_EXPERIMENT_FOLDER="${GENIE_G1E_EXPERIMENT_FOLDER:-}"
# ADR-118 (AU-1). The default group's name defaults to "Genie One Eval tester" (ID-6); `-` rather than `:-` so an
# explicit empty value means none.
G1E_DEFAULT_ASK_GROUP="${GENIE_G1E_DEFAULT_ASK_GROUP-Genie One Eval tester}"
G1E_ACCOUNT_ID="${GENIE_G1E_ACCOUNT_ID:-}"
G1E_TRACE_TABLE="${GENIE_G1E_TRACE_TABLE:-}"
G1E_LLM_ENDPOINT="${GENIE_G1E_LLM_ENDPOINT:-}"
UPDATE_CHECK_RAW="${GENIE_UPDATE_CHECK:-}"
case "$(echo "$UPDATE_CHECK_RAW" | tr '[:upper:]' '[:lower:]')" in
    true|yes|y|1)  UPDATE_CHECK="true" ;;
    false|no|n|0)  UPDATE_CHECK="false" ;;
    *)             UPDATE_CHECK="" ;;
esac

# ── Validate required values ─────────────────────────────────────────────
if [ -z "$WAREHOUSE_ID" ]; then
    echo "ERROR: GENIE_WAREHOUSE_ID is required but not set." >&2
    echo "" >&2
    echo "Set it as an environment variable:" >&2
    echo "  export GENIE_WAREHOUSE_ID=<your-sql-warehouse-id>" >&2
    echo "" >&2
    echo "Or create a .env.deploy file in the project root:" >&2
    echo "  echo 'GENIE_WAREHOUSE_ID=<your-sql-warehouse-id>' >> .env.deploy" >&2
    exit 1
fi

if [ -z "$CATALOG" ]; then
    echo "ERROR: GENIE_CATALOG is required but not set." >&2
    echo "" >&2
    echo "Set it as an environment variable:" >&2
    echo "  export GENIE_CATALOG=<your-catalog>" >&2
    exit 1
fi

if [ "$LLM_ROUTE" != "gateway" ] && [ "$LLM_ROUTE" != "classic" ]; then
    echo "ERROR: GENIE_LLM_ROUTE must be 'gateway' or 'classic' (got '$GENIE_LLM_ROUTE')." >&2
    exit 1
fi

if [ "$BYOK_ENABLED" != "true" ] && [ "$BYOK_ENABLED" != "false" ]; then
    echo "ERROR: GENIE_BYOK_ENABLED must be 'true' or 'false' (got '$GENIE_BYOK_ENABLED')." >&2
    exit 1
fi

# Genie One Eval (WI-M2-33, WI-M2-15): checked by the notebook installer's own
# rules, so both paths accept and refuse the same values. The flag is true or
# false (trimmed, any case; unset is true); the group refuses only control
# characters and placeholder-shaped text, since deploy.sh renders app.yaml with
# config.py, not sed. The experiment folder is a canonical workspace path, never
# under /Shared (aliases such as /Users/x/../../Shared too), and the scope a
# Databricks scope name. config.py names the setting and what it refuses. It
# runs on the project's Python, picked as preflight.sh's bundle guard picks it,
# never a bare python3, so deploy.sh calls this right after that guard and
# before any workspace call. Sets G1E_ENABLED and G1E_GROUP.
_g1e_config() {
    if [ -x "$_PROJECT_DIR/.venv/bin/python" ]; then
        "$_PROJECT_DIR/.venv/bin/python" "$_PROJECT_DIR/scripts/deploy_lib/config.py" "$@"
    else
        uv run --frozen --project "$_PROJECT_DIR" python "$_PROJECT_DIR/scripts/deploy_lib/config.py" "$@"
    fi
}
_g1e_check_settings() {
    if ! G1E_ENABLED="$(_g1e_config g1e-enabled "${GENIE_ONE_EVAL_ENABLED:-}")"; then
        exit 1
    fi
    if ! G1E_GROUP="$(_g1e_config g1e-group "${GENIE_ONE_EVAL_GROUP:-}")"; then
        exit 1
    fi
    if [ -n "$G1E_EXPERIMENT_FOLDER" ]; then
        if ! _g1e_config g1e-experiment-folder "$G1E_EXPERIMENT_FOLDER" >/dev/null; then
            echo "ERROR: GENIE_G1E_EXPERIMENT_FOLDER is refused (got '$G1E_EXPERIMENT_FOLDER')." >&2
            exit 1
        fi
    fi
    # ADR-118 (AU-1): the default asking group, the account ID and the trace table, refused before any workspace call.
    if ! G1E_DEFAULT_ASK_GROUP=$(_g1e_config g1e-default-ask-group "$G1E_DEFAULT_ASK_GROUP"); then
        echo "ERROR: GENIE_G1E_DEFAULT_ASK_GROUP is refused." >&2
        exit 1
    fi
    if ! G1E_ACCOUNT_ID=$(_g1e_config g1e-account-id "$G1E_ACCOUNT_ID"); then
        echo "ERROR: GENIE_G1E_ACCOUNT_ID is refused (it must be the account's UUID)." >&2
        exit 1
    fi
    if ! G1E_LLM_ENDPOINT=$(_g1e_config g1e-llm-endpoint "$G1E_LLM_ENDPOINT"); then
        echo "ERROR: GENIE_G1E_LLM_ENDPOINT is refused." >&2
        exit 1
    fi
    if ! G1E_TRACE_TABLE=$(_g1e_config g1e-trace-table "$G1E_TRACE_TABLE"); then
        echo "ERROR: GENIE_G1E_TRACE_TABLE is refused (it must be catalog.schema.table)." >&2
        exit 1
    fi
}

# ADR-118 (AU-1): the access steps (default group, Act-as, code folder, engine-schema check, trace view) run as the
# notebook installer's own module, so both paths make the same calls. Full installs only: deploy.sh never calls this
# on --update. Its status lines go to stderr; its last stdout line is the trace value app.yaml takes.
_g1e_access() {
    if [ -x "$_PROJECT_DIR/.venv/bin/python" ]; then
        (cd "$_PROJECT_DIR" && "$_PROJECT_DIR/.venv/bin/python" -m scripts.deploy_lib.g1e_access "$@")
    else
        (cd "$_PROJECT_DIR" && uv run --frozen --project "$_PROJECT_DIR" python -m scripts.deploy_lib.g1e_access "$@")
    fi
}
# The Eval Advisor's setup (scripts/deploy_lib/g1e_advisor.py), the notebook installer's own module too. Full installs
# only, after the app is RUNNING. Its status lines go to stderr; it prints "restart" when the app must restart to read
# a new binding, and it exits 0 even when a step fails (the Advisor then stays off).
_g1e_advisor() {
    if [ -x "$_PROJECT_DIR/.venv/bin/python" ]; then
        (cd "$_PROJECT_DIR" && "$_PROJECT_DIR/.venv/bin/python" -m scripts.deploy_lib.g1e_advisor "$@")
    else
        (cd "$_PROJECT_DIR" && uv run --frozen --project "$_PROJECT_DIR" python -m scripts.deploy_lib.g1e_advisor "$@")
    fi
}
if [ -n "$UPDATE_CHECK_RAW" ] && [ -z "$UPDATE_CHECK" ]; then
    echo "WARNING: GENIE_UPDATE_CHECK='$UPDATE_CHECK_RAW' is not true or false; users will be asked on the Admin tab." >&2
fi

# ── Print config summary ─────────────────────────────────────────────────
_print_config() {
    echo "  ┌─ Configuration ─────────────────────────────────────────┐"
    echo "  │  Profile:      $PROFILE"
    echo "  │  App name:     $APP_NAME"
    echo "  │  Catalog:      $CATALOG"
    echo "  │  GSO Schema:   ${CATALOG}.${GSO_SCHEMA}"
    echo "  │  Warehouse ID: $WAREHOUSE_ID"
    echo "  │  Default LLM:  $LLM_MODEL"
    echo "  │  LLM route:    $LLM_ROUTE (BYOK: $BYOK_ENABLED)"
    echo "  │  Lakebase:     $LAKEBASE_INSTANCE"
    echo "  │  MLflow:       ${MLFLOW_EXPERIMENT_ID:-<disabled>}"
    echo "  │  Genie One Eval: $G1E_ENABLED (group: ${G1E_GROUP:-<admins only>})"
    echo "  │  G1E folder:   ${G1E_EXPERIMENT_FOLDER:-/Users/<app-sp>/genie-one-eval}"
    echo "  │  G1E ask grp:  ${G1E_DEFAULT_ASK_GROUP:-<none>}"
    echo "  │  G1E account:  ${G1E_ACCOUNT_ID:-<unset: Act-as fails closed>}"
    echo "  │  G1E trace:    ${G1E_TRACE_TABLE:-<off>}"
    echo "  │  Release check: ${UPDATE_CHECK:-ask users on the Admin tab}"
    echo "  └─────────────────────────────────────────────────────────┘"
}
