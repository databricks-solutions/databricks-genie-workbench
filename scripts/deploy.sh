#!/usr/bin/env bash
set -euo pipefail

# ---------------------------------------------------------------------------
# deploy.sh — deploy Genie Workbench app and configure permissions.
#
# Three modes:
#   Full deploy (default):
#     1. Pre-flight checks
#     2. Build frontend
#     3. Create app (if not exists)
#     4. Full-sync files to workspace
#     5. Resolve app SP + Grant UC permissions (+ enable CDF on GSO tables)
#     6. Deploy optimization job via bundle — GSO v2 linear 4-task DAG:
#        intake_and_snapshot -> benchmark_qc_and_repair ->
#        optimize -> publish_and_audit
#        plus the Genie One Eval job (prepare -> ask -> grade -> publish)
#        (databricks bundle deploy -t app)
#     7. Redeploy app (apps deploy --source-code-path)
#     8. Verify deployment
#
#   Update mode (--update):
#     1. Pre-flight checks
#     2. Build frontend
#     3. Sync files to workspace
#     4. Resolve app SP + Grant UC permissions (+ enable CDF on GSO tables)
#     5. Deploy optimization job via bundle
#     6. Redeploy app (apps deploy --source-code-path)
#     7. Verify deployment
#     Skips app creation.
#     Use for code-only changes when the app already exists.
#
#   Destroy mode (--destroy):
#     1. Clean up runtime-created jobs
#     2. Destroy bundle-managed optimization job
#     3. Delete the app
#
# Usage:
#   export GENIE_WAREHOUSE_ID=<your-warehouse-id>   # required
#   export GENIE_CATALOG=my_catalog                  # required
#   ./scripts/deploy.sh                              # full deploy
#   ./scripts/deploy.sh --update                     # code-only update
#   ./scripts/deploy.sh --destroy                    # destroy everything
#   ./scripts/deploy.sh --destroy --auto-approve     # destroy without confirmation
#
# Or use a .env.deploy file (see deploy-config.sh for all options).
# ---------------------------------------------------------------------------

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

# ── Parse flags ────────────────────────────────────────────────────────────
UPDATE_ONLY=false
DESTROY_MODE=false
AUTO_APPROVE=false
for arg in "$@"; do
    case "$arg" in
        --update)       UPDATE_ONLY=true ;;
        --destroy)      DESTROY_MODE=true ;;
        --auto-approve) AUTO_APPROVE=true ;;
    esac
done

# shellcheck source=deploy-config.sh
source "$SCRIPT_DIR/deploy-config.sh"

# shellcheck source=preflight.sh
source "$SCRIPT_DIR/preflight.sh"

_preflight_check_vc_bundle_content
_g1e_check_settings

# ═══════════════════════════════════════════════════════════════════════════
# DESTROY MODE
# ═══════════════════════════════════════════════════════════════════════════
if [ "$DESTROY_MODE" = "true" ]; then
    echo "╔══════════════════════════════════════════════════════════════╗"
    echo "║  Genie Workbench — Destroy                                   ║"
    echo "╚══════════════════════════════════════════════════════════════╝"
    _print_config

    if [ "$AUTO_APPROVE" != "true" ]; then
        echo ""
        echo "  This will permanently delete the app, the optimization and Genie One Eval jobs, and all bundle state."
        echo -n "  Continue? [y/N]: "
        read -r confirm
        if [[ ! "$confirm" =~ ^[Yy] ]]; then
            echo "  Cancelled."
            exit 0
        fi
    fi

    # ── Step 1: Clean up runtime-created jobs ──────────────────────────
    echo ""
    echo "▸ Step 1/3: Cleaning up runtime-created jobs..."
    RUNTIME_JOBS=$(
        databricks jobs list --profile "$PROFILE" -o json 2>/dev/null \
        | python3 -c "
import sys, json
jobs = json.load(sys.stdin)
for j in (jobs if isinstance(jobs, list) else jobs.get('jobs', [])):
    tags = (j.get('settings') or {}).get('tags', {})
    if tags.get('app') == '$APP_NAME' and (
        tags.get('pattern') == 'deployment-job' or
        tags.get('managed-by') == 'backend-job-launcher'
    ):
        print(j['job_id'])
" 2>/dev/null || true
    )

    if [ -z "$RUNTIME_JOBS" ]; then
        echo "  No runtime-created jobs found."
    else
        DELETED=0
        for JID in $RUNTIME_JOBS; do
            echo "  Deleting runtime job $JID..."
            if databricks jobs delete "$JID" --profile "$PROFILE" 2>/dev/null; then
                DELETED=$((DELETED + 1))
            else
                echo "  ⚠ Could not delete job $JID (may already be deleted)"
            fi
        done
        echo "  ✓ Cleaned up $DELETED runtime job(s)"
    fi

    # ── Step 2: Destroy bundle-managed optimization job ───────────────
    echo ""
    echo "▸ Step 2/3: Destroying bundle-managed optimization job..."
    _preflight_check_vc_bundle_content
    if (cd "$PROJECT_DIR" && databricks bundle destroy -t app \
        --var="catalog=${CATALOG}" \
        --var="warehouse_id=${WAREHOUSE_ID:-placeholder}" \
        --var="llm_model=${LLM_MODEL}" \
        --profile "$PROFILE" --auto-approve 2>&1 | sed 's/^/  /'); then
        echo "  ✓ Bundle resources destroyed"
    else
        echo "  ⚠ Bundle destroy failed or no bundle state found (OK on first deploy)"
    fi

    # ── Step 3: Delete the app ───────────────────────────────────────
    echo ""
    echo "▸ Step 3/3: Deleting app '$APP_NAME'..."
    if databricks apps get "$APP_NAME" --profile "$PROFILE" &>/dev/null; then
        if databricks apps delete "$APP_NAME" --profile "$PROFILE" 2>/dev/null; then
            echo "  ✓ App '$APP_NAME' deleted"
        else
            echo "  ✗ Could not delete app '$APP_NAME'."
            echo "  Try deleting manually via the Databricks Apps UI."
            exit 1
        fi
    else
        echo "  App '$APP_NAME' does not exist — nothing to delete."
    fi

    echo ""
    echo "═══════════════════════════════════════════════════════════════"
    echo "  Destroy complete."
    echo "═══════════════════════════════════════════════════════════════"
    exit 0
fi

# ═══════════════════════════════════════════════════════════════════════════
# DEPLOY / UPDATE MODE
# ═══════════════════════════════════════════════════════════════════════════
if [ "$UPDATE_ONLY" = "true" ]; then
    TOTAL_STEPS=7
    DEPLOY_LABEL="Code Update"
else
    TOTAL_STEPS=8
    DEPLOY_LABEL="Full Deploy"
fi

echo "╔══════════════════════════════════════════════════════════════╗"
echo "║  Genie Workbench — $DEPLOY_LABEL$(printf '%*s' $((37 - ${#DEPLOY_LABEL})) '')║"
echo "╚══════════════════════════════════════════════════════════════╝"
_print_config

# ── Step 1: Pre-flight checks ─────────────────────────────────────────
echo ""
echo "▸ Step 1/$TOTAL_STEPS: Pre-flight checks..."
_preflight_check_tools
_preflight_check_python_dependency_sources
_preflight_check_venv
_preflight_check_npm_lockfiles
_preflight_check_npm_registry
_preflight_check_profile "$PROFILE"

# Resolve deployer email (needed for workspace paths)
DEPLOYER=$(databricks current-user me --profile "$PROFILE" -o json \
    | python3 -c "import sys,json; print(json.load(sys.stdin)['userName'])")
WS_PATH="/Workspace/Users/$DEPLOYER/$APP_NAME"

_preflight_check_warehouse "$WAREHOUSE_ID" "$PROFILE"
_preflight_check_catalog "$CATALOG" "$PROFILE"
_preflight_check_app_state "$APP_NAME" "$PROFILE"
_preflight_check_ai_gateway "$LLM_ROUTE" "$LLM_MODEL" "$PROFILE"
echo "  ✓ All pre-flight checks passed"

# ── Genie One Eval redeploy check (WI-M2-33) ─────────────────────────────
# Step 3 replaces $WS_PATH, so read the deployed flag now. When this deploy
# would switch Genie One Eval off, say so once and go on. A deployed app.yaml
# that can't be read (a first deploy, no access) prints nothing.
# On --update with GENIE_ONE_EVAL_ENABLED unset, the deployed app's value is kept, and an app installed before
# Genie One Eval stays off (--update runs none of its setup steps).
_G1E_DEPLOYED_DIR="$(mktemp -d)"
_G1E_DEPLOYED_YAML=""
if databricks workspace export "$WS_PATH/app.yaml" --profile "$PROFILE" --format AUTO \
        --file "$_G1E_DEPLOYED_DIR/app.yaml" >/dev/null 2>&1; then
    _G1E_DEPLOYED_YAML="$_G1E_DEPLOYED_DIR/app.yaml"
fi
if [ "$UPDATE_ONLY" = "true" ] && [ -z "${GENIE_ONE_EVAL_ENABLED:-}" ]; then
    if ! G1E_ENABLED=$(uv run --frozen python "$SCRIPT_DIR/deploy_lib/config.py" g1e-update-enabled \
            "${_G1E_DEPLOYED_YAML:-/nonexistent}" ""); then
        exit 1
    fi
fi
if [ -n "$_G1E_DEPLOYED_YAML" ]; then
    uv run --frozen python "$SCRIPT_DIR/deploy_lib/config.py" g1e-redeploy-warning \
        "$_G1E_DEPLOYED_YAML" "$G1E_ENABLED" || true
fi
rm -f "$_G1E_DEPLOYED_DIR/app.yaml"
rmdir "$_G1E_DEPLOYED_DIR" 2>/dev/null || true
# ── end Genie One Eval redeploy check ────────────────────────────────────

# ── Step 2: Build frontend ─────────────────────────────────────────────
STEP=2
echo ""
echo "▸ Step $STEP/$TOTAL_STEPS: Building frontend..."
if ! (cd "$PROJECT_DIR/frontend" && npm ci && npm run build); then
    echo "  ✗ Frontend build failed (npm returned non-zero exit code)."
    echo ""
    echo "  See npm's error output above for the root cause."
    echo "  Common causes:"
    echo "    - npm registry unreachable from this network"
    echo "      Databricks internal: npm config set registry https://npm-proxy.dev.databricks.com/"
    echo "      External/customer:  npm config set registry https://registry.npmjs.org/"
    echo "    - Rollup platform binary missing after npm ci"
    echo "      (rm -rf frontend/node_modules && cd frontend && npm ci)"
    echo "    - Node version too old or unsupported (require ^20.19.0 or >=22.12.0)"
    exit 1
fi
if [ ! -f "$PROJECT_DIR/frontend/dist/index.html" ]; then
    echo "  ✗ Frontend build failed — frontend/dist/index.html not found."
    exit 1
fi
echo "  ✓ Frontend built"

if [ "$UPDATE_ONLY" = "true" ]; then
    # ── Step 3 (update): Sync files to workspace ──────────────────────
    STEP=3
    echo ""
    echo "▸ Step $STEP/$TOTAL_STEPS: Syncing files to workspace..."
    # Clean sync: delete workspace dir first so deleted local files don't linger.
    # databricks sync --full only uploads — it never removes stale remote files.
    echo "  Cleaning stale workspace files..."
    databricks workspace delete "$WS_PATH" --profile "$PROFILE" --recursive 2>/dev/null || true
    databricks sync "$PROJECT_DIR" "$WS_PATH" --profile "$PROFILE" --full \
        --exclude-from "$PROJECT_DIR/.databricksignore"
    # frontend/dist/ is gitignored so databricks sync skips it — upload explicitly
    echo "  Uploading frontend build artifacts..."
    databricks workspace import-dir "$PROJECT_DIR/frontend/dist" \
        "$WS_PATH/frontend/dist" --profile "$PROFILE" --overwrite
    echo "  ✓ Files synced to $WS_PATH"
else
    # ── Step 3 (full): Create app if not exists ──────────────────────
    STEP=3
    echo ""
    echo "▸ Step $STEP/$TOTAL_STEPS: Creating app (if not exists)..."
    if databricks apps get "$APP_NAME" --profile "$PROFILE" &>/dev/null; then
        echo "  ✓ App '$APP_NAME' already exists"
    else
        echo "  Creating app '$APP_NAME'..."
        APP_CREATE_JSON=$(python3 -c "import json; print(json.dumps({'name': '$APP_NAME', 'description': 'Genie Workbench - Create, score, and optimize Genie Agents'}))")
        if databricks apps create --json "$APP_CREATE_JSON" --profile "$PROFILE" --no-wait 2>/dev/null; then
            echo "  ✓ App created (compute starting in background)"
        else
            echo "  ✗ Could not create app '$APP_NAME'."
            echo ""
            echo "  Remediation:"
            echo "    1. Check if the app name is available"
            echo "    2. Ensure you have permission to create apps"
            echo "    3. Try creating manually in the Databricks Apps UI"
            exit 1
        fi
    fi

    # ── Step 4 (full): Full-sync files to workspace ───────────────────
    STEP=4
    echo ""
    echo "▸ Step $STEP/$TOTAL_STEPS: Syncing files to workspace..."
    # Clean sync: delete workspace dir first so deleted local files don't linger.
    # databricks sync --full only uploads — it never removes stale remote files.
    echo "  Cleaning stale workspace files..."
    databricks workspace delete "$WS_PATH" --profile "$PROFILE" --recursive 2>/dev/null || true
    databricks sync "$PROJECT_DIR" "$WS_PATH" --profile "$PROFILE" --full \
        --exclude-from "$PROJECT_DIR/.databricksignore"
    # frontend/dist/ is gitignored so databricks sync skips it — upload explicitly
    echo "  Uploading frontend build artifacts..."
    databricks workspace import-dir "$PROJECT_DIR/frontend/dist" \
        "$WS_PATH/frontend/dist" --profile "$PROFILE" --overwrite
    echo "  ✓ Full sync complete"
fi

# ── Resolve app SP + Grant UC permissions ────────────────────────────────
STEP=$((STEP + 1))
echo ""
echo "▸ Step $STEP/$TOTAL_STEPS: Resolving app SP and granting UC permissions..."
SP_CLIENT_ID=$(
    databricks apps get "$APP_NAME" --profile "$PROFILE" -o json \
    | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('service_principal_client_id','') or d.get('service_principal_name',''))"
)
if [ -z "$SP_CLIENT_ID" ]; then
    echo "  ✗ Could not resolve SP for app '$APP_NAME'. Is the app created?"
    exit 1
fi
echo "  ✓ SP client ID: $SP_CLIENT_ID"

# Genie One Eval M2 (WI-M2-15): one validated folder for provisioning
# (grant_permissions.py) and app.yaml, resolved by the notebook installer's own
# code; the default is the app service principal's home.
if ! G1E_EXPERIMENT_FOLDER=$(_g1e_config g1e-experiment-folder "$G1E_EXPERIMENT_FOLDER" "$SP_CLIENT_ID"); then
    echo "  ✗ Genie One Eval experiment folder refused; deploy aborted."
    exit 1
fi
echo "  ✓ Genie One Eval experiment folder: $G1E_EXPERIMENT_FOLDER"
# The round-trip model route, from the notebook installer's own constant (ADR-045).
if ! G1E_ROUND_TRIP_ENDPOINT=$(_g1e_config g1e-round-trip-endpoint) || [ -z "$G1E_ROUND_TRIP_ENDPOINT" ]; then
    echo "  ✗ Genie One Eval round-trip model route unresolved; deploy aborted."
    exit 1
fi

# Every value goes to a Python CLI as one --name=value argument (here and for
# setup_lakebase.py below), so argparse never reads a value that starts with
# "-" (an accepted group such as -ops) as another option (WI-M2-15).
uv run --frozen python "$SCRIPT_DIR/grant_permissions.py" \
    --profile="$PROFILE" \
    --app-name="$APP_NAME" \
    --catalog="$CATALOG" \
    --schema="$GSO_SCHEMA" \
    --warehouse-id="$WAREHOUSE_ID" \
    --g1e-experiment-folder="$G1E_EXPERIMENT_FOLDER" \
    --g1e-group="$G1E_GROUP"
echo "  ✓ UC grants applied"

# ── Deploy optimization job via bundle ────────────────────────────────────
STEP=$((STEP + 1))
echo ""
echo "▸ Step $STEP/$TOTAL_STEPS: Deploying optimization job via bundle..."

# Pre-validate: SP must be resolved (needed for post-deploy job permissions)
if [ -z "$SP_CLIENT_ID" ]; then
    echo "  ✗ Cannot deploy optimization job: SP client ID is empty."
    echo ""
    echo "  Remediation: ensure the app '$APP_NAME' exists and has a service principal."
    exit 1
fi

# databricks bundle deploy -t app:
#   - Builds the GSO wheel (artifacts block)
#   - Syncs job notebooks to workspace
#   - Creates/updates the optimization job (Terraform-managed)
# run_as is NOT set in the bundle — the app self-heals it at startup
# via _ensure_gso_job_run_as() in backend/main.py (avoids needing
# servicePrincipal.user role on the deployer).
# The "app" target uses mode: development (per-deployer Terraform state)
# with presets.name_prefix: "" (clean job names, no [dev] prefix).

# Force full file sync on every deploy. The bundle CLI uses local snapshot
# files to do incremental uploads; if the snapshot drifts from the workspace
# (e.g. interrupted upload, workspace cleanup) notebooks silently go missing
# and the job fails at runtime. Deleting the snapshots is cheap — the wheel
# upload dominates deploy time, not the ~350 small file uploads.
rm -f "$PROJECT_DIR/.databricks/bundle/app/sync-snapshots/"*.json 2>/dev/null || true

set +e
BUNDLE_OUTPUT=$(cd "$PROJECT_DIR" && databricks bundle deploy -t app \
    --var="catalog=$CATALOG" \
    --var="warehouse_id=$WAREHOUSE_ID" \
    --var="llm_model=$LLM_MODEL" \
    --var="genie_llm_route=$LLM_ROUTE" \
    --profile "$PROFILE" 2>&1)
BUNDLE_EXIT=$?
set -e
echo "$BUNDLE_OUTPUT" | sed 's/^/  /'

if [ "$BUNDLE_EXIT" -ne 0 ]; then
    echo ""
    echo "  ✗ Bundle deploy failed (exit code $BUNDLE_EXIT)."
    echo ""
    echo "  Remediation:"
    echo "    1. Check the error output above"
    echo "    2. Common causes:"
    echo "       - Databricks CLI too old (need >= 0.297.2)"
    echo "       - Auth issue with profile '$PROFILE'"
    echo "       - GSO wheel build failure (missing 'build' package)"
    echo "       - Terraform state conflict (try: databricks bundle deploy -t app --force-lock)"
    if [[ "$BUNDLE_OUTPUT" == *"run_as service principal does not exist"* ]]; then
        echo ""
        echo "  Detected stale install state:"
        echo "    The bundle references a run_as service principal that no longer exists."
        echo "    This usually means a previous app/job installation still has workspace state."
        echo "    Clean it up with: ./scripts/deploy.sh --destroy"
        echo "    Then re-run the installer or deploy command."
    fi
    echo "    3. Fix the issue and re-run: ./scripts/deploy.sh --update"
    exit 1
fi

# Verify critical job notebooks actually landed on the workspace.
# The bundle's incremental sync can silently skip files if the local snapshot
# diverges from workspace reality. This catches that failure at deploy time
# rather than at job runtime. Probe the first task of the 4-task DAG
# (intake_and_snapshot) as the sync canary.
_INTAKE_NB="/Workspace/Users/$DEPLOYER/.bundle/genie-workbench/app/files/packages/genie-space-optimizer/src/genie_space_optimizer/jobs/run_intake_and_snapshot"
if ! databricks workspace get-status "$_INTAKE_NB" --profile "$PROFILE" -o json >/dev/null 2>&1; then
    echo ""
    echo "  ✗ FATAL: Bundle file sync failed — job notebook not found at:"
    echo "    $_INTAKE_NB"
    echo ""
    echo "  Remediation:"
    echo "    1. Delete stale sync snapshots:"
    echo "       rm -f .databricks/bundle/app/sync-snapshots/*.json"
    echo "    2. Re-run: ./scripts/deploy.sh --update"
    exit 1
fi
echo "  ✓ Job notebooks verified on workspace"

JOB_ID=$(cd "$PROJECT_DIR" && databricks bundle summary -t app \
    --var="catalog=$CATALOG" \
    --var="warehouse_id=$WAREHOUSE_ID" \
    --var="llm_model=$LLM_MODEL" \
    --profile "$PROFILE" -o json 2>/dev/null \
    | python3 -c "
import sys, json
s = json.load(sys.stdin)
print(s['resources']['jobs']['gso-optimization-runner']['id'])
" 2>/dev/null) || true

if [ -z "$JOB_ID" ]; then
    echo "  ✗ Bundle deployed but could not resolve job ID from Terraform state."
    echo ""
    echo "  Remediation:"
    echo "    1. Run: databricks bundle summary -t app --var=\"catalog=$CATALOG\" --var=\"warehouse_id=$WAREHOUSE_ID\" --var=\"llm_model=$LLM_MODEL\" --profile $PROFILE -o json"
    echo "    2. Check if resources.jobs.gso-optimization-runner.id exists"
    echo "    3. Re-run: ./scripts/deploy.sh --update"
    exit 1
fi

echo "  ✓ Optimization job deployed: $JOB_ID"

# Grant job permissions (run_as is set by the app at startup; API call sets ownership + SP access)
PERM_PAYLOAD=$(python3 -c "
import json
acl = [
    {'user_name': '$DEPLOYER', 'permission_level': 'IS_OWNER'},
    {'group_name': 'users', 'permission_level': 'CAN_VIEW'},
    {'service_principal_name': '$SP_CLIENT_ID', 'permission_level': 'CAN_MANAGE'},
]
print(json.dumps({'access_control_list': acl}))
")
if databricks api put "/api/2.0/permissions/jobs/$JOB_ID" --profile "$PROFILE" --json "$PERM_PAYLOAD" 2>/dev/null; then
    echo "  ✓ Job permissions updated (owner=$DEPLOYER, SP=CAN_MANAGE, users=CAN_VIEW)"
else
    echo "  ⚠ Could not set job permissions — SP may not be able to trigger optimization runs."
fi

# Grant SP access to bundle workspace notebooks so the job can read them.
# Bundle deploys notebooks under the deployer's .bundle/ directory, which is
# private by default. The SP needs CAN_MANAGE to run notebooks from there.
WS_BUNDLE_ROOT="/Workspace/Users/$DEPLOYER/.bundle/genie-workbench/app"
BUNDLE_DIR_OBJ_ID=$(
    databricks workspace get-status "$WS_BUNDLE_ROOT" --profile "$PROFILE" -o json 2>/dev/null \
    | python3 -c "import sys,json; print(json.load(sys.stdin)['object_id'])" 2>/dev/null
) || true
if [ -n "$BUNDLE_DIR_OBJ_ID" ]; then
    if databricks api patch "/api/2.0/permissions/directories/$BUNDLE_DIR_OBJ_ID" \
        --profile "$PROFILE" \
        --json "{\"access_control_list\": [{\"service_principal_name\": \"$SP_CLIENT_ID\", \"permission_level\": \"CAN_MANAGE\"}]}" 2>/dev/null; then
        echo "  ✓ SP granted CAN_MANAGE on bundle workspace directory"
    else
        echo "  ⚠ Could not grant SP access to bundle notebooks — job may fail to read notebooks"
    fi
else
    echo "  ⚠ Could not resolve bundle workspace directory — SP may lack notebook access"
fi

# Clean up legacy jobs created by the old ensure_gso_job.py script.
# These have name "genie-space-optimizer-job" and tag "persistent-dag"
# but are NOT the bundle-managed job (different ID).
LEGACY_JOBS=$(databricks jobs list --profile "$PROFILE" -o json 2>/dev/null \
    | python3 -c "
import sys, json
bundle_id = '$JOB_ID'
jobs = json.load(sys.stdin)
for j in (jobs if isinstance(jobs, list) else jobs.get('jobs', [])):
    tags = (j.get('settings') or {}).get('tags', {})
    name = (j.get('settings') or {}).get('name', '')
    jid = str(j.get('job_id', ''))
    if (tags.get('pattern') == 'persistent-dag'
        and tags.get('app') in ('genie-workbench', 'genie-space-optimizer')
        and tags.get('managed-by') != 'notebook-installer'
        and jid != bundle_id):
        print(jid)
" 2>/dev/null || true)

for OLD_JID in $LEGACY_JOBS; do
    echo "  ℹ Found legacy optimization job $OLD_JID — deleting..."
    databricks jobs delete "$OLD_JID" --profile "$PROFILE" 2>/dev/null && \
        echo "  ✓ Legacy job $OLD_JID deleted" || \
        echo "  ⚠ Could not delete legacy job $OLD_JID — delete it manually"
done

# Genie One Eval job (same bundle deploy). Its notebooks sync with the GSO
# ones, under the bundle root the SP was granted CAN_MANAGE on above. Its tags
# (component=genie-one-eval, pattern=g1e-linear-dag) keep it out of the legacy
# cleanup above and the --destroy runtime-job cleanup.
_G1E_PREPARE_NB="/Workspace/Users/$DEPLOYER/.bundle/genie-workbench/app/files/packages/genie-one-eval/src/genie_one_eval/jobs/run_prepare"
if ! databricks workspace get-status "$_G1E_PREPARE_NB" --profile "$PROFILE" -o json >/dev/null 2>&1; then
    echo ""
    echo "  ✗ FATAL: Bundle file sync failed — Genie One Eval notebook not found at:"
    echo "    $_G1E_PREPARE_NB"
    echo ""
    echo "  Remediation:"
    echo "    1. Delete stale sync snapshots:"
    echo "       rm -f .databricks/bundle/app/sync-snapshots/*.json"
    echo "    2. Re-run: ./scripts/deploy.sh --update"
    exit 1
fi

G1E_JOB_ID=$(cd "$PROJECT_DIR" && databricks bundle summary -t app \
    --var="catalog=$CATALOG" \
    --var="warehouse_id=$WAREHOUSE_ID" \
    --var="llm_model=$LLM_MODEL" \
    --profile "$PROFILE" -o json 2>/dev/null \
    | python3 -c "
import sys, json
s = json.load(sys.stdin)
print(s['resources']['jobs']['genie-one-eval-runner']['id'])
" 2>/dev/null) || true

if [ -z "$G1E_JOB_ID" ]; then
    echo "  ✗ Bundle deployed but could not resolve the Genie One Eval job ID from Terraform state."
    echo ""
    echo "  Remediation:"
    echo "    1. Run: databricks bundle summary -t app --var=\"catalog=$CATALOG\" --var=\"warehouse_id=$WAREHOUSE_ID\" --var=\"llm_model=$LLM_MODEL\" --profile $PROFILE -o json"
    echo "    2. Check if resources.jobs.genie-one-eval-runner.id exists"
    echo "    3. Re-run: ./scripts/deploy.sh --update"
    exit 1
fi
echo "  ✓ Genie One Eval job deployed: $G1E_JOB_ID"

# Same ACL as the optimization job: the SP starts runs (CAN_MANAGE); run_as
# is set by the app at startup, never here.
if databricks api put "/api/2.0/permissions/jobs/$G1E_JOB_ID" --profile "$PROFILE" --json "$PERM_PAYLOAD" 2>/dev/null; then
    echo "  ✓ Genie One Eval job permissions updated (owner=$DEPLOYER, SP=CAN_MANAGE, users=CAN_VIEW)"
else
    echo "  ⚠ Could not set Genie One Eval job permissions — SP may not be able to start evaluation runs."
fi

# The generate job (M3-G, WI-M3G-10): resolved, checked and permissioned the
# same way as the runner, and patched into app.yaml as G1E_GENERATE_JOB_ID.
G1E_GENERATE_JOB_ID=$(cd "$PROJECT_DIR" && databricks bundle summary -t app \
    --var="catalog=$CATALOG" \
    --var="warehouse_id=$WAREHOUSE_ID" \
    --var="llm_model=$LLM_MODEL" \
    --profile "$PROFILE" -o json 2>/dev/null \
    | python3 -c "
import sys, json
s = json.load(sys.stdin)
print(s['resources']['jobs']['genie-one-eval-generate']['id'])
" 2>/dev/null) || true

if [ -z "$G1E_GENERATE_JOB_ID" ]; then
    echo "  ✗ Bundle deployed but could not resolve the Genie One Eval generate job ID from Terraform state."
    echo ""
    echo "  Remediation:"
    echo "    1. Run: databricks bundle summary -t app --var=\"catalog=$CATALOG\" --var=\"warehouse_id=$WAREHOUSE_ID\" --var=\"llm_model=$LLM_MODEL\" --profile $PROFILE -o json"
    echo "    2. Check if resources.jobs.genie-one-eval-generate.id exists"
    echo "    3. Re-run: ./scripts/deploy.sh --update"
    exit 1
fi
echo "  ✓ Genie One Eval generate job deployed: $G1E_GENERATE_JOB_ID"

if databricks api put "/api/2.0/permissions/jobs/$G1E_GENERATE_JOB_ID" --profile "$PROFILE" --json "$PERM_PAYLOAD" 2>/dev/null; then
    echo "  ✓ Genie One Eval generate job permissions updated (owner=$DEPLOYER, SP=CAN_MANAGE, users=CAN_VIEW)"
else
    echo "  ⚠ Could not set Genie One Eval generate job permissions — SP may not be able to start generation."
fi

# ── Genie One Eval access (ADR-118, AU-1): full installs only ─────────────
# The default asking group (after a Y/n confirmation, yes by default), Act-as on it, users' CAN VIEW on the bundle's code folder,
# the engine-schema check and the trace view (UT-1, TT-1). --update never runs these (ID-5 item 7): it takes the trace
# value from the setting alone, as the filtered view's name. The CLI's status lines go to stderr; its stdout is the value.
if [ "$UPDATE_ONLY" = "true" ]; then
    G1E_TRACE_APP_VALUE=$(_g1e_config g1e-trace-app-value "$G1E_TRACE_TABLE" "$CATALOG")
    echo "  ✓ Genie One Eval access steps skipped on --update (nothing is granted)"
else
    echo ""
    echo "▸ Genie One Eval access (ADR-118): default asking group, Act-as, code folder, trace view..."
    if ! G1E_TRACE_APP_VALUE=$(_g1e_access --profile="$PROFILE" --app-sp="$SP_CLIENT_ID" \
            --catalog="$CATALOG" --warehouse-id="$WAREHOUSE_ID" \
            --default-ask-group="$G1E_DEFAULT_ASK_GROUP" --account-id="$G1E_ACCOUNT_ID" \
            --trace-table="$G1E_TRACE_TABLE" \
            --code-folder="/Workspace/Users/$DEPLOYER/.bundle/genie-workbench/app/files" \
            --code-folder="/Workspace/Users/$DEPLOYER/.bundle/genie-workbench/app/artifacts"); then
        echo "  ✗ Genie One Eval access steps refused; deploy aborted."
        exit 1
    fi
fi
# ── end Genie One Eval access ────────────────────────────────────────────

# ── Redeploy app (ensures freshest code) ─────────────────────────────────
STEP=$((STEP + 1))
echo ""
echo "▸ Step $STEP/$TOTAL_STEPS: Redeploying app with freshest code..."

# Patch app.yaml on workspace with real GSO values before apps deploy.
# apps deploy reads app.yaml and uses it as the complete env config,
# overwriting whatever was previously set. So we must inject the real values.
echo "  Patching app.yaml on workspace with GSO config..."
PATCHED_APP_YAML="/tmp/app.yaml.patched"
# Version Control observe surface: wire VC_OBSERVE_* to THIS workspace + the GSO
# schema (the VC control tables are colocated there — see grant_permissions.py).
# VC_OBSERVE_SP_PRINCIPAL_ID is the app SP resolved above. If host/workspace-id
# cannot be resolved we substitute EMPTY (not a placeholder), so the observe
# runtime stays fail-closed at startup and never blocks the core deploy.
VC_WS_HOST=$(databricks auth env --profile "$PROFILE" 2>/dev/null | grep DATABRICKS_HOST | head -1 | sed -E 's/.*: *"([^"]+)".*/\1/' || true)
VC_WS_ID=$(databricks auth env --profile "$PROFILE" 2>/dev/null | grep DATABRICKS_WORKSPACE_ID | head -1 | sed -E 's/.*: *"([^"]+)".*/\1/' || true)

# App version build info + daily release check. The commit is empty for zip
# downloads (no .git); "-dirty" marks uncommitted changes to tracked files.
GWB_BUILD_COMMIT=""
if git -C "$PROJECT_DIR" rev-parse --git-dir >/dev/null 2>&1; then
    GWB_BUILD_COMMIT=$(git -C "$PROJECT_DIR" rev-parse --short=12 HEAD 2>/dev/null || true)
    if [ -n "$GWB_BUILD_COMMIT" ] && [ -n "$(git -C "$PROJECT_DIR" status --porcelain --untracked-files=no 2>/dev/null)" ]; then
        GWB_BUILD_COMMIT="${GWB_BUILD_COMMIT}-dirty"
    fi
fi
GWB_DEPLOYED_AT=$(date -u +%Y-%m-%dT%H:%M:%SZ)
GWB_INSTALL_METHOD="cli"

# CUJ-1 (version history / capture / in-workspace restore) is a native feature:
# app_observe.py hardwires it on whenever the VC_OBSERVE_* surface resolves above, so
# there is no write flag to patch here. The CUJ-2+ governed switches
# (promotion / optimizer-apply / reconcile) stay "false" in app.yaml.

# ── app.yaml render (WI-M2-15) ───────────────────────────────────────────
# Rendered by the notebook installer's own renderer (WI-M2-15, config.py
# render-app-yaml), not sed: every placeholder in one pass, so no substitution
# scans an inserted value, and each value written as a quoted YAML string, so a
# value with ", \, |, & or / renders exactly as given. A job ID that didn't
# resolve is left out, so its placeholder stays and the check below aborts.
_APP_YAML_VALUES=(
    "WAREHOUSE_ID=$WAREHOUSE_ID"
    "GSO_CATALOG=$CATALOG"
    "LAKEBASE_INSTANCE=$LAKEBASE_INSTANCE"
    "LLM_MODEL=$LLM_MODEL"
    "GENIE_LLM_ROUTE=$LLM_ROUTE"
    "GENIE_BYOK_ENABLED=$BYOK_ENABLED"
    "GENIE_ONE_EVAL_ENABLED=$G1E_ENABLED"
    "GENIE_ONE_EVAL_GROUP=$G1E_GROUP"
    "MLFLOW_EXPERIMENT_ID=$MLFLOW_EXPERIMENT_ID"
    "VC_OBSERVE_WORKSPACE_ID=$VC_WS_ID"
    "VC_OBSERVE_HOST=$VC_WS_HOST"
    "VC_OBSERVE_CATALOG=$CATALOG"
    "VC_OBSERVE_CONTROL_SCHEMA=$GSO_SCHEMA"
    "VC_OBSERVE_SP_PRINCIPAL_ID=$SP_CLIENT_ID"
    "G1E_EXPERIMENT_FOLDER=$G1E_EXPERIMENT_FOLDER"
    "G1E_ROUND_TRIP_ENDPOINT=$G1E_ROUND_TRIP_ENDPOINT"
    "G1E_LLM_ENDPOINT=$G1E_LLM_ENDPOINT"
    "G1E_DEFAULT_ASK_GROUP=$G1E_DEFAULT_ASK_GROUP"
    "DATABRICKS_ACCOUNT_ID=$G1E_ACCOUNT_ID"
    "G1E_TRACE_TABLE=$G1E_TRACE_APP_VALUE"
    "UPDATE_CHECK_ENABLED=$UPDATE_CHECK"
    "GWB_BUILD_COMMIT=$GWB_BUILD_COMMIT"
    "GWB_DEPLOYED_AT=$GWB_DEPLOYED_AT"
    "GWB_INSTALL_METHOD=$GWB_INSTALL_METHOD"
)
[ -n "$JOB_ID" ] && _APP_YAML_VALUES+=("GSO_JOB_ID=$JOB_ID")
[ -n "$G1E_JOB_ID" ] && _APP_YAML_VALUES+=("G1E_JOB_ID=$G1E_JOB_ID")
[ -n "$G1E_GENERATE_JOB_ID" ] && _APP_YAML_VALUES+=("G1E_GENERATE_JOB_ID=$G1E_GENERATE_JOB_ID")
if ! _g1e_config render-app-yaml "$PROJECT_DIR/app.yaml" "$PATCHED_APP_YAML" "${_APP_YAML_VALUES[@]}"; then
    echo "  ✗ Refusing to import a half-configured app.yaml; deploy aborted."
    rm -f "$PATCHED_APP_YAML"
    exit 1
fi
# ── end app.yaml render ──────────────────────────────────────────────────

# Validate all placeholders were resolved. A half-configured app.yaml (e.g. an
# unresolved __GSO_JOB_ID__) must NEVER be imported to the workspace — abort the
# deploy non-zero instead of only warning. This is the root cause of the total
# app-boot failure the identity guard defends in depth against.
UNRESOLVED=$(grep -cE '__[A-Z0-9_]+__' "$PATCHED_APP_YAML" || true)
if [ "$UNRESOLVED" -gt 0 ]; then
    echo "  ✗ app.yaml has $UNRESOLVED unresolved placeholder(s):"
    grep -E '__[A-Z0-9_]+__' "$PATCHED_APP_YAML" | sed 's/^/      /'
    echo "  ✗ Refusing to import a half-configured app.yaml; deploy aborted."
    rm -f "$PATCHED_APP_YAML"
    exit 1
fi

databricks workspace import "$WS_PATH/app.yaml" \
    --profile "$PROFILE" --file "$PATCHED_APP_YAML" --format AUTO --overwrite 2>/dev/null && \
echo "  ✓ app.yaml patched (WAREHOUSE=$WAREHOUSE_ID, GSO_CATALOG=$CATALOG, GSO_JOB_ID=${JOB_ID:-<none>}, G1E_JOB_ID=${G1E_JOB_ID:-<none>}, LAKEBASE_INSTANCE=$LAKEBASE_INSTANCE, LLM_MODEL=$LLM_MODEL, LLM_ROUTE=$LLM_ROUTE, BYOK=$BYOK_ENABLED, GENIE_ONE_EVAL=$G1E_ENABLED, GENIE_ONE_EVAL_GROUP=${G1E_GROUP:-<admins only>}, MLFLOW=${MLFLOW_EXPERIMENT_ID:-<disabled>}, VC_OBSERVE=${VC_WS_ID:+enabled}${VC_WS_ID:-fail-closed}@${CATALOG}.${GSO_SCHEMA})" || \
echo "  ⚠ Could not patch app.yaml — config may not be set"
case "$UPDATE_CHECK" in
    true)  echo "  ℹ Daily release check: ON (set at install; runs in users' browsers on the Admin tab against api.github.com)" ;;
    false) echo "  ℹ Daily release check: OFF (set at install)" ;;
    *)     echo "  ℹ Daily release check: ASK (users will be asked on the Admin tab). Set GENIE_UPDATE_CHECK=true or false in .env.deploy to decide now." ;;
esac

# Ensure app compute is running before deploying
APP_STATE=$(databricks apps get "$APP_NAME" --profile "$PROFILE" -o json \
    | python3 -c "import sys,json; print(json.load(sys.stdin).get('compute_status',{}).get('state','UNKNOWN'))")
if [ "$APP_STATE" != "ACTIVE" ]; then
    echo "  ℹ App compute is $APP_STATE — starting..."
    databricks apps start "$APP_NAME" --profile "$PROFILE" --no-wait 2>/dev/null || true
    echo "  Waiting for app compute to reach ACTIVE state..."
    for i in $(seq 1 30); do
        sleep 10
        APP_STATE=$(databricks apps get "$APP_NAME" --profile "$PROFILE" -o json \
            | python3 -c "import sys,json; print(json.load(sys.stdin).get('compute_status',{}).get('state','UNKNOWN'))")
        if [ "$APP_STATE" = "ACTIVE" ]; then
            echo "  ✓ App compute is ACTIVE"
            break
        fi
        echo "    ... $APP_STATE (attempt $i/30)"
    done
    if [ "$APP_STATE" != "ACTIVE" ]; then
        echo "  ⚠ App compute did not reach ACTIVE state after 5 minutes."
        echo "  Proceeding with deploy anyway — it may start on deployment."
    fi
else
    echo "  ✓ App compute is already ACTIVE"
fi

# ── Set up Lakebase Autoscaling (if configured) ──────────────────────────
if [ -n "$LAKEBASE_INSTANCE" ] && [ -n "$SP_CLIENT_ID" ]; then
    echo "  Setting up Lakebase Autoscaling..."
    uv run --frozen python "$SCRIPT_DIR/setup_lakebase.py" \
        --profile="$PROFILE" \
        --project-name="$LAKEBASE_INSTANCE" \
        --sp-client-id="$SP_CLIENT_ID" 2>&1 || \
    echo "  ⚠ Lakebase setup reported a problem (see above). The app's postgres resource still grants access; if the app log lacks 'Lakebase schema ready', it is using in-memory storage."
fi

# ── Resolve Lakebase database ID (needed for postgres resource) ───────────
LAKEBASE_DB_RESOURCE=""
if [ -n "$LAKEBASE_INSTANCE" ]; then
    LAKEBASE_DB_RESOURCE=$(databricks api get "/api/2.0/postgres/projects/$LAKEBASE_INSTANCE/branches/production/databases" \
        --profile "$PROFILE" -o json 2>/dev/null \
        | python3 -c "
import sys, json
try:
    data = json.load(sys.stdin)
    dbs = data.get('databases', [])
    if dbs:
        print(dbs[0]['name'])
except Exception: pass
" 2>/dev/null || true)
    if [ -n "$LAKEBASE_DB_RESOURCE" ]; then
        echo "  ✓ Lakebase database: $LAKEBASE_DB_RESOURCE"
    else
        echo "  ⚠ Could not resolve Lakebase database ID — postgres resource won't be auto-configured"
    fi
fi

# ── Configure app scopes and resources ───────────────────────────────────
# The PATCH API is the mechanism that configures both user_api_scopes and
# resources on a Databricks App. app.yaml user_api_scopes are documentation
# only; apps deploy does not apply them.
echo "  Configuring app scopes and resources..."
EXISTING_RESOURCES=$(databricks apps get "$APP_NAME" --profile "$PROFILE" -o json 2>/dev/null \
    | python3 -c "import sys,json; print(json.dumps(json.load(sys.stdin).get('resources',[])))" 2>/dev/null || echo "[]")

PATCH_PAYLOAD=$(python3 -c "
import json

scopes = ['sql', 'model-serving', 'ai-gateway',
          'catalog.catalogs:read', 'catalog.schemas:read',
          'catalog.tables:read', 'files', 'genie']

# Start with existing resources. The PATCH API replaces all resources,
# so we must include everything. Preserve all resources that either have
# full config or are referenced by app.yaml (e.g. postgres for Lakebase).
existing = json.loads('$EXISTING_RESOURCES')
app_yaml_resources = {'sql-warehouse', 'postgres'}  # referenced by valueFrom in app.yaml
by_name = {}
for r in existing:
    has_config = any(k for k in r if k != 'name')
    if has_config or r.get('name') in app_yaml_resources:
        by_name[r['name']] = r

# Ensure sql-warehouse is set with the correct ID
by_name['sql-warehouse'] = {'name': 'sql-warehouse', 'sql_warehouse': {'id': '$WAREHOUSE_ID', 'permission': 'CAN_USE'}}

# Ensure postgres resource has full config when Lakebase is configured.
# The database field requires the full resource path (e.g.
# projects/<name>/branches/production/databases/<db-id>), not just the
# postgres database name.
lakebase_db = '$LAKEBASE_DB_RESOURCE'
if lakebase_db:
    branch = '/'.join(lakebase_db.split('/')[:4])  # projects/<name>/branches/<branch>
    by_name['postgres'] = {
        'name': 'postgres',
        'postgres': {
            'branch': branch,
            'database': lakebase_db,
            'permission': 'CAN_CONNECT_AND_CREATE',
        }
    }

print(json.dumps({'user_api_scopes': scopes, 'resources': list(by_name.values())}))
")
databricks api patch "/api/2.0/apps/$APP_NAME" \
    --profile "$PROFILE" --json "$PATCH_PAYLOAD" 2>/dev/null && \
    echo "  ✓ App scopes and resources configured (sql-warehouse: $WAREHOUSE_ID)" || \
    echo "  ⚠ Could not configure app scopes/resources"

databricks apps deploy "$APP_NAME" --profile "$PROFILE" \
    --source-code-path "$WS_PATH" --no-wait
echo "  ✓ App deployment triggered from $WS_PATH"

# ── Verify deployment ────────────────────────────────────────────────────
STEP=$((STEP + 1))
echo ""
echo "▸ Step $STEP/$TOTAL_STEPS: Verifying deployment..."
VERIFY_OK=true

# Check critical files exist on workspace
echo "  Checking critical files on workspace..."
CRITICAL_FILES=(
    "$WS_PATH/backend/main.py"
    "$WS_PATH/backend/__init__.py"
    "$WS_PATH/pyproject.toml"
    "$WS_PATH/frontend/dist/index.html"
    "$WS_PATH/app.yaml"
)
MISSING_FILES=()
for f in "${CRITICAL_FILES[@]}"; do
    if ! databricks workspace get-status "$f" --profile "$PROFILE" &>/dev/null; then
        MISSING_FILES+=("$(basename "$f")")
    fi
done
if [ ${#MISSING_FILES[@]} -gt 0 ]; then
    echo "  ✗ Missing critical files on workspace: ${MISSING_FILES[*]}"
    echo ""
    echo "  Remediation: re-run deploy or use --update mode."
    VERIFY_OK=false
else
    echo "  ✓ All critical files present on workspace"
fi

# Wait for deployment to settle and check status
echo "  Waiting for app deployment to settle..."
DEPLOY_STATE="IN_PROGRESS"
for i in $(seq 1 18); do
    sleep 10
    APP_JSON=$(databricks apps get "$APP_NAME" --profile "$PROFILE" -o json 2>/dev/null)
    DEPLOY_STATE=$(echo "$APP_JSON" | python3 -c "
import sys,json
d=json.load(sys.stdin)
ad = d.get('pending_deployment',{}) or d.get('active_deployment',{})
print(ad.get('status',{}).get('state','UNKNOWN'))
" 2>/dev/null || echo "UNKNOWN")
    if [ "$DEPLOY_STATE" != "IN_PROGRESS" ]; then
        break
    fi
    echo "    ... $DEPLOY_STATE (attempt $i/18)"
done

APP_URL=$(echo "$APP_JSON" | python3 -c "import sys,json; print(json.load(sys.stdin).get('url',''))" 2>/dev/null || true)
APP_STATUS=$(echo "$APP_JSON" | python3 -c "import sys,json; print(json.load(sys.stdin).get('app_status',{}).get('state','UNKNOWN'))" 2>/dev/null || true)

if [ "$DEPLOY_STATE" = "SUCCEEDED" ]; then
    echo "  ✓ App deployment SUCCEEDED"

    # Wait for app to finish restarting and reach RUNNING state
    if [ "$APP_STATUS" != "RUNNING" ]; then
        echo "  Waiting for app to reach RUNNING state..."
        for i in $(seq 1 12); do
            sleep 10
            APP_JSON=$(databricks apps get "$APP_NAME" --profile "$PROFILE" -o json 2>/dev/null)
            APP_STATUS=$(echo "$APP_JSON" | python3 -c "import sys,json; print(json.load(sys.stdin).get('app_status',{}).get('state','UNKNOWN'))" 2>/dev/null || echo "UNKNOWN")
            APP_URL=$(echo "$APP_JSON" | python3 -c "import sys,json; print(json.load(sys.stdin).get('url',''))" 2>/dev/null || true)
            if [ "$APP_STATUS" = "RUNNING" ]; then
                break
            fi
            if [ "$APP_STATUS" = "CRASHED" ] || [ "$APP_STATUS" = "UNAVAILABLE" ]; then
                break
            fi
            echo "    ... app is $APP_STATUS (attempt $i/12)"
        done
    fi

    if [ "$APP_STATUS" = "RUNNING" ]; then
        echo "  ✓ App is RUNNING"
    elif [ "$APP_STATUS" = "CRASHED" ] || [ "$APP_STATUS" = "UNAVAILABLE" ]; then
        echo "  ✗ App status: $APP_STATUS"
        echo "  Check logs:  databricks apps logs $APP_NAME --profile $PROFILE"
        VERIFY_OK=false
    else
        echo "  ℹ App is still $APP_STATUS — it may need more time to start."
        echo "  Check status:  databricks apps get $APP_NAME --profile $PROFILE"
    fi
elif [ "$DEPLOY_STATE" = "FAILED" ]; then
    DEPLOY_MSG=$(echo "$APP_JSON" | python3 -c "
import sys,json; d=json.load(sys.stdin)
ad = d.get('pending_deployment',{}) or d.get('active_deployment',{})
print(ad.get('status',{}).get('message','unknown error'))
" 2>/dev/null || echo "unknown")
    echo "  ✗ App deployment FAILED: $DEPLOY_MSG"
    echo ""
    echo "  Remediation:"
    echo "    1. Check logs:  databricks apps logs $APP_NAME --profile $PROFILE"
    echo "    2. Common causes:"
    echo "       - Missing Python dependencies (check pyproject.toml and uv.lock)"
    echo "       - Import errors (check backend/main.py and its imports)"
    echo "       - Missing frontend/dist/ (gitignored, must be built + uploaded)"
    echo "    3. Fix the issue and re-run: ./scripts/deploy.sh --update"
    VERIFY_OK=false
elif [ "$DEPLOY_STATE" = "IN_PROGRESS" ]; then
    echo "  ℹ App deployment still IN_PROGRESS after 3 minutes"
    echo "  Check status:  databricks apps get $APP_NAME --profile $PROFILE"
else
    echo "  ℹ App deployment state: $DEPLOY_STATE"
fi

# ── Genie One Eval's Eval Advisor: full installs only, once the app is RUNNING ──
# The app created the engine tables the Advisor's views read at this start. The step prints "restart" when the
# binding is new or changed: the app reads it at startup, so it's deployed once more from the same source.
if [ "$UPDATE_ONLY" != "true" ] && [ "$G1E_ENABLED" = "true" ]; then
    echo ""
    if [ "$APP_STATUS" = "RUNNING" ]; then
        echo "▸ Genie One Eval: setting up the Eval Advisor..."
        G1E_ADVISOR_RESULT=$(_g1e_advisor --profile="$PROFILE" --catalog="$CATALOG" --warehouse-id="$WAREHOUSE_ID" \
            --app-sp="$SP_CLIENT_ID" --access-group="$G1E_GROUP") || G1E_ADVISOR_RESULT=""
        if [ "$G1E_ADVISOR_RESULT" = "restart" ]; then
            echo "  Restarting the app so it reads the Advisor's binding..."
            # The app can report RUNNING while the install's own deployment still counts as pending, and a new
            # deployment is refused until it settles: wait and try again, for up to 20 minutes.
            G1E_RESTARTED=false
            for i in $(seq 1 40); do
                if G1E_RESTART_OUT=$(databricks apps deploy "$APP_NAME" --profile "$PROFILE" \
                        --source-code-path "$WS_PATH" 2>&1); then
                    G1E_RESTARTED=true
                    break
                fi
                case "$G1E_RESTART_OUT" in
                    *"pending deployment"*) echo "    ... the last deployment is still settling (attempt $i/40)"; sleep 30 ;;
                    *) echo "$G1E_RESTART_OUT" | tail -1; break ;;
                esac
            done
            if [ "$G1E_RESTARTED" = "true" ]; then
                echo "  ✓ App restarted with the Eval Advisor"
            else
                echo "  ⚠ The app didn't restart. The Advisor turns on at its next start (./scripts/deploy.sh --update)."
            fi
        fi
    else
        echo "  ⚠ The Eval Advisor wasn't set up: the app isn't RUNNING yet. Run ./scripts/deploy.sh again once it is."
    fi
fi
# ── end Genie One Eval's Eval Advisor ────────────────────────────────────

echo ""
echo "═══════════════════════════════════════════════════════════════"
echo "  Deploy complete!"
echo "  App:      $APP_NAME"
echo "  Job:      ${JOB_ID:-<not found>}"
echo "  G1E job:  ${G1E_JOB_ID:-<not found>}"
echo "  SP:       $SP_CLIENT_ID"
echo "  Deployer: $DEPLOYER"
echo ""
if [ -n "$APP_URL" ]; then
    echo "  URL: $APP_URL"
else
    echo "  URL: https://${APP_NAME}-*.databricksapps.com (available shortly)"
fi
echo ""
if [ "$VERIFY_OK" != "true" ]; then
    echo "  Status: DEPLOY FAILED — review errors above"
    echo ""
    echo "  Quick debug:"
    echo "    databricks apps logs $APP_NAME --profile $PROFILE"
elif [ "$APP_STATUS" = "RUNNING" ]; then
    echo "  Status: App is RUNNING ✓"
else
    echo "  Status: Deploy succeeded, app is $APP_STATUS"
    echo "  The app may need a minute to finish starting."
fi
echo ""
echo "  NOTE: If you see 'Failed to list spaces' in the app and need"
echo "  persistent storage, set GENIE_LAKEBASE_INSTANCE and rerun"
echo "  ./scripts/deploy.sh --update to provision and attach Lakebase."
echo "═══════════════════════════════════════════════════════════════"
