#!/usr/bin/env bash
set -euo pipefail

# ---------------------------------------------------------------------------
# install.sh — Guided installer for Genie Workbench
#
# Interactive script that:
#   1. Checks prerequisites (databricks CLI, node, python)
#   2. Asks for Databricks profile
#   3. Asks for catalog (with auto-discovery)
#   4. Asks for SQL Warehouse (with auto-discovery)
#   5. MLflow tracing (optional — experiment ID for agent observability)
#      + Daily release check prompt (default yes; saved as GENIE_UPDATE_CHECK)
#   6. Asks for app name
#   7. Lakebase project (create new, skip, or advanced attach existing)
#   8. Writes .env.deploy
#   9. Runs deploy.sh
#  10. Resolves app service principal
#  11. Optionally grants SP access to Genie Agents
#  12. Prints summary with automated/manual sections
# ---------------------------------------------------------------------------

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

# shellcheck source=preflight.sh
# Provides shared color vars (RED, GREEN, ...), status helpers
# (_info, _ok, _warn, _error, _header), and _preflight_check_tools.
source "$SCRIPT_DIR/preflight.sh"

_prompt() {
    local varname="$1"
    local prompt_text="$2"
    local default="${3:-}"
    local result

    if [ -n "$default" ]; then
        echo -en "  ${prompt_text} ${BOLD}[$default]${NC}: "
    else
        echo -en "  ${prompt_text}: "
    fi
    read -r result
    result="${result:-$default}"
    eval "$varname=\"$result\""
}

_prompt_yn() {
    local varname="$1"
    local prompt_text="$2"
    local default="${3:-Y}"
    local result

    local yn_hint="[Y/N, Enter=${default}]"
    echo -en "  ${prompt_text} ${yn_hint}: "
    read -r result
    result="${result:-$default}"
    case "$result" in
        [Yy]*) eval "$varname=Y" ;;
        *)     eval "$varname=N" ;;
    esac
}

# Usage: _select_from VARNAME "Prompt text" [default_idx] item1 item2 item3 ...
# Optional default_idx (a plain integer) sets a default choice — Enter accepts it.
# Sets VARNAME to the selected item. Caller must handle empty result.
_select_from() {
    local varname="$1"
    local prompt_text="$2"
    shift 2

    # If first remaining arg is a plain integer, treat it as the default index (1-based)
    local default_idx=0
    if [[ "${1:-}" =~ ^[0-9]+$ ]]; then
        default_idx="$1"
        shift
    fi

    local items=("$@")

    if [ ${#items[@]} -eq 0 ]; then
        printf -v "$varname" '%s' ""
        return
    fi

    local i
    for i in "${!items[@]}"; do
        if [ "$((i+1))" -eq "$default_idx" ]; then
            echo "    $((i+1))) ${items[$i]}  (default)"
        else
            echo "    $((i+1))) ${items[$i]}"
        fi
    done
    echo ""

    local choice result
    local range_hint="[1-${#items[@]}]"
    [ "$default_idx" -gt 0 ] && range_hint="[1-${#items[@]}, Enter for $default_idx]"

    while true; do
        echo -en "  ${prompt_text} ${range_hint}: "
        read -r choice
        if [ -z "$choice" ] && [ "$default_idx" -gt 0 ]; then
            result="${items[$((default_idx-1))]}"
            break
        fi
        if [[ "$choice" =~ ^[0-9]+$ ]] && [ "$choice" -ge 1 ] && [ "$choice" -le "${#items[@]}" ]; then
            result="${items[$((choice-1))]}"
            break
        fi
        echo "  Please enter a number between 1 and ${#items[@]}."
    done
    printf -v "$varname" '%s' "$result"
}

# ══════════════════════════════════════════════════════════════════════════
# Step 0: Banner
# ══════════════════════════════════════════════════════════════════════════
echo ""
echo -e "${BOLD}╔══════════════════════════════════════════════════════════════╗${NC}"
echo -e "${BOLD}║            Genie Workbench — Guided Installer                ║${NC}"
echo -e "${BOLD}║                                                              ║${NC}"
echo -e "${BOLD}║  Creates and configures:                                     ║${NC}"
echo -e "${BOLD}║    • Databricks App (with OAuth scopes)                      ║${NC}"
echo -e "${BOLD}║    • GSO Optimization Job (6-stage pipeline)                 ║${NC}"
echo -e "${BOLD}║    • Lakebase database (PostgreSQL)                          ║${NC}"
echo -e "${BOLD}║    • Unity Catalog permissions                               ║${NC}"
echo -e "${BOLD}╚══════════════════════════════════════════════════════════════╝${NC}"
echo ""

# ══════════════════════════════════════════════════════════════════════════
# Step 1: Check prerequisites
# ══════════════════════════════════════════════════════════════════════════
_header "Step 1: Checking prerequisites"

# _preflight_check_tools verifies presence + minimum versions for every
# required tool in a single pass and exits if anything is wrong.
_preflight_check_tools
_preflight_check_python_dependency_sources

# ══════════════════════════════════════════════════════════════════════════
# Step 2: Databricks profile
# ══════════════════════════════════════════════════════════════════════════
_header "Step 2: Databricks profile"

_info "Discovering configured Databricks profiles..."

# Parse name + auth status from databricks auth profiles
DEFAULT_VALID="NO"
LOGGEDIN_NAMES=()
NOTLOGGEDIN_NAMES=()
PROFILES_EXIT=0
PROFILES_OUTPUT=$(databricks auth profiles 2>/dev/null) || PROFILES_EXIT=1
while IFS= read -r line; do
    [ -z "$line" ] && continue
    name=$(echo "$line" | awk '{print $1}')
    valid=$(echo "$line" | awk '{print $NF}')
    [ -z "$name" ] && continue
    if [ "$name" = "DEFAULT" ]; then
        DEFAULT_VALID="$valid"
    elif [ "$valid" = "YES" ]; then
        LOGGEDIN_NAMES+=("$name")
    else
        NOTLOGGEDIN_NAMES+=("$name")
    fi
done < <(echo "$PROFILES_OUTPUT" | tail -n +2 | grep -v '^$' || true)

# Build ordered selection array: DEFAULT first, then logged-in, then not-logged-in
ORDERED_PROFILES=("DEFAULT")
for n in ${LOGGEDIN_NAMES[@]+"${LOGGEDIN_NAMES[@]}"};       do ORDERED_PROFILES+=("$n"); done
for n in ${NOTLOGGEDIN_NAMES[@]+"${NOTLOGGEDIN_NAMES[@]}"}; do ORDERED_PROFILES+=("$n"); done

if [ "${#ORDERED_PROFILES[@]}" -eq 1 ] && [ "$PROFILES_EXIT" -ne 0 ]; then
    _warn "Could not list profiles (databricks CLI error). Falling back to DEFAULT."
fi

# Display with sections
echo ""
if [ "$DEFAULT_VALID" = "YES" ]; then
    echo "    1) DEFAULT  ✓"
else
    echo "    1) DEFAULT  (not logged in)"
fi

DISPLAY_IDX=2
if [ ${#LOGGEDIN_NAMES[@]} -gt 0 ]; then
    echo ""
    echo -e "  ${BOLD}Logged in:${NC}"
    for n in "${LOGGEDIN_NAMES[@]}"; do
        echo "    $DISPLAY_IDX) $n  ✓"
        DISPLAY_IDX=$((DISPLAY_IDX + 1))
    done
fi

if [ ${#NOTLOGGEDIN_NAMES[@]} -gt 0 ]; then
    echo ""
    echo -e "  ${BOLD}Not logged in:${NC}"
    for n in "${NOTLOGGEDIN_NAMES[@]}"; do
        echo "    $DISPLAY_IDX) $n"
        DISPLAY_IDX=$((DISPLAY_IDX + 1))
    done
fi

echo ""
TOTAL_PROFILES=${#ORDERED_PROFILES[@]}
PROFILE=""
while true; do
    echo -en "  Select a profile [1-$TOTAL_PROFILES]: "
    read -r choice
    if [[ "$choice" =~ ^[0-9]+$ ]] && [ "$choice" -ge 1 ] && [ "$choice" -le "$TOTAL_PROFILES" ]; then
        PROFILE="${ORDERED_PROFILES[$((choice-1))]}"
        break
    fi
    echo "  Please enter a number between 1 and $TOTAL_PROFILES."
done
echo ""

# Validate the profile
if databricks current-user me --profile "$PROFILE" -o json &>/dev/null; then
    DEPLOYER=$(databricks current-user me --profile "$PROFILE" -o json \
        | python3 -c "import sys,json; print(json.load(sys.stdin)['userName'])")
    _ok "Authenticated as $DEPLOYER (profile: $PROFILE)"
else
    _error "Could not authenticate with profile '$PROFILE'."
    _info "Run: databricks configure --profile $PROFILE"
    exit 1
fi

# ══════════════════════════════════════════════════════════════════════════
# Step 3: Unity Catalog
# ══════════════════════════════════════════════════════════════════════════
_header "Step 3: Unity Catalog"

_info "Genie Workbench stores run history, benchmark results, and optimization"
_info "state in a schema called 'genie_space_optimizer' inside the catalog you"
_info "choose here. The deploy script creates this schema automatically."
echo ""
_warn "You must have CREATE SCHEMA permission on the selected catalog."
echo ""

_info "Discovering available catalogs..."

# Try to detect the workspace's default catalog and the user's home catalog
# hint so we can surface likely choices at the top of the list.
HOME_HINT=$(databricks current-user me --profile "$PROFILE" -o json 2>/dev/null \
    | python3 -c "
import sys, json
try:
    u = json.load(sys.stdin).get('userName', '')
    prefix = u.split('@', 1)[0] if u else ''
    print(prefix.replace('.', '_'))
except: pass
" 2>/dev/null || true)

DEFAULT_CATALOG=$(databricks settings default-namespace get --profile "$PROFILE" -o json 2>/dev/null \
    | python3 -c "
import sys, json
try:
    d = json.load(sys.stdin)
    print((d.get('namespace') or {}).get('value', '') if isinstance(d, dict) else '')
except: pass
" 2>/dev/null || true)

CATALOG_NAMES=()
while IFS= read -r name; do
    [ -n "$name" ] && CATALOG_NAMES+=("$name")
done < <(
    databricks catalogs list --profile "$PROFILE" --limit 0 -o json 2>/dev/null \
    | HOME_HINT="$HOME_HINT" DEFAULT_CATALOG="$DEFAULT_CATALOG" python3 -c "
import sys, json, os
try:
    data = json.load(sys.stdin)
    cats = data if isinstance(data, list) else data.get('catalogs', [])
    names = sorted({(c.get('name','') if isinstance(c, dict) else str(c)) for c in cats}, key=str.lower)
    names = [n for n in names if n]
    head = []
    home = os.environ.get('HOME_HINT', '')
    default = os.environ.get('DEFAULT_CATALOG', '')
    if default and default in names and default not in head:
        names.remove(default); head.append(default)
    if home and home in names and home not in head:
        names.remove(home); head.append(home)
    for n in head + names:
        print(n)
except: pass
" 2>/dev/null
)

if [ ${#CATALOG_NAMES[@]} -eq 0 ]; then
    _warn "Could not list catalogs. Enter a catalog name manually."
    _prompt CATALOG "Catalog name" ""
else
    TOTAL=${#CATALOG_NAMES[@]}
    _info "Available catalogs (${TOTAL}):"

    # Build display labels with markers for home / workspace default
    CATALOG_LABELS=()
    for name in "${CATALOG_NAMES[@]}"; do
        label="$name"
        if [ -n "$DEFAULT_CATALOG" ] && [ "$name" = "$DEFAULT_CATALOG" ]; then
            label="$name  (workspace default)"
        elif [ -n "$HOME_HINT" ] && [ "$name" = "$HOME_HINT" ]; then
            label="$name  (home)"
        fi
        CATALOG_LABELS+=("$label")
    done

    PAGE_SIZE=20
    PAGE=0
    MAX_PAGE=$(( (TOTAL - 1) / PAGE_SIZE ))
    CATALOG=""
    while [ -z "$CATALOG" ]; do
        START=$(( PAGE * PAGE_SIZE ))
        END=$(( START + PAGE_SIZE ))
        [ $END -gt $TOTAL ] && END=$TOTAL
        echo ""
        echo "  Page $((PAGE + 1)) of $((MAX_PAGE + 1))"
        for ((i = START; i < END; i++)); do
            printf "    %3d) %s\n" "$((i + 1))" "${CATALOG_LABELS[$i]}"
        done
        echo ""
        nav_hint="number"
        [ $PAGE -lt $MAX_PAGE ] && nav_hint="$nav_hint, n=next"
        [ $PAGE -gt 0 ] && nav_hint="$nav_hint, p=prev"
        nav_hint="$nav_hint, m=manual"
        echo -en "  Select catalog [$nav_hint]: "
        read -r choice
        case "$choice" in
            n|N)
                if [ $PAGE -lt $MAX_PAGE ]; then PAGE=$((PAGE + 1)); else echo "  Already on the last page."; fi
                ;;
            p|P)
                if [ $PAGE -gt 0 ]; then PAGE=$((PAGE - 1)); else echo "  Already on the first page."; fi
                ;;
            m|M)
                _prompt CATALOG "Catalog name" ""
                break
                ;;
            *)
                if [[ "$choice" =~ ^[0-9]+$ ]] && [ "$choice" -ge 1 ] && [ "$choice" -le "$TOTAL" ]; then
                    CATALOG="${CATALOG_NAMES[$((choice - 1))]}"
                else
                    echo "  Enter a number between 1 and ${TOTAL}, or n/p/m."
                fi
                ;;
        esac
    done
fi

if [ -z "$CATALOG" ]; then
    _error "Catalog is required."
    exit 1
fi

GSO_SCHEMA="genie_space_optimizer"
_ok "Will create schema: ${CATALOG}.${GSO_SCHEMA}"

# ══════════════════════════════════════════════════════════════════════════
# Step 4: SQL Warehouse
# ══════════════════════════════════════════════════════════════════════════
_header "Step 4: SQL Warehouse"

_info "The warehouse runs SQL queries for the optimizer and catalog discovery."
echo ""
_info "Discovering available SQL warehouses..."

# Build parallel arrays: display labels and raw IDs
WH_LABELS=()
WH_IDS=()
while IFS='|' read -r wid wlabel; do
    [ -n "$wid" ] && WH_IDS+=("$wid") && WH_LABELS+=("$wlabel")
done < <(
    databricks warehouses list --profile "$PROFILE" -o json 2>/dev/null \
    | python3 -c "
import sys, json
try:
    data = json.load(sys.stdin)
    whs = data if isinstance(data, list) else data.get('warehouses', [])
    for w in whs[:20]:
        wid   = w.get('id','')
        name  = w.get('name','Unnamed')
        state = w.get('state','UNKNOWN')
        if wid:
            label = f'{name}  ({state})  — ID: {wid}'
            print(f'{wid}|{label}')
except: pass
" 2>/dev/null
)

if [ ${#WH_LABELS[@]} -eq 0 ]; then
    _warn "Could not list warehouses. Enter the warehouse ID manually."
    _prompt WAREHOUSE_ID "SQL Warehouse ID" ""
else
    _info "Available SQL warehouses:"
    _select_from WH_LABEL "Select a warehouse" "${WH_LABELS[@]}"
    # Reverse-lookup the ID for the selected label
    WAREHOUSE_ID=""
    for i in "${!WH_LABELS[@]}"; do
        if [ "${WH_LABELS[$i]}" = "$WH_LABEL" ]; then
            WAREHOUSE_ID="${WH_IDS[$i]}"
            break
        fi
    done
fi

if [ -z "$WAREHOUSE_ID" ]; then
    _error "Warehouse ID is required."
    exit 1
fi

_ok "Selected warehouse: $WAREHOUSE_ID"

# ══════════════════════════════════════════════════════════════════════════
LLM_MODEL="${GENIE_LLM_MODEL:-databricks-claude-opus-5-5}"
_ok "Default LLM model: $LLM_MODEL"
_info "Users can choose other READY chat serving endpoints inside the app."

# ══════════════════════════════════════════════════════════════════════════
# Step 5: MLflow Tracing (optional)
# ══════════════════════════════════════════════════════════════════════════
_header "Step 5: MLflow Tracing (optional)"

_info "MLflow tracing is observability for the app's in-app AI agents."
_info "When enabled, the Create Agent logs its LLM requests, responses, token counts,"
_info "and latency to this MLflow experiment so you can debug agent behavior."
_info "Auto-Optimize traces are separate: the GSO job always writes them to its own"
_info "per-space experiment (/Shared/genie-space-optimizer/<space_id>/<domain>),"
_info "regardless of this choice."
echo ""
_info "This is optional because it does not affect core app functionality."
_info "If you skip it, Genie Workbench still creates, scans, and optimizes spaces;"
_info "you just won't get detailed MLflow traces for agent debugging. You can"
_info "enable or disable it later by editing .env.deploy."
echo ""

MLFLOW_EXPERIMENT_ID=""
_prompt_yn ENABLE_MLFLOW "Enable MLflow tracing for agents?" "Y"

if [ "$ENABLE_MLFLOW" = "Y" ]; then
    _prompt_yn HAS_EXPERIMENT "Do you already have an MLflow experiment?" "N"

    if [ "$HAS_EXPERIMENT" = "Y" ]; then
        _info "Discovering MLflow experiments..."
        EXP_LABELS=()
        EXP_IDS=()
        while IFS='|' read -r eid elabel; do
            [ -n "$eid" ] && EXP_IDS+=("$eid") && EXP_LABELS+=("$elabel")
        done < <(
            databricks api post /api/2.0/mlflow/experiments/search \
                --profile "$PROFILE" --json '{"max_results": 50}' -o json 2>/dev/null \
            | python3 -c "
import sys, json
try:
    data = json.load(sys.stdin)
    for e in data.get('experiments', []):
        eid  = e.get('experiment_id','')
        name = e.get('name','Unnamed')
        if eid:
            print(f'{eid}|{name}  (ID: {eid})')
except: pass
" 2>/dev/null
        )

        if [ ${#EXP_LABELS[@]} -eq 0 ]; then
            _warn "No MLflow experiments found. Enter an experiment ID manually."
            _prompt MLFLOW_EXPERIMENT_ID "MLflow experiment ID" ""
        else
            _info "Available MLflow experiments:"
            _select_from EXP_LABEL "Select an experiment" "${EXP_LABELS[@]}"
            MLFLOW_EXPERIMENT_ID=""
            for i in "${!EXP_LABELS[@]}"; do
                if [ "${EXP_LABELS[$i]}" = "$EXP_LABEL" ]; then
                    MLFLOW_EXPERIMENT_ID="${EXP_IDS[$i]}"
                    break
                fi
            done
        fi

        if [ -z "$MLFLOW_EXPERIMENT_ID" ]; then
            _warn "No experiment selected. MLflow tracing will be disabled."
        else
            _ok "MLflow tracing enabled (experiment: $MLFLOW_EXPERIMENT_ID)"
        fi
    else
        _info "Creating MLflow experiment..."
        _info "Press Enter to accept the default path, or type a custom one."
        _prompt EXPERIMENT_PATH "Experiment path" "/Shared/genie-workbench-agent-tracing"
        # Build JSON safely so paths with quotes/special chars don't break the payload
        MLFLOW_CREATE_JSON=$(python3 -c "import json,sys; print(json.dumps({'name': sys.argv[1]}))" "$EXPERIMENT_PATH")
        # Try to create the experiment
        MLFLOW_EXPERIMENT_ID=$(
            databricks api post /api/2.0/mlflow/experiments/create \
                --profile "$PROFILE" \
                --json "$MLFLOW_CREATE_JSON" -o json 2>/dev/null \
            | python3 -c "import sys,json; print(json.load(sys.stdin).get('experiment_id',''))" 2>/dev/null || true
        )
        # If creation failed (e.g. already exists), look it up by name
        if [ -z "$MLFLOW_EXPERIMENT_ID" ]; then
            MLFLOW_EXPERIMENT_ID=$(
                databricks api post /api/2.0/mlflow/experiments/search \
                    --profile "$PROFILE" \
                    --json '{"max_results": 100}' -o json 2>/dev/null \
                | EXPERIMENT_PATH="$EXPERIMENT_PATH" python3 -c "
import sys, json, os
path = os.environ['EXPERIMENT_PATH']
try:
    for e in json.load(sys.stdin).get('experiments', []):
        if e.get('name','') == path:
            print(e.get('experiment_id',''))
            break
except: pass
" 2>/dev/null || true
            )
        fi
        if [ -n "$MLFLOW_EXPERIMENT_ID" ]; then
            _ok "MLflow experiment ready: $EXPERIMENT_PATH (ID: $MLFLOW_EXPERIMENT_ID)"
        else
            _warn "Could not create or find MLflow experiment. Tracing will be disabled."
            _info "You can create one manually and add the ID to .env.deploy later."
        fi
    fi
else
    _info "MLflow tracing disabled. You can enable it later in .env.deploy."
fi

# ── Daily release check ───────────────────────────────────────────────────
echo ""
_info "Genie Workbench can check GitHub once a day for new releases so you know when"
_info "to upgrade. The check runs in the browser of whoever opens the Admin tab (the"
_info "app server never calls the internet) and sends no workspace data. You can change this"
_info "later with GENIE_UPDATE_CHECK in .env.deploy."
echo ""
_prompt_yn ENABLE_UPDATE_CHECK "Check GitHub daily for new Genie Workbench releases?" "Y"
if [ "$ENABLE_UPDATE_CHECK" = "Y" ]; then
    UPDATE_CHECK="true"
else
    UPDATE_CHECK="false"
fi

# ══════════════════════════════════════════════════════════════════════════
# Step 6: App name
# ══════════════════════════════════════════════════════════════════════════
_header "Step 6: App name"

_info "This is the name of the Databricks App that will be created in your workspace."
_info "Only lowercase letters, numbers, and hyphens are allowed."
echo ""

APP_NAME=""
while true; do
    echo -en "  Name your Databricks app (e.g. genie-workbench): "
    read -r APP_NAME_INPUT
    if [ -z "$APP_NAME_INPUT" ]; then
        echo "  Please enter an app name."
        continue
    fi

    # Auto-fix: lowercase, replace spaces and underscores with hyphens, strip disallowed chars
    APP_NAME_FIXED=$(echo "$APP_NAME_INPUT" | tr '[:upper:]' '[:lower:]' | tr ' _' '-' | tr -cd 'a-z0-9-')

    if [ "$APP_NAME_FIXED" = "$APP_NAME_INPUT" ]; then
        # Already valid
        APP_NAME="$APP_NAME_INPUT"
        break
    elif [ -z "$APP_NAME_FIXED" ]; then
        _warn "That name contains no valid characters. Please try again."
    else
        _warn "App names may only contain lowercase letters, numbers, and hyphens. Suggested fix: ${BOLD}${APP_NAME_FIXED}${NC}"
        _prompt_yn USE_FIXED "Use '$APP_NAME_FIXED' as your app name?" "Y"
        if [ "$USE_FIXED" = "Y" ]; then
            APP_NAME="$APP_NAME_FIXED"
            break
        fi
    fi
done

_ok "App name: $APP_NAME"

# ══════════════════════════════════════════════════════════════════════════
# Step 7: Lakebase (PostgreSQL)
# ══════════════════════════════════════════════════════════════════════════
_header "Step 7: Lakebase (PostgreSQL)"

_info "Lakebase provides persistent PostgreSQL storage for scan history, starred"
_info "spaces, and Create Agent sessions. Without it, the app uses in-memory"
_info "storage and all history is lost every time the app restarts."
echo ""
_warn "Genie Workbench requires Lakebase Autoscaling (Serverless). Provisioned"
_warn "Lakebase instances are not supported."
echo ""
_info "Recommended: create a fresh Lakebase project for this app instance."
_info "Reusing a Lakebase project from another app can cause ownership errors."
echo ""

_info "Discovering available Lakebase Autoscaling projects..."
LB_NAMES=()
while IFS= read -r name; do
    [ -n "$name" ] && LB_NAMES+=("$name")
done < <(
    databricks api get /api/2.0/postgres/projects --profile "$PROFILE" -o json 2>/dev/null \
    | python3 -c "
import sys, json
try:
    data = json.load(sys.stdin)
    projects = data if isinstance(data, list) else data.get('projects', [])
    for proj in projects:
        if isinstance(proj, dict):
            # resource name is 'projects/<project_id>' — extract the ID
            resource_name = proj.get('name', '')
            project_id = resource_name.removeprefix('projects/') if resource_name else proj.get('project_id', '')
            if project_id:
                print(project_id)
        else:
            val = str(proj)
            if val:
                print(val)
except: pass
" 2>/dev/null
)

_lakebase_name_exists() {
    local needle="$1"
    local name

    if [ "${#LB_NAMES[@]}" -eq 0 ]; then
        return 1
    fi

    for name in "${LB_NAMES[@]}"; do
        if [ "$name" = "$needle" ]; then
            return 0
        fi
    done
    return 1
}

LAKEBASE_BASE="${APP_NAME}-lakebase"
if [[ ! "$LAKEBASE_BASE" =~ ^[a-z] ]]; then
    LAKEBASE_BASE="genie-$LAKEBASE_BASE"
fi
if [ "${#LAKEBASE_BASE}" -gt 63 ]; then
    LAKEBASE_BASE="${LAKEBASE_BASE:0:63}"
    LAKEBASE_BASE="${LAKEBASE_BASE%-}"
fi
DEFAULT_LAKEBASE_INSTANCE="$LAKEBASE_BASE"
LAKEBASE_SUFFIX=2
while _lakebase_name_exists "$DEFAULT_LAKEBASE_INSTANCE"; do
    SUFFIX="-$LAKEBASE_SUFFIX"
    MAX_BASE_LEN=$((63 - ${#SUFFIX}))
    DEFAULT_LAKEBASE_INSTANCE="${LAKEBASE_BASE:0:$MAX_BASE_LEN}${SUFFIX}"
    DEFAULT_LAKEBASE_INSTANCE="${DEFAULT_LAKEBASE_INSTANCE%-}"
    LAKEBASE_SUFFIX=$((LAKEBASE_SUFFIX + 1))
done

CREATE_DEFAULT_OPTION="Create new Lakebase project: $DEFAULT_LAKEBASE_INSTANCE"
CREATE_CUSTOM_OPTION="Enter a different new Lakebase project name"
SKIP_LAKEBASE_OPTION="Skip — use in-memory fallback (history lost on restart)"
ATTACH_EXISTING_OPTION="Advanced: attach an existing Lakebase project"

LB_OPTIONS=("$CREATE_DEFAULT_OPTION" "$CREATE_CUSTOM_OPTION" "$SKIP_LAKEBASE_OPTION")
if [ ${#LB_NAMES[@]} -gt 0 ]; then
    LB_OPTIONS+=("$ATTACH_EXISTING_OPTION")
fi

if [ ${#LB_NAMES[@]} -gt 0 ]; then
    _info "Existing Lakebase projects were found. Attach one only for an"
    _info "intentional same-app reuse or after an admin ownership migration."
else
    _info "No existing Lakebase Autoscaling projects found."
fi

LAKEBASE_INSTANCE=""
while true; do
    _select_from LB_CHOICE "Choose Lakebase persistence" 1 "${LB_OPTIONS[@]}"

    if [[ "$LB_CHOICE" == "$CREATE_DEFAULT_OPTION" ]]; then
        LAKEBASE_INSTANCE="$DEFAULT_LAKEBASE_INSTANCE"
        _ok "Lakebase Autoscaling project will be created: $LAKEBASE_INSTANCE"
        break
    elif [[ "$LB_CHOICE" == "$CREATE_CUSTOM_OPTION" ]]; then
        echo ""
        _info "The new Lakebase project will be created during deploy."
        _info "Use lowercase letters, numbers, and hyphens."
        while true; do
            _prompt LAKEBASE_INSTANCE "New Lakebase project name"
            if [[ ! "$LAKEBASE_INSTANCE" =~ ^[a-z]([a-z0-9-]*[a-z0-9])?$ ]]; then
                _error "Lakebase project name must start with a lowercase letter and contain only lowercase letters, numbers, and hyphens."
                continue
            fi
            if [ "${#LAKEBASE_INSTANCE}" -gt 63 ]; then
                _error "Lakebase project name must be 63 characters or fewer."
                continue
            fi
            if _lakebase_name_exists "$LAKEBASE_INSTANCE"; then
                _error "Lakebase project '$LAKEBASE_INSTANCE' already exists. Choose the advanced attach option to reuse it, or enter a new project name."
                continue
            fi
            _ok "Lakebase Autoscaling project will be created: $LAKEBASE_INSTANCE"
            break
        done
        break
    elif [[ "$LB_CHOICE" == "$SKIP_LAKEBASE_OPTION" ]]; then
        LAKEBASE_INSTANCE=""
        _warn "Skipping Lakebase. Scan history and stars will not persist across restarts."
        break
    elif [[ "$LB_CHOICE" == "$ATTACH_EXISTING_OPTION" ]]; then
        echo ""
        _warn "Attach an existing Lakebase project only if this is the same app"
        _warn "instance or an admin has migrated ownership of the existing"
        _warn "genie schema, tables, and sequences to this app's service principal."
        _prompt_yn CONFIRM_ATTACH "Continue with existing Lakebase attachment?" "N"
        if [ "$CONFIRM_ATTACH" != "Y" ]; then
            echo ""
            continue
        fi
        echo ""
        _info "Available Lakebase Autoscaling projects:"
        EXISTING_LB_OPTIONS=("${LB_NAMES[@]}" "Back to Lakebase options")
        _select_from LAKEBASE_INSTANCE "Select existing Lakebase project" "${EXISTING_LB_OPTIONS[@]}"
        if [[ "$LAKEBASE_INSTANCE" == "Back to Lakebase options" ]]; then
            LAKEBASE_INSTANCE=""
            echo ""
            continue
        fi
        _ok "Lakebase Autoscaling project: $LAKEBASE_INSTANCE"
        break
    fi
done

# ══════════════════════════════════════════════════════════════════════════
# Step 8: Write .env.deploy
# ══════════════════════════════════════════════════════════════════════════
_header "Step 8: Writing configuration"

ENV_FILE="$PROJECT_DIR/.env.deploy"
# Gap 4: a terminal admin's Genie One Eval settings (config.py's G1E_TERMINAL_SETTINGS) aren't asked
# here, so the rewrite below keeps their lines from the existing file instead of dropping them.
G1E_KEPT_LINES=""
if [ -f "$ENV_FILE" ]; then
    G1E_KEPT_LINES=$(grep -E '^(GENIE_ONE_EVAL_|GENIE_G1E_)' "$ENV_FILE" || true)
fi
cat > "$ENV_FILE" <<EOF
# Genie Workbench — Deployment Configuration
# Generated by install.sh on $(date -u +"%Y-%m-%dT%H:%M:%SZ")

GENIE_WAREHOUSE_ID="$WAREHOUSE_ID"
GENIE_CATALOG="$CATALOG"
GENIE_APP_NAME="$APP_NAME"
GENIE_DEPLOY_PROFILE="$PROFILE"
GENIE_LLM_MODEL="$LLM_MODEL"
GENIE_LAKEBASE_INSTANCE="$LAKEBASE_INSTANCE"
GENIE_MLFLOW_EXPERIMENT_ID="$MLFLOW_EXPERIMENT_ID"
GENIE_UPDATE_CHECK="$UPDATE_CHECK"
EOF
if [ -n "$G1E_KEPT_LINES" ]; then
    printf '%s\n' "$G1E_KEPT_LINES" >> "$ENV_FILE"
fi

_ok "Configuration written to .env.deploy"
echo ""
echo "  ┌─ Configuration Summary ───────────────────────────────────┐"
echo "  │  Profile:      $PROFILE"
echo "  │  App name:     $APP_NAME"
echo "  │  Catalog:      $CATALOG"
echo "  │  GSO Schema:   ${CATALOG}.${GSO_SCHEMA} (default)"
echo "  │  Warehouse ID: $WAREHOUSE_ID"
echo "  │  Default LLM:  $LLM_MODEL"
echo "  │  Lakebase:     ${LAKEBASE_INSTANCE:-<none>}"
echo "  │  MLflow:       ${MLFLOW_EXPERIMENT_ID:-<disabled>}"
echo "  │  Release check: $([ "$UPDATE_CHECK" = "true" ] && echo on || echo off)"
echo "  └───────────────────────────────────────────────────────────┘"

# ══════════════════════════════════════════════════════════════════════════
# Step 9: Deploy
# ══════════════════════════════════════════════════════════════════════════
_header "Step 9: Deploying"

_info "This will build the frontend, sync code to your workspace, deploy the"
_info "optimization job, and start the app (typically 3-5 minutes)."
echo ""
_prompt_yn DO_DEPLOY "Deploy now?" "Y"

if [ "$DO_DEPLOY" = "Y" ]; then
    "$SCRIPT_DIR/deploy.sh"
else
    _info "Skipping deploy. Run ./scripts/deploy.sh when ready."
    exit 0
fi

# Track what was automated for the summary
AUTOMATED=()
AUTOMATED_FAIL=()

# ══════════════════════════════════════════════════════════════════════════
# Step 10: Resolve app service principal
# ══════════════════════════════════════════════════════════════════════════
_header "Step 10: Resolving app service principal"

SP_CLIENT_ID=$(
    databricks apps get "$APP_NAME" --profile "$PROFILE" -o json 2>/dev/null \
    | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('service_principal_client_id','') or d.get('service_principal_name',''))" \
    2>/dev/null || true
)

# Resolve human-readable SP name for the summary
SP_DISPLAY_NAME=""
if [ -n "$SP_CLIENT_ID" ]; then
    SP_DISPLAY_NAME=$(
        databricks service-principals list --profile "$PROFILE" -o json 2>/dev/null \
        | python3 -c "
import sys, json
sp_id = '$SP_CLIENT_ID'
try:
    data = json.load(sys.stdin)
    sps = data if isinstance(data, list) else data.get('Resources', data.get('service_principals', []))
    for sp in sps:
        if sp.get('applicationId','') == sp_id or sp.get('application_id','') == sp_id:
            print(sp.get('displayName','') or sp.get('display_name',''))
            break
except: pass
" 2>/dev/null || true
    )
    _ok "SP: ${SP_DISPLAY_NAME:-$SP_CLIENT_ID} (${SP_CLIENT_ID})"
else
    _warn "Could not resolve app service principal. Skipping automated grants."
    _warn "You can grant permissions manually after the app is fully deployed."
fi

# ══════════════════════════════════════════════════════════════════════════
# Step 11: Genie Agent permissions (optional)
# ══════════════════════════════════════════════════════════════════════════
_header "Step 11: Genie Agent access"

_info "The app uses On-Behalf-Of (OBO) auth, so users see their own spaces."
_info "However, the service principal needs explicit grants for fallback access."
echo ""

GENIE_SPACES_GRANTED=0

_prompt_yn GRANT_SPACES "Grant the app access to all Genie Agents you can edit?" "Y"

if [ "$GRANT_SPACES" = "Y" ] && [ -n "$SP_CLIENT_ID" ]; then
    _info "Discovering your Genie Agents..."

    # List Genie Agents and grant SP access
    GENIE_SPACES_GRANTED=$(python3 -c "
import json, subprocess, sys

profile = '$PROFILE'
sp_id = '$SP_CLIENT_ID'

# List all Genie Agents visible to the deploying user
try:
    result = subprocess.run(
        ['databricks', 'api', 'get', '/api/2.0/genie/spaces', '--profile', profile, '-o', 'json'],
        capture_output=True, text=True, check=True,
    )
    data = json.loads(result.stdout)
    spaces = data if isinstance(data, list) else data.get('spaces', data.get('genie_spaces', []))
except Exception as e:
    print(f'Could not list Genie Agents: {e}', file=sys.stderr)
    spaces = []

if not spaces:
    print('0')
    sys.exit(0)

granted = 0
for space in spaces:
    space_id = space.get('id') or space.get('space_id', '')
    space_name = space.get('title') or space.get('name', space_id)
    if not space_id:
        continue

    try:
        perm_payload = json.dumps({
            'access_control_list': [
                {
                    'service_principal_name': sp_id,
                    'permission_level': 'CAN_EDIT',
                }
            ]
        })
        subprocess.run(
            ['databricks', 'api', 'put', f'/api/2.0/permissions/genie/{space_id}',
             '--profile', profile, '--json', perm_payload],
            capture_output=True, text=True, check=True,
        )
        print(f'Granted CAN_EDIT on: {space_name} ({space_id})', file=sys.stderr)
        granted += 1
    except Exception as e:
        print(f'Could not grant on {space_name}: {e}', file=sys.stderr)

print(granted)
" 2>/dev/null || echo "0")
    if [[ ! "$GENIE_SPACES_GRANTED" =~ ^[0-9]+$ ]]; then
        GENIE_SPACES_GRANTED=0
    fi

    if [ "$GENIE_SPACES_GRANTED" -gt 0 ]; then
        _ok "Granted access to $GENIE_SPACES_GRANTED Genie Agent(s)."
        AUTOMATED+=("Genie Agent SP access ($GENIE_SPACES_GRANTED spaces)")
    else
        _warn "No Genie Agents were granted. You can grant them manually later."
    fi
elif [ -z "$SP_CLIENT_ID" ]; then
    _warn "Skipped — no SP resolved."
else
    _info "Skipping Genie Agent grants. You can grant them manually later."
fi

# ══════════════════════════════════════════════════════════════════════════
# Summary
# ══════════════════════════════════════════════════════════════════════════
echo ""
echo -e "${BOLD}═══════════════════════════════════════════════════════════════${NC}"
echo -e "${GREEN}${BOLD}  Installation complete!${NC}"
echo ""

# Try to get the app URL
APP_URL=$(databricks apps get "$APP_NAME" --profile "$PROFILE" -o json 2>/dev/null \
    | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('url',''))" 2>/dev/null || true)

echo "  App:       $APP_NAME"
echo "  Catalog:   $CATALOG"
echo "  Schema:    ${CATALOG}.${GSO_SCHEMA}"
echo "  SP:        ${SP_DISPLAY_NAME:-${SP_CLIENT_ID:-<unknown>}}"
echo ""
if [ -n "$APP_URL" ]; then
    echo -e "  ${BOLD}URL: ${CYAN}${APP_URL}${NC}"
else
    echo "  URL: https://${APP_NAME}-*.databricksapps.com (available shortly)"
fi

# ── Ready / follow-up summary ────────────────────────────────────────────
echo ""
echo -e "  ${GREEN}${BOLD}Ready:${NC}"
echo -e "    ${GREEN}✓${NC} Databricks App deployed"
echo -e "    ${GREEN}✓${NC} App OAuth scopes and resources configured"
echo -e "    ${GREEN}✓${NC} GSO optimization job deployed"
echo -e "    ${GREEN}✓${NC} UC grants on ${CATALOG}.${GSO_SCHEMA}"

if [ -n "$LAKEBASE_INSTANCE" ]; then
    echo -e "    ${GREEN}✓${NC} Lakebase configured: $LAKEBASE_INSTANCE"
else
    echo -e "    ${YELLOW}⚠${NC} Lakebase skipped; history and sessions use in-memory storage"
fi

if [ -n "$MLFLOW_EXPERIMENT_ID" ]; then
    echo -e "    ${GREEN}✓${NC} MLflow tracing enabled: $MLFLOW_EXPERIMENT_ID"
else
    echo -e "    ${YELLOW}○${NC} MLflow tracing disabled"
fi

if [ ${#AUTOMATED[@]} -gt 0 ]; then
    for item in "${AUTOMATED[@]}"; do
        echo -e "    ${GREEN}✓${NC} $item"
    done
fi

if [ "$GENIE_SPACES_GRANTED" -eq 0 ]; then
    if [ "$GRANT_SPACES" = "Y" ] && [ -n "$SP_CLIENT_ID" ]; then
        echo -e "    ${YELLOW}⚠${NC} No existing Genie Agents were granted to the app SP"
    elif [ "$GRANT_SPACES" != "Y" ]; then
        echo -e "    ${YELLOW}○${NC} Existing Genie Agent SP grants skipped"
    fi
fi

if [ ${#AUTOMATED_FAIL[@]} -gt 0 ]; then
    echo ""
    echo -e "  ${YELLOW}${BOLD}Attempted but failed (grant manually):${NC}"
    for item in "${AUTOMATED_FAIL[@]}"; do
        echo -e "    ${YELLOW}⚠${NC} $item"
    done
fi

SP_NAME_FOR_DISPLAY="${SP_DISPLAY_NAME:-${SP_CLIENT_ID:-<app-service-principal>}}"

echo ""
echo -e "  ${BOLD}Next:${NC}"
echo "    1. Open the app URL above."
echo "    2. Wait a minute if the app is still starting, then run a scan."
echo ""
echo -e "  ${BOLD}Optional follow-up:${NC}"
echo "    • Auto-Optimize data access: if a run reports missing table access,"
echo "      open Auto-Optimize → Settings to identify schemas, then grant:"
echo -e "      ${CYAN}GRANT SELECT ON SCHEMA <catalog>.<schema> TO \`${SP_NAME_FOR_DISPLAY}\`${NC}"
echo "    • Future Genie Agents: share new spaces with '${SP_NAME_FOR_DISPLAY}'"
echo "      when you want SP fallback or Auto-Optimize support."
if [ -z "$LAKEBASE_INSTANCE" ]; then
    echo "    • Persistent history: set GENIE_LAKEBASE_INSTANCE in .env.deploy,"
    echo "      then run ./scripts/deploy.sh --update."
fi
if [ -z "$MLFLOW_EXPERIMENT_ID" ]; then
    echo "    • Agent tracing: set GENIE_MLFLOW_EXPERIMENT_ID in .env.deploy,"
    echo "      then run ./scripts/deploy.sh --update."
fi
echo ""
echo -e "${BOLD}═══════════════════════════════════════════════════════════════${NC}"
