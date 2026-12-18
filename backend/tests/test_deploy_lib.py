import io
import re
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest

from scripts.deploy_lib.app_yaml import render_text
from scripts.deploy_lib.apps import (
    deploy_app_from_workspace,
    get_app_service_principal,
    patch_app_resources,
    require_successful_deployment,
    wait_for_deployment,
)
from scripts.deploy_lib.config import InstallConfig, LakebaseInfo
from scripts.deploy_lib.genie_spaces import optionally_grant_genie_spaces
from scripts.deploy_lib import g1e_job, gso_job
from scripts.deploy_lib.install import g1e_replacements, llm_route_replacements, release_check_replacements
from scripts.deploy_lib.verify import verify_ai_gateway
from scripts.deploy_lib.gso_job import (
    TASKS,
    build_job_settings,
    ensure_gso_job,
    find_existing_job,
    upload_job_notebooks,
    upsert_job,
)
from scripts.deploy_lib.lakebase import ensure_lakebase, get_database_resource
from scripts.deploy_lib.uc import (
    VC_OBSERVE_DDL_FILES,
    ensure_vc_tables,
    update_grants,
    vc_observe_statements,
)
from scripts.deploy_lib import g1e_access
from scripts.deploy_lib.g1e_access import (
    ASSUMER_ROLE,
    AskGroup,
    act_as_default_group,
    admin_member_of_default_group,
    engine_schema_check,
    ensure_default_ask_group,
    ensure_trace_view,
    grant_users_can_view,
    trace_view_plan,
)
from scripts.deploy_lib.config import (
    canonical_default_ask_group,
    canonical_g1e_account_id,
    canonical_g1e_trace_table,
    resolve_trace_app_value,
)
from scripts.deploy_lib.install import (
    describe_update_check,
    prior_app_yaml_text,
    notebook_build_commit,
    previous_update_check,
    resolve_update_check,
)
from scripts.deploy_lib.workspace_source import read_workspace_text, source_path_for
from scripts.deploy_lib.install import (
    app_env,
    prior_app_yaml_paths,
    reuse_recorded_lakebase,
    run_install,
)
from scripts.deploy_lib.workspace_source import (
    PRIVATE_REGISTRY_URL_PATTERN,
    contains_private_registry_url,
    mkdirs,
    prepare_workspace_source,
    should_copy,
    upload_source_notebook,
    validate_python_dependency_sources,
    workspace_api_path,
)
from backend.tests._g1e_fakes import ADMIN as _G1E_ADMIN, g1e  # noqa: F401 - g1e is a fixture
from backend.tests.test_wi_m1_13_genie_one_eval_router import ROUTES as _G1E_ROUTES


class FakeApiClient:
    def __init__(self, responses=None):
        self.responses = responses or {}
        self.calls = []

    def do(self, *, method, path, body=None):
        self.calls.append((method, path, body))
        key = (method, path)
        if key in self.responses:
            response = self.responses[key]
            if isinstance(response, list):
                if len(response) > 1:
                    response = response.pop(0)
                else:
                    response = response[0]
            if isinstance(response, Exception):
                raise response
            return response
        return {}


class FakeWorkspaceClient:
    def __init__(self, responses=None):
        self.api_client = FakeApiClient(responses)


class FakeApps:
    def __init__(self):
        self.deployments = []

    def deploy_and_wait(self, app_name, app_deployment, timeout):
        self.deployments.append((app_name, app_deployment.as_dict(), timeout.total_seconds()))
        return type(
            "Deployment",
            (),
            {
                "as_dict": lambda _self: {
                    "deployment_id": "dep-1",
                    "status": {"state": "SUCCEEDED"},
                }
            },
        )()


class FakeOp:
    def wait(self):
        return None


class FakeProject:
    def __init__(self, name, *, delete_time=None):
        self.name = name
        self.delete_time = delete_time


class FakePostgres:
    def __init__(self, *, project_exists=True, soft_deleted=False, reserved_soft_deleted=None):
        self.project_exists = project_exists
        # When True, get_project returns a project whose delete_time is set —
        # Lakebase reports soft-deleted projects as if live.
        self.soft_deleted = soft_deleted
        # Project names that only surface as soft-deleted via list_projects:
        # the reservation that makes a same-name create fail after get 404s.
        self.reserved_soft_deleted = list(reserved_soft_deleted or [])
        self.created_projects = []
        self.created_roles = []
        self.purged_projects = []

    def get_project(self, *, name):
        if not self.project_exists:
            from databricks.sdk.errors import NotFound

            raise NotFound(f"{name} not found")
        return FakeProject(name, delete_time="2026-06-20T00:00:00Z" if self.soft_deleted else None)

    def list_projects(self, *, show_deleted=False):
        if not show_deleted:
            return []
        return [
            FakeProject(f"projects/{name}", delete_time="2026-06-20T00:00:00Z")
            for name in self.reserved_soft_deleted
        ]

    def delete_project(self, *, name, purge=False):
        self.purged_projects.append((name, purge))
        # Purging frees the reserved name so the subsequent create succeeds.
        self.soft_deleted = False
        self.project_exists = False
        self.reserved_soft_deleted = [n for n in self.reserved_soft_deleted if f"projects/{n}" != name]
        return FakeOp()

    def create_project(self, *, project, project_id):
        self.created_projects.append(project_id)
        self.project_exists = True
        self.soft_deleted = False
        return FakeOp()

    def create_role(self, **kwargs):
        self.created_roles.append(kwargs)
        return FakeOp()

    def get_endpoint(self, *, name):
        raise RuntimeError(f"{name} unavailable")


def test_render_text_replaces_placeholders_and_fails_on_unresolved():
    rendered = render_text(
        "warehouse=__WAREHOUSE_ID__ model=__LLM_MODEL__",
        {"WAREHOUSE_ID": "abc", "LLM_MODEL": "databricks-claude"},
    )
    assert rendered == "warehouse=abc model=databricks-claude"

    with pytest.raises(ValueError, match="__GSO_JOB_ID__"):
        render_text("job=__GSO_JOB_ID__", {})


def test_all_current_app_yaml_placeholders_are_covered():
    app_yaml = Path("app.yaml").read_text()
    rendered = render_text(
        app_yaml,
        {
            "WAREHOUSE_ID": "wh",
            "GSO_CATALOG": "main",
            "GSO_JOB_ID": "123",
            "G1E_JOB_ID": "456",
            "G1E_GENERATE_JOB_ID": "789",
            "G1E_EXPERIMENT_FOLDER": "/Users/app-sp-client-id/genie-one-eval",
            "G1E_ROUND_TRIP_ENDPOINT": "databricks-gpt-6-1-sol",
            # The three access settings, rendered by both installers.
            "G1E_DEFAULT_ASK_GROUP": "Genie One Eval tester",
            "DATABRICKS_ACCOUNT_ID": "",
            "G1E_TRACE_TABLE": "",
            "LAKEBASE_INSTANCE": "genie-workbench-lakebase",
            "LLM_MODEL": "databricks-claude-sonnet-4-6",
            **llm_route_replacements(
                InstallConfig(app_name="a", catalog="c", warehouse_id="w").normalized()
            ),
            **g1e_replacements(InstallConfig(app_name="a", catalog="c", warehouse_id="w").normalized()),
            "MLFLOW_EXPERIMENT_ID": "",
            # VC observe surface placeholders — must stay in lockstep with the
            # replacements dict built by run_install in scripts/deploy_lib/install.py.
            "VC_OBSERVE_WORKSPACE_ID": "1234567890",
            "VC_OBSERVE_HOST": "https://example.databricks.com",
            "VC_OBSERVE_CATALOG": "main",
            "VC_OBSERVE_CONTROL_SCHEMA": "genie_space_optimizer",
            "VC_OBSERVE_SP_PRINCIPAL_ID": "app-sp-client-id",
            **release_check_replacements(update_check="", build_commit="", deployed_at="2026-11-05T00:00:00Z"),
        },
    )
    assert "__" not in rendered


def test_config_validation_normalizes_lakebase_defaults():
    cfg = InstallConfig(
        app_name="genie-workbench",
        catalog="main",
        warehouse_id="abc",
        repo_root="/Workspace/Repos/me/repo",
        lakebase_mode="create",
    ).normalized()

    assert cfg.lakebase_instance == "genie-workbench-lakebase"
    assert cfg.gso_job_name == "genie-workbench-gso-optimization-job"
    cfg.validate()

    explicit_cfg = InstallConfig(
        app_name="genie-workbench",
        catalog="main",
        warehouse_id="abc",
        repo_root="/Workspace/Repos/me/repo",
        lakebase_mode="create",
        lakebase_instance="custom-lakebase",
    ).normalized()
    assert explicit_cfg.lakebase_instance == "custom-lakebase"

    with pytest.raises(ValueError, match="app_name"):
        InstallConfig(app_name="Bad Name", catalog="main", warehouse_id="abc", repo_root="/tmp").validate()

    with pytest.raises(ValueError, match="lakebase_instance"):
        InstallConfig(
            app_name="genie-workbench",
            catalog="main",
            warehouse_id="abc",
            repo_root="/tmp",
            lakebase_mode="existing",
        ).validate()


def test_notebook_installer_uses_streamlined_widgets_and_defaults():
    notebook_source = Path("notebooks/install.py").read_text()

    assert 'dbutils.widgets.text("lakebase_project_name", "")' in notebook_source
    assert 'dbutils.widgets.get("lakebase_project_name").strip()' in notebook_source
    assert 'lakebase_instance = f"{app_name}-lakebase"' in notebook_source
    assert 'dbutils.widgets.text("lakebase_instance"' not in notebook_source
    assert 'dbutils.widgets.get("lakebase_instance")' not in notebook_source

    assert 'dbutils.widgets.text("mlflow_experiment_id"' not in notebook_source
    assert 'dbutils.widgets.get("mlflow_experiment_id")' not in notebook_source
    assert "mlflow_experiment_id=None" in notebook_source

    assert 'dbutils.widgets.dropdown("grant_genie_spaces"' not in notebook_source
    assert 'dbutils.widgets.get("grant_genie_spaces")' not in notebook_source
    assert "grant_genie_spaces=True" in notebook_source

    assert 'dbutils.widgets.dropdown("llm_route", "gateway", ["gateway", "classic"])' in notebook_source
    assert 'llm_route=dbutils.widgets.get("llm_route").strip()' in notebook_source
    assert 'dbutils.widgets.dropdown("byok_enabled"' not in notebook_source
    assert 'dbutils.widgets.get("byok_enabled")' not in notebook_source


def test_config_llm_route_and_byok_defaults_and_validation():
    base = dict(app_name="genie-workbench", catalog="main", warehouse_id="abc", repo_root="/tmp")
    cfg = InstallConfig(**base).normalized()
    assert (cfg.llm_route, cfg.byok_enabled) == ("gateway", False)
    assert llm_route_replacements(cfg) == {"GENIE_LLM_ROUTE": "gateway", "GENIE_BYOK_ENABLED": "false"}

    explicit = InstallConfig(**base, llm_route=" Classic ", byok_enabled=True).normalized()
    assert (explicit.llm_route, explicit.byok_enabled) == ("classic", True)
    assert llm_route_replacements(explicit) == {"GENIE_LLM_ROUTE": "classic", "GENIE_BYOK_ENABLED": "true"}

    with pytest.raises(ValueError, match="llm_route"):
        InstallConfig(**base, llm_route="serving").validate()


def test_rendered_app_yaml_carries_installer_route_and_byok():
    import re

    yaml = pytest.importorskip("yaml")
    cfg = InstallConfig(
        app_name="a", catalog="c", warehouse_id="w", llm_route="classic", byok_enabled=True
    ).normalized()
    template = Path("app.yaml").read_text()
    others = {m[2:-2]: "x" for m in re.findall(r"__[A-Z0-9_]+__", template)}
    rendered = render_text(template, {**others, **llm_route_replacements(cfg)})
    env = {e["name"]: e.get("value") for e in yaml.safe_load(rendered)["env"] if "name" in e}
    assert env["GENIE_LLM_ROUTE"] == "classic"
    assert env["GENIE_BYOK_ENABLED"] == "true"


def test_verify_ai_gateway_posts_mapped_model():
    w = FakeWorkspaceClient()
    verify_ai_gateway(w, "databricks-claude-sonnet-4-6")
    ((method, path, body),) = w.api_client.calls
    assert (method, path) == ("POST", "/ai-gateway/mlflow/v1/chat/completions")
    assert body["model"] == "system.ai.claude-sonnet-4-6"


def test_verify_ai_gateway_failure_points_to_classic():
    w = FakeWorkspaceClient(
        {("POST", "/ai-gateway/mlflow/v1/chat/completions"): RuntimeError("NOT_FOUND")}
    )
    with pytest.raises(RuntimeError, match="llm_route=classic") as ei:
        verify_ai_gateway(w, "databricks-claude-sonnet-4-6")
    assert "system.ai.claude-sonnet-4-6" in str(ei.value)


def test_deploy_sh_fills_every_app_yaml_placeholder():
    """deploy.sh renders app.yaml with config.py render-app-yaml, the notebook
    installer's renderer, from one list of NAME=VALUE entries; a
    placeholder the list doesn't name would make the render refuse and abort the
    deploy. No placeholder is filled with sed any more."""
    import re

    deploy_sh = Path("scripts/deploy.sh").read_text()
    block = deploy_sh[deploy_sh.index("# ── app.yaml render (WI-M2-15)"):deploy_sh.index("# ── end app.yaml render")]
    named = set(re.findall(r'"([A-Z0-9_]+)=\$', block))
    placeholders = {p.strip("_") for p in re.findall(r"__[A-Z0-9_]+__", Path("app.yaml").read_text())}
    assert sorted(placeholders - named) == []
    assert 'sed -i.bak "s|__' not in deploy_sh
    assert '_g1e_config render-app-yaml "$PROJECT_DIR/app.yaml" "$PATCHED_APP_YAML" "${_APP_YAML_VALUES[@]}"' in block
    assert "grep -cE '__[A-Z0-9_]+__' \"$PATCHED_APP_YAML\"" in deploy_sh
    assert '--var="genie_llm_route=$LLM_ROUTE"' in deploy_sh
    assert '_preflight_check_ai_gateway "$LLM_ROUTE" "$LLM_MODEL" "$PROFILE"' in deploy_sh


def test_deploy_config_route_and_byok_defaults(tmp_path):
    import shutil
    import subprocess

    # A copy outside the repo, so a local .env.deploy is never sourced.
    (tmp_path / "scripts").mkdir()
    shutil.copy(_repo_root() / "scripts" / "deploy-config.sh", tmp_path / "scripts")

    def _resolve(env: dict) -> tuple[int, str]:
        proc = subprocess.run(
            ["bash", "-c", 'source scripts/deploy-config.sh && echo "$LLM_ROUTE $BYOK_ENABLED"'],
            env={"PATH": "/usr/bin:/bin", "GENIE_WAREHOUSE_ID": "w", "GENIE_CATALOG": "c", **env},
            capture_output=True, text=True, cwd=tmp_path,
        )
        return proc.returncode, proc.stdout.strip()

    assert _resolve({}) == (0, "gateway false")
    assert _resolve({"GENIE_LLM_ROUTE": "CLASSIC", "GENIE_BYOK_ENABLED": "true"}) == (0, "classic true")
    assert _resolve({"GENIE_LLM_ROUTE": "serving"})[0] != 0


def test_workspace_source_inclusion_rules(tmp_path):
    repo = tmp_path / "repo"
    files = [
        "backend/main.py",
        "backend/references/schema.md",
        "README.md",
        "requirements.txt",
        ".env.deploy",
        ".env.local",
        ".env.production",
        "backend/.env.local",
        "scripts/deploy.sh",
        "notebooks/install.py",
        "frontend/package.json",
        "frontend/node_modules/pkg/index.js",
        "packages/genie-space-optimizer/src/genie_space_optimizer/jobs/run_intake_and_snapshot.py",
        "packages/genie-space-optimizer/tests/test_x.py",
        "packages/genie-one-eval/pyproject.toml",
        "packages/genie-one-eval/src/genie_one_eval/jobs/run_prepare.py",
        "packages/genie-one-eval/tests/fixtures/poll.json",
        "packages/genie-one-eval/.build/genie_one_eval-0.1.0-py3-none-any.whl",
        "contracts/api/openapi.yaml",
        "backend/services/contracts/notes.json",
    ]
    for rel in files:
        path = repo / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("x")

    assert should_copy(repo / "backend/main.py", repo)
    assert should_copy(repo / "backend/references/schema.md", repo)
    assert should_copy(repo / "frontend/package.json", repo)
    assert should_copy(
        repo / "packages/genie-space-optimizer/src/genie_space_optimizer/jobs/run_intake_and_snapshot.py",
        repo,
    )
    assert not should_copy(repo / "README.md", repo)
    assert not should_copy(repo / "requirements.txt", repo)
    assert not should_copy(repo / ".env.deploy", repo)
    assert not should_copy(repo / ".env.local", repo)
    assert not should_copy(repo / ".env.production", repo)
    assert not should_copy(repo / "backend/.env.local", repo)
    assert not should_copy(repo / "scripts/deploy.sh", repo)
    assert not should_copy(repo / "notebooks/install.py", repo)
    assert not should_copy(repo / "frontend/node_modules/pkg/index.js", repo)
    assert not should_copy(repo / "packages/genie-space-optimizer/tests/test_x.py", repo)
    assert should_copy(repo / "packages/genie-one-eval/pyproject.toml", repo)
    assert should_copy(repo / "packages/genie-one-eval/src/genie_one_eval/jobs/run_prepare.py", repo)
    assert not should_copy(repo / "contracts/api/openapi.yaml", repo)
    # Only the top-level folder: a nested folder of the same name still ships.
    assert should_copy(repo / "backend/services/contracts/notes.json", repo)
    assert not should_copy(repo / "packages/genie-one-eval/tests/fixtures/poll.json", repo)
    assert not should_copy(
        repo / "packages/genie-one-eval/.build/genie_one_eval-0.1.0-py3-none-any.whl", repo
    )


@pytest.mark.parametrize(
    "private_index",
    [
        # The original proxy host, its .cloud successor (what the internal
        # registry-proxy docs now configure in ~/.config/uv/uv.toml), a
        # sibling ecosystem proxy, and the retired JFrog mirror.
        "https://pypi-proxy.dev.databricks.com/simple/",
        "https://pypi-proxy.cloud.databricks.com/simple/",
        "https://pypi-pytorch-proxy.cloud.databricks.com/whl/cpu",
        "https://databricks.jfrog.io/artifactory/api/pypi/simple",
    ],
)
def test_workspace_source_rejects_private_python_registry_before_upload(tmp_path, private_index):
    repo = tmp_path / "repo"
    package = repo / "packages" / "genie-space-optimizer"
    package.mkdir(parents=True)
    (repo / "pyproject.toml").write_text("[project]\nname = 'test'\n")
    (repo / "uv.lock").write_text(f'source = {{ registry = "{private_index}" }}\n')
    (package / "pyproject.toml").write_text("[project]\nname = 'package'\n")

    cfg = InstallConfig(
        app_name="genie-workbench",
        catalog="main",
        warehouse_id="warehouse-1",
        repo_root=str(repo),
    )
    w = FakeWorkspaceClient()

    with pytest.raises(ValueError, match=r"uv\.lock.*https://pypi\.org/simple"):
        prepare_workspace_source(w, cfg, "me@example.com")

    assert w.api_client.calls == []


def test_workspace_source_accepts_public_pypi_dependency_metadata(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / "pyproject.toml").write_text("[project]\nname = 'test'\n")
    (repo / "uv.lock").write_text(
        'source = { registry = "https://pypi.org/simple" }\n'
        'url = "https://files.pythonhosted.org/packages/example.whl"\n'
    )

    validate_python_dependency_sources(repo)


def test_preflight_and_installer_share_one_private_registry_pattern():
    """deploy.sh/install.sh (preflight.sh) and the notebook installer
    (workspace_source.py) must reject the same URLs."""
    preflight = (_repo_root() / "scripts" / "preflight.sh").read_text()
    match = re.search(r"^PRIVATE_REGISTRY_URL_PATTERN='([^']*)'$", preflight, re.MULTILINE)
    assert match, "PRIVATE_REGISTRY_URL_PATTERN not found in scripts/preflight.sh"
    assert match.group(1) == PRIVATE_REGISTRY_URL_PATTERN


def test_committed_dependency_files_use_public_registries():
    """A uv.lock resolved through an internal proxy installs locally but breaks
    the Apps platform deploy, CI on GitHub-hosted runners, and external users,
    so fail here with a readable message before any of those do."""
    root = _repo_root()
    files = [
        "pyproject.toml",
        "uv.lock",
        "packages/genie-space-optimizer/pyproject.toml",
        "package-lock.json",
        "frontend/package-lock.json",
        "docs/package-lock.json",
        ".npmrc",
        "frontend/.npmrc",
        "docs/.npmrc",
    ]
    offenders = [f for f in files if contains_private_registry_url((root / f).read_text())]
    assert not offenders, (
        f"private registry URL committed in {offenders}; restore with "
        "`git checkout -- <file>` (a user-level proxy index rewrites uv.lock on `uv lock`)"
    )


def test_workspace_api_path_normalizes_workspace_prefix():
    assert workspace_api_path("/Workspace/Users/me/app") == "/Users/me/app"
    assert workspace_api_path("/Users/me/app") == "/Users/me/app"


def test_workspace_import_uses_object_path_for_workspace_prefixed_paths(tmp_path):
    src = tmp_path / "run_intake_and_snapshot.py"
    src.write_text("print('ok')")
    w = FakeWorkspaceClient()

    upload_source_notebook(w, src, "/Workspace/Users/me/app/gso/jobs/run_intake_and_snapshot")

    assert w.api_client.calls[0] == (
        "POST",
        "/api/2.0/workspace/mkdirs",
        {"path": "/Users/me/app/gso/jobs"},
    )
    assert w.api_client.calls[1][2]["path"] == "/Users/me/app/gso/jobs/run_intake_and_snapshot"


def test_mkdirs_uses_object_path_for_workspace_prefixed_paths():
    w = FakeWorkspaceClient()
    mkdirs(w, "/Workspace/Users/me/app")
    assert w.api_client.calls == [
        ("POST", "/api/2.0/workspace/mkdirs", {"path": "/Users/me/app"})
    ]


def test_patch_app_resources_preserves_existing_and_adds_postgres():
    w = FakeWorkspaceClient(
        {
            ("GET", "/api/2.0/apps/genie-workbench"): {
                "resources": [
                    {"name": "keep-me", "secret": {"scope": "s", "key": "k"}},
                    {"name": "postgres"},
                ]
            }
        }
    )
    cfg = InstallConfig(
        app_name="genie-workbench",
        catalog="main",
        warehouse_id="warehouse-1",
        repo_root="/tmp",
    )
    lakebase = LakebaseInfo(
        project_name="lb",
        branch_resource="projects/lb/branches/production",
        database_resource="projects/lb/branches/production/databases/databricks_postgres",
        endpoint_resource="projects/lb/branches/production/endpoints/primary",
        grants_applied=True,
    )

    payload = patch_app_resources(w, cfg, lakebase)

    resources = {r["name"]: r for r in payload["resources"]}
    assert resources["sql-warehouse"]["sql_warehouse"]["id"] == "warehouse-1"
    assert resources["postgres"]["postgres"]["permission"] == "CAN_CONNECT_AND_CREATE"
    assert "keep-me" in resources
    assert "iam.access-control:read" not in payload["user_api_scopes"]
    assert any(call[0] == "PATCH" and call[1] == "/api/2.0/apps/genie-workbench" for call in w.api_client.calls)


def test_deploy_app_from_workspace_uses_sdk_waiter():
    w = FakeWorkspaceClient(
        {
            ("GET", "/api/2.0/apps/genie-workbench"): {
                "compute_status": {"state": "ACTIVE"}
            }
        }
    )
    w.apps = FakeApps()

    deployment = deploy_app_from_workspace(
        w,
        "genie-workbench",
        "/Workspace/Users/me/.genie-workbench-deploy/app",
        timeout_seconds=30,
    )

    assert deployment["deployment_id"] == "dep-1"
    assert deployment["status"]["state"] == "SUCCEEDED"
    assert w.apps.deployments == [
        (
            "genie-workbench",
            {
                "mode": "SNAPSHOT",
                "source_code_path": "/Workspace/Users/me/.genie-workbench-deploy/app",
            },
            30.0,
        )
    ]


def test_get_app_service_principal_waits_for_async_app_create(monkeypatch):
    w = FakeWorkspaceClient(
        {
            ("GET", "/api/2.0/apps/genie-workbench"): [
                {"name": "genie-workbench"},
                {"name": "genie-workbench", "service_principal_client_id": "sp-client-id"},
            ]
        }
    )
    monkeypatch.setattr("scripts.deploy_lib.apps.time.sleep", lambda _seconds: None)

    sp = get_app_service_principal(
        w,
        "genie-workbench",
        timeout_seconds=1,
        poll_seconds=0,
    )

    assert sp["client_id"] == "sp-client-id"
    get_calls = [call for call in w.api_client.calls if call[0] == "GET"]
    assert len(get_calls) == 2


# GSO v2 linear 4-task DAG (mirrors packages/genie-space-optimizer/databricks.yml,
# validated by tests/unit/test_phase7_job_dag.py).
_EXPECTED_4TASK_KEYS = [
    "intake_and_snapshot",
    "benchmark_qc_and_repair",
    "optimize",
    "publish_and_audit",
]

_EXPECTED_4TASK_NOTEBOOKS = {
    "intake_and_snapshot": "run_intake_and_snapshot",
    "benchmark_qc_and_repair": "run_benchmark_qc_and_repair",
    "optimize": "run_optimize",
    "publish_and_audit": "run_publish_and_audit",
}


def test_gso_job_settings_match_4task_dag_shape():
    cfg = InstallConfig(
        app_name="genie-workbench",
        catalog="main",
        warehouse_id="wh",
        llm_model="custom-gso-model",
        repo_root="/tmp",
    )
    settings = build_job_settings(
        cfg,
        "/Workspace/Users/me/.genie-workbench-deploy/genie-workbench/gso/jobs",
        "/Volumes/main/genie_space_optimizer/app_artifacts/genie_space_optimizer-0.0.0-py3-none-any.whl",
        "/Volumes/main/genie_space_optimizer/app_artifacts/genie_space_optimizer-requirements-job.txt",
    )

    # Unchanged job identity: name + tags stay stable so find_existing_job can
    # re-discover and upsert prior notebook installs across the cutover.
    assert settings["name"] == "genie-workbench-gso-optimization-job"
    assert settings["queue"]["enabled"] is True
    assert settings["tags"]["app"] == "genie-workbench"
    assert settings["tags"]["managed-by"] == "notebook-installer"
    assert settings["tags"]["pattern"] == "persistent-dag"
    assert settings["environments"][0]["spec"]["environment_version"] == "4"
    # Locked transitive pins install alongside the wheel so job runs don't
    # re-resolve the dependency tree against the live index.
    assert settings["environments"][0]["spec"]["dependencies"] == [
        "-r /Volumes/main/genie_space_optimizer/app_artifacts/genie_space_optimizer-requirements-job.txt",
        "/Volumes/main/genie_space_optimizer/app_artifacts/genie_space_optimizer-0.0.0-py3-none-any.whl",
    ]

    # 4-task linear DAG — no condition task, no deploy task, correct entrypoints.
    tasks = settings["tasks"]
    assert [t["task_key"] for t in tasks] == _EXPECTED_4TASK_KEYS
    assert all("condition_task" not in t for t in tasks)
    for t in tasks:
        stem = t["notebook_task"]["notebook_path"].rsplit("/", 1)[-1]
        assert stem == _EXPECTED_4TASK_NOTEBOOKS[t["task_key"]]
    by_key = {t["task_key"]: t for t in tasks}
    assert "depends_on" not in by_key["intake_and_snapshot"]
    for prev, cur in zip(_EXPECTED_4TASK_KEYS, _EXPECTED_4TASK_KEYS[1:]):
        assert by_key[cur]["depends_on"] == [{"task_key": prev}]

    # New v2 loop params present with defaults; retired params gone.
    params = {p["name"]: p["default"] for p in settings["parameters"]}
    assert params["max_attempts"] == "3"
    assert params["target_accuracy"] == "0.90"
    assert params["benchmark_repair_max_tries"] == "3"
    assert params["benchmark_policy"] == "repair_allowed"
    assert "experiment_name" not in params
    assert "deploy_target" not in params
    # llm_model stays a Workbench-specific param defaulted to cfg.llm_model.
    assert params["llm_model"] == "custom-gso-model"
    # genie_llm_route follows the installer's llm_route (default gateway).
    assert params["genie_llm_route"] == "gateway"
    classic = build_job_settings(
        InstallConfig(app_name="genie-workbench", catalog="main", warehouse_id="wh",
                      llm_route="classic", repo_root="/tmp"),
        "/jobs", "/wheel.whl", "/req.txt",
    )
    assert {p["name"]: p["default"] for p in classic["parameters"]}["genie_llm_route"] == "classic"

    # Every task carries run_id/catalog/schema (D9 — bootstrap from job params,
    # no task-value plumbing) and the operator llm_model.
    for t in tasks:
        bp = t["notebook_task"]["base_parameters"]
        assert bp["llm_model"] == "{{job.parameters.llm_model}}"
        assert bp["benchmark_policy"] == "{{job.parameters.benchmark_policy}}"
        for required in ("run_id", "catalog", "schema"):
            assert bp[required] == f"{{{{job.parameters.{required}}}}}"


def test_gso_job_settings_mirror_package_bundle_4task():
    """The notebook-installer job (gso_job.py) and the package bundle
    (packages/genie-space-optimizer/databricks.yml, validated by
    test_phase7_job_dag.py) must not silently drift: identical task keys/order,
    entrypoints, per-task base_parameters and declared params, EXCEPT for the
    Workbench-specific ``llm_model`` and ``genie_llm_route`` extras."""
    yaml = pytest.importorskip("yaml")
    repo_root = Path(__file__).resolve().parents[2]
    bundle_path = repo_root / "packages" / "genie-space-optimizer" / "databricks.yml"
    bundle = yaml.safe_load(bundle_path.read_text())
    (pkg_job,) = bundle["resources"]["jobs"].values()

    cfg = InstallConfig(app_name="genie-workbench", catalog="main", warehouse_id="wh", repo_root="/tmp")
    settings = build_job_settings(
        cfg, "/Workspace/Users/me/gso/jobs", "/Volumes/main/schema/wheel.whl", "/Volumes/main/schema/req.txt"
    )

    def _stem(path: str) -> str:
        return path.rsplit("/", 1)[-1].removesuffix(".py")

    # Same task keys + order.
    assert [t["task_key"] for t in settings["tasks"]] == [t["task_key"] for t in pkg_job["tasks"]]
    # Same entrypoint stems.
    assert [_stem(t["notebook_task"]["notebook_path"]) for t in settings["tasks"]] == [
        _stem(t["notebook_task"]["notebook_path"]) for t in pkg_job["tasks"]
    ]

    # Declared params identical except the Workbench-only extras.
    gso_params = {p["name"] for p in settings["parameters"]}
    pkg_params = {p["name"] for p in pkg_job["parameters"]}
    assert gso_params - pkg_params == {"llm_model", "genie_llm_route"}
    assert pkg_params - gso_params == set()

    # Per-task base_parameters identical except the Workbench-only extras.
    gso_bp = {t["task_key"]: set(t["notebook_task"]["base_parameters"]) for t in settings["tasks"]}
    pkg_bp = {t["task_key"]: set(t["notebook_task"].get("base_parameters", {})) for t in pkg_job["tasks"]}
    for key in gso_bp:
        assert gso_bp[key] - pkg_bp[key] == {"llm_model", "genie_llm_route"}, key
        assert pkg_bp[key] - gso_bp[key] == set(), key


def test_user_api_scopes_identical_in_all_three_lists():
    """app.yaml documents the scopes, but deploy.sh and the notebook installer
    each PATCH their own list onto the app; a scope missing from either
    installer is never requested. The gateway route needs ``ai-gateway``:
    ``serving.serving-endpoints`` maps to ``model-serving`` only."""
    import ast
    import re

    yaml = pytest.importorskip("yaml")
    from scripts.deploy_lib.apps import APP_SCOPES

    repo_root = Path(__file__).resolve().parents[2]
    app_yaml_scopes = yaml.safe_load((repo_root / "app.yaml").read_text())["user_api_scopes"]
    match = re.search(r"^scopes = (\[.*?\])", (repo_root / "scripts" / "deploy.sh").read_text(), re.S | re.M)
    assert match, "deploy.sh scopes list not found"
    deploy_sh_scopes = ast.literal_eval(match.group(1))

    assert app_yaml_scopes == APP_SCOPES == deploy_sh_scopes
    assert "ai-gateway" in APP_SCOPES
    assert "model-serving" in APP_SCOPES


def test_sc1_the_app_declares_the_current_scope_names_only():
    """The deprecated names are replaced in app.yaml and APP_SCOPES. dashboards.genie is
    dropped (genie already names the Genie API), files.files becomes files, serving.serving-endpoints becomes
    model-serving. The code's own requirement (OBO_REQUIRED_SCOPES) names the same scopes."""
    import yaml

    from backend.services import genie_one_eval_grants as grants
    from scripts.deploy_lib.apps import APP_SCOPES

    repo_root = Path(__file__).resolve().parents[2]
    app_yaml_scopes = yaml.safe_load((repo_root / "app.yaml").read_text())["user_api_scopes"]
    for scopes in (app_yaml_scopes, APP_SCOPES):
        assert "genie" in scopes and "files" in scopes and "model-serving" in scopes
        for retired in ("dashboards.genie", "files.files", "serving.serving-endpoints"):
            assert retired not in scopes
    assert app_yaml_scopes == APP_SCOPES
    assert grants.OBO_REQUIRED_SCOPES == ("genie", "sql")


# ---------------------------------------------------------------------------
# MV-D5 four-place parameter lockstep (Prompt 8)
# ---------------------------------------------------------------------------
# The five metric view advisor job parameters must be wired through every mirror
# that defines the GSO runner job. Prior to Prompt 8 only two of the four mirrors
# were pinned against each other (test_gso_job_settings_mirror_package_bundle_4task,
# above), so a parameter could be added to two and silently omitted from the other
# two — and because run_optimize.py declares every widget with an inline default
# before reading it, an omitted mirror disables the advisor rather than failing
# loudly. These tests close both levels of that trap: job-level declaration AND
# per-task base_parameters pass-through.

_MV_JOB_PARAM_DEFAULTS = {
    "enable_metric_view_suggestions": "false",
    "mv_action_mode": "suggest_only",
    "mv_attach_views": "",
    "mv_consent_id": "",
    "mv_min_confidence": "75",
}


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _load_bundle_job(path: Path, key: str | None = None) -> dict:
    """The bundle's only job, or the job under `key` (the root bundle has two:
    gso-optimization-runner and genie-one-eval-runner)."""
    yaml = pytest.importorskip("yaml")
    doc = yaml.safe_load(path.read_text())
    jobs = doc["resources"]["jobs"]
    if key is not None:
        return jobs[key]
    (job,) = jobs.values()
    return job


_ROOT_GSO_JOB = "gso-optimization-runner"
_ROOT_G1E_JOB = "genie-one-eval-runner"


def _launcher_run_now_params() -> dict:
    """The job_parameters map the launcher emits when the caller omits every
    optional knob — i.e. the launcher's declared-parameter surface at its
    defaults."""
    from unittest.mock import MagicMock

    from genie_space_optimizer.backend.job_launcher import submit_optimization

    ws = MagicMock()
    ws.jobs.run_now.return_value = MagicMock(run_id=1)
    submit_optimization(
        ws, job_id=1, run_id="r", space_id="s", domain="d", catalog="c", schema="x",
    )
    return dict(ws.jobs.run_now.call_args.kwargs["job_parameters"])


def test_four_way_declared_param_sets_stay_in_lockstep():
    """Extends the two-way gso_job<->package pin to all four mirrors (MV-D5):
    root databricks.yml, the package bundle, gso_job.JOB_PARAMETERS, and the
    job_launcher run_now map. Sanctioned exceptions kept explicit: ``llm_model``
    and ``genie_llm_route`` are the Workbench-only extras (both absent from the
    package bundle) and ``benchmark_repair_max_tries`` is declared by every job
    but intentionally left to its job default in the launcher's run_now map."""
    from scripts.deploy_lib.gso_job import JOB_PARAMETERS

    repo_root = _repo_root()
    root_params = {p["name"] for p in _load_bundle_job(repo_root / "databricks.yml", _ROOT_GSO_JOB)["parameters"]}
    pkg_params = {
        p["name"]
        for p in _load_bundle_job(
            repo_root / "packages" / "genie-space-optimizer" / "databricks.yml"
        )["parameters"]
    }
    gso_params = set(JOB_PARAMETERS)
    launcher_params = set(_launcher_run_now_params())

    # gso_job.JOB_PARAMETERS and root databricks.yml declare the identical set
    # (both carry the Workbench-only llm_model).
    assert gso_params == root_params
    # Package bundle omits the two Workbench-only extras (llm_model, genie_llm_route).
    assert root_params - pkg_params == {"llm_model", "genie_llm_route"}
    assert pkg_params - root_params == set()
    # The launcher overrides every declared param except benchmark_repair_max_tries.
    assert root_params - launcher_params == {"benchmark_repair_max_tries"}
    assert launcher_params - root_params == set()


def test_mv_params_declared_in_all_four_mirrors_with_identical_defaults():
    """Each MV parameter is declared with the SAME default in all four mirrors,
    so MV-D5 drift (a differing default, or a missing mirror) fails a test."""
    from scripts.deploy_lib.gso_job import JOB_PARAMETERS

    repo_root = _repo_root()
    root_params = {
        p["name"]: p["default"] for p in _load_bundle_job(repo_root / "databricks.yml", _ROOT_GSO_JOB)["parameters"]
    }
    pkg_params = {
        p["name"]: p["default"]
        for p in _load_bundle_job(
            repo_root / "packages" / "genie-space-optimizer" / "databricks.yml"
        )["parameters"]
    }
    launcher_params = _launcher_run_now_params()

    for name, default in _MV_JOB_PARAM_DEFAULTS.items():
        assert root_params.get(name) == default, f"root databricks.yml: {name}"
        assert pkg_params.get(name) == default, f"package bundle: {name}"
        assert JOB_PARAMETERS.get(name) == default, f"gso_job.JOB_PARAMETERS: {name}"
        # The launcher passes the caller default, which equals the job default.
        assert launcher_params.get(name) == default, f"job_launcher run_now: {name}"


def test_mv_params_wired_into_optimize_base_parameters_across_mirrors():
    """The failure mode Prompt 8 exists to close: a parameter declared in the
    job's parameters block but omitted from the optimize task's base_parameters
    never reaches the run_optimize.py widget, and nothing fails. Pin all three
    definition sites that carry per-task base_parameters for the optimize task —
    root databricks.yml, the package bundle, and gso_job.py's base_param_keys."""
    from scripts.deploy_lib.gso_job import TASKS

    repo_root = _repo_root()
    root_opt = {
        t["task_key"]: t for t in _load_bundle_job(repo_root / "databricks.yml", _ROOT_GSO_JOB)["tasks"]
    }["optimize"]["notebook_task"]["base_parameters"]
    pkg_opt = {
        t["task_key"]: t
        for t in _load_bundle_job(
            repo_root / "packages" / "genie-space-optimizer" / "databricks.yml"
        )["tasks"]
    }["optimize"]["notebook_task"]["base_parameters"]
    (gso_optimize_keys,) = [bp for key, _stem, _dep, bp in TASKS if key == "optimize"]
    gso_opt = set(gso_optimize_keys)

    for name in _MV_JOB_PARAM_DEFAULTS:
        template = f"{{{{job.parameters.{name}}}}}"
        assert root_opt.get(name) == template, f"root databricks.yml optimize: {name}"
        assert pkg_opt.get(name) == template, f"package bundle optimize: {name}"
        assert name in gso_opt, f"gso_job.py optimize base_param_keys: {name}"


def test_upload_job_notebooks_uploads_all_four_task_notebooks(tmp_path):
    """Exercise the TASKS upload loop end-to-end. Guards against the 4-tuple
    arity regression: upload_job_notebooks must iterate every TASKS entry and
    import exactly the 4 v2 entrypoints (this loop is what the install.py path
    runs before creating the job)."""
    jobs_dir = tmp_path / "packages" / "genie-space-optimizer" / "src" / "genie_space_optimizer" / "jobs"
    jobs_dir.mkdir(parents=True)
    expected_stems = [notebook_stem for _key, notebook_stem, _dep, _bp in TASKS]
    for stem in expected_stems:
        (jobs_dir / f"{stem}.py").write_text(f"# {stem}\n")

    cfg = InstallConfig(
        app_name="genie-workbench",
        catalog="main",
        warehouse_id="wh",
        repo_root=str(tmp_path),
    )
    w = FakeWorkspaceClient()

    notebooks_path = upload_job_notebooks(w, cfg, "me@example.com")

    assert notebooks_path.endswith("/genie-workbench/gso/jobs")
    import_paths = [
        body["path"]
        for method, path, body in w.api_client.calls
        if method == "POST" and path == "/api/2.0/workspace/import"
    ]
    # Every task notebook imported, in DAG order, with no arity error.
    assert [p.rsplit("/", 1)[-1] for p in import_paths] == expected_stems
    assert expected_stems == [
        "run_intake_and_snapshot",
        "run_benchmark_qc_and_repair",
        "run_optimize",
        "run_publish_and_audit",
    ]


def test_gso_job_settings_tag_with_actual_app_name():
    cfg = InstallConfig(
        app_name="genie-workbench-dh2",
        catalog="main",
        warehouse_id="wh",
        repo_root="/tmp",
    )
    settings = build_job_settings(
        cfg,
        "/Workspace/Users/me/.genie-workbench-deploy/genie-workbench-dh2/gso/jobs",
        "/Volumes/main/genie_space_optimizer/app_artifacts/genie_space_optimizer-0.0.0-py3-none-any.whl",
        "/Volumes/main/genie_space_optimizer/app_artifacts/genie_space_optimizer-requirements-job.txt",
    )

    assert settings["tags"]["app"] == "genie-workbench-dh2"
    assert settings["tags"]["managed-by"] == "notebook-installer"
    assert settings["name"] == "genie-workbench-dh2-gso-optimization-job"


def test_genie_space_grant_patches_can_manage_without_replacing_acl():
    cfg = InstallConfig(
        app_name="genie-workbench",
        catalog="main",
        warehouse_id="wh",
        repo_root="/tmp",
        grant_genie_spaces=True,
    )
    w = FakeWorkspaceClient(
        {
            ("GET", "/api/2.0/genie/spaces"): {
                "spaces": [{"space_id": "space-1"}]
            }
        }
    )

    assert optionally_grant_genie_spaces(w, cfg, "sp-client-id") == 1

    grant_call = w.api_client.calls[1]
    assert grant_call == (
        "PATCH",
        "/api/2.0/permissions/genie/space-1",
        {
            "access_control_list": [
                {
                    "service_principal_name": "sp-client-id",
                    "permission_level": "CAN_MANAGE",
                }
            ]
        },
    )
    assert all(call[0] != "PUT" for call in w.api_client.calls)


def test_genie_space_grants_count_successes_and_skip_failures():
    cfg = InstallConfig(
        app_name="genie-workbench",
        catalog="main",
        warehouse_id="wh",
        repo_root="/tmp",
        grant_genie_spaces=True,
    )
    w = FakeWorkspaceClient(
        {
            ("GET", "/api/2.0/genie/spaces"): {
                "spaces": [{"space_id": "space-ok"}, {"space_id": "space-fail"}]
            },
            ("PATCH", "/api/2.0/permissions/genie/space-fail"): RuntimeError("denied"),
        }
    )

    assert optionally_grant_genie_spaces(w, cfg, "sp-client-id") == 1


def test_find_existing_job_scopes_reuse_to_current_notebook_app():
    cfg = InstallConfig(
        app_name="genie-workbench-dh2",
        catalog="main",
        warehouse_id="wh",
        repo_root="/tmp",
    )
    settings = build_job_settings(
        cfg, "/Workspace/Users/me/gso/jobs", "/Volumes/main/schema/wheel.whl", "/Volumes/main/schema/req.txt"
    )
    w = FakeWorkspaceClient(
        {
            ("GET", "/api/2.1/jobs/list?limit=100&expand_tasks=false"): {
                "jobs": [
                    {
                        "job_id": 100,
                        "settings": {
                            "name": "gso-optimization-job",
                            "tags": {
                                "app": "genie-workbench",
                                "managed-by": "notebook-installer",
                                "pattern": "persistent-dag",
                            },
                        },
                    },
                    {
                        "job_id": 101,
                        "settings": {
                            "name": "gso-optimization-job",
                            "tags": {
                                "app": "genie-workbench-dh2",
                                "managed-by": "databricks-bundle",
                                "pattern": "persistent-dag",
                            },
                        },
                    },
                    {
                        "job_id": 102,
                        "settings": {
                            "name": settings["name"],
                            "tags": settings["tags"],
                        },
                    },
                ]
            }
        }
    )

    assert find_existing_job(w, settings) == 102


def test_find_existing_job_prefers_prefixed_name_over_legacy_same_app_job():
    cfg = InstallConfig(
        app_name="genie-workbench-dh2",
        catalog="main",
        warehouse_id="wh",
        repo_root="/tmp",
    )
    settings = build_job_settings(
        cfg, "/Workspace/Users/me/gso/jobs", "/Volumes/main/schema/wheel.whl", "/Volumes/main/schema/req.txt"
    )
    w = FakeWorkspaceClient(
        {
            ("GET", "/api/2.1/jobs/list?limit=100&expand_tasks=false"): {
                "jobs": [
                    {
                        "job_id": 101,
                        "settings": {
                            "name": "gso-optimization-job",
                            "tags": settings["tags"],
                        },
                    },
                    {
                        "job_id": 102,
                        "settings": {
                            "name": settings["name"],
                            "tags": settings["tags"],
                        },
                    },
                ]
            }
        }
    )

    assert find_existing_job(w, settings) == 102


def test_find_existing_job_reuses_legacy_same_app_job_for_rename():
    cfg = InstallConfig(
        app_name="genie-workbench-dh2",
        catalog="main",
        warehouse_id="wh",
        repo_root="/tmp",
    )
    settings = build_job_settings(
        cfg, "/Workspace/Users/me/gso/jobs", "/Volumes/main/schema/wheel.whl", "/Volumes/main/schema/req.txt"
    )
    w = FakeWorkspaceClient(
        {
            ("GET", "/api/2.1/jobs/list?limit=100&expand_tasks=false"): {
                "jobs": [
                    {
                        "job_id": 101,
                        "settings": {
                            "name": "gso-optimization-job",
                            "tags": settings["tags"],
                        },
                    }
                ]
            }
        }
    )

    assert find_existing_job(w, settings) == 101


def test_find_existing_job_paginates_to_matching_job():
    cfg = InstallConfig(
        app_name="genie-workbench",
        catalog="main",
        warehouse_id="wh",
        repo_root="/tmp",
    )
    settings = build_job_settings(
        cfg, "/Workspace/Users/me/gso/jobs", "/Volumes/main/schema/wheel.whl", "/Volumes/main/schema/req.txt"
    )
    w = FakeWorkspaceClient(
        {
            ("GET", "/api/2.1/jobs/list?limit=100&expand_tasks=false"): {
                "jobs": [
                    {
                        "job_id": 100,
                        "settings": {
                            "name": "gso-optimization-job",
                            "tags": {
                                "app": "other-app",
                                "managed-by": "notebook-installer",
                                "pattern": "persistent-dag",
                            },
                        },
                    }
                ],
                "next_page_token": "page 2",
            },
            ("GET", "/api/2.1/jobs/list?limit=100&expand_tasks=false&page_token=page%202"): {
                "jobs": [
                    {
                        "job_id": 200,
                        "settings": {
                            "name": settings["name"],
                            "tags": settings["tags"],
                        },
                    }
                ]
            },
        }
    )

    assert find_existing_job(w, settings) == 200


def test_upsert_job_creates_when_same_name_job_is_not_current_app():
    cfg = InstallConfig(
        app_name="genie-workbench-dh2",
        catalog="main",
        warehouse_id="wh",
        repo_root="/tmp",
    )
    settings = build_job_settings(
        cfg, "/Workspace/Users/me/gso/jobs", "/Volumes/main/schema/wheel.whl", "/Volumes/main/schema/req.txt"
    )
    w = FakeWorkspaceClient(
        {
            ("GET", "/api/2.1/jobs/list?limit=100&expand_tasks=false"): {
                "jobs": [
                    {
                        "job_id": 100,
                        "settings": {
                            "name": settings["name"],
                            "tags": {
                                "app": "genie-workbench",
                                "managed-by": "notebook-installer",
                                "pattern": "persistent-dag",
                            },
                        },
                    }
                ]
            },
            ("POST", "/api/2.1/jobs/create"): {"job_id": 300},
        }
    )

    assert upsert_job(w, settings) == 300
    assert not any(call[1] == "/api/2.1/jobs/reset" for call in w.api_client.calls)


_RUN_AS_REFUSAL = PermissionError(
    "Cannot bind the service principal provided in 'run_as' field (app-sp). "
    "The caller must have 'servicePrincipal.user' role on it."
)


def _ensure_gso_job_with(monkeypatch, responses, *, existing_job_id=None):
    monkeypatch.setattr(gso_job, "upload_job_notebooks", lambda w, cfg, user: "/Workspace/Users/me/gso/jobs")
    monkeypatch.setattr(gso_job, "upload_gso_wheel", lambda w, cfg: "/Volumes/main/schema/wheel.whl")
    monkeypatch.setattr(gso_job, "upload_gso_requirements", lambda w, cfg, wheel: "/Volumes/main/schema/req.txt")
    monkeypatch.setattr(gso_job, "find_existing_job", lambda w, settings: existing_job_id)
    w = FakeWorkspaceClient(responses)
    cfg = InstallConfig(app_name="genie-workbench", catalog="main", warehouse_id="wh", repo_root="/tmp")
    return w, ensure_gso_job(w, cfg, "app-sp", "me@example.com")


def _job_bodies(w, path):
    return [body for method, call_path, body in w.api_client.calls if call_path == path]


def test_ensure_gso_job_binds_run_as_to_the_app_sp_when_allowed(monkeypatch):
    w, info = _ensure_gso_job_with(monkeypatch, {("POST", "/api/2.1/jobs/create"): {"job_id": 7}})

    assert info.job_id == 7
    assert info.run_as_bound is True
    assert [body["run_as"] for body in _job_bodies(w, "/api/2.1/jobs/create")] == [
        {"service_principal_name": "app-sp"}
    ]


def test_ensure_gso_job_creates_without_run_as_when_the_role_is_missing(monkeypatch):
    w, info = _ensure_gso_job_with(
        monkeypatch, {("POST", "/api/2.1/jobs/create"): [_RUN_AS_REFUSAL, {"job_id": 7}]}
    )

    creates = _job_bodies(w, "/api/2.1/jobs/create")
    assert info.job_id == 7
    assert info.run_as_bound is False
    assert len(creates) == 2
    assert "run_as" not in creates[1]
    assert _job_bodies(w, "/api/2.0/permissions/jobs/7")


def test_ensure_gso_job_resets_without_run_as_when_the_role_is_missing(monkeypatch):
    w, info = _ensure_gso_job_with(
        monkeypatch, {("POST", "/api/2.1/jobs/reset"): [_RUN_AS_REFUSAL, {}]}, existing_job_id=100
    )

    resets = _job_bodies(w, "/api/2.1/jobs/reset")
    assert info.job_id == 100
    assert info.run_as_bound is False
    assert len(resets) == 2
    assert "run_as" not in resets[1]["new_settings"]


def test_ensure_gso_job_propagates_other_errors_without_retry(monkeypatch):
    with pytest.raises(PermissionError, match="CAN_MANAGE"):
        _ensure_gso_job_with(
            monkeypatch,
            {("POST", "/api/2.1/jobs/create"): [PermissionError("User lacks CAN_MANAGE"), {"job_id": 7}]},
        )


def test_bundle_and_deploy_script_never_bind_job_run_as():
    root = Path(__file__).resolve().parents[2]
    bundle = (root / "databricks.yml").read_text()
    deploy = (root / "scripts" / "deploy.sh").read_text()

    assert "gso_run_as_principal" not in bundle
    assert "gso_run_as_principal" not in deploy
    assert "run_as:" not in bundle


def test_require_successful_deployment_raises_on_failed_state():
    app = {"pending_deployment": {"status": {"state": "FAILED"}}}

    with pytest.raises(RuntimeError, match="genie-workbench.*FAILED"):
        require_successful_deployment("genie-workbench", app)


def test_require_successful_deployment_returns_successful_deployment():
    deployment = {"status": {"state": "SUCCEEDED"}, "deployment_id": "dep-1"}
    assert require_successful_deployment(
        "genie-workbench",
        {"active_deployment": deployment},
    ) == deployment


def test_wait_for_deployment_ignores_old_active_deployment(monkeypatch):
    monkeypatch.setattr("scripts.deploy_lib.apps.time.sleep", lambda _seconds: None)
    w = FakeWorkspaceClient(
        {
            ("GET", "/api/2.0/apps/genie-workbench"): [
                {"active_deployment": {"deployment_id": "old", "status": {"state": "SUCCEEDED"}}},
                {
                    "pending_deployment": {"deployment_id": "new", "status": {"state": "RUNNING"}},
                    "active_deployment": {"deployment_id": "old", "status": {"state": "SUCCEEDED"}},
                },
                {"active_deployment": {"deployment_id": "new", "status": {"state": "SUCCEEDED"}}},
            ]
        }
    )

    app = wait_for_deployment(
        w,
        "genie-workbench",
        submitted_deployment={"deployment_id": "new"},
        timeout_seconds=1,
        poll_seconds=0,
    )

    assert app["pending_deployment"]["deployment_id"] == "new"
    assert app["pending_deployment"]["status"]["state"] == "SUCCEEDED"


def test_wait_for_deployment_polls_submitted_deployment_by_id(monkeypatch):
    monkeypatch.setattr("scripts.deploy_lib.apps.time.sleep", lambda _seconds: None)
    w = FakeWorkspaceClient(
        {
            ("GET", "/api/2.0/apps/genie-workbench"): [
                {"active_deployment": {"deployment_id": "old", "status": {"state": "SUCCEEDED"}}},
                {"active_deployment": {"deployment_id": "old", "status": {"state": "SUCCEEDED"}}},
            ],
            ("GET", "/api/2.0/apps/genie-workbench/deployments/new"): [
                {"deployment_id": "new", "status": {"state": "IN_PROGRESS"}},
                {"deployment_id": "new", "status": {"state": "SUCCEEDED"}},
            ],
        }
    )

    app = wait_for_deployment(
        w,
        "genie-workbench",
        submitted_deployment={"deployment_id": "new"},
        timeout_seconds=1,
        poll_seconds=0,
    )

    assert app["pending_deployment"]["deployment_id"] == "new"
    assert app["pending_deployment"]["status"]["state"] == "SUCCEEDED"


def test_wait_for_deployment_without_token_waits_for_new_pending(monkeypatch):
    monkeypatch.setattr("scripts.deploy_lib.apps.time.sleep", lambda _seconds: None)
    w = FakeWorkspaceClient(
        {
            ("GET", "/api/2.0/apps/genie-workbench"): [
                {"active_deployment": {"deployment_id": "old", "status": {"state": "SUCCEEDED"}}},
                {
                    "pending_deployment": {"deployment_id": "new", "status": {"state": "RUNNING"}},
                    "active_deployment": {"deployment_id": "old", "status": {"state": "SUCCEEDED"}},
                },
                {"active_deployment": {"deployment_id": "new", "status": {"state": "SUCCEEDED"}}},
            ]
        }
    )

    app = wait_for_deployment(
        w,
        "genie-workbench",
        submitted_deployment={},
        timeout_seconds=1,
        poll_seconds=0,
    )

    assert app["pending_deployment"]["deployment_id"] == "new"
    assert app["pending_deployment"]["status"]["state"] == "SUCCEEDED"


def test_wait_for_deployment_accepts_changed_active_when_submitted_token_differs(monkeypatch):
    monkeypatch.setattr("scripts.deploy_lib.apps.time.sleep", lambda _seconds: None)
    w = FakeWorkspaceClient(
        {
            ("GET", "/api/2.0/apps/genie-workbench"): [
                {"active_deployment": {"deployment_id": "old", "status": {"state": "SUCCEEDED"}}},
                {"active_deployment": {"deployment_id": "new", "status": {"state": "SUCCEEDED"}}},
            ]
        }
    )

    app = wait_for_deployment(
        w,
        "genie-workbench",
        submitted_deployment={"deployment_id": "post-response-token"},
        baseline_active_token="old",
        timeout_seconds=1,
        poll_seconds=0,
    )

    assert app["pending_deployment"]["deployment_id"] == "new"
    assert app["pending_deployment"]["status"]["state"] == "SUCCEEDED"


def test_wait_for_deployment_accepts_changed_active_without_deployment_token(monkeypatch):
    monkeypatch.setattr("scripts.deploy_lib.apps.time.sleep", lambda _seconds: None)
    w = FakeWorkspaceClient(
        {
            ("GET", "/api/2.0/apps/genie-workbench"): [
                {"active_deployment": {"status": {"state": "SUCCEEDED"}, "create_time": "old"}},
                {"active_deployment": {"status": {"state": "SUCCEEDED"}, "create_time": "new"}},
            ]
        }
    )

    app = wait_for_deployment(
        w,
        "genie-workbench",
        submitted_deployment={"deployment_id": "post-response-token"},
        baseline_active_fingerprint='{"create_time": "old", "status": {"state": "SUCCEEDED"}}',
        timeout_seconds=1,
        poll_seconds=0,
    )

    assert app["pending_deployment"]["create_time"] == "new"
    assert app["pending_deployment"]["status"]["state"] == "SUCCEEDED"


def test_wait_for_deployment_selects_failed_submitted_deployment(monkeypatch):
    monkeypatch.setattr("scripts.deploy_lib.apps.time.sleep", lambda _seconds: None)
    w = FakeWorkspaceClient(
        {
            ("GET", "/api/2.0/apps/genie-workbench"): {
                "pending_deployment": {"deployment_id": "new", "status": {"state": "FAILED"}},
                "active_deployment": {"deployment_id": "old", "status": {"state": "SUCCEEDED"}},
            }
        }
    )

    app = wait_for_deployment(
        w,
        "genie-workbench",
        submitted_deployment={"deployment_id": "new"},
        timeout_seconds=1,
        poll_seconds=0,
    )

    with pytest.raises(RuntimeError, match="genie-workbench.*FAILED"):
        require_successful_deployment("genie-workbench", app)


def test_uc_update_grants_uses_permissions_api():
    w = FakeWorkspaceClient()
    update_grants(
        w,
        securable_type="schema",
        full_name="main.genie_space_optimizer",
        principal="sp-id",
        add=["USE_SCHEMA"],
    )
    assert w.api_client.calls == [
        (
            "PATCH",
            "/api/2.1/unity-catalog/permissions/schema/main.genie_space_optimizer",
            {"changes": [{"principal": "sp-id", "add": ["USE_SCHEMA"]}]},
        )
    ]


_SQL_OK = {("POST", "/api/2.0/sql/statements"): {"status": {"state": "SUCCEEDED"}}}


def test_vc_observe_statements_render_every_control_table():
    statements = [stmt for _, stmt in vc_observe_statements("main", "gso")]
    rendered = "\n".join(statements)
    assert "${" not in rendered
    assert not any(line.lstrip().startswith("--") for line in rendered.splitlines())
    for name in (
        "genie_space_versions",
        "genie_space_registry",
        "genie_ops_coordination",
        "genie_space_operations",
        "genie_space_version_tags",
    ):
        assert f"CREATE TABLE IF NOT EXISTS main.gso.{name}" in rendered
    assert "CREATE VOLUME IF NOT EXISTS main.gso.vc_snapshots" in rendered


def test_vc_observe_ddl_matches_standalone_provisioner():
    # The notebook/CLI installers and the manual provisioner must create the same objects.
    import importlib.util

    path = Path(__file__).resolve().parents[2] / "scripts/version_control/provision_observe_nonprod.py"
    spec = importlib.util.spec_from_file_location("provision_observe_nonprod", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert VC_OBSERVE_DDL_FILES == module._OBSERVE_DDL


def test_ensure_vc_tables_executes_every_statement_on_the_warehouse():
    w = FakeWorkspaceClient(dict(_SQL_OK))
    ensure_vc_tables(w, "main", "gso", "wh")
    expected = [stmt for _, stmt in vc_observe_statements("main", "gso")]
    assert [(m, p, b["warehouse_id"]) for m, p, b in w.api_client.calls] == [
        ("POST", "/api/2.0/sql/statements", "wh")
    ] * len(expected)
    assert [b["statement"] for _, _, b in w.api_client.calls] == expected


def test_ensure_vc_tables_names_the_failing_ddl_file():
    w = FakeWorkspaceClient({
        ("POST", "/api/2.0/sql/statements"): {
            "status": {"state": "FAILED", "error": {"message": "no CREATE TABLE"}}
        }
    })
    with pytest.raises(RuntimeError, match="01-versions.sql.*no CREATE TABLE"):
        ensure_vc_tables(w, "main", "gso", "wh")


def test_lakebase_get_database_resource_reads_first_database_name():
    w = FakeWorkspaceClient(
        {
            (
                "GET",
                "/api/2.0/postgres/projects/lb/branches/production/databases",
            ): {
                "databases": [
                    {"name": "projects/lb/branches/production/databases/databricks_postgres"}
                ]
            }
        }
    )
    assert (
        get_database_resource(w, "lb")
        == "projects/lb/branches/production/databases/databricks_postgres"
    )


def test_lakebase_existing_mode_requires_existing_project():
    w = FakeWorkspaceClient()
    w.postgres = FakePostgres(project_exists=False)
    cfg = InstallConfig(
        app_name="genie-workbench",
        catalog="main",
        warehouse_id="wh",
        repo_root="/tmp",
        lakebase_mode="existing",
        lakebase_instance="missing-lakebase",
    )

    with pytest.raises(RuntimeError, match="missing-lakebase.*does not exist"):
        ensure_lakebase(w, cfg, "sp-client-id")

    assert w.postgres.created_projects == []


def test_lakebase_create_mode_creates_missing_project():
    w = FakeWorkspaceClient(
        {
            (
                "GET",
                "/api/2.0/postgres/projects/new-lakebase/branches/production/databases",
            ): {
                "databases": [
                    {"name": "projects/new-lakebase/branches/production/databases/databricks_postgres"}
                ]
            }
        }
    )
    w.config = type("Config", (), {"client_id": None})()
    w.postgres = FakePostgres(project_exists=False)
    cfg = InstallConfig(
        app_name="genie-workbench",
        catalog="main",
        warehouse_id="wh",
        repo_root="/tmp",
        lakebase_mode="create",
        lakebase_instance="new-lakebase",
    )

    lakebase = ensure_lakebase(w, cfg, "sp-client-id")

    assert w.postgres.created_projects == ["new-lakebase"]
    assert w.postgres.purged_projects == []
    assert lakebase.database_resource == "projects/new-lakebase/branches/production/databases/databricks_postgres"


def _databases_response():
    return {
        (
            "GET",
            "/api/2.0/postgres/projects/new-lakebase/branches/production/databases",
        ): {
            "databases": [
                {"name": "projects/new-lakebase/branches/production/databases/databricks_postgres"}
            ]
        }
    }


def test_lakebase_create_mode_purges_soft_deleted_name_reservation():
    # Reported failure: get_project 404s, but the name is still reserved by a
    # soft-deleted project that surfaces via list_projects(show_deleted=True).
    w = FakeWorkspaceClient(_databases_response())
    w.config = type("Config", (), {"client_id": None})()
    w.postgres = FakePostgres(project_exists=False, reserved_soft_deleted=["new-lakebase"])
    cfg = InstallConfig(
        app_name="genie-workbench",
        catalog="main",
        warehouse_id="wh",
        repo_root="/tmp",
        lakebase_mode="create",
        lakebase_instance="new-lakebase",
    )

    lakebase = ensure_lakebase(w, cfg, "sp-client-id")

    assert w.postgres.purged_projects == [("projects/new-lakebase", True)]
    assert w.postgres.created_projects == ["new-lakebase"]
    assert lakebase.database_resource == "projects/new-lakebase/branches/production/databases/databricks_postgres"


def test_lakebase_create_mode_purges_project_reported_soft_deleted_by_get():
    # get_project returns a soft-deleted project as if live (delete_time set);
    # create mode must purge and recreate it rather than treat it as usable.
    w = FakeWorkspaceClient(_databases_response())
    w.config = type("Config", (), {"client_id": None})()
    w.postgres = FakePostgres(project_exists=True, soft_deleted=True)
    cfg = InstallConfig(
        app_name="genie-workbench",
        catalog="main",
        warehouse_id="wh",
        repo_root="/tmp",
        lakebase_mode="create",
        lakebase_instance="new-lakebase",
    )

    lakebase = ensure_lakebase(w, cfg, "sp-client-id")

    assert w.postgres.purged_projects == [("projects/new-lakebase", True)]
    assert w.postgres.created_projects == ["new-lakebase"]
    assert lakebase.database_resource == "projects/new-lakebase/branches/production/databases/databricks_postgres"


def test_lakebase_existing_mode_rejects_soft_deleted_project():
    w = FakeWorkspaceClient()
    w.postgres = FakePostgres(project_exists=True, soft_deleted=True)
    cfg = InstallConfig(
        app_name="genie-workbench",
        catalog="main",
        warehouse_id="wh",
        repo_root="/tmp",
        lakebase_mode="existing",
        lakebase_instance="stale-lakebase",
    )

    with pytest.raises(RuntimeError, match="stale-lakebase.*soft-deleted"):
        ensure_lakebase(w, cfg, "sp-client-id")

    assert w.postgres.created_projects == []
    assert w.postgres.purged_projects == []


def test_genie_llm_route_declared_gateway_across_workbench_mirrors():
    """AI Gateway (spec §4): genie_llm_route is a second Workbench-only
    extra, declared "gateway" in root databricks.yml (through the
    genie_llm_route bundle variable deploy.sh sets, like llm_model) and
    gso_job.JOB_PARAMETERS; intentionally absent from the package bundle. The
    launcher sends the app's own GENIE_LLM_ROUTE instead of a pinned value
    (test_submit_optimization_route_follows_app_env)."""
    yaml = pytest.importorskip("yaml")
    from scripts.deploy_lib.gso_job import JOB_PARAMETERS

    repo_root = _repo_root()
    root_params = {
        p["name"]: p["default"] for p in _load_bundle_job(repo_root / "databricks.yml", _ROOT_GSO_JOB)["parameters"]
    }
    root_vars = yaml.safe_load((repo_root / "databricks.yml").read_text())["variables"]
    pkg_params = {
        p["name"]
        for p in _load_bundle_job(
            repo_root / "packages" / "genie-space-optimizer" / "databricks.yml"
        )["parameters"]
    }

    assert root_params.get("genie_llm_route") == "${var.genie_llm_route}"
    assert root_vars["genie_llm_route"]["default"] == "gateway"
    assert JOB_PARAMETERS.get("genie_llm_route") == "gateway"
    assert "genie_llm_route" in _launcher_run_now_params()
    assert "genie_llm_route" not in pkg_params  # package bundle omits it, like llm_model


def test_genie_llm_route_reaches_every_task_base_parameters():
    """Like llm_model, the route param rides into every task's base_parameters in
    both Workbench job definitions (root databricks.yml + gso_job.TASKS)."""
    from scripts.deploy_lib.gso_job import TASKS

    repo_root = _repo_root()
    root_tasks = _load_bundle_job(repo_root / "databricks.yml", _ROOT_GSO_JOB)["tasks"]
    for t in root_tasks:
        bp = t["notebook_task"]["base_parameters"]
        assert bp.get("genie_llm_route") == "{{job.parameters.genie_llm_route}}", t["task_key"]
    for _key, _stem, _dep, base_param_keys in TASKS:
        assert "genie_llm_route" in base_param_keys, _key


# ---------------------------------------------------------------------------
# Genie One Eval job setup.
# The job-parameter contract (package/job_params.yaml 1.3): these keys, these
# defaults, in this order; then the three optional keys and clear_history.
# ---------------------------------------------------------------------------
_G1E_PARAMS = {
    "run_id": "",
    "catalog": "",
    "schema": "genie_one_eval",
    "question_set_ref": "",
    "repeats": "2",
    "concurrency": "4",
    "warehouse_id": "",
    "llm_endpoint": "",
    "experiment_folder": "",
    "clear_history": "true",
}
_G1E_TASKS = ["prepare", "ask", "grade", "publish"]


def _g1e_installer_settings(app_name="genie-workbench"):
    cfg = InstallConfig(app_name=app_name, catalog="main", warehouse_id="wh", repo_root="/tmp")
    return g1e_job.build_job_settings(
        cfg,
        "/Workspace/Users/me/g1e/jobs",
        "/Volumes/main/genie_space_optimizer/app_artifacts/genie_one_eval-0.0.0-py3-none-any.whl",
        "/Volumes/main/genie_space_optimizer/app_artifacts/genie_one_eval-requirements-job.txt",
        auto_optimize_wheel_path=(
            "/Volumes/main/genie_space_optimizer/app_artifacts/genie_space_optimizer-0.0.0-py3-none-any.whl"
        ),
        auto_optimize_requirements_path=(
            "/Volumes/main/genie_space_optimizer/app_artifacts/genie_space_optimizer-requirements-job.txt"
        ),
    )


def test_wi_m1_10_bundle_declares_the_g1e_job_per_contract():
    job = _load_bundle_job(_repo_root() / "databricks.yml", _ROOT_G1E_JOB)

    assert job["name"] == "genie-one-eval-runner"
    assert {p["name"]: p["default"] for p in job["parameters"]} == _G1E_PARAMS
    assert [p["name"] for p in job["parameters"]] == list(_G1E_PARAMS)
    assert [t["task_key"] for t in job["tasks"]] == _G1E_TASKS
    assert [t.get("depends_on", [{}])[0].get("task_key") for t in job["tasks"]] == [None, *_G1E_TASKS[:-1]]
    for task in job["tasks"]:
        assert task["notebook_task"]["notebook_path"] == (
            f"./packages/genie-one-eval/src/genie_one_eval/jobs/run_{task['task_key']}.py"
        )
        assert task["notebook_task"]["base_parameters"] == {
            key: f"{{{{job.parameters.{key}}}}}" for key in _G1E_PARAMS
        }
    (env,) = job["environments"]
    assert env["spec"]["environment_version"] == "4"
    assert env["spec"]["dependencies"] == [
        "-r ./packages/genie-one-eval/requirements-job.txt",
        "-r ./packages/genie-space-optimizer/requirements-job.txt",
        ".build/genie_one_eval-0.0.0-py3-none-any.whl",
        ".build/genie_space_optimizer-0.0.0-py3-none-any.whl",
    ]
    assert job["tags"]["component"] == "genie-one-eval"
    assert job["tags"]["pattern"] == "g1e-linear-dag"
    assert "run_as" not in job


def test_wi_m1_10_g1e_job_tags_avoid_every_cleanup_pattern():
    """deploy.sh deletes jobs tagged pattern=persistent-dag (legacy cleanup),
    pattern=deployment-job or managed-by=backend-job-launcher (--destroy). The
    Genie One Eval job must match none of them, on either install path."""
    bundle_tags = _load_bundle_job(_repo_root() / "databricks.yml", _ROOT_G1E_JOB)["tags"]
    installer_tags = _g1e_installer_settings()["tags"]
    deploy_sh = (_repo_root() / "scripts" / "deploy.sh").read_text()

    for pattern in ("persistent-dag", "deployment-job"):
        assert f"tags.get('pattern') == '{pattern}'" in deploy_sh
    assert "tags.get('managed-by') == 'backend-job-launcher'" in deploy_sh
    for tags in (bundle_tags, installer_tags):
        assert tags["pattern"] not in {"persistent-dag", "deployment-job"}
        assert tags["managed-by"] != "backend-job-launcher"


def test_wi_m1_10_deploy_sh_resolves_and_patches_the_g1e_job_id():
    deploy_sh = (_repo_root() / "scripts" / "deploy.sh").read_text()

    assert "print(s['resources']['jobs']['genie-one-eval-runner']['id'])" in deploy_sh
    assert '[ -n "$G1E_JOB_ID" ] && _APP_YAML_VALUES+=("G1E_JOB_ID=$G1E_JOB_ID")' in deploy_sh
    assert '/api/2.0/permissions/jobs/$G1E_JOB_ID' in deploy_sh


def test_wi_m1_10_wi_m2_33_app_yaml_ships_genie_one_eval_on():
    """The template holds the two placeholders, and the rendered
    defaults are on with no group."""
    import re

    yaml = pytest.importorskip("yaml")
    template = (_repo_root() / "app.yaml").read_text()
    env = {e["name"]: e.get("value") for e in yaml.safe_load(template)["env"]}

    assert env["GENIE_ONE_EVAL_ENABLED"] == "__GENIE_ONE_EVAL_ENABLED__"
    assert env["GENIE_ONE_EVAL_GROUP"] == "__GENIE_ONE_EVAL_GROUP__"
    assert env["G1E_JOB_ID"] == "__G1E_JOB_ID__"
    assert env["G1E_SCHEMA"] == "genie_one_eval"

    defaults = InstallConfig(app_name="a", catalog="c", warehouse_id="w").normalized()
    others = {m[2:-2]: "x" for m in re.findall(r"__[A-Z0-9_]+__", template)}
    rendered = render_text(template, {**others, **g1e_replacements(defaults)})
    rendered_env = {e["name"]: e.get("value") for e in yaml.safe_load(rendered)["env"]}
    assert (rendered_env["GENIE_ONE_EVAL_ENABLED"], rendered_env["GENIE_ONE_EVAL_GROUP"]) == ("true", "")


def test_wi_m1_11_installer_job_settings_match_the_bundle_job():
    """Parity: g1e_job.build_job_settings builds the same job as
    the root bundle, apart from what each path sets for itself (name prefix,
    app/managed-by tags, workspace paths, uploaded artifact paths)."""
    bundle = _load_bundle_job(_repo_root() / "databricks.yml", _ROOT_G1E_JOB)
    settings = _g1e_installer_settings()

    assert settings["name"] == "genie-workbench-genie-one-eval-runner"
    assert settings["description"] == bundle["description"]
    assert settings["max_concurrent_runs"] == bundle["max_concurrent_runs"]
    assert settings["queue"] == bundle["queue"]
    assert settings["parameters"] == bundle["parameters"]
    for key in ("component", "pattern"):
        assert settings["tags"][key] == bundle["tags"][key]
    assert settings["tags"]["app"] == "genie-workbench"
    assert settings["tags"]["managed-by"] == "notebook-installer"

    assert [t["task_key"] for t in settings["tasks"]] == [t["task_key"] for t in bundle["tasks"]]
    for ours, theirs in zip(settings["tasks"], bundle["tasks"]):
        assert ours.get("depends_on") == theirs.get("depends_on"), ours["task_key"]
        assert ours["notebook_task"]["base_parameters"] == theirs["notebook_task"]["base_parameters"]
        assert ours["notebook_task"]["notebook_path"].rsplit("/", 1)[-1] == (
            theirs["notebook_task"]["notebook_path"].rsplit("/", 1)[-1].removesuffix(".py")
        )
        for key in ("environment_key", "timeout_seconds", "max_retries"):
            assert ours[key] == theirs[key], (ours["task_key"], key)

    (ours_env,) = settings["environments"]
    (theirs_env,) = bundle["environments"]
    assert ours_env["environment_key"] == theirs_env["environment_key"]
    assert ours_env["spec"]["environment_version"] == theirs_env["spec"]["environment_version"]
    # Same shape: both locked requirements files, then both wheels at their fixed filenames
    # (the runner and Auto-Optimize; test_genie_one_eval_job_requirements.py compares them entry by entry).
    for deps in (ours_env["spec"]["dependencies"], theirs_env["spec"]["dependencies"]):
        assert len(deps) == 4
        assert all(d.startswith("-r ") and d.endswith("requirements-job.txt") for d in deps[:2])
        assert deps[2].endswith("/genie_one_eval-0.0.0-py3-none-any.whl")
        assert deps[3].endswith("/genie_space_optimizer-0.0.0-py3-none-any.whl")
    assert "run_as" not in settings


def test_wi_m1_11_installer_declares_exactly_the_contract_parameters():
    assert g1e_job.JOB_PARAMETERS == _G1E_PARAMS
    assert [key for key, _stem, _dep in g1e_job.TASKS] == _G1E_TASKS


def test_wi_m1_11_upload_job_notebooks_uploads_all_four_task_notebooks(tmp_path):
    jobs_dir = tmp_path / "packages" / "genie-one-eval" / "src" / "genie_one_eval" / "jobs"
    jobs_dir.mkdir(parents=True)
    for stem in [stem for _key, stem, _dep in g1e_job.TASKS] + ["run_ask_as_group"]:
        (jobs_dir / f"{stem}.py").write_text(f"# {stem}\n")
    cfg = InstallConfig(app_name="genie-workbench", catalog="main", warehouse_id="wh", repo_root=str(tmp_path))
    w = FakeWorkspaceClient()

    notebooks_path = g1e_job.upload_job_notebooks(w, cfg, "me@example.com")

    assert notebooks_path.endswith("/genie-workbench/g1e/jobs")
    import_paths = [
        body["path"]
        for method, path, body in w.api_client.calls
        if method == "POST" and path == "/api/2.0/workspace/import"
    ]
    # Genie One Eval is on by default, so the ask task's run-as-group notebook goes up with the four task notebooks.
    assert [p.rsplit("/", 1)[-1] for p in import_paths] == [
        "run_prepare", "run_ask", "run_grade", "run_publish", "run_ask_as_group"]


def _ensure_g1e_job_with(monkeypatch, responses):
    monkeypatch.setattr(g1e_job, "upload_job_notebooks", lambda w, cfg, user: "/Workspace/Users/me/g1e/jobs")
    monkeypatch.setattr(g1e_job, "upload_g1e_wheel", lambda w, cfg: "/Volumes/main/schema/g1e.whl")
    monkeypatch.setattr(g1e_job, "upload_g1e_requirements", lambda w, cfg, wheel: "/Volumes/main/schema/g1e-req.txt")
    monkeypatch.setattr(
        g1e_job, "upload_auto_optimize_artifacts",
        lambda w, cfg: ("/Volumes/main/schema/gso.whl", "/Volumes/main/schema/gso-req.txt"),
    )
    w = FakeWorkspaceClient(responses)
    cfg = InstallConfig(app_name="genie-workbench", catalog="main", warehouse_id="wh", repo_root="/tmp")
    return w, g1e_job.ensure_g1e_job(w, cfg, "app-sp", "me@example.com")


def test_wi_m1_11_ensure_g1e_job_creates_binds_run_as_and_sets_permissions(monkeypatch):
    w, info = _ensure_g1e_job_with(
        monkeypatch,
        {
            ("GET", "/api/2.1/jobs/list?limit=100&expand_tasks=false"): {"jobs": []},
            ("POST", "/api/2.1/jobs/create"): {"job_id": 11},
        },
    )

    assert info.job_id == 11
    assert info.job_name == "genie-workbench-genie-one-eval-runner"
    assert info.run_as_bound is True
    (create,) = _job_bodies(w, "/api/2.1/jobs/create")
    assert create["run_as"] == {"service_principal_name": "app-sp"}
    (acl,) = _job_bodies(w, "/api/2.0/permissions/jobs/11")
    assert {"service_principal_name": "app-sp", "permission_level": "CAN_MANAGE"} in acl["access_control_list"]


def test_ai_graders_ensure_g1e_job_installs_the_auto_optimize_wheel(monkeypatch):
    """The notebook path: the job ensure_g1e_job creates lists the Auto-Optimize wheel and its locked
    requirements that it uploaded, in the bundle's order (scorers/ai.py imports llm_route)."""
    w, _info = _ensure_g1e_job_with(
        monkeypatch,
        {
            ("GET", "/api/2.1/jobs/list?limit=100&expand_tasks=false"): {"jobs": []},
            ("POST", "/api/2.1/jobs/create"): {"job_id": 11},
        },
    )

    (create,) = _job_bodies(w, "/api/2.1/jobs/create")
    (env,) = create["environments"]
    assert env["spec"]["dependencies"] == [
        "-r /Volumes/main/schema/g1e-req.txt",
        "-r /Volumes/main/schema/gso-req.txt",
        "/Volumes/main/schema/g1e.whl",
        "/Volumes/main/schema/gso.whl",
    ]


def test_ai_graders_upload_auto_optimize_artifacts_builds_and_uploads_the_wheel(monkeypatch):
    """upload_auto_optimize_artifacts builds and uploads the Auto-Optimize wheel (gso_job's
    upload_gso_wheel), then its locked requirements next to it."""
    calls = []

    def fake_wheel(w, cfg):
        calls.append("wheel")
        return "/Volumes/main/genie_space_optimizer/app_artifacts/genie_space_optimizer-0.0.0-py3-none-any.whl"

    def fake_requirements(w, cfg, wheel_path):
        calls.append(("requirements", wheel_path))
        return wheel_path.rsplit("/", 1)[0] + "/genie_space_optimizer-requirements-job.txt"

    monkeypatch.setattr(gso_job, "upload_gso_wheel", fake_wheel)
    monkeypatch.setattr(gso_job, "upload_gso_requirements", fake_requirements)
    cfg = InstallConfig(app_name="genie-workbench", catalog="main", warehouse_id="wh", repo_root="/tmp")

    wheel, requirements = g1e_job.upload_auto_optimize_artifacts(FakeWorkspaceClient(), cfg)

    assert wheel.endswith("/genie_space_optimizer-0.0.0-py3-none-any.whl")
    assert requirements.endswith("/genie_space_optimizer-requirements-job.txt")
    assert calls == ["wheel", ("requirements", wheel)]


def test_wi_m1_11_second_run_updates_the_job_instead_of_duplicating(monkeypatch):
    """The second install finds the first run's job by name and
    tags and resets it; it never creates a second job."""
    settings = _g1e_installer_settings()
    existing = {"job_id": 11, "settings": {"name": settings["name"], "tags": dict(settings["tags"])}}
    w, info = _ensure_g1e_job_with(
        monkeypatch,
        {("GET", "/api/2.1/jobs/list?limit=100&expand_tasks=false"): {"jobs": [existing]}},
    )

    assert info.job_id == 11
    assert _job_bodies(w, "/api/2.1/jobs/create") == []
    (reset,) = _job_bodies(w, "/api/2.1/jobs/reset")
    assert reset["job_id"] == 11
    assert reset["new_settings"]["tags"]["pattern"] == "g1e-linear-dag"


def test_wi_m1_11_find_existing_job_ignores_the_gso_job_and_other_apps():
    settings = _g1e_installer_settings()
    gso_settings = build_job_settings(
        InstallConfig(app_name="genie-workbench", catalog="main", warehouse_id="wh", repo_root="/tmp"),
        "/Workspace/Users/me/gso/jobs", "/Volumes/main/s/wheel.whl", "/Volumes/main/s/req.txt",
    )
    other_app = {**settings["tags"], "app": "genie-workbench-other"}
    w = FakeWorkspaceClient(
        {
            ("GET", "/api/2.1/jobs/list?limit=100&expand_tasks=false"): {
                "jobs": [
                    {"job_id": 1, "settings": {"name": gso_settings["name"], "tags": gso_settings["tags"]}},
                    {"job_id": 2, "settings": {"name": settings["name"], "tags": other_app}},
                ]
            }
        }
    )

    assert g1e_job.find_existing_job(w, settings) is None


def test_wi_m1_11_ensure_g1e_job_falls_back_without_run_as_when_the_role_is_missing(monkeypatch):
    w, info = _ensure_g1e_job_with(
        monkeypatch,
        {
            ("GET", "/api/2.1/jobs/list?limit=100&expand_tasks=false"): {"jobs": []},
            ("POST", "/api/2.1/jobs/create"): [_RUN_AS_REFUSAL, {"job_id": 12}],
        },
    )

    creates = _job_bodies(w, "/api/2.1/jobs/create")
    assert info.job_id == 12
    assert info.run_as_bound is False
    assert len(creates) == 2
    assert "run_as" not in creates[1]


def test_wi_m1_11_config_rejects_a_schema_app_yaml_would_not_read():
    """app.yaml pins G1E_SCHEMA; an installer that provisioned another schema
    would leave the app reading an empty one."""
    yaml = pytest.importorskip("yaml")
    env = {e["name"]: e.get("value") for e in yaml.safe_load((_repo_root() / "app.yaml").read_text())["env"]}
    base = dict(app_name="a", catalog="c", warehouse_id="w", repo_root="/tmp")

    assert InstallConfig(**base).normalized().g1e_schema == env["G1E_SCHEMA"]
    InstallConfig(**base).validate()
    with pytest.raises(ValueError, match="g1e_schema must be genie_one_eval"):
        InstallConfig(**base, g1e_schema="other_schema").validate()


def test_wi_m1_11_install_renders_the_g1e_job_id_into_app_yaml():
    install_src = (_repo_root() / "scripts" / "deploy_lib" / "install.py").read_text()

    assert '"G1E_JOB_ID": str(g1e_job.job_id)' in install_src
    assert "ensure_g1e_job(w, cfg, app_sp_client_id, deployer_user)" in install_src


# ---------------------------------------------------------------------------
# Genie One Eval schema, volumes and grants (permissions.md §3).
# ---------------------------------------------------------------------------
_G1E_SCHEMA_PATH = "/api/2.1/unity-catalog/permissions/schema/main.genie_one_eval"
_G1E_CATALOG_PATH = "/api/2.1/unity-catalog/permissions/catalog/main"
_G1E_PRIVILEGES = {
    "USE_SCHEMA", "CREATE_TABLE", "SELECT", "MODIFY", "CREATE_VOLUME", "READ_VOLUME", "WRITE_VOLUME",
    "CREATE_FUNCTION", "EXECUTE", "MANAGE",
}


def _g1e_uc_client(have_privileges, have_catalog=("USE_CATALOG",)):
    return FakeWorkspaceClient(
        {
            ("POST", "/api/2.0/sql/statements"): {"status": {"state": "SUCCEEDED"}},
            ("GET", _G1E_SCHEMA_PATH): {
                "privilege_assignments": [{"principal": "app-sp", "privileges": sorted(have_privileges)}]
            },
            ("GET", _G1E_CATALOG_PATH): {
                "privilege_assignments": [{"principal": "app-sp", "privileges": sorted(have_catalog)}]
            },
        }
    )


def test_wi_m1_12_privilege_set_is_exactly_the_m1_installer_rows():
    from scripts.deploy_lib.uc import GENIE_ONE_EVAL_SCHEMA_PRIVILEGES, GENIE_ONE_EVAL_VOLUMES

    assert GENIE_ONE_EVAL_SCHEMA_PRIVILEGES == _G1E_PRIVILEGES
    assert "CREATE_MODEL" not in GENIE_ONE_EVAL_SCHEMA_PRIVILEGES
    assert set(GENIE_ONE_EVAL_VOLUMES) == {"question_sets", "raw"}


def test_wi_m3a_02_the_installers_grant_the_prompt_registry_privileges():
    from scripts.deploy_lib.uc import GENIE_ONE_EVAL_SCHEMA_PRIVILEGES, genie_one_eval_grant_sql

    assert {"CREATE_FUNCTION", "EXECUTE", "MANAGE"} <= GENIE_ONE_EVAL_SCHEMA_PRIVILEGES
    assert ("GRANT CREATE FUNCTION, EXECUTE, MANAGE ON SCHEMA `main`.genie_one_eval TO `app-sp`;"
            in genie_one_eval_grant_sql("main", "genie_one_eval", "app-sp"))


def test_wi_m1_12_watch_grants_carry_the_two_ai_gateway_tuples():
    from scripts.deploy_lib.uc import WATCH_SYSTEM_GRANTS

    assert ("SCHEMA", "system.ai_gateway", "USE_SCHEMA") in WATCH_SYSTEM_GRANTS
    assert ("TABLE", "system.ai_gateway.usage", "SELECT") in WATCH_SYSTEM_GRANTS
    assert ("CATALOG", "system", "USE_CATALOG") in WATCH_SYSTEM_GRANTS


def test_wi_m1_12_notebook_installer_creates_schema_volumes_and_grants(capsys):
    from scripts.deploy_lib.uc import ensure_genie_one_eval_objects_and_grants

    w = _g1e_uc_client(_G1E_PRIVILEGES)
    cfg = InstallConfig(app_name="a", catalog="main", warehouse_id="wh", repo_root="/tmp").normalized()

    result = ensure_genie_one_eval_objects_and_grants(w, cfg, "app-sp")

    statements = [
        body["statement"].split(" COMMENT ")[0]
        for method, path, body in w.api_client.calls
        if path == "/api/2.0/sql/statements"
    ]
    assert statements == [
        "CREATE SCHEMA IF NOT EXISTS main.genie_one_eval",
        "CREATE VOLUME IF NOT EXISTS main.genie_one_eval.question_sets",
        "CREATE VOLUME IF NOT EXISTS main.genie_one_eval.raw",
    ]
    patches = [body for method, path, body in w.api_client.calls if method == "PATCH"]
    assert patches == [{"changes": [{"principal": "app-sp", "add": sorted(_G1E_PRIVILEGES)}]}]
    assert result == {
        "schema": "main.genie_one_eval",
        "missing_catalog": [],
        "missing_schema": [],
        "failures": [],
        "grant_sql": [],
    }
    assert capsys.readouterr().out == ""


def test_wi_m1_12_grants_that_need_a_person_are_printed_as_sql(capsys):
    from scripts.deploy_lib.uc import ensure_genie_one_eval_objects_and_grants

    w = _g1e_uc_client({"USE_SCHEMA"})
    cfg = InstallConfig(app_name="a", catalog="main", warehouse_id="wh", repo_root="/tmp").normalized()

    result = ensure_genie_one_eval_objects_and_grants(w, cfg, "app-sp")

    expected = [
        "GRANT USE CATALOG ON CATALOG `main` TO `app-sp`;",
        "GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY, CREATE VOLUME ON SCHEMA `main`.genie_one_eval TO `app-sp`;",
        "GRANT READ VOLUME, WRITE VOLUME ON SCHEMA `main`.genie_one_eval TO `app-sp`;",
        "GRANT CREATE FUNCTION, EXECUTE, MANAGE ON SCHEMA `main`.genie_one_eval TO `app-sp`;",
    ]
    assert result["missing_schema"] == sorted(_G1E_PRIVILEGES - {"USE_SCHEMA"})
    assert result["grant_sql"] == expected
    out = capsys.readouterr().out
    for statement in expected:
        assert statement in out


def test_wi_m1_12_failed_install_step_never_blocks_and_prints_sql(capsys):
    from scripts.deploy_lib.uc import ensure_genie_one_eval_objects_and_grants

    w = FakeWorkspaceClient(
        {
            ("POST", "/api/2.0/sql/statements"): {
                "status": {"state": "FAILED", "error": {"message": "PERMISSION_DENIED"}}
            },
            ("PATCH", _G1E_SCHEMA_PATH): PermissionError("PERMISSION_DENIED: no MANAGE"),
        }
    )
    cfg = InstallConfig(app_name="a", catalog="main", warehouse_id="wh", repo_root="/tmp").normalized()

    result = ensure_genie_one_eval_objects_and_grants(w, cfg, "app-sp")

    assert len(result["failures"]) == 2
    assert result["grant_sql"][0].startswith("CREATE SCHEMA IF NOT EXISTS main.genie_one_eval")
    assert "GRANT READ VOLUME, WRITE VOLUME" in capsys.readouterr().out


def test_wi_m1_12_notebook_installer_runs_the_g1e_step(monkeypatch):
    from scripts.deploy_lib import uc

    for name in ("ensure_schema", "ensure_volume", "ensure_tables", "ensure_vc_tables", "grant_schema_privileges",
                 "grant_volume_privileges"):
        monkeypatch.setattr(uc, name, lambda *a, **k: None)
    monkeypatch.setattr(uc, "grant_watch_system_tables", lambda w, p: ["TABLE system.ai_gateway.usage: denied"])
    monkeypatch.setattr(uc, "verify_required_privileges", lambda *a: {})
    calls = []
    monkeypatch.setattr(
        uc, "ensure_genie_one_eval_objects_and_grants",
        lambda w, cfg, p: calls.append((cfg.g1e_schema, p)) or {"grant_sql": []},
    )
    cfg = InstallConfig(app_name="a", catalog="main", warehouse_id="wh", repo_root="/tmp").normalized()

    verification = uc.ensure_uc_objects_and_grants(FakeWorkspaceClient(), cfg, "app-sp")

    assert calls == [("genie_one_eval", "app-sp")]
    assert verification["genie_one_eval"] == {"grant_sql": []}
    assert verification["watch_system_table_grant_sql"] == [
        "GRANT SELECT ON TABLE system.ai_gateway.usage TO `app-sp`;"
    ]


def test_wi_m1_12_terminal_path_grants_the_same_set():
    import importlib.util

    from scripts.deploy_lib.uc import GENIE_ONE_EVAL_SCHEMA_PRIVILEGES

    path = _repo_root() / "scripts" / "grant_permissions.py"
    spec = importlib.util.spec_from_file_location("grant_permissions_under_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    assert module.GENIE_ONE_EVAL_SCHEMA_PRIVILEGES == GENIE_ONE_EVAL_SCHEMA_PRIVILEGES
    assert module.G1E_SCHEMA == "genie_one_eval"
    source = path.read_text()
    assert "_grant_genie_one_eval(\n        profile=args.profile, catalog=args.catalog, schema=G1E_SCHEMA," in source
    assert "--g1e-schema" not in source


def test_wi_m1_12_terminal_path_prints_sql_when_grants_fail(monkeypatch, capsys):
    import importlib.util

    path = _repo_root() / "scripts" / "grant_permissions.py"
    spec = importlib.util.spec_from_file_location("grant_permissions_under_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, "_sql_exec", lambda **k: {"status": {"state": "SUCCEEDED"}})

    def _denied(**kwargs):
        raise RuntimeError("PERMISSION_DENIED: no MANAGE")

    monkeypatch.setattr(module, "_update_grants", _denied)
    monkeypatch.setattr(module, "_get_grants", lambda **k: {})

    module._grant_genie_one_eval(
        profile="p", catalog="main", schema="genie_one_eval", principal="app-sp", warehouse_id="wh",
    )

    err = capsys.readouterr().err
    assert "GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY, CREATE VOLUME ON SCHEMA `main`.genie_one_eval TO `app-sp`;" in err
    assert "GRANT READ VOLUME, WRITE VOLUME ON SCHEMA `main`.genie_one_eval TO `app-sp`;" in err


_G1E_FIX_UP_SQL = [
    "GRANT USE CATALOG ON CATALOG `main` TO `app-sp`;",
    "GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY, CREATE VOLUME ON SCHEMA `main`.genie_one_eval TO `app-sp`;",
    "GRANT READ VOLUME, WRITE VOLUME ON SCHEMA `main`.genie_one_eval TO `app-sp`;",
    "GRANT CREATE FUNCTION, EXECUTE, MANAGE ON SCHEMA `main`.genie_one_eval TO `app-sp`;",
]
_G1E_CREATE_SQL = [
    "CREATE SCHEMA IF NOT EXISTS main.genie_one_eval",
    "CREATE VOLUME IF NOT EXISTS main.genie_one_eval.question_sets",
    "CREATE VOLUME IF NOT EXISTS main.genie_one_eval.raw",
]
# One failure at a time (review round 1): each creation step, the schema
# privileges refused, and USE_CATALOG missing on the catalog.
_G1E_FAILURES = [
    ("create", _G1E_CREATE_SQL[0]),
    ("create", _G1E_CREATE_SQL[1]),
    ("create", _G1E_CREATE_SQL[2]),
    ("schema_refused", None),
    ("catalog_missing", None),
]


def _assert_complete_fix_up_sql(text, kind):
    for statement in _G1E_FIX_UP_SQL:
        assert statement in text, statement
    for statement in _G1E_CREATE_SQL:
        assert (statement in text) is (kind == "create"), statement


def _load_terminal_module():
    import importlib.util

    path = _repo_root() / "scripts" / "grant_permissions.py"
    spec = importlib.util.spec_from_file_location("grant_permissions_under_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_wi_m1_12_catalog_missing_alone_still_prints_sql(capsys):
    """Regression (review round 1): the schema privileges went through but the
    app SP has no USE_CATALOG, so the schema is unreachable and SQL must print."""
    from scripts.deploy_lib.uc import ensure_genie_one_eval_objects_and_grants

    w = _g1e_uc_client(_G1E_PRIVILEGES, have_catalog=())
    cfg = InstallConfig(app_name="a", catalog="main", warehouse_id="wh", repo_root="/tmp").normalized()

    result = ensure_genie_one_eval_objects_and_grants(w, cfg, "app-sp")

    assert result["missing_catalog"] == ["USE_CATALOG"]
    assert result["missing_schema"] == []
    assert result["grant_sql"] == _G1E_FIX_UP_SQL
    assert _G1E_FIX_UP_SQL[0] in capsys.readouterr().out


@pytest.mark.parametrize("kind,failing_statement", _G1E_FAILURES)
def test_wi_m1_12_notebook_installer_prints_complete_fix_up_sql(monkeypatch, capsys, kind, failing_statement):
    from scripts.deploy_lib import uc

    def _sql_exec(w, warehouse_id, statement, **kwargs):
        if failing_statement and statement.startswith(failing_statement + " "):
            raise RuntimeError("SQL statement failed (FAILED): PERMISSION_DENIED")
        return {"status": {"state": "SUCCEEDED"}}

    monkeypatch.setattr(uc, "sql_exec", _sql_exec)
    w = _g1e_uc_client(
        set() if kind == "schema_refused" else _G1E_PRIVILEGES,
        have_catalog=() if kind == "catalog_missing" else ("USE_CATALOG",),
    )
    if kind == "schema_refused":
        w.api_client.responses[("PATCH", _G1E_SCHEMA_PATH)] = PermissionError("PERMISSION_DENIED")
    cfg = InstallConfig(app_name="a", catalog="main", warehouse_id="wh", repo_root="/tmp").normalized()

    result = uc.ensure_genie_one_eval_objects_and_grants(w, cfg, "app-sp")

    _assert_complete_fix_up_sql(capsys.readouterr().out, kind)
    _assert_complete_fix_up_sql("\n".join(result["grant_sql"]), kind)


@pytest.mark.parametrize("kind,failing_statement", _G1E_FAILURES)
def test_wi_m1_12_terminal_path_prints_complete_fix_up_sql(monkeypatch, capsys, kind, failing_statement):
    module = _load_terminal_module()

    def _sql_exec(*, profile, warehouse_id, statement):
        if failing_statement and statement.startswith(failing_statement + " "):
            return {"status": {"state": "FAILED", "error": {"message": "PERMISSION_DENIED"}}}
        return {"status": {"state": "SUCCEEDED"}}

    def _update(**kwargs):
        if kind == "schema_refused":
            raise RuntimeError("PERMISSION_DENIED: no MANAGE")
        return {}

    def _get(*, profile, securable_type, full_name):
        if securable_type == "catalog":
            privileges = [] if kind == "catalog_missing" else ["USE_CATALOG"]
        else:
            privileges = [] if kind == "schema_refused" else sorted(_G1E_PRIVILEGES)
        return {"privilege_assignments": [{"principal": "app-sp", "privileges": privileges}]}

    monkeypatch.setattr(module, "_sql_exec", _sql_exec)
    monkeypatch.setattr(module, "_update_grants", _update)
    monkeypatch.setattr(module, "_get_grants", _get)

    module._grant_genie_one_eval(
        profile="p", catalog="main", schema="genie_one_eval", principal="app-sp", warehouse_id="wh",
    )

    _assert_complete_fix_up_sql(capsys.readouterr().err, kind)


def test_wi_m1_12_terminal_path_without_a_warehouse_prints_creation_sql(monkeypatch, capsys):
    module = _load_terminal_module()
    everything = sorted(_G1E_PRIVILEGES | {"USE_CATALOG"})
    monkeypatch.setattr(module, "_update_grants", lambda **k: {})
    monkeypatch.setattr(
        module, "_get_grants",
        lambda **k: {"privilege_assignments": [{"principal": "app-sp", "privileges": everything}]},
    )

    module._grant_genie_one_eval(
        profile="p", catalog="main", schema="genie_one_eval", principal="app-sp", warehouse_id=None,
    )

    _assert_complete_fix_up_sql(capsys.readouterr().err, "create")


def test_wi_m1_12_both_paths_print_nothing_when_all_is_in_place(monkeypatch, capsys):
    from scripts.deploy_lib.uc import ensure_genie_one_eval_objects_and_grants

    cfg = InstallConfig(app_name="a", catalog="main", warehouse_id="wh", repo_root="/tmp").normalized()
    ensure_genie_one_eval_objects_and_grants(_g1e_uc_client(_G1E_PRIVILEGES), cfg, "app-sp")
    module = _load_terminal_module()
    everything = sorted(_G1E_PRIVILEGES | {"USE_CATALOG"})
    monkeypatch.setattr(module, "_sql_exec", lambda **k: {"status": {"state": "SUCCEEDED"}})
    monkeypatch.setattr(module, "_update_grants", lambda **k: {})
    monkeypatch.setattr(
        module, "_get_grants",
        lambda **k: {"privilege_assignments": [{"principal": "app-sp", "privileges": everything}]},
    )
    module._grant_genie_one_eval(
        profile="p", catalog="main", schema="genie_one_eval", principal="app-sp", warehouse_id="wh",
    )

    captured = capsys.readouterr()
    assert "GRANT" not in captured.out + captured.err
    assert "CREATE" not in captured.out + captured.err


# ---------------------------------------------------------------------------
# Genie One Eval at install time: the flag and the access
# group through both installers, run offline through each one's own code: the
# terminal path's deploy-config.sh and deploy.sh lines in bash with a fake CLI,
# the notebook path's run_install with recording fakes.
# ---------------------------------------------------------------------------
# (value, or None for unset; what app.yaml gets)
_G1E_FLAGS_ACCEPTED = [
    (None, "true"), ("", "true"), ("false", "false"), ("FALSE", "false"), (" False ", "false"),
    ("true", "true"), ("True", "true"), (" TRUE ", "true"), ("\ttrue\n", "true"),
]
_G1E_FLAGS_REFUSED = ["yes", "1", "0", "ture", "on", "t", "true!", "tr ue", "\x01true", "true\x7f"]
_G1E_GROUPS_ACCEPTED = [
    (None, ""), ("", ""), ("genie-evaluators", "genie-evaluators"), (" genie-evaluators ", "genie-evaluators"),
    ("Data Team.EU_2", "Data Team.EU_2"), ("a.b+eval@example.com", "a.b+eval@example.com"), ("Équipe", "Équipe"),
]
# Both installers render app.yaml
# with config.py's renderer, which quotes each value for YAML, so the group check
# refuses only control characters and placeholder-shaped text. Refused:
_G1E_GROUPS_REFUSED = [
    "a\tb", "a\nb", "a\x7fb", "a\x01b", "\x1fadmins", "a\x85b",
    "__GSO_JOB_ID__", "x__G1E_JOB_ID__y",
]
# Accepted now, each rendered exactly as typed on both paths: examples that were previously refused.
_G1E_GROUPS_NOW_ACCEPTED = [
    "data-eng/finance (eu)", 'a"b', "a\\b", "a|b", "a&b", "a$b", "a`b", "a,b", "a'b", "a;b", "a#b",
    "a*b", "a<b", "a%b", "$(id)", "a: b", "- a", "'quoted'", '"q"', "a\\nb", "__", "a__b", "x__y__",
    # Review r1 (revision 6): values a CLI could read as options, or split on "=".
    "-ops", "--ops", "-", "a=b", "--g1e-group=x",
]
_G1E_DEPLOYED_ON = 'env:\n  - name: GENIE_ONE_EVAL_ENABLED\n    value: "true"\n  - name: G1E_SCHEMA\n    value: "genie_one_eval"\n'
_G1E_DEPLOYED_OFF = _G1E_DEPLOYED_ON.replace('"true"', '"false"')
_G1E_WARNING = 'WARNING: GENIE_ONE_EVAL_ENABLED is "true" in the deployed app.yaml'


def _g1e_env(enabled, group) -> dict:
    env = {}
    if enabled is not None:
        env["GENIE_ONE_EVAL_ENABLED"] = enabled
    if group is not None:
        env["GENIE_ONE_EVAL_GROUP"] = group
    return env


def _g1e_terminal_repo(tmp_path) -> Path:
    """The terminal path's files, outside the repo so no .env.deploy is sourced."""
    import shutil

    root = tmp_path / "repo"
    # deploy.sh's own files, and what preflight.sh's bundle guard reads before the settings check.
    for rel in ("app.yaml", "scripts/deploy.sh", "scripts/deploy-config.sh", "scripts/preflight.sh",
                "scripts/deploy_lib/config.py", "scripts/version_control/bundle_guard.py", "databricks.yml",
                "packages/genie-space-optimizer/databricks.yml"):
        (root / rel).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(_repo_root() / rel, root / rel)
    _g1e_project_python(root)
    return root


def _g1e_project_python(root: Path) -> None:
    """The project's .venv/bin/python, which deploy-config.sh runs config.py with."""
    import shlex
    import sys

    interpreter = root / ".venv" / "bin" / "python"
    interpreter.parent.mkdir(parents=True)
    interpreter.write_text(f'#!/bin/sh\nexec {shlex.quote(sys.executable)} "$@"\n')
    interpreter.chmod(0o755)


def _g1e_fake_bin(tmp_path, deployed: str | None) -> tuple[Path, Path]:
    """A databricks CLI that records every call and, for `workspace export`,
    writes `deployed` to --file (or fails when it's None); and a uv that runs
    `uv run --frozen python ...` with this interpreter."""
    import sys

    bin_dir, log = tmp_path / "bin", tmp_path / "calls.log"
    bin_dir.mkdir()
    fixture = tmp_path / "deployed.yaml"
    if deployed is not None:
        fixture.write_text(deployed)
    (bin_dir / "databricks").write_text(
        "#!/bin/bash\n"
        f'echo "databricks $*" >> "{log}"\n'
        'if [ "$1 $2" = "workspace export" ]; then\n'
        f'  [ -f "{fixture}" ] || exit 1\n'
        '  while [ $# -gt 0 ]; do [ "$1" = "--file" ] && { cp "' + str(fixture) + '" "$2"; exit 0; }; shift; done\n'
        "  exit 1\n"
        "fi\n"
        "exit 1\n"
    )
    (bin_dir / "uv").write_text(f'#!/bin/bash\nshift 3\nexec "{sys.executable}" "$@"\n')
    for name in ("databricks", "uv"):
        (bin_dir / name).chmod(0o755)
    return bin_dir, log


def _g1e_bash(root, script: str, env: dict, bin_dir: Path | None = None):
    import os
    import subprocess
    import sys

    path = ":".join(p for p in (str(bin_dir) if bin_dir else "", os.path.dirname(sys.executable), "/usr/bin:/bin") if p)
    return subprocess.run(
        ["bash", "-c", script],
        env={"PATH": path, "PYTHONPATH": str(_repo_root()), "GENIE_WAREHOUSE_ID": "w", "GENIE_CATALOG": "c", **env},
        capture_output=True, text=True, cwd=root,
    )


def _deploy_sh_render_block() -> str:
    """deploy.sh's own app.yaml render: the values list and the
    render-app-yaml call."""
    deploy_sh = (_repo_root() / "scripts" / "deploy.sh").read_text()
    start = deploy_sh.index("# ── app.yaml render (WI-M2-15)")
    return deploy_sh[start:deploy_sh.index("# ── end app.yaml render", start)]


# What deploy.sh has resolved by the time it renders app.yaml.
_DEPLOY_SH_RESOLVED = [
    'PROJECT_DIR="$PWD"', 'PATCHED_APP_YAML="$PWD/app.yaml.patched"', "JOB_ID=1", "G1E_JOB_ID=2",
    "G1E_GENERATE_JOB_ID=3", "SP_CLIENT_ID=sp-1", "VC_WS_ID=", "VC_WS_HOST=",
    'G1E_EXPERIMENT_FOLDER="${G1E_EXPERIMENT_FOLDER:-/Users/sp-1/genie-one-eval}"',
    'G1E_DEFAULT_ASK_GROUP="Genie One Eval tester"', 'G1E_ACCOUNT_ID=', 'G1E_TRACE_TABLE=',
    'G1E_TRACE_APP_VALUE=',
]


def _deploy_sh_patch_line() -> str:
    deploy_sh = (_repo_root() / "scripts" / "deploy.sh").read_text()
    (line,) = [line for line in deploy_sh.splitlines() if "✓ app.yaml patched" in line]
    return line.strip().removesuffix("\\").strip().removesuffix("||").strip()


def _deploy_sh_redeploy_block() -> str:
    deploy_sh = (_repo_root() / "scripts" / "deploy.sh").read_text()
    start = deploy_sh.index("# ── Genie One Eval redeploy check (WI-M2-33)")
    end = deploy_sh.index("# ── end Genie One Eval redeploy check")
    return deploy_sh[start:end]


def _g1e_terminal_render(tmp_path, enabled, group, extra_env=None):
    """deploy-config.sh, then deploy.sh's own render block and patch-summary line."""
    yaml = pytest.importorskip("yaml")
    root = _g1e_terminal_repo(tmp_path)
    script = "\n".join([
        "set -e", "source scripts/deploy-config.sh", "_g1e_check_settings", *_DEPLOY_SH_RESOLVED,
        _deploy_sh_render_block(), '_print_config > summary.txt', _deploy_sh_patch_line(),
    ])
    proc = _g1e_bash(root, script, {**_g1e_env(enabled, group), **(extra_env or {})})
    if proc.returncode != 0:
        return proc, None, None
    env = {e["name"]: e.get("value") for e in yaml.safe_load((root / "app.yaml.patched").read_text())["env"]}
    return proc, env, (root / "summary.txt").read_text()


class _G1eInstallRig:
    """run_install with every workspace step faked. Records each step, each
    workspace-client call and each status line in one ordered list."""

    def __init__(self, monkeypatch, deployed: str | Exception | None = None):
        from types import SimpleNamespace

        from scripts.deploy_lib import app_yaml, install
        from scripts.deploy_lib.config import G1eJobInfo, GsoJobInfo

        self.events: list = []
        self.rendered: str | None = None
        self.deployed = deployed
        source = "/Workspace/Users/me@example.com/.genie-workbench-deploy/a/app"
        steps = {
            # A first install: no app yet, so no earlier app.yaml or Lakebase project to keep.
            "get_app": None,
            "preflight_deployment": None, "verify_ai_gateway": None, "ensure_app": None,
            "get_app_service_principal": {"client_id": "app-sp"}, "prepare_workspace_source": source,
            "ensure_uc_objects_and_grants": {}, "ensure_lakebase": None,
            "ensure_gso_job": GsoJobInfo(job_id=1, job_name="g", notebooks_path="/n", wheel_path="/w"),
            "ensure_g1e_job": G1eJobInfo(job_id=2, job_name="e", notebooks_path="/n", wheel_path="/w"),
            "ensure_g1e_generate_job": G1eJobInfo(job_id=3, job_name="eg", notebooks_path="/n", wheel_path="/w"),
            "patch_app_resources": {}, "deploy_app_from_workspace": {}, "require_successful_deployment": {},
            "optionally_grant_genie_spaces": 0, "verify_app_deployment": {},
            # Folder and scope steps: no problems to report.
            "ensure_g1e_experiment_folder": [],
            # The access steps, with no trace table and no group to report.
            "run_g1e_access_steps": SimpleNamespace(trace_app_value=""),
            # The Eval Advisor's setup, with nothing new to bind.
            "setup_advisor": False,
        }
        for name, result in steps.items():
            monkeypatch.setattr(install, name, self._step(name, result))

        def write(w, path, content):
            self.events.append("write app.yaml")
            self.rendered = content.decode("utf-8")

        monkeypatch.setattr(app_yaml, "write_workspace_file", write)

        def me():
            self.events.append("current_user.me")
            return SimpleNamespace(user_name="me@example.com")

        self.w = SimpleNamespace(
            config=SimpleNamespace(host="https://example.cloud.databricks.com"),
            current_user=SimpleNamespace(me=me),
            workspace=SimpleNamespace(download=self._download),
            get_workspace_id=lambda: 123,
        )

    def _step(self, name, result):
        def step(*args, **kwargs):
            self.events.append(name)
            if isinstance(result, (dict, list)):
                return type(result)(result)
            return result
        return step

    def _download(self, path, format=None):
        import io

        self.events.append(("download", path, str(format)))
        if isinstance(self.deployed, Exception):
            raise self.deployed
        if self.deployed is None:
            raise RuntimeError(f"RESOURCE_DOES_NOT_EXIST: {path}")
        return io.BytesIO(self.deployed.encode("utf-8"))

    def run(self, **cfg_kwargs):
        from scripts.deploy_lib.install import run_install

        cfg = InstallConfig(app_name="a", catalog="c", warehouse_id="w", repo_root=str(_repo_root()),
                            lakebase_mode="skip", **cfg_kwargs)
        return run_install(self.w, cfg, status_fn=lambda m: self.events.append(("status", m)))

    def env(self) -> dict:
        yaml = pytest.importorskip("yaml")
        return {e["name"]: e.get("value") for e in yaml.safe_load(self.rendered)["env"]}

    def statuses(self) -> list[str]:
        return [e[1] for e in self.events if isinstance(e, tuple) and e[0] == "status"]


def _g1e_cfg_kwargs(enabled, group) -> dict:
    kwargs = {}
    if enabled is not None:
        kwargs["g1e_enabled"] = enabled
    if group is not None:
        kwargs["g1e_group"] = group
    return kwargs


# ── Terminal path ─────────────────────────────────────────────────────────────

def test_wi_m2_33_terminal_defaults_render_on_and_no_group(tmp_path):
    proc, env, summary = _g1e_terminal_render(tmp_path, None, None)

    assert proc.returncode == 0, proc.stderr
    assert (env["GENIE_ONE_EVAL_ENABLED"], env["GENIE_ONE_EVAL_GROUP"]) == ("true", "")
    assert "Genie One Eval: true (group: <admins only>)" in summary
    assert "GENIE_ONE_EVAL=true, GENIE_ONE_EVAL_GROUP=<admins only>," in proc.stdout


def test_wi_m2_33_terminal_true_any_case_and_a_group_render_as_set(tmp_path):
    proc, env, summary = _g1e_terminal_render(tmp_path, " True ", "genie-evaluators")

    assert proc.returncode == 0, proc.stderr
    assert (env["GENIE_ONE_EVAL_ENABLED"], env["GENIE_ONE_EVAL_GROUP"]) == ("true", "genie-evaluators")
    assert "Genie One Eval: true (group: genie-evaluators)" in summary
    assert "GENIE_ONE_EVAL=true, GENIE_ONE_EVAL_GROUP=genie-evaluators," in proc.stdout


def test_wi_m2_33_deploy_config_header_lists_both_settings():
    header = (_repo_root() / "scripts" / "deploy-config.sh").read_text().split("# ──", 1)[0]

    enabled = next(line for line in header.splitlines() if line.startswith("#   GENIE_ONE_EVAL_ENABLED   (optional)"))
    assert "[default: true]" in enabled
    assert "#   GENIE_ONE_EVAL_GROUP     (optional)" in header
    assert "G1E_ENABLED, G1E_GROUP" in header


def test_wi_m2_33_env_deploy_template_lists_both_keys_with_defaults():
    """Run by the person applying the change: the team can't read the template. A key may
    be commented out, as an optional key in a template often is."""
    lines = [line.strip().removeprefix("#").strip()
             for line in (_repo_root() / ".env.deploy.template").read_text().splitlines()]

    assert "GENIE_ONE_EVAL_ENABLED=true" in lines
    assert "GENIE_ONE_EVAL_GROUP=" in lines


# ── AC-WI-M2-33.2: the notebook path, and both paths agree ──────────────────

def _exec_install_notebook(monkeypatch, widget_values: dict):
    """Run notebooks/install.py with a fake dbutils and a recording run_install."""
    import importlib
    import sys
    from types import SimpleNamespace

    import databricks.sdk

    from scripts.deploy_lib import install

    widgets: dict = {}

    class _Widgets:
        def text(self, name, default):
            widgets[name] = ("text", default, None)

        def dropdown(self, name, default, choices):
            widgets[name] = ("dropdown", default, list(choices))

        def get(self, name):
            _kind, default, choices = widgets[name]
            value = widget_values.get(name, default)
            assert choices is None or value in choices
            return value

    captured = []
    monkeypatch.setattr(sys, "path", list(sys.path))
    monkeypatch.setattr(sys, "dont_write_bytecode", sys.dont_write_bytecode)
    monkeypatch.setattr(importlib, "reload", lambda module: module)
    monkeypatch.setattr(install, "run_install", lambda w, cfg, status_fn=None: captured.append(cfg) or {})
    monkeypatch.setattr(databricks.sdk, "WorkspaceClient", lambda: object())
    monkeypatch.chdir(_repo_root())
    source = (_repo_root() / "notebooks" / "install.py").read_text()
    dbutils = SimpleNamespace(widgets=_Widgets(), library=SimpleNamespace(restartPython=lambda: None))
    exec(compile(source, "notebooks/install.py", "exec"), {"dbutils": dbutils, "__name__": "__notebook__"})
    (cfg,) = captured
    return widgets, cfg


def test_wi_m2_33_notebook_widgets_and_defaults(monkeypatch):
    widgets, cfg = _exec_install_notebook(monkeypatch, {})

    assert widgets["genie_one_eval_enabled"] == ("dropdown", "true", ["true", "false"])
    assert widgets["genie_one_eval_group"] == ("text", "", None)
    assert (cfg.g1e_enabled, cfg.g1e_group) == (True, "")


def test_wi_m2_33_notebook_widgets_reach_install_config(monkeypatch):
    _widgets, cfg = _exec_install_notebook(
        monkeypatch, {"genie_one_eval_enabled": "true", "genie_one_eval_group": " genie-evaluators "}
    )

    assert cfg.g1e_enabled is True
    assert cfg.normalized().g1e_group == "genie-evaluators"


def test_wi_m2_33_install_config_defaults_are_on_and_no_group():
    cfg = InstallConfig(app_name="a", catalog="c", warehouse_id="w", repo_root="/tmp").normalized()

    assert (cfg.g1e_enabled, cfg.g1e_group) == (True, "")
    assert g1e_replacements(cfg) == {
        "GENIE_ONE_EVAL_ENABLED": "true",
        "GENIE_ONE_EVAL_GROUP": "",
        "G1E_LLM_ENDPOINT": "",
    }


def test_wi_m2_33_run_install_renders_both_values(monkeypatch):
    rig = _G1eInstallRig(monkeypatch)
    rig.run(g1e_enabled=True, g1e_group="genie-evaluators")

    assert (rig.env()["GENIE_ONE_EVAL_ENABLED"], rig.env()["GENIE_ONE_EVAL_GROUP"]) == ("true", "genie-evaluators")


@pytest.mark.parametrize("changed", [True, False])
def test_the_notebook_sets_up_the_advisor_once_the_app_runs_and_restarts_it_for_a_new_binding(monkeypatch, changed):
    from scripts.deploy_lib import install

    rig = _G1eInstallRig(monkeypatch)
    monkeypatch.setattr(install, "setup_advisor", rig._step("setup_advisor", changed))
    rig.run(g1e_enabled=True, g1e_group="Eval Readers")

    names = [e for e in rig.events if isinstance(e, str)]
    assert names.index("verify_app_deployment") < names.index("setup_advisor")
    deploys = [i for i, e in enumerate(names) if e == "deploy_app_from_workspace"]
    assert len(deploys) == (2 if changed else 1)
    if changed:
        assert deploys[1] > names.index("setup_advisor")


def test_the_notebook_skips_the_advisor_when_genie_one_eval_is_off(monkeypatch):
    from scripts.deploy_lib import install

    rig = _G1eInstallRig(monkeypatch)
    monkeypatch.setattr(install, "setup_advisor", rig._step("setup_advisor", True))
    rig.run(g1e_enabled=False)
    assert "setup_advisor" not in rig.events


def test_deploy_sh_sets_up_the_advisor_after_the_app_runs_on_full_installs_only():
    deploy_sh = (_repo_root() / "scripts" / "deploy.sh").read_text()
    start = deploy_sh.index("# ── Genie One Eval's Eval Advisor: full installs only")
    block = deploy_sh[start:deploy_sh.index("# ── end Genie One Eval's Eval Advisor")]
    assert start > deploy_sh.index('echo "  ✓ App is RUNNING"')
    assert '[ "$UPDATE_ONLY" != "true" ] && [ "$G1E_ENABLED" = "true" ]' in block
    assert '[ "$APP_STATUS" = "RUNNING" ]' in block
    assert '--access-group="$G1E_GROUP"' in block and '--app-sp="$SP_CLIENT_ID"' in block
    assert 'if [ "$G1E_ADVISOR_RESULT" = "restart" ]' in block
    assert 'databricks apps deploy "$APP_NAME"' in block
    # A restart refused while the install's own deployment settles is tried again, never dropped at once.
    # The platform words it both ways: "a pending deployment" and "an active deployment in progress".
    assert '*"pending deployment"*|*"deployment in progress"*)' in block and "sleep 30" in block


@pytest.mark.parametrize("update_only", [False, True])
def test_wi_m2_33_disabled_notebook_reinstall_does_not_recreate_retired_jobs(monkeypatch, update_only):
    rig = _G1eInstallRig(monkeypatch)
    for enabled in (True, False, False, True):
        rig.events.clear()
        result = rig.run(g1e_enabled=enabled, update_only=update_only)
        env = rig.env()
        assert env["GSO_JOB_ID"] == "1"
        assert rig.events.count("ensure_gso_job") == 1
        assert rig.events.count("deploy_app_from_workspace") == 1
        assert rig.events.count("ensure_g1e_job") == int(enabled)
        assert rig.events.count("ensure_g1e_generate_job") == int(enabled)
        assert env["GENIE_ONE_EVAL_ENABLED"] == str(enabled).lower()
        assert (env["G1E_JOB_ID"], env["G1E_GENERATE_JOB_ID"]) == (("2", "3") if enabled else ("", ""))
        assert (result["g1e_job"] is not None) is enabled
        rig.deployed = rig.rendered


@pytest.mark.parametrize(("enabled", "want_enabled"), _G1E_FLAGS_ACCEPTED)
@pytest.mark.parametrize(("group", "want_group"), _G1E_GROUPS_ACCEPTED)
def test_wi_m2_33_both_installers_render_the_same_values(tmp_path, monkeypatch, enabled, want_enabled,
                                                          group, want_group):
    proc, terminal, _summary = _g1e_terminal_render(tmp_path, enabled, group)
    rig = _G1eInstallRig(monkeypatch)
    rig.run(**_g1e_cfg_kwargs(enabled, group))
    notebook = rig.env()

    assert proc.returncode == 0, proc.stderr
    want = (want_enabled, want_group)
    assert (terminal["GENIE_ONE_EVAL_ENABLED"], terminal["GENIE_ONE_EVAL_GROUP"]) == want
    assert (notebook["GENIE_ONE_EVAL_ENABLED"], notebook["GENIE_ONE_EVAL_GROUP"]) == want


# ── Refusal before any workspace change ────────────────────────────────────────

def _g1e_refusals():
    return ([("GENIE_ONE_EVAL_ENABLED", flag, None) for flag in _G1E_FLAGS_REFUSED]
            + [("GENIE_ONE_EVAL_GROUP", None, group) for group in _G1E_GROUPS_REFUSED])


@pytest.mark.parametrize(("setting", "enabled", "group"), _g1e_refusals(), ids=repr)
def test_wi_m2_33_terminal_refuses_before_any_workspace_call(tmp_path, setting, enabled, group):
    root = _g1e_terminal_repo(tmp_path)
    bin_dir, log = _g1e_fake_bin(tmp_path, _G1E_DEPLOYED_ON)

    proc = _g1e_bash(root, "bash scripts/deploy.sh --update", _g1e_env(enabled, group), bin_dir)

    assert proc.returncode != 0
    assert f"ERROR: {setting} (widget " in proc.stderr
    assert repr(enabled if enabled is not None else group) in proc.stderr
    assert not log.exists()


@pytest.mark.parametrize(("setting", "enabled", "group"), _g1e_refusals(), ids=repr)
def test_wi_m2_33_notebook_refuses_before_any_workspace_call(monkeypatch, setting, enabled, group):
    rig = _G1eInstallRig(monkeypatch, deployed=_G1E_DEPLOYED_ON)

    with pytest.raises(ValueError) as ei:
        rig.run(**_g1e_cfg_kwargs(enabled, group))

    assert f"{setting} (widget " in str(ei.value)
    assert repr(enabled if enabled is not None else group) in str(ei.value)
    assert rig.events == []


def test_wi_m2_33_terminal_checks_the_settings_after_the_bundle_guard_in_every_mode():
    lines = (_repo_root() / "scripts" / "deploy.sh").read_text().splitlines()

    guard, check = lines.index("_preflight_check_vc_bundle_content"), lines.index("_g1e_check_settings")
    assert check == guard + 1
    assert check < lines.index('if [ "$DESTROY_MODE" = "true" ]; then')


@pytest.mark.parametrize("group", ["a\x01b", "a\tb", "a\x7fb", "a\x85b"])
def test_wi_m2_33_group_refusal_names_the_refused_characters(group):
    from scripts.deploy_lib.config import canonical_g1e_group

    bad = group[1]
    with pytest.raises(ValueError) as ei:
        canonical_g1e_group(group)

    assert str(ei.value).startswith(
        f"GENIE_ONE_EVAL_GROUP (widget genie_one_eval_group) can't contain control characters ({bad!r})"
    )


@pytest.mark.parametrize("group", _G1E_GROUPS_NOW_ACCEPTED, ids=repr)
def test_wi_m2_15_both_installers_render_a_group_exactly_as_typed(tmp_path, monkeypatch, group):
    """With one Python renderer on both paths,
    a group with sed, YAML or shell syntax is accepted and rendered as typed."""
    proc, terminal, summary = _g1e_terminal_render(tmp_path, "true", group)
    rig = _G1eInstallRig(monkeypatch)
    rig.run(g1e_enabled=True, g1e_group=group)

    assert proc.returncode == 0, proc.stderr
    assert (terminal["GENIE_ONE_EVAL_ENABLED"], terminal["GENIE_ONE_EVAL_GROUP"]) == ("true", group)
    assert (rig.env()["GENIE_ONE_EVAL_ENABLED"], rig.env()["GENIE_ONE_EVAL_GROUP"]) == ("true", group)
    assert f"(group: {group})" in summary


def test_wi_m2_15_the_human_example_group_reaches_app_yaml_and_the_folder_acl_on_both_paths(tmp_path, monkeypatch):
    """`data-eng/finance (eu)`, end to end: app.yaml on both paths, and the
    experiment folder's CAN_READ through each path's provisioning step."""
    from scripts.deploy_lib.uc import experiment_folder_acl

    group = "data-eng/finance (eu)"
    proc, terminal, _summary = _g1e_terminal_render(tmp_path, "true", group)
    assert proc.returncode == 0, proc.stderr
    assert terminal["GENIE_ONE_EVAL_GROUP"] == group

    w = _InstallerWorkspace()
    _result, text, _lines = _run_offline_install(monkeypatch, w, g1e_group=group)
    yaml = pytest.importorskip("yaml")
    assert {e["name"]: e.get("value") for e in yaml.safe_load(text)["env"]}["GENIE_ONE_EVAL_GROUP"] == group
    assert ("PATCH", "/api/2.0/permissions/directories/42",
            {"access_control_list": experiment_folder_acl("sp-1", group)}) in w.calls

    import json as _json

    _module, calls = _run_terminal_main(monkeypatch, ["--g1e-group", group])
    patch = next(c for c in calls if c[:3] == ["databricks", "api", "patch"])
    assert _json.loads(patch[patch.index("--json") + 1]) == {"access_control_list": experiment_folder_acl("sp-1", group)}


def test_wi_m2_15_the_renderer_quotes_every_value_for_yaml():
    from scripts.deploy_lib.config import render_app_yaml_text

    yaml = pytest.importorskip("yaml")
    for value in ['a"b', "a\\b", "data-eng/finance (eu)", "a: b", "# x", "Équipe", "", "a\\nb", "{x}", "[y]"]:
        rendered = render_app_yaml_text('env:\n  - name: X\n    value: "__X__"\n', {"X": value})
        assert yaml.safe_load(rendered)["env"][0]["value"] == value, value
    # A bare placeholder (not a whole quoted value) gets the value as it is.
    assert render_app_yaml_text("x=__X__", {"X": "a b"}) == "x=a b"


def test_wi_m2_15_every_app_yaml_placeholder_is_a_whole_quoted_value():
    """So the renderer quotes every value it writes into app.yaml."""
    import re

    text = (_repo_root() / "app.yaml").read_text()
    loose = [line for line in text.splitlines()
             if re.search(r"__[A-Z0-9_]+__", line) and not re.fullmatch(r'\s+[a-z_]+: "__[A-Z0-9_]+__"', line)]
    assert loose == []


@pytest.mark.parametrize("value", _G1E_FLAGS_REFUSED + [1, 0, "TRUE ", None])
def test_wi_m2_33_only_true_or_unset_renders_true(value):
    cfg = InstallConfig(app_name="a", catalog="c", warehouse_id="w", repo_root="/tmp", g1e_enabled=value)

    assert g1e_replacements(cfg.normalized())["GENIE_ONE_EVAL_ENABLED"] == (
        "true" if value in ("TRUE ", None) else "false"
    )
    if value in (1, 0) or value in _G1E_FLAGS_REFUSED:
        with pytest.raises(ValueError, match=r"GENIE_ONE_EVAL_ENABLED \(widget genie_one_eval_enabled\) must be"):
            cfg.validate()


# ── Deploy without an installer ───────────────────────────────────────────────

@pytest.mark.parametrize(("method", "path", "body"), _G1E_ROUTES, ids=[f"{m} {p}" for m, p, _ in _G1E_ROUTES])
def test_wi_m2_33_unresolved_flag_reads_as_off_and_every_route_404s(g1e, method, path, body):
    from backend.services.genie_one_eval_settings import load_settings

    yaml = pytest.importorskip("yaml")
    env = {e["name"]: e.get("value") for e in yaml.safe_load((_repo_root() / "app.yaml").read_text())["env"]}
    assert env["GENIE_ONE_EVAL_ENABLED"] == "__GENIE_ONE_EVAL_ENABLED__"
    g1e.monkeypatch.setenv("GENIE_ONE_EVAL_ENABLED", env["GENIE_ONE_EVAL_ENABLED"])
    g1e.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", env["GENIE_ONE_EVAL_GROUP"])

    response = g1e.client.request(method, f"/api/genie-one-eval{path}", json=body, headers=_G1E_ADMIN)

    assert load_settings().enabled is False
    assert response.status_code == 404
    assert response.json() == {"detail": "Not Found"}


def test_wi_m2_33_both_installers_leave_no_genie_one_eval_placeholder(tmp_path, monkeypatch):
    _proc, terminal, _summary = _g1e_terminal_render(tmp_path, None, None)
    rig = _G1eInstallRig(monkeypatch)
    rig.run()

    assert "__GENIE_ONE_EVAL_" not in (tmp_path / "repo" / "app.yaml.patched").read_text()
    assert "__GENIE_ONE_EVAL_" not in rig.rendered


# ── Redeploy warning ──────────────────────────────────────────────────────────

def _g1e_terminal_redeploy(tmp_path, deployed, enabled):
    root = _g1e_terminal_repo(tmp_path)
    bin_dir, log = _g1e_fake_bin(tmp_path, deployed)
    script = "\n".join([
        "set -e", "source scripts/deploy-config.sh", "_g1e_check_settings", 'SCRIPT_DIR="$PWD/scripts"', 'PROFILE=p',
        'WS_PATH=/Workspace/Users/me@example.com/genie-workbench', _deploy_sh_redeploy_block(), "echo continued",
    ])
    return _g1e_bash(root, script, _g1e_env(enabled, None), bin_dir), log


@pytest.mark.parametrize("new", ["false", " FALSE "])
def test_wi_m2_33_terminal_warns_once_when_a_deploy_switches_it_off(tmp_path, new):
    proc, log = _g1e_terminal_redeploy(tmp_path, _G1E_DEPLOYED_ON, new)

    assert proc.returncode == 0, proc.stderr
    assert proc.stdout.count(_G1E_WARNING) == 1
    assert 'sets it to "false"' in proc.stdout
    assert "set GENIE_ONE_EVAL_ENABLED=true in .env.deploy" in proc.stdout
    assert proc.stdout.rstrip().endswith("continued")
    assert "databricks workspace export /Workspace/Users/me@example.com/genie-workbench/app.yaml" in log.read_text()


@pytest.mark.parametrize(("setting", "deployed", "enabled", "note"), [
    ("false", _G1E_DEPLOYED_ON, False, False),  # A given setting wins.
    ("true", "env: []\n", True, False),
    (None, _G1E_DEPLOYED_ON, True, False),  # Unset keeps what the app has.
    (" ", _G1E_DEPLOYED_OFF, False, False),
    (None, "env:\n  - name: G1E_SCHEMA\n    value: x\n", False, True),  # Installed before Genie One Eval: stays off.
    (None, None, True, False),  # The deployed app.yaml couldn't be read: the default.
])
def test_an_update_keeps_the_deployed_flag_and_keeps_an_older_app_off(setting, deployed, enabled, note):
    from scripts.deploy_lib.config import G1E_UPDATE_KEEPS_OFF, g1e_update_enabled

    assert g1e_update_enabled(setting, deployed) == (enabled, G1E_UPDATE_KEEPS_OFF if note else None)


def _g1e_terminal_update(tmp_path, deployed, enabled):
    root = _g1e_terminal_repo(tmp_path)
    bin_dir, _log = _g1e_fake_bin(tmp_path, deployed)
    script = "\n".join([
        "set -e", "source scripts/deploy-config.sh", "_g1e_check_settings", 'SCRIPT_DIR="$PWD/scripts"', 'PROFILE=p',
        "UPDATE_ONLY=true", 'WS_PATH=/Workspace/Users/me@example.com/genie-workbench', _deploy_sh_redeploy_block(),
        'echo "flag=$G1E_ENABLED"',
    ])
    return _g1e_bash(root, script, _g1e_env(enabled, None), bin_dir)


@pytest.mark.parametrize(("deployed", "setting", "flag"), [
    (_G1E_DEPLOYED_ON, None, "true"), (_G1E_DEPLOYED_OFF, None, "false"),
    ("env:\n  - name: G1E_SCHEMA\n    value: x\n", None, "false"), ("env:\n  - name: G1E_SCHEMA\n    value: x\n", "true", "true"),
])
def test_deploy_sh_update_keeps_the_deployed_flag(tmp_path, deployed, setting, flag):
    proc = _g1e_terminal_update(tmp_path, deployed, setting)

    assert proc.returncode == 0, proc.stderr
    assert proc.stdout.strip().endswith(f"flag={flag}")
    assert ("stays off on --update" in proc.stderr) is (setting is None and "GENIE_ONE_EVAL_ENABLED" not in deployed)


@pytest.mark.parametrize(("deployed", "new"), [
    (_G1E_DEPLOYED_ON, "true"), (_G1E_DEPLOYED_OFF, None), (None, None), ("not: [yaml", None),
    ("env:\n  - name: G1E_SCHEMA\n    value: x\n", None),
])
def test_wi_m2_33_terminal_says_nothing_otherwise_and_goes_on(tmp_path, deployed, new):
    proc, _log = _g1e_terminal_redeploy(tmp_path, deployed, new)

    assert proc.returncode == 0, proc.stderr
    assert "WARNING" not in proc.stdout + proc.stderr
    assert proc.stdout.strip() == "continued"


def test_wi_m2_33_terminal_reads_the_deployed_flag_before_step_3_replaces_it():
    deploy_sh = (_repo_root() / "scripts" / "deploy.sh").read_text()
    check = deploy_sh.index("# ── Genie One Eval redeploy check (WI-M2-33)")
    replaced = [deploy_sh.index(f'databricks workspace delete "$WS_PATH"'),
                deploy_sh.index('databricks sync "$PROJECT_DIR" "$WS_PATH"'),
                deploy_sh.index('databricks workspace import "$WS_PATH/app.yaml"')]

    assert check > deploy_sh.index('WS_PATH="/Workspace/Users/$DEPLOYER/$APP_NAME"')
    assert check > deploy_sh.index("_preflight_check_venv")
    assert all(check < i for i in replaced)


@pytest.mark.parametrize("new", [False, "false"])
def test_wi_m2_33_notebook_warns_once_before_it_replaces_app_yaml(monkeypatch, new):
    rig = _G1eInstallRig(monkeypatch, deployed=_G1E_DEPLOYED_ON)
    rig.run(**_g1e_cfg_kwargs(new, None))

    warnings = [m for m in rig.statuses() if m.startswith(_G1E_WARNING)]
    assert len(warnings) == 1
    assert 'sets it to "false"' in warnings[0]
    assert "set the genie_one_eval_enabled widget to true" in warnings[0]
    at = rig.events.index(("status", warnings[0]))
    assert at < rig.events.index("ensure_app")
    assert at < rig.events.index("prepare_workspace_source") < rig.events.index("write app.yaml")
    assert ("download", "/Users/me@example.com/.genie-workbench-deploy/a/app/app.yaml", "ExportFormat.AUTO") in rig.events
    assert rig.env()["GENIE_ONE_EVAL_ENABLED"] == "false"


@pytest.mark.parametrize(("deployed", "enabled"), [
    (_G1E_DEPLOYED_ON, True), (_G1E_DEPLOYED_OFF, False), (None, False),
    (PermissionError("PERMISSION_DENIED"), False), ("not: [yaml", False),
])
def test_wi_m2_33_notebook_says_nothing_otherwise_and_goes_on(monkeypatch, deployed, enabled):
    rig = _G1eInstallRig(monkeypatch, deployed=deployed)
    rig.run(g1e_enabled=enabled)

    assert not [m for m in rig.statuses() if "WARNING" in m]
    assert rig.statuses()[-1] == "Install flow complete."


@pytest.mark.parametrize("deployed", [
    _G1E_DEPLOYED_ON, _G1E_DEPLOYED_ON.replace('"true"', '" TRUE "'), _G1E_DEPLOYED_ON.replace('"true"', "true"),
    _G1E_DEPLOYED_OFF, _G1E_DEPLOYED_ON.replace('"true"', '"__GENIE_ONE_EVAL_ENABLED__"'), None, "",
])
def test_wi_m2_33_both_paths_read_the_deployed_flag_alike(tmp_path, monkeypatch, deployed):
    """The terminal CLI and the notebook installer give the same answer for the same deployed file."""
    proc, _log = _g1e_terminal_redeploy(tmp_path, deployed, None)
    rig = _G1eInstallRig(monkeypatch, deployed=deployed)
    rig.run()

    terminal = proc.stdout.count(_G1E_WARNING)
    notebook = len([m for m in rig.statuses() if m.startswith(_G1E_WARNING)])
    assert terminal == notebook


# ---------------------------------------------------------------------------
# The job parameters, the experiment folder and secret
# scope, and the grants a person makes (Appendix A, human-gated set).
# ---------------------------------------------------------------------------
class _RecordingApi:
    """A workspace client whose api_client.do records calls; `fail` maps a
    (method, path prefix) to the exception that call raises."""

    def __init__(self, fail=None, object_id=42):
        self.calls = []
        self.fail = fail or {}
        self.object_id = object_id
        self.api_client = self

    def do(self, method, path, body=None):
        self.calls.append((method, path, body))
        for (m, prefix), exc in self.fail.items():
            if m == method and path.startswith(prefix):
                raise exc
        if path.startswith("/api/2.0/workspace/get-status"):
            return {"object_id": self.object_id}
        return {}


def _contract(relative: str) -> dict:
    """A contract under contracts/; a missing or malformed one fails."""
    yaml = pytest.importorskip("yaml")
    path = _repo_root() / "contracts" / relative
    assert path.is_file(), f"{relative} is missing from contracts"
    doc = yaml.safe_load(path.read_text(encoding="utf-8"))
    assert isinstance(doc, dict), f"{relative} is not a mapping"
    return doc


def test_wi_m2_15_bundle_and_installer_declare_the_contract_keys_and_defaults():
    props = _contract("package/job_params.yaml")["schema"]["properties"]
    bundle = {p["name"]: p["default"] for p in _load_bundle_job(_repo_root() / "databricks.yml", _ROOT_G1E_JOB)["parameters"]}

    # job_params 1.6: no eval_identity, no eval_secret_scope; the optional keys remain.
    assert set(bundle) == set(props)
    for name in ("llm_endpoint", "experiment_folder"):
        assert bundle[name] == props[name]["default"] == "", name
    # job_params 1.3: clear_history, default "true".
    assert bundle["clear_history"] == props["clear_history"]["default"] == "true"
    assert props["clear_history"]["enum"] == ["true", "false"]
    assert g1e_job.JOB_PARAMETERS == bundle


def test_wi_m2_15_the_bundle_and_installer_still_declare_the_m2_keys_without_harness():
    # What the contract test checks, minus the contract: holds in a public checkout too.
    assert list(g1e_job.JOB_PARAMETERS)[-3:] == ["llm_endpoint", "experiment_folder", "clear_history"]
    assert [g1e_job.JOB_PARAMETERS[k] for k in list(g1e_job.JOB_PARAMETERS)[-3:]] == ["", "", "true"]


def test_wi_m2_15_app_yaml_carries_the_m2_settings_next_to_m1():
    yaml = pytest.importorskip("yaml")
    names = [e["name"] for e in yaml.safe_load((_repo_root() / "app.yaml").read_text())["env"]]
    env = {e["name"]: e.get("value") for e in yaml.safe_load((_repo_root() / "app.yaml").read_text())["env"]}

    assert env["G1E_LLM_ENDPOINT"] == "__G1E_LLM_ENDPOINT__"  # D1 gap 5: rendered by both installers, empty by default
    assert env["G1E_EXPERIMENT_FOLDER"] == "__G1E_EXPERIMENT_FOLDER__"
    assert "G1E_EVAL_SECRET_SCOPE" not in env  # No secret scope
    assert names.index("G1E_LLM_ENDPOINT") == names.index("G1E_SCHEMA") + 1
    # The group is an installer setting now, so the template holds its placeholder.
    assert env["GENIE_ONE_EVAL_GROUP"] == "__GENIE_ONE_EVAL_GROUP__"


def test_wi_m2_15_deploy_sh_resolves_one_folder_for_provisioning_and_app_yaml():
    deploy_sh = (_repo_root() / "scripts" / "deploy.sh").read_text()
    resolve = 'G1E_EXPERIMENT_FOLDER=$(_g1e_config g1e-experiment-folder "$G1E_EXPERIMENT_FOLDER" "$SP_CLIENT_ID")'

    assert resolve in deploy_sh
    # Resolved once, after the principal is known and before it's provisioned and rendered.
    assert deploy_sh.index("SP_CLIENT_ID=$(") < deploy_sh.index(resolve)
    assert deploy_sh.index(resolve) < deploy_sh.index('--g1e-experiment-folder="$G1E_EXPERIMENT_FOLDER"')
    assert deploy_sh.index(resolve) < deploy_sh.index(_RENDER)
    assert deploy_sh.count("G1E_EXPERIMENT_FOLDER=$(") == 1
    assert "--g1e-eval-secret-scope" not in deploy_sh  # Removed in job_params 1.6
    assert '--g1e-group="$G1E_GROUP"' in deploy_sh
    # One render of every placeholder, never sed, so nothing scans an inserted
    # value again; then the leftover check.
    assert 'sed -i.bak "s|__' not in deploy_sh
    assert deploy_sh.index(_RENDER) < deploy_sh.index("UNRESOLVED=$(grep")
    # Every config.py call runs on the project's Python (_g1e_config), never a bare python3.
    assert 'python3 "$SCRIPT_DIR/deploy_lib/config.py"' not in deploy_sh


_RENDER = '_g1e_config render-app-yaml "$PROJECT_DIR/app.yaml" "$PATCHED_APP_YAML" "${_APP_YAML_VALUES[@]}"'


# deploy.sh's calls into an argparse CLI: for each, the shell variable behind every
# option and the attribute argparse gives it. A new option must be added here.
_DEPLOY_SH_FORWARDS = {
    "grant_permissions.py": {
        "PROFILE": "profile", "APP_NAME": "app_name", "CATALOG": "catalog", "GSO_SCHEMA": "schema",
        "WAREHOUSE_ID": "warehouse_id", "G1E_EXPERIMENT_FOLDER": "g1e_experiment_folder",
        "G1E_GROUP": "g1e_group",
    },
    "setup_lakebase.py": {"PROFILE": "profile", "LAKEBASE_INSTANCE": "project_name", "SP_CLIENT_ID": "sp_client_id"},
}
# Records what argparse parsed, then stops before the script does anything.
_ARGPARSE_RECORDER = '''
import argparse, json, runpy, sys
out = sys.argv.pop(1)
parse = argparse.ArgumentParser.parse_args
def record(self, args=None, namespace=None):
    ns = parse(self, args, namespace)
    with open(out, "w") as fh:
        json.dump(vars(ns), fh)
    raise SystemExit(0)
argparse.ArgumentParser.parse_args = record
sys.argv = sys.argv[1:]
runpy.run_path(sys.argv[0], run_name="__main__")
'''


def _deploy_sh_command(script: str) -> str:
    """deploy.sh's own call of `script`: the uv line and its continuation lines."""
    lines = (_repo_root() / "scripts" / "deploy.sh").read_text().splitlines()
    start = next(i for i, l in enumerate(lines) if f'"$SCRIPT_DIR/{script}"' in l and "uv run" in l)
    end = start
    while lines[end].rstrip().endswith("\\"):
        end += 1
    return "\n".join(lines[start:end + 1])


@pytest.mark.parametrize("value", ["-ops", "--g1e-group", "two words", "k=v", "a=b=c", "- x=y"], ids=repr)
@pytest.mark.parametrize("script", sorted(_DEPLOY_SH_FORWARDS))
def test_wi_m2_15_deploy_sh_forwards_every_value_to_the_python_cli_exactly(tmp_path, script, value):
    """Review r1 (revision 6): deploy.sh passes each value as one --name=value
    argument, so argparse gets it exactly, even one that starts with "-" or holds
    "=" or spaces. Runs deploy.sh's own command line in bash against the real
    script's parser."""
    import json
    import re
    import subprocess
    import sys

    command = _deploy_sh_command(script)
    forwards = _DEPLOY_SH_FORWARDS[script]
    # The table names every option of the command.
    options = re.findall(r'--([a-z0-9-]+)( |=)"\$([A-Z0-9_]+)"', command)
    assert sorted(var for _name, _sep, var in options) == sorted(forwards)

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    recorder, out = tmp_path / "recorder.py", tmp_path / "parsed.json"
    recorder.write_text(_ARGPARSE_RECORDER)
    (bin_dir / "uv").write_text(f'#!/bin/sh\nshift 3\nexec "{sys.executable}" "{recorder}" "{out}" "$@"\n')
    (bin_dir / "uv").chmod(0o755)
    env = {var: f"{value}{i}" for i, var in enumerate(forwards)}
    proc = subprocess.run(
        ["bash", "-c", f'SCRIPT_DIR="{_repo_root() / "scripts"}"\n{command}'],
        env={"PATH": f"{bin_dir}:/usr/bin:/bin", "PYTHONPATH": str(_repo_root()), **env},
        capture_output=True, text=True,
    )

    assert proc.returncode == 0 and out.exists(), proc.stdout + proc.stderr
    parsed = json.loads(out.read_text())
    assert {dest: parsed[dest] for dest in forwards.values()} == {forwards[var]: v for var, v in env.items()}
    # And each is one --name="$VAR" argument, for values the cases above don't try.
    assert all(sep == "=" for _name, sep, _var in options), command


_REFUSED_FOLDERS = [
    "/Shared", "/Shared/g1e", "/Workspace/Shared/x", "relative/path",
    # Aliases: normalized, these are under /Shared.
    "/Users/x/../../Shared/g1e", "/Workspace//Shared/g1e", "//Shared/g1e", "/Users/x/./g1e", "/",
    # Characters outside the allow-list: shell, sed and YAML syntax.
    "/Users/other/Finance & Ops", "/Users/x/a|b", "/Users/x/$(id)", "/Users/x/a`b", '/Users/x/a"b',
    "/Users/x/a\\b", "/Users/x/a;b", "/Users/x/it's", "/Users/x/a\nb", "/Users/x/a*b", "/Users/x/a#b",
    # Review r3: a repeated /Workspace prefix (ambiguous; one strip left /Shared),
    # and placeholder-shaped values (re-expanded, or left unresolved).
    "/Workspace/Workspace/Shared/g1e", "/Workspace/Workspace/Users/x/g1e", "/Workspace",
    "/Users/other/__G1E_EVAL_SECRET_SCOPE__", "/Users/x/__OPS__", "/Users/x/a__B1__c",
]
# Accepted, and round-tripped through every step: spaces, "@", "+", ".", "_", "-".
_ACCEPTED_FOLDERS = [
    "/Users/other/My g1e",
    "/Users/a.b+eval@example.com/Finance Ops-2",
    "/Users/x_y/g1e.v2",
]
# Inputs that are accepted, in every spelling a caller may pass: canonicalizing
# again must give the same value.
_IDEMPOTENCE_INPUTS = [
    "/Users/other/My g1e", "/Users/other/My g1e/", "/Workspace/Users/other/My g1e",
    "/Users/a.b+eval@example.com/Finance Ops-2", "/Workspace/Users/x_y/g1e.v2/", "/Users/x/Workspace/g1e",
    "/Users/x/a_b_c", "/Users/x/__", "/Users/x/a__b",
]


def test_wi_m2_15_deploy_config_refuses_the_same_folders_as_the_notebook(tmp_path):
    import shutil
    import subprocess

    (tmp_path / "scripts" / "deploy_lib").mkdir(parents=True)
    shutil.copy(_repo_root() / "scripts" / "deploy-config.sh", tmp_path / "scripts")
    shutil.copy(_repo_root() / "scripts" / "deploy_lib" / "config.py", tmp_path / "scripts" / "deploy_lib")
    _g1e_project_python(tmp_path)

    def _resolve(env: dict) -> tuple[int, str]:
        proc = subprocess.run(
            ["bash", "-c", 'source scripts/deploy-config.sh && _g1e_check_settings && '
                           'echo "[$G1E_EXPERIMENT_FOLDER]"'],
            env={"PATH": "/usr/bin:/bin:/usr/local/bin", "GENIE_WAREHOUSE_ID": "w", "GENIE_CATALOG": "c", **env},
            capture_output=True, text=True, cwd=tmp_path,
        )
        return proc.returncode, proc.stdout.strip()

    assert _resolve({}) == (0, "[]")
    assert _resolve({"GENIE_G1E_EXPERIMENT_FOLDER": "/Users/sp/g1e"}) == (0, "[/Users/sp/g1e]")
    for bad in _REFUSED_FOLDERS:
        assert _resolve({"GENIE_G1E_EXPERIMENT_FOLDER": bad})[0] != 0, bad


@pytest.mark.parametrize("project_python", [True, False])
def test_wi_m2_15_deploy_config_runs_config_py_on_the_project_python(tmp_path, project_python):
    """_g1e_check_settings runs config.py on .venv/bin/python, else through
    `uv run --frozen --project`, never a bare python3 (the bundle guard's rule)."""
    import shutil
    import subprocess

    (tmp_path / "scripts" / "deploy_lib").mkdir(parents=True)
    shutil.copy(_repo_root() / "scripts" / "deploy-config.sh", tmp_path / "scripts")
    shutil.copy(_repo_root() / "scripts" / "deploy_lib" / "config.py", tmp_path / "scripts" / "deploy_lib")
    bin_dir, calls = tmp_path / "bin", tmp_path / "calls.log"
    bin_dir.mkdir()
    (bin_dir / "python3").write_text(f'#!/bin/sh\necho "python3 $*" >> "{calls}"\nexit 99\n')
    if project_python:
        _g1e_project_python(tmp_path)
    else:
        import sys

        (bin_dir / "uv").write_text(f'#!/bin/sh\necho "uv $1 $2 $3 $4 $5" >> "{calls}"\nshift 5\nexec "{sys.executable}" "$@"\n')
    for name in ("python3", "uv"):
        if (bin_dir / name).exists():
            (bin_dir / name).chmod(0o755)
    proc = subprocess.run(
        ["bash", "-c", 'source scripts/deploy-config.sh && _g1e_check_settings && echo "$G1E_ENABLED"'],
        env={"PATH": f"{bin_dir}:/usr/bin:/bin", "GENIE_WAREHOUSE_ID": "w", "GENIE_CATALOG": "c",
             "GENIE_ONE_EVAL_ENABLED": "true", "GENIE_G1E_EXPERIMENT_FOLDER": "/Users/x/g1e"},
        capture_output=True, text=True, cwd=tmp_path,
    )

    assert proc.returncode == 0, proc.stderr
    assert proc.stdout.strip() == "true"
    recorded = calls.read_text().splitlines() if calls.exists() else []
    assert not [c for c in recorded if c.startswith("python3")]
    if not project_python:
        assert recorded and all(c == f"uv run --frozen --project {tmp_path} python" for c in recorded)


@pytest.mark.parametrize("folder", _REFUSED_FOLDERS)
def test_wi_m2_15_config_refuses_a_folder_the_contract_forbids(folder):
    cfg = InstallConfig(app_name="a", catalog="c", warehouse_id="w", repo_root="/tmp", g1e_experiment_folder=folder)
    with pytest.raises(ValueError, match="g1e_experiment_folder"):
        cfg.validate()


@pytest.mark.parametrize("folder", _REFUSED_FOLDERS)
def test_wi_m2_15_the_terminal_cli_refuses_the_same_folders(folder):
    import subprocess
    import sys

    cli = _repo_root() / "scripts" / "deploy_lib" / "config.py"
    proc = subprocess.run(
        [sys.executable, str(cli), "g1e-experiment-folder", folder, "sp-1"], capture_output=True, text=True,
    )
    assert proc.returncode == 2 and proc.stdout == ""
    assert "g1e_experiment_folder" in proc.stderr


def test_wi_m2_15_one_resolved_folder_on_both_paths():
    import subprocess
    import sys

    from scripts.deploy_lib.config import resolve_g1e_experiment_folder

    cli = _repo_root() / "scripts" / "deploy_lib" / "config.py"
    for given, expected in [
        ("", "/Users/sp-123/genie-one-eval"),
        (" /Users/other/g1e/ ", "/Users/other/g1e"),
        # One spelling everywhere: the object path, without /Workspace.
        ("/Workspace/Users/other/g1e", "/Users/other/g1e"),
    ]:
        assert resolve_g1e_experiment_folder(given, "sp-123") == expected
        out = subprocess.run(
            [sys.executable, str(cli), "g1e-experiment-folder", given, "sp-123"],
            capture_output=True, text=True, check=True,
        ).stdout.strip()
        assert out == expected


def test_wi_m2_15_experiment_folder_acl_follows_permissions_md():
    from scripts.deploy_lib.uc import experiment_folder_acl

    assert experiment_folder_acl("sp-1", "") == [
        {"service_principal_name": "sp-1", "permission_level": "CAN_MANAGE"},
        {"group_name": "admins", "permission_level": "CAN_READ"},
    ]
    assert experiment_folder_acl("sp-1", " evaluators ")[-1] == {
        "group_name": "evaluators", "permission_level": "CAN_READ",
    }
    assert len(experiment_folder_acl("sp-1", "admins")) == 2


def test_wi_m2_15_ensure_experiment_folder_creates_it_and_sets_permissions():
    from scripts.deploy_lib.uc import experiment_folder_acl

    w = _RecordingApi()

    assert g1e_job.ensure_g1e_experiment_folder(w, "/Users/sp-1/genie-one-eval", "sp-1", "evaluators") == []
    methods = [(m, p.split("?")[0]) for m, p, _ in w.calls]
    assert methods == [
        ("POST", "/api/2.0/workspace/mkdirs"),
        ("GET", "/api/2.0/workspace/get-status"),
        ("PATCH", "/api/2.0/permissions/directories/42"),
    ]
    assert w.calls[0][2] == {"path": "/Users/sp-1/genie-one-eval"}
    assert w.calls[2][2] == {"access_control_list": experiment_folder_acl("sp-1", "evaluators")}


def test_wi_m2_15_a_folder_failure_is_reported_not_raised():
    w = _RecordingApi(fail={("POST", "/api/2.0/workspace/mkdirs"): PermissionError("PERMISSION_DENIED: no")})

    problems = g1e_job.ensure_g1e_experiment_folder(w, "/Users/sp-1/genie-one-eval", "sp-1", "")
    assert len(problems) == 1 and "PERMISSION_DENIED" in problems[0]


class _InstallerWorkspace(_RecordingApi):
    """_RecordingApi plus what run_install reads from the client."""

    def __init__(self, **kwargs):
        from types import SimpleNamespace

        super().__init__(**kwargs)
        self.current_user = SimpleNamespace(me=lambda: SimpleNamespace(user_name="deployer@example.com"))
        self.config = SimpleNamespace(host="https://workspace.example.com")

    def get_workspace_id(self):
        return 1234567890


def _run_offline_install(monkeypatch, w, **cfg_kwargs):
    """run_install with every workspace step faked except the folder and
    scope steps, which run for real against `w`. Returns (result, rendered
    app.yaml, status lines)."""
    from types import SimpleNamespace

    from scripts.deploy_lib import install

    rendered = {}

    def _render(*, template_path, output_workspace_path, replacements, workspace_client):
        rendered["text"] = render_text(Path(template_path).read_text(encoding="utf-8"), replacements)
        return rendered["text"]

    job = SimpleNamespace(job_id=11, run_as_bound=True)
    for name, fake in {
        "preflight_deployment": lambda root: None,
        "ensure_app": lambda w, cfg: None,
        "get_app_service_principal": lambda w, app_name: {"client_id": "sp-1"},
        "prepare_workspace_source": lambda w, cfg, user: "/Workspace/Users/deployer/src",
        "ensure_uc_objects_and_grants": lambda w, cfg, sp: {},
        "ensure_gso_job": lambda w, cfg, sp, user: job,
        "ensure_g1e_job": lambda w, cfg, sp, user: SimpleNamespace(job_id=22, run_as_bound=True),
        "ensure_g1e_generate_job": lambda w, cfg, sp, user: SimpleNamespace(job_id=33, run_as_bound=True),
        "render_app_yaml": _render,
        # Access steps are tested separately; faked here.
        "run_g1e_access_steps": lambda *a, **k: SimpleNamespace(trace_app_value=""),
        "setup_advisor": lambda *a, **k: False,
        "patch_app_resources": lambda w, cfg, lakebase: {},
        "deploy_app_from_workspace": lambda w, app_name, source: {},
        "require_successful_deployment": lambda app_name, app: {},
        "optionally_grant_genie_spaces": lambda w, cfg, sp: 0,
        "verify_app_deployment": lambda w, app_name, source: {"app_url": "https://app.example.com"},
    }.items():
        monkeypatch.setattr(install, name, fake)

    # The access group is the installer setting, not the template's.
    cfg_kwargs.setdefault("g1e_group", "evaluators")
    lines = []
    cfg = InstallConfig(
        app_name="genie-workbench", catalog="main", warehouse_id="wh", llm_route="classic",
        lakebase_mode="skip", repo_root=str(_repo_root()), **cfg_kwargs,
    )
    result = install.run_install(w, cfg, status_fn=lines.append)
    return result, rendered["text"], lines


def test_wi_m2_15_run_install_provisions_and_renders_the_m2_settings(monkeypatch):
    from scripts.deploy_lib.uc import experiment_folder_acl

    w = _InstallerWorkspace()

    result, text, lines = _run_offline_install(monkeypatch, w, g1e_experiment_folder="/Users/other/g1e")

    calls = [(m, p.split("?")[0], b) for m, p, b in w.calls]
    assert ("POST", "/api/2.0/workspace/mkdirs", {"path": "/Users/other/g1e"}) in calls
    assert ("PATCH", "/api/2.0/permissions/directories/42",
            {"access_control_list": experiment_folder_acl("sp-1", "evaluators")}) in calls
    assert not any(p == "/api/2.0/secrets/acls/put" for _m, p, _b in w.calls)  # No scope
    # The app reads the same folder the installer provisioned with.
    assert '- name: G1E_EXPERIMENT_FOLDER\n    value: "/Users/other/g1e"' in text
    assert "G1E_EVAL_SECRET_SCOPE" not in text
    assert result["verification"]["g1e_m2_problems"] == []
    assert not any("WARNING" in line for line in lines)
    assert any("GRANT READ METADATA ON CATALOG `<scope-catalog>` TO `sp-1`;" in line for line in lines)


def test_wi_m2_15_run_install_defaults_the_folder_and_never_sets_a_scope(monkeypatch):
    w = _InstallerWorkspace()

    _result, text, _lines = _run_offline_install(monkeypatch, w)

    assert ("POST", "/api/2.0/workspace/mkdirs", {"path": "/Users/sp-1/genie-one-eval"}) in w.calls
    assert not any(p == "/api/2.0/secrets/acls/put" for _m, p, _b in w.calls)
    assert '- name: G1E_EXPERIMENT_FOLDER\n    value: "/Users/sp-1/genie-one-eval"' in text
    assert "G1E_EVAL_SECRET_SCOPE" not in text


def test_wi_m2_15_run_install_reports_failures_with_complete_fix_up_steps(monkeypatch):
    w = _InstallerWorkspace(fail={
        ("POST", "/api/2.0/workspace/mkdirs"): PermissionError("PERMISSION_DENIED: mkdirs"),
    })

    result, text, lines = _run_offline_install(monkeypatch, w)

    problems = result["verification"]["g1e_m2_problems"]
    assert len(problems) == 1 and "PERMISSION_DENIED" in problems[0]
    out = "\n".join(lines)
    assert out.count("WARNING: Genie One Eval (ADR-118: the asking group asks, the app grades) setup incomplete") == 1
    assert "databricks workspace mkdirs /Users/sp-1/genie-one-eval" in out
    assert "databricks api patch /api/2.0/permissions/directories/<object_id>" in out
    assert '"group_name": "evaluators", "permission_level": "CAN_READ"' in out
    assert '"service_principal_name": "sp-1", "permission_level": "CAN_MANAGE"' in out
    assert "put-acl" not in out
    # A failure never blocks the install, and the app still gets the folder.
    assert '- name: G1E_EXPERIMENT_FOLDER\n    value: "/Users/sp-1/genie-one-eval"' in text


@pytest.mark.parametrize("folder", [f for f in _REFUSED_FOLDERS if f.strip()])
def test_wi_m2_15_run_install_refuses_a_bad_folder_before_creating_anything(folder, monkeypatch):
    w = _InstallerWorkspace()
    with pytest.raises(ValueError, match="g1e_experiment_folder"):
        _run_offline_install(monkeypatch, w, g1e_experiment_folder=folder)
    assert w.calls == []


def test_wi_m2_15_rendering_is_one_pass_and_never_rescans_an_inserted_value(tmp_path):
    import subprocess
    import sys

    from scripts.deploy_lib.config import substitute_placeholders

    # Review r3: sequential replacement turned the folder's text into the scope.
    template = 'f: "__A__"\ns: "__B__"\nother: "__C__"\n'
    assert substitute_placeholders(template, {"A": "/Users/x/__B__", "B": "g1e"}) == (
        'f: "/Users/x/__B__"\ns: "g1e"\nother: "__C__"\n'
    )
    # The notebook renderer: same one pass, and "unresolved" means the template's.
    assert render_text(template, {"A": "/Users/x/__B__", "B": "g1e", "C": ""}) == (
        'f: "/Users/x/__B__"\ns: "g1e"\nother: ""\n'
    )
    with pytest.raises(ValueError, match="__C__"):
        render_text(template, {"A": "a", "B": "b"})
    # The terminal render: one call, the same function.
    source, target = tmp_path / "app.yaml", tmp_path / "app.yaml.patched"
    source.write_text(template)
    cli = _repo_root() / "scripts" / "deploy_lib" / "config.py"
    subprocess.run(
        [sys.executable, str(cli), "render-app-yaml", str(source), str(target), "A=/Users/x/__B__", "B=g1e", "C="],
        check=True,
    )
    assert target.read_text() == 'f: "/Users/x/__B__"\ns: "g1e"\nother: ""\n'
    # And it refuses a template placeholder no value names, writing nothing.
    other = tmp_path / "other.yaml"
    proc = subprocess.run([sys.executable, str(cli), "render-app-yaml", str(source), str(other), "A=a", "B=b"],
                          capture_output=True, text=True)
    assert proc.returncode == 2 and "__C__" in proc.stderr and not other.exists()


@pytest.mark.parametrize("given", _IDEMPOTENCE_INPUTS)
def test_wi_m2_15_canonicalization_is_idempotent_across_every_caller(given, monkeypatch):
    import subprocess
    import sys

    yaml = pytest.importorskip("yaml")
    from scripts.deploy_lib.config import canonical_g1e_experiment_folder, resolve_g1e_experiment_folder
    from scripts.deploy_lib.workspace_source import workspace_api_path

    once = canonical_g1e_experiment_folder(given)
    assert canonical_g1e_experiment_folder(once) == once
    assert resolve_g1e_experiment_folder(once, "sp-1") == resolve_g1e_experiment_folder(given, "sp-1") == once
    assert not once.startswith("/Workspace/") and not once.startswith("/Shared")
    # The notebook provisioning helper leaves the canonical value as it is.
    assert workspace_api_path(once) == once

    cli = _repo_root() / "scripts" / "deploy_lib" / "config.py"
    def _cli(value):
        return subprocess.run(
            [sys.executable, str(cli), "g1e-experiment-folder", value, "sp-1"], capture_output=True, text=True, check=True,
        ).stdout.strip()
    assert _cli(given) == _cli(_cli(given)) == once

    # Notebook: the folder created is the folder rendered.
    w = _InstallerWorkspace()
    _result, text, _lines = _run_offline_install(monkeypatch, w, g1e_experiment_folder=given)
    assert ("POST", "/api/2.0/workspace/mkdirs", {"path": once}) in w.calls
    assert {e["name"]: e.get("value") for e in yaml.safe_load(text)["env"]}["G1E_EXPERIMENT_FOLDER"] == once

    # Terminal: grant_permissions gets deploy.sh's resolved value, and creates exactly it.
    _module, calls = _run_terminal_main(monkeypatch, ["--g1e-experiment-folder", _cli(given)])
    assert ["databricks", "workspace", "mkdirs", once, "--profile", "p"] in calls


def _run_terminal_main(monkeypatch, argv, fail=None):
    """grant_permissions.main with the CLI faked: returns (module, CLI calls)."""
    import sys

    module = _load_terminal_module()
    calls = []
    fail = fail or {}

    def _run(cmd):
        calls.append(cmd)
        for prefix, exc in fail.items():
            if cmd[:len(prefix)] == list(prefix):
                raise exc
        return ""

    def _run_json(cmd):
        calls.append(cmd)
        if cmd[:3] == ["databricks", "apps", "get"]:
            return {"service_principal_client_id": "sp-1"}
        if cmd[:3] == ["databricks", "workspace", "get-status"]:
            return {"object_id": 7}
        return {}

    monkeypatch.setattr(module, "_run", _run)
    monkeypatch.setattr(module, "_run_json", _run_json)
    for name in ("_update_grants", "_verify_required_privileges", "_grant_genie_one_eval", "_grant_watch_system_tables"):
        monkeypatch.setattr(module, name, lambda **k: None)
    # The access group is deploy.sh's GENIE_ONE_EVAL_GROUP, given as an argument.
    if "--g1e-group" not in argv:
        argv = [*argv, "--g1e-group", "evaluators"]
    monkeypatch.setattr(sys, "argv", ["grant_permissions.py", "--profile", "p", "--app-name", "a",
                                      "--catalog", "main", "--schema", "gso", *argv])
    assert module.main() == 0
    return module, calls


def test_wi_m2_15_terminal_path_provisions_the_folder_like_the_notebook(monkeypatch, capsys):
    import json as _json

    from scripts.deploy_lib.uc import experiment_folder_acl

    _module, calls = _run_terminal_main(monkeypatch, ["--g1e-experiment-folder", "/Users/other/g1e"])

    assert ["databricks", "workspace", "mkdirs", "/Users/other/g1e", "--profile", "p"] in calls
    patch = next(c for c in calls if c[:3] == ["databricks", "api", "patch"])
    assert patch[3] == "/api/2.0/permissions/directories/7"
    assert _json.loads(patch[patch.index("--json") + 1]) == {
        "access_control_list": experiment_folder_acl("sp-1", "evaluators"),
    }
    assert not any(c[:3] == ["databricks", "secrets", "put-acl"] for c in calls)  # No scope
    captured = capsys.readouterr()
    assert "Genie One Eval experiment folder ready: /Users/other/g1e" in captured.out
    assert "WARNING: Genie One Eval M2" not in captured.err


def test_wi_m2_15_terminal_path_reports_failures_with_complete_fix_up_steps(monkeypatch, capsys):
    _module, _calls = _run_terminal_main(
        monkeypatch, [],
        fail={("databricks", "workspace", "mkdirs"): RuntimeError("Command failed (1)\nPERMISSION_DENIED")},
    )

    err = capsys.readouterr().err
    assert "WARNING: Genie One Eval (ADR-118: the asking group asks, the app grades) setup incomplete" in err and "PERMISSION_DENIED" in err
    assert "databricks workspace mkdirs /Users/sp-1/genie-one-eval" in err
    assert "databricks api patch /api/2.0/permissions/directories/<object_id>" in err
    assert '"group_name": "evaluators", "permission_level": "CAN_READ"' in err
    assert "put-acl" not in err


def test_wi_m2_15_notebook_passes_the_folder_widget_to_the_config():
    notebook = (_repo_root() / "notebooks" / "install.py").read_text()

    assert 'dbutils.widgets.text("g1e_experiment_folder", "")' in notebook
    assert 'g1e_experiment_folder=dbutils.widgets.get("g1e_experiment_folder").strip(),' in notebook
    assert "g1e_eval_secret_scope" not in notebook  # No scope widget


def test_wi_m2_15_both_paths_take_the_folder_group_from_the_installer_setting(monkeypatch):
    """The folder's CAN_READ goes to the group the app checks: the installer
    setting app.yaml gets, not the template, which holds a placeholder.
    No group means admins only, on both paths."""
    from scripts.deploy_lib import app_yaml
    from scripts.deploy_lib.uc import experiment_folder_acl

    assert not hasattr(app_yaml, "app_yaml_env_value")
    for group in ("", "genie-evaluators"):
        w = _InstallerWorkspace()
        _run_offline_install(monkeypatch, w, g1e_group=group)
        assert ("PATCH", "/api/2.0/permissions/directories/42",
                {"access_control_list": experiment_folder_acl("sp-1", group)}) in w.calls
    import json as _json

    for group in ("", "genie-evaluators"):
        _module, calls = _run_terminal_main(monkeypatch, ["--g1e-group", group])
        patch = next(c for c in calls if c[:3] == ["databricks", "api", "patch"])
        assert _json.loads(patch[patch.index("--json") + 1]) == {"access_control_list": experiment_folder_acl("sp-1", group)}


def _m2_statements(lines):
    return [line for line in lines if not line.startswith("--")]


def test_wi_m2_15_person_sql_is_exactly_the_m2_human_rows_of_permissions_md():
    from scripts.deploy_lib.uc import genie_one_eval_m2_person_sql

    lines = genie_one_eval_m2_person_sql("app-sp")
    # permissions.md §4: statements in §4's order.
    # No evaluation service principal, so no persona grants to it.
    assert _m2_statements(lines) == [
        "GRANT BROWSE ON CATALOG `<scope-catalog>` TO `app-sp`;",
        "GRANT READ METADATA ON CATALOG `<scope-catalog>` TO `app-sp`;",
    ]
    text = "\n".join(lines)
    # Domain membership needs no grant. The effective-permissions grant
    # Effective permissions grant carries §4's comment and optional flag.
    assert "table_tags" in text
    assert "grants, row filters, column masks and ABAC policies in the catalog, and no data" in text
    assert "Optional" in text and "AC-WI-M2-18.4" in text
    assert "[confirm]" not in text
    # The system-table rows are applied by WATCH_SYSTEM_GRANTS, not printed here.
    assert "system." not in "\n".join(_m2_statements(lines))


def test_wi_m2_15_terminal_path_prints_the_read_metadata_statement_and_never_runs_it(monkeypatch, capsys):
    def _refuse(**kwargs):
        raise AssertionError(f"a person-only grant was applied: {kwargs}")

    module = _load_terminal_module()
    monkeypatch.setattr(module, "_update_grants", _refuse)
    monkeypatch.setattr(module, "_sql_exec", _refuse)

    module._print_genie_one_eval_m2_steps(
        principal="app-sp", experiment_folder="/Users/app-sp/genie-one-eval", group="", problems=[],
    )

    out = capsys.readouterr().out
    assert "    GRANT READ METADATA ON CATALOG `<scope-catalog>` TO `app-sp`;" in out.splitlines()


def test_wi_m2_15_m2_system_table_rows_are_all_in_the_watch_grants():
    from scripts.deploy_lib.uc import WATCH_SYSTEM_GRANTS

    for row in [
        ("SCHEMA", "system.access", "USE_SCHEMA"), ("TABLE", "system.access.audit", "SELECT"),
        ("SCHEMA", "system.ai_gateway", "USE_SCHEMA"), ("TABLE", "system.ai_gateway.usage", "SELECT"),
        ("SCHEMA", "system.query", "USE_SCHEMA"), ("TABLE", "system.query.history", "SELECT"),
        ("TABLE", "system.billing.usage", "SELECT"), ("TABLE", "system.billing.list_prices", "SELECT"),
        ("TABLE", "system.access.table_lineage", "SELECT"),
    ]:
        assert row in WATCH_SYSTEM_GRANTS, row


def test_wi_m2_15_person_steps_name_no_secret_and_no_evaluation_identity():
    from scripts.deploy_lib.uc import genie_one_eval_m2_person_steps

    text = "\n".join(genie_one_eval_m2_person_steps())
    # No evaluation identity and no secret scope, so no manual steps for either.
    assert "secret" not in text.lower() and "evaluation service principal" not in text
    assert "mkdirs" not in text and "Domains API" in text


def test_wi_m2_15_fix_steps_are_complete_commands():
    import json as _json
    import shlex

    from scripts.deploy_lib.uc import experiment_folder_acl, genie_one_eval_m2_fix_steps

    steps = genie_one_eval_m2_fix_steps("sp-1", "/Users/other/g1e", "evaluators")
    assert shlex.split(steps[0]) == ["databricks", "workspace", "mkdirs", "/Users/other/g1e"]
    assert shlex.split(steps[1], comments=True) == [
        "databricks", "workspace", "get-status", "/Users/other/g1e", "-o", "json",
    ]
    patch = shlex.split(steps[2])
    assert patch[:4] == ["databricks", "api", "patch", "/api/2.0/permissions/directories/<object_id>"]
    assert patch[4] == "--json" and len(patch) == 6
    assert _json.loads(patch[5]) == {"access_control_list": experiment_folder_acl("sp-1", "evaluators")}
    assert len(steps) == 3 and not any("put-acl" in step for step in steps)


def _deploy_sh_line(text: str) -> str:
    """deploy.sh's own line containing `text`, so a test runs the real command."""
    (line,) = [l.strip() for l in (_repo_root() / "scripts" / "deploy.sh").read_text().splitlines() if text in l]
    return line


@pytest.mark.parametrize("folder", _ACCEPTED_FOLDERS)
def test_wi_m2_15_an_accepted_folder_round_trips_through_every_terminal_step(folder, tmp_path, monkeypatch, capsys):
    """Review r2: resolve, provision, render (deploy.sh's own lines, run in bash)
    and the printed repair commands all carry the value exactly."""
    import json as _json
    import shlex
    import shutil
    import subprocess

    yaml = pytest.importorskip("yaml")
    from scripts.deploy_lib.uc import experiment_folder_acl

    scripts = tmp_path / "scripts"
    (scripts / "deploy_lib").mkdir(parents=True)
    shutil.copy(_repo_root() / "scripts" / "deploy-config.sh", scripts)
    shutil.copy(_repo_root() / "scripts" / "deploy_lib" / "config.py", scripts / "deploy_lib")
    shutil.copy(_repo_root() / "app.yaml", tmp_path / "app.yaml")
    _g1e_project_python(tmp_path)
    patched = tmp_path / "app.yaml.patched"
    env = {"PATH": "/usr/bin:/bin:/usr/local/bin", "GENIE_WAREHOUSE_ID": "w", "GENIE_CATALOG": "c",
           "GENIE_G1E_EXPERIMENT_FOLDER": folder,
           "SCRIPT_DIR": str(scripts), "SP_CLIENT_ID": "sp-1"}
    resolve = _deploy_sh_line("g1e-experiment-folder \"$G1E_EXPERIMENT_FOLDER\" \"$SP_CLIENT_ID\")")
    resolve = resolve.removeprefix("if ! ").removesuffix("; then")
    script = "\n".join([
        "set -e", "source scripts/deploy-config.sh", "_g1e_check_settings", resolve,
        *[line for line in _DEPLOY_SH_RESOLVED if not line.startswith("G1E_EXPERIMENT_FOLDER=")],
        _deploy_sh_render_block(), 'printf %s "$G1E_EXPERIMENT_FOLDER"',
    ])
    proc = subprocess.run(["bash", "-c", script], env=env, capture_output=True, text=True, cwd=tmp_path)
    assert proc.returncode == 0, proc.stderr
    assert proc.stdout == folder
    import re

    rendered = patched.read_text()
    # deploy.sh's own render leaves nothing: no residue such as
    # "Finance __G1E_EXPERIMENT_FOLDER__ Ops".
    assert re.findall(r"__[A-Z0-9_]+__", rendered) == []
    rendered_env = {e["name"]: e.get("value") for e in yaml.safe_load(rendered)["env"]}
    assert rendered_env["G1E_EXPERIMENT_FOLDER"] == folder
    assert "G1E_EVAL_SECRET_SCOPE" not in rendered_env  # Removed in job_params 1.6

    # Provisioning (grant_permissions.main) gets the value as one argument;
    # the printed repair commands split back to exactly the same arguments.
    _module, calls = _run_terminal_main(
        monkeypatch, ["--g1e-experiment-folder", folder],
        fail={("databricks", "api", "patch"): RuntimeError("Command failed (1)\nPERMISSION_DENIED")},
    )
    assert ["databricks", "workspace", "mkdirs", folder, "--profile", "p"] in calls
    err = capsys.readouterr().err
    commands = [l.strip() for l in err.splitlines() if l.strip().startswith("databricks ")]
    assert shlex.split(commands[0]) == ["databricks", "workspace", "mkdirs", folder]
    assert shlex.split(commands[1], comments=True) == ["databricks", "workspace", "get-status", folder, "-o", "json"]
    patch = shlex.split(commands[2])
    assert _json.loads(patch[5]) == {"access_control_list": experiment_folder_acl("sp-1", "evaluators")}
    assert not any("put-acl" in command for command in commands)  # No scope


@pytest.mark.parametrize("folder", _ACCEPTED_FOLDERS)
def test_wi_m2_15_an_accepted_folder_round_trips_through_every_notebook_step(folder, monkeypatch):
    import shlex

    yaml = pytest.importorskip("yaml")
    w = _InstallerWorkspace(fail={("PATCH", "/api/2.0/permissions/directories/"): PermissionError("PERMISSION_DENIED")})

    result, text, lines = _run_offline_install(monkeypatch, w, g1e_experiment_folder=folder)

    assert ("POST", "/api/2.0/workspace/mkdirs", {"path": folder}) in w.calls
    assert {e["name"]: e.get("value") for e in yaml.safe_load(text)["env"]}["G1E_EXPERIMENT_FOLDER"] == folder
    commands = [l.strip() for l in lines if l.strip().startswith("databricks ")]
    assert shlex.split(commands[0]) == ["databricks", "workspace", "mkdirs", folder]
    assert len(result["verification"]["g1e_m2_problems"]) == 1


def test_wi_m2_15_a_workspace_prefixed_folder_is_one_value_in_the_api_and_the_app(monkeypatch):
    yaml = pytest.importorskip("yaml")
    w = _InstallerWorkspace()

    _result, text, _lines = _run_offline_install(monkeypatch, w, g1e_experiment_folder="/Workspace/Users/x_y/g1e.v2")

    assert ("POST", "/api/2.0/workspace/mkdirs", {"path": "/Users/x_y/g1e.v2"}) in w.calls
    assert {e["name"]: e.get("value") for e in yaml.safe_load(text)["env"]}["G1E_EXPERIMENT_FOLDER"] == "/Users/x_y/g1e.v2"


@pytest.mark.parametrize("folder", [f for f in _REFUSED_FOLDERS if f.strip()])
def test_wi_m2_15_a_refused_folder_stops_the_terminal_path_before_provisioning(folder, monkeypatch):
    module = _load_terminal_module()
    called = []
    monkeypatch.setattr(module, "_provision_genie_one_eval_m2", lambda **k: called.append(k) or [])
    monkeypatch.setattr(module, "_run_json", lambda cmd: {"service_principal_client_id": "sp-1"})
    for name in ("_update_grants", "_verify_required_privileges", "_grant_genie_one_eval", "_grant_watch_system_tables"):
        monkeypatch.setattr(module, name, lambda **k: None)
    import sys

    monkeypatch.setattr(sys, "argv", ["grant_permissions.py", "--profile", "p", "--app-name", "a",
                                      "--catalog", "main", "--schema", "gso", "--g1e-experiment-folder", folder])
    with pytest.raises(ValueError, match="g1e_experiment_folder"):
        module.main()
    assert called == []


# ── Install-time access steps ────────────────────

ACCOUNT_ID = "8f3a1c2e-1111-4222-8333-944455566677"
ASK_NAME = "Genie One Eval tester"
GROUPS_PATH = "/api/2.0/account/scim/v2/Groups"
RULES_PATH = "/api/2.0/preview/accounts/access-control/rule-sets"
APP_SP = "app-sp-application-id"
ADMIN = "admin@example.com"
ASSUMERS = [f"servicePrincipals/{APP_SP}", f"users/{ADMIN}"]
MANAGER_RULE = {"role": "roles/group.manager", "principals": ["groups/managers"]}
VIEW = "cat.genie_one_eval.g1e_genie_one_trace"
RIG_VIEW = "c.genie_one_eval.g1e_genie_one_trace"


class _AccessWorkspace:
    """A workspace client for the access steps. Each REST call is routed by method and path prefix and recorded. A SQL
    statement that starts with one of `sql_fail` raises; the other statements succeed."""

    def __init__(self, routes, *, table_type="TABLE", sql_fail=()):
        self.routes = routes
        self.calls = []
        self.sql = []
        self.sql_fail = tuple(sql_fail)
        self.api_client = self
        self.tables = SimpleNamespace(
            get=lambda full_name: SimpleNamespace(table_type=SimpleNamespace(value=table_type))
        )
        self.current_user = SimpleNamespace(me=lambda: SimpleNamespace(user_name=ADMIN))

    def do(self, *, method, path, body=None):
        self.calls.append((method, path, body))
        if method == "POST" and path == "/api/2.0/sql/statements":
            statement = body["statement"]
            self.sql.append(statement)
            if any(statement.startswith(prefix) for prefix in self.sql_fail):
                raise RuntimeError("PERMISSION_DENIED: the user doesn't have permission")
            return {"status": {"state": "SUCCEEDED"}}
        for (route_method, prefix), handler in self.routes.items():
            if route_method == method and path.startswith(prefix):
                return handler(path, body)
        raise AssertionError(f"unexpected call: {method} {path}")

    def methods(self) -> list[str]:
        return [method for method, _path, _body in self.calls]


def _seq(*replies):
    """A handler that returns each reply in turn, the last one again after that; an exception reply is raised."""
    items = list(replies)

    def handler(path, body):
        item = items.pop(0) if len(items) > 1 else items[0]
        if isinstance(item, Exception):
            raise item
        return item

    return handler


def _rules(*rules, etag="e1"):
    return {"etag": etag, "grant_rules": list(rules)}


def _trace_cfg(trace: str):
    return InstallConfig(app_name="a", catalog="cat", warehouse_id="wh", g1e_trace_table=trace).normalized()


def test_a_default_group_that_exists_is_used_as_it_is_without_a_prompt_or_a_write():
    w = _AccessWorkspace({("GET", GROUPS_PATH): _seq({"Resources": [{"id": "g-1", "displayName": ASK_NAME}]})})
    asked, msgs = [], []
    result = ensure_default_ask_group(
        w, ASK_NAME, confirm=lambda q: asked.append(q) or True, ask_existing=lambda n: "", status=msgs.append,
    )
    assert result == AskGroup(ASK_NAME, "g-1")
    assert asked == []
    assert w.methods() == ["GET"]
    assert any("used as it is" in m for m in msgs)


def test_ar1_the_admin_is_added_as_a_member_of_the_default_group_after_a_yes():
    """A person may start a run only as a group they're a member of; the installer adds the admin, asked."""
    w = _AccessWorkspace({
        ("GET", GROUPS_PATH + "/g-1"): _seq({"members": [{"value": "someone-else"}]}),
        ("PATCH", GROUPS_PATH + "/g-1"): _seq({}),
    })
    asked, msgs = [], []
    got = admin_member_of_default_group(w, AskGroup(ASK_NAME, "g-1"), ADMIN, "u-1",
                                        confirm=lambda q: asked.append(q) or True, status=msgs.append)
    assert got == "added"
    assert asked == [f"Add you as a member of '{ASK_NAME}'?"]
    patch = [c for c in w.calls if c[0] == "PATCH"]
    assert patch[0][2]["Operations"] == [{"op": "add", "path": "members", "value": [{"value": "u-1"}]}]


def test_ar1_no_member_is_added_without_a_yes_and_an_existing_member_is_left_alone():
    w = _AccessWorkspace({("GET", GROUPS_PATH + "/g-1"): _seq({"members": []})})
    msgs = []
    got = admin_member_of_default_group(w, AskGroup(ASK_NAME, "g-1"), ADMIN, "u-1",
                                        confirm=lambda q: False, status=msgs.append)
    assert got == "declined" and "PATCH" not in w.methods()
    assert any("Ask the manager" in m for m in msgs)
    w2 = _AccessWorkspace({("GET", GROUPS_PATH + "/g-1"): _seq({"members": [{"value": "u-1"}]})})
    asked = []
    assert admin_member_of_default_group(w2, AskGroup(ASK_NAME, "g-1"), ADMIN, "u-1",
                                         confirm=lambda q: asked.append(q) or True, status=lambda m: None) == "already"
    assert asked == [] and w2.methods() == ["GET"]


def test_a_missing_default_group_is_described_and_not_created_without_a_yes():
    w = _AccessWorkspace({
        ("GET", GROUPS_PATH): _seq({"Resources": []}),
        ("POST", GROUPS_PATH): _seq({"id": "g-new"}),
    })
    asked, msgs = [], []
    result = ensure_default_ask_group(
        w, ASK_NAME, confirm=lambda q: asked.append(q) or False, ask_existing=lambda n: "", status=msgs.append,
    )
    assert result == AskGroup()
    assert w.methods() == ["GET"]
    assert asked == [f"Create the account group '{ASK_NAME}'?"]
    described = " ".join(msgs)
    assert (
        f"creates the account group `{ASK_NAME}`, with no members and no data access; "
        "the scope's grants give it access"
    ) in described
    assert "Not created" in described


def test_a_confirmed_creation_assigns_the_workspace_and_entitlements_and_a_second_run_finds_the_group():
    w = _AccessWorkspace({
        ("GET", GROUPS_PATH): _seq({"Resources": []}, {"Resources": [{"id": "g-new", "displayName": ASK_NAME}]}),
        ("POST", GROUPS_PATH): _seq({"id": "g-new"}),
        ("PUT", "/api/2.0/preview/permissionassignments/principals/"): _seq({}),
        ("PATCH", "/api/2.0/preview/scim/v2/Groups/"): _seq({}),
    })
    first = ensure_default_ask_group(
        w, ASK_NAME, confirm=lambda q: True, ask_existing=lambda n: "", status=lambda m: None,
    )
    assert first == AskGroup(ASK_NAME, "g-new")
    assert ("POST", GROUPS_PATH, {"displayName": ASK_NAME}) in w.calls
    assert ("PUT", "/api/2.0/preview/permissionassignments/principals/g-new", {"permissions": ["USER"]}) in w.calls
    (patch,) = [c for c in w.calls if c[0] == "PATCH"]
    assert patch[1] == "/api/2.0/preview/scim/v2/Groups/g-new"
    assert patch[2]["Operations"][0]["value"] == [{"value": "workspace-access"}, {"value": "databricks-sql-access"}]

    second = ensure_default_ask_group(
        w, ASK_NAME, confirm=lambda q: True, ask_existing=lambda n: "", status=lambda m: None,
    )
    assert second == AskGroup(ASK_NAME, "g-new")
    assert w.methods().count("POST") == 1


def test_a_user_who_cannot_create_a_group_is_asked_to_name_an_existing_one():
    w = _AccessWorkspace({
        ("GET", GROUPS_PATH): _seq({"Resources": []}, {"Resources": [{"id": "g-ops", "displayName": "Ops Team"}]}),
        ("POST", GROUPS_PATH): _seq(RuntimeError("PERMISSION_DENIED: account admin required")),
    })
    asked_for = []
    result = ensure_default_ask_group(
        w,
        ASK_NAME,
        confirm=lambda q: True,
        ask_existing=lambda n: asked_for.append(n) or "Ops Team",
        status=lambda m: None,
    )
    assert result == AskGroup("Ops Team", "g-ops")
    assert asked_for == [ASK_NAME]
    assert "PUT" not in w.methods()


def test_a_refused_creation_with_no_existing_group_named_sets_nothing():
    w = _AccessWorkspace({
        ("GET", GROUPS_PATH): _seq({"Resources": []}),
        ("POST", GROUPS_PATH): _seq(RuntimeError("PERMISSION_DENIED")),
    })
    msgs = []
    result = ensure_default_ask_group(
        w, ASK_NAME, confirm=lambda q: True, ask_existing=lambda n: "", status=msgs.append,
    )
    assert result == AskGroup()
    assert any("No existing group was named" in m for m in msgs)


def test_act_as_adds_the_two_principals_keeps_every_other_rule_and_reads_back():
    readback = _rules(MANAGER_RULE, {"role": ASSUMER_ROLE, "principals": ASSUMERS}, etag="e2")
    w = _AccessWorkspace({
        ("GET", RULES_PATH): _seq(_rules(MANAGER_RULE), readback),
        ("PUT", RULES_PATH): _seq({}),
    })
    result = act_as_default_group(w, ACCOUNT_ID, "g-1", ASK_NAME, ASSUMERS, status=lambda m: None)
    assert result == "granted"
    (put,) = [c for c in w.calls if c[0] == "PUT"]
    assert put[2]["name"] == f"accounts/{ACCOUNT_ID}/groups/g-1/ruleSets/default"
    assert put[2]["rule_set"]["etag"] == "e1"
    assert put[2]["rule_set"]["grant_rules"] == [MANAGER_RULE, {"role": ASSUMER_ROLE, "principals": ASSUMERS}]


def test_act_as_joins_an_existing_assumer_rule_without_a_second_rule_or_dropping_a_principal():
    existing = {"role": ASSUMER_ROLE, "principals": ["users/someone@example.com"]}
    merged = {"role": ASSUMER_ROLE, "principals": ["users/someone@example.com", *ASSUMERS]}
    w = _AccessWorkspace({
        ("GET", RULES_PATH): _seq(_rules(MANAGER_RULE, existing), _rules(MANAGER_RULE, merged, etag="e2")),
        ("PUT", RULES_PATH): _seq({}),
    })
    assert act_as_default_group(w, ACCOUNT_ID, "g-1", ASK_NAME, ASSUMERS, status=lambda m: None) == "granted"
    (put,) = [c for c in w.calls if c[0] == "PUT"]
    assert put[2]["rule_set"]["grant_rules"] == [MANAGER_RULE, merged]


def test_act_as_already_in_place_writes_nothing():
    rules = _rules(MANAGER_RULE, {"role": ASSUMER_ROLE, "principals": ASSUMERS})
    w = _AccessWorkspace({("GET", RULES_PATH): _seq(rules), ("PUT", RULES_PATH): _seq({})})
    assert act_as_default_group(w, ACCOUNT_ID, "g-1", ASK_NAME, ASSUMERS, status=lambda m: None) == "already"
    assert "PUT" not in w.methods()


def test_act_as_reads_again_once_after_a_stale_etag():
    w = _AccessWorkspace({
        ("GET", RULES_PATH): _seq(
            _rules(MANAGER_RULE, etag="e1"),
            _rules(MANAGER_RULE, etag="e2"),
            _rules(MANAGER_RULE, {"role": ASSUMER_ROLE, "principals": ASSUMERS}, etag="e3"),
        ),
        ("PUT", RULES_PATH): _seq(RuntimeError("the etag doesn't match the rule set"), {}),
    })
    assert act_as_default_group(w, ACCOUNT_ID, "g-1", ASK_NAME, ASSUMERS, status=lambda m: None) == "granted"
    assert [c[2]["rule_set"]["etag"] for c in w.calls if c[0] == "PUT"] == ["e1", "e2"]


def test_a_refused_act_as_is_said_in_words_and_nothing_is_retried():
    w = _AccessWorkspace({
        ("GET", RULES_PATH): _seq(_rules(MANAGER_RULE)),
        ("PUT", RULES_PATH): _seq(RuntimeError("PERMISSION_DENIED: access-management scope")),
    })
    msgs = []
    assert act_as_default_group(w, ACCOUNT_ID, "g-1", ASK_NAME, ASSUMERS, status=msgs.append) == "refused"
    assert w.methods().count("PUT") == 1
    assert any("Assume permission" in m for m in msgs)


def test_users_get_can_view_on_the_code_folder_and_nothing_else_changes():
    w = _AccessWorkspace({
        ("GET", "/api/2.0/workspace/get-status"): _seq({"object_id": 77}),
        ("PATCH", "/api/2.0/permissions/directories/77"): _seq({}),
    })
    folder = "/Workspace/Users/admin@example.com/.genie-workbench-deploy/a/g1e"
    assert grant_users_can_view(w, folder, status=lambda m: None) is True
    (patch,) = [c for c in w.calls if c[0] == "PATCH"]
    assert patch[2] == {"access_control_list": [{"group_name": "users", "permission_level": "CAN_READ"}]}


def _schema_grants(*assignments):
    return {"privilege_assignments": [{"principal": p, "privileges": privs} for p, privs in assignments]}


def test_a_grant_that_lets_users_read_the_engine_schema_is_named_for_its_owner_and_never_revoked():
    grants = _schema_grants(("users", ["USE_SCHEMA", "SELECT"]), ("account users", []), ("admins", ["ALL_PRIVILEGES"]))
    w = _AccessWorkspace({("GET", "/api/2.1/unity-catalog/permissions/schema/"): _seq(grants)})
    msgs = []
    lines = engine_schema_check(w, "cat", "genie_one_eval", status=msgs.append)
    assert lines == ["REVOKE SELECT, USE SCHEMA ON SCHEMA `cat`.`genie_one_eval` FROM `users`;"]
    assert w.methods() == ["GET"]
    assert any("Left for the catalog owner" in m for m in msgs)


def test_a_clean_engine_schema_has_nothing_to_report():
    grants = _schema_grants(("users", []), ("account users", ["READ_VOLUME"]))
    w = _AccessWorkspace({("GET", "/api/2.1/unity-catalog/permissions/schema/"): _seq(grants)})
    msgs = []
    assert engine_schema_check(w, "cat", "genie_one_eval", status=msgs.append) == []
    assert any("Nothing to do" in m for m in msgs)


def test_an_unset_trace_table_is_off_and_runs_nothing():
    w = _AccessWorkspace({})
    assert ensure_trace_view(w, _trace_cfg(""), app_sp=APP_SP, admin=ADMIN, warehouse_id="wh",
                             status=lambda m: None) == ""
    assert w.calls == []


def test_a_trace_table_becomes_the_filtered_view_with_the_owners_grant_first():
    w = _AccessWorkspace({}, table_type="TABLE")
    msgs = []
    value = ensure_trace_view(
        w, _trace_cfg("trace_cat.trace_sch.trace_tbl"), app_sp=APP_SP, admin=ADMIN, warehouse_id="wh",
        status=msgs.append,
    )
    assert value == VIEW
    owner, create, *app = w.sql
    assert owner == f"GRANT SELECT ON TABLE `cat`.`genie_one_eval`.`observations` TO `{ADMIN}`"
    assert create.startswith("CREATE OR REPLACE VIEW `cat`.`genie_one_eval`.`g1e_genie_one_trace` AS")
    assert "FROM `trace_cat`.`trace_sch`.`trace_tbl` AS t" in create
    assert "<" not in create and "{" not in create
    assert app == [
        f"GRANT USE CATALOG ON CATALOG `cat` TO `{APP_SP}`",
        f"GRANT USE SCHEMA ON SCHEMA `cat`.`genie_one_eval` TO `{APP_SP}`",
        f"GRANT SELECT ON VIEW `cat`.`genie_one_eval`.`g1e_genie_one_trace` TO `{APP_SP}`",
    ]
    assert not any("Left for" in m for m in msgs)


def test_a_trace_setting_that_names_a_view_is_used_as_given_and_no_view_is_created():
    w = _AccessWorkspace({}, table_type="VIEW")
    value = ensure_trace_view(
        w, _trace_cfg("trace_cat.trace_sch.my_view"), app_sp=APP_SP, admin=ADMIN, warehouse_id="wh",
        status=lambda m: None,
    )
    assert value == "trace_cat.trace_sch.my_view"
    assert not any(s.startswith("CREATE") for s in w.sql)
    assert f"GRANT SELECT ON VIEW `trace_cat`.`trace_sch`.`my_view` TO `{APP_SP}`" in w.sql


def test_a_privilege_the_admin_lacks_is_printed_for_the_owner_and_the_other_steps_still_run():
    w = _AccessWorkspace({}, sql_fail=("CREATE OR REPLACE VIEW",))
    msgs = []
    value = ensure_trace_view(
        w, _trace_cfg("trace_cat.trace_sch.trace_tbl"), app_sp=APP_SP, admin=ADMIN, warehouse_id="wh",
        status=msgs.append,
    )
    assert value == VIEW
    assert len(w.sql) == 5  # the owner's grant, the view, and the app's three grants were all attempted
    assert any("Left for the table's owner" in m for m in msgs)
    assert any("CREATE OR REPLACE VIEW `cat`.`genie_one_eval`.`g1e_genie_one_trace` AS" in m for m in msgs)


def test_the_view_statements_take_their_names_from_the_arguments_only():
    plan = trace_view_plan("trace_cat.trace_sch.trace_tbl", "cat", "genie_one_eval", APP_SP, ADMIN)
    for text in (plan.owner_grant, plan.create_view, *plan.app_grants):
        assert "<" not in text and "{" not in text and "}" not in text
    assert plan.view == "`cat`.`genie_one_eval`.`g1e_genie_one_trace`"
    assert "t.service_name IN ('data-rooms', 'Genie One')" in plan.create_view
    assert "get_json_object(o.observation, '$.conversation_id')" in plan.create_view


def test_the_three_access_settings_refuse_what_they_must_and_trim_the_rest():
    assert canonical_g1e_account_id(f" {ACCOUNT_ID} ") == ACCOUNT_ID
    assert canonical_g1e_account_id("") == ""
    with pytest.raises(ValueError, match="UUID"):
        canonical_g1e_account_id("not-an-account")
    assert canonical_g1e_trace_table(" trace_cat.trace_sch.trace_tbl ") == "trace_cat.trace_sch.trace_tbl"
    assert canonical_g1e_trace_table("") == ""
    for bad in ("trace_tbl", "a.b.c.d", "a.b.`c`"):
        with pytest.raises(ValueError, match="three-part"):
            canonical_g1e_trace_table(bad)
    assert canonical_default_ask_group(" Genie One Eval tester ") == ASK_NAME
    assert canonical_default_ask_group("") == ""
    for bad in ("ops\x07team", 'ops"team', "ops\\team", "__G1E_X__"):
        with pytest.raises(ValueError):
            canonical_default_ask_group(bad)


def test_the_trace_value_app_yaml_takes_is_off_the_views_name_or_a_given_view():
    assert resolve_trace_app_value("", "cat") == ""
    assert resolve_trace_app_value("t.s.x", "cat") == VIEW
    assert resolve_trace_app_value("t.s.my_view", "cat", is_view=True) == "t.s.my_view"


def test_the_notebook_access_widgets_and_their_defaults(monkeypatch):
    widgets, cfg = _exec_install_notebook(monkeypatch, {})

    assert widgets["g1e_default_ask_group"] == ("text", ASK_NAME, None)
    # Both answers default to yes, and each stays a widget the admin can set to false.
    assert widgets["g1e_confirm_default_ask_group"] == ("dropdown", "true", ["true", "false"])
    assert widgets["g1e_confirm_ask_group_member"] == ("dropdown", "true", ["true", "false"])  # Its own yes
    assert widgets["g1e_account_id"] == ("text", "", None)
    assert widgets["g1e_trace_table"] == ("text", "", None)
    assert cfg.g1e_confirm_default_ask_group is True
    assert cfg.g1e_confirm_ask_group_member is True


def test_the_notebook_access_widgets_reach_install_config(monkeypatch):
    _widgets, cfg = _exec_install_notebook(monkeypatch, {
        "g1e_confirm_default_ask_group": "true",
        "g1e_account_id": f" {ACCOUNT_ID} ",
        "g1e_trace_table": " t.s.x ",
        "g1e_default_ask_group": "Ops Team",
    })
    normalized = cfg.normalized()
    assert (normalized.g1e_confirm_default_ask_group, normalized.g1e_account_id,
            normalized.g1e_trace_table, normalized.g1e_default_ask_group) == (True, ACCOUNT_ID, "t.s.x", "Ops Team")


def test_a_full_install_renders_the_three_values_the_access_steps_resolve(monkeypatch):
    from scripts.deploy_lib import install

    rig = _G1eInstallRig(monkeypatch)
    seen = {}

    def steps(w, cfg, *, app_sp, code_folder, status, confirm, ask_existing, confirm_member=None):
        seen.update(app_sp=app_sp, code_folder=code_folder)
        return SimpleNamespace(trace_app_value=RIG_VIEW)

    monkeypatch.setattr(install, "run_g1e_access_steps", steps)
    rig.run(g1e_default_ask_group=ASK_NAME, g1e_account_id=ACCOUNT_ID, g1e_trace_table="t.s.x")

    env = rig.env()
    assert (env["G1E_DEFAULT_ASK_GROUP"], env["DATABRICKS_ACCOUNT_ID"], env["G1E_TRACE_TABLE"]) == (
        ASK_NAME, ACCOUNT_ID, RIG_VIEW,
    )
    assert seen["app_sp"] == "app-sp"
    assert seen["code_folder"].endswith("/g1e")


def test_update_mode_runs_no_access_step_and_renders_the_views_name_from_the_setting(monkeypatch):
    rig = _G1eInstallRig(monkeypatch)
    rig.run(g1e_trace_table="t.s.x", update_only=True)

    assert "run_g1e_access_steps" not in rig.events
    assert rig.env()["G1E_TRACE_TABLE"] == RIG_VIEW


def test_deploy_sh_runs_the_access_steps_on_full_installs_only_and_renders_the_three_values():
    deploy_sh = (_repo_root() / "scripts" / "deploy.sh").read_text()
    start = deploy_sh.index("# ── Genie One Eval access (ADR-118, AU-1)")
    block = deploy_sh[start:deploy_sh.index("# ── end Genie One Eval access", start)]
    update_branch, full_branch = block.split("\nelse\n", 1)
    assert "g1e-trace-app-value" in update_branch and "_g1e_access" not in update_branch
    assert "_g1e_access --profile" in full_branch
    render = _deploy_sh_render_block()
    for line in (
        '"G1E_DEFAULT_ASK_GROUP=$G1E_DEFAULT_ASK_GROUP"',
        '"DATABRICKS_ACCOUNT_ID=$G1E_ACCOUNT_ID"',
        '"G1E_TRACE_TABLE=$G1E_TRACE_APP_VALUE"',
    ):
        assert line in render
    assert deploy_sh.index("# ── end Genie One Eval access") < deploy_sh.index("# ── app.yaml render (WI-M2-15)")


def test_the_terminal_prompts_answer_yes_without_a_terminal_and_say_so(monkeypatch, capsys):
    import io
    import sys

    monkeypatch.setattr(sys, "stdin", io.StringIO("n\n"))
    assert g1e_access._terminal_confirm("Create the account group 'x'?") is True
    assert g1e_access._terminal_existing("x") == ""
    err = capsys.readouterr().err
    assert "Create the account group 'x'? [Y/n]: no terminal to answer, so yes (the default)" in err


@pytest.mark.parametrize(("answer", "yes"), [("\n", True), ("y\n", True), ("YES\n", True), ("n\n", False),
                                             ("No\n", False)])
def test_the_terminal_prompt_defaults_to_yes_and_takes_a_no(monkeypatch, capsys, answer, yes):
    import io
    import sys

    stdin = io.StringIO(answer)
    stdin.isatty = lambda: True
    monkeypatch.setattr(sys, "stdin", stdin)
    assert g1e_access._terminal_confirm("Add you as a member of 'x'?") is yes
    assert "Add you as a member of 'x'? [Y/n]: " in capsys.readouterr().err
def test_release_check_replacements_shape():
    assert release_check_replacements(update_check="true", build_commit="", deployed_at="2026-11-05T00:00:00Z") == {
        "UPDATE_CHECK_ENABLED": "true",
        "GWB_BUILD_COMMIT": "",
        "GWB_DEPLOYED_AT": "2026-11-05T00:00:00Z",
        "GWB_INSTALL_METHOD": "notebook",
    }


def test_deploy_config_update_check_normalization(tmp_path):
    import shutil
    import subprocess

    # A copy outside the repo, so a local .env.deploy is never sourced.
    (tmp_path / "scripts").mkdir()
    shutil.copy(_repo_root() / "scripts" / "deploy-config.sh", tmp_path / "scripts")

    def _resolve(value):
        env = {"PATH": "/usr/bin:/bin", "GENIE_WAREHOUSE_ID": "w", "GENIE_CATALOG": "c"}
        if value is not None:
            env["GENIE_UPDATE_CHECK"] = value
        proc = subprocess.run(
            ["bash", "-c", 'source scripts/deploy-config.sh && echo "[$UPDATE_CHECK]"'],
            env=env, capture_output=True, text=True, cwd=tmp_path,
        )
        assert proc.returncode == 0, proc.stderr
        return proc.stdout.strip(), proc.stderr

    for value in ("true", "TRUE", "yes", "Y", "1"):
        assert _resolve(value)[0] == "[true]"
    for value in ("false", "no", "N", "0"):
        assert _resolve(value)[0] == "[false]"
    assert _resolve(None) == ("[]", "")
    assert _resolve("")[0] == "[]"
    out, err = _resolve("maybe")
    assert out == "[]" and "GENIE_UPDATE_CHECK" in err


def test_deploy_sh_stamps_cli_build_info_and_reports_the_release_check():
    deploy_sh = Path("scripts/deploy.sh").read_text()
    # The build info goes through the same one-pass renderer as every other app.yaml value.
    assert 'GWB_INSTALL_METHOD="cli"' in deploy_sh
    assert '"GWB_INSTALL_METHOD=$GWB_INSTALL_METHOD"' in deploy_sh
    assert "rev-parse --short=12 HEAD" in deploy_sh
    assert "date -u +%Y-%m-%dT%H:%M:%SZ" in deploy_sh
    assert "Daily release check: ASK" in deploy_sh


def test_install_sh_asks_about_the_release_check_and_saves_it():
    install_sh = Path("scripts/install.sh").read_text()
    assert '_prompt_yn ENABLE_UPDATE_CHECK "Check GitHub daily for new Genie Workbench releases?" "Y"' in install_sh
    assert 'GENIE_UPDATE_CHECK="$UPDATE_CHECK"' in install_sh


def test_env_template_documents_the_release_check():
    assert "# GENIE_UPDATE_CHECK=true" in Path(".env.deploy.template").read_text()


@pytest.mark.parametrize(
    "choice,app_existed,previous,expected",
    [
        ("yes", True, "false", "true"),
        ("no", False, None, "false"),
        ("auto", False, None, "true"),
        ("auto", True, "true", "true"),
        ("auto", True, "false", "false"),
        ("auto", True, None, ""),
    ],
)
def test_notebook_update_check_resolution(choice, app_existed, previous, expected):
    assert resolve_update_check(choice, app_existed=app_existed, previous_value=previous) == expected


def test_previous_update_check_reads_only_decided_values():
    assert previous_update_check(None) is None
    assert previous_update_check('env:\n  - name: UPDATE_CHECK_ENABLED\n    value: "true"\n') == "true"
    assert previous_update_check('env:\n  - name: UPDATE_CHECK_ENABLED\n    value: ""\n') is None
    assert previous_update_check("env:\n  - name: OTHER\n    value: x\n") is None  # pre-feature app.yaml
    assert previous_update_check(": not yaml : [") is None


def test_describe_update_check_names_each_state():
    assert describe_update_check("true").startswith("Daily release check: ON")
    assert describe_update_check("false") == "Daily release check: OFF."
    assert describe_update_check("").startswith("Daily release check: ASK")


def test_config_release_check_default_and_validation():
    base = dict(app_name="gwb", catalog="c", warehouse_id="w", repo_root="/r")
    assert InstallConfig(**base).normalized().release_check == "auto"
    assert InstallConfig(**base, release_check=" YES ").normalized().release_check == "yes"
    with pytest.raises(ValueError, match="release_check must be one of: auto, yes, no"):
        InstallConfig(**base, release_check="maybe").validate()


def test_notebook_build_commit_from_a_git_folder():
    w = SimpleNamespace(
        workspace=SimpleNamespace(
            get_status=lambda path: SimpleNamespace(object_type=SimpleNamespace(value="REPO"), object_id=42)
        ),
        repos=SimpleNamespace(get=lambda repo_id: SimpleNamespace(head_commit_id="99e7783abcdef0123456789")),
    )
    assert notebook_build_commit(w, "/Workspace/Users/me/databricks-genie-workbench") == "99e7783abcde"


def test_notebook_build_commit_is_empty_outside_a_git_folder_or_on_error():
    plain_dir = SimpleNamespace(
        workspace=SimpleNamespace(
            get_status=lambda path: SimpleNamespace(object_type=SimpleNamespace(value="DIRECTORY"), object_id=7)
        ),
    )
    assert notebook_build_commit(plain_dir, "/Workspace/x") == ""

    def denied(path):
        raise RuntimeError("PERMISSION_DENIED")

    assert notebook_build_commit(SimpleNamespace(workspace=SimpleNamespace(get_status=denied)), "/Workspace/x") == ""
    assert notebook_build_commit(SimpleNamespace(), None) == ""


def test_read_workspace_text_returns_none_when_missing():
    ok = SimpleNamespace(workspace=SimpleNamespace(download=lambda path: io.BytesIO(b"env: []\n")))
    assert read_workspace_text(ok, "/Workspace/Users/me/app/app.yaml") == "env: []\n"

    def missing(path):
        raise RuntimeError("RESOURCE_DOES_NOT_EXIST")

    assert read_workspace_text(SimpleNamespace(workspace=SimpleNamespace(download=missing)), "/Workspace/x") is None


def test_source_path_for_matches_the_default_and_override():
    cfg = InstallConfig(app_name="gwb", catalog="c", warehouse_id="w").normalized()
    assert source_path_for(cfg, "me@example.com") == "/Workspace/Users/me@example.com/.genie-workbench-deploy/gwb/app"
    custom = InstallConfig(app_name="gwb", catalog="c", warehouse_id="w", deploy_workspace_path="/Workspace/x").normalized()
    assert source_path_for(custom, "me@example.com") == "/Workspace/x"


def test_run_install_reads_the_prior_app_yaml_before_regenerating_source():
    import inspect

    from scripts.deploy_lib import install

    src = inspect.getsource(install.run_install)
    assert src.index("get_app(") < src.index("ensure_app(")
    assert src.index("prior_app_yaml_text(") < src.index("prepare_workspace_source(")
    assert "resolve_update_check(" in src and "notebook_build_commit(" in src


def test_notebook_installer_offers_the_release_check_widget():
    src = Path("notebooks/install.py").read_text()
    assert 'dbutils.widgets.dropdown("release_check", "auto", ["auto", "yes", "no"])' in src
    assert 'release_check=dbutils.widgets.get("release_check").strip()' in src
    assert '"update_check"' not in src


def test_lock_hints_name_the_release_check_widget():
    from backend.routers.app_info import LOCKED_DETAIL

    copy_ts = Path("frontend/src/components/update-check/copy.ts").read_text()
    for text in (LOCKED_DETAIL, copy_ts):
        assert "release_check notebook widget" in text
        assert "update_check notebook widget" not in text


def test_docs_have_the_pages_and_anchors_the_app_links_to():
    guide = Path("docs/docs/getting-started/deployment-guide.md").read_text()
    assert "\n## Release update check\n" in guide
    assert "| `release_check` |" in guide
    assert "`update_check`" not in guide
    assert "| `GENIE_UPDATE_CHECK` |" in guide
    upgrading = Path("docs/docs/getting-started/upgrading.md").read_text()
    assert "\n# Upgrading\n" in upgrading
    assert "slug:" not in upgrading  # the app links to the default /getting-started/upgrading/ path
    copy_ts = Path("frontend/src/components/update-check/copy.ts").read_text()
    assert "deployment-guide/#release-update-check" in copy_ts
    assert "upgrading/" in copy_ts


def _fake_ws(files):
    def download(path):
        if path not in files:
            raise RuntimeError("RESOURCE_DOES_NOT_EXIST")
        return io.BytesIO(files[path])

    return SimpleNamespace(workspace=SimpleNamespace(download=download))


_LOCKED_OFF = b'env:\n  - name: UPDATE_CHECK_ENABLED\n    value: "false"\n'
_CFG = InstallConfig(app_name="gwb", catalog="c", warehouse_id="w")


# Review finding #3: a rerun by a different user, or after a CLI deploy, must still
# find the app.yaml that is actually deployed, so an install-time "no" survives.
def test_prior_app_yaml_prefers_the_deployed_source_path():
    w = _fake_ws({"/Users/other@example.com/.genie-workbench-deploy/gwb/app/app.yaml": _LOCKED_OFF})
    app = {"active_deployment": {"source_code_path": "/Workspace/Users/other@example.com/.genie-workbench-deploy/gwb/app"}}
    text = prior_app_yaml_text(w, app, _CFG.normalized(), "me@example.com")
    assert previous_update_check(text) == "false"


def test_prior_app_yaml_uses_the_default_source_path_for_cli_deploys():
    w = _fake_ws({"/Users/other@example.com/genie-workbench/app.yaml": _LOCKED_OFF})
    app = {"default_source_code_path": "/Workspace/Users/other@example.com/genie-workbench"}
    assert previous_update_check(prior_app_yaml_text(w, app, _CFG.normalized(), "me@example.com")) == "false"


def test_prior_app_yaml_falls_back_to_this_users_generated_source():
    w = _fake_ws({"/Users/me@example.com/.genie-workbench-deploy/gwb/app/app.yaml": _LOCKED_OFF})
    app = {"active_deployment": {"source_code_path": "/Workspace/Users/gone@example.com/missing"}}
    assert previous_update_check(prior_app_yaml_text(w, app, _CFG.normalized(), "me@example.com")) == "false"
    assert prior_app_yaml_text(_fake_ws({}), {}, _CFG.normalized(), "me@example.com") is None


# Review findings #1 and #7: the reference page lists every new variable, and the
# deployment guide states the Origin the release check actually sends.
def test_env_var_reference_documents_the_release_check_and_build_info():
    ref = Path("docs/docs/reference/environment-variables.md").read_text()
    for name in ("UPDATE_CHECK_ENABLED", "GWB_BUILD_COMMIT", "GWB_DEPLOYED_AT", "GWB_INSTALL_METHOD"):
        assert f"| `{name}` | `__{name}__` |" in ref
    assert "| `GENIE_UPDATE_CHECK` |" in ref
    assert "`llm_route`, `release_check`)" in ref
    assert "`update_check`" not in ref
    guide = Path("docs/docs/getting-started/deployment-guide.md").read_text()
    assert "`Origin: null`" in guide


# Spec 11.5 / 11.9: a rerun keeps the app's Lakebase project and settings record.
_APP_YAML_02 = """\
command: ["uvicorn", "backend.main:app"]
env:
  - name: LLM_MODEL
    value: "databricks-claude-opus-4-6"
  - name: GENIE_LLM_ROUTE
    value: "classic"
  - name: GENIE_BYOK_ENABLED
    value: "true"
  - name: MLFLOW_EXPERIMENT_ID
    value: "1234"
  - name: SQL_WAREHOUSE_ID
    valueFrom: sql-warehouse
  - name: LAKEBASE_INSTANCE_NAME
    value: "team-lakebase"
  - name: GSO_CATALOG
    value: "prod_catalog"
"""
_APP = {"name": "gwb", "resources": [{"name": "sql-warehouse", "sql_warehouse": {"id": "wh-123", "permission": "CAN_USE"}}]}
_FULL = InstallConfig(app_name="gwb", catalog="c", warehouse_id="w", repo_root="/r", lakebase_mode="create")


def test_app_env_skips_empty_values_placeholders_and_value_from():
    text = (
        'env:\n  - name: A\n    value: "x"\n  - name: B\n    value: ""\n'
        '  - name: C\n    value: "__C__"\n  - name: D\n    valueFrom: sql-warehouse\n'
    )
    assert app_env(text) == {"A": "x"}
    assert app_env(None) == {}
    assert app_env(": [") == {}
    assert app_env("- a\n- b\n") == {}


def test_rerun_with_a_blank_lakebase_name_reuses_the_apps_project():
    cfg = reuse_recorded_lakebase(_FULL, _APP, _APP_YAML_02).normalized()
    assert cfg.lakebase_instance == "team-lakebase"
    assert cfg.catalog == "c"  # a full rerun keeps its widget values for everything else


def test_new_app_with_a_blank_lakebase_name_still_gets_the_default_project():
    assert reuse_recorded_lakebase(_FULL, None, None).normalized().lakebase_instance == "gwb-lakebase"


def test_rerun_lakebase_reuse_only_applies_to_a_blank_create():
    explicit = replace(_FULL, lakebase_instance="mine")
    assert reuse_recorded_lakebase(explicit, _APP, _APP_YAML_02).lakebase_instance == "mine"
    skip = replace(_FULL, lakebase_mode="skip")
    assert reuse_recorded_lakebase(skip, _APP, _APP_YAML_02).normalized().lakebase_instance is None
    no_record = _APP_YAML_02.replace('value: "team-lakebase"', 'value: ""')
    assert reuse_recorded_lakebase(_FULL, _APP, no_record).normalized().lakebase_instance == "gwb-lakebase"


def test_prior_app_yaml_paths_lists_the_candidates_in_order():
    app = {"active_deployment": {"source_code_path": "/Workspace/A/"}, "default_source_code_path": "/Workspace/B"}
    assert prior_app_yaml_paths(app, _CFG.normalized(), "me@example.com") == [
        "/Workspace/A",
        "/Workspace/B",
        "/Workspace/Users/me@example.com/.genie-workbench-deploy/gwb/app",
    ]


def test_run_install_rejects_a_bad_app_name_before_calling_the_workspace():
    with pytest.raises(ValueError, match="app_name must be lowercase"):
        run_install(SimpleNamespace(), replace(_FULL, app_name="My App"))


def test_run_install_reuses_the_apps_lakebase_project_before_validating_or_creating():
    import inspect

    from scripts.deploy_lib import install

    src = inspect.getsource(install.run_install)
    assert src.index("reuse_recorded_lakebase(") < src.index("cfg.validate()") < src.index("ensure_app(")
    assert src.index("require_reused_lakebase_not_deleted(") < src.index("ensure_app(")
    assert "cfg.release_check" in src


def test_notebook_leaves_a_blank_create_lakebase_name_to_the_installer():
    src = Path("notebooks/install.py").read_text()
    assert "# create + blank: the installer reuses the existing app's project" in src
    assert 'elif lakebase_mode == "existing":\n    lakebase_instance = f"{app_name}-lakebase"' in src


# Final review fixes (spec 11): interrupted runs and soft-deleted Lakebase projects.
_SRC = "/Workspace/Users/me@example.com/.genie-workbench-deploy/gwb/app"


def _stub_install(monkeypatch, *, app, app_yaml, postgres=None):
    """run_install with every workspace call stubbed; the UC step stands in for any later failure."""
    from scripts.deploy_lib import install

    calls = {"written": {}, "ensure_app": 0}
    monkeypatch.setattr(install, "preflight_deployment", lambda root: None)
    monkeypatch.setattr(install, "get_deployer_user", lambda w: "me@example.com")
    monkeypatch.setattr(install, "get_app", lambda w, name: app)
    monkeypatch.setattr(install, "read_workspace_text", lambda w, path: app_yaml)
    monkeypatch.setattr(install, "verify_ai_gateway", lambda w, model: None)

    def ensure_app(w, cfg):
        calls["ensure_app"] += 1
        return app

    monkeypatch.setattr(install, "ensure_app", ensure_app)
    monkeypatch.setattr(install, "get_app_service_principal", lambda w, name: {"client_id": "sp"})
    monkeypatch.setattr(install, "prepare_workspace_source", lambda w, cfg, user: _SRC)
    monkeypatch.setattr(
        install, "write_workspace_file", lambda w, path, content: calls["written"].__setitem__(path, content)
    )

    def interrupted(*args, **kwargs):
        raise RuntimeError("interrupted")

    monkeypatch.setattr(install, "ensure_uc_objects_and_grants", interrupted)
    return SimpleNamespace(postgres=postgres or FakePostgres()), calls


def test_an_interrupted_run_leaves_the_apps_current_settings_in_place(monkeypatch):
    app = {**_APP, "active_deployment": {"source_code_path": _SRC}}
    w, calls = _stub_install(monkeypatch, app=app, app_yaml=_APP_YAML_02)
    with pytest.raises(RuntimeError, match="interrupted"):
        run_install(w, _FULL, status_fn=lambda message: None)
    assert calls["written"] == {f"{_SRC}/app.yaml": _APP_YAML_02.encode("utf-8")}


def test_prior_app_yaml_paths_reads_the_deployment_snapshot_first():
    app = {
        "active_deployment": {
            "source_code_path": "/Workspace/A",
            "deployment_artifacts": {"source_code_path": "/Workspace/Users/sp/src/dep1"},
        }
    }
    assert prior_app_yaml_paths(app, _CFG.normalized(), "me@example.com")[:2] == [
        "/Workspace/Users/sp/src/dep1",
        "/Workspace/A",
    ]


def test_a_rerun_never_purges_the_apps_deleted_lakebase_project(monkeypatch):
    w, calls = _stub_install(monkeypatch, app=_APP, app_yaml=_APP_YAML_02, postgres=FakePostgres(soft_deleted=True))
    with pytest.raises(RuntimeError, match=r"The Lakebase project 'team-lakebase' that app 'gwb' uses is deleted"):
        run_install(w, _FULL, status_fn=lambda message: None)
    assert calls["ensure_app"] == 0
    assert w.postgres.purged_projects == []


def test_a_rerun_never_purges_a_deleted_project_that_get_reports_as_not_found(monkeypatch):
    # Lakebase can also 404 on get_project for a soft-deleted project; ensure_project then
    # finds it via list_projects(show_deleted=True) and purges it. The guard must catch this too.
    postgres = FakePostgres(project_exists=False, reserved_soft_deleted=["team-lakebase"])
    w, calls = _stub_install(monkeypatch, app=_APP, app_yaml=_APP_YAML_02, postgres=postgres)
    with pytest.raises(RuntimeError, match=r"The Lakebase project 'team-lakebase' that app 'gwb' uses is deleted"):
        run_install(w, _FULL, status_fn=lambda message: None)
    assert calls["ensure_app"] == 0
    assert w.postgres.purged_projects == []


def test_run_install_rejects_a_bad_config_before_calling_the_workspace():
    with pytest.raises(ValueError, match="catalog is required"):
        run_install(SimpleNamespace(), replace(_FULL, catalog=""))


def test_a_rerun_recreates_the_apps_lakebase_project_if_it_is_gone(monkeypatch):
    w, calls = _stub_install(monkeypatch, app=_APP, app_yaml=_APP_YAML_02, postgres=FakePostgres(project_exists=False))
    with pytest.raises(RuntimeError, match="interrupted"):  # got past the Lakebase check
        run_install(w, _FULL, status_fn=lambda message: None)
    assert calls["ensure_app"] == 1


# Spec 11.9: the upgrade mirrors today's process (Pull, Run all); no upgrade switch.
def test_install_config_has_no_upgrade_switch():
    import dataclasses

    assert "upgrade" not in {field.name for field in dataclasses.fields(InstallConfig)}


def test_upgrade_is_pull_then_run_all_with_the_same_values():
    discard = "discard your changes to `notebooks/install.py`"
    guide = Path("docs/docs/getting-started/deployment-guide.md").read_text()
    upgrading = Path("docs/docs/getting-started/upgrading.md").read_text()
    notebook_steps = upgrading.split("\n### Notebook install\n", 1)[1].split("\n### ", 1)[0]
    for text in ("click **Pull**", discard, "**Run All**"):
        assert text in notebook_steps
    terminal_steps = upgrading.split("\n### Terminal install\n", 1)[1].split("\n## ", 1)[0]
    for text in ("git checkout main", "git pull", "./scripts/deploy.sh --update"):
        assert text in terminal_steps
    # The deployment guide points at the Upgrading page instead of repeating the steps.
    for heading in ("### 4. Updating a notebook-installed app", "\n## Upgrading an existing install\n"):
        assert "(./upgrading.md)" in guide.split(heading, 1)[1].split("\n## ", 1)[0]
    assert "`upgrade`" not in guide
    assert "`upgrade`" not in upgrading
    assert "`upgrade`" not in Path("docs/docs/reference/environment-variables.md").read_text()
    notebook = Path("notebooks/install.py").read_text()
    assert 'dbutils.widgets.dropdown("upgrade"' not in notebook
    assert discard in notebook


# Spec 12.4: a Git folder root reports DIRECTORY (its object_id is the repo ID).
def test_notebook_build_commit_reads_a_git_folder_reported_as_a_directory():
    w = SimpleNamespace(
        workspace=SimpleNamespace(
            get_status=lambda path: SimpleNamespace(object_type=SimpleNamespace(value="DIRECTORY"), object_id=7)
        ),
        repos=SimpleNamespace(get=lambda repo_id: SimpleNamespace(head_commit_id="c8397477e69fcf88112e")),
    )
    assert notebook_build_commit(w, "/Workspace/Users/me/gwb-vcheck-branch") == "c8397477e69f"


# Spec 12.2: no admin gate, so release-check text never tells people "admins" decide.
_RELEASE_CHECK_LINE = re.compile(
    r"release.check|update.check|GENIE_UPDATE_CHECK|UPDATE_CHECK_ENABLED|api\.github\.com|asked in the app|Check GitHub",
    re.I,
)
_ADMINS = re.compile(r"(?<![/\w-])admins?\b(?!\**\s*(?:tab|pages|view|dashboard|->))", re.I)


def test_release_check_text_never_says_admins():
    files = [
        "scripts/install.sh", "scripts/deploy.sh", "scripts/deploy-config.sh", ".env.deploy.template",
        "notebooks/install.py", "app.yaml", "scripts/deploy_lib/install.py",
        "docs/docs/getting-started/deployment-guide.md", "docs/docs/reference/environment-variables.md",
    ]
    offenders = []
    for name in files:
        for number, line in enumerate(Path(name).read_text().splitlines(), 1):
            if _RELEASE_CHECK_LINE.search(line) and _ADMINS.search(line):
                offenders.append(f"{name}:{number}: {line.strip()[:120]}")
    guide = Path("docs/docs/getting-started/deployment-guide.md").read_text()
    section = guide.split("\n## Release update check\n", 1)[1].split("\n## ", 1)[0]
    offenders += [f"guide section: {line.strip()[:120]}" for line in section.splitlines() if _ADMINS.search(line)]
    for value in ("", "true", "false"):
        if _ADMINS.search(describe_update_check(value)):
            offenders.append(f"describe_update_check({value!r})")
    assert offenders == []



def test_release_check_docs_say_the_answer_applies_to_everyone():
    guide = Path("docs/docs/getting-started/deployment-guide.md").read_text()
    section = guide.split("\n## Release update check\n", 1)[1].split("\n## ", 1)[0]
    assert "anyone who opens the Admin tab sees a one-time banner until someone answers" in section
    assert "the first person" not in section


# Finding from the PR #430 deploy: a schema left by an older install kept its
# old columns, because both installers' table bootstraps only ran
# CREATE TABLE IF NOT EXISTS. They now run the shared additive-column applicator.
def test_notebook_table_bootstrap_migrates_columns_after_creating_tables(monkeypatch):
    from genie_space_optimizer.common import warehouse
    from genie_space_optimizer.optimization.ddl import _ALL_DDL
    from scripts.deploy_lib import uc

    order = []
    monkeypatch.setattr(uc, "sql_exec", lambda w, wh, stmt: order.append("create"))
    monkeypatch.setattr(uc, "enable_change_data_feed", lambda *a, **k: order.append("cdf"))

    def migrate(w, wh, catalog, schema):
        order.append(("migrate", wh, catalog, schema))
        return warehouse.ColumnMigrationResult(added=[], missing=["genie_opt_iterations.rolled_back"])

    monkeypatch.setattr(warehouse, "wh_apply_additive_column_migrations", migrate)

    missing = uc.ensure_tables(object(), "c", "s", "wh")

    assert missing == ["genie_opt_iterations.rolled_back"]
    assert order[-1] == ("migrate", "wh", "c", "s")
    assert order.count("create") == len(_ALL_DDL)


def test_notebook_uc_step_reports_columns_it_could_not_add(monkeypatch):
    from scripts.deploy_lib import uc

    for name in ("ensure_schema", "ensure_volume", "ensure_vc_tables",
                 "grant_schema_privileges", "grant_volume_privileges"):
        monkeypatch.setattr(uc, name, lambda *a, **k: None)
    monkeypatch.setattr(uc, "ensure_tables", lambda *a, **k: ["genie_opt_iterations.rolled_back"])
    monkeypatch.setattr(uc, "grant_watch_system_tables", lambda *a, **k: [])
    monkeypatch.setattr(uc, "verify_required_privileges", lambda *a, **k: {})

    verification = uc.ensure_uc_objects_and_grants(object(), _CFG.normalized(), "sp")

    assert verification["column_migrations_missing"] == ["genie_opt_iterations.rolled_back"]


def test_cli_table_bootstrap_migrates_columns_after_creating_tables(monkeypatch):
    from scripts import grant_permissions

    order = []
    monkeypatch.setattr(
        grant_permissions, "_sql_exec",
        lambda **kw: order.append("sql") or {"status": {"state": "SUCCEEDED"}},
    )
    monkeypatch.setattr(grant_permissions, "_apply_column_migrations", lambda **kw: order.append(("migrate", kw)))

    grant_permissions._ensure_tables(profile="p", catalog="c", schema="s", warehouse_id="wh")

    assert order[-1] == ("migrate", {"profile": "p", "catalog": "c", "schema": "s", "warehouse_id": "wh"})
    assert "sql" in order[:-1]


@pytest.mark.parametrize(
    ("added", "missing", "stdout_has", "stderr_has"),
    [
        (["genie_opt_iterations.evaluated_count"], [], "Columns added: genie_opt_iterations.evaluated_count", None),
        ([], ["genie_opt_iterations.rolled_back"], None, "could not add column(s) to c.s: genie_opt_iterations.rolled_back"),
        ([], [], "Columns current: c.s", None),
    ],
)
def test_cli_column_migration_reports_what_it_did(monkeypatch, capsys, added, missing, stdout_has, stderr_has):
    import databricks.sdk

    from genie_space_optimizer.common import warehouse
    from scripts import grant_permissions

    monkeypatch.setattr(databricks.sdk, "WorkspaceClient", lambda profile: ("ws", profile))
    seen = []

    def migrate(ws, wh, catalog, schema):
        seen.append((ws, wh, catalog, schema))
        return warehouse.ColumnMigrationResult(added=added, missing=missing)

    monkeypatch.setattr(warehouse, "wh_apply_additive_column_migrations", migrate)

    grant_permissions._apply_column_migrations(profile="p", catalog="c", schema="s", warehouse_id="wh")

    out, err = capsys.readouterr()
    assert seen == [(("ws", "p"), "wh", "c", "s")]
    if stdout_has:
        assert stdout_has in out
    if stderr_has:
        assert stderr_has in err and "MODIFY" in err


def _stub_install_through_lakebase(monkeypatch, *, uc_verification, grants_applied):
    from scripts.deploy_lib import install

    w, _calls = _stub_install(monkeypatch, app=_APP, app_yaml=None)
    monkeypatch.setattr(install, "ensure_uc_objects_and_grants", lambda *a, **k: uc_verification)
    monkeypatch.setattr(install, "ensure_lakebase", lambda *a, **k: LakebaseInfo(
        project_name="gwb-lakebase",
        branch_resource="projects/gwb-lakebase/branches/production",
        database_resource="projects/gwb-lakebase/branches/production/databases/databricks_postgres",
        endpoint_resource="projects/gwb-lakebase/branches/production/endpoints/primary",
        grants_applied=grants_applied,
    ))

    def stop(*a, **k):
        raise RuntimeError("stop after Lakebase")

    monkeypatch.setattr(install, "ensure_gso_job", stop)
    messages = []
    with pytest.raises(RuntimeError, match="stop after Lakebase"):
        run_install(w, _FULL, status_fn=messages.append)
    return messages


def test_notebook_installer_warns_about_columns_it_could_not_add(monkeypatch):
    messages = _stub_install_through_lakebase(
        monkeypatch, uc_verification={"column_migrations_missing": ["genie_opt_iterations.rolled_back"]},
        grants_applied=True,
    )
    warning = [m for m in messages if m.startswith("WARNING: could not add column(s)")]
    assert warning and "genie_opt_iterations.rolled_back" in warning[0] and "MODIFY" in warning[0]


def test_notebook_installer_explains_skipped_lakebase_grants(monkeypatch):
    messages = _stub_install_through_lakebase(monkeypatch, uc_verification={}, grants_applied=False)
    lakebase = [m for m in messages if m.startswith("Lakebase processed")]
    assert lakebase and "explicit GRANTs skipped; the app's postgres resource grants CONNECT and CREATE" in lakebase[0]
    assert not any(m.startswith("WARNING: could not add column(s)") for m in messages)


def _lakebase_workspace():
    return SimpleNamespace(
        postgres=SimpleNamespace(
            get_endpoint=lambda name: SimpleNamespace(status=SimpleNamespace(hosts=SimpleNamespace(host="h"))),
            generate_database_credential=lambda endpoint: SimpleNamespace(token="t"),
        ),
        config=SimpleNamespace(client_id="deployer"),
    )


def test_setup_lakebase_treats_a_missing_driver_as_a_skip(monkeypatch, capsys):
    import sys

    from scripts import setup_lakebase

    monkeypatch.setitem(sys.modules, "asyncpg", None)  # `import asyncpg` raises ImportError

    result = setup_lakebase._grant_permissions(_lakebase_workspace(), "lb", "sp", "primary")

    assert result == setup_lakebase.GRANTS_SKIPPED
    out = capsys.readouterr().out
    assert "skipping the explicit database GRANTs" in out and "CAN_CONNECT_AND_CREATE" in out


@pytest.mark.parametrize(("grants", "exits"), [("applied", False), ("skipped", False), ("failed", True)])
def test_setup_lakebase_exits_nonzero_only_when_grants_fail(monkeypatch, grants, exits):
    import sys

    from scripts import setup_lakebase

    monkeypatch.setattr(sys, "argv", ["setup_lakebase.py", "--profile", "p", "--project-name", "lb", "--sp-client-id", "sp"])
    monkeypatch.setattr(setup_lakebase, "_get_client", lambda profile: object())
    monkeypatch.setattr(setup_lakebase, "_ensure_project", lambda *a: None)
    monkeypatch.setattr(setup_lakebase, "_ensure_role", lambda *a: None)
    monkeypatch.setattr(setup_lakebase, "_grant_permissions", lambda *a: grants)

    if exits:
        with pytest.raises(SystemExit) as raised:
            setup_lakebase.main()
        assert raised.value.code == 1
    else:
        setup_lakebase.main()


def test_deploy_sh_no_longer_claims_an_in_memory_fallback_on_lakebase_setup():
    deploy = Path("scripts/deploy.sh").read_text()
    assert "app will fall back to in-memory storage" not in deploy
    assert "Lakebase schema ready" in deploy
