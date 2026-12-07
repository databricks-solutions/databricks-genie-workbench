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
from scripts.deploy_lib import gso_job
from scripts.deploy_lib.install import llm_route_replacements, release_check_replacements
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
            "LAKEBASE_INSTANCE": "genie-workbench-lakebase",
            "LLM_MODEL": "databricks-claude-sonnet-4-6",
            **llm_route_replacements(
                InstallConfig(app_name="a", catalog="c", warehouse_id="w").normalized()
            ),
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
    """deploy.sh patches app.yaml with sed; a placeholder without a sed line would
    trip the leftover check and abort the deploy."""
    import re

    deploy_sh = Path("scripts/deploy.sh").read_text()
    placeholders = set(re.findall(r"__[A-Z0-9_]+__", Path("app.yaml").read_text()))
    missing = sorted(p for p in placeholders if f'"s|{p}|' not in deploy_sh)
    assert missing == []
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
    assert "serving.serving-endpoints" in APP_SCOPES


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


def _load_bundle_job(path: Path) -> dict:
    yaml = pytest.importorskip("yaml")
    doc = yaml.safe_load(path.read_text())
    (job,) = doc["resources"]["jobs"].values()
    return job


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
    root_params = {p["name"] for p in _load_bundle_job(repo_root / "databricks.yml")["parameters"]}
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
        p["name"]: p["default"] for p in _load_bundle_job(repo_root / "databricks.yml")["parameters"]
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
        t["task_key"]: t for t in _load_bundle_job(repo_root / "databricks.yml")["tasks"]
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
        p["name"]: p["default"] for p in _load_bundle_job(repo_root / "databricks.yml")["parameters"]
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
    root_tasks = _load_bundle_job(repo_root / "databricks.yml")["tasks"]
    for t in root_tasks:
        bp = t["notebook_task"]["base_parameters"]
        assert bp.get("genie_llm_route") == "{{job.parameters.genie_llm_route}}", t["task_key"]
    for _key, _stem, _dep, base_param_keys in TASKS:
        assert "genie_llm_route" in base_param_keys, _key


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
    assert '"s|__GWB_INSTALL_METHOD__|cli|"' in deploy_sh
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


def test_setup_lakebase_treats_missing_psycopg_as_a_skip(monkeypatch, capsys):
    import sys

    from scripts import setup_lakebase

    monkeypatch.setitem(sys.modules, "psycopg", None)  # `import psycopg` raises ImportError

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
