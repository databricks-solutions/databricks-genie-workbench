"""The runner submits a separate asking run using a sibling notebook."""

import base64
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from genie_one_eval.group_ask import runner_context

from scripts.deploy_lib import g1e_job, install
from scripts.deploy_lib.config import InstallConfig
from scripts.deploy_lib.workspace_source import workspace_api_path

ROOT = Path(__file__).resolve().parents[2]
JOBS = Path("packages/genie-one-eval/src/genie_one_eval/jobs")
CFG = InstallConfig(
    app_name="synthetic", catalog="fixture", warehouse_id="fake", repo_root=str(ROOT),
    g1e_enabled=True, llm_route="classic", lakebase_mode="skip",
)
DEPLOYER = "fixture"
FOLDER = f"/Users/{DEPLOYER}/.genie-workbench-deploy/{CFG.app_name}/g1e/jobs"
CHILD = "run_ask_as_group"
STALE = b"# Databricks notebook source\n# previous version\n"
TASKS = ["prepare", "ask", "grade", "publish"]


class Workspace:
    """Keep the actual SOURCE imports and job settings, including across a reinstall."""

    def __init__(self):
        self.api_client = self
        self.files = {}
        self.imports = []
        self.settings = None
        self.writes = []
        self.reject = None

    def do(self, method, path, body=None):
        if method == "POST" and path == "/api/2.0/workspace/mkdirs":
            assert body["path"] == FOLDER
        elif method == "POST" and path == "/api/2.0/workspace/import":
            dst = body["path"]
            assert body["format"] == "SOURCE" and body["language"] == "PYTHON"
            assert body["overwrite"] is True
            self.imports.append(dst)
            if dst == self.reject:
                raise RuntimeError(f"Import refused: {dst}")
            self.files[dst] = base64.b64decode(body["content"], validate=True)
        elif method == "GET" and path == "/api/2.1/jobs/list?limit=100&expand_tasks=false":
            return {"jobs": [{"job_id": 1, "settings": self.settings}] if self.settings else []}
        elif method == "POST" and path == "/api/2.1/jobs/create":
            self.writes.append("create")
            self.settings = body
            return {"job_id": 1}
        elif method == "POST" and path == "/api/2.1/jobs/reset":
            assert body["job_id"] == 1
            self.writes.append("reset")
            self.settings = body["new_settings"]
        else:
            pytest.fail(f"Unexpected request: {method} {path}")
        return {}


@pytest.fixture
def workspace(monkeypatch):
    for name, result in {
        "upload_g1e_wheel": "fake.whl",
        "upload_g1e_requirements": "fake.txt",
        "upload_auto_optimize_artifacts": ("other.whl", "other.txt"),
        "set_job_permissions": None,
        "grant_directory_permissions": None,
    }.items():
        monkeypatch.setattr(g1e_job, name, Mock(return_value=result))
    return Workspace()


@pytest.mark.parametrize("upgrade", [False, True], ids=["fresh", "compatible-upgrade"])
def test_runner_installs_current_child_beside_ask_without_adding_a_task(workspace, upgrade):
    if upgrade:
        g1e_job.ensure_g1e_job(workspace, CFG, "fake-app", DEPLOYER)
        workspace.files[f"{FOLDER}/{CHILD}"] = STALE
        workspace.imports.clear()

    info = g1e_job.ensure_g1e_job(workspace, replace(CFG, update_only=upgrade), "fake-app", DEPLOYER)
    assert workspace.writes == (["create", "reset"] if upgrade else ["create"])
    tasks = workspace.settings["tasks"]
    assert [t["task_key"] for t in tasks] == TASKS
    for i, task in enumerate(tasks):
        assert task.get("depends_on", []) == ([{"task_key": TASKS[i - 1]}] if i else [])
        stem = f"run_{TASKS[i]}"
        assert task["notebook_task"]["notebook_path"] == f"/Workspace{FOLDER}/{stem}"
        assert workspace.files[f"{FOLDER}/{stem}"] == (ROOT / JOBS / f"{stem}.py").read_bytes()

    # Resolve the child just as the running ask task does, from the deployed job.
    settings = SimpleNamespace(
        tasks=[SimpleNamespace(**task) for task in tasks],
        environments=[SimpleNamespace(as_dict=env.copy) for env in workspace.settings["environments"]],
    )
    client = SimpleNamespace(jobs=SimpleNamespace(get=Mock(return_value=SimpleNamespace(settings=settings))))
    ctx = runner_context(client, job_id=str(info.job_id), notebook_path=tasks[1]["notebook_task"]["notebook_path"])
    child = workspace_api_path(ctx.child_notebook_path)
    assert child == f"{FOLDER}/{CHILD}"
    assert workspace.files.get(child) == (ROOT / JOBS / f"{CHILD}.py").read_bytes()
    assert sorted(workspace.imports) == sorted([child, *(f"{FOLDER}/run_{key}" for key in TASKS)])


def test_generate_only_leaves_runner_notebooks_alone(workspace):
    workspace.files[f"{FOLDER}/{CHILD}"] = STALE
    g1e_job.ensure_g1e_generate_job(workspace, CFG, "fake-app", DEPLOYER)
    assert [t["task_key"] for t in workspace.settings["tasks"]] == ["generate"]
    assert workspace.imports == [f"{FOLDER}/run_generate"]
    assert workspace.files[f"{FOLDER}/{CHILD}"] == STALE


@pytest.mark.parametrize("update_only", [False, True])
def test_disabled_install_skips_eval_uploads(workspace, monkeypatch, update_only):
    class EndOfJobPhase(Exception):
        pass

    for name, result in {
        "preflight_deployment": (),
        "get_deployer_user": DEPLOYER,
        "read_deployed_app_yaml": None,
        "get_app": None,
        "ensure_app": None,
        "get_app_service_principal": {"client_id": "fake-app"},
        "prepare_workspace_source": "fake",
        "ensure_uc_objects_and_grants": {},
        "ensure_gso_job": SimpleNamespace(job_id=2, run_as_bound=True),
    }.items():
        monkeypatch.setattr(install, name, Mock(return_value=result))
    monkeypatch.setattr(install, "ensure_g1e_experiment_folder", Mock(side_effect=EndOfJobPhase))
    with pytest.raises(EndOfJobPhase):
        install.run_install(workspace, replace(CFG, g1e_enabled=False, update_only=update_only))
    assert not workspace.imports and not workspace.writes
    g1e_job.upload_g1e_wheel.assert_not_called()


@pytest.mark.parametrize("stem", ["run_ask", CHILD])
def test_missing_runner_source_prevents_job_upsert(workspace, tmp_path, stem):
    jobs = tmp_path / JOBS
    jobs.mkdir(parents=True)
    for name in [CHILD, *(f"run_{key}" for key in TASKS)]:
        if name != stem:
            (jobs / f"{name}.py").write_bytes((ROOT / JOBS / f"{name}.py").read_bytes())
    with pytest.raises(FileNotFoundError, match=stem):
        g1e_job.ensure_g1e_job(workspace, replace(CFG, repo_root=str(tmp_path)), "fake-app", DEPLOYER)
    assert not workspace.writes
    g1e_job.upload_g1e_wheel.assert_not_called()


@pytest.mark.parametrize("stem", ["run_ask", CHILD, "run_generate"])
def test_rejected_import_prevents_job_upsert(workspace, stem):
    workspace.reject = f"{FOLDER}/{stem}"
    ensure = g1e_job.ensure_g1e_generate_job if stem == "run_generate" else g1e_job.ensure_g1e_job
    with pytest.raises(RuntimeError, match=f"Import refused: {workspace.reject}"):
        ensure(workspace, CFG, "fake-app", DEPLOYER)
    assert not workspace.writes
    g1e_job.upload_g1e_wheel.assert_not_called()
