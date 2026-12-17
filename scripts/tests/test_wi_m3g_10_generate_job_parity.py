"""Both install paths deploy the generate job the same way as the runner (job_params 1.5).

The runner, `genie-one-eval-runner`, reaches the app by two paths: the terminal installer deploys the bundle job
in `databricks.yml`, and `scripts/deploy.sh` resolves its ID, sets its permissions and patches `G1E_JOB_ID` into
`app.yaml`. The notebook installer builds the same job in `scripts/deploy_lib/g1e_job.py`, and
`scripts/deploy_lib/install.py` renders `G1E_JOB_ID`. The generate job, `genie-one-eval-generate`, must take the
same six steps, with `G1E_GENERATE_JOB_ID`. One set of checks runs for both jobs, and every expected value comes
from the contract (`contracts/package/job_params.yaml`): the runner from the top level, the generate job
from `generate_job`.

The runner case is the control: the same checks pass for a job both installers already deploy. The generate job
came with the human's described change (`.harness/requests/done/2026-11-05-platform-human-generate-job.md`).
If none of the five files names it any more, the case fails with GenerateJobAbsent.
"""

from __future__ import annotations

from contextlib import ExitStack
import copy
from dataclasses import dataclass
from pathlib import Path
from unittest import mock
import re
from typing import Any, Callable

import yaml

from scripts.deploy_lib import g1e_job
from tests.contract.g1e.contract_yaml import load_yaml
from scripts.deploy_lib.config import InstallConfig

REPO = Path(__file__).resolve().parents[2]
CONTRACT = REPO / "contracts" / "package" / "job_params.yaml"
JOBS_DIR = "./packages/genie-one-eval/src/genie_one_eval/jobs"
APP = "genie-workbench"

# The patterns deploy.sh's cleanup and --destroy delete (test_wi_m1_10_g1e_job_tags_avoid_every_cleanup_pattern).
CLEANUP_PATTERNS = {"persistent-dag", "deployment-job"}
CLEANUP_MANAGED_BY = {"backend-job-launcher"}


class GenerateJobAbsent(Exception):
    """The generate job is in neither the contract nor any of the five files: the described change isn't applied."""


@dataclass(frozen=True)
class Job:
    """One job's expected deployment, from the contract, and where each install path declares it."""

    job_name: str
    tasks: list[str]
    parameters: dict[str, str]
    setting: str
    pattern: str
    build: Callable[..., dict[str, Any]] | None
    installer_parameters: dict[str, str] | None
    installer_tasks: list[tuple[str, str, str | None]] | None
    ensure_call: str
    ensure: Callable[..., Any] | None


def _contract() -> dict[str, Any]:
    return load_yaml(CONTRACT)


def _parameters(block: dict[str, Any]) -> dict[str, str]:
    """The contract's parameters in order, each with its default, or "" for a required key (as the runner's)."""
    return {name: str(spec.get("default", "")) for name, spec in block["schema"]["properties"].items()}


def _runner() -> Job:
    contract = _contract()
    return Job(
        job_name=contract["job_name"],
        tasks=list(contract["tasks"]),
        parameters=_parameters(contract),
        setting="G1E_JOB_ID",
        pattern="g1e-linear-dag",
        build=g1e_job.build_job_settings,
        installer_parameters=g1e_job.JOB_PARAMETERS,
        installer_tasks=g1e_job.TASKS,
        ensure_call="ensure_g1e_job(w, cfg, app_sp_client_id, deployer_user)",
        ensure=g1e_job.ensure_g1e_job,
    )


def _generate() -> Job:
    block = _contract().get("generate_job") or {}
    return Job(
        job_name=block.get("job_name", "genie-one-eval-generate"),
        tasks=list(block.get("tasks") or []),
        parameters=_parameters(block) if block else {},
        setting=block.get("app_setting", "G1E_GENERATE_JOB_ID"),
        pattern="g1e-generate",
        build=getattr(g1e_job, "build_generate_job_settings", None),
        installer_parameters=getattr(g1e_job, "GENERATE_JOB_PARAMETERS", None),
        installer_tasks=getattr(g1e_job, "GENERATE_TASKS", None),
        ensure_call="ensure_g1e_generate_job(w, cfg, app_sp_client_id, deployer_user)",
        ensure=getattr(g1e_job, "ensure_g1e_generate_job", None),
    )


def _bundle_jobs() -> dict[str, Any]:
    return yaml.safe_load((REPO / "databricks.yml").read_text())["resources"]["jobs"]


def _app_env() -> dict[str, Any]:
    return {e["name"]: e.get("value") for e in yaml.safe_load((REPO / "app.yaml").read_text())["env"]}


def _text(*parts: str) -> str:
    return (REPO.joinpath(*parts)).read_text()


VOLUME = "/Volumes/main/genie_space_optimizer/app_artifacts"
NOTEBOOKS = "/Workspace/Users/me/g1e/jobs"
WHEEL = f"{VOLUME}/genie_one_eval-0.0.0-py3-none-any.whl"
REQUIREMENTS = f"{VOLUME}/genie_one_eval-requirements-job.txt"
GSO_WHEEL = f"{VOLUME}/genie_space_optimizer-0.0.0-py3-none-any.whl"
GSO_REQUIREMENTS = f"{VOLUME}/genie_space_optimizer-requirements-job.txt"
# Both jobs install the same four, in this order, on each path: the two locked requirements files, then the two
# wheels (databricks.yml's runner, and the generate job's "runner's environment").
BUNDLE_DEPENDENCIES = [
    "-r ./packages/genie-one-eval/requirements-job.txt",
    "-r ./packages/genie-space-optimizer/requirements-job.txt",
    ".build/genie_one_eval-0.0.0-py3-none-any.whl",
    ".build/genie_space_optimizer-0.0.0-py3-none-any.whl",
]
INSTALLER_DEPENDENCIES = [f"-r {REQUIREMENTS}", f"-r {GSO_REQUIREMENTS}", WHEEL, GSO_WHEEL]


def _cfg() -> InstallConfig:
    return InstallConfig(app_name=APP, catalog="main", warehouse_id="wh", repo_root="/tmp")


def _installer_settings(job: Job) -> dict[str, Any]:
    return job.build(
        _cfg(), NOTEBOOKS, WHEEL, REQUIREMENTS,
        auto_optimize_wheel_path=GSO_WHEEL, auto_optimize_requirements_path=GSO_REQUIREMENTS,
    )


# --- the notebook installer's ensure_* step, against a recording workspace ----------------------

LIST = "/api/2.1/jobs/list?limit=100&expand_tasks=false"
CREATE = "/api/2.1/jobs/create"
RESET = "/api/2.1/jobs/reset"
STATUS = "/api/2.0/workspace/get-status?path=%2FUsers%2Fme%2Fg1e%2Fjobs"
SP = "app-sp"
DEPLOYER = "me@example.com"
RUN_AS_REFUSAL = RuntimeError("PERMISSION_DENIED: the caller doesn't have servicePrincipal.user on the principal")
JOB_ACL = {"access_control_list": [
    {"user_name": DEPLOYER, "permission_level": "IS_OWNER"},
    {"group_name": "users", "permission_level": "CAN_VIEW"},
    {"service_principal_name": SP, "permission_level": "CAN_MANAGE"},
]}
DIRECTORY_ACL = {"access_control_list": [{"service_principal_name": SP, "permission_level": "CAN_MANAGE"}]}


class RecordingWorkspace:
    """A workspace client whose every API call is recorded and answered from a script: (method, path) -> a value,
    an exception to raise, or a list of those, used in turn."""

    def __init__(self, answers: dict[tuple[str, str], Any]):
        self.answers = {key: list(value) if isinstance(value, list) else value for key, value in answers.items()}
        self.calls: list[tuple[str, str, Any]] = []
        self.api_client = self

    def do(self, method: str, path: str, body: Any = None) -> Any:
        self.calls.append((method, path, copy.deepcopy(body)))
        answer = self.answers.get((method, path), {})
        if isinstance(answer, list):
            answer = answer.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return copy.deepcopy(answer)

    @property
    def writes(self) -> list[tuple[str, str, Any]]:
        return [call for call in self.calls if call[0] != "GET"]


def _other_jobs(job: Job) -> list[dict[str, Any]]:
    """Jobs the workspace already holds that this job's install must never touch: the other Genie One Eval job (the
    runner, for the generate job), this job's bundle copy, this job for another app, and the optimization job."""
    other_name, other_pattern = (
        ("genie-one-eval-generate", "g1e-generate") if job.job_name == "genie-one-eval-runner"
        else ("genie-one-eval-runner", "g1e-linear-dag")
    )
    tags = {"app": APP, "managed-by": "notebook-installer", "component": "genie-one-eval"}
    return [
        {"job_id": 11, "settings": {"name": f"{APP}-{other_name}", "tags": {**tags, "pattern": other_pattern}}},
        {"job_id": 12, "settings": {"name": job.job_name, "tags": {**tags, "managed-by": "databricks-bundle",
                                                                   "pattern": job.pattern}}},
        {"job_id": 13, "settings": {"name": f"other-app-{job.job_name}",
                                    "tags": {**tags, "app": "other-app", "pattern": job.pattern}}},
        {"job_id": 14, "settings": {"name": f"{APP}-gso-optimization-runner",
                                    "tags": {"app": APP, "managed-by": "notebook-installer", "pattern": "gso-linear-dag"}}},
    ]


def _run_ensure(job: Job, answers: dict[tuple[str, str], Any], sp: str = SP):
    """ensure_* with its uploads stubbed and its workspace recorded: (workspace, notebooks uploaded, result or error)."""
    uploaded: list[list[str]] = []

    def upload(w, cfg, deployer_user, tasks=g1e_job.TASKS):
        uploaded.append([stem for _key, stem, _dep in tasks])
        return NOTEBOOKS

    w = RecordingWorkspace({("GET", STATUS): {"object_id": 7}, **answers})
    with ExitStack() as stack:
        stack.enter_context(mock.patch.object(g1e_job, "upload_job_notebooks", upload))
        stack.enter_context(mock.patch.object(g1e_job, "upload_g1e_wheel", lambda w, cfg: WHEEL))
        stack.enter_context(mock.patch.object(g1e_job, "upload_g1e_requirements", lambda w, cfg, wheel: REQUIREMENTS))
        stack.enter_context(mock.patch.object(
            g1e_job, "upload_auto_optimize_artifacts", lambda w, cfg: (GSO_WHEEL, GSO_REQUIREMENTS)))
        try:
            return w, uploaded, job.ensure(w, _cfg(), sp, DEPLOYER)
        except Exception as exc:  # noqa: BLE001 - each case asserts the exact error it expects
            return w, uploaded, exc


def _permissions(job_id: int) -> list[tuple[str, str, Any]]:
    return [("PUT", f"/api/2.0/permissions/jobs/{job_id}", JOB_ACL),
            ("PATCH", "/api/2.0/permissions/directories/7", DIRECTORY_ACL)]


def _assert_ensure_the_same_way(job: Job) -> None:
    """Create, a repeat install, run_as and its fallback, an error that isn't the fallback's, permissions, and no
    other job touched, each by its exact calls."""
    assert job.ensure is not None, f"g1e_job.py: no ensure_* for {job.job_name}"
    settings = _installer_settings(job)
    bound = {**settings, "run_as": {"service_principal_name": SP}}
    stems = [f"run_{task}" for task in job.tasks]
    name = f"{APP}-{job.job_name}"
    others = _other_jobs(job)

    def info_of(result, job_id: int, run_as_bound: bool) -> None:
        assert not isinstance(result, Exception), result
        assert (result.job_id, result.job_name, result.notebooks_path, result.wheel_path, result.run_as_bound) == (
            job_id, name, NOTEBOOKS, WHEEL, run_as_bound)

    # Creation: none of the existing jobs is this one, so one create, bound to the app SP, then its permissions.
    w, uploaded, result = _run_ensure(job, {("GET", LIST): {"jobs": others}, ("POST", CREATE): {"job_id": 41}})
    assert uploaded == [stems], "ensure uploads exactly this job's notebooks"
    assert w.writes == [("POST", CREATE, bound), *_permissions(41)], "create: other jobs untouched"
    info_of(result, 41, True)

    # A repeat install finds its own job by name and tags among the others and resets it; nothing is created.
    own = {"job_id": 21, "settings": {"name": name, "tags": dict(settings["tags"])}}
    w, _uploaded, result = _run_ensure(job, {("GET", LIST): {"jobs": [*others, own]}})
    assert w.writes == [("POST", RESET, {"job_id": 21, "new_settings": bound}), *_permissions(21)], "reset"
    info_of(result, 21, True)

    # Without servicePrincipal.user on the app SP: the same create again without run_as.
    w, _uploaded, result = _run_ensure(
        job, {("GET", LIST): {"jobs": others}, ("POST", CREATE): [RUN_AS_REFUSAL, {"job_id": 42}]})
    assert w.writes == [("POST", CREATE, bound), ("POST", CREATE, settings), *_permissions(42)], "run_as fallback"
    info_of(result, 42, False)

    # Any other create error is raised: no retry, no permissions.
    boom = RuntimeError("INTERNAL_ERROR")
    w, _uploaded, result = _run_ensure(job, {("GET", LIST): {"jobs": others}, ("POST", CREATE): boom})
    assert result is boom and w.writes == [("POST", CREATE, bound)], "another error"

    # No app SP: refused before any workspace call.
    w, _uploaded, result = _run_ensure(job, {("GET", LIST): {"jobs": others}}, sp="")
    assert isinstance(result, ValueError) and w.calls == [], "no app service principal"


def _present_anywhere(job: Job) -> bool:
    """Whether any of the five install files names the job. None is the only state the expected failure covers.

    The contract isn't one of them: job_params 1.5 lands with architect's branch, before the human applies the
    described change, so the contract alone must not end the expected failure. A file that names the job while
    the contract doesn't still fails, in the checks below.
    """
    return any(
        (
            job.job_name in _bundle_jobs(),
            job.setting in _app_env(),
            job.setting in _text("scripts", "deploy.sh"),
            job.setting in _text("scripts", "deploy_lib", "install.py"),
            job.build is not None or job.installer_parameters is not None or job.installer_tasks is not None
            or job.ensure is not None,
        )
    )


def _assert_deployed_the_same_way(job: Job) -> None:
    # The contract: a name, at least one task, and the parameters.
    assert job.tasks, f"{job.job_name}: the contract names no tasks"
    assert job.parameters, f"{job.job_name}: the contract names no parameters"

    # 1. The bundle job (the terminal installer).
    bundle = _bundle_jobs().get(job.job_name)
    assert bundle is not None, f"databricks.yml: no resources.jobs.{job.job_name}"
    assert bundle["name"] == job.job_name
    assert [p["name"] for p in bundle["parameters"]] == list(job.parameters), "databricks.yml: parameter order"
    assert {p["name"]: p["default"] for p in bundle["parameters"]} == job.parameters, "databricks.yml: defaults"
    assert [t["task_key"] for t in bundle["tasks"]] == job.tasks
    assert [t.get("depends_on", [{}])[0].get("task_key") for t in bundle["tasks"]] == [None, *job.tasks[:-1]]
    for task in bundle["tasks"]:
        assert task["notebook_task"]["notebook_path"] == f"{JOBS_DIR}/run_{task['task_key']}.py"
        notebook = REPO / task["notebook_task"]["notebook_path"]
        assert notebook.read_text().startswith("# Databricks notebook source"), f"{notebook.name}: not a notebook"
        assert task["notebook_task"]["base_parameters"] == {k: f"{{{{job.parameters.{k}}}}}" for k in job.parameters}
    (bundle_env,) = bundle["environments"]
    assert bundle_env["spec"]["environment_version"] == "4"
    assert bundle["tags"]["component"] == "genie-one-eval"
    assert bundle["tags"]["pattern"] == job.pattern
    assert bundle["tags"]["managed-by"] == "databricks-bundle"
    assert "run_as" not in bundle, "the bundle job sets no run_as; the app sets it at startup"

    # 2. The notebook installer's job: the same job as the bundle's, apart from what each path sets for itself.
    assert job.build is not None, f"g1e_job.py: no builder for {job.job_name}"
    assert job.installer_parameters == job.parameters, "g1e_job.py: parameters or defaults"
    assert [key for key, _stem, _dep in job.installer_tasks] == job.tasks, "g1e_job.py: tasks"
    settings = _installer_settings(job)
    assert settings["name"] == f"{APP}-{job.job_name}"
    for key in ("description", "max_concurrent_runs", "queue", "parameters"):
        assert settings[key] == bundle[key], f"g1e_job.py {key} differs from databricks.yml"
    assert settings["tags"] == {**bundle["tags"], "app": APP, "managed-by": "notebook-installer"}
    assert [t["task_key"] for t in settings["tasks"]] == [t["task_key"] for t in bundle["tasks"]]
    for ours, theirs in zip(settings["tasks"], bundle["tasks"], strict=True):
        assert ours.get("depends_on") == theirs.get("depends_on"), ours["task_key"]
        assert ours["notebook_task"]["base_parameters"] == theirs["notebook_task"]["base_parameters"]
        assert ours["notebook_task"]["notebook_path"].rsplit("/", 1)[-1] == (
            theirs["notebook_task"]["notebook_path"].rsplit("/", 1)[-1].removesuffix(".py")
        )
        for key in ("environment_key", "timeout_seconds", "max_retries"):
            assert ours[key] == theirs[key], (ours["task_key"], key)
    (ours_env,) = settings["environments"]
    assert ours_env["environment_key"] == bundle_env["environment_key"]
    assert ours_env["spec"]["environment_version"] == bundle_env["spec"]["environment_version"]
    # Both lists exactly, per path: each requirements file and each wheel in its place.
    assert bundle_env["spec"]["dependencies"] == BUNDLE_DEPENDENCIES, "databricks.yml: dependencies"
    assert ours_env["spec"]["dependencies"] == INSTALLER_DEPENDENCIES, "g1e_job.py: dependencies"
    assert "run_as" not in settings, "ensure_* binds run_as, not the settings builder"

    # 3. Neither path's tags match what deploy.sh's cleanup deletes.
    for tags in (bundle["tags"], settings["tags"]):
        assert tags["pattern"] not in CLEANUP_PATTERNS
        assert tags["managed-by"] not in CLEANUP_MANAGED_BY

    # 4. The terminal installer resolves the ID, refuses to go on without it, sets permissions and patches app.yaml.
    deploy_sh = _text("scripts", "deploy.sh")
    setting = job.setting
    assert f"print(s['resources']['jobs']['{job.job_name}']['id'])" in deploy_sh
    # The stop must be inside this setting's own if block: a later `exit 1` (the runner's) doesn't count.
    empty_block = re.search(rf'\nif \[ -z "\${setting}" \]; then\n(.*?)\nfi\n', deploy_sh, re.S)
    assert empty_block and re.search(r"^\s*exit 1$", empty_block.group(1), re.M), (
        f"deploy.sh doesn't stop when {setting} is empty"
    )
    assert f'/api/2.0/permissions/jobs/${setting}' in deploy_sh
    assert f'[ -n "${setting}" ] && _APP_YAML_VALUES+=("{setting}=${setting}")' in deploy_sh

    # 5. app.yaml carries the placeholder both installers fill.
    assert _app_env().get(setting) == f"__{setting}__", f"app.yaml: no {setting} placeholder"

    # 6. The notebook installer creates the job and renders its ID into app.yaml.
    install_py = _text("scripts", "deploy_lib", "install.py")
    assert job.ensure_call in install_py
    assert re.search(rf'"{setting}": str\(\w+\.job_id\)', install_py), f"install.py doesn't render {setting}"

    # 7. What that call does: ensure_* against a recording workspace.
    _assert_ensure_the_same_way(job)


def test_wi_m3g_10_runner_job_deployed_the_same_way_by_both_installers():
    """The control: the same checks pass for the runner as both installers deploy it today."""
    runner = _runner()

    assert _present_anywhere(runner)
    _assert_deployed_the_same_way(runner)


def test_wi_m3g_10_generate_job_deployed_the_same_way_by_both_installers():
    generate = _generate()

    if not _present_anywhere(generate):
        raise GenerateJobAbsent(generate.job_name)
    assert generate.job_name == "genie-one-eval-generate"
    assert generate.setting == "G1E_GENERATE_JOB_ID"
    assert "pattern=g1e-generate" in CONTRACT.read_text(), "job_params: the generate job's pattern tag moved"
    _assert_deployed_the_same_way(generate)
