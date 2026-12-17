"""SDK/REST-native Genie One Eval job deployment for notebook installs."""

from __future__ import annotations

from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from typing import Any
from urllib.parse import quote

from .config import G1eJobInfo, InstallConfig
from .gso_job import _api_do, _upload_artifact, grant_directory_permissions, set_job_permissions
from .uc import experiment_folder_acl
from .workspace_source import default_g1e_path, mkdirs, upload_source_notebook, workspace_api_path


# Genie One Eval linear 4-task DAG. This MIRRORS the
# `genie-one-eval-runner` job in the root databricks.yml (parity test in
# backend/tests/test_deploy_lib.py): same task keys, order, entrypoints, linear
# dependencies, and per-task base_parameters. Each entry is
# (task_key, notebook_stem, depends_on). Every task gets every job parameter as
# a base_parameter and reads durable Delta state by run_id; no task values.
TASKS = [
    ("prepare", "run_prepare", None),
    ("ask", "run_ask", "prepare"),
    ("grade", "run_grade", "ask"),
    ("publish", "run_publish", "grade"),
]

# Declared job parameters + defaults: exactly the job-parameter contract
# (package/job_params.yaml 1.7): the keys without eval_identity,
# then the two optional keys, then clear_history (default "true"), declared
# here and in the bundle together. Values are strings, as Jobs job
# parameters are. The router sends the keys on every run_now and the keys
# only when their app settings are non-empty.
JOB_PARAMETERS = {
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

TASK_TIMEOUT_SECONDS = 7200
WHEEL_FILENAME = "genie_one_eval-0.0.0-py3-none-any.whl"

# Genie One Eval generate (M3-G): one task. This MIRRORS the
# `genie-one-eval-generate` job in the root databricks.yml (parity test in
# scripts/tests/test_wi_m3g_10_generate_job_parity.py), with exactly
# job_params 1.5's generate_job parameters and defaults, in order.
GENERATE_JOB_BASENAME = "genie-one-eval-generate"
GENERATE_TASKS = [("generate", "run_generate", None)]
GENERATE_JOB_PARAMETERS = {
    "generate_run_id": "",
    "catalog": "",
    "schema": "genie_one_eval",
    "scope_id": "",
    "scope_version": "",
    "plan_version": "",
    "warehouse_id": "",
    "llm_endpoint": "",
    "round_trip_endpoint": "",
    "experiment_folder": "",
    "holdout_seed": "0",
    "holdout_share": "0.2",
}


def _jobs_dir(repo_root: Path) -> Path:
    return repo_root / "packages" / "genie-one-eval" / "src" / "genie_one_eval" / "jobs"


def upload_job_notebooks(w, cfg: InstallConfig, deployer_user: str, tasks=TASKS) -> str:
    repo_root = Path(cfg.repo_root or "").resolve()
    jobs_dir = _jobs_dir(repo_root)
    if not jobs_dir.exists():
        raise FileNotFoundError(f"Genie One Eval jobs directory not found: {jobs_dir}")

    notebooks_path = f"{default_g1e_path(deployer_user, cfg.app_name)}/jobs"
    mkdirs(w, notebooks_path)
    stems = [stem for _key, stem, _dep in tasks]
    if cfg.g1e_enabled is True and "run_ask" in stems:
        # Ask submits a one-time run using this sibling, not a fifth DAG task.
        stems.append("run_ask_as_group")
    for notebook_stem in stems:
        upload_source_notebook(w, jobs_dir / f"{notebook_stem}.py", f"{notebooks_path}/{notebook_stem}")
    return notebooks_path


def build_g1e_wheel(repo_root: Path) -> Path:
    package_dir = repo_root / "packages" / "genie-one-eval"
    if not package_dir.exists():
        raise FileNotFoundError(f"Genie One Eval package directory not found: {package_dir}")

    tmp_dir = Path(tempfile.mkdtemp(prefix="genie-g1e-wheel-"))
    try:
        cmd = [
            sys.executable,
            "-m",
            "pip",
            "wheel",
            "--no-deps",
            "--no-build-isolation",
            "--wheel-dir",
            str(tmp_dir),
            ".",
        ]
        result = subprocess.run(cmd, cwd=package_dir, capture_output=True, text=True, check=False)
        if result.returncode != 0:
            raise RuntimeError(
                "Could not build Genie One Eval wheel. Ensure hatchling is installed "
                f"in the notebook environment.\nstdout:\n{result.stdout}\nstderr:\n{result.stderr}"
            )
        wheels = sorted(tmp_dir.glob("genie_one_eval-*.whl"))
        if not wheels:
            raise RuntimeError("Genie One Eval wheel build completed but no wheel was produced")
        stable = tmp_dir / WHEEL_FILENAME
        shutil.copyfile(wheels[0], stable)
        return stable
    except Exception:
        shutil.rmtree(tmp_dir, ignore_errors=True)
        raise


def upload_g1e_wheel(w, cfg: InstallConfig) -> str:
    repo_root = Path(cfg.repo_root or "").resolve()
    # Next to the GSO wheel in the GSO app_artifacts volume; the job's run_as
    # (the app service principal) already reads it.
    wheel_path = cfg.g1e_wheel_path or f"/Volumes/{cfg.catalog}/{cfg.gso_schema}/app_artifacts/{WHEEL_FILENAME}"
    built = build_g1e_wheel(repo_root)
    try:
        _upload_artifact(w, built, wheel_path)
    finally:
        shutil.rmtree(built.parent, ignore_errors=True)
    return wheel_path


def upload_g1e_requirements(w, cfg: InstallConfig, wheel_path: str) -> str:
    """Upload the locked job requirements next to the wheel (see gso_job)."""
    local = Path(cfg.repo_root or "").resolve() / "packages" / "genie-one-eval" / "requirements-job.txt"
    if not local.exists():
        raise FileNotFoundError(f"Genie One Eval job requirements not found: {local}")
    requirements_path = f"{wheel_path.rsplit('/', 1)[0]}/genie_one_eval-requirements-job.txt"
    _upload_artifact(w, local, requirements_path)
    return requirements_path


def upload_auto_optimize_artifacts(w, cfg: InstallConfig) -> tuple[str, str]:
    """Build and upload the Auto-Optimize wheel and its locked requirements for this job.

    The AI graders import Auto-Optimize's llm_route (scorers/ai.py), so the runner installs
    the wheel too, with Auto-Optimize's own pins from the same uv.lock. The same paths as
    ensure_gso_job's, so this doesn't depend on that step having run first.
    """
    from . import gso_job

    wheel_path = gso_job.upload_gso_wheel(w, cfg)
    return wheel_path, gso_job.upload_gso_requirements(w, cfg, wheel_path)


def _task_payload(
    task_key: str,
    notebook_stem: str,
    depends_on: str | None,
    notebooks_path: str,
    parameters: dict[str, str] = JOB_PARAMETERS,
) -> dict[str, Any]:
    task: dict[str, Any] = {
        "task_key": task_key,
        "notebook_task": {
            "notebook_path": f"{notebooks_path}/{notebook_stem}",
            "source": "WORKSPACE",
            "base_parameters": {
                key: f"{{{{job.parameters.{key}}}}}" for key in parameters
            },
        },
        "environment_key": "default",
        "timeout_seconds": TASK_TIMEOUT_SECONDS,
        "max_retries": 0,
    }
    if depends_on:
        task["depends_on"] = [{"task_key": depends_on}]
    return task


def build_job_settings(
    cfg: InstallConfig,
    notebooks_path: str,
    wheel_path: str,
    requirements_path: str,
    *,
    auto_optimize_wheel_path: str,
    auto_optimize_requirements_path: str,
) -> dict[str, Any]:
    cfg = cfg.normalized()
    return {
        "name": cfg.g1e_job_name,
        "description": (
            "Genie One Eval runner managed by Genie Workbench "
            "(prepare -> ask -> grade -> publish). "
            "Linear 4-task serverless DAG; every task reads job parameters and "
            "durable Delta state by run_id. Writes only to the genie_one_eval "
            "schema and its volumes."
        ),
        "max_concurrent_runs": 4,
        "queue": {"enabled": True},
        "tags": {
            "app": cfg.app_name,
            "managed-by": "notebook-installer",
            "component": "genie-one-eval",
            "pattern": "g1e-linear-dag",
        },
        "parameters": [{"name": name, "default": default} for name, default in JOB_PARAMETERS.items()],
        "tasks": [_task_payload(*task, notebooks_path) for task in TASKS],
        "environments": [
            {
                "environment_key": "default",
                "spec": {
                    "environment_version": "4",
                    # The bundle's order: both locked pin files, then both wheels.
                    "dependencies": [
                        f"-r {requirements_path}",
                        f"-r {auto_optimize_requirements_path}",
                        wheel_path,
                        auto_optimize_wheel_path,
                    ],
                },
            }
        ],
    }


def generate_job_name(cfg: InstallConfig) -> str:
    app_name = (cfg.app_name or "").strip()
    return f"{app_name}-{GENERATE_JOB_BASENAME}" if app_name else GENERATE_JOB_BASENAME


def build_generate_job_settings(
    cfg: InstallConfig,
    notebooks_path: str,
    wheel_path: str,
    requirements_path: str,
    *,
    auto_optimize_wheel_path: str,
    auto_optimize_requirements_path: str,
) -> dict[str, Any]:
    cfg = cfg.normalized()
    return {
        "name": generate_job_name(cfg),
        "description": (
            "Genie One Eval benchmark generation managed by Genie Workbench. "
            "One serverless task builds a benchmark version from a scope and its "
            "plan; it reads and writes durable Delta state by generate_run_id and "
            "writes only to the genie_one_eval schema and its volumes."
        ),
        "max_concurrent_runs": 1,
        "queue": {"enabled": True},
        "tags": {
            "app": cfg.app_name,
            "managed-by": "notebook-installer",
            "component": "genie-one-eval",
            "pattern": "g1e-generate",
        },
        "parameters": [{"name": name, "default": default} for name, default in GENERATE_JOB_PARAMETERS.items()],
        "tasks": [
            _task_payload(*task, notebooks_path, parameters=GENERATE_JOB_PARAMETERS) for task in GENERATE_TASKS
        ],
        "environments": [
            {
                "environment_key": "default",
                "spec": {
                    "environment_version": "4",
                    # The runner's environment, in the bundle's order.
                    "dependencies": [
                        f"-r {requirements_path}",
                        f"-r {auto_optimize_requirements_path}",
                        wheel_path,
                        auto_optimize_wheel_path,
                    ],
                },
            }
        ],
    }


def _job_matches_settings(job: dict[str, Any], settings: dict[str, Any]) -> bool:
    job_settings = job.get("settings") or {}
    job_tags = job_settings.get("tags") or {}
    tags = settings.get("tags") or {}
    return job_settings.get("name") == settings.get("name") and all(
        job_tags.get(key) == tags.get(key) for key in ("app", "managed-by", "component", "pattern")
    )


def find_existing_job(w, settings: dict[str, Any]) -> int | None:
    page_token: str | None = None
    while True:
        path = "/api/2.1/jobs/list?limit=100&expand_tasks=false"
        if page_token:
            path += f"&page_token={quote(page_token, safe='')}"
        data = _api_do(w, "GET", path)
        for job in data.get("jobs") or []:
            if _job_matches_settings(job, settings):
                return int(job["job_id"])
        page_token = data.get("next_page_token")
        if not page_token:
            return None


def upsert_job(w, settings: dict[str, Any]) -> int:
    existing_id = find_existing_job(w, settings)
    if existing_id:
        _api_do(w, "POST", "/api/2.1/jobs/reset", {"job_id": existing_id, "new_settings": settings})
        return existing_id
    created = _api_do(w, "POST", "/api/2.1/jobs/create", settings)
    return int(created["job_id"])


def ensure_g1e_job(w, cfg: InstallConfig, app_sp_client_id: str, deployer_user: str) -> G1eJobInfo:
    cfg = cfg.normalized()
    notebooks_path = upload_job_notebooks(w, cfg, deployer_user)
    wheel_path = upload_g1e_wheel(w, cfg)
    requirements_path = upload_g1e_requirements(w, cfg, wheel_path)
    auto_optimize_wheel_path, auto_optimize_requirements_path = upload_auto_optimize_artifacts(w, cfg)
    settings = build_job_settings(
        cfg,
        notebooks_path,
        wheel_path,
        requirements_path,
        auto_optimize_wheel_path=auto_optimize_wheel_path,
        auto_optimize_requirements_path=auto_optimize_requirements_path,
    )
    if not app_sp_client_id:
        raise ValueError("Explicit app service principal required for Job run_as")
    # Same run_as fallback as ensure_gso_job: without servicePrincipal.user on
    # the app SP, create the job without run_as; the app sets it at startup.
    settings["run_as"] = {"service_principal_name": app_sp_client_id}
    run_as_bound = True
    try:
        job_id = upsert_job(w, settings)
    except Exception as exc:
        if "servicePrincipal.user" not in str(exc):
            raise
        del settings["run_as"]
        run_as_bound = False
        job_id = upsert_job(w, settings)
    set_job_permissions(w, job_id, deployer_user, app_sp_client_id)
    grant_directory_permissions(w, notebooks_path, app_sp_client_id)
    return G1eJobInfo(
        job_id=job_id,
        job_name=cfg.g1e_job_name,
        notebooks_path=notebooks_path,
        wheel_path=wheel_path,
        run_as_bound=run_as_bound,
    )


def ensure_g1e_generate_job(w, cfg: InstallConfig, app_sp_client_id: str, deployer_user: str) -> G1eJobInfo:
    """The generate job, the same way as ensure_g1e_job: same artifacts, run_as fallback and permissions."""
    cfg = cfg.normalized()
    notebooks_path = upload_job_notebooks(w, cfg, deployer_user, tasks=GENERATE_TASKS)
    wheel_path = upload_g1e_wheel(w, cfg)
    requirements_path = upload_g1e_requirements(w, cfg, wheel_path)
    auto_optimize_wheel_path, auto_optimize_requirements_path = upload_auto_optimize_artifacts(w, cfg)
    settings = build_generate_job_settings(
        cfg,
        notebooks_path,
        wheel_path,
        requirements_path,
        auto_optimize_wheel_path=auto_optimize_wheel_path,
        auto_optimize_requirements_path=auto_optimize_requirements_path,
    )
    if not app_sp_client_id:
        raise ValueError("Explicit app service principal required for Job run_as")
    settings["run_as"] = {"service_principal_name": app_sp_client_id}
    run_as_bound = True
    try:
        job_id = upsert_job(w, settings)
    except Exception as exc:
        if "servicePrincipal.user" not in str(exc):
            raise
        del settings["run_as"]
        run_as_bound = False
        job_id = upsert_job(w, settings)
    set_job_permissions(w, job_id, deployer_user, app_sp_client_id)
    grant_directory_permissions(w, notebooks_path, app_sp_client_id)
    return G1eJobInfo(
        job_id=job_id,
        job_name=generate_job_name(cfg),
        notebooks_path=notebooks_path,
        wheel_path=wheel_path,
        run_as_bound=run_as_bound,
    )


def ensure_g1e_experiment_folder(w, folder: str, app_sp_client_id: str, access_group: str) -> list[str]:
    """Create the MLflow experiment folder and set its permissions.

    Best effort, like the other folder grants: tracing never fails a run
    (permissions.md §3, Optional), so a failure is returned for the installer
    to report, not raised.
    """
    try:
        mkdirs(w, folder)
        status = _api_do(
            w, "GET", f"/api/2.0/workspace/get-status?path={quote(workspace_api_path(folder), safe='')}"
        )
        object_id = status.get("object_id")
        if not object_id:
            return [f"experiment folder {folder}: no object id after mkdirs"]
        _api_do(
            w,
            "PATCH",
            f"/api/2.0/permissions/directories/{object_id}",
            {"access_control_list": experiment_folder_acl(app_sp_client_id, access_group)},
        )
    except Exception as exc:  # noqa: BLE001
        return [f"experiment folder {folder}: {str(exc).splitlines()[-1] if str(exc) else exc!r}"]
    return []

