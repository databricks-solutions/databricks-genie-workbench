"""Guards for the Genie One Eval job's locked requirements file."""

import re
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

from scripts.deploy_lib.workspace_source import contains_private_registry_url
from scripts.export_gso_job_requirements import (
    BASE_PACKAGES_SNAPSHOT_PATH,
    OUTPUT_PATH,
    load_base_package_names,
    normalize_name,
    output_path_for,
    requirement_name,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
G1E_OUTPUT_PATH = output_path_for("genie-one-eval")


def _pins(path: Path) -> dict[str, set[str]]:
    pins: dict[str, set[str]] = {}
    for line in path.read_text().splitlines():
        name = requirement_name(line)
        if name:
            spec = line.split(";", 1)[0].strip()
            pins.setdefault(name, set()).add(spec.split("==", 1)[1])
    return pins


def test_wi_m1_02_requirements_match_uv_lock_versions():
    lock = tomllib.loads((REPO_ROOT / "uv.lock").read_text())
    locked: dict[str, set[str]] = {}
    for package in lock["package"]:
        if "version" in package:
            locked.setdefault(normalize_name(package["name"]), set()).add(package["version"])

    pins = _pins(G1E_OUTPUT_PATH)
    assert pins, "genie-one-eval requirements-job.txt has no pins"
    for name, versions in pins.items():
        assert versions <= locked.get(name, set()), (
            f"{name}=={versions} not in uv.lock; run "
            "python scripts/export_gso_job_requirements.py --package genie-one-eval"
        )


def test_wi_m1_02_requirements_exclude_base_packages_and_private_registries():
    content = G1E_OUTPUT_PATH.read_text()
    assert not set(_pins(G1E_OUTPUT_PATH)) & load_base_package_names(BASE_PACKAGES_SNAPSHOT_PATH)
    assert not contains_private_registry_url(content)
    assert "--index-url" not in content and "--extra-index-url" not in content


def test_wi_m1_02_requirements_are_fresh():
    result = subprocess.run(
        [sys.executable, str(REPO_ROOT / "scripts" / "export_gso_job_requirements.py"),
         "--package", "genie-one-eval", "--check"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_wi_m1_02_default_still_targets_auto_optimize():
    assert OUTPUT_PATH == output_path_for("genie-space-optimizer")


# --- The AI graders: Auto-Optimize in the runner job (window, beside) ---------------------
# scorers/ai.py imports Auto-Optimize's llm_route, so the runner installs the Auto-Optimize wheel on
# both install paths, with Auto-Optimize's own locked pins next to the runner's (both from uv.lock).

_PIN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*==[^\s;]+(\s*;.*)?$")
_FIXED_WHEEL = re.compile(r"(^|/)(genie_one_eval|genie_space_optimizer)-0\.0\.0-py3-none-any\.whl$")


def _bundle_runner_dependencies() -> list[str]:
    yaml = pytest.importorskip("yaml")
    job = yaml.safe_load((REPO_ROOT / "databricks.yml").read_text())["resources"]["jobs"]["genie-one-eval-runner"]
    (env,) = job["environments"]
    return list(env["spec"]["dependencies"])


def _installer_runner_dependencies() -> list[str]:
    from scripts.deploy_lib import g1e_job
    from scripts.deploy_lib.config import InstallConfig

    artifacts = "/Volumes/main/genie_space_optimizer/app_artifacts"
    settings = g1e_job.build_job_settings(
        InstallConfig(app_name="genie-workbench", catalog="main", warehouse_id="wh", repo_root="/tmp"),
        "/Workspace/Users/me/g1e/jobs",
        f"{artifacts}/genie_one_eval-0.0.0-py3-none-any.whl",
        f"{artifacts}/genie_one_eval-requirements-job.txt",
        auto_optimize_wheel_path=f"{artifacts}/genie_space_optimizer-0.0.0-py3-none-any.whl",
        auto_optimize_requirements_path=f"{artifacts}/genie_space_optimizer-requirements-job.txt",
    )
    (env,) = settings["environments"]
    return list(env["spec"]["dependencies"])


def _kind(entry: str) -> tuple[str, str]:
    """One dependency entry, path-free: ("requirements", <package>), ("wheel", <file>) or ("other", entry).
    The bundle names a package's pins `./packages/<package>/requirements-job.txt`, the installer
    `<volume>/<package_underscored>-requirements-job.txt`."""
    if entry.startswith("-r "):
        path = entry[3:].strip()
        if m := re.fullmatch(r"\./packages/([a-z0-9-]+)/requirements-job\.txt", path):
            return ("requirements", m.group(1).replace("-", "_"))
        if m := re.fullmatch(r"/Volumes/.+/([a-z0-9_]+)-requirements-job\.txt", path):
            return ("requirements", m.group(1))
        return ("other", entry)
    if _FIXED_WHEEL.search(entry):
        return ("wheel", entry.rsplit("/", 1)[-1])
    return ("other", entry)


def test_ai_graders_runner_lists_the_auto_optimize_wheel():
    """Both paths install the Auto-Optimize wheel and its locked pins, and the bundle's wheel is the
    file the `default` artifact builds."""
    for deps in (_bundle_runner_dependencies(), _installer_runner_dependencies()):
        kinds = [_kind(d) for d in deps]
        assert ("wheel", "genie_space_optimizer-0.0.0-py3-none-any.whl") in kinds, deps
        assert ("requirements", "genie_space_optimizer") in kinds, deps
    yaml = pytest.importorskip("yaml")
    artifacts = yaml.safe_load((REPO_ROOT / "databricks.yml").read_text())["artifacts"]
    assert "cp .build/genie_space_optimizer-*.whl .build/genie_space_optimizer-0.0.0-py3-none-any.whl" in (
        artifacts["default"]["build"]
    )


def test_ai_graders_both_paths_list_the_same_dependencies():
    """Parity, like G1E_JOB_ID's: the bundle and g1e_job.py list the same dependencies, in the same order."""
    assert [_kind(d) for d in _bundle_runner_dependencies()] == [
        _kind(d) for d in _installer_runner_dependencies()
    ] == [
        ("requirements", "genie_one_eval"),
        ("requirements", "genie_space_optimizer"),
        ("wheel", "genie_one_eval-0.0.0-py3-none-any.whl"),
        ("wheel", "genie_space_optimizer-0.0.0-py3-none-any.whl"),
    ]


def test_ai_graders_runner_dependencies_are_locked_files_or_fixed_wheels():
    """Nothing the runner installs comes from the live index unpinned: every entry is a locked
    requirements file or a workspace wheel at its fixed filename."""
    for deps in (_bundle_runner_dependencies(), _installer_runner_dependencies()):
        others = [d for d in deps if _kind(d)[0] == "other"]
        assert not others, f"unlocked runner dependencies: {others}"


def test_ai_graders_runner_pins_match_uv_lock():
    """The drift test, over every requirements file the runner installs: each line is an exact pin,
    at a version uv.lock holds, and a package in both files has the same version in both."""
    lock = tomllib.loads((REPO_ROOT / "uv.lock").read_text())
    locked: dict[str, set[str]] = {}
    for package in lock["package"]:
        if "version" in package:
            locked.setdefault(normalize_name(package["name"]), set()).add(package["version"])

    files = [REPO_ROOT / d[3:].strip().removeprefix("./") for d in _bundle_runner_dependencies() if d.startswith("-r ")]
    assert [f.relative_to(REPO_ROOT).as_posix() for f in files] == [
        "packages/genie-one-eval/requirements-job.txt",
        "packages/genie-space-optimizer/requirements-job.txt",
    ]
    seen: dict[str, tuple[str, str]] = {}
    for path in files:
        rel = path.relative_to(REPO_ROOT).as_posix()
        for line in path.read_text().splitlines():
            if not requirement_name(line):
                continue
            assert _PIN.match(line.strip()), f"{rel}: not an exact pin: {line!r}"
            name, version = requirement_name(line), line.split(";", 1)[0].strip().split("==", 1)[1]
            assert version in locked.get(name, set()), (
                f"{rel}: {name}=={version} not in uv.lock (has {sorted(locked.get(name, set()))}); regenerate "
                "with scripts/export_gso_job_requirements.py"
            )
            if name in seen and seen[name][0] != version:
                raise AssertionError(f"{name}: {seen[name][1]} pins {seen[name][0]}, {rel} pins {version}")
            seen.setdefault(name, (version, rel))
