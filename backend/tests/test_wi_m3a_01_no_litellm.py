""": no litellm in uv.lock, requirements.txt or either requirements-job.txt."""

import re
import tomllib
from pathlib import Path

from scripts.export_gso_job_requirements import normalize_name, requirement_name

REPO_ROOT = Path(__file__).resolve().parents[2]
REQUIREMENTS = (
    "requirements.txt",
    "packages/genie-space-optimizer/requirements-job.txt",
    "packages/genie-one-eval/requirements-job.txt",
)
PYPROJECTS = (
    "pyproject.toml",
    "packages/genie-space-optimizer/pyproject.toml",
    "packages/genie-one-eval/pyproject.toml",
)
SOURCE_ROOTS = ("backend", "packages/genie-space-optimizer/src", "packages/genie-one-eval/src", "scripts")
IMPORT = re.compile(r"^\s*(import|from)\s+litellm\b", re.MULTILINE)


def _lock_findings(lock: dict) -> list[str]:
    found = [f"uv.lock package litellm {p.get('version')}" for p in lock["package"] if p["name"] == "litellm"]
    for p in lock["package"]:
        for dep in p.get("dependencies", []):
            if dep["name"] == "litellm":
                found.append(f"uv.lock: {p['name']} depends on litellm")
    return found


def _requirement_findings(name: str, text: str) -> list[str]:
    return [f"{name}: {line.strip()}" for line in text.splitlines() if requirement_name(line) == "litellm"]


def _declared(pyproject: dict) -> list[str]:
    project = pyproject.get("project", {})
    lists = [project.get("dependencies", [])]
    lists += project.get("optional-dependencies", {}).values()
    lists += pyproject.get("dependency-groups", {}).values()
    return [r for reqs in lists for r in reqs if isinstance(r, str) and normalize_name(re.split(r"[\s\[=<>!~;]", r)[0]) == "litellm"]


def test_wi_m3a_01_uv_lock_holds_no_litellm_and_excludes_it():
    lock = tomllib.loads((REPO_ROOT / "uv.lock").read_text())
    assert _lock_findings(lock) == []
    assert "litellm" in lock["manifest"].get("excludes", [])
    constraints = {c["name"]: c.get("specifier") for c in lock["manifest"].get("constraints", [])}
    assert constraints.get("databricks-agents") == ">=1.11.0"


def test_wi_m3a_01_no_requirements_file_pins_litellm():
    findings = [f for name in REQUIREMENTS for f in _requirement_findings(name, (REPO_ROOT / name).read_text())]
    assert findings == []


def test_wi_m3a_01_no_pyproject_declares_litellm():
    findings = {name: _declared(tomllib.loads((REPO_ROOT / name).read_text())) for name in PYPROJECTS}
    assert findings == {name: [] for name in PYPROJECTS}
    root = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text())
    assert root["tool"]["uv"]["exclude-dependencies"] == ["litellm"]


def test_wi_m3a_01_no_source_imports_litellm():
    hits = [
        str(path.relative_to(REPO_ROOT))
        for root in SOURCE_ROOTS
        for path in (REPO_ROOT / root).rglob("*.py")
        if "tests" not in path.relative_to(REPO_ROOT).parts and IMPORT.search(path.read_text(errors="ignore"))
    ]
    assert hits == []


def test_wi_m3a_01_each_check_catches_a_planted_litellm():
    planted_lock = {
        "package": [
            {"name": "litellm", "version": "1.82.8"},
            {"name": "databricks-agents", "version": "1.9.3", "dependencies": [{"name": "litellm"}]},
        ]
    }
    assert len(_lock_findings(planted_lock)) == 2
    assert _requirement_findings("requirements.txt", "six==1.17.0\nLiteLLM==1.82.8 ; python_version >= '3.11'\n")
    assert _declared({"project": {"dependencies": ["litellm[proxy]==1.82.6"]}}) == ["litellm[proxy]==1.82.6"]
    assert _declared({"dependency-groups": {"dev": ["litellm>=1"]}}) == ["litellm>=1"]
    assert IMPORT.search("x = 1\nfrom litellm import completion\n")
    assert not IMPORT.search("import litellm_shim\n")
