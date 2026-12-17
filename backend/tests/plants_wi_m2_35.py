"""Shared plant mechanics only. Each caller supplies its own cases and control targets."""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]


def _assertion(failure: ET.Element) -> bool:
    """An assertion, or pytest.raises' own failed check (``Failed: DID NOT RAISE``)."""
    message = (failure.get("message") or "").lstrip()
    text = failure.text or ""
    return (message.startswith(("assert ", "AssertionError", "Failed: DID NOT RAISE"))
            or any(line.startswith("E") and "AssertionError" in line for line in text.splitlines()))


def run(copy: Path, python: str, target: str, report: Path) -> tuple[int, list[str], int]:
    """pytest on ``target``: (exit code, failure causes, tests collected)."""
    code = subprocess.run(
        [python, "-m", "pytest", "-q", "-p", "no:cacheprovider", f"--junitxml={report}",
         *target.split()],
        cwd=copy, capture_output=True, text=True, check=False).returncode
    if not report.exists():
        return code, ["no JUnit report"], 0
    root = ET.parse(report).getroot()
    cases = list(root.iter("testcase"))
    causes = []
    for case in cases:
        for error in case.findall("error"):
            causes.append(f"ERROR {case.get('name')}: {(error.get('message') or '')[:120]}")
        for failure in case.findall("failure"):
            kind = "assert" if _assertion(failure) else "NOT-AN-ASSERTION"
            causes.append(f"{kind} {case.get('name')}: {(failure.get('message') or '')[:120]}")
    return code, causes, len(cases)


def caught(code: int, causes: list[str], collected: int) -> bool:
    return (code == 1 and collected > 0 and bool(causes)
            and all(c.startswith("assert ") for c in causes))


def main(plants: list, control_targets: tuple[str, ...]) -> int:
    """Run each plant in the throwaway copy, with clean controls before and after."""
    copy = Path(sys.argv[1]).resolve()
    # Absolute, but not resolved: a venv's python is a symlink that must stay one.
    python = os.path.abspath(sys.argv[2] if len(sys.argv) > 2 else sys.executable)
    copy.mkdir(parents=True, exist_ok=False)
    shutil.copytree(REPO / "backend", copy / "backend",
                    ignore=shutil.ignore_patterns("__pycache__"))
    shutil.copytree(REPO / "contracts", copy / "contracts")
    docs = Path("docs") / "docs" / "platform" / "genie-one-eval"  # permissions.md, for
    shutil.copytree(REPO / docs, copy / docs)
    shutil.copy(REPO / "pyproject.toml", copy / "pyproject.toml")
    reports = copy / "_reports"
    reports.mkdir()
    ok = True

    def control(label: str) -> bool:
        code, causes, collected = run(copy, python, " ".join(control_targets),
                                      reports / f"{label}.xml")
        passed = code == 0 and collected > 0 and not causes
        print(f"control {label}: {'pass' if passed else 'FAIL'} ({collected} tests)")
        for cause in causes[:10]:
            print(f"    {cause}")
        return passed

    ok &= control("before")
    for i, (name, rel, text, replacement, targets) in enumerate(plants):
        path = copy / rel
        original = path.read_text(encoding="utf-8")
        if original.count(text) != 1:
            print(f"BAD PLANT: {name}: the text occurs {original.count(text)} times")
            ok = False
            continue
        path.write_text(original.replace(text, replacement), encoding="utf-8")
        try:
            for j, target in enumerate(targets):
                code, causes, collected = run(copy, python, target, reports / f"p{i}_{j}.xml")
                hit = caught(code, causes, collected)
                ok &= hit
                print(f"{'caught' if hit else 'MISSED'}: {name} -> {target.split('::')[-1]} "
                      f"(exit {code}, {collected} tests)")
                for cause in causes[:3]:
                    print(f"    {cause}")
        finally:
            path.write_text(original, encoding="utf-8")
    ok &= control("after")
    print("RESULT:", "every plant caught, controls clean" if ok else "FAILED")
    return 0 if ok else 1
