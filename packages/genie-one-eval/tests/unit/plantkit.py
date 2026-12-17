"""Planted-fault runner (mutation-checks): each plant is one text change to one source file, made in a
throwaway copy, and must make its named test fail on an assertion. The unmodified copy runs the same
tests first and last as the control.

Not a test module (pytest doesn't collect it). Run a plants file by path, from the repository root:

    .venv/bin/python packages/genie-one-eval/tests/unit/plants_wi_m2_36.py [--scratch DIR]

The copy goes under ``--scratch`` (default: a folder under the system's temporary directory), never into the
working tree. ``scripts/run_plants.py`` runs every plants file this way.
"""

from __future__ import annotations

import argparse
import os
import re
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path

PKG = Path(__file__).resolve().parents[2]  # packages/genie-one-eval
ROOT = PKG.parents[1]  # the repository root (tests read contracts from it)


ASSERTION = r"AssertionError|^E\s+assert\b|Failed: DID NOT RAISE"  # a test's own check failing


@dataclass(frozen=True)
class Plant:
    name: str  # what the plant breaks, in the rule's words
    path: str  # relative to packages/genie-one-eval
    old: str  # exact text, present once
    new: str
    test: str  # the pytest node id or -k expression that must fail, relative to the package
    # The failure that counts (F-072 review r1 P2): a regex the first ``E`` line must match. The
    # default is the test's own assertion; a crash, a collection or setup error never counts.
    expect: str = ASSERTION


def _copy(dest: Path, extra: tuple[str, ...] = ()) -> Path:
    """The package, the contracts and ``extra`` (repo-relative folders a test reads, such as
    ``backend``) into ``dest``."""
    pkg = dest / "packages" / "genie-one-eval"
    for sub in ("src", "tests"):
        shutil.copytree(PKG / sub, pkg / sub, ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
    for f in ("pyproject.toml", "conftest.py"):
        if (PKG / f).exists():
            shutil.copy2(PKG / f, pkg / f)
    shutil.copytree(ROOT / "contracts", dest / "contracts")
    for rel in extra:
        shutil.copytree(ROOT / rel, dest / rel, ignore=shutil.ignore_patterns("__pycache__", "*.pyc", "node_modules"))
    # pytest -k imports test_wi_m3g_24_seeded_twin before deselection. It loads these two
    # offline helpers by path even for an unrelated judge check. Do not copy any runtime inputs.
    seeded = Path("tests/e2e/g1e/seeded")
    (dest / seeded).mkdir(parents=True, exist_ok=True)
    for helper in ("plant.py", "check.py"):
        shutil.copy2(ROOT / seeded / helper, dest / seeded / helper)
    return pkg


def _env(pkg: Path, root_on_path: bool = False) -> dict:
    """Every run compiles what is on disk (qa): a plant is restored in place, and Python
    takes a ``.pyc`` whose source mtime (whole seconds) and size match, so a same-size plant restored
    within its second would leave the planted bytecode for the next run. No bytecode is written.
    ``root_on_path``: the copy's root is importable too, for a test that imports ``scripts.<module>``."""
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join([str(pkg / "src"), str(pkg)] + ([str(pkg.parents[1])] if root_on_path else []))
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    env.pop("PYTHONPYCACHEPREFIX", None)
    env.pop("MLFLOW_TRACKING_URI", None)
    return env


def _pytest(pkg: Path, test: str, root_on_path: bool = False) -> tuple[int, str, str, str]:
    """(exit code, the first ``E`` line, the summary line, the shown text) of one pytest run."""
    target = ["-k", test[3:]] if test.startswith("-k ") else [test]
    cmd = [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "-x", *target]
    r = subprocess.run(cmd, cwd=pkg, env=_env(pkg, root_on_path), capture_output=True, text=True, timeout=900, check=False)
    # pytest writes its report to stdout. A library logging to stderr must neither hide nor supply a failed test.
    lines = r.stdout.rstrip().splitlines()
    first = next((line for line in lines if line.startswith("E ")), "")
    summary = lines[-1] if lines else ""
    shown = summary or r.stderr.strip()
    return r.returncode, first, summary, f"{first.strip()[:160]} ; {shown[:80]}"


def _verdict(code: int, first: str, summary: str, expect: str) -> str:
    """caught: pytest failed (exit 1), no test errored, and the first failure is the expected one.
    MISSED: everything passed. WRONG FAILURE: anything else (a crash, a collection or setup error,
    another exception), which proves nothing about the plant."""
    if code == 0:
        return "MISSED"
    failed_only = code == 1 and re.search(r"\b\d+ failed\b", summary) and not re.search(r"\berrors?\b", summary)
    return "caught" if failed_only and re.search(expect, first) else "WRONG FAILURE"


def run(plants: list[Plant], argv: list[str] | None = None, *, extra: tuple[str, ...] = (),
        root_on_path: bool = False) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--scratch", default=str(Path(tempfile.gettempdir()) / "genie-one-eval-plants"))
    ap.add_argument("--only", default=None, help="run the plants whose name contains this")
    ap.add_argument("--part", default=None, help="K/N: run the K-th of N equal parts, so each fits a time limit")
    args = ap.parse_args(argv)
    if args.part:
        k, n = (int(x) for x in args.part.split("/"))
        if not 1 <= k <= n:
            print(f"error: --part {args.part}: K must be 1 to N")
            return 2
        plants = plants[k - 1::n]
    Path(args.scratch).mkdir(parents=True, exist_ok=True)
    dest = Path(tempfile.mkdtemp(prefix="plants-", dir=args.scratch))
    pkg = _copy(dest, extra)
    probe = subprocess.run([sys.executable, "-c", "import genie_one_eval; print(genie_one_eval.__file__)"],
                           cwd=pkg, env=_env(pkg), capture_output=True, text=True, check=False)
    if probe.returncode or not probe.stdout.strip().startswith(str(pkg)):
        print(f"error: genie_one_eval resolves outside the copy: {probe.stdout.strip() or probe.stderr.strip()}")
        return 2
    chosen = [p for p in plants if args.only is None or args.only in p.name]
    tests = list(dict.fromkeys(p.test for p in chosen))
    print(f"copy: {dest}")
    rows, bad = [], 0
    def controls(when: str) -> None:
        nonlocal bad
        for t in tests:
            code, _, _, why = _pytest(pkg, t, root_on_path)
            rows.append((f"control {when}", t, "pass" if code == 0 else "FAIL", why if code else ""))
            bad += code != 0

    controls("before")
    for p in chosen:
        f = pkg / p.path
        text = f.read_text()
        if text.count(p.old) != 1:
            rows.append((p.name, p.test, "NOT APPLIED", f"old text found {text.count(p.old)} times"))
            bad += 1
            continue
        f.write_text(text.replace(p.old, p.new))
        try:
            code, first, summary, why = _pytest(pkg, p.test, root_on_path)
        finally:
            f.write_text(text)
        verdict = _verdict(code, first, summary, p.expect)
        rows.append((p.name, p.test, verdict, why))
        bad += verdict != "caught"
    controls("after")
    print("| plant | test | result | first failing line |")
    print("|---|---|---|---|")
    for r in rows:
        print("| " + " | ".join(str(c).replace("|", "/") for c in r) + " |")
    print(f"{sum(1 for r in rows if r[2] == 'caught')} caught, {bad} problems")
    return 1 if bad else 0
