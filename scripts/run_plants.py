#!/usr/bin/env python3
"""Run every planted-fault module (the mutation checks) and summarise which ones caught their plants.

A plant is one deliberate text change to one source file, made in a throwaway copy of the tree. Each plant names the
test that must fail on an assertion when the change is in; the unmodified copy runs the same tests before and after,
as the control. A plant that its test doesn't catch means the test can't fail for the reason it claims to check.
tests/mutation/README.md describes the families and how to write one.

    uv run --frozen --extra dev python -I scripts/run_plants.py <new-out-dir> [substring ...]

With substrings, only the modules whose path contains one of them run. Each module runs in its own folder under
<new-out-dir> (never in the working tree) and its output goes to <new-out-dir>/<family>-<module>.log. Exit 0 when every module
exits 0, 1 otherwise. Needs frontend/node_modules for the frontend family (cd frontend && npm ci).
"""

from __future__ import annotations

import subprocess
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]

# Each family: the glob of its modules, the files that aren't plant modules, and how one module is started.
# {out} is a new folder for the module, {py} this interpreter.
FAMILIES = (
    ("backend", "backend/tests/plants_*.py", ("backend/tests/plants_wi_m2_35.py",),
     ["{py}", "-I", "{path}", "{out}", "{py}"]),
    ("package", "packages/genie-one-eval/tests/unit/plants_*.py", (),
     ["{py}", "-I", "{path}", "--scratch", "{out}"]),
    ("scripts", "scripts/tests/plants_*.py", (),
     ["{py}", "-I", "{path}", "--scratch", "{out}"]),
    ("pilot", "tests/e2e/g1e/pilot/plants_*.py", (),
     ["{py}", "-I", "{path}", "{out}"]),
    ("frontend", "frontend/test-support/plants-*.mjs", (),
     ["node", "{path}", "{out}"]),
)


def modules(filters: list[str]) -> list[tuple[str, Path, list[str]]]:
    out = []
    for family, pattern, skip, argv in FAMILIES:
        for path in sorted(REPO.glob(pattern)):
            rel = path.relative_to(REPO).as_posix()
            if rel in skip or (filters and not any(f in rel for f in filters)):
                continue
            out.append((family, path, argv))
    return out


def main(argv: list[str]) -> int:
    if not argv:
        print(__doc__, file=sys.stderr)
        return 2
    root = Path(argv[0]).resolve()
    if REPO in root.parents or root == REPO:
        print("run_plants: the out folder must be outside the repository", file=sys.stderr)
        return 2
    root.mkdir(parents=True, exist_ok=False)
    chosen = modules(argv[1:])
    if not chosen:
        print("run_plants: no plant module matches", file=sys.stderr)
        return 2
    rows = []
    for family, path, template in chosen:
        name = f"{family}-{path.stem}"  # two families can hold modules of the same name
        out = root / name
        if family in ("package", "scripts"):
            out.mkdir()
        cmd = [part.format(py=sys.executable, path=str(path), out=str(out)) for part in template]
        started = time.monotonic()
        with (root / f"{name}.log").open("w") as log:
            code = subprocess.run(cmd, cwd=REPO, stdout=log, stderr=subprocess.STDOUT, check=False).returncode
        rows.append((family, path.relative_to(REPO).as_posix(), code, time.monotonic() - started))
        print(f"{'ok  ' if code == 0 else 'MISS'} {family:8} {rows[-1][1]}  ({rows[-1][3]:.0f}s)", flush=True)
    bad = [r for r in rows if r[2] != 0]
    print(f"\nplants: {len(rows) - len(bad)} of {len(rows)} modules caught every plant with green controls")
    for family, rel, code, _ in bad:
        print(f"  exit {code}: {rel} (see {family}-{Path(rel).stem}.log)")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
