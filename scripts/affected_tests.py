#!/usr/bin/env python3
"""Print the pytest files that a set of changed paths affects (stdlib only).

    affected_tests.py [--base REF] [PATH ...]

PATHs are repo-relative changed paths; with --base REF they are added to `git diff --name-only REF`. Prints one test
file per line, sorted; nothing when no test is affected.

- A test file is affected when it imports a changed module, directly or through other modules. The import graph is
  a simple AST walk over backend/, packages/genie-one-eval/ (src and tests) and tests/contract/g1e: absolute and
  relative imports, and dotted module names in string literals (monkeypatch targets).
- A changed conftest.py affects every test under its directory.
- A changed contract or model (a path with a contracts/ or models/ component) adds the pin files that exist.
- A changed contracts/ file runs all of tests/contract/g1e.
- A changed file under a suite's directory the graph doesn't cover (a non-Python file, or a script beside
  scripts/tests) runs that suite. pyproject.toml, uv.lock, scripts/test.sh and the root conftest.py run every suite.
- A changed Python file the graph can't see is named on stderr; it is never guessed at.
"""

from __future__ import annotations

import argparse
import ast
import re
import subprocess
import sys
from collections import defaultdict
from pathlib import Path, PurePosixPath

GRAPH_ROOTS = ("backend", "packages/genie-one-eval", "tests/contract/g1e", "scripts/tests")
IMPORT_ROOTS = (".", "packages/genie-one-eval/src", "packages/genie-one-eval")
SUITES = ("backend/tests", "packages/genie-space-optimizer/tests", "packages/genie-one-eval/tests",
          "tests/contract/g1e", "scripts/tests")
PINS = ("backend/tests/test_wi_ux2_18_api.py", "backend/tests/test_wi_m3_20_route_stubs_and_models.py",
        "packages/genie-one-eval/tests/unit/test_wi_m3g_25_verdict_recorded.py")
CONTRACT_SUITE = "tests/contract/g1e"
FULL_RUN = ("pyproject.toml", "uv.lock", "scripts/test.sh", "conftest.py")
DOTTED = re.compile(r"[A-Za-z_]\w*(?:\.\w+)+")


def _under(path: str, directory: str) -> bool:
    return path == directory or path.startswith(directory + "/")


def _is_test(rel: str) -> bool:
    name = PurePosixPath(rel).name
    return name.startswith("test_") and name.endswith(".py")


def _tests_under(files: list[str], directory: str) -> set[str]:
    return {f for f in files if _is_test(f) and _under(f, directory)}


def scanned_files(root: Path) -> list[str]:
    found = set()
    for d in GRAPH_ROOTS:
        if (root / d).is_dir():
            found |= {p.relative_to(root).as_posix() for p in (root / d).rglob("*.py")}
    return sorted(found)


class _Resolver:
    def __init__(self, root: Path):
        self.root = root

    def find(self, bases: list[str], parts: list[str]) -> str | None:
        for base in bases:
            stem = self.root / base / Path(*parts) if parts else self.root / base
            for cand in (stem.with_name(stem.name + ".py") if parts else None, stem / "__init__.py"):
                if cand is not None and cand.is_file():
                    return cand.relative_to(self.root).as_posix()
        return None

    def dotted(self, name: str) -> set[str]:
        """Every file importing ``a.b.c`` runs: a, a.b and a.b.c where they exist."""
        parts = name.split(".")
        found = {self.find(list(IMPORT_ROOTS), parts[:i]) for i in range(1, len(parts) + 1)}
        return {f for f in found if f}


def _anchor(rel: str, level: int) -> str:
    base = PurePosixPath(rel).parent
    for _ in range(level - 1):
        base = base.parent
    return base.as_posix()


def edges(root: Path, files: list[str]) -> dict[str, set[str]]:
    res = _Resolver(root)
    graph: dict[str, set[str]] = {}
    for rel in files:
        try:
            tree = ast.parse((root / rel).read_text(), filename=rel)
        except (SyntaxError, UnicodeDecodeError):
            graph[rel] = set()
            continue
        deps: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    deps |= res.dotted(alias.name)
            elif isinstance(node, ast.ImportFrom):
                if node.level:
                    anchor = _anchor(rel, node.level)
                    mod_parts = node.module.split(".") if node.module else []
                    found = res.find([anchor], mod_parts)  # the module, or the package's __init__ for "from . import"
                    deps |= {found} if found else set()
                    for alias in node.names:
                        sub = res.find([anchor], mod_parts + [alias.name])
                        deps |= {sub} if sub else set()
                else:
                    deps |= res.dotted(node.module or "")
                    for alias in node.names:
                        deps |= res.dotted(f"{node.module}.{alias.name}")
            elif isinstance(node, ast.Constant) and isinstance(node.value, str) and DOTTED.fullmatch(node.value):
                deps |= res.dotted(node.value)
        graph[rel] = deps - {rel}
    return graph


def closure(graph: dict[str, set[str]], changed: set[str]) -> set[str]:
    importers: dict[str, set[str]] = defaultdict(set)
    for mod, deps in graph.items():
        for dep in deps:
            importers[dep].add(mod)
    seen, stack = set(changed), list(changed)
    while stack:
        for mod in importers[stack.pop()]:
            if mod not in seen:
                seen.add(mod)
                stack.append(mod)
    return seen


def affected(root: Path, changed: list[str]) -> tuple[set[str], list[str]]:
    """(the test files affected, notes for stderr)."""
    changed = [PurePosixPath(c).as_posix() for c in changed if c]
    files = scanned_files(root)
    graph = edges(root, files)
    tests: set[str] = set()
    notes: list[str] = []

    if any(c in FULL_RUN for c in changed):
        for suite in SUITES:
            tests |= {f for f in _all_suite_files(root, suite) if _is_test(f)}

    tests |= {f for f in closure(graph, {c for c in changed if c in graph}) if _is_test(f)}

    for c in changed:
        if c in FULL_RUN:
            continue
        if PurePosixPath(c).name == "conftest.py":
            tests |= _tests_under(files, PurePosixPath(c).parent.as_posix())
        if "contracts" in PurePosixPath(c).parts or "models" in PurePosixPath(c).parts:
            tests |= {p for p in PINS if (root / p).is_file()}
        if c.startswith("contracts/"):
            tests |= _tests_under(files, CONTRACT_SUITE)
        if c in graph:
            continue
        suites = [s for s in SUITES if _under(c, PurePosixPath(s).parent.as_posix())]
        for suite in suites:
            tests |= _tests_under(_all_suite_files(root, suite), suite)
        if not suites and c.endswith(".py"):
            notes.append(f"affected_tests: {c} is outside the import graph and no suite; run the suites it belongs to")
    return tests, notes


def _all_suite_files(root: Path, suite: str) -> list[str]:
    base = root / suite
    if not base.is_dir():
        return []
    return [p.relative_to(root).as_posix() for p in base.rglob("*.py")]


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--base", help="add the paths `git diff --name-only BASE` lists")
    ap.add_argument("paths", nargs="*")
    a = ap.parse_args(argv)
    root = Path(__file__).resolve().parent.parent
    paths = list(a.paths)
    if a.base:
        paths += subprocess.run(["git", "diff", "--name-only", a.base], cwd=root, check=True,
                                capture_output=True, text=True).stdout.split()
    tests, notes = affected(root, paths)
    for note in notes:
        print(note, file=sys.stderr)
    for t in sorted(tests):
        print(t)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
