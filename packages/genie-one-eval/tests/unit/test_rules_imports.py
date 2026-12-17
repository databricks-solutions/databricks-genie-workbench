"""ADR-059 AD-2: `genie_one_eval.rules`, and everything it imports inside `genie_one_eval`, imports only the
allow-list, and reaches no file, network or clock."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

SRC = Path(__file__).resolve().parents[2] / "src"
RULES = SRC / "genie_one_eval" / "rules"
STDLIB = frozenset({"__future__", "json", "hashlib", "zoneinfo", "urllib.parse", "posixpath", "fractions", "math",
                    "decimal", "re", "collections", "collections.abc", "dataclasses", "enum", "functools", "datetime",
                    "typing"})
THIRD_PARTY = frozenset({"pydantic", "pydantic_core", "yaml"})
INSIDE = ("genie_one_eval.rules", "genie_one_eval.contracts")
CALLS = frozenset({"open", "exec", "eval", "compile", "__import__", "input", "breakpoint"})
CLOCK = frozenset({"now", "utcnow", "today", "time", "monotonic", "perf_counter", "sleep"})


def _module(path: Path) -> str:
    parts = path.relative_to(SRC).with_suffix("").parts
    return ".".join(parts[:-1] if parts[-1] == "__init__" else parts)


def _path(module: str) -> Path:
    base = SRC.joinpath(*module.split("."))
    return base / "__init__.py" if base.is_dir() else base.with_suffix(".py")


def _imports(tree: ast.AST, module: str, is_package: bool) -> list[str]:
    out = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            out += [a.name for a in node.names]
        elif isinstance(node, ast.ImportFrom):
            if node.level:
                base = module.split(".")[: len(module.split(".")) - node.level + (1 if is_package else 0)]
                name = ".".join([*base, *([node.module] if node.module else [])])
            else:
                name = node.module or ""
            out.append(name)
            out += [f"{name}.{a.name}" for a in node.names if _path(f"{name}.{a.name}").exists()]
    return out


def _allowed(name: str) -> bool:
    top = name.split(".")[0]
    return (name in STDLIB or top in THIRD_PARTY or name.startswith(INSIDE)
            or any(name.startswith(f"{s}.") for s in STDLIB))


def problems(files: list[tuple[str, bool, str]]) -> list[str]:
    """Every disallowed import or call in `files` (module, is a package, source) and in every file they reach
    inside `genie_one_eval`."""
    seen: set[str] = set()
    todo = list(files)
    out = []
    while todo:
        module, is_package, source = todo.pop()
        if module in seen:
            continue
        seen.add(module)
        tree = ast.parse(source)
        for name in _imports(tree, module, is_package):
            if not _allowed(name):
                out.append(f"{module}: imports {name}")
            elif name.startswith("genie_one_eval.") and _path(name).exists():
                todo.append(_file(_path(name)))
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                func = node.func
                if isinstance(func, ast.Name) and func.id in CALLS:
                    out.append(f"{module}: calls {func.id}()")
                elif isinstance(func, ast.Attribute) and func.attr in CLOCK:
                    out.append(f"{module}: reads the clock ({func.attr}())")
    return sorted(set(out))


def _file(path: Path) -> tuple[str, bool, str]:
    return _module(path), path.name == "__init__.py", path.read_text()


def test_rules_imports_only_the_allow_list():
    assert sorted(RULES.glob("*.py")), "genie_one_eval.rules is missing"
    assert problems([_file(path) for path in sorted(RULES.glob("*.py"))]) == []


@pytest.mark.parametrize(("source", "found"), [
    ("import mlflow\n", "genie_one_eval.rules.planted: imports mlflow"),
    ("from databricks.sdk import WorkspaceClient\n", "genie_one_eval.rules.planted: imports databricks.sdk"),
    ("import sqlglot\n", "genie_one_eval.rules.planted: imports sqlglot"),
    ("from genie_one_eval.store import sql\n", "genie_one_eval.rules.planted: imports genie_one_eval.store"),
    ("from ..generate import plan\n", "genie_one_eval.rules.planted: imports genie_one_eval.generate"),
    ("import os\n", "genie_one_eval.rules.planted: imports os"),
    ("x = open('f')\n", "genie_one_eval.rules.planted: calls open()"),
    ("import datetime\nx = datetime.datetime.now()\n", "genie_one_eval.rules.planted: reads the clock (now())"),
])
def test_rules_imports_a_planted_import_or_call_is_found(source, found):
    assert found in problems([("genie_one_eval.rules.planted", False, source)])
