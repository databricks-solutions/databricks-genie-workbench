"""Purity map of the Genie One Eval engine: which files do I/O directly.

Run from the repo root:
    uv run --frozen --no-project python -I scripts/tools/purity_map.py [--files]

A file "does I/O" when its own source (not its imports' sources) does one of:
  net      imports mlflow, httpx, requests, urllib.request, socket, http.client, or a
           databricks.sdk module that builds or reaches a client (WorkspaceClient, runtime,
           config, credentials_provider)
  fs       calls open(), or a pathlib read/write/mkdir/unlink/glob/iterdir method
  proc     imports subprocess or calls os.system
Also reported, but not counted as I/O in the tally:
  adapter  imports only databricks.sdk.errors / databricks.sdk.service.* types: the file
           catches an injected client's errors, so it hosts an adapter over a client the
           caller passes in (a shell class living beside core code)
  env      reads os.environ / os.getenv
  clock    calls time.time/time.monotonic/time.sleep/datetime.now/utcnow (impure, not I/O)
Imports under `if TYPE_CHECKING:` are ignored. Static and direct only.
"""
from __future__ import annotations

import ast
import sys
from collections import defaultdict
from pathlib import Path

ROOT = Path("packages/genie-one-eval/src/genie_one_eval")
NET = ("mlflow", "httpx", "requests", "urllib.request", "socket", "http.client")
SDK_TYPES = ("databricks.sdk.errors", "databricks.sdk.service")
SDK_TYPE_NAMES = {"errors"}


def _sdk_kind(module: str, names: list[str]) -> str | None:
    if not module.startswith("databricks"):
        return None
    if module.startswith(SDK_TYPES):
        return "adapter"
    if module == "databricks.sdk" and names and all(n in SDK_TYPE_NAMES for n in names):
        return "adapter"
    return "net"
PATH_METHODS = {"read_text", "write_text", "read_bytes", "write_bytes", "mkdir", "unlink", "glob", "rglob", "iterdir", "touch", "rmdir"}
CLOCK = {("time", "time"), ("time", "monotonic"), ("time", "sleep"), ("datetime", "now"), ("datetime", "utcnow")}
IO_KINDS = {"net", "fs", "proc"}


def _type_checking_lines(tree: ast.AST) -> set[int]:
    lines: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.If):
            test = node.test
            name = getattr(test, "id", None) or getattr(test, "attr", None)
            if name == "TYPE_CHECKING":
                for sub in node.body:
                    for n in ast.walk(sub):
                        if hasattr(n, "lineno"):
                            lines.add(n.lineno)
    return lines


def kinds(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    tc = _type_checking_lines(tree)
    found: set[str] = set()
    for node in ast.walk(tree):
        if getattr(node, "lineno", None) in tc:
            continue
        if isinstance(node, ast.Import):
            for a in node.names:
                if a.name.startswith(NET):
                    found.add("net")
                sdk = _sdk_kind(a.name, [])
                if sdk:
                    found.add(sdk)
                if a.name == "subprocess":
                    found.add("proc")
        elif isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
            if node.module.startswith(NET):
                found.add("net")
            sdk = _sdk_kind(node.module, [a.name for a in node.names])
            if sdk:
                found.add(sdk)
            if node.module == "subprocess":
                found.add("proc")
        elif isinstance(node, ast.Call):
            f = node.func
            if isinstance(f, ast.Name) and f.id == "open":
                found.add("fs")
            if isinstance(f, ast.Attribute):
                if f.attr in PATH_METHODS:
                    found.add("fs")
                if f.attr == "getenv" or (f.attr == "system" and getattr(f.value, "id", "") == "os"):
                    found.add("env" if f.attr == "getenv" else "proc")
                base = getattr(f.value, "id", None) or getattr(f.value, "attr", None)
                if (base, f.attr) in CLOCK:
                    found.add("clock")
        elif isinstance(node, ast.Attribute) and node.attr == "environ" and getattr(node.value, "id", "") == "os":
            found.add("env")
    return found


def main() -> int:
    if not ROOT.is_dir():
        print(f"run from the repo root: {ROOT} not found", file=sys.stderr)
        return 2
    per_module: dict[str, list[tuple[str, set[str]]]] = defaultdict(list)
    for p in sorted(ROOT.rglob("*.py")):
        if "__pycache__" in p.parts:
            continue
        rel = p.relative_to(ROOT)
        module = rel.parts[0] if len(rel.parts) > 1 else "(top)"
        per_module[module].append((str(rel), kinds(p)))
    show_files = "--files" in sys.argv
    print(f"{'module':<12} {'io/files':>9}  io files  [adapter-only files]")
    for module, rows in sorted(per_module.items()):
        io = [r for r in rows if r[1] & IO_KINDS]
        ad = [r for r in rows if "adapter" in r[1] and not r[1] & IO_KINDS]
        extra = f"  [{', '.join(Path(r[0]).name for r in ad)}]" if ad else ""
        print(f"{module:<12} {len(io):>4}/{len(rows):<4}  {', '.join(Path(r[0]).name for r in io) or '-'}{extra}")
        if show_files:
            for rel, k in rows:
                print(f"    {rel:<48} {','.join(sorted(k)) or 'pure'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
