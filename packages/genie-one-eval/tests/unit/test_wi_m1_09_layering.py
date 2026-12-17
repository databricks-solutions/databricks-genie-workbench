"""Guard tests - the import allowlist and the gateway route contract.

- In M1, ``genie_one_eval`` imports nothing from Auto-Optimize (``genie_space_optimizer``).
  From the allowlist below gains exactly four modules; anything else stays an error.
- Auto-Optimize never imports ``genie_one_eval``.
- Gateway and MCP URLs appear only under ``genie_one_eval/targets/``, and there only as
  the Genie One MCP service path. The deprecated per-space MCP path appears nowhere.

The backend's route-contract scan lives in ``backend/tests`` (app-backend); this is the engine side.
"""

import ast
import re
import subprocess
import sys
from pathlib import Path

import pytest

import genie_one_eval

ENGINE_SRC = Path(genie_one_eval.__file__).resolve().parent
REPO = ENGINE_SRC.parents[3]
GSO_SRC = REPO / "packages" / "genie-space-optimizer" / "src"

GSO = "genie_space_optimizer"
ENGINE = "genie_one_eval"
ALLOWED_GSO_IMPORTS_M1: frozenset[str] = frozenset()
# From M2: exactly these four Auto-Optimize modules.
ALLOWED_GSO_IMPORTS: frozenset[str] = frozenset(
    {
        "genie_space_optimizer.optimization.llm_client",
        "genie_space_optimizer.optimization.llm_route",
        "genie_space_optimizer.optimization.leakage",
        "genie_space_optimizer.common.config",
    }
)

GATEWAY_MARKERS = ("/ai-gateway/", "/serving-endpoints", "/api/2.0/mcp", "mcp-services/", "system.ai.genie_one_mcp")
# WI-L3 (uc 1.76, observation 1.33): the gateway service's name is defined once, as a constant in app_settings.py (the
# stdlib-only module the view template and the join both read). That one definition line is exempt, and only it; the
# name is a service name in trace rows, not a URL. Any other line outside targets/ naming it still fails.
SERVICE_NAME_MODULE = "app_settings.py"
SERVICE_NAME_DEFINITION = re.compile(r'^GATEWAY_SERVICE_NAME = "system\.ai\.genie_one_mcp"$')
ALLOWED_GATEWAY_PATH = "/ai-gateway/mcp-services/system.ai.genie_one_mcp"
DEPRECATED = "/api/2.0/mcp/genie"


def _module_name(path: Path, root: Path) -> str:
    parts = list(path.relative_to(root).with_suffix("").parts)
    return ".".join(parts[:-1] if parts[-1] == "__init__" else parts)


def imported_modules(path: Path, root: Path) -> set[str]:
    """Absolute names of every module a file imports, statically or through importlib strings."""
    tree = ast.parse(path.read_text(), filename=str(path))
    package = _module_name(path, root).rsplit(".", 1)[0] if path.name != "__init__.py" else _module_name(path, root)
    out = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            out |= {a.name for a in node.names}
        elif isinstance(node, ast.ImportFrom):
            if node.level:
                base = package.split(".")
                base = base[: len(base) - (node.level - 1)]
                mod = ".".join(base + ([node.module] if node.module else []))
            else:
                mod = node.module or ""
            out.add(mod)
            out |= {f"{mod}.{a.name}" for a in node.names}
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            text = node.value.strip()
            if text.startswith((GSO, ENGINE)) and " " not in text:
                out.add(text)  # importlib.import_module("...") and __import__("...")
    return out


def forbidden_imports(root: Path, forbidden: str, allowed: frozenset[str] = frozenset()) -> list[str]:
    """Every import of ``forbidden`` or its submodules that isn't allowed. A name inside an allowed
    module is allowed (``from a.b.c import f`` names ``a.b.c.f``), and so are the packages that
    hold one: ``from a.b import c`` names ``a.b`` too, and importing ``a.b.c`` runs their
    ``__init__`` anyway."""
    packages = {m.rsplit(".", k)[0] for m in allowed for k in range(1, m.count(".") + 1)}

    def ok(mod: str) -> bool:
        return mod in allowed or mod in packages or any(mod.startswith(a + ".") for a in allowed)

    hits = []
    for path in sorted(root.rglob("*.py")):
        for mod in imported_modules(path, root):
            if (mod == forbidden or mod.startswith(forbidden + ".")) and not ok(mod):
                hits.append(f"{path.relative_to(root)}: {mod}")
    return hits


def gateway_violations(engine_root: Path) -> list[str]:
    hits = []
    for path in sorted(engine_root.rglob("*.py")):
        rel = path.relative_to(engine_root)
        text = path.read_text()
        if DEPRECATED in text:
            hits.append(f"{rel}: deprecated {DEPRECATED}")
        in_targets = rel.parts[0] == "targets"
        for lineno, line in enumerate(text.splitlines(), 1):
            if not any(m in line for m in GATEWAY_MARKERS):
                continue
            if not in_targets and rel.as_posix() == SERVICE_NAME_MODULE and SERVICE_NAME_DEFINITION.match(line.strip()):
                continue  # The one definition of the service's name (app_settings), not a URL
            if not in_targets:
                hits.append(f"{rel}:{lineno}: gateway URL outside targets/")
            elif "/ai-gateway/" in line and ALLOWED_GATEWAY_PATH not in line:
                hits.append(f"{rel}:{lineno}: gateway path other than {ALLOWED_GATEWAY_PATH}")
    return hits


def _plant(tmp_path: Path, rel: str, code: str) -> Path:
    path = tmp_path / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    for parent in path.relative_to(tmp_path).parents:
        if str(parent) != ".":
            (tmp_path / parent / "__init__.py").touch()
    path.write_text(code)
    return tmp_path


# --- AC-WI-M1-09.1 -----------------------------------------------------------


def test_wi_m1_09_engine_imports_nothing_from_auto_optimize():
    # From the engine may import the four allowed modules and nothing else.
    assert forbidden_imports(ENGINE_SRC.parent, GSO, ALLOWED_GSO_IMPORTS) == []


@pytest.mark.parametrize(
    "code",
    [
        "from genie_space_optimizer.optimization import llm_client\n",
        "import genie_space_optimizer.common.config as cfg\n",
        "import importlib\nm = importlib.import_module('genie_space_optimizer.optimization.leakage')\n",
    ],
)
def test_wi_m1_09_layering_test_fails_on_an_auto_optimize_import_in_the_engine(tmp_path, code):
    # M1's rule (no Auto-Optimize import at all) still rejects even the M2-allowed modules.
    root = _plant(tmp_path, "genie_one_eval/scorers/planted.py", code)
    assert forbidden_imports(root, GSO, ALLOWED_GSO_IMPORTS_M1)


def test_wi_m1_09_importing_every_engine_module_loads_no_auto_optimize_module():
    script = (
        "import pkgutil, sys, importlib, genie_one_eval\n"
        "for m in pkgutil.walk_packages(genie_one_eval.__path__, 'genie_one_eval.'):\n"
        "    if not m.name.startswith('genie_one_eval.jobs.run_'):\n"
        "        importlib.import_module(m.name)\n"
        "bad = sorted(n for n in sys.modules if n.split('.')[0] == 'genie_space_optimizer')\n"
        "print(bad); sys.exit(1 if bad else 0)\n"
    )
    r = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, cwd=REPO)
    assert r.returncode == 0, r.stdout + r.stderr


# --- AC-WI-M1-09.2 -----------------------------------------------------------


def test_wi_m1_09_auto_optimize_never_imports_the_engine():
    assert GSO_SRC.is_dir()
    assert forbidden_imports(GSO_SRC, ENGINE) == []


@pytest.mark.parametrize(
    "code",
    ["import genie_one_eval\n", "from genie_one_eval.contracts import Observation\n", "from genie_one_eval import run_eval\n"],
)
def test_wi_m1_09_layering_test_fails_on_auto_optimize_importing_the_engine(tmp_path, code):
    root = _plant(tmp_path, "genie_space_optimizer/optimization/planted.py", code)
    assert forbidden_imports(root, ENGINE)


def test_wi_m1_09_relative_imports_resolve_to_their_package(tmp_path):
    root = _plant(tmp_path, "genie_space_optimizer/optimization/x.py", "from ..common import config\n")
    assert imported_modules(root / "genie_space_optimizer/optimization/x.py", root) >= {"genie_space_optimizer.common"}


# --- AC-WI-M1-09.3 -----------------------------------------------------------


def test_wi_m1_09_gateway_urls_appear_only_in_targets():
    assert gateway_violations(ENGINE_SRC) == []
    target_text = (ENGINE_SRC / "targets" / "genie_one_mcp.py").read_text()
    assert f'GATEWAY_PATH = "{ALLOWED_GATEWAY_PATH}"' in target_text


@pytest.mark.parametrize(
    "rel, code",
    [
        ("scorers/ai.py", 'URL = "https://workspace.example.com/serving-endpoints/judge/invocations"\n'),
        ("pipeline.py", 'MCP = "/ai-gateway/mcp-services/system.ai.genie_one_mcp"\n'),
        ("store/x.py", "# calls system.ai.genie_one_mcp directly\n"),
        ("targets/other.py", 'P = "/ai-gateway/mcp-services/system.ai.some_other_service"\n'),
        ("targets/old.py", 'P = "/api/2.0/mcp/genie/space-1"\n'),
    ],
)
def test_wi_m1_09_route_contract_test_fails_on_a_gateway_url_outside_targets(tmp_path, rel, code):
    root = tmp_path / "genie_one_eval"
    (root / rel).parent.mkdir(parents=True, exist_ok=True)
    (root / rel).write_text(code)
    assert gateway_violations(root)
