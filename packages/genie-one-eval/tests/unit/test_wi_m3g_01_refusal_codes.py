"""WI-M3G-01, scope 1.2: every refusal `generate/` raises is a code scope.yaml lists, read from the YAML
itself. scope 1.2 states its codes list as exhaustive (architect, 9a116031).

Fail closed (fail-closed-checks): the raise sites are collected from the source tree, never listed by hand, so a
new site is read the moment it's written.
- A refusal is a call to `refused`, the planner's helper, or to any class whose name ends in `Refused`.
- Its code, the first argument, must be one of:
  - a string literal that is a scope code;
  - a module constant holding one;
  - or, at a site listed in `DYNAMIC` by module, function and expression, a code read from a contract-checked
    value.
- Anything else fails: a literal or constant that isn't a code, an f-string, any other expression, a missing
  argument, or the helper used other than called directly (an alias, a bare raise).
- A `DYNAMIC` entry the scan doesn't see fails too, so the list can't go stale.

- On the real tree, the reading is what is certified, never that refusals exist (a generate/ with only store.py
  has none): every .py file is read and parsed, counted against a separate listing, and an unreadable file fails.

`generate/` comes from slice 007's lanes. Until it's on this tree the package scan skips, by name. The scanner
itself is tested here on synthetic sources and trees, so this file and its plants (plants_wi_m3g_01.py) run either
way.
"""

import ast
import os
from pathlib import Path

import pytest
from .contract_yaml import load_yaml

import genie_one_eval
from genie_one_eval.contracts import scope as sc

PKG = Path(__file__).resolve().parents[4] / "contracts" / "package"
GENERATE = Path(genie_one_eval.__file__).resolve().parent / "generate"
needs_contracts = pytest.mark.skipif(not (PKG / "scope.yaml").is_file(), reason="contract files are not in this checkout")

HELPER = "refused"
# (module, the function the call sits in): the helper's own body, which builds the exception from its argument.
APPROVED_HELPERS = frozenset({("generate/plan.py", "refused")})
# (module, function, expression): a code read from a contract-checked value. resolution.error.code is one of
# scope.yaml's resolution errors (contracts.scope.Resolution), checked below to be scope codes.
DYNAMIC = frozenset({("generate/plan.py", "_ok_assets", "resolution['error']['code']")})


def contract_codes() -> frozenset[str]:
    """scope.yaml's codes, read from the YAML itself, never from contracts.scope."""
    doc = load_yaml(PKG / "scope.yaml")
    return frozenset(c["code"] for c in doc["codes"])


def _callee(func: ast.AST) -> str | None:
    if isinstance(func, ast.Name):
        return func.id
    if isinstance(func, ast.Attribute):
        return func.attr
    return None


def _is_refusal_name(name: str | None) -> bool:
    return name is not None and (name == HELPER or name.endswith("Refused"))


def _constants(tree: ast.Module) -> dict[str, str]:
    """Module-level NAME = "text" assignments."""
    out = {}
    for node in tree.body:
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Constant) and isinstance(node.value.value, str):
            for target in node.targets:
                if isinstance(target, ast.Name):
                    out[target.id] = node.value.value
    return out


def _enclosing(tree: ast.Module) -> dict[ast.AST, str]:
    """Each node -> the outermost function it sits in ("<module>" at module level)."""
    where: dict[ast.AST, str] = {}

    def walk(node: ast.AST, name: str) -> None:
        for child in ast.iter_child_nodes(node):
            inner = child.name if name == "<module>" and isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)) \
                else name
            where[child] = inner
            walk(child, inner)

    walk(tree, "<module>")
    return where


def refusal_sites(module: str, source: str) -> list[dict]:
    """Every refusal in one module: {module, line, function, code (None when not a literal or constant), expr}."""
    tree = ast.parse(source)
    consts, where = _constants(tree), _enclosing(tree)
    calls = sorted((n for n in ast.walk(tree) if isinstance(n, ast.Call) and _is_refusal_name(_callee(n.func))),
                   key=lambda n: (n.lineno, n.col_offset))
    sites = []
    for call in calls:
        arg = call.args[0] if call.args else next((k.value for k in call.keywords if k.arg == "code"), None)
        code = None
        if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
            code = arg.value
        elif isinstance(arg, ast.Name) and arg.id in consts:
            code = consts[arg.id]
        sites.append({"module": module, "line": call.lineno, "function": where.get(call, "<module>"), "code": code,
                      "expr": ast.unparse(arg) if arg is not None else None})
    return sites


def value_uses(module: str, source: str) -> list[str]:
    """The helper or a *Refused class used other than called directly, caught, defined or subclassed."""
    tree = ast.parse(source)
    allowed: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            allowed.add(id(node.func))
        elif isinstance(node, ast.ExceptHandler) and node.type is not None:
            allowed.update(id(n) for n in ast.walk(node.type))
        elif isinstance(node, ast.ClassDef):
            allowed.update(id(b) for b in node.bases)
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.returns is not None:
            allowed.update(id(n) for n in ast.walk(node.returns))
    return [f"{module}:{n.lineno}: {_callee(n)} used other than called directly"
            for n in ast.walk(tree) if isinstance(n, (ast.Name, ast.Attribute)) and _is_refusal_name(_callee(n))
            and id(n) not in allowed and not (isinstance(n, ast.Name) and isinstance(n.ctx, ast.Store))]


def findings(sites: list[dict], codes: frozenset[str], dynamic: frozenset = DYNAMIC,
             helpers: frozenset = APPROVED_HELPERS) -> list[str]:
    out = []
    for s in sites:
        here = f"{s['module']}:{s['line']} in {s['function']}"
        if (s["module"], s["function"]) in helpers:
            continue
        if s["expr"] is None:
            out.append(f"{here}: a refusal with no code")
        elif s["code"] is not None:
            if s["code"] not in codes:
                out.append(f"{here}: {s['code']!r} is not a scope.yaml code")
        elif (s["module"], s["function"], s["expr"]) not in dynamic:
            out.append(f"{here}: the code {s['expr']} isn't a scope.yaml code literal or constant")
    return out


def _scan(source: str, module: str = "generate/plan.py") -> list[str]:
    return findings(refusal_sites(module, source), contract_codes()) + value_uses(module, source)


# --- the scanner, on synthetic sources (run whether or not generate/ is on this tree) ---------------------------
PLANNER = '''
BRIEF_INVALID = "brief_invalid"
CELL = "cell_id"


class PlanRefused(ValueError):
    pass


def refused(code, detail=""):
    return PlanRefused(f"{code}: {detail}" if detail else code)


def _ok_assets(resolution):
    if resolution["error"] is not None:
        raise refused(resolution["error"]["code"], "count")


def plan(brief):
    if not brief:
        raise refused(BRIEF_INVALID, "brief")
    raise refused("asset_outside_scope", "x")
'''


@needs_contracts
def test_wi_m3g_01_refusal_codes_are_read_from_the_yaml():
    assert contract_codes() == frozenset(sc.CODES)  # the mirror; the scan reads the YAML, not this tuple
    assert {"brief_invalid", "brief_call_failed", "semantics_missing"} <= contract_codes()  # scope 1.2
    assert "cell_id_invalid" in contract_codes()  # scope 1.3
    assert set(sc.RESOLUTION_ERRORS) <= contract_codes()  # what DYNAMIC's resolution.error.code can hold


@needs_contracts
def test_wi_m3g_01_a_planner_raising_only_contract_codes_passes():
    sites = refusal_sites("generate/plan.py", PLANNER)
    assert [(s["function"], s["code"]) for s in sites] == [
        ("refused", None), ("_ok_assets", None), ("plan", "brief_invalid"), ("plan", "asset_outside_scope")]
    assert _scan(PLANNER) == []  # the control


@needs_contracts
@pytest.mark.parametrize("old, new, expected", [
    ('"asset_outside_scope", "x")', '"cell_id", "x")', "'cell_id' is not a scope.yaml code"),  # resolve's plan.py:378
    ("refused(BRIEF_INVALID,", "refused(CELL,", "'cell_id' is not a scope.yaml code"),  # a constant that isn't one
    ('"asset_outside_scope", "x")', 'f"asset_{1}", "x")', "isn't a scope.yaml code literal or constant"),
    ('"asset_outside_scope", "x")', 'brief.code, "x")', "isn't a scope.yaml code literal or constant"),
    ('raise refused("asset_outside_scope", "x")', "raise refused()", "a refusal with no code"),
    ('raise refused("asset_outside_scope", "x")', 'raise PlanRefused("over cost")', "'over cost' is not a scope"),
    ('resolution["error"]["code"], "count")', 'resolution["error"]["reason"], "count")', "isn't a scope.yaml code"),
    ('raise refused("asset_outside_scope", "x")', 'r = refused\n    raise r("asset_outside_scope")', "used other than"),
    ('raise refused("asset_outside_scope", "x")', "raise PlanRefused", "used other than called directly"),
], ids=["literal-cell_id", "constant-cell_id", "f-string", "attribute", "no-code", "class-literal", "dynamic-unlisted",
        "alias", "bare-raise"])
def test_wi_m3g_01_a_refusal_whose_code_isnt_a_contract_code_fails(old, new, expected):
    assert old in PLANNER
    found = _scan(PLANNER.replace(old, new, 1))
    assert any(expected in f for f in found), found


@needs_contracts
def test_wi_m3g_01_a_dynamic_code_counts_only_at_its_listed_site():
    moved = PLANNER.replace("def _ok_assets(resolution):", "def _other(resolution):", 1)
    assert any("isn't a scope.yaml code literal or constant" in f for f in _scan(moved))
    elsewhere = _scan(PLANNER, module="generate/route.py")  # the same code in another module: not listed
    assert any("generate/route.py" in f and "_ok_assets" in f for f in elsewhere), elsewhere


# --- a whole tree -------------------------------------------------------------------------------------------
# The reading is certified, not the presence of refusals (store lane, 2026-11-05: a generate/ holding only store.py
# has none, and that is clean). Every .py file under the tree is read and parsed, counted against a listing made
# separately (os.walk, not the scanner's rglob), and a file that can't be read or parsed is a finding.
def listed_modules(root: Path) -> list[str]:
    """Every .py file under ``root``, as 'generate/<path>', by os.walk (independent of the scanner's walk)."""
    out = []
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [d for d in dirnames if d != "__pycache__"]
        out += [(Path(dirpath) / f).relative_to(root.parent).as_posix() for f in filenames if f.endswith(".py")]
    return sorted(out)


def scan_tree(root: Path, dynamic: frozenset = DYNAMIC) -> dict:
    """{parsed: [module], sites: [...], findings: [...]} for the tree at ``root`` (a ``generate/`` folder)."""
    parsed, sites, found = [], [], []
    for path in sorted(root.rglob("*.py")):
        if "__pycache__" in path.parts:
            continue
        module = path.relative_to(root.parent).as_posix()
        try:
            source = path.read_text(encoding="utf-8")
            ast.parse(source, filename=module)
        except (OSError, UnicodeDecodeError, SyntaxError, ValueError) as exc:
            found.append(f"{module}: not read ({type(exc).__name__}): every file must be scanned")
            continue
        parsed.append(module)
        sites += refusal_sites(module, source)
        found += value_uses(module, source)
    found += findings(sites, contract_codes(), dynamic)
    listed = listed_modules(root)
    if parsed != listed:
        found.append(f"scanned {len(parsed)} of {len(listed)} files: {sorted(set(listed) - set(parsed))} unread")
    seen = {(s["module"], s["function"], s["expr"]) for s in sites}
    found += [f"DYNAMIC lists a site the scan didn't see: {d}" for d in sorted(dynamic)
              if d[0] in parsed and d not in seen]
    return {"parsed": parsed, "sites": sites, "findings": found}


def _tree(tmp_path: Path, files: dict[str, str]) -> Path:
    root = tmp_path / "generate"
    for name, text in files.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(text)
    return root


STORE = "def store_version(rows):\n    if not rows:\n        raise ValueError('no rows')\n    return len(rows)\n"


@needs_contracts
def test_wi_m3g_01_a_generate_tree_with_no_refusals_is_clean(tmp_path):
    # The store lane's tree: generate/ holds store.py and no refusal. Every file read, nothing found.
    root = _tree(tmp_path, {"store.py": STORE, "__init__.py": "", "ported/__init__.py": ""})
    out = scan_tree(root)
    assert out["parsed"] == ["generate/__init__.py", "generate/ported/__init__.py", "generate/store.py"]
    assert out["sites"] == [] and out["findings"] == []


@needs_contracts
def test_wi_m3g_01_the_tree_scan_reads_every_file_on_disk(tmp_path):
    # The reading works: a refusal in a nested file is found, read from disk, and judged against the YAML.
    root = _tree(tmp_path, {"store.py": STORE, "ported/plan.py": PLANNER.replace('"asset_outside_scope", "x")',
                                                                                 '"cell_id", "x")', 1)})
    out = scan_tree(root, dynamic=frozenset())
    assert "generate/ported/plan.py" in out["parsed"] and len(out["sites"]) == 4
    assert any("'cell_id' is not a scope.yaml code" in f for f in out["findings"]), out["findings"]


@needs_contracts
@pytest.mark.parametrize("name, text", [("broken.py", "def f(:\n"), ("latin.py", None)], ids=["syntax", "not-utf8"])
def test_wi_m3g_01_a_file_the_scan_cant_read_fails(tmp_path, name, text):
    root = _tree(tmp_path, {"store.py": STORE})
    if text is None:
        (root / name).write_bytes(b"x = '\xff'\n")
    else:
        (root / name).write_text(text)
    out = scan_tree(root)
    assert any(f"generate/{name}: not read" in f for f in out["findings"]), out["findings"]
    assert any("unread" in f for f in out["findings"]), out["findings"]


# --- the package --------------------------------------------------------------------------------------------
@needs_contracts
def test_wi_m3g_01_every_refusal_generate_raises_is_a_scope_code():
    if not GENERATE.is_dir():
        pytest.skip("generate/ isn't on this tree yet: it comes from slice 007's resolve and semantics lanes")
    out = scan_tree(GENERATE)
    assert out["parsed"] == listed_modules(GENERATE) and out["parsed"], "every .py file under generate/ is scanned"
    assert out["findings"] == []
