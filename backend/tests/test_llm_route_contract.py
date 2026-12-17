"""Every LLM call goes through the AI Gateway routing module.

Scans the app backend and the GSO package source for the raw shapes an LLM call
takes (a serving-endpoints URL, the gateway path, the SDK query, an OpenAI
client or completion call). Each shape may appear only in the files listed in
``_ALLOWED``, and each of those files must build its request from the routing
module. A new call site that hardcodes a URL or skips the route fails here, so
it cannot silently stay on classic or lose its cost-attribution tag.

Completions are also found in the syntax tree, in every scanned file: a call or a
bare reference of ``<receiver>.chat.completions.create`` or the legacy
``<receiver>.completions.create`` (any receiver, a chain split over lines), and
``getattr(<receiver>.completions, "create")``. Outside the routed files
(``scorers/ai.py``, ``scorers/decision.py``) and the files allowed the completion,
any of them fails; inside a routed file the route rule applies (``_route_rule``).

Scope ("Guard scope"): this is a lint against accidental drift, not a
security boundary. The named forms above, and the route-name bindings and mutations
``_route_rule`` lists, are refused, each with a failing plant run through
``_violations``. Any other deliberate reflection, beyond the named forms, that builds
or hides a name at run time (for example a name computed from strings) is out of
scope: the guard doesn't chase it, and code review owns it.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SCAN_ROOTS = (
    _REPO_ROOT / "backend",
    _REPO_ROOT / "packages" / "genie-space-optimizer" / "src",
    _REPO_ROOT / "packages" / "genie-one-eval" / "src",
)
_GSO_OPT = "packages/genie-space-optimizer/src/genie_space_optimizer/optimization"
_G1E_MCP_TARGET = "packages/genie-one-eval/src/genie_one_eval/targets/genie_one_mcp.py"
_G1E_AI_GRADER = "packages/genie-one-eval/src/genie_one_eval/scorers/ai.py"

_SHAPES = (
    "serving-endpoints",
    "/invocations",
    "/ai-gateway/",
    "serving_endpoints.query(",
    "chat.completions.create(",
    "OpenAI(",
    # The deprecated Genie MCP path: allowed nowhere (Genie One Eval uses the gateway).
    "/api/2.0/mcp/genie",
    # The Genie One MCP service on the gateway: only in the MCP target, even in
    # a file that may hold other gateway routes.
    "/ai-gateway/mcp-services/",
)

_ALLOWED: dict[str, tuple[set[str], str | None]] = {
    # The routing module itself (both twins): the classic URL and gateway paths.
    "backend/services/llm_route.py": (
        {"serving-endpoints", "/invocations", "/ai-gateway/", "serving_endpoints.query("}, None),
    f"{_GSO_OPT}/llm_route.py": (
        {"serving-endpoints", "/invocations", "/ai-gateway/", "serving_endpoints.query("}, None),
    # GSO OpenAI client: route-aware base_url, and call_llm built from resolve_gso_chat.
    f"{_GSO_OPT}/llm_client.py": (
        {"serving-endpoints", "/ai-gateway/", "OpenAI(", "chat.completions.create("},
        "resolve_gso_chat()"),
    f"{_GSO_OPT}/optimizer_utils.py": ({"chat.completions.create("}, "resolve_gso_chat()"),
    # Embeddings: the classic branch keeps the SDK query behind resolve_embeddings.
    f"{_GSO_OPT}/leakage.py": ({"serving_endpoints.query("}, "resolve_embeddings("),
    # Genie One MCP target: the only gateway path in the engine (serving/genie_one_mcp.yaml@1,
    # MCP, not an LLM call, so the pin is the contract's exact path.
    _G1E_MCP_TARGET: ({"/ai-gateway/", "/ai-gateway/mcp-services/"},
                      "/ai-gateway/mcp-services/system.ai.genie_one_mcp"),
    # Every AI grader call goes through scorers/ai.py, which writes no
    # URL; its one call shape is the completion, built from the GSO route's resolve_chat.
    _G1E_AI_GRADER: ({"chat.completions.create("}, "resolve_chat("),
}

# Decision-model calls live only in scorers/decision.py. It may hold
# the LLM call shapes (not the MCP path), or none (SQL ai_decide through the warehouse), and
# may be absent until it lands; a shape there must come with a route helper import.
_G1E_SCORERS = "packages/genie-one-eval/src/genie_one_eval/scorers"
_LLM_SHAPES = {"serving-endpoints", "/invocations", "/ai-gateway/", "serving_endpoints.query(",
               "chat.completions.create(", "OpenAI("}
_MAY_CALL: dict[str, set[str]] = {
    f"{_G1E_SCORERS}/decision.py": _LLM_SHAPES,
}
# The scripted conversation's package, a seam-only directory (a row for the directory, so a new
# module there is held too). It holds no call shape: its model calls are scorers/ai.py's SimulationCompleter, on the one
# route function, and its asks go through genie_one_eval.ask. _violations refuses a shape in any file under it.
_SEAM_ONLY: dict[str, str] = {
    "packages/genie-one-eval/src/genie_one_eval/simulate/": "scorers/ai.py SimulationCompleter (the one route function)",
}
# Fail closed: an allowlisted call site uses the GSO chat route the
# plainest way, and anything else is a violation; the guard doesn't model Python's scoping.
# The route helper is imported once, at module level, by one of these exact forms, and the
# route call is made directly by the name that import binds:
_ROUTE_MODULE = "genie_space_optimizer.optimization.llm_route"
_ROUTE_PACKAGE = "genie_space_optimizer.optimization"
_ROUTE_IMPORTS = {  # bound name -> the direct route call
    "resolve_chat": "resolve_chat",                      # from ...llm_route import resolve_chat
    "llm_route": "llm_route.resolve_chat",               # from ...optimization import llm_route
    "genie_space_optimizer": f"{_ROUTE_MODULE}.resolve_chat",  # import ...optimization.llm_route
}
_COMPLETION = "chat.completions.create"
# Files whose LLM call must be built this way: the AI grader always; decision.py (_MAY_CALL)
# whenever it holds a call shape.
_ROUTED = frozenset({_G1E_AI_GRADER})
_NO_ROUTE_IMPORT = (
    f"no module-level route import (from {_ROUTE_MODULE} import resolve_chat, "
    f"from {_ROUTE_PACKAGE} import llm_route, or import {_ROUTE_MODULE})")


def _dotted(expr: ast.AST) -> str | None:
    if isinstance(expr, ast.Name):
        return expr.id
    if isinstance(expr, ast.Attribute):
        head = _dotted(expr.value)
        return f"{head}.{expr.attr}" if head else None
    return None


def _parse(src: str) -> ast.AST | None:
    try:
        return ast.parse(src)
    except SyntaxError:
        return None


def _target_names(target: ast.AST):
    if isinstance(target, ast.Name):
        yield target.id
    elif isinstance(target, (ast.Tuple, ast.List)):
        for item in target.elts:
            yield from _target_names(item)
    elif isinstance(target, ast.Starred):
        yield from _target_names(target.value)


def _is_route_import(node: ast.AST, alias: ast.alias, placed: bool) -> bool:
    """One of the three accepted forms, no alias, ``placed``: a top-level statement of the
    module, or anywhere in one function's own body (its if/try/with blocks included, not a
    nested function, class or lambda); never in a module-level block or a class body."""
    if not placed or alias.asname is not None:
        return False
    if isinstance(node, ast.Import):
        return alias.name == _ROUTE_MODULE
    return node.level == 0 and (
        (node.module == _ROUTE_MODULE and alias.name == "resolve_chat")
        or (node.module == _ROUTE_PACKAGE and alias.name == "llm_route"))


def _bindings(tree: ast.Module) -> list[tuple[str, str, int, bool, ast.AST | None]]:
    """Every name binding in the file, anywhere: (name, kind, line, is the route import,
    the function whose own body holds that import, or None at module level)."""
    top = {id(stmt) for stmt in tree.body}
    home: dict[int, ast.AST] = {}  # every node of a function's own body -> the function
    for fn in ast.walk(tree):
        if isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)):
            stack = list(fn.body)  # into its blocks (if, try, with ...), not nested scopes
            while stack:
                node = stack.pop()
                home[id(node)] = fn
                if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef,
                                         ast.Lambda)):
                    stack.extend(ast.iter_child_nodes(node))
    out: list[tuple[str, str, int, bool, ast.AST | None]] = []

    def add(name: str, kind: str, node: ast.AST, accepted: bool = False,
            where: ast.AST | None = None) -> None:
        out.append((name, kind, getattr(node, "lineno", 0), accepted, where))

    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
            a = node.args
            kind = "a lambda argument" if isinstance(node, ast.Lambda) else "a parameter"
            for arg in [*a.posonlyargs, *a.args, *a.kwonlyargs, a.vararg, a.kwarg]:
                if arg is not None:
                    add(arg.arg, kind, arg)
            if not isinstance(node, ast.Lambda):
                add(node.name, "a def", node)
        elif isinstance(node, ast.ClassDef):
            add(node.name, "a class", node)
        elif isinstance(node, (ast.Import, ast.ImportFrom)):
            for alias in node.names:
                if isinstance(node, ast.Import) and alias.asname is None:
                    name = alias.name.split(".")[0]  # `import a.b.c` binds `a`
                else:
                    name = alias.asname or alias.name
                placed = id(node) in top or id(node) in home
                accepted = _is_route_import(node, alias, placed)
                kind = ("the route import" if accepted
                        else "an import inside a block or class" if not placed
                        else "an alias" if alias.asname else "another import")
                add(name, kind, node, accepted, home.get(id(node)) if accepted else None)
        elif isinstance(node, (ast.Assign, ast.AnnAssign, ast.AugAssign, ast.NamedExpr)):
            for target in node.targets if isinstance(node, ast.Assign) else [node.target]:
                for name in _target_names(target):
                    add(name, "an assignment", node)
        elif isinstance(node, (ast.For, ast.AsyncFor)):
            for name in _target_names(node.target):
                add(name, "a loop target", node)
        elif isinstance(node, ast.comprehension):
            for name in _target_names(node.target):
                add(name, "a comprehension target", node.target)
        elif isinstance(node, ast.withitem) and node.optional_vars is not None:
            for name in _target_names(node.optional_vars):
                add(name, "a with target", node.optional_vars)
        elif isinstance(node, ast.ExceptHandler) and node.name:
            add(node.name, "an except name", node)
        elif isinstance(node, (ast.Global, ast.Nonlocal)):
            kind = "a global declaration" if isinstance(node, ast.Global) else "a nonlocal declaration"
            for name in node.names:
                add(name, kind, node)
        elif isinstance(node, (ast.MatchAs, ast.MatchStar)) and node.name:
            add(node.name, "a match capture", node)
        elif isinstance(node, ast.MatchMapping) and node.rest:
            add(node.rest, "a match capture", node)
    return out


def _names_in(expr: ast.AST) -> set[str]:
    """Every identifier an expression names: names, attribute names, and string constants
    (so `globals()["resolve_chat"]` and `setattr(m, "resolve_chat", f)` count)."""
    out: set[str] = set()
    for node in ast.walk(expr):
        if isinstance(node, ast.Name):
            out.add(node.id)
        elif isinstance(node, ast.Attribute):
            out.add(node.attr)
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            out.add(node.value)
    return out


def _unpacked(target: ast.AST):
    if isinstance(target, (ast.Tuple, ast.List)):
        for item in target.elts:
            yield from _unpacked(item)
    elif isinstance(target, ast.Starred):
        yield from _unpacked(target.value)
    else:
        yield target


def _mutations(tree: ast.Module) -> list[tuple[int, str]]:
    """Ways to replace a protected route name other than binding it: a star
    import anywhere; a del, an assignment target, or a setattr/delattr call that names a
    protected name, an attribute of one, or the name as a string. A bare-name binding is
    the binding rule's; here it's every other target."""
    protected = set(_ROUTE_IMPORTS)
    out: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and any(a.name == "*" for a in node.names):
            out.append((node.lineno, f"a star import (from {'.' * node.level}{node.module or ''} "
                                     "import *)"))
        elif isinstance(node, ast.Delete):
            for target in node.targets:
                for item in _unpacked(target):
                    if _names_in(item) & protected:
                        out.append((node.lineno, f"del {ast.unparse(item)}"))
        elif isinstance(node, (ast.Assign, ast.AugAssign, ast.AnnAssign, ast.For, ast.AsyncFor,
                               ast.comprehension, ast.withitem)):
            if isinstance(node, ast.Assign):
                targets = node.targets
            elif isinstance(node, ast.withitem):
                targets = [node.optional_vars] if node.optional_vars is not None else []
            else:
                targets = [node.target]
            for target in targets:
                for item in _unpacked(target):
                    if not isinstance(item, ast.Name) and _names_in(item) & protected:
                        line = getattr(node, "lineno", getattr(item, "lineno", 0))
                        out.append((line, f"{ast.unparse(item)} is assigned"))
        elif isinstance(node, ast.Call):
            callee = node.func.id if isinstance(node.func, ast.Name) else (
                node.func.attr if isinstance(node.func, ast.Attribute) else None)
            if callee in ("setattr", "delattr", "__setattr__", "__delattr__") and any(
                    _names_in(arg) & protected for arg in node.args):
                out.append((node.lineno, f"{callee}() on a protected route name"))
    return sorted(out)


def _completion(expr: ast.AST) -> str | None:
    """The completion call shape an expression is, by its terminal attribute chain alone,
    whatever the receiver (a name, a call, a subscript): ``chat.completions.create`` or
    ``completions.create``; also ``getattr(<...>.completions, "create")``. None otherwise."""
    if isinstance(expr, ast.Attribute) and expr.attr == "create":
        middle = expr.value
        if isinstance(middle, ast.Attribute) and middle.attr == "completions":
            head = middle.value
            chat = isinstance(head, ast.Attribute) and head.attr == "chat"
            return "chat.completions.create" if chat else "completions.create"
    if (isinstance(expr, ast.Call) and isinstance(expr.func, ast.Name)
            and expr.func.id == "getattr" and len(expr.args) >= 2
            and isinstance(expr.args[0], ast.Attribute) and expr.args[0].attr == "completions"
            and isinstance(expr.args[1], ast.Constant) and expr.args[1].value == "create"):
        return "completions.create"
    return None


def _route_rule(src: str) -> list[str]:
    """Why a file doesn't build its LLM call from the route, fail closed; [] when it does.

    The one route import may be a module-level statement, or a statement of the own body
    of the function that makes the route call and the completion call (ai-engineer's
    lazy imports): then a route call counts only in that function."""
    tree = _parse(src)
    if tree is None:
        return ["doesn't parse"]
    bound = [b for b in _bindings(tree) if b[0] in _ROUTE_IMPORTS]
    accepted = [b for b in bound if b[3]]
    problems = [f"line {line}: {name} is bound as {kind}; only the route import may bind it"
                for name, kind, line, ok, _ in sorted(bound, key=lambda b: (b[2], b[0], b[1]))
                if not ok]
    problems += [f"line {line}: a second route import ({name})"
                 for name, _, line, _, _ in accepted[1:]]
    problems += [f"line {line}: {what}" for line, what in _mutations(tree)]
    route_call = _ROUTE_IMPORTS[accepted[0][0]] if accepted else None
    importer = accepted[0][4] if accepted else None  # None: imported at module level
    if route_call is None:
        problems.append(_NO_ROUTE_IMPORT)

    routing: set[int] = set()  # the functions whose own body makes the route call
    completions: list[tuple[int, ast.AST | None, str]] = []

    def visit(node: ast.AST, fn: ast.AST | None) -> None:
        if isinstance(node, ast.Call):
            name = _dotted(node.func)
            if route_call and name == route_call and isinstance(
                    fn, (ast.FunctionDef, ast.AsyncFunctionDef)) and (
                    importer is None or fn is importer):
                routing.add(id(fn))
        # A completion is found by its terminal attribute chain alone, called or not (an
        # alias of the method is a completion too), whatever its receiver.
        shape = _completion(node)
        if shape:
            completions.append((node.lineno, fn, shape))
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda, ast.ClassDef)):
            # Decorators, defaults, bases and annotations run outside the body.
            body = node.body if isinstance(node.body, list) else [node.body]
            in_body = {id(child) for child in body}
            for child in ast.iter_child_nodes(node):
                if id(child) not in in_body:
                    visit(child, fn)
            for child in body:
                visit(child, node)
            return
        for child in ast.iter_child_nodes(node):
            visit(child, fn)

    visit(tree, None)
    if route_call and not routing:
        problems.append(f"no direct call of {route_call}( in a function body" if importer is None
                        else f"no direct call of {route_call}( in {importer.name}(), "
                             "which imports the route")
    for line, fn, shape in completions:
        if not isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)):
            problems.append(f"line {line}: {shape}( outside a function body")
        elif id(fn) not in routing:
            problems.append(f"line {line}: {shape}( in {fn.name}(), which doesn't call "
                            f"{route_call or 'the route helper'}( itself")
    return problems

# The MCP target lands with the engine's targets/ package (slice-001/ai-engineer). Until
# that package exists its file may be absent; once targets/ exists, it must be there.
_TARGETS_DIR = _REPO_ROOT / "packages" / "genie-one-eval" / "src" / "genie_one_eval" / "targets"


def _not_landed(rel: str) -> bool:
    if rel == _G1E_AI_GRADER:  # lands with ai-engineer's
        return not (_REPO_ROOT / rel).is_file()
    return rel == _G1E_MCP_TARGET and not _TARGETS_DIR.is_dir()


def _sources():
    for root in _SCAN_ROOTS:
        for path in root.rglob("*.py"):
            rel = path.relative_to(_REPO_ROOT).as_posix()
            if "/tests/" in rel or "/node_modules/" in rel:
                continue
            yield rel, path.read_text(encoding="utf-8")


def test_scan_roots_resolve():
    assert (_REPO_ROOT / "databricks.yml").is_file()
    for root in _SCAN_ROOTS:
        assert root.is_dir(), root
    for rel in _ALLOWED:
        assert (_REPO_ROOT / rel).is_file() or _not_landed(rel), rel


def _completions_in(src: str) -> list[tuple[int, str]] | None:
    """Every completion the syntax tree holds, by its terminal chain (``_completion``):
    calls and references, any receiver, any line breaks. None when it doesn't parse."""
    tree = _parse(src)
    if tree is None:
        return None
    return [(node.lineno, shape) for node in ast.walk(tree) if (shape := _completion(node))]


def _needs_route_rule(src: str) -> bool:
    """A routed file is held to the route rule when it holds any completion (found in the
    tree, never by text), any raw call shape, or doesn't parse (fail closed)."""
    found = _completions_in(src)
    return found is None or bool(found) or any(shape in src for shape in _SHAPES)


# The files whose LLM calls must be built from the route: the AI grader, and decision.py.
_RULED = _ROUTED | frozenset(_MAY_CALL)


def _unrouted_completions(rel: str, src: str, allowed: set[str]) -> list[str]:
    """A file outside the routed set may hold no completion, in any form the syntax tree
    shows (``_completion``: a call or a reference, any receiver, any line breaks, the
    legacy chain, ``getattr``), unless its allowance grants the completion call shape
    (the Auto-Optimize client and its caller). A file that doesn't parse fails closed."""
    if "chat.completions.create(" in allowed:
        return []
    found = _completions_in(src)
    if found is None:
        return [f"{rel}: doesn't parse"]
    return [f"{rel}: line {line}: {shape}( outside a routed file" for line, shape in found]


def _violations(sources) -> list[str]:
    """The guard's one entry point, for every scanned file: raw call shapes outside their
    files; completions found in the syntax tree outside the routed files; and for a routed
    file every way its calls don't follow the route rule."""
    violations = []
    for rel, src in sources:
        for seam_dir, seam in _SEAM_ONLY.items():
            if rel.startswith(seam_dir) and any(shape in src for shape in _SHAPES):
                violations.append(f"{rel}: a seam-only file holds a call shape (its calls go through {seam})")
        allowed = _ALLOWED.get(rel, (set(), None))[0] | _MAY_CALL.get(rel, set())
        for shape in _SHAPES:
            if shape in src and shape not in allowed:
                violations.append(f"{rel}: {shape!r}")
        if rel in _RULED:
            if _needs_route_rule(src):
                violations += [f"{rel}: {problem}" for problem in _route_rule(src)]
        else:
            violations += _unrouted_completions(rel, src, allowed)
    return violations


def test_raw_llm_call_shapes_appear_only_in_routed_files():
    violations = _violations(_sources())
    assert not violations, (
        "LLM call shapes outside the routing module. Build the request from "
        "llm_route.resolve_chat / resolve_embeddings or llm_client.resolve_gso_chat:\n"
        + "\n".join(violations)
    )


def _route_problems(rel: str, src: str) -> list[str]:
    """An allowed call site that no longer makes its call, or no longer builds it from its
    route. A file in ``_ROUTED`` (the AI grader) must hold a completion, found in the
    syntax tree (a bare reference or a multi-line chain counts); ``_violations`` holds it
    to the route rule. Elsewhere the call shape is textual and the route call is matched
    as a name (``maybe_resolve_chat(`` isn't ``resolve_chat(``)."""
    shapes, required = _ALLOWED[rel]
    problems = []
    if rel in _ROUTED:
        found = _completions_in(src)
        if found is None:
            problems.append(f"{rel} doesn't parse")
        elif not found:
            problems.append(f"scanner sees no completion call in {rel}")
    elif not any(s in src for s in shapes):
        problems.append(f"scanner sees no call shape in {rel}")
    elif required and not re.search(r"(?<![\w])" + re.escape(required), src):
        problems.append(f"{rel} makes an LLM call but no longer uses {required}")
    return problems


def test_allowed_call_sites_build_requests_from_the_route():
    scanned = dict(_sources())
    problems = [p for rel in _ALLOWED if not _not_landed(rel)
                for p in _route_problems(rel, scanned[rel])]
    assert not problems, problems


def test_backend_chat_sites_resolve_through_the_route():
    for rel in ("backend/services/llm_utils.py", "backend/services/agent_runtime/llm.py"):
        src = (_REPO_ROOT / rel).read_text(encoding="utf-8")
        assert "resolve_chat(" in src and "rc.extra_headers" in src, rel


# ── Genie One MCP gateway URLs stay in genie_one_eval/targets/ ──

_G1E = "packages/genie-one-eval/src/genie_one_eval"
_GATEWAY_URL = '"/ai-gateway/mcp-services/system.ai.genie_one_mcp"'


@pytest.mark.parametrize("rel", [
    f"{_G1E}/scorers/rows_match.py",
    f"{_G1E}/pipeline.py",
    f"{_G1E}/targets_helpers.py",
    f"{_G1E}/targets/base.py",  # only genie_one_mcp.py is allowed, not the whole package
    f"{_G1E}/targets/fake.py",
    f"{_G1E}/targets/sub/genie_one_mcp.py",
    "backend/routers/genie_one_eval.py",
    "backend/services/genie_one_eval_grants.py",
])
def test_wi_m1_09_gateway_url_outside_targets_fails(rel):
    assert _violations([(rel, f"URL = {_GATEWAY_URL}\n")]) == [
        f"{rel}: '/ai-gateway/'", f"{rel}: '/ai-gateway/mcp-services/'"]


def test_wi_m1_09_gateway_url_in_the_mcp_target_passes():
    assert _violations([(f"{_G1E}/targets/genie_one_mcp.py", f"URL = {_GATEWAY_URL}\n")]) == []


def test_wi_m1_09_mcp_target_is_the_only_engine_allowance():
    """The engine's two allowances: the MCP target, and from AI
    grader, which may hold only the completion call, built from resolve_chat."""
    engine = [rel for rel in _ALLOWED if rel.startswith("packages/genie-one-eval/")]
    assert engine == [_G1E_MCP_TARGET, _G1E_AI_GRADER]
    assert _ALLOWED[_G1E_MCP_TARGET] == (
        {"/ai-gateway/", "/ai-gateway/mcp-services/"},
        "/ai-gateway/mcp-services/system.ai.genie_one_mcp")
    assert _ALLOWED[_G1E_AI_GRADER] == ({"chat.completions.create("}, "resolve_chat(")


def test_wi_m1_09_mcp_target_may_be_absent_only_before_targets_lands(monkeypatch, tmp_path):
    import backend.tests.test_llm_route_contract as guard

    monkeypatch.setattr(guard, "_TARGETS_DIR", tmp_path / "targets")
    assert guard._not_landed(_G1E_MCP_TARGET)
    (tmp_path / "targets").mkdir()
    assert not guard._not_landed(_G1E_MCP_TARGET)
    assert not guard._not_landed("backend/services/llm_route.py")


def test_wi_m1_09_targets_allowance_covers_only_the_gateway_path():
    src = 'BASE = "/serving-endpoints/x/invocations"\n'
    assert _violations([(f"{_G1E}/targets/genie_one_mcp.py", src)]) == [
        f"{_G1E}/targets/genie_one_mcp.py: 'serving-endpoints'",
        f"{_G1E}/targets/genie_one_mcp.py: '/invocations'",
    ]


@pytest.mark.parametrize("rel", [f"{_G1E}/targets/genie_one_mcp.py", "backend/routers/spaces.py"])
def test_wi_m1_09_deprecated_genie_mcp_path_fails_everywhere(rel):
    assert _violations([(rel, 'URL = "/api/2.0/mcp/genie/spaces"\n')]) == [
        f"{rel}: '/api/2.0/mcp/genie'"]


# ── LLM routes only in scorers/ai.py and scorers/decision.py ──

_SERVING_URL = 'BASE = "/serving-endpoints/databricks-claude/invocations"\n'
_GATEWAY_ROUTE = 'BASE = "/ai-gateway/chat/completions"\n'
_HELPER = "from genie_space_optimizer.optimization.llm_route import resolve_chat\n"


@pytest.mark.parametrize("rel", [
    f"{_G1E}/recommend/draft.py", f"{_G1E}/targets/base.py", f"{_G1E}/attribution/owners.py",
    f"{_G1E}/store/writer.py", f"{_G1E}/map/path.py", f"{_G1E}/report/scorecard.py",
    f"{_G1E}/scorers/exact.py", f"{_G1E}/scorers/facts.py",
    # near-miss paths beside the two allowed files
    f"{_G1E}/scorers/ai_helpers.py", f"{_G1E}/scorers/sub/ai.py", f"{_G1E}/scorers/ai.pyi",
    f"{_G1E}/scorers/decision_utils.py", f"{_G1E}/scorers_ai.py", f"{_G1E}/ai.py",
    "packages/genie-one-eval/src/genie_one_eval_x/scorers/ai.py",
    f"{_G1E}/scorers/sub/decision.py", f"{_G1E}/decision.py", f"{_G1E}/scorers/my_decision.py",
    "packages/genie-one-eval/src/genie_one_eval_x/scorers/decision.py",
])
@pytest.mark.parametrize("src", [_SERVING_URL, _GATEWAY_ROUTE])
def test_wi_m2_27_llm_route_outside_the_ai_scorers_fails(rel, src):
    """G-SHR-05: one door for model calls."""
    assert _violations([(rel, _HELPER + src)]), rel


# ──, fail closed: the route rule for scorers/ai.py and decision.py ──

def _lines(*rows: str) -> str:
    """Source with one row per line, so the line numbers in the expectations are plain."""
    return "\n".join(rows) + "\n"


def _bound(line: int, name: str, kind: str) -> str:
    return f"line {line}: {name} is bound as {kind}; only the route import may bind it"


def _no_call(call: str) -> str:
    return f"no direct call of {call}( in a function body"


def _outside(line: int) -> str:
    return f"line {line}: chat.completions.create( outside a function body"


def _no_call_in(call: str, fn: str) -> str:
    return f"no direct call of {call}( in {fn}(), which imports the route"


def _unrouted(line: int, fn: str, call: str | None = None) -> str:
    return (f"line {line}: chat.completions.create( in {fn}(), which doesn't call "
            f"{call or 'the route helper'}( itself")


_FN, _MOD, _PKG = "resolve_chat", "llm_route.resolve_chat", f"{_ROUTE_MODULE}.resolve_chat"
_IMP_FN = f"from {_ROUTE_MODULE} import resolve_chat"
_IMP_MOD = f"from {_ROUTE_PACKAGE} import llm_route"
_IMP_PKG = f"import {_ROUTE_MODULE}"
_COMP = "    return client.chat.completions.create(model=rc.model, messages=m)"
_HARD = 'client.chat.completions.create(model="databricks-claude", messages=m)'
_DECISION = f"{_G1E_SCORERS}/decision.py"

# The plain forms the rule accepts: one module-level import, a direct call by its name, and
# the completion call in a function whose own body makes that call.
_PLAIN = {
    "from-llm_route-import-resolve_chat": _lines(
        _IMP_FN, "", "def ask(w, m):", "    rc = resolve_chat(w.config.host, 'endpoint', 'g1e')",
        "    client = make_client(rc)", _COMP),
    "from-optimization-import-llm_route": _lines(
        f"from {_ROUTE_PACKAGE} import llm_client, llm_route", "", "def ask(w, m):",
        "    client = llm_client.get_openai_client(w)",
        "    rc = llm_route.resolve_chat(w.config.host, 'endpoint', 'g1e')", _COMP),
    "import-llm_route-module": _lines(
        _IMP_PKG, "", "def ask(w, m):", f"    rc = {_PKG}(w.config.host, 'endpoint', 'g1e')", _COMP),
    "async-method": _lines(
        _IMP_MOD, "class Grader:", "    async def ask(self, m):",
        "        rc = llm_route.resolve_chat(self.host, self.endpoint, 'g1e')",
        "        return await client.chat.completions.create(model=rc.model, messages=m)"),
    "two-completions-one-route-call": _lines(
        _IMP_FN, "def ask(m):", "    rc = resolve_chat(h)",
        "    first = client.chat.completions.create(model=rc.model, messages=m)", _COMP),
    # option A (lead): the one import inside the function that makes both calls,
    # so importing the engine loads no Auto-Optimize module (ai-engineer's)
    "import-inside-the-function": _lines(
        "def ask(w, m):", f"    from {_ROUTE_PACKAGE} import llm_client, llm_route",
        "    client = llm_client.get_openai_client(w)",
        "    rc = llm_route.resolve_chat(w.config.host, 'endpoint', 'g1e')", _COMP),
    # ai-engineer's in-progress grader: the import and route call in a try block of the same
    # function, so a missing Auto-Optimize becomes a GraderError
    "import-inside-a-try-in-the-function": _lines(
        "def grade(self, m):", "    try:", f"        from {_ROUTE_PACKAGE} import llm_client, llm_route",
        "        client = llm_client.get_openai_client(self.w)",
        "        rc = llm_route.resolve_chat(self.w.config.host, self.endpoint, 'g1e')",
        "    except Exception as exc:", "        raise GraderError(str(exc)) from exc",
        "    return client.chat.completions.create(model=rc.model, messages=m)"),
    # a computed receiver is fine in the function that makes the route call
    "computed-receiver-in-the-routing-function": _lines(
        _IMP_FN, "def ask(m):", "    rc = resolve_chat(h)",
        "    return make_client(rc).chat.completions.create(model=rc.model, messages=m)"),
    "import-inside-the-method": _lines(
        "class Grader:", "    def ask(self, m):", f"        {_IMP_FN}",
        "        rc = resolve_chat(self.host, self.endpoint, 'g1e')",
        "        return client.chat.completions.create(model=rc.model, messages=m)"),
}
_PLAIN_GRADER = _PLAIN["from-optimization-import-llm_route"]


@pytest.mark.parametrize("src", list(_PLAIN.values()), ids=list(_PLAIN))
def test_wi_m2_27_the_plain_route_forms_pass(src):
    assert _route_rule(src) == []
    assert _route_problems(_G1E_AI_GRADER, src) == []
    assert _violations([(_G1E_AI_GRADER, src), (_DECISION, src)]) == []


# Every probe from review rounds 1 to 3, and the new rule's own cases: (source, problems).
_NEGATIVE = {
    # round 1: a textual helper mention beside a hardcoded completion call
    "r1-unrelated-object": (_lines("unrelated.resolve_chat()", _HARD), [
        _NO_ROUTE_IMPORT, _outside(2)]),
    "r1-comment": (_lines("# resolve_chat(", _HARD), [_NO_ROUTE_IMPORT, _outside(2)]),
    "r1-comment-beside-the-import": (_lines(_IMP_MOD, "# llm_route.resolve_chat(", _HARD), [
        _no_call(_MOD), _outside(3)]),
    "r1-string-beside-the-import": (
        _lines(_IMP_MOD, 'NOTE = "llm_route.resolve_chat(host)"', _HARD), [
            _no_call(_MOD), _outside(3)]),
    "r1-unrelated-object-beside-the-import": (
        _lines(_IMP_MOD, "unrelated.resolve_chat()", _HARD), [_no_call(_MOD), _outside(3)]),
    "r1-llm_routes": (_lines(f"from {_ROUTE_PACKAGE} import llm_routes",
                             "llm_routes.resolve_chat()", _HARD), [
        _NO_ROUTE_IMPORT, _outside(3)]),
    "r1-optimization_x": (_lines("from genie_space_optimizer.optimization_x import llm_route",
                                 "llm_route.resolve_chat()", _HARD), [
        _bound(1, "llm_route", "another import"), _NO_ROUTE_IMPORT, _outside(3)]),
    "r1-resolve_chat_x": (_lines(_IMP_MOD, "llm_route.resolve_chat_x()", _HARD), [
        _no_call(_MOD), _outside(3)]),
    "r1-llm_client-resolve_chat": (_lines(f"from {_ROUTE_PACKAGE} import llm_client",
                                          "llm_client.resolve_chat()", _HARD), [
        _NO_ROUTE_IMPORT, _outside(3)]),
    "r1-not-python": (_lines("not python ((", _HARD), ["doesn't parse"]),
    "r1-build": (_lines(_IMP_MOD, "def ask(m):", "    rc = build(h)", _COMP), [
        _no_call(_MOD), _unrouted(4, "ask", _MOD)]),
    "r1-maybe_resolve_chat": (_lines(_IMP_FN, "def ask(m):", "    rc = maybe_resolve_chat(h)", _COMP), [
        _no_call(_FN), _unrouted(4, "ask", _FN)]),
    # round 2: shadowing and scope
    "r2-parameter-shadows-the-import": (
        _lines(_IMP_FN, "def ask(m, resolve_chat):", "    rc = resolve_chat(m)", _COMP), [
            _bound(2, "resolve_chat", "a parameter")]),
    "r2-import-in-another-function": (
        _lines("def setup():", f"    {_IMP_MOD}", "def ask(llm_route):",
               "    rc = llm_route.resolve_chat(h)", _COMP), [
            _bound(3, "llm_route", "a parameter"), _no_call_in(_MOD, "setup"),
            _unrouted(5, "ask", _MOD)]),
    # option A's negative: the import in a different function from the calls
    "import-in-a-different-function-from-the-calls": (
        _lines("def setup():", f"    {_IMP_MOD}", "def ask():",
               "    rc = llm_route.resolve_chat(h)", _COMP), [
            _no_call_in(_MOD, "setup"), _unrouted(5, "ask", _MOD)]),
    "r2-assignment": (_lines(_IMP_MOD, "def ask(fake):", "    llm_route = fake",
                             "    rc = llm_route.resolve_chat(h)", _COMP), [
        _bound(3, "llm_route", "an assignment")]),
    "r2-loop-target": (_lines(_IMP_MOD, "def ask(xs):", "    for llm_route in xs:",
                              "        rc = llm_route.resolve_chat(h)", _COMP), [
        _bound(3, "llm_route", "a loop target")]),
    "r2-with-target": (_lines(_IMP_MOD, "def ask(cm):", "    with cm as llm_route:",
                              "        rc = llm_route.resolve_chat(h)", _COMP), [
        _bound(3, "llm_route", "a with target")]),
    "r2-except-name": (_lines(_IMP_MOD, "def ask():", "    try:", "        pass",
                              "    except Exception as llm_route:",
                              "        rc = llm_route.resolve_chat(h)", _COMP), [
        _bound(5, "llm_route", "an except name")]),
    "r2-local-def": (_lines(_IMP_FN, "def ask():", "    def resolve_chat(x):", "        return x",
                            "    rc = resolve_chat(h)", _COMP), [
        _bound(3, "resolve_chat", "a def")]),
    "r2-module-rebind": (_lines(_IMP_MOD, "llm_route = object()", "def ask():",
                                "    rc = llm_route.resolve_chat(h)", _COMP), [
        _bound(2, "llm_route", "an assignment")]),
    "r2-second-import-of-the-name": (_lines(_IMP_MOD, "import fake as llm_route", "def ask():",
                                            "    rc = llm_route.resolve_chat(h)", _COMP), [
        _bound(2, "llm_route", "an alias")]),
    "r2-lambda-argument": (_lines(_IMP_FN, "f = lambda resolve_chat: resolve_chat(h)",
                                  "def ask():", "    rc = resolve_chat(h)", _COMP), [
        _bound(2, "resolve_chat", "a lambda argument")]),
    "r2-class-attribute-import": (
        _lines("class G:", f"    {_IMP_MOD}", "    def ask(self):",
               "        rc = llm_route.resolve_chat(h)",
               "        return client.chat.completions.create(model=rc.model)"), [
            _bound(2, "llm_route", "an import inside a block or class"), _NO_ROUTE_IMPORT,
            _unrouted(5, "ask")]),
    # round 2's positives that the fail-closed rule now rejects (its in-function import
    # with both calls is a positive control, "import-inside-the-function")
    "r2-outer-import-inner-call": (
        _lines("def outer():", f"    {_IMP_MOD}", "    def inner(x):",
               "        rc = llm_route.resolve_chat(x)",
               "        return client.chat.completions.create(model=rc.model)"), [
            _no_call_in(_MOD, "outer"), _unrouted(5, "inner", _MOD)]),
    # The in-function import still binds only for that function's own calls
    "route-imported-and-called-in-one-function-completion-in-another": (
        _lines("def _request(h):", f"    from {_ROUTE_PACKAGE} import llm_client, llm_route",
               "    return llm_route.resolve_chat(h)", "def grade(m):", "    rc = _request(h)",
               _COMP), [_unrouted(6, "grade", _MOD)]),
    "imported-with-the-completion-route-call-elsewhere": (
        _lines("def ask(m):", f"    {_IMP_FN}", "    rc = make(h)", _COMP, "def other():",
               "    return resolve_chat(h)"), [_no_call_in(_FN, "ask"), _unrouted(4, "ask", _FN)]),
    "in-function-import-in-a-nested-class": (
        _lines("def ask(m):", "    class Holder:", f"        {_IMP_FN}", "    rc = resolve_chat(h)",
               _COMP), [
            _bound(3, "resolve_chat", "an import inside a block or class"), _NO_ROUTE_IMPORT,
            _unrouted(5, "ask")]),
    "in-function-import-in-a-nested-function": (
        _lines("def ask(m):", "    def load():", f"        {_IMP_FN}", "    rc = resolve_chat(h)",
               _COMP), [
            _no_call_in(_FN, "load"), _unrouted(5, "ask", _FN)]),
    "module-and-in-function-imports-both": (
        _lines(_IMP_FN, "def ask(m):", f"    {_IMP_FN}", "    rc = resolve_chat(h)", _COMP), [
            "line 3: a second route import (resolve_chat)"]),
    "in-function-alias": (
        _lines("def ask(m):", f"    from {_ROUTE_PACKAGE} import llm_route as llm_route",
               "    rc = llm_route.resolve_chat(h)", _COMP), [
            _bound(2, "llm_route", "an alias"), _NO_ROUTE_IMPORT, _unrouted(4, "ask")]),
    "r2-a-second-plain-import-shares-the-root": (
        _lines(f"import {_ROUTE_PACKAGE}.llm_client", _IMP_PKG, "def ask():",
               f"    rc = {_PKG}(h)", _COMP), [
            _bound(1, "genie_space_optimizer", "another import")]),
    "r2-a-parameter-elsewhere": (
        _lines(_IMP_MOD, "def other(llm_route):", "    return llm_route", "def ask():",
               "    rc = llm_route.resolve_chat(h)", _COMP), [
            _bound(2, "llm_route", "a parameter")]),
    # round 3: comprehensions, and defaults and decorators outside the body
    "r3-comprehension-target": (
        _lines(_IMP_FN, "def ask(xs):", "    rc = resolve_chat(h)",
               "    fs = [resolve_chat for resolve_chat in xs]", _COMP), [
            _bound(4, "resolve_chat", "a comprehension target")]),
    "r3-route-call-in-a-default": (_lines(_IMP_FN, "def ask(rc=resolve_chat(h)):", _COMP), [
        _no_call(_FN), _unrouted(3, "ask", _FN)]),
    "r3-route-call-in-a-decorator": (_lines(_IMP_FN, "@resolve_chat(h)", "def ask():", _COMP), [
        _no_call(_FN), _unrouted(4, "ask", _FN)]),
    "r3-route-call-and-completion-in-a-lambda": (
        _lines(_IMP_FN, "f = lambda: client.chat.completions.create(model=resolve_chat(h).model)"), [
            _no_call(_FN), _outside(2)]),
    "r3-class-body": (_lines(_IMP_FN, "class G:", "    rc = resolve_chat(h)",
                             "    out = client.chat.completions.create(model=rc.model)"), [
        _no_call(_FN), _outside(4)]),
    # the fail-closed rule's own cases
    "global-declaration": (_lines(_IMP_FN, "def ask():", "    global resolve_chat",
                                  "    rc = resolve_chat(h)", _COMP), [
        _bound(3, "resolve_chat", "a global declaration")]),
    "nonlocal-declaration": (
        _lines(_IMP_FN, "def outer():", "    resolve_chat = 1", "    def ask():",
               "        nonlocal resolve_chat", "        rc = resolve_chat(h)",
               "        return client.chat.completions.create(model=rc.model)"), [
            _bound(3, "resolve_chat", "an assignment"),
            _bound(5, "resolve_chat", "a nonlocal declaration")]),
    "walrus": (_lines(_IMP_FN, "def ask():", "    if (resolve_chat := None):", "        pass",
                      "    rc = resolve_chat(h)", _COMP), [_bound(3, "resolve_chat", "an assignment")]),
    "match-capture": (_lines(_IMP_FN, "def ask(x):", "    match x:", "        case resolve_chat:",
                             "            pass", "    rc = resolve_chat(h)", _COMP), [
        _bound(4, "resolve_chat", "a match capture")]),
    "alias-of-the-same-name": (
        _lines(f"from {_ROUTE_PACKAGE} import llm_route as llm_route", "def ask():",
               "    rc = llm_route.resolve_chat(h)", _COMP), [
            _bound(1, "llm_route", "an alias"), _NO_ROUTE_IMPORT, _unrouted(4, "ask")]),
    "a-look-alike-module-exporting-resolve_chat": (
        _lines(f"from {_ROUTE_PACKAGE}.llm_routes import resolve_chat", "def ask():",
               "    rc = resolve_chat(h)", _COMP), [
            _bound(1, "resolve_chat", "another import"), _NO_ROUTE_IMPORT, _unrouted(4, "ask")]),
    "alias-of-the-function": (
        _lines(f"from {_ROUTE_MODULE} import resolve_chat as rc_of", "def ask():",
               "    rc = rc_of(h)", _COMP), [_NO_ROUTE_IMPORT, _unrouted(4, "ask")]),
    "alias-of-the-module": (
        _lines(f"import {_ROUTE_MODULE} as lr", "def ask():", "    rc = lr.resolve_chat(h)", _COMP), [
            _NO_ROUTE_IMPORT, _unrouted(4, "ask")]),
    "a-second-route-import": (_lines(_IMP_FN, _IMP_MOD, "def ask():", "    rc = resolve_chat(h)", _COMP), [
        "line 2: a second route import (llm_route)"]),
    "the-route-import-twice": (_lines(_IMP_FN, _IMP_FN, "def ask():", "    rc = resolve_chat(h)", _COMP), [
        "line 2: a second route import (resolve_chat)"]),
    "a-conditional-import": (
        _lines("if True:", f"    {_IMP_FN}", "def ask():", "    rc = resolve_chat(h)", _COMP), [
            _bound(2, "resolve_chat", "an import inside a block or class"), _NO_ROUTE_IMPORT,
            _unrouted(5, "ask")]),
    "route-call-and-completion-in-different-functions": (
        _lines(_IMP_MOD, "def _request(h):", "    return llm_route.resolve_chat(h)",
               "def grade(m):", "    rc = _request(h)", _COMP), [_unrouted(6, "grade", _MOD)]),
    "completion-in-a-nested-function": (
        _lines(_IMP_FN, "def ask():", "    rc = resolve_chat(h)", "    def send():",
               "        return client.chat.completions.create(model=rc.model)",
               "    return send()"), [_unrouted(5, "send", _FN)]),
    # round 4's five residual probes
    "r4-star-import-after-the-route-import": (
        _lines(_IMP_FN, "from unrelated_routes import *", "def ask(m):", "    rc = resolve_chat(h)",
               _COMP), ["line 2: a star import (from unrelated_routes import *)"]),
    "r4-del-of-the-route-name": (
        _lines(_IMP_FN, "del resolve_chat", "def ask(m):", "    rc = resolve_chat(h)", _COMP), [
            "line 2: del resolve_chat"]),
    "r4-replace-the-route-attribute": (
        _lines(_IMP_MOD, "llm_route.resolve_chat = replacement", "def ask(m):",
               "    rc = llm_route.resolve_chat(h)", _COMP), [
            "line 2: llm_route.resolve_chat is assigned"]),
    "r4-computed-receiver-in-a-second-function": (
        _lines(_IMP_FN, "def ask(m):", "    rc = resolve_chat(h)", "    return rc", "def send(m):",
               "    return make_client().chat.completions.create(model='x', messages=m)"), [
            _unrouted(6, "send", _FN)]),
    "r4-subscript-receiver-in-a-nested-function": (
        _lines(_IMP_FN, "def ask(m):", "    rc = resolve_chat(h)", "    def send():",
               "        return clients[0].chat.completions.create(model=rc.model, messages=m)",
               "    return send()"), [_unrouted(5, "send", _FN)]),
    # the same rules, generally: star imports, del and mutation of a protected name
    "a-star-import-of-the-route-module": (
        _lines(f"from {_ROUTE_MODULE} import *", "def ask(m):", "    rc = resolve_chat(h)", _COMP), [
            f"line 1: a star import (from {_ROUTE_MODULE} import *)", _NO_ROUTE_IMPORT,
            _unrouted(4, "ask")]),
    "a-relative-star-import": (
        _lines(_IMP_FN, "from . import *", "def ask(m):", "    rc = resolve_chat(h)", _COMP), [
            "line 2: a star import (from . import *)"]),
    "del-of-a-route-attribute": (
        _lines(_IMP_MOD, "def ask(m):", "    rc = llm_route.resolve_chat(h)",
               "    del llm_route.resolve_chat", _COMP), ["line 4: del llm_route.resolve_chat"]),
    "an-augmented-assignment-to-a-route-attribute": (
        _lines(_IMP_MOD, "def ask(m):", "    rc = llm_route.resolve_chat(h)",
               "    llm_route.resolve_chat += fake", _COMP), [
            "line 4: llm_route.resolve_chat is assigned"]),
    "an-annotated-assignment-to-a-route-attribute": (
        _lines(_IMP_MOD, "llm_route.resolve_chat: object = fake", "def ask(m):",
               "    rc = llm_route.resolve_chat(h)", _COMP), [
            "line 2: llm_route.resolve_chat is assigned"]),
    "a-route-attribute-in-a-tuple-target": (
        _lines(_IMP_MOD, "(llm_route.resolve_chat, x) = (fake, 1)", "def ask(m):",
               "    rc = llm_route.resolve_chat(h)", _COMP), [
            "line 2: llm_route.resolve_chat is assigned"]),
    "a-route-attribute-as-a-loop-target": (
        _lines(_IMP_MOD, "for llm_route.resolve_chat in fakes:", "    pass", "def ask(m):",
               "    rc = llm_route.resolve_chat(h)", _COMP), [
            "line 2: llm_route.resolve_chat is assigned"]),
    "setattr-on-the-route-module": (
        _lines(_IMP_MOD, "setattr(llm_route, 'resolve_chat', fake)", "def ask(m):",
               "    rc = llm_route.resolve_chat(h)", _COMP), [
            "line 2: setattr() on a protected route name"]),
    "the-route-name-through-globals": (
        _lines(_IMP_FN, "globals()['resolve_chat'] = fake", "def ask(m):", "    rc = resolve_chat(h)",
               _COMP), ["line 2: globals()['resolve_chat'] is assigned"]),
    "the-route-module-through-sys-modules": (
        _lines(_IMP_MOD, "import sys", f"sys.modules['{_ROUTE_MODULE}'].resolve_chat = fake",
               "def ask(m):", "    rc = llm_route.resolve_chat(h)", _COMP), [
            f"line 3: sys.modules['{_ROUTE_MODULE}'].resolve_chat is assigned"]),
    "the-route-name-through-the-module-dict": (
        _lines(_IMP_MOD, "llm_route.__dict__['resolve_chat'] = fake", "def ask(m):",
               "    rc = llm_route.resolve_chat(h)", _COMP), [
            "line 2: llm_route.__dict__['resolve_chat'] is assigned"]),
}


# Every completion shape the guard recognises (_completion), each through the production
# entry point _violations, for both routed files: one positive (in the function that makes
# the route call) and one negative (in another function). Rows: (the completion lines,
# indented one level, with `rc` in scope; the shape the problem names).
_SHAPE_ROWS = {
    "chat-completions-call": (
        ["    return client.chat.completions.create(model=rc.model, messages=m)"],
        "chat.completions.create"),
    "legacy-completions-call": (
        ["    return client.completions.create(model=rc.model, prompt=m)"], "completions.create"),
    "computed-receiver": (
        ["    return make_client(rc).chat.completions.create(model=rc.model)"],
        "chat.completions.create"),
    "subscript-receiver": (
        ["    return clients[0].chat.completions.create(model=rc.model)"], "chat.completions.create"),
    "bare-reference": (
        ["    send = client.chat.completions.create", "    return send(model=rc.model)"],
        "chat.completions.create"),
    "getattr-create": (
        ["    return getattr(client.chat.completions, 'create')(model=rc.model)"],
        "completions.create"),
    "multi-line-chain": (
        ["    return (client", "            .chat", "            .completions",
         "            .create(model=rc.model))"], "chat.completions.create"),
}
_ROUTED_FILES = (_G1E_AI_GRADER, _DECISION)


@pytest.mark.parametrize("rel", _ROUTED_FILES)
@pytest.mark.parametrize("row", list(_SHAPE_ROWS), ids=list(_SHAPE_ROWS))
def test_wi_m2_27_each_completion_shape_in_the_routing_function_passes(rel, row):
    body, _ = _SHAPE_ROWS[row]
    src = _lines(_IMP_FN, "def ask(m):", "    rc = resolve_chat(h)", *body)
    assert _violations([(rel, src)]) == []
    if rel == _G1E_AI_GRADER:  # the grader's own check sees the completion in the tree
        assert _route_problems(rel, src) == []


@pytest.mark.parametrize("rel", _ROUTED_FILES)
@pytest.mark.parametrize("row", list(_SHAPE_ROWS), ids=list(_SHAPE_ROWS))
def test_wi_m2_27_each_completion_shape_in_another_function_fails(rel, row):
    body, shape = _SHAPE_ROWS[row]
    src = _lines(_IMP_FN, "def ask(m):", "    rc = resolve_chat(h)", "    return rc",
                 "def send(m, rc):", *body)
    assert _violations([(rel, src)]) == [
        f"{rel}: line 6: {shape}( in send(), which doesn't call resolve_chat( itself"]


@pytest.mark.parametrize("rel", _ROUTED_FILES)
@pytest.mark.parametrize("row", list(_SHAPE_ROWS), ids=list(_SHAPE_ROWS))
def test_wi_m2_27_each_completion_shape_at_module_level_fails(rel, row):
    body, shape = _SHAPE_ROWS[row]
    module_level = [line.removeprefix("    ").replace("return ", "out = ", 1) for line in body]
    src = _lines(_IMP_FN, "def ask(m):", "    rc = resolve_chat(h)", "    return rc", *module_level)
    assert _violations([(rel, src)]) == [f"{rel}: line 5: {shape}( outside a function body"]


@pytest.mark.parametrize("rel", _ROUTED_FILES)
def test_wi_m2_27_a_routed_file_that_doesnt_parse_fails_closed(rel):
    src = _lines("def ask(m:", "    pass")  # no text shape at all: nothing to pre-filter on
    assert _violations([(rel, src)]) == [f"{rel}: doesn't parse"]


def test_wi_m2_27_every_recognised_shape_has_a_row():
    """The matrix covers each kind _completion knows: a .chat.completions.create chain, a
    .completions.create chain, the getattr form; called, referenced, any receiver, wrapped."""
    found = {}
    for row, (body, _) in _SHAPE_ROWS.items():
        src = _lines(_IMP_FN, "def ask(m):", "    rc = resolve_chat(h)", *body)
        found[row] = [shape for _, shape in _completions_in(src)]
    assert found == {row: [shape] for row, (_, shape) in _SHAPE_ROWS.items()}


@pytest.mark.parametrize(("src", "problems"), list(_NEGATIVE.values()), ids=list(_NEGATIVE))
def test_wi_m2_27_the_route_rule_fails_closed(src, problems):
    assert _route_rule(src) == problems
    for rel in (_G1E_AI_GRADER, _DECISION):  # the production entry point, both routed files
        assert _violations([(rel, src)]) == [f"{rel}: {p}" for p in problems], rel
    # each holds a completion, so the grader's own check passes unless it can't parse
    assert _route_problems(_G1E_AI_GRADER, src) == (
        [f"{_G1E_AI_GRADER} doesn't parse"] if problems == ["doesn't parse"] else [])


def test_wi_m2_27_an_ai_grader_with_no_completion_fails():
    src = _lines("def ask():", "    return None")
    assert _route_problems(_G1E_AI_GRADER, src) == [
        f"scanner sees no completion call in {_G1E_AI_GRADER}"]
    assert _violations([(_G1E_AI_GRADER, src), (_DECISION, src)]) == []  # nothing to route


@pytest.mark.parametrize("extra", [
    _SERVING_URL, _GATEWAY_ROUTE, "client = OpenAI(base_url=x)\n",
    "w.serving_endpoints.query(name, messages)\n", f"URL = {_GATEWAY_URL}\n",
    'URL = "/api/2.0/mcp/genie/x"\n'])
def test_wi_m2_27_the_ai_grader_may_hold_no_other_call_shape(extra):
    assert _violations([(_G1E_AI_GRADER, _PLAIN_GRADER + extra)])


@pytest.mark.parametrize("shape", [_SERVING_URL, _GATEWAY_ROUTE, "client = OpenAI(base_url=x)\n"])
@pytest.mark.parametrize("form", list(_PLAIN), ids=list(_PLAIN))
def test_wi_m2_27_decision_may_hold_the_llm_shapes_beside_a_plain_route(form, shape):
    assert _violations([(_DECISION, _PLAIN[form] + shape)]) == []


@pytest.mark.parametrize(("helper", "extra"), [
    ("", []),
    (f"from {_ROUTE_PACKAGE}.leakage import x\n", []),
    (f"# {_IMP_FN}\n", []),
    (f"from {_ROUTE_PACKAGE}.llm_routes import x\n", []),
    (f"from {_ROUTE_PACKAGE}.llm_client_x import x\n", []),
    (f"from {_ROUTE_PACKAGE} import leakage\n", []),
    (f"from {_ROUTE_PACKAGE} import llm_routes\n", []),
    (f"from {_ROUTE_PACKAGE} import llm_route_old, x\n", []),
    (f'NAME = "{_ROUTE_MODULE}"\n', []),
    (f"import {_ROUTE_MODULE}_old\n", [_bound(1, "genie_space_optimizer", "another import")]),
    ("from genie_space_optimizer.optimization_x import llm_route\n",
     [_bound(1, "llm_route", "another import")]),
])
def test_wi_m2_27_decision_with_a_shape_and_no_route_import_fails(helper, extra):
    assert _violations([(_DECISION, helper + _SERVING_URL)]) == [
        f"{_DECISION}: {p}" for p in [*extra, _NO_ROUTE_IMPORT]]


@pytest.mark.parametrize("rel", [
    f"{_G1E}/scorers/facts.py", f"{_G1E}/scorers/ai_helpers.py", f"{_G1E}/scorers/sub/ai.py",
    f"{_G1E}/recommend/draft.py", f"{_G1E}/scorers/ai.py.bak"])
def test_wi_m2_27_the_completion_call_elsewhere_still_fails(rel):
    # the text shape, and the same call found in the syntax tree (line 6)
    assert _violations([(rel, _PLAIN_GRADER)]) == [
        f"{rel}: 'chat.completions.create('",
        f"{rel}: line 6: chat.completions.create( outside a routed file"]


# ──, G1 (qa's request): the named completion forms in any other file ──

# The four forms "Guard scope" names for the route guard, as qa planted them: a
# function appended to a non-routed engine file. (source lines, the shape reported, the
# line it's on). Only the call-with-paren form has a text shape, and none of these do.
_G1_FORMS = {
    "bare-reference-passed-as-a-value": (
        ["def _qa_plant(client, retry):",
         "    return retry(client.chat.completions.create, model='m')"],
        "chat.completions.create", 2),
    "getattr-with-a-literal-name": (
        ["def _qa_plant(client):",
         "    return getattr(client.chat.completions, 'create')(model='m')"],
        "completions.create", 2),
    "legacy-completions-create": (
        ["def _qa_plant(client):", "    return client.completions.create(model='m', prompt='p')"],
        "completions.create", 2),
    "chain-split-over-lines": (
        ["def _qa_plant(client):", "    return (client", "            .chat",
         "            .completions", "            .create(model='m'))"],
        "chat.completions.create", 2),
}
_UNROUTED_ENGINE = (f"{_G1E}/scorers/exact.py", f"{_G1E}/recommend/draft.py",
                    f"{_G1E}/report/scorecard.py", f"{_G1E}/pipeline.py",
                    "backend/routers/genie_one_eval.py")


@pytest.mark.parametrize("rel", _UNROUTED_ENGINE)
@pytest.mark.parametrize("form", list(_G1_FORMS), ids=list(_G1_FORMS))
def test_wi_m2_27_each_named_form_in_a_non_routed_file_fails(rel, form):
    body, shape, line = _G1_FORMS[form]
    src = _lines(*body)
    assert not any(s in src for s in _SHAPES)  # no text shape: only the syntax tree sees it
    assert _violations([(rel, src)]) == [f"{rel}: line {line}: {shape}( outside a routed file"]


@pytest.mark.parametrize("form", list(_G1_FORMS), ids=list(_G1_FORMS))
def test_wi_m2_27_each_named_form_appended_to_the_real_exact_py_fails(form):
    """qa's own repro: the form appended to the real scorers/exact.py, through the
    whole-tree entry point with every other real file beside it."""
    rel = f"{_G1E}/scorers/exact.py"
    body, shape, line = _G1_FORMS[form]
    real = dict(_sources())
    assert _violations(real.items()) == []  # control: the real tree is clean
    base = real[rel].rstrip("\n") + "\n\n\n"
    planted = base + _lines(*body)
    real[rel] = planted
    at = base.count("\n") + line
    assert _violations(real.items()) == [f"{rel}: line {at}: {shape}( outside a routed file"]


@pytest.mark.parametrize("form", list(_G1_FORMS), ids=list(_G1_FORMS))
def test_wi_m2_27_each_named_form_in_the_routing_function_passes(form):
    """The positive: inside a routed file, in the function that makes the route call."""
    body, _, _ = _G1_FORMS[form]
    calls = [row.replace("def _qa_plant(client, retry):", "def ask(client, retry):")
             .replace("def _qa_plant(client):", "def ask(client):") for row in body]
    src = _lines(_IMP_FN, calls[0], "    rc = resolve_chat(h)", *calls[1:])
    assert _violations([(_G1E_AI_GRADER, src), (_DECISION, src)]) == []


@pytest.mark.parametrize("rel", [f"{_GSO_OPT}/llm_client.py", f"{_GSO_OPT}/optimizer_utils.py"])
@pytest.mark.parametrize("form", list(_G1_FORMS), ids=list(_G1_FORMS))
def test_wi_m2_27_the_files_allowed_the_completion_may_hold_any_form(rel, form):
    body, _, _ = _G1_FORMS[form]
    assert _violations([(rel, _lines(*body))]) == []


@pytest.mark.parametrize("rel", [f"{_GSO_OPT}/leakage.py", f"{_GSO_OPT}/llm_route.py",
                                 _G1E_MCP_TARGET])
def test_wi_m2_27_an_allowance_without_the_completion_doesnt_grant_it(rel):
    body, shape, line = _G1_FORMS["legacy-completions-create"]
    assert _violations([(rel, _lines(*body))]) == [
        f"{rel}: line {line}: {shape}( outside a routed file"]


def test_wi_m2_27_a_non_routed_file_that_doesnt_parse_fails_closed():
    rel = f"{_G1E}/scorers/exact.py"
    assert _violations([(rel, "def broken(:\n")]) == [f"{rel}: doesn't parse"]


def test_wi_m2_27_the_guard_states_its_scope():
    import backend.tests.test_llm_route_contract as guard

    doc = " ".join(guard.__doc__.split())
    assert "lint against accidental drift" in doc
    assert "Any other deliberate reflection, beyond the named forms" in doc
    assert "out of scope" in doc and "code review owns it" in doc


def test_wi_m2_27_the_ai_grader_may_be_absent_only_until_it_lands(monkeypatch, tmp_path):
    import backend.tests.test_llm_route_contract as guard

    monkeypatch.setattr(guard, "_REPO_ROOT", tmp_path)
    assert guard._not_landed(_G1E_AI_GRADER)
    (tmp_path / _G1E_AI_GRADER).parent.mkdir(parents=True)
    (tmp_path / _G1E_AI_GRADER).write_text(_PLAIN_GRADER, encoding="utf-8")
    assert not guard._not_landed(_G1E_AI_GRADER)
    assert not guard._not_landed(f"{_G1E}/scorers/facts.py")


def test_wi_m2_27_genie_one_mcp_path_still_fails_in_the_decision_scorer():
    src = _PLAIN_GRADER + f"URL = {_GATEWAY_URL}\n"
    assert _violations([(_DECISION, src)]) == [f"{_DECISION}: '/ai-gateway/mcp-services/'"]


def test_wi_m2_27_deprecated_genie_mcp_path_fails_in_the_decision_scorer():
    assert _violations([(_DECISION, _PLAIN_GRADER + 'URL = "/api/2.0/mcp/genie/x"\n')]) == [
        f"{_DECISION}: '/api/2.0/mcp/genie'"]


def test_wi_m2_27_the_decision_scorer_may_have_no_call_shape():
    """decision.py lands and may call SQL ai_decide: no raw shape, or no file, passes.
    The AI grader is an _ALLOWED entry, not this allowance."""
    for rel in _MAY_CALL:
        assert _violations([(rel, "from mlflow.genai.judges import is_grounded\n")]) == []
    assert set(_MAY_CALL) == {f"{_G1E}/scorers/decision.py"}
    assert not set(_MAY_CALL) & set(_ALLOWED)


def test_wi_m3_06_the_route_allowlist_names_simulate_as_a_seam_only_directory():
    """The scripted conversation's package holds no call shape. A shape in any file under it is
    refused, and the package's real files pass."""
    simulate_dir = "packages/genie-one-eval/src/genie_one_eval/simulate"
    assert f"{simulate_dir}/" in _SEAM_ONLY
    assert not any(rel.startswith(f"{simulate_dir}/") for rel in (*_ALLOWED, *_MAY_CALL))
    assert _violations([(f"{simulate_dir}/a_module.py", "client = OpenAI(api_key='x')\n")])
    assert _violations([(f"{simulate_dir}/a_module.py", "value = 1\n")]) == []
    files = sorted((_REPO_ROOT / simulate_dir).glob("*.py"))
    assert files, "the simulate package exists"
    assert _violations([(f"{simulate_dir}/{f.name}", f.read_text()) for f in files]) == []


def test_wi_m1_09_scan_covers_the_engine_and_the_genie_one_eval_backend():
    scanned = {rel for rel, _ in _sources()}
    assert any(rel.startswith(f"{_G1E}/") for rel in scanned)
    assert "backend/routers/genie_one_eval.py" in scanned
    assert "backend/services/genie_one_eval_grants.py" in scanned
    assert not any("/tests/" in rel for rel in scanned)
