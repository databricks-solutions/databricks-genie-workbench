"""The MLflow call allowlist and the Auto-Optimize import allowlist.

The allowlist is MLflow practices §11, row by row. The guard walks every module under
``src/genie_one_eval/`` and fails closed. mlflow may be imported only plainly and
used only directly; any alias, rebinding, dynamic import, getattr, or other escaping form is a
violation in itself, and each direct use must be in that module's rows (rules at
``module_violations``). ``mlflow.genai.load_prompt`` and ``register_prompt`` are allowed only in
``scorers/prompts/registry.py`` (mlflow_conventions 1.9).

Scope: this is a lint against accidental drift, the ordinary
ways code comes to call MLflow where it shouldn't. Deliberate reflection, code written to get past
the guard, is out of scope: Python can always reach a module through some object graph, so no
static guard can prove it doesn't. Review catches that. The guard still refuses the reflection
entry points five review rounds named (importlib, builtins, getattr and friends, dunders,
``sys.modules``, ``string.Formatter``, format fields and match patterns reaching dunders, and
``__getattr__`` / ``__getattribute__`` definitions), so none of them is an accident waiting to happen.
"""

import ast
import inspect
import re
import subprocess
import sys
from pathlib import Path

import pytest

import genie_one_eval

from . import guardkit
from .test_wi_m1_09_layering import ALLOWED_GSO_IMPORTS, ENGINE, ENGINE_SRC, GSO, GSO_SRC, REPO, _plant, forbidden_imports

# The rows come from the contract and nowhere else. The allowlist is in package/mlflow_conventions.yaml
# (path prefix under genie_one_eval/
# -> names relative to `mlflow.`), `no_mlflow` and `forbidden_everywhere`. A name ending in ".*"
# allows everything under it; a module gets the union of the rows whose prefix it starts with;
# every module no row names may call no MLflow at all.
#
# Fail closed: a contract file that is missing, unreadable or below 1.2 (no `allowlist` block)
# gives no rows at all, so every MLflow use in the engine is refused and the guard goes red. It
# never falls back to a copy (test_wi_m2_34_the_contract_is_the_only_source_of_the_rows).
CONVENTIONS = REPO / "contracts" / "package" / "mlflow_conventions.yaml"
MIN_CONVENTIONS = (1, 2)  # the first version with the allowlist block


def _conventions():
    """The conventions document when it is readable and at least MIN_CONVENTIONS, else None."""
    from .contract_yaml import load_yaml

    try:
        doc = load_yaml(CONVENTIONS)
        version = tuple(int(p) for p in str(doc["version"]).split("."))
    except Exception:  # missing, unreadable, no version, a version that isn't dotted integers
        return None
    return doc if version >= MIN_CONVENTIONS else None


def _contract_rows(doc) -> tuple[tuple[tuple[str, frozenset[str]], ...], tuple[str, ...], tuple[str, ...]]:
    """The contract's rows, or none at all when there is no usable contract (fail closed)."""
    if doc is None:
        return (), (), ()
    rows = tuple((prefix, frozenset(f"mlflow.{n}" for n in names)) for prefix, names in doc["allowlist"].items())
    return rows, tuple(f"mlflow.{n}" for n in doc["forbidden_everywhere"]), tuple(doc["no_mlflow"])


CONVENTIONS_DOC = _conventions()
ALLOWLIST, FORBIDDEN_EVERYWHERE, NO_MLFLOW = _contract_rows(CONVENTIONS_DOC)


def allowed_for(rel: str) -> frozenset[str]:
    names: set[str] = set()
    for prefix, row in ALLOWLIST:
        if rel == prefix or (prefix.endswith("/") and rel.startswith(prefix)):
            names |= row
    return frozenset(names)


def _permitted(name: str, allowed: frozenset[str]) -> bool:
    if any(name == f or name.startswith(f + ".") for f in FORBIDDEN_EVERYWHERE):
        return False
    for a in allowed:
        if a.endswith(".*"):
            if name == a[:-2] or name.startswith(a[:-1]):
                return True
        elif name == a or a.startswith(name + "."):  # a parent module on the way to an allowed name
            return True
    return False


def _dotted(node: ast.AST) -> list[str] | None:
    parts = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if isinstance(node, ast.Name):
        return [node.id, *reversed(parts)]
    return None


def _is_mlflow(name: str | None) -> bool:
    return bool(name) and (name == "mlflow" or name.startswith("mlflow."))


# The guard fails closed. It follows no alias, and it doesn't trust
# reflection. One pass over the module, no fixed point:
#   - mlflow is imported only plainly: `import mlflow`, `import mlflow.<sub>`, or
#     `from mlflow… import <name>` where <name> isn't a module. Any `as`, `import *`, or a
#     from-import of a module is a violation;
#   - an mlflow-bound name is only called, used as a decorator or an annotation, or read as one of
#     the constants PERMITTED_CONSTANTS lists for its module. Every other use is a violation:
#     assigned, passed, returned, collected, subscripted;
#   - rebinding an mlflow-bound name anywhere is a violation (assignment, parameter, loop or
#     `with` target, def, class, another import, global or nonlocal);
#   - reflection is a violation in every module, mlflow or not: the names in BANNED_NAMES
#     (importlib, builtins, __import__, getattr, setattr, vars, globals, eval, exec, compile, ...),
#     any import of importlib or builtins, and any dunder attribute (__globals__, __dict__,
#     __class__, ...) or dunder name. The exceptions are the exact shapes NON_MLFLOW_ALLOW names
#     for a module, each with its reason;
#   - the round-5 entry points are refused too: the module registry (`sys.modules`,
#     however sys is reached, and `from sys import modules`), `string.Formatter` (it resolves
#     attribute paths from a field string), a format field that reaches a dunder ("{0.__globals__}"),
#     a match pattern on a dunder attribute or key, and a `__getattr__` / `__getattribute__`
#     definition, except the package's own lazy exports (NON_MLFLOW_ALLOW "lazy_exports");
#   - each direct mlflow use must be in its module's allowlist row; outside the allowlist, any
#     mlflow import or use is a violation.
# The reflection rule itself is the shared guard kit (tests/unit/guardkit.py,
# reflection_findings): one implementation for every guard. This file
# keeps only its data: the exact dunder shapes NON_MLFLOW_ALLOW grants each module.

# Dunder uses the engine needs, by module and exact shape; nothing else is exempt.
#   type_name: `type(<expr>).__name__`, an error's class name for messages that must carry no
#              raw text (databricks-python-sdk-notes);
#   super_init: `super.__init__`, an exception class passing its message up;
#   version: the name `__version__`, the package version for the MCP client info and User-Agent;
#   export: assigning `__all__`, a package's public names;
#   lazy_exports: the package's module-level `def __getattr__(name)` (PEP 562), so
#              `import genie_one_eval` stays light and targets/ can read __version__ without an
#              import cycle. Exactly `if name == "<literal>": from genie_one_eval.<module> import
#              <Name>; return <Name>`, repeated, then `raise AttributeError(name)`; nothing else.
NON_MLFLOW_ALLOW: dict[str, frozenset[str]] = {
    "__init__.py": frozenset({"version", "export", "lazy_exports"}),
    "contracts/__init__.py": frozenset({"export"}),
    "contracts/question_set.py": frozenset({"super_init"}),
    "pipeline.py": frozenset({"type_name"}),
    "report/__init__.py": frozenset({"export"}),
    "scorers/__init__.py": frozenset({"export"}),
    "scorers/ai.py": frozenset({"type_name"}),
    "scorers/context.py": frozenset({"super_init"}),
    "scorers/run.py": frozenset({"type_name"}),  # "grade.evaluate: <Class>", no raw text
    "store/__init__.py": frozenset({"export"}),
    "store/sql.py": frozenset({"type_name", "super_init"}),
    "targets/__init__.py": frozenset({"export"}),
    "targets/genie_one_mcp.py": frozenset({"super_init", "version"}),
}

# mlflow constants a module may read as values, by module prefix: exact names, nothing inferred.
# SpanType members label the spans in the trace tree (tracing/). No
# engine module reads them yet; tracing/build.py will.
PERMITTED_CONSTANTS: dict[str, frozenset[str]] = {
    "tracing/": frozenset({
        "mlflow.entities.SpanType.CHAIN", "mlflow.entities.SpanType.TOOL",
        "mlflow.entities.SpanType.RETRIEVER", "mlflow.entities.SpanType.AGENT",
        "mlflow.entities.SpanType.CHAT_MODEL",  # 1.29: Genie One's turn, carrying mlflow.chat.tools
    }),
}


def _constants_for(rel: str) -> frozenset[str]:
    names: set[str] = set()
    for prefix, row in PERMITTED_CONSTANTS.items():
        if rel == prefix or (prefix.endswith("/") and rel.startswith(prefix)):
            names |= row
    return frozenset(names)


def _is_module(dotted: str) -> bool | None:
    """True for a module, False for anything else, None when it doesn't resolve."""
    try:
        return inspect.ismodule(resolve(dotted))
    except (ImportError, AttributeError):
        return None


def _bound_targets(node: ast.AST) -> list[tuple[str, ast.AST]]:
    """(name, node) for every name a node binds: assignment and deletion targets, parameters, defs
    and classes, import aliases, loop, with and except targets, global and nonlocal."""
    if isinstance(node, ast.Name) and isinstance(node.ctx, (ast.Store, ast.Del)):
        return [(node.id, node)]
    if isinstance(node, ast.arg):
        return [(node.arg, node)]
    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
        return [(node.name, node)]
    if isinstance(node, (ast.Global, ast.Nonlocal)):
        return [(n, node) for n in node.names]
    if isinstance(node, ast.ExceptHandler) and node.name:
        return [(node.name, node)]
    return []


def module_violations(rel: str, source: str) -> list[str]:
    """Every violation in one module, as ``<rel>:<line>: <what>``. One bounded pass; fails closed."""
    tree = ast.parse(source)
    allowed = allowed_for(rel)
    constants = _constants_for(rel)
    shapes = NON_MLFLOW_ALLOW.get(rel, frozenset())
    out: list[str] = []

    def bad(node: ast.AST, what: str) -> None:
        out.append(f"{rel}:{getattr(node, 'lineno', 0)}: {what}")

    bound: dict[str, str] = {}  # an mlflow-bound name -> the mlflow name it stands for
    imports: list[ast.AST] = []  # the import statements that bind mlflow names, not rebindings
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for a in node.names:
                if _is_mlflow(a.name):
                    imports.append(node)
                    if a.asname:
                        bad(node, f"aliased mlflow import: {a.name} as {a.asname}")
                    else:
                        bound["mlflow"] = "mlflow"
                        if not allowed:
                            bad(node, f"mlflow import in a module with no allowlist row: {a.name}")
        elif isinstance(node, ast.ImportFrom) and not node.level:
            if _is_mlflow(node.module):
                imports.append(node)
                for a in node.names:
                    full = f"{node.module}.{a.name}"
                    if a.name == "*":
                        bad(node, f"star import from {node.module}")
                    elif a.asname:
                        bad(node, f"aliased mlflow import: {full} as {a.asname}")
                    elif _is_module(full) is not False:
                        bad(node, f"from-import of a module (or unresolvable): {full}; use import {full}")
                    else:
                        bound[a.name] = full
                        if not _permitted(full, allowed):
                            bad(node, full)

    parents = {child: parent for parent in ast.walk(tree) for child in ast.iter_child_nodes(parent)}
    for node in ast.walk(tree):
        for name, at in _bound_targets(node):
            if name in bound:
                bad(at, f"rebinding of the mlflow name {name!r}")
        if isinstance(node, (ast.Import, ast.ImportFrom)) and node not in imports:
            for a in node.names:
                name = a.asname or a.name.split(".")[0]
                if name in bound:
                    bad(node, f"rebinding of the mlflow name {name!r} by another import")
        if not isinstance(node, (ast.Name, ast.Attribute)):
            continue
        parent = parents.get(node)
        # mlflow uses: only the longest chain over a bound name.
        if isinstance(parent, ast.Attribute) and parent.value is node:
            continue
        chain = _dotted(node)
        if not chain or chain[0] not in bound or (isinstance(node, ast.Name) and not isinstance(node.ctx, ast.Load)):
            continue
        full = ".".join([bound[chain[0]], *chain[1:]])
        called = isinstance(parent, ast.Call) and parent.func is node
        decorates = isinstance(parent, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) and node in parent.decorator_list
        annotates = (isinstance(parent, (ast.arg, ast.AnnAssign)) and parent.annotation is node) or (
            isinstance(parent, (ast.FunctionDef, ast.AsyncFunctionDef)) and parent.returns is node)
        constant = full in constants  # an exact, listed name: SpanType.CHAIN, not SpanType or a method
        if not (called or decorates or annotates or constant):
            bad(node, f"mlflow name used as a value: {'.'.join(chain)}")
        elif not (constant or _permitted(full, allowed)):
            bad(node, full)
    out += guardkit.reflection_findings(rel, tree, shapes, ENGINE)  # the shared rule (trace review r1 #3 #4)
    return sorted(set(out))


def mlflow_violations(root: Path) -> list[str]:
    """Every violation in the package under ``root``."""
    package = root / ENGINE
    hits = []
    for path in sorted(package.rglob("*.py")):
        hits += module_violations(path.relative_to(package).as_posix(), path.read_text())
    return sorted(set(hits))


# The MLflow allowlist tests


def test_wi_m2_27_the_engine_uses_mlflow_only_where_the_allowlist_says():
    assert mlflow_violations(ENGINE_SRC.parent) == []


@pytest.mark.parametrize("folder", NO_MLFLOW)
@pytest.mark.parametrize(
    "code",
    [
        "import mlflow\nmlflow.start_span('x')\n",
        "import mlflow\n",
        "from mlflow.genai import evaluate\n",
        "import mlflow.genai as g\ng.evaluate(data=[])\n",
        "import importlib\nm = importlib.import_module('mlflow.genai')\n",
    ],
)
def test_wi_m2_27_any_mlflow_use_in_a_no_mlflow_folder_fails(tmp_path, folder, code):
    root = _plant(tmp_path, f"{ENGINE}/{folder}planted.py", code)
    assert mlflow_violations(root), (folder, code)


@pytest.mark.parametrize(
    "rel, code",
    [
        ("datasets/planted.py", "import mlflow\nmlflow.genai.evaluate(data=[])\n"),  # evaluate is scorers/run.py's
        ("tracing/experiment.py", "import mlflow\nmlflow.start_run()\n"),  # the run is scorers/run.py's
        ("scorers/facts.py", "import mlflow\nmlflow.start_run()\n"),
        ("pipeline.py", "import mlflow\nmlflow.set_tags({})\n"),
        ("scorers/run.py", "from mlflow import log_metric\n"),
        ("scorers/run.py", "import mlflow\nmlflow.set_tags(t)\n"),  # tags are tracing/emit.py's (trace review r2)
        ("tracing/build.py", "import mlflow\nmlflow.start_span_no_context(name=n)\n"),  # so are spans
        ("tracing/build.py", "import mlflow\nmlflow.update_current_trace(tags=t)\n"),
        ("tracing/emit.py", "import mlflow\nmlflow.set_trace_tag(t, k, v)\n"),  # only the two calls it makes
        # mlflow_conventions 1.3: the run's input is scorers/run.py's only
        ("datasets/mlflow_uc.py", "import mlflow\nmlflow.log_input(ds, context='evaluation')\n"),
        ("datasets/planted.py", "from mlflow import log_input\n"),
        ("tracing/experiment.py", "import mlflow\nmlflow.log_input(ds)\n"),
        ("tracing/build.py", "import mlflow\nmlflow.log_input(ds, context='evaluation')\n"),
    ],
)
def test_wi_m2_27_a_call_outside_its_modules_row_fails(tmp_path, rel, code):
    assert mlflow_violations(_plant(tmp_path, f"{ENGINE}/{rel}", code))


@pytest.mark.parametrize(
    "rel, code",
    [
        ("datasets/mlflow_uc.py", "import mlflow.genai\nds = mlflow.genai.create_dataset(name='x')\nmlflow.genai.datasets.add_dataset_to_experiments('d', ['1'])\n"),
        ("tracing/experiment.py", "import mlflow\nmlflow.get_experiment_by_name('/x')\nmlflow.create_experiment('/x')\n"),
        ("scorers/run.py", "import mlflow\nwith mlflow.start_run(run_name='r') as r:\n    pass\n"),
        ("scorers/run.py", "import mlflow\nmlflow.log_input(ds, context='evaluation')\n"),  # 1.3
        ("tracing/emit.py", "import mlflow\nmlflow.set_tags(t)\nmlflow.start_span_no_context(name=n)\n"),
        ("scorers/ai.py", "from mlflow.entities import Feedback\nfrom mlflow.genai.judges import is_grounded\n"),
    ],
)
def test_wi_m2_27_calls_in_their_modules_row_pass(tmp_path, rel, code):
    assert mlflow_violations(_plant(tmp_path, f"{ENGINE}/{rel}", code)) == []


@pytest.mark.parametrize(
    "rel, code",
    [
        # Dynamic imports bound to a name are violations.
        ("datasets/planted.py", "import importlib\nm = importlib.import_module('mlflow')\nm.genai.load_prompt('prompts:/x/1')\n"),
        ("datasets/planted.py", "from importlib import import_module\nm = import_module('mlflow.genai')\nm.load_prompt('p')\n"),
        ("datasets/planted.py", "m = __import__('mlflow.genai')\nm.genai.evaluate(data=[])\n"),
        ("datasets/planted.py", "import importlib\nimportlib.import_module('mlflow.genai').evaluate(data=[])\n"),
        ("store/planted.py", "import importlib\nm = importlib.import_module('mlflow')\nn = m\nn.start_run()\n"),
        # Alias scope: one function's alias doesn't hide another scope's use of the module alias.
        ("scorers/ai.py", "import mlflow as m\n\ndef a():\n    m.set_tags({})\n\ndef b():\n    import mlflow.entities as m\n    return m.Feedback\n"),
        ("scorers/ai.py", "import mlflow as m\n\nclass C:\n    import mlflow.entities as m\n\n    def f(self):\n        return m.start_run()\n"),
    ],
)
def test_wi_m2_27_aliases_resolve_per_scope_and_through_dynamic_imports(tmp_path, rel, code):
    assert mlflow_violations(_plant(tmp_path, f"{ENGINE}/{rel}", code)), code


# Alias chains of any shape and order, planted inside modules that may
# otherwise use mlflow, so only the resolved forbidden name can make them fail.
ALIAS_CHAIN_PLANTS = [
    ("datasets/planted.py", "import mlflow as m\nn = m\nn.genai.load_prompt('p')\n"),  # the reviewer's
    ("datasets/planted.py", "import importlib\nm = importlib.import_module('mlflow')\nn = m\nn.genai.load_prompt('p')\n"),
    ("datasets/planted.py", "def f():\n    return n.genai.load_prompt('p')\n\nn = m\nimport mlflow as m\n"),  # reverse order
    ("datasets/planted.py", "import mlflow as m\na = m\nb = a\nc = b\nc.genai.load_prompt('p')\n"),
    ("datasets/planted.py", "c = b\nb = a\na = m\nimport mlflow as m\nc.genai.load_prompt('p')\n"),  # a chain, backwards
    ("datasets/planted.py", "import mlflow as m\ng = m.genai\ng.load_prompt('p')\n"),
    ("datasets/planted.py", "import mlflow as m\ngetattr(m, 'genai').load_prompt('p')\n"),
    ("datasets/planted.py", "import mlflow as m\nif (n := m):\n    n.genai.load_prompt('p')\n"),
    ("datasets/planted.py", "import json\nimport mlflow as m\nn, j = m, json\nn.genai.load_prompt('p')\n"),
    ("datasets/planted.py", "import mlflow as m\nn = m\nn = None\nn.genai.load_prompt('p')\n"),  # rebinding can't hide it
    ("datasets/planted.py", "import mlflow as m\nn = m\n\ndef f():\n    return n.genai.load_prompt('p')\n"),
    ("datasets/planted.py", "import mlflow as m\n\ndef f():\n    n = m\n    return n.genai.load_prompt('p')\n"),
    ("scorers/run.py", "import mlflow as m\nn = m\nn.log_metric('x', 1)\n"),  # allowed start_run, not log_metric
    ("tracing/experiment.py", "import mlflow\nx = mlflow\nx.start_run()\n"),
    ("scorers/ai.py", "import importlib\nn = importlib.import_module('mlflow.genai')\nk = n\nk.register_prompt(name='g', template='t')\n"),
]


@pytest.mark.parametrize("rel, code", ALIAS_CHAIN_PLANTS)
def test_wi_m2_27_alias_chains_of_any_order_and_shape_fail_inside_allowlisted_modules(tmp_path, rel, code):
    assert allowed_for(rel)  # the module may use mlflow: only the chain's target can fail it
    assert mlflow_violations(_plant(tmp_path, f"{ENGINE}/{rel}", code)), code


@pytest.mark.parametrize(
    "code",
    [
        "import mlflow.genai as g\nh = g\nh.create_dataset(name='x')\n",
        "import mlflow as m\nn = m\nn.genai.get_dataset(name='x')\n",
        "import mlflow as m\ngetattr(m, 'genai').search_datasets()\n",
        "import mlflow\ngetattr(mlflow, 'genai').search_datasets()\n",
        "import mlflow\nds = mlflow.genai\nds.get_dataset(name='x')\n",
        "import importlib\nj = importlib.import_module('json')\nj.dumps({})\n",  # any dynamic import
    ],
)
def test_wi_m2_27_aliases_are_refused_even_to_allowed_calls(tmp_path, code):
    # Fail closed: the guard follows no alias, so an alias is a violation in itself.
    assert mlflow_violations(_plant(tmp_path, f"{ENGINE}/datasets/planted.py", code)), code


@pytest.mark.parametrize(
    "rel, code",
    [
        ("scorers/ai.py", "import mlflow\n\ndef f(m):\n    return m.set_tags({})\n"),  # m is a parameter, not mlflow
        ("scorers/ai.py", "def f():\n    import mlflow\n    return mlflow.genai.make_judge(name='x', model='y')\n"),
        ("scorers/planted.py", "import mlflow.genai\n\n@mlflow.genai.scorer\ndef s(outputs):\n    return True\n"),
        ("scorers/planted.py", "from mlflow.entities import Feedback\n\ndef f() -> Feedback:\n    return Feedback(name='x', value='pass')\n"),
        ("tracing/planted.py", "from mlflow.entities import SpanType\n\ndef f(start):\n    return start(SpanType.CHAIN)\n"),
        ("datasets/planted.py", "import json\nj = json\nj.dumps({})\n"),  # aliasing anything else is fine
        ("datasets/planted.py", "import mlflow.genai\nds = mlflow.genai.get_dataset(name='x')\nds.merge_records([])\n"),
    ],
)
def test_wi_m2_27_plain_imports_used_directly_pass(tmp_path, rel, code):
    assert mlflow_violations(_plant(tmp_path, f"{ENGINE}/{rel}", code)) == []


# Every escaping form is a violation in itself.
ESCAPES = [
    ("datasets/planted.py", "import importlib as il\nm = il.import_module('mlflow')\nm.genai.load_prompt('p')\n"),
    ("datasets/planted.py", "from importlib import import_module as load\nload('mlflow').genai.load_prompt('p')\n"),
    ("datasets/planted.py", "import mlflow\n(a, (b, c)) = (None, (mlflow, None))\nb.genai.load_prompt('p')\n"),
    ("datasets/planted.py", "import builtins\nbuiltins.__import__('mlflow')\n"),
    ("datasets/planted.py", "loader = __import__\nm = loader('mlflow')\n"),
    ("datasets/planted.py", "import importlib\nf = importlib.import_module\n"),  # referenced, not even called
    ("datasets/planted.py", "import mlflow\n\ndef f(mlflow):\n    return mlflow\n"),  # a parameter rebinding it
    ("datasets/planted.py", "import mlflow\nfor mlflow in []:\n    pass\n"),
    ("datasets/planted.py", "import mlflow\nwith open('x') as mlflow:\n    pass\n"),
    ("datasets/planted.py", "import mlflow\nimport json as mlflow\n"),
    ("datasets/planted.py", "import mlflow\n\ndef f():\n    global mlflow\n"),
    ("datasets/planted.py", "import mlflow\nprint(mlflow)\n"),
    ("datasets/planted.py", "import mlflow\nx = [mlflow.genai]\n"),
    ("datasets/planted.py", "import mlflow\nf = lambda: mlflow.genai\n"),
    ("datasets/planted.py", "import mlflow\nget = mlflow.genai.get_dataset\n"),  # an allowed call, but not called
    ("datasets/planted.py", "import mlflow\nmlflow.genai.__dict__['load_prompt']('p')\n"),
    ("datasets/planted.py", "from mlflow import genai\ngenai.get_dataset(name='x')\n"),  # a module by from-import
    ("datasets/planted.py", "from mlflow.genai import *\n"),
    ("tracing/planted.py", "from mlflow.entities import SpanType\nS = SpanType\n"),
]
# Expanding cycles: the old resolver grew names without bound. They must fail, and fast.
EXPANDING = [
    ("datasets/planted.py", "import mlflow as m\nm = m.genai\n"),
    ("datasets/planted.py", "import mlflow\nm = mlflow\nn = m.genai\nm = n.genai\n"),
    ("datasets/planted.py", "import mlflow\na = mlflow\nb = a.genai\na = b.genai\nb = a.genai\na.load_prompt('p')\n"),
    ("datasets/planted.py", "import mlflow\nmlflow = mlflow.genai\n"),
]


@pytest.mark.parametrize("rel, code", ESCAPES + EXPANDING)
def test_wi_m2_27_every_escaping_form_is_a_violation_in_itself(tmp_path, rel, code):
    assert allowed_for(rel)  # the module may use mlflow: only the escaping form can fail it
    assert mlflow_violations(_plant(tmp_path, f"{ENGINE}/{rel}", code)), code


@pytest.mark.parametrize("rel, code", EXPANDING)
def test_wi_m2_27_expanding_alias_cycles_finish_fast_and_fail(rel, code):
    import time

    start = time.perf_counter()
    for _ in range(20):
        found = module_violations(rel, code)
    assert found and (time.perf_counter() - start) / 20 < 0.05  # one bounded pass, no growth


def test_wi_m2_27_the_check_is_one_pass_over_a_big_module():
    import time

    code = "import mlflow\n" + "".join(f"a{i} = a{i - 1}\n" for i in range(1, 2000)) + "a0 = mlflow\n"
    start = time.perf_counter()
    found = module_violations("datasets/planted.py", code)
    assert found == ["datasets/planted.py:2001: mlflow name used as a value: mlflow"]
    assert time.perf_counter() - start < 2.0


# Reflection is a violation in itself, in any module.
REFLECTION_PLANTS = [
    # the reviewer's, inside modules that may use mlflow
    ("datasets/planted.py", "import importlib\nloader = importlib\nloader.import_module('mlflow').genai.load_prompt('p')\n"),
    ("datasets/planted.py", "import builtins\nb = builtins\nb.__import__('mlflow')\n"),
    ("datasets/planted.py", "import importlib\ngetattr(importlib, 'import_module')('mlflow')\n"),
    ("scorers/planted.py", "from mlflow.entities import Run\nf = Run.__init__.__globals__\nf['__builtins__']['__import__']('mlflow')\n"),
    # variants
    ("datasets/planted.py", "import importlib.metadata\n"),
    ("datasets/planted.py", "from importlib import metadata\n"),
    ("datasets/planted.py", "x = vars()\n"),
    ("datasets/planted.py", "g = globals()\n"),
    ("datasets/planted.py", "def f():\n    return locals()\n"),
    ("datasets/planted.py", "eval('1 + 1')\n"),
    ("datasets/planted.py", "exec('import json')\n"),
    ("datasets/planted.py", "code = compile('x = 1', 'f', 'exec')\n"),
    ("datasets/planted.py", "class C:\n    pass\nsetattr(C, 'x', 1)\n"),
    ("datasets/planted.py", "from operator import attrgetter\nattrgetter('genai')\n"),
    ("datasets/planted.py", "import operator\noperator.methodcaller('load_prompt', 'p')\n"),
    ("datasets/planted.py", "x = __builtins__\n"),
    ("datasets/planted.py", "import mlflow\nmlflow.genai.get_dataset.__globals__\n"),
    ("datasets/planted.py", "import mlflow.genai\nd = mlflow.genai.__dict__\n"),
    ("datasets/planted.py", "subs = ().__class__.__bases__[0].__subclasses__()\n"),
    ("tracing/planted.py", "from mlflow.entities import SpanType\nSpanType.CHAIN.__class__\n"),
    # the allowances are by module and exact shape
    ("datasets/planted.py", "def f(e):\n    return type(e).__name__\n"),  # type_name isn't granted here
    ("pipeline.py", "def f(e):\n    return e.__name__\n"),  # granted, but not type(<x>).__name__
    ("pipeline.py", "def f(e):\n    return type(e, 1).__name__\n"),
    ("scorers/run.py", "def f(e):\n    return e.__class__.__name__\n"),  # The granted shape is type(<x>).__name__ only
    ("scorers/feedback.py", "def f(e):\n    return type(e).__name__\n"),  # granted to run.py, not its siblings
    ("store/sql.py", "class E(Exception):\n    def f(self):\n        return super().__init__\n"),  # not called
    ("store/sql.py", "class E(Exception):\n    def __init__(self):\n        super(E, self).__init__()\n"),
    ("datasets/planted.py", "v = __version__\n"),
    ("datasets/planted.py", "__all__ = ['x']\n"),
    ("__init__.py", "x = __all__\n"),  # export grants assigning __all__, not reading it
    # robustness: in a module with no MLflow row at all, the same reflection still fails
    ("store/planted.py", "import importlib\n"),
    ("recommend/planted.py", "def f(o):\n    return getattr(o, 'x')\n"),
]

# Constants are an explicit list per module, nothing inferred.
CONSTANT_PLANTS = [
    ("tracing/planted.py", "from mlflow.entities import SpanType\nx = SpanType.LLM\n"),  # a member, not listed
    ("tracing/planted.py", "from mlflow.entities import SpanType\nx = SpanType\n"),
    ("tracing/planted.py", "from mlflow.entities import SpanType\nx = SpanType.CHAIN.value\n"),
    ("tracing/planted.py", "from mlflow.entities import Document\nf = Document.from_dict\n"),  # a method, not a constant
    ("scorers/planted.py", "from mlflow.entities import Feedback\nf = Feedback.from_dictionary\n"),
    ("datasets/planted.py", "from mlflow.entities import SpanType\nx = SpanType.CHAIN\n"),  # listed for tracing/ only
]

# The module registry, string.Formatter, format fields, match patterns, and special lookup are
# violations when planted inside modules that may otherwise use mlflow.
ROUND5_PLANTS = [
    # the reviewer's
    ("datasets/planted.py", "import mlflow.genai\nimport sys\nsys.modules['mlflow.genai'].load_prompt('p')\n"),
    ("scorers/planted.py", "import string\n\ndef f():\n    pass\nstring.Formatter().get_field('0.__globals__', [f], {})\n"),
    ("datasets/planted.py", "def f():\n    pass\nmatch f:\n    case object(__globals__=ns):\n        ns['__builtins__']\n"),
    ("datasets/planted.py", "def __getattr__(name):\n    return name\n"),
    # variants: however sys or string is reached
    ("datasets/planted.py", "import sys as s\ns.modules['mlflow'].genai.load_prompt('p')\n"),
    ("datasets/planted.py", "from sys import modules\nmodules['mlflow']\n"),
    ("datasets/planted.py", "from sys import *\n"),
    ("datasets/planted.py", "import os\nos.sys.modules['mlflow']\n"),
    ("tracing/planted.py", "def f():\n    import sys\n    return sys.modules.get('mlflow')\n"),
    ("scorers/planted.py", "from string import Formatter\nFormatter().vformat('{0}', [1], {})\n"),
    ("scorers/planted.py", "import string as st\nst.Formatter()\n"),
    # format fields that reach a dunder, through str.format or format_map
    ("scorers/planted.py", "def f():\n    pass\nx = '{0.__globals__[__builtins__]}'.format(f)\n"),
    ("scorers/planted.py", "x = '{0.__class__}'.format(1)\n"),
    ("scorers/planted.py", "x = '{d[__builtins__]}'.format_map({'d': {}})\n"),
    # match patterns on dunder attributes or keys
    ("datasets/planted.py", "match 1:\n    case int(__class__=c):\n        pass\n"),
    ("datasets/planted.py", "match {}:\n    case {'__builtins__': b}:\n        pass\n"),
    ("datasets/planted.py", "match 1:\n    case int(real=r, __class__=c):\n        pass\n"),
    # special lookup: anywhere but the package's own lazy exports, and only in its exact shape
    ("scorers/planted.py", "class A:\n    def __getattribute__(self, n):\n        return 1\n"),
    ("scorers/planted.py", "class A:\n    async def __getattr__(self, n):\n        return 1\n"),
    ("__init__.py", "class A:\n    def __getattr__(self, n):\n        return 1\n"),  # in a class, not the module
    ("__init__.py", "def __getattr__(name):\n    import importlib\n    return importlib.import_module(name)\n"),
    ("__init__.py", "def __getattr__(name):\n    if name == 'g':\n        from mlflow import genai\n        return genai\n"
                    "    raise AttributeError(name)\n"),
    ("__init__.py", "def __getattr__(name):\n    if name == 'x':\n        from genie_one_eval.api import run_eval\n"
                    "        return run_eval\n"),  # no final raise
    ("__init__.py", "def __getattr__(name):\n    if name == 'x':\n        from genie_one_eval.api import run_eval\n"
                    "        return run_eval\n    return None\n"),
    ("__init__.py", "def __getattr__(name, other=None):\n    raise AttributeError(name)\n"),
    ("__init__.py", "def __getattr__(name):\n    if name.startswith('x'):\n        from genie_one_eval.api import run_eval\n"
                    "        return run_eval\n    raise AttributeError(name)\n"),
    ("datasets/planted.py", "def __getattr__(name):\n    if name == 'x':\n        from genie_one_eval.api import run_eval\n"
                            "        return run_eval\n    raise AttributeError(name)\n"),  # the shape, but not granted here
]


@pytest.mark.parametrize("rel, code", REFLECTION_PLANTS + CONSTANT_PLANTS + ROUND5_PLANTS)
def test_wi_m2_27_reflection_and_unlisted_constants_are_violations(tmp_path, rel, code):
    assert mlflow_violations(_plant(tmp_path, f"{ENGINE}/{rel}", code)), code


@pytest.mark.parametrize(
    "rel, code",
    [
        ("tracing/planted.py", "from mlflow.entities import SpanType\n\ndef f(start):\n    return start(SpanType.CHAIN)\n"),
        ("tracing/planted.py", "import mlflow.entities\nkind = mlflow.entities.SpanType.RETRIEVER\n"),
        ("pipeline.py", "def f(e):\n    return type(e).__name__\n"),
        ("scorers/run.py", "def f(e):\n    return type(e).__name__\n"),
        ("store/sql.py", "class E(Exception):\n    def __init__(self, m):\n        super().__init__(m)\n"),
        ("targets/genie_one_mcp.py", "from genie_one_eval import __version__\nUA = f'g1e/{__version__}'\n"),
        ("store/__init__.py", "__all__ = ['Store']\n"),
        ("datasets/planted.py", "import re\nPATTERN = re.compile(r'x')\n"),  # re.compile is a method, not compile()
        # round 5 controls: ordinary sys, string, format and match uses stay allowed
        ("datasets/planted.py", "import sys\nprint(sys.version, file=sys.stderr)\n"),
        ("datasets/planted.py", "import string\nLETTERS = string.ascii_letters\n"),
        ("datasets/planted.py", "x = '{0} and {name}'.format(1, name=2)\ny = f'{x!r:>10}'\n"),
        ("datasets/planted.py", "match (1, 2):\n    case (a, b):\n        pass\n"),
        ("datasets/planted.py", "class P:\n    x = 0\nmatch P():\n    case P(x=0):\n        pass\n"),
        ("datasets/planted.py", "class A:\n    def __init__(self):\n        self.x = 1\n"),
        ("__init__.py", "def __getattr__(name):\n    if name == 'RunConfig':\n"
                        "        from genie_one_eval.contracts.run import RunConfig\n\n        return RunConfig\n"
                        "    raise AttributeError(name)\n"),
    ],
)
def test_wi_m2_27_listed_constants_and_granted_shapes_pass(tmp_path, rel, code):
    assert mlflow_violations(_plant(tmp_path, f"{ENGINE}/{rel}", code)) == []


def test_wi_m2_27_the_constant_list_is_what_admits_a_constant():
    # Review r4 #4: removing the list check (constant = True) must fail this test.
    assert module_violations("tracing/planted.py", "from mlflow.entities import SpanType\nx = SpanType.LLM\n")
    assert module_violations("tracing/planted.py", "from mlflow.entities import SpanType\nx = SpanType.CHAIN\n") == []
    assert set().union(*PERMITTED_CONSTANTS.values()) == {
        "mlflow.entities.SpanType.CHAIN", "mlflow.entities.SpanType.TOOL",
        "mlflow.entities.SpanType.RETRIEVER", "mlflow.entities.SpanType.AGENT",
        "mlflow.entities.SpanType.CHAT_MODEL"}
    for name in set().union(*PERMITTED_CONSTANTS.values()):
        resolve(name)  # every listed constant exists on the pinned MLflow


def test_wi_m2_27_every_allowance_names_a_real_engine_module_that_uses_it():
    # An allowance with no use is dead weight; one for a missing module hides a rename.
    for rel, shapes in NON_MLFLOW_ALLOW.items():
        path = ENGINE_SRC / rel
        assert path.is_file(), rel
        text = path.read_text()
        for shape in shapes:
            marker = {"type_name": ").__name__", "super_init": "super().__init__(", "version": "__version__",
                      "export": "__all__ =", "lazy_exports": "def __getattr__(name):"}[shape]
            assert marker in text, (rel, shape)


@pytest.mark.parametrize("rel, code", REFLECTION_PLANTS + CONSTANT_PLANTS + ROUND5_PLANTS + ESCAPES + EXPANDING)
def test_wi_m2_27_every_plant_is_decided_in_one_bounded_pass(rel, code):
    import time

    start = time.perf_counter()
    module_violations(rel, code)
    assert time.perf_counter() - start < 0.5


@pytest.mark.parametrize("rel", ["scorers/ai.py", "datasets/mlflow_uc.py", "scorers/prompts/registry_mirror.py", "pipeline.py"])
@pytest.mark.parametrize(
    "code",
    [
        "import mlflow\nmlflow.genai.load_prompt('prompts:/g/1')\n",
        "from mlflow.genai import load_prompt\n",
        "import mlflow.genai as g\ng.register_prompt(name='g', template='t')\n",
        "from mlflow.genai import register_prompt as rp\n",
    ],
)
def test_wi_m3a_02_load_prompt_and_register_prompt_fail_outside_the_registry_module(tmp_path, rel, code):
    assert mlflow_violations(_plant(tmp_path, f"{ENGINE}/{rel}", code))


@pytest.mark.parametrize(
    "code",
    [
        "import mlflow\nmlflow.genai.load_prompt('p', version=1, link_to_model=False)\n",
        "import mlflow\nmlflow.genai.register_prompt(name='g', template='t')\n",
        "import mlflow\nmlflow.genai.search_prompts(filter_string='x')\n",
        "import mlflow\nmlflow.MlflowClient().search_prompt_versions('p')\n",
    ],
)
def test_wi_m3a_02_the_registry_module_may_call_the_registry(tmp_path, code):
    # The positive control for the test above: the same calls pass in their one row.
    assert mlflow_violations(_plant(tmp_path, f"{ENGINE}/scorers/prompts/registry.py", code)) == []


def test_wi_m3a_02_a_prompt_alias_fails_even_in_the_registry_module(tmp_path):
    code = "import mlflow\nmlflow.genai.set_prompt_alias('p', alias='a', version=1)\n"
    assert mlflow_violations(_plant(tmp_path, f"{ENGINE}/scorers/prompts/registry.py", code))


# --- AC-WI-M2-27.3: the Auto-Optimize import allowlist --------------------------------


@pytest.mark.parametrize(
    "code",
    [
        "from genie_space_optimizer.optimization import llm_client, llm_route\n",
        "import genie_space_optimizer.optimization.leakage as leakage\n",
        "from genie_space_optimizer.common.config import LLM_ENDPOINT\n",
        "def f():\n    from genie_space_optimizer.optimization.llm_client import get_openai_client\n",
    ],
)
def test_wi_m2_27_the_four_allowed_auto_optimize_modules_pass(tmp_path, code):
    root = _plant(tmp_path, f"{ENGINE}/scorers/planted.py", code)
    assert forbidden_imports(root, GSO, ALLOWED_GSO_IMPORTS) == []


@pytest.mark.parametrize(
    "code",
    [
        "from genie_space_optimizer.optimization import llm_client, loop\n",
        "import genie_space_optimizer.optimization.wide_schema_prompt\n",
        "from genie_space_optimizer.iq_scan.scoring import looks_like_sql_in_prose\n",
        "import importlib\nm = importlib.import_module('genie_space_optimizer.backend.job_launcher')\n",
    ],
)
def test_wi_m2_27_any_other_auto_optimize_module_still_fails(tmp_path, code):
    root = _plant(tmp_path, f"{ENGINE}/scorers/planted.py", code)
    assert forbidden_imports(root, GSO, ALLOWED_GSO_IMPORTS)


def test_wi_m2_27_auto_optimize_importing_the_engine_still_fails(tmp_path):
    assert forbidden_imports(GSO_SRC, ENGINE) == []
    root = _plant(tmp_path, "genie_space_optimizer/optimization/llm_client.py", "from genie_one_eval import run_eval\n")
    assert forbidden_imports(root, ENGINE)


def test_wi_m2_27_engine_modules_import_auto_optimize_only_inside_calls():
    # The allowed modules are imported where they're used, never at module load:
    # common.config loads iq_scan.scoring, which isn't on the allowlist.
    script = (
        "import pkgutil, sys, importlib, genie_one_eval\n"
        "for m in pkgutil.walk_packages(genie_one_eval.__path__, 'genie_one_eval.'):\n"
        "    if not m.name.startswith('genie_one_eval.jobs.run_'):\n"
        "        importlib.import_module(m.name)\n"
        "print(sorted(n for n in sys.modules if n.split('.')[0] == 'genie_space_optimizer'))\n"
    )
    r = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, cwd=REPO)
    assert r.returncode == 0 and r.stdout.strip() == "[]", r.stdout + r.stderr


# --- AC-WI-M2-27.5: every MLflow API the practices page names exists -------------

# (dotted name, parameters it must take). A class attribute is "<module>.<Class>.<attr>".
M2_APIS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("mlflow.genai.evaluate", ("data", "scorers", "predict_fn", "model_id")),
    ("mlflow.genai.create_dataset", ("name", "experiment_id", "tags")),
    ("mlflow.genai.get_dataset", ("name", "dataset_id")),
    ("mlflow.genai.search_datasets", ("experiment_ids", "filter_string")),
    ("mlflow.genai.datasets.add_dataset_to_experiments", ("dataset_id", "experiment_ids")),
    ("mlflow.genai.datasets.EvaluationDataset.merge_records", ("records",)),
    ("mlflow.genai.datasets.EvaluationDataset.delete_records", ()),
    ("mlflow.genai.datasets.EvaluationDataset.to_df", ()),
    ("mlflow.genai.datasets.EvaluationDataset.digest", ()),
    ("mlflow.genai.datasets.EvaluationDataset.dataset_id", ()),
    ("mlflow.genai.scorer", ()),
    ("mlflow.genai.make_judge", ("name", "model")),
    ("mlflow.genai.make_judge", ("instructions", "feedback_value_type")),  # 1.9 judges.build
    ("mlflow.genai.judges.is_grounded", ("request", "response", "context", "model")),
    ("mlflow.genai.judges.is_context_sufficient", ("request", "context", "expected_facts", "model")),
    ("mlflow.genai.judges.is_correct", ("request", "response", "expected_facts", "model")),
    ("mlflow.set_experiment", ("experiment_name", "experiment_id")),
    ("mlflow.get_experiment_by_name", ("name",)),
    ("mlflow.create_experiment", ("name", "tags")),
    ("mlflow.start_run", ("run_id", "experiment_id", "run_name", "tags")),
    ("mlflow.set_tags", ("tags",)),
    ("mlflow.start_span", ("name", "span_type", "attributes")),
    ("mlflow.start_span_no_context", ("name", "span_type", "start_time_ns", "tags", "metadata", "experiment_id")),
    ("mlflow.entities.LiveSpan.end", ("outputs", "end_time_ns")),
    ("mlflow.entities.SpanType.CHAIN", ()),
    ("mlflow.entities.SpanType.TOOL", ()),
    ("mlflow.entities.SpanType.RETRIEVER", ()),
    ("mlflow.entities.SpanType.AGENT", ()),
    ("mlflow.entities.SpanType.CHAT_MODEL", ()),
    ("mlflow.entities.Document", ("page_content", "metadata", "id")),
    ("mlflow.update_current_trace", ("tags", "metadata", "model_id")),
    ("mlflow.set_trace_tag", ()),
    ("mlflow.get_trace", ()),
    ("mlflow.search_traces", ()),
    ("mlflow.flush_trace_async_logging", ()),
    ("mlflow.create_external_model", ("name", "source_run_id", "tags", "params", "model_type", "experiment_id")),
    ("mlflow.search_logged_models", ()),
    ("mlflow.get_logged_model", ()),
    ("mlflow.log_feedback", ()),
)


def resolve(dotted: str):
    import importlib

    parts = dotted.split(".")
    for i in range(len(parts), 0, -1):
        try:
            obj = importlib.import_module(".".join(parts[:i]))
        except ImportError:
            continue
        for attr in parts[i:]:
            obj = getattr(obj, attr)  # AttributeError names the missing API
        return obj
    raise ImportError(dotted)


def missing_apis(apis=M2_APIS) -> list[str]:
    out = []
    for dotted, params in apis:
        try:
            obj = resolve(dotted)
        except (ImportError, AttributeError):
            out.append(f"{dotted}: missing")
            continue
        if params:
            try:
                names = set(inspect.signature(obj).parameters)
            except (TypeError, ValueError):
                names = set()
            lacking = [p for p in params if p not in names]
            if lacking:
                out.append(f"{dotted}: no parameter {', '.join(lacking)}")
    return out


def test_wi_m2_27_every_m2_mlflow_api_exists_on_the_pinned_version():
    import mlflow

    assert mlflow.__version__ == "3.17.2"
    assert missing_apis() == []


@pytest.mark.parametrize(
    "apis, expected",
    [
        ((("mlflow.genai.no_such_api", ()),), "mlflow.genai.no_such_api: missing"),
        ((("mlflow.genai.get_dataset", ("name", "uc_only")),), "mlflow.genai.get_dataset: no parameter uc_only"),
        ((("mlflow.entities.SpanType.NO_SUCH_TYPE", ()),), "mlflow.entities.SpanType.NO_SUCH_TYPE: missing"),
    ],
)
def test_wi_m2_27_the_existence_test_fails_fast_naming_the_api(apis, expected):
    assert missing_apis(apis) == [expected]


def test_wi_m2_27_every_allowlisted_name_resolves():
    # The allowlist can't silently allow a name that doesn't exist (a typo would let nothing through).
    for _, row in ALLOWLIST:
        for name in row:
            if not name.endswith(".*") and not name.startswith(("mlflow.genai.create_labeling_session",
                                                                 "mlflow.genai.get_review_app",
                                                                 "mlflow.genai.label_schemas")):
                resolve(name)


def test_wi_m2_27_the_package_is_the_one_scanned():
    assert ENGINE_SRC == Path(genie_one_eval.__file__).resolve().parent and ENGINE_SRC.name == ENGINE


# --- WI-M2-34 (F-070 part 2): the rows are the contract's -----------------------------

# The expectation comes from the file on disk, read here, never from _conventions(), the loader
# being checked (history-landing review r1).
def _on_disk():
    """(the conventions document, its version) as the file on disk says, or (None, None) with no file."""
    from .contract_yaml import load_yaml

    if not CONVENTIONS.is_file():
        return None, None
    doc = load_yaml(CONVENTIONS)
    return doc, tuple(int(part) for part in str(doc["version"]).split("."))


ON_DISK_DOC, ON_DISK_VERSION = _on_disk()


def test_wi_m2_34_the_contract_is_the_only_source_of_the_rows():
    """The file on disk is 1.2 or later (the trunk holds it), and the guard's rows are exactly the
    file's, built here from the file and not by _contract_rows. There is no other source to fall
    back to: an absent or older file fails here, and gives no rows below."""
    assert ON_DISK_VERSION is not None and ON_DISK_VERSION >= MIN_CONVENTIONS, ON_DISK_VERSION
    rows = {prefix: frozenset(f"mlflow.{n}" for n in names) for prefix, names in ON_DISK_DOC["allowlist"].items()}
    assert CONVENTIONS_DOC == ON_DISK_DOC
    assert dict(ALLOWLIST) == rows and len(ALLOWLIST) == len(rows)
    assert FORBIDDEN_EVERYWHERE == tuple(f"mlflow.{n}" for n in ON_DISK_DOC["forbidden_everywhere"])
    assert NO_MLFLOW == tuple(ON_DISK_DOC["no_mlflow"])


def test_wi_m2_34_the_allowlist_holds_no_copy_of_the_contract():
    """AC-WI-M2-34.3 "holds no copy": no row is spelled in this file. A row is a (prefix, set of
    names) pair; this file's own AST holds none."""
    tree = ast.parse(Path(__file__).read_text())
    copies = [n.lineno for n in ast.walk(tree)
              if isinstance(n, ast.Tuple) and len(n.elts) == 2 and isinstance(n.elts[0], ast.Constant)
              and isinstance(n.elts[0].value, str)
              and (isinstance(n.elts[1], ast.Set) or (isinstance(n.elts[1], ast.Call) and isinstance(n.elts[1].func, ast.Name)
                                                      and n.elts[1].func.id in ("frozenset", "set")))]
    assert copies == [], f"allowlist rows spelled at lines {copies}"


@pytest.mark.parametrize("content", [None, 'version: "1.1"\nallowlist: {"pipeline.py": [set_tags]}\n', "version: [", ""],
                         ids=["absent", "older", "unreadable", "empty"])
def test_wi_m2_34_an_absent_or_older_contract_gives_no_rows_and_the_guard_goes_red(tmp_path, monkeypatch, content):
    this = sys.modules[__name__]
    path = tmp_path / "mlflow_conventions.yaml"
    if content is not None:
        path.write_text(content)
    monkeypatch.setattr(this, "CONVENTIONS", path)
    doc = _conventions()
    assert doc is None and _contract_rows(doc) == ((), (), ())
    monkeypatch.setattr(this, "ALLOWLIST", ())
    assert mlflow_violations(ENGINE_SRC.parent)  # every MLflow use in the engine refused: red, never a fallback


@pytest.mark.parametrize("module,name", [
    ("scorers/run.py", "mlflow.genai.evaluate"),
    ("tracing/emit.py", "mlflow.start_span_no_context"),
    ("tracing/build.py", "mlflow.MlflowClient"),
    ("versions/snapshot.py", "mlflow.create_external_model"),
])
def test_wi_m2_34_a_call_removed_from_the_rows_in_force_turns_its_module_red(monkeypatch, module, name):
    this = sys.modules[__name__]
    monkeypatch.setattr(this, "ALLOWLIST", tuple((p, names - {name}) for p, names in ALLOWLIST))
    assert any(v.startswith(f"{ENGINE}/{module}:") or f"/{module}:" in v or v.startswith(f"{module}:")
               for v in mlflow_violations(ENGINE_SRC.parent)), (module, name)


def test_wi_m2_34_the_guard_reads_the_contracts_rows():
    """Proves the loader read 1.2: the file holds the emit row, and the guard holds it from the file."""
    assert ON_DISK_DOC["allowlist"]["tracing/emit.py"] == ["start_span_no_context", "set_tags"]
    assert dict(ALLOWLIST)["tracing/emit.py"] == frozenset({"mlflow.start_span_no_context", "mlflow.set_tags"})


# --- lane U (MF2 B1 to B4): the model-calling surface ------------------------------

# MLflow's built-in judges and scorers call a model, and none takes base_url. With no model, one
# reaches the Databricks managed judge. So nothing in the engine or the backend may name one,
# the route module included: the route builds each judge with make_judge on the gateway route. Tool-call
# built-ins are refused everywhere until tool spans exist. The lists are pinned to the
# installed MLflow (3.17.2, the pin in packages/genie-one-eval/pyproject.toml). The pin test below reads
# the installed package, so a built-in a later MLflow adds fails it until someone classifies it here:
# the fail-closed step. Sources: mlflow/genai/scorers/builtin_scorers.py (24 concrete BuiltInScorer
# classes) and mlflow/genai/judges/__init__.py (__all__).

# Model-calling: each __call__ reads self.model or get_default_model(), then invokes a judge model.
MODEL_CALLING_SCORERS: frozenset[str] = frozenset({
    "Completeness", "Correctness", "ConversationCompleteness", "ConversationalGuidelines",
    "ConversationalRoleAdherence", "ConversationalSafety", "ConversationalToolCallEfficiency", "Equivalence",
    "ExpectationsGuidelines", "Fluency", "Guidelines", "KnowledgeRetention", "RelevanceToQuery",
    "RetrievalGroundedness", "RetrievalRelevance", "RetrievalSufficiency", "Safety", "Summarization",
    "ToolCallCorrectness", "ToolCallEfficiency", "UserFrustration",
})
# Deterministic, no model: RegexMatch (a pattern), PIIDetection (its docstring: "a deterministic
# rule-based scorer"), ResponseLength (a length count). Allowed anywhere.
DETERMINISTIC_SCORERS: frozenset[str] = frozenset({"RegexMatch", "PIIDetection", "ResponseLength"})
# Model-calling judge functions (mlflow/genai/judges/builtin.py, custom_prompt_judge, meets_guidelines).
MODEL_CALLING_JUDGES: frozenset[str] = frozenset({
    "custom_prompt_judge", "is_context_relevant", "is_context_sufficient", "is_correct", "is_grounded",
    "is_safe", "is_tool_call_correct", "is_tool_call_efficient", "meets_guidelines",
})
# The judges' exports that call no model: the base class, make_judge (rule (b) checks its model), the
# enums, and the alignment base class.
NO_MODEL_JUDGE_EXPORTS: frozenset[str] = frozenset({"Judge", "make_judge", "ModelAPI", "AlignmentOptimizer", "CategoricalRating"})
# get_all_scorers constructs every concrete built-in, the model-calling ones included.
MODEL_CALLING_NAMES: frozenset[str] = MODEL_CALLING_SCORERS | MODEL_CALLING_JUDGES | {"get_all_scorers"}
# Rule (d): the tool-call built-ins, refused everywhere until tool spans exist.
TOOL_CALL_NAMES: frozenset[str] = frozenset({
    "ToolCallCorrectness", "ToolCallEfficiency", "ConversationalToolCallEfficiency",
    "is_tool_call_correct", "is_tool_call_efficient",
})
BACKEND = REPO / "backend"


def _model_surface_rules():
    # No module may name a model-calling built-in, the route module included: a built-in has no base_url
    # there either, so it would reach its own model (MF2 B1). The route builds its judges with make_judge.
    return (
        guardkit.ProtectedNames(label="model-calling built-in (MF2 B1, B2)", names=MODEL_CALLING_NAMES,
                                ignore_forms=frozenset({"string"})),
        guardkit.ProtectedNames(label="tool-call built-in (MF2 B4)", names=TOOL_CALL_NAMES,
                                ignore_forms=frozenset({"string"})),
    )


def make_judge_model_findings(module: str, tree: ast.AST) -> list[str]:
    """Rule (b): every make_judge call names its model explicitly (MF2 B2). A splat can hide it, so it's refused."""
    out: list[str] = []
    # the names make_judge is bound to: itself, and any alias an import gives it (an alias is also refused by
    # the MLflow allowlist, but this rule doesn't lean on that)
    bound = {"make_judge"} | {a.asname for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)
                              for a in n.names if a.name == "make_judge" and a.asname}
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        fn = node.func
        name = fn.id if isinstance(fn, ast.Name) else fn.attr if isinstance(fn, ast.Attribute) else None
        if name not in bound:
            continue
        if any(k.arg is None for k in node.keywords) or any(isinstance(a, ast.Starred) for a in node.args):
            out.append(f"{module}:{node.lineno}: make_judge with a splat: its model can't be read (MF2 B2)")
            continue
        model = next((k.value for k in node.keywords if k.arg == "model"),
                     node.args[2] if len(node.args) >= 3 else None)  # make_judge(name, instructions, model, ...)
        if model is None or (isinstance(model, ast.Constant) and model.value is None):
            out.append(f"{module}:{node.lineno}: make_judge with no explicit model (MF2 B2)")
    return out


def openai_base_url_findings(module: str, tree: ast.AST) -> list[str]:
    """Rule (c): an ``openai:/`` model string is refused unless the call that carries it passes a base_url
    (MF2 B3: without one MLflow sends it to api.openai.com). A string outside any call is refused too."""
    parents = {child: parent for parent in ast.walk(tree) for child in ast.iter_child_nodes(parent)}
    out: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.JoinedStr):
            head = node.values[0] if node.values else None
            text = head.value if isinstance(head, ast.Constant) and isinstance(head.value, str) else ""
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            text = node.value
        else:
            continue
        if not text.startswith("openai:/"):
            continue
        anc = parents.get(node)
        while anc is not None and not isinstance(anc, ast.Call):
            anc = parents.get(anc)
        base = next((k.value for k in anc.keywords if k.arg == "base_url"), None) if anc is not None else None
        if base is None or (isinstance(base, ast.Constant) and base.value is None):
            out.append(f"{module}:{node.lineno}: openai:/ model with no base_url (MF2 B3): {text[:40]!r}")
    return out


def model_surface_findings(module: str, source: str) -> list[str]:
    """Every model-surface violation in one module, as ``<module>:<line>: <what>``. One pass; fails closed."""
    tree = ast.parse(source, filename=module)
    out = guardkit.module_findings(module, tree, _model_surface_rules(), set())
    out += make_judge_model_findings(module, tree) + openai_base_url_findings(module, tree)
    return sorted(set(out))


def model_surface_violations(engine_src: Path = ENGINE_SRC, backend: Path = BACKEND) -> list[str]:
    """Every violation in the engine package (named relative to it) and the backend (named ``backend/...``).
    Tests are not scanned: they name the built-ins to pin them."""
    out: list[str] = []
    for root, prefix in ((engine_src, ""), (backend, "backend/")):
        for path in sorted(root.rglob("*.py")):
            rel = path.relative_to(root)
            if {"tests", "__pycache__"} & set(rel.parts):
                continue
            out += model_surface_findings(prefix + rel.as_posix(), path.read_text())
    return sorted(set(out))


def test_wi_m2_27_model_surface_the_engine_and_backend_name_no_model_calling_built_in():
    assert model_surface_violations() == []


def test_wi_m2_27_model_surface_the_built_in_pins_are_the_installed_mlflows():
    """Fails closed on an MLflow upgrade: a built-in the installed package has that isn't classified here
    (model-calling or deterministic), or a classified one it no longer has, turns this red."""
    import mlflow
    from mlflow.genai import judges
    from mlflow.genai.scorers import builtin_scorers

    assert mlflow.__version__ == "3.17.2"
    concrete = {
        n for n, o in vars(builtin_scorers).items()
        if inspect.isclass(o) and issubclass(o, builtin_scorers.BuiltInScorer)
        and o.__module__ == builtin_scorers.__name__ and not inspect.isabstract(o)
    }
    assert concrete == MODEL_CALLING_SCORERS | DETERMINISTIC_SCORERS
    assert set(judges.__all__) - NO_MODEL_JUDGE_EXPORTS == MODEL_CALLING_JUDGES


@pytest.mark.parametrize(
    "rel, code",
    [
        # (a) a stray built-in in a scorer, by import, alias, attribute, judge function and get_all_scorers
        ("scorers/planted.py", "from mlflow.genai.scorers import Correctness\njudge = Correctness()\n"),
        ("scorers/planted.py", "import mlflow.genai.scorers as s\nj = s.Correctness()\n"),
        ("scorers/planted.py", "from mlflow.genai.scorers import Safety as S\nx = S()\n"),
        ("scorers/planted.py", "from mlflow.genai.judges import is_correct\nok = is_correct(name='x')\n"),
        ("scorers/planted.py", "from mlflow.genai import judges\nok = judges.is_safe(inputs={})\n"),
        ("scorers/planted.py", "from mlflow.genai.scorers import get_all_scorers\nall_ = get_all_scorers()\n"),
        ("datasets/planted.py", "from mlflow.genai.scorers import Guidelines\n"),
        ("backend/services/planted.py", "from mlflow.genai.scorers import Correctness\nx = Correctness()\n"),
        # (a) the route module names no built-in either: a built-in there has no base_url, so it would egress
        ("scorers/ai.py", "from mlflow.genai.scorers import Correctness\nx = Correctness()\n"),
        ("scorers/ai.py", "from mlflow.genai.judges import is_correct\nok = is_correct(name='x')\n"),
        # (d) the tool-call built-ins, anywhere, the route module included
        ("scorers/planted.py", "from mlflow.genai.scorers import ToolCallEfficiency\n"),
        ("scorers/ai.py", "from mlflow.genai.scorers import ToolCallCorrectness\n"),
        ("backend/services/planted.py", "from mlflow.genai.scorers import ConversationalToolCallEfficiency\n"),
        # (b) make_judge with no explicit model: none, None, a splat, or too few positional arguments
        ("scorers/planted.py", "import mlflow\nmlflow.genai.make_judge(name='x', instructions='i', feedback_value_type=str)\n"),
        ("scorers/planted.py", "from mlflow.genai import make_judge\nj = make_judge(name='x', instructions='i', model=None)\n"),
        ("scorers/planted.py", "from mlflow.genai import make_judge\nj = make_judge(**kw)\n"),
        ("scorers/planted.py", "from mlflow.genai import make_judge\nj = make_judge('x', 'i')\n"),
        ("scorers/planted.py", "from mlflow.genai import make_judge as mj\nj = mj(name='x', instructions='i')\n"),
        # (c) an openai:/ model with no base_url: in a call, a literal in a dict, base_url None
        ("scorers/planted.py", "from mlflow.genai import make_judge\nj = make_judge(name='x', instructions='i', model='openai:/x')\n"),
        ("scorers/planted.py", "x = {'model': 'openai:/x'}\n"),
        ("scorers/planted.py", "from mlflow.genai import make_judge\nj = make_judge(name='x', instructions='i', model='openai:/x', base_url=None)\n"),
        ("scorers/ai.py", "from mlflow.genai import make_judge\nj = make_judge(name='x', instructions='i', model=f'openai:/{m}')\n"),
    ],
)
def test_wi_m2_27_model_surface_each_planted_form_fails(rel, code):
    assert model_surface_findings(rel, code), (rel, code)


@pytest.mark.parametrize(
    "rel, code",
    [
        # the route module builds its judge with make_judge, an explicit model and base_url
        ("scorers/ai.py", "import mlflow\nmlflow.genai.make_judge(name=n, instructions=i, model=f'openai:/{m}', "
                          "feedback_value_type=t, base_url=u, extra_headers=h)\n"),
        # deterministic built-ins, call no model
        ("scorers/planted.py", "from mlflow.genai.scorers import RegexMatch, ResponseLength, PIIDetection\nx = RegexMatch(pattern='a')\n"),
        # make_judge with the model given positionally or as a databricks endpoint
        ("scorers/planted.py", "from mlflow.genai import make_judge\nj = make_judge('x', 'i', 'databricks:/ep')\n"),
        ("scorers/planted.py", "from mlflow.genai import make_judge\nj = make_judge(name='x', instructions='i', model='databricks:/ep')\n"),
    ],
)
def test_wi_m2_27_model_surface_the_allowed_forms_pass(rel, code):
    assert model_surface_findings(rel, code) == []
