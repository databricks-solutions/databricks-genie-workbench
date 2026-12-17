"""The guard kit reads every name a node writes, whatever its syntax (H2 review r1, decided by
construction): guardkit.identifiers reads every ``str`` and list-of-``str`` field ``ast.iter_fields``
yields, so ``case Foo(delete_experiment=x)`` (``MatchClass.kwd_attrs``) and every other form is a
finding, with no list of node types to fall behind.

- The self-test takes every node class of the running Python (from ``vars(ast)``), its text fields
  from its ASDL signature (``identifier``, ``string`` and ``constant`` fields, plain, ``?`` or ``*``),
  and asserts the walker yields a value put in each one. A second enumeration, by subclass,
  asserts the self-test left no class out, so a new syntax form in a later Python is checked
  the day it exists.
- Whole-tree regressions: the reviewer's class-pattern plant in pipeline.py, in an unapproved
  function of history.py and in one of tracing/build.py, and the match-mapping, match-as and
  match-star forms, each planted into a copy of the package, found by the deletion guard.
- Every guard's protected names are read the same way: a class-pattern form of each is a finding.
"""

import ast
import re
import shutil
from pathlib import Path

import pytest

import genie_one_eval

from . import guardkit as kit
from . import test_s005_deletion_guard as deletion
from . import test_s005_raw_http_guard as raw_http
from . import test_wi_m2_29_guard as history_guard
from . import test_wi_m2_34_guards as conventions_guard

PACKAGE = Path(genie_one_eval.__file__).resolve().parent
SIGNATURE = re.compile(r"^(\w+)\((.*)\)$")
TEXT_TYPES = ("identifier", "string", "constant")


def text_fields(cls) -> list[str]:
    """The fields of ``cls`` that hold text, from its ASDL signature (the class's own docstring in
    the running Python), not from the walker: ``identifier``, ``string`` or ``constant``, plain,
    optional or a list."""
    first = (cls.__doc__ or "").splitlines()[0] if cls.__doc__ else ""
    m = SIGNATURE.match(first)
    if not m or m.group(1) != cls.__name__:
        return []
    fields = []
    for part in filter(None, (p.strip() for p in m.group(2).split(","))):
        kind, name = part.rsplit(" ", 1)
        if kind.rstrip("?*") in TEXT_TYPES:
            fields.append(name)
    return fields


def _is_list(cls, field) -> bool:
    return re.search(rf"\w+\* {field}\b", cls.__doc__.splitlines()[0]) is not None


# Every node class of the running Python with a text field, enumerated from the module.
COVERED = sorted((cls for cls in vars(ast).values()
                  if isinstance(cls, type) and issubclass(cls, ast.AST) and text_fields(cls)),
                 key=lambda c: c.__name__)


def _all_subclasses(cls):
    for sub in cls.__subclasses__():
        yield sub
        yield from _all_subclasses(sub)


@pytest.mark.parametrize("cls", COVERED, ids=lambda c: c.__name__)
def test_s005_guardkit_reads_every_text_field_of_every_node_class(cls):
    for field in text_fields(cls):
        sentinel = f"protected_{field}_sentinel"
        node = cls(**{field: [sentinel] if _is_list(cls, field) else sentinel})
        assert sentinel in {text for _, text in kit.identifiers(node)}, (cls.__name__, field)


def test_s005_the_self_test_leaves_no_node_class_out():
    """A second enumeration, by subclass of ast.AST: every class with a text field is in COVERED."""
    by_subclass = {c for c in _all_subclasses(ast.AST) if text_fields(c)}
    assert by_subclass - set(COVERED) == set(), sorted(c.__name__ for c in by_subclass - set(COVERED))
    named = {c.__name__ for c in COVERED}
    assert {"MatchClass", "MatchAs", "MatchStar", "MatchMapping", "Global", "Nonlocal", "ImportFrom", "alias",
            "keyword", "arg", "Name", "Attribute", "FunctionDef", "AsyncFunctionDef", "ClassDef", "Constant"} <= named
    assert text_fields(ast.MatchClass) == ["kwd_attrs"] and text_fields(ast.MatchMapping) == ["rest"]


# --- whole-tree regressions: the reviewer's plant, and the other pattern forms --------------------

CLASS_PATTERN = "\n\ndef _matched(x):\n    match x:\n        case Foo(delete_experiment=y):\n            return y\n"
FORMS = {
    "class-pattern": CLASS_PATTERN,
    "mapping-rest": "\n\ndef _matched(x):\n    match x:\n        case {'k': 1, **delete_experiment}:\n            return 1\n",
    "match-as": "\n\ndef _matched(x):\n    match x:\n        case [1] as delete_experiment:\n            return 1\n",
    "match-star": "\n\ndef _matched(x):\n    match x:\n        case [1, *delete_experiment]:\n            return 1\n",
}
PLACES = [("pipeline.py", "class-pattern"), ("history.py", "class-pattern"), ("tracing/build.py", "class-pattern"),
          ("pipeline.py", "mapping-rest"), ("pipeline.py", "match-as"), ("pipeline.py", "match-star")]


@pytest.fixture
def copy(tmp_path):
    dest = tmp_path / "genie_one_eval"
    shutil.copytree(PACKAGE, dest, ignore=shutil.ignore_patterns("__pycache__"))
    assert kit.scan(dest, deletion.RULES) == []  # control before the plant
    return dest


@pytest.mark.parametrize("module,form", PLACES, ids=[f"{m}-{f}" for m, f in PLACES])
def test_s005_a_match_pattern_naming_a_deleting_method_is_found_in_the_whole_tree(copy, module, form):
    path = copy / module
    path.write_text(path.read_text() + FORMS[form])
    found = kit.scan(copy, deletion.RULES)
    assert any(f.startswith(f"{module}:") and "delete_experiment" in f and "in _matched" in f for f in found), found


# --- every guard's names are read the same way ------------------------------------------------------

GUARDS = [
    ("deletion", deletion.RULES, "delete_experiment", "deleting method"),
    ("raw HTTP", raw_http.RULES, "api_client", "raw workspace call"),
    ("F-065 sender", history_guard.RULES, "send_raw", "raw sender"),
    ("tracing API", conventions_guard.RULES, "start_span_no_context", None),
]


@pytest.mark.parametrize("guard,rules,name,label", GUARDS, ids=[g[0] for g in GUARDS])
def test_s005_a_class_pattern_naming_a_protected_name_is_found_by_every_guard(guard, rules, name, label):
    source = f"def _matched(x):\n    match x:\n        case Foo({name}=y):\n            return y\n"
    found = kit.module_scan("pipeline.py", source, rules)
    assert any(name in f and (label is None or label in f) for f in found), (guard, found)


@pytest.mark.parametrize("source", [
    "def f():\n    global delete_experiment\n",
    "def f():\n    x = 1\n    def g():\n        nonlocal x, delete_experiment\n",
    "from mlflow.delete_experiment import x\n",  # ImportFrom.module, read by part
])
def test_s005_other_text_fields_naming_a_deleting_method_are_found(source):
    assert any("delete_experiment" in f for f in kit.module_scan("pipeline.py", source, deletion.RULES)), source
