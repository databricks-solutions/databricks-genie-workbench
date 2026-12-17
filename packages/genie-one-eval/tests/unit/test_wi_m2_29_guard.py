"""WI-M2-29 AC-WI-M2-29.2 guard: data for the shared guard kit (tests/unit/guardkit.py).

The deleting capability exists only in ``history.py`` (history review r2): the API client has no
delete of its own, only ``send_raw``, and ``history._deleter`` (built only by ``clear_history``)
is the one place that names the HTTP delete verb with the raw sender. This file declares the
closed facts as data; the kit checks them over every module of the package:

- no reflection anywhere (the kit's rule, test_wi_m2_27's dunder shapes): a name is reached only
  by being written;
- ``send_raw`` named only in ``history._deleter`` and defined only at its three definitions;
- ``_deleter`` named only in ``history.py``, and built in ``clear_history``;
- the delete verb's word only in the deleter, the fake server and the schema guard's SQL tables;
- the conversations path only in ``targets/genie_one_api.py``, which names no other API path;
- ``title`` never read in ``targets/genie_one_api.py`` or ``history.py``.

Each fact has its plants, and each approved site is required (emptying one fails too).
"""

import ast
import re
import shutil
from pathlib import Path

import pytest

import genie_one_eval

from . import guardkit as kit
from .test_wi_m2_27_mlflow_allowlist import NON_MLFLOW_ALLOW, module_violations

PACKAGE = Path(genie_one_eval.__file__).resolve().parent
API_MODULE = "targets/genie_one_api.py"
HISTORY = "history.py"
CONVERSATIONS = "/api/2.0/genie/one/conversations"
RESPONSES = "/api/2.0/genie/one/responses"  # serving/genie_one_api 1.2: the ask, approved in the API module only
DELETER_SITE = (HISTORY, "_deleter")

RULES = (
    kit.ProtectedNames(
        label="raw sender", names=frozenset({"send_raw"}), approved=frozenset({DELETER_SITE}),
        definitions=frozenset({(API_MODULE, "GenieOneApi.send_raw"), (API_MODULE, "GenieOneApiClient.send_raw"),
                               ("targets/fake.py", "FakeGenieOneApi.send_raw")}),
        required=frozenset({DELETER_SITE})),
    kit.ProtectedNames(
        # The asking run's clearing body is history.clear_as_group (ADR-118 C3a); it is the one site that builds the deleter.
        label="deleter", names=frozenset({"_deleter"}), approved_modules=frozenset({HISTORY}),
        required=frozenset({(HISTORY, "clear_as_group")})),
    kit.ProtectedStrings(
        label="delete verb", exact=frozenset({"delete"}),
        approved=frozenset({DELETER_SITE,
                            ("targets/fake.py", "FakeGenieOneApi.send_raw"),  # the in-memory server's handler
                            ("store/guard.py", "_NEVER"),  # a SQL keyword the schema guard refuses
                            ("store/guard.py", "_THEN_DELETE")}),  # the SQL keyword of ADR-108's clause
        required=frozenset({DELETER_SITE})),
    kit.ProtectedStrings(label="conversations path", substrings=(CONVERSATIONS,),
                         approved_modules=frozenset({API_MODULE})),
    # serving/genie_one_api 1.2: the ask is the one other path the API module names, and only it.
    kit.ProtectedStrings(label="ask path", substrings=(RESPONSES,), approved_modules=frozenset({API_MODULE})),
    kit.ProtectedStrings(label="other API path", in_modules=frozenset({API_MODULE}),
                         patterns=(re.compile(r"/api/(?!2\.0/genie/one/(conversations|responses))"),
                                   re.compile(r"/genie/(rooms|spaces)"))),
    kit.ProtectedNames(label="title", names=frozenset({"title"}), in_modules=frozenset({API_MODULE, HISTORY})),
)


def _reflection(module: str, tree: ast.AST) -> list[str]:
    return kit.reflection_findings(module, tree, NON_MLFLOW_ALLOW.get(module, frozenset()))


def scan(root: Path, cache: dict | None = None) -> list[str]:
    return kit.scan(root, RULES, _reflection, cache=cache)


def test_wi_m2_29_guard_the_package_passes():
    assert scan(PACKAGE) == []


def test_wi_m2_29_guard_the_client_has_no_delete_of_its_own():
    from genie_one_eval.targets.fake import FakeGenieOneApi
    from genie_one_eval.targets.genie_one_api import GenieOneApi, GenieOneApiClient

    for cls in (GenieOneApi, GenieOneApiClient, FakeGenieOneApi):
        assert "delete" not in vars(cls), cls


def test_wi_m2_29_guard_only_clear_as_group_builds_the_deleter():
    """The clearing body is the only place that builds the deleter: the asking run's ``clear_as_group`` (the
    legacy clear_history and its ``_clear`` are removed, C3a)."""
    tree = ast.parse((PACKAGE / HISTORY).read_text())
    calls = [where for node, where in kit.sites(tree)
             if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "_deleter"]
    assert sorted(calls) == ["clear_as_group"]


@pytest.fixture(scope="module")
def _tree(tmp_path_factory):
    """The package copied once for this module's plants, with its control scan, and the scan's per-module
    cache (an unchanged module isn't parsed again)."""
    dest = tmp_path_factory.mktemp("m2_29") / "genie_one_eval"
    shutil.copytree(PACKAGE, dest, ignore=shutil.ignore_patterns("__pycache__"))
    cache: dict = {}
    assert scan(dest, cache) == []  # control before any plant
    return dest, cache


@pytest.fixture
def copy(_tree):
    """The copy as the control left it: each plant is an overlay on one file, put back after its case."""
    dest, cache = _tree
    before = {p: p.read_text() for p in dest.rglob("*.py")}
    yield dest
    for path, text in before.items():
        if path.read_text() != text:
            path.write_text(text)
    assert sorted(dest.rglob("*.py")) == sorted(before)  # a plant adds no file


@pytest.fixture
def scan_cache(_tree):
    return _tree[1]


def _plant(root: Path, module: str, old: str, new: str) -> None:
    path = root / module
    text = path.read_text()
    assert old in text, (module, old)
    path.write_text(text.replace(old, new, 1))


VERB = "DEL" + "ETE"  # kept off the source's own constants
HEAD = "from __future__ import annotations\n"

PLANTS = [
    # the verb anywhere but the deleter
    ("pipeline.py", HEAD, f"{HEAD}\ndef _wipe(t, url):\n    return t.request('{VERB}', url, {{}}, 1)\n",
     "delete verb: 'DELETE' in _wipe"),
    (API_MODULE, '_GET = "GET"\n', f'_GET = "GET"\n_OTHER = "{VERB.lower()}"\n', "delete verb: 'delete' in _OTHER"),
    (HISTORY, "def _group_stop(", f"def _purge(api):\n    return '{VERB}'\n\n\ndef _group_stop(", "delete verb: 'DELETE' in _purge"),
    # the raw sender named outside the deleter, in each form
    ("pipeline.py", HEAD, f"{HEAD}\ndef _send(api):\n    return api.send_raw('GET', '/x', run_id='r')\n",
     "raw sender: send_raw (attribute) in _send"),
    ("pipeline.py", HEAD, f"{HEAD}\ndef _bound(api):\n    s = api.send_raw\n    return s\n",
     "raw sender: send_raw (attribute) in _bound"),
    ("pipeline.py", HEAD, f"{HEAD}\nimport functools\n\ndef _partial(api):\n    return functools.partial(api.send_raw, 'GET')\n",
     "raw sender: send_raw (attribute) in _partial"),
    ("pipeline.py", HEAD, f"{HEAD}\nNAME = 'send_raw'\n", "raw sender: send_raw (string) in NAME"),
    ("pipeline.py", HEAD, f"{HEAD}\nfrom genie_one_eval.targets.fake import FakeGenieOneApi as A\n\nS = A.send_raw\n",
     "raw sender: send_raw (attribute) in S"),
    ("pipeline.py", HEAD, f"{HEAD}\ndef _kw(f):\n    return f(send_raw=1)\n", "raw sender: send_raw (keyword) in _kw"),
    ("pipeline.py", HEAD, f"{HEAD}\ndef _param(send_raw):\n    return 1\n", "raw sender: send_raw (name) in _param"),
    ("pipeline.py", HEAD, f"{HEAD}\nfrom genie_one_eval.targets.genie_one_api import GenieOneApiClient as send_raw\n",
     "raw sender: send_raw (import) in <module>"),
    (HISTORY, "def _group_stop(", "def _other(api):\n    return api.send_raw\n\n\ndef _group_stop(",
     "raw sender: send_raw (attribute) in _other"),
    ("store/writer.py", "    def write_raw(", "    def send_raw(self, *a):\n        return a\n\n    def write_raw(",
     "raw sender: send_raw (definition) in StoreWriter.send_raw"),
    # the deleter named outside history.py
    ("pipeline.py", HEAD, f"{HEAD}\nfrom genie_one_eval.history import _deleter\n", "deleter: _deleter (import) in <module>"),
    ("pipeline.py", HEAD, f"{HEAD}\nimport genie_one_eval.history as h\n\nD = h._deleter\n",
     "deleter: _deleter (attribute) in D"),
    # the conversations path, other API paths, title
    (API_MODULE, 'PAGE_SIZE = 100', 'ROOMS = "/api/2.0/genie/rooms"\nPAGE_SIZE = 100', "other API path"),
    (API_MODULE, 'PAGE_SIZE = 100', 'SPACES = "/api/2.0/genie/spaces/{space_id}/conversations"\nPAGE_SIZE = 100',
     "other API path"),
    ("pipeline.py", HEAD, f'{HEAD}\nP = "{CONVERSATIONS}"\n', "conversations path"),
    (API_MODULE, 'raw.get("update_time")', 'raw.get("update_time"), "t": raw.get("title")', "title: title (string)"),
    (HISTORY, "def _group_stop(", "def _t(c):\n    return c.title\n\n\ndef _group_stop(", "title: title (attribute) in _t"),
    # the approved sites emptied: the scan must notice it saw nothing (the controls' other half)
    (HISTORY, 'verb = "DELETE"', "verb = _VERB", "delete verb: the approved site _deleter wasn't seen"),
    (HISTORY, "api.send_raw(verb,", "api.request(verb,", "raw sender: the approved site _deleter wasn't seen"),
    (HISTORY, "    delete_one_owned = _deleter(api, run_id, owned=frozenset(before))", "    delete_one_owned = print",
     "deleter: the approved site clear_as_group wasn't seen"),
    # a reflective reach, through the same scan
    (HISTORY, "def _group_stop(", "def _reach(api, n):\n    return getattr(api, n)\n\n\ndef _group_stop(", "reflection: getattr"),
]


@pytest.mark.parametrize("module, old, new, expected", PLANTS, ids=[p[3] for p in PLANTS])
def test_wi_m2_29_guard_fails_on_each_plant(copy, scan_cache, module, old, new, expected):
    _plant(copy, module, old, new)
    findings = scan(copy, scan_cache)
    assert any(expected in f for f in findings), findings


# --- the reflection rule (the kit's): each reflective form ----------------------------------

REFLECTIVE = [
    ("computed getattr", "def f(api, n):\n    return getattr(api, n)('x')\n"),
    ("literal getattr", "def f(api):\n    return getattr(api, 'x')\n"),
    ("setattr", "def f(api, n, v):\n    setattr(api, n, v)\n"),
    ("delattr", "def f(api, n):\n    delattr(api, n)\n"),
    ("hasattr", "def f(api, n):\n    return hasattr(api, n)\n"),
    ("__dict__", "def f(api, n):\n    return api.__dict__[n]\n"),
    ("type dict", "def f(api, n):\n    return type(api).__dict__[n]\n"),
    ("vars()", "def f(api, n):\n    return vars(api)[n]\n"),
    ("globals()", "def f(n):\n    return globals()[n]\n"),
    ("importlib", "import importlib\n\ndef f(n):\n    return importlib.import_module(n)\n"),
    ("__import__", "def f(n):\n    return __import__(n)\n"),
    ("attrgetter", "import operator\n\ndef f(api, n):\n    return operator.attrgetter(n)(api)\n"),
    ("methodcaller", "import operator\n\ndef f(api, n):\n    return operator.methodcaller(n)(api)\n"),
]


@pytest.mark.parametrize("form,source", REFLECTIVE, ids=[r[0] for r in REFLECTIVE])
def test_wi_m2_29_rule_1_refuses_each_reflective_form_in_any_module(form, source):
    for module in ("pipeline.py", HISTORY, API_MODULE, "targets/fake.py"):
        assert kit.reflection_findings(module, ast.parse(source)), (form, module)
        assert module_violations(module, source), (form, module)  # the MLflow guard runs the same rule


def test_wi_m2_29_rule_1_holds_for_the_approved_site():
    """The control: history.py itself passes the reflection rule and the deleter's guard."""
    assert module_violations(HISTORY, (PACKAGE / HISTORY).read_text()) == []
    assert kit.module_scan(HISTORY, (PACKAGE / HISTORY).read_text(), RULES) == []
