"""Deletion is a protected capability by name (qa's W-4 rerun on 6032bf7b, survivor S-3; the lead's
decision-w4-rerun-survivors.md): data for the shared guard kit (tests/unit/guardkit.py).

qa's survivor: ``w.experiments.delete_experiment(e)``, the SDK's typed call, deletes every trace in
the experiment and skips replace_trace's owner check, and no guard named it. So, as for F-065's
deleter and raw HTTP: no name of a deleting method's shape is written anywhere in the engine
package, in any reference form (call, attribute, alias, import, keyword, a definition, a string as
getattr takes it), outside the two deleting sites:
- history.py's conversation deleter: ``_deleter`` builds ``delete_one``, and only ``_clear``
  (``clear_history``'s body) holds and calls it (test_wi_m2_29_guard pins that pairing);
- tracing/build.py ``replace_trace``: ``delete_traces``, after the owner check.

The shape is a deleting method's name, ``delete``, ``purge``, ``trash`` or ``permanent_delete``
(the SDK's ``trash_space``, ``trash_alert``, ``trash`` and ``permanent_delete``; the human's guard-scope
ruling of 2026-11-02), alone or followed by ``_<words>``, leading underscores allowed. Evasive
spellings (computed or encoded names) are out of scope by that ruling. Every routine of that start in the installed databricks-sdk services and
MLflow fits it (checked below), so the shape can't miss one of theirs. Words that only start like it
(``deleted``, ``DELETE``, ``deletePage``) aren't method names in either library and stay free.
``delete_failed`` fits the shape but names nothing: it is a reason code (uc
preflight.genie_one_history), checked below to name no method either library has.

Scope: a lint against drift and accidental reach, not a runtime security boundary (guardkit's note).
"""

import importlib
import inspect
import pkgutil
import re
from pathlib import Path

import pytest

import genie_one_eval

from . import guardkit as kit

PACKAGE = Path(genie_one_eval.__file__).resolve().parent
# The asking run's clearing, as the group (C3a), is the one site that holds and calls the deleter.
DELETER_SITES = frozenset({("history.py", "_deleter"), ("history.py", "clear_as_group")})
TRACE_SITE = ("tracing/build.py", "replace_trace")
DELETING_SITES = DELETER_SITES | {TRACE_SITE}
DELETING_NAME = re.compile(r"_*(delete|purge|trash|permanent_delete)(_[a-z0-9_]*)?")
NOT_NAMES = frozenset({"delete_failed"})  # a reason code (uc preflight.genie_one_history.reason)

RULES = (
    kit.ProtectedNames(label="deleting method", patterns=(DELETING_NAME,), not_names=NOT_NAMES,
                       approved=DELETING_SITES, required=DELETING_SITES),
)


def test_s005_the_engine_names_a_deleting_method_only_at_the_two_deleters():
    assert kit.scan(PACKAGE, RULES) == []


# --- the shape covers both libraries' deleting methods ---------------------------------------------


def _routines_named_like_deleting():
    import databricks.sdk.service as service
    import mlflow
    import mlflow.genai

    start = re.compile(r"_*(delete|purge|trash|permanent_delete)", re.I)
    found = set()
    owners = [cls for mod in pkgutil.iter_modules(service.__path__)
              for _, cls in inspect.getmembers(importlib.import_module(f"databricks.sdk.service.{mod.name}"),
                                               inspect.isclass)]
    for owner in [*owners, mlflow, mlflow.genai, mlflow.MlflowClient]:
        for name in dir(owner):
            if start.match(name) and inspect.isroutine(getattr(owner, name, None)):
                found.add(name)
    return found


def test_s005_every_sdk_and_mlflow_deleting_method_has_the_protected_shape():
    found = _routines_named_like_deleting()
    assert {"delete_experiment", "delete_traces", "delete", "delete_run"} <= found  # the libraries were read
    assert {"trash", "trash_space", "trash_alert", "permanent_delete"} <= found  # and the other deleting verbs
    assert sorted(n for n in found if not DELETING_NAME.fullmatch(n)) == []


def test_s005_the_declared_exceptions_name_no_deleting_method():
    assert NOT_NAMES.isdisjoint(_routines_named_like_deleting())


# --- negative fixtures: qa's S-3, and each reference form -----------------------------------------

S3_DELETE_EXPERIMENT = "def _drop(w, e):\n    return w.experiments.delete_experiment(e)\n"  # qa's S-3


def test_s005_qas_delete_experiment_plant_is_refused():
    found = kit.module_scan("pipeline.py", S3_DELETE_EXPERIMENT, RULES)
    assert any("deleting method: delete_experiment (attribute)" in f for f in found), found


@pytest.mark.parametrize("source", [
    "def _drop(w, s):\n    return w.genie.trash_space(s)\n",
    "def _drop(w, a):\n    return w.alerts.trash_alert(a)\n",
    "def _drop(w, d):\n    return w.lakeview.trash(d)\n",
], ids=["trash_space", "trash_alert", "trash"])
def test_s005_a_trash_method_is_refused(source):
    """The human's guard-scope ruling: the SDK's trash calls are deleting methods too."""
    assert any("deleting method: trash" in f for f in kit.module_scan("pipeline.py", source, RULES)), source


def test_s005_a_permanent_delete_method_is_refused():
    source = "def _drop(w, p):\n    return w.workspace.permanent_delete(p)\n"
    assert any("deleting method: permanent_delete" in f for f in kit.module_scan("pipeline.py", source, RULES))


DELETING_FORMS = [
    ("pipeline.py", "import mlflow\nmlflow.delete_experiment(e)\n"),
    ("pipeline.py", "from mlflow import delete_experiment\n"),
    ("pipeline.py", "from mlflow import delete_run as d\n"),
    ("pipeline.py", "def f(c, t):\n    return c.delete_traces('1', trace_ids=[t])\n"),
    ("pipeline.py", "def f(w, p):\n    return w.files.delete(p)\n"),  # the bare verb, an SDK service method
    ("pipeline.py", "def f(w, n):\n    return w.apps.delete_and_wait(n)\n"),
    ("pipeline.py", "def f(c, r):\n    return c.purge_runs(r)\n"),
    ("pipeline.py", "def f(c, r):\n    return c._delete_trace(r)\n"),  # a private one
    ("pipeline.py", "import functools\ndef f(c):\n    return functools.partial(c.delete_experiment, '1')\n"),
    ("pipeline.py", "def f(c):\n    drop = c.delete_experiment\n    return drop\n"),
    ("pipeline.py", "def f(g, c):\n    return g(c, 'delete_experiment')\n"),  # a literal, as getattr takes it
    ("pipeline.py", "def f(c):\n    return c(delete_traces=True)\n"),  # a keyword
    ("pipeline.py", "def delete_all(c):\n    return c\n"),  # a definition
    ("tracing/build.py", "def other(c, t):\n    return c.delete_traces('1', trace_ids=[t])\n"),  # right module, another site
    ("history.py", "def _stop(api):\n    return api.delete_conversation('c')\n"),  # right module, another site
    ("scorers/run.py", "def f(c, e, t):\n    return c.delete_trace_tag(t, 'k')\n"),
]


@pytest.mark.parametrize("module,source", DELETING_FORMS, ids=[f[1][:48] for f in DELETING_FORMS])
def test_s005_each_deleting_form_outside_its_site_is_refused(module, source):
    assert any("deleting method" in f for f in kit.module_scan(module, source, RULES)), source


@pytest.mark.parametrize("module,source", [
    ("history.py", "def _stop(deleted=0):\n    return {'deleted': deleted}\n"),  # the record's count
    ("store/guard.py", "_NEVER = frozenset({'DROP', 'DELETE'})\n"),  # SQL words
    ("tracing/gateway_join.py", "ACTIONS = ('deletePage', 'deletePageAssetLink')\n"),  # audit action names
    ("targets/genie_one_api.py", "DELETE_FAILED = 'delete_failed'\n"),  # the reason code
    ("history.py", "def _deleter(api):\n    def delete_one(c):\n        api.send_raw('DELETE', c)\n    return delete_one\n"),
    ("tracing/build.py", "def replace_trace(c, t):\n    return c.delete_traces('1', trace_ids=[t])\n"),
])
def test_s005_other_words_and_the_two_deleters_are_not_findings(module, source):
    assert kit.module_scan(module, source, RULES) == []
