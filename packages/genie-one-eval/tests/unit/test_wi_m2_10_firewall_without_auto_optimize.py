"""The leakage firewall works in an environment without Auto-Optimize.

The evaluation job ships the engine's wheel and no ``genie_space_optimizer``, so a firewall that
imported Auto-Optimize refused every proposal ``firewall_error`` on dev. Two checks, both on the
engine package as the job runs it:

- **run-time imports, by allow-list** (data for the shared guard kit): the engine imports
  ``genie_space_optimizer`` at one site only, ``scorers/ai.py`` ``_route_completion`` (the AI
  graders' and, from F-049, the drafter's one client, route and completion call: ADR-020's route
  contract in backend/tests/test_llm_route_contract.py requires that call in that file). Every other import, in any form, anywhere in the engine is refused,
  the firewall's included. Reflective imports are refused package-wide by test_wi_m2_27.
- **behaviour**: in a process where ``genie_space_optimizer`` can't be imported, F-049's gate
  (``firewall.gate``, which replaced F-039's check) still passes a clean template and refuses a
  question's text as ``corpus_text``, never ``gate_error``.

Scope: a lint against drift and accidental reach, not a runtime security boundary (guardkit's note).
"""

import subprocess
import sys
from pathlib import Path

import pytest

import genie_one_eval

from . import guardkit as kit

PACKAGE = Path(genie_one_eval.__file__).resolve().parent
GRADER_SITE = ("scorers/ai.py", "_route_completion")
RULES = (
    kit.ProtectedImports(label="Auto-Optimize at run time", modules=frozenset({"genie_space_optimizer"}),
                         approved=frozenset({GRADER_SITE}), required=frozenset({GRADER_SITE})),
)


def test_wi_m2_10_the_engine_imports_auto_optimize_only_at_the_ai_graders_site():
    assert kit.scan(PACKAGE, RULES) == []


IMPORT_FORMS = [
    ("recommend/firewall.py", "def check(t, corpus):\n    from genie_space_optimizer.optimization import leakage\n"),
    ("recommend/firewall.py", "from genie_space_optimizer.optimization.leakage import BenchmarkCorpus\n"),
    ("recommend/leak_check.py", "import genie_space_optimizer.optimization.leakage as leakage\n"),
    ("pipeline.py", "import genie_space_optimizer\n"),
    ("pipeline.py", "from genie_space_optimizer import optimization\n"),
    ("scorers/ai.py", "def other():\n    from genie_space_optimizer.optimization import llm_client\n"),  # right module, another site
    ("scorers/ai.py", "from genie_space_optimizer.optimization import llm_route\n"),  # module level: loads at import
]


@pytest.mark.parametrize("module,source", IMPORT_FORMS, ids=[f"{m}:{s.splitlines()[-1].strip()[:40]}" for m, s in IMPORT_FORMS])
def test_wi_m2_10_each_auto_optimize_import_outside_the_graders_site_is_refused(module, source):
    assert any("Auto-Optimize at run time" in f for f in kit.module_scan(module, source, RULES)), source


def test_wi_m2_10_the_graders_site_itself_is_not_a_finding():  # the rule's control
    source = ("def _route_completion(w, endpoint, messages):\n"
              "    from genie_space_optimizer.optimization import llm_client, llm_route\n")
    assert kit.module_scan("scorers/ai.py", source, RULES) == []
    # The old site is no longer approved: an import back in LlmGrader.grade is a finding.
    old = ("class LlmGrader:\n    def grade(self):\n"
           "        from genie_space_optimizer.optimization import llm_client, llm_route\n")
    assert kit.module_scan("scorers/ai.py", old, RULES) != []


# The job's environment, offline: any genie_space_optimizer import raises, as on dev.
_WITHOUT_AUTO_OPTIMIZE = r'''
import importlib.abc, sys

class _NoAutoOptimize(importlib.abc.MetaPathFinder):
    def find_spec(self, name, path=None, target=None):
        if name == "genie_space_optimizer" or name.startswith("genie_space_optimizer."):
            raise ModuleNotFoundError(f"No module named {name!r}")
        return None

for name in [n for n in sys.modules if n.split(".")[0] == "genie_space_optimizer"]:
    del sys.modules[name]
sys.meta_path.insert(0, _NoAutoOptimize())

import datetime as dt

from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.observation import Column, Observation, QueryResult
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.recommend import firewall, levers
from genie_one_eval.recommend.artifact import LeverContext
from genie_one_eval.recommend.corpus import build_corpus

RUN = "00000000-0000-4000-8000-0000000000a1"
question = "How much net revenue did the northern stores book in October?"
result = QueryResult(item_id="i1", columns=[Column(name="region"), Column(name="revenue")], row_count=1,
                     rows_sample=[["EMEA", 12.5]], rows_hash="h")
observation = Observation(run_id=RUN, question_id="q-1", repeat=1, identity="app", status="completed",
                          asked_at=dt.datetime(2026, 10, 1, tzinfo=dt.timezone.utc), polls=1, final_answer="ok",
                          result=[result])
corpus = build_corpus([Question(id="q-1", question=question)], [observation], {})
clean = levers.build(Diagnosis(
    run_id=RUN, question_id="q-1", step=2, category="stale_context",
    owner_role="source_owner", asset_ref="table:main.sales.orders", reason="A synthetic reason.",
    confidence="exact", provisional=True, inconsistent=False, secondary=[]), None, LeverContext())
print(firewall.gate(clean.content, corpus, lever=clean.lever, owner_role="source_owner",
                    identifiers=clean.identifiers, current_text=clean.current_text),
      firewall.gate(f"Context: {question}", corpus, lever="page", owner_role="curator"))
print(sorted(n for n in sys.modules if n.split(".")[0] == "genie_space_optimizer"))
'''


def test_wi_m2_10_the_firewall_decides_without_auto_optimize_installed():
    r = subprocess.run([sys.executable, "-c", _WITHOUT_AUTO_OPTIMIZE], capture_output=True, text=True)
    assert r.returncode == 0, r.stderr
    decisions, loaded = r.stdout.splitlines()
    assert decisions == "None corpus_text", r.stdout  # never gate_error
    assert loaded == "[]"
