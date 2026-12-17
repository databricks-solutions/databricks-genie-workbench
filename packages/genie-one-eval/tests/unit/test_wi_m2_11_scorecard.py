"""WI-M2-11 AC-WI-M2-11.5, .6: report/scorecard.py computes the 6 measures from scores, diagnoses
and recommendations rows only (package/diagnosis.yaml@1.3, api/openapi.yaml Measure). Synthetic data only."""

import ast
import json
import socket
import subprocess
import sys
from pathlib import Path

import pytest
from .contract_yaml import load_yaml

from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.recommendation import Recommendation, recommendation_id
from genie_one_eval.report import scorecard
from genie_one_eval.report.scorecard import compute_measures
from genie_one_eval.rules.answer import answer_check

# CD2f: each question's answer check is the one rule's, from its expectations. The fixture's
# questions: q-a, q-c and q-e are reference-SQL questions; q-b and q-d carry SQL and facts (rows_match only, never
# twice); q-1, q-2, q-3 are the scorer tests' own. A question the map names no check for is not checked.
_SQL = {"reference_sql": "SELECT 1"}
_FACTS = {"expected_facts": ["the answer states 3.9 million"]}
_EXPECT = {"q-a": _SQL, "q-b": {**_SQL, **_FACTS}, "q-c": _SQL, "q-d": {**_SQL, **_FACTS}, "q-e": _SQL,
           "q-1": _SQL, "q-2": _SQL, "q-3": _SQL, "q-x": _SQL, "q-unscored": _SQL, "q-only-facts": _FACTS}


def _checks(expectations):
    return {question: answer_check(expect) for question, expect in expectations.items()}


_REAL = compute_measures


def _compute(rows, recommendations=(), question_ids=None, *, diagnoses, answer_checks=None, judge_trusted=True):
    """compute_measures with each question's answer check from its expectations (CD2f) and the run's judge trust
    (CD2g); a test may pass its own map and trust."""
    return _REAL(rows, recommendations, question_ids, diagnoses=diagnoses,
                 answer_checks=_checks(_EXPECT) if answer_checks is None else answer_checks,
                 judge_trusted=judge_trusted)

from .helpers import DIAGNOSIS_AHEAD, ahead_of

CONTRACTS = Path(__file__).resolve().parents[4] / "contracts"
RUN = "00000000-0000-4000-8000-0000000000b2"
MEASURE_KEYS = ["id", "label", "unit", "status", "value", "evaluable", "total", "failed_question_ids"]


def _s(question_id, check_id, outcome, repeat=0, run_id=RUN):
    """A scores row as Store.scores returns it."""
    return {"run_id": run_id, "question_id": question_id, "repeat": repeat, "check_id": check_id,
            "outcome": outcome, "reason": None, "grader_kind": "exact", "probability": None,
            "grader_ref": f"exact.{check_id}@1", "evidence_json": '{"schema_version": 1}', "trace_id": None}


def _diag(question_id, category="missing_context", run_id=RUN):
    """A diagnosis (diagnosis.yaml 1.3: a miss is a question with a diagnoses row)."""
    owner, step = {"missing_context": ("curator", 2), "benchmark_fix": ("question_set_author", 4),
                   "unsupported_claim": ("source_owner", 5)}[category]
    return Diagnosis(run_id=run_id, question_id=question_id, step=step, category=category, owner_role=owner,
                     asset_ref=None, reason="A synthetic reason.", confidence="exact", provisional=True,
                     inconsistent=False, secondary=[])


def _rec(question_ids, confidence, table, effect=None):
    """A recommendation whose evidence names ``question_ids`` and whose expected effect names
    ``effect`` (the same questions by default)."""
    target, category, lever = f"table:main.synthetic.{table}", "missing_context", "comment"
    return Recommendation.model_validate({
        "recommendation_id": recommendation_id(RUN, lever, target, category), "run_id": RUN, "theme_id": None,
        "category": category, "lever": lever, "action": "add_comment", "target_ref": target,
        "owner_role": "source_owner", "owner_ref": "synthetic-owners", "proposed_content": "-- synthetic",
        "evidence": {"schema_version": 1, "category": category, "step": 2, "question_ids": question_ids, "items": []},
        "expected_effect": {"schema_version": 1, "question_ids": question_ids if effect is None else effect}, "reach": "asset",
        "prerequisites": {"schema_version": 1, "items": []}, "confidence": confidence,
        "verification_status": "pending", "rank_score": None,
    })


def _fixture():
    scores = [
        # q-a: every check passes.
        _s("q-a", "rows_match", "pass"), _s("q-a", "citation_match", "pass"), _s("q-a", "consistency", "pass"),
        # q-b: rows pass but facts fail. A miss (facts_match and consistency fail), but facts_match
        # enters no measure (in_measure false), so it passes Answer accuracy on rows_match.
        _s("q-b", "rows_match", "pass"), _s("q-b", "facts_match", "fail"), _s("q-b", "citation_match", "pass"),
        _s("q-b", "freshness", "not_evaluable"), _s("q-b", "consistency", "fail"),
        # q-c: wrong answer and wrong citation.
        _s("q-c", "rows_match", "fail"), _s("q-c", "citation_match", "fail"),
        _s("q-c", "defined_term_cited", "pass"), _s("q-c", "consistency", "pass"),
        # q-d: nothing evaluable for answer or source; AI graders uncalibrated; source_exists fails.
        _s("q-d", "rows_match", "not_evaluable"), _s("q-d", "facts_match", "not_evaluable"),
        _s("q-d", "correctness", "uncalibrated"), _s("q-d", "groundedness", "uncalibrated"),
        _s("q-d", "citation_match", "not_evaluable"), _s("q-d", "source_exists", "fail"),
        _s("q-d", "consistency", "pass"),
        # q-e: passes on repeat 0; a repeat-1 failure is not a combined verdict.
        _s("q-e", "rows_match", "pass"), _s("q-e", "consistency", "pass"),
        _s("q-e", "rows_match", "fail", repeat=1), _s("q-e", "citation_match", "fail", repeat=1),
    ]
    recommendations = [
        _rec(["q-b"], "Likely", "orders"),          # fixes a miss
        _rec(["q-c"], "Possible", "customers").to_row(),  # a row; Possible doesn't count
        _rec(["q-a"], "Likely", "products"),        # q-a isn't a miss
    ]
    # The misses are the diagnosed questions (diagnosis.yaml 1.3): q-b, q-c, and q-d as a row.
    diagnoses = [_diag("q-b"), _diag("q-c"), _diag("q-d").to_row()]
    return scores, recommendations, diagnoses


EXPECTED = [
    {"id": "answer_accuracy", "label": "Answer accuracy", "unit": "questions", "status": "computed",
     "value": 0.75, "evaluable": 4, "total": 5, "failed_question_ids": ["q-c"]},
    {"id": "source_quality", "label": "Source quality", "unit": "questions", "status": "computed",
     "value": 2 / 3, "evaluable": 3, "total": 5, "failed_question_ids": ["q-c"]},
    {"id": "consistency", "label": "Consistency", "unit": "questions", "status": "computed",
     "value": 0.8, "evaluable": 5, "total": 5, "failed_question_ids": ["q-b"]},
    {"id": "conversation_quality", "label": "Conversation quality", "unit": "questions", "status": "not_run",
     "value": None, "evaluable": 0, "total": 5, "failed_question_ids": []},
    {"id": "fix_confidence", "label": "Fix confidence", "unit": "misses", "status": "computed",
     "value": 1 / 3, "evaluable": 3, "total": 3, "failed_question_ids": ["q-c", "q-d"]},
    {"id": "context_readiness", "label": "Context readiness", "unit": "questions", "status": "not_run",
     "value": None, "evaluable": 0, "total": 5, "failed_question_ids": []},
]


@pytest.mark.skipif(not CONTRACTS.is_dir(), reason="contract files are not in this checkout")
def test_wi_m2_11_check_and_measure_tables_match_diagnosis_yaml():
    contract = load_yaml(CONTRACTS / "package" / "diagnosis.yaml")
    ahead = ahead_of(contract, DIAGNOSIS_AHEAD)  # earlier_conversation, while the file in force is before 1.5
    assert {k: v for k, v in scorecard.CHECKS.items() if k not in ahead} == {
        c["id"]: (c["tier"], c["measure"], c.get("in_measure", True)) for c in contract["check_ids"]}
    assert scorecard.MEASURES == tuple((m["id"], m["label"], m["unit"], m["m2"]) for m in contract["measures"])


# The version as the file on disk says, read here, not through helpers (the switch being checked).
DIAGNOSIS_ON_DISK = tuple(int(p) for p in str(
    load_yaml(CONTRACTS / "package" / "diagnosis.yaml")["version"]).split("."))


@pytest.mark.xfail(DIAGNOSIS_ON_DISK < (1, 5), strict=True, reason="diagnosis 1.5 isn't the contract in force yet")
def test_wi_m2_11_the_contract_in_force_lists_earlier_conversation_with_no_measure():
    """Proves this file's loader read 1.5 or later when it is in force: fails on 1.4, passes on 1.6."""
    checks = {c["id"]: c for c in load_yaml(CONTRACTS / "package" / "diagnosis.yaml")["check_ids"]}
    assert (checks["earlier_conversation"]["tier"], checks["earlier_conversation"]["measure"]) == ("exact", None)


@pytest.mark.skipif(not CONTRACTS.is_dir(), reason="contract files are not in this checkout")
def test_wi_m2_11_measures_have_the_api_measure_shape():
    api = load_yaml(CONTRACTS / "api" / "openapi.yaml")
    schema = api["components"]["schemas"]["Measure"]
    scores, recs, diags = _fixture()
    for m in _compute(scores, recs, diagnoses=diags):
        assert list(m) == MEASURE_KEYS and set(schema["required"]) == set(m)
        assert m["id"] in schema["properties"]["id"]["enum"]
        assert m["status"] in schema["properties"]["status"]["enum"]
        assert m["unit"] in schema["properties"]["unit"]["enum"]


def test_wi_m2_11_scorecard_returns_the_6_measures_from_fixture_rows():
    scores, recs, diags = _fixture()
    assert _compute(scores, recs, diagnoses=diags) == EXPECTED


def test_wi_m2_11_a_question_passes_a_measure_only_when_every_evaluable_check_passes():
    rows = [_s("q-1", "citation_match", "pass"), _s("q-1", "defined_term_cited", "fail"),
            _s("q-2", "citation_match", "pass"), _s("q-2", "freshness", "not_evaluable")]
    (sq,) = [m for m in _compute(rows, diagnoses=[]) if m["id"] == "source_quality"]
    assert (sq["evaluable"], sq["value"], sq["failed_question_ids"]) == (2, 0.5, ["q-1"])


FACTS_ROWS = [_s("q-1", "rows_match", "pass"), _s("q-1", "facts_match", "fail"),
              _s("q-2", "rows_match", "not_evaluable"), _s("q-2", "facts_match", "fail"),
              _s("q-3", "rows_match", "fail"), _s("q-3", "facts_match", "not_evaluable")]
# As F-038 places them: a facts-only miss at step 5 (Unsupported claim), q-3's row miss elsewhere.
FACTS_DIAGNOSES = [_diag("q-1", "unsupported_claim"), _diag("q-2", "unsupported_claim"), _diag("q-3")]
FACTS_CHECKS = _checks({**_EXPECT, "q-2": _FACTS})  # CD2f: q-2 is a facts-only question (no reference SQL)


def test_wi_m2_11_wi_m2_05_a_facts_fail_is_a_miss_and_counts_in_accuracy_only_without_sql():
    # CD2f: a question with reference SQL is graded by rows_match only, so q-1's facts fail
    # is a miss but not a second answer verdict. q-2 has no SQL, so its confirmed facts are its one answer check:
    # its facts fail is a wrong answer. diagnosis.yaml 1.2 still gives facts_match in_measure false; the answer
    # rule, not that flag, decides answer accuracy.
    by = {m["id"]: m for m in _compute(FACTS_ROWS, diagnoses=FACTS_DIAGNOSES, answer_checks=FACTS_CHECKS)}
    aa, fix = by["answer_accuracy"], by["fix_confidence"]
    assert (aa["evaluable"], aa["value"], aa["failed_question_ids"]) == (3, 1 / 3, ["q-2", "q-3"])
    assert (fix["evaluable"], fix["failed_question_ids"]) == (3, ["q-1", "q-2", "q-3"])  # all three are misses


def test_wi_m2_11_the_answer_rule_not_in_measure_decides_answer_accuracy(monkeypatch):
    # CD2f: answer accuracy reads the one check the rule names per question; the in_measure flag no longer decides
    # it. Marking facts in or out, and rows out, leaves the figure as the rule makes it.
    monkeypatch.setitem(scorecard.CHECKS, "facts_match", ("exact", "answer_accuracy", True))
    (aa,) = [m for m in _compute(FACTS_ROWS, diagnoses=FACTS_DIAGNOSES, answer_checks=FACTS_CHECKS)
             if m["id"] == "answer_accuracy"]
    assert (aa["evaluable"], aa["value"], aa["failed_question_ids"]) == (3, 1 / 3, ["q-2", "q-3"])
    monkeypatch.setitem(scorecard.CHECKS, "rows_match", ("exact", "answer_accuracy", False))
    monkeypatch.setitem(scorecard.CHECKS, "facts_match", ("exact", "answer_accuracy", False))
    (aa,) = [m for m in _compute(FACTS_ROWS, diagnoses=FACTS_DIAGNOSES, answer_checks=FACTS_CHECKS)
             if m["id"] == "answer_accuracy"]
    assert (aa["status"], aa["evaluable"]) == ("computed", 3)


def test_wi_m2_11_uncalibrated_results_count_in_no_measure():
    # Even on a check that maps to a measure, an uncalibrated result is not a verdict.
    rows = [_s("q-1", "rows_match", "uncalibrated"), _s("q-1", "facts_match", "uncalibrated"),
            _s("q-1", "correctness", "uncalibrated"), _s("q-2", "rows_match", "pass")]
    (aa,) = [m for m in _compute(rows, diagnoses=[]) if m["id"] == "answer_accuracy"]
    assert (aa["evaluable"], aa["total"], aa["value"], aa["failed_question_ids"]) == (1, 2, 1.0, [])


def test_wi_m2_11_ai_and_decision_tier_checks_count_in_no_measure(monkeypatch):
    # Should the contract map an ai or decision check to a measure, it still counts in none.
    monkeypatch.setitem(scorecard.CHECKS, "groundedness", ("ai", "answer_accuracy", True))
    monkeypatch.setitem(scorecard.CHECKS, "definition_agreement", ("decision", "source_quality", True))
    rows = [_s("q-1", "groundedness", "fail"), _s("q-1", "definition_agreement", "fail"),
            _s("q-2", "rows_match", "pass"), _s("q-2", "citation_match", "pass")]
    by_id = {m["id"]: m for m in _compute(rows, diagnoses=[])}
    for mid in ("answer_accuracy", "source_quality"):
        assert (by_id[mid]["evaluable"], by_id[mid]["value"], by_id[mid]["failed_question_ids"]) == (1, 1.0, [])


def test_wi_m2_11_value_is_null_and_status_no_evaluable_when_nothing_is_evaluable():
    rows = [_s("q-1", "rows_match", "not_evaluable"), _s("q-1", "citation_match", "not_evaluable"),
            _s("q-1", "consistency", "not_evaluable"), _s("q-1", "correctness", "uncalibrated")]
    for m in _compute(rows, diagnoses=[]):
        assert m["value"] is None and m["evaluable"] == 0 and m["failed_question_ids"] == []
        expected_status = "not_run" if m["id"] in ("conversation_quality", "context_readiness") else "no_evaluable"
        assert m["status"] == expected_status
        assert m["total"] == (0 if m["id"] == "fix_confidence" else 1)


def test_wi_m2_11_not_run_measures_stay_not_run_even_with_their_checks_scored():
    rows = [_s("q-1", "source_exists", "pass"), _s("q-2", "source_exists", "fail")]
    (cr,) = [m for m in _compute(rows, diagnoses=[]) if m["id"] == "context_readiness"]
    assert cr == {"id": "context_readiness", "label": "Context readiness", "unit": "questions", "status": "not_run",
                  "value": None, "evaluable": 0, "total": 2, "failed_question_ids": []}


def test_wi_m2_11_fix_confidence_is_the_share_of_misses_with_a_likely_recommendation():
    # AC-WI-M2-11.6 (diagnosis.yaml 1.3): a miss is a question with a diagnoses row, a Benchmark fix
    # included; the link is expected_effect.question_ids, never evidence.question_ids.
    rows = [_s(q, "rows_match", "fail") for q in ("q-1", "q-2", "q-3", "q-4", "q-6")] + [_s("q-5", "rows_match", "pass")]
    diagnoses = [_diag("q-1"), _diag("q-2").to_row(), _diag("q-3"), _diag("q-4", "benchmark_fix")]  # q-6: no rule placed it
    recs = [_rec(["q-1", "q-2"], "Likely", "orders").to_row(),  # one recommendation, two misses
            _rec(["q-3"], "Possible", "customers"),  # Possible doesn't count
            _rec(["q-4"], "Likely", "invoices", effect=[]),  # names q-4 as evidence only: no link
            _rec(["q-5"], "Likely", "products"),  # not a miss: counts nowhere
            _rec(["q-6"], "Likely", "returns")]  # q-6 isn't a miss, so this counts nowhere either
    (fc,) = [m for m in _compute(rows, recs, diagnoses=diagnoses) if m["id"] == "fix_confidence"]
    assert fc == {"id": "fix_confidence", "label": "Fix confidence", "unit": "misses", "status": "computed",
                  "value": 0.5, "evaluable": 4, "total": 4, "failed_question_ids": ["q-3", "q-4"]}


def test_wi_m2_11_a_recommendation_links_to_a_miss_through_its_expected_effect():
    rows = [_s("q-1", "rows_match", "fail"), _s("q-2", "rows_match", "fail")]
    diagnoses = [_diag("q-1"), _diag("q-2")]
    recs = [_rec([], "Likely", "orders", effect=["q-2"])]  # expected to flip q-2; no evidence names it
    (fc,) = [m for m in _compute(rows, recs, diagnoses=diagnoses) if m["id"] == "fix_confidence"]
    assert (fc["evaluable"], fc["value"], fc["failed_question_ids"]) == (2, 0.5, ["q-1"])


def test_wi_m2_11_a_failed_question_with_no_diagnosis_is_not_a_miss():
    rows = [_s("q-1", "rows_match", "fail"), _s("q-2", "rows_match", "fail")]
    by = {m["id"]: m for m in _compute(rows, diagnoses=[])}
    assert (by["fix_confidence"]["status"], by["fix_confidence"]["evaluable"]) == ("no_evaluable", 0)
    assert by["answer_accuracy"]["failed_question_ids"] == ["q-1", "q-2"]  # still failed for accuracy
    by = {m["id"]: m for m in _compute(rows, diagnoses=[_diag("q-2", "benchmark_fix")])}
    assert (by["fix_confidence"]["evaluable"], by["fix_confidence"]["failed_question_ids"]) == (1, ["q-2"])


def test_wi_m2_11_diagnoses_are_required_and_from_the_same_run():
    rows = [_s("q-1", "rows_match", "fail")]
    with pytest.raises(TypeError, match="diagnoses"):
        _compute(rows)  # forgetting them fails, never Fix confidence over no misses
    with pytest.raises(ValueError, match="run_id"):
        _compute(rows, diagnoses=[_diag("q-1", run_id="11111111-0000-4000-8000-000000000000")])
    bad = {**_diag("q-1").to_row(), "secondary_json": '{"schema_version": 9, "items": []}'}
    with pytest.raises(ValueError, match="secondary_json"):
        _compute(rows, diagnoses=[bad])


def test_wi_m2_11_total_counts_the_runs_questions_and_rows_must_be_one_run():
    scores, recs, diags = _fixture()
    measures = _compute(scores, recs, diagnoses=diags, question_ids=["q-a", "q-b", "q-c", "q-d", "q-e", "q-unscored"])
    assert {m["id"]: m["total"] for m in measures if m["unit"] == "questions"} == dict.fromkeys(
        ["answer_accuracy", "source_quality", "consistency", "conversation_quality", "context_readiness"], 6)
    only_a = {m["id"]: m for m in _compute(scores, recs, diagnoses=diags, question_ids=["q-a"])}
    assert only_a["answer_accuracy"]["evaluable"] == 1 and only_a["fix_confidence"]["evaluable"] == 0
    with pytest.raises(ValueError, match="run_id"):
        _compute(scores + [_s("q-x", "rows_match", "pass", run_id="another-run")], recs, diagnoses=diags)


_FORBIDDEN = ("mlflow", "requests", "httpx", "urllib", "urllib3", "http", "socket", "databricks", "aiohttp", "openai")


def test_wi_m2_11_scorecard_source_imports_no_mlflow_or_network_module():
    source = Path(scorecard.__file__).read_text()
    imported = set()
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            imported |= {a.name.split(".")[0] for a in node.names}
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.add(node.module.split(".")[0])
        elif isinstance(node, ast.Call) and getattr(node.func, "id", None) == "__import__":
            imported.add("__import__")
    assert not imported & set(_FORBIDDEN) and "__import__" not in imported


def test_wi_m2_11_importing_the_scorecard_loads_no_mlflow():
    code = (
        "import json, sys\n"
        "import genie_one_eval.report.scorecard\n"
        f"bad = sorted(m for m in sys.modules if m.split('.')[0] in {('mlflow', 'databricks', 'requests', 'httpx')!r})\n"
        "print(json.dumps(bad))\n"
    )
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=60, check=True)
    assert json.loads(out.stdout.strip().splitlines()[-1]) == []


def test_wi_m2_11_scorecard_runs_with_sockets_blocked(monkeypatch):
    def refuse(*args, **kwargs):
        raise AssertionError("the scorecard opened a network connection")

    for name in ("create_connection", "getaddrinfo", "gethostbyname"):
        monkeypatch.setattr(socket, name, refuse)
    monkeypatch.setattr(socket.socket, "connect", refuse)
    monkeypatch.setattr(socket.socket, "connect_ex", refuse)
    scores, recs, diags = _fixture()
    assert _compute(scores, recs, diagnoses=diags) == EXPECTED
