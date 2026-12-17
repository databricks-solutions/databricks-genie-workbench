"""qa's oracle for Answer accuracy (the human's CD2f and CD2g).

The fixture has the shape of the first dev run (terminal path, before the reference-data grant):
every question passed on `citation_match` while `rows_match` was `not_evaluable` (`reference_failed`),
and the run header showed "Accuracy: 100% (5 of 5 evaluable)". A question counts toward Answer accuracy only when its
one answer verdict exists, so that run has no evaluable question.

The rule, from api 1.91's answer accuracy description (CD2f, CD2g):
- a question with reference SQL is graded by its rows_match verdict, unchanged;
- a question without reference SQL but with confirmed expected facts is graded by the ADR-030 chain: a facts_match fail
  is wrong; facts_match values_found hands the verdict to the Correctness judge, whose combined verdict passes only
  when every repeat's verdict passes, and fails when any repeat fails;
- that chain counts whatever the run's Correctness judge's calibration (amends CD2g: the
  facts are human ground truth, so no calibration gate);
- a question with neither reference SQL nor confirmed facts is not checked and counts in no figure.

This oracle is written from that wording and imports no engine or backend code. The backend reads the fixture through
its own store reads: only the SQL entry point (`genie_one_eval_store._rows_or_empty`) is replaced, answering by table,
and the combined score rows carry their question's expectations and the run's calibration, as the store's join does.
The backend's figure must equal the oracle's for every case. A query the fake doesn't know raises LookupError.
"""

from __future__ import annotations

import copy
import json
import re
from pathlib import Path

import pytest

FIXTURE = Path(__file__).parent / "fixtures" / "m1_run_rows_not_evaluable.json"
SQL = json.dumps({"schema_version": 1, "reference_sql": "SELECT 1"})
TRUST_MIN_PAIRS = 30  # PRD-F4.3 (benchmark.yaml calibration.min_pairs)
TRUST_KAPPA = 0.7  # PRD-F4.3 (the bar)
CALIBRATED = {"status": "calibrated", "reason": None, "pairs": 30, "kappa": 0.9}
UNCALIBRATED = {"status": "uncalibrated", "reason": "below_bar", "pairs": 30, "kappa": 0.2}


def _fixture() -> dict:
    return json.loads(FIXTURE.read_text(encoding="utf-8"))


def answer_check(question: dict) -> str | None:
    """From the contract's wording: reference SQL -> rows_match; else confirmed facts -> facts_match; else None."""
    expectations = json.loads(question.get("expectations_json") or "{}")
    sql = expectations.get("reference_sql")
    if isinstance(sql, str) and sql.strip():
        return "rows_match"
    facts = expectations.get("expected_facts") or []
    if any(isinstance(fact, str) and fact.strip() for fact in facts):
        return "facts_match"
    return None


def trusted(calibration: dict | None) -> bool:
    """From the contract's wording: calibrated, at least the minimum pairs, kappa at or above the bar."""
    if calibration is None or calibration.get("status") != "calibrated":
        return False
    return calibration.get("pairs", 0) >= TRUST_MIN_PAIRS and calibration.get("kappa", -1) >= TRUST_KAPPA


def _judge_verdict(evidence: dict) -> str | None:
    """A judge's combined verdict: pass when every repeat passes, fail when any fails, else none."""
    verdicts = evidence.get("verdicts")
    values = list(verdicts.values()) if verdicts else []
    if not values or any(v not in ("pass", "fail") for v in values):
        return None
    return "pass" if all(v == "pass" for v in values) else "fail"


def _verdict(check: str | None, rows: dict[str, dict], counts: bool) -> str | None:
    """One question's verdict from its combined rows (by check id)."""
    if check is None:
        return None
    if check == "rows_match":  # reference SQL: graded by rows_match alone, whatever the judge's trust
        row = rows.get("rows_match")
        return row["outcome"] if row and row["outcome"] in ("pass", "fail") else None
    # Lane B8 (amends CD2g): the ADR-030 chain grades human ground truth, so it counts whatever the judge's trust.
    facts = rows.get("facts_match")
    if facts is None:
        return None
    if facts["outcome"] == "fail":
        return "fail"
    if facts["outcome"] == "not_evaluable" and facts.get("reason") == "values_found":
        judged = rows.get("correctness")
        return _judge_verdict(json.loads(judged["evidence_json"] or "{}")) if judged else None
    return None


def oracle(doc: dict) -> dict:
    """The answer accuracy figure, from the combined rows, the questions' expectations and the run's calibration."""
    counts = trusted(doc.get("calibration"))
    checks = {q["question_id"]: answer_check(q) for q in doc["questions"]}
    rows_by_question: dict[str, dict[str, dict]] = {}
    for s in doc["combined_scores"]:
        rows_by_question.setdefault(s["question_id"], {})[s["check_id"]] = s
    verdicts = {}
    for qid in checks:
        verdict = _verdict(checks[qid], rows_by_question.get(qid, {}), counts)
        if verdict is not None:
            verdicts[qid] = verdict
    evaluable = list(verdicts)
    passed = [q for q in evaluable if verdicts[q] == "pass"]
    return {"value": len(passed) / len(evaluable) if evaluable else None,
            "evaluable": len(evaluable), "total": len(doc["questions"])}


def _set(doc: dict, check_id: str, outcomes: dict[str, str]) -> dict:
    doc = copy.deepcopy(doc)
    for s in doc["combined_scores"] + doc["repeat_scores"]:
        if s["check_id"] == check_id and s["question_id"] in outcomes:
            s["outcome"] = outcomes[s["question_id"]]
            s["reason"] = {"pass": None, "fail": "rows_differ"}.get(s["outcome"], s["reason"])
    return doc


def _with_question(doc: dict, qid: str, expectations: dict, rows: list[dict], calibration: dict | None = None) -> dict:
    """The fixture with one question's expectations and combined rows replaced by engine-real ones."""
    doc = copy.deepcopy(doc)
    for q in doc["questions"]:
        if q["question_id"] == qid:
            q["expectations_json"] = json.dumps(expectations)
    doc["combined_scores"] = [s for s in doc["combined_scores"] if s["question_id"] != qid] + [
        {"run_id": doc["run"]["run_id"], "question_id": qid, "check_id": check, "outcome": outcome, "reason": reason,
         "evidence_json": None if evidence is None else json.dumps(evidence)}
        for check, outcome, reason, evidence in rows]
    if calibration is not None:
        doc["calibration"] = calibration
    return doc


FACTS = {"schema_version": 1, "expected_facts": ['net revenue was "EMEA"']}
# The engine's outcomes for a chat question: a facts_match fail; values_found with a judge; and the judge's combined
# verdict, as attribution/combine.py writes it (each repeat's verdict in the combined row).
FACTS_FAIL = [("facts_match", "fail", "expected_value_missing", None)]
VALUES_FOUND_PASS = [("facts_match", "not_evaluable", "values_found", None),
                     ("correctness", "uncalibrated", None, {"verdicts": {"1": "pass", "2": "pass"}})]
VALUES_FOUND_FAIL = [("facts_match", "not_evaluable", "values_found", None),
                     ("correctness", "uncalibrated", None, {"verdicts": {"1": "fail", "2": "pass"}})]

# AC-WI-M1-19.1's second case: 4 questions with an evaluable rows_match, 3 of them passing.
FOUR_EVALUABLE = {"q-01": "pass", "q-02": "pass", "q-03": "pass", "q-04": "fail"}


def _fake_rows(doc: dict):
    run = doc["run"]
    expectations_by_question = {q["question_id"]: q.get("expectations_json") for q in doc["questions"]}
    calibration = doc.get("calibration") or {}

    def rows_or_empty(settings, sql: str, params: dict) -> list[dict]:
        flat = " ".join(sql.split())
        if "WHERE run_id = :of_run AND scope IS NOT NULL" in flat:
            # A baselines read keyed by the run's scope key: a run with no scope has none, so
            # the warehouse returns no rows; a scoped run's baselines this fake doesn't fold.
            if params.get("of_run") == run["run_id"] and not run.get("scope"):
                return []
            raise LookupError(f"qa's fake store doesn't fold a scoped run's baselines: {flat[:200]}")
        table = re.search(r"FROM `[^`]*`\.`[^`]*`\.(\w+)", flat)
        name = table.group(1) if table else None
        if name == "runs":
            return [dict(run)]
        if name == "questions" and "COUNT(*)" in flat:
            # The run's one grouped read (store.question_summaries), answered from the fixture's rows as the
            # warehouse would: MIN(kind), MAX(kind), COUNT(*). The rows decide the kind, never a constant here.
            kinds = sorted(q["kind"] for q in doc["questions"])
            return [{"run_id": run["run_id"], "kind": kinds[0], "max_kind": kinds[-1], "n": len(kinds)}]
        if name == "questions":
            # Every questions row carries its run_id, as the warehouse's would (api 1.21 reads it back).
            return [{"run_id": run["run_id"], **q} for q in doc["questions"]]
        if name == "recommendations" and flat.startswith("SELECT run_id, owner_role, recommendation_id "):
            # api 1.22's fixes_waiting: the fixture's recommendations, one row each (an run has none).
            return [{"run_id": run["run_id"], "owner_role": r["owner_role"],
                     "recommendation_id": r["recommendation_id"]} for r in doc.get("recommendations", [])]
        if name == "fix_applications":
            # Which of them are marked applied: the fixture marks none.
            return []
        if name == "scores" and "repeat = 0" in flat:
            # The combined verdicts with their question's expectations and the run's correctness calibration joined on,
            # as store.combined_scores reads them.
            return [{**dict(s), "expectations_json": expectations_by_question.get(s["question_id"]),
                     "calibration_status": calibration.get("status"), "calibration_pairs": calibration.get("pairs"),
                     "calibration_kappa": calibration.get("kappa")}
                    for s in doc["combined_scores"]]
        if name == "scores":
            return [dict(s) for s in doc["repeat_scores"]]
        if name == "calibrations":
            # The run's calibration rows (uc 1.34), for the judge-trust reads; the fixture's calibration, if any.
            return [{"run_id": run["run_id"], "judge": "correctness", **calibration}] if calibration else []
        if name == "observations":
            # The fields store.observations selects of each document, as the warehouse's
            # get_json_object gives them.
            from backend.tests._g1e_fakes import get_json_object

            out = []
            for o in doc["observations"]:
                text = o.get("observation")
                text = text if text is None or isinstance(text, str) else json.dumps(text)
                error, cites = get_json_object(text, "$.error"), get_json_object(text, "$.citations")
                out.append({
                    "question_id": o["question_id"], "repeat": o["repeat"], "status": o.get("status"),
                    "doc_status": get_json_object(text, "$.status"),
                    "error_code": get_json_object(text, "$.error.code"),
                    "error_is_object": int(error is not None and error.startswith("{")),
                    "deep_link": get_json_object(text, "$.deep_link"),
                    "citations": cites, "citations_are_list": int(cites is not None and cites.startswith("[")),
                })
            return out
        raise LookupError(f"qa's fake store doesn't know this query: {flat[:200]}")

    return rows_or_empty


def _summaries(monkeypatch, doc: dict) -> list[dict]:
    from backend.services import genie_one_eval_results as results
    from backend.services import genie_one_eval_store as store
    from backend.services.genie_one_eval_settings import EvalSettings

    monkeypatch.setattr(store, "_rows_or_empty", _fake_rows(doc))
    settings = EvalSettings(enabled=True, group="", catalog="main", schema="genie_one_eval",
                            job_id=None, warehouse_id="wh")
    detail = results.run_detail(settings, doc["run"]["run_id"])
    listed = results.list_runs(settings, 10)
    assert detail is not None and len(listed) == 1
    return [detail.run.model_dump(), listed[0].model_dump()]


def test_wi_m1_19_oracle_matches_the_ac_text():
    """The oracle itself, against AC-WI-M1-19.1's literal values (runs today; not xfail)."""
    base = _fixture()
    assert oracle(base) == {"value": None, "evaluable": 0, "total": 5}
    four = _set(base, "rows_match", FOUR_EVALUABLE)
    assert oracle(four) == {"value": 0.75, "evaluable": 4, "total": 5}
    assert oracle(_set(four, "citation_match", {f"q-0{i}": "fail" for i in range(1, 6)})) == oracle(four)


def test_cd2g_the_trust_rule_is_the_contract_bar():
    assert trusted(CALIBRATED) and not trusted(UNCALIBRATED) and not trusted(None)
    assert not trusted({**CALIBRATED, "pairs": 29}) and not trusted({**CALIBRATED, "kappa": 0.69})


@pytest.mark.parametrize("case", [
    "m1_run_as_recorded", "four_evaluable_three_pass", "citation_fail_changes_nothing",
    "cd2g_chat_facts_fail_is_wrong_when_trusted", "cd2g_values_found_judged_pass_counts",
    "cd2g_values_found_judged_fail_counts", "hg1_an_uncalibrated_judge_still_counts_the_chat_question",
    "cd2g_sql_and_facts_graded_by_rows_only", "cd2g_neither_is_not_checked",
])
def test_wi_m1_19_accuracy_needs_an_evaluable_answer_verdict(monkeypatch, case):
    base = _fixture()
    four = _set(base, "rows_match", FOUR_EVALUABLE)
    doc = {
        "m1_run_as_recorded": base,
        "four_evaluable_three_pass": four,
        "citation_fail_changes_nothing": _set(four, "citation_match", {f"q-0{i}": "fail" for i in range(1, 6)}),
        # CD2g: the ADR-030 chain on a chat question with confirmed facts and no SQL.
        "cd2g_chat_facts_fail_is_wrong_when_trusted": _with_question(four, "q-05", FACTS, FACTS_FAIL, CALIBRATED),
        "cd2g_values_found_judged_pass_counts": _with_question(four, "q-05", FACTS, VALUES_FOUND_PASS, CALIBRATED),
        "cd2g_values_found_judged_fail_counts": _with_question(four, "q-05", FACTS, VALUES_FOUND_FAIL, CALIBRATED),
        "hg1_an_uncalibrated_judge_still_counts_the_chat_question": _with_question(four, "q-05", FACTS, FACTS_FAIL,
                                                                                 UNCALIBRATED),
        # A question with both SQL and facts is graded by rows_match only: its facts fail is not a second verdict.
        "cd2g_sql_and_facts_graded_by_rows_only": _with_question(
            four, "q-05", {"schema_version": 1, "reference_sql": "SELECT 1", **FACTS},
            [("rows_match", "pass", None, None)] + FACTS_FAIL, CALIBRATED),
        # A question with neither is not checked and counts in no figure.
        "cd2g_neither_is_not_checked": _with_question(four, "q-05", {"schema_version": 1},
                                                      [("citation_match", "fail", "expected_source_not_cited", None)],
                                                      CALIBRATED),
    }[case]
    want = oracle(doc)
    expected_by_case = {
        "cd2g_chat_facts_fail_is_wrong_when_trusted": {"value": 0.6, "evaluable": 5, "total": 5},  # q-05 wrong
        "cd2g_values_found_judged_pass_counts": {"value": 0.8, "evaluable": 5, "total": 5},  # q-05 right
        "cd2g_values_found_judged_fail_counts": {"value": 0.6, "evaluable": 5, "total": 5},  # q-05 wrong
        "hg1_an_uncalibrated_judge_still_counts_the_chat_question": {"value": 0.6, "evaluable": 5, "total": 5},  # q-05 wrong
        "cd2g_neither_is_not_checked": {"value": 0.75, "evaluable": 4, "total": 5},
    }
    if case in expected_by_case:
        assert want == expected_by_case[case]

    for summary in _summaries(monkeypatch, doc):  # GET /runs/{run_id} and GET /runs
        assert "answer_accuracy" in summary, "RunSummary has no answer_accuracy field"
        assert summary["answer_accuracy"] == want, f"{case}: {summary['answer_accuracy']} != {want}"
        if case == "m1_run_as_recorded":
            # ADR-030 keeps these as the outcome over every check; they're never accuracy.
            assert (summary["questions_passed"], summary["questions_evaluable"]) == (5, 5)
