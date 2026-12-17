"""The answer inventory, one graded row per line, expected beside observed.

Pure grading tests build ObservationViews and CheckScores directly; the API tests read the question
route over the g1e fakes. Fictional rows only; nothing is re-run.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime

from backend.models import CheckScore, InventoryLine, ObservationView
from backend.services import genie_one_eval_inventory as inventory
from backend.services import genie_one_eval_scopes as scopes
from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    contract,
    g1e,
    validate_against,
)
from backend.tests.test_wi_ux2_18_api import (  # noqa: F401 - fixtures
    R1,
    _observation,
    add_score,
    strip_run,
    ux,
)

ITEM = contract("package/benchmark.yaml")["examples"]["BenchmarkItem"]
ITEM_ID = "g-0000000000000001"
NOW = datetime(2026, 11, 21, 9, 0, tzinfo=UTC)


def _view(**fields) -> ObservationView:
    base = {"repeat": 1, "status": "completed", "error": None, "asked_at": NOW, "latency_ms": None,
            "final_answer": None, "deep_link": None, "citations": [], "query_items": [], "handoff": None,
            "observed": True, "path": [], "missing": [], "path_reasons": [], "trace_id": None,
            "trace_status": None, "scores": [], "query_results": []}
    return ObservationView(**{**base, **fields})


def _score(check_id: str, outcome: str, *, grader_kind: str = "exact", reason: str | None = None,
           evidence: dict | None = None) -> CheckScore:
    return CheckScore(check_id=check_id, repeat=1, outcome=outcome, reason=reason, grader_kind=grader_kind,
                      grader_ref=None, probability=None, evidence=evidence, trace_id=None)


def _line(kind: str, **fields) -> InventoryLine:
    base = {"kind": kind, "ref": None, "asset_kind": None, "columns": [], "row_count": None, "sql": None,
            "measure": None, "group_by": [], "time_grain": None, "behaviour": None, "values": []}
    return InventoryLine(**{**base, **fields})


def _read(ref: str) -> InventoryLine:
    return _line("read", ref=ref, asset_kind="table")


def _cite(kind: str, ref: str, label: str | None = None) -> dict:
    return {"kind": kind, "ref": ref, "label": label or ref, "url": ""}


def _grades(rows) -> list[tuple]:
    return [(r.group, r.kind, r.grade, r.check_id, r.reason) for r in rows]


# ── the one home: which check grades which kind, as the InventoryRow description names them ──

def test_wi_ux2_21_each_kind_is_graded_by_the_checks_the_contract_names_once():
    description = contract("api/openapi.yaml")["components"]["schemas"]["InventoryRow"]["description"]

    assert inventory.CHECKS_BY_KIND == {
        "fact": ("rows_match", "facts_match"),
        "read": ("citation_match", "route_match", "source_certified", "deprecated_cited"),
        "page": ("citation_match", "route_match", "source_certified", "deprecated_cited"),
        "snippet": (),
        "query": ("rows_match",),
        "agent": ("route_match", "relay_match"),
        "behaviour": (),  # 1.59: none yet; a behaviour line is not_checked, reason no_check
        "tool": ("citation_match",),  # 1.160: an expected MCP server or skill, graded by the sources check
    }
    for check in {c for checks in inventory.CHECKS_BY_KIND.values() for c in checks}:
        assert check in description
    assert "snippet none" in description
    assert "behaviour none yet (not_checked, reason no_check" in description


def test_wi_ux2_21_the_overall_checks_the_contract_names_have_no_line_of_their_own():
    description = contract("api/openapi.yaml")["components"]["schemas"]["InventoryRow"]["description"]
    named = ("correctness, groundedness, context_sufficiency, freshness, definition_agreement, defined_term_cited, "
             "source_exists, consistency, reference_wrong, earlier_conversation")
    own = {c for checks in inventory.CHECKS_BY_KIND.values() for c in checks}

    for name in named.split(", "):
        assert name in description
        assert name not in own
    assert "a rubric:<rubric_id> judge" in description


def test_wi_ux2_21_the_groups_are_said_looked_did_overall_as_the_contract_names_them():
    assert inventory.GROUP_BY_KIND == {
        "fact": "said", "behaviour": "said", "read": "looked", "page": "looked", "snippet": "looked",
        "query": "did", "agent": "did", "tool": "did", "check": "overall"}
    assert inventory.GROUPS == ("said", "looked", "did", "overall")


# ── 1.59: every check of a repeat lands in exactly one place ───────────────────────

def _every_check_repeat():
    expected = [_read("mv_revenue"), _line("query", sql="SELECT 1")]
    view = _view(final_answer="Answer.", citations=[_cite("table_or_metric_view", "mv_revenue")],
                 query_items=[{"item_id": "q1", "sql": "SELECT 1", "source": "mcp"}])
    scores = [
        _score("citation_match", "pass"),
        _score("route_match", "pass"),
        _score("rows_match", "pass"),
        _score("correctness", "uncalibrated", grader_kind="ai", evidence={"verdict": "fail"}),
        _score("consistency", "pass"),
        _score("rubric:r-0123456789ab", "uncalibrated", grader_kind="ai",
               evidence={"verdict": "fail", "rubric_item": "Names the period"}),
        _score("freshness", "not_evaluable", reason="no_signal"),
    ]
    return inventory.inventory_rows(expected, view, scores), scores


def test_wi_ux2_21_every_check_score_of_a_repeat_lands_in_exactly_one_place():
    rows, scores = _every_check_repeat()
    overall_ids = [r.check_id for r in rows if r.group == "overall"]
    line_ids = {r.check_id for r in rows if r.group != "overall" and r.check_id}

    assert len(overall_ids) == len(set(overall_ids))  # none twice
    assert not set(overall_ids) & line_ids  # a check is either a line's grade or overall, never both
    assert {s.check_id for s in scores} == set(overall_ids) | line_ids  # none dropped


def test_wi_ux2_21_an_overall_check_is_its_own_row_graded_from_its_outcome():
    rows, _ = _every_check_repeat()
    by_id = {r.check_id: r for r in rows if r.group == "overall"}

    assert {r.kind for r in by_id.values()} == {"check"}
    assert all(r.expected is None and r.observed.kind == "check" for r in by_id.values())
    assert (by_id["consistency"].grade, by_id["consistency"].uncalibrated) == ("matched", False)
    assert (by_id["freshness"].grade, by_id["freshness"].reason) == ("not_checked", "no_signal")
    assert by_id["route_match"].grade == "matched"


def test_wi_ux2_21_a_rubric_judge_is_an_overall_row_with_its_rule():
    rows, _ = _every_check_repeat()
    (rubric,) = [r for r in rows if r.check_id == "rubric:r-0123456789ab"]

    assert (rubric.group, rubric.grade, rubric.uncalibrated) == ("overall", "missing", False)  # JUDGE-1: never
    assert rubric.observed.ref == "rubric:r-0123456789ab"
    assert rubric.observed.values == ["Names the period"]


def test_wi_ux2_21_a_behaviour_no_check_grades_stays_not_checked_with_no_check():
    (row,) = inventory.inventory_rows([_line("behaviour", behaviour="answer")], _view(final_answer="Answer."), [])

    assert (row.grade, row.check_id, row.reason) == ("not_checked", None, "no_check")


# ── the expected side ────────────────────────────────────────────────────────────────

def _item_row(item_id: str = ITEM_ID) -> dict:
    return {"scope_id": "finance-revenue", "scope_version": 2, "benchmark_version": 1, "item_id": item_id,
            "question": "Net revenue?", "restatement": "Restatement", "item_kind": ITEM["item_kind"],
            "expect": ITEM["expect"], "key_strength": "governed", "pattern_id": "revenue.net_revenue:comparison",
            "review": "auto_qualified", "retired_reason": None, "holdout": False,
            "golden_route_json": json.dumps(ITEM["golden_route"]), "turns_json": None,
            "provenance": json.dumps(ITEM["provenance"]), "qualification_json": json.dumps(ITEM["qualification"]),
            "created_at": "2026-11-04T09:00:00+00:00"}


def test_wi_ux2_21_the_expected_side_of_a_generated_item_is_the_patterncard_lines_in_contract_order():
    item = scopes._item(_item_row())
    route = item.golden_route

    kinds = [line.kind for line in inventory.expected_inventory(item)]

    expected = ["fact"] if item.qualification.key_at_generate else []
    expected += ["read"] * len(route.accepted_sources)
    expected += [] if route.kind == "agent" else ["query"]
    assert kinds == expected + ["behaviour"]


def test_wi_ux2_21_a_curated_question_has_lines_for_its_expected_sources_and_none_without():
    expectations = {"expected_sources": [{"kind": "page", "ref": "glossary-net"},
                                         {"kind": "table_or_metric_view", "ref": "mv_revenue"},
                                         {"kind": "agent", "ref": "revenue-agent"},
                                         {"kind": "snippet", "ref": "snip-1"}]}

    lines = inventory.curated_expected(expectations)

    assert [(line.kind, line.ref) for line in lines] == [
        ("page", "glossary-net"), ("read", "mv_revenue"), ("agent", "revenue-agent"), ("snippet", "snip-1")]
    assert inventory.curated_expected({"reference_sql": "SELECT 1"}) == []
    assert inventory.curated_expected(None) == []


# ── the grades ───────────────────────────────────────────────────────────────────────

def test_wi_ux2_21_a_line_is_matched_only_when_both_sides_are_there_and_its_check_passes():
    view = _view(citations=[_cite("table_or_metric_view", "mv_revenue")])

    (row,) = inventory.inventory_rows([_read("mv_revenue")], view, [_score("citation_match", "pass")])

    assert (row.group, row.kind, row.grade, row.check_id, row.reason, row.uncalibrated) == (
        "looked", "read", "matched", "citation_match", None, False)


def test_wi_ux2_21_a_missing_line_is_graded_missing_when_nothing_was_observed_for_it():
    (row,) = inventory.inventory_rows([_line("query", sql="SELECT 1 FROM mv_revenue")], _view(),
                                      [_score("rows_match", "pass")])

    assert (row.grade, row.observed) == ("missing", None)


def test_wi_ux2_21_a_wrong_query_is_missing_and_names_the_check_that_failed():
    view = _view(query_items=[{"item_id": "q9", "sql": "SELECT amount FROM fct_invoices_v1", "source": "mcp"}])

    (row,) = inventory.inventory_rows([_line("query", sql="SELECT net FROM mv_revenue")], view,
                                      [_score("rows_match", "fail", reason="rows_differ")])

    assert (row.grade, row.check_id, row.reason) == ("missing", "rows_match", "rows_differ")


def test_wi_ux2_21_a_snippet_is_shown_as_returned_and_never_graded_as_a_source():
    view = _view(citations=[_cite("snippet", "snip-1", label="Net revenue excludes credit notes")])
    passing = [_score("citation_match", "pass")]

    rows = inventory.inventory_rows([_line("snippet", ref="snip-1")], view, passing)

    assert _grades(rows) == [("looked", "snippet", "not_checked", None, "shown_only"),
                             ("overall", "check", "matched", "citation_match", None)]
    (missing, extra) = inventory.inventory_rows([_read("mv_revenue")], view, passing)
    assert (missing.grade, extra.kind, extra.grade) == ("missing", "snippet", "not_checked")


def test_wi_ux2_21_an_extra_read_counts_against_only_where_its_check_failed():
    view = _view(citations=[_cite("table_or_metric_view", "fct_invoices_v1")])

    failed = inventory.inventory_rows([_read("mv_revenue")], view,
                                      [_score("deprecated_cited", "fail", reason="deprecated_cited")])
    passed = inventory.inventory_rows([_read("mv_revenue")], view, [_score("deprecated_cited", "pass")])

    (extra_failed,) = [r for r in failed if r.observed is not None and r.expected is None]
    (extra_passed,) = [r for r in passed if r.observed is not None and r.expected is None]
    assert (extra_failed.grade, extra_failed.check_id, extra_failed.reason) == (
        "extra", "deprecated_cited", "deprecated_cited")
    assert (extra_passed.grade, extra_passed.check_id, extra_passed.reason) == (
        "extra", "deprecated_cited", None)


def test_wi_ux2_21_w17_a_source_the_rule_lists_missing_is_missing_and_a_cited_one_matched_whatever_the_check_said():
    # The sources rule (citation_match's evidence) lists fct_refunds missing; mv_revenue is cited. The check's own verdict
    # is fail, which a per-line pick would give to both lines. Each line takes the rule's verdict on it.
    view = _view(citations=[_cite("table_or_metric_view", "mv_revenue")])
    failed = _score("citation_match", "fail", reason="expected_source_not_cited",
                    evidence={"missing": [["table_or_metric_view", "fct_refunds"]]})

    rows = inventory.inventory_rows([_read("mv_revenue"), _read("fct_refunds")], view, [failed])

    assert [(r.expected.ref, r.grade, r.check_id, r.reason) for r in rows if r.expected is not None] == [
        ("mv_revenue", "matched", "citation_match", None),
        ("fct_refunds", "missing", "citation_match", "expected_source_not_cited"),
    ]


def test_judge1_an_older_runs_uncalibrated_ai_verdict_is_graded_by_its_verdict_and_never_says_uncalibrated():
    score = _score("correctness", "uncalibrated", grader_kind="ai", evidence={"verdict": "pass"})

    (overall,) = [r for r in inventory.inventory_rows([_read("mv")], _view(final_answer="Net 1."), [score])
                  if r.group == "overall"]
    assert (overall.grade, overall.check_id, overall.uncalibrated) == ("matched", "correctness", False)


def test_wi_ux2_21_a_calibrated_ai_verdict_is_not_called_uncalibrated():
    score = _score("correctness", "pass", grader_kind="ai")

    (overall,) = [r for r in inventory.inventory_rows([_read("mv")], _view(final_answer="Net 1."), [score])
                  if r.group == "overall"]

    assert (overall.grade, overall.uncalibrated) == ("matched", False)


def test_wi_ux2_21_rows_are_grouped_said_looked_did_with_the_expected_order_then_extras():
    expected = [_line("behaviour", behaviour="answer"), _read("mv_revenue"), _read("mv_other"),
                _line("query", sql="SELECT 1"), _line("agent", ref="revenue-agent", asset_kind="genie_agent")]
    view = _view(final_answer="Answer.", citations=[_cite("table_or_metric_view", "extra_table"),
                                                   _cite("table_or_metric_view", "mv_other")],
                 query_items=[{"item_id": "q9", "sql": "SELECT 1", "source": "mcp"}],
                 handoff={"status": "matched", "agent_id": "revenue-agent", "question_as_handed_off": None,
                          "sql": None, "statement_id": None})

    rows = inventory.inventory_rows(expected, view, [])

    assert [(r.group, r.kind, r.expected is not None, r.observed is not None) for r in rows] == [
        ("said", "behaviour", True, True),
        ("looked", "read", True, False),
        ("looked", "read", True, True),
        ("looked", "read", False, True),
        ("did", "query", True, True),
        ("did", "agent", True, True),
    ]


def test_wi_ux2_21_a_fact_line_shows_the_result_columns_and_the_figures_the_answer_states():
    expected = [_line("fact", columns=["region", "net"], row_count=2, values=["-2.3%"])]
    view = _view(final_answer="EMEA net revenue fell 2.3% to 12.8M.",
                 query_results=[{"item_id": "i1", "columns": ["region", "net"], "row_count": 2,
                                 "rows": [["EMEA", "12.8"], ["APAC", "4.0"]], "rows_cut": False}])

    (row,) = inventory.inventory_rows(expected, view, [_score("rows_match", "pass")])

    assert (row.observed.columns, row.observed.row_count, row.observed.values) == (
        ["region", "net"], 2, ["2.3%", "12.8"])


def test_wi_ux2_21_a_question_with_no_expected_lines_shows_each_check_as_an_overall_row():
    """api 1.60: nothing to grade line by line, so each check is an overall row from its own outcome; none dropped."""
    view = _view(final_answer="Answer.", citations=[_cite("page", "p1")],
                 query_items=[{"item_id": "q9", "sql": "SELECT 1", "source": "mcp"}])

    rows = inventory.inventory_rows([], view, [_score("rows_match", "pass"), _score("citation_match", "fail")])

    assert [(r.group, r.kind, r.expected, r.grade, r.check_id) for r in rows] == [
        ("overall", "check", None, "matched", "rows_match"), ("overall", "check", None, "missing", "citation_match")]


def test_wi_ux2_21_a_repeat_with_no_check_and_no_expected_lines_has_no_inventory():
    assert inventory.inventory_rows([], _view(final_answer="Answer."), []) == []


def test_wi_ux2_21_an_observed_fact_or_behaviour_with_no_expected_line_is_never_a_row():
    view = _view(final_answer="Answer.", query_results=[{"item_id": "i", "columns": ["a"], "row_count": 1,
                                                        "rows": [["x"]], "rows_cut": False}])

    rows = inventory.inventory_rows([_read("mv")], view, [])

    assert [r.kind for r in rows] == ["read"]


# ── the API: every repeat carries its inventory ─────────────────────────────────────

def _curated(wh, qid: str, expectations: dict | None) -> None:
    wh.insert("questions", run_id=R1, question_id=qid, kind="target", question="Net by region?",
              expectations_json=None if expectations is None else json.dumps(expectations), persona="default")


def _lines(rig, qid: str) -> list[list[dict]]:
    body = rig.get(f"/runs/{R1}/questions/{qid}").json()
    validate_against(contract("api/openapi.yaml"), "QuestionDetail", body)
    return [r["inventory"] for r in body["repeats"]]


def test_wi_ux2_21_every_repeat_of_a_question_carries_its_inventory(strip_run):  # noqa: F811 - fixture
    wh = strip_run.warehouse
    _curated(wh, "q9", {"schema_version": 1,
                        "expected_sources": [{"kind": "table_or_metric_view", "ref": "mv_revenue"}]})
    _observation(wh, "q9", 1, citations=[_cite("table_or_metric_view", "mv_revenue")])
    _observation(wh, "q9", 2, citations=[])
    add_score(wh, R1, "q9", "pass", check="citation_match", repeat=1)
    add_score(wh, R1, "q9", "fail", check="citation_match", repeat=2, reason="no_citations")

    first, second = _lines(strip_run, "q9")

    assert [(r["group"], r["grade"], r["check_id"]) for r in first] == [("looked", "matched", "citation_match")]
    assert [(r["group"], r["grade"], r["reason"]) for r in second] == [("looked", "missing", "no_citations")]


def test_wi_ux2_21_a_curated_question_with_no_expected_sources_still_shows_its_checks(strip_run):  # noqa: F811
    wh = strip_run.warehouse
    _curated(wh, "q9", {"schema_version": 1, "reference_sql": "SELECT 1"})
    _observation(wh, "q9", 1, citations=[_cite("page", "p1")])
    add_score(wh, R1, "q9", "pass", check="citation_match", repeat=1)

    [rows] = _lines(strip_run, "q9")
    assert [(r["group"], r["kind"], r["grade"], r["check_id"]) for r in rows] == [("overall", "check", "matched", "citation_match")]


def test_wi_ux2_21_a_generated_item_gives_its_pattern_expected_lines_on_every_repeat(strip_run):  # noqa: F811
    wh = strip_run.warehouse
    wh.insert("benchmark_items", **_item_row())
    wh.db.execute("UPDATE runs SET scope_id = ?, benchmark_version = ? WHERE run_id = ?",
                  ("finance-revenue", 1, R1))
    _curated(wh, ITEM_ID, None)
    _observation(wh, ITEM_ID, 1, citations=[_cite("table_or_metric_view", "unrelated_table")])
    add_score(wh, R1, ITEM_ID, "fail", check="rows_match", repeat=1, reason="rows_differ")

    (lines,) = _lines(strip_run, ITEM_ID)

    # the rows read in group order (said, looked, did), each group in the expected order
    expected_kinds = [line.kind for line in inventory.expected_inventory(scopes._item(_item_row()))]
    expected_kinds.sort(key=lambda kind: inventory.GROUPS.index(inventory.GROUP_BY_KIND[kind]))
    assert [r["expected"]["kind"] for r in lines if r["expected"] is not None] == expected_kinds
    assert any(r["grade"] == "extra" and r["observed"]["ref"] == "unrelated_table" for r in lines)
