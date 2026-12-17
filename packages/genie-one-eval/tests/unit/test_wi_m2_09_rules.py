"""Rules-based diagnosis (package/diagnosis.yaml).

Synthetic rows only: each test writes the score rows a check would write and reads the diagnosis.
"""

from __future__ import annotations

import os
from datetime import datetime, timezone
from pathlib import Path

import pytest
from genie_one_eval.attribution.rules import (
    NO_EVALUABLE_STEP,
    NO_MISS,
    NO_RULE,
    NotPlaced,
    diagnose,
    diagnose_run,
)
from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.observation import (
    Citation,
    Column,
    Handoff,
    Observation,
    QueryItem,
    QueryResult,
)
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.score import Score
from genie_one_eval.scorers.context import FakeMetadataReader, SlotContext, TableMeta
from genie_one_eval.scorers.exists import source_exists
from hypothesis import given, settings
from hypothesis import strategies as st

from .contract_yaml import load_yaml

RUN = "00000000-0000-4000-8000-0000000000a1"
T0 = datetime(2026, 10, 1, 12, 0, tzinfo=timezone.utc)
HOST = "https://workspace.example.com"
CONTRACT = Path(__file__).resolve().parents[4] / "contracts" / "package" / "diagnosis.yaml"
MV = "main.finance.mv_revenue"
TBL = "main.finance.orders"
PAGE = "00000000-0000-4000-8000-000000000101"
AGENT = "0123456789abcdef0123456789abcdef"


class Reader:
    """A metadata reader that knows two assets."""

    def table(self, full_name):
        return {MV: TableMeta(MV, "metric_view"), TBL: TableMeta(TBL, "table")}.get(full_name)

    def page(self, page_id):
        return None

    def privileges(self, securable_type, full_name, principal):
        return frozenset()


CTX = SlotContext(run_id=RUN, metadata=Reader())


def question(**kw) -> Question:
    base = {"id": "q-1", "question": "What was revenue?", "expected_facts": ["Revenue was 12"],
            "expected_sources": [{"kind": "table_or_metric_view", "ref": MV}], "key_terms": ["revenue"]}
    return Question(**{**base, **kw})


def query_question(**kw) -> Question:
    """The SQL-only control for query_miss. A separate saved fact needs its own check."""
    return question(reference_sql="SELECT 12 AS revenue", expected_facts=[], **kw)


def cite(kind: str, ref: str) -> Citation:
    return Citation(kind=kind, ref=ref, label=ref, url=f"{HOST}/x")


def obs(repeat: int = 1, citations=(), status: str = "completed") -> Observation:
    return Observation(run_id=RUN, question_id="q-1", repeat=repeat, identity="app", status=status,
                       asked_at=T0, polls=1, final_answer="ok", citations=list(citations))


def row(check: str, outcome: str, reason: str | None = None, repeat: int = 1, **evidence) -> Score:
    kind = "ai" if check in ("context_sufficiency", "groundedness", "reference_wrong", "correctness") else "exact"
    return Score(run_id=RUN, question_id="q-1", repeat=repeat, check_id=check, outcome=outcome, reason=reason,
                 grader_kind=kind, evidence=evidence)


def query_obs(repeat=1, citations=None):
    """Positive control: the only compared result belongs to the identified agent."""
    agent = cite("agent", AGENT)
    sql = "SELECT 10 AS revenue"
    cited = [cite("table_or_metric_view", MV), agent] if citations is None else citations
    return obs(repeat, cited).model_copy(update={
        "final_answer": "Revenue was 10.",
        "handoff": Handoff(status="matched", agent_id=AGENT, agent_conversation_id="conversation",
                           message_id="message", sql=sql),
        "query_items": [QueryItem(item_id="handoff-1", source="handoff", sql=sql)],
        "result": [QueryResult(item_id="handoff-1", columns=[Column(name="revenue")],
                               row_count=1, rows_sample=[[10]], rows_hash="synthetic")],
    })


def query_miss(repeat=1, reason="rows_differ"):
    return (row("rows_match", "fail", reason, repeat=repeat,
                items=[{"item_id": "handoff-1", "reason": reason, "outcome": "fail"}]),
            row("reference_wrong", "pass", pick="reference_right", repeat=repeat))


def passing(repeat: int = 1) -> list[Score]:
    """Every exact check passing on one repeat: the base each test adds one failure to."""
    return [
        row("citation_match", "pass", repeat=repeat, matched={"kind": "table_or_metric_view", "ref": MV, "resolved_kind": "metric_view"}),
        row("defined_term_cited", "pass", repeat=repeat),
        row("source_exists", "pass", repeat=repeat, findings=[]),
        row("freshness", "pass", repeat=repeat),
        row("rows_match", "pass", repeat=repeat),
    ]


def with_rows(base: list[Score], *changes: Score) -> list[Score]:
    keyed = {(s.check_id, s.repeat): s for s in base}
    for c in changes:
        keyed[(c.check_id, c.repeat)] = c
    return list(keyed.values())


def run(rows, observations=None, q=None) -> Diagnosis | NotPlaced:
    return diagnose(q or question(), rows, observations if observations is not None else [obs(1, [cite("table_or_metric_view", MV)])], CTX)


AI_FAIL = {"verdict": "fail", "rationale": "r", "prompt": "p@1", "prompt_hash": "h"}

# One fixture per row of design §6.5: (name, changed rows, citations,
# step, category, owner_role, asset_ref, confidence).
TABLE = [
    ("hidden", [row("source_exists", "fail", "hidden_from_identity",
                    findings=[{"ref": MV, "kind": "metric_view", "outcome": "hidden_from_identity", "missing_privilege": "SELECT"}])],
     [], 2, "hidden_from_identity", "platform_admin", f"metric_view:{MV}", "exact"),
    ("missing_term", [row("source_exists", "fail", "missing_context",
                          findings=[{"ref": "revenue", "kind": "key_term", "outcome": "missing_context", "term": "revenue"}])],
     [], 2, "missing_context", "curator", None, "exact"),
    ("missing_metric_view", [row("source_exists", "fail", "missing_context",
                                 findings=[{"ref": MV, "kind": "metric_view", "outcome": "missing_context"}])],
     [], 2, "missing_context", "metric_view_author", f"metric_view:{MV}", "exact"),
    ("stale", [row("freshness", "fail", "stale",
                   stale=[{"ref": TBL, "kind": "table_or_metric_view", "against": "baseline", "updated_at": "2026-10-02T00:00:00Z",
                           "baseline_started_at": "2026-10-01T00:00:00Z", "baseline_run_id": "r0"}])],
     [cite("table_or_metric_view", TBL)], 2, "stale_context", "source_owner", f"table:{TBL}", "exact"),
    ("conflicting_cited", [row("citation_match", "fail", "expected_source_not_cited")],
     [cite("table_or_metric_view", TBL)], 2, "conflicting_definitions", "curator", f"table:{TBL}", "exact"),
    ("vague", [row("context_sufficiency", "uncalibrated", **AI_FAIL)],
     [cite("table_or_metric_view", MV)], 2, "vague_context", "source_owner", f"metric_view:{MV}", "ai"),
    ("wrong_agent", [row("route_match", "fail", "route_differs")],
     [cite("agent", AGENT)], 3, "wrong_agent", "agent_author", f"agent:{AGENT}", "exact"),
    ("wrong_query", [query_miss()[0],
                     row("reference_wrong", "uncalibrated", pick="reference_right")],
     [cite("agent", AGENT)], 4, "wrong_query_in_agent", "agent_author", f"agent:{AGENT}", "exact"),
    ("benchmark_fix", [row("rows_match", "fail", "rows_differ"),
                       row("reference_wrong", "uncalibrated", pick="reference_wrong")],
     [], 4, "benchmark_fix", "question_set_author", "question:q-1", "ai"),
    ("ungrounded", [row("groundedness", "uncalibrated", **AI_FAIL)],
     [cite("page", PAGE)], 5, "unsupported_claim", "source_owner", f"page:{PAGE}", "ai"),
    ("facts_only", [row("facts_match", "fail", "expected_value_missing", missing_values=["12"], facts=["Revenue was 12"])],
     [cite("table_or_metric_view", MV)], 5, "unsupported_claim", "source_owner", f"metric_view:{MV}", "exact"),
]


@pytest.mark.parametrize("name,changes,citations,step,category,owner,asset,confidence", TABLE, ids=[t[0] for t in TABLE])
def test_wi_m2_09_each_m2_row_of_the_table_places_its_diagnosis(name, changes, citations, step, category, owner, asset, confidence):
    observation = query_obs(1, citations) if name == "wrong_query" else obs(1, citations)
    d = run(with_rows(passing(), *changes), [observation], query_question() if name == "wrong_query" else question())
    assert isinstance(d, Diagnosis), d
    assert (d.step, d.category, d.owner_role, d.asset_ref, d.confidence) == (step, category, owner, asset, confidence)
    assert d.reason.endswith(".") and d.reason.count(". ") == 0  # one sentence
    assert d.provisional is True


def test_wi_m2_09_the_table_covers_every_m2_category_of_the_contract():
    contract = load_yaml(CONTRACT)
    m2 = {c["id"] for c in contract["categories"] if c["since"] == "M2"}
    assert {t[4] for t in TABLE} | {"conflicting_definitions"} == m2
    owners = {c["id"]: c["owner_role"] for c in contract["categories"]}
    for t in TABLE:
        if t[0] != "missing_metric_view":
            assert t[5] == owners[t[4]], t[0]


def test_wi_m2_09_hidden_wins_over_missing_within_step_2():
    findings = [{"ref": PAGE, "kind": "page", "outcome": "missing_context"},
                {"ref": MV, "kind": "metric_view", "outcome": "hidden_from_identity", "missing_privilege": "SELECT"}]
    hidden = row("source_exists", "fail", "hidden_from_identity", findings=findings)
    uncited = row("citation_match", "fail", "expected_source_not_cited")
    d = run(with_rows(passing(), hidden, uncited), [obs(1, [])])
    assert d.category == "hidden_from_identity"


def test_wi_m2_09_an_expected_page_hidden_and_uncited_is_hidden_not_missing():
    """G-REC-01, the rule order: Hidden places before Missing and the uncited source."""
    hidden = row("source_exists", "fail", "hidden_from_identity",
                 findings=[{"ref": "revenue", "kind": "key_term", "outcome": "missing_context", "term": "revenue"},
                           {"ref": PAGE, "kind": "page", "outcome": "hidden_from_identity"}])
    uncited = row("citation_match", "fail", "expected_source_not_cited")
    d = run(with_rows(passing(), uncited, hidden), [obs(1, [])], question(expected_sources=[{"kind": "page", "ref": PAGE}]))
    assert isinstance(d, Diagnosis), d
    assert (d.step, d.category, d.owner_role, d.asset_ref) == (2, "hidden_from_identity", "platform_admin", f"page:{PAGE}")
    assert [s.category for s in d.secondary] == ["missing_context"]


def test_wi_m2_09_an_expected_page_the_reader_cant_read_uncited_is_never_missing_context():
    """G-REC-01 through source_exists. No API reports a Page's privileges (scorers/exists.py), so a Page the
    identity may not see is unread, never proven Hidden: the key term it could define is undecided, and the
    miss is not evaluable (no_rule), never Missing context."""
    reader = FakeMetadataReader(unreadable_pages=True)
    q = question(expected_sources=[{"kind": "page", "ref": PAGE}])
    o = obs(1, [])
    (exists,) = source_exists(q, [o], SlotContext(run_id=RUN, metadata=reader, eval_principal="sp-eval", run_observations=(o,)))
    rows = with_rows(passing(), exists, row("citation_match", "fail", "expected_source_not_cited"))
    assert diagnose(q, rows, [o], SlotContext(run_id=RUN, metadata=reader)) == NotPlaced(NO_RULE)


@pytest.mark.parametrize("first,second", [
    ("hidden_from_identity", "missing_context"),
    ("missing_context", "stale_context"),
    ("stale_context", "conflicting_definitions"),
    ("conflicting_definitions", "vague_context"),
])
def test_wi_m2_09_step_2_runs_hidden_missing_stale_conflicting_vague_in_order(first, second):
    rows = {
        # One source_exists row lists both: the missing term and the hidden metric view.
        "hidden_from_identity": row("source_exists", "fail", "hidden_from_identity",
                                    findings=[{"ref": "revenue", "kind": "key_term", "outcome": "missing_context", "term": "revenue"},
                                              {"ref": MV, "kind": "metric_view", "outcome": "hidden_from_identity"}]),
        "missing_context": row("source_exists", "fail", "missing_context",
                               findings=[{"ref": "revenue", "kind": "key_term", "outcome": "missing_context", "term": "revenue"}]),
        "stale_context": row("freshness", "fail", "stale", stale=[{"ref": MV, "kind": "table_or_metric_view", "against": "baseline"}]),
        "conflicting_definitions": row("consistency", "fail", "answer_and_citations_differ", repeat=0, conflicting=True),
        "vague_context": row("context_sufficiency", "uncalibrated", **AI_FAIL),
    }
    d = run(with_rows(passing(), rows[second], rows[first]))
    assert d.category == first
    assert second in {s.category for s in d.secondary}


def test_wi_m2_09_step_2_beats_step_4_which_is_secondary():
    """G-REC-02: step 2 wins and step 4 is secondary."""
    stale = row("freshness", "fail", "stale", stale=[{"ref": MV, "kind": "table_or_metric_view", "against": "baseline"}])
    d = run(with_rows(passing(), stale, *query_miss()), [query_obs()], query_question())
    assert (d.step, d.category) == (2, "stale_context")
    assert [(s.step, s.category, s.check_id, s.repeat) for s in d.secondary] == [(4, "wrong_query_in_agent", "rows_match", 1)]


def test_wi_m2_09_repeats_failing_at_different_steps_take_the_earlier_and_are_inconsistent():
    """G-REC-02: across repeats the earlier step wins."""
    stale = row("freshness", "fail", "stale", repeat=2, stale=[{"ref": MV, "kind": "table_or_metric_view", "against": "baseline"}])
    rows = [*with_rows(passing(1), *query_miss()), *with_rows(passing(2), stale)]
    d = run(rows, [query_obs(1), obs(2, [cite("table_or_metric_view", MV)])], query_question())
    assert (d.step, d.category) == (2, "stale_context")
    assert [(s.step, s.repeat) for s in d.secondary] == [(4, 1)]
    assert d.inconsistent is True


def test_wi_m2_09_the_same_failure_on_both_repeats_is_consistent():
    rows = [*with_rows(passing(1), *query_miss(1)), *with_rows(passing(2), *query_miss(2))]
    d = run(rows, [query_obs(1), query_obs(2)], query_question())
    assert d.category == "wrong_query_in_agent" and d.inconsistent is False
    assert [(s.step, s.repeat) for s in d.secondary] == [(4, 2)]


def test_wi_m2_09_a_combined_inconsistent_flag_is_carried():
    rows = with_rows(passing(), *query_miss(),
                     row("rows_match", "fail", "rows_differ", repeat=0, inconsistent=True))
    assert run(rows, [query_obs()], query_question()).inconsistent is True


@pytest.mark.parametrize("pick", ["reference_right", "neither", "genie_one_correct", "both_right", "none_of_these"])
def test_wi_m2_09_only_a_reference_wrong_pick_makes_a_benchmark_fix(pick):
    rows = with_rows(passing(), query_miss()[0], row("reference_wrong", "uncalibrated", pick=pick))
    assert next(s for s in rows if s.check_id == "reference_wrong").outcome == "pass"
    d = run(rows, [query_obs()], query_question())
    if pick == "reference_right":
        assert (d.category, d.asset_ref) == ("wrong_query_in_agent", f"agent:{AGENT}")
    else:
        assert d == NotPlaced(NO_RULE)  # neither a benchmark fix nor an agent fix


@pytest.mark.parametrize("ref_row", [
    None,
    row("reference_wrong", "not_evaluable", "no_llm_endpoint"),
    row("reference_wrong", "not_evaluable", "grader_error"),
])
def test_wi_m2_09_rows_failing_with_no_reference_verdict_cannot_prove_a_wrong_query(ref_row):
    rows = with_rows(passing(), query_miss()[0], *([ref_row] if ref_row else []))
    assert run(rows, [query_obs()], query_question()) == NotPlaced(NO_RULE)


def test_wi_m2_09_every_diagnosis_is_provisional():
    for t in TABLE:
        observation = query_obs(1, t[2]) if t[0] == "wrong_query" else obs(1, t[2])
        q = query_question() if t[0] == "wrong_query" else question()
        assert run(with_rows(passing(), *t[1]), [observation], q).provisional is True


def test_wi_m2_09_no_evaluable_step_writes_no_diagnosis():
    """G-REC-03, the engine (the route: test_wi_m2_13_not_evaluable_question_names_its_reason_and_has_no_diagnosis)."""
    rows = [row(c, "not_evaluable", "repeat_error") for c in ("citation_match", "rows_match", "source_exists")]
    assert run(rows, [obs(1, status="error")]) == NotPlaced(NO_EVALUABLE_STEP)


def test_wi_m2_09_a_passing_question_is_no_miss():
    assert run(passing()) == NotPlaced(NO_MISS)


@pytest.mark.parametrize("failing", [
    row("defined_term_cited", "fail", "no_citation_for_defined_term"),  # source_exists passed: nothing to blame
    row("citation_match", "fail", "expected_source_not_cited"),  # nothing cited: not a conflict
    row("source_exists", "fail", "some_new_reason", findings=[]),  # a reason the table doesn't list
])
def test_wi_m2_09_a_miss_no_rule_places_is_not_evaluable_never_a_later_category(failing):
    rows = with_rows(passing(), failing, *query_miss())
    handoff = query_obs(citations=[cite("agent", AGENT)])
    assert run(with_rows(passing(), *query_miss()), [handoff], query_question()).category == "wrong_query_in_agent"
    assert run(rows, [handoff], query_question()) == NotPlaced(NO_RULE)


def test_wi_m2_09_conflicting_needs_source_exists_to_pass_on_the_same_repeat():
    for exists in (row("source_exists", "not_evaluable", "no_metadata_access"), None):
        base = [s for s in passing() if s.check_id != "source_exists"] + ([exists] if exists else [])
        rows = with_rows(base, row("citation_match", "fail", "expected_source_not_cited"))
        assert run(rows, [obs(1, [cite("table_or_metric_view", TBL)])]) == NotPlaced(NO_RULE)


@pytest.mark.parametrize("failure", [
    row("facts_match", "fail", "expected_value_missing", missing_values=["12"], facts=["Revenue was 12"]),
    row("groundedness", "fail", **AI_FAIL),
    row("context_sufficiency", "fail", **AI_FAIL),
])
def test_wi_m2_09_review_findings_never_choose_a_source_by_position(failure):
    from genie_one_eval.recommend import recommend
    from genie_one_eval.scorers.sources import citation_match

    citations = [cite("table_or_metric_view", TBL), cite("table_or_metric_view", MV)]
    for order in (citations, citations[::-1]):
        answer = obs(citations=order)
        scores = with_rows(passing(), failure, citation_match(answer, question(), CTX.metadata))
        finding = run(scores, [answer])
        assert finding.category == ("vague_context" if failure.check_id == "context_sufficiency" else "unsupported_claim")
        assert finding.asset_ref is None and finding.owner_role == "source_owner"
        assert recommend([finding], [question()], [answer], scores) == ([], [])


def test_wi_m2_09_disagreement_across_attempts_cannot_identify_a_responsible_page():
    scores = with_rows([*passing(1), *passing(2)],
                       row("consistency", "fail", "answer_and_citations_differ", repeat=0, conflicting=True))
    asks = [obs(1, [cite("page", PAGE)]), obs(2, [cite("table_or_metric_view", MV)])]
    for order in (asks, asks[::-1]):
        d = run(scores, order)
        assert (d.category, d.owner_role, d.asset_ref) == ("conflicting_definitions", "curator", None)


@pytest.mark.parametrize("check,reason,category", [
    ("source_exists", "hidden_from_identity", "hidden_from_identity"),
    ("freshness", "stale", "stale_context"),
    ("deprecated_cited", "deprecated_cited", "stale_context"),
])
def test_wi_m2_09_multiple_affected_assets_are_not_a_single_edit_target(check, reason, category):
    from genie_one_eval.recommend import recommend

    assets = [("table", TBL), ("metric_view", MV)]
    asks = [obs(1, [cite("table_or_metric_view", ref) for _, ref in assets])]
    for order in (assets, assets[::-1]):
        evidence = {
            "source_exists": {"findings": [{"kind": kind, "ref": ref, "outcome": reason, "missing_privilege": "SELECT"}
                                           for kind, ref in order]},
            "freshness": {"stale": [{"kind": kind, "ref": ref, "against": "baseline"} for kind, ref in order]},
            "deprecated_cited": {"deprecated_cited": {"assets": [f"{kind}:{ref}" for kind, ref in order]}},
        }
        scores = with_rows(passing(), row(check, "fail", reason, **evidence[check]))
        d = run(scores, asks)
        assert (d.category, d.asset_ref) == (category, None)
        assert recommend([d], [question()], asks, scores) == ([], [])


def test_wi_m2_09_an_ai_check_that_isnt_stated_fail_places_nothing():
    for evidence in ({"verdict": "pass"}, {}, {"verdict": "FAIL"}, {"verdict": None}):
        rows = with_rows(passing(), row("context_sufficiency", "uncalibrated", **evidence))
        assert run(rows) == NotPlaced(NO_MISS)


def test_wi_m2_09_exact_beats_ai_within_a_step():
    rows = with_rows(passing(), row("groundedness", "uncalibrated", **AI_FAIL),
                     row("facts_match", "fail", "expected_value_missing", missing_values=["12"]))
    d = run(rows)
    assert (d.category, d.confidence) == ("unsupported_claim", "exact")
    assert [s.check_id for s in d.secondary] == ["groundedness"]


@pytest.mark.parametrize("check", ["correctness", "recommendation", "earlier_conversation", "definition_agreement"])
def test_wi_m2_09_checks_with_no_step_never_place(check):
    for outcome, evidence in (("fail", {}), ("uncalibrated", AI_FAIL)):
        rows = with_rows(passing(), row(check, outcome, "x", **evidence))
        assert run(rows) == NotPlaced(NO_MISS), (check, outcome)


def test_wi_m2_09_a_consistency_fail_without_the_answer_holds_no_step():
    rows = with_rows(passing(), row("consistency", "fail", "citations_differ", repeat=0),
                     *query_miss())
    d = run(rows, [query_obs()], query_question())
    assert isinstance(d, Diagnosis), d
    assert d.category == "wrong_query_in_agent" and d.inconsistent is True


# --- review r1 #1: every exemption is listed ----------------------------------------------------


@pytest.mark.parametrize("reason", ["column_count", "row_count", "rows_differ"])
def test_wi_m2_09_each_listed_rows_reason_places_step_4(reason):
    d = run(with_rows(passing(), *query_miss(reason=reason)), [query_obs()], query_question())
    assert isinstance(d, Diagnosis), d
    assert (d.step, d.category) == (4, "wrong_query_in_agent")


@pytest.mark.parametrize("reason", ["some_new_rows_reason", None, "", "ROWS_DIFFER", "rows_differ "])
def test_wi_m2_09_an_unlisted_rows_reason_holds_step_4_and_yields_no_rule(reason):
    facts = row("facts_match", "fail", "expected_value_missing", missing_values=["12"])  # a later step that could place
    assert run(with_rows(passing(), row("rows_match", "fail", reason), facts)) == NotPlaced(NO_RULE)


def test_wi_m2_09_the_listed_rows_reasons_are_the_row_checks_fail_reasons():
    """Every fail reason the row check can write is listed (scorers/exact.py's string literals): placed at step 4,
    or held there (diagnosis 1.8: no_sql has no answer rows for either step-4 category)."""
    import ast
    import inspect

    from genie_one_eval.attribution import rules
    from genie_one_eval.scorers import exact

    tree = ast.parse(inspect.getsource(exact))
    written = set()
    for node in ast.walk(tree):
        elts = node.elts if isinstance(node, ast.Tuple) else node.args[1:] if isinstance(node, ast.Call) else []
        if len(elts) >= 2 and isinstance(elts[0], ast.Constant):
            first, second = elts[0].value, elts[1]
            if first in ("fail", False) and isinstance(second, ast.Constant) and isinstance(second.value, str):
                written.add(second.value)
    assert written == set(rules.ROWS_FAIL_REASONS) | set(rules.ROWS_HELD_REASONS)
    assert not set(rules.ROWS_FAIL_REASONS) & set(rules.ROWS_HELD_REASONS)


def test_wi_m2_09_a_no_sql_fail_places_no_step_4_category_and_holds_step_4():
    """Diagnosis 1.8: an answer with no SQL where the reference has rows is a miss no step-4 rule places."""
    no_sql = row("rows_match", "fail", "no_sql")
    assert run(with_rows(passing(), no_sql)) == NotPlaced(NO_RULE)
    facts = row("facts_match", "fail", "expected_value_missing", missing_values=["12"])
    assert run(with_rows(passing(), no_sql, facts)) == NotPlaced(NO_RULE)  # step 5 doesn't place past it
    stale = row("freshness", "fail", "stale",
                stale=[{"ref": MV, "kind": "table_or_metric_view", "against": "baseline"}])
    d = run(with_rows(passing(), no_sql, stale))
    assert (d.step, d.category) == (2, "stale_context")
    assert all(s.step != 4 for s in d.secondary)
    picked = row("reference_wrong", "uncalibrated", pick="reference_wrong")
    assert run(with_rows(passing(), no_sql, picked)) == NotPlaced(NO_RULE)  # never a Benchmark fix


def test_wi_m2_09_a_no_sql_miss_counts_against_answer_accuracy_but_isnt_a_fix_confidence_miss():
    from genie_one_eval.report.scorecard import compute_measures
    from genie_one_eval.rules.answer import answer_check
    from genie_one_eval.scorers import grade_question
    from genie_one_eval.scorers.exact import ReferenceResult

    q = question(reference_sql="SELECT sum(revenue) FROM main.finance.mv_revenue")
    observations = [obs(1, [cite("table_or_metric_view", MV)]), obs(2, [cite("table_or_metric_view", MV)])]
    reference = ReferenceResult(columns=[{"name": "revenue", "type_text": "DECIMAL(12,2)"}], rows=[["12.00"]])
    ctx = SlotContext(run_id=RUN, metadata=Reader(), references={"q-1": reference})
    rows = grade_question(q, observations, reference, ctx)
    verdict = next(s for s in rows if (s.check_id, s.repeat) == ("rows_match", 0))
    assert (verdict.outcome, verdict.reason) == ("fail", "no_sql")
    assert {(s.outcome, s.reason) for s in rows if s.check_id == "reference_wrong" and s.repeat > 0} == {
        ("not_evaluable", "no_answer_sql")}
    assert isinstance(diagnose(q, rows, observations, ctx), NotPlaced)
    # CD2f: the question's one answer check is the rule's, from its own expectations (reference SQL: rows_match).
    measures = {m["id"]: m for m in compute_measures(rows, diagnoses=[],
                                                     answer_checks={q.id: answer_check(q.expectations())},
                                                     judge_trusted=False)}
    accuracy = measures["answer_accuracy"]
    assert (accuracy["evaluable"], accuracy["failed_question_ids"]) == (1, ["q-1"])
    assert measures["fix_confidence"]["evaluable"] == 0


@pytest.mark.parametrize("reason", ["citations_differ", "headline_values_differ", "checks_differ"])
def test_wi_m2_09_each_listed_inconsistency_reason_holds_no_step_and_marks_it(reason):
    rows = with_rows(passing(), row("consistency", "fail", reason, repeat=0), *query_miss())
    d = run(rows, [query_obs()], query_question())
    assert isinstance(d, Diagnosis), d
    assert (d.step, d.inconsistent) == (4, True)


@pytest.mark.parametrize("reason", ["some_new_consistency_reason", None, "", "CITATIONS_DIFFER"])
def test_wi_m2_09_an_unlisted_consistency_reason_holds_step_2_and_yields_no_rule(reason):
    rows = with_rows(passing(), row("consistency", "fail", reason, repeat=0), *query_miss())
    assert run(rows, [query_obs()], query_question()) == NotPlaced(NO_RULE)


def _undecided(repeat: int = 1) -> Score:
    """source_exists while an unread Page decides Hidden or Missing (F-047 review r2)."""
    return row("source_exists", "fail", "hidden_or_missing_undecided", repeat=repeat, checked=[],
               unreadable=[{"ref": "revenue", "kind": "key_term", "term": "revenue", "unread": [PAGE], "hidden": [MV]}],
               unranked_findings=[{"ref": TBL, "kind": "table_or_metric_view", "outcome": "missing_context"}])


STALE_TBL = row("freshness", "fail", "stale", stale=[{"ref": TBL, "kind": "table_or_metric_view", "against": "baseline",
                                                      "updated_at": "2026-10-02T00:00:00Z"}])


@pytest.mark.parametrize("q,later", [
    (question(), []), (query_question(), query_miss()),
    (question(), [row("facts_match", "fail", "expected_value_missing", missing_values=["12"])]),
    (question(), [STALE_TBL]),
], ids=["nothing_else", "rows", "facts", "stale_at_step_2"])
def test_wi_m2_09_an_undecided_source_holds_step_2_above_every_category_but_hidden(q, later):
    # Hidden or Missing ranks above Stale, and step 2 above 4 and 5: no placed category is the first failure.
    rows = with_rows(passing(), _undecided(), *later)
    assert run(rows, [query_obs(citations=list(CITABLE))], q) == NotPlaced(NO_RULE)


CITABLE = (cite("table_or_metric_view", MV), cite("table_or_metric_view", TBL), cite("page", PAGE), cite("agent", AGENT))
RUNS = int(os.environ.get("G1E_PROPERTY_RUNS", "3000"))


def _failures(repeat: int) -> list[Score]:
    """A row of every kind the rules read, failing (or not evaluable) on one repeat."""
    return [
        row("source_exists", "fail", "hidden_from_identity", repeat=repeat,
            findings=[{"ref": MV, "kind": "metric_view", "outcome": "hidden_from_identity"}]),
        row("source_exists", "fail", "missing_context", repeat=repeat,
            findings=[{"ref": "revenue", "kind": "key_term", "outcome": "missing_context", "term": "revenue"}]),
        _undecided(repeat),
        row("freshness", "fail", "stale", repeat=repeat, stale=[{"ref": TBL, "kind": "table_or_metric_view", "against": "baseline"}]),
        row("citation_match", "fail", "expected_source_not_cited", repeat=repeat),
        row("defined_term_cited", "fail", "no_citation_for_defined_term", repeat=repeat),
        row("context_sufficiency", "uncalibrated", repeat=repeat, **AI_FAIL),
        row("route_match", "fail", "route_differs", repeat=repeat),
        row("rows_match", "fail", "rows_differ", repeat=repeat),
        row("rows_match", "fail", "some_new_rows_reason", repeat=repeat),
        row("rows_match", "fail", "no_sql", repeat=repeat),
        row("reference_wrong", "uncalibrated", repeat=repeat, pick="reference_wrong"),
        row("facts_match", "fail", "expected_value_missing", repeat=repeat, missing_values=["12"]),
        row("groundedness", "uncalibrated", repeat=repeat, **AI_FAIL),
    ]


COMBINED = (
    row("consistency", "fail", "answer_and_citations_differ", repeat=0, conflicting=True),
    row("consistency", "fail", "citations_differ", repeat=0),
    row("rows_match", "fail", "rows_differ", repeat=0, inconsistent=True),
)


def _question_rows(rng) -> tuple[list[Score], list[Observation]]:
    """One question's rows: one or two repeats, each passing but for up to four failures, its own
    citations, and sometimes a combined repeat-0 row."""
    rows, observations = [], []
    for r in range(1, rng.choice((1, 2)) + 1):
        rows += with_rows(passing(r), *rng.sample(_failures(r), rng.randint(0, 4)))
        observations.append(obs(r, rng.sample(CITABLE, rng.randint(0, 3))))
    if rng.random() < 0.3:
        rows.append(rng.choice(COMBINED))
    return rows, observations


@settings(max_examples=RUNS, deadline=None)
@given(st.randoms())
def test_wi_m2_09_permuting_a_questions_failing_checks_changes_no_diagnosis(rng):
    """MR-REC-01: shuffle both collections. Reversing each control also forces both tie breaks."""
    rows, observations = _question_rows(rng)
    want = run(rows, observations)
    for _ in range(3):
        assert run(rng.sample(rows, len(rows)), rng.sample(observations, len(observations))) == want


def test_wi_m2_09_the_permutation_controls_hit_all_four_outcomes():
    first, second = query_obs(1), query_obs(2, [cite("page", PAGE)])
    rows = passing(1) + passing(2)
    for changes, expected in [
        ([], NO_MISS), ([_undecided()], NO_RULE),
        ([row("facts_match", "fail", "expected_value_missing", missing_values=["12"]),
          row("groundedness", "fail", verdict="fail")], "secondary"),
        ([COMBINED[0]], "inconsistent"),
    ]:
        scores = with_rows(rows, *changes)
        d = run(scores, [first, second])
        assert d == run(scores[::-1], [second, first])
        if isinstance(d, NotPlaced):
            assert d.reason == expected
        else:
            assert expected in {"secondary", "inconsistent"} and getattr(d, expected)


def test_wi_m2_09_a_proven_missing_on_another_repeat_never_places_above_an_undecided_source():
    missing = row("source_exists", "fail", "missing_context", repeat=2,
                  findings=[{"ref": TBL, "kind": "table_or_metric_view", "outcome": "missing_context"}])
    rows = with_rows([*passing(1), *passing(2)], _undecided(1), missing)
    assert run(rows, [obs(1, [cite("table_or_metric_view", MV)]), obs(2, [cite("table_or_metric_view", MV)])]) == NotPlaced(NO_RULE)


def test_wi_m2_09_a_placed_step_2_category_still_places_above_an_ordinary_holder():
    rows = with_rows(passing(), row("consistency", "fail", "some_new_consistency_reason", repeat=0), STALE_TBL)
    d = run(rows, [obs(1, [cite("table_or_metric_view", MV), cite("table_or_metric_view", TBL)])])
    assert isinstance(d, Diagnosis) and (d.step, d.category) == (2, "stale_context"), d


def test_wi_m2_09_a_proven_hidden_on_another_repeat_places_above_an_undecided_source():
    hidden = row("source_exists", "fail", "hidden_from_identity", repeat=2,
                 findings=[{"ref": MV, "kind": "metric_view", "outcome": "hidden_from_identity", "missing_privilege": "SELECT"}])
    rows = with_rows([*passing(1), *passing(2)], _undecided(1), hidden)
    d = run(rows, [obs(1, [cite("table_or_metric_view", MV)]), obs(2, [cite("table_or_metric_view", MV)])])
    assert isinstance(d, Diagnosis), d
    assert (d.step, d.category, d.asset_ref) == (2, "hidden_from_identity", f"metric_view:{MV}")


def test_wi_m2_09_an_unresolved_kind_gives_a_null_asset_ref_never_a_guess():
    stale = row("freshness", "fail", "stale", stale=[{"ref": "main.x.unknown", "kind": "table_or_metric_view", "against": "baseline"}])
    d = diagnose(question(), with_rows(passing(), stale), [obs(1)], SlotContext(run_id=RUN))
    assert d.category == "stale_context" and d.asset_ref is None


def test_wi_m2_09_facts_only_miss_is_step_5_unsupported_claim_naming_the_missing_fact_not_its_value():
    """G-REC-04, restated 2026-11-23: the reason says which expected fact is missing by its
    place in the question's list, and never quotes its value (the Question drawer lists the values)."""
    q = question(expected_facts=["Revenue was 12", "Region was EMEA"])
    facts = row("facts_match", "fail", "expected_value_missing", missing_values=["12", "EMEA"],
                facts=["Revenue was 12", "Region was EMEA"])
    d = run(with_rows(passing(), facts), [obs(1, [cite("page", PAGE), cite("table_or_metric_view", MV)])], q=q)
    assert (d.step, d.category, d.confidence, d.asset_ref) == (5, "unsupported_claim", "exact", None)
    assert run(with_rows(passing(), facts), [obs(1, [cite("table_or_metric_view", MV), cite("page", PAGE)])], q=q) == d
    assert d.reason == "The answer doesn't state expected facts 1 and 2 of 2; the Question drawer lists the values."
    assert "12" not in d.reason and "EMEA" not in d.reason


def test_wi_m2_09_facts_only_miss_with_rows_not_evaluable_and_nothing_cited_has_a_null_asset():
    base = with_rows(passing(), row("rows_match", "not_evaluable", "no_reference_sql"))
    facts = row("facts_match", "fail", "expected_value_missing", missing_values=["12"])
    d = run(with_rows(base, facts), [obs(1, [])])
    assert (d.step, d.category, d.asset_ref) == (5, "unsupported_claim", None)


def test_wi_m2_09_facts_and_rows_failing_is_step_4_with_facts_secondary():
    facts = row("facts_match", "fail", "expected_value_missing", missing_values=["12"])
    d = run(with_rows(passing(), facts, *query_miss()), [query_obs()], question(reference_sql="SELECT 12 AS revenue"))
    assert (d.step, d.category) == (4, "wrong_query_in_agent")
    assert [(s.step, s.category, s.check_id) for s in d.secondary] == [(5, "unsupported_claim", "facts_match")]


def test_wi_m2_09_facts_only_label_is_possible_by_the_contract_label_rule():
    contract = load_yaml(CONTRACT)
    rule = contract["label_rule"]
    facts = row("facts_match", "fail", "expected_value_missing", missing_values=["12"])
    d = run(with_rows(passing(), facts))
    likely = d.confidence == rule["likely_when"]["confidence"] and d.category not in rule["likely_when"]["category_not_in"]
    assert not likely  # labelled Possible (A-02)


def test_wi_m2_09_diagnose_run_returns_rows_and_the_unplaced_reasons():
    q2 = question(id="q-2")
    rows = with_rows(passing(), *query_miss())
    rows2 = [s.model_copy(update={"question_id": "q-2"}) for s in passing()]
    diagnoses, unplaced = diagnose_run([query_question(), q2], rows + rows2, [query_obs()], CTX)
    assert [d.question_id for d in diagnoses] == ["q-1"] and unplaced == {"q-2": NO_MISS}
    assert Diagnosis.from_row(diagnoses[0].to_row()) == diagnoses[0]


# --- qa's F-038 request: a check with no step never makes a question evaluable -------


def test_wi_m2_09_the_steps_are_the_contracts():
    from genie_one_eval.attribution.rules import STEPS

    checks = load_yaml(CONTRACT)["check_ids"]
    assert STEPS == {c["id"]: c["step"] for c in checks if c.get("step") is not None}


def test_wi_m2_09_a_check_that_makes_no_miss_never_places_a_diagnosis():
    """diagnosis 1.7 makes_miss: false means a fail is a finding only, never a miss and never a diagnosis. On
    route_match it is the generated item's off_route; a curated question's route_differs still places."""
    checks = load_yaml(CONTRACT)["check_ids"]
    no_miss = [c["id"] for c in checks if c.get("makes_miss") is False]
    # diagnosis 1.12 adds the two session judges: a finding only, never a miss
    # diagnosis 1.13: right_tool too
    # diagnosis 1.14: the conversation verdict too (its wrong turn is named, never placed as a miss yet)
    # diagnosis 1.16: data_unavailable and intent_clarify too
    # diagnosis 1.19: scope_match too (it names a cause only on a question missed)
    assert sorted(no_miss) == ["conversation", "conversation_completeness", "data_unavailable", "intent_clarify",
                               "knowledge_retention", "relay_match", "right_tool", "route_match", "scope_match",
                               "source_certified"]
    for check_id in no_miss:
        reason = "off_route" if check_id == "route_match" else "any_reason"
        d = run(with_rows(passing(), row(check_id, "fail", reason)))
        assert d == NotPlaced(NO_MISS), check_id
    differs = run(with_rows(passing(), row("route_match", "fail", "route_differs")))
    assert differs != NotPlaced(NO_MISS)


def _not_evaluable_except(check: str, outcome: str) -> list[Score]:
    """Every exact check not evaluable on one repeat, and one row of ``check`` with ``outcome``."""
    rows = [s.model_copy(update={"outcome": "not_evaluable", "reason": "no_reference"}) for s in passing()]
    return rows + [row(check, outcome)]


@pytest.mark.parametrize("check", ["earlier_conversation", "correctness", "recommendation"])
@pytest.mark.parametrize("outcome", ["pass", "fail", "uncalibrated"])
def test_wi_m2_09_a_step_less_row_leaves_a_question_with_no_evaluable_step(check, outcome):
    got = diagnose(question(), _not_evaluable_except(check, outcome), [obs(1)], CTX)
    assert got == NotPlaced(NO_EVALUABLE_STEP), (check, outcome, got)


def test_wi_m2_09_a_step_row_that_passes_still_makes_it_evaluable():  # the control
    got = diagnose(question(), _not_evaluable_except("groundedness", "pass"), [obs(1)], CTX)
    assert got == NotPlaced(NO_MISS)


def test_qa_f038_a_flag_row_doesnt_make_a_question_evaluable():
    """qa's named test (scratch/qa/s005f66/test_qa_f066.py), over every completed recorded fixture,
    with the earlier_conversation flag passing and failing: the not-placed reason is the same with
    and without the flag slot."""
    from genie_one_eval.scorers import grade_question
    from genie_one_eval.targets.fake import observation_from_fixture

    from .helpers import completed_fixture_names, load_fixture
    from .test_wi_m2_30_earlier_conversation import _conv, _with_flag, _without_flag

    moved = []
    for name in completed_fixture_names():
        for extras in (([], []), ([_conv("old-9")], [])):
            q = Question(id=name, question="x")
            base = [observation_from_fixture(load_fixture(name), run_id=RUN, question_id=name, repeat=r) for r in (1, 2)]
            observations = [o.model_copy(update={"citations": [c for c in o.citations if c.kind != "conversation"] + list(e),
                                                 "conversation_id": f"{name}-{o.repeat}"})
                            for o, e in zip(base, extras)]
            ctx = SlotContext(run_id=RUN, run_observations=tuple(observations))
            with_flag = grade_question(q, observations, None, ctx, slots=_with_flag())
            without = grade_question(q, observations, None, ctx, slots=_without_flag())
            _, np_with = diagnose_run([q], with_flag, observations)
            _, np_without = diagnose_run([q], without, observations)
            if np_with != np_without:
                moved.append((name, bool(extras[0]), np_without, np_with))
    assert moved == []
