"""Lane Q26j (ADR-116 Accepted; package/diagnosis 1.19): the answer inventory is the engine's one
source, each observed line says how it was observed and whether it's in the scope, and scope_match names an
out-of-scope hand-off or source as the cause of a question already missed, never a miss alone. Walk 3 L3-15's
shape: a question handed to a Genie Agent outside the scope, its rows wrong. Synthetic names only."""

from __future__ import annotations

from genie_one_eval.attribution.rules import NO_MISS, NotPlaced, diagnose
from genie_one_eval.contracts.observation import Citation, Handoff, Observation
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.inventory import observed_lines, used_from_observation, with_scope
from genie_one_eval.scorers.context import SlotContext
from genie_one_eval.scorers.scope_match import (
    NO_SCOPE,
    OUT_OF_SCOPE_AGENT,
    OUT_OF_SCOPE_SOURCE,
    ScopeRefs,
    scope_match,
)

from .test_wi_m2_09_rules import CTX, HOST, MV, RUN, T0, TBL, passing, row, with_rows

IN_AGENT = "0123456789abcdef0123456789abcdef"
OUT_AGENT = "fedcba9876543210fedcba9876543210"
OUTSIDE_TBL = "other.sales.orders"
SCOPE = ScopeRefs(version=3, refs=frozenset({f"agent:{IN_AGENT}", f"uc:{MV}", f"uc:{TBL}"}), domains=("finance",))


def cite(kind: str, ref: str) -> Citation:
    return Citation(kind=kind, ref=ref, label=ref, url=f"{HOST}/x")


def obs(repeat: int = 1, citations=(), handoff: str | None = None, status: str = "completed") -> Observation:
    hand = Handoff(status="matched", agent_id=handoff) if handoff else None
    return Observation(run_id=RUN, question_id="q-1", repeat=repeat, identity="app", status=status, asked_at=T0,
                       polls=1, final_answer="5 rows", citations=list(citations), handoff=hand)


def ctx(scope: ScopeRefs | None = SCOPE) -> SlotContext:
    return SlotContext(run_id=RUN, metadata=CTX.metadata, scope=scope)


def q(**kw) -> Question:
    return Question(id="q-1", question="How did revenue move last quarter?", **kw)


# --- the inventory in the engine ------------------------------------------------------------


def test_q26j_observed_lines_say_how_each_was_observed():
    used = used_from_observation(obs(citations=[cite("table_or_metric_view", MV), cite("agent", OUT_AGENT)], handoff=IN_AGENT))
    by = {(line["kind"], line["ref"]): line["observed_by"] for line in observed_lines(used)}
    assert by[("read", MV)] == "citation"
    assert by[("agent", IN_AGENT)] == "handoff"
    assert by[("agent", OUT_AGENT)] == "citation"


def test_q26j_with_scope_marks_read_and_agent_lines_in_or_out_and_leaves_the_rest_alone():
    used = used_from_observation(obs(citations=[cite("table_or_metric_view", MV), cite("table_or_metric_view", OUTSIDE_TBL),
                                                cite("agent", OUT_AGENT)]))
    lines = with_scope(observed_lines(used), SCOPE)
    scope = {(line["kind"], line["ref"]): line["scope"] for line in lines}
    assert scope[("read", MV)] == "in"
    assert scope[("read", OUTSIDE_TBL)] == "out"
    assert scope[("agent", OUT_AGENT)] == "out"
    assert all(line["scope"] is None for line in lines if line["kind"] in ("fact", "behaviour"))
    assert {line["scope"] for line in with_scope(observed_lines(used), None) if line["kind"] == "read"} == {"unknown"}


# --- scope_match ------------------------------------------------------------------------------


def test_q26j_scope_match_passes_when_everything_used_is_in_the_scope():
    [s] = scope_match(q(), [obs(citations=[cite("table_or_metric_view", MV)], handoff=IN_AGENT)], ctx())
    assert (s.check_id, s.outcome, s.reason) == ("scope_match", "pass", None)


def test_q26j_scope_match_fails_out_of_scope_agent_for_a_hand_off_outside_the_scope():
    [s] = scope_match(q(), [obs(citations=[cite("agent", OUT_AGENT)])], ctx())
    assert (s.outcome, s.reason) == ("fail", OUT_OF_SCOPE_AGENT)
    assert s.evidence == {"out_of_scope": [f"agent:{OUT_AGENT}"], "scope_version": 3, "domains": ["finance"]}


def test_q26j_scope_match_fails_out_of_scope_source_for_a_table_outside_the_scope():
    [s] = scope_match(q(), [obs(citations=[cite("table_or_metric_view", OUTSIDE_TBL)])], ctx())
    assert (s.outcome, s.reason) == ("fail", OUT_OF_SCOPE_SOURCE)
    assert s.evidence["out_of_scope"] == [f"table:{OUTSIDE_TBL}"]


def test_q26j_scope_match_with_no_scope_is_not_evaluable_never_a_fail():
    [s] = scope_match(q(), [obs(citations=[cite("agent", OUT_AGENT)])], ctx(None))
    assert (s.outcome, s.reason) == ("not_evaluable", NO_SCOPE)
    [e] = scope_match(q(), [obs(status="error")], ctx())
    assert (e.outcome, e.reason) == ("not_evaluable", "repeat_error")


# --- attribution: option C --------------------------------------------------------------------

OUT_AGENT_ROW = row("scope_match", "fail", OUT_OF_SCOPE_AGENT, out_of_scope=[f"agent:{OUT_AGENT}"], scope_version=3,
                    domains=["finance"])
OUT_SOURCE_ROW = row("scope_match", "fail", OUT_OF_SCOPE_SOURCE, out_of_scope=[f"table:{OUTSIDE_TBL}"], scope_version=3,
                     domains=["finance"])
ROWS_WRONG = row("rows_match", "fail", "row_count")
NOT_CITED = row("citation_match", "fail", "expected_source_not_cited")


def test_q26j_l3_15_an_out_of_scope_hand_off_on_a_wrong_answer_is_the_cause_on_the_scopes_domain():
    rows = with_rows(passing(1), ROWS_WRONG, NOT_CITED, OUT_AGENT_ROW)
    result = diagnose(q(), rows, [obs(citations=[cite("agent", OUT_AGENT)])], CTX)
    assert not isinstance(result, NotPlaced), result
    assert (result.step, result.category, result.asset_ref) == (3, "out_of_scope_agent", "domain:finance")
    assert result.owner_role == "domain_curator"
    assert not (result.asset_ref or "").startswith("question:")


def test_q26j_an_out_of_scope_hand_off_on_a_right_answer_is_a_finding_never_a_miss():
    rows = with_rows(passing(1), OUT_AGENT_ROW)
    assert diagnose(q(), rows, [obs(citations=[cite("agent", OUT_AGENT)])], CTX) == NotPlaced(NO_MISS)


def test_q26j_out_of_scope_agent_comes_ahead_of_wrong_agent_which_stays_secondary():
    differs = row("route_match", "fail", "route_differs", route_differs={"handed_to": [f"genie_agent:{OUT_AGENT}"],
                                                                         "expected": [f"genie_agent:{IN_AGENT}"]})
    rows = with_rows(passing(1), ROWS_WRONG, differs, OUT_AGENT_ROW)
    result = diagnose(q(expected_route={"kind": "agent", "ref": IN_AGENT}), rows, [obs(citations=[cite("agent", OUT_AGENT)])], CTX)
    assert result.category == "out_of_scope_agent"
    assert "wrong_agent" in [s.category for s in result.secondary]


def test_q26j_with_no_scope_domain_the_out_of_scope_agent_falls_to_the_expected_agent_else_no_asset():
    no_domain = OUT_AGENT_ROW.model_copy(update={"evidence": {**OUT_AGENT_ROW.evidence, "domains": []}})
    rows = with_rows(passing(1), ROWS_WRONG, no_domain)
    routed = diagnose(q(expected_route={"kind": "agent", "ref": IN_AGENT}), rows, [obs()], CTX)
    assert routed.asset_ref == f"agent:{IN_AGENT}"
    assert diagnose(q(), rows, [obs()], CTX).asset_ref is None


def test_q26j_an_out_of_scope_source_is_step_2_on_the_expected_in_scope_source():
    rows = with_rows(passing(1), ROWS_WRONG, NOT_CITED, OUT_SOURCE_ROW)
    expected = q(expected_sources=[{"kind": "table_or_metric_view", "ref": MV}])
    result = diagnose(expected, rows, [obs(citations=[cite("table_or_metric_view", OUTSIDE_TBL)])], CTX)
    assert (result.step, result.category) == (2, "out_of_scope_source")
    assert result.asset_ref == f"metric_view:{MV}"


def test_q26j_the_1_17_guard_widens_to_a_scope_match_fail():
    conflicting = row("consistency", "fail", "answer_and_citations_differ", repeat=0, conflicting=True)
    rows = with_rows(passing(1) + passing(2), OUT_SOURCE_ROW, conflicting, ROWS_WRONG)
    result = diagnose(q(), rows, [obs(1, [cite("table_or_metric_view", OUTSIDE_TBL)]), obs(2, [cite("table_or_metric_view", MV)])], CTX)
    assert getattr(result, "category", None) != "conflicting_definitions"
