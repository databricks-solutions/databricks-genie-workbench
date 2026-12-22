"""Route and source-authority checks over a stored observation and the item's route.

route_match (generated items), source_certified and deprecated_cited, and the
no-citation case of all three. Synthetic data only. The checks read the stored observation
(its path and citations) and the item's golden route; the run-start keys aren't read here.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from genie_one_eval.attribution.rules import NO_MISS, NotPlaced, diagnose
from genie_one_eval.contracts.benchmark import GoldenRoute
from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.observation import Citation, Observation, PathEvent
from genie_one_eval.contracts.question_set import ExpectedRoute, Question
from genie_one_eval.contracts.score import Score
from genie_one_eval.scorers.context import (
    FakeMetadataReader,
    MetadataAccessError,
    SlotContext,
    TableMeta,
)
from genie_one_eval.scorers.sources import (
    deprecated_cited,
    route_match,
    source_certified,
)

RUN = "00000000-0000-4000-8000-0000000000c3"
QID = "q-gen-12"
T0 = datetime(2026, 11, 2, 9, 0, tzinfo=UTC)
HOST = "https://workspace.example.com"
MV = "main.finance.mv_revenue"
TBL = "main.finance.orders"
AGENT = "0123456789abcdef0123456789abcdef"
OTHER_AGENT = "fedcba9876543210fedcba9876543210"
CERTIFIED = [("system.certification_status", "certified")]
DEPRECATED = [("system.certification_status", "deprecated")]
ROUTE = {
    "schema_version": 1, "kind": "metric_view", "asset_refs": [{"kind": "metric_view", "ref": MV}],
    "sql": "SELECT MEASURE(`net_revenue`) AS `net_revenue` FROM `main`.`finance`.`mv_revenue`",
    "measure": "net_revenue", "group_by": [], "filters": [], "time_grain": None, "as_of": None,
    "timezone": "America/New_York", "run_as": "app_sp", "curated": None, "corroboration": None, "agent": None,
    "accepted_sources": [{"kind": "metric_view", "ref": MV}],
}
CTX = SlotContext(run_id=RUN, metadata=FakeMetadataReader(tables={MV: TableMeta(MV, "metric_view"), TBL: TableMeta(TBL, "table")}))


def question(accepted=None, generated=True) -> Question:
    route = None
    if generated:
        route = GoldenRoute.model_validate({**ROUTE, "accepted_sources": accepted or ROUTE["accepted_sources"]})
    return Question(id=QID, question="What was net revenue by region?", golden_route=route)


def curated(expected: ExpectedRoute) -> Question:
    """A curated question: no golden route, an expected_route."""
    return Question(id=QID, question="How many customers churned in Q3?", expected_route=expected)


def cite(kind: str, ref: str) -> Citation:
    return Citation(kind=kind, ref=ref, label=ref, url=f"{HOST}/x")


def path(*events: tuple[str, str]) -> list[PathEvent]:
    return [PathEvent(seq=i, kind=k, ref=r, label=r or k, at=None) for i, (k, r) in enumerate(events, start=1)]


def obs(citations=(), path_events=None, status: str = "completed", repeat: int = 1) -> Observation:
    return Observation(run_id=RUN, question_id=QID, repeat=repeat, identity="app", status=status, asked_at=T0,
                       polls=1, final_answer="ok", citations=list(citations), path=path_events)


class Tags:
    """A tag reader over dicts: an asset in ``unreadable`` can't be read (the reader's refusal)."""

    def __init__(self, rows: dict | None = None, unreadable=()):
        self.rows = rows or {}
        self.unreadable = set(unreadable)

    def tag_rows(self, full_name: str):
        if full_name in self.unreadable:
            raise MetadataAccessError("app_sp.scope_catalog.browse", full_name)
        return self.rows.get(full_name, [])


def row(check: str, outcome: str, reason: str | None = None, repeat: int = 1, **evidence) -> Score:
    return Score(run_id=RUN, question_id=QID, repeat=repeat, check_id=check, outcome=outcome, reason=reason,
                 evidence=evidence)


def answer_checks_pass() -> list[Score]:
    """The answer checks of a right answer: they pass whatever route it took."""
    return [row("rows_match", "pass"), row("freshness", "pass"), row("source_exists", "pass", findings=[]),
            row("consistency", "pass", repeat=0)]


# --- route_match --------------------------------------------------------------


def test_wi_m3g_12_route_match_passes_when_the_path_reaches_the_accepted_table():
    o = obs([cite("table_or_metric_view", MV)], path(("sql_table", f"table:{MV}"), ("citation", f"table_or_metric_view:{MV}")))
    (s,) = route_match(question(), [o], CTX)
    assert (s.check_id, s.outcome, s.reason) == ("route_match", "pass", None)


def test_wi_m3g_12_route_match_passes_on_a_hand_off_to_the_accepted_agent():
    q = question(accepted=[{"kind": "genie_agent", "ref": AGENT}])
    o = obs([cite("agent", AGENT)], path(("handoff", f"agent:{AGENT}"), ("citation", f"agent:{AGENT}")))
    (s,) = route_match(q, [o], CTX)
    assert s.outcome == "pass"


def test_wi_m3g_12_route_match_off_route_when_the_answer_reached_another_source():
    o = obs([cite("table_or_metric_view", TBL)], path(("sql_table", f"table:{TBL}"), ("citation", f"table_or_metric_view:{TBL}")))
    (s,) = route_match(question(), [o], CTX)
    assert (s.outcome, s.reason) == ("fail", "off_route")
    assert s.evidence["off_route"]["accepted"] == [f"metric_view:{MV}"]
    assert f"table_or_metric_view:{TBL}" in s.evidence["off_route"]["cited"]


def test_wi_m3g_12_route_match_off_route_on_a_hand_off_to_another_agent():
    q = question(accepted=[{"kind": "genie_agent", "ref": AGENT}])
    o = obs([cite("agent", OTHER_AGENT)], path(("handoff", f"agent:{OTHER_AGENT}"), ("citation", f"agent:{OTHER_AGENT}")))
    (s,) = route_match(q, [o], CTX)
    assert (s.outcome, s.reason) == ("fail", "off_route")


def test_diagnosis_1_32_off_route_but_right_is_a_miss_with_no_rule():
    """A correct answer through another source: the answer checks pass and the route is off_route. diagnosis 1.32
    (before: a finding only, 1.7): the route is a requirement, so it's a miss; it holds step 3, and no rule names a
    category for it, so it's not placed, no_rule, never clean."""
    o = obs([cite("table_or_metric_view", TBL)], path(("citation", f"table_or_metric_view:{TBL}")))
    (route,) = route_match(question(), [o], CTX)
    assert route.reason == "off_route"
    d = diagnose(question(), answer_checks_pass() + [route], [o], CTX)
    assert d == NotPlaced("no_rule")


# --- missing path data and no citations -----------------------------------------


def test_wi_m3g_12_route_match_missing_path_is_not_evaluable_never_a_pass():
    (s,) = route_match(question(), [obs([cite("table_or_metric_view", MV)], path_events=None)], CTX)
    assert (s.outcome, s.reason) == ("not_evaluable", "path_unread")


def test_wi_m3g_12_a_curated_agent_route_with_its_path_unread_is_path_unread_never_rebuilt():
    # Grade builds the path before any check (map/path.py with_events): the check never rebuilds it itself.
    (s,) = route_match(curated(ExpectedRoute(kind="agent", ref=AGENT)), [obs([cite("agent", AGENT)], path_events=None)], CTX)
    assert (s.outcome, s.reason) == ("not_evaluable", "path_unread")


def test_wi_m3g_12_route_match_with_no_citation_in_the_path_is_not_evaluable_no_citations():
    (s,) = route_match(question(), [obs([], path(("answer", None)))], CTX)
    assert (s.outcome, s.reason) == ("not_evaluable", "no_citations")


def test_wi_m3g_12_no_citations_makes_all_three_checks_not_evaluable():
    o = obs([], path_events=path(("answer", None)))
    tags = Tags({MV: CERTIFIED})
    (route,) = route_match(question(), [o], CTX)
    certified = source_certified(o, tags)
    deprecated = deprecated_cited(o, tags, CTX.metadata)
    for s in (route, certified, deprecated):
        assert (s.outcome, s.reason) == ("not_evaluable", "no_citations"), s.check_id


def test_wi_m3g_12_a_repeat_that_errored_is_not_evaluable_for_the_route():
    (s,) = route_match(question(), [obs(status="error")], CTX)
    assert (s.outcome, s.reason) == ("not_evaluable", "repeat_error")


def test_wi_m3g_12_a_curated_question_keeps_its_route_check_not_built():
    o = obs([cite("table_or_metric_view", MV)], path(("citation", f"table_or_metric_view:{MV}")))
    (s,) = route_match(question(generated=False), [o], CTX)
    assert (s.outcome, s.reason) == ("not_evaluable", "not_built")


def test_wi_m3g_12_a_curated_question_with_a_table_route_stays_not_built():
    """Only an expected_route naming a Genie Agent is built (diagnosis 1.11); a table route is not."""
    o = obs([cite("table_or_metric_view", MV)], path(("citation", f"table_or_metric_view:{MV}")))
    (s,) = route_match(curated(ExpectedRoute(kind="table_or_metric_view", ref=MV)), [o], CTX)
    assert (s.outcome, s.reason) == ("not_evaluable", "not_built")


def test_wi_m3g_12_1_curated_agent_route_passes_on_a_hand_off_to_the_expected_agent():
    o = obs([cite("agent", AGENT)], path(("handoff", f"agent:{AGENT}"), ("citation", f"agent:{AGENT}")))
    (s,) = route_match(curated(ExpectedRoute(kind="agent", ref=AGENT)), [o], CTX)
    assert (s.outcome, s.reason) == ("pass", None)


def test_wi_m3g_12_1_curated_agent_route_fails_route_differs_on_a_hand_off_to_another_agent():
    o = obs([cite("agent", OTHER_AGENT)], path(("handoff", f"agent:{OTHER_AGENT}"), ("citation", f"agent:{OTHER_AGENT}")))
    (s,) = route_match(curated(ExpectedRoute(kind="agent", ref=AGENT)), [o], CTX)
    assert (s.outcome, s.reason) == ("fail", "route_differs")
    assert s.evidence["route_differs"] == {"handed_to": [f"genie_agent:{OTHER_AGENT}"], "expected": [f"genie_agent:{AGENT}"]}


def test_wi_m3g_12_1_curated_agent_route_fails_route_differs_on_a_citation_of_another_agent():
    o = obs([cite("agent", OTHER_AGENT)], path(("citation", f"agent:{OTHER_AGENT}")))
    (s,) = route_match(curated(ExpectedRoute(kind="agent", ref=AGENT)), [o], CTX)
    assert (s.outcome, s.reason) == ("fail", "route_differs")


def test_diagnosis_1_32_reaching_no_agent_fails_route_differs_naming_what_was_reached_instead():
    # The answer came straight from a metric view (the agent's own, as like as not): it didn't go through the agent.
    o = obs([cite("table_or_metric_view", MV)], path(("citation", f"table_or_metric_view:{MV}")))
    (s,) = route_match(curated(ExpectedRoute(kind="agent", ref=AGENT)), [o], CTX)
    assert (s.outcome, s.reason) == ("fail", "route_differs")
    assert s.evidence["route_differs"] == {"handed_to": [], "expected": [f"genie_agent:{AGENT}"],
                                           "reached": [f"table_or_metric_view:{MV}"]}


def test_diagnosis_1_32_one_expected_agent_source_is_the_route_two_are_none():
    from genie_one_eval.contracts.question_set import ExpectedSource
    from genie_one_eval.scorers.sources import expected_agent_route

    via_metric_view = obs([cite("table_or_metric_view", MV)], path(("citation", f"table_or_metric_view:{MV}")))
    one = Question(id=QID, question="How many customers churned in Q3?",
                   expected_sources=[ExpectedSource(kind="agent", ref=AGENT.upper()), ExpectedSource(kind="table_or_metric_view", ref=MV)])
    assert expected_agent_route(one) == ExpectedRoute(kind="agent", ref=AGENT)
    assert route_match(one, [via_metric_view], CTX)[0].reason == "route_differs"
    two = one.model_copy(update={"expected_sources": [*one.expected_sources, ExpectedSource(kind="agent", ref=OTHER_AGENT)]})
    assert expected_agent_route(two) is None
    assert route_match(two, [via_metric_view], CTX)[0].reason == "not_built"
    named = one.model_copy(update={"expected_route": ExpectedRoute(kind="agent", ref=OTHER_AGENT)})
    assert expected_agent_route(named) == ExpectedRoute(kind="agent", ref=OTHER_AGENT)  # a named route wins


def test_wi_m3g_12_1_curated_agent_route_with_no_citation_is_not_evaluable_no_citations():
    o = obs([], path(("handoff", f"agent:{OTHER_AGENT}")))
    (s,) = route_match(curated(ExpectedRoute(kind="agent", ref=AGENT)), [o], CTX)
    assert (s.outcome, s.reason) == ("not_evaluable", "no_citations")


def test_wi_m3g_12_1_route_differs_places_wrong_agent_at_step_3_naming_the_expected_agent():
    o = obs([cite("agent", OTHER_AGENT)], path(("handoff", f"agent:{OTHER_AGENT}"), ("citation", f"agent:{OTHER_AGENT}")))
    q = curated(ExpectedRoute(kind="agent", ref=AGENT))
    (route,) = route_match(q, [o], CTX)
    d = diagnose(q, answer_checks_pass() + [route], [o], CTX)
    assert isinstance(d, Diagnosis), d
    assert (d.step, d.category, d.owner_role, d.asset_ref) == (3, "wrong_agent", "agent_author", f"agent:{AGENT}")


# --- source_certified -------------------------------------------------------------


def test_wi_m3g_12_source_certified_passes_when_a_cited_asset_is_certified():
    o = obs([cite("table_or_metric_view", MV), cite("table_or_metric_view", TBL)])
    s = source_certified(o, Tags({MV: CERTIFIED, TBL: []}))
    assert (s.check_id, s.outcome) == ("source_certified", "pass")


def test_wi_m3g_12_source_certified_fails_when_no_cited_asset_is_certified():
    o = obs([cite("table_or_metric_view", TBL)])
    s = source_certified(o, Tags({TBL: []}))
    assert (s.outcome, s.reason) == ("fail", "no_certified_source")


def test_wi_m3g_12_source_certified_fail_places_no_diagnosis():
    o = obs([cite("table_or_metric_view", TBL)])
    d = diagnose(question(), answer_checks_pass() + [source_certified(o, Tags({TBL: []}))], [o], CTX)
    assert d == NotPlaced(NO_MISS)


def test_wi_m3g_12_source_certified_unknown_tags_are_not_evaluable_never_a_fail():
    o = obs([cite("table_or_metric_view", TBL)])
    s = source_certified(o, Tags(unreadable=[TBL]))
    assert (s.outcome, s.reason) == ("not_evaluable", "certification_unknown")


def test_wi_m3g_12_source_certified_unknown_next_to_no_certified_is_not_a_fail():
    o = obs([cite("table_or_metric_view", MV), cite("table_or_metric_view", TBL)])
    s = source_certified(o, Tags({MV: []}, unreadable=[TBL]))
    assert s.outcome == "not_evaluable"


def test_wi_m3g_12_source_certified_with_no_tag_reader_is_not_evaluable():
    o = obs([cite("table_or_metric_view", TBL)])
    s = source_certified(o, None)
    assert (s.outcome, s.reason) == ("not_evaluable", "certification_unknown")


# --- deprecated_cited ---------------------------------------------------------------


def test_wi_m3g_12_deprecated_cited_fails_and_is_stale_context_for_the_source_owner():
    o = obs([cite("table_or_metric_view", TBL)])
    s = deprecated_cited(o, Tags({TBL: DEPRECATED}), CTX.metadata)
    assert (s.outcome, s.reason) == ("fail", "deprecated_cited")
    assert s.evidence["deprecated_cited"]["assets"] == [f"table:{TBL}"]
    d = diagnose(question(), answer_checks_pass() + [s], [o], CTX)
    assert isinstance(d, Diagnosis), d
    assert (d.step, d.category, d.owner_role, d.confidence) == (2, "stale_context", "source_owner", "exact")
    assert d.asset_ref == f"table:{TBL}"


def test_wi_m3g_12_deprecated_cited_passes_when_no_cited_asset_is_deprecated():
    o = obs([cite("table_or_metric_view", MV)])
    s = deprecated_cited(o, Tags({MV: CERTIFIED}), CTX.metadata)
    assert (s.check_id, s.outcome) == ("deprecated_cited", "pass")


def test_wi_m3g_12_deprecated_cited_fails_even_when_another_cited_asset_is_unreadable():
    o = obs([cite("table_or_metric_view", TBL), cite("table_or_metric_view", MV)])
    s = deprecated_cited(o, Tags({TBL: DEPRECATED}, unreadable=[MV]), CTX.metadata)
    assert (s.outcome, s.reason) == ("fail", "deprecated_cited")


def test_wi_m3g_12_deprecated_cited_unknown_tags_are_not_evaluable_never_a_pass():
    o = obs([cite("table_or_metric_view", TBL)])
    s = deprecated_cited(o, Tags(unreadable=[TBL]), CTX.metadata)
    assert (s.outcome, s.reason) == ("not_evaluable", "certification_unknown")


def test_wi_m3g_12_deprecated_asset_whose_kind_cant_be_shown_gets_no_asset_ref():
    o = obs([cite("table_or_metric_view", TBL)])
    s = deprecated_cited(o, Tags({TBL: DEPRECATED}), None)
    d = diagnose(question(), answer_checks_pass() + [s], [o], SlotContext(run_id=RUN))
    assert (d.step, d.category, d.asset_ref) == (2, "stale_context", None)
    assert d.owner_role == "source_owner"


@pytest.mark.parametrize("check", ["route_match", "source_certified", "deprecated_cited"])
def test_wi_m3g_12_each_check_is_a_scores_row_of_its_own_check_id(check):
    o = obs([cite("table_or_metric_view", MV)], path(("citation", f"table_or_metric_view:{MV}")))
    rows = route_match(question(), [o], CTX) if check == "route_match" else [
        source_certified(o, Tags({MV: CERTIFIED})) if check == "source_certified"
        else deprecated_cited(o, Tags({MV: CERTIFIED}), CTX.metadata)]
    assert [s.check_id for s in rows] == [check]
