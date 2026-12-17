"""Lane Q26l (ADR-116 section 12.1): an expected MCP server or skill is a source kind.

- an ``mcp_server`` source is matched by an observed call whose service is its ref, never by a citation;
- a source whose calls aren't read (tool_calls_unobserved), and every ``skill`` (no signal yet: skill_unobserved), is
  not_evaluable, never a fail, and never missing;
- an observable MCP server no call names is missing, a miss as any unmatched source is;
- the inventory's tool lines: an expected line, an observed call per service, graded by the sources check;
- the cause guard (conflicting_definitions) and the map's uncited list leave a missed tool source alone.

Synthetic data only. No test calls a model.
"""

from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from genie_one_eval import inventory
from genie_one_eval.attribution.rules import _conflicting_cited, _Facts
from genie_one_eval.contracts.observation import Citation, Observation, ToolCall
from genie_one_eval.contracts.question_set import ExpectedSource, Question
from genie_one_eval.contracts.score import Score
from genie_one_eval.map.graph import data_asset_names
from genie_one_eval.map.path import missing_sources
from genie_one_eval.rules.citations import TOOL_SOURCE_KINDS, graded_when_missing, names_a_source
from genie_one_eval.rules.sources import Source, source_diff, unobserved_reason
from genie_one_eval.scorers.ai import FakeGrader
from genie_one_eval.scorers.context import SlotContext
from genie_one_eval.scorers.sources import citation_match

RUN = "11111111-2222-4333-8444-555555555555"
AT = datetime(2026, 11, 5, 10, 0, tzinfo=timezone.utc)
HOST = "workspace.example.com"
PAGE = "00000000-0000-4000-8000-000000000101"
OTHER_PAGE = PAGE[:-3] + "999"
TABLE = "main.finance.mv_revenue"
MCP = "sales-mcp"


def _q(sources):
    return Question(id="q1", question="What was net revenue last quarter?",
                    expected_sources=[ExpectedSource(kind=k, ref=r) for k, r in sources])


def _cite(kind, ref):
    return Citation(kind=kind, ref=ref, label=ref, url=f"https://{HOST}/x")


def _call(service, tool="run_sql"):
    return ToolCall(service=service, tool=tool, latency_ms=5, status="ok", at=AT, source="audit")


def _obs(citations=(), calls=None, path_reasons=None):
    return Observation(run_id=RUN, question_id="q1", repeat=1, identity="app", status="completed", asked_at=AT,
                       polls=1, final_answer="Net revenue was $3.9M.", citations=list(citations), result=[],
                       genie_one_tool_calls=calls, path_reasons=path_reasons)


def _ctx():
    return SlotContext(run_id=RUN, llm_endpoint=None, grader=FakeGrader(), metadata=None)


# --- the contract and the one rule ---------------------------------------------------------------------------------


def test_the_contract_loads_an_mcp_server_and_a_skill_and_still_refuses_other_kinds():
    assert ExpectedSource(kind="mcp_server", ref=MCP).kind == "mcp_server"
    assert ExpectedSource(kind="skill", ref="lookup").kind == "skill"
    with pytest.raises(ValidationError):
        ExpectedSource(kind="web", ref="https://example.com")


def test_a_tool_source_names_a_source_and_is_graded_when_missing_while_no_citation_kind_is_one():
    assert TOOL_SOURCE_KINDS == {"mcp_server", "skill"}
    assert names_a_source("mcp_server") and names_a_source("skill")
    assert graded_when_missing("mcp_server") and graded_when_missing("skill")
    assert not names_a_source("query_result")


def test_an_mcp_server_is_matched_by_a_call_to_its_service_case_insensitively_and_never_by_a_citation():
    diff = source_diff([Source("mcp_server", "Sales-MCP")], [Source("table_or_metric_view", MCP)], services=[MCP])
    assert diff.missing == [] and diff.unobserved == []

    diff = source_diff([Source("mcp_server", MCP)], [], services=["other"])
    assert [s.ref for s in diff.missing] == [MCP]


def test_an_mcp_server_whose_calls_are_not_read_is_unobserved_and_never_missing():
    diff = source_diff([Source("mcp_server", MCP)], [], services=None)
    assert diff.missing == []
    assert [(s.ref, reason) for s, reason in diff.unobserved] == [(MCP, "tool_calls_unobserved")]


def test_a_skill_is_never_matched_nor_missing_until_a_signal_exists():
    diff = source_diff([Source("skill", "lookup")], [], services=["lookup"])
    assert diff.missing == []
    assert [reason for _s, reason in diff.unobserved] == ["skill_unobserved"]
    assert unobserved_reason("skill", None) == "skill_unobserved"
    assert unobserved_reason("mcp_server", ["x"]) is None


def test_citation_sources_are_judged_as_before_beside_a_tool_source():
    diff = source_diff([Source("page", PAGE), Source("mcp_server", MCP)], [Source("page", PAGE, "Revenue")],
                       services=[MCP])
    assert diff.missing == []
    assert diff.expected[0].label == "Revenue"


# --- the sources check (citation_match) -----------------------------------------------------------------------------


def test_the_sources_check_passes_when_the_citation_and_the_server_call_are_there():
    score = citation_match(_obs(citations=[_cite("page", PAGE)], calls=[_call(MCP)]),
                           _q([("page", PAGE), ("mcp_server", MCP)]))
    assert score.outcome == "pass"


def test_the_sources_check_fails_when_the_observed_calls_do_not_name_the_expected_server():
    score = citation_match(_obs(calls=[]), _q([("mcp_server", MCP)]))
    assert score.outcome == "fail" and score.reason == "expected_source_not_cited"
    assert score.evidence["missing"] == [["mcp_server", MCP]]


def test_the_sources_check_is_not_evaluable_while_the_calls_are_unread_and_never_a_fail():
    score = citation_match(_obs(citations=[_cite("page", PAGE)], calls=None), _q([("page", PAGE), ("mcp_server", MCP)]))
    assert score.outcome == "not_evaluable" and score.reason == "tool_calls_unobserved"
    assert score.evidence["unobserved"] == [["mcp_server", MCP, "tool_calls_unobserved"]]


def test_a_partial_join_is_not_read_either_so_a_call_it_shows_is_not_a_pass():
    score = citation_match(_obs(calls=[_call(MCP)], path_reasons=["genie_one_tool_calls_unread"]),
                           _q([("mcp_server", MCP)]))
    assert score.outcome == "not_evaluable" and score.reason == "tool_calls_unobserved"


def test_a_skill_is_not_evaluable_and_a_missed_citation_still_fails_beside_an_unread_server():
    assert citation_match(_obs(calls=[_call(MCP)]), _q([("skill", "lookup")])).reason == "skill_unobserved"
    score = citation_match(_obs(citations=[], calls=None), _q([("page", PAGE), ("mcp_server", MCP)]))
    assert score.outcome == "fail" and score.reason == "expected_source_not_cited"


# --- the inventory's tool lines -------------------------------------------------------------------------------------


def test_curated_expected_lines_name_an_mcp_server_and_a_skill_as_tool_lines():
    lines = inventory.curated_expected({"expected_sources": [{"kind": "mcp_server", "ref": MCP},
                                                            {"kind": "skill", "ref": "lookup"}]})
    assert [(x["kind"], x["asset_kind"], x["ref"]) for x in lines] == [("tool", "mcp_server", MCP), ("tool", "skill", "lookup")]


def test_observed_calls_become_one_tool_line_per_service_from_the_observation_and_from_the_view_path():
    obs = _obs(calls=[_call(MCP), _call(MCP, "list_tables"), _call("other")])
    lines = [x for x in inventory.observed_lines(inventory.used_from_observation(obs)) if x["kind"] == "tool"]
    assert [(x["ref"], x["asset_kind"], x["observed_by"]) for x in lines] == [
        (MCP, "mcp_server", "tool_call"), ("other", "mcp_server", "tool_call")]

    view = SimpleNamespace(final_answer="x", query_results=[], citations=[], query_items=[], handoff=None,
                           path=[SimpleNamespace(kind="tool_call", ref=f"{MCP}:run_sql"),
                                 SimpleNamespace(kind="answer", ref=None)])
    assert [x["ref"] for x in inventory.observed_lines(inventory.used_from_view(view)) if x["kind"] == "tool"] == [MCP]


def _rows(question_sources, obs):
    expected = inventory.curated_expected({"expected_sources": [{"kind": k, "ref": r} for k, r in question_sources]})
    scores = [citation_match(obs, _q(question_sources))]
    observed = inventory.observed_lines(inventory.used_from_observation(obs))
    return {x["kind"]: x for x in inventory.inventory_rows(expected, observed, scores) if x["kind"] == "tool"}


def test_a_called_server_grades_matched_by_the_sources_check_it_passed():
    row = _rows([("mcp_server", MCP), ("page", PAGE)], _obs(citations=[_cite("page", PAGE)], calls=[_call(MCP)]))["tool"]
    assert (row["grade"], row["check_id"], row["reason"]) == ("matched", "citation_match", None)


def test_an_uncalled_server_grades_missing_and_an_unread_one_not_checked_with_its_reason():
    row = _rows([("mcp_server", MCP)], _obs(calls=[]))["tool"]
    assert (row["grade"], row["reason"]) == ("missing", "expected_source_not_cited")

    row = _rows([("mcp_server", MCP)], _obs(calls=None))["tool"]
    assert (row["grade"], row["check_id"], row["reason"]) == ("not_checked", "citation_match", "tool_calls_unobserved")


def test_a_skill_line_is_not_checked_with_the_no_signal_reason():
    row = _rows([("skill", "lookup")], _obs(calls=None))["tool"]
    assert (row["grade"], row["reason"]) == ("not_checked", "skill_unobserved")


# --- the cause guard and the map ------------------------------------------------------------------------------------


def _facts(question, obs):
    rows = {"source_exists": Score(run_id=RUN, question_id="q1", repeat=1, check_id="source_exists", outcome="pass")}
    return _Facts(question=question, obs=obs, rows=rows, metadata=None)


def _sources_miss(missing):
    return Score(run_id=RUN, question_id="q1", repeat=1, check_id="citation_match", outcome="fail",
                 reason="expected_source_not_cited", evidence={"missing": missing})


def test_a_missed_mcp_server_places_no_conflicting_definition_beside_a_cited_page():
    question = _q([("page", PAGE), ("mcp_server", MCP)])
    obs = _obs(citations=[_cite("page", PAGE)], calls=[])
    assert _conflicting_cited(_facts(question, obs), _sources_miss([["mcp_server", MCP]])) is None


def test_a_missed_citation_still_places_a_conflicting_definition_when_a_tool_is_missed_too():
    question = _q([("page", OTHER_PAGE), ("mcp_server", MCP)])
    obs = _obs(citations=[_cite("page", PAGE)], calls=[])
    finding = _conflicting_cited(_facts(question, obs), _sources_miss([["page", OTHER_PAGE], ["mcp_server", MCP]]))
    assert finding is not None and finding.category == "conflicting_definitions"


@pytest.mark.parametrize("calls", [[], [_call(MCP)]])
def test_a_tool_call_does_not_become_the_target_of_a_separate_page_substitution(calls):
    expected = ("page", OTHER_PAGE)
    for sources in ([expected, ("mcp_server", MCP)], [("mcp_server", MCP), expected]):
        question = _q(sources)
        obs = _obs(citations=[_cite("page", PAGE)], calls=calls)
        score = citation_match(obs, question)
        finding = _conflicting_cited(_facts(question, obs), score)
        assert finding.asset_ref == f"page:{PAGE}" and MCP not in finding.reason
        assert expected[1] in finding.reason
        # If tool observations change we cannot silently reuse a stale diff.
        unread = obs.model_copy(update={"genie_one_tool_calls": None})
        assert _conflicting_cited(_facts(question, unread), score) is None
        assert _conflicting_cited(_facts(question, obs), score.model_copy(update={"trace_id": "other"})) is None


def test_the_uncited_list_and_the_run_map_names_never_read_a_tool_source_as_an_asset():
    question = _q([("page", PAGE), ("mcp_server", MCP)])
    obs = _obs(citations=[], calls=None)
    assert [m.ref for m in missing_sources(obs, question)] == [f"page:{PAGE}"]
    assert not any("mcp_server" in name for name in data_asset_names([question], [obs]))
