"""Expected tools are ground truth. A question declares expected_tools (question_set
1.112), a benchmark record carries them as MLflow's expected_tool_calls and reads them back, and the right_tool check
grades each repeat's tool calls against them: a check of its own beside the sources, in no measure, placing no
diagnosis, and a flag for consistency. Synthetic data only."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest
from pydantic import ValidationError

from genie_one_eval.attribution.combine import combine
from genie_one_eval.contracts.observation import Observation, ToolCall
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.datasets.mlflow_uc import authored_record, question_from_record
from genie_one_eval.report import scorecard
from genie_one_eval.scorers import grade_question
from genie_one_eval.scorers.run import expectations_for
from genie_one_eval.tracing.gateway_join import TOOL_CALLS_INGESTING

NOW = datetime(2026, 12, 5, 9, 0, tzinfo=timezone.utc)
RUN = "00000000-0000-4000-8000-0000000000b1"
TOOLS = [{"name": "uc_search", "kind": "tool"}, {"name": "finance-mcp", "kind": "mcp", "display_name": "Finance MCP"}]


def _question(tools=TOOLS) -> Question:
    return Question(id="q-tools-1", question="Which region led last quarter?",
                    **({} if tools is None else {"expected_tools": tools}))


def _call(tool: str, service: str = "genie-one") -> ToolCall:
    return ToolCall(service=service, tool=tool, latency_ms=5, status="ok", at=NOW, source="gateway")


def _obs(calls, repeat=1, status="completed", reasons=None) -> Observation:
    return Observation(run_id=RUN, question_id="q-tools-1", repeat=repeat, identity="app", status=status,
                       final_answer="North led." if status == "completed" else None, asked_at=NOW,
                       completed_at=NOW if status == "completed" else None, error_at=NOW if status == "error" else None,
                       polls=1, genie_one_tool_calls=calls, path_reasons=reasons)


def _right_tool(question, observations):
    return [s for s in grade_question(question, observations, None) if s.check_id == "right_tool"]


# --- the declaration -------------------------------------------------------------------------------------------------

def test_m11_a_question_declares_expected_tools_by_name_and_kind():
    q = _question()
    assert [(t.name, t.kind) for t in q.expected_tools] == [("uc_search", "tool"), ("finance-mcp", "mcp")]
    assert _question(None).expected_tools is None  # not declared: nothing is expected or checked


@pytest.mark.parametrize("bad", [[{"name": "x", "kind": "plugin"}], [{"name": "", "kind": "tool"}],
                                 [{"name": "has space", "kind": "tool"}], [{"kind": "tool"}], []])
def test_m11_an_expected_tool_off_the_contract_is_refused(bad):
    with pytest.raises(ValidationError):
        _question(bad)


def test_m11_the_questions_stored_expectations_keep_the_tools_and_read_back_whole():
    q = _question()
    stored = q.expectations()
    back = Question(id=q.id, question=q.question, **{k: v for k, v in stored.items() if k != "schema_version"})
    assert back == q
    assert "expected_tools" not in _question(None).expectations()  # a question without them stores as before


def test_m11_a_benchmark_record_carries_mlflows_expected_tool_calls_and_reads_back():
    record = authored_record(_question(), origin="chat")
    calls = record["expectations"]["expected_tool_calls"]
    assert [c["name"] for c in calls] == ["uc_search", "finance-mcp"]  # MLflow reads each entry's name
    back, _ = question_from_record(record, untagged="target")
    assert back.expected_tools == _question().expected_tools
    plain = authored_record(_question(None), origin="chat")
    assert "expected_tool_calls" not in plain["expectations"]
    assert question_from_record(plain, untagged="target")[0].expected_tools is None


def test_m11_evaluates_expectations_column_names_them_as_mlflow_does():
    expectations = expectations_for(_question())
    assert [c["name"] for c in expectations["expected_tool_calls"]] == ["uc_search", "finance-mcp"]
    assert "expected_tools" not in expectations


# --- the right_tool check ----------------------------------------------------------------------------------------------

def test_m11_right_tool_passes_when_every_expected_tool_is_used_and_nothing_else():
    rows = _right_tool(_question(), [_obs([_call("uc_search"), _call("lookup", service="finance-mcp")])])
    assert [(r.repeat, r.outcome) for r in rows if r.repeat > 0] == [(1, "pass")]


def test_m11_an_mcp_server_is_matched_by_any_call_to_it():
    q = _question([{"name": "finance-mcp", "kind": "mcp"}])
    rows = _right_tool(q, [_obs([_call("lookup", service="finance-mcp"), _call("another", service="finance-mcp")])])
    assert {r.outcome for r in rows if r.repeat > 0} == {"pass"}


def test_m11_a_missing_tool_fails_and_names_it():
    rows = [r for r in _right_tool(_question(), [_obs([_call("uc_search")])]) if r.repeat > 0]
    assert [(r.outcome, r.reason) for r in rows] == [("fail", "tool_not_called")]
    assert "finance-mcp" in rows[0].evidence["not_called"]


def test_m11_a_call_no_one_expected_fails_and_names_it():
    calls = [_call("uc_search"), _call("lookup", service="finance-mcp"), _call("web_search")]
    rows = [r for r in _right_tool(_question(), [_obs(calls)]) if r.repeat > 0]
    assert [(r.outcome, r.reason) for r in rows] == [("fail", "tool_not_expected")]
    assert rows[0].evidence["not_expected"] == ["web_search"]


@pytest.mark.parametrize("obs", [_obs(None), _obs([], reasons=[TOOL_CALLS_INGESTING]), _obs(None, status="error")],
                         ids=["join-pending", "join-partial", "errored"])
def test_m11_unobserved_tool_calls_are_not_evaluable_never_a_fail(obs):
    rows = [r for r in _right_tool(_question(), [obs]) if r.repeat > 0]
    assert [r.outcome for r in rows] == ["not_evaluable"]


def test_m11_a_question_with_no_expected_tools_gets_no_right_tool_row():
    assert _right_tool(_question(None), [_obs([_call("uc_search")])]) == []


def test_m11_right_tool_is_a_flag_for_consistency_and_in_no_measure():
    q = _question([{"name": "uc_search", "kind": "tool"}])
    observations = [_obs([_call("uc_search")], repeat=1), _obs([], repeat=2)]
    rows = grade_question(q, observations, None)
    by_repeat = {r.repeat: r.outcome for r in rows if r.check_id == "right_tool"}
    assert by_repeat[1] == "pass" and by_repeat[2] == "fail"
    combined = combine(rows, observations)
    consistency = [r for r in combined if r.check_id == "consistency" and r.repeat == 0]
    assert all(r.outcome != "fail" for r in consistency)  # the repeats' tools differing doesn't make it inconsistent
    tier, measure, _ = scorecard.CHECKS["right_tool"]
    assert (tier, measure) == ("exact", None)
