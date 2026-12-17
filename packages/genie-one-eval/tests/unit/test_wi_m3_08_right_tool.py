"""WI-M3-08 (MF2 item 4): the "right tool" check, a deterministic MLflow ``@scorer`` over the TOOL spans.

Membership only, by name: every tool Genie One called is one the question expects, and every expected tool was
called. Order and efficiency are not judged here (they need the trace judge, which the audit defers). A question
declares its expected tools as MLflow's own ``expected_tool_calls`` expectation. No question can declare them yet
(question_set has no field for it), so a question without them is ``not_evaluable``, never ``pass``."""

import ast
from pathlib import Path

import pytest
from mlflow.entities import Feedback

from genie_one_eval.scorers import right_tool as rt
from genie_one_eval.tracing.gateway_join import TOOL_CALLS_INGESTING, TOOL_CALLS_UNREAD

from .test_wi_m2_23_trace_builder import built, handoff_obs, local_mlflow  # noqa: F401
from .test_wi_m3_08_tool_spans import CALLS, with_calls

SRC = Path(rt.__file__)


@pytest.mark.parametrize("called, expected, verdict", [
    (["gmail_search", "slack_search_public_and_private"], ["slack_search_public_and_private", "gmail_search"], "pass"),
    (["gmail_search", "gmail_search"], ["gmail_search"], "pass"),  # membership, not a count
    ([], [], "pass"),  # the question expects no tool, and none was called
    (["gmail_search", "slack_read_thread"], ["gmail_search"], "fail"),  # a wrong tool
    (["gmail_search"], ["gmail_search", "slack_read_thread"], "fail"),  # an expected tool missing
    ([], ["gmail_search"], "fail"),
])
def test_wi_m3_08_right_tool_verdict_is_membership_by_name(called, expected, verdict):
    got, reason = rt.right_tool_verdict(called, expected)
    assert got == verdict, reason


def test_wi_m3_08_right_tool_verdict_names_the_wrong_and_the_missing_tools():
    _, reason = rt.right_tool_verdict(["gmail_search", "slack_read_thread"], ["gmail_search", "genie_ask"])
    assert "slack_read_thread" in reason and "genie_ask" in reason


def test_wi_m3_08_right_tool_is_not_evaluable_without_declared_tools():
    assert rt.right_tool_verdict(["gmail_search"], None)[0] == "not_evaluable"


def test_wi_m3_08_right_tool_scorer_reads_the_tool_spans_of_a_built_trace(local_mlflow):
    _, trace = built(with_calls(handoff_obs(), CALLS), local_mlflow)
    right = rt.right_tool(trace=trace, expectations={rt.EXPECTED_TOOLS_KEY: [
        {"name": "gmail_search"}, {"name": "slack_search_public_and_private"}]})
    assert isinstance(right, Feedback) and right.value == "pass", right
    wrong = rt.right_tool(trace=trace, expectations={rt.EXPECTED_TOOLS_KEY: [{"name": "gmail_search"}]})
    assert wrong.value == "fail", wrong


def test_wi_m3_08_right_tool_does_not_count_poll_or_sql_steps_as_tools(local_mlflow):
    # No tool calls: the trace holds poll and SQL steps, which are not tools, so an expectation of none passes.
    _, trace = built(with_calls(handoff_obs(), []), local_mlflow)
    assert rt.called_tools(trace) == []
    assert rt.right_tool(trace=trace, expectations={rt.EXPECTED_TOOLS_KEY: []}).value == "pass"


@pytest.mark.parametrize("expectations", [None, {}, {rt.EXPECTED_TOOLS_KEY: None}])
def test_wi_m3_08_right_tool_scorer_is_not_evaluable_without_expectations(local_mlflow, expectations):
    _, trace = built(with_calls(handoff_obs(), CALLS), local_mlflow)
    assert rt.right_tool(trace=trace, expectations=expectations).value == "not_evaluable"


def test_wi_m3_08_right_tool_scorer_is_not_evaluable_without_a_trace():
    assert rt.right_tool(trace=None, expectations={rt.EXPECTED_TOOLS_KEY: []}).value == "not_evaluable"


def test_wi_m3_08_right_tool_is_a_scorer_named_right_tool():
    assert rt.right_tool.name == "right_tool"


def test_wi_m3_08_right_tool_module_imports_no_builtin_judge():
    """The built-in tool-call judges (ToolCallCorrectness, ToolCallEfficiency) are blocked."""
    names = []
    for node in ast.walk(ast.parse(SRC.read_text())):
        if isinstance(node, ast.ImportFrom):
            names.append(node.module or "")
        elif isinstance(node, ast.Import):
            names += [a.name for a in node.names]
        elif isinstance(node, ast.Name):
            names.append(node.id)
    assert not [n for n in names if "builtin" in n or n.startswith("ToolCall")]


@pytest.mark.parametrize("calls, reasons", [
    (None, None),  # the join is pending: no tool spans is not "no call"
    (CALLS, [TOOL_CALLS_INGESTING]),  # a call may still be missing
    ([], [TOOL_CALLS_UNREAD]),  # a read failed, so an empty list may be stale
])
def test_wi_m3_08_right_tool_is_not_evaluable_unless_the_calls_are_observed(local_mlflow, calls, reasons):
    obs = with_calls(handoff_obs(), calls).model_copy(update={"path_reasons": reasons})
    _, trace = built(obs, local_mlflow)
    assert rt.right_tool(trace=trace, expectations={rt.EXPECTED_TOOLS_KEY: []}).value == "not_evaluable"


def test_wi_m3_08_right_tool_is_evaluable_when_the_empty_list_was_read(local_mlflow):
    _, trace = built(with_calls(handoff_obs(), []), local_mlflow)
    assert rt.right_tool(trace=trace, expectations={rt.EXPECTED_TOOLS_KEY: []}).value == "pass"
    assert rt.right_tool(trace=trace, expectations={rt.EXPECTED_TOOLS_KEY: [{"name": "gmail_search"}]}).value == "fail"
