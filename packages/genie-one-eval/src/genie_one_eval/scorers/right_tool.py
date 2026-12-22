"""The "right tool" check (item 4): a deterministic MLflow ``@scorer`` over the TOOL spans of an ask trace.

Membership by name: every tool Genie One called is one the question expects, and every expected tool was called.
Order and efficiency are not judged here: they need a trace judge, which the audit defers. Exact checks stay
code, so this is code, not a judge, and it is not a built-in ToolCall judge (blocked:).

A question declares its expected tools as MLflow's own expectation, ``expected_tool_calls`` (a list of ``{name}``,
genai/scorers/scorer_utils.py ``parse_tool_call_expectations``). A question declares them as question_set's
``expected_tools`` (1.20; a conversation's turn has its own), which the run passes on under MLflow's name
(scorers/run.py ``expectations_for``). With none declared the scorer is ``not_evaluable``. An empty list is a
declaration that no tool is expected (MLflow's built-ins read an empty list as absent; this check doesn't).
It is also ``not_evaluable`` unless the trace's turn span says its tool calls are ``observed`` (contract 1.29): a
trace graded while the gateway join is pending holds no tool spans, which must not read as "no call".
"""

from __future__ import annotations

from typing import Any

import mlflow
from mlflow.entities import Feedback

from genie_one_eval.contracts import mlflow_conventions as conventions
from genie_one_eval.contracts.observation import errored_reason
from genie_one_eval.tracing.storage_form import storage_value

EXPECTED_TOOLS_KEY = "expected_tool_calls"  # MLflow's expectation key, read as is
TOOL_SPAN_TYPE = "TOOL"
NAME = "right_tool"
PASS, FAIL, NOT_EVALUABLE = "pass", "fail", "not_evaluable"  # the repo's verdict words (mlflow_conventions FEEDBACK_VALUES)


def called_tools(trace) -> list[str]:
    """The tools a trace shows Genie One called, in order. A TOOL span's tool is ``inputs.call.tool_name``, else
    the span's name: MLflow's rule (genai/utils/trace_utils.py ``_extract_tool_name_from_span``, lines 197-203)."""
    if trace is None:
        return []
    names = []
    for span in sorted((s for s in trace.data.spans if s.span_type == TOOL_SPAN_TYPE), key=lambda s: s.start_time_ns or 0):
        inputs = storage_value(span.inputs)  # the storage form: a UC trace reads its inputs back as JSON text
        call = inputs.get("call") if isinstance(inputs, dict) else None
        tool = call.get("tool_name") if isinstance(call, dict) else None
        names.append(tool if isinstance(tool, str) and tool else span.name)
    return names


def turn_tool_calls(trace) -> str | None:
    """The turn span's ``tool_calls`` state (mlflow_conventions 1.29), or None when the trace has no turn span or
    no state. Only ``observed`` says the tool spans are the calls Genie One made."""
    if trace is None:
        return None
    turn = conventions.span_text(conventions.SpanName.TURN)
    for span in trace.data.spans:
        if span.name == turn:
            outputs = storage_value(span.outputs)  # the storage form, as for inputs
            outputs = outputs if isinstance(outputs, dict) else {}
            return outputs.get(conventions.TURN_TOOL_CALLS)
    return None


def expected_tools(expectations: Any) -> list[str] | None:
    """The expected tool names, or None when the question declares none (or the declaration is malformed)."""
    if not isinstance(expectations, dict) or expectations.get(EXPECTED_TOOLS_KEY) is None:
        return None
    names = []
    for item in expectations[EXPECTED_TOOLS_KEY]:
        name = item.get("name") if isinstance(item, dict) else None
        if not isinstance(name, str) or not name:
            return None
        names.append(name)
    return names


def right_tool_verdict(called: list[str], expected: list[str] | None) -> tuple[str, str]:
    """(pass | fail | not_evaluable, the reason). Membership by name: repeats of a tool don't count."""
    if expected is None:
        return NOT_EVALUABLE, "no expected tools declared for this question"
    want, got = set(expected), set(called)
    wrong, missing = sorted(got - want), sorted(want - got)
    if not wrong and not missing:
        return PASS, "every tool called is expected, and every expected tool was called"
    parts = []
    if wrong:
        parts.append("not expected: " + ", ".join(wrong))
    if missing:
        parts.append("not called: " + ", ".join(missing))
    return FAIL, "; ".join(parts)


# --- the cascade's slot (diagnosis 1.13) -----------------------------------------------------------
# Grading is Delta-first (scorers/feedback.py): the slot writes the right_tool rows from each repeat's recorded tool
# calls, the ones its trace's TOOL spans are built from, and evaluate copies them onto the trace as Feedback.

CHECK_ID = NAME
GRADER_REF = "exact.right_tool@1"
TOOL_NOT_CALLED, TOOL_NOT_EXPECTED = "tool_not_called", "tool_not_expected"
UNOBSERVED, REPEAT_ERROR = "tool_calls_unobserved", "repeat_error"


def _row(obs, outcome: str, reason: str | None = None, **evidence):
    from genie_one_eval.contracts.score import Score

    return Score(run_id=obs.run_id, question_id=obs.question_id, repeat=obs.repeat, check_id=CHECK_ID, outcome=outcome,
                 reason=reason, grader_kind="exact", grader_ref=GRADER_REF, evidence=evidence)


def tools_verdict(expected, calls) -> tuple[str, str | None, dict]:
    """(outcome, reason, evidence) of one repeat's calls (each with ``service`` and ``tool``) against the question's
    expected tools: a tool or skill is used when a call names it as its tool, an mcp server when a call goes to it. A
    call is expected when its tool is an expected tool or skill, or its service an expected server. Repeats of a call
    don't count. Both kinds of miss at once read tool_not_called; the evidence names both."""
    servers = {t.name for t in expected if t.kind == "mcp"}
    tools = {t.name for t in expected if t.kind != "mcp"}
    used = {c.tool for c in calls} | {c.service for c in calls if c.service is not None}  # 1.32: a null server is none
    not_called = sorted((tools | servers) - used)
    not_expected = sorted({c.tool for c in calls if c.tool not in tools and c.service not in servers})
    evidence = {"expected": sorted(tools | servers), "called": sorted({c.tool for c in calls}),
                "not_called": not_called, "not_expected": not_expected}
    if not_called:
        return FAIL, TOOL_NOT_CALLED, evidence
    if not_expected:
        return FAIL, TOOL_NOT_EXPECTED, evidence
    return PASS, None, evidence


def right_tool_run(question, observations, ctx) -> list:
    """The right_tool slot: one row per repeat of a question that declares expected_tools, none for any other. A repeat
    whose tool calls aren't fully observed (the gateway join pending, or partial: tracing.build.tool_calls_state, the
    turn span's own rule) is not evaluable, never a call not made."""
    from genie_one_eval.tracing.build import tool_calls_state

    if question.expected_tools is None:
        return []
    rows = []
    for obs in sorted(observations, key=lambda o: o.repeat):
        if obs.status == "error":
            rows.append(_row(obs, NOT_EVALUABLE, errored_reason(obs)))
        elif tool_calls_state(obs) != "observed":
            rows.append(_row(obs, NOT_EVALUABLE, UNOBSERVED))
        else:
            outcome, reason, evidence = tools_verdict(question.expected_tools, obs.genie_one_tool_calls or [])
            rows.append(_row(obs, outcome, reason, **evidence))
    return rows


@mlflow.genai.scorer
def right_tool(trace=None, expectations=None) -> Feedback:
    state = turn_tool_calls(trace)
    if trace is None:
        verdict, reason = NOT_EVALUABLE, "no trace"
    elif state != "observed":  # a pending or partial join: no tool span is a call not made, so nothing is judged
        verdict, reason = NOT_EVALUABLE, f"the tool calls aren't fully observed ({state or 'no turn span'})"
    else:
        verdict, reason = right_tool_verdict(called_tools(trace), expected_tools(expectations))
    return Feedback(name=NAME, value=verdict, rationale=reason)
