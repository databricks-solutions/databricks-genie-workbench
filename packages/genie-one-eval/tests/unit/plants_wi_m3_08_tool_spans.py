"""WI-M3-08 (MF2 item 4): planted faults in Genie One's tool spans, run by path (see plantkit). Each plant
breaks one thing the ask trace must carry, and the named test must fail on its own assertion:

- a poll (or SQL) step read as a TOOL span, so MLflow's judges count our polls as Genie One's tools;
- no mlflow.chat.tools on the turn, so MLflow asks the default model for the tools;
- tool order lost: the tool spans start together, or every seq is the same;
- the turn says "observed" while the join is still pending, so no-call reads as a pass.

Run from the worktree:  .venv/bin/python packages/genie-one-eval/tests/unit/plants_wi_m3_08_tool_spans.py --scratch DIR
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

BUILD = "src/genie_one_eval/tracing/build.py"
RIGHT_TOOL = "src/genie_one_eval/scorers/right_tool.py"
T = "tests/unit/test_wi_m3_08_tool_spans.py::"
T_RIGHT = "tests/unit/test_wi_m3_08_right_tool.py::"

PLANTS = [
    Plant("a poll step read as a TOOL span", BUILD,
          '"type": SpanType.CHAIN, "inputs": {"poll_index": step.poll_index}',
          '"type": SpanType.TOOL, "inputs": {"poll_index": step.poll_index}',
          T + "test_wi_m3_08_poll_and_sql_spans_are_steps_not_tools"),
    Plant("a SQL step read as a TOOL span", BUILD,
          '"type": SpanType.CHAIN, "inputs": {"sql": item.sql}',
          '"type": SpanType.TOOL, "inputs": {"sql": item.sql}',
          T + "test_wi_m3_08_poll_and_sql_spans_are_steps_not_tools"),
    Plant("no mlflow.chat.tools on the turn", BUILD,
          '"attributes": {conventions.CHAT_TOOLS: chat_tools(obs)}})',
          '"attributes": {}})',
          T + "test_wi_m3_08_the_tools_genie_one_can_call_sit_on_one_chat_model_span"),
    Plant("tool times lost: every tool starts with the ask", BUILD,
          "        previous = min(max(when, start_ns, previous), end_ns)",
          "        previous = start_ns",
          T + "test_wi_m3_08_tool_spans_keep_list_order_and_stay_inside_the_ask"),
    Plant("tool seq lost: every tool is seq 1", BUILD,
          "conventions.TOOL_SEQ_ATTRIBUTE: seq}",
          "conventions.TOOL_SEQ_ATTRIBUTE: 1}",
          T + "test_wi_m3_08_tool_order_and_presence_are_evidence"),
    Plant("a pending join reads as observed", BUILD,
          '    if source is None:\n        return "unknown"',  # observation 1.32: tool_call_source's None
          '    if source is None:\n        return "observed"',
          T + "test_wi_m3_08_the_turn_says_whether_the_tool_calls_are_observed"),
    Plant("right_tool judges a pending join as a fail", RIGHT_TOOL,
          '    elif state != "observed":',
          '    elif False:',
          T_RIGHT + "test_wi_m3_08_right_tool_is_not_evaluable_unless_the_calls_are_observed"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
