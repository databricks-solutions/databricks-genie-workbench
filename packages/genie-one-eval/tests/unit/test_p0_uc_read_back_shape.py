"""P0 (dev runs 14 to 16): a trace read back from Unity Catalog holds the evidence the build wrote, in its storage form:
inputs and outputs as JSON text, scalar attributes as text (55447 reads back "55447"), an empty statement id as "", and a key
the storage adds (the trace's user) that the build never wrote. The comparison must see that as in sync, and still catch a
real change, part by part. Synthetic values only."""

from __future__ import annotations

import json
from types import SimpleNamespace

from genie_one_eval.contracts.observation import Column, QueryItem, QueryResult
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.tracing import build

from . import test_lane_b28p_group_ask as g


def _obs(rows_hash="h1", final_answer="synthetic"):
    result = QueryResult(item_id="i1", columns=[Column(name="region"), Column(name="revenue")], row_count=2,
                         rows_sample=[["north", 12.5], ["south", None]], rows_hash=rows_hash)
    return g._obs(g.RUN, "q0", 1, "1001").model_copy(update={
        "query_items": [QueryItem(item_id="i1", sql="SELECT 1")], "result": [result],
        "final_answer": final_answer, "polls": 8, "latency_ms": 55447})


Q = Question(id="q0", question="Q0?", persona="base")


def _as_read_back(obs, question, *, rows_hash=None, extra=None):
    """The trace as UC reads it back: each span's inputs and outputs as JSON text, each attribute as text, an empty statement
    id as "", a key the storage adds (user.id), and the evidence rows as the build wrote them."""
    spans = []
    for name, span_type, inputs, outputs, attributes in build._evidence_rows(obs, question):
        attrs = {k: (v if isinstance(v, str) else json.dumps(v, default=str) if isinstance(v, (dict, list)) else
                     ("" if v is None else str(v))) for k, v in attributes.items()}
        attrs["user.id"] = "synthetic-user"
        spans.append(SimpleNamespace(name=name, span_type=span_type, inputs=json.dumps(inputs, default=str),
                                     outputs=json.dumps(outputs, default=str), attributes=attrs))
    if rows_hash is not None:
        spans = [SimpleNamespace(**{**s.__dict__, "outputs": s.outputs.replace('"h1"', f'"{rows_hash}"')})
                 for s in spans]
    if extra is not None:
        spans = [SimpleNamespace(**{**s.__dict__, "outputs": extra(s.outputs)}) for s in spans]
    return SimpleNamespace(info=SimpleNamespace(trace_id="tr-synthetic"), data=SimpleNamespace(spans=spans))


def test_a_trace_read_back_in_the_storage_form_is_in_sync_with_its_observation():
    obs = _obs()
    trace = _as_read_back(obs, Q)
    assert build.in_sync(trace, obs, Q)
    assert build.mismatch_parts(trace, obs, Q) == []


def test_a_changed_rows_hash_is_caught_as_its_part_and_nothing_else():
    obs = _obs()
    trace = _as_read_back(obs, Q, rows_hash="a-different-hash")
    assert not build.in_sync(trace, obs, Q)
    assert build.mismatch_parts(trace, obs, Q) == ["reads"]


def test_a_changed_final_answer_is_caught_in_the_answer_and_the_reply_parts():
    obs = _obs()
    trace = _as_read_back(_obs(final_answer="a different answer"), Q)
    assert not build.in_sync(trace, obs, Q)
    assert build.mismatch_parts(trace, obs, Q) == ["answer", "reply"]


def test_the_tool_reader_sees_the_tool_a_read_back_span_names_as_json_text():
    from genie_one_eval.scorers.right_tool import TOOL_SPAN_TYPE, called_tools

    tool = SimpleNamespace(name="tool.synthetic", span_type=TOOL_SPAN_TYPE, start_time_ns=0,
                           inputs=json.dumps({"call": {"tool_name": "genie_ask"}}), outputs="{}")
    assert called_tools(SimpleNamespace(data=SimpleNamespace(spans=[tool]))) == ["genie_ask"]


def test_a_numeric_attribute_that_reads_back_different_is_caught_and_the_same_text_is_not():
    obs = _obs()
    assert build.in_sync(_as_read_back(obs, Q), obs, Q)  # "55447" is 55447
    trace = _as_read_back(obs, Q)
    trace.data.spans[0].attributes["latency_ms"] = "1"  # the root span's latency, read back as another number
    assert not build.in_sync(trace, obs, Q)
    assert build.mismatch_parts(trace, obs, Q) == ["answer"]
