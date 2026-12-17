"""WI-M2-34, trace review r2 (decided past the cap): tracing/emit.py takes span names and
tag keys only as the mirror's SpanName/TagKey members (or a Patterned built from one) and raises
ConventionError on anything else, before MLflow is called, however the string was bound.

The negative fixtures are the reviewer's two plants (a module constant ``ROOT = "off_contract"``,
and ``"off_contract"`` in place of the run ID key in the trace's tags) and three binding forms (a
string through a dict, a function return and a class attribute). Each is refused even when the
string is the contract's own value: only a member passes. Synthetic values only.
"""

import pytest

from genie_one_eval.contracts import mlflow_conventions as c
from genie_one_eval.contracts.mlflow_conventions import ConventionError, Patterned, SpanName, TagKey
from genie_one_eval.tracing import emit

RUN = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"
GOOD_TAGS = {TagKey.RUN_ID: RUN, TagKey.QUESTION_ID: "q01", TagKey.REPEAT: "1"}


@pytest.fixture
def calls(monkeypatch):
    """MLflow's two calls replaced by a recorder: what reached MLflow, if anything."""
    seen = []
    monkeypatch.setattr(emit.mlflow, "start_span_no_context", lambda **kw: seen.append(("span", kw)) or kw)
    monkeypatch.setattr(emit.mlflow, "set_tags", lambda tags: seen.append(("tags", tags)))
    return seen


def _root(name, tags=None, metadata=None):
    return emit.start_root(name, span_type="CHAIN", inputs={}, attributes={}, tags=GOOD_TAGS if tags is None else tags,
                           metadata=metadata or {}, experiment_id="1", start_time_ns=0)


# --- the binding forms a string can arrive by --------------------------------------------------------

ROOT = "off_contract"  # the reviewer's plant 1, as a module constant
NAMES = {"root": c.SPAN_ROOT}  # a dict holding the contract's own value


def _name_from_a_function():
    return c.SPAN_ROOT


class Names:
    ROOT = c.SPAN_ROOT


NEGATIVE_NAMES = {
    "reviewer_root_constant": lambda: ROOT,
    "through_a_dict": lambda: NAMES["root"],
    "through_a_function_return": _name_from_a_function,
    "through_a_class_attribute": lambda: Names.ROOT,
    "a_str_spelled_like_a_member": lambda: "SpanName.ROOT",
    "a_tag_key_as_a_span_name": lambda: TagKey.RUN_ID,
    "a_patterned_member_unfilled": lambda: SpanName.POLL,
}


@pytest.mark.parametrize("form", sorted(NEGATIVE_NAMES))
def test_wi_m2_34_emit_refuses_a_span_name_that_isnt_a_member(calls, form):
    with pytest.raises(ConventionError):
        _root(NEGATIVE_NAMES[form]())
    with pytest.raises(ConventionError):
        emit.start_child(NEGATIVE_NAMES[form](), span_type="TOOL", parent=None, inputs={}, attributes={}, start_time_ns=0)
    assert calls == []  # refused before MLflow


NEGATIVE_TAGS = {
    "reviewer_run_id_key": {"off_contract": RUN, TagKey.QUESTION_ID: "q01"},  # the reviewer's plant 2
    "the_contract_key_as_a_str": {c.RUN_ID: RUN},
    "through_a_dict": {NAMES["root"]: RUN},
    "through_a_function_return": {_name_from_a_function(): RUN},
    "through_a_class_attribute": {Names.ROOT: RUN},
    "a_span_name_as_a_tag_key": {SpanName.ROOT: RUN},
    "the_agent_pattern_unfilled": {TagKey.AGENT: "true"},
}


@pytest.mark.parametrize("form", sorted(NEGATIVE_TAGS))
def test_wi_m2_34_emit_refuses_a_tag_key_that_isnt_a_member(calls, form):
    with pytest.raises(ConventionError):
        _root(SpanName.ROOT, tags=NEGATIVE_TAGS[form])
    with pytest.raises(ConventionError):
        _root(SpanName.ROOT, metadata=NEGATIVE_TAGS[form])
    with pytest.raises(ConventionError):
        emit.set_run_tags(NEGATIVE_TAGS[form])
    assert calls == []


@pytest.mark.parametrize("member,part", [
    (SpanName.POLL, "1"), (SpanName.POLL, True), (SpanName.POLL, -1), (SpanName.POLL, 1.0),
    (SpanName.SQL, ""), (SpanName.SQL, 1), (TagKey.AGENT, ""), (TagKey.AGENT, None),
    (SpanName.ROOT, 1), (TagKey.RUN_ID, "x"),  # no placeholder to fill
])
def test_wi_m2_34_a_patterned_name_checks_its_part(member, part):
    with pytest.raises(ConventionError):
        Patterned(member, part)


def test_wi_m2_34_emit_passes_members_and_patterned_names_as_the_contracts_text(calls):
    """The control: members reach MLflow as the mirror's strings."""
    agent = "0123456789ABCDEF0123456789abcdef"
    _root(SpanName.ROOT, tags={**GOOD_TAGS, c.agent_tag_key(agent): c.AGENT_TAG_VALUE},
          metadata={TagKey.MODEL_ID: "m-1"})
    emit.start_child(c.poll_span_name(2), span_type="TOOL", parent=None, inputs={}, attributes={}, start_time_ns=0)
    emit.start_child(c.sql_span_name("pub_toolu_x_output"), span_type="TOOL", parent=None, inputs={}, attributes={},
                     start_time_ns=0)
    emit.set_run_tags({TagKey.REPEATS: 2})
    (_, root), (_, poll), (_, sql), (_, run_tags) = calls
    assert root["name"] == c.SPAN_ROOT and root["metadata"] == {c.MODEL_ID: "m-1"}
    assert root["tags"] == {c.RUN_ID: RUN, c.QUESTION_ID: "q01", c.REPEAT: "1", c.agent_tag(agent): "true"}
    assert (poll["name"], sql["name"]) == (c.poll_span(2), c.sql_span("pub_toolu_x_output"))
    assert run_tags == {c.REPEATS: "2"}


def test_wi_m2_34_the_enums_hold_every_name_the_mirror_lists():
    """One source: each enum is the mirror's own lists, no more and no less."""
    assert {m.value for m in SpanName} == (set(c.SPANS) | set(c.DRAFT_SPANS) | set(c.GENERATE_SPANS)
                                           | set(c.SIMULATE_SPANS))  # 1.50: the live turn trace
    tag_lists = {*c.RUN_TAGS, *c.TRACE_TAGS, *c.TRACE_METADATA, *c.DRAFT_TRACE_TAGS, *c.LOGGED_MODEL_TAGS,
                 *c.GENERATE_TRACE_TAGS, *c.SIMULATE_TRACE_TAGS}
    assert {m.value for m in TagKey} == tag_lists
    assert set(c.PATTERNS) == {m for m in [*SpanName, *TagKey] if "<" in m.value}
