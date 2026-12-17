"""The slice-004 invariant, table-driven (interfaces.md "The invariant").

A check certifies (pass, or a definite fail) only on evidence shown to be complete and
comparable. Truncated, missing, unknown, unread, duplicated, ambiguous or not-yet-complete
evidence gives not_evaluable with a named reason, never pass and never an empty-equals-empty
match.

One table per finding class. Each row is one evidence state a scorer or join can receive
(complete, empty-verified, missing, truncated, unknown, error, ambiguous, ...) and the outcome it
must give; only the complete states certify. Synthetic data only.
"""

import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from mlflow.entities import Feedback
from databricks.sdk.service.dashboards import (
    GenieConversationSummary,
    GenieGetMessageQueryResultResponse,
    GenieListConversationMessagesResponse,
    GenieListConversationsResponse,
    GenieMessage,
    MessageStatus,
)
from databricks.sdk.service.sql import (
    ColumnInfo,
    ResultData,
    ResultManifest,
    ResultSchema,
    StatementResponse,
    StatementState,
    StatementStatus,
)

from genie_one_eval.contracts.observation import (
    Gateway,
    Handoff,
    QueryItem,
    QueryResult,
    incomplete_reason,
    observation_from_polls,
    query_result_from_mcp,
)
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.scorers import grade_question
from genie_one_eval.scorers.ai import FakeGrader, GraderError, judge_verdict
from genie_one_eval.scorers.context import SlotContext
from genie_one_eval.scorers.exact import ReferenceResult, row_match
from genie_one_eval.scorers.freshness import freshness
from genie_one_eval.scorers.prompts import CORRECTNESS, REFERENCE_WRONG, REFERENCE_WRONG_CHOICES
from genie_one_eval.scorers.reference_wrong import reference_wrong
from genie_one_eval.tracing.gateway_join import SERVICE_NAME, FakeSystemTables, fill_gateway
from genie_one_eval.tracing.handoff import (
    HANDOFF_ITEM_ID,
    NO_ACCESS,
    FakeConversationReader,
    ResultIncomplete,
    SdkConversationReader,
    attach_handoffs,
    complete_result,
)

from . import test_wi_m1_review_r1 as r1
from . import test_wi_m2_01_gateway_join as gw
from . import test_wi_m2_02_handoffs as ho
from . import test_wi_m2_07_reference_wrong as rw
from . import test_wi_m2_08_freshness_consistency as fr
from .test_wi_m1_05_genie_one_mcp import _ask as mcp_ask
from .test_wi_m1_05_genie_one_mcp import _json
from .test_wi_m1_05_genie_one_mcp import _target as mcp_target

CERTIFIED = ("pass", "fail")


# --- #1: the hand-off adapter returns only a result shown complete -----------------------------


_NO_STATUS = object()


def _resp(total=1, chunks=1, truncated=False, data=(("3900000.00",),), state=StatementState.SUCCEEDED, schema=True,
          **result_kw):
    columns = [ColumnInfo(name="net_revenue", type_text="DECIMAL(18,2)")] if schema is True else schema
    manifest = ResultManifest(schema=ResultSchema(columns=columns) if schema else None,
                              total_row_count=total, total_chunk_count=chunks, truncated=truncated)
    result = ResultData(data_array=[list(r) for r in data] if data is not None else None, **result_kw)
    status = None if state is _NO_STATUS else StatementStatus(state=state)
    return GenieGetMessageQueryResultResponse(statement_response=StatementResponse(manifest=manifest, result=result, status=status))


# Allow-list, review r2 #1: one row per condition of complete_result, each with its control.
@pytest.mark.parametrize(("state", "resp", "rows"), [
    ("complete", _resp(), [["3900000.00"]]),
    ("complete, state as text", _resp(state="SUCCEEDED"), [["3900000.00"]]),
    ("complete, row_count agrees", _resp(row_count=1), [["3900000.00"]]),
    ("empty-verified", _resp(total=0, data=None), []),
    ("empty-verified, empty array", _resp(total=0, data=()), []),
    # 1. an explicit SUCCEEDED status
    ("no status", _resp(state=_NO_STATUS), None),
    ("status with no state", _resp(state=None), None),
    ("statement failed", _resp(state=StatementState.FAILED), None),
    ("statement running", _resp(state=StatementState.RUNNING), None),
    ("statement pending", _resp(state=StatementState.PENDING), None),
    ("state unknown text", _resp(state="SUCCEEDED_MAYBE"), None),
    # 2. a schema with columns
    ("no schema", _resp(schema=False), None),
    ("schema with no columns", _resp(schema=[]), None),
    ("no schema, count 0", _resp(schema=False, total=0, data=None), None),  # the width check can't see it
    # 3. truncated stated false (lead ruling: an absent flag is unknown)
    ("truncated", _resp(truncated=True), None),
    ("truncation absent", _resp(truncated=None), None),
    # 4. a declared count, one chunk, nothing to follow
    ("unknown count", _resp(total=None), None),
    ("count is a bool", _resp(total=True), None),
    ("negative count", _resp(total=-1, data=()), None),
    ("more than one chunk", _resp(chunks=2), None),
    ("a next chunk", _resp(next_chunk_index=1), None),
    ("a next chunk link", _resp(next_chunk_internal_link="/next"), None),
    ("external links", _resp(external_links=[object()]), None),
    # 5. rows present equal the declared count
    ("missing data", _resp(total=3, data=None), None),
    ("count differs", _resp(total=5000), None),
    ("row_count differs", _resp(row_count=2), None),
    # 6. every row exactly the schema's width
    ("a missing cell", _resp(data=((),)), None),
    ("a row too wide", _resp(data=(("1", "2"),)), None),
    ("no response", None, None),
    ("no statement response", GenieGetMessageQueryResultResponse(statement_response=None), None),
])
def test_wi_m2_02_invariant_the_adapter_returns_a_result_only_when_shown_complete(state, resp, rows):
    if rows is None:
        with pytest.raises(ResultIncomplete):
            complete_result(resp)
    else:
        r = complete_result(resp)
        assert (r.item_id, r.row_count, r.rows_sample) == (HANDOFF_ITEM_ID, len(rows), rows)


def test_wi_m2_02_invariant_a_conversation_of_unknown_time_makes_the_listing_unread():
    class Genie(ho._Genie):
        def list_conversations(self, space_id, page_token=None, **_):
            return GenieListConversationsResponse(conversations=[
                GenieConversationSummary(conversation_id="cv1", created_timestamp=ho._ms(20), title="t"),
                GenieConversationSummary(conversation_id="cv0", created_timestamp=None, title="t")])

    reader = SdkConversationReader(SimpleNamespace(genie=Genie()))
    with pytest.raises(OSError):
        reader.conversations(ho.AGENT, since=ho.T0)
    (out,) = attach_handoffs([ho._obs()], reader, other_runs=())
    assert out.handoff is None  # nothing claimed on an incomplete listing


# --- #1 and #4: the row check abstains on any hand-off not known complete -----------------------

REFERENCE = ReferenceResult(columns=ho.COLUMNS, rows=[["3900000.00"]])
HANDOFF_ITEM = QueryItem(item_id=HANDOFF_ITEM_ID, sql=ho.SQL, source="handoff")


def _mcp(value):
    return QueryItem(item_id="i1", sql="SELECT 2"), query_result_from_mcp({"item_id": "i1", "columns": ho.COLUMNS, "rows": [[value]]})


def _handoff_state(state, mcp_value):
    item, result = _mcp(mcp_value)
    items, results, kw = [item], [result], {}
    read = {"status": "matched", "agent_id": ho.AGENT, "agent_conversation_id": "cv1", "message_id": "m1"}
    if state == "no agent cited":
        return ho._obs(agent=None, query_items=items, result=results)
    if state == "complete, matching":
        kw["handoff"] = Handoff(**read, sql=ho.SQL)
        items.append(HANDOFF_ITEM)
        results.append(query_result_from_mcp({"item_id": HANDOFF_ITEM_ID, **ho.RESULT}))
    elif state == "complete, differing":
        kw["handoff"] = Handoff(**read, sql=ho.SQL)
        items.append(HANDOFF_ITEM)
        results.append(query_result_from_mcp({"item_id": HANDOFF_ITEM_ID, "columns": ho.COLUMNS, "rows": [["7.00"]]}))
    elif state == "empty-verified (no SQL)":
        kw["handoff"] = Handoff(**read)
    elif state == "missing (unread)":
        pass
    elif state == "claimed with no message read":
        kw["handoff"] = Handoff(status="matched", agent_id=ho.AGENT, agent_conversation_id="cv1")
    elif state == "truncated (no complete result)":
        kw["handoff"] = Handoff(**read, sql=ho.SQL)
        items.append(HANDOFF_ITEM)
    elif state == "two hand-off results":
        kw["handoff"] = Handoff(**read, sql=ho.SQL)
        items.append(HANDOFF_ITEM)
        results += [query_result_from_mcp({"item_id": HANDOFF_ITEM_ID, **ho.RESULT})] * 2
    elif state == "error (403)":
        kw["path_reasons"] = [NO_ACCESS]
    elif state == "ambiguous":
        kw["handoff"] = Handoff(status="ambiguous", agent_id=ho.AGENT)
    return ho._obs(query_items=items, result=results, **kw)


@pytest.mark.parametrize(("state", "outcome", "reason"), [
    ("no agent cited", "fail", "rows_differ"),
    ("complete, matching", "pass", None),
    ("complete, differing", "fail", "rows_differ"),
    ("empty-verified (no SQL)", "fail", "rows_differ"),
    ("missing (unread)", "not_evaluable", "handoff_unread"),
    ("claimed with no message read", "not_evaluable", "handoff_unread"),
    ("truncated (no complete result)", "not_evaluable", "handoff_result_incomplete"),
    ("two hand-off results", "not_evaluable", "handoff_result_incomplete"),
    ("error (403)", "not_evaluable", NO_ACCESS),
    ("ambiguous", "not_evaluable", "handoff_ambiguous"),
])
def test_wi_m2_02_invariant_rows_match_certifies_only_on_a_complete_hand_off(state, outcome, reason):
    # The answer's own MCP rows differ from the reference: only a known hand-off may fail it.
    s = row_match(_handoff_state(state, "1.00"), ho._question(), REFERENCE)
    assert (s.outcome, s.reason) == (outcome, reason)


@pytest.mark.parametrize("state", ["missing (unread)", "truncated (no complete result)", "error (403)", "ambiguous"])
def test_wi_m2_02_invariant_an_independently_complete_match_still_passes(state):
    s = row_match(_handoff_state(state, "3900000.00"), ho._question(), REFERENCE)
    assert s.outcome == "pass"


@pytest.mark.parametrize("failure", [ResultIncomplete("truncated"), OSError("timeout"), RuntimeError("x")])
def test_wi_m2_02_invariant_a_result_read_failure_claims_the_hand_off_and_carries_into_scoring(failure):
    first, second = ho._obs("q1", at=0), ho._obs("q2", at=60)  # one after the other: each window holds one
    convs = [ho._conv("cv1", 10), ho._conv("cv2", 72)]
    reader = FakeConversationReader({ho.AGENT: convs}, results={"cv1": failure, "cv2": ho.RESULT})
    a, b = attach_handoffs([first, second], reader, other_runs=())
    assert a.handoff.agent_conversation_id == "cv1" and b.handoff.agent_conversation_id == "cv2"  # never stolen
    assert [r.item_id for r in a.result] == []
    s = row_match(a, ho._question(), REFERENCE)
    assert (s.outcome, s.reason) == ("not_evaluable", "handoff_result_incomplete")
    # A later grade reads the claimed conversation's result again, without claiming anew.
    again = FakeConversationReader({ho.AGENT: convs}, results={"cv1": ho.RESULT, "cv2": ho.RESULT})
    a2, b2 = attach_handoffs([a, b], again, other_runs=())
    assert [r.item_id for r in a2.result] == [HANDOFF_ITEM_ID] and b2 == b
    assert row_match(a2, ho._question(), REFERENCE).outcome == "pass"


def test_wi_m2_02_invariant_a_conversation_listing_failure_leaves_the_rows_unknown():
    item, result = _mcp("1.00")
    obs = ho._obs(query_items=[item], result=[result])
    reader = FakeConversationReader(errors={ho.AGENT: OSError("timeout")})
    (out,) = attach_handoffs([obs], reader, other_runs=())
    s = row_match(out, ho._question(), REFERENCE)
    assert (s.outcome, s.reason) == ("not_evaluable", "handoff_unread")  # never the MCP rows' definite fail


# --- #2: consistency needs comparable answer evidence -------------------------------------------


def _bare(repeat, **kw):
    """A completed repeat with no headline value: no bold number, no result."""
    return fr._obs(repeat, answer="Net revenue went up.", **kw).model_copy(update={"result": [], "query_items": []})


@pytest.mark.parametrize(("state", "one", "two", "outcome", "reason"), [
    ("complete, equal", fr._obs(1), fr._obs(2), "pass", None),
    ("complete, values differ", fr._obs(1), fr._obs(2, answer="It was **$4.1M**.", value="4100000.00"), "fail", None),
    ("complete, citations differ", fr._obs(1), fr._obs(2, citations=(("table_or_metric_view", fr.MV_REVENUE),)),
     "fail", "citations_differ"),
    ("empty-verified answers, no values", _bare(1), _bare(2), "not_evaluable", "no_answer_evidence"),
    # diagnosis 1.8: with reference SQL, the bare repeat's rows_match fails no_sql against the other's pass
    ("missing on one repeat", fr._obs(1), _bare(2), "fail", "checks_differ"),
    ("failed repeats", fr._obs(1, status="failed"), fr._obs(2, status="failed"), "not_evaluable", "repeat_not_completed"),
    ("incomplete repeat", fr._obs(1), fr._obs(2, status="incomplete"), "not_evaluable", "repeat_not_completed"),
    ("error", fr._obs(1), fr._obs(2, status="error"), "not_evaluable", "repeat_error"),
    ("single repeat", fr._obs(1), None, "not_evaluable", "single_repeat"),
])
def test_wi_m2_08_invariant_consistency_certifies_only_on_comparable_answers(state, one, two, outcome, reason):
    s = fr._grade(one, two)[("consistency", 0)]
    assert s.outcome == outcome
    if reason is not None:
        assert s.reason == reason
    if outcome not in CERTIFIED:
        assert s.reason  # always a named reason


def test_wi_m2_08_invariant_a_headline_missing_on_one_repeat_is_not_evaluable_with_no_reference_sql():
    s = fr._grade(fr._obs(1), _bare(2), q=fr._q())[("consistency", 0)]
    assert (s.outcome, s.reason) == ("not_evaluable", "no_answer_evidence")


def test_wi_m2_08_invariant_unanswered_repeats_never_mark_the_question_inconsistent():
    rows = fr._grade(fr._obs(1, status="failed").model_copy(update={"citations": []}), fr._obs(2, status="failed"))
    assert not any(r.evidence.get("citations_differ") for r in rows.values() if r.repeat == 0 and r.evidence)


# --- #3: an unknown Page time is never fresh -----------------------------------------------------

PAGE_CITED = (("page", fr.PAGE),)


@pytest.mark.parametrize(("state", "audit", "outcome", "reason"), [
    ("known, older than the baseline", fr._Audit({fr.PAGE: fr.BEFORE}), "pass", None),
    ("known, after the baseline", fr._Audit({fr.PAGE: fr.AFTER}), "fail", "stale"),
    ("unknown (no change event)", fr._Audit({}), "not_evaluable", "page_time_unknown"),
    ("audit unreadable", fr._Audit(raises=PermissionError("system.access.audit")), "not_evaluable",
     "no_access:app_sp.system_access_audit.select"),
    ("read error", fr._Audit(raises=OSError("timeout")), "not_evaluable", "no_metadata_access"),
    ("no audit reader", None, "not_evaluable", "no_metadata_access"),
])
def test_wi_m2_08_invariant_a_cited_page_certifies_only_with_a_known_time(state, audit, outcome, reason):
    ctx = SlotContext(run_id=fr.RUN, metadata=fr._reader(), baseline=fr._baseline(), page_audit=audit)
    (s,) = freshness(fr._q(), [fr._obs(citations=PAGE_CITED)], ctx)
    assert (s.outcome, s.reason) == (outcome, reason)


@pytest.mark.parametrize(("state", "changed", "outcome", "reason"), [
    ("known, older than the cited table", {fr.PAGE: fr.BEFORE - timedelta(days=30)}, "pass", None),
    ("known, newer than the cited table", {fr.PAGE: fr.BEFORE + timedelta(days=2)}, "fail", "stale"),  # A real gap
    ("unknown (no change event)", {}, "not_evaluable", "page_time_unknown"),
])
def test_wi_m2_08_invariant_an_expected_page_of_unknown_time_is_never_skipped(state, changed, outcome, reason):
    q = fr._q(expected_sources=[{"kind": "page", "ref": fr.PAGE}])
    ctx = SlotContext(run_id=fr.RUN, metadata=fr._reader(), baseline=fr._baseline(), page_audit=fr._Audit(changed))
    (s,) = freshness(q, [fr._obs()], ctx)  # cites the revenue table, not the expected Page
    assert (s.outcome, s.reason) == (outcome, reason)


# --- #5 and #7: joins refresh on every grade; unknown identities attribute nothing --------------


def _usage(request_id, obs, *, tool="genie_ask", requester=gw.EVAL, seconds=1, **extra):
    row = {"request_id": request_id, "event_time": (obs.asked_at + timedelta(seconds=seconds)).isoformat(),
           "requester": requester, "service_name": SERVICE_NAME, "user_agent": "python-requests/2.32",
           "status_code": "200", "latency_ms": "90", "tool_name": tool, "json_rpc_method": "tools/call"}
    row.update(extra)
    return row


def _turn(obs):
    return {"event_time": (obs.asked_at + timedelta(seconds=2)).isoformat(), "service_name": "genieChat",
            "action_name": "createGenieChatResponse", "request_id": "a1", "user_agent": "ua",
            "conversation_id": obs.conversation_id, "source": None, "status_code": "200", "run_as": None}


def test_wi_m2_01_invariant_staggered_rows_are_attached_on_a_later_grade_and_a_late_one_flags_ambiguous():
    obs = gw.q2()
    tables = FakeSystemTables(usage=[_usage("u1", obs)], audit=[_turn(obs)])
    (first,) = fill_gateway([obs], tables, eval_identity=gw.EVAL)
    assert [r["request_id"] for r in first.gateway.usage_rows] == ["u1"] and not first.gateway.ambiguous
    assert first.gateway.join_status == "joined"  # joined so far: never frozen on that

    tables.usage.append(_usage("u2", obs, tool="genie_poll_response", seconds=5))  # lands later
    (second,) = fill_gateway([first], tables, eval_identity=gw.EVAL)
    assert [r["request_id"] for r in second.gateway.usage_rows] == ["u1", "u2"] and not second.gateway.ambiguous

    tables.usage.append(_usage("u3", obs, seconds=7))  # a second genie_ask for one ask: can't be told apart
    (third,) = fill_gateway([second], tables, eval_identity=gw.EVAL)
    assert third.gateway.ambiguous and {r["request_id"] for r in third.gateway.usage_rows} == {"u1", "u2", "u3"}


def test_wi_m2_01_invariant_a_transient_failure_on_refresh_keeps_what_was_found():
    obs = gw.q2()
    (first,) = fill_gateway([obs], FakeSystemTables(usage=[_usage("u1", obs)], audit=[_turn(obs)]), eval_identity=gw.EVAL)
    assert first.gateway.join_status == "joined"
    failing = FakeSystemTables(usage=[_usage("u1", obs)], audit=[_turn(obs)], failing={"system.ai_gateway.usage"})
    (second,) = fill_gateway([first], failing, eval_identity=gw.EVAL)
    assert second.gateway == first.gateway  # never dropped to pending by a failed read


@pytest.mark.parametrize(("state", "requester", "eval_identity", "attached"), [
    ("complete", gw.EVAL, gw.EVAL, True),
    ("requester null", None, gw.EVAL, False),
    ("requester empty", "", gw.EVAL, False),
    ("requester blank", "  ", gw.EVAL, False),
    ("requester missing", "<missing>", gw.EVAL, False),
    ("evaluation identity unknown", gw.EVAL, "", False),
    ("both unknown", "", "", False),
    ("another identity", gw.OTHER, gw.EVAL, False),
])
def test_wi_m2_01_invariant_a_fallback_row_attaches_only_with_both_identities_known(state, requester, eval_identity, attached):
    obs = gw.q2()
    row = _usage("u1", obs, requester=requester)
    if requester == "<missing>":
        del row["requester"]
    (out,) = fill_gateway([obs], FakeSystemTables(usage=[row]), eval_identity=eval_identity)
    assert bool(out.gateway.usage_rows) is attached


# --- #6: a verdict certifies only from one listed value ------------------------------------------
# Waived with F-128 (ADR-053 "As built"): "a repeated decision key decides nothing". MLflow 3.11.1 parses a judge's
# reply with json.loads, where the last duplicate key wins, and gives no hook to refuse one.


@pytest.mark.parametrize(("state", "value", "pick"), [
    ("one choice", "reference_wrong", "reference_wrong"),
    ("one choice, cased and spaced", " Reference_Right ", "reference_right"),
    ("two choices in one value", "neither, reference_wrong", None),
    ("unknown pick", "maybe", None),
    ("a list", ["neither"], None),
    ("missing", None, None),
])
def test_wi_m2_07_invariant_a_pick_certifies_only_from_one_choice(state, value, pick):
    # The judge's reply is MLflow's to parse; what certifies is one value on the prompt's choices.
    feedback = SimpleNamespace(value=value, rationale="r", error=None)
    if pick is None:
        with pytest.raises(GraderError):
            judge_verdict(REFERENCE_WRONG, feedback)
    else:
        assert judge_verdict(REFERENCE_WRONG, feedback).pick == pick


@pytest.mark.parametrize("value", ["maybe", "yes, no", None, True])
def test_wi_m2_06_invariant_a_yes_no_judge_certifies_only_from_yes_or_no(value):
    with pytest.raises(GraderError):
        judge_verdict(CORRECTNESS, SimpleNamespace(value=value, rationale="r", error=None))
    assert judge_verdict(CORRECTNESS, Feedback(name="correctness", value="yes", rationale="r")).passed  # the control


def test_wi_m2_06_invariant_a_judge_error_is_a_grader_error():
    with pytest.raises(GraderError):
        judge_verdict(CORRECTNESS, Feedback(name="correctness", error=Exception("x")))


def test_wi_m2_07_invariant_an_unusable_pick_is_not_evaluable_grader_error():
    def unusable(prompt, fields):
        return judge_verdict(prompt, Feedback(name=prompt.id, value="reference_right, reference_wrong", rationale="r"))

    (s,) = reference_wrong(rw._q(), [rw._obs("4100000.00")], rw._ctx(FakeGrader(answer=unusable)))
    assert (s.outcome, s.reason) == ("not_evaluable", "grader_error")
    assert REFERENCE_WRONG.choices == REFERENCE_WRONG_CHOICES


# === Review r2: fail closed by allow-list ========================================================
# Each certifying path certifies only when every input is in a listed complete state; anything
# else (absent, unknown, pending, partial, duplicate, ambiguous) is not_evaluable with a reason.


def _verdicts(q, observations, reference, ctx):
    """Grade, then combine: the repeat-0 verdict of every check (the combined verdict)."""
    return {s.check_id: s for s in grade_question(q, observations, reference, ctx) if s.repeat == 0}


# --- Allow-list, review r2 #2: a hand-off is read only from a completed message -------------


class _Agent(ho._Genie):
    """The SDK's Genie API for one agent conversation: the first message's status, its statement's
    state and the message listing are each set by the test."""

    def __init__(self, status=MessageStatus.COMPLETED, statement=StatementState.SUCCEEDED, messages=None):
        super().__init__(status=status)
        self.statement, self.messages = statement, messages

    def list_conversation_messages(self, space_id, conversation_id, page_token=None, **_):
        if self.messages is None:
            return super().list_conversation_messages(space_id, conversation_id, page_token)
        return GenieListConversationMessagesResponse(messages=self.messages)

    def get_message_attachment_query_result(self, *a):
        resp = super().get_message_attachment_query_result(*a)
        resp.statement_response.status = None if self.statement is _NO_STATUS else StatementStatus(state=self.statement)
        return resp


def _message(at, status=MessageStatus.COMPLETED):
    return GenieMessage(space_id=ho.AGENT, conversation_id="cv1", content="Net revenue for 2026-Q3", message_id="m1",
                        created_timestamp=at, status=status)


HANDOFF_STATES = [
    # (state, SDK fake, outcome, reason): the answer's own MCP rows differ from the reference
    ("complete, rows match", _Agent(), "pass", None),
    ("message status unknown", _Agent(status=None), "not_evaluable", "handoff_unread"),
    ("message submitted", _Agent(status=MessageStatus.SUBMITTED), "not_evaluable", "handoff_unread"),
    ("message executing", _Agent(status=MessageStatus.EXECUTING_QUERY), "not_evaluable", "handoff_unread"),
    ("message failed", _Agent(status=MessageStatus.FAILED), "not_evaluable", "handoff_unread"),
    ("empty listing", _Agent(messages=[]), "not_evaluable", "handoff_unread"),
    ("message of unknown time", _Agent(messages=[_message(None)]), "not_evaluable", "handoff_unread"),
    ("two first messages", _Agent(messages=[_message(ho._ms(20)), _message(ho._ms(20))]), "not_evaluable",
     "handoff_unread"),
    ("statement status absent", _Agent(statement=_NO_STATUS), "not_evaluable", "handoff_result_incomplete"),
    ("statement running", _Agent(statement=StatementState.RUNNING), "not_evaluable", "handoff_result_incomplete"),
]


@pytest.mark.parametrize(("state", "genie", "outcome", "reason"), HANDOFF_STATES, ids=[s[0] for s in HANDOFF_STATES])
def test_r2_allow_list_2_composed_hand_off_adapter_grade_and_combined_verdict(state, genie, outcome, reason):
    item, result = _mcp("1.00")
    (obs,) = attach_handoffs([ho._obs(query_items=[item], result=[result])],
                             SdkConversationReader(SimpleNamespace(genie=genie)), other_runs=())
    v = _verdicts(ho._question(), [obs], REFERENCE, SlotContext(run_id="r1", references={"q1": REFERENCE}))
    assert (v["rows_match"].outcome, v["rows_match"].reason) == (outcome, reason)
    if outcome != "pass":
        assert obs.handoff is None or not obs.result[1:]  # nothing read is stored as "ran no SQL"


def test_r2_allow_list_2_a_completed_hand_off_with_differing_rows_still_fails():
    # The control for the not-evaluable rows above: a hand-off read complete can certify a fail.
    item, result = _mcp("1.00")
    (obs,) = attach_handoffs([ho._obs(query_items=[item], result=[result])], SdkConversationReader(SimpleNamespace(genie=_Agent())), other_runs=())
    wrong = ReferenceResult(columns=ho.COLUMNS, rows=[["4100000.00"]])
    v = _verdicts(ho._question(), [obs], wrong, SlotContext(run_id="r1", references={"q1": wrong}))
    assert (v["rows_match"].outcome, v["rows_match"].reason) == ("fail", "rows_differ")


@pytest.mark.parametrize("status", [None, "SUBMITTED", "EXECUTING_QUERY", "FAILED"])
def test_r2_allow_list_2_an_unread_hand_off_is_retried_on_every_grade_and_never_taken_by_a_later_ask(status):
    first, second = ho._obs("q1", at=0), ho._obs("q2", at=60)  # one after the other: each window holds one
    pending = [ho._conv("cv1", 10, message_status=status), ho._conv("cv2", 72)]
    a, b = attach_handoffs([first, second], FakeConversationReader({ho.AGENT: pending}, results={"cv2": ho.RESULT}), other_runs=())
    assert a.handoff is None and b.handoff.agent_conversation_id == "cv2"  # cv1 stays q1's, unclaimed
    assert row_match(a, ho._question(), REFERENCE).reason == "handoff_unread"
    a1, b1 = attach_handoffs([a, b], FakeConversationReader({ho.AGENT: pending}, results={"cv2": ho.RESULT}), other_runs=())
    assert (a1, b1) == (a, b)  # still pending: nothing changes, it is read again next time
    done = [ho._conv("cv1", 10), ho._conv("cv2", 72)]
    a2, b2 = attach_handoffs([a1, b1], FakeConversationReader({ho.AGENT: done}, results={"cv1": ho.RESULT, "cv2": ho.RESULT}), other_runs=())
    assert a2.handoff.agent_conversation_id == "cv1" and b2 == b1
    assert row_match(a2, ho._question(), REFERENCE).outcome == "pass"


def test_r2_allow_list_2_a_hand_off_claimed_with_no_message_read_is_read_again():
    item, result = _mcp("1.00")
    legacy = ho._obs(query_items=[item], result=[result],
                     handoff=Handoff(status="matched", agent_id=ho.AGENT, agent_conversation_id="cv1"))
    assert row_match(legacy, ho._question(), REFERENCE).reason == "handoff_unread"  # never "the agent ran no SQL"
    (out,) = attach_handoffs([legacy], FakeConversationReader({ho.AGENT: [ho._conv("cv1", 10)]}, results={"cv1": ho.RESULT}), other_runs=())
    assert (out.handoff.message_id, out.handoff.sql) == ("m-cv1", ho.SQL)
    assert row_match(out, ho._question(), REFERENCE).outcome == "pass"


# --- Allow-list, review r2 #3: every expected result present once ----------------------------

NET = [{"name": "n", "type_text": "INT"}]
NET_REFERENCE = ReferenceResult(columns=NET, rows=[["1"]])


def _item_obs(results, item_ids=("a", "b")):
    items = [QueryItem(item_id=i, sql=f"SELECT {n}") for n, i in enumerate(item_ids, 1)]
    return ho._obs(agent=None, query_items=items,
                   result=[query_result_from_mcp({"item_id": i, "columns": NET, "rows": rows}) for i, rows in results])


def _short(item_id):
    """A stored result whose row is narrower than its columns (a missing cell)."""
    return QueryResult(item_id=item_id, columns=NET, row_count=1, rows_sample=[[]], rows_hash="h")


COLLECTIONS = [
    # (state, observation, outcome, reason)
    ("complete, one item matches", _item_obs([("a", [["1"]]), ("b", [["3"]])]), "pass", None),
    ("complete, every item differs", _item_obs([("a", [["2"]]), ("b", [["3"]])]), "fail", "rows_differ"),
    ("one result missing, the other differs", _item_obs([("b", [["3"]])]), "not_evaluable", "result_set_incomplete"),
    ("one result missing, the other matches", _item_obs([("b", [["1"]])]), "pass", None),
    ("conflicting duplicates, match first", _item_obs([("a", [["1"]]), ("a", [["2"]]), ("b", [["3"]])]),
     "not_evaluable", "result_set_incomplete"),
    ("conflicting duplicates, match last", _item_obs([("a", [["2"]]), ("a", [["1"]]), ("b", [["3"]])]),
     "not_evaluable", "result_set_incomplete"),
    ("equal duplicates", _item_obs([("a", [["2"]]), ("a", [["2"]]), ("b", [["3"]])]), "not_evaluable",
     "result_set_incomplete"),
    ("a duplicated query item", _item_obs([("a", [["2"]])], item_ids=("a", "a")), "not_evaluable", "result_set_incomplete"),
    ("only duplicates", _item_obs([("a", [["1"]]), ("a", [["1"]])], item_ids=("a",)), "not_evaluable",
     "result_set_incomplete"),
    ("a result of the wrong shape", _item_obs([("b", [["3"]])]).model_copy(
        update={"result": [_short("a"), *_item_obs([("b", [["3"]])]).result]}), "not_evaluable", "result_set_incomplete"),
    ("no result at all", _item_obs([]), "not_evaluable", "no_result"),
]


@pytest.mark.parametrize(("state", "obs", "outcome", "reason"), COLLECTIONS, ids=[c[0] for c in COLLECTIONS])
def test_r2_allow_list_3_a_result_collection_certifies_only_complete_and_unique(state, obs, outcome, reason):
    s = row_match(obs, ho._question(), NET_REFERENCE)
    assert (s.outcome, s.reason) == (outcome, reason)


_ABSENT = object()


class _McpResults(r1.Scripted):
    """A scripted MCP host: query items ``a`` and ``b`` on the first poll, then each item's result
    as the test gives it (a complete, contract-shaped result unless overridden; _ABSENT drops a key)."""

    def __init__(self, payloads):
        super().__init__([{"item_id": i, "sql": f"SELECT {n}"} for n, i in enumerate(payloads, 1)])
        self.payloads = payloads

    def post(self, url, headers, body, timeout):
        msg = json.loads(body)
        if (msg.get("params") or {}).get("name") != "genie_get_query_result":
            return super().post(url, headers, body, timeout)
        self.requests.append(msg)
        item = msg["params"]["arguments"]["item_id"]
        sc = {"item_id": item, "statement_state": "SUCCEEDED", "ready": True, "columns": NET, "rows": [["1"]],
              "total_row_count": 1, "truncated": False, **self.payloads[item]}
        return _json({"jsonrpc": "2.0", "id": msg["id"],
                      "result": {"structuredContent": {k: v for k, v in sc.items() if v is not _ABSENT}}})


MCP_STATES = [
    # (state, item a's result, outcome, reason); item b always differs from the reference
    ("complete, a matches", {}, "pass", None),
    ("complete, count null and stated untruncated", {"total_row_count": None}, "pass", None),
    ("complete, a differs", {"rows": [["2"]]}, "fail", "rows_differ"),
    ("truncated, rows match", {"truncated": True}, "not_evaluable", "result_set_incomplete"),
    ("truncation unstated", {"truncated": _ABSENT}, "not_evaluable", "result_set_incomplete"),
    ("state unstated", {"statement_state": _ABSENT}, "not_evaluable", "result_set_incomplete"),
    ("ready unstated", {"ready": _ABSENT}, "not_evaluable", "result_set_incomplete"),
    ("statement failed", {"statement_state": "FAILED"}, "not_evaluable", "result_set_incomplete"),
    ("count differs", {"total_row_count": 5}, "not_evaluable", "result_set_incomplete"),
    ("a missing cell", {"rows": [[]]}, "not_evaluable", "result_set_incomplete"),
    ("no columns", {"columns": []}, "not_evaluable", "result_set_incomplete"),
    ("another item's result", {"item_id": "z"}, "not_evaluable", "result_set_incomplete"),
]


@pytest.mark.parametrize(("state", "payload", "outcome", "reason"), MCP_STATES, ids=[m[0] for m in MCP_STATES])
def test_r2_allow_list_3_composed_genie_one_mcp_adapter_grade_and_combined_verdict(state, payload, outcome, reason):
    obs = mcp_ask(mcp_target(_McpResults({"a": payload, "b": {"rows": [["3"]]}})))
    assert obs.status == "completed"
    q = Question(id="q13", question="x", reference_sql="SELECT 1")
    v = _verdicts(q, [obs], NET_REFERENCE, SlotContext(run_id=obs.run_id, references={"q13": NET_REFERENCE}))
    assert (v["rows_match"].outcome, v["rows_match"].reason) == (outcome, reason)


@pytest.mark.parametrize(("payload", "stored", "outcome", "reason"), [
    ({"truncated": False}, True, "pass", None),
    ({"truncated": True}, False, "not_evaluable", "result_set_incomplete"),
    ({}, False, "not_evaluable", "result_set_incomplete"),  # truncation absent: unknown
    ({"truncated": False, "total_row_count": 3}, False, "not_evaluable", "result_set_incomplete"),
])
def test_r2_allow_list_3_the_observation_builder_stores_only_complete_results_and_names_the_rest(payload, stored,
                                                                                                 outcome, reason):
    poll = {"status": "completed", "conversation_id": "c1", "response_id": "rs1", "final_answer": "**1**",
            "query_items": [{"item_id": "a", "sql": "SELECT 1"}]}
    r = {"item_id": "a", "statement_state": "SUCCEEDED", "ready": True, "columns": NET, "rows": [["1"]], **payload}
    obs = observation_from_polls(run_id="r1", question_id="q1", repeat=1, identity="eval-sp", asked_at=ho.T0,
                                 polls=[poll], query_results=[r], completed_at=ho.T0 + timedelta(seconds=9))
    assert bool(obs.result) is stored and (obs.path_reasons is None) is stored
    s = row_match(obs, ho._question(), NET_REFERENCE)
    assert (s.outcome, s.reason) == (outcome, reason)  # the sole item: never no_result's "nothing recorded"


@pytest.mark.parametrize(("payload", "reason"), [
    ({}, None),
    ({"total_row_count": None}, None),
    ({"truncated": True}, "not stated untruncated"),
    ({"truncated": None}, "not stated untruncated"),
    ({"statement_state": None}, "not stated succeeded and ready"),
    ({"ready": "true"}, "not stated succeeded and ready"),
    ({"columns": None}, "no columns"),
    ({"rows": None}, "a row isn't the columns' width"),
    ({"rows": [["1", "2"]]}, "a row isn't the columns' width"),
    ({"total_row_count": True}, "row count differs from the rows returned"),
    ({"total_row_count": 5}, "row count differs from the rows returned"),
    ({"total_row_count": 0}, "row count differs from the rows returned"),
    ({"item_id": "b"}, "another item's result"),
])
def test_r2_allow_list_3_the_mcp_result_allow_list_names_the_condition_that_failed(payload, reason):
    r = {"item_id": "a", "statement_state": "SUCCEEDED", "ready": True, "columns": NET, "rows": [["1"]],
         "total_row_count": 1, "truncated": False, **payload}
    assert incomplete_reason(r, "a") == reason


# --- Allow-list, review r2 #4: every expected source compared on its own ----------------------

TABLE = ("table_or_metric_view", fr.REVENUE)  # cited by fr._obs, updated BEFORE
MV = ("table_or_metric_view", fr.MV_REVENUE)
PAGE = ("page", fr.PAGE)
GONE = ("table_or_metric_view", "main.finance.gone")
OLDER, NEWER = fr.BEFORE - timedelta(days=1), fr.BEFORE + timedelta(days=2)  # Stale needs more than 24 hours

SOURCE_SETS = [
    # (state, expected sources, Page time or None, MV time, outcome, reason)
    ("none expected", [], None, OLDER, "pass", None),
    ("the cited table only", [TABLE], None, OLDER, "pass", None),
    ("cited table, known older Page", [TABLE, PAGE], OLDER, OLDER, "pass", None),
    ("cited table, unknown Page", [TABLE, PAGE], None, OLDER, "not_evaluable", "page_time_unknown"),
    ("unknown Page, cited table", [PAGE, TABLE], None, OLDER, "not_evaluable", "page_time_unknown"),
    ("cited table, known newer Page", [TABLE, PAGE], NEWER, OLDER, "fail", "stale"),
    ("older table, unknown Page", [MV, PAGE], None, OLDER, "not_evaluable", "page_time_unknown"),
    ("cited table, unreadable table", [TABLE, GONE], None, OLDER, "not_evaluable", "no_metadata_access"),
    ("unreadable table, unknown Page", [GONE, PAGE], None, OLDER, "not_evaluable", "page_time_unknown"),
    ("newer table shown stale, unknown Page", [TABLE, MV, PAGE], None, NEWER, "fail", "stale"),
]


@pytest.mark.parametrize(("state", "expected", "page_at", "mv_at", "outcome", "reason"), SOURCE_SETS,
                         ids=[s[0] for s in SOURCE_SETS])
def test_r2_allow_list_4_freshness_compares_every_expected_source_on_its_own(state, expected, page_at, mv_at,
                                                                             outcome, reason):
    q = fr._q(expected_sources=[{"kind": k, "ref": r} for k, r in expected])
    ctx = SlotContext(run_id=fr.RUN, metadata=fr._reader(mv_at=mv_at), baseline=fr._baseline(),
                      page_audit=fr._Audit({fr.PAGE: page_at} if page_at else {}))
    (s,) = freshness(q, [fr._obs()], ctx)
    assert (s.outcome, s.reason) == (outcome, reason)


@pytest.mark.parametrize(("state", "expected", "page_at", "outcome", "reason"), [
    ("complete", [TABLE, PAGE], OLDER, "pass", None),
    ("mixed known and unknown", [TABLE, PAGE], None, "not_evaluable", "page_time_unknown"),
    ("known newer Page", [TABLE, PAGE], NEWER, "fail", "stale"),
])
def test_r2_allow_list_4_composed_freshness_grade_and_combined_verdict(state, expected, page_at, outcome, reason):
    q = fr._q(reference_sql="SELECT 1", expected_sources=[{"kind": k, "ref": r} for k, r in expected])
    reference = ReferenceResult(columns=[{"name": "net", "type_text": "DECIMAL(12,2)"}], rows=[["3900000.00"]])
    ctx = fr._ctx(audit=fr._Audit({fr.PAGE: page_at} if page_at else {}), references={"q1": reference})
    v = _verdicts(q, [fr._obs(1), fr._obs(2)], reference, ctx)
    assert (v["freshness"].outcome, v["freshness"].reason) == (outcome, reason)
    assert v["rows_match"].outcome == "pass"  # the complete row evidence still certifies alongside
