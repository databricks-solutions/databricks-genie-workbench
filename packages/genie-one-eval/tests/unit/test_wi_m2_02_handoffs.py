"""Genie Agent hand-offs from the Conversation API."""

import itertools
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from databricks.sdk.errors import NotFound, PermissionDenied
from databricks.sdk.service.dashboards import (
    GenieAttachment,
    GenieConversationSummary,
    GenieGetMessageQueryResultResponse,
    GenieListConversationMessagesResponse,
    GenieListConversationsResponse,
    GenieMessage,
    GenieQueryAttachment,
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
    RESULT_SET_INCOMPLETE,
    Citation,
    Observation,
    QueryItem,
    QueryResult,
    query_result_from_mcp,
)
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.scorers.exact import ReferenceResult, row_match
from genie_one_eval.tracing.handoff import (
    HANDOFF_ITEM_ID,
    NO_ACCESS,
    OTHER_RUN_OPEN,
    AgentConversation,
    FakeConversationReader,
    ResultCut,
    ResultIncomplete,
    RunWindow,
    SdkConversationReader,
    attach_handoffs,
    complete_result,
    evidence_tables,
)

AGENT = "000000000000000000000000000000a1"
OTHER_AGENT = "000000000000000000000000000000a2"
T0 = datetime(2026, 11, 5, 10, 0, tzinfo=timezone.utc)
SQL = "SELECT sum(net_amount) AS net_revenue FROM main.finance.orders WHERE quarter = '2026-Q3'"
COLUMNS = [{"name": "net_revenue", "type_text": "DECIMAL(18,2)"}]
RESULT = {"columns": COLUMNS, "rows": [["3900000.00"]]}


def _obs(q="q1", repeat=1, at=0, agent=AGENT, **kw):
    citations = [Citation(kind="page", ref="p1", label="Revenue", url="https://workspace.example.com/one/discover/pages/p1")]
    if agent:
        citations.append(Citation(kind="agent", ref=agent, label="Sales agent",
                                  url=f"https://workspace.example.com/genie/rooms/{agent}"))
    return Observation(**{
        "run_id": "r1", "question_id": q, "repeat": repeat, "identity": "eval-sp", "conversation_id": "c-" + q,
        "status": "completed", "asked_at": T0 + timedelta(seconds=at), "completed_at": T0 + timedelta(seconds=at + 38),
        "polls": 3, "final_answer": "Net revenue was **$3.9M**", "citations": citations, **kw,
    })


def _conv(cid, at, sql=SQL, **kw):
    return {"conversation_id": cid, "created_at": T0 + timedelta(seconds=at), "message_id": "m-" + cid,
            "question": "Net revenue for 2026-Q3", "sql": sql, "statement_id": "st-" + cid,
            "attachment_id": "att-" + cid, **kw}


def _question():
    return Question(id="q1", question="What was net revenue last quarter?", reference_sql="SELECT 1")


# --- AC-10: the hand-off and its query item --------------------------------------


def test_wi_m2_02_one_matching_conversation_fills_the_handoff():
    reader = FakeConversationReader({AGENT: [_conv("cv1", 20)]}, results={"cv1": RESULT})
    (out,) = attach_handoffs([_obs()], reader, other_runs=())
    h = out.handoff
    assert (h.status, h.claimed_by) == ("matched", "time")
    assert (h.agent_id, h.agent_conversation_id, h.message_id) == (AGENT, "cv1", "m-cv1")
    assert (h.question_as_handed_off, h.sql, h.statement_id) == ("Net revenue for 2026-Q3", SQL, "st-cv1")
    assert out.query_items == [QueryItem(item_id=HANDOFF_ITEM_ID, sql=SQL, source="handoff", statement_id="st-cv1")]
    assert [r.item_id for r in out.result] == [HANDOFF_ITEM_ID]


def test_wi_m2_02_handoff_rows_are_hashed_like_the_mcp_target():
    rows = {"columns": [{"name": "region", "type_text": "STRING"}, *COLUMNS], "rows": [["west", "2.00"], ["east", "1.50"]]}
    reader = FakeConversationReader({AGENT: [_conv("cv1", 20)]}, results={"cv1": rows})
    (out,) = attach_handoffs([_obs()], reader, other_runs=())
    assert out.result[0] == query_result_from_mcp({"item_id": HANDOFF_ITEM_ID, **rows})  # a multiset, as the ask hashes


def test_wi_m2_02_handoff_keeps_the_answers_own_items_and_every_other_field():
    own = QueryItem(item_id="i1", sql="SELECT 2")
    own_result = QueryResult(item_id="i1", columns=[], row_count=0, rows_sample=[], rows_hash="h")
    obs = _obs(query_items=[own], result=[own_result])
    (out,) = attach_handoffs([obs], FakeConversationReader({AGENT: [_conv("cv1", 20)]}, results={"cv1": RESULT}), other_runs=())
    assert out.query_items[0] == own and out.result[0] == own_result
    assert out.model_dump(exclude={"handoff", "query_items", "result"}) == obs.model_dump(exclude={"handoff", "query_items", "result"})


def test_wi_m2_02_a_handoff_with_no_sql_adds_no_query_item():
    reader = FakeConversationReader({AGENT: [_conv("cv1", 20, sql=None, attachment_id=None, statement_id=None)]})
    (out,) = attach_handoffs([_obs()], reader, other_runs=())
    assert out.handoff.status == "matched" and out.handoff.sql is None
    assert out.query_items == [] and [c[0] for c in reader.calls] == ["conversations"]


# --- AC-11: rows_match runs on the hand-off ------------------------------------


def test_wi_m2_02_rows_match_runs_on_the_handoff_instead_of_no_sql():
    obs = _obs()
    reference = ReferenceResult(columns=COLUMNS, rows=[["3900000.00"]])
    assert row_match(obs, _question(), reference).reason == "handoff_unread"  # an agent cited, not read yet
    (out,) = attach_handoffs([obs], FakeConversationReader({AGENT: [_conv("cv1", 20)]}, results={"cv1": RESULT}), other_runs=())
    assert row_match(out, _question(), reference).outcome == "pass"
    wrong = ReferenceResult(columns=COLUMNS, rows=[["4100000.00"]])
    score = row_match(out, _question(), wrong)
    assert (score.outcome, score.reason) == ("fail", "rows_differ")


# --- AC-12: claimed only when time proves whose it is; otherwise ambiguous -------
# Each _obs is in flight for 38 s from its ask.


def test_wi_m2_02_consecutive_asks_each_claim_their_own_conversation():
    # SPK-03's case: the listing for the second ask holds both conversations.
    first, second = _obs("q1", at=0), _obs("q2", at=60)
    reader = FakeConversationReader({AGENT: [_conv("cv2", 80), _conv("cv1", 20)]},
                                    results={"cv1": RESULT, "cv2": RESULT})
    out = attach_handoffs([second, first], reader, other_runs=())  # given out of order
    assert [o.question_id for o in out] == ["q2", "q1"]
    assert out[1].handoff.agent_conversation_id == "cv1"
    assert out[0].handoff.agent_conversation_id == "cv2"
    assert [c for c in reader.calls if c[0] == "conversations"] == [("conversations", AGENT, T0)]


def test_wi_m2_02_claims_follow_asked_at_whatever_the_input_order():
    asks = [_obs("q2", at=60), _obs("q3", at=120), _obs("q1", at=0)]
    reader = FakeConversationReader({AGENT: [_conv("cv140", 140), _conv("cv20", 20), _conv("cv80", 80)]})
    out = attach_handoffs(asks, reader, other_runs=())
    assert {o.question_id: o.handoff.agent_conversation_id for o in out} == {"q1": "cv20", "q2": "cv80", "q3": "cv140"}


def test_wi_m2_02_asks_in_flight_together_are_ambiguous_never_crossed():
    # Dev, 2026-11-09: two questions, two repeats each, asked within 2 ms; claiming by time order gave
    # each question the other's rows. Nothing says whose each conversation is, so neither is claimed.
    asks = [_obs("q1", at=0), _obs("q2", at=0.001)]
    other = {"columns": COLUMNS, "rows": [["4100000.00"]]}
    reader = FakeConversationReader({AGENT: [_conv("cv1", 20), _conv("cv2", 21)]}, results={"cv1": RESULT, "cv2": other})
    for given in (asks, asks[::-1]):
        out = attach_handoffs(given, reader, other_runs=())
        assert [o.handoff.status for o in out] == ["ambiguous", "ambiguous"]
        assert all(o.query_items == [] and o.result == [] and o.handoff.sql is None for o in out)
        score = row_match(out[0], _question(), ReferenceResult(columns=COLUMNS, rows=[["3900000.00"]]))
        assert (score.outcome, score.reason) == ("not_evaluable", "handoff_ambiguous")


def test_wi_m2_02_one_conversation_while_two_asks_were_in_flight_is_no_ones():
    # Each window holds only this conversation, so nothing but the other ask in flight says it may not be q1's.
    out = attach_handoffs([_obs("q1", at=0), _obs("q2", at=30)], FakeConversationReader({AGENT: [_conv("cv", 35)]}), other_runs=())
    assert [o.handoff and o.handoff.status for o in out] == ["ambiguous", "ambiguous"]


def test_wi_m2_02_an_ask_citing_no_agent_in_flight_still_makes_it_ambiguous():
    # An answer names only its first agent, so an ask that cites none (or another) may have made it.
    out = attach_handoffs([_obs("q1", at=0), _obs("q2", at=5, agent=OTHER_AGENT), _obs("q3", at=60, agent=None)],
                          FakeConversationReader({AGENT: [_conv("cv1", 20), _conv("cv3", 70)]}), other_runs=())
    assert out[0].handoff.status == "ambiguous"  # q2 was in flight at 20 s
    assert out[2].handoff is None  # cites no agent: nothing to claim


def test_wi_m2_02_an_ask_with_no_known_end_counts_as_in_flight():
    lost = _obs("q2", at=5, completed_at=None, status="error")  # no answer time, no error time
    (out, _) = attach_handoffs([_obs("q1", at=0), lost], FakeConversationReader({AGENT: [_conv("cv1", 20)]}), other_runs=())
    assert out.handoff.status == "ambiguous"


def test_wi_m2_02_an_ask_stopped_before_genie_one_answered_stays_in_flight_after_its_error():
    """A timeout or a transport error stops the repeat on our side; Genie One may still hand off after
    the recorded error, so only a final answer ends an ask's window (offline check 2)."""
    stopped = _obs("q2", at=5, completed_at=None, error_at=T0 + timedelta(seconds=10), status="error",
                   final_answer=None, citations=[])
    (out, _) = attach_handoffs([_obs("q1", at=0), stopped], FakeConversationReader({AGENT: [_conv("cv1", 20)]}),
                               other_runs=())
    assert out.handoff.status == "ambiguous"  # q2 errored at 10 s and may have made cv1 at 20 s
    # Genie One finished (a final status), then fetching a result failed: the window ends at the answer.
    fetched = _obs("q2", at=5, completed_at=T0 + timedelta(seconds=10), error_at=T0 + timedelta(seconds=12),
                   status="error")
    (out, _) = attach_handoffs([_obs("q1", at=0), fetched], FakeConversationReader({AGENT: [_conv("cv1", 20)]}),
                               other_runs=())
    assert (out.handoff.agent_conversation_id, out.handoff.claimed_by) == ("cv1", "time")


def test_wi_m2_02_asked_one_at_a_time_an_earlier_stopped_ask_keeps_its_late_hand_off_from_the_next():
    """Offline check 2's first shape: asked one at a time, q1 times out at 20 s and Genie One hands
    its question off at 60 s, inside q2's window; q2 answers from what it has and makes none of its
    own. Ended at its error, q1 would let q2 claim q1's conversation by time: one answer graded on
    another's rows."""
    q1 = _obs("q1", at=0, completed_at=None, error_at=T0 + timedelta(seconds=20), status="error",
              final_answer=None, citations=[])
    q2 = _obs("q2", at=45)  # 45 s to 83 s
    out = attach_handoffs([q1, q2], FakeConversationReader({AGENT: [_conv("cv-q1", 60)]}, results={"cv-q1": RESULT}),
                          other_runs=())
    assert out[1].handoff is not None and out[1].handoff.status == "ambiguous" and out[1].result == []


def _stopped(q, at, err, **kw):
    return _obs(q, at=at, completed_at=None, error_at=T0 + timedelta(seconds=err), status="error",
                final_answer=None, citations=[], **kw)


def test_wi_m2_02_a_stopped_ask_shown_settled_ends_its_window_at_settled_at():
    """A poll after the stop shows Genie One's response final (observation 1.14's
    settled_at); nothing of that ask's can start after it, so the window ends there, inclusive."""
    q1 = _stopped("q1", 0, 20, settled_at=T0 + timedelta(seconds=50))
    reader = FakeConversationReader({AGENT: [_conv("cv-q2", 60)]}, results={"cv-q2": RESULT})
    out = attach_handoffs([q1, _obs("q2", at=55)], reader, other_runs=())
    assert (out[1].handoff.agent_conversation_id, out[1].handoff.claimed_by) == ("cv-q2", "time")
    # A conversation at the settle time itself is still q1's window: ambiguous, never q2's.
    at_settle = FakeConversationReader({AGENT: [_conv("cv", 50)]}, results={"cv": RESULT})
    out = attach_handoffs([q1, _obs("q2", at=45)], at_settle, other_runs=())
    assert out[1].handoff.status == "ambiguous" and out[1].result == []


def test_wi_m2_02_a_stopped_ask_whose_settle_wait_expired_stays_in_flight_with_no_end():
    """The wait expired with no final status (settle_expired_at, settled_at null): every claim its
    window touches is handoff_ambiguous, however long after (item (a))."""
    q1 = _stopped("q1", 0, 20, settle_expired_at=T0 + timedelta(seconds=140))
    reader = FakeConversationReader({AGENT: [_conv("cv-q2", 3600)]}, results={"cv-q2": RESULT})
    out = attach_handoffs([q1, _obs("q2", at=3590)], reader, other_runs=())
    assert out[1].handoff.status == "ambiguous" and out[1].result == []
    score = row_match(out[1], _question(), ReferenceResult(columns=COLUMNS, rows=[["3900000.00"]]))
    assert (score.outcome, score.reason) == ("not_evaluable", "handoff_ambiguous")


def test_wi_m2_02_asked_one_at_a_time_each_hand_off_is_claimed_by_time():
    """G-ASK-09: hand-off-prone questions in their own phase, one at a time, each alone in its window:
    each claimed by time, none ambiguous. Two agents; a question's two repeats hand off the same text
    and get the same rows; conversations a second after the ask, mid-way and a second before the
    answer; one ask that cited an agent but handed nothing off; one that failed with a final status."""
    asks, convs, want = [], {AGENT: [], OTHER_AGENT: []}, {}
    plan = [("q1", 1, AGENT, 1), ("q2", 1, OTHER_AGENT, 19), ("q3", 1, AGENT, 37), ("q4", 1, AGENT, None),
            ("q1", 2, AGENT, 19), ("q2", 2, OTHER_AGENT, 1), ("q3", 2, AGENT, 37), ("q5", 1, OTHER_AGENT, "failed")]
    for n, (q, repeat, agent, offset) in enumerate(plan):
        at = n * 40  # each ask is 38 s; the next starts 2 s after
        extra = {"status": "failed", "final_answer": None} if offset == "failed" else {}
        asks.append(_obs(q, repeat=repeat, at=at, agent=agent, **extra))
        if isinstance(offset, int):
            cid = f"cv-{q}-{repeat}"
            convs[agent].append(_conv(cid, at + offset))
            want[(q, repeat)] = cid
    results = {c["conversation_id"]: RESULT for cs in convs.values() for c in cs}
    for order in (asks, list(reversed(asks))):
        out = attach_handoffs(order, FakeConversationReader(convs, results=results), other_runs=())
        got = {(o.question_id, o.repeat): (o.handoff.agent_conversation_id, o.handoff.claimed_by)
               for o in out if o.handoff is not None}
        assert got == {k: (cid, "time") for k, cid in want.items()}


def test_wi_m2_02_a_conversation_after_the_answer_is_never_claimed():
    obs = _obs("q1", at=0)  # answered at 38 s
    assert attach_handoffs([obs], FakeConversationReader({AGENT: [_conv("late", 39)]}), other_runs=()) == [obs]


def test_wi_m2_02_a_conversation_before_the_ask_is_never_claimed():
    class Unfiltered(FakeConversationReader):  # a reader that returns more than `since` asks for
        def conversations(self, agent_id, *, since):
            return super().conversations(agent_id, since=since - timedelta(hours=1))

    reader = Unfiltered({AGENT: [_conv("early", 5), _conv("cv1", 20)]})
    (out,) = attach_handoffs([_obs("q2", at=10)], reader, other_runs=())
    assert out.handoff.agent_conversation_id == "cv1"  # "early" (at 5 s) is before the ask at 10 s


# --- the identity's other runs (ADR-011 amendment): their conversations are listed with this run's --


def _window(start, end):
    return RunWindow(None if start is None else T0 + timedelta(seconds=start),
                     None if end is None else T0 + timedelta(seconds=end))


def test_wi_m2_02_a_conversation_while_another_run_was_going_is_no_ones():
    reader = FakeConversationReader({AGENT: [_conv("cv1", 20)]}, results={"cv1": RESULT})
    (out,) = attach_handoffs([_obs()], reader, other_runs=[_window(-600, 600)])
    assert out.handoff.status == "ambiguous" and out.handoff.sql is None and out.result == []
    (out,) = attach_handoffs([_obs()], reader, other_runs=[_window(-600, 10), _window(30, 600)])
    assert out.handoff.agent_conversation_id == "cv1"  # one finished at 10 s, one started at 30 s


def test_wi_m2_02_another_run_with_no_finish_may_still_be_asking():
    (out,) = attach_handoffs([_obs()], FakeConversationReader({AGENT: [_conv("cv1", 20)]}),
                             other_runs=[_window(-600, None)])
    assert out.handoff.status == "ambiguous"
    assert OTHER_RUN_OPEN in (out.path_reasons or [])  # says why, so a run left unfinished is visible


def test_wi_m2_02_another_run_with_no_start_cant_be_ruled_out():
    (out,) = attach_handoffs([_obs()], FakeConversationReader({AGENT: [_conv("cv1", 20)]}),
                             other_runs=[_window(None, -600)])
    assert out.handoff.status == "ambiguous" and OTHER_RUN_OPEN in (out.path_reasons or [])


def test_wi_m2_02_a_finished_run_going_at_the_time_gives_no_open_run_reason():
    (out,) = attach_handoffs([_obs()], FakeConversationReader({AGENT: [_conv("cv1", 20)]}),
                             other_runs=[_window(-600, 600)])
    assert out.handoff.status == "ambiguous" and OTHER_RUN_OPEN not in (out.path_reasons or [])


def test_wi_m2_02_a_run_window_includes_its_start_and_its_finish():
    reader = FakeConversationReader({AGENT: [_conv("cv1", 20)]}, results={"cv1": RESULT})
    for window in (_window(-600, 20), _window(20, 600)):
        (out,) = attach_handoffs([_obs()], reader, other_runs=[window])
        assert out.handoff.status == "ambiguous", window
    (out,) = attach_handoffs([_obs()], reader, other_runs=[_window(-600, 19.999), _window(20.001, 600)])
    assert out.handoff.claimed_by == "time"


def test_wi_m2_02_a_run_whose_start_is_after_its_finish_rules_out_everything():
    reader = FakeConversationReader({AGENT: [_conv("cv1", 20)]}, results={"cv1": RESULT})
    (out,) = attach_handoffs([_obs()], reader, other_runs=[_window(30, 10)])  # inconsistent: unknown
    assert out.handoff.status == "ambiguous"
    assert _window(30, 10).covers(T0 + timedelta(days=1)) and _window(30, 10).covers(T0 - timedelta(days=1))


def test_wi_m2_02_an_ask_is_in_flight_from_its_ask_to_its_answer_inclusive():
    for at in (0, 38):  # asked_at and completed_at themselves
        reader = FakeConversationReader({AGENT: [_conv("cv1", at)]}, results={"cv1": RESULT})
        (out,) = attach_handoffs([_obs()], reader, other_runs=())
        assert out.handoff is not None and out.handoff.agent_conversation_id == "cv1", at
    for at in (-0.001, 38.001):
        reader = FakeConversationReader({AGENT: [_conv("cv1", at)]}, results={"cv1": RESULT})
        (out,) = attach_handoffs([_obs()], reader, other_runs=())
        assert out.handoff is None, at


# --- where time can't tell, the answer's table (ADR-011 amendment 2026-11-10) --------------------
# Two asks in flight together: q1's answer shows WEST_EAST, q2's shows NORTH_SOUTH.

REGION = [{"name": "region", "type_text": "STRING"}, *COLUMNS]
WEST_EAST = {"columns": REGION, "rows": [["west", "2000000.00"], ["east", "1900000.00"]]}
NORTH_SOUTH = {"columns": REGION, "rows": [["north", "4100000.00"], ["south", "250000.00"]]}
SHOWS_WEST_EAST = "By region:\n\n| Region | Net revenue |\n|---|---|\n| **West** | $2.0M |\n| East | $1.9M |\n"
SHOWS_NORTH_SOUTH = "| Region | Net revenue |\n|:--|--:|\n| North | 4,100,000 |\n| south | 250K |"


def _pair(q1_answer=SHOWS_WEST_EAST, q2_answer=SHOWS_NORTH_SOUTH, **q2):
    return [_obs("q1", at=0, final_answer=q1_answer), _obs("q2", at=0.001, final_answer=q2_answer, **q2)]


def _reader(cv1=WEST_EAST, cv2=NORTH_SOUTH, **kw):
    return FakeConversationReader({AGENT: [_conv("cv1", 20, **kw), _conv("cv2", 21)]}, results={"cv1": cv1, "cv2": cv2})


def test_wi_m2_02_the_answers_table_claims_the_one_conversation_it_shows():
    for given in (_pair(), _pair()[::-1]):
        out = {o.question_id: o for o in attach_handoffs(given, _reader(), other_runs=())}
        assert {q: (o.handoff.agent_conversation_id, o.handoff.claimed_by) for q, o in out.items()} == {
            "q1": ("cv1", "answer_table"), "q2": ("cv2", "answer_table")}
        assert out["q1"].result == [query_result_from_mcp({"item_id": HANDOFF_ITEM_ID, **WEST_EAST})]
        assert out["q1"].query_items == [QueryItem(item_id=HANDOFF_ITEM_ID, sql=SQL, source="handoff", statement_id="st-cv1")]
        score = row_match(out["q1"], _question(), ReferenceResult(columns=REGION, rows=WEST_EAST["rows"]))
        assert score.outcome == "pass"


def test_wi_m2_02_each_candidates_result_is_read_once():
    reader = _reader()
    attach_handoffs(_pair(), reader, other_runs=())
    reads = [c for c in reader.calls if c[0] == "query_result"]
    assert sorted(reads) == [("query_result", AGENT, "cv1"), ("query_result", AGENT, "cv2")]


def test_wi_m2_02_an_answer_with_no_table_is_ambiguous():
    out = attach_handoffs(_pair(q1_answer="Net revenue was **$3.9M**"), _reader(), other_runs=())
    assert out[0].handoff.status == "ambiguous" and out[0].result == []


def test_wi_m2_02_one_shown_value_is_no_evidence():
    one = {"columns": COLUMNS, "rows": [["3900000.00"]]}
    out = attach_handoffs(_pair(q1_answer="| Net revenue |\n|---|\n| $3.9M |"), _reader(cv1=one), other_runs=())
    assert out[0].handoff.status == "ambiguous"


def test_wi_m2_02_a_table_its_own_query_shows_is_no_evidence():
    own = query_result_from_mcp({"item_id": "i1", **WEST_EAST})
    (q1, _) = attach_handoffs([_obs("q1", at=0, final_answer=SHOWS_WEST_EAST, result=[own]),
                               _obs("q2", at=0.001, final_answer=SHOWS_NORTH_SOUTH)], _reader(), other_runs=())
    assert q1.handoff.status == "ambiguous" and q1.result == [own]


def test_wi_m2_02_a_table_two_conversations_show_is_ambiguous():
    # A question's two repeats in flight together: the same rows from both of its conversations.
    out = attach_handoffs(_pair(q2_answer=SHOWS_WEST_EAST), _reader(cv2=WEST_EAST), other_runs=())
    assert [o.handoff.status for o in out] == ["ambiguous", "ambiguous"]
    # No other answer shows those rows: still two conversations its table fits, so neither is taken.
    out = attach_handoffs(_pair(), _reader(cv2=WEST_EAST), other_runs=())
    assert out[0].handoff.status == "ambiguous"


def test_wi_m2_02_another_ask_in_flight_showing_it_too_is_ambiguous():
    out = attach_handoffs(_pair(q2_answer=SHOWS_WEST_EAST + "\n" + SHOWS_NORTH_SOUTH), _reader(), other_runs=())
    assert out[0].handoff.status == "ambiguous"  # q2 shows cv1's rows too
    assert out[1].handoff.status == "ambiguous"  # q2's tables show cv1 and cv2: two conversations


def test_wi_m2_02_another_ask_in_flight_with_no_answer_cant_be_ruled_out():
    lost = dict(status="error", completed_at=None, error_at=T0 + timedelta(seconds=30))
    out = attach_handoffs(_pair(q2_answer=None, **lost), _reader(), other_runs=())
    assert out[0].handoff.status == "ambiguous"


def test_wi_m2_02_a_conversation_not_read_complete_is_ambiguous():
    # A permanent incomplete (stated truncated, several chunks) and a conversation with no SQL
    # never become readable, so the ask is settled as ambiguous.
    for reader in (_reader(cv2=ResultCut("not stated untruncated")),
                   FakeConversationReader({AGENT: [_conv("cv1", 20), _conv("cv2", 21, sql=None, attachment_id=None)]},
                                          results={"cv1": WEST_EAST})):
        out = attach_handoffs(_pair(), reader, other_runs=())
        assert out[0].handoff is not None and out[0].handoff.status == "ambiguous" and out[0].result == []


def test_wi_m2_02_a_conversation_not_read_yet_leaves_the_claim_for_the_next_grade():
    pending = FakeConversationReader({AGENT: [_conv("cv1", 20), _conv("cv2", 21, message_status="IN_PROGRESS")]},
                                     results={"cv1": WEST_EAST, "cv2": NORTH_SOUTH})
    # A transient incomplete (truncation not stated) may read complete next time.
    for reader in (pending, _reader(cv2=OSError("genie conversation api: read failed")),
                   _reader(cv2=ResultIncomplete("not stated untruncated"))):
        out = attach_handoffs(_pair(), reader, other_runs=())
        assert out[0].handoff is None and out[0].result == []


def test_wi_m2_02_a_transient_incomplete_is_claimed_once_a_later_grade_reads_it_whole():
    first = attach_handoffs(_pair(), _reader(cv2=ResultIncomplete("row count differs from the rows returned")),
                            other_runs=())
    assert [o.handoff for o in first] == [None, None]
    again = attach_handoffs(first, _reader(), other_runs=())
    assert [(o.handoff.agent_conversation_id, o.handoff.claimed_by) for o in again] == [
        ("cv1", "answer_table"), ("cv2", "answer_table")]


def test_wi_m2_02_a_read_still_to_come_outranks_a_permanent_incomplete_in_either_order():
    gone = ResultCut("more than one chunk")
    for convs in ([_conv("cv1", 20), _conv("cv2", 21, message_status="IN_PROGRESS")],
                  [_conv("cv2", 20, message_status="IN_PROGRESS"), _conv("cv1", 21)]):
        reader = FakeConversationReader({AGENT: convs}, results={"cv1": gone, "cv2": NORTH_SOUTH})
        out = attach_handoffs(_pair(), reader, other_runs=())
        assert out[0].handoff is None, convs  # decided at a later grade, never settled as ambiguous


def test_wi_m2_02_a_forbidden_candidate_result_gives_the_grant_reason():
    out = attach_handoffs(_pair(), _reader(cv2=PermissionError("genie_agents")), other_runs=())
    assert out[0].handoff is None and out[0].path_reasons == [NO_ACCESS]


def test_wi_m2_02_the_grant_reason_wins_whatever_order_the_conversations_come_in():
    for cv1, cv2 in ((PermissionError("genie_agents"), ResultIncomplete("no schema")),
                     (ResultIncomplete("no schema"), PermissionError("genie_agents")),
                     (ResultCut("more than one chunk"), PermissionError("genie_agents"))):
        out = attach_handoffs(_pair(), _reader(cv1=cv1, cv2=cv2), other_runs=())
        assert out[0].handoff is None and out[0].path_reasons == [NO_ACCESS], (cv1, cv2)


# --- review r1 P0-1: a claim is a one-to-one account, never an inference from an answer's silence --

BY_NAME = {"columns": REGION, "rows": [["east", "1900000.00"], ["west", "2000000.00"]]}
RANKED = {"columns": REGION, "rows": [["west", "2000000.00"], ["east", "1900000.00"], ["north", "400000.00"]]}
PROSE = "West ranks first at $2.0M, then East at $1.9M."


def test_wi_m2_02_a_prose_answer_in_flight_is_never_ruled_out():
    """G-ASK-01: the crossed hand-off P0."""
    # q1's own result came back sorted by name; Genie One shows it by revenue, which is the first
    # rows of q2's conversation. q2 answered in prose, which is no proof it handed nothing off.
    out = attach_handoffs(_pair(q2_answer=PROSE), _reader(cv1=BY_NAME, cv2=RANKED), other_runs=())
    assert [o.handoff.status for o in out] == ["ambiguous", "ambiguous"] and out[0].result == []
    errored = dict(status="error", completed_at=None, error_at=T0 + timedelta(seconds=30))
    out = attach_handoffs(_pair(q2_answer="Let me look that up\u2026", **errored), _reader(cv1=BY_NAME, cv2=RANKED),
                          other_runs=())
    assert out[0].handoff.status == "ambiguous" and out[0].result == []


PARTIAL_NORTH_SOUTH = "Let me look that up\u2026\n\n" + SHOWS_NORTH_SOUTH


@pytest.mark.parametrize("status", ["error", "failed", "incomplete"])
def test_wi_m2_02_a_rival_whose_answer_never_finished_shows_nothing_whatever_its_text(status):
    """G-ASK-03: partial text is not proof. q2's answer didn't finish, though what it wrote holds a
    table showing cv2: q2 still counts as in flight and may have made cv1, so q1's claim is ambiguous,
    and q2 claims nothing from text that never finished."""
    ended = {"status": status, "completed_at": None, "error_at": T0 + timedelta(seconds=30)}
    out = attach_handoffs(_pair(q2_answer=PARTIAL_NORTH_SOUTH, **ended), _reader(), other_runs=())
    assert [o.handoff.status for o in out] == ["ambiguous", "ambiguous"] and out[0].result == [] == out[1].result
    assert evidence_tables(_pair(q2_answer=PARTIAL_NORTH_SOUTH, **ended)[1]) == []
    # The control: the same text from an answer that completed is evidence, and both are claimed.
    done = attach_handoffs(_pair(q2_answer=PARTIAL_NORTH_SOUTH), _reader(), other_runs=())
    assert [(o.handoff.agent_conversation_id, o.handoff.claimed_by) for o in done] == [
        ("cv1", "answer_table"), ("cv2", "answer_table")]


def test_wi_m2_02_an_ask_alone_with_one_conversation_its_table_shows_is_claimed_by_time():
    """G-ASK-04: the rule still claims when it should; time decides before any table is read."""
    reader = FakeConversationReader({AGENT: [_conv("cv1", 20)]}, results={"cv1": WEST_EAST})
    (out,) = attach_handoffs([_obs(final_answer=SHOWS_WEST_EAST)], reader, other_runs=())
    assert (out.handoff.status, out.handoff.agent_conversation_id, out.handoff.claimed_by) == ("matched", "cv1", "time")
    assert out.result == [query_result_from_mcp({"item_id": HANDOFF_ITEM_ID, **WEST_EAST})]
    assert row_match(out, _question(), ReferenceResult(columns=REGION, rows=WEST_EAST["rows"])).outcome == "pass"


def test_wi_m2_02_a_lone_conversation_stays_no_ones_while_a_rival_shows_nothing():
    # One conversation, two asks in flight; q1's table shows it. q2 shows no table, or errored with
    # no answer at all: it may have made it, so q1 can't take it.
    errored = dict(status="error", completed_at=None, error_at=T0 + timedelta(seconds=30))
    for q2 in (dict(q2_answer=PROSE), dict(q2_answer=None, **errored)):
        reader = FakeConversationReader({AGENT: [_conv("cv1", 20)]}, results={"cv1": WEST_EAST})
        out = attach_handoffs(_pair(**q2), reader, other_runs=())
        assert out[0].handoff is not None and out[0].handoff.status == "ambiguous" and out[0].result == [], q2
    reader = FakeConversationReader({AGENT: [_conv("cv1", 20)]}, results={"cv1": WEST_EAST})
    out = attach_handoffs(_pair(), reader, other_runs=())  # q2's table fits no listed conversation: not accounted for
    assert out[0].handoff is not None and out[0].handoff.status == "ambiguous"


def test_wi_m2_02_a_conversation_in_the_window_no_one_shows_keeps_every_claim_open():
    # q1 shows cv2 and q2 shows cv3, each uniquely; cv1 is shown by no one, so it may be either's.
    reader = FakeConversationReader({AGENT: [_conv("cv1", 20), _conv("cv2", 21), _conv("cv3", 22)]},
                                    results={"cv1": RESULT, "cv2": WEST_EAST, "cv3": NORTH_SOUTH})
    out = attach_handoffs(_pair(), reader, other_runs=())
    assert [o.handoff and o.handoff.status for o in out] == ["ambiguous", "ambiguous"]


def test_wi_m2_02_an_unreadable_conversation_in_a_rivals_window_leaves_its_account_open():
    # cv3 came while only q2 was in flight, and its result is cut: q2's account can't be closed, so
    # cv2 isn't shown to be q2's and q1 can't rule it out.
    q2 = dict(completed_at=T0 + timedelta(seconds=60))
    reader = FakeConversationReader({AGENT: [_conv("cv1", 20), _conv("cv2", 21), _conv("cv3", 50)]},
                                    results={"cv1": WEST_EAST, "cv2": NORTH_SOUTH,
                                             "cv3": ResultCut("more than one chunk")})
    out = attach_handoffs(_pair(**q2), reader, other_runs=())
    assert out[0].handoff.status == "ambiguous" and out[0].result == []


def test_wi_m2_02_other_runs_must_be_given():
    import inspect

    assert inspect.signature(attach_handoffs).parameters["other_runs"].default is inspect.Parameter.empty
    with pytest.raises(TypeError):
        attach_handoffs([_obs()], FakeConversationReader({AGENT: []}))


def test_wi_m2_02_a_repeat_can_take_no_conversation_its_twin_may_have_made():
    """G-ASK-02: twins side by side, one shown a DATE column, the other its string."""
    dated = {"columns": [{"name": "month", "type_text": "DATE"}, *COLUMNS],
             "rows": [["2026-11-01", "3900000.00"], ["2026-10-01", "3700000.00"]]}
    named = {"columns": [{"name": "month", "type_text": "STRING"}, *COLUMNS],
             "rows": [["Nov 2026", "3900000.00"], ["Oct 2026", "3700000.00"]]}
    shown = "| Month | Net revenue |\n|---|---|\n| Nov 2026 | $3.9M |\n| Oct 2026 | $3.7M |"
    asks = [_obs("q1", repeat=1, at=0, final_answer=shown), _obs("q1", repeat=2, at=0.001, final_answer=PROSE)]
    out = attach_handoffs(asks, _reader(cv1=dated, cv2=named), other_runs=())
    assert [o.handoff.status for o in out] == ["ambiguous", "ambiguous"] and out[0].result == []


def test_wi_m2_02_a_table_from_its_own_sql_with_no_result_kept_is_no_evidence():
    own = QueryItem(item_id="i1", sql="SELECT region, sum(net_amount) FROM main.finance.orders GROUP BY 1")
    asks = _pair()
    asks[0] = asks[0].model_copy(update={"query_items": [own]})  # its result wasn't kept
    assert evidence_tables(asks[0]) == []
    out = attach_handoffs(asks, _reader(), other_runs=())
    assert out[0].handoff.status == "ambiguous" and out[0].result == []
    cut = _pair()[0].model_copy(update={"path_reasons": [RESULT_SET_INCOMPLETE]})
    assert evidence_tables(cut) == []
    assert evidence_tables(_pair()[0]) != []  # the control: no own SQL, so its table is evidence


def test_wi_m2_02_a_table_that_is_the_head_of_another_result_claims_nothing():
    # q1's table is cv1's rows and also cv2's first rows; q2's is cv2's alone. q1 can't tell, so
    # cv1 is no one's shown, and q2 can't account for it either.
    three = SHOWS_WEST_EAST + "| North | $0.4M |\n"
    out = attach_handoffs(_pair(q2_answer=three), _reader(cv1=WEST_EAST, cv2=RANKED), other_runs=())
    assert [o.handoff.status for o in out] == ["ambiguous", "ambiguous"]


def test_wi_m2_02_a_one_by_two_or_two_by_one_table_is_evidence():
    row = {"columns": REGION, "rows": [["west", "2000000.00"]]}
    col = {"columns": COLUMNS, "rows": [["4100000.00"], ["250000.00"]]}
    out = attach_handoffs(_pair(q1_answer="| Region | Net revenue |\n|---|---|\n| West | $2.0M |",
                                q2_answer="| Net revenue |\n|---|\n| 4.1M |\n| 250K |"),
                          _reader(cv1=row, cv2=col), other_runs=())
    assert [(o.handoff.agent_conversation_id, o.handoff.claimed_by) for o in out] == [
        ("cv1", "answer_table"), ("cv2", "answer_table")]


def test_wi_m2_02_no_conversation_is_claimed_twice_in_one_grade():
    north = {"columns": REGION, "rows": [["north", "400000.00"]]}
    asks = [*_pair(), _obs("q3", at=0.002, final_answer="| Region | Net revenue |\n|---|---|\n| North | $0.4M |")]
    reader = FakeConversationReader({AGENT: [_conv("cv1", 20), _conv("cv2", 21), _conv("cv3", 22)]},
                                    results={"cv1": WEST_EAST, "cv2": NORTH_SOUTH, "cv3": north})
    for given in (asks, asks[::-1]):
        out = attach_handoffs(given, reader, other_runs=())
        assert sorted((o.question_id, o.handoff.agent_conversation_id) for o in out) == [
            ("q1", "cv1"), ("q2", "cv2"), ("q3", "cv3")]
    asks[2] = asks[2].model_copy(update={"final_answer": SHOWS_NORTH_SOUTH})  # q3 now shows cv2's rows too
    out = attach_handoffs(asks, reader, other_runs=())
    claimed = [o.handoff.agent_conversation_id for o in out if o.handoff.status == "matched"]
    assert len(claimed) == len(set(claimed)) and "cv2" not in claimed


def test_wi_m2_02_another_run_going_rules_out_the_tables_claim_too():
    out = attach_handoffs(_pair(), _reader(), other_runs=[_window(-600, 600)])
    assert [o.handoff.status for o in out] == ["ambiguous", "ambiguous"]
    out = attach_handoffs(_pair(), _reader(), other_runs=[_window(-600, 10)])
    assert [o.handoff.claimed_by for o in out] == ["answer_table", "answer_table"]  # finished before


def test_wi_m2_02_time_and_table_claims_mix_in_one_run():
    # q0 alone at -100 s claims cv0 by time; q1 and q2 then split cv1 and cv2 by their tables.
    asks = [_obs("q0", at=-100), *_pair()]
    reader = FakeConversationReader({AGENT: [_conv("cv0", -90), _conv("cv1", 20), _conv("cv2", 21)]},
                                    results={"cv0": RESULT, "cv1": WEST_EAST, "cv2": NORTH_SOUTH})
    out = {o.question_id: o.handoff for o in attach_handoffs(asks, reader, other_runs=())}
    assert {q: (h.agent_conversation_id, h.claimed_by) for q, h in out.items()} == {
        "q0": ("cv0", "time"), "q1": ("cv1", "answer_table"), "q2": ("cv2", "answer_table")}


def test_wi_m2_02_equally_close_conversations_are_ambiguous_with_no_sql():
    reader = FakeConversationReader({AGENT: [_conv("cv1", 20), _conv("cv2", 20)]}, results={"cv1": RESULT, "cv2": RESULT})
    (out,) = attach_handoffs([_obs()], reader, other_runs=())
    assert out.handoff.status == "ambiguous" and out.handoff.agent_id == AGENT
    assert (out.handoff.agent_conversation_id, out.handoff.sql, out.handoff.statement_id) == (None, None, None)
    assert out.query_items == [] and out.result == []
    score = row_match(out, _question(), ReferenceResult(columns=COLUMNS, rows=[["3900000.00"]]))
    assert (score.outcome, score.reason) == ("not_evaluable", "handoff_ambiguous")


def test_wi_m2_02_a_tie_claims_neither_so_the_next_ask_is_ambiguous_too():
    reader = FakeConversationReader({AGENT: [_conv("cv1", 20), _conv("cv2", 20)]})
    out = attach_handoffs([_obs("q1", at=0), _obs("q2", at=5)], reader, other_runs=())
    assert [o.handoff.status for o in out] == ["ambiguous", "ambiguous"]


def test_wi_m2_02_two_conversations_in_one_window_are_ambiguous():
    # Two hand-offs from one ask, or one from outside the run: either way, not shown to be its own.
    reader = FakeConversationReader({AGENT: [_conv("cv1", 20), _conv("cv2", 21)]})
    (out,) = attach_handoffs([_obs()], reader, other_runs=())
    assert out.handoff.status == "ambiguous"


def test_wi_m2_02_a_conversation_after_the_answer_breaks_no_tie():
    reader = FakeConversationReader({AGENT: [_conv("cv1", 20), _conv("cv2", 50)]})
    (out,) = attach_handoffs([_obs()], reader, other_runs=())
    assert out.handoff.status == "matched" and out.handoff.agent_conversation_id == "cv1"


def test_wi_m2_02_ambiguous_fails_closed_even_with_the_answers_own_sql():
    own = QueryItem(item_id="i1", sql="SELECT 2")
    own_result = query_result_from_mcp({"item_id": "i1", "columns": COLUMNS, "rows": [["1.00"]]})
    reader = FakeConversationReader({AGENT: [_conv("cv1", 20), _conv("cv2", 20)]})
    (out,) = attach_handoffs([_obs(query_items=[own], result=[own_result])], reader, other_runs=())
    score = row_match(out, _question(), ReferenceResult(columns=COLUMNS, rows=[["3900000.00"]]))
    assert (score.outcome, score.reason) == ("not_evaluable", "handoff_ambiguous")  # never fail on half the rows
    passing = row_match(out, _question(), ReferenceResult(columns=COLUMNS, rows=[["1.00"]]))
    assert passing.outcome == "pass"


def test_wi_m2_02_a_rerun_claims_nothing_twice():
    reader = FakeConversationReader({AGENT: [_conv("cv1", 20), _conv("cv2", 80)]})
    (done,) = attach_handoffs([_obs("q1", at=0)], reader, other_runs=())
    later = attach_handoffs([done, _obs("q2", at=60)], reader, other_runs=())
    assert later[0] == done  # left alone
    assert later[1].handoff.agent_conversation_id == "cv2"  # cv1 stays claimed by q1


def test_wi_m2_02_agents_are_matched_separately():
    reader = FakeConversationReader({AGENT: [_conv("cv1", 20)], OTHER_AGENT: [_conv("cv9", 80)]})
    out = attach_handoffs([_obs("q1", at=0), _obs("q2", at=60, agent=OTHER_AGENT)], reader, other_runs=())
    assert [o.handoff.agent_conversation_id for o in out] == ["cv1", "cv9"]


def test_wi_m2_02_no_conversation_yet_leaves_the_observation_for_a_later_grade():
    obs = _obs()
    assert attach_handoffs([obs], FakeConversationReader({AGENT: []}), other_runs=()) == [obs]


# --- AC-13: HTTP 403 ---------------------------------------------------------


def test_wi_m2_02_forbidden_conversations_leave_handoff_null_with_the_grant_reason():
    reader = FakeConversationReader(errors={AGENT: PermissionError("genie_agents")})
    (out,) = attach_handoffs([_obs()], reader, other_runs=())
    assert out.handoff is None
    # W75 (api): the app service principal's grant, which Setup holds (was the retired eval_sp's)
    assert out.path_reasons == [NO_ACCESS] == ["no_access:app_sp.genie_agents.can_manage"]
    score = row_match(out, _question(), ReferenceResult(columns=COLUMNS, rows=[["3900000.00"]]))
    assert (score.outcome, score.reason) == ("not_evaluable", NO_ACCESS)


def test_wi_m2_02_forbidden_query_result_keeps_the_sql_and_the_reason():
    class Forbidden(FakeConversationReader):
        def query_result(self, agent_id, conv):
            raise PermissionError("genie_agents")

    (out,) = attach_handoffs([_obs()], Forbidden({AGENT: [_conv("cv1", 20)]}), other_runs=())
    assert out.handoff.sql == SQL and out.result == [] and out.path_reasons == [NO_ACCESS]
    score = row_match(out, _question(), ReferenceResult(columns=COLUMNS, rows=[["3900000.00"]]))
    assert (score.outcome, score.reason) == ("not_evaluable", NO_ACCESS)


def test_wi_m2_02_the_reason_is_added_once_to_existing_reasons():
    obs = _obs(path_reasons=["no_access:app_sp.system_table_lineage.select", NO_ACCESS])
    (out,) = attach_handoffs([obs], FakeConversationReader(errors={AGENT: PermissionError("x")}), other_runs=())
    assert out.path_reasons == ["no_access:app_sp.system_table_lineage.select", NO_ACCESS]


def test_wi_m2_02_other_path_reasons_dont_make_rows_match_not_evaluable():
    obs = _obs(path_reasons=["no_access:app_sp.system_table_lineage.select"])
    # The lineage reason isn't a hand-off reason; the hand-off not read yet is.
    assert row_match(obs, _question(), ReferenceResult(columns=COLUMNS, rows=[["1"]])).reason == "handoff_unread"


# --- AC-14: no agent, no call ---------------------------------------------------


def test_wi_m2_02_no_agent_cited_makes_no_api_call():
    reader = FakeConversationReader({AGENT: [_conv("cv1", 20)]})
    obs = _obs(agent=None)
    assert attach_handoffs([obs], reader, other_runs=()) == [obs]
    assert reader.calls == []


def test_wi_m2_02_no_reader_leaves_everything_unchanged():
    obs = [_obs()]
    assert attach_handoffs(obs, None, other_runs=()) == obs


# --- review r2: crossings, contradictions, a rival's wait, and the cut/transient line ------------

SHOWS_EAST_WEST = "| Region | Net revenue |\n|---|---|\n| East | $1.9M |\n| West | $2.0M |"


def test_wi_m2_02_two_answers_each_showing_the_others_result_claim_neither():
    # q1's own cv1 came back east first and q1 shows West first; q2's own cv2 is west first and q2
    # shows East first. In order, each table fits only the other's conversation.
    for given in (_pair(q2_answer=SHOWS_EAST_WEST), _pair(q2_answer=SHOWS_EAST_WEST)[::-1]):
        out = attach_handoffs(given, _reader(cv1=BY_NAME, cv2=RANKED), other_runs=())
        assert [o.handoff.status for o in out] == ["ambiguous", "ambiguous"] and out[0].result == []


def test_wi_m2_02_a_rival_another_ask_also_shows_owns_nothing():
    # q1 and q3 each show cv1 alone, so one of them shows another's result: neither owns cv1, and
    # q0 can't rule q1 out of cv3. q3 was answered before cv3, so only q1 is a rival there.
    asks = [_obs("q0", at=0, final_answer=SHOWS_WEST_EAST), _obs("q1", at=0.001, final_answer=SHOWS_NORTH_SOUTH),
            _obs("q3", at=-30, completed_at=T0 + timedelta(seconds=21), final_answer=SHOWS_NORTH_SOUTH)]
    reader = FakeConversationReader({AGENT: [_conv("cv1", 20), _conv("cv3", 22)]},
                                    results={"cv1": NORTH_SOUTH, "cv3": WEST_EAST})
    out = {o.question_id: o for o in attach_handoffs(asks, reader, other_runs=())}
    assert out["q0"].handoff.status == "ambiguous" and out["q0"].result == []
    asks[2] = asks[2].model_copy(update={"final_answer": PROSE})  # the control: q1 alone shows cv1
    out = {o.question_id: o for o in attach_handoffs(asks, reader, other_runs=())}
    assert out["q0"].handoff.agent_conversation_id == "cv3" and out["q0"].handoff.claimed_by == "answer_table"


def test_wi_m2_02_two_rivals_owning_one_conversation_settle_nothing():
    # Stored accounts that give one conversation to two asks are inconsistent: nothing rests on them.
    taken = attach_handoffs([_obs("q1", at=-60)], FakeConversationReader({AGENT: [_conv("cv1", -50)]},
                                                                          results={"cv1": RESULT}), other_runs=())[0]
    twins = [taken.model_copy(update={"question_id": q, "asked_at": T0, "completed_at": T0 + timedelta(seconds=38)})
             for q in ("q1", "q2")]
    asks = [*twins, _obs("q0", at=0.002, final_answer=SHOWS_WEST_EAST)]
    reader = FakeConversationReader({AGENT: [_conv("cv1", -50), _conv("cv3", 22)]},
                                    results={"cv1": RESULT, "cv3": WEST_EAST})
    out = {o.question_id: o for o in attach_handoffs(asks, reader, other_runs=())}
    assert out["q0"].handoff.status == "ambiguous"
    out = {o.question_id: o for o in attach_handoffs([twins[0], asks[2]], reader, other_runs=())}
    assert out["q0"].handoff.agent_conversation_id == "cv3"  # the control: one stored owner


def test_wi_m2_02_a_rivals_read_still_to_come_holds_the_claim():
    # q1 shows cv1; q2, in flight until 60 s, shows cv1's rows too, and its window also holds cv3,
    # whose read is cut for now. q2's account is open, so q1 waits.
    asks = [_obs("q1", at=0, final_answer=SHOWS_WEST_EAST),
            _obs("q2", at=0.001, completed_at=T0 + timedelta(seconds=60), final_answer=SHOWS_WEST_EAST)]
    convs = [_conv("cv1", 20), _conv("cv3", 50)]
    first = attach_handoffs(asks, FakeConversationReader({AGENT: convs}, results={
        "cv1": WEST_EAST, "cv3": ResultIncomplete("row count differs from the rows returned")}), other_runs=())
    assert [o.handoff for o in first] == [None, None]
    again = attach_handoffs(first, FakeConversationReader({AGENT: convs}, results={
        "cv1": WEST_EAST, "cv3": NORTH_SOUTH}), other_runs=())
    assert [o.handoff.status for o in again] == ["ambiguous", "ambiguous"]


def test_wi_m2_02_a_rivals_forbidden_read_gives_the_grant_reason():
    asks = [_obs("q1", at=0, final_answer=SHOWS_WEST_EAST),
            _obs("q2", at=0.001, completed_at=T0 + timedelta(seconds=60), final_answer=SHOWS_NORTH_SOUTH)]
    reader = FakeConversationReader({AGENT: [_conv("cv1", 20), _conv("cv2", 21), _conv("cv3", 50)]},
                                    results={"cv1": WEST_EAST, "cv2": NORTH_SOUTH, "cv3": PermissionError("genie_agents")})
    out = attach_handoffs(asks, reader, other_runs=())
    assert out[0].handoff is None and out[0].path_reasons == [NO_ACCESS]  # review r2 P3-4


def test_wi_m2_02_a_table_its_own_result_shows_re_sorted_is_no_evidence():
    own = query_result_from_mcp({"item_id": "i1", **BY_NAME})
    q1 = _obs("q1", at=0, final_answer=SHOWS_WEST_EAST, result=[own],
              query_items=[QueryItem(item_id="i1", sql="SELECT region, sum(net_amount) FROM main.finance.orders GROUP BY 1")])
    assert evidence_tables(q1) == []


def test_wi_m2_02_a_duplicated_own_result_is_no_evidence():
    item = QueryItem(item_id="i1", sql="SELECT region, sum(net_amount) FROM main.finance.orders GROUP BY 1")
    own = query_result_from_mcp({"item_id": "i1", **NORTH_SOUTH})
    once = _obs("q1", at=0, final_answer=SHOWS_WEST_EAST, result=[own], query_items=[item])
    assert evidence_tables(once) != []
    assert evidence_tables(once.model_copy(update={"result": [own, own]})) == []  # which one is its own isn't known


def test_wi_m2_02_the_open_run_reason_only_when_that_run_kept_it_ambiguous():
    reader = FakeConversationReader({AGENT: [_conv("cv1", 20)]}, results={"cv1": RESULT})
    (out,) = attach_handoffs([_obs()], reader, other_runs=[_window(30, 10)])  # start after finish
    assert out.handoff.status == "ambiguous" and OTHER_RUN_OPEN in (out.path_reasons or [])
    out = attach_handoffs(_pair(q1_answer=PROSE), _reader(), other_runs=[_window(-600, None)])
    assert out[0].handoff.status == "ambiguous" and OTHER_RUN_OPEN not in (out[0].path_reasons or [])  # prose: it never could
    out = attach_handoffs(_pair(), _reader(), other_runs=[_window(-600, None)])
    assert OTHER_RUN_OPEN in (out[0].path_reasons or [])  # the tables would have claimed it


HUGE = "40938172655031e1277300591844"  # an ID-shaped string, a number past the arithmetic's range


def _no_raise(f, *args, **kwargs):
    try:
        return f(*args, **kwargs)
    except ArithmeticError as exc:  # decimal's errors included
        raise AssertionError(f"raised {type(exc).__name__}: {exc}") from None


DUNDER = {"columns": [{"name": "__class__", "type_text": "STRING"}, {"name": "__dict__", "type_text": "STRING"}],
          "rows": [["__init__", "__globals__"], ["__proto__", "__builtins__"]]}
SHOWS_DUNDER = "| __class__ | __dict__ |\n|---|---|\n| __init__ | __globals__ |\n| __proto__ | __builtins__ |"


def test_wi_m2_02_dunder_names_in_a_shown_table_raise_nothing_and_claim_only_what_they_show():
    """G-ASK-05 (review r2's P1, D-HANDOFF-R2): dunder-named columns and values are plain text. Shown
    and read alike, the account is one-to-one; shown against other rows, nothing is claimed."""
    out = _no_raise(attach_handoffs, _pair(q1_answer=SHOWS_DUNDER), _reader(cv1=DUNDER), other_runs=())
    assert [(o.handoff.agent_conversation_id, o.handoff.claimed_by) for o in out] == [
        ("cv1", "answer_table"), ("cv2", "answer_table")]
    for shown, cv1 in ((SHOWS_DUNDER, WEST_EAST), (SHOWS_WEST_EAST, DUNDER)):
        out = _no_raise(attach_handoffs, _pair(q1_answer=shown), _reader(cv1=cv1), other_runs=())
        assert [o.handoff.status for o in out] == ["ambiguous", "ambiguous"] and out[0].result == [], shown
    assert len(_no_raise(evidence_tables, _obs(final_answer=SHOWS_DUNDER))) == 1


def test_wi_m2_02_a_value_past_the_arithmetics_range_breaks_no_grade():
    """G-ASK-06: an ID-shaped value past Decimal's range, own and rival."""
    # Review r3 P1-A: in a candidate's result and in an ask's own result, it matches nothing.
    cols = [{"name": "label", "type_text": "STRING"}, {"name": "units", "type_text": "BIGINT"}]
    shown = "| Region | Units |\n|---|---|\n| west | 5 |\n| east | 6 |\n"
    asks = [_obs("q1", at=0, final_answer=shown), _obs("q2", at=1, final_answer=PROSE)]
    reader = FakeConversationReader({AGENT: [_conv("cv1", 5), _conv("cv2", 6)]},
                                    results={"cv1": {"columns": cols, "rows": [["west", "5"], ["east", "6"]]},
                                             "cv2": {"columns": cols, "rows": [[HUGE, "7"], ["north", "8"]]}})
    out = _no_raise(attach_handoffs, asks, reader, other_runs=())
    assert [o.handoff.status for o in out] == ["ambiguous", "ambiguous"]
    own = query_result_from_mcp({"item_id": "i1", "columns": cols, "rows": [[HUGE, "5"], ["east", "6"]]})
    q = _obs("q1", final_answer=shown, result=[own], query_items=[QueryItem(item_id="i1", sql="SELECT 1")])
    assert len(_no_raise(evidence_tables, q)) == 1


def test_wi_m2_02_a_fault_in_the_table_account_leaves_the_ask_for_the_next_grade(monkeypatch):
    import genie_one_eval.tracing.handoff as handoff

    def broken(*_):
        raise ArithmeticError("synthetic")

    monkeypatch.setattr(handoff, "might_show", broken)
    asks = _pair()
    assert _no_raise(attach_handoffs, asks, _reader(), other_runs=()) == asks  # decided nothing, raised nothing
    (out,) = attach_handoffs([_obs()], FakeConversationReader({AGENT: [_conv("cv1", 20)]}, results={"cv1": RESULT}),
                             other_runs=())
    assert out.handoff.claimed_by == "time"  # the time path doesn't read tables


def test_wi_m2_02_a_fault_in_asking_again_adds_no_open_run_reason(monkeypatch):
    import genie_one_eval.tracing.handoff as handoff

    real, calls = handoff._Account.claim, []

    def second_fails(self, i):
        calls.append(i)
        if self.other_runs == []:
            raise ArithmeticError("synthetic")
        return real(self, i)

    monkeypatch.setattr(handoff._Account, "claim", second_fails)
    out = _no_raise(attach_handoffs, _pair(), _reader(), other_runs=[_window(-600, None)])
    assert [o.handoff.status for o in out] == ["ambiguous", "ambiguous"] and calls
    assert all(OTHER_RUN_OPEN not in (o.path_reasons or []) for o in out)


# --- D-ORDER (G-ASK-08, MR-ASK-01): no claim or label depends on the order asks or conversations come in ---


def _labels(asks, conversations, results):
    reader = FakeConversationReader({AGENT: conversations}, results=results)
    return {o.question_id: (o.handoff.status, o.handoff.agent_conversation_id, o.handoff.claimed_by) if o.handoff
            else None for o in _no_raise(attach_handoffs, asks, reader, other_runs=())}


def _faulting(monkeypatch, question_id):
    from genie_one_eval.tracing import handoff

    real = handoff.evidence_tables

    def evidence(obs):
        if obs.question_id == question_id:
            raise ArithmeticError("synthetic")
        return real(obs)

    monkeypatch.setattr(handoff, "evidence_tables", evidence)


def _every_order(asks, conversations, results) -> list[dict]:
    """Each distinct labeling over every order of the asks and of the conversations."""
    seen = [_labels(list(a), list(c), results)
            for a in itertools.permutations(asks) for c in itertools.permutations(conversations)]
    return [labels for i, labels in enumerate(seen) if labels not in seen[:i]]


def test_wi_m2_02_a_rival_whose_tables_raise_gives_the_same_labels_in_every_input_order(monkeypatch):
    # Review r4 note 1: q1's table shows the one conversation; q2 answered in prose, so q1 can't
    # take it; q3's tables raise. Walking q3 first left q1 for the next grade, q2 first ambiguous.
    asks = [_obs("q1", at=0, final_answer=SHOWS_WEST_EAST), _obs("q2", at=0.001, final_answer=PROSE),
            _obs("q3", at=0.002, final_answer=SHOWS_NORTH_SOUTH)]
    conversations, results = [_conv("cv1", 20)], {"cv1": WEST_EAST}
    assert _labels(asks, conversations, results)["q1"] == ("ambiguous", None, None)  # fault-free
    _faulting(monkeypatch, "q3")

    assert _every_order(asks, conversations, results) == [
        {"q1": ("ambiguous", None, None), "q2": ("ambiguous", None, None), "q3": None}]


@pytest.mark.parametrize("fault", [None, "q1", "q2", "q3"])
def test_wi_m2_02_permuting_asks_and_conversations_changes_no_claim(monkeypatch, fault):
    # Three asks in flight together and conversations created at the same moment, so neither time
    # nor list order can tell them apart; under a fault in any one ask's tables too.
    asks = [_obs("q1", at=0, final_answer=SHOWS_WEST_EAST), _obs("q2", at=0.001, final_answer=SHOWS_NORTH_SOUTH),
            _obs("q3", at=0.002, final_answer=PROSE)]
    conversations = [_conv("cv1", 20), _conv("cv2", 20), _conv("cv3", 21)]
    results = {"cv1": WEST_EAST, "cv2": NORTH_SOUTH, "cv3": RANKED}
    if fault:
        _faulting(monkeypatch, fault)

    assert len(_every_order(asks, conversations, results)) == 1
    two = [_obs("q1", at=0, final_answer=SHOWS_WEST_EAST), _obs("q2", at=0.001, final_answer=SHOWS_NORTH_SOUTH)]
    labels = _every_order(two, conversations[:2], results)
    assert len(labels) == 1
    if fault is None:
        assert labels == [{"q1": ("matched", "cv1", "answer_table"), "q2": ("matched", "cv2", "answer_table")}]


def _statement(state=StatementState.SUCCEEDED, truncated=False, chunks=1, next_chunk=None):
    return GenieGetMessageQueryResultResponse(statement_response=StatementResponse(
        manifest=ResultManifest(schema=ResultSchema(columns=[ColumnInfo(name="net_revenue", type_text="DECIMAL(18,2)")]),
                                total_row_count=1, total_chunk_count=chunks, truncated=truncated),
        result=ResultData(data_array=[["3900000.00"]], next_chunk_index=next_chunk),
        status=StatementStatus(state=state)))


@pytest.mark.parametrize("resp, cut", [
    (_statement(state=StatementState.FAILED), True),
    (_statement(state=StatementState.CANCELED), True),
    (_statement(state=StatementState.CLOSED), True),
    (_statement(state=StatementState.RUNNING), False),
    (_statement(truncated=True), True),
    (_statement(truncated=None), False),
    (_statement(chunks=2), True),
    (_statement(next_chunk=1), True),
], ids=["failed", "canceled", "closed", "running", "truncated", "truncation-unstated", "two-chunks", "next-chunk"])
def test_wi_m2_02_a_cut_result_is_told_from_one_a_later_read_may_complete(resp, cut):
    # Cut: reading again won't complete it, so it settles as ambiguous; otherwise it waits.
    with pytest.raises(ResultIncomplete) as info:
        complete_result(resp)
    assert isinstance(info.value, ResultCut) is cut
    assert complete_result(_statement()).rows_sample == [["3900000.00"]]  # the control


# --- the SDK adapter: the Conversation API, and its exceptions converted -------------------------


class _Genie:
    def __init__(self, raises=None, status=MessageStatus.COMPLETED):
        self.raises = raises
        self.status = status  # the first message's
        self.calls = []

    def list_conversations(self, space_id, page_token=None, **_):
        self.calls.append(("list_conversations", space_id, page_token))
        if self.raises is not None:
            raise self.raises
        if page_token is None:
            return GenieListConversationsResponse(
                conversations=[GenieConversationSummary(conversation_id="old", created_timestamp=_ms(-60), title="t")],
                next_page_token="p2")
        return GenieListConversationsResponse(
            conversations=[GenieConversationSummary(conversation_id="cv1", created_timestamp=_ms(20), title="t")])

    def list_conversation_messages(self, space_id, conversation_id, page_token=None, **_):
        self.calls.append(("list_conversation_messages", conversation_id))
        follow_up = GenieMessage(space_id=space_id, conversation_id=conversation_id, content="and by region?",
                                 message_id="m2", created_timestamp=_ms(40), status=MessageStatus.COMPLETED)
        first = GenieMessage(
            space_id=space_id, conversation_id=conversation_id, content="Net revenue for 2026-Q3", message_id="m1",
            created_timestamp=_ms(20), status=self.status,
            attachments=[GenieAttachment(attachment_id="att0"),
                         GenieAttachment(attachment_id="att1", query=GenieQueryAttachment(query=SQL, statement_id="st1"))])
        return GenieListConversationMessagesResponse(messages=[follow_up, first])

    def get_message_attachment_query_result(self, space_id, conversation_id, message_id, attachment_id):
        self.calls.append(("get_message_attachment_query_result", conversation_id, message_id, attachment_id))
        return GenieGetMessageQueryResultResponse(statement_response=StatementResponse(
            manifest=ResultManifest(schema=ResultSchema(columns=[ColumnInfo(name="net_revenue", type_text="DECIMAL(18,2)")]),
                                    total_row_count=1, total_chunk_count=1, truncated=False),
            result=ResultData(data_array=[["3900000.00"]]), status=StatementStatus(state=StatementState.SUCCEEDED)))


def _ms(seconds):
    return int((T0 + timedelta(seconds=seconds)).timestamp() * 1000)


def test_wi_m2_02_sdk_reader_reads_the_first_message_and_its_query():
    genie = _Genie()
    reader = SdkConversationReader(SimpleNamespace(genie=genie))
    (conv,) = reader.conversations(AGENT, since=T0)  # "old" is before since; the second page is read
    assert conv == AgentConversation(conversation_id="cv1", created_at=T0 + timedelta(seconds=20), message_id="m1",
                                     question="Net revenue for 2026-Q3", sql=SQL, statement_id="st1", attachment_id="att1",
                                     message_status="COMPLETED")
    result = reader.query_result(AGENT, conv)
    assert result == query_result_from_mcp({"item_id": HANDOFF_ITEM_ID, **RESULT})
    assert ("get_message_attachment_query_result", "cv1", "m1", "att1") in genie.calls


def test_wi_m2_02_sdk_reader_end_to_end_through_attach():
    (out,) = attach_handoffs([_obs()], SdkConversationReader(SimpleNamespace(genie=_Genie())), other_runs=())
    assert out.handoff.statement_id == "st1"
    assert row_match(out, _question(), ReferenceResult(columns=COLUMNS, rows=[["3900000.00"]])).outcome == "pass"


def test_wi_m2_02_sdk_reader_drops_a_partial_result():
    class Partial(_Genie):
        def get_message_attachment_query_result(self, *a):
            resp = super().get_message_attachment_query_result(*a)
            resp.statement_response.manifest.total_row_count = 5000
            return resp

    reader = SdkConversationReader(SimpleNamespace(genie=Partial()))
    (conv,) = reader.conversations(AGENT, since=T0)
    with pytest.raises(ResultIncomplete):  # Never a result that isn't shown complete
        reader.query_result(AGENT, conv)


@pytest.mark.parametrize(
    "exc, forbidden",
    [
        (PermissionDenied("principal eval@corp.example-mail.io has no CAN_VIEW on dbc-1.cloud.databricks.com"), True),
        (PermissionError("403"), True),
        (NotFound("space not found at dbc-1.cloud.databricks.com"), False),
        (TimeoutError("timed out talking to dbc-1.cloud.databricks.com"), False),
        (ConnectionError("reset by peer"), False),
        (ValueError("unexpected payload from dbc-1.cloud.databricks.com"), False),
    ],
    ids=["sdk-permission-denied", "builtin-permission", "sdk-not-found", "timeout", "connection", "non-os"],
)
def test_wi_m2_02_sdk_exceptions_reach_the_observation_without_raw_text(exc, forbidden):
    reader = SdkConversationReader(SimpleNamespace(genie=_Genie(raises=exc)))
    obs = _obs()
    (out,) = attach_handoffs([obs], reader, other_runs=())
    if forbidden:
        assert out.handoff is None and out.path_reasons == [NO_ACCESS]
    else:
        assert out == obs  # unread: the next grade tries again
    text = out.to_json()
    assert "example-mail" not in text and "databricks.com" not in text and "reset by peer" not in text


@pytest.mark.parametrize("exc", [PermissionDenied("x"), TimeoutError("x"), NotFound("x")])
def test_wi_m2_02_sdk_reader_raises_only_the_domain_errors(exc):
    reader = SdkConversationReader(SimpleNamespace(genie=_Genie(raises=exc)))
    with pytest.raises(OSError) as info:
        reader.conversations(AGENT, since=T0)
    assert isinstance(info.value, PermissionError) == isinstance(exc, PermissionDenied)
    assert type(info.value) in (PermissionError, OSError)  # never the SDK's class
