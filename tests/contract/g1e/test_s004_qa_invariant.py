"""qa's composed evidence states for the slice-004 invariant (reviews r1 and r2).

Design §6.4: a check passes or fails only on evidence shown to be complete and comparable.
Truncated, missing, unknown, unread, duplicated, ambiguous or unfinished evidence makes it not
evaluable with a named reason, never a pass, and two empty sets never count as equal.

Review r2 (`.harness/reports/review-slice-004-ai-engineer-r2.md`) found four P1s of that class on
04b13905, and three r1 findings (#1, #3, #4) not fully closed. The lead switched the design to
fail closed by allow-list, and qa verifies in place of a third review round. Each state here goes
through the engine's own path, as the r2 "Proposed check" asks: the SDK adapter (or the MCP
payload builder), then grading, then the combined repeat-0 verdict. Each finding has complete
controls beside it that must still certify, so a fix that abstains on everything fails too.

These tests don't depend on how the fix represents the uncertainty (a new hand-off status, a
path reason, a flag on the result): only on the outcome, the reason and the retry. A reason
must be one of the codes design §6.4 documents. Synthetic data only.

Test names carry `s004_inv` and the finding: `r2_1` .. `r2_4`.
"""

from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

pytest.importorskip("genie_one_eval.tracing.handoff")

from databricks.sdk.service.dashboards import (  # noqa: E402
    GenieAttachment,
    GenieConversationSummary,
    GenieGetMessageQueryResultResponse,
    GenieListConversationMessagesResponse,
    GenieListConversationsResponse,
    GenieMessage,
    GenieQueryAttachment,
    MessageStatus,
)
from databricks.sdk.service.sql import (  # noqa: E402
    ColumnInfo,
    ResultData,
    ResultManifest,
    ResultSchema,
    StatementResponse,
    StatementState,
    StatementStatus,
)

from genie_one_eval.attribution.combine import combine  # noqa: E402
from genie_one_eval.contracts.observation import (  # noqa: E402
    Citation,
    Column,
    Observation,
    QueryItem,
    QueryResult,
    observation_from_polls,
)
from genie_one_eval.contracts.question_set import Question  # noqa: E402
from genie_one_eval.scorers.context import Baseline, FakeMetadataReader, SlotContext, TableMeta  # noqa: E402
from genie_one_eval.scorers.exact import ReferenceResult, row_match  # noqa: E402
from genie_one_eval.scorers.freshness import freshness  # noqa: E402
from genie_one_eval.tracing.handoff import (  # noqa: E402
    HANDOFF_ITEM_ID,
    FakeConversationReader,
    ResultIncomplete,
    SdkConversationReader,
    attach_handoffs,
    complete_result,
)

ROOT = Path(__file__).resolve().parents[3]
DESIGN = ROOT / "docs" / "docs" / "platform" / "genie-one-eval" / "architecture.md"

CERTIFIED = ("pass", "fail")
AGENT = "000000000000000000000000000000b1"
HOST = "workspace.example.com"
T0 = datetime(2026, 11, 6, 9, 0, tzinfo=timezone.utc)
SQL = "SELECT sum(net_amount) AS net_revenue FROM main.finance.orders WHERE quarter = '2026-Q3'"
NET = [{"name": "net_revenue", "type_text": "DECIMAL(18,2)"}]
REFERENCE = ReferenceResult(columns=NET, rows=[["3900000.00"]])
RESULT_SET_INCOMPLETE = "result_set_incomplete"  # design §6.3 step 6, §6.4 (architect ae7f6171)


def _documented_codes() -> set[str]:
    """Every code in design §6.4's not-evaluable table (the first column, in backticks)."""
    text = DESIGN.read_text(encoding="utf-8")
    start = text.index("**Not-evaluable reasons.**")
    codes = set()
    for line in text[start:].splitlines()[1:]:
        if line.startswith("|"):
            m = re.match(r"\|\s*`([^`]+)`\s*\|", line)
            if m:
                codes.add(m.group(1))
        elif codes:
            break  # the table ended
    return codes


def _assert_abstains(score, reason: str | None = None):
    """Not evaluable, with a named reason §6.4 documents (or exactly ``reason`` when given)."""
    assert score.outcome == "not_evaluable", (score.outcome, score.reason, score.evidence)
    assert score.reason, "a not-evaluable outcome must name its reason"
    if reason is not None:
        assert score.reason == reason, (score.reason, score.evidence)
    elif not score.reason.startswith("no_access:"):
        assert score.reason in _documented_codes(), f"{score.reason!r} isn't a design §6.4 code"


def test_s004_inv_the_design_table_lists_the_slice_004_codes():
    # The control for _documented_codes: the five codes architect added on a2a55e40 are read.
    assert {"handoff_unread", "handoff_result_incomplete", "repeat_not_completed", "no_answer_evidence",
            "page_time_unknown", "no_result", "handoff_ambiguous"} <= _documented_codes()


# --- shared builders -----------------------------------------------------------------------------


def _question(**kw):
    return Question(id="q1", question="What was net revenue last quarter?", reference_sql="SELECT 1", **kw)


def _result(item_id, rows, columns=NET):
    return QueryResult(item_id=item_id, columns=[Column(**c) for c in columns], row_count=len(rows),
                       rows_sample=rows, rows_hash="h-" + item_id)


def _obs(repeat=1, *, agent=AGENT, items=(), results=(), **kw):
    citations = [Citation(kind="table_or_metric_view", ref="main.finance.orders", label="orders",
                          url=f"https://{HOST}/explore/data/main/finance/orders")]
    if agent:
        citations.append(Citation(kind="agent", ref=agent, label="Sales agent", url=f"https://{HOST}/genie/rooms/{agent}"))
    return Observation(
        run_id="r1", question_id="q1", repeat=repeat, identity="eval-sp", conversation_id=f"c{repeat}",
        status="completed", asked_at=T0, completed_at=T0 + timedelta(seconds=30), polls=3,
        final_answer="Net revenue was **$3.9M**", citations=citations,
        query_items=list(items), result=list(results), **kw,
    )


def _own_mismatch():
    """The answer's own MCP item, complete, with rows that differ from the reference."""
    return [QueryItem(item_id="i1", sql="SELECT 2")], [_result("i1", [["1.00"]])]


def _own_match():
    return [QueryItem(item_id="i1", sql="SELECT 2")], [_result("i1", [["3900000.00"]])]


# --- the SDK fake: one conversation, scripted messages and query result ---------------------------


def _ms(seconds):
    return int((T0 + timedelta(seconds=seconds)).timestamp() * 1000)


def _message(status=MessageStatus.COMPLETED, query=True, at=20):
    attachments = [GenieAttachment(attachment_id="att-text")]
    if query:
        attachments.append(GenieAttachment(attachment_id="att-q", query=GenieQueryAttachment(query=SQL, statement_id="st1")))
    return GenieMessage(space_id=AGENT, conversation_id="cv1", content="Net revenue for 2026-Q3", message_id="m1",
                        created_timestamp=_ms(at) if at is not None else None, status=status, attachments=attachments)


def _statement(*, data=(("3900000.00",),), total=1, state=StatementState.SUCCEEDED, status=True, columns=NET,
               truncated=False):
    manifest = ResultManifest(
        schema=ResultSchema(columns=[ColumnInfo(name=c["name"], type_text=c["type_text"]) for c in columns]),
        total_row_count=total, total_chunk_count=1, truncated=truncated)
    return GenieGetMessageQueryResultResponse(statement_response=StatementResponse(
        manifest=manifest,
        result=ResultData(data_array=[list(r) for r in data]) if data is not None else None,
        status=StatementStatus(state=state) if status else None))


class _Genie:
    """``w.genie`` for one agent conversation ``cv1``. ``messages`` and ``result`` may be changed
    between grades, as a hand-off that lands or finishes later would."""

    def __init__(self, messages, result=None):
        self.messages, self.result, self.calls = list(messages), result or _statement(), []

    def list_conversations(self, space_id, page_token=None, **_):
        self.calls.append("list_conversations")
        return GenieListConversationsResponse(conversations=[
            GenieConversationSummary(conversation_id="cv1", created_timestamp=_ms(20), title="t")])

    def list_conversation_messages(self, space_id, conversation_id, page_token=None, **_):
        self.calls.append("list_conversation_messages")
        return GenieListConversationMessagesResponse(messages=list(self.messages))

    def get_message_attachment_query_result(self, space_id, conversation_id, message_id, attachment_id):
        self.calls.append("get_message_attachment_query_result")
        return self.result


def _graded(genie, obs=None, reference=REFERENCE):
    if obs is None:
        items, results = _own_mismatch()
        obs = _obs(items=items, results=results)
    (out,) = attach_handoffs([obs], SdkConversationReader(SimpleNamespace(genie=genie)), other_runs=())
    return out, row_match(out, _question(), reference)


# === r2 #1 (and r1 #1): the adapter certifies only an explicit success with complete rows ========


@pytest.mark.parametrize(("state", "resp"), [
    ("no status at all", _statement(status=False)),
    ("a status with no state", GenieGetMessageQueryResultResponse(statement_response=StatementResponse(
        manifest=_statement().statement_response.manifest, result=ResultData(data_array=[["3900000.00"]]),
        status=StatementStatus(state=None)))),
    ("a missing cell: [[]] for one declared column", _statement(data=((),))),
    ("a short row among full ones", _statement(data=(("2.00", "west"), ("1.50",)), total=2,
                                               columns=[*NET, {"name": "region", "type_text": "STRING"}])),
    ("a row wider than the schema", _statement(data=(("3900000.00", "extra"),))),
    ("no truncated flag in the manifest", _statement(truncated=None)),  # architect's ruling: unknown
])
def test_s004_inv_r2_1_the_adapter_refuses_unknown_status_and_incomplete_rows(state, resp):
    with pytest.raises(ResultIncomplete):
        complete_result(resp)


@pytest.mark.parametrize(("state", "resp", "rows"), [
    ("complete: SUCCEEDED, one full row", _statement(), [["3900000.00"]]),
    ("verified empty: SUCCEEDED, count 0, no data", _statement(data=None, total=0), []),
    ("verified empty: SUCCEEDED, count 0, empty array", _statement(data=(), total=0), []),
    ("complete: SUCCEEDED, a NULL cell present", _statement(data=((None,),)), [[None]]),
])
def test_s004_inv_r2_1_control_complete_results_still_read(state, resp, rows):
    r = complete_result(resp)
    assert (r.item_id, r.row_count, r.rows_sample) == (HANDOFF_ITEM_ID, len(rows), rows)


def test_s004_inv_r2_1_a_missing_cell_never_matches_a_reference_null_through_grading():
    # The reviewer's case, composed: SDK adapter -> attach -> row check. The answer's own rows
    # differ; the hand-off's one cell is missing, and the reference's one cell is NULL.
    out, s = _graded(_Genie([_message()], _statement(data=((),))), reference=ReferenceResult(columns=NET, rows=[[None]]))
    _assert_abstains(s, "handoff_result_incomplete")


def test_s004_inv_r2_1_a_result_with_no_status_never_certifies_through_grading():
    out, s = _graded(_Genie([_message()], _statement(status=False)))
    _assert_abstains(s, "handoff_result_incomplete")


@pytest.mark.parametrize(("reference", "outcome"), [(REFERENCE, "pass"),
                                                    (ReferenceResult(columns=NET, rows=[["4100000.00"]]), "fail")])
def test_s004_inv_r2_1_control_a_complete_hand_off_certifies_through_grading(reference, outcome):
    out, s = _graded(_Genie([_message()], _statement()), reference=reference)
    assert [r.item_id for r in out.result if r.item_id == HANDOFF_ITEM_ID] == [HANDOFF_ITEM_ID]
    assert s.outcome == outcome


# === r2 #2 (and r1 #4): an unread or pending hand-off is never "the agent ran no SQL" ==============


@pytest.mark.parametrize(("state", "messages"), [
    ("an empty message listing", []),
    ("the first message still executing", [_message(status=MessageStatus.EXECUTING_QUERY, query=False)]),
    ("the first message submitted", [_message(status=MessageStatus.SUBMITTED, query=False)]),
    ("the first message with no status", [_message(status=None, query=False)]),
    # Architect's ruling (requests/done/2026-10-31-architect-qa-s004-allow-list.md, §6.3 steps 5-6):
    # only a COMPLETED first message with an ID is read; a failed or cancelled one is unread too.
    ("the first message failed", [_message(status=MessageStatus.FAILED, query=False)]),
    ("the first message cancelled", [_message(status=MessageStatus.CANCELLED, query=False)]),
    ("a message of unknown time", [_message(), _message(at=None, query=False)]),
    ("two earliest messages", [_message(), _message(query=False)]),
])
def test_s004_inv_r2_2_a_pending_or_unread_hand_off_never_fails_on_the_mcp_rows(state, messages):
    out, s = _graded(_Genie(messages))
    _assert_abstains(s, "handoff_unread")


@pytest.mark.parametrize("status", [MessageStatus.FAILED, MessageStatus.CANCELLED])
def test_s004_inv_r2_2_a_failed_or_cancelled_hand_off_is_read_again_on_the_next_grade(status):
    genie = _Genie([_message(status=status, query=False)])
    first, s1 = _graded(genie)
    _assert_abstains(s1, "handoff_unread")
    genie.messages = [_message()]  # a later grade finds a completed first message
    (second,) = attach_handoffs([first], SdkConversationReader(SimpleNamespace(genie=genie)), other_runs=())
    assert second.handoff is not None and second.handoff.sql == SQL
    assert row_match(second, _question(), REFERENCE).outcome == "pass"


def test_s004_inv_r2_2_control_a_completed_hand_off_with_no_query_is_known():
    # A finished agent answer with only text: the agent ran no SQL, so the answer's own rows decide.
    out, s = _graded(_Genie([_message(query=False)]))
    assert out.handoff is not None and out.handoff.sql is None
    assert (s.outcome, s.reason) == ("fail", "rows_differ")


def test_s004_inv_r2_2_a_pending_hand_off_is_read_again_once_its_sql_lands():
    genie = _Genie([])
    first, s1 = _graded(genie)
    _assert_abstains(s1, "handoff_unread")
    genie.messages = [_message()]  # the agent's answer lands before the next grade
    (second,) = attach_handoffs([first], SdkConversationReader(SimpleNamespace(genie=genie)), other_runs=())
    assert second.handoff is not None and second.handoff.sql == SQL
    assert [r.item_id for r in second.result if r.item_id == HANDOFF_ITEM_ID] == [HANDOFF_ITEM_ID]
    assert row_match(second, _question(), REFERENCE).outcome == "pass"


def test_s004_inv_r2_2_the_combined_verdict_is_decided_by_the_evaluable_repeat():
    # Repeat 1's hand-off is unread (empty listing); repeat 2's is complete and matches. Not
    # evaluable on some repeats is decided by the evaluable ones: the question passes.
    _, s1 = _graded(_Genie([]))
    _, s2 = _graded(_Genie([_message()]), obs=_obs(2, items=_own_mismatch()[0], results=_own_mismatch()[1]))
    assert s2.outcome == "pass"
    (verdict,) = [v for v in combine([s1, s2]) if v.check_id == "rows_match"]
    assert verdict.outcome == "pass", (verdict.outcome, verdict.reason, verdict.evidence)


# === r2 #3 (and r1 #1): result collections must be complete and unambiguous =======================


def test_s004_inv_r2_3_a_missing_item_result_plus_a_mismatch_is_not_a_fail():
    items = [QueryItem(item_id="i1", sql="SELECT 1"), QueryItem(item_id="i2", sql="SELECT 2")]
    s = row_match(_obs(agent=None, items=items, results=[_result("i2", [["1.00"]])]), _question(), REFERENCE)
    _assert_abstains(s, RESULT_SET_INCOMPLETE)  # i1's rows are unknown and might have matched


def test_s004_inv_r2_3_control_a_missing_item_result_beside_a_complete_match_passes():
    items = [QueryItem(item_id="i1", sql="SELECT 1"), QueryItem(item_id="i2", sql="SELECT 2")]
    s = row_match(_obs(agent=None, items=items, results=[_result("i2", [["3900000.00"]])]), _question(), REFERENCE)
    assert s.outcome == "pass"


def test_s004_inv_r2_3_control_every_item_complete_and_differing_fails():
    items = [QueryItem(item_id="i1", sql="SELECT 1"), QueryItem(item_id="i2", sql="SELECT 2")]
    results = [_result("i1", [["2.00"]]), _result("i2", [["1.00"]])]
    s = row_match(_obs(agent=None, items=items, results=results), _question(), REFERENCE)
    assert (s.outcome, s.reason) == ("fail", "rows_differ")


@pytest.mark.parametrize("order", ["match first", "mismatch first"])
def test_s004_inv_r2_3_conflicting_results_for_one_item_id_never_certify(order):
    pair = [_result("i1", [["3900000.00"]]), _result("i1", [["1.00"]])]
    if order == "mismatch first":
        pair.reverse()
    s = row_match(_obs(agent=None, items=[QueryItem(item_id="i1", sql="SELECT 1")], results=pair), _question(), REFERENCE)
    _assert_abstains(s, RESULT_SET_INCOMPLETE)


def _from_mcp(payload: dict, *, agent=None):
    """An observation built the ask phase's way, from one completed poll and one result payload."""
    poll = {"status": "completed", "conversation_id": "c1", "response_id": "rs1",
            "final_answer": "Net revenue was **$3.9M**", "query_items": [{"item_id": "i1", "sql": "SELECT 1"}]}
    obs = observation_from_polls(run_id="r1", question_id="q1", repeat=1, identity="eval-sp", asked_at=T0,
                                 polls=[poll], query_results=[{"item_id": "i1", "statement_state": "SUCCEEDED",
                                                               "ready": True, **payload}],
                                 completed_at=T0 + timedelta(seconds=30), workspace_host=HOST)
    if agent:
        cite = Citation(kind="agent", ref=agent, label="Sales agent", url=f"https://{HOST}/genie/rooms/{agent}")
        obs = obs.model_copy(update={"citations": [*obs.citations, cite]})
    return obs


TWO = [{"name": "region", "type_text": "STRING"}, *NET]
REF_TWO = ReferenceResult(columns=TWO, rows=[["west", "2.00"], ["east", "1.50"]])
REF_THREE = ReferenceResult(columns=TWO, rows=[["west", "2.00"], ["east", "1.50"], ["north", "1.00"]])
FIRST_TWO = [["west", "2.00"], ["east", "1.50"]]


@pytest.mark.parametrize(("state", "payload", "reference"), [
    ("truncated, the rows a matching subset", {"columns": TWO, "rows": FIRST_TWO, "total_row_count": None,
                                                "truncated": True}, REF_TWO),
    ("truncated, fewer rows than the reference", {"columns": TWO, "rows": FIRST_TWO, "total_row_count": None,
                                                  "truncated": True}, REF_THREE),
    ("a known count above the rows returned", {"columns": TWO, "rows": FIRST_TWO, "total_row_count": 3,
                                               "truncated": False}, REF_THREE),
    # Architect's ruling (requests/done/2026-10-31-architect-qa-s004-result-set-incomplete.md): an
    # absent `truncated` is unknown, so incomplete.
    ("no truncated field, the rows matching", {"columns": TWO, "rows": FIRST_TWO, "total_row_count": None}, REF_TWO),
])
def test_s004_inv_r2_3_truncated_mcp_rows_never_certify(state, payload, reference):
    # A lone incomplete Genie One result is result_set_incomplete, not no_result (ae7f6171).
    s = row_match(_from_mcp(payload), _question(), reference)
    _assert_abstains(s, RESULT_SET_INCOMPLETE)


def test_s004_inv_path_reasons_are_append_only():
    # The ask names the left-out result; a later grade step that adds its own reason (a 403 on the
    # agent's conversations) keeps it (architect's allow-list notice: no step drops another's code).
    obs = _from_mcp({"columns": TWO, "rows": FIRST_TWO, "total_row_count": None, "truncated": True}, agent=AGENT)
    assert obs.path_reasons == [RESULT_SET_INCOMPLETE]
    (out,) = attach_handoffs([obs], FakeConversationReader(errors={AGENT: PermissionError("genie_agents")}), other_runs=())
    assert RESULT_SET_INCOMPLETE in out.path_reasons and len(out.path_reasons) == 2, out.path_reasons


def test_s004_inv_r2_3_truncated_mcp_rows_never_open_the_independent_match_escape():
    # The answer cites an agent whose hand-off is unread: only a complete MCP match may pass it.
    payload = {"columns": TWO, "rows": FIRST_TWO, "total_row_count": None, "truncated": True}
    s = row_match(_from_mcp(payload, agent=AGENT), _question(), REF_TWO)
    _assert_abstains(s)


@pytest.mark.parametrize(("state", "reference", "outcome"), [
    ("complete, matching", REF_TWO, "pass"),
    ("complete, differing", ReferenceResult(columns=TWO, rows=[["west", "2.00"], ["east", "9.99"]]), "fail"),
])
def test_s004_inv_r2_3_control_complete_mcp_rows_certify(state, reference, outcome):
    payload = {"columns": TWO, "rows": FIRST_TWO, "total_row_count": None, "truncated": False}
    assert row_match(_from_mcp(payload), _question(), reference).outcome == outcome
    # The escape stays open for a complete match.
    if outcome == "pass":
        assert row_match(_from_mcp(payload, agent=AGENT), _question(), reference).outcome == "pass"


def test_s004_inv_r2_3_the_combined_verdict_ignores_a_truncated_repeat():
    # Repeat 1 is truncated (fewer rows than the reference), repeat 2 complete and matching.
    trunc = _from_mcp({"columns": TWO, "rows": FIRST_TWO, "total_row_count": None, "truncated": True})
    whole = _from_mcp({"columns": TWO, "rows": REF_THREE.rows, "total_row_count": None, "truncated": False})
    s1 = row_match(trunc, _question(), REF_THREE)
    s2 = row_match(whole.model_copy(update={"repeat": 2}), _question(), REF_THREE)
    assert s2.outcome == "pass"
    (verdict,) = [v for v in combine([s1, s2]) if v.check_id == "rows_match"]
    assert verdict.outcome == "pass", (verdict.outcome, verdict.reason, verdict.evidence)


# === r2 #4 (and r1 #3): each other expected source is compared on its own ========================

RUN = "77777777-2222-4333-8444-555555555555"
BASE_RUN = "55555555-2222-4333-8444-555555555555"
TABLE = "main.finance.revenue"
OTHER = "main.finance.revenue_v2"
PAGE = "00000000-0000-4000-8000-0000000002a1"
BASE_START = datetime(2026, 10, 20, 9, 0, tzinfo=timezone.utc)
TABLE_AT = BASE_START - timedelta(days=3)  # older than the baseline: no baseline staleness


class _Audit:
    def __init__(self, changed=None):
        self.changed = changed or {}

    def page_changed_at(self, page_id):
        return self.changed.get(page_id)


def _fresh(expected, *, page_at=None, other_at=None, cite=(("table_or_metric_view", TABLE),)):
    tables = {TABLE: TableMeta(TABLE, "table", "Orders net of refunds", TABLE_AT)}
    if other_at is not None:
        tables[OTHER] = TableMeta(OTHER, "table", "Orders net of refunds, v2", other_at)
    ctx = SlotContext(run_id=RUN, metadata=FakeMetadataReader(tables=tables),
                      baseline=Baseline(run_id=BASE_RUN, started_at=BASE_START, descriptions={}),
                      page_audit=_Audit({PAGE: page_at} if page_at is not None else {}))
    obs = Observation(run_id=RUN, question_id="q1", repeat=1, identity="app", status="completed", asked_at=T0, polls=3,
                      final_answer="Net revenue was **$3.9M**.",
                      citations=[Citation(kind=k, ref=r, label=r, url=f"https://{HOST}/x/{r}") for k, r in cite])
    q = Question(id="q1", question="What was net revenue last quarter?",
                 expected_sources=[{"kind": k, "ref": r} for k, r in expected])
    (s,) = freshness(q, [obs], ctx)
    return s


CITED = ("table_or_metric_view", TABLE)


def test_s004_inv_r2_4_the_cited_table_in_the_expected_set_never_hides_an_unknown_page():
    _assert_abstains(_fresh([CITED, ("page", PAGE)]), "page_time_unknown")


def test_s004_inv_r2_4_the_cited_table_in_the_expected_set_never_hides_a_newer_page():
    s = _fresh([CITED, ("page", PAGE)], page_at=TABLE_AT + timedelta(days=2))  # diagnosis 1.25: past STALE_GAP (24 h)
    assert (s.outcome, s.reason) == ("fail", "stale")


def test_s004_inv_r2_4_the_cited_table_in_the_expected_set_never_hides_a_newer_table():
    s = _fresh([CITED, ("table_or_metric_view", OTHER)], other_at=TABLE_AT + timedelta(days=2))  # diagnosis 1.25: past STALE_GAP (24 h)
    assert (s.outcome, s.reason) == ("fail", "stale")


def test_s004_inv_r2_4_the_cited_table_in_the_expected_set_never_hides_an_unreadable_table():
    # OTHER isn't in the metadata reader: its time can't be read, so that comparison can't run.
    _assert_abstains(_fresh([CITED, ("table_or_metric_view", OTHER)]), "no_metadata_access")


@pytest.mark.parametrize(("state", "expected", "kw"), [
    ("only the cited table expected", [CITED], {}),
    ("an older expected Page beside it", [CITED, ("page", PAGE)], {"page_at": TABLE_AT - timedelta(days=30)}),
    ("an older expected table beside it", [CITED, ("table_or_metric_view", OTHER)], {"other_at": TABLE_AT - timedelta(days=1)}),
    ("an equally old expected Page (the boundary)", [CITED, ("page", PAGE)], {"page_at": TABLE_AT}),
])
def test_s004_inv_r2_4_control_known_older_expected_sources_still_pass(state, expected, kw):
    s = _fresh(expected, **kw)
    assert (s.outcome, s.reason) == ("pass", None), (s.outcome, s.reason, s.evidence)


def test_s004_inv_r1_3_a_cited_page_of_unknown_time_that_is_also_expected_is_not_fresh():
    s = _fresh([("page", PAGE)], cite=(CITED, ("page", PAGE)))
    _assert_abstains(s, "page_time_unknown")


def test_s004_inv_r1_3_control_a_cited_and_expected_page_of_known_time_passes():
    s = _fresh([("page", PAGE)], cite=(CITED, ("page", PAGE)), page_at=TABLE_AT)
    assert (s.outcome, s.reason) == ("pass", None)
