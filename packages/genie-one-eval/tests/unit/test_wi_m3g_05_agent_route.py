"""F-079 (G-BEN-08): a hand-off cell's routing key. The route asks the Genie Agent through the
Conversation API (a fake here) as the evaluation identity, keeps the agent's SQL and rows, and records strength
``routing``. ``SdkAgentAsker`` is the Conversation API adapter, on a fake ``w.genie``.
"""

from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from databricks.sdk.service.dashboards import MessageStatus

from genie_one_eval.contracts import benchmark as bm
from genie_one_eval.contracts.rows import rows_hash
from genie_one_eval.contracts.scope import PlanCell
from genie_one_eval.generate import agent_ask
from genie_one_eval.generate import route as rt
from genie_one_eval.generate.ported import concepts
from genie_one_eval.generate.qualify_checks import error_class
from genie_one_eval.store.sql import SqlResult

AGENT = "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6"
NOW = datetime(2026, 11, 13, 12, 0, tzinfo=timezone.utc)
TZ = "America/New_York"
QUESTION = "Which regions had the most open orders?"
SQL = "SELECT region, COUNT(*) AS open_orders FROM main.demo.orders WHERE status = 'open' GROUP BY region"
COLS = [{"name": "region", "type_text": "STRING"}, {"name": "open_orders", "type_text": "BIGINT"}]
ROWS = [["East", "4"], ["West", "2"]]
SECRET = "token-dont-leak"


def handoff_cell(**change):
    return PlanCell.model_validate({
        "cell_id": "c-ab12cd34ef56ab7b", "asset_ref": AGENT, "shape": "lookup", "route_type": "agent_handoff",
        "measure": None, "group_by": [], "filters": [], "time_grain": None, "target_count": 1,
        "forecast_strength": "routing", "weight": {"use": 1.0, "centrality": 1.0, "centrality_source": "pagerank"},
        "seeds": [], **change})


def key():
    return rt.key_from_result(SqlResult(COLS, ROWS), executed_at=NOW)


class Ask:
    """The Conversation API port: answers each ask with ``answer`` (an AgentReply, anything else, or an exception)."""

    def __init__(self, answer=None):
        self.answer = answer if answer is not None else rt.AgentReply("conv-1", "msg-1", SQL, key())
        self.calls = []

    def __call__(self, agent_id, question):
        self.calls.append((agent_id, question))
        if isinstance(self.answer, BaseException):
            raise self.answer
        return self.answer


def route(c=None, ask=None, question=QUESTION):
    return rt.route_agent(c or handoff_cell(), question=question, ask=ask or Ask(), as_of="2026-11-13", timezone=TZ,
                          source="agent_sample", fallback=None)


def test_wi_m3g_05_handoff_cell_keeps_the_agents_sql_and_rows_as_routing():
    ask = Ask()
    out = route(ask=ask)
    assert ask.calls == [(AGENT, QUESTION)]  # the agent is the cell's asset, asked once
    assert out.excluded is None and out.key_strength == "routing" and out.key == key()
    assert out.key.rows_hash == rows_hash(COLS, ROWS) and out.key.row_count == 2
    r = out.route
    assert isinstance(r, bm.GoldenRoute) and r.kind == "agent" and r.sql == SQL
    assert r.run_as == "eval_sp"  # the evaluation identity holds CAN_RUN on the agents; the app SP none
    assert r.agent == bm.AgentAsk(agent_id=AGENT, conversation_id="conv-1", message_id="msg-1",
                                  question_source="agent_sample", question_fallback=None)
    assert [a.model_dump() for a in r.asset_refs] == [{"kind": "genie_agent", "ref": AGENT}]
    assert [a.model_dump() for a in r.accepted_sources] == [{"kind": "genie_agent", "ref": AGENT}]
    assert (r.measure, r.group_by, r.filters, r.time_grain) == (None, [], [], None)
    assert (r.as_of.isoformat(), r.timezone, r.curated, r.corroboration) == ("2026-11-13", TZ, None, None)
    assert concepts.pattern_id(r, "lookup") == f"agent.{AGENT}.lookup:lookup"


def test_wi_m3g_05_handoff_question_is_asked_stripped():
    ask = Ask()
    route(ask=ask, question=f"  {QUESTION}\n")
    assert ask.calls == [(AGENT, QUESTION)]


@pytest.mark.parametrize("exc", [PermissionError(SECRET), OSError(SECRET), TimeoutError(SECRET), RuntimeError(SECRET)])
def test_wi_m3g_05_handoff_ask_that_raises_is_excluded_by_class(exc):
    out = route(ask=Ask(exc))
    assert (out.route, out.key, out.key_strength) == (None, None, "routing")
    assert out.excluded == f"route_error:{error_class(exc)}" and SECRET not in out.excluded


@pytest.mark.parametrize("reply", [
    None, "an answer", rt.AgentReply("", "msg-1", SQL, key()), rt.AgentReply("conv-1", "", SQL, key()),
    rt.AgentReply(None, "msg-1", SQL, key()), rt.AgentReply("conv-1", 7, SQL, key()),
])
def test_wi_m3g_05_handoff_reply_naming_no_conversation_or_message_is_unanswered(reply):
    out = route(ask=Ask(reply if reply is not None else object()))
    assert (out.route, out.key, out.excluded) == (None, None, "route_error:AgentUnanswered")


@pytest.mark.parametrize("sql", [None, "", "   ", 7])
def test_wi_m3g_05_handoff_answer_without_sql_is_excluded(sql):
    out = route(ask=Ask(rt.AgentReply("conv-1", "msg-1", sql, key())))
    assert (out.route, out.key, out.excluded) == (None, None, "route_error:AgentNoSql")


@pytest.mark.parametrize("sql", ["DELETE FROM main.demo.orders", "SELECT 1; SELECT 2",
                                 "INSERT INTO main.demo.orders SELECT * FROM main.demo.orders"])
def test_wi_m3g_05_handoff_sql_not_one_read_only_statement_is_refused(sql):
    out = route(ask=Ask(rt.AgentReply("conv-1", "msg-1", sql, key())))
    assert (out.route, out.key) == (None, None) and out.excluded == "route_error:RouteRefused:agent_sql_not_read_only"


@pytest.mark.parametrize("k", [None, {"rows_hash": "x"}, SqlResult(COLS, ROWS)])
def test_wi_m3g_05_handoff_result_not_shown_complete_is_excluded(k):
    out = route(ask=Ask(rt.AgentReply("conv-1", "msg-1", SQL, k)))
    assert (out.route, out.key, out.excluded) == (None, None, "route_error:IncompleteResult")


@pytest.mark.parametrize("change", [{"route_type": "metric_view", "forecast_strength": "governed"},
                                    {"route_type": "table_sql", "forecast_strength": "corroborated"},
                                    {"route_type": "table_sql", "forecast_strength": "routing"}])
def test_wi_m3g_05_handoff_route_refuses_a_cell_that_isnt_one(change):
    ask = Ask()
    with pytest.raises(ValueError, match="route_type"):
        route(c=handoff_cell(**change), ask=ask)
    assert ask.calls == []


def test_wi_m3g_05_handoff_route_never_reads_the_forecast_word():
    """F-141 (the human's term 2, baae21a53): a hand-off cell is routed by its route type; its key is routing
    whatever word the plan forecast."""
    ask = Ask()
    out = route(c=handoff_cell(forecast_strength="corroborated"), ask=ask)
    assert out.excluded is None and out.key_strength == "routing" and ask.calls == [(AGENT, QUESTION)]


@pytest.mark.parametrize("question", ["", "  \n", None, 7])
def test_wi_m3g_05_handoff_route_refuses_no_question(question):
    ask = Ask()
    with pytest.raises(ValueError, match="question"):
        route(ask=ask, question=question)
    assert ask.calls == []


def test_wi_m3g_05_route_cell_still_refuses_a_handoff_cell():
    with pytest.raises(ValueError, match="route_type"):
        rt.route_cell(handoff_cell(), semantics={}, curated=(), execute=None, writers=None, run_as="app_sp",
                      as_of=None, timezone=TZ, certification="none")


def test_wi_m3g_05_route_cells_built_kinds_still_exclude_handoff():
    from genie_one_eval.jobs import generate_entry

    # the job routes hand-off cells through route_agent (F-079 1.6b: test_wi_m3g_05_handoff_question), never route_cell
    assert "agent_handoff" not in generate_entry.BUILT_ROUTE_TYPES


# --- SdkAgentAsker: the Conversation API through the SDK (w.genie) ----------------------------------------------


def statement(rows=ROWS, *, state="SUCCEEDED", truncated=False, total=None):
    return SimpleNamespace(statement_response=SimpleNamespace(
        status=SimpleNamespace(state=state),
        manifest=SimpleNamespace(schema=SimpleNamespace(columns=[SimpleNamespace(**c) for c in COLS]),
                                 truncated=truncated, total_row_count=len(rows) if total is None else total,
                                 total_chunk_count=1),
        result=SimpleNamespace(data_array=rows, row_count=len(rows), next_chunk_index=None,
                               next_chunk_internal_link=None, external_links=None)))


def message(*, status="COMPLETED", attachments="query", conversation_id="conv-1", message_id="msg-1", mid=None):
    if attachments == "query":
        attachments = [SimpleNamespace(attachment_id="att-text", query=None, text=SimpleNamespace(content="Here")),
                       SimpleNamespace(attachment_id="att-1", query=SimpleNamespace(query=SQL, statement_id="st-1"),
                                       text=None)]
    return SimpleNamespace(conversation_id=conversation_id, message_id=message_id, id=mid,
                           status=MessageStatus[status] if status else None, attachments=attachments)


class Genie:
    def __init__(self, msg=None, result=None):
        self.msg = msg if msg is not None else message()
        self.result = result if result is not None else statement()
        self.calls = []

    def start_conversation_and_wait(self, space_id, content, timeout=None):
        self.calls.append(("start", space_id, content, timeout))
        if isinstance(self.msg, BaseException):
            raise self.msg
        return self.msg

    def get_message_attachment_query_result(self, space_id, conversation_id, message_id, attachment_id):
        self.calls.append(("result", space_id, conversation_id, message_id, attachment_id))
        if isinstance(self.result, BaseException):
            raise self.result
        return self.result


def asker(genie):
    return agent_ask.SdkAgentAsker(SimpleNamespace(genie=genie), now=lambda: NOW)


def test_wi_m3g_05_sdk_asker_keeps_the_first_query_and_its_complete_result():
    g = Genie()
    reply = asker(g)(AGENT, QUESTION)
    assert reply == rt.AgentReply("conv-1", "msg-1", SQL, key())
    assert g.calls == [("start", AGENT, QUESTION, agent_ask.ASK_TIMEOUT),
                       ("result", AGENT, "conv-1", "msg-1", "att-1")]


def test_wi_m3g_05_sdk_asker_reads_the_message_id_from_id_when_message_id_is_absent():
    reply = asker(Genie(message(message_id=None, mid="msg-9")))(AGENT, QUESTION)
    assert reply.message_id == "msg-9"


def test_wi_m3g_05_sdk_asker_answer_without_query_has_no_sql_and_reads_no_result():
    g = Genie(message(attachments=[SimpleNamespace(attachment_id="a", query=None, text=SimpleNamespace(content="x"))]))
    reply = asker(g)(AGENT, QUESTION)
    assert (reply.sql, reply.key) == (None, None) and [c[0] for c in g.calls] == ["start"]
    assert route(ask=asker(Genie(g.msg))).excluded == "route_error:AgentNoSql"


@pytest.mark.parametrize("result", [statement(truncated=True), statement(truncated=None), statement(state="FAILED"),
                                    statement(total=5), SimpleNamespace(statement_response=None)])
def test_wi_m3g_05_sdk_asker_result_not_shown_complete_has_no_key(result):
    reply = asker(Genie(result=result))(AGENT, QUESTION)
    assert reply.sql == SQL and reply.key is None
    assert route(ask=asker(Genie(result=result))).excluded == "route_error:IncompleteResult"


@pytest.mark.parametrize("status", ["FAILED", "CANCELLED", "EXECUTING_QUERY", "QUERY_RESULT_EXPIRED", None])
def test_wi_m3g_05_sdk_asker_message_not_completed_is_unanswered(status):
    g = Genie(message(status=status))
    with pytest.raises(rt.AgentUnanswered):
        asker(g)(AGENT, QUESTION)
    assert [c[0] for c in g.calls] == ["start"]
    assert route(ask=asker(Genie(message(status=status)))).excluded == "route_error:AgentUnanswered"


@pytest.mark.parametrize("ids", [{"conversation_id": None}, {"message_id": None}, {"conversation_id": ""}])
def test_wi_m3g_05_sdk_asker_message_without_ids_is_unanswered(ids):
    with pytest.raises(rt.AgentUnanswered):
        asker(Genie(message(**ids)))(AGENT, QUESTION)


def test_wi_m3g_05_sdk_asker_errors_reach_the_route_as_their_class_only():
    from databricks.sdk import errors as sdk_errors

    for exc, where in ((sdk_errors.PermissionDenied(SECRET), "msg"), (sdk_errors.OperationFailed(SECRET), "msg"),
                       (TimeoutError(SECRET), "result")):
        g = Genie(**{where if where == "msg" else "result": exc})
        out = route(ask=asker(g))
        assert out.excluded == f"route_error:{error_class(exc)}" and SECRET not in out.excluded
