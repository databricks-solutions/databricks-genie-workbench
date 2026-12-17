"""The gateway, audit and query-history joins, deferred and failing closed.

Rows come from the synthetic fixtures under ``tests/fixtures/system_tables/``: run ...a01, the
evaluation identity ...e1. q1 has marked usage rows, q2 unmarked rows that fit its window once,
q3 two unmarked ``genie_ask`` rows for one call, q4 nothing yet.
"""

import ast
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import genie_one_eval
import pytest
from databricks.sdk.errors import NotFound, PermissionDenied
from genie_one_eval.contracts.observation import Citation, Gateway, Handoff, Observation
from genie_one_eval.store.sql import SqlError, SqlResult, StatementExecutionExecutor
from genie_one_eval.tracing.gateway_join import (
    AUDIT_TABLE,
    DEFAULT_WINDOW_S,
    HISTORY_TABLE,
    REASONS,
    SERVICE_NAME,
    USAGE_TABLE,
    FakeSystemTables,
    SqlSystemTables,
    fill_gateway,
)

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "system_tables"
RUN = "00000000-0000-4000-8000-000000000a01"
EVAL = "00000000-0000-4000-8000-0000000000e1"
OTHER = "00000000-0000-4000-8000-0000000000e2"
T0 = datetime(2026, 11, 5, 10, 0, tzinfo=timezone.utc)
USAGE_NO_ACCESS = "no_access:app_sp.system_ai_gateway_usage.select"


def _obs(q, minute, seconds, conv, polls=1, statement_id=None, gateway=None):
    asked = T0 + timedelta(minutes=minute)
    handoff = None
    if statement_id:
        handoff = Handoff(status="matched", agent_id="000000000000000000000000000000a1",
                          agent_conversation_id="000000000000000000000000000000f1", sql="SELECT 1",
                          statement_id=statement_id)
    return Observation(
        run_id=RUN, question_id=q, repeat=1, identity=EVAL, conversation_id=conv, status="completed",
        asked_at=asked, completed_at=asked + timedelta(seconds=seconds), polls=polls,
        final_answer="**42**", citations=[Citation(kind="page", ref="p", label="P", url="https://workspace.example.com/x")],
        handoff=handoff, gateway=gateway,
    )


def q1(**kw):
    return _obs("q1", 0, 38, "000000000000000000000000000000c1", polls=2,
                statement_id="00000000-0000-4000-8000-0000000000d1", **kw)


def q2(**kw):
    return _obs("q2", 10, 20, "000000000000000000000000000000c2", **kw)


def q3(**kw):
    return _obs("q3", 20, 10, "000000000000000000000000000000c3", **kw)


def q4(**kw):
    return _obs("q4", 30, 10, "000000000000000000000000000000c4", **kw)


def tables(**kw):
    return FakeSystemTables.from_dir(FIXTURES, **kw)


def _ids(rows):
    return [r["request_id"] for r in rows]


def test_wi_m2_01_window_is_one_named_proposed_constant():
    assert DEFAULT_WINDOW_S == 30.0
    assert SERVICE_NAME == "system.ai.genie_one_mcp"


# --- AC-15: the audit turn ---------------------------------------------------


def test_wi_m2_01_audit_turn_is_the_create_response_row_with_the_conversation_id():
    (o1,) = fill_gateway([q1()], tables(), eval_identity=EVAL)
    turn = o1.gateway.audit_turn
    assert turn["request_id"] == "00000000-0000-4000-8000-000000000c01"
    assert turn["action_name"] == "createGenieChatResponse"
    assert turn["conversation_id"] == "000000000000000000000000000000c1"


def test_wi_m2_01_each_observation_gets_its_own_conversations_turn():
    o1, o2 = fill_gateway([q1(), q2()], tables(), eval_identity=EVAL)
    assert o1.gateway.audit_turn["request_id"] == "00000000-0000-4000-8000-000000000c01"
    assert o2.gateway.audit_turn["request_id"] == "00000000-0000-4000-8000-000000000c02"


def test_wi_m2_01_audit_turn_never_another_conversations_or_another_action():
    t = tables()
    t.audit = [dict(r, conversation_id="000000000000000000000000000000c9") if r["request_id"].endswith("c01") else r
               for r in t.audit]
    (o1,) = fill_gateway([q1()], t, eval_identity=EVAL)
    assert o1.gateway.audit_turn is None  # the getGenieChatConversation row for c1 isn't a turn
    assert o1.gateway.join_status == "pending"


def test_wi_m2_01_sql_audit_reads_only_create_response_turns_by_conversation_id():
    ex = RecordingExecutor({"system.access.audit": SqlResult([{"name": "conversation_id"}], [["c1"]])})
    since = datetime(2026, 11, 5, 9, 59, 30, tzinfo=timezone.utc)
    rows = SqlSystemTables(ex).audit_turns(["c1", "c2"], since=since)
    sql, params = ex.statements[0]
    assert "service_name = 'genieChat'" in sql and "action_name = 'createGenieChatResponse'" in sql
    assert "request_params['conversation_id'] IN (:id0, :id1)" in sql
    # The scan is bounded (event_date prunes it): a turn's audit event never comes before its ask.
    assert "event_date >= to_date(:since) AND event_time >= :since" in sql
    assert [(p.name, p.value) for p in params] == [("since", "2026-11-05T09:59:30.000000Z"), ("id0", "c1"), ("id1", "c2")]
    assert rows == [{"conversation_id": "c1"}]
    assert SqlSystemTables(ex).audit_turns([], since=since) == [] and len(ex.statements) == 1  # no IDs, no statement


def test_wi_m2_01_the_audit_join_reads_from_the_earliest_window_start():
    t = tables()
    (o1,) = fill_gateway([q1()], t, eval_identity=EVAL)
    assert o1.gateway.audit_turn is not None
    early = [dict(r, event_time="2020-01-01T00:00:00Z") for r in t.audit]  # before every window: not read
    (o2,) = fill_gateway([q1()], FakeSystemTables(audit=early, usage=t.usage, history=t.history), eval_identity=EVAL)
    assert o2.gateway.audit_turn is None and o2.gateway.join_status == "pending"


# --- AC-16: usage rows, marker first, then the window --------------------------


def test_wi_m2_01_usage_rows_by_user_agent_marker():
    (o1,) = fill_gateway([q1()], tables(), eval_identity=EVAL)
    # initialize, genie_ask (with a client suffix after the marker), two polls; never q10's or r=12's row.
    assert _ids(o1.gateway.usage_rows) == [f"00000000-0000-4000-8000-000000000b0{k}" for k in (1, 2, 3, 4)]
    assert o1.gateway.ambiguous is False


def test_wi_m2_01_marker_matches_whatever_the_package_version():
    t = tables()
    t.usage = [dict(r, user_agent=r["user_agent"].replace("0.1.0", "9.9.9")) for r in t.usage]
    (o1,) = fill_gateway([q1()], t, eval_identity=EVAL)
    assert len(o1.gateway.usage_rows) == 4


def test_wi_m2_01_window_fallback_attaches_only_the_eval_identitys_rows():
    (o2,) = fill_gateway([q2()], tables(), eval_identity=EVAL)
    assert _ids(o2.gateway.usage_rows) == ["00000000-0000-4000-8000-000000000b11", "00000000-0000-4000-8000-000000000b12"]
    assert all(r["requester"] == EVAL for r in o2.gateway.usage_rows)  # B13 is OTHER's, in the window
    assert o2.gateway.ambiguous is False


@pytest.mark.parametrize(
    "change",
    [
        {"requester": OTHER},
        {"service_name": "system.ai.another_mcp"},
        {"tool_name": "some_other_tool"},
        {"event_time": "2026-11-05T10:10:51.000Z"},  # 31 s after completed_at
        {"event_time": "2026-11-05T10:09:29.000Z"},  # 31 s before asked_at
        {"user_agent": "genie-one-eval/0.1.0 (run=00000000-0000-4000-8000-000000000a01; q=q20; r=1)"},
    ],
    ids=["identity", "service", "tool", "after-window", "before-window", "another-marker"],
)
def test_wi_m2_01_window_fallback_refuses_a_row_failing_any_condition(change):
    t = tables()
    t.usage = [dict(r, **change) if r["request_id"].endswith("b11") else r for r in t.usage]
    # q1 and q3 widen the read, so the reader returns the moved row and only the window refuses it.
    _, o2, _ = fill_gateway([q1(), q2(), q3()], t, eval_identity=EVAL)
    assert "00000000-0000-4000-8000-000000000b11" not in _ids(o2.gateway.usage_rows)
    assert "00000000-0000-4000-8000-000000000b12" in _ids(o2.gateway.usage_rows)


@pytest.mark.parametrize("event_time", ["2026-11-05T10:10:50.000Z", "2026-11-05T10:09:30.000Z"],
                         ids=["completed_at+30s", "asked_at-30s"])
def test_wi_m2_01_window_edges_are_inside(event_time):
    t = tables()
    t.usage = [dict(r, event_time=event_time) if r["request_id"].endswith("b11") else r for r in t.usage]
    # q1 and q3 widen the read, so the reader returns the moved row and only the window decides.
    _, o2, _ = fill_gateway([q1(), q2(), q3()], t, eval_identity=EVAL)
    assert "00000000-0000-4000-8000-000000000b11" in _ids(o2.gateway.usage_rows)


def _turn(conv, at, request_id):
    """An audit row the way ``SqlSystemTables.audit_turns`` returns it."""
    return {"event_time": (T0 + timedelta(seconds=at)).isoformat(), "service_name": "genieChat",
            "action_name": "createGenieChatResponse", "request_id": request_id,
            "user_agent": "genie-one-eval/0.1.0", "conversation_id": conv, "source": "MCP",
            "status_code": "200", "run_as": EVAL}


def _ask(q, at, seconds, conv):
    asked = T0 + timedelta(seconds=at)
    return Observation(
        run_id=RUN, question_id=q, repeat=1, identity=EVAL, conversation_id=conv, status="completed",
        asked_at=asked, completed_at=asked + timedelta(seconds=seconds), polls=1, final_answer="**42**",
        citations=[Citation(kind="page", ref="p", label="P", url="https://workspace.example.com/x")],
    )


def test_wi_m2_01_overlapping_windows_each_join_their_own_conversations_turn():
    # Two asks 5 s apart. The real reader returns every conversation's turns from one IN
    # query, and so does the fake, so only the conversation ID tells the turns apart: B's turn
    # (t=6 s) is earlier than A's own (t=19 s), and both are inside A's window [-30 s, +50 s].
    conv_a, conv_b = "000000000000000000000000000000ca", "000000000000000000000000000000cb"
    t = FakeSystemTables(audit=[_turn(conv_a, 19, "turn-a"), _turn(conv_b, 6, "turn-b")])
    a, b = fill_gateway([_ask("qa", 0, 20, conv_a), _ask("qb", 5, 20, conv_b)], t, eval_identity=EVAL)
    assert ("audit_turns", sorted([conv_a, conv_b])) in t.calls  # one read for both conversations
    assert (a.gateway.audit_turn["request_id"], a.gateway.audit_turn["conversation_id"]) == ("turn-a", conv_a)
    assert (b.gateway.audit_turn["request_id"], b.gateway.audit_turn["conversation_id"]) == ("turn-b", conv_b)


def test_wi_m2_01_marker_rows_win_over_window_rows():
    t = tables()
    # An unmarked row of the eval identity inside q1's window is not taken when marked rows exist.
    (b11,) = [r for r in t.usage if r["request_id"].endswith("b11")]
    t.usage.append(dict(b11, request_id="00000000-0000-4000-8000-000000000b31", event_time="2026-11-05T10:00:20.000Z"))
    (o1,) = fill_gateway([q1()], t, eval_identity=EVAL)
    assert "00000000-0000-4000-8000-000000000b31" not in _ids(o1.gateway.usage_rows)


def test_wi_m2_01_sql_usage_reads_the_service_and_the_window():
    ex = RecordingExecutor({"system.ai_gateway.usage": SqlResult([], [])})
    SqlSystemTables(ex).usage_rows(since=T0, until=T0 + timedelta(minutes=1))
    sql, params = ex.statements[0]
    assert "FROM system.ai_gateway.usage" in sql and "mcp_metadata.tool_name AS tool_name" in sql
    assert {p.name: (p.value, p.type) for p in params} == {
        "service_name": ("system.ai.genie_one_mcp", "STRING"),
        "since": ("2026-11-05T10:00:00.000000Z", "TIMESTAMP"),
        "until": ("2026-11-05T10:01:00.000000Z", "TIMESTAMP"),
    }


def test_wi_m2_01_one_usage_read_covers_every_window():
    t = tables()
    fill_gateway([q1(), q2(), q3()], t, eval_identity=EVAL)
    (call,) = [c for c in t.calls if c[0] == "usage_rows"]
    assert call[1] == T0 - timedelta(seconds=30) and call[2] == T0 + timedelta(minutes=20, seconds=40)


# --- AC-17: query history by the hand-off statement --------------------------


def test_wi_m2_01_query_history_by_handoff_statement_id():
    (o1,) = fill_gateway([q1()], tables(), eval_identity=EVAL)
    assert [r["statement_id"] for r in o1.gateway.query_history] == ["00000000-0000-4000-8000-0000000000d1"]


def test_wi_m2_01_no_query_history_row_attaches_nothing_and_raises_nothing():
    t = tables(history=[])
    (o1,) = fill_gateway([q1()], t, eval_identity=EVAL)
    assert o1.gateway.query_history == []
    assert o1.gateway.join_status == "pending"


def test_wi_m2_01_no_handoff_reads_no_query_history():
    t = tables()
    (o2,) = fill_gateway([q2()], t, eval_identity=EVAL)
    assert [c for c in t.calls if c[0] == "query_history"] == []
    assert o2.gateway.query_history == [] and o2.gateway.join_status == "joined"


# --- AC-18: pending, then filled on a re-run ----------------------------------


def test_wi_m2_01_no_rows_yet_is_pending_and_a_rerun_fills_only_gateway():
    first = fill_gateway([q1(), q4()], FakeSystemTables(), eval_identity=EVAL)
    assert [o.gateway.join_status for o in first] == ["pending", "pending"]
    assert first[0].gateway.usage_rows == [] and first[0].gateway.audit_turn is None
    again = fill_gateway(first, tables(), eval_identity=EVAL)
    assert again[0].gateway.join_status == "joined"
    assert again[0].gateway.audit_turn is not None and len(again[0].gateway.usage_rows) == 4
    assert again[1].gateway.join_status == "pending"  # q4's rows still lag
    # The join owns gateway and, from F-101, genie_one_tool_calls (null exactly while pending).
    joined = {"gateway", "genie_one_tool_calls"}
    for before, after in zip([q1(), q4()], again):
        assert after.model_dump(exclude=joined) == before.model_dump(exclude=joined)
    assert (again[0].genie_one_tool_calls, again[1].genie_one_tool_calls) == ([], None)


def test_wi_m2_01_a_joined_observation_is_joined_again_never_frozen():
    # Review r1 #5: rows keep landing, so a join is refreshed on every grade.
    joined = Gateway(join_status="joined", usage_rows=[{"request_id": "x"}])
    t = tables()
    (out,) = fill_gateway([q1(gateway=joined)], t, eval_identity=EVAL)
    assert t.calls and out.gateway != joined and out.gateway.join_status == "joined"
    assert {"x"} & {r["request_id"] for r in out.gateway.usage_rows} == set()  # rebuilt from the tables


def test_wi_m2_01_no_tables_leaves_every_observation_unchanged():
    obs = [q1(), q2()]
    assert fill_gateway(obs, None, eval_identity=EVAL) == obs


def test_wi_m2_01_order_is_kept():
    out = fill_gateway([q4(), q1(), q2()], tables(), eval_identity=EVAL)
    assert [o.question_id for o in out] == ["q4", "q1", "q2"]


# --- AC-19: unreadable usage, and the ambiguous window ------------------------


def test_wi_m2_01_unreadable_usage_is_not_evaluable_and_the_join_goes_on():
    out = fill_gateway([q1(), q2()], tables(denied={USAGE_TABLE}), eval_identity=EVAL)
    for o in out:
        assert o.gateway.join_status == "not_evaluable"
        assert o.gateway.reason == USAGE_NO_ACCESS
        assert o.gateway.usage_rows == []
    assert out[0].gateway.audit_turn is not None  # what could be read is still kept


def test_wi_m2_01_unreadable_usage_is_the_reason_whatever_else_is_unreadable():
    (o1,) = fill_gateway([q1()], tables(denied={USAGE_TABLE, AUDIT_TABLE, HISTORY_TABLE}), eval_identity=EVAL)
    assert o1.gateway.reason == USAGE_NO_ACCESS


@pytest.mark.parametrize("table", [AUDIT_TABLE, HISTORY_TABLE])
def test_wi_m2_01_other_unreadable_tables_carry_their_own_grant(table):
    (o1,) = fill_gateway([q1()], tables(denied={table}), eval_identity=EVAL)
    assert o1.gateway.join_status == "not_evaluable" and o1.gateway.reason == REASONS[table]


def test_wi_m2_01_unreadable_history_doesnt_touch_an_observation_without_a_handoff():
    (o2,) = fill_gateway([q2()], tables(denied={HISTORY_TABLE}), eval_identity=EVAL)
    assert o2.gateway.join_status == "joined"


def test_wi_m2_01_a_failed_read_is_pending_with_no_raw_text():
    (o1,) = fill_gateway([q1()], tables(failing={USAGE_TABLE}), eval_identity=EVAL)
    assert o1.gateway.join_status == "pending" and o1.gateway.reason is None
    assert "TimeoutError" not in o1.to_json()


def test_wi_m2_01_two_window_rows_for_one_call_are_both_kept_and_ambiguous():
    (o3,) = fill_gateway([q3()], tables(), eval_identity=EVAL)
    assert {"00000000-0000-4000-8000-000000000b21", "00000000-0000-4000-8000-000000000b22"} <= set(_ids(o3.gateway.usage_rows))
    assert o3.gateway.ambiguous is True


def test_wi_m2_01_one_window_row_per_call_is_not_ambiguous():
    t = tables()
    t.usage = [r for r in t.usage if not r["request_id"].endswith("b22")]
    (o3,) = fill_gateway([q3()], t, eval_identity=EVAL)
    assert o3.gateway.ambiguous is False


def test_wi_m2_01_a_window_row_that_fits_two_observations_is_ambiguous_for_both():
    twin = _obs("q2b", 10, 20, "000000000000000000000000000000c5")  # asked at the same time as q2
    out = fill_gateway([q2(), twin], tables(), eval_identity=EVAL)
    assert all(o.gateway.ambiguous for o in out)


def _reads_gateway(source: str) -> bool:
    """Only the MLflow judge transport import is not an observation read.

    Keep the source check (including strings) and also catch whitespace-split
    access and dictionary keys. No module, even the importer, is exempt.
    """
    transport = "mlflow.genai.judges.adapters.gateway_adapter"
    imports = 0
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Attribute) and node.attr.startswith("gateway"):
            return True
        if isinstance(node, ast.Constant) and node.value == "gateway":
            return True
        if (isinstance(node, ast.ImportFrom) and not node.level and node.module == transport
                and (ast.get_source_segment(source, node) or "").startswith(f"from {transport} import ")
                and all(a.name in {"GatewayAdapter", "InvokeOutput", "_build_request"} and not a.asname
                        for a in node.names)):
            imports += 1
    return source.count(".gateway") != imports


def test_wi_m2_01_no_score_reads_the_gateway():
    scorers = Path(genie_one_eval.__file__).parent / "scorers"
    readers = [p.name for p in scorers.rglob("*.py") if _reads_gateway(p.read_text())]
    assert readers == []


@pytest.mark.parametrize("read", [
    "obs.gateway", "obs . gateway", "(obs.\n gateway.join_status)", "obs.gateway_adapter",
    "obs['gateway']", "getattr(obs, 'gateway')", "from observations.gateway import data",
    "from mlflow.genai.judges.adapters.gateway_adapter import OTHER",
    "from mlflow.genai.judges.adapters.gateway_adapter import InvokeOutput as Other",
])
def test_wi_m2_01_judge_transport_import_does_not_exempt_evidence_reads(read):
    transport = "from mlflow.genai.judges.adapters.gateway_adapter import GatewayAdapter, InvokeOutput, _build_request"
    assert not _reads_gateway(transport)
    assert _reads_gateway(transport + "\n" + read)


# --- the SQL adapter: SDK and transport exceptions, converted (databricks-python-sdk-notes) ---


class RecordingExecutor:
    """Answers by the table a statement reads; records (sql, params)."""

    def __init__(self, answers: dict, raises: BaseException | None = None):
        self.answers, self.raises = answers, raises
        self.statements = []

    def execute(self, sql, params=()):
        self.statements.append((sql, list(params)))
        if self.raises is not None:
            raise self.raises
        for table, result in self.answers.items():
            if f"FROM {table} " in sql:
                return result
        raise AssertionError(sql)


def _sdk_executor(exc):
    def execute_statement(**_):
        raise exc

    w = SimpleNamespace(statement_execution=SimpleNamespace(execute_statement=execute_statement))
    return StatementExecutionExecutor(w, "wh", sleep=lambda s: None)


@pytest.mark.parametrize(
    "exc, denied",
    [
        (PermissionDenied("User eval@corp.example-mail.io lacks SELECT on system.ai_gateway.usage at dbc-1.cloud.databricks.com"), True),
        (PermissionError("permission denied"), True),
        (NotFound("TABLE_OR_VIEW_NOT_FOUND system.ai_gateway.usage"), True),
        (TimeoutError("read timed out from dbc-1.cloud.databricks.com"), False),
        (ConnectionError("reset by peer"), False),
    ],
    ids=["sdk-permission-denied", "builtin-permission", "sdk-not-found", "timeout", "connection"],
)
def test_wi_m2_01_sdk_exceptions_reach_the_stored_status_without_raw_text(exc, denied):
    out = fill_gateway([q1()], SqlSystemTables(_sdk_executor(exc)), eval_identity=EVAL)
    gw = out[0].gateway
    if denied:
        assert gw.join_status == "not_evaluable" and gw.reason == USAGE_NO_ACCESS
    else:
        assert gw.join_status == "pending" and gw.reason is None
    text = out[0].to_json()
    assert "example-mail" not in text and "databricks.com" not in text and "reset by peer" not in text


def test_wi_m2_01_warehouse_permission_failure_is_permission_error():
    ex = RecordingExecutor({}, raises=SqlError("[INSUFFICIENT_PERMISSIONS] Insufficient privileges: User does not have SELECT"))
    with pytest.raises(PermissionError) as info:
        SqlSystemTables(ex).usage_rows(since=T0, until=T0)
    assert str(info.value) == USAGE_TABLE


def test_wi_m2_01_other_warehouse_failure_is_oserror_with_no_raw_text():
    ex = RecordingExecutor({}, raises=SqlError("[PARSE_SYNTAX_ERROR] near secret_catalog"))
    with pytest.raises(OSError) as info:
        SqlSystemTables(ex).query_history(["s1"])
    assert not isinstance(info.value, PermissionError) and "secret_catalog" not in str(info.value)


def test_wi_m2_01_a_non_os_exception_from_a_reader_leaves_the_join_pending():
    class Broken(FakeSystemTables):
        def usage_rows(self, *, since, until):
            raise KeyError("tool_name")

    (o1,) = fill_gateway([q1()], Broken(), eval_identity=EVAL)
    assert o1.gateway.join_status == "pending"


def test_wi_m2_01_in_lists_are_chunked():
    ex = RecordingExecutor({"system.query.history": SqlResult([], [])})
    SqlSystemTables(ex).query_history([f"s{k:03d}" for k in range(450)])
    assert [len(p) for _, p in ex.statements] == [200, 200, 50]


# --- page_changed_at, the scorers lane's PageAudit -------------------------------------------


def test_wi_m2_01_page_changed_at_reads_the_latest_pages_change():
    ex = RecordingExecutor({"system.access.audit": SqlResult([{"name": "changed_at"}], [["2026-11-04T08:00:00.000Z"]])})
    when = SqlSystemTables(ex).page_changed_at("00000000-0000-4000-8000-000000000101")
    assert when == datetime(2026, 11, 4, 8, tzinfo=timezone.utc)
    sql, params = ex.statements[0]
    assert "service_name = 'pages'" in sql and "max(event_time)" in sql
    assert {p.value for p in params} >= {"updatePage", "deletePage", "createPageAssetLink", "00000000-0000-4000-8000-000000000101"}


def test_wi_m2_01_page_changed_at_none_when_no_event():
    ex = RecordingExecutor({"system.access.audit": SqlResult([{"name": "changed_at"}], [[None]])})
    assert SqlSystemTables(ex).page_changed_at("p") is None


def test_wi_m2_01_page_changed_at_unreadable_audit_is_permission_error():
    with pytest.raises(PermissionError):
        SqlSystemTables(_sdk_executor(PermissionDenied("no"))).page_changed_at("p")


# --- pilot finding 3: Page reads bounded, batched and kept ---------------------------------------

P1, P2 = "00000000-0000-4000-8000-000000000101", "00000000-0000-4000-8000-000000000102"
PAGE_COLUMNS = ["event_time", "action_name", "author", "p_request", "p_page", "p_link", "p_response"]


def _events(*rows):
    return SqlResult([{"name": c} for c in PAGE_COLUMNS], [list(r) for r in rows])


class SequenceExecutor:
    """Answers each statement with the next of ``results`` (an exception is raised); records (sql, params)."""

    def __init__(self, *results):
        self.results, self.statements = list(results), []

    def execute(self, sql, params=()):
        self.statements.append((sql, list(params)))
        assert self.results, f"a read beyond the expected ones: {sql[:60]}"
        result = self.results.pop(0)
        if isinstance(result, BaseException):
            raise result
        return result


def test_wi_m2_01_every_page_read_is_bounded_to_the_audit_retention():
    from genie_one_eval.tracing import gateway_join

    bound = "event_date >= date_sub(current_date(), 365)"
    assert gateway_join.AUDIT_RETENTION_DAYS == 365
    for name in ("_PAGE_SQL", "_PAGE_AUTHOR_SQL", "_PAGES_SQL"):
        assert bound in getattr(gateway_join, name), name


def test_wi_m2_01_one_prefetch_answers_both_lookups_for_every_page_by_the_per_page_rules():
    ex = SequenceExecutor(_events(
        ["2026-11-01T08:00:00Z", "createPage", "first@example.com", None, None, None, P1],
        ["2026-11-02T08:00:00Z", "updatePage", "editor@example.com", None, P1, None, None],
        ["2026-11-02T12:00:00Z", "deletePage", "deleter@example.com", P1, None, None, None],
        ["2026-11-03T08:00:00Z", "createPageAssetLink", "linker@example.com", None, None, P1, None],
        ["2026-11-01T09:00:00Z", "createPage", "a@example.com", None, None, None, P2],
        ["2026-11-01T09:00:00Z", "updatePage", "b@example.com", P2, None, None, None],
    ))
    tables = SqlSystemTables(ex)
    tables.prefetch_pages([P1, P2, P1])
    assert len(ex.statements) == 1
    sql, params = ex.statements[0]
    assert "service_name = 'pages'" in sql and "status_code = 200" in sql
    assert {p.value for p in params} == {"updatePage", "deletePage", "createPageAssetLink", "deletePageAssetLink",
                                         "createPage", P1, P2}
    # A delete or a link changes the Page but names no author; createPage names its Page only in the response.
    assert tables.page_changed_at(P1) == datetime(2026, 11, 3, 8, tzinfo=timezone.utc)
    assert tables.page_author(P1) == "editor@example.com"
    assert tables.page_changed_at(P2) == datetime(2026, 11, 1, 9, tzinfo=timezone.utc)
    assert tables.page_author(P2) is None  # two users on the latest event
    assert len(ex.statements) == 1


def test_wi_m2_01_a_prefetched_page_with_no_event_has_no_time_and_no_author():
    ex = SequenceExecutor(_events())
    tables = SqlSystemTables(ex)
    tables.prefetch_pages([P1])
    assert tables.page_changed_at(P1) is None and tables.page_author(P1) is None and len(ex.statements) == 1


def test_wi_m2_01_a_prefetch_chunks_its_in_lists_and_skips_pages_already_read():
    ex = SequenceExecutor(_events(), _events(), _events(), _events())
    tables = SqlSystemTables(ex)
    ids = [f"page-{k:03d}" for k in range(450)]
    tables.prefetch_pages(ids)
    assert [len([p for p in params if p.name.startswith("id")]) for _, params in ex.statements] == [200, 200, 50]
    tables.prefetch_pages(ids)
    assert len(ex.statements) == 3


def test_wi_m2_01_a_refused_prefetch_is_kept_as_each_pages_refusal():
    ex = SequenceExecutor(SqlError("[INSUFFICIENT_PERMISSIONS] User does not have SELECT on system.access.audit"))
    tables = SqlSystemTables(ex)
    tables.prefetch_pages([P1, P2])
    for lookup in (tables.page_changed_at, tables.page_author):
        with pytest.raises(PermissionError):
            lookup(P2)
    assert len(ex.statements) == 1


def test_wi_m2_01_a_failed_prefetch_keeps_nothing_so_each_lookup_reads_its_own():
    later = SqlResult([{"name": "changed_at"}], [["2026-11-04T08:00:00.000Z"]])
    ex = SequenceExecutor(SqlError("[PARSE_SYNTAX_ERROR] near x"), later)
    tables = SqlSystemTables(ex)
    tables.prefetch_pages([P1])
    assert tables.page_changed_at(P1) == datetime(2026, 11, 4, 8, tzinfo=timezone.utc)
    assert len(ex.statements) == 2 and "max(event_time)" in ex.statements[1][0]


def test_wi_m2_01_a_failed_prefetch_is_logged_with_the_page_count_only(caplog):  # pilot finding 3
    ex = SequenceExecutor(SqlError("[PARSE_SYNTAX_ERROR] near secret_catalog"))
    tables = SqlSystemTables(ex)
    with caplog.at_level("WARNING", logger="genie_one_eval.tracing.gateway_join"):
        tables.prefetch_pages(["secret-page-1", "secret-page-2", "secret-page-1"])
    records = [r for r in caplog.records if r.name == "genie_one_eval.tracing.gateway_join"]
    assert len(records) == 1
    record = records[0]
    assert record.levelname == "WARNING" and "2 Pages" in record.getMessage()
    assert "secret" not in record.getMessage() and record.exc_info is None


def test_wi_m2_01_a_refused_prefetch_logs_nothing(caplog):  # the count-only log's control
    ex = SequenceExecutor(SqlError("[INSUFFICIENT_PERMISSIONS] User does not have SELECT on system.access.audit"))
    with caplog.at_level("WARNING", logger="genie_one_eval.tracing.gateway_join"):
        SqlSystemTables(ex).prefetch_pages([P1])
    assert not [r for r in caplog.records if r.name == "genie_one_eval.tracing.gateway_join"]


def test_wi_m2_01_each_page_lookup_reads_once_and_keeps_its_error():
    ex = SequenceExecutor(SqlResult([{"name": "changed_at"}], [["2026-11-04T08:00:00.000Z"]]),
                          SqlError("[PARSE_SYNTAX_ERROR] near secret_catalog"))
    tables = SqlSystemTables(ex)
    assert tables.page_changed_at(P1) == tables.page_changed_at(P1) == datetime(2026, 11, 4, 8, tzinfo=timezone.utc)
    for _ in range(2):
        with pytest.raises(OSError) as info:
            tables.page_author(P1)
        assert not isinstance(info.value, PermissionError) and "secret_catalog" not in str(info.value)
    assert len(ex.statements) == 2


def test_wi_m2_01_fixtures_are_the_shapes_the_adapter_selects():
    for name, sql_name in (("usage.json", "_USAGE_SQL"), ("audit.json", "_AUDIT_SQL"), ("query_history.json", "_HISTORY_SQL")):
        from genie_one_eval.tracing import gateway_join

        sql = getattr(gateway_join, sql_name)
        selected = sql.split(" FROM ")[0].removeprefix("SELECT ")
        columns = [c.strip().split(" AS ")[-1] for c in selected.split(", ")]
        for row in json.loads((FIXTURES / name).read_text())["rows"]:
            assert list(row) == columns, name
