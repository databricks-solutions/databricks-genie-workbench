"""The store's SQL connector transport (genie_one_eval_sql_connector) gives exactly the REST path's rows, refuses what it
can't render, and sends a statement over REST on any transport failure; a statement the warehouse refused raises as it
would over REST. Synthetic data only; no workspace is called."""

from __future__ import annotations

import threading
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest

sql_exc = pytest.importorskip("databricks.sql.exc", reason="databricks-sql-connector isn't installed")

from backend.services import genie_one_eval_sql_connector as connector  # noqa: E402
from backend.services import genie_one_eval_store as store  # noqa: E402
from backend.services.genie_one_eval_settings import EvalSettings  # noqa: E402

SETTINGS = EvalSettings(enabled=True, group="", catalog="c", schema="s", job_id=None, warehouse_id="w")
READ = "SELECT run_id, repeats FROM `c`.`s`.runs WHERE run_id = :run_id"


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    monkeypatch.delenv(connector.TRANSPORT_ENV, raising=False)
    connector.reset()
    yield
    connector.reset()


class Cursor:
    def __init__(self, conn):
        self.conn, self.description = conn, None
        self._rows: list = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, parameters=None):
        self.conn.executed.append((sql, parameters))
        if self.conn.raise_on_execute is not None:
            raise self.conn.raise_on_execute
        self.description, self._rows = self.conn.result

    def fetchall(self):
        return self._rows


class Conn:
    def __init__(self, result=None):
        self.result = result or ([("run_id", "string"), ("repeats", "int")], [("r1", 3)])
        self.executed: list = []
        self.raise_on_execute: Exception | None = None
        self.closed = False

    def cursor(self):
        return Cursor(self)

    def close(self):
        self.closed = True


class Opener:
    """connector._connect's stand-in: hands out Conns and counts them."""

    def __init__(self, make=Conn):
        self.make, self.opened = make, []

    def __call__(self, ws, host, warehouse_id):
        conn = self.make()
        self.opened.append(conn)
        return conn


def _ws():
    return SimpleNamespace(config=SimpleNamespace(host="https://example.cloud.databricks.com",
                                                  authenticate=lambda: {"Authorization": "Bearer x"}))


@pytest.fixture
def opener(monkeypatch):
    o = Opener()
    monkeypatch.setattr(connector, "_connect", o)
    return o


def _select(sql=READ, params=None):
    return connector.select_rows(_ws(), "w", sql, {"run_id": "r1"} if params is None else params, store.StatementError)


# --- rows as the REST path gives them ---------------------------------------------------------------------------------

def test_render_types_only_what_rest_types_and_keeps_the_rest_as_rest_text():
    description = [("i", "bigint"), ("s", "smallint"), ("d", "decimal"), ("f", "double"), ("b", "boolean"),
                   ("digits", "string"), ("ts", "timestamp"), ("dt", "date"), ("n", "string")]
    rows = [(7, 3, Decimal("1.50"), 2.5, True, "75761569",
             datetime(2026, 12, 22, 10, 11, 12, 345000, tzinfo=UTC), date(2026, 12, 22), None)]
    assert connector.render(description, rows) == [{
        "i": 7, "s": 3, "d": 1.5, "f": 2.5, "b": True,
        "digits": "75761569",  # a STRING column's all-digit value stays text, as REST gives it
        "ts": "2026-12-22T10:11:12.345Z", "dt": "2026-12-22", "n": None}]


@pytest.mark.parametrize("micro,text", [
    # What the REST API gave for the same TIMESTAMP literals on the dev warehouse (2026-12-22).
    (0, "00.000Z"), (100000, "00.100Z"), (120000, "00.120Z"), (123456, "00.123Z"),
    (1, "00.000Z"), (999999, "00.999Z"), (500, "00.000Z"),
])
def test_rest_timestamp_has_three_fraction_digits_truncated_as_rest_gives_them(micro, text):
    assert connector.rest_timestamp(datetime(2026, 1, 1, 0, 0, 0, micro, tzinfo=UTC)) == f"2026-01-01T00:00:{text}"


def test_rest_timestamp_is_utc_with_z():
    east = timezone(timedelta(hours=5))
    assert connector.rest_timestamp(datetime(2026, 12, 22, 15, 0, 0, tzinfo=east)) == "2026-12-22T10:00:00.000Z"
    assert store.as_datetime(connector.rest_timestamp(datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC))) == \
        datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)


@pytest.mark.parametrize("description,rows", [
    ([("a", "array")], [([1, 2],)]),  # a complex type: REST's JSON text isn't reproduced here
    ([("m", "map")], [({"k": 1},)]),
    ([("s", "string")], [(5,)]),  # a value that isn't the column's type
    ([("t", "timestamp")], [("2026-12-22",)]),
])
def test_what_has_no_exact_rest_rendering_goes_over_rest(opener, description, rows):
    opener.make = lambda: Conn((description, rows))
    assert _select() is None


def test_parameters_are_typed_as_the_rest_path_types_them():
    from databricks.sql.parameters import BigIntegerParameter, BooleanParameter, StringParameter, TimestampParameter

    moment = datetime(2026, 12, 22, tzinfo=UTC)
    typed = connector.typed_parameters({"b": True, "i": 5, "t": moment, "s": "x", "f": 1.5})
    assert [type(p) for p in typed] == [BooleanParameter, BigIntegerParameter, TimestampParameter, StringParameter,
                                        StringParameter]
    assert typed[4].value == "1.5"  # REST sends anything else as its str(), typed STRING
    assert connector.typed_parameters(None) is None and connector.typed_parameters({}) is None


def test_a_null_parameter_goes_over_rest(opener):
    """The connector's StringParameter(None) would send the text 'None'."""
    assert _select(params={"run_id": None}) is None
    assert opener.opened == []


# --- what runs where --------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("sql,wanted", [
    (READ, True),
    ("  select 1", True),
    ("INSERT INTO `c`.`s`.runs VALUES (1)", False),
    ("MERGE INTO `c`.`s`.runs USING x ON true WHEN MATCHED THEN DELETE", False),
    ("DESCRIBE TABLE `c`.`s`.runs", False),
    (f"{store.SCHEMA_CHECK_SELECT} FROM `c`.information_schema.columns", False),
])
def test_only_plain_reads_use_the_connector(sql, wanted):
    assert connector.wanted(sql, store._REST_ONLY_PREFIXES) is wanted


def test_rest_setting_turns_the_connector_off(monkeypatch):
    monkeypatch.setenv(connector.TRANSPORT_ENV, "rest")
    assert connector.wanted(READ, store._REST_ONLY_PREFIXES) is False


def test_a_client_that_isnt_a_configured_sdk_client_reads_over_rest(opener):
    assert connector.select_rows(SimpleNamespace(statement_execution=object()), "w", READ, {}, store.StatementError) is None
    assert opener.opened == []


# --- sessions and failures --------------------------------------------------------------------------------------------

def test_a_read_answers_rows_and_its_session_is_reused(opener):
    assert _select() == [{"run_id": "r1", "repeats": 3}]
    assert _select() == [{"run_id": "r1", "repeats": 3}]
    assert len(opener.opened) == 1
    (sql, params), _ = opener.opened[0].executed
    assert sql == READ and [p.name for p in params] == ["run_id"]


def test_a_refused_statement_raises_as_rest_would_and_keeps_its_session(opener):
    _select()
    opener.opened[0].raise_on_execute = sql_exc.ServerOperationError("[TABLE_OR_VIEW_NOT_FOUND] runs")
    with pytest.raises(store.StatementError) as raised:
        _select()
    assert store._table_missing(raised.value)  # the callers' match on the error class still holds
    assert not opener.opened[0].closed
    opener.opened[0].raise_on_execute = None
    _select()
    assert len(opener.opened) == 1


@pytest.mark.parametrize("failure", [
    sql_exc.RequestError("connection reset"),
    sql_exc.OperationalError("socket closed"),
    sql_exc.ServerOperationError("Invalid SessionHandle: the session has expired"),
])
def test_a_transport_failure_drops_the_session_and_goes_over_rest(opener, caplog, failure):
    _select()
    opener.opened[0].raise_on_execute = failure
    assert _select() is None
    assert opener.opened[0].closed
    assert "reading over REST" in caplog.text and "SELECT" not in caplog.text  # never the statement's text
    assert _select() == [{"run_id": "r1", "repeats": 3}]  # a new session
    assert len(opener.opened) == 2


def test_a_session_that_wont_open_goes_over_rest(monkeypatch):
    def refuse(ws, host, warehouse_id):
        raise sql_exc.RequestError("warehouse unreachable")

    monkeypatch.setattr(connector, "_connect", refuse)
    assert _select() is None


def test_a_session_idle_too_long_is_reopened(opener, monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr(connector, "_now", lambda: clock[0])
    _select()
    clock[0] += connector.IDLE_MAX_S + 1
    _select()
    assert len(opener.opened) == 2 and opener.opened[0].closed


def test_a_pool_that_stays_full_sends_the_statement_over_rest(opener, monkeypatch):
    monkeypatch.setattr(connector, "POOL_SIZE", 1)
    monkeypatch.setattr(connector, "CHECKOUT_WAIT_S", 0.05)
    release = threading.Event()

    class Held(Conn):
        def cursor(self):
            release.wait(5)
            return super().cursor()

    opener.make = Held
    first: list = []
    worker = threading.Thread(target=lambda: first.append(_select()))
    worker.start()
    try:
        while not opener.opened:
            pass
        assert _select() is None  # the one session is busy
    finally:
        release.set()
        worker.join(5)
    assert first == [[{"run_id": "r1", "repeats": 3}]]


# --- the store's seam -------------------------------------------------------------------------------------------------

class Rest:
    """The SDK's statement_execution for store._execute_rest, counting its statements."""

    def __init__(self):
        self.statements: list[str] = []

    def execute_statement(self, statement, **kwargs):
        self.statements.append(statement)
        column = SimpleNamespace(name="via", type_name=SimpleNamespace(value="STRING"))
        return SimpleNamespace(
            status=SimpleNamespace(state=SimpleNamespace(value="SUCCEEDED")), statement_id="s1",
            manifest=SimpleNamespace(schema=SimpleNamespace(columns=[column])),
            result=SimpleNamespace(data_array=[["rest"]], next_chunk_index=None))


@pytest.fixture
def sp(monkeypatch):
    client = _ws()
    client.statement_execution = Rest()
    calls = []
    monkeypatch.setattr(store, "get_service_principal_client", lambda: calls.append(1) or client)
    client.sp_calls = calls
    return client


def test_store_reads_over_the_connector_with_one_client_lookup(sp, opener):
    assert store.execute(SETTINGS, READ, {"run_id": "r1"}) == [{"run_id": "r1", "repeats": 3}]
    assert sp.statement_execution.statements == []
    assert len(sp.sp_calls) == 1


def test_store_writes_go_over_rest(sp, opener):
    store.execute(SETTINGS, "INSERT INTO `c`.`s`.runs (run_id) VALUES (:run_id)", {"run_id": "r1"})
    assert opener.opened == [] and len(sp.statement_execution.statements) == 1


def test_store_reads_over_rest_when_the_connector_cant(sp, opener):
    opener.make = lambda: Conn(([("a", "array")], [([1],)]))
    assert store.execute(SETTINGS, READ, {"run_id": "r1"}) == [{"via": "rest"}]


def test_a_statement_the_connector_cant_render_goes_straight_to_rest_after_the_first_time(sp, opener):
    opener.make = lambda: Conn(([("a", "struct")], [({"k": 1},)]))
    assert store.execute(SETTINGS, READ, {"run_id": "r1"}) == [{"via": "rest"}]
    assert store.execute(SETTINGS, READ, {"run_id": "r2"}) == [{"via": "rest"}]
    assert [len(conn.executed) for conn in opener.opened] == [1]  # the second read never tried the connector
    assert len(sp.statement_execution.statements) == 2
    connector.reset()
    assert store.execute(SETTINGS, READ, {"run_id": "r3"}) == [{"via": "rest"}]
    assert sum(len(conn.executed) for conn in opener.opened) == 2  # reset forgets it


def test_store_reads_over_rest_with_the_rest_setting(sp, opener, monkeypatch):
    monkeypatch.setenv(connector.TRANSPORT_ENV, "rest")
    assert store.execute(SETTINGS, READ, {"run_id": "r1"}) == [{"via": "rest"}]
    assert opener.opened == []


def test_a_connector_read_is_one_server_timing_span(sp, opener):
    spans, token = store.record_statements()
    try:
        store.execute(SETTINGS, READ, {"run_id": "r1"})
    finally:
        store.stop_recording(token)
    assert [table for _, _, table in spans] == ["runs"]


def test_the_connectors_per_request_info_lines_are_quieted_but_a_set_level_stays(monkeypatch):
    import logging
    connector_logger = logging.getLogger("databricks.sql")
    monkeypatch.setattr(connector_logger, "level", logging.NOTSET)
    connector._quiet_connector_logs()
    assert connector_logger.level == logging.WARNING
    connector_logger.setLevel(logging.DEBUG)  # someone debugging on purpose
    connector._quiet_connector_logs()
    assert connector_logger.level == logging.DEBUG


def test_the_first_pool_registers_closing_every_session_at_exit(monkeypatch, opener):
    registered = []
    monkeypatch.setattr(connector, "_close_at_exit", False)
    monkeypatch.setattr(connector.atexit, "register", registered.append)
    assert _select() == [{"run_id": "r1", "repeats": 3}]
    assert _select() == [{"run_id": "r1", "repeats": 3}]
    assert registered == [connector.reset]  # once, however many pools and reads
