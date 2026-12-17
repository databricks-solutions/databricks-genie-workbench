"""L2c (the human's trace decision; uc 1.78, runs.config_json.preflight.trace_arrival): the grade that reads the trace view
records what its read saw, so Setup's trace row reads the newest run's record and never scans the view itself.

The record is {table, observed_at, turn_seen}: observed_at the newest span of the engine's asks the read returned (the
gateway MCP spans, service system.ai.genie_one_mcp), turn_seen whether a Genie One turn span was among the spans read.
Synthetic data only; every span is built here."""

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from genie_one_eval import pipeline
from genie_one_eval.tracing import unified_trace as ut

TABLE = "synthetic_catalog.synthetic_schema.unified_trace"
GATEWAY = ut.GATEWAY_SERVICE
ENGINE_TURN = "invoke_agent GenieOne"


def _span(**overrides) -> ut.Span:
    fields = dict(service="data-rooms", trace_id="t1", span_id="s1", is_root=False, name="execute_tool execute_sql_query",
                  is_server=False, status="ok", start=datetime(2026, 12, 10, 9, 0, tzinfo=UTC), end=None,
                  conversation_id="conv-1", response_id=None, genie_status=None, channel=None, error_code=None,
                  citations=None, requester=None, tool=None, arguments=None, http_status=None, truncated=False,
                  tool_source=None, uc_service_type=None, connection_type=None, gateway_conversation_id=None)
    fields.update(overrides)
    return ut.Span(**fields)


def _at(hour: int, minute: int = 0) -> datetime:
    return datetime(2026, 12, 10, hour, minute, tzinfo=UTC)


def test_the_newest_engine_ask_span_is_observed_at_and_the_record_names_the_table():
    spans = [_span(service=GATEWAY, name="tools/call genie_ask", span_id="g1", start=_at(10)),
             _span(service=GATEWAY, name="tools/call genie_poll_response", span_id="g2", start=_at(11, 30))]
    assert ut.arrival_record(spans, TABLE) == {"table": TABLE, "observed_at": "2026-12-10T11:30:00+00:00", "turn_seen": False}


def test_a_genie_one_turn_among_the_spans_read_sets_turn_seen():
    spans = [_span(service=GATEWAY, name="tools/call genie_ask", start=_at(10)),
             _span(service="Genie One", name=ENGINE_TURN, is_root=True, span_id="turn", start=_at(10, 1))]
    record = ut.arrival_record(spans, TABLE)
    assert record["turn_seen"] is True and record["observed_at"] == "2026-12-10T10:00:00+00:00"


def test_spans_of_other_services_are_not_engine_asks():
    spans = [_span(service="data-rooms", start=_at(12))]
    assert ut.arrival_record(spans, TABLE) == {"table": TABLE, "observed_at": None, "turn_seen": False}


def test_nothing_read_is_no_span_and_no_turn():
    assert ut.arrival_record([], TABLE) == {"table": TABLE, "observed_at": None, "turn_seen": False}


def test_a_span_without_a_start_time_never_sets_observed_at():
    spans = [_span(service=GATEWAY, start=None)]
    assert ut.arrival_record(spans, TABLE)["observed_at"] is None


def test_seen_spans_keeps_what_its_last_read_returned_and_passes_a_failure_through():
    reader = ut.FakeUnifiedTrace([_span(service=GATEWAY, start=_at(9))])
    seen = ut.SeenSpans(reader)
    assert seen.last is None
    got = seen.spans(["conv-1"], since=_at(0))
    assert seen.last == got and len(got) == 1
    failing = ut.SeenSpans(ut.FakeUnifiedTrace(failing=True))
    with pytest.raises(OSError):
        failing.spans(["conv-1"], since=_at(0))
    assert failing.last is None


class _Store:
    """The two run-row calls the grade's writer makes, in memory."""

    def __init__(self, config: str = "{}"):
        self.config = config
        self.writes = 0

    def get_run(self, run_id):
        return {"run_id": run_id, "config_json": self.config}

    def update_run(self, run_id, **fields):
        self.config = fields["config_json"]
        self.writes += 1


def _services(store: _Store) -> SimpleNamespace:
    return SimpleNamespace(store=store, trace_table=TABLE)


def test_the_grade_writes_what_its_read_saw_beside_the_other_preflight_records():
    import json

    store = _Store(json.dumps({"preflight": {"trace_table": TABLE, "handoff_access": []}}))
    seen = ut.SeenSpans(ut.FakeUnifiedTrace([_span(service=GATEWAY, start=_at(11))]))
    seen.spans(["conv-1"], since=_at(0))
    pipeline._record_trace_arrival("run-1", seen, _services(store))
    recorded = json.loads(store.config)["preflight"]
    assert recorded["trace_arrival"] == {"table": TABLE, "observed_at": "2026-12-10T11:00:00+00:00", "turn_seen": False}
    assert recorded["trace_table"] == TABLE and recorded["handoff_access"] == []


def test_the_grade_writes_nothing_when_its_read_never_answered_and_no_twice_for_the_same_record():
    import json

    store = _Store()
    pipeline._record_trace_arrival("run-1", ut.SeenSpans(ut.FakeUnifiedTrace()), _services(store))
    assert store.writes == 0, "no read answered: nothing recorded (the row keeps the run before it)"
    seen = ut.SeenSpans(ut.FakeUnifiedTrace([_span(service=GATEWAY, start=_at(11))]))
    seen.spans(["conv-1"], since=_at(0))
    pipeline._record_trace_arrival("run-1", seen, _services(store))
    pipeline._record_trace_arrival("run-1", seen, _services(store))
    assert store.writes == 1 and "trace_arrival" in json.loads(store.config)["preflight"]


def test_the_grade_writes_nothing_when_the_trace_table_is_off():
    store = _Store()
    seen = ut.SeenSpans(ut.FakeUnifiedTrace([_span(service=GATEWAY, start=_at(11))]))
    seen.spans(["conv-1"], since=_at(0))
    pipeline._record_trace_arrival("run-1", seen, SimpleNamespace(store=store, trace_table=None))
    assert store.writes == 0
