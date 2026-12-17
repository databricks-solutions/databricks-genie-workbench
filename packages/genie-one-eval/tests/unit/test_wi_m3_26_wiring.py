"""The trace table reaches the grade's join only when the run names it (services_from_workspace's
``trace_table``); unset, the join is off and the observations are unchanged. The join itself is test_wi_m3_26_unified_trace."""

from datetime import UTC, datetime
from types import SimpleNamespace

from genie_one_eval import pipeline
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.run import RunConfig
from genie_one_eval.tracing.unified_trace import UnifiedTrace, fill_trace

TABLE = "synthetic_catalog.synthetic_schema.unified_trace"


def _config() -> RunConfig:
    return RunConfig(question_set_ref="/Volumes/synthetic_catalog/synthetic_schema/question_sets/s.yaml",
                     catalog="synthetic_catalog", schema="synthetic_schema", warehouse_id="warehouse-1")


def _services(trace_table=None):
    ws = SimpleNamespace(current_user=SimpleNamespace(me=lambda: SimpleNamespace(user_name="app-sp")))
    target = SimpleNamespace(name="stub")
    return pipeline.services_from_workspace(ws, _config(), target=target, trace_table=trace_table)


def test_wi_m3_26_unset_the_trace_reader_is_off():
    assert _services().trace_reader is None
    assert _services(trace_table=None).trace_reader is None


def test_wi_m3_26_a_named_table_is_read_through_the_apps_statement_executor():
    s = _services(trace_table=TABLE)
    assert isinstance(s.trace_reader, UnifiedTrace)
    assert s.trace_reader.table_name == TABLE
    assert s.trace_reader.executor is s.store.executor  # the same guarded, counted executor the system tables use


def test_wi_m3_26_the_grade_join_is_off_without_a_reader_and_leaves_observations_alone():
    obs = Observation(run_id="r", question_id="q", repeat=1, identity="app", status="completed",
                      asked_at=datetime(2026, 12, 6, tzinfo=UTC), polls=1, conversation_id="00000000000000000000000000000071")
    assert fill_trace([obs], None, eval_identity="eval-sp") == [obs]
