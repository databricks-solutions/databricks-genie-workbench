"""TT-1 ("We should have clear instructions in setup grants on what permissions are needed for
trace table, and system table"; api 1.191): Setup's rows say the trace table is the primary source of Genie One's turn,
tool calls, SQL attempts and hand-offs, and the system tables are its fallback, each with what it needs and what is
lost without it. Synthetic settings only."""

from __future__ import annotations

from backend.services import genie_one_eval_grants as grants
from backend.services.genie_one_eval_grants import EvalSettings

OFF = EvalSettings(enabled=True, group="", catalog="syn_catalog", schema="syn_schema", job_id=None, warehouse_id=None)
ON = EvalSettings(enabled=True, group="", catalog="syn_catalog", schema="syn_schema", job_id=None, warehouse_id=None,
                  trace_table="syn_catalog.genie_one_eval.g1e_genie_one_trace")


def _spec(grant_id: str):
    [spec] = [s for s in grants.GRANTS if s.id == grant_id]
    return spec


def test_tt1_the_trace_table_row_says_it_is_the_primary_source_and_what_the_fallback_is():
    spec = _spec(grants.TRACE_TABLE_GRANT)
    need = " ".join(spec.needed_for)
    assert "primary" in need and "system tables" in need
    unset = spec.grant_sql(OFF, "app-sp")
    assert "G1E_TRACE_TABLE" not in unset and "filtered view" in unset  # (api 1.197): the words name no variable
    assert "system tables" in unset  # what is used until it is set
    assert "GRANT SELECT ON VIEW" in spec.grant_sql(ON, "app-sp") or "GRANT SELECT ON" in spec.grant_sql(ON, "app-sp")


def test_tt1_each_system_row_says_it_is_the_fallback_and_what_it_gives():
    audit = " ".join(_spec("app_sp.system_access_audit.select").needed_for)
    usage = " ".join(_spec("app_sp.system_ai_gateway_usage.select").needed_for)
    history = " ".join(_spec("app_sp.system_query_history.select").needed_for)
    assert "fallback" in audit and "tool calls" in audit and "trace table" in audit
    assert "fallback" in usage and "trace table" in usage
    assert "hand-off" in history
    for grant_id in ("app_sp.system_access_audit.select", "app_sp.system_ai_gateway_usage.select",
                     "app_sp.system_query_history.select"):
        sql = _spec(grant_id).grant_sql(OFF, "app-sp")
        assert "GRANT USE SCHEMA ON SCHEMA system." in sql and "GRANT SELECT ON TABLE system." in sql
        assert _spec(grant_id).required is False  # optional: nothing is blocked without it


def test_tt1_a_live_answers_tool_with_no_server_is_valid_api_and_model():
    """api 1.191: a call the trace established from a turn's own tool span names no server."""
    from backend.models import LiveAnswerTool
    from backend.tests._g1e_fakes import contract, validate_against

    body = LiveAnswerTool(service=None, tool="genie_get_query_result").model_dump()
    validate_against(contract("api/openapi.yaml"), "LiveAnswerTool", body)
    assert body == {"service": None, "tool": "genie_get_query_result"}


def test_tt1_the_words_name_no_workspace_value():
    for grant_id in (grants.TRACE_TABLE_GRANT, "app_sp.system_access_audit.select",
                     "app_sp.system_ai_gateway_usage.select", "app_sp.system_query_history.select"):
        text = " ".join(_spec(grant_id).needed_for)
        assert "syn_catalog" not in text
