"""Reference-data access, the EXPLAIN preflight in prepare and reason
reference_no_access (uc/genie_one_eval.yaml@1.4 runs.config_json).

Synthetic errors in the shape of Databricks SQL error classes; no recorded run is read.
"""

import json

import pytest
import yaml

from genie_one_eval import run_eval
from genie_one_eval.pipeline import run_phase, services_from_workspace
from genie_one_eval.scorers.reference import is_no_access, no_access_object
from genie_one_eval.store.guard import OutsideSchemaError, SchemaGuard
from genie_one_eval.store.fake import FakeSqlEngine
from genie_one_eval.store.sql import SqlError, SqlResult
from genie_one_eval.targets.fake import FakeGenieOneTarget

from .fake_workspace import FakeWorkspaceClient
from .helpers import load_fixture
from .test_wi_m1_08_job_phases import Q01_SQL, QS_PATH, RUN_1, _config, _start, _target, _workspace

NO_SELECT = "[INSUFFICIENT_PERMISSIONS] Insufficient privileges: User does not have SELECT on Table 'main.fin.revenue'. SQLSTATE: 42501"
NOT_FOUND_PLAN = "Error occurred during query planning: [TABLE_OR_VIEW_NOT_FOUND] The table or view `main`.`fin`.`gone` cannot be found."
SQLS = {
    "q-denied": "SELECT sum(v) FROM main.fin.revenue",
    "q-ok": "SELECT count(*) FROM main.fin.orders",
    "q-gone": "SELECT v FROM main.fin.gone",
    "q-broken": "SELECT v FROM main.fin.orders WHERE",
    "q-denied-again": "SELECT sum(v) FROM main.fin.revenue",
}


def _workspace_with_references():
    w = FakeWorkspaceClient()
    doc = {"schema_version": 1, "scope": "demo", "kind": "target",
           "questions": [{"id": q, "question": f"Question {q}?", "reference_sql": sql} for q, sql in SQLS.items()]
           + [{"id": "q-none", "question": "No reference?"}, {"id": "q-write", "question": "Write?", "reference_sql": "DELETE FROM main.fin.revenue"}]}
    w.fake_files.files[QS_PATH] = yaml.safe_dump(doc).encode()
    w.engine.register_query(f"EXPLAIN {SQLS['q-denied']}", SqlError(NO_SELECT))
    w.engine.register_query(f"EXPLAIN {SQLS['q-ok']}", SqlResult(columns=[{"name": "plan"}], rows=[["== Physical Plan ==\n..."]]))
    w.engine.register_query(f"EXPLAIN {SQLS['q-gone']}", SqlResult(columns=[{"name": "plan"}], rows=[[NOT_FOUND_PLAN]]))
    w.engine.register_query(f"EXPLAIN {SQLS['q-broken']}", SqlError("[PARSE_SYNTAX_ERROR] Syntax error at end of input"))
    return w


# --- AC-WI-M1-20.1 -------------------------------------------------------------------------------


def test_wi_m1_20_prepare_records_reference_access_per_question_without_reading_rows():
    w = _workspace_with_references()
    s = _start(w)
    s.target = FakeGenieOneTarget({})
    run_phase("prepare", RUN_1, _config(), s)

    run = s.store.get_run(RUN_1)
    assert (run["status"], run["error"]) == ("running", None)  # the run continues
    access = json.loads(run["config_json"])["preflight"]["reference_access"]
    assert access == [
        {"question_id": "q-broken", "status": "failed", "object": None},
        {"question_id": "q-denied", "status": "no_access", "object": "main.fin.revenue"},
        {"question_id": "q-denied-again", "status": "no_access", "object": "main.fin.revenue"},
        {"question_id": "q-gone", "status": "no_access", "object": "main.fin.gone"},  # EXPLAIN's plan-text error
        {"question_id": "q-ok", "status": "ok", "object": None},
    ]  # no entry for a question without a reference, or with one that isn't read-only
    statements = [sql for sql, _ in w.engine.statements]
    assert statements.count(f"EXPLAIN {SQLS['q-denied']}") == 1  # one EXPLAIN per distinct query
    assert not any(sql in statements for sql in SQLS.values())  # no reference query itself ran
    assert not any("DELETE" in sql for sql in statements)


def test_wi_m1_20_the_guard_allows_explain_of_a_read_only_query_only():
    guard = SchemaGuard(FakeSqlEngine(), "main", "genie_one_eval")
    guard.check("EXPLAIN SELECT v FROM other.place.t")
    for sql in ("EXPLAIN DELETE FROM main.fin.revenue", "EXPLAIN", "EXPLAIN SELECT 1; DROP TABLE x",
                "EXPLAIN INSERT INTO a.b.c SELECT 1"):
        with pytest.raises(OutsideSchemaError):
            guard.check(sql)


# --- AC-WI-M1-20.2 -------------------------------------------------------------------------------


def test_wi_m1_20_a_permission_failure_at_grade_is_reference_no_access_naming_only_the_object():
    w = _workspace()
    raw = "[INSUFFICIENT_PERMISSIONS] User does not have USE SCHEMA on Schema 'samples.nyctaxi'. SQLSTATE: 42501 host=ws.example"
    w.engine.register_query(Q01_SQL, SqlError(raw))
    run_eval(_config(), workspace_client=w, target=_target(), run_id=RUN_1)
    rows = [r for r in w.engine.table("scores").rows if (r["question_id"], r["check_id"]) == ("q01", "rows_match")]
    assert {(r["repeat"], r["outcome"], r["reason"]) for r in rows} == {
        ("0", "not_evaluable", "reference_no_access"), ("1", "not_evaluable", "reference_no_access"),
        ("2", "not_evaluable", "reference_no_access")}
    per_repeat = [json.loads(r["evidence_json"]) for r in rows if r["repeat"] != "0"]
    assert all(e == {"schema_version": 1, "identity": "app_sp", "object": "samples.nyctaxi"} for e in per_repeat)
    # The combined row is what the API's CheckOutcome.object reads (api 1.5).
    (combined,) = [json.loads(r["evidence_json"]) for r in rows if r["repeat"] == "0"]
    assert (combined["identity"], combined["object"]) == ("app_sp", "samples.nyctaxi")
    assert set(combined) == {"schema_version", "inconsistent", "check_inconsistent", "citations_differ", "outcomes",
                             "identity", "object"}
    for r in rows:  # the warehouse's message never reaches what the API reads
        assert "SQLSTATE" not in r["evidence_json"] and "ws.example" not in r["evidence_json"]
        assert "INSUFFICIENT" not in r["evidence_json"]


def test_wi_m1_20_any_other_failure_stays_reference_failed():
    w = _workspace()
    w.engine.register_query(Q01_SQL, SqlError("[DIVIDE_BY_ZERO] Division by zero"))
    run_eval(_config(), workspace_client=w, target=_target(), run_id=RUN_1)
    rows = [r for r in w.engine.table("scores").rows if (r["question_id"], r["check_id"], r["repeat"]) == ("q01", "rows_match", "1")]
    assert [(r["outcome"], r["reason"]) for r in rows] == [("not_evaluable", "reference_failed")]


# --- review r2 P0: failures raised by the SDK or the transport, at execute_statement ------------

RAW = "raw diagnostic host=ws.example.com token=abc123 trace=xyz"


def _raise_at_sdk(w, failures):
    """Make execute_statement raise ``failures[sql]`` for those statements, as the SDK would."""
    real = w.statement_execution.execute_statement

    def execute_statement(*, statement, **kw):
        if statement in failures:
            raise failures[statement]
        return real(statement=statement, **kw)

    w.statement_execution.execute_statement = execute_statement


def test_wi_m1_20_sdk_exceptions_in_the_preflight_are_recorded_sanitized_and_never_stop_the_run():
    from databricks.sdk.errors import PermissionDenied

    w = _workspace_with_references()
    _raise_at_sdk(w, {f"EXPLAIN {SQLS['q-denied']}": PermissionError(RAW),
                      f"EXPLAIN {SQLS['q-ok']}": TimeoutError(RAW),
                      f"EXPLAIN {SQLS['q-gone']}": PermissionDenied(RAW)})
    s = _start(w)
    s.target = FakeGenieOneTarget({})
    run_phase("prepare", RUN_1, _config(), s)

    run = s.store.get_run(RUN_1)
    assert (run["status"], run["error"]) == ("running", None)
    access = {e["question_id"]: (e["status"], e["object"]) for e in json.loads(run["config_json"])["preflight"]["reference_access"]}
    assert access["q-denied"] == ("no_access", "main.fin.revenue")  # named by the SQL, not by the error
    assert access["q-gone"] == ("no_access", "main.fin.gone")
    assert access["q-ok"] == ("failed", None)  # a timeout says nothing about access
    assert all(word not in run["config_json"] for word in ("raw diagnostic", "ws.example.com", "abc123", "Timeout"))


def test_wi_m1_20_any_other_preflight_exception_is_failed_and_the_run_continues():
    w = _workspace_with_references()
    s = _start(w)
    s.target = FakeGenieOneTarget({})
    inner = s.store.executor

    class Exploding:  # an adapter bug, not a warehouse answer
        def execute(self, sql, params=()):
            if sql.startswith("EXPLAIN "):
                raise RuntimeError(RAW)
            return inner.execute(sql, params)

    s.store.executor = Exploding()
    run_phase("prepare", RUN_1, _config(), s)
    run = s.store.get_run(RUN_1)
    assert (run["status"], run["error"]) == ("running", None)
    assert {e["status"] for e in json.loads(run["config_json"])["preflight"]["reference_access"]} == {"failed"}
    assert RAW not in run["config_json"]


@pytest.mark.parametrize("exc, reason", [(PermissionError(RAW), "reference_no_access"), (TimeoutError(RAW), "reference_failed")])
def test_wi_m1_20_sdk_exceptions_at_grade_are_check_outcomes_not_a_failed_run(exc, reason):
    w = _workspace()
    _raise_at_sdk(w, {Q01_SQL: exc})
    run_eval(_config(), workspace_client=w, target=_target(), run_id=RUN_1)
    (run,) = w.engine.table("runs").rows
    assert (run["status"], run["error"]) == ("succeeded", None)
    rows = [r for r in w.engine.table("scores").rows if (r["question_id"], r["check_id"]) == ("q01", "rows_match")]
    assert {r["reason"] for r in rows} == {reason}
    if reason == "reference_no_access":
        assert all(RAW not in r["evidence_json"] and "ws.example.com" not in r["evidence_json"] for r in rows)


REF_SQL = "SELECT sum(v) FROM `Main`.Fin.Revenue r JOIN Main.Fin.orders o ON r.id = o.id"


@pytest.mark.parametrize("message, expected", [
    # Spelled as the reference SQL spells it (case kept, back-quotes dropped), never as the error does.
    (NO_SELECT, "Main.Fin.Revenue"),
    ("PERMISSION_DENIED: User does not have USE CATALOG on Catalog 'main'.", "Main"),
    ("[INSUFFICIENT_PERMISSIONS] User does not have USE SCHEMA on Schema 'main.fin'.", "Main.Fin"),
    ("[TABLE_OR_VIEW_NOT_FOUND] The table or view `main`.`fin`.`orders` cannot be found.", "Main.Fin.orders"),
    # An object the query doesn't name (a view's base table, say) is never echoed back.
    ("[INSUFFICIENT_PERMISSIONS] User does not have SELECT on Table 'secret.hr.salaries'.", "Main.Fin.Revenue"),
])
def test_wi_m1_20_no_access_object_comes_from_the_query_set_sql(message, expected):
    assert is_no_access(message)
    assert no_access_object(message, REF_SQL) == expected


@pytest.mark.parametrize("message", ["[DIVIDE_BY_ZERO] Division by zero", "[PARSE_SYNTAX_ERROR] Syntax error", ""])
def test_wi_m1_20_other_failures_are_not_access_failures(message):
    assert not is_no_access(message)


def test_wi_m1_20_a_query_naming_no_object_gives_a_null_object_on_every_row():
    w = _workspace()
    no_table = "SELECT current_user()"
    w.fake_files.files[QS_PATH] = yaml.safe_dump({"schema_version": 1, "scope": "demo", "kind": "target", "questions": [
        {"id": "q01", "question": load_fixture("q01")["question"], "reference_sql": no_table}]}).encode()
    w.engine.register_query(no_table, SqlError(NO_SELECT))
    w.engine.register_query(f"EXPLAIN {no_table}", SqlError(NO_SELECT))
    run_eval(_config(), workspace_client=w, target=_target(), run_id=RUN_1)
    run = w.engine.table("runs").rows[0]
    assert json.loads(run["config_json"])["preflight"]["reference_access"] == [
        {"question_id": "q01", "status": "no_access", "object": None}]
    rows = [r for r in w.engine.table("scores").rows if r["check_id"] == "rows_match"]
    assert {r["reason"] for r in rows} == {"reference_no_access"}
    assert all(json.loads(r["evidence_json"])["object"] is None for r in rows)  # the view says "the reference data"
    assert all("main.fin.revenue" not in r["evidence_json"] for r in rows)  # the error's name isn't borrowed


def test_wi_m1_20_combined_row_takes_the_earliest_repeats_object():
    from genie_one_eval.attribution.combine import combine
    from genie_one_eval.contracts.score import Score

    def s(repeat, obj):
        return Score(run_id="r", question_id="q", repeat=repeat, check_id="rows_match", outcome="not_evaluable",
                     reason="reference_no_access", evidence={"identity": "app_sp", "object": obj})

    (combined,) = combine([s(2, "a.b.second"), s(1, "a.b.first")])
    assert (combined.reason, combined.evidence["object"], combined.evidence["identity"]) == ("reference_no_access", "a.b.first", "app_sp")
    other = Score(run_id="r", question_id="q", repeat=1, check_id="rows_match", outcome="not_evaluable",
                  reason="reference_failed", evidence={"error": "boom"})
    (failed,) = combine([other])
    assert "object" not in failed.evidence and "error" not in failed.evidence  # only reference_no_access carries it
