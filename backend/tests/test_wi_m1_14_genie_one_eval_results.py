"""List runs and question sets, read a run's results, poll its progress.

and the contract-shape step of. Results come from the
uc/genie_one_eval.yaml@1 tables in a fake warehouse; phase timings from a fake
``jobs.get_run``.
"""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest
import yaml

from backend.services import genie_one_eval_question_sets as question_sets
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_settings import load_settings
from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    HOST,
    JOB_ID,
    QS_DIR,
    RUN_A,
    RUN_B,
    RUN_C,
    contract,
    g1e,
    seed_completed_run,
    task,
    validate_against,
)

JOB_RUN_URL = f"{HOST}/jobs/{JOB_ID}/runs/987654321"
VALID_SET = b"""schema_version: 1
scope: finance-revenue
kind: target
questions:
  - id: q1
    question: What was net revenue last quarter?
    expected_sources:
      - {kind: table_or_metric_view, ref: main.finance.mv_revenue}
  - id: q2
    question: How many orders shipped in May?
"""
INVALID_SET = b"""schema_version: 1
scope: finance-revenue
kind: target
questions:
  - question: No id
"""


def _ms(text: str) -> int:
    return int(datetime.fromisoformat(text).timestamp() * 1000)


# ── ────────────────────────────────────────────────────────────

def test_wi_m1_14_run_detail_has_check_outcomes_citations_and_deep_links(g1e):
    seed_completed_run(g1e.warehouse)

    response = g1e.get(f"/runs/{RUN_A}")

    assert response.status_code == 200, response.text
    body = response.json()
    assert body["run"]["run_id"] == RUN_A
    assert body["run"]["question_set_name"] == "finance"
    assert body["run"]["started_at"] == "2026-10-29T10:00:00Z"
    assert (body["run"]["questions_total"], body["run"]["questions_passed"],
            body["run"]["questions_evaluable"]) == (2, 1, 1)
    assert body["job_run_url"] == JOB_RUN_URL
    assert body["asks_failed"] == 1
    assert body["error"] is None

    by_id = {q["question_id"]: q for q in body["questions"]}
    assert list(by_id) == ["q05", "q13"]
    q13 = by_id["q13"]
    assert (q13["outcome"], q13["inconsistent"], q13["repeats_errored"]) == ("pass", False, 0)
    # Only combined verdicts (repeat 0) are checks; the per-repeat fail isn't one.
    # object (api 1.5) is null unless the reason is reference_no_access (wi_m1_20).
    assert q13["checks"] == [
        {"check_id": "citation_match", "outcome": "pass", "reason": None, "object": None},
        {"check_id": "rows_match", "outcome": "pass", "reason": None, "object": None},
    ]
    assert [r["repeat"] for r in q13["repeats"]] == [1, 2]
    first = q13["repeats"][0]
    assert first["status"] == "completed"
    assert first["deep_link"].endswith("utm_source=genie_chat_mcp")
    assert first["citations"] == [{
        "kind": "query_result", "ref": "918374", "label": "Query Result",
        "url": f"{HOST}/one/chat/threads/00000000000000000000000000000025?o=1#embed-query_918374",
    }]

    q05 = by_id["q05"]
    assert (q05["outcome"], q05["inconsistent"], q05["repeats_errored"]) == (
        "not_evaluable", True, 1)
    assert {c["reason"] for c in q05["checks"]} == {"repeat_error"}
    assert q05["repeats"][0] == {
        "repeat": 1, "status": "error", "error_code": "timeout", "deep_link": None, "citations": []}


@pytest.mark.parametrize(("outcomes", "expected"), [
    (["pass", "pass"], "pass"),
    (["pass", "fail"], "fail"),
    (["pass", "not_evaluable"], "pass"),
    (["not_evaluable", "uncalibrated"], "not_evaluable"),
    (["fail", "not_evaluable"], "fail"),
    ([], "not_evaluable"),
])
def test_wi_m1_14_question_outcome_follows_the_contract(outcomes, expected):
    from backend.services.genie_one_eval_results import question_outcome

    assert question_outcome(outcomes) == expected


def test_wi_m1_14_results_are_read_as_the_app_service_principal(monkeypatch):
    """The real ``store.execute`` uses the SP client, named parameters and typed rows."""
    calls = []

    class StatementExecution:
        def execute_statement(self, **kwargs):
            calls.append(kwargs)
            return SimpleNamespace(
                statement_id="s1",
                status=SimpleNamespace(state=SimpleNamespace(value="SUCCEEDED")),
                manifest=SimpleNamespace(schema=SimpleNamespace(columns=[
                    SimpleNamespace(name="run_id", type_name=SimpleNamespace(value="STRING")),
                    SimpleNamespace(name="repeats", type_name=SimpleNamespace(value="INT")),
                ])),
                result=SimpleNamespace(data_array=[[RUN_A, "2"]], next_chunk_index=1),
            )

        def get_statement_result_chunk_n(self, statement_id, chunk_index):
            return SimpleNamespace(data_array=[[RUN_B, None]], next_chunk_index=None)

    sp = SimpleNamespace(statement_execution=StatementExecution())
    monkeypatch.setattr(store, "get_service_principal_client", lambda: sp)
    monkeypatch.setattr("backend.services.auth.get_workspace_client",
                        lambda: pytest.fail("results must not read as the user"))
    settings = SimpleNamespace(warehouse_id="wh1", catalog="main", schema="genie_one_eval")

    rows = store.execute(settings, "SELECT run_id, repeats FROM t WHERE run_id = :run_id",
                         {"run_id": RUN_A})

    assert rows == [{"run_id": RUN_A, "repeats": 2}, {"run_id": RUN_B, "repeats": None}]
    [call] = calls
    assert call["warehouse_id"] == "wh1"
    [param] = call["parameters"]
    assert (param.name, param.value, param.type) == ("run_id", RUN_A, "STRING")


def test_wi_m1_14_failed_statement_raises_instead_of_reading_empty(monkeypatch):
    failed = SimpleNamespace(
        statement_id="s1",
        status=SimpleNamespace(state=SimpleNamespace(value="FAILED"),
                               error=SimpleNamespace(message="[INSUFFICIENT_PERMISSIONS]")),
    )
    sp = SimpleNamespace(statement_execution=SimpleNamespace(execute_statement=lambda **k: failed))
    monkeypatch.setattr(store, "get_service_principal_client", lambda: sp)

    with pytest.raises(store.StatementError, match="INSUFFICIENT_PERMISSIONS"):
        store.execute(SimpleNamespace(warehouse_id="wh1"), "SELECT 1")


def test_wi_m1_14_warehouse_error_is_reported_not_hidden(g1e):
    g1e.warehouse.create_runs_table()
    g1e.monkeypatch.setattr(store, "execute", lambda *a, **k: (_ for _ in ()).throw(
        store.StatementError("FAILED: [INSUFFICIENT_PERMISSIONS] no SELECT")))

    response = g1e.get("/runs")

# Reported by its step and class; the warehouse's message never reaches the reply (the human,
    # 2026-11-11, the 502 leak).
    assert response.status_code == 502
    assert response.json()["detail"] == "Reading runs failed: StatementError"


# ── ────────────────────────────────────────────────────────────

@pytest.mark.parametrize("bad", ["not-a-uuid", "11111111-1111-4111-8111-11111111111",
                                 "11111111_1111_4111_8111_111111111111", "' OR 1=1 --"])
@pytest.mark.parametrize("suffix", ["", "/progress"])
def test_wi_m1_14_malformed_run_id_rejected_by_run_id_validator(g1e, bad, suffix):
    response = g1e.get(f"/runs/{bad}{suffix}")

    assert response.status_code == 422
    assert response.json()["detail"][0]["loc"] == ["path", "run_id"]
    assert g1e.warehouse.statements == []


@pytest.mark.parametrize("suffix", ["", "/progress"])
def test_wi_m1_14_unknown_run_id_404(g1e, suffix):
    seed_completed_run(g1e.warehouse)
    response = g1e.get(f"/runs/{RUN_B}{suffix}")
    assert response.status_code == 404
    assert response.json() == {"detail": "Not Found"}


# ── ────────────────────────────────────────────────────────────

def _seed_three_runs(warehouse):
    seed_completed_run(warehouse)  # RUN_A at 10:00
    for run_id, started in ((RUN_B, "2026-10-29T12:00:00+00:00"),
                            (RUN_C, "2026-10-29T11:00:00+00:00")):
        warehouse.insert(
            "runs", run_id=run_id, question_set_ref=f"{QS_DIR}/ops.yaml", status="running",
            phase="ask", triggered_by="member@example.com", eval_identity="app", repeats=1,
            started_at=started)


def test_wi_m1_14_list_runs_limit_returns_newest_first(g1e):
    _seed_three_runs(g1e.warehouse)

    response = g1e.get("/runs", params={"limit": 2})

    assert response.status_code == 200
    assert [r["run_id"] for r in response.json()] == [RUN_B, RUN_C]
    assert [r["run_id"] for r in g1e.get("/runs").json()] == [RUN_B, RUN_C, RUN_A]


def test_wi_m1_14_list_runs_counts_come_from_combined_verdicts(g1e):
    _seed_three_runs(g1e.warehouse)

    by_id = {r["run_id"]: r for r in g1e.get("/runs").json()}

    assert (by_id[RUN_A]["questions_total"], by_id[RUN_A]["questions_passed"],
            by_id[RUN_A]["questions_evaluable"]) == (2, 1, 1)
    # Before prepare and grade: nothing to count yet.
    assert (by_id[RUN_B]["questions_total"], by_id[RUN_B]["questions_passed"],
            by_id[RUN_B]["questions_evaluable"]) == (None, None, None)
    assert by_id[RUN_B]["question_set_name"] == "ops"


@pytest.mark.parametrize("limit", [0, 101, -1])
def test_wi_m1_14_list_runs_limit_bounds(g1e, limit):
    assert g1e.get("/runs", params={"limit": limit}).status_code == 422


def test_wi_m1_14_list_runs_before_any_run_is_empty(g1e):
    assert g1e.get("/runs").json() == []


# ── ────────────────────────────────────────────────────────────

def _running_run(warehouse):
    seed_completed_run(warehouse)
    warehouse.db.execute("UPDATE runs SET status = 'running', phase = 'ask', finished_at = NULL")
    warehouse.db.execute("DELETE FROM scores")
    warehouse.db.commit()


def test_wi_m1_14_progress_reports_phases_from_job_tasks_counts_and_link(g1e):
    _running_run(g1e.warehouse)
    g1e.ws.job_run_tasks = [
        task("prepare", "TERMINATED", "FAILED", _ms("2026-10-29T09:59:00+00:00"),
             _ms("2026-10-29T09:59:30+00:00"), attempt=0),
        task("prepare", "TERMINATED", "SUCCESS", _ms("2026-10-29T10:00:05+00:00"),
             _ms("2026-10-29T10:00:40+00:00"), attempt=1),
        task("ask", "RUNNING", None, _ms("2026-10-29T10:00:41+00:00")),
        task("grade", "PENDING", None),
        task("publish", "BLOCKED", None),
    ]

    response = g1e.get(f"/runs/{RUN_A}/progress")

    assert response.status_code == 200, response.text
    body = response.json()
    assert (body["status"], body["phase"]) == ("running", "ask")
    assert body["phases"] == [
        {"name": "prepare", "status": "succeeded", "started_at": "2026-10-29T10:00:05Z",
         "finished_at": "2026-10-29T10:00:40Z"},
        {"name": "ask", "status": "running", "started_at": "2026-10-29T10:00:41Z",
         "finished_at": None},
        {"name": "grade", "status": "pending", "started_at": None, "finished_at": None},
        {"name": "publish", "status": "pending", "started_at": None, "finished_at": None},
    ]
    assert (body["questions_total"], body["asks_total"], body["asks_done"],
            body["asks_failed"], body["graded"]) == (2, 4, 4, 1, 0)
    assert body["job_run_url"] == JOB_RUN_URL
    assert "jobs.get_run" in g1e.ws.calls


def test_wi_m1_14_progress_falls_back_to_runs_phase(g1e):
    _running_run(g1e.warehouse)
    g1e.ws.fail.add("get_run")

    phases = g1e.get(f"/runs/{RUN_A}/progress").json()["phases"]

    assert [(p["name"], p["status"]) for p in phases] == [
        ("prepare", "succeeded"), ("ask", "running"), ("grade", "pending"), ("publish", "pending")]
    assert all(p["started_at"] is None for p in phases)


@pytest.mark.parametrize(("life", "result", "expected"), [
    ("TERMINATED", "SUCCESS", "succeeded"), ("TERMINATED", "FAILED", "failed"),
    ("TERMINATED", "CANCELED", "cancelled"), ("TERMINATED", "UPSTREAM_FAILED", "failed"),
    ("TERMINATED", "EXCLUDED", "skipped"), ("SKIPPED", None, "skipped"),
    ("TERMINATING", None, "running"), ("QUEUED", None, "pending"),
    ("INTERNAL_ERROR", None, "failed"),
])
def test_wi_m1_14_task_states_map_to_phase_statuses(life, result, expected):
    from backend.services.genie_one_eval_jobs import _task_status

    assert _task_status(task("ask", life, result)) == expected


def test_wi_m1_14_progress_right_after_start_before_prepare(g1e):
    g1e.post("/runs", json={"question_set_ref": f"{QS_DIR}/finance.yaml"})
    [row] = g1e.warehouse.rows("runs")

    body = g1e.get(f"/runs/{row['run_id']}/progress").json()

    assert (body["status"], body["phase"], body["questions_total"], body["asks_total"],
            body["asks_done"], body["graded"]) == ("queued", None, None, None, 0, 0)
    assert body["job_run_url"] == JOB_RUN_URL


# ── ────────────────────────────────────────────────────────────

def test_wi_m1_14_question_sets_lists_both_files_invalid_with_first_error(g1e):
    g1e.ws.files_content = {
        f"{QS_DIR}/finance.yaml": VALID_SET,
        f"{QS_DIR}/broken.yaml": INVALID_SET,
        f"{QS_DIR}/notes.txt": b"ignored",
    }

    response = g1e.get("/question-sets")

    assert response.status_code == 200
    # source (api 1.2) is "volume" for every file in the question-sets volume.
    assert response.json() == [
        {"ref": f"{QS_DIR}/broken.yaml", "name": "broken", "scope": None, "kind": None,
         "question_count": None, "version": None, "error": "questions[0].id: required",
         "source": "volume"},
        {"ref": f"{QS_DIR}/finance.yaml", "name": "finance", "scope": "finance-revenue",
         "kind": "target", "question_count": 2,
         "version": hashlib.sha256(VALID_SET).hexdigest(), "error": None, "source": "volume"},
    ]


def test_wi_m1_14_question_sets_two_valid_and_one_invalid_in_one_response(g1e):
    larger = VALID_SET + b"""  - id: q3
    question: Which region grew fastest?
"""
    g1e.ws.files_content = {
        f"{QS_DIR}/finance.yaml": VALID_SET,
        f"{QS_DIR}/growth.yaml": larger,
        f"{QS_DIR}/broken.yaml": INVALID_SET,
    }

    response = g1e.get("/question-sets")

    assert response.status_code == 200
    assert [(i["name"], i["question_count"], i["error"]) for i in response.json()] == [
        ("broken", None, "questions[0].id: required"),
        ("finance", 2, None),
        ("growth", 3, None),
    ]
    by_name = {i["name"]: i for i in response.json()}
    assert by_name["finance"]["version"] == hashlib.sha256(VALID_SET).hexdigest()
    assert by_name["growth"]["version"] == hashlib.sha256(larger).hexdigest()
    assert by_name["broken"]["version"] is None


def test_wi_m1_14_question_set_validator_matches_contract_examples():
    spec = contract("package/question_set.yaml")
    question_sets.validate(spec["examples"]["valid"])
    for case in spec["examples"]["invalid"]:
        with pytest.raises(question_sets.QuestionSetError) as caught:
            question_sets.validate(case["document"])
        assert str(caught.value) == case["error"]


@pytest.mark.parametrize(("document", "error"), [
    ("- a list", "document: must be a mapping"),
    ("schema_version: 1\nkind: target\nquestions: [{id: q1, question: x}]", "scope: required"),
    ("schema_version: 2\nscope: s\nkind: target\nquestions: [{id: q1, question: x}]",
     "schema_version: must be 1"),
    ("schema_version: 1\nscope: Bad Scope\nkind: target\nquestions: [{id: q1, question: x}]",
     "scope: must match ^[a-z0-9][a-z0-9_-]{0,63}$"),
    ("schema_version: 1\nscope: s\nkind: target\nquestions: []", "questions: must be a non-empty list"),
    ("schema_version: 1\nscope: s\nkind: target\nextra: 1\nquestions: [{id: q1, question: x}]",
     "extra: unknown key"),
    ("schema_version: 1\nscope: s\nkind: target\nquestions: [{id: q1, question: x, expected_fact: [a]}]",
     "questions[0].expected_fact: unknown key"),
    ("schema_version: 1\nscope: s\nkind: target\nquestions: [{id: q1, question: x}, {id: q1, question: y}]",
     "questions[1].id: duplicate of questions[0].id"),
    ("schema_version: 1\nscope: s\nkind: target\nquestions: [{id: 'q 1', question: x}]",
     "questions[0].id: must match ^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$"),
    ("schema_version: 1\nscope: s\nkind: target\nquestions:\n  - {id: q1, question: x, expected_sources: [{kind: wiki, ref: r}]}",
     "questions[0].expected_sources[0].kind: must be one of page, table_or_metric_view, agent, snippet, dashboard"),
    ("schema_version: 1\nscope: s\nkind: target\nquestions: [{id: q1, question: x, order_sensitive: maybe}]",
     "questions[0].order_sensitive: must be true or false"),
    ("schema_version: 1\nscope: s\nkind: target\nquestions: [{id: q1, question: '  '}]",
     "questions[0].question: must not be empty"),
])
def test_wi_m1_14_question_set_first_error_names_the_field(document, error):
    info = question_sets.describe(f"{QS_DIR}/x.yaml", document.encode())
    assert info.error == error
    assert (info.question_count, info.version) == (None, None)


def test_wi_m1_14_question_set_unparsable_yaml_is_listed_with_its_error():
    info = question_sets.describe(f"{QS_DIR}/x.yaml", b"questions: [unclosed\n")
    assert info.error.startswith("file: ")
    assert "line" in info.error


def test_wi_m1_14_question_sets_lists_every_file_past_500(g1e):
    g1e.ws.files_content = {f"{QS_DIR}/set{i:03d}.yaml": VALID_SET for i in range(501)}

    body = g1e.get("/question-sets").json()

    assert len(body) == 501
    assert [item["name"] for item in body] == [f"set{i:03d}" for i in range(501)]
    assert all(item["question_count"] == 2 for item in body)


def test_wi_m1_14_question_sets_volume_missing_lists_nothing(g1e):
    g1e.ws.volume_exists = False
    assert g1e.get("/question-sets").json() == []


def test_wi_m1_14_question_sets_listing_refused_is_reported(g1e):
    g1e.ws.deny.add("volume_list")
    response = g1e.get("/question-sets")
    assert response.status_code == 502
    assert "PermissionDenied" in response.json()["detail"]


# ── contract shapes (step 7) ─────────────────────────────────────────────

def test_wi_m1_14_bodies_match_contract(g1e):
    openapi = contract("api/openapi.yaml")
    _seed_three_runs(g1e.warehouse)
    g1e.ws.job_run_tasks = [task("prepare", "TERMINATED", "SUCCESS", 1_761_732_005_000,
                                 1_761_732_040_000), task("ask", "RUNNING", None, 1_761_732_041_000)]
    g1e.ws.files_content = {f"{QS_DIR}/finance.yaml": VALID_SET, f"{QS_DIR}/broken.yaml": INVALID_SET}

    for item in g1e.get("/runs").json():
        validate_against(openapi, "RunSummary", item)
    validate_against(openapi, "RunDetail", g1e.get(f"/runs/{RUN_A}").json())
    validate_against(openapi, "RunProgress", g1e.get(f"/runs/{RUN_A}/progress").json())
    validate_against(openapi, "RunProgress", g1e.get(f"/runs/{RUN_B}/progress").json())
    for item in g1e.get("/question-sets").json():
        validate_against(openapi, "QuestionSetInfo", item)
    validate_against(openapi, "ErrorResponse", g1e.get(f"/runs/{'4' * 8}-4444-4444-8444-{'4' * 12}").json())


@pytest.mark.parametrize(("started_at", "valid"), [
    ("2026-10-30T10:00:00Z", True),
    ("2026-10-30t10:00:00.123456+05:30", True),
    ("2016-12-31T23:59:60Z", True),            # a leap second, at 23:59:60 UTC
    ("2017-01-01T00:59:60+01:00", True),       # the same instant, offset +01:00
    ("2016-12-31T18:59:60-05:00", True),       # and offset -05:00
    ("2026-10-30 10:00:00Z", False),
    ("2026-10-30T10:00:00", False),
    ("2026-02-30T10:00:00Z", False),
    ("2026-10-30T24:00:00Z", False),
    ("2026-10-30T10:00:00+25:00", False),
    ("2026-10-30", False),
    ("2026-10-30T10:00:60Z", False),           # second 60 away from 23:59 UTC
    ("2016-12-31T23:59:60+01:00", False),      # 22:59:60 UTC
    ("2026-10-30T10:00:61Z", False),
    ("٢٠٢٦-10-30T10:00:00Z", False),  # Arabic-Indic digits
    ("２０２６-10-30T10:00:00Z", False),          # full-width digits
])
def test_wi_m1_14_contract_validator_rejects_a_non_rfc3339_date_time(g1e, started_at, valid):
    openapi = contract("api/openapi.yaml")
    _seed_three_runs(g1e.warehouse)
    item = g1e.get("/runs").json()[0]
    validate_against(openapi, "RunSummary", item)

    if valid:
        validate_against(openapi, "RunSummary", {**item, "started_at": started_at})
    else:
        with pytest.raises(AssertionError, match="started_at"):
            validate_against(openapi, "RunSummary", {**item, "started_at": started_at})


def test_wi_m1_14_contract_examples_load_into_the_models():
    from backend import models

    openapi = contract("api/openapi.yaml")
    for path, schema in (
        ("/api/genie-one-eval/runs", "RunSummary"),
        ("/api/genie-one-eval/question-sets", "QuestionSetInfo"),
    ):
        example = openapi["paths"][path]["get"]["responses"]["200"]["content"]["application/json"]["example"]
        for item in example:
            getattr(models, schema).model_validate(item)
    for path, schema in (
        ("/api/genie-one-eval/runs/{run_id}", "RunDetail"),
        ("/api/genie-one-eval/runs/{run_id}/progress", "RunProgress"),
    ):
        example = openapi["paths"][path]["get"]["responses"]["200"]["content"]["application/json"]["example"]
        getattr(models, schema).model_validate(example)


def test_wi_m1_14_observation_contract_examples_render_as_repeats():
    from backend.services.genie_one_eval_results import _repeat

    import json

    for example in contract("package/observation.yaml")["examples"]:
        repeat = _repeat({"repeat": example["repeat"], "status": example["status"],
                          "observation": json.dumps(example)})
        assert repeat.deep_link == example["deep_link"]
        assert [c.model_dump() for c in repeat.citations] == example["citations"]
        assert repeat.error_code == (example["error"] or {}).get("code")


def test_wi_m1_14_store_timestamps_are_utc():
    assert store.as_datetime("2026-10-29T10:00:00.000Z") == datetime(2026, 10, 29, 10, tzinfo=UTC)
    assert store.as_datetime("2026-10-29 10:00:00") == datetime(2026, 10, 29, 10, tzinfo=UTC)
    assert store.as_datetime(None) is None


def test_wi_m1_14_settings_read_question_sets_dir(g1e):
    assert load_settings().question_sets_dir == QS_DIR
    assert yaml.safe_load(VALID_SET)["kind"] == "target"
