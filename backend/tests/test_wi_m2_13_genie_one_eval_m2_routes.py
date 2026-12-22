"""The scorecard, question, recommendations, artifact, report and compare
routes, the job parameters on POST /runs, GET /runs by question set, and the
reference-data checklist row.

Built on fixture rows in the uc/genie_one_eval.yaml 1.5 shapes (backend/tests/
_g1e_m2_fixtures.py); the engine is never imported. Expected numbers are written out by
hand from the fixture, so a changed rule shows as a changed number.
"""

from __future__ import annotations

import json

import pytest

from backend.services import genie_one_eval_results as results
from tests.contract.g1e.contract_yaml import load_yaml
from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    ADMIN,
    APP_ID,
    CATALOG,
    CONTRACTS,
    HOST,
    OTHER,
    QS_DIR,
    RUN_A,
    RUN_B,
    RUN_C,
    SCHEMA,
    contract,
    g1e,
    validate_against,
)
from backend.tests._g1e_fakes import M1_JOB_PARAMETERS


@pytest.fixture(autouse=True)
def _m1_era_job(g1e):
    """The rig's job is the deployed one; this file's runs start on the M1-era job it was written for."""
    g1e.ws.job_parameters = list(M1_JOB_PARAMETERS)
from backend.tests._g1e_m2_fixtures import (
    COST,
    OBSERVATION_M2,
    REF,
    REFERENCE_SQL_EXPECTATIONS,
    VERSION,
    insert_diagnosis,
    insert_questions,
    insert_recommendation,
    insert_run,
    insert_score,
    seed_run_a,
    seed_run_b,
)

RUN_D = "44444444-4444-4444-8444-444444444444"
RUN_E = "55555555-5555-4555-8555-555555555555"
_OPENAPI = CONTRACTS / "api" / "openapi.yaml"
_DOC = load_yaml(_OPENAPI) if _OPENAPI.is_file() else {}


@pytest.fixture
def m2(g1e):
    g1e.warehouse.create_contract_tables()
    g1e.recs = seed_run_a(g1e.warehouse)
    return g1e


def _ok(rig, path: str, schema: str) -> dict:
    response = rig.get(path)
    assert response.status_code == 200, response.text
    body = response.json()
    validate_against(contract("api/openapi.yaml"), schema, body)
    return body


# ── the scorecard ─────────────────────────────────────────────

def test_wi_m2_13_scorecard_measures_from_the_fixture(m2):
    body = _ok(m2, f"/runs/{RUN_A}/scorecard", "Scorecard")

    assert (body["ready"], body["provisional"], body["status"]) == (True, True, "succeeded")
    assert [(m["id"], m["status"], m["value"], m["evaluable"], m["total"],
             m["failed_question_ids"]) for m in body["measures"]] == [
        # rows_match only; q3's facts_match fail is in no measure (diagnosis 1.2). diagnosis 1.32: q1's rows match but
        # its route_match failed, so its answer is wrong.
        ("answer_accuracy", "computed", 0.25, 4, 6, ["q1", "q2", "q5"]),
        ("source_quality", "computed", 0.6, 5, 6, ["q2", "q3"]),
        ("consistency", "computed", 0.8, 5, 6, ["q3"]),
        ("conversation_quality", "not_run", None, 0, 6, []),
        ("fix_confidence", "computed", 2 / 3, 3, 3, ["q2"]),
        ("context_readiness", "not_run", None, 0, 6, []),
    ]
    assert [(m["label"], m["unit"]) for m in body["measures"]] == [
        ("Answer accuracy", "questions"), ("Source quality", "questions"),
        ("Consistency", "questions"), ("Conversation quality", "questions"),
        ("Fix confidence", "misses"), ("Context readiness", "questions")]


def test_wi_m2_13_misses_by_layer_and_cost(m2):
    body = _ok(m2, f"/runs/{RUN_A}/scorecard", "Scorecard")

    assert body["misses_total"] == 3  # q2, q3 and the Benchmark fix q5
    assert body["misses_by_layer"] == [  # the Benchmark fix counts under no layer
        {"layer": "context", "sublayer": "pages", "count": 1, "question_ids": ["q3"]},
        {"layer": "agent", "sublayer": None, "count": 1, "question_ids": ["q2"]},
    ]
    assert body["uncalibrated_questions"] == 0  # JUDGE-1 (api 1.195): always 0; q4's older row reads by its evidence
    assert body["cost"] == {
        "genie_calls": 20, "warehouse_statements": 12, "grader_calls": {"exact": 30, "ai": 4},
        "actual_status": "pending", "actual_reason": COST["actual"]["reason"], "dbus": None,
        "list_cost_usd": None}


def test_wi_m2_13_fix_confidence_matches_likely_exactly(m2):
    """An label like "Likely: definition sufficient" isn't M2's Likely."""
    insert_recommendation(
        m2.warehouse, RUN_A, lever="access", action="grant_access", target_ref="table:main.a.b",
        category="hidden_from_identity", owner_role="platform_admin", owner_ref="admins",
        question_ids=["q2"], confidence="Likely: definition sufficient")
    measures = m2.get(f"/runs/{RUN_A}/scorecard").json()["measures"]
    fix = next(m for m in measures if m["id"] == "fix_confidence")
    assert (fix["value"], fix["failed_question_ids"]) == (2 / 3, ["q2"])


def test_wi_m2_13_scorecard_answer_accuracy_equals_the_run_summary(m2):
    measure = _ok(m2, f"/runs/{RUN_A}/scorecard", "Scorecard")["measures"][0]
    summary = m2.get(f"/runs/{RUN_A}").json()["run"]["answer_accuracy"]

    assert summary == {"value": measure["value"], "evaluable": measure["evaluable"],
                       "total": measure["total"]}


def test_wi_m2_13_zero_evaluable_has_no_value(g1e):
    g1e.warehouse.create_contract_tables()
    insert_run(g1e.warehouse, RUN_A)
    g1e.warehouse.insert("questions", run_id=RUN_A, question_id="q1", kind="target",
                         question="?", expectations_json=REFERENCE_SQL_EXPECTATIONS, persona="default")

    measures = _ok(g1e, f"/runs/{RUN_A}/scorecard", "Scorecard")["measures"]

    assert [(m["id"], m["status"], m["value"], m["evaluable"]) for m in measures] == [
        ("answer_accuracy", "no_evaluable", None, 0), ("source_quality", "no_evaluable", None, 0),
        ("consistency", "no_evaluable", None, 0), ("conversation_quality", "not_run", None, 0),
        ("fix_confidence", "no_evaluable", None, 0), ("context_readiness", "not_run", None, 0)]


@pytest.mark.parametrize("status", ["queued", "running", "failed", "cancelled"])
def test_wi_m2_13_scorecard_not_ready_until_the_run_is_published(m2, status):
    m2.warehouse.db.execute("UPDATE runs SET status = ? WHERE run_id = ?", (status, RUN_A))

    body = _ok(m2, f"/runs/{RUN_A}/scorecard", "Scorecard")

    assert (body["ready"], body["measures"], body["misses_by_layer"], body["misses_total"]) == (
        False, [], [], 0)
    assert body["cost"]["genie_calls"] == 20  # the cost is shown while it runs


def test_wi_m2_13_partial_run_is_ready(m2):
    m2.warehouse.db.execute("UPDATE runs SET status = 'partial' WHERE run_id = ?", (RUN_A,))
    assert _ok(m2, f"/runs/{RUN_A}/scorecard", "Scorecard")["ready"] is True


@pytest.mark.parametrize("cost_json", [None, "not json", json.dumps({"genie_calls": 1})])
def test_wi_m2_13_cost_is_null_unless_the_contract_shape(m2, cost_json):
    m2.warehouse.db.execute("UPDATE runs SET cost_json = ? WHERE run_id = ?", (cost_json, RUN_A))
    assert _ok(m2, f"/runs/{RUN_A}/scorecard", "Scorecard")["cost"] is None


@pytest.mark.parametrize("asset_ref", ["agent:a1", "question:q9", None])
def test_wi_m2_13_a_context_miss_on_another_kind_counts_under_context_with_no_sublayer(
        g1e, asset_ref):
    """architect's diagnosis 1.1 notice: a kind not in the map, or a null asset_ref, still
    counts under context, with sublayer null."""
    g1e.warehouse.create_contract_tables()
    insert_run(g1e.warehouse, RUN_A)
    insert_questions(g1e.warehouse, RUN_A, ["q1"])
    insert_diagnosis(g1e.warehouse, RUN_A, "q1", "missing_context", asset_ref)

    body = _ok(g1e, f"/runs/{RUN_A}/scorecard", "Scorecard")
    detail = _ok(g1e, f"/runs/{RUN_A}/questions/q1", "QuestionDetail")

    assert body["misses_by_layer"] == [
        {"layer": "context", "sublayer": None, "count": 1, "question_ids": ["q1"]}]
    assert (detail["diagnosis"]["layer"], detail["diagnosis"]["sublayer"]) == ("context", None)


def test_wi_m2_13_a_category_outside_context_has_no_sublayer_whatever_its_ref(g1e):
    g1e.warehouse.create_contract_tables()
    insert_run(g1e.warehouse, RUN_A)
    insert_questions(g1e.warehouse, RUN_A, ["q1"])
    insert_diagnosis(g1e.warehouse, RUN_A, "q1", "hidden_from_identity", "page:p1")

    assert _ok(g1e, f"/runs/{RUN_A}/scorecard", "Scorecard")["misses_by_layer"] == [
        {"layer": "access", "sublayer": None, "count": 1, "question_ids": ["q1"]}]


def test_wi_m2_13_context_sublayer_map_is_the_contracts():
    """package/diagnosis.yaml 1.1 pins the map both sides read (architect, from Q-01)."""
    diagnosis = contract("package/diagnosis.yaml")
    if str(diagnosis["version"]) == "1":
        pytest.skip("diagnosis.yaml 1 has no context_sublayer_by_ref_kind; 1.1 adds it")
    assert diagnosis["context_sublayer_by_ref_kind"] == results._SUBLAYER_BY_REF_KIND


@pytest.mark.parametrize(("asset_ref", "sublayer"), [
    ("page:p1", "pages"), ("metric_view:main.finance.mv", "metric_views"),
    ("table:main.finance.orders", "comments"), ("column:main.finance.orders.amount", "comments"),
    ("domain:finance", "domains"), (None, None), ("pages:p1", None), ("page", None),
    ("xpage:p1", None)])
def test_wi_m2_13_context_sublayer_by_asset_kind(asset_ref, sublayer):
    assert results.context_sublayer(asset_ref) == sublayer


def _version(document) -> tuple[int, ...]:
    return tuple(int(p) for p in str(document["version"]).split("."))


def test_wi_m2_13_only_in_measure_checks_count_in_their_measure():
    """diagnosis 1.2: a check counts in its measure only when its in_measure isn't false,
    read from the contract (default true), so no check id is special-cased here."""
    diagnosis = contract("package/diagnosis.yaml")
    if _version(diagnosis) < (1, 2):
        pytest.skip("in_measure is new in diagnosis.yaml 1.2")
    counts: dict[str, set] = {}
    for check in diagnosis["check_ids"]:
        if check["measure"] and check.get("in_measure", True) is not False:
            counts.setdefault(check["measure"], set()).add(check["id"])
    assert {m: set(c) for m, c in results.MEASURE_CHECKS.items() if c} == counts
    assert {c["id"]: c.get("in_measure", True) for c in diagnosis["check_ids"] if c["measure"]} == {
        c: counts_in for c, (_, counts_in) in results.CHECK_MEASURES.items()}
    # CD2f: accuracy reads the one answer rule per question, not this table; the table (the
    # contract's in_measure mirror) still names rows_match for the answer measure, and facts_match stays out of it.
    assert results.MEASURE_CHECKS["answer_accuracy"] == frozenset(counts["answer_accuracy"])
    assert results.answer_check_of({"expectations_json": '{"expected_facts": ["net revenue was 3.9 million"]}'}) \
        == "facts_match"


def test_wi_m2_13_a_check_out_of_its_measure_never_enters_it(g1e):
    """Every check the mirror marks in_measure false, failing on every question, beside
    rows_match on two questions: the scorecard counts the two and nothing else."""
    out = sorted(c for c, (_, counts) in results.CHECK_MEASURES.items() if not counts)
    assert out, "no check is out of its measure; nothing to test"
    g1e.warehouse.create_contract_tables()
    insert_run(g1e.warehouse, RUN_A)
    g1e.warehouse.insert("questions", run_id=RUN_A, question_id="q1", kind="target",
                         question="?", expectations_json=REFERENCE_SQL_EXPECTATIONS, persona="default")
    g1e.warehouse.insert("questions", run_id=RUN_A, question_id="q2", kind="target",
                         question="?", expectations_json=REFERENCE_SQL_EXPECTATIONS, persona="default")
    g1e.warehouse.insert("questions", run_id=RUN_A, question_id="q3", kind="target",
                         question="?", expectations_json=REFERENCE_SQL_EXPECTATIONS, persona="default")
    insert_score(g1e.warehouse, RUN_A, "q1", "rows_match", "pass")
    insert_score(g1e.warehouse, RUN_A, "q2", "rows_match", "fail")
    for qid in ("q1", "q2", "q3"):
        for check_id in out:
            insert_score(g1e.warehouse, RUN_A, qid, check_id, "fail", reason="expected_value_missing")

    measures = {m["id"]: m for m in _ok(g1e, f"/runs/{RUN_A}/scorecard", "Scorecard")["measures"]}
    accuracy = measures["answer_accuracy"]

    assert (accuracy["value"], accuracy["evaluable"], accuracy["failed_question_ids"]) == (
        0.5, 2, ["q2"])  # q3 holds only the out-of-measure fail: not evaluable
    for measure_id, (value, evaluable) in {"source_quality": (None, 0),
                                          "consistency": (None, 0)}.items():
        assert (measures[measure_id]["value"], measures[measure_id]["evaluable"]) == (
            value, evaluable), measure_id
    # The fails still fail each question's outcome.
    detail = g1e.get(f"/runs/{RUN_A}").json()
    assert {q["question_id"]: q["outcome"] for q in detail["questions"]} == {
        "q1": "fail", "q2": "fail", "q3": "fail"}


def test_wi_m2_13_value_lists_match_the_contracts():
    diagnosis = contract("package/diagnosis.yaml")
    assert [(m["id"], m["label"], m["unit"], m["m2"]) for m in diagnosis["measures"]] == list(
        results.MEASURES)
    named = {}
    for check in diagnosis["check_ids"]:
        if check["measure"]:
            assert check["tier"] == "exact", check["id"]  # so no uncalibrated tier counts
            named[check["id"]] = check["measure"]
    assert named == {c: m for c, (m, _) in results.CHECK_MEASURES.items()}
    assert {c["id"]: (c["label"], c["layer"]) for c in diagnosis["categories"]} == (
        results.CATEGORIES)
    assert tuple(diagnosis["layers"]) == results.LAYERS
    assert tuple(diagnosis["context_sublayers"]) == results.CONTEXT_SUBLAYERS
    assert set(results._SUBLAYER_BY_REF_KIND) <= set(diagnosis["ref_kinds"])
    assert set(results._SUBLAYER_BY_REF_KIND.values()) == set(diagnosis["context_sublayers"])
    levers = contract("package/recommendation.yaml")["levers"]
    assert [(lv["id"], lv["media_type"], lv["ext"]) for lv in levers] == [
        (k, *v) for k, v in results.LEVERS.items()]
    assert "Likely" in contract("package/recommendation.yaml")["schema"]["properties"][
        "confidence"]["enum"]


# ── one question ──────────────────────────────────────────────

def test_wi_m2_13_question_detail(m2):
    body = _ok(m2, f"/runs/{RUN_A}/questions/q3", "QuestionDetail")

    assert (body["outcome"], body["inconsistent"], body["not_evaluable_reason"]) == (
        "fail", True, None)
    assert (body["question"], body["kind"], body["persona"]) == ("Question q3?", "target", "default")
    assert [(c["check_id"], c["outcome"], c["reason"]) for c in body["checks"]] == [
        ("citation_match", "fail", None), ("consistency", "fail", None),
        ("facts_match", "fail", "expected_value_missing"),
        ("rows_match", "not_evaluable", "reference_failed")]
    assert body["diagnosis"] == {
        "run_id": RUN_A, "question_id": "q3", "step": 2, "category": "conflicting_definitions",
        "category_label": "Conflicting definitions", "layer": "context", "sublayer": "pages",
        "owner_role": "curator", "asset_ref": "page:p1", "reason": "Why q3 missed.",
        "confidence": "exact", "provisional": True, "inconsistent": True,
        "secondary": [{"step": 4, "category": "wrong_query_in_agent", "check_id": "rows_match",
                       "repeat": 2}]}
    assert body["recommendation_ids"] == sorted([m2.recs["q3"], m2.recs["q3-comment"]])


def test_wi_m2_13_question_repeats_with_path_and_scores(m2):
    first, second = _ok(m2, f"/runs/{RUN_A}/questions/q3", "QuestionDetail")["repeats"]

    assert (first["repeat"], first["status"], first["observed"], first["latency_ms"]) == (
        1, "completed", True, 38000)
    assert first["path"] == [
        {"seq": 1, "kind": "step", "ref": None, "label": "Searching", "at": None},
        {"seq": 2, "kind": "citation", "ref": "page:p1", "label": "Revenue Page",
         "at": "2026-10-30T10:01:20Z"}]  # the malformed third event is skipped
    assert first["missing"] == [{"ref": "metric_view:main.finance.mv_revenue",
                                 "label": "mv_revenue", "reason": "uncited", "domain_ref": None}]
    assert first["path_reasons"] == ["no_access:app_sp.system_table_lineage.select"]
    assert first["query_items"] == [{"item_id": "i1", "sql": "SELECT 1", "source": "mcp"}]
    assert first["handoff"] == {"status": "matched", "agent_id": "a1",
                                "question_as_handed_off": "Net revenue?", "sql": "SELECT 2",
                                "statement_id": "s1"}
    assert (first["trace_id"], first["trace_status"]) == ("tr-1", "ok")
    assert [(s["check_id"], s["repeat"], s["outcome"], s["trace_id"]) for s in first["scores"]] == [
        ("citation_match", 1, "fail", "tr-1")]
    assert first["scores"][0]["evidence"]["cited"] == ["page:p1"]
    # A v1 observation: empty lists, its error, only its own repeat's scores.
    assert (second["repeat"], second["status"], second["path"], second["missing"],
            second["path_reasons"], second["trace_id"], second["handoff"]) == (
        2, "error", [], [], [], None, None)
    assert second["error"] == {"code": "timeout", "message": "No final status", "retryable": True}
    assert [(s["check_id"], s["repeat"]) for s in second["scores"]] == [("citation_match", 2)]


def test_wi_m2_13_an_errored_repeat_with_error_at_and_an_unlisted_reason_still_reads(m2):
    """observation 1.6's optional error_at is ignored; 1.5's path_reasons are an open list, so a
    code the app doesn't know (lineage_unread) is shown as itself."""
    second = json.loads(m2.warehouse.db.execute(
        "SELECT observation FROM observations WHERE question_id = 'q3' AND repeat = 2"
    ).fetchone()[0])
    doc = {**second, "error_at": "2026-10-30T10:02:30Z", "path_reasons": ["lineage_unread"]}
    m2.warehouse.db.execute(
        "UPDATE observations SET observation = ? WHERE question_id = 'q3' AND repeat = 2",
        (json.dumps(doc),))

    repeat = _ok(m2, f"/runs/{RUN_A}/questions/q3", "QuestionDetail")["repeats"][1]

    assert (repeat["status"], repeat["path_reasons"]) == ("error", ["lineage_unread"])
    assert "error_at" not in repeat


@pytest.mark.parametrize("secondary", [
    {"schema_version": 2, "items": [{"step": 4, "category": "wrong_query_in_agent",
                                     "check_id": "rows_match", "repeat": 2}]},
    {"items": [{"step": 4, "category": "x", "check_id": "rows_match", "repeat": 2}]}])
def test_wi_m2_13_secondary_of_another_schema_version_gives_no_findings(m2, secondary):
    m2.warehouse.db.execute("UPDATE diagnoses SET secondary_json = ? WHERE question_id = 'q3'",
                            (json.dumps(secondary),))
    body = _ok(m2, f"/runs/{RUN_A}/questions/q3", "QuestionDetail")
    assert body["diagnosis"]["secondary"] == []


@pytest.mark.parametrize("url", ["#snippet-a1B2", "../relative/link", ""])
def test_wi_m2_13_a_hostless_citation_url_passes_through_unchanged(m2, url):
    """architect's observation 1.1 notice: a citation url may be a hostless fragment."""
    doc = {**OBSERVATION_M2, "citations": [{"kind": "snippet", "ref": "a1B2", "label": "S",
                                            "url": url}]}
    m2.warehouse.db.execute(
        "UPDATE observations SET observation = ? WHERE question_id = 'q3' AND repeat = 1",
        (json.dumps(doc),))

    first = _ok(m2, f"/runs/{RUN_A}/questions/q3", "QuestionDetail")["repeats"][0]

    assert first["citations"] == [{"kind": "snippet", "ref": "a1B2", "label": "S", "url": url}]


def test_wi_m2_13_citation_kinds_are_the_api_enum_and_the_observation_writes_each(m2):
    """The app shows only the kinds api Citation.kind lists; each is one an observation can carry."""
    api = contract("api/openapi.yaml")["components"]["schemas"]["Citation"]
    observation = contract("package/observation.yaml")["schema"]
    observed = observation["properties"]["citations"]["items"]["properties"]["kind"]["enum"]
    assert results._CITATION_KINDS == frozenset(api["properties"]["kind"]["enum"])
    assert results._CITATION_KINDS <= frozenset(observed)


def test_wi_m2_13_not_evaluable_question_names_its_reason_and_has_no_diagnosis(m2):
    """G-REC-03, the route (the engine: test_wi_m2_09_no_evaluable_step_writes_no_diagnosis)."""
    body = _ok(m2, f"/runs/{RUN_A}/questions/q4", "QuestionDetail")

    assert (body["outcome"], body["not_evaluable_reason"], body["diagnosis"]) == (
        "not_evaluable", "repeat_error", None)
    assert body["recommendation_ids"] == []


@pytest.mark.parametrize("path", [f"/runs/{RUN_A}/questions/q9",
                                  f"/runs/{RUN_C}/questions/q3"])
def test_wi_m2_13_unknown_question_or_run_is_404(m2, path):
    assert m2.get(path).status_code == 404


# ── recommendations and their artifacts ───────────────────────

def test_wi_m2_13_recommendations_grouped_by_owner_then_lever(m2):
    body = _ok(m2, f"/runs/{RUN_A}/recommendations", "RunRecommendations")

    assert body["ready"] is True
    assert [(g["owner_role"], g["owner_ref"], [lv["lever"] for lv in g["levers"]])
            for g in body["groups"]] == [
        ("agent_author", "agent-team", ["auto_optimize_seeds"]),
        ("curator", "finance-curators", ["comment", "page"]),  # contract lever order
        ("question_set_author", "qs-authors", ["benchmark_fix"]),
    ]
    curator = body["groups"][1]["levers"]
    comment, page = curator[0]["recommendations"][0], curator[1]["recommendations"][0]
    assert (comment["category"], comment["confidence"], comment["artifact"]) == (
        "vague_context", "Possible",
        {"media_type": "application/sql", "filename": f"comment-{m2.recs['q3-comment'][:12]}.sql"})
    assert comment["open_asset_url"] == f"{HOST}/explore/data/main/finance/orders"
    # The contract's Page link (api 1.6 example), from the runtime host; response-only.
    assert page["open_asset_url"] == f"{HOST}/one/discover/pages/p1"
    stored = {r[1] for r in m2.warehouse.db.execute("PRAGMA table_info(recommendations)")}
    assert not {c for c in stored if "url" in c or "host" in c}
    assert page["evidence"]["question_ids"] == ["q3"]
    assert page["expected_effect"] == {"schema_version": 1, "question_ids": ["q3"]}
    agent = body["groups"][0]["levers"][0]["recommendations"][0]
    assert agent["open_asset_url"] == f"{HOST}/genie/rooms/a1"


@pytest.mark.parametrize(("target_ref", "url"), [
    ("table:main.finance.orders", f"{HOST}/explore/data/main/finance/orders"),
    ("metric_view:main.finance.mv", f"{HOST}/explore/data/main/finance/mv"),
    ("column:main.finance.orders.amount", f"{HOST}/explore/data/main/finance/orders"),
    ("agent:01ef", f"{HOST}/genie/rooms/01ef"),
    ("page:00000000-0000-4000-8000-000000000101",
     f"{HOST}/one/discover/pages/00000000-0000-4000-8000-000000000101"),
    ("page:a b/c?d", f"{HOST}/one/discover/pages/a%20b%2Fc%3Fd"),  # the id is encoded
    ("page:", None), ("pages:p1", None), ("xpage:p1", None),
    ("table:main.orders", None), ("column:main.finance.orders", None),
    ("domain:finance", None), ("question:q1", None), ("tables:main.finance.orders", None),
    ("table", None)])
def test_wi_m2_13_open_asset_url(target_ref, url):
    assert results.open_asset_url(target_ref, HOST) == url
    assert results.open_asset_url(target_ref, None) is None


@pytest.mark.parametrize(("which", "media_type", "ext"), [
    ("q3", "text/markdown", "md"), ("q3-comment", "application/sql", "sql"),
    ("q2", "application/json", "json"), ("q5", "text/markdown", "md")])
def test_wi_m2_13_artifact_downloads_with_the_levers_type(m2, which, media_type, ext):
    rid = m2.recs[which]
    lever = {"q3": "page", "q3-comment": "comment", "q2": "auto_optimize_seeds",
             "q5": "benchmark_fix"}[which]

    response = m2.get(f"/recommendations/{rid}/artifact")

    assert response.status_code == 200
    assert response.headers["content-type"].split(";")[0] == media_type
    assert response.headers["content-disposition"] == (
        f'attachment; filename="{lever}-{rid[:12]}.{ext}"')
    stored = m2.warehouse.db.execute(
        "SELECT proposed_content FROM recommendations WHERE recommendation_id = ?",
        (rid,)).fetchone()[0]
    assert response.text == stored


def test_wi_m2_13_unknown_recommendation_is_404(m2):
    assert m2.get(f"/recommendations/{'0' * 64}/artifact").status_code == 404


@pytest.mark.parametrize("override", [
    {"lever": "metric_view"}, {"evidence_json": "not json"},
    {"evidence_json": json.dumps({"schema_version": 2, "category": "x"})},
    {"evidence_json": json.dumps({"schema_version": 1})}, {"reach": "galaxy"},
    {"confidence": "Likely: definition sufficient"}, {"verification_status": "Verified"},
    {"expected_effect_json": json.dumps({"schema_version": 3, "question_ids": ["q1"]})},
    {"prerequisites_json": "[]"}])
def test_wi_m2_13_a_row_the_contract_rejects_is_502_never_a_default(m2, override):
    row = {"lever": "page", "action": "create_page", "target_ref": "page:zz",
           "category": "missing_context", "owner_role": "curator", "owner_ref": "c",
           "question_ids": ["q1"], **override}
    rid = insert_recommendation(m2.warehouse, RUN_A, **row)

    listed = m2.get(f"/runs/{RUN_A}/recommendations")
    artifact = m2.get(f"/recommendations/{rid}/artifact")

    # The step and the class only: a row's text never reaches the reply.
    assert listed.status_code == 502, listed.text
    assert listed.json()["detail"] == "Reading recommendations failed: RowError"
    assert artifact.status_code == 502, artifact.text
    assert rid not in listed.text


@pytest.mark.parametrize("effect", [
    json.dumps({"schema_version": 1, "question_ids": "q1"}), json.dumps({"schema_version": 1}),
    "not json"])
def test_wi_m2_13_an_unreadable_expected_effect_fails_the_scorecard_and_question(m2, effect):
    insert_recommendation(
        m2.warehouse, RUN_A, lever="page", action="create_page", target_ref="page:zz",
        category="missing_context", owner_role="curator", owner_ref="c", question_ids=["q1"],
        expected_effect_json=effect)

    assert m2.get(f"/runs/{RUN_A}/scorecard").status_code == 502
    assert m2.get(f"/runs/{RUN_A}/questions/q3").status_code == 502


def test_wi_m2_13_recommendations_not_ready_while_running(m2):
    m2.warehouse.db.execute("UPDATE runs SET status = 'running' WHERE run_id = ?", (RUN_A,))
    body = _ok(m2, f"/runs/{RUN_A}/recommendations", "RunRecommendations")
    assert (body["ready"], body["groups"], body["status"]) == (False, [], "running")


# ── compare ───────────────────────────────────────────────────

def test_wi_m2_13_compare_measures_and_questions(m2):
    seed_run_b(m2.warehouse)

    body = _ok(m2, f"/runs/{RUN_A}/compare?with={RUN_B}", "RunComparison")

    assert (body["run_id"], body["with_run_id"], body["question_set_ref"],
            body["question_set_version"]) == (RUN_A, RUN_B, REF, VERSION)
    deltas = {m["id"]: m for m in body["measures"]}
    assert list(deltas) == [m[0] for m in results.MEASURES]
    accuracy = deltas["answer_accuracy"]
    assert (accuracy["run"], accuracy["with"], accuracy["delta_pts"]) == (
        {"value": 0.25, "evaluable": 4, "total": 6},  # diagnosis 1.32: q1's failed route makes it wrong
        {"value": 0.2, "evaluable": 5, "total": 6}, 5.0)
    # RUN_B has no citation, consistency or diagnosis rows: nothing to compare.
    for measure_id in ("source_quality", "consistency", "fix_confidence",
                       "conversation_quality", "context_readiness"):
        assert deltas[measure_id]["delta_pts"] is None, measure_id
    assert [(q["question_id"], q["run_outcome"], q["with_outcome"], q["change"])
            for q in body["questions"]] == [
        ("q1", "fail", "fail", "unchanged"), ("q2", "fail", "pass", "flipped_to_fail"),
        ("q3", "fail", "fail", "unchanged"), ("q4", "not_evaluable", "not_evaluable", "unchanged"),
        ("q5", "fail", None, "coverage_changed"), ("q6", None, "fail", "coverage_changed"),
        ("q7", "pass", "fail", "flipped_to_pass")]


def test_wi_m2_13_compare_with_an_unready_run_has_no_measure_deltas(m2):
    seed_run_b(m2.warehouse, status="running")
    body = _ok(m2, f"/runs/{RUN_A}/compare?with={RUN_B}", "RunComparison")
    assert all(m["delta_pts"] is None for m in body["measures"])
    assert body["measures"][0]["with"] == {"value": None, "evaluable": 0, "total": 6}


_VERSIONS = ("These runs used different versions of {} ({} and {}), so they aren't "
             "compared like for like.")


# api 1.13: one set is the scope key <s> and the set kind; its versions are compared
# by label, or, with neither labelled, by question_set_version. The detail shows the scope in
# the form the newest YAML run of its <s> recorded, else <s> (question_set 1.4).
@pytest.mark.parametrize(("ref", "version", "detail"), [
    (REF, "0" * 64,
     _VERSIONS.format("finance_revenue", "an unnamed version", "an unnamed version")),
    (REF, None, _VERSIONS.format("finance_revenue", "an unnamed version", "an unnamed version")),
    # A YAML run with no experiment folder is labelled from its file's SHA-256.
    (f"{QS_DIR}/finance.yaml", VERSION,
     _VERSIONS.format("finance-revenue", "an unnamed version", "vb5bb9d80"))])
def test_wi_m2_13_compare_a_different_version_is_409(m2, ref, version, detail):
    """G-JDG-08: never like for like across versions."""
    seed_run_b(m2.warehouse, ref=ref, version=version)

    response = m2.get(f"/runs/{RUN_A}/compare?with={RUN_B}")

    assert response.status_code == 409
    assert response.json() == {"detail": detail}


def test_wi_m2_13_compare_a_different_set_is_409(m2):
    seed_run_b(m2.warehouse)
    m2.warehouse.db.execute("UPDATE runs SET scope = 'ops' WHERE run_id = ?", (RUN_B,))

    response = m2.get(f"/runs/{RUN_A}/compare?with={RUN_B}")

    assert response.status_code == 409
    assert response.json() == {"detail": "The two runs used different question sets or versions"}


def test_wi_m2_13_compare_two_plain_datasets_of_one_set_and_digest_is_200(m2):
    # api 1.13: same scope and kind, neither labelled, equal question_set_version: like for
    # like, though the names differ (before 1.13 a different ref was a 409).
    seed_run_b(m2.warehouse, ref=f"{CATALOG}.{SCHEMA}.dataset_other")
    body = _ok(m2, f"/runs/{RUN_A}/compare?with={RUN_B}", "RunComparison")
    assert (body["question_set_ref"], body["question_set_version"]) == (REF, VERSION)


@pytest.mark.parametrize("both_null", [False, True])
def test_wi_m2_13_compare_when_this_runs_version_is_null_is_409(m2, both_null):
    seed_run_b(m2.warehouse, version=None if both_null else VERSION)
    m2.warehouse.db.execute("UPDATE runs SET question_set_version = NULL WHERE run_id = ?",
                            (RUN_A,))
    assert m2.get(f"/runs/{RUN_A}/compare?with={RUN_B}").status_code == 409


@pytest.mark.parametrize("pair", [(RUN_A, RUN_D), (RUN_D, RUN_A)])
def test_wi_m2_13_compare_an_unknown_run_is_404(m2, pair):
    assert m2.get(f"/runs/{pair[0]}/compare?with={pair[1]}").status_code == 404


# ── report, POST /runs job parameters ─────────────────────────

REPORT_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/raw/{RUN_A}/report.md"


def test_wi_m2_13_report_of_a_finished_run(m2):
    m2.ws.files_content[REPORT_PATH] = b"# Run report\n\nAnswer accuracy: 60%\n"

    body = _ok(m2, f"/runs/{RUN_A}/report", "RunReport")

    assert body == {"run_id": RUN_A, "status": "succeeded",
                    "report": "# Run report\n\nAnswer accuracy: 60%\n", "report_ref": REPORT_PATH}


@pytest.mark.parametrize("status", ["queued", "running"])
def test_wi_m2_13_report_of_a_running_run_is_null_with_its_status(m2, status):
    m2.ws.files_content[REPORT_PATH] = b"stale"
    m2.warehouse.db.execute("UPDATE runs SET status = ? WHERE run_id = ?", (status, RUN_A))

    body = _ok(m2, f"/runs/{RUN_A}/report", "RunReport")

    assert body == {"run_id": RUN_A, "status": status, "report": None, "report_ref": None}
    assert not any(c == "files.download" for c in m2.ws.calls)


def test_wi_m2_13_report_file_missing_is_null(m2):
    body = _ok(m2, f"/runs/{RUN_A}/report", "RunReport")
    assert (body["report"], body["report_ref"]) == (None, None)


def test_wi_m2_13_report_read_failure_is_502(m2):
    m2.ws.fail.add("files_download")
    assert m2.get(f"/runs/{RUN_A}/report").status_code == 502


START = {"question_set_ref": f"{QS_DIR}/finance.yaml"}
M1_KEYS = {"run_id", "catalog", "schema", "question_set_ref", "repeats", "concurrency",
           "warehouse_id"}  # job_params 1.6: no eval_identity
M2_SETTINGS = {"G1E_LLM_ENDPOINT": "databricks-claude", "G1E_EXPERIMENT_FOLDER":
               f"/Users/{APP_ID}/genie-one-eval"}


def _sent(rig) -> dict:
    response = rig.post("/runs", json=START)
    assert response.status_code == 200, response.text
    return rig.ws.run_now_calls[-1]["job_parameters"]


def _set(rig, **values):
    for name in ("G1E_LLM_ENDPOINT", "LLM_MODEL", "G1E_EXPERIMENT_FOLDER"):
        rig.monkeypatch.delenv(name, raising=False)
    for name, value in values.items():
        rig.monkeypatch.setenv(name, value)


def test_wi_m2_13_run_now_gets_the_m2_parameters_the_job_declares(g1e):
    _set(g1e, **M2_SETTINGS)
    g1e.ws.job_parameters += ["llm_endpoint", "experiment_folder"]

    params = _sent(g1e)

    assert set(params) == M1_KEYS | {"llm_endpoint", "experiment_folder"}
    assert (params["llm_endpoint"], params["experiment_folder"]) == (
        "databricks-claude", f"/Users/{APP_ID}/genie-one-eval")
    assert "eval_identity" not in params  # job_params 1.6: the job names no identity
    assert set(params) <= set(g1e.ws.job_parameters)  # every key sent is declared
    declared = contract("package/job_params.yaml")["schema"]["properties"]
    for key, value in params.items():
        assert key in declared
        if "pattern" in declared[key]:
            assert __import__("re").match(declared[key]["pattern"], value), key
    [row] = g1e.warehouse.rows("runs")
    # The job names no identity; the run's row records the asking group's kind, "group".
    assert row["eval_identity"] == "group"
    assert json.loads(row["config_json"])["eval_identity"] == "group"


def test_wi_m2_13_an_early_deploy_still_starts_m1_style_runs(g1e):
    """Settings set, but the job (before) declares only the keys."""
    _set(g1e, **M2_SETTINGS)

    params = _sent(g1e)

    assert set(params) == M1_KEYS
    assert "eval_identity" not in params  # job_params 1.6


def test_wi_m2_13_empty_settings_send_nothing_extra(g1e):
    _set(g1e)
    g1e.ws.job_parameters += ["llm_endpoint", "experiment_folder"]
    assert set(_sent(g1e)) == M1_KEYS


@pytest.mark.parametrize(("declared", "sent"), [
    (["llm_endpoint"], {"llm_endpoint"}),
    (["experiment_folder", "eval_secret_scope"], {"experiment_folder"}),  # The scope is never sent
    (["llm_endpointx", "eval_secret"], set()),  # near-miss names are not declarations
])
def test_wi_m2_13_each_key_goes_only_where_declared(g1e, declared, sent):
    _set(g1e, **M2_SETTINGS)
    g1e.ws.job_parameters += declared

    params = _sent(g1e)

    assert set(params) - M1_KEYS == sent
    assert "eval_identity" not in params  # job_params 1.6


def test_wi_m2_13_llm_endpoint_falls_back_to_llm_model(g1e):
    from backend.services import genie_one_eval_jobs as jobs

    # This test starts the set twice; the first job run has ended by the second start.
    g1e.monkeypatch.setattr(jobs, "job_run_ended", lambda job_run_id: True)
    _set(g1e, LLM_MODEL="databricks-llama")
    g1e.ws.job_parameters += ["llm_endpoint"]
    assert _sent(g1e)["llm_endpoint"] == "databricks-llama"
    _set(g1e, LLM_MODEL="databricks-llama", G1E_LLM_ENDPOINT="databricks-claude")
    assert _sent(g1e)["llm_endpoint"] == "databricks-claude"


def test_wi_m2_13_unreadable_job_sends_the_m1_set(g1e):
    _set(g1e, **M2_SETTINGS)
    g1e.ws.job_parameters += ["llm_endpoint", "experiment_folder"]
    original = g1e.ws._jobs_get
    calls = []

    def flaky(job_id):  # the job probe's read succeeds; the start's own read fails
        calls.append(job_id)
        if len(calls) > 1:
            raise RuntimeError("jobs.get failed")
        return original(job_id)

    g1e.monkeypatch.setattr(g1e.ws, "_jobs_get", flaky)
    assert set(_sent(g1e)) == M1_KEYS


# ── access on every route ──────────────────────────────────

M2_PATHS = [
    f"/runs/{RUN_A}/questions/q3", f"/runs/{RUN_A}/scorecard", f"/runs/{RUN_A}/recommendations",
    f"/runs/{RUN_A}/report", f"/runs/{RUN_A}/compare?with={RUN_A}",
]


def test_wi_m2_13_every_m2_route_answers_an_admin_with_200(m2):
    paths = M2_PATHS + [f"/recommendations/{m2.recs['q3']}/artifact"]
    assert len(paths) == len([op for ops in _DOC.get("paths", {}).values()
                              for op in ops.values() if op.get("x-filled-by") == "WI-M2-13"])
    for path in paths:
        response = m2.get(path)
        assert response.status_code == 200, (path, response.text)


@pytest.mark.parametrize("path", M2_PATHS)
def test_wi_m2_13_every_m2_route_refuses_outside_the_group_before_reading(m2, path):
    m2.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")
    before = len(m2.warehouse.statements)

    assert m2.get(path, headers=OTHER).status_code == 403
    assert len(m2.warehouse.statements) == before


@pytest.mark.parametrize("path", M2_PATHS)
def test_wi_m2_13_every_m2_route_is_404_with_the_flag_off(m2, path):
    m2.monkeypatch.setenv("GENIE_ONE_EVAL_ENABLED", "false")
    assert m2.get(path).status_code == 404


# ── the reference-data checklist row ──────────────────────────

REFERENCE = "app_sp.reference_data.select"


def _reference_row(rig) -> dict:
    body = rig.get("/config", params={"refresh": "true"}).json()
    return next(g for g in body["grants"] if g["id"] == REFERENCE)


def _record(rig, run_id: str, started_at: str, access, *, raw: str | None = None) -> None:
    config = {"schema_version": 1, "preflight": {"reference_access": access}}
    insert_run(rig.warehouse, run_id, started_at=started_at, config=config)
    if raw is not None:
        rig.warehouse.db.execute("UPDATE runs SET config_json = ? WHERE run_id = ?",
                                 (raw, run_id))


@pytest.fixture
def runs_only(g1e):
    g1e.warehouse.create_contract_tables("runs")
    return g1e


def test_wi_m2_13_reference_row_before_any_run(g1e):
    row = _reference_row(g1e)
    assert (row["status"], row["source"], row["recorded_run_id"], row["recorded_at"],
            row["required"]) == ("unknown", "run", None, None, False)
    assert row["object"] == "objects read by each question set's reference_sql"


def test_wi_m2_13_reference_row_ok_from_the_newest_run(runs_only):
    _record(runs_only, RUN_A, "2026-10-30T09:00:00+00:00",
            [{"question_id": "q1", "status": "no_access", "object": "main.hr.salaries"}])
    _record(runs_only, RUN_B, "2026-10-30T10:00:00+00:00",
            [{"question_id": "q1", "status": "ok", "object": "main.finance.orders"},
             {"question_id": "q2", "status": "ok", "object": "main.finance.refunds"}])

    row = _reference_row(runs_only)

    assert (row["status"], row["recorded_run_id"], row["recorded_at"]) == (
        "ok", RUN_B, "2026-10-30T10:00:00Z")
    assert row["object"] == "objects read by each question set's reference_sql"


def test_wi_m2_13_reference_row_missing_names_the_objects(runs_only):
    _record(runs_only, RUN_A, "2026-10-30T10:00:00+00:00", [
        {"question_id": "q1", "status": "ok", "object": "main.finance.orders"},
        {"question_id": "q2", "status": "no_access", "object": "main.hr.salaries"},
        {"question_id": "q3", "status": "no_access", "object": "main.hr.bonuses"},
        {"question_id": "q4", "status": "no_access", "object": "other.ops.tickets"},
        {"question_id": "q5", "status": "failed", "object": "main.finance.broken"}])

    row = _reference_row(runs_only)
    body = runs_only.get("/config").json()

    assert row["status"] == "missing"
    assert row["object"] == "main.hr.bonuses, main.hr.salaries, other.ops.tickets"
    assert row["grant_sql"] == "\n".join([
        f"GRANT USE CATALOG ON CATALOG `main` TO `{APP_ID}`;",
        f"GRANT USE CATALOG ON CATALOG `other` TO `{APP_ID}`;",
        f"GRANT USE SCHEMA, SELECT ON SCHEMA `main`.`hr` TO `{APP_ID}`;",
        f"GRANT USE SCHEMA, SELECT ON SCHEMA `other`.`ops` TO `{APP_ID}`;"])
    assert body["can_start"] is True  # optional, and from a run: never blocks Start
    assert runs_only.post("/runs", json=START).status_code == 200


def test_wi_m2_13_reference_sql_for_a_name_that_isnt_plain_is_an_instruction(runs_only):
    _record(runs_only, RUN_A, "2026-10-30T10:00:00+00:00", [
        {"question_id": "q1", "status": "no_access", "object": "main.hr.salaries; DROP x"},
        {"question_id": "q2", "status": "no_access", "object": "`main`.`hr`.`bonuses`"}])

    sql = _reference_row(runs_only)["grant_sql"]

    assert sql.splitlines() == [
        f"GRANT USE CATALOG ON CATALOG `main` TO `{APP_ID}`;",
        f"GRANT USE SCHEMA, SELECT ON SCHEMA `main`.`hr` TO `{APP_ID}`;",
        "-- Give the app service principal USE CATALOG, USE SCHEMA and SELECT on "
        "main.hr.salaries; DROP x."]


def test_wi_m2_13_a_newline_in_a_stored_name_stays_inside_the_comment(runs_only):
    _record(runs_only, RUN_A, "2026-10-30T10:00:00+00:00", [
        {"question_id": "q1", "status": "no_access", "object": "main.hr.x\nDROP TABLE main.hr.y"}])

    lines = _reference_row(runs_only)["grant_sql"].splitlines()

    assert lines == ["-- Give the app service principal USE CATALOG, USE SCHEMA and SELECT on "
                     "main.hr.x DROP TABLE main.hr.y."]
    assert all(line.startswith(("GRANT ", "-- ")) for line in lines)


@pytest.mark.parametrize("access", [
    [], "ok", [{"question_id": "q1", "status": "failed", "object": "main.a.b"}],
    [{"question_id": "q1", "status": "ok", "object": "main.a.b"},
     {"question_id": "q2", "status": "failed", "object": "main.a.c"}],
    [{"question_id": "q1", "status": "OK", "object": "main.a.b"}], ["ok"], None])
def test_wi_m2_13_reference_row_that_cant_tell_is_unknown_never_ok(runs_only, access):
    _record(runs_only, RUN_A, "2026-10-30T09:00:00+00:00",
            [{"question_id": "q1", "status": "ok", "object": "main.a.b"}])
    _record(runs_only, RUN_B, "2026-10-30T10:00:00+00:00", access)

    row = _reference_row(runs_only)

    assert (row["status"], row["recorded_run_id"]) == ("unknown", RUN_B)


def test_wi_m2_13_reference_row_unreadable_newest_is_unknown_never_an_older_ok(runs_only):
    _record(runs_only, RUN_A, "2026-10-30T09:00:00+00:00",
            [{"question_id": "q1", "status": "ok", "object": "main.a.b"}])
    _record(runs_only, RUN_B, "2026-10-30T10:00:00+00:00", None,
            raw='{"schema_version": 1, "preflight": {"reference_access": [{"status": "o')

    row = _reference_row(runs_only)

    assert (row["status"], row["recorded_run_id"], row["recorded_at"]) == (
        "unknown", RUN_B, "2026-10-30T10:00:00Z")


def _false_positive_id(i: int) -> str:
    return f"{i:08d}-0000-4000-8000-000000000000"


@pytest.mark.parametrize("false_positives", [5, 6, 12])
@pytest.mark.parametrize(("grant_id", "key", "record", "expected"), [
    (REFERENCE, "reference_access",
     [{"question_id": "q1", "status": "no_access", "object": "main.hr.salaries"}], "missing"),
])
def test_wi_m2_13_an_older_record_behind_many_false_positives_still_decides(
        runs_only, false_positives, grant_id, key, record, expected):
    """reviewer r1: five newer configs that only mention the name hid the real record."""
    config = {"schema_version": 1, "preflight": {key: record}}
    insert_run(runs_only.warehouse, RUN_A, started_at="2026-10-29T09:00:00+00:00", config=config)
    for i in range(false_positives):  # newer, readable, and no record: the LIKE matches text
        insert_run(runs_only.warehouse, _false_positive_id(i),
                   started_at=f"2026-10-30T{10 + i:02d}:00:00+00:00",
                   config={"schema_version": 1, "notes": f"{key} skipped this time"})

    body = runs_only.get("/config", params={"refresh": "true"}).json()
    row = next(g for g in body["grants"] if g["id"] == grant_id)

    assert (row["status"], row["recorded_run_id"], row["recorded_at"]) == (
        expected, RUN_A, "2026-10-29T09:00:00Z")
    reads = [s for s in runs_only.warehouse.statements if f"'%{key}%'" in s]
    assert len(reads) == false_positives // 5 + 1  # pages of 5, none past the record


def test_wi_m2_13_an_unreadable_record_behind_false_positives_is_still_unknown(runs_only):
    """Skipping readable non-records never skips an unreadable one: it decides, unknown."""
    _record(runs_only, RUN_A, "2026-10-29T08:00:00+00:00",
            [{"question_id": "q1", "status": "ok", "object": "main.a.b"}])
    _record(runs_only, RUN_B, "2026-10-29T09:00:00+00:00", None,
            raw='{"preflight": {"reference_access": [')
    for i in range(7):
        insert_run(runs_only.warehouse, _false_positive_id(i),
                   started_at=f"2026-10-30T{10 + i:02d}:00:00+00:00",
                   config={"schema_version": 1, "notes": "reference_access skipped"})

    row = _reference_row(runs_only)

    assert (row["status"], row["recorded_run_id"]) == ("unknown", RUN_B)


def test_wi_m2_13_reference_row_skips_runs_that_only_mention_the_name(runs_only):
    _record(runs_only, RUN_A, "2026-10-30T09:00:00+00:00",
            [{"question_id": "q1", "status": "ok", "object": "main.a.b"}])
    insert_run(runs_only.warehouse, RUN_B, started_at="2026-10-30T10:00:00+00:00",
               config={"schema_version": 1, "notes": "reference_access skipped"})

    assert _reference_row(runs_only)["status"] == "ok"


# ── GET /runs?question_set_ref, for compare) ──────────────────

def test_wi_m2_13_runs_filtered_by_question_set_exactly(g1e):
    g1e.warehouse.create_contract_tables()
    insert_run(g1e.warehouse, RUN_A, started_at="2026-10-30T10:00:00+00:00")
    insert_run(g1e.warehouse, RUN_B, started_at="2026-10-30T11:00:00+00:00")
    insert_run(g1e.warehouse, RUN_C, ref=REF + "_v2", started_at="2026-10-30T12:00:00+00:00")
    insert_run(g1e.warehouse, RUN_D, ref=f"{QS_DIR}/finance.yaml")
    insert_run(g1e.warehouse, RUN_E, ref=REF.upper())

    filtered = g1e.get("/runs", params={"question_set_ref": REF}).json()
    everything = g1e.get("/runs").json()

    assert [r["run_id"] for r in filtered] == [RUN_B, RUN_A]  # newest first, exact match
    assert len(everything) == 5
