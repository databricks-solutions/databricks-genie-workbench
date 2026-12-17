"""Section 3 P0 backend parity tests:
1. Passing main question + failing holdout across run_detail, scorecard, scorecard/by-level,
   question_detail, and run_recommendations — verifying exact distinct population denominators.
2. Genuine historical drift: mutate underlying `scores.outcome` AFTER publication commit and verify
   ALL backend API surfaces stay 100% locked to the committed publication (zero recomputation drift).
3. Uncommitted verification row guard: a verification row pointing to an uncommitted marked retest
   run is NEVER exposed as authoritative.
"""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from uuid import UUID

import pytest
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.score import Score
from genie_one_eval.report.scorecard import measures_from_published
from genie_one_eval.rules.proposal import proposal_hash
from genie_one_eval.rules.published_results import (
    PUBLICATION_SCHEMA_VERSION,
    build_publication,
)

from backend.services import genie_one_eval_access as access
from backend.services import genie_one_eval_redaction as redaction
from backend.services import genie_one_eval_results as results
from backend.services import genie_one_eval_scorecard as levels
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_settings import load_settings
from backend.tests._g1e_fakes import CATALOG, MEMBER, OTHER, SCHEMA, g1e  # noqa: F401
from backend.tests._g1e_m2_fixtures import insert_diagnosis, insert_recommendation
from backend.tests.test_g1e_task3_review_read_model import (
    ADMIN,
    TABLE_CITED_SECRET,
    _commit_warehouse_publication,
    _insert_obs,
    _insert_run,
    _obs_doc,
    _score,
    _seed_clean_legacy_run,
)

RUN_MAIN = "00000000-0000-4000-8000-00000000d301"
RUN_RETEST_UNCOMMITTED = "00000000-0000-4000-8000-00000000d302"
T0 = datetime(2026, 12, 14, 12, 0, tzinfo=timezone.utc)


def _stage_publication(wh, pub) -> None:
    for qr in pub.question_rows:
        wh.insert("question_evaluation_results", **qr)
    for mr in pub.measure_rows:
        wh.insert("run_evaluation_results", **mr)
    wh.db.execute(
        "UPDATE runs SET publication_required_version = ?, publication_id = ?, publication_meta_json = ? WHERE run_id = ?",
        (PUBLICATION_SCHEMA_VERSION, pub.publication_id, pub.meta_json, pub.run_id),
    )


def test_backend_authoritative_parity_main_pass_holdout_fail_and_genuine_score_drift(g1e) -> None:  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    _insert_run(wh, RUN_MAIN, repeats=1)
    wh.db.execute(
        "UPDATE runs SET scope_id = ?, scope_version = ?, benchmark_version = ? WHERE run_id = ?",
        ("scope-parity", 1, 1, RUN_MAIN),
    )

    from backend.tests._g1e_scorecard_rig import EXAMPLE as BENCHMARK_ITEM_EXAMPLE
    from backend.tests._g1e_scorecard_rig import iid

    q_main_id = iid("main-pass")
    q_hold_id = iid("holdout-fail")

    q_rows = [
        {
            "run_id": RUN_MAIN,
            "question_id": q_main_id,
            "kind": "target",
            "question": "How many flights in Year 1?",
            "persona": "base",
            "expectations_json": json.dumps({"reference_sql": "SELECT 1", "key_strength": "certified"}),
        },
        {
            "run_id": RUN_MAIN,
            "question_id": q_hold_id,
            "kind": "target",
            "question": "Holdout flight count?",
            "persona": "base",
            "expectations_json": json.dumps({"reference_sql": "SELECT 2", "key_strength": "certified", "holdout": True}),
        },
    ]
    for qr in q_rows:
        wh.insert("questions", **qr)
    # Seed benchmark_items using the canonical contract shape so /scorecard/by-level resolves levels + holdout cleanly.
    for item_id, holdout in ((q_main_id, False), (q_hold_id, True)):
        wh.insert(
            "benchmark_items",
            scope_id="scope-parity",
            benchmark_version=1,
            item_id=item_id,
            scope_version=1,
            question=f"Q {item_id}",
            restatement=f"Restated {item_id}",
            item_kind="keyed",
            expect="answer",
            golden_route_json=json.dumps(BENCHMARK_ITEM_EXAMPLE["golden_route"]),
            key_strength="certified",
            provenance=json.dumps(BENCHMARK_ITEM_EXAMPLE["provenance"]),
            pattern_id="revenue.net_revenue:comparison",
            qualification_json=json.dumps(BENCHMARK_ITEM_EXAMPLE["qualification"]),
            holdout=holdout,
            review="auto_qualified",
            retired_reason=None,
            created_at=T0.isoformat(),
            turns_json=None,
        )

    obs_main = _obs_doc(RUN_MAIN, q_main_id, 1)
    obs_hold = _obs_doc(RUN_MAIN, q_hold_id, 1)
    _insert_obs(wh, RUN_MAIN, q_main_id, 1, obs_main)
    _insert_obs(wh, RUN_MAIN, q_hold_id, 1, obs_hold)

    wh.insert("scores", **(_score(q_main_id, "rows_match", "pass") | {"run_id": RUN_MAIN}))
    wh.insert("scores", **(_score(q_hold_id, "rows_match", "fail", reason="rows_differ") | {"run_id": RUN_MAIN}))

    pub = build_publication(
        run={
            "run_id": RUN_MAIN,
            "status": "succeeded",
            "repeats": 1,
            "scope_id": "scope-parity",
            "scope_version": 1,
            "benchmark_version": 1,
            "question_set_ref": "parity_set",
            "question_set_version": "1",
            "config_json": json.dumps({}),
        },
        questions=q_rows,
        scores=[
            Score(run_id=RUN_MAIN, question_id=q_main_id, repeat=0, check_id="rows_match", outcome="pass", grader_kind="exact"),
            Score(run_id=RUN_MAIN, question_id=q_hold_id, repeat=0, check_id="rows_match", outcome="fail", reason="rows_differ", grader_kind="exact"),
        ],
        observations=[
            Observation(run_id=RUN_MAIN, question_id=q_main_id, repeat=1, identity="app", status="completed", polls=1, final_answer="1", asked_at=T0),
            Observation(run_id=RUN_MAIN, question_id=q_hold_id, repeat=1, identity="app", status="completed", polls=1, final_answer="99", asked_at=T0),
        ],
        diagnoses=[],
        recommendations=[],
        published_at=T0,
        status="succeeded",
    )
    _stage_publication(wh, pub)

    # A concurrent candidate may already have replaced report.md before the
    # compare-and-swap. Never present its text as the committed revision.
    path = f"/Volumes/{CATALOG}/{SCHEMA}/raw/{RUN_MAIN}/report.md"
    report_url = f"/api/genie-one-eval/runs/{RUN_MAIN}/report"
    for revision in ("b" * 64, pub.publication_id):
        report = f"# Genie One Eval report: run {RUN_MAIN}\n\nPublication: `{revision}`\n\nResults\n"
        g1e.ws.files_content[path] = report.encode()
        response = g1e.client.get(report_url, headers=ADMIN)
        assert response.status_code == 200
        assert response.json()["report"] == (report if revision == pub.publication_id else None)

    # A good historical file at the shared path must never mask a missing or
    # corrupt revision. Test the real route, including the serialized reference.
    import hashlib

    body = (report + "Winner\n").encode()
    digest = hashlib.sha256(body).hexdigest()
    pinned_path = path.replace("report.md", f"report-{digest}.md")
    wh.db.execute("UPDATE runs SET publication_meta_json=json_set(publication_meta_json,"
                  "'$.output_version',1,'$.report_sha256',?) WHERE run_id=?", (digest, RUN_MAIN))
    for data in (None, body + b"changed", body):
        if data:
            g1e.ws.files_content[pinned_path] = data
        reply = g1e.client.get(report_url, headers=ADMIN).json()
        assert reply["report_ref"] == (pinned_path if data == body else None)
        assert reply["report"] == (body.decode() if data == body else None)

    # GENUINE HISTORICAL DRIFT: mutate underlying raw `scores.outcome` AFTER commit!
    # Flip q_main_id from 'pass' -> 'fail' and q_hold_id from 'fail' -> 'pass'.
    wh.db.execute(
        "UPDATE scores SET outcome = 'fail', reason = 'rows_differ' WHERE run_id = ? AND question_id = ?",
        (RUN_MAIN, q_main_id),
    )
    wh.db.execute(
        "UPDATE scores SET outcome = 'pass', reason = NULL WHERE run_id = ? AND question_id = ?",
        (RUN_MAIN, q_hold_id),
    )

    # 1. Scorecard (main overall cohort): MUST stay 1/1 = 1.0 despite flipped raw scores!
    sc = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_MAIN}/scorecard", headers=ADMIN)
    assert sc.status_code == 200
    sc_body = sc.json()
    assert sc_body["publication"]["source"] == "published"
    acc = next(m for m in sc_body["measures"] if m["id"] == "answer_accuracy")
    assert (acc["status"], acc["value"], acc["evaluable"], acc["total"], acc["failed_question_ids"]) == (
        "computed", 1.0, 1, 1, [],
    )

    # 2. Level scorecard (distinct main vs holdout populations!):
    # Main headline = 1/1; Holdout slice = 0/1 — BOTH immune to flipped raw scores!
    lv = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_MAIN}/scorecard/by-level", headers=ADMIN)
    assert lv.status_code == 200
    lv_body = lv.json()
    assert lv_body["ready"] is True
    assert lv_body["headline"]["value"] == 1.0
    assert lv_body["headline"]["evaluable"] == 1
    assert lv_body["headline"]["total"] == 1
    hold_cert = next(x for x in lv_body["held_out"]["by_level"] if x["level"] == "certified")
    assert hold_cert["value"] == 0.0
    assert hold_cert["evaluable"] == 1
    assert hold_cert["total"] == 1

    # 3. Run detail: run summary + QuestionResult.answer_outcome AND outcome stay locked to publication!
    rd = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_MAIN}", headers=ADMIN)
    assert rd.status_code == 200
    rd_body = rd.json()
    assert rd_body["publication"]["source"] == "published"
    assert rd_body["run"]["answer_accuracy"] == {"value": 1.0, "evaluable": 1, "total": 1}
    assert rd_body["run"]["questions_passed"] == 1
    assert rd_body["run"]["headline"]["right"] == 1
    assert rd_body["run"]["headline"]["evaluable"] == 1
    assert rd_body["run"]["headline"]["value"] == 1.0
    assert rd_body["run"]["headline"]["wrong_question_ids"] == []
    by_q = {q["question_id"]: q for q in rd_body["questions"]}
    assert by_q[q_main_id]["answer_outcome"] == "pass"
    assert by_q[q_main_id]["outcome"] == "pass"
    assert by_q[q_hold_id]["answer_outcome"] == "fail"
    assert by_q[q_hold_id]["outcome"] == "fail"

    # 3b. Run list (/runs): summary stays locked to publication despite flipped raw scores!
    rl = g1e.client.get("/api/genie-one-eval/runs", headers=ADMIN)
    assert rl.status_code == 200
    listed = next(r for r in rl.json() if r["run_id"] == RUN_MAIN)
    assert listed["answer_accuracy"] == {"value": 1.0, "evaluable": 1, "total": 1}
    assert listed["questions_passed"] == 1
    assert listed["headline"]["right"] == 1
    assert listed["headline"]["evaluable"] == 1

    # 4. Question detail: answer_outcome AND outcome stay locked to publication!
    qd_main = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_MAIN}/questions/{q_main_id}", headers=ADMIN).json()
    assert qd_main["answer_outcome"] == "pass"
    assert qd_main["outcome"] == "pass"
    assert qd_main["review_findings"] == []

    qd_hold = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_MAIN}/questions/{q_hold_id}", headers=ADMIN).json()
    assert qd_hold["answer_outcome"] == "fail"
    assert qd_hold["outcome"] == "fail"
    for summary in (listed, rd_body["run"]):
        assert (summary["questions_total"], summary["questions_evaluable"], summary["questions_passed"]) == (2, 2, 1)
    for result in (by_q[q_main_id], qd_main):
        assert [(c["check_id"], c["outcome"], c["reason"]) for c in result["checks"]] == [
            ("rows_match", "pass", None),
        ]
    for result in (by_q[q_hold_id], qd_hold):
        assert [(c["check_id"], c["outcome"], c["reason"]) for c in result["checks"]] == [
            ("rows_match", "fail", "rows_differ"),
        ]

    # 5. Recommendations?include_review=true: holdout investigate suppressed from queue, clean_confirmed=False!
    recs = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_MAIN}/recommendations?include_review=true", headers=ADMIN).json()
    assert recs["publication"]["source"] == "published"
    assert recs["review"]["holdout_present"] is True
    assert recs["review"]["clean_confirmed"] is False
    assert recs["review"]["items"] == []

    # The compare route must use the same recorded population and question outcomes.
    _insert_run(wh, RUN_RETEST_UNCOMMITTED, repeats=1)
    for q in q_rows:
        wh.insert("questions", **(q | {"run_id": RUN_RETEST_UNCOMMITTED}))
        wh.insert("scores", **(_score(q["question_id"], "rows_match", "fail") | {"run_id": RUN_RETEST_UNCOMMITTED}))
    comparison = g1e.client.get(
        f"/api/genie-one-eval/runs/{RUN_MAIN}/compare?with={RUN_RETEST_UNCOMMITTED}", headers=ADMIN,
    )
    assert comparison.status_code == 200, comparison.text
    body = comparison.json()
    assert next(m["run"] for m in body["measures"] if m["id"] == "answer_accuracy") == {
        "value": 1.0, "evaluable": 1, "total": 1,
    }
    assert {q["question_id"]: q["run_outcome"] for q in body["questions"]} == {
        q_main_id: "pass", q_hold_id: "fail",
    }
    # A subsequent edit to source membership or late check is not a re-publication.
    wh.db.execute("UPDATE benchmark_items SET holdout = 1 - holdout WHERE scope_id='scope-parity'")
    wh.insert("scores", **(_score(q_hold_id, "source_certified", "pass") | {"run_id": RUN_MAIN}))
    wh.insert("scores", **(_score(q_main_id, "source_certified", "pass") | {"run_id": RUN_MAIN}))
    revised = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_MAIN}/scorecard/by-level", headers=ADMIN).json()
    assert revised["headline"] == lv_body["headline"]
    assert revised["held_out"] == lv_body["held_out"]
    for qid, held_out in ((q_main_id, False), (q_hold_id, True)):
        detail = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_MAIN}/questions/{qid}", headers=ADMIN).json()
        assert detail["held_out"] is held_out
        assert [c["check_id"] for c in detail["checks"]] == ["rows_match"]
    assert revised["answer_quality"]["certified_source_share"] == {"value": None, "evaluable": 0, "total": 1}
    wh.db.execute("UPDATE runs SET publication_id = NULL WHERE run_id = ?", (RUN_MAIN,))
    assert g1e.client.get(
        f"/api/genie-one-eval/runs/{RUN_MAIN}/compare?with={RUN_RETEST_UNCOMMITTED}", headers=ADMIN,
    ).status_code == 409


def test_level_strength_reads_are_batched_across_ten_finished_marked_runs(g1e):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    ids = [str(UUID(int=i, version=4)) for i in range(10)]
    for i, run_id in enumerate(ids):
        _insert_run(wh, run_id, repeats=1)
        wh.db.execute("UPDATE runs SET publication_required_version=1, publication_id=?, scope_id='s1',"
                      " scope_version=1, benchmark_version=1 WHERE run_id=?", (f"{i:064x}", run_id))
    # No committed batches: never invent strength from raw scores.
    assert levels._read_level_strengths(load_settings(), ids) == {}
    for table in ("question_evaluation_results", "run_evaluation_results"):
        assert sum(table in query for query in wh.statements) == 1


@pytest.mark.parametrize("marker", [None, "publication_required_version", "publication_id", "publication_meta_json"])
def test_ten_legacy_scope_runs_do_not_probe_the_schema_per_fix_and_preserve_partial_markers(g1e, marker):  # noqa: F811
    wh = g1e.warehouse
    wh.create_runs_table()
    wh.create_contract_tables("verifications", "recommendations")
    if marker:
        wh.db.execute(f"ALTER TABLE runs ADD COLUMN {marker} TEXT")
    run_ids = [str(UUID(int=i, version=4)) for i in range(1, 11)]
    for rid in run_ids:
        _insert_run(wh, rid, repeats=1)
    if marker:
        wh.db.execute(f"UPDATE runs SET {marker}='1' WHERE run_id=?", (run_ids[-1],))
    wh.insert("verifications", recommendation_id="rec", before_run_id=run_ids[0], retest_run_id=run_ids[-1],
              improved=1, regressed=0, changed=1, p_value=0.5, must_never_break_breaks="[]",
              result="verified", verified_at=T0.isoformat())
    settings = load_settings()
    wh.statements.clear()
    for rid in run_ids:
        run = store.run_row(settings, rid)
        assert run["run_id"] == rid
        if marker and rid == run_ids[-1]:
            assert run[marker] == "1"
        assert bool(store.newest_verifications(settings, ["rec"])) is (marker is None)
    assert len(wh.statements) == 2 * len(run_ids)


@pytest.mark.parametrize("partial_schema", [False, True])
def test_all_scope_and_benchmark_readers_preserve_a_marker_during_rollout(g1e, partial_schema):  # noqa: F811
    wh = g1e.warehouse
    if partial_schema:
        wh.create_runs_table()
        for column in ("scope_id TEXT", "scope_version INT", "benchmark_version INT", "publication_required_version INT"):
            wh.db.execute(f"ALTER TABLE runs ADD COLUMN {column}")
    else:
        wh.create_contract_tables("runs")
    _insert_run(wh, RUN_MAIN, repeats=1)
    wh.db.execute("UPDATE runs SET publication_required_version=1, scope_id='s1', scope_version=1, benchmark_version=1,"
                  " question_set_ref='dataset1', config_json='{}' WHERE run_id=?", (RUN_MAIN,))
    settings = load_settings()
    readings = {
        "list": store.list_runs(settings, 1),
        "scope": store.list_runs(settings, 1, scope_id="s1"),
        "scope latest": store.newest_runs_by_scope(settings, ["s1"]),
        "benchmark trend": store.finished_runs_by_benchmark(settings, scope_ids=["s1"], dataset_refs=[], set_refs=[]),
        "dataset": store.newest_runs_by_dataset_ref(settings, ["dataset1"]),
        "per set": store.newest_runs_per_question_set(settings),
        "detail": [store.run_row(settings, RUN_MAIN)],
        "levels": [levels._run_row(settings, RUN_MAIN)],
    }
    assert {name for name, rows in readings.items()
            if len(rows) != 1 or not rows[0] or rows[0].get("publication_required_version") != 1} == set()


@pytest.mark.parametrize(("status", "marker", "ref"), [
    ("succeeded", 1, None), ("partial", 1, "b" * 64), ("succeeded", None, ""),
    ("failed", 1, None), ("cancelled", 1, None),
])
def test_report_route_withholds_an_uncommitted_or_invalid_batch(g1e, status, marker, ref):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    _insert_run(wh, RUN_MAIN, repeats=1)
    wh.db.execute("UPDATE runs SET status=?, publication_required_version=?, publication_id=? WHERE run_id=?",
                  (status, marker, ref, RUN_MAIN))
    g1e.ws.files_content[f"/Volumes/{CATALOG}/{SCHEMA}/raw/{RUN_MAIN}/report.md"] = b"Uncommitted candidate"
    response = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_MAIN}/report", headers=ADMIN)
    assert response.status_code == 200
    assert response.json()["report"] is None and response.json()["report_ref"] is None


@pytest.mark.parametrize("published_before", [True, False])
def test_historical_change_and_headline_are_atomic_across_list_detail_and_baseline(g1e, published_before):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    for i, run_id in enumerate((RUN_MAIN, RUN_RETEST_UNCOMMITTED), 1):
        _insert_run(wh, run_id, repeats=1)
        wh.db.execute("UPDATE runs SET finished_at=? WHERE run_id=?", (f"2026-12-0{i}T10:00:00+00:00", run_id))
        wh.insert("questions", run_id=run_id, question_id="q1", kind="target", question="How many?",
                  persona="base", expectations_json=json.dumps({"reference_sql": "SELECT 8"}))
        wh.insert("scores", **(_score("q1", "rows_match", "pass") | {"run_id": run_id}))
        _insert_obs(wh, run_id, "q1", 1, _obs_doc(run_id, "q1", 1, final_answer="8"))
    marked = RUN_MAIN if published_before else RUN_RETEST_UNCOMMITTED
    _commit_warehouse_publication(wh, marked)
    wh.db.execute("UPDATE scores SET outcome='fail', reason='rows_differ' WHERE run_id=?", (marked,))
    wh.db.commit()
    base = "/api/genie-one-eval/runs"
    current = f"{base}/{RUN_RETEST_UNCOMMITTED}"
    changes = g1e.client.get(f"{current}/changes?with={RUN_MAIN}", headers=ADMIN).json()
    assert changes["summary"]["delta_pts"] == 0.0
    assert changes["unchanged_ids"] == ["q1"] and changes["improved_ids"] == changes["regressed_ids"] == []
    detail = g1e.client.get(current, headers=ADMIN).json()
    assert detail["baseline_run"]["run_id"] == RUN_MAIN
    listed = g1e.client.get(base, headers=ADMIN).json()
    for headline in [detail["baseline_run"]["headline"], detail["run"]["headline"], *(r["headline"] for r in listed)]:
        assert (headline["right"], headline["value"], headline["evaluable"], headline["total"]) == (1, 1.0, 1, 1)
        assert headline["wrong_question_ids"] == [] and headline["not_evaluable"] == 0
    wh.db.execute("UPDATE runs SET publication_id=NULL WHERE run_id=?", (marked,))
    wh.db.commit()
    changes = g1e.client.get(f"{current}/changes?with={RUN_MAIN}", headers=ADMIN).json()
    assert not changes["summary"]["comparable"] and changes["summary"]["delta_pts"] is None
    assert changes["improved_ids"] is None and changes["regressed_ids"] is None


def test_ungraded_publication_keeps_null_headline_despite_a_late_pass(g1e):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    _insert_run(wh, RUN_MAIN, repeats=1)
    wh.insert("questions", run_id=RUN_MAIN, question_id="q1", kind="target", question="How many?",
              persona="base", expectations_json=json.dumps({"reference_sql": "SELECT 8"}))
    _insert_obs(wh, RUN_MAIN, "q1", 1, _obs_doc(RUN_MAIN, "q1", 1, final_answer="8"))
    _commit_warehouse_publication(wh, RUN_MAIN)
    wh.insert("scores", **(_score("q1", "rows_match", "pass") | {"run_id": RUN_MAIN}))
    base = "/api/genie-one-eval/runs"
    for run in (g1e.client.get(base, headers=ADMIN).json()[0],
                g1e.client.get(f"{base}/{RUN_MAIN}", headers=ADMIN).json()["run"]):
        h = run["headline"]
        assert h["right"] is None and h["value"] is None and h["reason"] == "nothing_evaluable"
        assert h["evaluable"] == 0 and h["not_evaluable"] == 1 and h["total"] == 1
        assert sum(h["not_evaluable_by_reason"].values()) == 1
    for revision in ("committed", "interrupted"):
        if revision == "interrupted":
            wh.db.execute("UPDATE runs SET publication_id=NULL WHERE run_id=?", (RUN_MAIN,))
            wh.db.commit()
        detail = g1e.client.get(f"{base}/{RUN_MAIN}/questions/q1", headers=ADMIN).json()
        listed = g1e.client.get(f"{base}/{RUN_MAIN}", headers=ADMIN).json()["questions"][0]
        for question in (detail, listed):
            assert question["answer_outcome"] is None and question["checks"] == []


def test_attempt_and_persona_checks_cannot_replace_the_recorded_grade(g1e):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    _insert_run(wh, RUN_MAIN, repeats=1)
    wh.insert("questions", run_id=RUN_MAIN, question_id="q1", kind="target", question="How many?",
              persona="base", expectations_json=json.dumps({"reference_sql": "SELECT 8"}))
    _insert_obs(wh, RUN_MAIN, "q1", 1, _obs_doc(RUN_MAIN, "q1", 1, final_answer="8"))
    for repeat in (0, 1):
        wh.insert("scores", **(_score("q1", "rows_match", "pass") | {"run_id": RUN_MAIN, "repeat": repeat}))
    wh.insert("scores", **(_score("q1", "persona_outcome", "fail") | {"run_id": RUN_MAIN, "persona": "buyer"}))
    _commit_warehouse_publication(wh, RUN_MAIN)
    wh.db.execute("UPDATE scores SET outcome='fail', reason='rows_differ' WHERE check_id='rows_match' AND repeat=1")
    wh.db.execute("UPDATE scores SET outcome='pass' WHERE check_id='persona_outcome'")
    wh.db.commit()
    url = f"/api/genie-one-eval/runs/{RUN_MAIN}"
    listed = g1e.client.get(url, headers=ADMIN).json()["questions"][0]
    assert [(p["persona"], p["outcome"]) for p in listed["personas"]] == [("buyer", "fail")]
    assert [c["outcome"] for c in listed["checks"]] == ["pass"]
    detail = g1e.client.get(f"{url}/questions/q1", headers=ADMIN).json()
    assert [(c["check_id"], c["outcome"]) for c in detail["repeats"][0]["scores"]] == [("rows_match", "pass")]


@pytest.mark.parametrize(("status", "binding", "allowed"), [
    ("queued", "exact", False), ("running", "missing", False), ("running", "other_fix", False),
    ("running", "other_run", False), ("running", "exact", True),
    ("partial", "missing", True), ("succeeded", "missing", True),
])
def test_legacy_verification_requires_finished_or_own_publishing_retest(g1e, status, binding, allowed):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    for run_id in (RUN_MAIN, RUN_RETEST_UNCOMMITTED):
        _insert_run(wh, run_id, repeats=1)
    version = wh.rows("runs")[0]["question_set_version"]
    fix = {"before_run_id": RUN_MAIN if binding != "other_run" else RUN_RETEST_UNCOMMITTED,
           "recommendation_id": "other" if binding == "other_fix" else "rec"}
    config = {} if binding == "missing" else {"retest": {
        "schema_version": 1, "fixes": [fix], "recommendation_ids": [fix["recommendation_id"]], "target_version": version}}
    wh.db.execute("UPDATE runs SET status=?, config_json=? WHERE run_id=?",
                  (status, json.dumps(config), RUN_RETEST_UNCOMMITTED))
    wh.insert("verifications", recommendation_id="rec", before_run_id=RUN_MAIN, retest_run_id=RUN_RETEST_UNCOMMITTED,
              improved=1, regressed=0, changed=1, p_value=0.5, must_never_break_breaks="[]",
              result="verified", verified_at=T0.isoformat())
    assert bool(store.newest_verifications(load_settings(), ["rec"])) is allowed


def _diagnosed_run(wh, confidence="Possible"):
    wh.create_contract_tables()
    _insert_run(wh, RUN_MAIN, repeats=1)
    wh.insert("questions", run_id=RUN_MAIN, question_id="q1", kind="target", question="How many?",
              persona="base", expectations_json=json.dumps({"reference_sql": "SELECT 8"}))
    _insert_obs(wh, RUN_MAIN, "q1", 1, _obs_doc(RUN_MAIN, "q1", 1, final_answer="9"))
    wh.insert("scores", **(_score("q1", "rows_match", "fail", reason="rows_differ") | {"run_id": RUN_MAIN}))
    insert_diagnosis(wh, RUN_MAIN, "q1", "vague_context", "page:guide")
    insert_recommendation(wh, RUN_MAIN, lever="page", action="create_page", category="vague_context",
                          target_ref="page:guide", owner_role="curator", owner_ref="team", question_ids=["q1"],
                          confidence=confidence)
    _commit_warehouse_publication(wh, RUN_MAIN)


@pytest.mark.parametrize("change", ["unknown_marker", "status_mismatch", "running"])
def test_scorecard_does_not_present_an_unsupported_or_uncommitted_batch(g1e, change):  # noqa: F811
    wh = g1e.warehouse
    _diagnosed_run(wh)
    path = f"/api/genie-one-eval/runs/{RUN_MAIN}/scorecard"
    good = g1e.client.get(path, headers=ADMIN).json()
    assert good["publication"]["source"] == "published" and good["measures"]
    if change == "unknown_marker":
        wh.db.execute("UPDATE runs SET publication_required_version=3 WHERE run_id=?", (RUN_MAIN,))
    elif change == "status_mismatch":
        wh.db.execute("UPDATE runs SET publication_meta_json=json_set(publication_meta_json,"
                      "'$.publication_status', 'failed') WHERE run_id=?", (RUN_MAIN,))
    else:
        wh.db.execute("UPDATE runs SET status='running' WHERE run_id=?", (RUN_MAIN,))
    wh.db.commit()
    result = g1e.client.get(path, headers=ADMIN).json()
    assert result["publication"]["source"] == "unavailable"
    assert not result["ready"] and not result["measures"]


@pytest.mark.parametrize(("confidence", "value", "failed"), [("Possible", 0.0, ["q1"]), ("Likely", 1.0, [])])
@pytest.mark.parametrize("reader", ["report", "http"])
def test_proposal_membership_is_not_likely_confidence(g1e, confidence, value, failed, reader):  # noqa: F811
    wh = g1e.warehouse
    _diagnosed_run(wh, confidence)
    assert json.loads(wh.rows("question_evaluation_results")[0]["proposal_ids_json"])
    wh.db.execute("UPDATE recommendations SET confidence=?", ("Possible" if value else "Likely",))
    wh.db.commit()
    if reader == "http":
        measures = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_MAIN}/scorecard", headers=ADMIN).json()["measures"]
    else:
        measures = measures_from_published(wh.rows("run_evaluation_results"), wh.rows("question_evaluation_results"))
    measure = next(m for m in measures if m["id"] == "fix_confidence")
    assert (measure["value"], measure["evaluable"], measure["failed_question_ids"]) == (value, 1, failed)


def test_reported_miss_and_flags_do_not_change_when_diagnoses_and_attempts_change(g1e):  # noqa: F811
    wh = g1e.warehouse
    _diagnosed_run(wh)
    wh.db.execute("UPDATE diagnoses SET category='wrong_agent'")
    insert_diagnosis(wh, RUN_MAIN, "late", "wrong_agent", None)
    wh.insert("scores", **(_score("q1", "earlier_conversation", "fail", repeat=1) | {"run_id": RUN_MAIN}))
    wh.db.commit()
    url = f"/api/genie-one-eval/runs/{RUN_MAIN}"
    card = g1e.client.get(url + "/scorecard", headers=ADMIN).json()
    assert card["misses_total"] == 1 and card["earlier_conversation_answers"] == 0
    assert [(layer["layer"], layer["question_ids"]) for layer in card["misses_by_layer"]] == [("context", ["q1"])]
    question = g1e.client.get(url + "/questions/q1", headers=ADMIN).json()
    assert question["diagnosis"] is None and question["miss_stage"] is None


def test_later_saved_grade_cannot_rewrite_published_review(g1e, monkeypatch):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    _seed_clean_legacy_run(wh, RUN_MAIN, ["q1"])
    _commit_warehouse_publication(wh, RUN_MAIN)
    url = f"/api/genie-one-eval/runs/{RUN_MAIN}"

    def conclusions():
        queue = g1e.client.get(url + "/recommendations?include_review=true", headers=ADMIN).json()["review"]
        detail = g1e.client.get(url + "/questions/q1", headers=ADMIN).json()
        return queue, detail["review_findings"]

    original = conclusions()
    assert original[0]["clean_confirmed"]
    monkeypatch.setattr(results, "saved_grades", lambda *args: {"q1": results.SavedGrade(
        verdict="wrong", graded_by_you=True)})
    assert conclusions() == original


@pytest.mark.parametrize("revision", [None, "", "b" * 64])
def test_uncommitted_verification_rows_are_never_presented_as_authoritative(g1e, revision) -> None:  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    _insert_run(wh, RUN_MAIN, repeats=1)
    _insert_run(wh, RUN_RETEST_UNCOMMITTED, repeats=1)
    # Neither an absent id nor a pointer without a matching batch proves a commit.
    wh.db.execute(
        "UPDATE runs SET publication_required_version = ?, publication_id = ? WHERE run_id = ?",
        (PUBLICATION_SCHEMA_VERSION, revision, RUN_RETEST_UNCOMMITTED),
    )

    rec_id = "aa" * 32
    wh.insert(
        "questions", run_id=RUN_MAIN, question_id="q1", kind="target", question="Q1?", persona="base",
        expectations_json=json.dumps({"reference_sql": "SELECT 1"}),
    )
    wh.insert(
        "recommendations",
        recommendation_id=rec_id,
        run_id=RUN_MAIN,
        lever="page",
        action="update_page",
        target_ref="page:main.flights.defs",
        owner_role="curator",
        owner_ref="data-curators",
        proposed_content="# Fix",
        evidence_json=json.dumps({"schema_version": 1, "category": "missing_context", "step": 2, "question_ids": ["q1"]}),
        expected_effect_json=json.dumps({"schema_version": 1, "question_ids": ["q1"]}),
        reach="asset",
        prerequisites_json=json.dumps({"schema_version": 1, "items": []}),
        confidence="Likely",
        verification_status="pending",
        rank_score=0.9,
    )
    wh.insert(
        "fix_applications",
        recommendation_id=rec_id,
        before_run_id=RUN_MAIN,
        applied_by="admin@example.com",
        applied_at=T0.isoformat(),
    )
    wh.insert(
        "verifications",
        recommendation_id=rec_id,
        before_run_id=RUN_MAIN,
        retest_run_id=RUN_RETEST_UNCOMMITTED,
        improved=1,
        regressed=0,
        changed=1,
        p_value=0.01,
        must_never_break_breaks=json.dumps([]),
        result="verified",
        verified_at=T0.isoformat(),
    )

    resp = g1e.client.get(f"/api/genie-one-eval/runs/{RUN_MAIN}/recommendations", headers=ADMIN)
    assert resp.status_code == 200
    body = resp.json()
    rec = body["groups"][0]["levers"][0]["recommendations"][0]
    # Uncommitted retest verification MUST NOT appear as verified!
    assert rec["verification"] is None
    assert rec["fix_state"] == "applied"


def _set_group(wh, rid, principal="eval-id", name="testers"):
    config = {"schema_version": 1, "eval_principal": principal, "eval_principal_name": name,
              "asking_groups": [{"source": "chosen", "group_name": name, "group_id": principal}]}
    wh.db.execute("UPDATE runs SET eval_identity='group', config_json=? WHERE run_id=?", (json.dumps(config), rid))


def _eligible_proposal(wh, *, companions=False, fixes=1, group=False):
    wh.create_contract_tables()
    _insert_run(wh, RUN_MAIN, repeats=1)
    if group:
        _set_group(wh, RUN_MAIN)
    targets = {f"page:guide{i or ''}": [f"a{i or ''}", f"b{i or ''}"] for i in range(fixes)}
    assets = {q: target for target, ids in targets.items() for q in ids}
    if companions:
        assets.update(dict.fromkeys(["control", "held", "unrelated"], "page:guide"))
    for q, target in assets.items():
        wh.insert("questions", run_id=RUN_MAIN, question_id=q, kind="target", question="How many?",
                  persona="base", expectations_json=json.dumps({"reference_sql": "SELECT 8", "holdout": q == "held"}))
        obs = _obs_doc(RUN_MAIN, q, 1)
        if group:
            obs.update(run_as="testers", trace_id=f"original-{q}")
        _insert_obs(wh, RUN_MAIN, q, 1, obs, run_as=obs.get("run_as"))
        wh.insert("scores", **(_score(q, "rows_match", "fail", reason="rows_differ") | {"run_id": RUN_MAIN}))
        insert_diagnosis(wh, RUN_MAIN, q, "missing_context", target)
    for target, ids in targets.items():
        insert_recommendation(wh, RUN_MAIN, lever="page", action="create_page", category="missing_context",
                              target_ref=target, owner_role="curator", owner_ref="team", question_ids=ids)
    _commit_warehouse_publication(wh, RUN_MAIN)
    return wh.rows("recommendations")[0]


@pytest.mark.parametrize("change", ["edited_content", "missing_peer", "moved_trace", "peer_error", "own_error"])
def test_v2_question_link_requires_exact_authorized_peers(g1e, change):  # noqa: F811
    wh = g1e.warehouse
    rec = _eligible_proposal(wh)
    url = f"/api/genie-one-eval/runs/{RUN_MAIN}/questions/a"
    assert g1e.client.get(url, headers=ADMIN).json()["recommendation_ids"] == [rec["recommendation_id"]]
    wh.db.execute({
        "edited_content": "UPDATE recommendations SET proposed_content='replacement'",
        "missing_peer": "DELETE FROM observations WHERE question_id='b'",
        "moved_trace": "UPDATE observations SET observation=json_set(observation,'$.trace_id','different') WHERE question_id='b'",
        "peer_error": "UPDATE observations SET observation=json_set(observation,'$.status','error') WHERE question_id='b'",
        "own_error": "UPDATE observations SET observation=json_set(observation,'$.status','error') WHERE question_id='a'",
    }[change])
    wh.db.commit()
    assert not g1e.client.get(url, headers=ADMIN).json()["recommendation_ids"]


@pytest.mark.parametrize("change", ["content", "owner", "reach", "removed", "member", "duplicate", "unknown_action"])
def test_v2_proposal_requires_unchanged_content_and_all_members(g1e, change):  # noqa: F811
    wh = g1e.warehouse
    original = _eligible_proposal(wh)
    url = f"/api/genie-one-eval/runs/{RUN_MAIN}/recommendations?include_review=true"
    first = g1e.client.get(url, headers=ADMIN).json()
    assert first["ready"] and first["groups"][0]["levers"][0]["recommendations"][0]["proposed_content"] == "content"
    if change == "duplicate":
        wh.insert("recommendations", **original)
    else:
        wh.db.execute({
            "content": "UPDATE recommendations SET proposed_content='other'",
            "owner": "UPDATE recommendations SET owner_ref='other'",
            "reach": "UPDATE recommendations SET reach='workspace'",
            "removed": "DELETE FROM recommendations",
            "member": "DELETE FROM question_evaluation_results WHERE question_id='a'",
            "unknown_action": "UPDATE recommendations SET action='unknown'",
        }[change])
    wh.db.commit()
    result = g1e.client.get(url, headers=ADMIN).json()
    assert not result["ready"] and not result["groups"] and not result["review"]["clean_confirmed"]
    assert g1e.get(f"/recommendations/{original['recommendation_id']}/artifact", headers=ADMIN).status_code == 404


def _verified_pair(wh, *, companions=False, fixes=1, group=False):
    _eligible_proposal(wh, companions=companions, fixes=fixes, group=group)
    for i, rec in enumerate(wh.rows("recommendations")):
        app = {"recommendation_id": rec["recommendation_id"], "applied_at": T0.isoformat(), "applied_by": "author",
               "proposal_hash": proposal_hash(rec), "before_run_id": RUN_MAIN}
        wh.insert("fix_applications", **app)
        _commit_retest(wh, app, i, companions=companions, group=group)


def _commit_retest(wh, app, day, *, companions=False, result="not_enough_evidence", guard=None, group=False):
    from genie_one_eval.rules.publication_proofs import verification_proof
    from genie_one_eval.rules.published_results import bind_verifications

    before = wh.rows("runs")[0]
    retest = str(UUID(int=0xD302 + day, version=4))
    when = T0 + timedelta(days=day)
    _insert_run(wh, retest, repeats=1)
    if group:
        _set_group(wh, retest)
    wh.db.execute("UPDATE runs SET started_at=? WHERE run_id=?", ((when + timedelta(minutes=1)).isoformat(), retest))
    detail = {"schema_version": 1, "fix": {"read": 2},
              "control": {"read": 0, "recovered": 0, "not_recovered": 0},
              "held_out": {"read": 0, "now_pass": 0}, "inferred": {"question_ids": []},
              "repeatability": {"question_ids": []}}
    if companions:
        detail["control"] = {"question_ids": ["control"], "read": 1, "recovered": 1, "not_recovered": 0}
        detail["held_out"] = {"question_ids": ["held"], "read": 1, "now_pass": 1}
        detail["repeatability"] = {"question_ids": ["control"]}
    row = {"recommendation_id": app["recommendation_id"], "before_run_id": RUN_MAIN, "retest_run_id": retest,
           "improved": 2, "regressed": 0, "changed": 2, "p_value": 0.25, "result": result,
           "must_never_break_breaks": json.dumps(guard if guard is not None else {
               "schema_version": 1, "status": "no_set", "question_ids": [], "unproven_ids": []}),
           "detail_json": json.dumps(detail), "verified_at": (when + timedelta(minutes=5)).isoformat()}
    wh.insert("verifications", **row)
    questions = [dict(q, run_id=retest) for q in wh.rows("questions") if q["run_id"] == RUN_MAIN]
    observations = [_obs_doc(retest, q["question_id"], 1) for q in questions]
    for q, obs in zip(questions, observations, strict=True):
        wh.insert("questions", **q)
        if group:
            obs.update(run_as="testers")
        _insert_obs(wh, retest, q["question_id"], 1, obs, run_as=obs.get("run_as"))
    after = build_publication(
        run=next(r for r in wh.rows("runs") if r["run_id"] == retest),
        questions=questions,
        observations=observations,
        scores=[dict(s, run_id=retest, outcome="pass", reason=None) for s in wh.rows("scores")],
        diagnoses=[], recommendations=[], published_at=when + timedelta(minutes=5), status="succeeded",
    )
    pin = verification_proof(row, app, before["publication_id"])
    _stage_publication(wh, bind_verifications(after, [pin]))
    wh.db.commit()
    return retest


def _member_gate(monkeypatch):
    settings = replace(load_settings(), group="genie-evaluators")
    monkeypatch.setattr(access, "load_settings", lambda: settings)


def _fix_response(rig, selected=None, *, headers=MEMBER, review=False):
    params = {"include_review": review}
    if selected:
        params["verification_run_id"] = selected
    resp = rig.get(f"/runs/{RUN_MAIN}/recommendations", headers=headers, params=params)
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert not body.get("compared_fixes")
    return body["groups"][0]["levers"][0]["recommendations"], body


@pytest.mark.parametrize("change", [{"status": "checked"}, {"schema_version": True}, {"unproven_ids": None},
                                     {"question_ids": False}, {"unproven_ids": ["third"]}])
def test_pair_only_read_needs_an_explicit_empty_guard(g1e, change):  # noqa: F811
    wh = g1e.warehouse
    _verified_pair(wh)
    (first,), _ = _fix_response(g1e, headers=ADMIN)
    assert first["verification"]["improved"] == 2
    guard = {"schema_version": 1, "status": "no_set", "question_ids": [], "unproven_ids": [], **change}
    _commit_retest(wh, wh.rows("fix_applications")[0], 1, guard=guard)
    (rec,), _ = _fix_response(g1e, headers=ADMIN)
    assert (rec["fix_state"], rec["verification"]) == ("applied", None)


def _restrict(wh, rid, qid):
    wh.db.execute("UPDATE observations SET observation=json_set(observation,'$.citations',json(?)) "
                  "WHERE run_id=? AND question_id=?", (json.dumps([TABLE_CITED_SECRET]), rid, qid))
    wh.db.commit()


@pytest.mark.parametrize("group,fixes", [(False, 1), (True, 4)])
def test_wi_m2_13_published_artifact_is_the_listed_proposal_only(g1e, group, fixes):  # noqa: F811
    wh = g1e.warehouse
    raw = _eligible_proposal(wh, group=group, fixes=fixes)
    key = raw["recommendation_id"]
    prefix = f"/recommendations/{key}"
    cards, _ = _fix_response(g1e, headers=ADMIN)
    card, = [r for r in cards if r["recommendation_id"] == key]
    wh.statements.clear()
    response = g1e.get(prefix + "/artifact", headers=ADMIN)
    assert response.status_code == 200, response.text
    assert response.content == card["proposed_content"].encode() == raw["proposed_content"].encode()
    assert response.headers["content-type"].split(";")[0] == card["artifact"]["media_type"] == "text/markdown"
    assert response.headers["content-disposition"] == f'attachment; filename="page-{key[:12]}.md"'
    assert len(wh.statements) <= 6
    for table in ("question_evaluation_results", "run_evaluation_results"):
        assert sum(table in s for s in wh.statements) == 1
    assert not any(t in s for s in wh.statements for t in ("fix_applications", "verifications", "scores"))
    # Neither the unredacted helper nor the action routes acquire a published read.
    assert results.recommendation_artifact(load_settings(), key) is None
    for action in ("/applied", "/retest"):
        assert g1e.post(prefix + action, headers=ADMIN).status_code == 404
    assert not wh.rows("fix_applications") and not g1e.ws.run_now_calls


@pytest.mark.parametrize("failure", ["denied", "timeout"])
def test_wi_m3_22_published_artifact_rechecks_every_member(g1e, monkeypatch, failure):  # noqa: F811
    wh = g1e.warehouse
    raw = _eligible_proposal(wh, group=True)
    _member_gate(monkeypatch)
    _restrict(wh, RUN_MAIN, "b")
    url = f"/recommendations/{raw['recommendation_id']}/artifact"
    assert g1e.get(url, headers=OTHER).status_code == 403
    allowed = {TABLE_CITED_SECRET["ref"]}

    def readable(kind, ref):
        if not allowed and failure == "timeout":
            raise TimeoutError()
        return ref in allowed

    monkeypatch.setattr(redaction, "viewer_can_read", readable)
    wh.statements.clear()
    (shown,), _ = _fix_response(g1e)
    list_budget = len(wh.statements)
    wh.statements.clear()
    response = g1e.get(url, headers=MEMBER)
    assert response.status_code == 200 and response.text == shown["proposed_content"] == raw["proposed_content"]
    assert len(wh.statements) <= list_budget
    allowed.clear()
    (hidden,), _ = _fix_response(g1e)
    assert hidden["proposed_content"] == redaction.WITHHELD_ARTIFACT
    wh.statements.clear()
    denied = g1e.get(url, headers=MEMBER)
    assert denied.status_code == 403 and denied.json() == {"detail": redaction.WITHHELD_ARTIFACT}
    assert "content-disposition" not in denied.headers
    assert len(wh.statements) <= list_budget


@pytest.mark.parametrize("surface", ["download", "list", "review"])
@pytest.mark.parametrize("drift", ["trace", "citations", "both", "revision"])
def test_published_proposal_requires_the_same_member_evidence_at_redaction(g1e, monkeypatch, drift, surface):  # noqa: F811
    wh = g1e.warehouse
    proposal = _eligible_proposal(wh, group=True)
    _member_gate(monkeypatch)
    if drift in ("citations", "both"):
        _restrict(wh, RUN_MAIN, "b")
    method = "recommendation_artifact_with_questions" if surface == "download" else "run_recommendations"
    lookup = getattr(results, method)

    def between_reads(*args, **kwargs):
        artifact = lookup(*args, **kwargs)
        assert artifact is not None
        if drift in ("trace", "both"):
            wh.db.execute("UPDATE observations SET observation=json_set(observation,'$.trace_id','changed') "
                          "WHERE question_id='b'")
        if drift in ("citations", "both"):
            wh.db.execute("UPDATE observations SET observation=json_set(observation,'$.citations',json('[]')) "
                          "WHERE question_id='b'")
        if drift == "revision":
            wh.db.execute("UPDATE runs SET publication_id=NULL WHERE run_id=?", (RUN_MAIN,))
        wh.db.commit()
        return artifact

    monkeypatch.setattr(results, method, between_reads)
    monkeypatch.setattr(redaction, "viewer_can_read", lambda kind, ref: ref != TABLE_CITED_SECRET["ref"])
    if surface != "download":
        (rec,), body = _fix_response(g1e, review=surface == "review")
        assert rec["proposed_content"] == redaction.WITHHELD_ARTIFACT
        assert not rec["evidence"] and not rec["source_questions"]
        if surface == "review":
            assert not body["review"]["clean_confirmed"]
        return
    response = g1e.get(f"/recommendations/{proposal['recommendation_id']}/artifact", headers=MEMBER)
    assert response.status_code == 403
    assert response.json() == {"detail": redaction.WITHHELD_ARTIFACT}
    assert "content-disposition" not in response.headers


@pytest.mark.parametrize("change", [
    "uncommitted", "wrong_version", "unfinished", "missing_measure", "trace", "crossed_group",
    "missing_peer", "different_asker", "other_proposal", "superseded", "ineligible",
])
def test_published_artifact_needs_unique_current_proof_even_for_admin(g1e, change):  # noqa: F811
    wh = g1e.warehouse
    rec = _eligible_proposal(wh, group=True, fixes=2)
    key = rec["recommendation_id"]
    url = f"/recommendations/{key}/artifact"
    assert g1e.get(url, headers=ADMIN).status_code == 200
    if change in ("superseded", "ineligible"):
        # Leave the old batch and raw rows intact. The new publication either omits the proposal
        # or records its ID but lacks a supporting diagnosis.
        replacement = build_publication(
            run=wh.rows("runs")[0], questions=wh.rows("questions"), scores=wh.rows("scores"),
            observations=[json.loads(r["observation"]) for r in wh.rows("observations")],
            diagnoses=[], recommendations=[rec] if change == "ineligible" else [],
            published_at=T0, status="succeeded",
        )
        _stage_publication(wh, replacement)
        assert (key in replacement.question_rows[0]["proposal_ids_json"]) == (change == "ineligible")
    elif change == "other_proposal":
        wh.db.execute("UPDATE recommendations SET proposed_content='changed' WHERE recommendation_id<>?", (key,))
    else:
        wh.db.execute({
            "uncommitted": "UPDATE runs SET publication_id=NULL",
            "wrong_version": "UPDATE runs SET publication_required_version=1",
            "unfinished": "UPDATE runs SET status='running'",
            "missing_measure": "DELETE FROM run_evaluation_results",
            "trace": "UPDATE observations SET observation=json_set(observation,'$.trace_id','other') WHERE question_id='b'",
            "crossed_group": "UPDATE observations SET run_as='other' WHERE question_id='b'",
            "missing_peer": "DELETE FROM observations WHERE question_id='b'",
            "different_asker": "UPDATE questions SET persona='other' WHERE question_id='b'",
        }[change])
    wh.db.commit()
    denied = g1e.get(url, headers=ADMIN)
    assert denied.status_code == 404 and "content-disposition" not in denied.headers
    assert key not in denied.text and rec["proposed_content"] not in denied.text


@pytest.mark.parametrize("collision", ["legacy", "orphan", "duplicate_parent"])
def test_artifact_id_must_be_unambiguous_before_filtering_by_origin(g1e, collision):  # noqa: F811
    wh = g1e.warehouse
    rec = _eligible_proposal(wh)
    if collision == "duplicate_parent":
        _insert_run(wh, RUN_MAIN)
    else:
        if collision == "legacy":
            _insert_run(wh, RUN_RETEST_UNCOMMITTED)
        wh.insert("recommendations", **dict(rec, run_id=RUN_RETEST_UNCOMMITTED))
    wh.statements.clear()
    assert g1e.get(f"/recommendations/{rec['recommendation_id']}/artifact", headers=ADMIN).status_code == 404
    assert len(wh.statements) == 1


@pytest.mark.parametrize("change", ["replace", "collision", "unmark"])
def test_artifact_rechecks_origin_after_reading_the_proof(g1e, monkeypatch, change):  # noqa: F811
    wh = g1e.warehouse
    rec = _eligible_proposal(wh)
    read = store.recommendations

    def interleaved(*args):
        rows = read(*args)
        if change == "collision":
            wh.insert("recommendations", **dict(rec, run_id=RUN_RETEST_UNCOMMITTED))
        else:
            with wh.lock:
                wh.db.execute("UPDATE recommendations SET proposed_content='replacement'" if change == "replace"
                              else "UPDATE runs SET publication_id=NULL, publication_required_version=NULL, "
                                   "publication_meta_json=NULL")
                wh.db.commit()
        return rows

    monkeypatch.setattr(store, "recommendations", interleaved)
    response = g1e.get(f"/recommendations/{rec['recommendation_id']}/artifact", headers=ADMIN)
    assert response.status_code == 404


@pytest.mark.parametrize("marker", [None, "publication_required_version", "publication_id", "publication_meta_json"])
def test_artifact_one_statement_for_legacy_and_no_partial_marker_fallback(g1e, marker):  # noqa: F811
    wh = g1e.warehouse
    wh.create_runs_table()
    wh.create_contract_tables("recommendations", "questions", "observations")
    _insert_run(wh, RUN_MAIN)
    key = insert_recommendation(wh, RUN_MAIN, lever="page", action="create_page", category="missing_context",
                                target_ref="page:guide", owner_role="curator", owner_ref="team", question_ids=["a"])
    if marker:
        wh.db.execute(f"ALTER TABLE runs ADD COLUMN {marker} TEXT")
        wh.db.execute(f"UPDATE runs SET {marker}='1'")
    wh.statements.clear()
    response = g1e.get(f"/recommendations/{key}/artifact", headers=ADMIN)
    assert response.status_code == (404 if marker else 200)
    assert len(wh.statements) == 1


@pytest.mark.parametrize("selected", [None, RUN_RETEST_UNCOMMITTED], ids=["latest", "explicit"])
@pytest.mark.parametrize("side", [RUN_MAIN, RUN_RETEST_UNCOMMITTED], ids=["before", "retest"])
@pytest.mark.parametrize("question", ["b", "control", "held"])
def test_wi_ux2_07_published_comparison_requires_both_sides_today(g1e, monkeypatch, selected, side, question):  # noqa: F811
    wh = g1e.warehouse
    _verified_pair(wh, companions=question != "b")
    _member_gate(monkeypatch)
    assert g1e.get(f"/runs/{RUN_MAIN}/recommendations", headers=OTHER).status_code == 403
    _restrict(wh, side, question)
    allowed = {TABLE_CITED_SECRET["ref"]}
    monkeypatch.setattr(redaction, "viewer_can_read", lambda kind, ref: ref in allowed)
    (visible,), _ = _fix_response(g1e, selected)
    assert visible["verification"]["improved"] == 2
    assert visible["verification"]["detail"]["control"]["read"] == int(question != "b")
    allowed.clear()
    q = g1e.get(f"/runs/{side}/questions/{question}", headers=MEMBER)
    assert q.status_code == 200 and q.json()["redaction"]["reason"] == "cites_unreadable_asset"
    (hidden,), body = _fix_response(g1e, selected, review=bool(selected))
    assert hidden["verification"] is None
    assert hidden["fix_state"] == "applied" and hidden["applied"] == visible["applied"]
    assert all(word not in json.dumps(body) for word in ("improved", "not_enough_evidence", "recovered"))
    if side != RUN_MAIN or question != "b":
        assert hidden["proposed_content"] == visible["proposed_content"]
    (owner,), _ = _fix_response(g1e, selected, headers=ADMIN)
    assert owner["verification"] == visible["verification"]


def test_wi_ux2_07_baseline_owner_is_not_automatically_retest_owner(g1e, monkeypatch):  # noqa: F811
    wh = g1e.warehouse
    _verified_pair(wh)
    _member_gate(monkeypatch)
    before = wh.rows("runs")[0]
    wh.insert("question_set_versions", dataset_ref=before["question_set_ref"], question_set_ref="benchmark",
              question_set_version=before["question_set_version"], recorded_at=T0.isoformat(),
              owners_json=json.dumps(["group:genie-evaluators"]))
    _restrict(wh, RUN_RETEST_UNCOMMITTED, "b")
    monkeypatch.setattr(redaction, "viewer_can_read", lambda kind, ref: False)
    (owned,), _ = _fix_response(g1e)
    assert owned["verification"]["improved"] == 2
    wh.db.execute("UPDATE runs SET question_set_ref='another.dataset.version' WHERE run_id=?",
                  (RUN_RETEST_UNCOMMITTED,))
    wh.db.commit()
    (restricted,), _ = _fix_response(g1e)
    assert restricted["verification"] is None and restricted["fix_state"] == "applied"


@pytest.mark.parametrize("other", ["b", "orphan"])
def test_wi_ux2_07_published_group_checks_every_current_ask_and_trace(g1e, other):  # noqa: F811
    wh = g1e.warehouse
    _verified_pair(wh, group=True)
    (authorized,), _ = _fix_response(g1e, headers=ADMIN)
    assert authorized["verification"]["improved"] == 2
    # A different asker's trace cannot double as the base ask's proof.
    rid = RUN_RETEST_UNCOMMITTED
    _insert_obs(wh, rid, other, 1, _obs_doc(rid, other, 1, persona="buyer", trace_id="trace-b-1"), persona="buyer")
    (unbound,), _ = _fix_response(g1e, headers=ADMIN)
    assert unbound["verification"] is None


@pytest.mark.parametrize("side,trace", [(RUN_MAIN, "trace-b-1"), (RUN_RETEST_UNCOMMITTED, "original-b")])
def test_a_scripted_turn_cannot_borrow_another_runs_trace(g1e, side, trace):  # noqa: F811
    wh = g1e.warehouse
    _verified_pair(wh, group=True)
    (original,), _ = _fix_response(g1e, headers=ADMIN)
    assert original["verification"]["improved"] == 2
    _insert_obs(wh, side, "scripted", 1, _obs_doc(side, "scripted", 1, turn=1, trace_id=trace), turn=1)
    (current,), _ = _fix_response(g1e, headers=ADMIN)
    assert current["verification"] is None


def test_matching_replacement_groups_cannot_recover_a_historical_verification(g1e):  # noqa: F811
    wh = g1e.warehouse
    _verified_pair(wh, group=True)
    (original,), _ = _fix_response(g1e, headers=ADMIN)
    assert original["verification"]["improved"] == 2
    for rid in (RUN_MAIN, RUN_RETEST_UNCOMMITTED):
        _set_group(wh, rid, "replacement-id", "replacement")
    wh.db.execute("UPDATE observations SET run_as='replacement', observation=json_set(observation,"
                  "'$.run_as','replacement','$.identity','replacement-id')")
    wh.db.commit()
    resp = g1e.get(f"/runs/{RUN_MAIN}/recommendations", headers=ADMIN)
    assert resp.status_code == 200
    assert not resp.json()["ready"] and not resp.json()["groups"]


@pytest.mark.parametrize("change", ["missing", "duplicate", "trace", "citations", "read_error", "unknown_citation"])
def test_wi_ux2_07_unknown_retest_evidence_is_not_a_verdict(g1e, monkeypatch, change):  # noqa: F811
    wh = g1e.warehouse
    _verified_pair(wh)
    _member_gate(monkeypatch)
    rid = RUN_RETEST_UNCOMMITTED
    if change == "unknown_citation":
        _restrict(wh, rid, "b")
        wh.db.execute("UPDATE observations SET observation=json_set(observation,'$.citations[0].kind','unknown') "
                      "WHERE run_id=? AND question_id='b'", (rid,))
        wh.db.commit()
    elif change == "read_error":
        _restrict(wh, rid, "b")

        def unreadable(*args):
            raise TimeoutError()

        monkeypatch.setattr(redaction, "viewer_can_read", unreadable)
    else:
        wh.db.execute({
            "missing": "DELETE FROM observations",
            "duplicate": "INSERT INTO observations SELECT * FROM observations",
            "trace": "UPDATE observations SET observation=json_set(observation,'$.trace_id','crossed')",
            "citations": "UPDATE observations SET observation=json_remove(observation,'$.citations')",
        }[change] + " WHERE run_id=? AND question_id='b'", (rid,))
        wh.db.commit()
    (rec,), _ = _fix_response(g1e)
    assert (rec["fix_state"], rec["verification"]) == ("applied", None)


def test_only_the_committed_verification_competes_for_rank(g1e, monkeypatch):  # noqa: F811
    wh = g1e.warehouse
    _verified_pair(wh)
    _member_gate(monkeypatch)
    expected = _fix_response(g1e)
    assert expected[0][0]["verification"]
    row, = wh.rows("verifications")
    wh.insert("verifications", **dict(row, publication_id="e" * 64, result="regressed"))
    assert _fix_response(g1e) == expected
    wh.db.execute("UPDATE runs SET publication_meta_json=json_set(publication_meta_json,"
                  "'$.output_version',1,'$.report_sha256',?) WHERE run_id=?", ("a" * 64, row["retest_run_id"]))
    assert not _fix_response(g1e)[0][0]["verification"]
    wh.db.execute("UPDATE verifications SET publication_id=(SELECT publication_id FROM runs "
                  "WHERE run_id=retest_run_id) WHERE publication_id IS NULL")
    assert _fix_response(g1e) == expected


def test_wi_ux2_07_batch_visibility_is_per_comparison_not_per_run_or_question(g1e, monkeypatch):  # noqa: F811
    wh = g1e.warehouse
    _verified_pair(wh, companions=True, fixes=4)
    _member_gate(monkeypatch)
    calls = []

    def denied(kind, ref):
        calls.append(ref)
        return False

    monkeypatch.setattr(redaction, "viewer_can_read", denied)
    runs = [r["retest_run_id"] for r in wh.rows("verifications")]
    for rid in runs:
        _restrict(wh, rid, "unrelated")
    for rid in runs[:2]:
        _restrict(wh, rid, "control")
    wh.statements.clear()
    cards, _ = _fix_response(g1e)
    assert len(cards) == 4
    assert {r["verification"]["retest_run_id"] for r in cards if r["verification"]} == set(runs[2:])
    assert calls == [TABLE_CITED_SECRET["ref"]]
    assert sum(" AS citations " in s and "observations" in s for s in wh.statements) <= 3
    assert sum("question_set_versions" in s for s in wh.statements) <= 2


@pytest.mark.parametrize("change", ["deleted", "missing_parent", "failed_parent"])
@pytest.mark.parametrize("explicit", [False, True])
def test_wi_ux2_07_latest_claim_blocks_fallback_and_counts_conflicts_before_joins(g1e, change, explicit):  # noqa: F811
    wh = g1e.warehouse
    _verified_pair(wh)
    later = _commit_retest(wh, wh.rows("fix_applications")[0], 1, result="no_effect")
    (current,), _ = _fix_response(g1e, headers=ADMIN)
    assert current["fix_state"] == "no_effect" and current["verification"]["retest_run_id"] == later
    if change == "deleted":
        wh.db.execute("DELETE FROM verifications WHERE retest_run_id=?", (later,))
    else:
        bad = str(UUID(int=0xD309, version=4))
        if change == "failed_parent":
            _insert_run(wh, bad, repeats=1)
            wh.db.execute("UPDATE runs SET status='failed' WHERE run_id=?", (bad,))
        wh.insert("verifications", **dict(wh.rows("verifications")[-1], before_run_id=bad))
    wh.db.commit()
    (historic,), _ = _fix_response(g1e, RUN_RETEST_UNCOMMITTED, headers=ADMIN)
    assert historic["verification"]["result"] == "not_enough_evidence"
    (rec,), _ = _fix_response(g1e, later if explicit else None, headers=ADMIN)
    assert rec["verification"] is None and rec["fix_state"] not in ("no_effect", "not_enough_evidence")


@pytest.mark.parametrize("change", ["before", "after", "outcome", "detail", "application", "in_progress",
                                    "missing_row", "wrong_id", "duplicate", "newer", "scope", "repeats", "identity"])
def test_v2_verification_is_bound_to_exact_committed_revisions(g1e, change):  # noqa: F811
    wh = g1e.warehouse
    _verified_pair(wh)

    def verdict(selected=None):
        body = results.run_recommendations(load_settings(), RUN_MAIN, verification_run_id=selected)
        if not body.groups:
            return None
        return body.groups[0].levers[0].recommendations[0].verification

    assert verdict().result == "not_enough_evidence"
    assert verdict(RUN_RETEST_UNCOMMITTED).retest_run_id == RUN_RETEST_UNCOMMITTED
    if change == "newer":
        later = str(UUID(int=0xD303, version=4))
        _insert_run(wh, later, repeats=1)
        wh.db.execute("UPDATE runs SET started_at=?, publication_required_version=2 WHERE run_id=?",
                      ((T0 + timedelta(days=1)).isoformat(), later))
        wh.insert("verifications", **dict(wh.rows("verifications")[0], retest_run_id=later))
    elif change in ("before", "after"):
        wh.db.execute("UPDATE runs SET publication_id=? WHERE run_id=?",
                      ("c" * 64, RUN_MAIN if change == "before" else RUN_RETEST_UNCOMMITTED))
    elif change == "duplicate":
        wh.insert("verifications", **wh.rows("verifications")[0])
    else:
        wh.db.execute({
            "outcome": "UPDATE verifications SET result='verified'",
            "detail": "UPDATE verifications SET detail_json=NULL",
            "application": "UPDATE fix_applications SET applied_at='2026-12-14T11:59:00+00:00'",
            "in_progress": f"UPDATE runs SET status='running' WHERE run_id='{RUN_RETEST_UNCOMMITTED}'",
            "scope": f"UPDATE runs SET scope='another' WHERE run_id='{RUN_RETEST_UNCOMMITTED}'",
            "repeats": f"UPDATE runs SET repeats=4 WHERE run_id='{RUN_RETEST_UNCOMMITTED}'",
            "identity": f"UPDATE runs SET eval_identity='group' WHERE run_id='{RUN_RETEST_UNCOMMITTED}'",
            "missing_row": f"DELETE FROM run_evaluation_results WHERE run_id='{RUN_RETEST_UNCOMMITTED}'",
            "wrong_id": f"UPDATE verifications SET before_run_id='{RUN_RETEST_UNCOMMITTED}'",
        }[change])
    wh.db.commit()
    assert verdict() is None
    if change == "newer":
        assert verdict(RUN_RETEST_UNCOMMITTED).result == "not_enough_evidence"


@pytest.mark.parametrize("change", ["conflicting_before", "unknown_start", "record_members"])
def test_v2_verification_cannot_resolve_an_ambiguous_history(g1e, change):  # noqa: F811
    wh = g1e.warehouse
    _verified_pair(wh)
    row, = wh.rows("verifications")
    selected = RUN_RETEST_UNCOMMITTED
    if change == "conflicting_before":
        wh.insert("verifications", **dict(row, before_run_id=RUN_RETEST_UNCOMMITTED))
    elif change == "unknown_start":
        wh.insert("verifications", **dict(row, retest_run_id="missing"))
        selected = None
    else:
        key = row["recommendation_id"]
        version = wh.rows("runs")[0]["question_set_version"]
        record = {"schema_version": 1, "recommendation_ids": [key], "question_ids": ["a", "b"],
                  "fixes": [{"recommendation_id": key, "before_run_id": RUN_MAIN,
                             "applied_at": T0.isoformat(), "question_ids": ["a", "b"]}],
                  "target_version": version, "must_never_break_ref": None}
        wh.db.execute("UPDATE runs SET config_json=? WHERE run_id=?",
                      (json.dumps({"schema_version": 1, "retest": record}), selected))
        wh.db.commit()
        body = results.run_recommendations(load_settings(), RUN_MAIN, verification_run_id=selected)
        assert body.groups[0].levers[0].recommendations[0].verification is not None
        record["fixes"][0]["question_ids"] = record["question_ids"] = ["a"]
        wh.db.execute("UPDATE runs SET config_json=? WHERE run_id=?",
                      (json.dumps({"schema_version": 1, "retest": record}), selected))
    wh.db.commit()
    body = results.run_recommendations(load_settings(), RUN_MAIN, verification_run_id=selected)
    assert body.groups[0].levers[0].recommendations[0].verification is None
