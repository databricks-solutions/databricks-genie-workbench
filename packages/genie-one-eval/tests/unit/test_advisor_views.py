"""UC 1.87: exercise the actual governed and logical SQL with real publication rows."""

import json
import sqlite3
from datetime import timedelta
from functools import cache
from pathlib import Path

import pytest
import yaml
from genie_one_eval.contracts.score import judged_outcome
from genie_one_eval.pipeline import run_phase
from genie_one_eval.rules import published_results as results
from genie_one_eval.rules.proposal import proposal_hash
from genie_one_eval.rules.publication_proofs import verification_proof
from genie_one_eval.rules.review import REVIEW_HASH, REVIEW_REF
from genie_one_eval.store.advisor_views import (
    FORBIDDEN_ADVISOR_COLUMNS,
    VIEW_COLUMNS,
    build_advisor_view_ddls,
)
from genie_one_eval.store.ddl import TABLES
from genie_one_eval.store.fake import FakeSqlEngine
from genie_one_eval.store.publication_sql import logical_views
from genie_one_eval.store.reader import coerce

from ._advisor_sql import insert, sqlite_select, warehouse
from .test_publication_v2 import _header, _inputs, _published_pair
from .test_publication_v2_retest import AFTER, BEFORE, _pair, _rebind
from .test_published_results import T0, T1, _obs, _q, _run
from .test_wi_m2_12_report import score

CONTRACT = Path(__file__).resolve().parents[4] / "contracts/uc/genie_one_eval.yaml"
SOURCES = ("runs", "question_evaluation_results", "run_evaluation_results",
           "recommendations", "fix_applications", "verifications")


@cache
def _contract():
    return yaml.safe_load(CONTRACT.read_text())


@cache
def _queries(governed):
    if governed:
        ddls = build_advisor_view_ddls(
            engine_catalog="main", engine_schema="engine", serving_catalog="main",
            access_group="eval_users", entitlement_table="main.serving.caller_entitlements",
        )
        return {name: sqlite_select(ddl) for name, ddl in ddls.items()}
    return {v["name"]: sqlite_select(v["sql"]) for v in _contract()["views"]}


def _db(governed):
    db, caller = warehouse()
    for name, query in _queries(governed).items():
        db.execute(f"CREATE VIEW {name} AS {query}")
    return db, caller, "advisor" if governed else "eval"


def _rows(db, view):
    return [dict(r) for r in db.execute(f"SELECT * FROM {view}")]


def _allow(db):
    db.execute("""INSERT INTO caller_entitlements
        SELECT 'viewer', run_id, question_id, NULL, 1, 1, 1, 1 FROM question_evaluation_results
        UNION SELECT 'viewer', run_id, NULL, recommendation_id, 1, 1, 1, 1 FROM recommendations""")


def _seed(db, args=None):
    args = args or _inputs()
    pub = results.build_publication(**args)
    _commit(db, args["run"], pub)
    for rec in args["recommendations"]:
        insert(db, "recommendations", rec.to_row())
    _allow(db)
    return pub


def _commit(db, run, pub):
    insert(db, "runs", run | _header(pub))
    for row in pub.question_rows:
        insert(db, "question_evaluation_results", row)
    for row in pub.measure_rows:
        insert(db, "run_evaluation_results", row)


def test_contract_sql_is_the_same_sql_inlined_in_the_governed_views():
    views = _contract()["views"]
    assert {v["name"]: v["sql"] for v in views} == logical_views()
    for view in views:
        if "sqlite_sql" in view:
            assert view["sqlite_sql"] == sqlite_select(view["sql"])


@pytest.mark.parametrize("governed", [False, True])
def test_actual_sql_resolves_engine_schema_and_declared_projection(governed):
    db, _, _ = _db(governed)
    expected = VIEW_COLUMNS if governed else {v["name"]: tuple(v["columns"]) for v in _contract()["views"]}
    for view, columns in expected.items():
        assert tuple(d[0] for d in db.execute(f"SELECT * FROM {view}").description) == columns
        if governed:
            assert set(columns).isdisjoint(FORBIDDEN_ADVISOR_COLUMNS)
    query = next(iter(_queries(governed).values())).replace("publication_id", "invented_id")
    with pytest.raises(sqlite3.OperationalError, match="no such column"):
        db.execute(query)


@pytest.mark.parametrize("governed", [False, True])
def test_two_real_merged_proposals_and_late_same_id_edits(governed):
    db, _, prefix = _db(governed)
    pub = _seed(db)
    assert len(_rows(db, f"{prefix}_question_results")) == 4
    assert _rows(db, f"{prefix}_review_findings")
    assert len(_rows(db, f"{prefix}_run_measures")) == len(pub.measure_rows)
    fixes = f"{prefix}_fix_outcomes"
    assert sorted((f["confidence"], f["outcome_status"]) for f in _rows(db, fixes)) == [
        ("Likely", "proposed"), ("Possible", "proposed"),
    ]
    for field, value in (("proposed_content", "replacement"), ("action", "unknown"), ("rank_score", 2),
                         ("reach", "domain"), ("owner_ref", "edited"), ("expected_effect_json", "{}")):
        db.execute("SAVEPOINT edit")
        db.execute(f"UPDATE recommendations SET {field}=? WHERE confidence='Likely'", (value,))
        assert not _rows(db, fixes), field
        assert len(_rows(db, f"{prefix}_question_results")) == 4
        db.execute("ROLLBACK TO edit")
    db.execute("DELETE FROM recommendations WHERE confidence='Possible'")
    assert not _rows(db, fixes)


@pytest.mark.parametrize("governed", [False, True])
def test_corrupt_or_incomplete_publication_rejected_by_all_projections(governed):
    db, _, _ = _db(governed)
    _seed(db)
    views = _queries(governed)
    assert all(_rows(db, view) for view in views)
    for mutation in (
        "UPDATE runs SET status='running'",
        "UPDATE runs SET publication_meta_json=json_set(publication_meta_json, '$.verification_proofs', '[]')",
        "UPDATE runs SET config_json=json_set(config_json, '$.mode', 'interactive')",
        "UPDATE runs SET publication_required_version=1",
        "UPDATE runs SET publication_meta_json=json_set(publication_meta_json, '$.output_version', NULL)",
        "UPDATE runs SET publication_meta_json=json_set(publication_meta_json, '$.report_sha256', NULL)",
        "UPDATE runs SET publication_meta_json=json_set(publication_meta_json, '$.output_version', 2)",
        "UPDATE runs SET publication_meta_json=json_set(publication_meta_json, '$.report_sha256', 'bad')",
        """UPDATE runs SET publication_meta_json=json_set(publication_meta_json,
           '$.output_version', 1, '$.report_sha256', lower(hex(zeroblob(32))) || char(10))""",
        "UPDATE runs SET publication_meta_json=json_remove(publication_meta_json, '$.verification_proofs')",
        "UPDATE runs SET publication_meta_json=json_set(publication_meta_json, '$.input_digest', lower(hex(zeroblob(32))))",
        "UPDATE runs SET publication_meta_json=json_set(publication_meta_json, '$.integrity_digest', lower(hex(zeroblob(32))))",
        """UPDATE runs SET publication_meta_json='{"schema_version":2,'||substr(publication_meta_json,2)""",
        "UPDATE question_evaluation_results SET answer_outcome='pass' WHERE question_id='b'",
        "UPDATE question_evaluation_results SET evidence_refs_json='{}' WHERE question_id='b'",
        "UPDATE run_evaluation_results SET numerator=43 WHERE measure_id='fix_confidence'",
        "DELETE FROM question_evaluation_results WHERE question_id='b'",
        "DELETE FROM run_evaluation_results WHERE measure_id='fix_confidence'",
        "INSERT INTO runs SELECT * FROM runs",
    ):
        db.execute("SAVEPOINT mutate")
        db.execute(mutation)
        assert {name: len(_rows(db, name)) for name in views} == dict.fromkeys(views, 0), mutation
        db.execute("ROLLBACK TO mutate")


def test_current_question_access_and_historical_eligibility_are_independent():
    db, caller, _ = _db(True)
    _seed(db)
    db.execute("UPDATE caller_entitlements SET all_cited_assets_readable=0 WHERE question_id='b'")
    assert {q["question_ref"] for q in _rows(db, "advisor_question_results")} == {"a", "c", "d"}
    assert all(f["question_ref"] != "b" for f in _rows(db, "advisor_review_findings"))
    assert [f["confidence"] for f in _rows(db, "advisor_fix_outcomes")] == ["Possible"]
    for m in _rows(db, "advisor_run_measures"):
        assert m["status"] == "unknown_restricted"
        assert all(m[k] is None for k in ("numerator", "denominator", "total_questions", "value_ratio", "known_incomplete_count"))
    caller["user"] = None
    assert not any(_rows(db, view) for view in VIEW_COLUMNS)


def test_default_admin_only_and_caller_gate_apply_to_all_projections():
    db, caller = warehouse()
    for name, ddl in build_advisor_view_ddls(
        engine_catalog="main", engine_schema="engine", serving_catalog="main", access_group="eval_users",
    ).items():
        db.execute(f"CREATE VIEW {name} AS {sqlite_select(ddl)}")
    _seed(db)
    assert all(m["status"] == "unknown_restricted" for m in _rows(db, "advisor_run_measures"))
    for view in ("advisor_question_results", "advisor_review_findings", "advisor_fix_outcomes"):
        assert not _rows(db, view)
    caller["groups"] = {"admins"}
    assert all(_rows(db, view) for view in VIEW_COLUMNS)
    caller["groups"] = set()
    assert not any(_rows(db, view) for view in VIEW_COLUMNS)


@pytest.mark.parametrize("entitlements", [None, "main.serving.caller_entitlements"])
def test_workspace_admin_is_not_an_account_group_and_still_needs_current_entitlements(entitlements):
    db, caller = warehouse()
    for name, ddl in build_advisor_view_ddls(
        engine_catalog="main", engine_schema="engine", serving_catalog="main",
        entitlement_table=entitlements,
    ).items():
        db.execute(f"CREATE VIEW {name} AS {sqlite_select(ddl)}")
    _seed(db)
    caller.update(groups={"admins"}, account_groups=set())
    assert all(_rows(db, view) for view in VIEW_COLUMNS)
    if entitlements:
        db.execute("UPDATE caller_entitlements SET all_cited_assets_readable=0 WHERE question_id='b'")
        assert {q["question_ref"] for q in _rows(db, "advisor_question_results")} == {"a", "c", "d"}
        assert all(row["status"] == "unknown_restricted" for row in _rows(db, "advisor_run_measures"))
    caller.update(groups=set(), account_groups={"admins"})
    assert not any(_rows(db, view) for view in VIEW_COLUMNS)


def test_configured_account_group_must_also_be_assigned_in_the_workspace():
    db, caller, _ = _db(True)
    _seed(db)
    caller.update(groups=set(), account_groups={"eval_users"})
    assert not any(_rows(db, view) for view in VIEW_COLUMNS)
    caller.update(groups={"eval_users"}, account_groups=set())
    assert not any(_rows(db, view) for view in VIEW_COLUMNS)
    caller.update(groups={"eval_users"}, account_groups={"eval_users"})
    assert all(_rows(db, view) for view in VIEW_COLUMNS)


def test_holdout_dispute_and_persona_isolation_on_real_v2_rows():
    db, _, _ = _db(True)
    args = _inputs()
    rid = args["run"]["run_id"]
    args["questions"][0] = _q(rid, "a", {"holdout": True})
    args["observations"][1] = _obs(rid, "b", trace_id="tr-b")
    args["observations"].append(_obs(rid, "c", persona="viewer"))
    args["scores"].extend([
        dict(score("b", "rows_match", "fail", repeat=1, reason="rows_differ"), trace_id="tr-b"),
        dict(score("b", "reference_wrong", judged_outcome("reference_wrong", pick="reference_wrong"),
                   repeat=1, kind="ai", reason="reference_wrong"), trace_id="tr-b", grader_ref=REVIEW_REF,
             evidence={"schema_version": 1, "pick": "reference_wrong", "rows_match": "rows_differ",
                       "prompt": REVIEW_REF, "prompt_hash": REVIEW_HASH}),
        dict(score("c", "persona_outcome", "pass"), persona="viewer"),
    ])
    _seed(db, args)
    questions = {(q["question_ref"], q["asker_ref"]): q for q in _rows(db, "advisor_question_results")}
    held = questions["a", "base"]
    assert held["is_holdout"] and held["review_direction"] == "improve_benchmark"
    assert held["answer_verdict"] is None and held["review_reason_count"] is None and not held["has_placed_diagnosis"]
    assert questions["b", "base"]["is_disputed"] and not questions["b", "base"]["has_placed_diagnosis"]
    assert questions["c", "base"]["has_placed_diagnosis"] and not questions["c", "persona:viewer"]["has_placed_diagnosis"]
    assert questions["c", "persona:viewer"]["cohort"] == "persona:viewer"
    findings = [r for r in _rows(db, "advisor_review_findings") if r["question_ref"] in ("a", "b")]
    assert {r["question_ref"] for r in findings} == {"a", "b"}
    assert all(r["direction"] == "improve_benchmark" for r in findings)
    assert all(r[k] is None for r in findings if r["question_ref"] == "a"
               for k in ("repeat_num", "turn_num", "check_id", "answer_passed"))
    assert not _rows(db, "advisor_fix_outcomes")
    db.execute("UPDATE caller_entitlements SET ownership_resolved=0 WHERE question_id='d'")
    acc = {m["cohort"]: m for m in _rows(db, "advisor_run_measures") if m["measure_id"] == "answer_accuracy"}
    assert acc["overall"]["status"] == "unknown_restricted" and acc["persona:viewer"]["value_ratio"] == 1.0


@pytest.mark.parametrize("governed", [False, True])
def test_ineligible_pin_does_not_certify_a_merged_proposal(governed):
    db, _, prefix = _db(governed)
    args = _inputs()
    args["observations"].pop(0)
    _seed(db, args)
    assert len(_rows(db, f"{prefix}_question_results")) == 4
    assert not _rows(db, f"{prefix}_fix_outcomes")


def _copy_publications(db, engine):
    for table in TABLES:
        if table.name in SOURCES:
            for row in engine.table(table.name).rows:
                insert(db, table.name, {k: coerce(v, table.col(k).type) for k, v in row.items()})
    _allow(db)


@pytest.mark.parametrize("side", [BEFORE, AFTER])
def test_a_restricted_control_must_hide_the_whole_comparison(side):
    engine = FakeSqlEngine()
    services, cfg, _ = _pair(engine=engine)
    run_phase("publish", AFTER, cfg, services)
    db, _, _ = _db(True)
    _copy_publications(db, engine)
    result, = _rows(db, "advisor_fix_outcomes")
    assert result["outcome_status"] == "verified" and result["improved"] == 4
    db.execute("UPDATE caller_entitlements SET all_cited_assets_readable=0 WHERE run_id=? AND question_id='control-0'",
               (side,))
    assert not _rows(db, "advisor_fix_outcomes")


@pytest.mark.parametrize("governed", [True, False])
def test_matching_replacement_groups_cannot_inherit_the_published_comparison(governed):
    engine = FakeSqlEngine()
    services, cfg, _ = _pair(engine=engine)
    run_phase("publish", AFTER, cfg, services)
    for rid in (BEFORE, AFTER):
        _rebind(services.store, rid)
    db, _, prefix = _db(governed)
    _copy_publications(db, engine)
    assert _rows(db, "verifications")[0]["result"] == "verified"
    assert not _rows(db, f"{prefix}_fix_outcomes")


@pytest.mark.parametrize("governed", [False, True])
def test_v2_pair_is_bound_to_both_revisions_application_and_exact_verification(governed):
    db, _, prefix = _db(governed)
    engine, store, before, after, *_ = _published_pair()
    _copy_publications(db, engine)
    fixes = f"{prefix}_fix_outcomes"
    verified, = _rows(db, fixes)
    source, = _rows(db, "verifications")
    assert verified["outcome_status"] == source["result"]
    assert verified["before_publication_ref"] == store.get_run(before)["publication_id"]
    assert verified["retest_publication_ref"] == store.get_run(after)["publication_id"]
    assert verified["retest_run_ref"] == after
    assert all(verified[k] == source[k] for k in ("improved", "regressed", "changed", "p_value"))
    assert source["publication_id"] == verified["retest_publication_ref"]
    db.execute("SAVEPOINT interrupted")
    insert(db, "verifications", dict(source, publication_id="e" * 64, result="regressed"))
    assert _rows(db, fixes) == [verified]
    db.execute("ROLLBACK TO interrupted")
    for mutation in (
        "UPDATE verifications SET publication_id=NULL",
        "UPDATE runs SET publication_meta_json=json_set(publication_meta_json, '$.report_sha256', 'bad') WHERE run_id=:before",
        "UPDATE runs SET publication_meta_json=json_set(publication_meta_json, '$.output_version', '1') WHERE run_id=:after",
        "UPDATE runs SET publication_id='new' WHERE run_id=:before",
        "UPDATE runs SET publication_id='new' WHERE run_id=:after",
        "UPDATE runs SET status='running' WHERE run_id=:after",
        "UPDATE runs SET question_set_version='new' WHERE run_id=:after",
        "UPDATE runs SET repeats=1 WHERE run_id=:after",
        "UPDATE runs SET scope='other' WHERE run_id=:after",
        "UPDATE runs SET eval_identity='group' WHERE run_id=:after",
        "UPDATE runs SET publication_required_version=1 WHERE run_id=:after",
        """UPDATE runs SET publication_meta_json=json_set(publication_meta_json,
           '$.verification_proofs[0].retest_publication_id', 'new') WHERE run_id=:after""",
        """UPDATE runs SET publication_meta_json=json_set(publication_meta_json,
           '$.verification_proofs[0].p_value', 'not-a-number') WHERE run_id=:after""",
        "UPDATE verifications SET result='regressed'",
        "UPDATE verifications SET changed=changed+1, improved=improved+1",
        "UPDATE verifications SET p_value=0.123",
        "UPDATE verifications SET must_never_break_breaks='[]'",
        "UPDATE verifications SET detail_json='{}'",
        "UPDATE verifications SET verified_at='2026-12-15T11:30:00+00:00'",
        "UPDATE fix_applications SET proposal_hash='other'",
        "UPDATE fix_applications SET applied_at='2026-12-14T10:10:00+00:00'",
        "INSERT INTO fix_applications SELECT * FROM fix_applications",
        "INSERT INTO verifications SELECT * FROM verifications",
        "DELETE FROM verifications",
        "DELETE FROM fix_applications",
        "DELETE FROM question_evaluation_results WHERE run_id=:after",
    ):
        db.execute("SAVEPOINT mutate")
        db.execute(mutation, {"before": before, "after": after})
        assert not _rows(db, fixes), mutation
        db.execute("ROLLBACK TO mutate")
    if governed:
        db.execute("UPDATE caller_entitlements SET retest_run_readable=0 WHERE proposal_id IS NOT NULL")
        assert not _rows(db, fixes)
        db.execute("UPDATE caller_entitlements SET retest_run_readable=1")
        db.execute("DELETE FROM caller_entitlements WHERE run_id=?", (after,))
        assert not _rows(db, fixes)


@pytest.mark.parametrize("governed", [False, True])
def test_v1_read_only_membership_never_uses_current_content_or_retest_pointer(governed):
    db, _, prefix = _db(governed)
    args = _inputs()
    pub = results.build_publication(**args)
    old = "367d811d4af8bf1e81a21469f72622d19deb500b1b857fe2d06f6816504fca20"
    meta = json.loads(pub.meta_json)
    del meta["verification_proofs"]
    meta.update(schema_version=1, input_digest="1" * 64,
                integrity_digest="ef9217c569fdec34e4cff860819a3db9166bdfef97f6d30e3038d541f8ba7344")
    qs = []
    for row in pub.question_rows:
        refs = json.loads(row["evidence_refs_json"])
        del refs["proposal_proofs"]
        refs["schema_version"] = 1
        qs.append(dict(row, publication_id=old, evidence_refs_json=json.dumps(refs, sort_keys=True)))
    ms = [dict(m, publication_id=old) for m in pub.measure_rows]
    run = dict(args["run"], publication_id=old, publication_required_version=1, publication_meta_json=json.dumps(meta))
    assert results.verify_publication_integrity(run, qs, ms) == (True, None)
    insert(db, "runs", run)
    for row in qs:
        insert(db, "question_evaluation_results", row)
    for row in ms:
        insert(db, "run_evaluation_results", row)
    for rec in args["recommendations"]:
        insert(db, "recommendations", dict(rec.to_row(), action="late substitution", owner_role="late owner"))
    _allow(db)
    assert len(_rows(db, f"{prefix}_question_results")) == len(qs)
    assert len(_rows(db, f"{prefix}_run_measures")) == len(ms)
    assert _rows(db, f"{prefix}_review_findings")
    fixes = f"{prefix}_fix_outcomes"
    rows = _rows(db, fixes)
    assert len(rows) == 2
    action = "action_code" if governed else "action"
    assert all(row[k] is None for row in rows for k in ("lever", action, "owner_role", "confidence", "reach"))
    key = rows[0]["proposal_ref"]
    insert(db, "fix_applications", {"recommendation_id": key, "before_run_id": pub.run_id, "applied_at": T0})
    assert {f["outcome_status"] for f in _rows(db, fixes)} == {"proposed", "applied_pending_retest"}
    insert(db, "runs", {"run_id": "retest", "publication_id": "f" * 64})
    insert(db, "verifications", {"recommendation_id": key, "retest_run_id": "retest", "before_run_id": pub.run_id,
                                 "result": "verified", "verified_at": T1})
    assert [f["proposal_ref"] for f in _rows(db, fixes)] == [rows[1]["proposal_ref"]]


def _retest(db, before, app, rid, when, *, missing=False, p_value=0.5, guard_status="no_set"):
    members = ["a", "b"]
    record = {
        "schema_version": 1, "recommendation_ids": [app["recommendation_id"]], "target_version": "a" * 64,
        "question_ids": members, "must_never_break_ref": None,
        "fixes": [{"recommendation_id": app["recommendation_id"], "before_run_id": before.run_id,
                   "applied_at": app["applied_at"].isoformat(), "question_ids": members}],
    }
    run = dict(_run(rid, config={"retest": record}, repeats=1), started_at=when, eval_identity="app")
    candidate = results.build_publication(
        run=run, questions=[_q(rid, q, {"reference_sql": "SELECT 1"}) for q in members],
        observations=[_obs(rid, q) for q in members if not missing or q != "b"],
        scores=[dict(score(q, "rows_match", "pass"), run_id=rid) for q in members],
        recommendations=[], diagnoses=[], status="succeeded", published_at=when + timedelta(minutes=10),
    )
    row = {
        "recommendation_id": app["recommendation_id"], "before_run_id": before.run_id, "retest_run_id": rid,
        "improved": 2, "regressed": 0, "changed": 2, "p_value": p_value, "result": "not_enough_evidence",
        "must_never_break_breaks": json.dumps({"schema_version": 1, "status": guard_status,
                                               "question_ids": [], "unproven_ids": []}),
        "detail_json": '{"schema_version": 1}',
        "verified_at": when + timedelta(minutes=5),
    }
    proof = verification_proof(row, app, before.publication_id)
    sealed = results.bind_verifications(candidate, [proof])
    _commit(db, run, sealed)
    insert(db, "verifications", row)
    return sealed


@pytest.mark.parametrize("versioned", [False, True])
def test_pair_access_cannot_authorize_a_third_guard_baseline(versioned):
    db, _, _ = _db(True)
    args = _inputs()
    args["run"]["eval_identity"] = "app"
    before = _seed(db, args)
    rec = args["recommendations"][0].to_row()
    app = {"recommendation_id": rec["recommendation_id"], "before_run_id": before.run_id,
           "applied_at": T0 + timedelta(minutes=2), "proposal_hash": proposal_hash(rec)}
    insert(db, "fix_applications", app)
    for i, status in enumerate(("no_set", "not_read", "checked", "unknown", None)):
        _retest(db, before, app, f"pair-{i}", T1 + timedelta(hours=i), guard_status=status)
    if versioned:
        db.execute("""UPDATE runs SET publication_meta_json=json_set(publication_meta_json,
                   '$.output_version', 1, '$.report_sha256', ?) WHERE run_id LIKE 'pair-%'""", ("c" * 64,))
        db.execute("""UPDATE verifications SET publication_id=(
                   SELECT publication_id FROM runs WHERE run_id=retest_run_id)""")
    _allow(db)
    assert len(_rows(db, "verifications")) == 5
    assert sorted(r["retest_run_ref"] for r in _rows(db, "advisor_fix_outcomes")
                  if r["proposal_ref"] == rec["recommendation_id"]) == ["pair-0", "pair-1"]
    # An interrupted revision cannot supply a more permissive guard for a sealed verdict.
    unchecked = next(r for r in _rows(db, "verifications") if r["retest_run_id"] == "pair-0")
    insert(db, "verifications", dict(unchecked, retest_run_id="pair-2", publication_id="e" * 64))
    assert sorted(r["retest_run_ref"] for r in _rows(db, "advisor_fix_outcomes")
                  if r["proposal_ref"] == rec["recommendation_id"]) == ["pair-0", "pair-1"]


def test_integral_json_probability_has_the_same_double_value_in_both_readers():
    db, _, _ = _db(True)
    args = _inputs()
    args["run"]["eval_identity"] = "app"
    before = _seed(db, args)
    rec = args["recommendations"][0].to_row()
    app = {"recommendation_id": rec["recommendation_id"], "before_run_id": before.run_id,
           "applied_at": T0 + timedelta(minutes=2), "proposal_hash": proposal_hash(rec)}
    insert(db, "fix_applications", app)
    after = _retest(db, before, app, "retest", T1, p_value=1.0)
    _allow(db)
    meta = json.loads(after.meta_json)
    meta["verification_proofs"][0]["p_value"] = 1
    header = dict(_header(after), publication_meta_json=json.dumps(meta))
    db.execute("UPDATE runs SET publication_meta_json=? WHERE run_id=?", (header["publication_meta_json"], after.run_id))
    assert [r["p_value"] for r in _rows(db, "advisor_fix_outcomes") if r["retest_run_ref"]] == [1.0]
    assert results.verify_publication_integrity(header, after.question_rows, after.measure_rows) == (True, None)
    for invalid in (True, "1", -1, 2):
        meta["verification_proofs"][0]["p_value"] = invalid
        header["publication_meta_json"] = json.dumps(meta)
        assert not results.verify_publication_integrity(header, after.question_rows, after.measure_rows)[0]


@pytest.mark.parametrize("governed", [False, True])
def test_multiple_exact_pairs_survive_reapplication_but_not_an_unanswered_member(governed):
    db, _, prefix = _db(governed)
    args = _inputs()
    args["run"]["eval_identity"] = "app"
    before = _seed(db, args)
    rec = args["recommendations"][0].to_row()
    app = {"recommendation_id": rec["recommendation_id"], "before_run_id": before.run_id,
           "applied_at": T0 + timedelta(minutes=2), "proposal_hash": proposal_hash(rec)}
    insert(db, "fix_applications", app)
    one = _retest(db, before, app, "retest-1", T1)
    app["applied_at"] = T1 + timedelta(minutes=15)
    insert(db, "fix_applications", app)
    two = _retest(db, before, app, "retest-2", T1 + timedelta(minutes=30))
    _retest(db, before, app, "unanswered", T1 + timedelta(hours=1), missing=True)
    _allow(db)

    def pairs():
        return sorted((r["retest_run_ref"], r["retest_publication_ref"]) for r in _rows(db, f"{prefix}_fix_outcomes")
                      if r["proposal_ref"] == app["recommendation_id"])

    assert pairs() == [(one.run_id, one.publication_id), (two.run_id, two.publication_id)]
    db.execute("""UPDATE runs SET config_json=json_set(config_json,'$.retest.fixes[0].question_ids',json('["a"]'))
                  WHERE run_id=?""", (two.run_id,))
    assert pairs() == [(one.run_id, one.publication_id)]
