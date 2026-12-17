"""qa's AC-WI-M2-13.1 scorecard parity test, three-way with qa's own oracle.

The same rows (`fixtures/scorecard_parity_rows.json`, in the uc/genie_one_eval.yaml shapes) go to:
- the backend: the real router's `GET /runs/{run_id}/scorecard`, over the backend tests' in-memory warehouse
  (`backend/tests/_g1e_fakes.py`), so the rows pass through the backend's own SQL (`repeat = 0` included);
- the engine: `report/scorecard.py`'s `compute_measures`, on the rows that warehouse holds;
- qa's oracle, below: package/diagnosis.yaml's measure rule read from the contract file, and pinned to the
  numbers written out by hand in `test_wi_m2_13_the_oracle_matches_the_hand_computed_figures`. Without the
  oracle, two implementations wrong in the same way would agree.

Per measure, `status`, `value` (exactly), `evaluable`, `total` and `failed_question_ids` are compared; the
backend's `misses_total`, `uncalibrated_questions` and misses by layer are compared with the oracle too
(misses by layer has its engine parity in AC-WI-M2-21.5).

ADR-030 option A (diagnosis 1.2, `in_measure: false` on `facts_match`): no facts_match outcome enters Answer
accuracy, on either side (app-backend 4f3c61d3, ai-engineer de08e879). Cases q-09 (A), q-03 (B) and q-04 (C)
are F-034's AC-WI-M2-05.7.

Fix confidence follows diagnosis 1.3: a miss is a question with a `diagnoses`
row, and a Likely recommendation names its misses in `expected_effect.question_ids`, never `evidence.question_ids`.
The fixture has one case for each rule: q-10 (fails, no diagnosis) and the Benchmark-fix recommendation (its
evidence lists q-06; its expected_effect, q-07). The engine's `compute_measures` gets the run's `diagnoses` rows
(F-040 AC-WI-M2-11.6, ai-engineer d3227244).
"""

from __future__ import annotations

import ast
import copy
import functools
import hashlib
import json
import os
import random
from pathlib import Path

import pytest

from backend.tests import _g1e_fakes as fakes
from backend.tests._g1e_fakes import contract, g1e, validate_against  # noqa: F401 - g1e is a fixture

from ._contracts import REPO_ROOT, load_contract, parse_version

FIXTURE = Path(__file__).parent / "fixtures" / "scorecard_parity_rows.json"
# Read once: parsing api/openapi.yaml costs more than a run's whole scorecard, and both readers only read.
_read_contract = functools.cache(contract)
BACKEND_RESULTS = REPO_ROOT / "backend" / "services" / "genie_one_eval_results.py"
MEASURE_IDS = ("answer_accuracy", "source_quality", "consistency", "conversation_quality",
               "fix_confidence", "context_readiness")


# ── the fixture ──────────────────────────────────────────────────────────────

def _fixture() -> dict:
    return json.loads(FIXTURE.read_text(encoding="utf-8"))


def _recommendation_id(run_id: str, lever: str, target_ref: str, category: str) -> str:
    return hashlib.sha256(f"{run_id}|{lever}|{target_ref}|{category}".encode()).hexdigest()


def _zero_source_quality(doc: dict) -> dict:
    """Every Source quality check not evaluable; q-05, whose citation_match was its only fail, is no
    longer a miss, so its diagnosis and recommendation go too."""
    doc = copy.deepcopy(doc)
    checks = {"citation_match", "defined_term_cited", "freshness"}
    doc["scores"] = [[q, r, c, "not_evaluable", "no_citations", g] if c in checks else [q, r, c, o, why, g]
                     for q, r, c, o, why, g in doc["scores"]]
    doc["diagnoses"] = [d for d in doc["diagnoses"] if d["question_id"] != "q-05"]
    doc["recommendations"] = [r for r in doc["recommendations"] if r["question_ids"] != ["q-05"]]
    return doc


def _seed(warehouse, doc: dict) -> None:
    run_id = doc["run_id"]
    warehouse.create_contract_tables()
    warehouse.insert(
        "runs", run_id=run_id, scope="finance-revenue",
        question_set_ref="/Volumes/main/genie_one_eval/question_sets/parity.yaml",
        question_set_version="ab" * 32, status="succeeded", phase="publish",
        triggered_by="admin@example.com", eval_identity="app", repeats=2,
        config_json=json.dumps({"schema_version": 1}), job_run_id=None,
        started_at="2026-10-30T10:00:00+00:00", finished_at="2026-10-30T10:20:00+00:00",
        cost_json=None, error=None)
    for qid in doc["cases"]:
        # CD2f: these questions are graded by rows_match (their scores are), so each carries reference SQL; the answer
        # rule names rows_match for them. Their facts, where a case has them, are never a second verdict.
        warehouse.insert("questions", run_id=run_id, question_id=qid, kind="target",
                         question=f"Question {qid}?", persona="default",
                         expectations_json=json.dumps({"schema_version": 1, "reference_sql": "SELECT 1"}))
    for qid, repeat, check_id, outcome, reason, grader_kind in doc["scores"]:
        warehouse.insert("scores", run_id=run_id, question_id=qid, repeat=repeat, check_id=check_id,
                         outcome=outcome, reason=reason, grader_kind=grader_kind, probability=None,
                         grader_ref=f"{grader_kind}.{check_id}@1",
                         evidence_json=json.dumps({"schema_version": 1}), trace_id=None)
    for d in doc["diagnoses"]:
        warehouse.insert("diagnoses", run_id=run_id, reason=f"Why {d['question_id']} missed.",
                         provisional=True, inconsistent=False, secondary_json=None, **d)
    for r in doc["recommendations"]:
        warehouse.insert(
            "recommendations",
            recommendation_id=_recommendation_id(run_id, r["lever"], r["target_ref"], r["category"]),
            run_id=run_id, theme_id=None, lever=r["lever"], action=r["action"], target_ref=r["target_ref"],
            owner_role=r["owner_role"], owner_ref=r["owner_ref"], proposed_content="content",
            evidence_json=json.dumps({"schema_version": 1, "category": r["category"], "step": r["step"],
                                      "question_ids": r.get("evidence_question_ids", r["question_ids"]),
                                      "items": []}),
            expected_effect_json=json.dumps({"schema_version": 1, "question_ids": r["question_ids"]}),
            reach="asset", prerequisites_json=json.dumps({"schema_version": 1, "items": []}),
            confidence=r["confidence"], verification_status="pending", rank_score=None)


# ── qa's oracle (package/diagnosis.yaml, read from the contract) ─────────────

def _diagnosis_contract() -> dict:
    doc = load_contract("package/diagnosis.yaml")
    assert parse_version(doc["version"]) >= (1, 2), "the oracle needs diagnosis 1.2's in_measure"
    return doc


def oracle(doc: dict) -> dict:
    """The scorecard from the contract's rules, on the combined verdicts (repeat 0) only:
    - a check counts in a measure when it is exact tier, names the measure, and its in_measure isn't false;
    - a question is evaluable for a measure when one of those checks is pass or fail, and passes when every
      such one passes; uncalibrated and not_evaluable count in neither; value = passed / evaluable, null at 0;
    - a measure marked m2: not_run is not_run, evaluable 0, value null;
    - Fix confidence (diagnosis 1.3): the misses are the questions with a diagnoses row, so a failed question no
      rule places isn't one; a miss passes when a Likely recommendation names it in expected_effect.question_ids
      (the fixture's `question_ids`), never in evidence.question_ids;
    - misses by layer: the category's layer, and for context the sublayer of the asset_ref's kind
      (context_sublayer_by_ref_kind); a category with no layer counts under none."""
    contract = _diagnosis_contract()
    counts = {c["id"]: c["measure"] for c in contract["check_ids"]
              if c["tier"] == "exact" and c.get("measure") and c.get("in_measure", True) is not False}
    run_status = {m["id"]: m["m2"] for m in contract["measures"]}
    questions = sorted(doc["cases"])
    total = len(questions)

    outcomes: dict[str, dict[str, list[str]]] = {m: {} for m in run_status}
    for qid, repeat, check_id, outcome, _, _ in doc["scores"]:
        if repeat == 0 and check_id in counts and outcome in ("pass", "fail"):
            outcomes[counts[check_id]].setdefault(qid, []).append(outcome)

    misses = sorted({d["question_id"] for d in doc["diagnoses"]})
    likely = {q for r in doc["recommendations"] if r["confidence"] == "Likely"
              for q in r["question_ids"]}  # expected_effect.question_ids; evidence_question_ids never count
    measures = {}
    for mid, m2 in run_status.items():
        if m2 == "not_run":
            measures[mid] = {"status": "not_run", "value": None, "evaluable": 0, "total": total,
                             "failed_question_ids": []}
            continue
        if mid == "fix_confidence":
            evaluated = {q: ["pass" if q in likely else "fail"] for q in misses}
            measure_total = len(misses)
        else:
            evaluated, measure_total = outcomes[mid], total
        failed = sorted(q for q, outs in evaluated.items() if any(o != "pass" for o in outs))
        evaluable = len(evaluated)
        measures[mid] = {"status": "computed" if evaluable else "no_evaluable",
                         "value": (evaluable - len(failed)) / evaluable if evaluable else None,
                         "evaluable": evaluable, "total": measure_total, "failed_question_ids": failed}

    layer_of = {c["id"]: c["layer"] for c in contract["categories"]}
    sublayer_of = contract["context_sublayer_by_ref_kind"]
    by_layer: dict[tuple[str, str | None], set[str]] = {}
    for d in doc["diagnoses"]:
        layer = layer_of[d["category"]]
        if layer is None:
            continue
        kind = (d["asset_ref"] or "").split(":", 1)[0] if d["asset_ref"] and ":" in d["asset_ref"] else None
        sub = sublayer_of.get(kind) if layer == "context" and kind else None
        by_layer.setdefault((layer, sub), set()).add(d["question_id"])
    order = [(layer, sub) for layer in contract["layers"]
             for sub in ((*contract["context_sublayers"], None) if layer == "context" else (None,))]
    layers = [{"layer": layer, "sublayer": sub, "count": len(by_layer[(layer, sub)]),
               "question_ids": sorted(by_layer[(layer, sub)])} for layer, sub in order if (layer, sub) in by_layer]
    # JUDGE-1 (api 1.195): uncalibrated_questions is always 0; an older uncalibrated row is read as its verdict
    return {"measures": measures, "misses_total": len(misses), "misses_by_layer": layers,
            "uncalibrated_questions": 0}


# ── the two implementations, on the same rows ────────────────────────────────

def _backend(rig, doc: dict) -> dict:
    _seed(rig.warehouse, doc)
    response = rig.get(f"/runs/{doc['run_id']}/scorecard")
    assert response.status_code == 200, response.text
    body = response.json()
    validate_against(_read_contract("api/openapi.yaml"), "Scorecard", body)
    assert [m["id"] for m in body["measures"]] == list(MEASURE_IDS)
    return body


def _engine(rig, doc: dict) -> dict[str, dict]:
    from genie_one_eval.report.scorecard import compute_measures
    from genie_one_eval.rules.answer import checks_of, judge_trusted

    questions = rig.warehouse.rows("questions")
    # CD2f/CD2g: each question's answer check and the run's Correctness judge trust, from the same rows the store reads.
    calibration = next((c for c in rig.warehouse.rows("calibrations") if c["judge"] == "correctness"), None)
    measures = compute_measures(rig.warehouse.rows("scores"), rig.warehouse.rows("recommendations"),
                                question_ids=[q["question_id"] for q in questions],
                                diagnoses=rig.warehouse.rows("diagnoses"),
                                answer_checks=checks_of(questions), judge_trusted=judge_trusted(calibration))
    assert [m["id"] for m in measures] == list(MEASURE_IDS)
    return {m["id"]: m for m in measures}


def _figures(measure: dict) -> dict:
    return {k: measure[k] for k in ("status", "value", "evaluable", "total", "failed_question_ids")}


# ── tests ────────────────────────────────────────────────────────────────────

def test_wi_m2_13_the_oracle_matches_the_hand_computed_figures():
    """The oracle against numbers written out from the fixture's cases (no implementation runs)."""
    want = oracle(_fixture())
    assert {m: (f["status"], f["value"], f["evaluable"], f["total"], f["failed_question_ids"])
            for m, f in want["measures"].items()} == {
        # rows_match only: q-01, q-05, q-06, q-09 pass; q-02, q-07, q-10 fail; q-03 (case B), q-04 (case C) and
        # q-08 count in neither; q-09 (case A) passes though its facts_match fails.
        "answer_accuracy": ("computed", 4 / 7, 7, 10, ["q-02", "q-07", "q-10"]),
        # citation_match, defined_term_cited, freshness: q-04 and q-08 aren't evaluable.
        "source_quality": ("computed", 7 / 8, 8, 10, ["q-05"]),
        "consistency": ("computed", 8 / 9, 9, 10, ["q-06"]),
        "conversation_quality": ("not_run", None, 0, 10, []),
        # diagnosis 1.3: misses are the diagnosed q-02, q-03, q-05, q-06, q-07, q-09; q-10 fails but has no
        # diagnosis, so it isn't one. Likely by expected_effect: q-02, q-05, q-07. The Benchmark-fix
        # recommendation's evidence lists q-06, which doesn't count; Possible doesn't count either.
        "fix_confidence": ("computed", 3 / 6, 6, 6, ["q-03", "q-06", "q-09"]),
        # q-08's source_exists pass changes nothing: not_run.
        "context_readiness": ("not_run", None, 0, 10, []),
    }
    assert (want["misses_total"], want["uncalibrated_questions"]) == (6, 0)  # JUDGE-1: always 0
    assert want["misses_by_layer"] == [
        {"layer": "context", "sublayer": "pages", "count": 1, "question_ids": ["q-03"]},
        {"layer": "context", "sublayer": "metric_views", "count": 1, "question_ids": ["q-05"]},
        {"layer": "context", "sublayer": "comments", "count": 1, "question_ids": ["q-09"]},
        {"layer": "agent", "sublayer": None, "count": 1, "question_ids": ["q-02"]},
        {"layer": "access", "sublayer": None, "count": 1, "question_ids": ["q-06"]},
    ]
    zero = oracle(_zero_source_quality(_fixture()))["measures"]
    assert _figures(zero["source_quality"]) == {"status": "no_evaluable", "value": None, "evaluable": 0,
                                                "total": 10, "failed_question_ids": []}
    assert (zero["fix_confidence"]["value"], zero["fix_confidence"]["evaluable"]) == (2 / 5, 5)


def test_wi_m2_13_backend_scorecard_matches_the_oracle(g1e):
    doc = _fixture()
    body, want = _backend(g1e, doc), oracle(doc)
    for measure in body["measures"]:
        assert _figures(measure) == want["measures"][measure["id"]], measure["id"]
    assert (body["misses_total"], body["uncalibrated_questions"]) == (want["misses_total"],
                                                                      want["uncalibrated_questions"])
    assert body["misses_by_layer"] == want["misses_by_layer"]


@pytest.mark.parametrize("measure_id", MEASURE_IDS)
def test_wi_m2_13_engine_scorecard_matches_the_oracle(g1e, measure_id):
    doc = _fixture()
    _seed(g1e.warehouse, doc)
    assert _figures(_engine(g1e, doc)[measure_id]) == oracle(doc)["measures"][measure_id]


@pytest.mark.parametrize("measure_id", MEASURE_IDS)
def test_wi_m2_13_scorecard_equals_report_scorecard(g1e, measure_id):
    """AC-WI-M2-13.1's contract test: the backend's measure equals report/scorecard.py's on the same rows."""
    doc = _fixture()
    backend = {m["id"]: m for m in _backend(g1e, doc)["measures"]}
    assert _figures(backend[measure_id]) == _figures(_engine(g1e, doc)[measure_id])


@pytest.mark.parametrize("measure_id", ["source_quality", "fix_confidence"])
def test_wi_m2_13_zero_evaluable_backend_matches_the_oracle(g1e, measure_id):
    doc = _zero_source_quality(_fixture())
    backend = {m["id"]: m for m in _backend(g1e, doc)["measures"]}
    assert _figures(backend[measure_id]) == oracle(doc)["measures"][measure_id]


@pytest.mark.parametrize("measure_id", ["source_quality", "fix_confidence"])
def test_wi_m2_13_zero_evaluable_engine_matches_the_oracle(g1e, measure_id):
    doc = _zero_source_quality(_fixture())
    _seed(g1e.warehouse, doc)
    assert _figures(_engine(g1e, doc)[measure_id]) == oracle(doc)["measures"][measure_id]


# ── generated stored runs (core harness PR-JDG-02, MR-JDG-05) ─────────────────
# Seeded random until Hypothesis is locked (manual M18). A run costs a warehouse and three requests, so these
# take a tenth of G1E_PROPERTY_RUNS: 300 per commit (~8 s), 3,000 at the checkpoint's 30,000. A failure names
# the seed and the run; G1E_PROPERTY_RUNS=<(run + 1) x 10> replays it last.

SEED = int(os.environ.get("G1E_PROPERTY_SEED", "20261111"))
STORED_RUNS = max(1, int(os.environ.get("G1E_PROPERTY_RUNS", "3000")) // 10)


def _generated(rng: random.Random) -> dict:
    """A stored run in the fixture's own vocabulary (its checks, each outcome with a reason it carries, its
    diagnosis and recommendation shapes) over 1 to 8 questions; the question IDs, outcomes, misses, the
    recommendations' questions and every order vary. An exact check is never uncalibrated and an AI check never
    decided; a diagnosed question failed at repeat 0, and a failed one may have no diagnosis (case q-10)."""
    base = _fixture()
    checks = sorted({(c, g) for _, _, c, _, _, g in base["scores"]})
    verdicts = sorted({(o, why) for _, _, _, o, why, _ in base["scores"]}, key=str)
    exact = [v for v in verdicts if v[0] != "uncalibrated"]
    judged = [v for v in verdicts if v[0] in ("uncalibrated", "not_evaluable")]
    qids = [f"q-{k:02d}" for k in range(1, rng.randint(1, 8) + 1)]
    scores = [[q, r, c, *rng.choice(exact if g == "exact" else judged), g]
              for q in qids for c, g in checks for r in (0, 1, 2) if rng.random() < 0.7]
    failed = sorted({q for q, r, _, o, _, _ in scores if r == 0 and o == "fail"})
    diagnoses = [{**rng.choice(base["diagnoses"]), "question_id": q} for q in failed if rng.random() < 0.8]
    recommendations = []
    for r in rng.sample(base["recommendations"], rng.randint(0, len(base["recommendations"]))):
        r = {**r, "question_ids": sorted(rng.sample(qids, rng.randint(1, len(qids)))),
             "confidence": rng.choice(("Likely", "Possible"))}
        if rng.random() < 0.3:
            r["evidence_question_ids"] = sorted(rng.sample(qids, rng.randint(1, len(qids))))
        recommendations.append(r)
    return {"run_id": base["run_id"], "cases": dict.fromkeys(qids, "generated"), "scores": scores,
            "diagnoses": diagnoses, "recommendations": recommendations}


def _generated_runs(salt: int):
    for n in range(STORED_RUNS):
        rng = random.Random(f"{SEED}:{salt}:{n}")
        yield f"seed {SEED}, run {n} (G1E_PROPERTY_SEED={SEED})", rng, _generated(rng)


def _fresh(rig) -> None:
    """A new, empty warehouse behind the router, as the g1e fixture installs one."""
    from backend.services import genie_one_eval_store as store

    rig.monkeypatch.setattr(fakes, "contract", _read_contract)  # its tables from uc/genie_one_eval.yaml
    rig.warehouse = fakes.FakeWarehouse()
    rig.monkeypatch.setattr(store, "execute", rig.warehouse)
    rig.monkeypatch.setattr(store, "_ensured_runs_tables", set())
    rig.monkeypatch.setattr(store, "_ensured_tables", set())


def test_wi_m2_13_pr_jdg_02_a_generated_run_scores_alike_in_the_backend_the_engine_and_the_oracle(g1e):
    """PR-JDG-02: every measure equal three ways, and the backend's headline equal to the
    engine's Answer accuracy. Retired per rule as the rules package lands (ADR draft)."""
    seen = set()
    for where, _rng, doc in _generated_runs(1):
        _fresh(g1e)
        backend, engine, want = _backend(g1e, doc), _engine(g1e, doc), oracle(doc)
        for measure in backend["measures"]:
            mid = measure["id"]
            assert _figures(measure) == _figures(engine[mid]) == want["measures"][mid], (where, mid)
        assert (backend["misses_total"], backend["uncalibrated_questions"]) == (
            want["misses_total"], want["uncalibrated_questions"]), where
        assert backend["misses_by_layer"] == want["misses_by_layer"], where
        response = g1e.get(f"/runs/{doc['run_id']}")
        assert response.status_code == 200, (where, response.text)
        headline, accuracy = response.json()["run"]["headline"], engine["answer_accuracy"]
        assert (headline["value"], headline["evaluable"], headline["total"]) == (
            accuracy["value"], accuracy["evaluable"], accuracy["total"]), where
        right = accuracy["evaluable"] - len(accuracy["failed_question_ids"])
        assert headline["right"] == (right if accuracy["evaluable"] else None), where
        seen.add(accuracy["status"])
    assert seen == {"computed", "no_evaluable"}, seen  # both sides of the null rule


def test_wi_m2_13_mr_jdg_05_permuting_a_runs_questions_changes_no_scorecard(g1e):
    """MR-JDG-05: the same run with its questions, scores, diagnoses and recommendations stored in another
    order gives the same scorecard, on both sides."""
    for where, rng, doc in _generated_runs(5):
        _fresh(g1e)
        before, engine = _backend(g1e, doc), _engine(g1e, doc)
        order = list(doc["cases"])
        rng.shuffle(order)
        moved = {**copy.deepcopy(doc), "cases": {q: doc["cases"][q] for q in order}}
        for rows in ("scores", "diagnoses", "recommendations"):
            rng.shuffle(moved[rows])
        _fresh(g1e)
        assert _backend(g1e, moved) == before, where
        assert _engine(g1e, moved) == engine, where


# ADR-059 AD-2: the pure rules package is the one home of a rule the engine and the backend's read path both apply,
# importable by both; its own guard (tests/unit/test_rules_imports.py) keeps it free of the engine.
RULES_PACKAGE = "genie_one_eval.rules"


def test_wi_m2_13_the_backend_scorecard_never_imports_the_engine():
    """The backend computes the scorecard from Delta, without importing the engine; only the pure rules
    package may be read (ADR-059 AD-2)."""
    tree = ast.parse(BACKEND_RESULTS.read_text(encoding="utf-8"))
    imported = {alias.name for node in ast.walk(tree) if isinstance(node, ast.Import) for alias in node.names}
    imported |= {node.module or "" for node in ast.walk(tree) if isinstance(node, ast.ImportFrom)}
    engine = [name for name in imported if name.split(".")[0] == "genie_one_eval"
              and name != RULES_PACKAGE and not name.startswith(RULES_PACKAGE + ".")]
    assert not engine


def test_wi_m2_13_the_rules_exception_is_exact():
    """The allow-list admits the rules package and nothing that only shares its prefix."""
    admitted = lambda name: name == RULES_PACKAGE or name.startswith(RULES_PACKAGE + ".")
    assert admitted("genie_one_eval.rules.citations") and admitted("genie_one_eval.rules")
    assert not admitted("genie_one_eval.rules_engine") and not admitted("genie_one_eval.pipeline")
