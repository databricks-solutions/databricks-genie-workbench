"""E-12's adapter on qa's parity fixture: rows shaped as the warehouse returns them (strings, JSON
text), through e2e_sql's oracle doc builder and the engine. The oracle and the engine must agree, as
the parity test shows they do; any disagreement here is the adapter's fault."""

import json
import sys
from pathlib import Path

QA = Path(__file__).resolve().parents[3]  # tests/e2e/g1e/selftest_e12.py -> the repo root
sys.path.insert(0, str(QA / "tests"))
sys.path.insert(0, str(Path(__file__).parent))
from contract.g1e.test_wi_m2_13_scorecard_parity import _fixture, _recommendation_id, oracle  # noqa: E402
from genie_one_eval.report.scorecard import compute_measures  # noqa: E402

import e2e_sql  # noqa: E402

fx = _fixture()
run = fx["run_id"]
scores = [{"run_id": run, "question_id": q, "repeat": int(rep), "check_id": c, "outcome": o, "reason": r,
           "grader_kind": g, "evidence_json": json.dumps({"schema_version": 1})} for q, rep, c, o, r, g in fx["scores"]]
diags = [{"run_id": run, "reason": "r", "provisional": True, "inconsistent": False, "secondary_json": None, **d}
         for d in fx["diagnoses"]]
recs = [{"recommendation_id": _recommendation_id(run, r["lever"], r["target_ref"], r["category"]), "run_id": run,
         "theme_id": None, "lever": r["lever"], "action": r["action"], "target_ref": r["target_ref"],
         "owner_role": r["owner_role"], "owner_ref": r["owner_ref"], "proposed_content": "c",
         "evidence_json": json.dumps({"schema_version": 1, "category": r["category"], "step": r["step"],
                                      "question_ids": r.get("evidence_question_ids", r["question_ids"]), "items": []}),
         "expected_effect_json": json.dumps({"schema_version": 1, "question_ids": r["question_ids"]}),
         "reach": "asset", "prerequisites_json": json.dumps({"schema_version": 1, "items": []}),
         "confidence": r["confidence"], "verification_status": "pending", "rank_score": None} for r in fx["recommendations"]]
qids = list(fx["cases"])
# CD2f: the fixture's questions are graded by rows_match (reference SQL); the run has no calibrated judge (CD2g).
from genie_one_eval.rules.answer import answer_check

engine = {m["id"]: m for m in compute_measures(scores, recs, question_ids=qids, diagnoses=diags,
                                               answer_checks={q: answer_check({"reference_sql": "SELECT 1"}) for q in qids},
                                               judge_trusted=False)}
doc = {"cases": qids, "scores": [(s["question_id"], s["repeat"], s["check_id"], s["outcome"], s["reason"], s["grader_kind"])
                                 for s in scores],
       "diagnoses": diags,
       "recommendations": [{"confidence": r["confidence"],
                            "question_ids": json.loads(r["expected_effect_json"]).get("question_ids", [])} for r in recs]}
fails = e2e_sql.rule_e12_parity(engine, engine, oracle(doc)["measures"])
print("e12 adapter on the parity fixture:", "agree" if not fails else fails)
sys.exit(1 if fails else 0)
