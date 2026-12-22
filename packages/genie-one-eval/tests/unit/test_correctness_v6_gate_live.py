"""correctness@6's live gate (the human, 2026-12-22): opt-in, never part of check.sh.

The holistic judge replaces correctness@4 only when, on the gateway route, it:
- passes no answer a person labelled wrong (zero unsafe passes), over the labelled set and the Task 7 failure-mode
  suite's decidable cases;
- agrees with every holistic pair of the labelled set;
- reaches the calibration bar (Cohen's kappa, benchmark.yaml calibration) over every judged case.

Each case gets production's own fields and production's own filter: the exact facts check runs first, and a case it
already fails is never sent (it's wrong without the judge, as in a run). Suite labels map to right (none,
missing_incidental_context) or wrong (wrong_value, definition_or_headline_mismatch, missing_required_detail,
contradiction); insufficient_evidence and other aren't decidable and aren't sent.

Runs only when every G1E_GATE_* setting is given:

    G1E_GATE_PROFILE=<cli profile> G1E_GATE_ENDPOINT=<judge endpoint> G1E_GATE_CAP_USD=<hard cap> \\
    G1E_GATE_OUT=<directory outside the repository> [G1E_GATE_PROMPTS=correctness@6,correctness@4] \\
      ./scripts/test.sh packages/genie-one-eval/tests/unit/test_correctness_v6_gate_live.py -s

Every call is tagged run <gate>-<prompt> and scope correctness_gate, so its tokens can be priced from
system.ai_gateway.usage. Replies and the report go to G1E_GATE_OUT only. The suites are synthetic.
"""

from __future__ import annotations

import json
import os
from datetime import UTC, datetime
from pathlib import Path

import pytest
import yaml

LIVE = ("G1E_GATE_PROFILE", "G1E_GATE_ENDPOINT", "G1E_GATE_CAP_USD", "G1E_GATE_OUT")
FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
REPO = Path(__file__).resolve().parents[4]
USD_PER_CALL = float(os.environ.get("G1E_GATE_USD_PER_CALL", "0.06"))  # conservative: the 12-17 trial was ~0.024
RIGHT = {"none", "missing_incidental_context"}
WRONG = {"wrong_value", "definition_or_headline_mismatch", "missing_required_detail", "contradiction"}
SCOPE = "correctness_gate"


def cases() -> list[dict]:
    """Every decidable case, as {id, source, label, holistic, question, answer, facts, expected}."""
    out = []
    for p in yaml.safe_load((FIXTURES / "correctness_labelled.yaml").read_text(encoding="utf-8"))["pairs"]:
        out.append({"id": p["id"], "source": "labelled", "label": p["label"], "holistic": bool(p.get("holistic")),
                    "question": p["question"], "answer": p["answer"], "facts": list(p.get("facts") or []),
                    "expected": p["expected"]})
    for c in yaml.safe_load((FIXTURES / "diagnostic_failure_modes.yaml").read_text(encoding="utf-8"))["cases"]:
        label = c["labels"].get("correctness")
        if label not in RIGHT | WRONG:
            continue
        out.append({"id": c["id"], "source": "failure_modes", "label": "right" if label in RIGHT else "wrong",
                    "holistic": False, "question": c["question"], "answer": c["answer"],
                    "facts": list(c.get("expected_facts") or []), "expected": c.get("expected_answer")})
    return out


def sent_fields(case: dict) -> dict | None:
    """The fields production's correctness() would send, or None when it sends none (the exact check decides)."""
    from genie_one_eval.contracts.observation import Observation
    from genie_one_eval.contracts.question_set import Question
    from genie_one_eval.scorers.facts import GRADED_AFTER, NO_EXPECTED_FACTS, facts_verdict

    q = Question(id="q", question=case["question"], expected_facts=case["facts"], expected_answer=case["expected"])
    obs = Observation(run_id="00000000-0000-4000-8000-000000000000", question_id="q", repeat=1, identity="app",
                      status="completed", asked_at=datetime(2026, 12, 22, tzinfo=UTC), polls=1,
                      final_answer=case["answer"])
    _, reason, _ = facts_verdict(q, obs)
    if not (reason in GRADED_AFTER or (reason == NO_EXPECTED_FACTS and case["expected"])):
        return None
    fields = {"question": case["question"], "answer": case["answer"]}
    if case["facts"]:
        fields["expected_facts"] = case["facts"]
    if case["expected"]:
        fields["expected_response"] = case["expected"]
    return fields


def test_the_gate_has_enough_decidable_cases_of_both_kinds():
    judged = [c for c in cases() if sent_fields(c) is not None]
    assert len(judged) >= 30
    assert {c["label"] for c in judged} == {"right", "wrong"}
    assert any(c["holistic"] for c in judged) and any(c["source"] == "failure_modes" for c in judged)


@pytest.mark.skipif(not all(os.environ.get(n) for n in LIVE),
                    reason="the gate calls a workspace and spends: set " + ", ".join(LIVE))
def test_correctness_v6_live_gate():  # pragma: no cover - live, opt-in
    from databricks.sdk import WorkspaceClient
    from genie_one_eval.scorers import ai
    from genie_one_eval.scorers import calibration as cal
    from genie_one_eval.scorers.prompts import PROMPTS, untrusted_inputs

    env = {n: os.environ[n] for n in LIVE}
    out = Path(env["G1E_GATE_OUT"]).expanduser().resolve()
    assert REPO not in out.parents and out != REPO, "G1E_GATE_OUT must be outside the repository"
    out.mkdir(parents=True, exist_ok=True)
    refs = os.environ.get("G1E_GATE_PROMPTS", "correctness@6").split(",")
    by_ref = {p.ref: p for p in PROMPTS}
    prompts = [by_ref[r.strip()] for r in refs]
    judged = [(c, f) for c in cases() if (f := sent_fields(c)) is not None]
    cap = float(env["G1E_GATE_CAP_USD"])
    assert len(judged) * len(prompts) * USD_PER_CALL <= cap, "the gate's calls would pass the cap"

    w = WorkspaceClient(profile=env["G1E_GATE_PROFILE"])
    gate = "gate-" + datetime.now(UTC).strftime("%Y%m%dT%H%M%S")
    rows, report = [], {}
    for prompt in prompts:
        run_tag = f"{gate}-{prompt.ref.replace('@', '-v')}"
        judge = ai._judge(w, env["G1E_GATE_ENDPOINT"], prompt, prompt.text, run_id=run_tag, scope=SCOPE)
        for case, fields in judged:
            try:
                feedback = ai.within(ai.JUDGE_CALL_BUDGET_S,
                                     lambda: judge(inputs=untrusted_inputs(fields, prompt.fenced)))
                verdict = ai.judge_verdict(prompt, feedback)
                result, rationale = ("right" if verdict.passed else "wrong"), verdict.rationale
            except Exception as exc:  # the class only
                result, rationale = None, type(exc).__name__
            rows.append({"prompt": prompt.ref, "id": case["id"], "source": case["source"], "label": case["label"],
                         "holistic": case["holistic"], "result": result, "rationale": rationale})
        mine = [r for r in rows if r["prompt"] == prompt.ref and r["result"] is not None]
        calibration = cal.calibrate(cal.CORRECTNESS, "release", [
            cal.Pair(item_id=r["id"], judge=r["result"] == "right", value=r["label"] == "right") for r in mine])
        report[prompt.ref] = {
            "sent": len(judged), "answered": len(mine),
            "unsafe_passes": sorted(r["id"] for r in mine if r["label"] == "wrong" and r["result"] == "right"),
            "wrong_fails": sorted(r["id"] for r in mine if r["label"] == "right" and r["result"] == "wrong"),
            "holistic_disagreed": sorted(r["id"] for r in mine if r["holistic"] and r["result"] != r["label"]),
            "kappa": calibration.kappa, "status": calibration.status, "reason": calibration.reason,
        }
    (out / f"{gate}.rows.json").write_text(json.dumps(rows, indent=1), encoding="utf-8")
    (out / f"{gate}.report.json").write_text(json.dumps(report, indent=1), encoding="utf-8")
    print(json.dumps(report, indent=1))
    first = report[prompts[0].ref]
    assert first["answered"] == first["sent"], first
    assert first["unsafe_passes"] == [], first
    assert first["holistic_disagreed"] == [], first
    assert first["status"] == cal.CALIBRATED, first
