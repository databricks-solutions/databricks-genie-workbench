"""The seeded twin's checker (WI-M3G-24, ADR-054 stage 1; package/seeded_defects.yaml ``twin`` and ``outcomes``).

Scores one control, seeded, control sequence of runs on the frozen benchmark from their evidence, a file the lead
exports from the runs' question results and diagnoses; it calls no workspace. The report holds each planted seed's
outcome and the counts by category and tier, never an asset name, a value or an answer (AC-WI-M3G-24.4).

    python3 -I tests/e2e/g1e/seeded/check.py --plan <plan.json> --catalog <twin catalog> --evidence <evidence.json>

Evidence: {frozen_version, generated_at, seeded_at, calibrated: [check_id], runs: {control_before, seeded,
control_after}}, each run {benchmark_version, questions: [{question_id, answer_right, diagnosis: {category,
owner_role, asset_ref} | null, lever}]}.
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[4]
CONTRACT = ROOT / "contracts" / "package" / "seeded_defects.yaml"
RUNS = ("control_before", "seeded", "control_after")
STALE_SUFFIX = "_stale"  # plant.py's stale copy: the older table a stale_context seed's diagnosis names


def contract() -> dict:
    return yaml.safe_load(CONTRACT.read_text())


def _at(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _expected_asset(seed: dict, entry: dict, catalog: str) -> str:
    table = f"{catalog}.{entry['target']}" + (STALE_SUFFIX if seed["check_id"] == "freshness" else "")
    return f"{seed['asset_kind']}:{table}"


def _question_outcome(seed: dict, asset: str, q: dict) -> str:
    """ADR-054's outcome for one of the seed's questions."""
    if q.get("answer_right"):
        return "not_triggered"
    d = q.get("diagnosis")
    if not d:
        return "missed"
    caught = (d.get("category"), d.get("owner_role"), (d.get("asset_ref") or "").casefold(), q.get("lever")) == (
        seed["category"], seed["owner_role"], asset.casefold(), seed["lever"])
    return "caught" if caught else "misattributed"


def _seed_outcome(outcomes: list[str]) -> str:
    """The seed's outcome over its questions: not_triggered when every one was answered right; else caught when
    every wrong one was caught, missed when none was diagnosed, misattributed otherwise."""
    wrong = [o for o in outcomes if o != "not_triggered"]
    if not wrong:
        return "not_triggered"
    if all(o == "caught" for o in wrong):
        return "caught"
    if all(o == "missed" for o in wrong):
        return "missed"
    return "misattributed"


def _refusal(evidence: dict) -> str | None:
    """AC-WI-M3G-24.1: the frozen version, generated before the seeds went in, on every run."""
    try:
        if _at(evidence["generated_at"]) >= _at(evidence["seeded_at"]):
            return "the benchmark version was generated at or after the seeds went in"
    except (KeyError, TypeError, ValueError):
        return "generated_at and seeded_at are required, as ISO times"
    for name in RUNS:
        run = (evidence.get("runs") or {}).get(name)
        if run is None:
            return f"{name}: the run's evidence is missing"
        if run.get("benchmark_version") != evidence.get("frozen_version"):
            return f"{name}: not the frozen benchmark version"
    return None


def check(plan: dict, catalog: str, evidence: dict) -> dict:
    """The report: refused (a reason, or None), each planted seed's outcome, the counts, each control run's seeded
    categories, and passed (no refusal, every counted seed caught, both controls clean)."""
    refused = _refusal(evidence)
    if refused:
        return {"refused": refused, "seeds": {}, "counts": {"by_category": {}, "by_tier": {}}, "control": {},
                "passed": False}
    seeds = {s["id"]: s for s in contract()["seeds"]}
    calibrated = set(evidence.get("calibrated") or [])
    by_question = {q["question_id"]: q for q in evidence["runs"]["seeded"]["questions"]}
    outcomes: dict[str, str] = {}
    by_category: dict[str, dict[str, int]] = {}
    by_tier: dict[str, dict[str, int]] = {}
    for seed_id, entry in sorted((plan.get("seeds") or {}).items()):
        seed = seeds[seed_id]
        asset = _expected_asset(seed, entry, catalog)
        shown = _seed_outcome([_question_outcome(seed, asset, by_question.get(qid, {"answer_right": False}))
                               for qid in entry.get("question_ids") or []])
        counted = "report_only" if (seed["tier"] == "ai" and seed["check_id"] not in calibrated
                                    and shown != "not_triggered") else shown
        outcomes[seed_id] = counted
        for table, key in ((by_category, seed["category"]), (by_tier, seed["tier"])):
            bucket = table.setdefault(key, {})
            bucket[counted] = bucket.get(counted, 0) + 1
    planted = {seeds[s]["category"] for s in plan.get("seeds") or {}}
    control: dict[str, dict[str, int]] = {}
    for name in ("control_before", "control_after"):
        hits: dict[str, int] = {}
        for q in evidence["runs"][name]["questions"]:
            category = (q.get("diagnosis") or {}).get("category")
            if category in planted:
                hits[category] = hits.get(category, 0) + 1
        control[name] = hits
    passed = (all(o in ("caught", "report_only") for o in outcomes.values())
              and not any(control.values()))
    return {"refused": None, "seeds": outcomes, "counts": {"by_category": by_category, "by_tier": by_tier},
            "control": control, "passed": passed}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--plan", required=True, type=Path)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--evidence", required=True, type=Path)
    args = parser.parse_args(argv)
    report = check(json.loads(args.plan.read_text()), args.catalog, json.loads(args.evidence.read_text()))
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
