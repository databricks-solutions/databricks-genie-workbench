"""Task 7 B+ live trial (M9-4/5): opt-in, never part of check.sh.

Runs only when every G1E_TASK7_* setting below is given, by the lead, once:

    G1E_TASK7_PROFILE=<cli profile> G1E_TASK7_ENDPOINT=<judge endpoint> G1E_TASK7_WAREHOUSE=<warehouse id> \\
    G1E_TASK7_CAP_USD=<hard cap> G1E_TASK7_OUT=<directory outside the repository> \\
      env -u G1E_RELEASE_PROFILE -u G1E_JOB_ID ./scripts/test.sh \\
      packages/genie-one-eval/tests/unit/test_task7_trial_live.py -s

Optional: G1E_TASK7_USD_PER_CALL (the cap's per-call bound, default 0.06), G1E_TASK7_USD_PER_M_INPUT and
G1E_TASK7_USD_PER_M_OUTPUT (the report's price assumptions, default 15 and 75: conservative, not a quote).

Each judge is built by scorers/ai._judge on the official gateway route with the arm's fields; each arm's calls carry
their own run tag (<trial>-<arm>) and scope task7_bplus, so their exact tokens are read from system.ai_gateway.usage
after the run. Raw replies, per-call rows and the report go to G1E_TASK7_OUT only. The suite is synthetic and authored
by the builder: evidence about format and routing, not field accuracy.
"""

from __future__ import annotations

import json
import os
import time
from datetime import UTC, datetime
from pathlib import Path

import pytest
import yaml

LIVE = ("G1E_TASK7_PROFILE", "G1E_TASK7_ENDPOINT", "G1E_TASK7_WAREHOUSE", "G1E_TASK7_CAP_USD", "G1E_TASK7_OUT")
SUITE = Path(__file__).resolve().parents[1] / "fixtures" / "diagnostic_failure_modes.yaml"
REPO = Path(__file__).resolve().parents[4]
BARS = {"macro_f1": 0.80, "min_precision": 0.90, "false_attribution": 0.05, "unsafe_hard_negatives": 0,
        "abstention_recall": 0.90, "over_abstention": 0.15, "official_drift": 0.0, "output_token_growth": 0.10}


def _ratio(pair):
    n, total = pair
    return None if not total else n / total


def _usage(w, warehouse, trial_id, started, expected, *, wait_s=900):
    """Exact tokens per arm from the gateway's usage table, waiting for the rows to land (they lag)."""
    from genie_one_eval.store.sql import Param, StatementExecutionExecutor

    sql = ("SELECT request_tags['run_id'] AS run, split(request_tags['prompt'], '@')[0] AS check_id, count(*) AS calls, "
           "sum(coalesce(input_tokens, 0)) AS input_tokens, sum(coalesce(output_tokens, 0)) AS output_tokens "
           "FROM system.ai_gateway.usage WHERE event_time >= CAST(:since AS TIMESTAMP) "
           "AND request_tags['scope'] = 'task7_bplus' AND request_tags['run_id'] LIKE :prefix GROUP BY 1, 2")
    ex = StatementExecutionExecutor(w, warehouse)
    deadline = time.monotonic() + wait_s
    while True:
        rows = ex.execute(sql, [Param("since", started.isoformat()), Param("prefix", f"{trial_id}-%")]).dicts()
        landed = sum(int(r["calls"]) for r in rows)
        if landed >= expected or time.monotonic() >= deadline:
            return {(r["run"].removeprefix(f"{trial_id}-"), r["check_id"]): {
                k: int(r[k]) for k in ("calls", "input_tokens", "output_tokens")} for r in rows}, landed
        time.sleep(30)


def _report(cases, rows, usage, rates):
    from genie_one_eval.experiments import structured_trial as trial

    from ._eval_quality import facet_report

    out = {"suite_note": "Synthetic suite authored by the builder; not the blind multi-rater pilot. Evidence about "
                         "reply format and routing, not field accuracy.", "checks": {}}
    official = {(r["case_id"], r["check"]): r for r in rows if r["arm"] == "official"}
    for check in trial.CHECKS:
        per_arm = {}
        for arm in trial.ARMS:
            arm_rows = [r for r in rows if r["check"] == check and r["arm"] == arm and r["status"] != "not_sent"]
            answered = [r for r in arm_rows if r["status"] == "answered"]
            refused = [r for r in answered if r["refusal"] is not None]
            agree = [r for r in answered if r["refusal"] is None and r["arm"] != "official"
                     and official.get((r["case_id"], check), {}).get("result") is not None]
            entry = {
                "sent": len(arm_rows), "answered": len(answered), "no_result": sum(r["status"] == "no_result" for r in arm_rows),
                "budget_stopped": sum(r["status"] == "budget_stopped" for r in arm_rows),
                "format_refusal_rate": _ratio((len(refused), len(answered))),
                "agreement_with_official": _ratio((sum(r["result"] == official[(r["case_id"], check)]["result"] for r in agree),
                                                   len(agree))) if arm != "official" else None,
                "median_latency_ms": sorted(r["latency_ms"] for r in answered)[len(answered) // 2] if answered else None,
            }
            if arm in ("structured", "both"):
                for split in ("tune", "holdout", "all"):
                    chosen = [c for c in cases if split == "all" or c["split"] == split]
                    rep = facet_report(chosen, trial.facet_predictions(rows, check, arm, [c["id"] for c in chosen]),
                                       check, trial.ISSUES[check])
                    precisions = [v for v in rep.picks.precision.values() if v is not None]
                    entry[split] = {
                        "cases": len(chosen), "macro_f1": rep.picks.macro_f1,
                        "min_precision": min(precisions) if precisions else None, "precision": rep.picks.precision,
                        "false_attribution": _ratio(rep.false_attribution), "false_attribution_n": rep.false_attribution,
                        "unsafe_hard_negatives": rep.unsafe_hard_negatives,
                        "abstention_recall": _ratio(rep.abstention_recall), "abstention_n": rep.abstention_recall,
                        "over_abstention": _ratio(rep.over_abstention), "over_abstention_n": rep.over_abstention,
                    }
            tokens = usage.get((arm, check)) or {}
            if tokens.get("calls"):
                entry["tokens"] = tokens
                entry["usd_estimate"] = round(tokens["input_tokens"] / 1e6 * rates[0] + tokens["output_tokens"] / 1e6 * rates[1], 4)
            per_arm[arm] = entry
        base = (usage.get(("official", check)) or {})
        for arm in ("rationale_first", "structured", "both"):
            tok = usage.get((arm, check)) or {}
            if base.get("calls") and tok.get("calls") and base.get("output_tokens"):
                per_arm[arm]["output_token_growth"] = (tok["output_tokens"] / tok["calls"]) / (
                    base["output_tokens"] / base["calls"]) - 1
        out["checks"][check] = per_arm
    return out


def _verdicts(report):
    """Pass or fail against the plan's proposed bars, per check and structured arm, on all cases."""
    lines = []
    for check, arms in report["checks"].items():
        for arm in ("structured", "both"):
            e = arms[arm]["all"]
            tests = {
                "macro_f1 >= 80%": (e["macro_f1"], e["macro_f1"] is not None and e["macro_f1"] >= BARS["macro_f1"]),
                "per-class precision >= 90%": (e["min_precision"], e["min_precision"] is not None
                                               and e["min_precision"] >= BARS["min_precision"]),
                "false attribution <= 5%": (e["false_attribution"], e["false_attribution"] is not None
                                            and e["false_attribution"] <= BARS["false_attribution"]),
                "zero unsafe hard negatives": (e["unsafe_hard_negatives"], e["unsafe_hard_negatives"] == 0),
                "abstention recall >= 90%": (e["abstention_recall"], e["abstention_recall"] is not None
                                             and e["abstention_recall"] >= BARS["abstention_recall"]),
                "over-abstention <= 15%": (e["over_abstention"], e["over_abstention"] is not None
                                           and e["over_abstention"] <= BARS["over_abstention"]),
                "0% official drift": (arms[arm]["agreement_with_official"], arms[arm]["agreement_with_official"] == 1.0),
                "output token growth < 10%": (arms[arm].get("output_token_growth"),
                                              arms[arm].get("output_token_growth") is not None
                                              and arms[arm]["output_token_growth"] < BARS["output_token_growth"]),
            }
            for name, (value, ok) in tests.items():
                lines.append(f"{check:13} {arm:10} {name:28} {'PASS' if ok else 'FAIL'}  {value}")
    return lines


@pytest.mark.skipif(not all(os.environ.get(name) for name in LIVE),
                    reason="the live trial calls a workspace and spends: set " + ", ".join(LIVE))
def test_task7_live_trial(record_property):  # pragma: no cover - live, opt-in
    from databricks.sdk import WorkspaceClient
    from genie_one_eval.experiments import structured_trial as trial
    from genie_one_eval.scorers import ai
    from genie_one_eval.scorers.prompts import untrusted_inputs

    env = {name: os.environ[name] for name in LIVE}
    out = Path(env["G1E_TASK7_OUT"]).expanduser().resolve()
    assert REPO not in out.parents and out != REPO, "G1E_TASK7_OUT must be outside the repository"
    cases = yaml.safe_load(SUITE.read_text())["cases"]
    w = WorkspaceClient(profile=env["G1E_TASK7_PROFILE"])
    endpoint = env["G1E_TASK7_ENDPOINT"]
    started = datetime.now(UTC)
    trial_id = "task7-" + started.strftime("%Y%m%dT%H%M%S")
    calls = ai.ModelCalls()

    def ask(check, arm, prompt, arm_fields, fields):
        judge = ai._judge(w, endpoint, prompt, prompt.text, run_id=f"{trial_id}-{arm}", scope=trial.TRIAL_SCOPE,
                          fields=arm_fields)
        record = calls.open("ai", prompt=prompt.ref, model=endpoint, sha256=prompt.sha256, registry="off")
        calls.sent("ai")
        calls.used("ai", None)
        try:
            feedback = ai.within(ai.JUDGE_CALL_BUDGET_S, lambda: judge(inputs=untrusted_inputs(fields)))
        except Exception:
            calls.close(record)
            raise
        calls.close(record, answered=True)
        if feedback is None or feedback.error is not None:
            raise RuntimeError("no answer")
        return feedback.value, feedback.rationale

    budget = trial.TrialBudget(max_calls=len(cases) * len(trial.CHECKS) * len(trial.ARMS),
                               cap_usd=float(env["G1E_TASK7_CAP_USD"]),
                               usd_per_call=float(os.environ.get("G1E_TASK7_USD_PER_CALL", "0.06")))
    again = os.environ.get("G1E_TASK7_REPORT_FROM", "").strip()  # rebuild a report from saved rows; sends nothing
    if again:
        trial_id, started = again, datetime.strptime(again.removeprefix("task7-"), "%Y%m%dT%H%M%S").replace(tzinfo=UTC)
        rows = [json.loads(line) for line in (out / "calls.jsonl").read_text().splitlines() if line.strip()]
        budget.calls = sum(r["status"] in ("answered", "no_result") for r in rows)
    else:
        (out / "trial.json").write_text(json.dumps({"trial_id": trial_id, "started": started.isoformat()}))
        rows = trial.run_trial(cases, ask, budget, out)
    sent = sum(r["status"] in ("answered", "no_result") for r in rows)
    usage, landed = _usage(w, env["G1E_TASK7_WAREHOUSE"], trial_id, started, sent)
    rates = (float(os.environ.get("G1E_TASK7_USD_PER_M_INPUT", "15")), float(os.environ.get("G1E_TASK7_USD_PER_M_OUTPUT", "75")))
    report = _report(cases, rows, usage, rates)
    report.update(trial_id=trial_id, endpoint=endpoint, sent=sent, usage_rows_landed=landed, budget_estimate_usd=budget.estimate_usd,
                  cap_usd=budget.cap_usd, price_assumption_usd_per_m=rates,
                  usd_estimate_total=round(sum(a.get("usd_estimate", 0) for c in report["checks"].values() for a in c.values()), 4))
    (out / "report.json").write_text(json.dumps(report, indent=2, default=str))
    verdicts = _verdicts(report)
    (out / "verdicts.txt").write_text("\n".join(verdicts) + "\n")
    print("\n".join(verdicts))
    record_property("trial_id", trial_id)
    assert budget.calls <= budget.max_calls and budget.estimate_usd <= budget.cap_usd
