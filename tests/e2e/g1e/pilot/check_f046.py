"""qa's F-046 checks (the pilot's 50-question, 2-repeat timing run), from the run's saved files.
Usage: check_f046.py <run-dir> <run_id>
The question set is the human's and never enters the repository: this prints counts only, never a question's text,
its ID, a principal or an asset name. Reads the same files as check_r6.py (delta_read.py, r6_reads.py,
mlflow_read.py, outputs/tasks/job-run.json, the report from collect_outputs.py) plus browser/launch_panel.json
(launch_f046.js). G1E_ASKING_GROUP (the run's asking group) comes from the environment, never this file. Exit 0 only when every row passes; 1 on a FAIL; 3 when the rest pass but a row is BLOCKED or
NOT TESTABLE (neither is a pass)."""
import collections
import json
import os
import sys
from pathlib import Path

import yaml

CONTRACTS = Path(__file__).resolve().parents[4] / "contracts"  # tests/e2e/g1e/pilot -> the repo root
if not os.environ.get("G1E_ASKING_GROUP"):
    sys.exit("check_f046.py: set G1E_ASKING_GROUP (the run's asking group) in the environment")
ASKING_GROUP = os.environ["G1E_ASKING_GROUP"]
QUESTIONS, REPEATS = 50, 2
OUTCOMES = {"pass", "fail", "not_evaluable", "uncalibrated"}

d, run_id = Path(sys.argv[1]), sys.argv[2]
rows, state = collections.OrderedDict(), {}


def row(name, ok, detail=""):
    rows.setdefault(name, []).append((bool(ok), detail))


def load(p, default=KeyError):
    f = d / p
    if not f.exists():
        if default is KeyError:
            raise FileNotFoundError(p)
        return default
    v = json.loads(f.read_text())
    if p.startswith("browser/") and isinstance(v, str):  # `pw --raw run-code` prints the returned string as JSON
        v = json.loads(v)
    return v


diag_contract = yaml.safe_load((CONTRACTS / "package/diagnosis.yaml").read_text())
checks = {c["id"]: c for c in diag_contract["check_ids"]}
run = load("delta/runs.json")[0]
cfg = json.loads(run.get("config_json") or "{}")
obs = load("delta/observations.json")
scores = load("delta/scores.json")
questions = load("delta/questions.json")
diags = load("qa_reads/diagnoses.json")
recs = load("qa_reads/recommendations.json")
qids = {q["question_id"] for q in questions}
for s in scores:
    s["repeat"] = int(s["repeat"])

# --- E-70, AC-17.1: the job run's start and end are recorded; 30 minutes is Proposed, not a gate -------------------
job = load("outputs/tasks/job-run.json")
st, en = job.get("start_time"), job.get("end_time")
row("E-70", isinstance(st, int) and isinstance(en, int) and en > st > 0, "the job run's start_time and end_time")
row("E-70", run.get("started_at") and run.get("finished_at"), "runs.started_at and finished_at recorded")
mins = (en - st) / 60000 if isinstance(st, int) and isinstance(en, int) else None
row("E-70", True, f"(reported) job run {mins:.1f} min" if mins is not None else "(reported) no duration")
row("E-70", True, f"(reported) Proposed target 30 min: {'within' if mins is not None and mins <= 30 else 'over'}; not a gate without a person's agreement")
row("E-70", len(qids) == QUESTIONS and run.get("repeats") in (REPEATS, str(REPEATS)), f"{len(qids)} questions, repeats {run.get('repeats')}")
row("E-70", run.get("status") in ("succeeded", "partial"), f"status {run.get('status')}")

# --- E-71, AC-17.2: every miss has a diagnosis or a stated not-evaluable reason; every diagnosis an owner; no silent fail
for s in scores:
    if s["outcome"] not in OUTCOMES:
        row("E-71 silent", False, f"a score with outcome {s['outcome']!r}")
    if s["outcome"] == "not_evaluable" and not s.get("reason"):
        row("E-71 silent", False, f"a not_evaluable {s['check_id']} with no reason")
    if s["check_id"] not in checks:
        row("E-71 silent", False, f"a check outside diagnosis.yaml: {s['check_id']}")
row("E-71 silent", True, f"(reported) {len(scores)} score rows: {dict(collections.Counter(s['outcome'] for s in scores))}")
row("E-71 silent", all(o["status"] != "error" or json.loads(o["observation"]).get("error") for o in obs), "every errored repeat says why")
errs = cfg.get("mlflow_errors") or []
row("E-71 silent", True, f"(reported) mlflow_errors {len(errs)}: {sorted({e.split(':')[0] for e in errs})}")
fails = {s["question_id"] for s in scores if s["outcome"] == "fail" and s["repeat"] == 0
         and checks.get(s["check_id"], {}).get("tier") == "exact"}
diagnosed = {g["question_id"] for g in diags}
report = sorted((d / "outputs/volume").glob(f"*__raw__{run_id}__report.md")) if (d / "outputs/volume").exists() else []
report_text = report[0].read_text() if len(report) == 1 else ""
# A miss no design §6.5 rule places has no diagnosis; AC-17.2's stated reason for it is this report line
# (report/markdown.py), per the human's 2026-11-06 ruling.
listed = {q for q in qids if f"- `{q}`: failed; no rule placed it" in report_text}
row("E-71 misses", fails <= diagnosed | listed,
    f"{len(fails)} missed questions: {len(fails & diagnosed)} diagnosed, {len((fails - diagnosed) & listed)} listed as "
    f"no rule placed it, {len(fails - diagnosed - listed)} with neither")
row("E-71 misses", not diagnosed & listed, f"{len(diagnosed & listed)} diagnosed questions also listed as no rule placed it")
row("E-71 misses", diagnosed <= qids, "every diagnosis is one of the run's questions")
row("E-71 owners", all(g.get("owner_role") for g in diags), f"{len(diags)} diagnoses, each with an owner_role")
recs_by_q = collections.defaultdict(list)
for r in recs:
    for q in (json.loads(r.get("expected_effect_json") or "{}") or {}).get("question_ids") or []:
        recs_by_q[q].append(r)
row("E-71 owners", all(r.get("owner_ref") for r in recs), f"{len(recs)} recommendations, each with an owner_ref (F-048)")
row("E-71 owners", True, f"(reported) diagnosed questions with no recommendation: {len(diagnosed - set(recs_by_q))}")

# --- E-72, AC-17.3: cost reported; grader models, question-set version and repeats on the run -----------
cost = json.loads(run.get("cost_json") or "null")
row("E-72", isinstance(cost, dict) and cost.get("schema_version") == 1, "cost_json present")
cost = cost if isinstance(cost, dict) else {}
row("E-72", cost.get("genie_calls") == QUESTIONS * REPEATS, f"genie_calls {cost.get('genie_calls')} = 100")
row("E-72", isinstance(cost.get("actual"), dict) and cost["actual"].get("status") in ("pending", "joined", "not_evaluable")
    and (cost["actual"]["dbus"] is None) == (cost["actual"]["status"] != "joined"), f"actual {cost.get('actual')}")
row("E-72", "## Cost" in report_text, "the report has its Cost section")
row("E-72", isinstance(cfg.get("llm_endpoint"), str) and cfg["llm_endpoint"], "grader model recorded (config_json.llm_endpoint)")
row("E-72", isinstance(run.get("question_set_version"), str) and len(run["question_set_version"]) >= 8, "question_set_version recorded")
row("E-72", run.get("repeats") in (REPEATS, str(REPEATS)), "repeat count recorded")

# --- E-73, AC-17.4: the estimate stays Proposed; SPK-10 and SPK-14 counts recorded --------------------------------
panel = load("browser/launch_panel.json", None)
if panel is None:
    state["E-73"] = "BLOCKED: no launch-panel capture"
else:
    row("E-73", "Proposed" in (panel.get("estimate_label") or ""), "the launch panel's estimate is labelled Proposed")
kinds = collections.Counter(c.get("kind") for o in obs for c in (json.loads(o["observation"]).get("citations") or []))
row("E-73", True, f"(reported) SPK-10 citation kinds over 100 repeats: {dict(kinds)}")
gw = collections.Counter((json.loads(o["observation"]).get("gateway") or {}).get("status") for o in obs)
row("E-73", True, f"(reported) SPK-14 gateway join outcomes: {dict(gw)}")

# --- E-74, AC-17.5: history cleared; no repeat fails earlier_conversation (a fail is a finding) ---------------------
hist = (cfg.get("preflight") or {}).get("genie_one_history") or {}
row("E-74", hist.get("status") == "cleared" and hist.get("principal") == ASKING_GROUP, f"history {hist.get('status')}")
# New runs ask as the group the person named, never as eval_sp
row("E-74", run.get("eval_identity") == "group", f"asked as {run.get('eval_identity')} (new runs: group)")
early = [s for s in scores if s["check_id"] == "earlier_conversation" and s["outcome"] == "fail"]
row("E-74", not early, f"{len(early)} repeats fail earlier_conversation (each is recorded as a finding)")

names = list(dict.fromkeys([*rows, *state]))
bad = 0
for name in names:
    cs = rows.get(name, [])
    if any(not ok for ok, _ in cs):
        verdict, bad = "FAIL", bad + 1
    elif name in state:
        verdict = state[name]
    else:
        verdict = "PASS"
    print(f"{verdict.split(':')[0]} {name}: {sum(ok for ok, _ in cs)}/{len(cs)}" + (f"  ({verdict})" if ":" in verdict else ""))
    for ok, detail in cs:
        print(f"   {'ok ' if ok else 'BAD'}  {detail}")
sys.exit(1 if bad else 3 if any(n in state for n in names) else 0)
