"""check_f046.py can fail and can pass, before the pilot run exists. A synthetic 50-question, 2-repeat run in the saved
shape (qa's own values; no question of the human's set), the checker on it as the control, then one planted fault at a
time in a fresh copy: the named row must turn FAIL (or BLOCKED). Usage: plants_f046.py <new out-dir>"""
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

S = Path(__file__).resolve().parent
ASKING_GROUP = "00000000-0000-4000-8000-0000000000e5"  # the run's asking group (eval_sp is removed)
RUN = "00000000-0000-4000-8000-000000000046"
CAT = "demo_catalog"
JOB_START = 1794045600000  # 2026-11-07T10:00:00Z, the fixture's started_at
ENV = {**os.environ, "G1E_ASKING_GROUP": ASKING_GROUP}
Q = [f"s-{i:02d}" for i in range(1, 51)]
NO_RULE = "failed; no rule placed it, so it has no diagnosis or recommendation."  # report/markdown.py's line


def fixture(d: Path):
    def w(p, obj):
        f = d / p
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text(obj if isinstance(obj, str) else json.dumps(obj, indent=1))

    cfg = {"eval_principal": ASKING_GROUP, "llm_endpoint": "databricks-claude-opus-4-6",
           "preflight": {"genie_one_history": {"status": "cleared", "principal": ASKING_GROUP, "deleted": 10}}}
    cost = {"schema_version": 1, "genie_calls": 100, "warehouse_statements": 400, "grader_calls": {"ai": 300},
            "actual": {"status": "pending", "reason": "genie:billing_not_landed", "dbus": None, "list_cost_usd": None}}
    w("delta/runs.json", [{"run_id": RUN, "status": "succeeded", "repeats": 2, "question_set_version": "a" * 64, "eval_identity": "group",
                           "config_json": json.dumps(cfg), "cost_json": json.dumps(cost),
                           "started_at": "2026-11-07T10:00:00Z", "finished_at": "2026-11-07T10:29:00Z"}])
    w("delta/observations.json", [{"run_id": RUN, "question_id": q, "repeat": r, "status": "ok",
                                   "observation": json.dumps({"citations": [{"kind": "table_or_metric_view"}],
                                                              "gateway": {"status": "joined"}})} for q in Q for r in (1, 2)])
    scores = []
    for i, q in enumerate(Q):
        scores.append({"run_id": RUN, "question_id": q, "repeat": 0, "check_id": "rows_match", "outcome": "fail" if i < 6 else "pass", "reason": None})
        scores.append({"run_id": RUN, "question_id": q, "repeat": 0, "check_id": "facts_match", "outcome": "not_evaluable", "reason": "no_expected_facts"})
        scores.append({"run_id": RUN, "question_id": q, "repeat": 1, "check_id": "earlier_conversation", "outcome": "pass", "reason": None})
    w("delta/scores.json", scores)
    w("delta/questions.json", [{"run_id": RUN, "question_id": q} for q in Q])
    w("qa_reads/diagnoses.json", [{"run_id": RUN, "question_id": q, "owner_role": "source_owner"} for q in Q[:5]])
    w("qa_reads/recommendations.json", [{"recommendation_id": f"r-{q}", "owner_ref": "platform_admin:no_owner_visible",
                                         "expected_effect_json": json.dumps({"question_ids": [q]})} for q in Q[:5]])
    w("outputs/tasks/job-run.json", {"start_time": JOB_START, "end_time": JOB_START + 29 * 60000})
    w(f"outputs/volume/dbfs___Volumes__{CAT}__genie_one_eval__raw__{RUN}__report.md",
      f"# report\n\n## Failing questions\n\n- `{Q[5]}`: {NO_RULE}\n\n## Cost\n\n- Genie calls: 100\n")
    w("browser/launch_panel.json", {"picked": True, "estimate_label": "Estimate (Proposed): 200 calls, about 26 min before grading"})


def edit(path, fn):
    def apply(d):
        f = d / path
        f.write_text(json.dumps(fn(json.loads(f.read_text())), indent=1))
    return apply


def run_edit(fn):
    return edit("delta/runs.json", lambda v: (fn(v[0]), v)[1])


def cfg_edit(fn):
    def g(r):
        c = json.loads(r["config_json"])
        fn(c)
        r["config_json"] = json.dumps(c)
    return run_edit(g)


def scores_edit(fn):
    return edit("delta/scores.json", lambda v: (fn(v), v)[1])


def report_edit(fn):
    return lambda d: [p.write_text(fn(p.read_text())) for p in (d / "outputs/volume").glob("*report.md")]


PLANTS = [
    ("no end time on the job run", "E-70", edit("outputs/tasks/job-run.json", lambda v: {**v, "end_time": None})),
    ("no finished_at on the run", "E-70", run_edit(lambda r: r.update(finished_at=None))),
    ("49 questions", "E-70", edit("delta/questions.json", lambda v: v[1:])),
    ("one repeat", "E-70", run_edit(lambda r: r.update(repeats=1))),
    ("the run failed", "E-70", run_edit(lambda r: r.update(status="failed"))),
    ("a score with no outcome", "E-71 silent", scores_edit(lambda v: v[0].update(outcome=None))),
    ("a not_evaluable with no reason", "E-71 silent", scores_edit(lambda v: v[1].update(reason=None))),
    ("a check outside the contract", "E-71 silent", scores_edit(lambda v: v[2].update(check_id="vibes"))),
    ("an errored repeat that says nothing", "E-71 silent", edit("delta/observations.json", lambda v: (v[0].update(status="error"), v)[1])),
    ("a miss with no diagnosis", "E-71 misses", edit("qa_reads/diagnoses.json", lambda v: v[1:])),
    ("an unplaced miss the report doesn't list", "E-71 misses", report_edit(lambda t: t.replace(f"- `{Q[5]}`: {NO_RULE}\n", ""))),
    ("the report's no-rule line names another question", "E-71 misses", report_edit(lambda t: t.replace(f"`{Q[5]}`", f"`{Q[6]}`"))),
    ("a diagnosed question also listed as no rule placed it", "E-71 misses", report_edit(lambda t: t.replace("## Cost", f"- `{Q[0]}`: {NO_RULE}\n\n## Cost"))),
    ("a diagnosis of a question outside the run", "E-71 misses", edit("qa_reads/diagnoses.json", lambda v: v + [{"question_id": "x", "owner_role": "source_owner"}])),
    ("a diagnosis with no owner", "E-71 owners", edit("qa_reads/diagnoses.json", lambda v: (v[0].update(owner_role=None), v)[1])),
    ("a recommendation with no owner_ref", "E-71 owners", edit("qa_reads/recommendations.json", lambda v: (v[0].update(owner_ref=""), v)[1])),
    ("no cost_json", "E-72", run_edit(lambda r: r.update(cost_json=None))),
    ("genie_calls 99", "E-72", run_edit(lambda r: r.update(cost_json=r["cost_json"].replace('"genie_calls": 100', '"genie_calls": 99')))),
    ("0 DBU for a pending cost", "E-72", run_edit(lambda r: r.update(cost_json=r["cost_json"].replace('"dbus": null', '"dbus": 0.0')))),
    ("no Cost section in the report", "E-72", lambda d: [p.write_text("# report\n") for p in (d / "outputs/volume").glob("*report.md")]),
    ("no grader model recorded", "E-72", cfg_edit(lambda c: c.pop("llm_endpoint"))),
    ("no question-set version", "E-72", run_edit(lambda r: r.update(question_set_version=None))),
    ("the estimate not labelled Proposed", "E-73", edit("browser/launch_panel.json", lambda v: {**v, "estimate_label": "Estimate: 200 calls"})),
    ("the CLI's string capture not labelled Proposed", "E-73", edit("browser/launch_panel.json", lambda v: json.dumps({**v, "estimate_label": "Estimate: 200 calls"}))),
    ("no launch-panel capture", "BLOCKED E-73", lambda d: (d / "browser/launch_panel.json").unlink()),
    ("history not cleared", "E-74", cfg_edit(lambda c: c["preflight"]["genie_one_history"].update(status="not_cleared"))),
    ("cleared as another principal", "E-74", cfg_edit(lambda c: c["preflight"]["genie_one_history"].update(principal="someone"))),
    ("a new run asked as eval_sp", "E-74", run_edit(lambda r: r.update(eval_identity="eval_sp"))),
    ("a repeat fails earlier_conversation", "E-74", scores_edit(lambda v: next(s for s in v if s["check_id"] == "earlier_conversation").update(outcome="fail"))),
]


def check(d):
    p = subprocess.run([sys.executable, "-I", str(S / "check_f046.py"), str(d), RUN], capture_output=True, text=True, timeout=120, env=ENV)
    return p.returncode, p.stdout + p.stderr


def main():
    out = Path(sys.argv[1])
    out.mkdir(parents=False, exist_ok=False)
    base = out / "control"
    fixture(base)
    code, text = check(base)
    (out / "control_before.txt").write_text(text)
    print(f"control before: exit {code}")
    bad = code != 0
    for i, (name, expect, plant) in enumerate(PLANTS):
        dd = out / f"p{i:02d}"
        shutil.copytree(base, dd)
        plant(dd)
        code, text = check(dd)
        (out / f"p{i:02d}.txt").write_text(f"{name}\n{text}")
        want, rowname = expect.split(" ", 1) if expect.startswith("BLOCKED ") else ("FAIL", expect)
        got = next((ln.split(" ")[0] for ln in text.splitlines() if ln.partition(" ")[2].split(":")[0] == rowname), None)
        okk = got == want and code == (1 if want == "FAIL" else 3)
        bad += not okk
        print(f"{'caught' if okk else 'MISSED'} p{i:02d} {name}: {rowname} {got} (exit {code})")
    code, text = check(base)
    (out / "control_after.txt").write_text(text)
    print(f"control after: exit {code}")
    bad += code != 0
    print(f"{len(PLANTS)} plants, {bad} problems")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
