"""check_r6.py can fail and can pass, before R6 exists. Builds a complete synthetic run in R6's saved shape (qa's own
fixture, every value hand-written below), runs the checker on it as the positive control, then plants one fault at a
time in a fresh copy and requires the named row to turn FAIL (or BLOCKED / NOT TESTABLE where that's the right
answer, or stay PASS where a plant proves a passing shape). The control runs again at the end.
Usage: plants_r6.py <new out-dir>   (exit 1 on a miss or a failed control)
The fixture's values are qa's own and fictional; on a live run the checker reads the run's real files, and this runner
shows it can fail."""
import copy
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

S = Path(__file__).resolve().parent
CHECK = S / "check_r6.py"
PY = sys.executable
ASKING_GROUP = "00000000-0000-4000-8000-0000000000e5"  # the run's asking group (eval_sp is removed)
RUN = "00000000-0000-4000-8000-000000000006"
PREV = "00000000-0000-4000-8000-000000000005"
OLDV = "00000000-0000-4000-8000-0000000000f0"
MRUN = "mlflowrun0006"
CAT = "demo_catalog"
WORKSPACE = "1000000000000006"
TOKEN = "dapi" + "0123456789abcdef0123"  # fictional; split so a secret scan doesn't read it as a key
ENV = {**os.environ, "G1E_CATALOG": CAT, "G1E_ASKING_GROUP": ASKING_GROUP, "G1E_WORKSPACE_ID": WORKSPACE,
       "G1E_QUESTIONS": "5", "G1E_REPEATS": "2"}
REF = f"/Volumes/{CAT}/genie_one_eval/raw/{RUN}/report.md"
VOL = f"dbfs___Volumes__{CAT}__genie_one_eval__raw__{RUN}__report.md"
Q = [f"q-{i}" for i in range(1, 6)]
QTEXT = {q: f"How many delayed flights did hub {i} have in October?" for i, q in enumerate(Q, 1)}
SQL = {q: f"SELECT count(*) FROM ops.flights WHERE hub = {i} AND delayed" for i, q in enumerate(Q, 1)}
T = "2026-11-06T10:{:02d}:00+00:00"


def report_text(cost):
    calls = ", ".join(f"{k} {n}" for k, n in sorted(cost["grader_calls"].items()))
    return "\n".join([
        f"# Genie One Eval report: run {RUN}", "", "Scope `airline-ops`, 5 questions, 2 repeats each.", "",
        "Every diagnosis is provisional: steps 1 (Understanding the question) and 6 (Keeping track) aren't evaluated yet.",
        "", "## Measures", "", "| Measure | Result | Evaluable |", "|---|---|---|",
        "| Answer accuracy | 75% | 4 of 5 evaluable |", "| Source quality | 80% | 5 of 5 evaluable |",
        "| Consistency | 100% | 5 of 5 evaluable |", "| Conversation quality | not run | not run |",
        "| Fix confidence | 100% | 1 of 1 evaluable |", "| Context readiness | not run | not run |",
        "", "## Misses by layer", "", "- Context: 1", "", "## Failing questions", "",
        "- `q-2`: The metric view's comment doesn't define a delay. Owner: source owner. Recommendation: Likely.",
        "- `q-3`: uncalibrated results only, in no measure.", "  - `correctness`: uncalibrated",
        "", "## History", "", "History: cleared, 10 earlier conversations deleted.",
        "Answers citing an earlier conversation: 0.", "", "## Cost", "",
        f"- Genie calls: {cost['genie_calls']} (one per question per repeat)",
        f"- Warehouse statements: {cost['warehouse_statements']}; cost not evaluable: can't be tied to one run",
        f"- Grader calls by kind (model requests sent, retries included): {calls}; cost not evaluable: can't be tied to one run",
        "- Job compute and Genie One: 3.000 DBUs, 1.50 USD at list price",
        "  - Job compute: 2.000 DBUs, 1.00 USD at list price", "  - Genie One: 1.000 DBUs, 0.50 USD at list price"]) + "\n"


def fixture(d: Path):
    def w(p, obj):
        f = d / p
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text(obj if isinstance(obj, str) else json.dumps(obj, indent=1))

    joined = lambda dbus, usd: {"status": "joined", "reason": None, "dbus": dbus, "list_cost_usd": usd}  # noqa: E731
    na = {"status": "not_evaluable", "reason": "not_attributable", "dbus": None, "list_cost_usd": None}
    cost = {"schema_version": 1, "genie_calls": 10, "warehouse_statements": 41, "grader_calls": {"ai": 30, "draft": 2},
            "actual": joined(3.0, 1.5), "components": {"job_compute": joined(2.0, 1.0), "genie": joined(1.0, 0.5),
                                                        "warehouse": na, "graders": na},
            "asking_window": {"started_at": T.format(1), "ended_at": "2026-11-06T10:10:30+00:00"}}
    cfg = {"eval_principal": ASKING_GROUP, "llm_endpoint": "databricks-claude-opus-4-6",
           "preflight": {"genie_one_history": {"status": "cleared", "deleted": 10}}}
    w("delta/runs.json", [{"run_id": RUN, "status": "succeeded", "scope": "airline-ops", "eval_identity": "group", "config_json": json.dumps(cfg),
                           "cost_json": json.dumps(cost), "started_at": T.format(0), "finished_at": T.format(40)}])
    obs = []
    for i, q in enumerate(Q):
        for rep in (1, 2):
            start = T.format(1 + 2 * i + rep - 1)
            lat = 30000 if (q, rep) == ("q-5", 2) else 5000
            obs.append({"run_id": RUN, "question_id": q, "repeat": rep, "status": "ok", "latency_ms": lat,
                        "observation": json.dumps({"asked_at": start, "latency_ms": lat})})
    w("delta/observations.json", obs)
    scores = []
    for q in Q:
        rm = {"q-2": "fail", "q-4": "not_evaluable"}.get(q, "pass")
        scores += [{"run_id": RUN, "question_id": q, "repeat": 0, "check_id": "rows_match", "outcome": rm},
                   {"run_id": RUN, "question_id": q, "repeat": 0, "check_id": "citation_match", "outcome": "fail" if q == "q-2" else "pass"},
                   {"run_id": RUN, "question_id": q, "repeat": 0, "check_id": "consistency", "outcome": "pass"},
                   {"run_id": RUN, "question_id": q, "repeat": 1, "check_id": "earlier_conversation", "outcome": "pass"}]
    scores.append({"run_id": RUN, "question_id": "q-3", "repeat": 0, "check_id": "correctness", "outcome": "uncalibrated"})
    w("delta/scores.json", scores)
    w("delta/questions.json", [{"run_id": RUN, "question_id": q, "question": QTEXT[q], "kind": "target",
                                "expectations_json": json.dumps({"reference_sql": SQL[q], "expected_facts": [
                                    {"fact": "delayed flights", "value": "1,234"}]})} for q in Q])
    draft_ok = {"status": "drafted", "reason": "drafted", "prompt": "draft_text@1"}
    draft_ref = {"status": "template", "reason": "gate_refused", "prompt": "draft_text@1"}
    recs = [{"recommendation_id": "rec-comment-1", "run_id": RUN, "lever": "comment", "action": "extend_comment",
             "target_ref": "metric_view:ops.delays_mv", "owner_role": "source_owner", "owner_ref": "ops-owners",
             "proposed_content": "COMMENT ON TABLE ops.delays_mv IS 'A delay is a departure 15 or more minutes late.'",
             "evidence_json": json.dumps({"draft": draft_ok}), "confidence": "Likely",
             "expected_effect_json": json.dumps({"question_ids": ["q-2"]})},
            {"recommendation_id": "rec-page-1", "run_id": RUN, "lever": "page", "action": "create_page",
             "target_ref": "page:delay-definitions", "owner_role": "curator", "owner_ref": "platform_admin:no_owner_visible",
             "proposed_content": "# Delay\n\nTemplate text.", "evidence_json": json.dumps({"draft": draft_ref}),
             "confidence": "Possible", "expected_effect_json": json.dumps({"question_ids": ["q-2"]})},
            {"recommendation_id": "rec-seeds-1", "run_id": RUN, "lever": "auto_optimize_seeds", "action": "seed_benchmark",
             "target_ref": "agent:a1", "owner_role": "agent_author", "owner_ref": "platform_admin:agent_permissions_unreadable",
             "proposed_content": "[]", "evidence_json": json.dumps({}), "confidence": "Possible",
             "expected_effect_json": json.dumps({"question_ids": []})}]
    w("qa_reads/recommendations.json", recs)
    w("qa_reads/diagnoses.json", [{"run_id": RUN, "question_id": "q-2", "step": 2, "category": "vague_context"}])
    w("qa_reads/asking_window_qa.json", {"first_ask": T.format(1), "last_end": "2026-11-06T10:10:30+00:00", "unknown_ends": 0,
                                         "hours": ["2026-11-06T10:00:00+00:00", "2026-11-06T11:00:00+00:00"],
                                         "job": [T.format(0), T.format(40)]})
    sku = {"sku_name": "SKU_A", "cloud": "AWS", "usage_unit": "DBU"}
    w("qa_reads/billing_job.json", [{**sku, "usage_start_time": T.format(0), "usage_end_time": T.format(30), "usage_quantity": "2.0"}])
    w("qa_reads/billing_genie.json", [{**sku, "usage_start_time": "2026-11-06T10:00:00+00:00", "usage_end_time": T.format(59), "usage_quantity": "1.0"},
                                      {**sku, "usage_start_time": "2026-11-06T11:00:00+00:00", "usage_end_time": "2026-11-06T11:59:00+00:00", "usage_quantity": "9.0"}])
    w("qa_reads/list_prices.json", [{**sku, "price_start_time": "2026-01-01T00:00:00+00:00", "price_end_time": None, "unit_price": "0.5"}])
    w("qa_reads/group_runs.json", [{"run_id": RUN, "started_at": T.format(0), "finished_at": T.format(40), "status": "succeeded",
                                      "config_json": json.dumps(cfg)},
                                     {"run_id": PREV, "started_at": "2026-11-06T08:00:00+00:00", "finished_at": "2026-11-06T08:40:00+00:00",
                                      "status": "succeeded", "config_json": json.dumps(cfg)}])
    w("qa_reads/gateway_requests.json", [{"request_id": f"r{i}", "event_time": T.format(30), "status_code": 200,
                                          "component": "genie-one-eval"} for i in range(32)])
    w("qa_reads/gateway_horizon.json", {"horizon": "2026-11-06T12:00:00+00:00", "job_end": T.format(40)})
    w("qa_reads/applied_statements.json", [])
    w("qa_reads/applied_pages.json", [])
    w("qa_reads/audit_horizon.json", {"pages": "2026-11-06T12:00:00+00:00", "job_end": T.format(40)})
    w("mlflow/run.json", {"run_id": MRUN})
    brief = {"lever": "comment", "action": "extend_comment", "target_ref": "metric_view:ops.delays_mv", "target_kind": "metric_view",
             "current_text": None, "category": "vague_context", "step": 2, "schema_names": ["ops.delays_mv"], "key_terms": ["delay"]}

    def trace(rec, dr, text_out, gate_out):
        tags = {"g1e.run_id": RUN, "g1e.scope": "airline_ops", "g1e.recommendation_id": rec["recommendation_id"],
                "g1e.lever": rec["lever"], "g1e.draft_status": dr["status"], "g1e.draft_reason": dr["reason"],
                "g1e.prompt": dr["prompt"], "g1e.grader_model": cfg["llm_endpoint"]}
        return {"trace_id": "tr-" + rec["recommendation_id"], "state": "OK", "tags": tags,
                "metadata": {"mlflow.sourceRun": MRUN, "mlflow.modelId": "m-1"},
                "spans": [{"name": "recommend.draft", "type": "CHAIN", "id": "s0", "parent": None,
                           "inputs": {"lever": rec["lever"], "action": rec["action"], "target_ref": rec["target_ref"]},
                           "outputs": {"status": dr["status"], "reason": dr["reason"]}, "attributes": {}},
                          {"name": "draft_text", "type": "CHAT_MODEL", "id": "s1", "parent": "s0",
                           "inputs": {**brief, "lever": rec["lever"], "action": rec["action"], "target_ref": rec["target_ref"]},
                           "outputs": text_out, "attributes": {}},
                          {"name": "gate", "type": "GUARDRAIL", "id": "s2", "parent": "s0", "inputs": {"text_length": 60},
                           "outputs": gate_out, "attributes": {}}]}

    w("mlflow/draft_traces_full.json", [
        trace(recs[0], draft_ok, {"text": "A delay is a departure 15 or more minutes late."}, {"passed": True, "reason": None}),
        trace(recs[1], draft_ref, {"rejected": True, "reason": "gate_refused"}, {"passed": False, "reason": "corpus_number"})])
    w("mlflow/traces_kinds.json", {"genie": 10, "draft": 2, "both": 0, "neither": 0})
    text = report_text(cost)
    w(f"outputs/volume/{VOL}", text)
    w("api/report.json", {"run_id": RUN, "status": "succeeded", "report": text, "report_ref": REF})
    m = lambda i, label, v, e, t: {"id": i, "label": label, "unit": "questions", "status": "computed", "value": v,  # noqa: E731
                                   "evaluable": e, "total": t, "failed_question_ids": []}
    w("api/scorecard.json", {"run_id": RUN, "status": "succeeded", "uncalibrated_questions": 1, "measures": [
        m("answer_accuracy", "Answer accuracy", 0.75, 4, 5), m("source_quality", "Source quality", 0.8, 5, 5),
        m("consistency", "Consistency", 1.0, 5, 5),
        {"id": "conversation_quality", "label": "Conversation quality", "status": "not_run", "value": None, "evaluable": 0, "total": 5},
        m("fix_confidence", "Fix confidence", 1.0, 1, 1),
        {"id": "context_readiness", "label": "Context readiness", "status": "not_run", "value": None, "evaluable": 0, "total": 5}],
        "cost": {"genie_calls": 10, "warehouse_statements": 41, "grader_calls": {"ai": 30, "draft": 2}, "actual_status": "joined",
                 "actual_reason": None, "dbus": 3.0, "list_cost_usd": 1.5}})
    # the digest differs on every run (question_set 1.6); the name carries the YAML version (201b1a08)
    w("api/runs_list.json", [
        {"run_id": RUN, "started_at": T.format(0), "question_set_version": "d6", "question_set_name": "airline (vabc12345)", "status": "succeeded"},
        {"run_id": PREV, "started_at": "2026-11-06T08:00:00+00:00", "question_set_version": "d5", "question_set_name": "airline (vabc12345)",
         "status": "succeeded"},
        {"run_id": OLDV, "started_at": "2026-11-06T09:00:00+00:00", "question_set_version": "d6",
         "question_set_name": "airline (vold00000)", "status": "succeeded"}])
    w("api/compare.json", {"run_id": RUN, "with_run_id": PREV, "measures": [
        {"id": "answer_accuracy", "delta_pts": -25.0}, {"id": "consistency", "delta_pts": 0}],
        "questions": [{"question_id": "q-2", "question": QTEXT["q-2"], "change": "flipped_to_fail"},
                      {"question_id": "q-1", "question": QTEXT["q-1"], "change": "unchanged"}]})
    w("api/r5_report.json", {"run_id": PREV, "status": "succeeded", "report": None, "report_ref": None})
    first = next(ln[2:].strip() for ln in text.splitlines() if ln.startswith("# "))
    lead = "# Genie One in airline · 6 Nov 2026\n\nAnswer accuracy 50% (1 of 2 right).\n"
    w("browser/report_tab.json", {"state": "ready", "body_tag": "DIV", "tags": ["div", "h1", "li", "p", "ul"], "h1": first,
                                  "shown_text": text.replace("# ", ""), "lead_title": "Genie One in airline · 6 Nov 2026",
                                  "lead_headline": "Answer accuracy 50% (1 of 2 right).", "print_root": True,
                                  "download_text": f"{lead}\n{text}", "download_name": f"report-{RUN[:8]}.md", "copy_text": f"{lead}\n{text}",
                                  "compare_present": True,
                                  "compare_disabled": False, "compare_title": None, "compare_with": PREV,
                                  "shown_measures": ["answer_accuracy"], "shown_question_texts": [QTEXT["q-2"]]})
    w("browser/r5_tab.json", {"state": "no_report", "text": "No report was written for this run.", "download": False, "copy": False})
    w("browser/running_tab.json", {"text": "Writing the report, about 1 min. The report is written when the run finishes.",
                                   "compare_present": False})


def edit(path, fn):
    def apply(d):
        f = d / path
        v = json.loads(f.read_text()) if f.suffix == ".json" else f.read_text()
        out = fn(v)
        f.write_text(out if isinstance(out, str) else json.dumps(out, indent=1))
    return apply


def run_json(fn):  # edit runs.json's first row through fn(row) -> None
    def g(rows):
        fn(rows[0])
        return rows
    return edit("delta/runs.json", g)


def cost_edit(fn):
    def g(r):
        c = json.loads(r["cost_json"])
        fn(c)
        r["cost_json"] = json.dumps(c)
    return run_json(g)


def text_edit(fn):  # the same edit to the volume file, the route and the browser, so only the planted rule differs
    def apply(d):
        for p in (d / "outputs/volume").glob("*report.md"):
            p.write_text(fn(p.read_text()))
        for p, keys in (("api/report.json", ["report"]), ("browser/report_tab.json", ["shown_text", "download_text", "copy_text"])):
            f = d / p
            v = json.loads(f.read_text())
            for k in keys:
                v[k] = fn(v[k])
            f.write_text(json.dumps(v))
    return apply


def rec_edit(i, fn):
    def g(rs):
        fn(rs[i])
        return rs
    return edit("qa_reads/recommendations.json", g)


def draft_of(i, dr):
    return rec_edit(i, lambda r: r.update(evidence_json=json.dumps({"draft": dr})))


def trace_edit(i, fn):
    def g(ts):
        fn(ts[i])
        return ts
    return edit("mlflow/draft_traces_full.json", g)


def span(i, name, fn):
    return trace_edit(i, lambda t: fn(next(s for s in t["spans"] if s["name"] == name)))


def rm(path):
    return lambda d: (d / path).unlink()


def both(*fs):
    return lambda d: [f(d) for f in fs]


def attempt(i, reason, out, gate=None):  # recommendation i's attempt ends in reason: its row, tags and spans agree
    dr = {"status": "drafted" if reason == "drafted" else "template", "reason": reason, "prompt": "draft_text@1"}

    def t(tr):
        tr["tags"].update({"g1e.draft_status": dr["status"], "g1e.draft_reason": reason})
        sp = {s["name"]: s for s in tr["spans"]}
        sp["recommend.draft"].update(outputs={"status": dr["status"], "reason": reason})
        sp["draft_text"].update(outputs=out)
        if gate is not None:
            sp["gate"].update(outputs=gate)
    return both(draft_of(i, dr), trace_edit(i, t))


ERROR, TIMEOUT = {"error": "APIError"}, {"error": "TimeoutError"}


def tab_edit(fn, path="browser/report_tab.json"):
    return edit(path, lambda v: (fn(v), v)[1])


PLANTS = [
    # F-041 E-56: the report
    ("no report file", "E-56 file", lambda d: [p.unlink() for p in (d / "outputs/volume").glob("*report.md")]),
    ("report_ref names another path", "E-56 route", edit("api/report.json", lambda v: {**v, "report_ref": REF.replace("raw", "mlflow")})),
    ("the route's text differs from the file", "E-56 route", edit("api/report.json", lambda v: {**v, "report": v["report"] + "x"})),
    ("the route says running", "E-56 route", edit("api/report.json", lambda v: {**v, "status": "running"})),
    ("the title names another run", "E-56 head", text_edit(lambda t: t.replace(f"run {RUN}", f"run {PREV}", 1))),
    ("no provisional statement", "E-56 head", text_edit(lambda t: t.replace("Every diagnosis is provisional", "Diagnoses are sure"))),
    ("an email in the report", "E-56 leaks", text_edit(lambda t: t.replace("Owner: source owner", "Owner: ana@example.com"))),
    ("a workspace host in the report", "E-56 leaks", text_edit(lambda t: t + "dbc-1.cloud.databricks.com\n")),
    ("an app host in the report", "E-56 leaks", text_edit(lambda t: t + "genie-x-1.aws.databricksapps.com\n")),
    ("a token in the report", "E-56 leaks", text_edit(lambda t: t + TOKEN + "\n")),
    ("the workspace ID in the report", "E-56 leaks", text_edit(lambda t: t + WORKSPACE + "\n")),
    ("two measures swapped", "E-56 measures", text_edit(lambda t: t.replace("| Source quality |", "| TMP |").replace("| Consistency |", "| Source quality |").replace("| TMP |", "| Consistency |"))),
    ("Conversation quality with a number", "E-56 measures", text_edit(lambda t: t.replace("| Conversation quality | not run | not run |", "| Conversation quality | 0% | 0 of 5 evaluable |"))),
    ("answer accuracy counts not_evaluable as evaluable", "E-56 measures", text_edit(lambda t: t.replace("| 75% | 4 of 5 evaluable |", "| 60% | 5 of 5 evaluable |"))),
    ("fix confidence over the wrong misses", "E-56 measures", text_edit(lambda t: t.replace("| 100% | 1 of 1 evaluable |", "| 50% | 1 of 2 evaluable |"))),
    ("the scorecard disagrees with the report", "E-56 parity", edit("api/scorecard.json", lambda v: (v["measures"][0].update(value=0.8), v)[1])),
    ("an uncalibrated result in a percentage", "E-56 uncalibrated", text_edit(lambda t: t.replace("  - `correctness`: uncalibrated", "  - `correctness`: uncalibrated (40%)"))),
    ("an uncalibrated question dropped", "E-56 uncalibrated", text_edit(lambda t: t.replace("  - `correctness`: uncalibrated\n", ""))),
    ("scorecard counts uncalibrated questions wrong", "E-56 uncalibrated", edit("api/scorecard.json", lambda v: {**v, "uncalibrated_questions": 0})),
    ("a failing question without its owner", "E-56 failing", text_edit(lambda t: t.replace(" Owner: source owner.", ""))),
    ("the errored line with no errored repeat", "E-56 partial", text_edit(lambda t: t.replace("## Measures", "1 of 10 repeats errored. Measures use the rest.\n\n## Measures"))),
    ("an errored repeat with no line", "E-56 partial", edit("delta/observations.json", lambda v: (v[0].update(status="error"), v)[1])),
    ("the history count wrong", "E-56 history", text_edit(lambda t: t.replace("cleared, 10 earlier", "cleared, 9 earlier"))),
    ("the earlier-conversation count wrong", "E-56 history", text_edit(lambda t: t.replace("conversation: 0.", "conversation: 1."))),
    # F-041 E-57: cost_json
    ("no cost_json", "E-57 form", run_json(lambda r: r.update(cost_json=None))),
    ("genie_calls one short", "E-57 form", cost_edit(lambda c: c.update(genie_calls=9))),
    ("warehouse_statements 0", "E-57 form", cost_edit(lambda c: c.update(warehouse_statements=0))),
    ("a grader count that's a bool", "E-57 form", cost_edit(lambda c: c["grader_calls"].update(ai=True))),
    ("no AI grader call counted", "E-57 form", cost_edit(lambda c: c["grader_calls"].update(ai=0))),
    ("a component missing", "E-57 form", cost_edit(lambda c: c["components"].pop("genie"))),
    ("0 DBU for a pending part", "E-57 form", cost_edit(lambda c: c["components"].update(job_compute={"status": "pending", "reason": "billing_not_landed", "dbus": 0.0, "list_cost_usd": None}))),
    ("a reason uc 1.15 doesn't list", "E-57 form", cost_edit(lambda c: c["components"].update(job_compute={"status": "pending", "reason": "soon", "dbus": None, "list_cost_usd": None}))),
    ("warehouse priced", "E-57 unattributable", cost_edit(lambda c: c["components"].update(warehouse={"status": "joined", "reason": None, "dbus": 0.1, "list_cost_usd": 0.01}))),
    ("the window from started_at (pre-R2-2)", "E-57 window", cost_edit(lambda c: c["asking_window"].update(started_at=T.format(0)))),
    ("the window's end = finished_at (R2-2's plant)", "E-57 window", cost_edit(lambda c: c["asking_window"].update(ended_at=T.format(40)))),
    ("no asking window", "E-57 window", cost_edit(lambda c: c.pop("asking_window"))),
    ("genie counts the hour after the window", "E-57 billing", both(cost_edit(lambda c: (c["components"]["genie"].update(dbus=10.0, list_cost_usd=5.0), c["actual"].update(dbus=12.0, list_cost_usd=6.0))),
                                                                   edit("api/scorecard.json", lambda v: (v["cost"].update(dbus=12.0, list_cost_usd=6.0), v)[1]))),
    ("job compute priced at another unit price", "E-57 billing", cost_edit(lambda c: c["components"]["job_compute"].update(list_cost_usd=1.4))),
    ("another group run overlaps, not shared", "E-57 shared", edit("qa_reads/group_runs.json", lambda v: (v[1].update(started_at=T.format(30), finished_at=None), v)[1])),
    ("the run asked as eval_sp, not a group", "E-57 shared", edit("delta/runs.json", lambda v: (v[0].update(eval_identity="eval_sp"), v)[1])),
    ("shared with no overlapping run", "E-57 shared", both(cost_edit(lambda c: (c["components"].update(genie={"status": "not_evaluable", "reason": "genie_usage_shared", "dbus": None, "list_cost_usd": None}),
                                                                                   c.update(actual={"status": "not_evaluable", "reason": "genie:genie_usage_shared", "dbus": None, "list_cost_usd": None}))))),
    ("actual joined while genie is pending", "E-57 actual", cost_edit(lambda c: c["components"].update(genie={"status": "pending", "reason": "billing_not_landed", "dbus": None, "list_cost_usd": None}))),
    ("actual's reason not <component>:<reason>", "E-57 actual", cost_edit(lambda c: (c["components"].update(genie={"status": "not_evaluable", "reason": "billing_read_failed", "dbus": None, "list_cost_usd": None}),
                                                                                     c.update(actual={"status": "not_evaluable", "reason": "billing_read_failed", "dbus": None, "list_cost_usd": None})))),
    ("the report's grader calls differ", "E-57 report", text_edit(lambda t: t.replace("ai 30, draft 2", "ai 30"))),
    ("the report labels the amount Total", "E-57 report", text_edit(lambda t: t.replace("- Job compute and Genie One: 3.000", "- Job compute and Genie One (Total): 3.000"))),
    ("the report shows 0 DBU for a pending actual", "E-57 report", both(cost_edit(lambda c: (c["components"].update(genie={"status": "pending", "reason": "billing_not_landed", "dbus": None, "list_cost_usd": None}),
                                                                                             c.update(actual={"status": "pending", "reason": "genie:billing_not_landed", "dbus": None, "list_cost_usd": None}))),
                                                                        text_edit(lambda t: t.replace("- Job compute and Genie One: 3.000 DBUs, 1.50", "- Job compute and Genie One: 0.000 DBUs, 0.00")))),
    ("scorecard.cost differs from cost_json", "E-57 api", edit("api/scorecard.json", lambda v: (v["cost"].update(warehouse_statements=40), v)[1])),
    # F-041 E-58: the gateway
    ("SDK retries uncounted: one more request than persisted", "E-58", edit("qa_reads/gateway_requests.json", lambda v: v + [dict(v[0], request_id="x")])),
    ("a request of another component", "E-58", edit("qa_reads/gateway_requests.json", lambda v: (v[0].update(component="gso-optimize"), v)[1])),
    ("no run key at the gateway", "BLOCKED E-58", edit("qa_reads/gateway_requests.json", lambda v: None)),
    ("the gateway usage not delivered", "BLOCKED E-58", edit("qa_reads/gateway_horizon.json", lambda v: {**v, "horizon": T.format(30)})),
    ("not_drafted_lever on a briefable target", "E-51", draft_of(0, {"status": "template", "reason": "not_drafted_lever", "prompt": None})),
    ("a question-target Page drafted", "E-51", rec_edit(1, lambda r: r.update(target_ref="question:q-2"))),
    ("the running tab never showed its text", "NOT TESTABLE E-63", tab_edit(lambda v: v.update(text=None), "browser/running_tab.json")),
    ("a disabled tab with another title, and no running text", "NOT TESTABLE E-63", both(
        tab_edit(lambda v: v.update(text=None), "browser/running_tab.json"),
        lambda d: (d / "browser/running_tab_prepare.out").write_text('<button disabled role="tab" title="Loading">Report</button>'))),
    ("compared with the same-digest run of another version", "E-60 compare", tab_edit(lambda v: v.update(compare_with=OLDV))),
    ("the previous run's name differs, yet Compare enabled", "E-60 compare", edit("api/runs_list.json", lambda v: (v[1].update(question_set_name="airline (vzzz)"), v)[1])),
    # F-049 E-51..E-55
    ("no evidence.draft on a drafted lever", "E-51", rec_edit(0, lambda r: r.update(evidence_json="{}"))),
    ("drafted with reason gate_refused", "E-51", draft_of(0, {"status": "drafted", "reason": "gate_refused", "prompt": "draft_text@1"})),
    ("no_llm_endpoint with the endpoint set", "E-51", draft_of(0, {"status": "template", "reason": "no_llm_endpoint", "prompt": None})),
    ("an attempted draft with no prompt", "E-51", draft_of(1, {"status": "template", "reason": "gate_refused", "prompt": None})),
    ("a reason outside draft_reasons", "E-51", draft_of(1, {"status": "template", "reason": "too_long", "prompt": "draft_text@1"})),
    ("a benchmark lever drafted", "E-51 others", rec_edit(2, lambda r: r.update(evidence_json=json.dumps({"draft": {"status": "drafted", "reason": "drafted", "prompt": "draft_text@1"}})))),
    ("two traces for one recommendation", "E-52", edit("mlflow/draft_traces_full.json", lambda v: v + [copy.deepcopy(v[0])])),
    ("a draft attempt with no trace", "E-52", edit("mlflow/draft_traces_full.json", lambda v: v[:1])),
    ("a trace of both kinds", "E-52", edit("mlflow/traces_kinds.json", lambda v: {**v, "both": 1})),
    ("the trace's grader model isn't the run's", "E-52 tags", trace_edit(0, lambda t: t["tags"].update({"g1e.grader_model": "other-model"}))),
    ("the trace's status tag differs from the row", "E-52 tags", trace_edit(1, lambda t: t["tags"].update({"g1e.draft_status": "drafted"}))),
    ("the scope tag not the scope key", "E-52 tags", trace_edit(0, lambda t: t["tags"].update({"g1e.scope": "airline-ops"}))),
    ("mlflow.sourceRun another run", "E-52 tags", trace_edit(0, lambda t: t["metadata"].update({"mlflow.sourceRun": "other"}))),
    ("an extra span", "E-52 spans", trace_edit(0, lambda t: t["spans"].append({"name": "extra", "type": "TOOL", "id": "s9", "parent": "s0"}))),
    ("the root's outputs differ from the row", "E-52 spans", span(0, "recommend.draft", lambda s: s.update(outputs={"status": "template", "reason": "drafted"}))),
    ("the gate span under draft_text", "E-52 spans", span(0, "gate", lambda s: s.update(parent="s1"))),
    ("the brief carries the question text", "E-52 brief", span(0, "draft_text", lambda s: s["inputs"].update(question=QTEXT["q-2"]))),
    ("the brief drops key_terms", "E-52 brief", span(0, "draft_text", lambda s: s["inputs"].pop("key_terms"))),
    ("a rejected draft's text in its span", "E-52 out", span(1, "draft_text", lambda s: s.update(outputs={"rejected": True, "reason": "gate_refused", "text": "x"}))),
    ("a shipped text that isn't in proposed_content", "E-52 out", span(0, "draft_text", lambda s: s.update(outputs={"text": "Something else entirely."}))),
    ("the gate records the matched entry", "E-52 gate", span(1, "gate", lambda s: s.update(outputs={"passed": False, "reason": "corpus_number", "entry": "1,234"}))),
    ("a shipped draft the gate refused", "E-52 gate", span(0, "gate", lambda s: s.update(outputs={"passed": False, "reason": "corpus_text"}))),
    ("question text in a shipped artifact", "E-53", rec_edit(0, lambda r: r.update(proposed_content=r["proposed_content"] + " " + QTEXT["q-1"]))),
    ("reference SQL in a draft span", "E-53", span(0, "draft_text", lambda s: s.update(outputs={"text": SQL["q-1"]}))),
    ("an expected fact's number in a shipped artifact", "E-53", rec_edit(1, lambda r: r.update(proposed_content="Delays: 1,234."))),
    ("a COMMENT statement ran", "E-54", edit("qa_reads/applied_statements.json", lambda v: [{"statement_id": "s", "statement_type": "OTHER"}])),
    # The human's ruling F: only a statement the read flagged as on the engine's own schema is excused.
    ("a statement outside the engine's schema", "E-54", edit("qa_reads/applied_statements.json", lambda v: [
        {"statement_id": "s", "statement_type": "OTHER", "in_engine_schema": "false"}])),
    ("a statement with a flag that isn't true", "E-54", edit("qa_reads/applied_statements.json", lambda v: [
        {"statement_id": "s", "statement_type": "OTHER", "in_engine_schema": "TRUE "}])),
    ("prepare's ADD COLUMNS on the engine's tables (ruling F: PASS)", "PASS E-54", edit("qa_reads/applied_statements.json", lambda v: [
        {"statement_id": "s1", "statement_type": "OTHER", "in_engine_schema": "true"},
        {"statement_id": "s2", "statement_type": "OTHER", "in_engine_schema": True}])),
    ("a Page was updated", "E-54", edit("qa_reads/applied_pages.json", lambda v: [{"action_name": "updatePage"}])),
    ("the pages audit not delivered", "BLOCKED E-54", edit("qa_reads/audit_horizon.json", lambda v: {**v, "pages": T.format(30)})),
    ("no drafted lever", "NOT TESTABLE E-55", both(  # the comment and Page become access levers: no attempt, no draft call
        rec_edit(0, lambda r: r.update(lever="access", evidence_json="{}")), rec_edit(1, lambda r: r.update(lever="access", evidence_json="{}")),
        edit("mlflow/draft_traces_full.json", lambda v: []), cost_edit(lambda c: c["grader_calls"].update(draft=0)),
        edit("api/scorecard.json", lambda v: (v["cost"]["grader_calls"].update(draft=0), v)[1]),
        edit("qa_reads/gateway_requests.json", lambda v: v[:30]), text_edit(lambda t: t.replace("ai 30, draft 2", "ai 30, draft 0")))),
    ("only drafter_error and drafter_timeout attempts (E-75: FAIL)", "E-55", both(attempt(0, "drafter_error", ERROR), attempt(1, "drafter_timeout", TIMEOUT))),
    ("one gate_refused attempt, the rest errors (E-75: PASS)", "PASS E-55", both(
        attempt(0, "gate_refused", {"rejected": True, "reason": "gate_refused"}, {"passed": False, "reason": "corpus_text"}),
        attempt(1, "drafter_error", ERROR))),
    ("one drafter_refused attempt, the rest errors (E-75: PASS)", "PASS E-55", both(
        attempt(0, "drafter_refused", {"rejected": True, "reason": "drafter_refused"}), attempt(1, "drafter_timeout", TIMEOUT))),
    ("the one answered attempt fails its own E-52", "E-55", both(
        attempt(0, "gate_refused", {"rejected": True, "reason": "gate_refused", "text": "x"}, {"passed": False, "reason": "corpus_text"}),
        attempt(1, "drafter_error", ERROR))),
    ("fewer draft calls than attempts", "E-55", cost_edit(lambda c: c["grader_calls"].update(draft=1))),
    # F-055 E-60..E-63
    ("the report back in a <pre>", "E-60 text", tab_edit(lambda v: v.update(body_tag="PRE"))),
    ("the heading isn't the file's", "E-60 text", tab_edit(lambda v: v.update(h1=v["h1"] + "x"))),
    ("HTML let in: a script inside the report", "E-60 text", tab_edit(lambda v: v.update(tags=v["tags"] + ["script"]))),
    ("the Markdown source shown, not rendered", "E-60 text", tab_edit(lambda v: v.update(shown_text="# " + v["shown_text"]))),
    ("no lead before the report", "E-60 text", tab_edit(lambda v: v.update(lead_title=None))),
    ("the lead outside the print view", "E-60 text", tab_edit(lambda v: v.update(print_root=False))),
    ("Download gives other bytes", "E-60 text", tab_edit(lambda v: v.update(download_text=v["download_text"] + "\n"))),
    ("Download without the lead", "E-60 text", tab_edit(lambda v: v.update(download_text=v["download_text"].split("\n\n# ", 1)[-1]))),
    ("Copy gives another string", "E-60 text", tab_edit(lambda v: v.update(copy_text=""))),
    ("compared with another run", "E-60 compare", tab_edit(lambda v: v.update(compare_with="00000000-0000-4000-8000-0000000000aa"))),
    ("Compare disabled though an earlier run qualifies", "E-60 compare", tab_edit(lambda v: v.update(compare_disabled=True))),
    ("an unchanged question shown as flipped", "E-60 compare", tab_edit(lambda v: v.update(shown_question_texts=[QTEXT["q-1"], QTEXT["q-2"]]))),
    ("a flipped question not shown", "E-60 compare", tab_edit(lambda v: v.update(shown_question_texts=[]))),
    ("a measure that didn't move shown", "E-60 compare", tab_edit(lambda v: v.update(shown_measures=["answer_accuracy", "consistency"]))),
    ("no earlier run and a wrong tooltip", "E-60 compare", both(edit("api/runs_list.json", lambda v: v[:1]),
                                                                tab_edit(lambda v: v.update(compare_disabled=True, compare_title="No earlier run")))),
    ("R5's tab offers Download", "E-61", tab_edit(lambda v: v.update(download=True), "browser/r5_tab.json")),
    ("R5's route returns a report", "E-61", edit("api/r5_report.json", lambda v: {**v, "report": "# x"})),
    ("the running tab shows the old sentence", "E-63", tab_edit(lambda v: v.update(text="The report is written when the run finishes"),
                                                               "browser/running_tab.json")),
    ("the running tab shows Compare", "E-63", tab_edit(lambda v: v.update(compare_present=True), "browser/running_tab.json")),
    ("no browser capture", "BLOCKED E-60", rm("browser/report_tab.json")),
]


def check(d):
    p = subprocess.run([PY, "-I", str(CHECK), str(d), RUN], capture_output=True, text=True, timeout=120, env=ENV)
    return p.returncode, p.stdout + p.stderr


def verdict_of(out, rowname):
    for line in out.splitlines():
        head, _, rest = line.partition(" ")
        if head == "NOT" and rest.startswith("TESTABLE "):
            head, rest = "NOT TESTABLE", rest[len("TESTABLE "):]
        if rest.split(":")[0] == rowname and head in ("PASS", "FAIL", "BLOCKED", "NOT TESTABLE"):
            return head
    return None


def main():
    out = Path(sys.argv[1])
    out.mkdir(parents=False, exist_ok=False)
    base = out / "control"
    fixture(base)
    bad = 0
    code, text = check(base)
    (out / "control_before.txt").write_text(text)
    print(f"control before: exit {code}")
    bad += code != 0
    for i, (name, expect, plant) in enumerate(PLANTS):
        d = out / f"p{i:02d}"
        shutil.copytree(base, d)
        plant(d)
        code, text = check(d)
        (out / f"p{i:02d}.txt").write_text(f"{name}\n{text}")
        want, rowname = (expect.split(" ", 1) if expect.startswith(("BLOCKED ", "PASS ")) else
                         ("NOT TESTABLE", expect[len("NOT TESTABLE "):]) if expect.startswith("NOT TESTABLE ") else ("FAIL", expect))
        got = verdict_of(text, rowname)
        okk = got == want and code == {"FAIL": 1, "PASS": 0}.get(want, 3)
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
