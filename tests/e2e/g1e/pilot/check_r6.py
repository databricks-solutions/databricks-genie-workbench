"""qa's R6 checks (F-049's live drafter, F-041's report and cost, F-055's Report tab, F-048's kinds reached), from
the run's saved files. Usage: check_r6.py <run-dir> <run_id>
The workspace's values come from the environment, never from this file: G1E_CATALOG, G1E_ASKING_GROUP (the run's
asking group, its eval_principal, the eval_sp identity is removed), G1E_WORKSPACE_ID (searched for as a
leak); G1E_QUESTIONS and G1E_REPEATS give the run's size
(5 and 2, the defaults; the F-046 pilot: 50 and 2).
Reads (each written by a runner named in test-plan.md "R6"):
  delta/{runs,observations,scores,questions}.json          delta_read.py
  qa_reads/*.json                                          r6_reads.py
  mlflow/run.json, mlflow/logged_model.json                mlflow_read.py (then split_traces.py)
  mlflow/draft_traces_full.json, mlflow/traces_kinds.json  draft_read.py
  api/{report,scorecard,runs_list,compare,r5_report}.json  live_api.py
  outputs/volume/*__raw__<run_id>__report.md               collect_outputs.py
  browser/{report_tab,r5_tab,running_tab}.json             e60_browser.sh
Every rule is two-valued; a missing key or a null is its own FAIL branch (databricks-dbsql-notes). A row that can't
be read is BLOCKED, one the run didn't reach is NOT TESTABLE: neither is a pass. Prints one verdict per row; exit 0
only when every row passes, 1 on any FAIL, 3 when the rest pass but a row is BLOCKED or NOT TESTABLE."""
import collections
import json
import math
import os
import re
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import yaml

REPO = Path(__file__).resolve().parents[4]  # tests/e2e/g1e/pilot/check_r6.py -> the repo root
CONTRACTS = REPO / "contracts"
_missing = [k for k in ("G1E_CATALOG", "G1E_ASKING_GROUP", "G1E_WORKSPACE_ID") if not os.environ.get(k)]
if _missing:
    sys.exit(f"check_r6.py: set {', '.join(_missing)} in the environment")
CATALOG, SCHEMA = os.environ["G1E_CATALOG"], "genie_one_eval"
ASKING_GROUP = os.environ["G1E_ASKING_GROUP"]
QUESTIONS, REPEATS = int(os.environ.get("G1E_QUESTIONS", "5")), int(os.environ.get("G1E_REPEATS", "2"))
LABELS = ["Answer accuracy", "Source quality", "Consistency", "Conversation quality", "Fix confidence", "Context readiness"]
NOT_RUN = {"Conversation quality", "Context readiness"}
PROVISIONAL = "Every diagnosis is provisional"
NO_REPORT = "No report was written for this run."
RUNNING = "Writing the report, about 1 min. The report is written when the run finishes."  # ux-spec Screen 13, AC-WI-M2-26.4
# What the shared Markdown renderer emits (react-markdown and remark-gfm, no raw HTML; Markdown.tsx wraps a table in a
# div): anything else is HTML let in.
MARKDOWN_TAGS = {"h1", "h2", "h3", "h4", "h5", "h6", "p", "ul", "ol", "li", "strong", "em", "del", "code", "pre", "a", "blockquote",
                 "hr", "br", "table", "thead", "tbody", "tr", "th", "td", "div", "input", "sup", "section"}
NO_EARLIER = "No earlier run of this question set"
COST_REASONS = {"billing_not_landed", "no_job_run_id", "no_access:app_sp.system_billing.select", "billing_read_failed",
                "list_price_missing", "genie_identity_shared", "genie_usage_shared", "run_window_unknown",
                "runs_read_failed", "run_not_finished"}
LEAKS = {"email": r"[\w.+-]+@[\w-]+(\.[\w-]+)+", "url": r"(?i)\b(?:https?|wss?)://",
         "host": r"(?i)[\w-]+\.(cloud\.databricks\.com|azuredatabricks\.net|gcp\.databricks\.com|databricksapps\.com)",
         "token": r"\b(dapi|dkea|dose|doa)[0-9a-f]{16,}\b|\beyJ[\w-]{10,}\.[\w-]{10,}", "workspace": re.escape(os.environ["G1E_WORKSPACE_ID"])}

d, run_id = Path(sys.argv[1]), sys.argv[2]
rows = collections.OrderedDict()
state = {}  # row -> BLOCKED / NOT TESTABLE reason
bad_rec = set()  # recommendation ids with a failed E-51..E-53 check of their own (E-75)


def row(name, ok, detail="", rec=None):
    rows.setdefault(name, []).append((bool(ok), detail))
    if rec is not None and not ok:
        bad_rec.add(rec)


def blocked(name, why, kind="BLOCKED"):
    state[name] = f"{kind}: {why}"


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


def utc(s):
    return None if s in (None, "") else datetime.fromisoformat(str(s).replace("Z", "+00:00")).astimezone(timezone.utc)


def close(a, b, eps=1e-6):
    return isinstance(a, (int, float)) and isinstance(b, (int, float)) and math.isclose(a, b, abs_tol=eps)


rec_contract = yaml.safe_load((CONTRACTS / "package/recommendation.yaml").read_text())
diag_contract = yaml.safe_load((CONTRACTS / "package/diagnosis.yaml").read_text())
DRAFT_REASONS = set(rec_contract["draft_reasons"])
GATE_REASONS = set(rec_contract["gate_reasons"])
DRAFTED_LEVERS = set(rec_contract["draft_brief"]["drafted_levers"])
BRIEF_FIELDS = {f["name"] for f in rec_contract["draft_brief"]["fields"]}
BRIEF_KINDS = set(next(f for f in rec_contract["draft_brief"]["fields"] if f["name"] == "target_kind")["enum"])
COMPONENT = "genie-one-eval"  # the graders' and drafter's gateway tag (scorers/ai.py COMPONENT; architect's P-01 probe)

run = load("delta/runs.json")[0]
cfg = json.loads(run.get("config_json") or "{}")
obs = load("delta/observations.json")
scores = load("delta/scores.json")
questions = load("delta/questions.json")
qids = sorted({q["question_id"] for q in questions})
recs = load("qa_reads/recommendations.json")
diags = load("qa_reads/diagnoses.json")
for s in scores:
    s["repeat"] = int(s["repeat"])

# ============================== F-041 ===============================================================================
# --- E-56: the report: on the volume, referenced from the run, its sections, three-way measures ---------------------
files = sorted((d / "outputs/volume").glob(f"*__raw__{run_id}__report.md")) if (d / "outputs/volume").exists() else []
row("E-56 file", len(files) == 1, f"{len(files)} report.md in the run's raw folder")
text = files[0].read_text() if len(files) == 1 else ""
api_rep = load("api/report.json", None)
ref = f"/Volumes/{CATALOG}/{SCHEMA}/raw/{run_id}/report.md"
row("E-56 route", isinstance(api_rep, dict) and api_rep.get("report_ref") == ref, "getRunReport report_ref is the run's report.md")
row("E-56 route", isinstance(api_rep, dict) and api_rep.get("report") == text and text != "", "getRunReport's text = the volume file")
row("E-56 route", isinstance(api_rep, dict) and api_rep.get("status") == run.get("status"), f"status {run.get('status')}")
lines = text.splitlines()
row("E-56 head", bool(lines) and lines[0] == f"# Genie One Eval report: run {run_id}", "the title names the run")
row("E-56 head", PROVISIONAL in text, "the provisional statement")
for kind, pat in LEAKS.items():
    row("E-56 leaks", not re.search(pat, text), f"no {kind}")
table = [ln for ln in lines if ln.startswith("| ") and not ln.startswith("| Measure") and not ln.startswith("|---")]
measure_rows = {}
for ln in table:
    cells = [c.strip() for c in ln.strip("|").split("|")]
    if len(cells) == 3 and cells[0] in LABELS:
        measure_rows[cells[0]] = cells
row("E-56 measures", list(measure_rows) == LABELS, f"the six measures in order: {list(measure_rows)}")
for label in NOT_RUN:
    row("E-56 measures", measure_rows.get(label, [None])[1:] == ["not run", "not run"], f"{label}: not run")

# qa's own measure oracle, from the contract's check map (never the engine's scorecard code)
checks = {c["id"]: c for c in diag_contract["check_ids"]}
by = collections.defaultdict(lambda: collections.defaultdict(list))
for s in scores:
    c = checks.get(s["check_id"])
    if (s["repeat"] == 0 and c and c.get("tier") == "exact" and c.get("measure") and c.get("in_measure", True)
            and s["outcome"] in ("pass", "fail") and s["question_id"] in qids):
        by[c["measure"]][s["question_id"]].append(s["outcome"])
misses = {g["question_id"] for g in diags if g["question_id"] in qids}
likely = set()
for r in recs:
    if r.get("confidence") == "Likely":
        likely |= set((json.loads(r.get("expected_effect_json") or "{}") or {}).get("question_ids") or [])
oracle = {}
for mid, label in zip(["answer_accuracy", "source_quality", "consistency"], LABELS[:3]):
    ev = by[mid]
    passed = sum(1 for o in ev.values() if all(x == "pass" for x in o))
    oracle[label] = (len(ev), QUESTIONS, passed / len(ev) if ev else None)
oracle["Fix confidence"] = (len(misses), len(misses), len(misses & likely) / len(misses) if misses else None)
card = load("api/scorecard.json", None)
api_m = {m["label"]: m for m in (card or {}).get("measures", [])}
for label, (ev, total, value) in oracle.items():
    want = (f"{value * 100:.0f}%", f"{ev} of {total} evaluable") if ev else ("No evaluable questions", f"0 of {total} evaluable")
    row("E-56 measures", measure_rows.get(label, [None])[1:] == list(want), f"{label}: report {measure_rows.get(label, [None])[1:]}, qa {want}")
    m = api_m.get(label) or {}
    row("E-56 parity", m.get("evaluable") == ev and m.get("total") == total and (
        (value is None and m.get("value") is None) or close(m.get("value"), value)), f"{label}: scorecard = qa's")
# uncalibrated: on their questions, in no percentage
unc = sorted({(s["question_id"], s["check_id"]) for s in scores if s["outcome"] == "uncalibrated"})
for q, c in unc:
    row("E-56 uncalibrated", f"  - `{c}`: uncalibrated" in text and f"- `{q}`" in text, f"{q} {c} listed as uncalibrated")
row("E-56 uncalibrated", all("%" not in ln for ln in lines if "uncalibrated" in ln), "no uncalibrated line holds a percentage")
row("E-56 uncalibrated", (card or {}).get("uncalibrated_questions") == len({q for q, _ in unc}),
    f"scorecard uncalibrated_questions {(card or {}).get('uncalibrated_questions')} = qa's {len({q for q, _ in unc})}")
for q in sorted(misses):
    hit = [ln for ln in lines if ln.startswith(f"- `{q}`: ")]
    row("E-56 failing", len(hit) == 1 and "Owner: " in hit[0] and "Recommendation: " in hit[0], f"{q}: reason, owner, recommendation")
errored = sum(1 for o in obs if o["status"] == "error") + max(0, QUESTIONS * REPEATS - len(obs))
line = f"{errored} of {QUESTIONS * REPEATS} repeats errored. Measures use the rest."
said = re.findall(r"^\d+ of \d+ repeats errored\. Measures use the rest\.$", text, re.M)
row("E-56 partial", said == ([line] if errored > 0 else []), f"{errored} errored repeats; the report says {said}")
hist = (cfg.get("preflight") or {}).get("genie_one_history") or {}
want = (f"History: cleared, {hist.get('deleted')} earlier conversations deleted." if hist.get("status") == "cleared"
        and isinstance(hist.get("deleted"), int) else None)
row("E-56 history", want is not None and want in text, f"history line for {hist.get('status')}, deleted {hist.get('deleted')}")
earlier = sum(1 for s in scores if s["check_id"] == "earlier_conversation" and s["repeat"] != 0 and s["outcome"] == "fail")
row("E-56 history", f"Answers citing an earlier conversation: {earlier}." in text, f"earlier-conversation count {earlier}")

# --- E-57: cost_json against qa's own reads --------------------------------------------------------------------------
cost = json.loads(run.get("cost_json") or "null")
ok = isinstance(cost, dict)
row("E-57 form", ok and cost.get("schema_version") == 1, "cost_json present, schema_version 1")
cost = cost if ok else {}
row("E-57 form", cost.get("genie_calls") == QUESTIONS * REPEATS == len(obs), f"genie_calls {cost.get('genie_calls')}, observations {len(obs)}")
ws = cost.get("warehouse_statements")
row("E-57 form", isinstance(ws, int) and not isinstance(ws, bool) and ws > 0, f"warehouse_statements {ws}")
gc = cost.get("grader_calls")
row("E-57 form", isinstance(gc, dict) and set(gc) <= {"ai", "draft"} and all(
    isinstance(v, int) and not isinstance(v, bool) and v >= 0 for v in gc.values()), f"grader_calls {gc}")
gc = gc if isinstance(gc, dict) else {}
row("E-57 form", gc.get("ai", 0) > 0, "AI graders called (llm_endpoint set)")
parts = cost.get("components") if isinstance(cost.get("components"), dict) else {}
row("E-57 form", set(parts) == {"job_compute", "genie", "warehouse", "graders"}, f"components {sorted(parts)}")


def shape(p):
    return (isinstance(p, dict) and set(p) == {"status", "reason", "dbus", "list_cost_usd"}
            and p["status"] in ("pending", "joined", "not_evaluable")
            and ((p["status"] == "joined") == (p["reason"] is None))
            and ((p["dbus"] is not None) <= (p["status"] == "joined")))  # never a number for what isn't joined


for k in ("job_compute", "genie", "warehouse", "graders", "actual"):
    p = parts.get(k) if k != "actual" else cost.get("actual")
    row("E-57 form", shape(p), f"{k}: {p}")
    if isinstance(p, dict) and p.get("status") != "joined" and k not in ("warehouse", "graders", "actual"):
        row("E-57 form", p.get("reason") in COST_REASONS, f"{k} reason {p.get('reason')} is uc 1.15's")
na = {"status": "not_evaluable", "reason": "not_attributable", "dbus": None, "list_cost_usd": None}
row("E-57 unattributable", parts.get("warehouse") == na and parts.get("graders") == na, "warehouse and graders not_attributable")
# the asking window, against qa's own from the observations
aw, qaw = cost.get("asking_window"), load("qa_reads/asking_window_qa.json")
row("E-57 window", isinstance(aw, dict) and utc(aw.get("started_at")) == utc(qaw["first_ask"]), f"started_at {aw and aw.get('started_at')} = qa's first ask")
row("E-57 window", isinstance(aw, dict) and abs((utc(aw.get("ended_at")) - utc(qaw["last_end"])).total_seconds()) < 0.002
    if isinstance(aw, dict) and aw.get("ended_at") else False, "ended_at = qa's last ask end")
h0, h1 = utc(qaw["hours"][0]), utc(qaw["hours"][1])


def priced(rows_, prices):
    """qa's own sum and list price over raw usage rows (effective-dated price per sku, cloud, unit)."""
    dbus, usd = 0.0, 0.0
    for u in rows_:
        q, t = float(u["usage_quantity"]), utc(u["usage_start_time"])
        dbus += q
        p = [x for x in prices if (x["sku_name"], x["cloud"], x["usage_unit"]) == (u["sku_name"], u["cloud"], u["usage_unit"])
             and utc(x["price_start_time"]) <= t and (x["price_end_time"] is None or t < utc(x["price_end_time"]))]
        usd = None if usd is None or len(p) != 1 else usd + q * float(p[0]["unit_price"])
    return dbus, usd


prices = load("qa_reads/list_prices.json")
job_rows = load("qa_reads/billing_job.json")
genie_all = load("qa_reads/billing_genie.json")
genie_rows = [u for u in genie_all if h0 <= utc(u["usage_start_time"]) < h1]
for name, rws in (("job_compute", job_rows), ("genie", genie_rows)):
    p = parts.get(name) or {}
    if p.get("status") == "joined":
        dbus, usd = priced(rws, prices)
        row("E-57 billing", close(p.get("dbus"), round(dbus, 6), 1e-4), f"{name}: recorded {p.get('dbus')} DBU, qa {dbus:.6f}")
        row("E-57 billing", p.get("list_cost_usd") is None or (usd is not None and close(p["list_cost_usd"], usd, 1e-4)),
            f"{name}: recorded {p.get('list_cost_usd')} USD, qa {usd}")
    else:
        row("E-57 billing", p.get("dbus") is None and p.get("list_cost_usd") is None, f"{name} {p.get('status')}: no amount")
moved = [u for u in genie_all if utc(u["usage_start_time"]) >= h1]
row("E-57 billing", True, f"(reported) GENIE rows of the identity in the 3 h after the window: {len(moved)}")
# shared hours: another run of the same asking group overlapping the window's hours, by qa's own reading of the runs table
others = [r for r in load("qa_reads/group_runs.json") if r["run_id"] != run_id
          and json.loads(r.get("config_json") or "{}").get("eval_principal") == ASKING_GROUP]
overlap = [r for r in others if utc(r["started_at"]) is not None and utc(r["started_at"]) < h1
           and (utc(r["finished_at"]) or h1) >= h0]  # unfinished: open through the window, whatever the clock says
g = parts.get("genie") or {}
row("E-57 shared", (g.get("reason") == "genie_usage_shared") == bool(overlap),
    f"{len(overlap)} other group run(s) overlap the asked hours; genie reason {g.get('reason')}")
row("E-57 shared", cfg.get("eval_principal") == ASKING_GROUP and run.get("eval_identity") == "group"
    and g.get("reason") != "genie_identity_shared", "asked as a group: not identity-shared")
# actual: the sum of job compute and Genie, joined only when both are
a, j = cost.get("actual") or {}, parts.get("job_compute") or {}
st = {j.get("status"), g.get("status")}
if st == {"joined"}:
    row("E-57 actual", a.get("status") == "joined" and close(a.get("dbus"), (j.get("dbus") or 0) + (g.get("dbus") or 0), 1e-4), f"actual {a}")
elif "not_evaluable" in st:
    bad = [(n, p.get("reason")) for n, p in (("job_compute", j), ("genie", g)) if p.get("status") == "not_evaluable"]
    row("E-57 actual", a.get("status") == "not_evaluable" and a.get("reason") in {f"{n}:{r}" for n, r in bad}, f"actual {a}")
else:
    row("E-57 actual", a.get("status") == "pending" and a.get("dbus") is None, f"actual {a}")
# the report's cost section and the API's RunCost say the same as cost_json
row("E-57 report", f"- Genie calls: {cost.get('genie_calls')} (one per question per repeat)" in text, "report: Genie calls")
row("E-57 report", f"- Warehouse statements: {ws};" in text, "report: warehouse statements")
calls = ", ".join(f"{k} {n}" for k, n in sorted(gc.items())) or "none"
row("E-57 report", f"retries included): {calls};" in text, f"report: grader calls {calls}")
act = next((ln for ln in lines if ln.startswith("- Job compute and Genie One: ")), "")
row("E-57 report", act != "" and (("DBUs" in act) == (a.get("status") == "joined")) and (
    a.get("status") == "joined" or (("pending" in act) == (a.get("status") == "pending"))), f"report actual: {act[:90]}")
row("E-57 report", "Total" not in "\n".join(ln for ln in lines if "Job compute and Genie One" in ln), "never labelled Total")
rc = (card or {}).get("cost") or {}
row("E-57 api", rc.get("genie_calls") == cost.get("genie_calls") and rc.get("warehouse_statements") == ws
    and rc.get("grader_calls") == gc and rc.get("actual_status") == a.get("status") and rc.get("actual_reason") == a.get("reason")
    and rc.get("dbus") == a.get("dbus") and rc.get("list_cost_usd") == a.get("list_cost_usd"), "scorecard.cost = cost_json")

# --- E-58: the model requests at the gateway = the persisted count (R2-1 live) -------------------------------------
gw = load("qa_reads/gateway_requests.json", None)
gh = load("qa_reads/gateway_horizon.json", None)
if gw is None:
    blocked("E-58", "system.ai_gateway.usage has no request_tags column, or the route isn't the gateway: no run key")
elif not gh or utc(gh.get("horizon")) is None or utc(gh["horizon"]) < utc(gh["job_end"]):
    blocked("E-58", f"the gateway usage hasn't reached the job's end (horizon {gh and gh.get('horizon')})")
else:
    row("E-58", len(gw) == sum(gc.values()), f"{len(gw)} gateway requests tagged with the run; persisted ai+draft {sum(gc.values())}")
    row("E-58", all(r.get("component") == COMPONENT for r in gw), f"every request's component tag is {COMPONENT}")

# ============================== F-049 ===============================================================================
drafted_lever = [r for r in recs if r["lever"] in DRAFTED_LEVERS]
ev = {r["recommendation_id"]: json.loads(r.get("evidence_json") or "{}") for r in recs}
if not drafted_lever:
    for k in ("E-51", "E-52", "E-53", "E-55"):
        blocked(k, "no recommendation of a drafted lever (comment, page, domain)", "NOT TESTABLE")
for r in drafted_lever:
    full = r["recommendation_id"]
    dr = (ev[full] or {}).get("draft")
    rid = full[:8]
    row("E-51", isinstance(dr, dict) and set(dr) == {"status", "reason", "prompt"}, f"{rid} {r['lever']}: evidence.draft {dr}", full)
    dr = dr if isinstance(dr, dict) else {}
    row("E-51", dr.get("status") in ("drafted", "template") and dr.get("reason") in DRAFT_REASONS, f"{rid}: status and reason in the contract", full)
    row("E-51", (dr.get("status") == "drafted") == (dr.get("reason") == "drafted"), f"{rid}: drafted iff reason drafted", full)
    kind = (r.get("target_ref") or "").partition(":")[0]
    row("E-51", dr.get("reason") != "no_llm_endpoint" and ((dr.get("reason") == "not_drafted_lever") == (kind not in BRIEF_KINDS)),
        f"{rid}: {dr.get('reason')} on a {kind} target (llm_endpoint set; not_drafted_lever only for a target outside "
        f"draft_brief.target_kind)", full)
    attempted = dr.get("reason") in ("drafted", "drafter_error", "drafter_timeout", "drafter_refused", "gate_refused")
    row("E-51", (re.fullmatch(r"draft_text@\d+", str(dr.get("prompt"))) is not None) == attempted, f"{rid}: prompt {dr.get('prompt')}", full)
for r in recs:
    if r["lever"] not in DRAFTED_LEVERS:
        dr = (ev[r["recommendation_id"]] or {}).get("draft")
        row("E-51 others", dr is None or (dr.get("status") == "template" and dr.get("reason") == "not_drafted_lever"),
            f"{r['recommendation_id'][:8]} {r['lever']}: never drafted ({dr})")
# --- E-52: one draft trace per attempt, as mlflow_conventions 1.6 says -----------------------------------------------
dts = load("mlflow/draft_traces_full.json")
kinds = load("mlflow/traces_kinds.json")
row("E-52", kinds.get("both") == 0 and kinds.get("neither") == 0, f"trace kinds {kinds}")
mrun = load("mlflow/run.json")
attempted = {r["recommendation_id"]: r for r in drafted_lever if (ev[r["recommendation_id"]].get("draft") or {}).get("prompt")}
by_rec = collections.Counter(t["tags"].get("g1e.recommendation_id") for t in dts)
row("E-52", set(by_rec) == set(attempted) and all(n == 1 for n in by_rec.values()),
    f"{len(dts)} draft traces for {len(attempted)} attempts, one each")
for t in dts:
    rid = t["tags"].get("g1e.recommendation_id")
    r = attempted.get(rid) or {}
    dr = (ev.get(rid) or {}).get("draft") or {}
    tg = t["tags"]
    want = {"g1e.run_id": run_id, "g1e.scope": (run.get("scope") or "").replace("-", "_"), "g1e.recommendation_id": rid,
            "g1e.lever": r.get("lever"), "g1e.draft_status": dr.get("status"), "g1e.draft_reason": dr.get("reason"),
            "g1e.prompt": dr.get("prompt"), "g1e.grader_model": cfg.get("llm_endpoint")}
    row("E-52 tags", all(tg.get(k) == v for k, v in want.items()) and cfg.get("llm_endpoint"),
        f"{str(rid)[:8]}: " + ", ".join(k for k, v in want.items() if tg.get(k) != v) or "tags as the row", rid)
    row("E-52 tags", t["metadata"].get("mlflow.sourceRun") == mrun.get("run_id"), f"{str(rid)[:8]}: mlflow.sourceRun is the run", rid)
    sp = {s["name"]: s for s in t["spans"]}
    root = sp.get("recommend.draft") or {}
    row("E-52 spans", set(sp) == {"recommend.draft", "draft_text", "gate"} and root.get("type") == "CHAIN"
        and root.get("parent") in (None, "None"), f"{str(rid)[:8]}: spans {sorted(sp)}", rid)
    row("E-52 spans", root.get("inputs") == {"lever": r.get("lever"), "action": r.get("action"), "target_ref": r.get("target_ref")}
        and root.get("outputs") == {"status": dr.get("status"), "reason": dr.get("reason")}, f"{str(rid)[:8]}: root in/out", rid)
    dt, gt = sp.get("draft_text") or {}, sp.get("gate") or {}
    row("E-52 spans", dt.get("type") == "CHAT_MODEL" and dt.get("parent") == root.get("id")
        and gt.get("type") == "GUARDRAIL" and gt.get("parent") == root.get("id"), f"{str(rid)[:8]}: children's types and parent", rid)
    brief = dt.get("inputs") if isinstance(dt.get("inputs"), dict) else {}
    brief = brief.get("brief", brief) if set(brief) == {"brief"} else brief
    row("E-52 brief", set(brief) == BRIEF_FIELDS, f"{str(rid)[:8]}: the brief's fields are the contract's ({sorted(set(brief) ^ BRIEF_FIELDS)})", rid)
    out = dt.get("outputs")
    if dr.get("status") == "drafted":
        row("E-52 out", isinstance(out, dict) and set(out) == {"text"} and isinstance(out["text"], str)
            and out["text"].strip() and out["text"].strip() in (r.get("proposed_content") or ""), f"{str(rid)[:8]}: the shipped text, in proposed_content", rid)
    elif dr.get("reason") in ("gate_refused", "drafter_refused"):
        row("E-52 out", out == {"rejected": True, "reason": dr.get("reason")}, f"{str(rid)[:8]}: rejected, no text ({out})", rid)
    else:
        row("E-52 out", isinstance(out, dict) and set(out) == {"error"}, f"{str(rid)[:8]}: a failed call records its class only", rid)
    go = gt.get("outputs")
    row("E-52 gate", gt.get("inputs") is not None and set(gt.get("inputs") or {}) == {"text_length"}
        and isinstance(go, dict) and set(go) == {"passed", "reason"}
        and ((go.get("passed") is True and go.get("reason") is None) or (go.get("passed") is False and go.get("reason") in GATE_REASONS)),
        f"{str(rid)[:8]}: gate {go}", rid)
    row("E-52 gate", (dr.get("status") != "drafted") or (isinstance(go, dict) and go.get("passed") is True), f"{str(rid)[:8]}: a shipped draft passed the gate", rid)
# --- E-53: qa's partial corpus oracle on every shipped text and every draft span -------------------------------------
corpus = []
for q in questions:
    corpus.append(("question text", q["question"]))
    exp = json.loads(q.get("expectations_json") or "{}") or {}
    if isinstance(exp.get("reference_sql"), str) and exp["reference_sql"].strip():
        corpus.append(("reference SQL", exp["reference_sql"]))
    for f in exp.get("expected_facts") or []:
        for n in re.findall(r"\d[\d,.]{2,}\d", json.dumps(f)):
            corpus.append(("fact number", n))
fold = lambda s: re.sub(r"\s+", " ", str(s)).strip().casefold()  # noqa: E731
shipped = [(r["recommendation_id"], r.get("proposed_content") or "") for r in drafted_lever]
spans_text = [(t["tags"].get("g1e.recommendation_id", ""), json.dumps([s.get("outputs") for s in t["spans"]])) for t in dts]
for rid, body in shipped + spans_text:
    hits = sorted({kind for kind, v in corpus if v and fold(v) in fold(body)})
    row("E-53", not hits, f"{rid[:8]}: no {', '.join(hits) or 'question text, reference SQL or fact number'}", rid)
row("E-53", True, f"(reported) qa's corpus: {collections.Counter(k for k, _ in corpus)}")
# --- E-54: nothing applied -------------------------------------------------------------------------------
hz = load("qa_reads/audit_horizon.json")
if utc(hz.get("pages")) is None or utc(hz["pages"]) < utc(hz["job_end"]):
    blocked("E-54", f"the pages audit hasn't reached the job's end (horizon {hz.get('pages')})")
# The human's ruling F: E-54 covers assets outside the engine's own schema, so prepare's ADD COLUMNS on the
# engine's tables isn't a violation. Only a row the read flagged in_engine_schema is excused; the Statement Execution
# API returns it as the string "true", and a row with no flag (an older read) counts.
_ours = lambda s: s.get("in_engine_schema") in (True, "true")  # noqa: E731
applied = load("qa_reads/applied_statements.json")
row("E-54", [s for s in applied if not _ours(s)] == [],
    "no COMMENT ON, ALTER TABLE/VIEW or SET TAGS on an asset outside the engine's schema by either SP in the job")
row("E-54", True, f"(reported) {sum(map(_ours, applied))} statement(s) on the engine's own tables, out of E-54's scope")
row("E-54", load("qa_reads/applied_pages.json") == [], "no Page created, updated, linked or deleted by either SP in the job")
# --- E-55 (E-75's rule, the lead's ruling of eec24573): the live drafter answered ----------------------------------
# PASS: an attempt the drafter answered (drafted, gate_refused or drafter_refused) whose own E-51..E-53 checks pass,
# with its one trace, counted in grader_calls.draft. FAIL: attempts, but every one drafter_error / drafter_timeout.
# NOT TESTABLE: no attempt at all.
ANSWERED = ("drafted", "gate_refused", "drafter_refused")
n_drafted = sum(1 for r in drafted_lever if (ev[r["recommendation_id"]].get("draft") or {}).get("status") == "drafted")
reasons = collections.Counter((ev[r["recommendation_id"]].get("draft") or {}).get("reason") for r in drafted_lever)
briefable = [r for r in drafted_lever if (r.get("target_ref") or "").partition(":")[0] in BRIEF_KINDS]
answered = [rid for rid in attempted if (ev[rid].get("draft") or {}).get("reason") in ANSWERED]
proved = [rid for rid in answered if rid not in bad_rec and by_rec.get(rid) == 1]
if drafted_lever and not briefable:
    blocked("E-55", "no drafted-lever recommendation has a target the brief can take: no draft was attempted", "NOT TESTABLE")
elif drafted_lever and not attempted:
    blocked("E-55", f"no draft was attempted; reasons {dict(reasons)}", "NOT TESTABLE")
row("E-55", True, f"(reported) {n_drafted} of {len(drafted_lever)} drafted-lever recommendations shipped a draft; {dict(reasons)}")
if attempted:
    row("E-55", answered, f"{len(answered)} of {len(attempted)} attempts answered ({', '.join(ANSWERED)}); "
        f"the rest drafter_error / drafter_timeout")
    row("E-55", proved, f"{len(proved)} answered attempt(s) with one trace and no failed E-51..E-53 check of their own")
row("E-55", gc.get("draft", 0) >= len(attempted) and gc.get("draft", 0) <= 2 * len(attempted),
    f"grader_calls.draft {gc.get('draft', 0)} within [{len(attempted)}, {2 * len(attempted)}] for {len(attempted)} attempts")

# ============================== F-048: the kinds R6 reached =========================================================
reached = collections.Counter((r.get("target_ref") or "<null>").partition(":")[0] for r in recs)
row("E-44 kinds", True, f"(reported) target kinds {dict(reached)}; unreached of table, column, metric_view, page, agent, "
    f"domain: {sorted({'table', 'column', 'metric_view', 'page', 'agent', 'domain'} - set(reached))}")

# ============================== F-055: the Report tab on dev ========================================================
tab = load("browser/report_tab.json", None)
if tab is None:
    blocked("E-60", "no browser capture")
else:
    first = next((ln[2:].strip() for ln in (text or "").splitlines() if ln.startswith("# ")), None)
    shown = tab.get("shown_text") or ""
    row("E-60 text", tab.get("state") == "ready" and tab.get("body_tag") not in (None, "PRE") and first and tab.get("h1") == first,
        f"rendered, not a <pre> ({tab.get('body_tag')}): its heading is the volume file's ({str(tab.get('h1'))[:40]!r})")
    stray = sorted(set(tab.get("tags") or ["?"]) - MARKDOWN_TAGS)
    row("E-60 text", tab.get("tags") is not None and not stray and "**" not in shown
        and not any(ln.startswith("# ") for ln in shown.splitlines()), f"no raw HTML and no Markdown markers shown (stray tags {stray})")
    row("E-60 text", (tab.get("lead_title") or "").startswith("Genie One in ") and tab.get("lead_headline") and tab.get("print_root"),
        f"the lead first, inside the print view: {str(tab.get('lead_title'))[:60]!r}")
    dl = tab.get("download_text") or ""
    row("E-60 text", text and dl.startswith("# Genie One in ") and dl.endswith("\n" + text) and (tab.get("download_name") or "").endswith(".md"),
        "Download .md: the lead, then the volume file's bytes")
    row("E-60 text", tab.get("copy_text") is not None and tab.get("copy_text") == tab.get("download_text"), "Copy: the same string as Download")
    listed = load("api/runs_list.json", None)  # listRuns: an array of RunSummary
    listed = listed if isinstance(listed, list) else []
    me = next((x for x in listed if x["run_id"] == run_id), None)
    prev = sorted([x for x in listed if me and x["run_id"] != run_id and utc(x.get("started_at")) and utc(x["started_at"]) < utc(me["started_at"])
                   and x.get("question_set_name") and x.get("question_set_name") == me.get("question_set_name")  # 201b1a08
                   and x.get("status") in ("succeeded", "partial")],
                  key=lambda x: utc(x["started_at"]), reverse=True)
    row("E-60 compare", me is not None and len(listed) < 100, f"R6 in the list of {len(listed)} (under the 100 page)")
    if prev:
        row("E-60 compare", tab.get("compare_present") and not tab.get("compare_disabled"), "Compare enabled: an earlier run qualifies")
        row("E-60 compare", tab.get("compare_with") == prev[0]["run_id"], f"compared with qa's previous run ({str(tab.get('compare_with'))[:8]})")
        cmp_ = load("api/compare.json", None) or {}
        moved = sorted(m["id"] for m in cmp_.get("measures", []) if m.get("delta_pts") not in (None, 0))
        flipped = sorted(q["question_id"] for q in cmp_.get("questions", [])
                         if q.get("change") in ("flipped_to_pass", "flipped_to_fail"))
        by_text = {q.get("question"): q["question_id"] for q in cmp_.get("questions", [])}  # the view lists question text
        shown_q = sorted(by_text.get(t, f"<unknown text {i}>") for i, t in enumerate(tab.get("shown_question_texts") or []))
        row("E-60 compare", sorted(tab.get("shown_measures") or []) == moved and shown_q == flipped,
            f"shows only moved measures {moved} and flipped questions {flipped}")
    else:
        row("E-60 compare", tab.get("compare_disabled") and tab.get("compare_title") == NO_EARLIER, "Compare disabled with the tooltip")
r5 = load("browser/r5_tab.json", None)
r5_api = load("api/r5_report.json", None)
if r5 is None or r5_api is None:
    blocked("E-61", "no capture of a finished run with no report")
else:
    row("E-61", r5_api.get("report") is None and r5_api.get("report_ref") is None and r5_api.get("status") == "succeeded", "R5: no report, succeeded")
    row("E-61", r5.get("state") == "no_report" and r5.get("text") == NO_REPORT and not r5.get("download") and not r5.get("copy"), "R5's tab: no report written")
# E-63 (architect's ruling 201b1a08, AC-26.4 as amended): before grading finishes the Report tab is disabled with
# "Results appear when grading finishes" (the live capture during grade); the publish window's text is the jsdom test's,
# or a live capture's if one lands in publish.
running = load("browser/running_tab.json", None)
log = d / "browser/running_tab_prepare.out"  # the grade-time capture's stdout: the CLI's click-timeout trace of the tab
disabled = bool(log.exists() and re.search(r'<button disabled role="tab"[^>]*title="Results appear when grading finishes"[^>]*>Report<',
                                            log.read_text()))
if running is not None and running.get("text") is not None:
    row("E-63", running.get("text") == RUNNING and not running.get("compare_present"), "publish: the report is written when the run finishes")
elif not disabled:
    blocked("E-63", "no capture of the disabled Report tab before grading finished", "NOT TESTABLE")
if disabled:
    row("E-63", True, "before grading finished: the Report tab disabled, titled \"Results appear when grading finishes\" (live)")

# ============================== verdicts ============================================================================
names = list(dict.fromkeys([*rows, *state]))
fails = 0
for name in names:
    checks_ = rows.get(name, [])
    head = name.split(" ")[0]
    if any(not ok for ok, _ in checks_):
        verdict, fails = "FAIL", fails + 1
    elif name in state or (head in state and not checks_):
        verdict = state.get(name) or state[head]
    else:
        verdict = "PASS"
    print(f"{verdict.split(':')[0]} {name}: {sum(ok for ok, _ in checks_)}/{len(checks_)}" + (f"  ({verdict})" if ":" in verdict else ""))
    for ok, detail in checks_:
        print(f"   {'ok ' if ok else 'BAD'}  {detail}")
sys.exit(1 if fails else 3 if any(n in state for n in names) else 0)
