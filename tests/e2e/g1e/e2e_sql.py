"""qa's slice-004 SQL and HTTP e2e rows on the dev app: E-04 (SQL and HTTP parts), E-05..E-09, E-12.

Rows are fetched with plain SELECTs, and the rules are applied here in Python, two-valued: a NULL
or an absent key is its own branch, never a silent drop (databricks-dbsql-notes). `selftest` runs
every checker over correct synthetic rows and one planted violation per way each rule can break.
Every planted violation must be flagged, and no correct row may be.

Inputs (environment; from deploy.md and qa's runs, never committed):
  G1E_CATALOG, G1E_SCHEMA (default genie_one_eval), G1E_WAREHOUSE_ID,
  G1E_R1, G1E_R2, G1E_R3, G1E_DEV_BASE_URL (the 127.0.0.1 token proxy; E-04 HTTP, E-12)
SQL goes through `databricks api post /api/2.0/sql/statements --profile <dev-profile>`. A result that
is truncated or in more than one chunk is an error, never a partial check.

Run from the repo root with the repo's venv (the engine on PYTHONPATH for e12), e.g.
  PYTHONPATH=packages/genie-one-eval/src .venv/bin/python tests/e2e/g1e/e2e_sql.py e08
First run in slice 004's qa-03 (`.harness/sprints/004/qa/evidence/e2e-dev.md`); later slices rerun it.

Usage: python e2e_sql.py selftest
       python e2e_sql.py e04|e05|e07|e08|e09|e12
       python e2e_sql.py snapshot <file>         (E-06: R1's observations now)
       python e2e_sql.py e06 <before> <after>
Each row prints PASS or FAIL lines and exits 1 on any FAIL.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

PROFILE = "<dev-profile>"
REPO = Path(__file__).resolve().parents[3]  # tests/e2e/g1e/e2e_sql.py -> the repo root
# The eval_sp identity and its Genie Agents row are removed, so no hand-off reason names a removed grant.
HANDOFF_REASONS = {"handoff_unread", "handoff_result_incomplete", "handoff_ambiguous"}
NOT_COMPLETED = {"failed", "incomplete"}


# --- I/O ------------------------------------------------------------------------------------------


def _env(name, default=None):
    v = os.environ.get(name, default)
    if not v:
        sys.exit(f"{name} is unset")
    return v


def _table(name):
    return f"`{_env('G1E_CATALOG')}`.`{os.environ.get('G1E_SCHEMA') or 'genie_one_eval'}`.`{name}`"


def _cli(args, body=None):
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as f:
        json.dump(body or {}, f)
    cmd = ["databricks", "api", *args, "--profile", PROFILE] + (["--json", "@" + f.name] if body is not None else [])
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=180)
    os.unlink(f.name)
    if p.returncode != 0:
        sys.exit(f"databricks api {args[0]} failed: {p.stderr.strip()[:300]}")
    return json.loads(p.stdout)


def sql(statement, **params):
    """Rows as dicts. Fails closed on truncation or more than one chunk."""
    body = {"warehouse_id": _env("G1E_WAREHOUSE_ID"), "statement": statement, "wait_timeout": "50s",
            "disposition": "INLINE", "format": "JSON_ARRAY",
            "parameters": [{"name": k, "value": str(v), "type": "STRING"} for k, v in params.items()]}
    r = _cli(["post", "/api/2.0/sql/statements"], body)
    for _ in range(60):
        state = r.get("status", {}).get("state")
        if state not in ("PENDING", "RUNNING"):
            break
        time.sleep(5)
        r = _cli(["get", f"/api/2.0/sql/statements/{r['statement_id']}"])
    if r.get("status", {}).get("state") != "SUCCEEDED":
        sys.exit(f"statement not SUCCEEDED: {r.get('status')}")
    m = r["manifest"]
    if m.get("truncated") or (m.get("total_chunk_count") or 1) > 1:
        sys.exit("result truncated or chunked: refusing a partial check")
    cols = [c["name"] for c in m["schema"]["columns"]]
    rows = (r.get("result") or {}).get("data_array") or []
    if len(rows) != (m.get("total_row_count") or 0):
        sys.exit("row count differs from the rows returned: refusing a partial check")
    return [dict(zip(cols, row)) for row in rows]


def http(path, **query):
    from urllib.parse import urlencode
    url = _env("G1E_DEV_BASE_URL").rstrip("/") + "/api/genie-one-eval" + path + ("?" + urlencode(query) if query else "")
    try:
        with urllib.request.urlopen(url, timeout=60) as resp:
            return resp.status, json.loads(resp.read() or b"null")
    except urllib.error.HTTPError as exc:
        return exc.code, None


def _obs_rows(*run_ids):
    marks = ", ".join(f":r{i}" for i in range(len(run_ids)))
    rows = sql(f"SELECT run_id, question_id, `repeat`, status, observation FROM {_table('observations')} "
               f"WHERE run_id IN ({marks})", **{f"r{i}": r for i, r in enumerate(run_ids)})
    return [{**r, "repeat": int(r["repeat"]), "observation": json.loads(r["observation"])} for r in rows]


def _score_rows(*run_ids):
    marks = ", ".join(f":r{i}" for i in range(len(run_ids)))
    rows = sql(f"SELECT run_id, question_id, `repeat`, check_id, outcome, reason, grader_kind, evidence_json "
               f"FROM {_table('scores')} WHERE run_id IN ({marks})", **{f"r{i}": r for i, r in enumerate(run_ids)})
    for r in rows:
        r["repeat"] = int(r["repeat"])
        r["evidence"] = json.loads(r["evidence_json"]) if r.get("evidence_json") else None
    return rows


# --- rules (pure; each returns a list of failure strings) ----------------------------------------


def rule_e04_kinds(question_rows, expected_kind):
    if not question_rows:
        return ["no questions rows for the run"]
    return [f"{q['question_id']}: kind {q.get('kind')!r}, expected {expected_kind!r}"
            for q in question_rows if q.get("kind") is None or q.get("kind") != expected_kind]


def _cites_agent(o):
    return any((c or {}).get("kind") == "agent" for c in (o.get("citations") or []))


def rule_e05_handoffs(obs_rows, score_rows):
    """Agent-citing repeats: a known hand-off has an ID and SQL with a statement_id (or no SQL); a
    hand-off query item exists exactly when it has SQL; rows_match never fails while the hand-off is
    unread, ambiguous or forbidden, or its SQL has no result, and abstains with a hand-off reason."""
    out = []
    rm = {(s["run_id"], s["question_id"], s["repeat"]): s for s in score_rows if s["check_id"] == "rows_match"}
    for r in obs_rows:
        o, key = r["observation"], (r["run_id"], r["question_id"], r["repeat"])
        if not _cites_agent(o):
            continue
        h = o.get("handoff")
        items = [i for i in (o.get("query_items") or []) if (i or {}).get("source") == "handoff"]
        has_result = any((x or {}).get("item_id") == "handoff-1" for x in (o.get("result") or []))
        known = h is not None and h.get("status") == "matched" and bool(h.get("message_id"))
        if known and h.get("sql") and not h.get("statement_id"):
            out.append(f"{key}: matched hand-off with SQL but no statement_id")
        if bool(items) != bool(h and h.get("sql")):
            out.append(f"{key}: hand-off query item present={bool(items)} but hand-off SQL present={bool(h and h.get('sql'))}")
        uncertain = not known or (bool(h.get("sql")) and not has_result)
        s = rm.get(key)
        if s is None:
            if r["status"] != "error":
                out.append(f"{key}: no rows_match row")
            continue
        if uncertain and s["outcome"] == "fail":
            out.append(f"{key}: rows_match fail while the hand-off is not known complete")
        if uncertain and s["outcome"] == "not_evaluable" and s.get("reason") not in HANDOFF_REASONS:
            out.append(f"{key}: not_evaluable {s.get('reason')!r}, expected a hand-off reason")
    return out


def rule_e06_deferred_fill(before, after):
    """First join_status pending (or not_evaluable with the usage reason); after the repaired grade
    joined with audit_turn. Nothing but gateway changes, except a hand-off that was unread or had no
    result before (the allow-list retries it on every grade): then handoff, query_items, result and
    path_reasons may change. Each such change is listed, not failed."""
    out, notes = [], []
    b = {(r["question_id"], r["repeat"]): r["observation"] for r in before}
    a = {(r["question_id"], r["repeat"]): r["observation"] for r in after}
    if set(b) != set(a):
        out.append(f"observation keys differ: {sorted(set(b) ^ set(a))}")
    for k in sorted(set(b) & set(a)):
        ob, oa = b[k], a[k]
        gb, ga = ob.get("gateway") or {}, oa.get("gateway") or {}
        if gb.get("join_status") not in ("pending", "not_evaluable", "joined"):
            out.append(f"{k}: first join_status {gb.get('join_status')!r}")
        if gb.get("join_status") == "not_evaluable" and not str(gb.get("reason") or "").startswith("no_access:"):
            out.append(f"{k}: not_evaluable join with reason {gb.get('reason')!r}")
        if gb.get("join_status") == "pending":
            if ga.get("join_status") != "joined" or not ga.get("audit_turn"):
                out.append(f"{k}: after repair join_status {ga.get('join_status')!r}, audit_turn set={bool(ga.get('audit_turn'))}")
        retry = {"handoff", "query_items", "result", "path_reasons"}
        hb = ob.get("handoff")
        was_uncertain = _cites_agent(ob) and (hb is None or not hb.get("message_id") or
                                              (hb.get("sql") and not any((x or {}).get("item_id") == "handoff-1"
                                                                         for x in (ob.get("result") or []))))
        for field in sorted(set(ob) | set(oa)):
            if field == "gateway" or json.dumps(ob.get(field), sort_keys=True) == json.dumps(oa.get(field), sort_keys=True):
                continue
            if field in retry and was_uncertain:
                notes.append(f"{k}: {field} changed (a hand-off retried)")
            else:
                out.append(f"{k}: {field} changed on the re-grade")
    return out, notes


def rule_e07_timeouts(obs_rows):
    return [f"{(r['run_id'], r['question_id'], r['repeat'])}: timeout (check the job log for its cancel)"
            for r in obs_rows if ((r["observation"].get("error") or {}).get("code")) == "timeout"]


def rule_e08_scores(score_rows, obs_rows, first_run_ids):
    out = []
    by = {(s["run_id"], s["question_id"], s["repeat"], s["check_id"]): s for s in score_rows}
    status = {(r["run_id"], r["question_id"], r["repeat"]): r["status"] for r in obs_rows}
    for s in score_rows:
        k = (s["run_id"], s["question_id"], s["repeat"])
        if s["check_id"] == "reference_wrong" and s["repeat"] > 0:
            rmatch = by.get((*k, "rows_match"))
            if rmatch is None:
                out.append(f"{k}: reference_wrong with no rows_match row")
            elif rmatch["outcome"] == "fail":
                if (s["outcome"], s.get("reason")) != ("not_evaluable", "no_llm_endpoint"):
                    out.append(f"{k}: reference_wrong {s['outcome']}/{s.get('reason')} on a failed row check; "
                               "expected not_evaluable/no_llm_endpoint (F-044 not applied)")
            elif s["outcome"] != "not_evaluable":
                out.append(f"{k}: reference_wrong {s['outcome']} where rows_match is {rmatch['outcome']}")
        if s["check_id"] == "definition_agreement":
            want = "repeat_error" if status.get(k) == "error" else "quick_verdict_m3"
            if (s["outcome"], s.get("reason")) != ("not_evaluable", want) and s["repeat"] > 0:
                out.append(f"{k}: definition_agreement {s['outcome']}/{s.get('reason')}, expected not_evaluable/{want}")
        if s["check_id"] == "freshness" and s["repeat"] > 0:
            if s["run_id"] in first_run_ids and s["outcome"] == "pass":
                out.append(f"{k}: freshness pass with no earlier run (no_baseline expected unless stale)")
            ev = s.get("evidence") or {}
            unknown_page = any((a or {}).get("kind") == "page" and (a or {}).get("updated_at") is None
                               for a in (ev.get("assets") or []) + (ev.get("expected") or []))
            if unknown_page and s["outcome"] == "pass":
                out.append(f"{k}: freshness pass with a Page of unknown time")
        if s["check_id"] == "consistency" and s["repeat"] == 0:
            reps = sorted(st for (rid, qid, rep), st in status.items()
                          if rid == s["run_id"] and qid == s["question_id"] and rep > 0)
            if any(st in NOT_COMPLETED for st in reps) and s["outcome"] == "pass":
                out.append(f"{k}: consistency pass with a failed or incomplete repeat")
            hv = (s.get("evidence") or {}).get("headline_values")
            if s["outcome"] == "pass" and (not isinstance(hv, dict) or not hv or any(not v for v in hv.values())):
                out.append(f"{k}: consistency pass with a repeat that has no headline value")
    return out


def rule_e09_snapshot(run_rows):
    """(failures, blocked run ids). A run with an experiment folder has the manifest and hash, or records the
    MLflow failure as `config_json.mlflow_errors` `prepare.<step>: <class>` (pipeline.py
    `_snapshot_with_mlflow`). A run with no experiment folder takes the path, where the snapshot step
    doesn't run (pipeline.py `_prepare`): blocked by F-044, never a pass or a fail (corrected 2026-11-01)."""
    out, hashes, blocked = [], {}, []
    for r in run_rows:
        cfg = json.loads(r["config_json"]) if r.get("config_json") else None
        if not isinstance(cfg, dict):
            out.append(f"{r['run_id']}: config_json missing or not an object")
            continue
        if cfg.get("context_manifest") is not None and cfg.get("context_hash"):
            hashes[r["run_id"]] = cfg["context_hash"]
        elif not cfg.get("experiment_folder"):
            blocked.append(r["run_id"])
        elif not any(isinstance(e, str) and e.startswith("prepare.") for e in cfg.get("mlflow_errors") or []):
            out.append(f"{r['run_id']}: an experiment folder, but neither a context manifest nor a recorded MLflow error")
    if len(hashes) == 2 and len(set(hashes.values())) != 1:
        out.append(f"R1 and R2 context_hash differ on unchanged assets: {hashes}")
    return out, blocked


def rule_e12_parity(api_measures, engine_measures, oracle_measures):
    out = []
    keys = ("status", "value", "evaluable", "total", "failed_question_ids")
    for mid in oracle_measures:
        o = {k: oracle_measures[mid][k] for k in keys}
        for name, side in (("api", api_measures), ("engine", engine_measures)):
            got = {k: (side.get(mid) or {}).get(k) for k in keys}
            if got != o:
                out.append(f"{mid}: {name} {got} != oracle {o}")
    return out


# --- rows -----------------------------------------------------------------------------------------


def _report(name, failures, notes=()):
    for n in notes:
        print(f"{name} NOTE {n}")
    for f in failures:
        print(f"{name} FAIL {f}")
    print(f"{name} {'PASS' if not failures else 'FAIL'} ({len(failures)} failures)")
    return 1 if failures else 0


def e04():
    r1, r3 = _env("G1E_R1"), _env("G1E_R3")
    want = {"R1": (r1, "target"), "R3": (r3, "must_never_break")}
    if os.environ.get("G1E_R2"):
        want["R2"] = (_env("G1E_R2"), "target")
    q = lambda rid: sql(f"SELECT question_id, kind FROM {_table('questions')} WHERE run_id = :rid", rid=rid)
    fails = [f"{name} {x}" for name, (rid, kind) in want.items() for x in rule_e04_kinds(q(rid), kind)]
    status, runs = http("/runs", limit=10)
    if status != 200 or not isinstance(runs, list):  # listRuns is an array of RunSummary (openapi 1.7)
        fails.append(f"GET /runs?limit=10: {status}, {type(runs).__name__} (expected 200 and an array)")
        runs = []
    kinds = {r["run_id"]: r.get("set_kind") for r in runs}
    for name, (rid, kind) in want.items():
        if rid not in kinds:
            fails.append(f"GET /runs: {name} not listed")
        elif kinds[rid] != kind:
            fails.append(f"GET /runs: {name} set_kind {kinds[rid]!r}, expected {kind!r}")
        # getRun's RunDetail.run is the same RunSummary (AC-WI-M2-04.4 names "the run summary")
        status, detail = http(f"/runs/{rid}")
        got = ((detail or {}).get("run") or {}).get("set_kind") if status == 200 and isinstance(detail, dict) else None
        if status != 200 or got != kind:
            fails.append(f"GET /runs/{name}: {status}, run.set_kind {got!r}, expected {kind!r}")
    status, _ = http(f"/runs/{r3}/compare", **{"with": r1})
    if status != 409:
        fails.append(f"GET /runs/R3/compare?with=R1: {status}, expected 409")
    return _report("E-04", fails)


def e05():
    r1, r2 = _env("G1E_R1"), _env("G1E_R2")
    obs, scores = _obs_rows(r1, r2), _score_rows(r1, r2)
    n = sum(_cites_agent(r["observation"]) for r in obs)
    notes = [f"{n} of {len(obs)} repeats cite a Genie Agent" + ("; not exercised on dev" if n == 0 else "")]
    return _report("E-05", rule_e05_handoffs(obs, scores), notes)


def snapshot(path):
    rows = _obs_rows(_env("G1E_R1"))
    Path(path).write_text(json.dumps({"taken_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "rows": rows}))
    print(f"E-06 snapshot: {len(rows)} observations to {path}")
    return 0


def e06(before, after):
    b, a = json.loads(Path(before).read_text())["rows"], json.loads(Path(after).read_text())["rows"]
    fails, notes = rule_e06_deferred_fill(b, a)
    return _report("E-06", fails, notes)


def e07():
    timeouts = rule_e07_timeouts(_obs_rows(_env("G1E_R1"), _env("G1E_R2")))
    for t in timeouts:
        print(f"E-07 CHECK {t}")
    print(f"E-07 RECORDED ({len(timeouts)} timeouts; each needs a logged cancel in the job run's log)")
    return 0


def e08():
    r1, r2 = _env("G1E_R1"), _env("G1E_R2")
    first = [r1] if not sql(f"SELECT run_id FROM {_table('runs')} WHERE question_set_ref = "
                            f"(SELECT question_set_ref FROM {_table('runs')} WHERE run_id = :r1) "
                            f"AND started_at < (SELECT started_at FROM {_table('runs')} WHERE run_id = :r1) "
                            f"AND run_id <> :r1", r1=r1) else []
    return _report("E-08", rule_e08_scores(_score_rows(r1, r2), _obs_rows(r1, r2), first),
                   [f"R1 is {'the first run of its set' if first else 'not the first run of its set'}"])


def e09():
    rows = sql(f"SELECT run_id, config_json FROM {_table('runs')} WHERE run_id IN (:r1, :r2)",
               r1=_env("G1E_R1"), r2=_env("G1E_R2"))
    if len(rows) != 2:
        return _report("E-09", ["R1 or R2 has no runs row"])
    failures, blocked = rule_e09_snapshot(rows)
    if failures or not blocked:
        return _report("E-09", failures)
    for rid in blocked:
        print(f"E-09 BLOCKED {rid}: no experiment folder (F-044 not applied), so the snapshot step doesn't run")
    print("E-09 BLOCKED (F-044)" if len(blocked) == len(rows) else "E-09 PARTLY BLOCKED (F-044), the rest PASS")
    return 0


def e12():
    sys.path.insert(0, str(REPO / "tests"))
    from contract.g1e.test_wi_m2_13_scorecard_parity import oracle
    from genie_one_eval.report.scorecard import compute_measures

    r1 = _env("G1E_R1")
    scores = [{k: v for k, v in s.items() if k != "evidence"} for s in _score_rows(r1)]
    qids = [q["question_id"] for q in sql(f"SELECT question_id FROM {_table('questions')} WHERE run_id = :r", r=r1)]
    diags = sql(f"SELECT * FROM {_table('diagnoses')} WHERE run_id = :r", r=r1)
    recs = sql(f"SELECT * FROM {_table('recommendations')} WHERE run_id = :r", r=r1)
    status, card = http(f"/runs/{r1}/scorecard")
    if status != 200:
        return _report("E-12", [f"GET scorecard {status}"])
    api = {m["id"]: m for m in card["measures"]}
    # CD2f/CD2g: each question's answer check and the run's Correctness judge trust, as the store holds them.
    from genie_one_eval.rules.answer import checks_of, judge_trusted

    question_rows = sql(f"SELECT question_id, expectations_json FROM {_table('questions')} WHERE run_id = :r", r=r1)
    calibration = next(iter(sql(f"SELECT judge, status, pairs, kappa FROM {_table('calibrations')} "
                                f"WHERE run_id = :r AND judge = 'correctness'", r=r1)), None)
    engine = {m["id"]: m for m in compute_measures(scores, recs, question_ids=qids, diagnoses=diags,
                                                   answer_checks=checks_of(question_rows),
                                                   judge_trusted=judge_trusted(calibration))}
    doc = {"cases": qids, "scores": [(s["question_id"], s["repeat"], s["check_id"], s["outcome"], s["reason"],
                                      s["grader_kind"]) for s in scores],
           "diagnoses": diags,
           "recommendations": [{"confidence": r["confidence"],
                                "question_ids": json.loads(r["expected_effect_json"]).get("question_ids", [])}
                               for r in recs]}
    return _report("E-12", rule_e12_parity(api, engine, oracle(doc)["measures"]))


# --- selftest -------------------------------------------------------------------------------------


def selftest():
    bad = 0

    def expect(name, failures, flagged):
        nonlocal bad
        ok = bool(failures) == flagged
        bad += not ok
        print(f"selftest {'ok ' if ok else 'BAD'} {name}: {'flagged' if failures else 'clean'}")

    expect("e04 all target", rule_e04_kinds([{"question_id": "q1", "kind": "target"}], "target"), False)
    expect("e04 one null kind", rule_e04_kinds([{"question_id": "q1", "kind": "target"}, {"question_id": "q2", "kind": None}], "target"), True)
    expect("e04 one other kind", rule_e04_kinds([{"question_id": "q1", "kind": "must_never_break"}], "target"), True)
    expect("e04 no rows", rule_e04_kinds([], "target"), True)

    agent = [{"kind": "agent", "ref": "a1"}]
    def o(**kw):
        return {"citations": agent, "query_items": [], "result": [], "path_reasons": None, "handoff": None, **kw}
    def row(obs, status="completed"):
        return {"run_id": "r", "question_id": "q", "repeat": 1, "status": status, "observation": obs}
    def rm(outcome, reason=None):
        return [{"run_id": "r", "question_id": "q", "repeat": 1, "check_id": "rows_match", "outcome": outcome, "reason": reason}]
    known = {"status": "matched", "message_id": "m1", "agent_conversation_id": "c", "sql": "SELECT 1", "statement_id": "s"}
    complete = o(handoff=known, query_items=[{"item_id": "handoff-1", "source": "handoff"}], result=[{"item_id": "handoff-1"}])
    expect("e05 complete hand-off, fail", rule_e05_handoffs([row(complete)], rm("fail", "rows_differ")), False)
    expect("e05 unread, handoff_unread", rule_e05_handoffs([row(o())], rm("not_evaluable", "handoff_unread")), False)
    expect("e05 unread, fail", rule_e05_handoffs([row(o())], rm("fail", "rows_differ")), True)
    expect("e05 unread, wrong reason", rule_e05_handoffs([row(o())], rm("not_evaluable", "no_result")), True)
    expect("e05 sql without result, fail", rule_e05_handoffs(
        [row(o(handoff=known, query_items=[{"item_id": "handoff-1", "source": "handoff"}]))], rm("fail", "rows_differ")), True)
    expect("e05 sql without statement_id", rule_e05_handoffs(
        [row({**complete, "handoff": {**known, "statement_id": None}})], rm("pass")), True)
    expect("e05 sql without query item", rule_e05_handoffs([row({**complete, "query_items": []})], rm("pass")), True)
    expect("e05 no rows_match row", rule_e05_handoffs([row(complete)], []), True)
    expect("e05 no agent, fail", rule_e05_handoffs([row({**complete, "citations": []})], rm("fail", "rows_differ")), False)

    g_p, g_j = {"join_status": "pending"}, {"join_status": "joined", "audit_turn": {"x": 1}}
    base = {"citations": [], "path": [1], "gateway": g_p}
    snap = lambda obs: [{"question_id": "q", "repeat": 1, "observation": obs}]
    expect("e06 pending then joined", rule_e06_deferred_fill(snap(base), snap({**base, "gateway": g_j}))[0], False)
    expect("e06 still pending", rule_e06_deferred_fill(snap(base), snap(base))[0], True)
    expect("e06 joined, no audit_turn", rule_e06_deferred_fill(snap(base), snap({**base, "gateway": {"join_status": "joined"}}))[0], True)
    expect("e06 path rewritten", rule_e06_deferred_fill(snap(base), snap({**base, "gateway": g_j, "path": [2]}))[0], True)
    expect("e06 null gateway", rule_e06_deferred_fill(snap({**base, "gateway": None}), snap({**base, "gateway": g_j}))[0], True)
    unread = {**base, "citations": agent, "handoff": None}
    f, n = rule_e06_deferred_fill(snap(unread), snap({**unread, "gateway": g_j, "handoff": known}))
    expect("e06 unread hand-off filled on re-grade (noted, not failed)", f, False)
    expect("e06 known hand-off rewritten", rule_e06_deferred_fill(
        snap({**unread, "handoff": known, "result": [{"item_id": "handoff-1"}]}),
        snap({**unread, "gateway": g_j, "handoff": {**known, "sql": "SELECT 2"}, "result": [{"item_id": "handoff-1"}]}))[0], True)

    def s(check, rep, outcome, reason=None, ev=None, run="r1", q="q"):
        return {"run_id": run, "question_id": q, "repeat": rep, "check_id": check, "outcome": outcome, "reason": reason, "evidence": ev}
    obs2 = [{"run_id": "r1", "question_id": "q", "repeat": i, "status": "completed", "observation": {}} for i in (1, 2)]
    hv = {"headline_values": {"1": ["$:1"], "2": ["$:1"]}}
    good = [s("rows_match", 1, "fail", "rows_differ"), s("reference_wrong", 1, "not_evaluable", "no_llm_endpoint"),
            s("rows_match", 2, "pass"), s("reference_wrong", 2, "not_evaluable", "rows_matched"),
            s("definition_agreement", 1, "not_evaluable", "quick_verdict_m3"),
            s("freshness", 1, "not_evaluable", "no_baseline", {"assets": [{"kind": "table", "updated_at": "t"}]}),
            s("consistency", 0, "pass", None, hv)]
    expect("e08 correct rows", rule_e08_scores(good, obs2, ["r1"]), False)
    for name, i, repl in [
        ("e08 reference_wrong uncalibrated on a fail", 1, s("reference_wrong", 1, "uncalibrated")),
        ("e08 reference_wrong on a pass", 3, s("reference_wrong", 2, "uncalibrated")),
        ("e08 reference_wrong null reason", 1, s("reference_wrong", 1, "not_evaluable", None)),
        ("e08 definition_agreement pass", 4, s("definition_agreement", 1, "pass")),
        ("e08 freshness pass on the first run", 5, s("freshness", 1, "pass", None, {"assets": []})),
        ("e08 consistency pass, empty headline", 6, s("consistency", 0, "pass", None, {"headline_values": {"1": [], "2": ["$:1"]}})),
        ("e08 consistency pass, no headline evidence", 6, s("consistency", 0, "pass", None, None)),
    ]:
        rows = list(good)
        rows[i] = repl
        expect(name, rule_e08_scores(rows, obs2, ["r1"]), True)
    expect("e08 freshness pass with an unknown Page (not first run)", rule_e08_scores(
        [s("freshness", 1, "pass", None, {"assets": [{"kind": "page", "updated_at": None}]})], obs2, []), True)
    failed_obs = [{**obs2[0], "status": "failed"}, obs2[1]]
    expect("e08 consistency pass with a failed repeat", rule_e08_scores([s("consistency", 0, "pass", None, hv)], failed_obs, []), True)

    cfg = lambda h: json.dumps({"context_manifest": {"assets": []}, "context_hash": h})
    e09 = lambda rows: rule_e09_snapshot(rows)[0]  # noqa: E731
    with_folder = lambda **kw: json.dumps({"experiment_folder": "/Users/sp/x", **kw})  # noqa: E731
    expect("e09 equal hashes", e09([{"run_id": "a", "config_json": cfg("h")}, {"run_id": "b", "config_json": cfg("h")}]), False)
    expect("e09 a recorded MLflow error", e09([{"run_id": "a", "config_json": with_folder(mlflow_errors=["prepare.snapshot: OSError"])}]), False)
    expect("e09 hashes differ", e09([{"run_id": "a", "config_json": cfg("h")}, {"run_id": "b", "config_json": cfg("g")}]), True)
    expect("e09 null config_json", e09([{"run_id": "a", "config_json": None}]), True)
    expect("e09 a folder, neither manifest nor error", e09([{"run_id": "a", "config_json": with_folder()}]), True)
    expect("e09 a folder, an unrelated error", e09([{"run_id": "a", "config_json": with_folder(mlflow_errors=["ask: x"])}]), True)
    expect("e09 no folder: blocked, not a failure", e09([{"run_id": "a", "config_json": json.dumps({"experiment_folder": None})}]), False)
    blocked = rule_e09_snapshot([{"run_id": "a", "config_json": json.dumps({"experiment_folder": None})}])[1]
    expect("e09 no folder is listed as blocked", [] if blocked == ["a"] else [f"blocked {blocked}"], False)

    m = {"answer_accuracy": {"status": "computed", "value": 0.5, "evaluable": 2, "total": 2, "failed_question_ids": ["q2"]}}
    expect("e12 three agree", rule_e12_parity(m, m, m), False)
    expect("e12 api differs", rule_e12_parity({"answer_accuracy": {**m["answer_accuracy"], "value": 1.0}}, m, m), True)
    expect("e12 engine missing a measure", rule_e12_parity(m, {}, m), True)
    print(f"selftest: {'all ok' if not bad else f'{bad} BAD'}")
    return 1 if bad else 0


if __name__ == "__main__":
    cmd, args = sys.argv[1], sys.argv[2:]
    sys.exit({"selftest": selftest, "e04": e04, "e05": e05, "e07": e07, "e08": e08, "e09": e09, "e12": e12,
              "snapshot": snapshot, "e06": e06}[cmd](*args))
