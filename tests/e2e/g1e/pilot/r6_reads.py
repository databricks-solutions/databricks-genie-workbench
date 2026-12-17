"""R6's SQL reads beyond delta_read.py, as the human's profile, SELECTs only. Every read's rows are saved whole, and a
count is read beside each list, so a cut read is refused (R-02). Usage:
    r6_reads.py <run_id> <run-dir>      (needs <run-dir>/delta/observations.json and <run-dir>/outputs/tasks/job-run.json)
Environment: G1E_CATALOG, G1E_WAREHOUSE_ID, G1E_ASKING_GROUP (the run's asking group, its eval_principal), G1E_APP_SP
(application ID), G1E_WORKSPACE_ID, and G1E_SCHEMA (default genie_one_eval). ADR-118: the eval_sp identity is removed, so
only the app service principal can apply a change.
Writes <run-dir>/qa_reads/*.json; prints counts only (no principal, no asset name)."""
import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # tests/e2e/g1e, for e2e_sql
sys.path.insert(0, str(Path(__file__).resolve().parent))  # this folder, for engine_target (-I leaves it out)
for k in ("G1E_CATALOG", "G1E_WAREHOUSE_ID", "G1E_ASKING_GROUP", "G1E_APP_SP", "G1E_WORKSPACE_ID"):
    if not os.environ.get(k):
        sys.exit(f"r6_reads.py: set {k} in the environment")
import e2e_sql as E  # noqa: E402
from engine_target import engine_target  # noqa: E402

ASKING_GROUP = os.environ["G1E_ASKING_GROUP"]
APP_SP = os.environ["G1E_APP_SP"]
WORKSPACE = os.environ["G1E_WORKSPACE_ID"]

run_id, d = sys.argv[1], Path(sys.argv[2])
out = d / "qa_reads"
out.mkdir(parents=True, exist_ok=True)


def save(name, rows):
    (out / f"{name}.json").write_text(json.dumps(rows, indent=1, default=str))
    return rows


def counted(name, select, frm, select_params=None, **params):
    """SELECT <select> FROM <frm>, and count(*) over the same FROM: unequal is a refused read. ``select_params``
    are the SELECT's own, never sent with the count."""
    rows = E.sql(f"SELECT {select} FROM {frm}", **params, **(select_params or {}))
    n = int(E.sql(f"SELECT count(*) AS n FROM {frm}", **params)[0]["n"])
    if n != len(rows):
        sys.exit(f"{name}: count {n} differs from the {len(rows)} rows read: refusing a partial read")
    return save(name, rows)


def utc(s):
    return datetime.fromisoformat(str(s).replace("Z", "+00:00")).astimezone(timezone.utc)


# 1. recommendations, every column (F-049 E-51, F-048 E-44)
counted("recommendations", "*", f"{E._table('recommendations')} WHERE run_id = :r", r=run_id)
counted("diagnoses", "*", f"{E._table('diagnoses')} WHERE run_id = :r", r=run_id)  # Fix confidence's misses (E-56)

# 2. qa's own asking window, from the observations (F-041 E-57): first ask's start, last ask's end
obs = json.loads((d / "delta/observations.json").read_text())
starts, ends = [], []
for o in obs:
    doc = json.loads(o["observation"])
    start = utc(doc["asked_at"])
    starts.append(start)
    lat = doc.get("latency_ms")
    ends.append(start + timedelta(milliseconds=lat) if isinstance(lat, int) and lat >= 0 else None)
first_hour = min(starts).replace(minute=0, second=0, microsecond=0)
last_end = max(e for e in ends if e is not None) if any(e is not None for e in ends) else max(starts)
end_hour = last_end.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
job = json.loads((d / "outputs/tasks/job-run.json").read_text())
iso = lambda ms: datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat()  # noqa: E731
job_start, job_end = iso(job["start_time"]), iso(job["end_time"])
save("asking_window_qa", {"first_ask": min(starts).isoformat(), "last_end": last_end.isoformat(),
                          "unknown_ends": sum(1 for e in ends if e is None), "hours": [first_hour.isoformat(), end_hour.isoformat()],
                          "job": [job_start, job_end]})

# 3. billing, raw rows (qa sums and prices them itself; never the engine's join)
counted("billing_job", "usage_start_time, usage_end_time, sku_name, cloud, usage_unit, usage_quantity",
        "system.billing.usage WHERE usage_metadata.job_run_id = :j", j=str(job["job_run_id"]))
counted("billing_genie", "usage_start_time, usage_end_time, sku_name, cloud, usage_unit, usage_quantity",
        "system.billing.usage WHERE billing_origin_product = 'GENIE' AND identity_metadata.run_as = :p "
        "AND usage_start_time >= :s AND usage_start_time < :e", p=ASKING_GROUP, s=first_hour.isoformat(),
        e=(end_hour + timedelta(hours=3)).isoformat())  # 3 h past the window: shows what a moved window would add
skus = sorted({(r["sku_name"], r["cloud"], r["usage_unit"]) for f in ("billing_job", "billing_genie")
               for r in json.loads((out / f"{f}.json").read_text())})
prices = []
for sku, cloud, unit in skus:
    prices += E.sql("SELECT sku_name, cloud, usage_unit, price_start_time, price_end_time, pricing.default AS unit_price "
                    "FROM system.billing.list_prices WHERE sku_name = :k AND cloud = :c AND usage_unit = :u", k=sku, c=cloud, u=unit)
save("list_prices", prices)

# 4. other runs of the identity (shared hours), every column the rule needs: the runs that asked as a group
counted("group_runs", "run_id, started_at, finished_at, status, config_json",
        f"{E._table('runs')} WHERE eval_identity = 'group'")

# 5. the model requests at the gateway, by the run's request tag (F-041 E-58: R2-1 live)
cols = [r.get("col_name") for r in E.sql("DESCRIBE TABLE system.ai_gateway.usage")]
save("gateway_columns", cols)
if "request_tags" in cols:
    counted("gateway_requests", "request_id, event_time, status_code, request_tags['component'] AS component",
            "system.ai_gateway.usage WHERE request_tags['run_id'] = :r AND event_time >= :s AND event_time <= :e",
            r=run_id, s=job_start, e=(utc(job_end) + timedelta(minutes=5)).isoformat())
else:
    save("gateway_requests", None)  # BLOCKED: no request_tags column to tie a request to the run
save("gateway_horizon", {"horizon": E.sql("SELECT max(event_time) AS t FROM system.ai_gateway.usage WHERE event_time >= :s",
                                          s=job_start)[0]["t"], "job_end": job_end})

# 6. nothing applied (F-049 E-54): statements and Page changes by either SP in the job's window.
# in_engine_schema: one statement whose target is in the engine's own schema (prepare's ADD COLUMNS), which E-54
# doesn't cover (the human's ruling F); computed here so no statement text is saved.
ENGINE_TARGET = engine_target(os.environ["G1E_CATALOG"], os.environ.get("G1E_SCHEMA") or "genie_one_eval")
counted("applied_statements",
        "statement_id, executed_by, statement_type, start_time, statement_text RLIKE :ours AS in_engine_schema",
        "system.query.history WHERE executed_by = :a AND start_time >= :s AND start_time <= :t "
        "AND (statement_text RLIKE '(?i)\\\\bCOMMENT\\\\s+ON\\\\b' OR statement_text RLIKE '(?i)\\\\bALTER\\\\s+(TABLE|VIEW)\\\\b' "
        "OR statement_text RLIKE '(?i)\\\\bSET\\\\s+TAGS\\\\b')",
        select_params={"ours": ENGINE_TARGET}, a=APP_SP, s=job_start, t=job_end)
counted("applied_pages", "action_name, event_time, response.status_code AS status_code",
        "system.access.audit WHERE service_name = 'pages' AND workspace_id = :w "
        "AND action_name IN ('createPage', 'updatePage', 'createPageAssetLink', 'deletePageAssetLink', 'deletePage') "
        "AND (user_identity.email = :a OR identity_metadata.run_as = :a) "
        "AND event_date >= to_date(:s) AND event_time >= :s AND event_time <= :t",
        w=WORKSPACE, a=APP_SP, s=job_start, t=job_end)
horizon = E.sql("SELECT max(event_time) AS t FROM system.access.audit WHERE service_name = 'pages' "
                "AND event_date >= to_date(:s)", s=job_start)[0]["t"]
save("audit_horizon", {"pages": horizon, "job_end": job_end})

for f in sorted(out.glob("*.json")):
    v = json.loads(f.read_text())
    print(f"{f.stem}: {len(v) if isinstance(v, list) else ('null' if v is None else 'object')}")
