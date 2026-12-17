"""Save one run's Delta rows (runs, observations, scores) as JSON for the checks (SELECTs only).
Usage: G1E_CATALOG=... G1E_WAREHOUSE_ID=... delta_read.py <run_id> <out-dir>
Prints counts and key names only, never a value."""
import json
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # tests/e2e/g1e, for e2e_sql
for k in ("G1E_CATALOG", "G1E_WAREHOUSE_ID"):
    if not os.environ.get(k):
        sys.exit(f"delta_read.py: set {k} in the environment")
import e2e_sql as E  # noqa: E402

run_id, out = sys.argv[1], Path(sys.argv[2])
out.mkdir(parents=True, exist_ok=True)
run = E.sql(f"SELECT * FROM {E._table('runs')} WHERE run_id = :r", r=run_id)
obs = E.sql(f"SELECT run_id, question_id, `repeat`, status, latency_ms, observation, created_at FROM "
            f"{E._table('observations')} WHERE run_id = :r", r=run_id)
scores = E.sql(f"SELECT * FROM {E._table('scores')} WHERE run_id = :r", r=run_id)
qs = E.sql(f"SELECT * FROM {E._table('questions')} WHERE run_id = :r", r=run_id)
for name, rows in (("runs", run), ("observations", obs), ("scores", scores), ("questions", qs)):
    (out / f"{name}.json").write_text(json.dumps(rows, indent=1, default=str))
    print(name, len(rows))
if run:
    c = json.loads(run[0].get("config_json") or "{}")
    print("config_json keys:", sorted(c))
    for k in ("eval_principal", "eval_identity", "dataset_ref", "context_snapshot", "mlflow_errors", "experiment_folder",
              "llm_endpoint", "clear_history"):
        v = c.get(k)
        print(f"  {k}: {v if k in ('eval_identity', 'clear_history') else type(v).__name__ if v else 'absent or empty'}")
    print("  preflight keys:", sorted((c.get("preflight") or {})))
    print("  scores columns:", sorted(scores[0]) if scores else None)
