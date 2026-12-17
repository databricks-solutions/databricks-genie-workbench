"""Collect everything one run wrote, for E-34's token-shape scan (read-only).
Usage: collect_outputs.py <out-dir> <run_id> <job_run_id> <experiment_id> <mlflow_run_id>
- every trace in full (MLflow Trace JSON: spans with inputs, outputs and attributes; assessments);
- the MLflow run's artifacts listing and each artifact file;
- the job run's task outputs (notebook result, error, error_trace, logs where the API gives them);
- every file under the raw volume whose path names the run.
Auth: the <dev-profile> profile (SDK and CLI). Prints counts only."""
import json
import os
import subprocess
import sys
from pathlib import Path

os.environ["MLFLOW_TRACKING_URI"] = "databricks"
os.environ["DATABRICKS_CONFIG_PROFILE"] = "<dev-profile>"
from mlflow import MlflowClient  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _mlflow_retry import search_traces  # noqa: E402

P = "<dev-profile>"
out, run_id, job_run, exp_id, mrun = Path(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4], sys.argv[5]
if not os.environ.get("G1E_CATALOG"):
    sys.exit("collect_outputs.py: set G1E_CATALOG in the environment")
VOL = f"/Volumes/{os.environ['G1E_CATALOG']}/{os.environ.get('G1E_SCHEMA') or 'genie_one_eval'}/raw"
for sub in ("traces", "artifacts", "tasks", "volume"):
    (out / sub).mkdir(parents=True, exist_ok=True)
c = MlflowClient()


def cli(*args, check=True):
    p = subprocess.run(["databricks", *args, "--profile", P], capture_output=True, text=True, timeout=300)
    if check and p.returncode:
        raise SystemExit(f"databricks {args[0]} {args[1] if len(args) > 1 else ''} failed: {p.stderr.strip()[:200]}")
    return p


token, n = None, 0
while True:
    page = search_traces(c, locations=[exp_id], filter_string=f"tag.`g1e.run_id` = '{run_id}'", max_results=100, page_token=token)
    for t in page:
        (out / "traces" / f"{t.info.trace_id}.json").write_text(t.to_json())
        n += 1
    token = getattr(page, "token", None)
    if not token:
        break
print("traces saved:", n)


def walk_artifacts(path=None):
    for f in c.list_artifacts(mrun, path):
        if f.is_dir:
            yield from walk_artifacts(f.path)
        else:
            yield f.path


arts = list(walk_artifacts())
for a in arts:
    local = c.download_artifacts(mrun, a, str(out / "artifacts"))
print("run artifacts:", len(arts), arts[:10])

run = json.loads(cli("jobs", "get-run", job_run, "-o", "json").stdout)
(out / "tasks" / "job-run.json").write_text(json.dumps(run, indent=1))
for t in run.get("tasks") or []:
    o = cli("jobs", "get-run-output", str(t["run_id"]), "-o", "json", check=False)
    (out / "tasks" / f"{t['task_key']}-{t.get('attempt_number', 0)}.json").write_text(o.stdout or o.stderr)
    state = (t.get("state") or {})
    print(f"task {t['task_key']}: attempt {t.get('attempt_number')} {state.get('life_cycle_state')} {state.get('result_state')}")
for rep in run.get("repair_history") or []:
    print("repair:", rep.get("type"), rep.get("state", {}).get("result_state"))

# `databricks fs ls` has no recursive flag (R3's collector failed on -r): walk the volume, at most 6 levels, and
# keep every file whose path names the run. A listing error is printed and counted, never read as "no files".
paths, errors, todo = [], [], [(f"dbfs:{VOL}", 0)]
while todo:
    d, depth = todo.pop()
    listing = cli("fs", "ls", d, "--absolute", "-o", "json", check=False)
    if listing.returncode:
        errors.append(f"{d}: {listing.stderr.strip()[:120]}")
        continue
    for e in json.loads(listing.stdout or "[]"):
        p = e.get("path") or e.get("name")
        p = p if str(p).startswith("dbfs:") else f"dbfs:{p}"
        if e.get("is_directory") or e.get("is_dir"):
            if depth < 6:
                todo.append((p, depth + 1))
        elif run_id in p:
            paths.append(p)
for p in paths:
    dest = out / "volume" / p.replace("/", "__").replace(":", "_")
    cli("fs", "cp", p, str(dest), check=False)
print("volume files naming the run:", len(paths), "| listing errors:", len(errors), errors[:2])
