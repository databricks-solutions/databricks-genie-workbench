"""qa's own "previous run" for F-055 AC-26.2, from a saved GET /runs?question_set_ref=...&limit=100 body: the newest run
that isn't this run, started before it, has the same question_set_name (architect's R6 ruling, 201b1a08: the name
carries the YAML version label; question_set_version is a per-pin digest), and is succeeded or partial. Prints its ID,
or nothing. Usage: previous_run.py <runs_list.json> <run_id>"""
import json
import sys
from datetime import datetime

body, run_id = json.load(open(sys.argv[1])), sys.argv[2]
runs = body if isinstance(body, list) else []  # listRuns: an array of RunSummary; anything else finds no run
if not runs:
    sys.exit("runs_list.json isn't an array of runs")
at = lambda r: datetime.fromisoformat(str(r["started_at"]).replace("Z", "+00:00"))  # noqa: E731
me = next(r for r in runs if r["run_id"] == run_id)
prev = sorted((r for r in runs if r["run_id"] != run_id and r.get("started_at") and at(r) < at(me)
               and r.get("question_set_name") and r.get("question_set_name") == me.get("question_set_name")
               and r.get("status") in ("succeeded", "partial")),
              key=at, reverse=True)
print(prev[0]["run_id"] if prev else "")
