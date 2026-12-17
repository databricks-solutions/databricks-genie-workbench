"""R6's draft traces on dev (read-only), with every span's inputs and outputs, for F-049 E-52.
Usage: draft_read.py <run-dir> <experiment_id> <g1e_run_id>
Writes <run-dir>/mlflow/draft_traces_full.json: every trace of the run that carries g1e.recommendation_id, read page by
page until no token. Also writes traces_kinds.json: each trace of the run counted as genie (g1e.question_id), draft
(g1e.recommendation_id), both or neither. Prints counts only.
Auth: the <dev-profile> profile through the SDK (no token in this process's arguments or output)."""
import json
import os
import sys
from pathlib import Path

os.environ["MLFLOW_TRACKING_URI"] = "databricks"
os.environ["DATABRICKS_CONFIG_PROFILE"] = "<dev-profile>"
from mlflow import MlflowClient  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _mlflow_retry import search_traces  # noqa: E402

d, exp_id, run_id = Path(sys.argv[1]), sys.argv[2], sys.argv[3]
out = d / "mlflow"
out.mkdir(parents=True, exist_ok=True)
c = MlflowClient()
traces, token = [], None
while True:
    page = search_traces(c, locations=[exp_id], filter_string=f"tag.`g1e.run_id` = '{run_id}'", max_results=100,
                           page_token=token)
    traces.extend(page)
    token = getattr(page, "token", None)
    if not token:
        break
kinds = {"genie": 0, "draft": 0, "both": 0, "neither": 0}
rows = []
for t in traces:
    tags = t.info.tags or {}
    g, r = "g1e.question_id" in tags, "g1e.recommendation_id" in tags
    kinds["both" if g and r else "genie" if g else "draft" if r else "neither"] += 1
    if not r:
        continue
    spans = [{"name": s.name, "type": s.span_type, "id": s.span_id, "parent": s.parent_id, "inputs": s.inputs,
              "outputs": s.outputs, "attributes": {k: v for k, v in (s.attributes or {}).items()
                                                   if not k.startswith("mlflow.spanInputs") and not k.startswith("mlflow.spanOutputs")}}
             for s in t.data.spans]
    rows.append({"trace_id": t.info.trace_id, "state": str(t.info.state), "tags": tags, "metadata": t.info.trace_metadata,
                 "spans": spans})
(out / "draft_traces_full.json").write_text(json.dumps(rows, indent=1, default=str, sort_keys=True))
(out / "traces_kinds.json").write_text(json.dumps(kinds, indent=1))
print(f"traces of the run {len(traces)}: {kinds}")
