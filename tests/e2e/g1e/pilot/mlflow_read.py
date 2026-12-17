"""Read one evaluation run's MLflow side on dev (read-only) and save it as JSON for the checks.
Usage: mlflow_read.py <out-dir> <experiment_id> <mlflow_run_id> <g1e_run_id> <experiment_folder>
Auth: the <dev-profile> profile through the SDK (no token in this process's arguments or output)."""
import json
import os
import sys
from pathlib import Path

os.environ["MLFLOW_TRACKING_URI"] = "databricks"
os.environ["DATABRICKS_CONFIG_PROFILE"] = "<dev-profile>"
import mlflow  # noqa: E402
from mlflow import MlflowClient  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _mlflow_retry import search_traces  # noqa: E402

out, exp_id, mrun_id, run_id, folder = Path(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4], sys.argv[5]
out.mkdir(parents=True, exist_ok=True)
c = MlflowClient()


def dump(name, obj):
    (out / f"{name}.json").write_text(json.dumps(obj, indent=1, default=str, sort_keys=True))


exp = c.get_experiment(exp_id)
dump("experiment", {"id": exp.experiment_id, "name": exp.name, "lifecycle": exp.lifecycle_stage, "tags": exp.tags})
# every experiment under the folder (one per scope key)
exps = c.search_experiments(filter_string=f"name LIKE '{folder.rstrip('/')}/%'", max_results=200)
dump("experiments_in_folder", [{"id": e.experiment_id, "name": e.name, "lifecycle": e.lifecycle_stage} for e in exps])

r = c.get_run(mrun_id)
inputs = []
for di in (r.inputs.dataset_inputs if r.inputs else []) or []:
    inputs.append({"name": di.dataset.name, "digest": di.dataset.digest, "source_type": di.dataset.source_type,
                   "source": di.dataset.source, "tags": [(t.key, t.value) for t in di.tags or []]})
dump("run", {"run_id": r.info.run_id, "experiment_id": r.info.experiment_id, "status": r.info.status,
             "run_name": r.info.run_name, "tags": r.data.tags, "metrics": r.data.metrics, "params": r.data.params,
             "dataset_inputs": inputs,
             "model_inputs": [getattr(m, "model_id", None) for m in (getattr(r.inputs, "model_inputs", None) or [])],
             "model_outputs": [getattr(m, "model_id", None) for m in (getattr(r.outputs, "model_outputs", None) or [])]
             if getattr(r, "outputs", None) else []})
# every MLflow run in the experiment, to see one per evaluation run
runs = c.search_runs([exp_id], max_results=500)
dump("runs_in_experiment", [{"run_id": x.info.run_id, "g1e.run_id": x.data.tags.get("g1e.run_id"),
                             "name": x.info.run_name, "status": x.info.status} for x in runs])

traces, token = [], None
while True:
    page = search_traces(c, locations=[exp_id], filter_string=f"tag.`g1e.run_id` = '{run_id}'", max_results=100,
                           page_token=token)
    traces.extend(page)
    token = getattr(page, "token", None)
    if not token:
        break
rows = []
for t in traces:
    i = t.info
    spans = [{"name": s.name, "type": s.span_type, "id": s.span_id, "parent": s.parent_id} for s in t.data.spans]
    assessments = []
    for a in i.assessments or []:
        fb = getattr(a, "feedback", None)
        assessments.append({"name": a.name, "kind": type(a).__name__, "value": getattr(fb, "value", None) if fb else
                            getattr(getattr(a, "expectation", None), "value", None), "metadata": a.metadata,
                            "run_id": getattr(a, "run_id", None), "source": str(getattr(a, "source", None))[:120],
                            "error": str(getattr(fb, "error", None))[:200] if fb and getattr(fb, "error", None) else None})
    rows.append({"trace_id": i.trace_id, "state": str(i.state), "tags": i.tags, "metadata": i.trace_metadata,
                 "spans": spans, "assessments": assessments, "request_time": i.request_time})
dump("traces", rows)

model_id = r.data.tags.get("g1e.context_snapshot")
lm = None
if model_id:
    m = c.get_logged_model(model_id)
    lm = {"model_id": m.model_id, "name": m.name, "experiment_id": m.experiment_id, "tags": m.tags,
          "source_run_id": m.source_run_id, "status": str(m.status), "params": dict(m.params or {}),
          "metrics": [{"key": x.key, "run_id": x.run_id} for x in (m.metrics or [])]}
dump("logged_model", lm)
# R4/R5 (E-40.5b, E-43): the run's model links, and every LoggedModel in the experiment (no order_by: Databricks
# refuses creation_timestamp, qa's R3 probe).
io = {"model_inputs": [getattr(x, "model_id", None) for x in (getattr(r.inputs, "model_inputs", None) or [])],
      "model_outputs": [getattr(x, "model_id", None) for x in (getattr(r.outputs, "model_outputs", None) or [])
                        ] if getattr(r, "outputs", None) is not None else []}
dump("run_models", io)
everything = mlflow.search_logged_models(experiment_ids=[exp_id], output_format="list")
dump("models_in_experiment", [{"model_id": x.model_id, "name": x.name, "tags": x.tags, "params": dict(x.params or {}),
                               "creation_timestamp": x.creation_timestamp} for x in everything])
print(f"experiment {exp.name} ({exp.lifecycle_stage}); runs in experiment: {len(runs)}; traces for run: {len(rows)}; "
      f"dataset inputs: {len(inputs)}; logged model: {bool(lm)}")
