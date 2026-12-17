"""Split a run's saved mlflow/traces.json (mlflow_read.py reads every trace tagged with the run) by kind, so
check_run.py's E-40.3/E-41 count only the Genie traces. From F-049's deploy, the run's draft traces carry
g1e.run_id too (mlflow_conventions 1.6 draft_trace).
Usage: split_traces.py <run-dir>
- the first time, mlflow/traces.json is kept whole as mlflow/traces_all.json;
- mlflow/traces.json becomes the traces with g1e.question_id and no g1e.recommendation_id;
- mlflow/draft_traces.json, those with g1e.recommendation_id and no g1e.question_id.
A trace with both tags or neither is a FAIL (exit 1), never put on either side."""
import json
import sys
from pathlib import Path

m = Path(sys.argv[1]) / "mlflow"
whole = m / "traces_all.json"
if not whole.exists():
    whole.write_text((m / "traces.json").read_text())
traces = json.loads(whole.read_text())
genie = [t for t in traces if "g1e.question_id" in t["tags"] and "g1e.recommendation_id" not in t["tags"]]
draft = [t for t in traces if "g1e.recommendation_id" in t["tags"] and "g1e.question_id" not in t["tags"]]
odd = len(traces) - len(genie) - len(draft)
(m / "traces.json").write_text(json.dumps(genie, indent=1, sort_keys=True))
(m / "draft_traces.json").write_text(json.dumps(draft, indent=1, sort_keys=True))
print(f"{'FAIL' if odd else 'PASS'} split: {len(traces)} traces = {len(genie)} genie + {len(draft)} draft + {odd} of neither or both")
sys.exit(1 if odd else 0)
