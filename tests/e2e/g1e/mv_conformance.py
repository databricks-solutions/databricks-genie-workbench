"""The metric view conformance probe: every case of the corpus, run on a real metric view.

packages/genie-one-eval/tests/fixtures/metric_view_conformance.yaml says, for each query shape over a metric view,
what the warehouse answers (ok, or the error class) and what generate/mv_lint.py reports. The unit tests hold the
lint to the corpus; this probe holds the corpus to the warehouse, so a lint rule is a measured fact about Databricks
SQL, never a reading of the docs. Rerun it when the runtime changes.

Read-only, as the caller: one SELECT per case, a one-row limit, and the catalog's own column roles
(``tables.get`` columns' ``metric_view.type``) to pick the names. It prints each case's ID, expected and actual
outcome and PASS or FAIL, never a name, a value or an error message. Exit 1 on any FAIL.

Inputs (environment, never committed): G1E_CATALOG and G1E_WAREHOUSE_ID; G1E_MV (optional) the view to use,
else the first metric view in the catalog with two measures, a plain dimension and a time dimension.
Usage, from the repo root:
  uv run --frozen --extra dev python -I tests/e2e/g1e/mv_conformance.py [--profile <dev-profile>]
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from pathlib import Path

import yaml
from databricks.sdk import WorkspaceClient

CORPUS = Path(__file__).resolve().parents[3] / "packages/genie-one-eval/tests/fixtures/metric_view_conformance.yaml"
TIME_TYPES = ("DATE", "TIMESTAMP", "TIMESTAMP_NTZ")
_CLASS = re.compile(r"\[([A-Z][A-Z0-9_]*)(?:\.[A-Z0-9_]+)*\]")


def roles(info) -> tuple[list[str], list[str], list[str]]:
    """(measures, plain dimensions, time dimensions) by the catalog's own column roles."""
    measures, plain, times = [], [], []
    for c in info.columns or []:
        role = (json.loads(c.type_json or "{}").get("metadata") or {}).get("metric_view.type")
        if role == "measure":
            measures.append(c.name)
        elif role == "dimension":
            (times if (c.type_text or "").upper() in TIME_TYPES else plain).append(c.name)
    return measures, plain, times


def pick(w: WorkspaceClient, sql) -> tuple[str, dict]:
    candidates = [os.environ["G1E_MV"]] if os.environ.get("G1E_MV") else [
        ".".join(r) for r in sql(f"SELECT table_catalog, table_schema, table_name FROM "
                                 f"`{os.environ['G1E_CATALOG']}`.information_schema.tables "
                                 "WHERE table_type = 'METRIC_VIEW' ORDER BY ALL", None)[1]]
    for ref in candidates:
        measures, plain, times = roles(w.tables.get(full_name=ref))
        if len(measures) >= 2 and plain and times:
            view = ".".join(f"`{p}`" for p in ref.split("."))
            return view, {"V": view, "M": measures[0], "M2": measures[1], "D": plain[0], "T": times[0]}
    sys.exit("no metric view with two measures, a plain dimension and a time dimension")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--profile", default="<dev-profile>")
    args = ap.parse_args()
    w = WorkspaceClient(profile=args.profile)
    warehouse = os.environ["G1E_WAREHOUSE_ID"]

    def sql(statement: str, row_limit: int | None = 1):
        r = w.statement_execution.execute_statement(warehouse_id=warehouse, statement=statement,
                                                    wait_timeout="50s", row_limit=row_limit)
        state = r.status.state.value if r.status and r.status.state else "UNKNOWN"
        if state == "SUCCEEDED":
            return "ok", (r.result.data_array or []) if r.result else []
        message = (r.status.error.message or "") if r.status and r.status.error else ""
        found = _CLASS.search(message)
        return (found.group(1) if found else state), []

    _, names = pick(w, sql)
    failed = 0
    for case in yaml.safe_load(CORPUS.read_text())["cases"]:
        got, _ = sql(case["sql"].format(**names))
        ok = got == case["warehouse"]
        failed += not ok
        print(f"{'PASS' if ok else 'FAIL'}  {case['id']}: expected {case['warehouse']}, got {got}")
    print(f"{failed} of the corpus's cases differ from the warehouse")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
