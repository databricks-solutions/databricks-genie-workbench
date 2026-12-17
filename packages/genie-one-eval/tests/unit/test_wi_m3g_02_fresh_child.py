"""The child process for test_wi_m3g_02_logging (F-075 review r1, P1 logging): not a test module of its own.

    python test_wi_m3g_02_fresh_child.py <mode> <out.json>

A fresh interpreter: sockets disabled, every logger (root, the SDK's, MLflow's, requests', urllib3's, the
engine's) at DEBUG into both streams, http.client's debug output on. The real SDK runs end to end
(``WorkspaceClient``, its config, retries, error parsing and debug logging); only the transport answers in
process, at ``requests.adapters.HTTPAdapter.send``. Each answer, and the token, carries ``SECRET``.

Modes: ``ok`` (every read succeeds) and ``refused`` (every read is a 403 or a FAILED statement). The child runs
``resolve_with_clients`` over a scope with one domain, one table, one schema, one Genie Agent and one dashboard,
and writes the resolution and whether the boundary was installed before the first transport call.
"""

from __future__ import annotations

import http.client
import json
import logging
import socket
import sys

SECRET = "SECRET-r1-9c2e"


def _no_socket(*a, **k):
    raise OSError("socket disabled in this test")


def main(mode: str, out_path: str) -> None:
    socket.socket.connect = _no_socket
    socket.create_connection = _no_socket
    socket.getaddrinfo = _no_socket
    http.client.HTTPConnection.debuglevel = 1
    logging.basicConfig(level=logging.DEBUG, stream=sys.stderr, format="%(name)s %(message)s")
    out_handler = logging.StreamHandler(sys.stdout)
    for name in ("", "databricks", "databricks.sdk", "mlflow", "requests", "urllib3", "genie_one_eval"):
        lg = logging.getLogger(name)
        lg.setLevel(logging.DEBUG)
        lg.addHandler(out_handler)

    import requests
    from requests.adapters import HTTPAdapter
    from requests.models import Response

    seen = {"calls": 0, "installed_at_first_call": None}

    def body_for(method: str, path: str) -> tuple[int, dict]:
        if path.startswith("/.well-known/databricks-config"):
            return 200, {"workspace_id": "1234567890123456"}
        if mode == "refused":
            if path.startswith("/api/2.0/sql/statements"):
                return 200, {"statement_id": "s-1", "status": {"state": "FAILED", "error": {
                    "error_code": "BAD_REQUEST", "message": f"[INSUFFICIENT_PERMISSIONS] {SECRET}"}}}
            return 403, {"error_code": "PERMISSION_DENIED", "message": f"principal {SECRET} may not read this"}
        cols = {"catalog_name": "main", "schema_name": "demo", "table_name": "orders"}
        if path.startswith("/api/2.0/sql/statements"):
            manifest = {"format": "JSON_ARRAY", "truncated": False, "total_chunk_count": 1, "total_row_count": 1,
                        "chunks": [{"chunk_index": 0, "row_offset": 0, "row_count": 1}],
                        "schema": {"column_count": 5, "columns": [
                            {"name": n, "type_text": "STRING", "type_name": "STRING", "position": i}
                            for i, n in enumerate(["catalog_name", "schema_name", "table_name", "tag_name",
                                                   "tag_value"])]}}
            return 200, {"statement_id": "s-1", "status": {"state": "SUCCEEDED"}, "manifest": manifest,
                         "result": {"chunk_index": 0, "row_offset": 0, "row_count": 1,
                                    "data_array": [[cols["catalog_name"], cols["schema_name"], cols["table_name"],
                                                    "finance", SECRET]]}}
        table = {"full_name": "main.demo.orders", "table_type": "MANAGED", "comment": f"note {SECRET}",
                 "catalog_name": "main", "schema_name": "demo", "name": "orders"}
        if path.startswith("/api/2.1/unity-catalog/tables/"):
            return 200, table
        if path.startswith("/api/2.1/unity-catalog/tables"):
            return 200, {"tables": [table]}
        if path.startswith("/api/2.1/unity-catalog/schemas"):
            return 200, {"schemas": [{"name": "demo", "catalog_name": "main"}]}
        if path.startswith("/api/2.0/genie/spaces/"):
            space = {"data_sources": {"tables": [{"identifier": "main.demo.orders", "description": [SECRET]}]}}
            return 200, {"space_id": "agent-1", "title": SECRET, "serialized_space": json.dumps(space)}
        if path.startswith("/api/2.0/lakeview/dashboards/"):
            dash = {"datasets": [{"name": "d", "displayName": SECRET, "queryLines": ["SELECT * FROM main.demo.orders"]}]}
            return 200, {"dashboard_id": "dash-1", "display_name": SECRET, "serialized_dashboard": json.dumps(dash)}
        return 404, {"error_code": "NOT_FOUND", "message": f"no {SECRET}"}

    from genie_one_eval import diagnostics

    def send(self, request, **kwargs):
        path = request.path_url
        if not path.startswith("/.well-known/"):  # a reader's call, not the client's own config fetch
            seen["calls"] += 1
            if seen["installed_at_first_call"] is None:
                seen["installed_at_first_call"] = diagnostics.installed()
        status, body = body_for(request.method, path)
        resp = Response()
        resp.status_code = status
        resp._content = json.dumps(body).encode()
        resp.headers["Content-Type"] = "application/json"
        resp.url = request.url
        resp.request = request
        resp.reason = "OK" if status == 200 else "Forbidden"
        return resp

    HTTPAdapter.send = send
    assert requests  # the transport is requests'

    from datetime import datetime, timezone

    from databricks.sdk import WorkspaceClient

    from genie_one_eval.generate import scope as sc
    from genie_one_eval.store.sql import StatementExecutionExecutor

    imported_installed = diagnostics.installed()
    w = WorkspaceClient(host="https://workspace.example.com", token="dapi-" + SECRET, auth_type="pat")
    definition = {"schema_version": 1, "scope_id": "s", "version": 1, "name": "s",
                  "domains": [{"domain_id": "d", "tag_key": "finance", "name": None}],
                  "assets": [{"kind": "table", "ref": "main.demo.orders"}, {"kind": "schema", "ref": "main.demo"},
                             {"kind": "genie_agent", "ref": "agent-1"}, {"kind": "dashboard", "ref": "dash-1"}],
                  "personas": [], "owners": [], "rubric_items": [], "user_timezone": None, "asset_cap": 500,
                  "cost_cap": {"asks": None, "model_calls": None}, "created_by": "u", "created_at": "2026-11-05T00:00:00Z"}
    resolved = sc.resolve_with_clients(definition, sp_client=w, sp_executor=StatementExecutionExecutor(
        w, "wh-1", poll_s=0, sleep=lambda s: None), user_client=w, now=datetime(2026, 11, 5, tzinfo=timezone.utc))
    with open(out_path, "w") as f:
        json.dump({"resolution": resolved.resolution, "calls": seen["calls"],
                   "installed_at_import": imported_installed,
                   "installed_at_first_call": seen["installed_at_first_call"]}, f)


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
