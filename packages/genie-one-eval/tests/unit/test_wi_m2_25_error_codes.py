"""F-054 (qa's live request): a failed context snapshot records its MLflow error code.

On dev, prepare's snapshot failed in both runs with only ``prepare.snapshot: RestException``. It now
records ``prepare.snapshot: RestException <ERROR_CODE>``. The code is a member of MLflow's ErrorCode
enum, checked against a copy (contracts/mlflow_conventions.ERROR_CODES). Nothing else from the
exception is ever stored: not its message, response, URL or anything a server put in it.

The snapshot's calls run through MLflow 3.11.1's real REST client against a local HTTP server, so
each RestException is MLflow's own, built from a refused response the way it is built on Databricks.
No workspace call is made.
"""

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from types import SimpleNamespace

import mlflow
import pytest
from mlflow.exceptions import MlflowException, RestException

from genie_one_eval.contracts import mlflow_conventions as conventions
from genie_one_eval.contracts.question_set import load_question_set
from genie_one_eval.pipeline import _context_snapshot, error_text, run_phase

from .test_wi_m1_08_job_phases import RUN_1, _question_set, _start, _workspace
from .test_wi_m2_03_datasets_and_experiment import _cfg, fake_mlflow  # noqa: F401 (the fixture)

# What a refusal can carry that must never be stored (synthetic).
SECRET = "pl4nted-0auth-S3CRET-snapshot"
URL = "https://dbc-00000000-0000.cloud.databricks.com/api/2.0/mlflow/logged-models"
MESSAGE = f"User 6f1d2c3b does not have permission on {URL} (token {SECRET})"
EXPERIMENT = "1234567890"
CREATE = "/api/2.0/mlflow/logged-models"
SEARCH = "/api/2.0/mlflow/logged-models/search"


class LocalMlflow:
    """An MLflow tracking server on 127.0.0.1 for the LoggedModel calls. ``refuse`` maps a call
    (``search``, ``create``, ``finalize``) to (HTTP status, JSON body or raw text) it answers with;
    any other call succeeds. ``calls`` holds the calls in order."""

    def __init__(self, refuse: dict, artifact_root):
        self.refuse, self.calls, self.artifact_root = dict(refuse), [], artifact_root

    def __enter__(self):
        server = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def _send(self, status, body):
                data = body.encode() if isinstance(body, str) else json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json" if not isinstance(body, str) else "text/html")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def _answer(self, call, ok):
                server.calls.append(call)
                if call in server.refuse:
                    return self._send(*server.refuse[call])
                return self._send(200, ok)

            def _model(self):
                return {"info": {"model_id": "m-1", "experiment_id": EXPERIMENT, "name": "g1e-demo_airline",
                                 "artifact_uri": server.artifact_root, "status": "LOGGED_MODEL_PENDING",
                                 "creation_timestamp_ms": 1, "last_updated_timestamp_ms": 1}, "data": {}}

            def do_POST(self):
                self.rfile.read(int(self.headers.get("Content-Length") or 0))
                path = self.path.split("?", 1)[0]
                if path == SEARCH:
                    return self._answer("search", {"models": []})
                if path == CREATE:
                    return self._answer("create", {"model": self._model()})
                server.calls.append(f"POST {path}")
                return self._send(404, {"error_code": "ENDPOINT_NOT_FOUND", "message": "no"})

            def do_PATCH(self):
                self.rfile.read(int(self.headers.get("Content-Length") or 0))
                return self._answer("finalize", {"model": {**self._model(),
                                                           "info": {**self._model()["info"],
                                                                    "status": "LOGGED_MODEL_READY"}}})

            def do_GET(self):
                path = self.path.split("?", 1)[0]
                if path.startswith(CREATE + "/"):
                    return self._answer("get", {"model": self._model()})
                server.calls.append(f"GET {path}")
                return self._send(404, {"error_code": "ENDPOINT_NOT_FOUND", "message": "no"})

        self.httpd = HTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()
        return f"http://127.0.0.1:{self.httpd.server_port}"

    def __exit__(self, *a):
        self.httpd.shutdown()
        self.httpd.server_close()


@pytest.fixture
def local_store(monkeypatch, tmp_path):
    """Point MLflow at a LocalMlflow; yields a function that starts one with the given refusals."""
    previous = mlflow.get_tracking_uri()
    monkeypatch.delenv("MLFLOW_TRACKING_URI", raising=False)
    monkeypatch.setenv("MLFLOW_HTTP_REQUEST_MAX_RETRIES", "0")  # a refusal answers once
    (tmp_path / "artifacts").mkdir()
    started = []

    def start(refuse):
        server = LocalMlflow(refuse, (tmp_path / "artifacts").as_uri())
        mlflow.set_tracking_uri(server.__enter__())
        started.append(server)
        return server

    try:
        yield start
    finally:
        for s in started:
            s.__exit__()
        mlflow.set_tracking_uri(previous)


def _questions():
    return list(load_question_set(_question_set()).question_set.questions)


def _snapshot():
    """The snapshot step prepare runs, through the real MLflow client: (context, the entry or None)."""
    return _context_snapshot(RUN_1, "demo_airline", _questions(), EXPERIMENT, SimpleNamespace(metadata=None))


def _refused(code, status=403):
    return (status, {"error_code": code, "message": MESSAGE})


def _assert_nothing_else(entry, context):
    stored = json.dumps({"entry": entry, "context": context})
    for text in (SECRET, URL, "cloud.databricks.com", "does not have permission", "127.0.0.1", "token"):
        assert text not in stored, f"{text!r} was stored"


# --- each call the snapshot makes, refused --------------------------------------------------------


@pytest.mark.parametrize("call", ["create", "finalize"])
@pytest.mark.parametrize("code, status", [("PERMISSION_DENIED", 403), ("FEATURE_DISABLED", 400),
                                          ("INVALID_PARAMETER_VALUE", 400), ("RESOURCE_DOES_NOT_EXIST", 404),
                                          ("BAD_REQUEST", 400)])
def test_wi_m2_25_a_refused_write_records_its_error_code(local_store, call, code, status):
    server = local_store({call: _refused(code, status)})
    context, entry = _snapshot()
    assert entry == f"prepare.snapshot: RestException {code}"
    assert "model_id" not in context and server.calls[0] == "search" and call in server.calls
    _assert_nothing_else(entry, context)


@pytest.mark.parametrize("code", ["PERMISSION_DENIED", "INVALID_PARAMETER_VALUE", "FEATURE_DISABLED"])
def test_wi_m2_25_a_refused_listing_records_its_error_code(local_store, code):
    """Both listings refused (the name filter, then the plain listing): the second one's code."""
    server = local_store({"search": _refused(code)})
    context, entry = _snapshot()
    assert entry == f"prepare.snapshot: RestException {code}"
    assert server.calls == ["search", "search"]  # nothing created after a refused listing
    _assert_nothing_else(entry, context)


def test_wi_m2_25_a_code_mlflow_doesnt_know_is_recorded_as_its_internal_error(local_store):
    """MLflow maps an unrecognised error_code to INTERNAL_ERROR; the server's own text isn't stored."""
    local_store({"create": (403, {"error_code": "SOME_SERVICE_SPECIFIC_CODE", "message": MESSAGE})})
    context, entry = _snapshot()
    assert entry == "prepare.snapshot: RestException INTERNAL_ERROR"
    assert "SOME_SERVICE_SPECIFIC_CODE" not in entry
    _assert_nothing_else(entry, context)


def test_wi_m2_25_an_http_status_as_the_code_is_recorded_as_mlflows_code(local_store):
    local_store({"create": (403, {"error_code": "403", "message": MESSAGE})})
    _, entry = _snapshot()
    assert entry == "prepare.snapshot: RestException PERMISSION_DENIED"


def test_wi_m2_25_a_refusal_that_isnt_json_records_no_body(local_store):
    """A proxy's HTML refusal: MLflow raises with the body in its message; only the class and code go."""
    local_store({"create": (403, f"<html><body>Forbidden {SECRET} {URL}</body></html>")})
    context, entry = _snapshot()
    assert entry is not None and entry.startswith("prepare.snapshot: ")
    words = entry.removeprefix("prepare.snapshot: ").split(" ")
    assert len(words) in (1, 2) and (len(words) == 1 or words[1] in conventions.ERROR_CODES)
    _assert_nothing_else(entry, context)


def test_wi_m2_25_a_snapshot_that_works_records_no_error(local_store):  # the control
    server = local_store({})
    context, entry = _snapshot()
    assert entry is None and context["model_id"] == "m-1"
    assert server.calls[0] == "search" and "create" in server.calls and server.calls[-1] == "finalize"


# --- what error_text accepts ----------------------------------------------------------------------


class _Coded(Exception):
    def __init__(self, code):
        super().__init__(f"{MESSAGE} {code}")
        self.error_code = code


@pytest.mark.parametrize("code", [SECRET, "permission_denied", "PERMISSION_DENIED " + URL, "", None, 403,
                                  "PERMISSION_DENIED\n", ["PERMISSION_DENIED"]])
def test_wi_m2_25_a_code_that_isnt_an_mlflow_error_code_is_left_out(code):
    assert error_text(_Coded(code)) == "_Coded"


def test_wi_m2_25_an_error_with_no_code_is_its_class_only():
    assert error_text(RuntimeError(MESSAGE)) == "RuntimeError"
    assert error_text(OSError(SECRET)) == "OSError"


def test_wi_m2_25_an_mlflow_exception_records_its_code():
    assert error_text(MlflowException(MESSAGE, error_code=mlflow.protos.databricks_pb2.FEATURE_DISABLED)) \
        == "MlflowException FEATURE_DISABLED"
    assert error_text(RestException({"error_code": "PERMISSION_DENIED", "message": MESSAGE})) \
        == "RestException PERMISSION_DENIED"


def test_wi_m2_25_error_codes_are_mlflows_own():
    """The copy is MLflow 3.11.1's ErrorCode enum, name for name: a code is stored only if it's one."""
    from mlflow.protos.databricks_pb2 import ErrorCode

    assert mlflow.__version__ == conventions.MLFLOW_VERSION
    assert conventions.ERROR_CODES == frozenset(ErrorCode.keys())


# --- through prepare: the run continues, and the stored text is the entry only ---------------------


def test_wi_m2_25_prepare_records_the_code_and_nothing_else(fake_mlflow, monkeypatch):
    """A refusal shaped like dev's (a RestException with a message holding a URL and a secret), raised
    by create_external_model during prepare: mlflow_errors holds the class and code, the run goes
    on, and no table holds any other text from the exception."""
    f = fake_mlflow()
    refusal = RestException({"error_code": "PERMISSION_DENIED", "message": MESSAGE})

    def refuse(**kw):
        raise refusal

    monkeypatch.setattr(mlflow, "create_external_model", refuse)
    w = _workspace()
    config = _cfg()
    run_phase("prepare", RUN_1, config, _start(w, config=config))
    (run,) = w.engine.table("runs").rows
    assert run["status"] == "running" and run["error"] is None
    assert json.loads(run["config_json"])["mlflow_errors"] == ["prepare.snapshot: RestException PERMISSION_DENIED"]
    assert "context_snapshot" not in json.loads(run["config_json"]) and f.runs
    every_row = json.dumps({name: t.rows for name, t in w.engine.tables.items()}, default=str)
    for text in (SECRET, URL, "does not have permission"):
        assert text not in every_row, f"{text!r} was stored"
