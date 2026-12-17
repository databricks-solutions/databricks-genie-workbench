"""F-054 error-code review r2 (the lead's decision past the cap): MLflow's and the Databricks SDK's own
diagnostics are withheld at their source, and nothing else is hidden.

Both halves of the reviewer's check:
- Rejection: a refusal's message, URL and traceback reach no handler, whenever the handler was added (a
  late one with no re-entry; ``logging.basicConfig()`` called inside a step), and no stream, through
  MLflow's real code (a local REST server for the listing, create and finalize; MLflow's own
  ``DatabricksLoggedModelArtifactRepository`` for the upload and its SDK fallback).
- Visibility: the engine's own records, other libraries' records, crash tracebacks in the main thread and
  in a thread while MLflow diagnostics are being logged, and retained ``stdout.write``/``stderr.write``
  aliases all still work. That half runs in a child process on real pipes.

MLflow prints no refusal text to stdout on these paths: the REST client, exceptions and artifact
repositories call no ``print`` and write no stream; the tracking client's only stdout writes are the run
and experiment links at run end (no request text, and skipped in a Databricks notebook). The child process
shows it on its real stdout.
"""

import json
import logging
import os
import subprocess
import sys
import textwrap
from pathlib import Path
from types import SimpleNamespace

import pytest
from mlflow.exceptions import RestException
from mlflow.store.artifact.databricks_logged_model_artifact_repo import DatabricksLoggedModelArtifactRepository

from enum import Enum

from genie_one_eval import diagnostics, pipeline
from genie_one_eval.contracts import mlflow_conventions as conventions
from genie_one_eval.diagnostics import WITHHELD
from genie_one_eval.pipeline import error_text, run_phase

from .test_wi_m1_08_job_phases import RUN_1, _start, _workspace
from .test_wi_m2_03_datasets_and_experiment import _cfg, fake_mlflow  # noqa: F401 (the fixture)
from .test_wi_m2_25_error_codes import MESSAGE, SECRET, URL, _snapshot, local_store  # noqa: F401 (fixture)

LEAKS = (SECRET, URL, "cloud.databricks.com", "does not have permission")
UNRECOGNISED = (403, {"error_code": "SOME_SERVICE_SPECIFIC_CODE", "message": MESSAGE})  # MLflow warns for it
PACKAGE = Path(__file__).resolve().parents[2]


class Captured(logging.Handler):
    """Every record a handler is given: formatted (traceback included) and its raw parts."""

    def __init__(self):
        super().__init__(level=logging.DEBUG)
        self.setFormatter(logging.Formatter("%(name)s %(levelname)s %(message)s"))
        self.lines: list[str] = []
        self.raw: list[tuple] = []

    def emit(self, record):
        self.lines.append(self.format(record))
        self.raw.append((record.name, record.msg, record.args, record.exc_info, record.stack_info))


TREE_LOGGERS = ["mlflow", "mlflow.exceptions", "mlflow.store.artifact.databricks_tracking_artifact_repo",
                "databricks", "databricks.sdk"]


@pytest.fixture
def capture(capfd):
    """Handlers on root and on the MLflow and SDK loggers (MLflow's own doesn't propagate), every one at
    DEBUG so a leak would be emitted. Yields (texts, handlers): every captured text, records with their
    tracebacks and stdout and stderr at the fd level; and the handlers, to read raw records."""
    handlers, levels = [], {}
    for name in [""] + TREE_LOGGERS:
        lg = logging.getLogger(name)
        levels[name] = lg.level
        lg.setLevel(logging.DEBUG)
        h = Captured()
        lg.addHandler(h)
        handlers.append((lg, h))

    def texts():
        out, err = capfd.readouterr()
        return [line for _, h in handlers for line in h.lines] + [out, err]

    try:
        yield texts, [h for _, h in handlers]
    finally:
        for lg, h in handlers:
            lg.removeHandler(h)
        for name, level in levels.items():
            logging.getLogger(name).setLevel(level)


def _leaks(texts) -> list[str]:
    return [t[:100] for t in texts for leak in LEAKS if leak in t]


def _raw_is_withheld(handlers) -> list:
    """Every captured record from the trees holds the notice and nothing else (no args, exception, stack)."""
    return [r for h in handlers for r in h.raw if diagnostics.in_trees(r[0])
            and (r[1] != WITHHELD or r[2] != () or r[3] is not None or r[4] is not None)]


# --- rejection: the snapshot's calls, through MLflow's real code --------------------------------------


def test_wi_m2_25_the_engine_installs_the_boundary_at_start():
    """The engine's import installed it; each phase installs again, so every tree logger existing then
    carries the filter (the named ones here among them)."""
    assert diagnostics.installed()
    for name in TREE_LOGGERS:
        logging.getLogger(name)  # exists from here on, as when MLflow or the SDK imports its module
    diagnostics.install()
    existing = [n for n, lg in logging.Logger.manager.loggerDict.items()
                if isinstance(lg, logging.Logger) and diagnostics.in_trees(n)]
    assert set(TREE_LOGGERS) <= set(existing)
    assert [n for n in existing if diagnostics.FILTER not in logging.getLogger(n).filters] == []


def test_wi_m2_25_a_phase_puts_the_filter_on_tree_loggers_created_since(fake_mlflow):
    late = logging.getLogger("mlflow.created_after_start_by_an_import")
    assert diagnostics.FILTER not in late.filters
    fake_mlflow()
    w = _workspace()
    config = _cfg()
    run_phase("prepare", RUN_1, config, _start(w, config=config))
    assert diagnostics.FILTER in late.filters


@pytest.mark.parametrize("call", ["search", "create", "finalize"])
def test_wi_m2_25_a_diagnostic_refusal_reaches_no_handler_or_stream(local_store, capture, call):
    texts, handlers = capture
    server = local_store({call: UNRECOGNISED})
    context, entry = _snapshot()
    assert entry == "prepare.snapshot: RestException INTERNAL_ERROR" and call in server.calls
    found = texts()
    assert _leaks(found) == [] and not any("SOME_SERVICE_SPECIFIC_CODE" in t for t in found)
    assert any(WITHHELD in t for t in found), "MLflow's warning wasn't logged at all: nothing was tested"
    assert _raw_is_withheld(handlers) == []


class _RefusingSdkRepo:
    """The SDK half of MLflow's logged-model artifact repository, refusing like the SDK would."""

    def log_artifacts(self, local_dir, artifact_path=None):
        raise RuntimeError(MESSAGE)

    def log_artifact(self, local_file, artifact_path=None):
        raise RuntimeError(MESSAGE)


class _WorkingFallback:
    def __init__(self):
        self.uploads = []

    def log_artifacts(self, local_dir, artifact_path=None):
        self.uploads.append(local_dir)


def _artifact_repo():
    """MLflow's own DatabricksLoggedModelArtifactRepository: its SDK half refusing through an ordinary
    method, its fallback working, so the fallback's DEBUG log (with the traceback) is MLflow's real one."""
    repo = object.__new__(DatabricksLoggedModelArtifactRepository)
    repo.databricks_sdk_repo = _RefusingSdkRepo()
    repo.databricks_artifact_repo = _WorkingFallback()
    return repo


@pytest.fixture
def artifact_repo(monkeypatch):
    from mlflow.tracking._tracking_service.client import TrackingServiceClient

    repo = _artifact_repo()
    monkeypatch.setattr(TrackingServiceClient, "_get_artifact_repo", lambda self, *a, **kw: repo)
    return repo


def test_wi_m2_25_the_artifact_fallbacks_traceback_reaches_no_handler(local_store, capture, artifact_repo):
    texts, handlers = capture
    local_store({})
    context, entry = _snapshot()
    assert entry is None and context["model_id"] == "m-1" and artifact_repo.databricks_artifact_repo.uploads
    found = texts()
    assert _leaks(found) == [] and not any("Traceback" in t for t in found)
    assert any(WITHHELD in t for t in found), "the fallback's DEBUG record wasn't logged: nothing was tested"
    assert _raw_is_withheld(handlers) == []


def test_wi_m2_25_the_artifact_upload_refused_both_ways_records_the_class_only(local_store, capture, artifact_repo):
    texts, _ = capture
    artifact_repo.databricks_artifact_repo = _RefusingSdkRepo()
    local_store({})
    context, entry = _snapshot()
    assert entry == "prepare.snapshot: RuntimeError" and "model_id" not in context
    assert _leaks(texts()) == []


def _in_the_listing(monkeypatch, before):
    """Run ``before()`` inside the snapshot's listing, then the real listing (a step's middle)."""
    import genie_one_eval.versions.snapshot as snapshot

    real = snapshot._search

    def search(*args, **kwargs):
        before()
        return real(*args, **kwargs)

    monkeypatch.setattr(snapshot, "_search", search)


def test_wi_m2_25_a_handler_added_inside_a_step_without_re_entry_gets_no_diagnostic(local_store, capture,
                                                                                  monkeypatch):
    texts, _ = capture
    late = Captured()
    _in_the_listing(monkeypatch, lambda: logging.getLogger("mlflow").addHandler(late))
    try:
        local_store({"create": UNRECOGNISED})  # the warning comes after the handler was added
        _, entry = _snapshot()
    finally:
        logging.getLogger("mlflow").removeHandler(late)
    assert entry == "prepare.snapshot: RestException INTERNAL_ERROR"
    assert late.lines and all(WITHHELD in line for line in late.lines), "the late handler got nothing"
    assert _leaks(late.lines + texts()) == []


def test_wi_m2_25_basic_config_inside_a_step_gets_no_diagnostic_and_stays_usable(local_store, capture,
                                                                                 monkeypatch, tmp_path):
    texts, _ = capture
    log_file = tmp_path / "configured.log"
    root = logging.getLogger()
    kept = list(root.handlers)

    def configure():
        logging.basicConfig(filename=str(log_file), level=logging.DEBUG, force=True)
        logging.getLogger("databricks.sdk").debug("request to %s refused: %s", URL, MESSAGE,
                                                  exc_info=RuntimeError(SECRET))

    _in_the_listing(monkeypatch, configure)
    try:
        local_store({"search": UNRECOGNISED})
        _snapshot()
        logging.getLogger("genie_one_eval.probe").warning("the engine's record after the step")
        for h in root.handlers:
            h.flush()
        written = log_file.read_text()
    finally:
        for h in list(root.handlers):
            root.removeHandler(h)
            h.close()
        for h in kept:
            root.addHandler(h)
    assert WITHHELD in written and "the engine's record after the step" in written
    assert _leaks([written] + texts()) == [] and "Traceback" not in written


def test_wi_m2_25_a_tree_logger_created_after_start_is_withheld(capture):
    texts, handlers = capture
    late = logging.getLogger("mlflow.a_module_imported_mid_call")
    assert diagnostics.FILTER not in late.filters  # created after install: the record factory covers it
    late.error("refused: %s at %s", MESSAGE, URL, exc_info=RuntimeError(SECRET), stack_info=True)
    assert _leaks(texts()) == [] and _raw_is_withheld(handlers) == []


def test_wi_m2_25_a_logger_created_after_start_keeps_the_filter_after_its_first_record(capture):
    """Its first record goes through the factory, which puts the filter on it; a later record made outside
    the factory (a queue handler's ``makeLogRecord``) is then withheld by that filter."""
    texts, handlers = capture
    late = logging.getLogger("mlflow.another_module_imported_mid_call")
    late.warning("first")
    assert diagnostics.FILTER in late.filters
    late.handle(logging.makeLogRecord({"name": late.name, "levelno": logging.WARNING, "levelname": "WARNING",
                                       "msg": f"{MESSAGE} {URL}", "args": ()}))
    assert _leaks(texts()) == [] and _raw_is_withheld(handlers) == []

def test_wi_m2_25_a_record_made_outside_the_factory_is_withheld_by_the_loggers_filter(capture):
    texts, handlers = capture
    try:  # makeLogRecord calls the record factory with no logger name: the factory must take it
        record = logging.makeLogRecord({"name": "mlflow.exceptions", "levelno": logging.WARNING,
                                        "levelname": "WARNING", "msg": f"{MESSAGE} {URL}", "args": ()})
        outcome = "made"
    except Exception as exc:
        outcome = f"the factory raised {type(exc).__name__}"
    assert outcome == "made"
    logging.getLogger("mlflow.exceptions").handle(record)
    assert _leaks(texts()) == [] and _raw_is_withheld(handlers) == []


# --- visibility: nothing else is hidden ------------------------------------------------------------


@pytest.mark.parametrize("name", ["genie_one_eval.pipeline", "mlflowery.helper", "databricks_like.lib",
                                  "urllib3_extra.helper", "requestsish.lib", "botocore.endpoint", "pydantic.main"])
def test_wi_m2_25_records_outside_the_trees_are_untouched(capture, name):
    """The engine's records and other libraries' records stay visible, near-miss names included
    (F-048 review r1: only the HTTP transport's trees join the withheld set, not one more name)."""
    texts, _ = capture
    logging.getLogger(name).error("visible line %s", "kept")
    assert any("visible line kept" in t for t in texts())


@pytest.mark.parametrize("name", ["urllib3", "urllib3.connectionpool", "urllib3.util.retry", "requests",
                                  "requests.adapters"])
def test_wi_m2_25_the_http_transports_records_are_withheld(capture, name):
    """F-048 review r1 P1: urllib3 logs each request's method and URL path at DEBUG."""
    texts, _ = capture
    logging.getLogger(name).warning('"GET %s HTTP/1.1" 200', "/api/2.1/unity-catalog/tables/main.secret.t")
    found = texts()
    assert found and all("main.secret.t" not in t and "/api/" not in t for t in found)
    assert any(diagnostics.WITHHELD in t for t in found)


def test_wi_m2_25_http_clients_debug_print_is_a_fixed_notice(capsys):
    """http.client prints its debug output with print, its only path: shadowed by a fixed notice."""
    import http.client

    diagnostics.install()
    assert http.client.print is diagnostics.http_client_print
    http.client.print("send:", repr(b"GET /api/2.1/unity-catalog/tables/main.secret.t HTTP/1.1"))
    out = capsys.readouterr().out
    assert diagnostics.HTTP_CLIENT_WITHHELD in out and "main.secret.t" not in out and "/api/" not in out
    print("an ordinary print", "stays")  # the built-in print elsewhere is untouched
    assert "an ordinary print stays" in capsys.readouterr().out


def test_wi_m2_25_install_twice_changes_nothing():
    factory = logging.getLogRecordFactory()
    diagnostics.install()
    assert logging.getLogRecordFactory() is factory
    assert logging.getLogger("mlflow.exceptions").filters.count(diagnostics.FILTER) == 1


CHILD = textwrap.dedent('''
    import logging, sys, threading, time
    out_write, err_write = sys.stdout.write, sys.stderr.write   # retained aliases, bound before the engine
    from genie_one_eval import pipeline                          # installs the boundary
    from tests.unit import test_wi_m2_25_error_codes as t
    import mlflow
    logging.basicConfig(level=logging.DEBUG, stream=sys.stderr)
    for name in ("mlflow", "mlflow.exceptions", "databricks"):
        logging.getLogger(name).setLevel(logging.DEBUG)
    server = t.LocalMlflow({"create": (403, {"error_code": "SOME_SERVICE_SPECIFIC_CODE", "message": t.MESSAGE})},
                           "file://" + sys.argv[1])
    mlflow.set_tracking_uri(server.__enter__())
    context, entry = t._snapshot()
    out_write("ENTRY " + entry + "\\n")
    logging.getLogger("genie_one_eval.probe").warning("ENGINE-RECORD-VISIBLE")
    err_write("ALIAS-WRITE-VISIBLE\\n")
    import warnings
    warnings.warn("WARNING-VISIBLE", UserWarning)              # no pytest here: shown the default way
    stop = threading.Event()
    def diagnose():                                              # MLflow diagnostics during the crashes
        while not stop.is_set():
            logging.getLogger("mlflow.exceptions").warning("refused %s", t.MESSAGE)
            time.sleep(0.001)
    def crash():
        raise RuntimeError("THREAD-CRASH-VISIBLE")
    threading.Thread(target=diagnose, daemon=True).start()
    worker = threading.Thread(target=crash)
    worker.start(); worker.join()
    time.sleep(0.05)
    raise RuntimeError("MAIN-CRASH-VISIBLE")
''')


def test_wi_m2_25_crashes_engine_records_and_stream_aliases_stay_visible_on_real_pipes(tmp_path):
    """The child process: a refusal through MLflow's real REST client, then a thread's crash and the main
    thread's crash while another thread logs MLflow diagnostics. Real stdout and stderr pipes."""
    script = tmp_path / "child.py"
    script.write_text(CHILD)
    (tmp_path / "artifacts").mkdir()
    env = {**os.environ, "PYTHONPATH": f"{PACKAGE / 'src'}:{PACKAGE}",
           "MLFLOW_HTTP_REQUEST_MAX_RETRIES": "0"}
    env.pop("MLFLOW_TRACKING_URI", None)
    done = subprocess.run([sys.executable, str(script), str(tmp_path / "artifacts")], cwd=PACKAGE, env=env,
                          capture_output=True, text=True, timeout=180)
    out, err = done.stdout, done.stderr
    assert done.returncode == 1, (done.returncode, err[-400:])
    assert "ENTRY prepare.snapshot: RestException INTERNAL_ERROR" in out
    for visible in ("MAIN-CRASH-VISIBLE", "THREAD-CRASH-VISIBLE", "ENGINE-RECORD-VISIBLE", "ALIAS-WRITE-VISIBLE",
                    "WARNING-VISIBLE"):
        assert visible in err, f"{visible} is hidden"
    assert err.count("Traceback (most recent call last)") >= 2  # both crashes' tracebacks
    assert WITHHELD in err  # MLflow's records are there, withheld
    assert [leak for leak in LEAKS if leak in out + err] == []


# --- the other run-time MLflow steps: the same source boundary --------------------------------------


def _mlflow_diagnostics(what):
    """A stand-in for an MLflow step on a refusal: MLflow's and the SDK's loggers (one made mid-call),
    then a RestException with an unrecognised code (MLflow's own warning) raised."""
    def step(*args, **kwargs):
        logging.getLogger("mlflow.tracking.fluent").warning("refused: %s", MESSAGE)
        logging.getLogger("databricks.sdk").debug("request to %s failed", URL, exc_info=RuntimeError(SECRET))
        logging.getLogger(f"mlflow.made_during_{what}").error(MESSAGE)
        raise RestException(UNRECOGNISED[1])
    return step


@pytest.mark.parametrize("step, at", [("ensure_experiment", "experiment"), ("read_pinned", "dataset_pin"),
                                      ("open_run", "run")])
def test_wi_m2_25_prepares_mlflow_steps_leave_nothing_in_handlers(fake_mlflow, capture, monkeypatch, step, at):
    import genie_one_eval.datasets.mlflow_uc as uc
    import genie_one_eval.scorers.run as scorers_run
    import genie_one_eval.tracing.experiment as experiment

    texts, handlers = capture
    fake_mlflow()
    module = {"ensure_experiment": experiment, "read_pinned": uc, "open_run": scorers_run}[step]
    monkeypatch.setattr(module, step, _mlflow_diagnostics(step))
    w = _workspace()
    config = _cfg()
    with pytest.raises(pipeline.PreflightError) as stopped:
        run_phase("prepare", RUN_1, config, _start(w, config=config))
    (run,) = w.engine.table("runs").rows
    assert run["error"] == f"prepare: mlflow_unavailable:{at} RestException" and stopped.value.__suppress_context__
    assert _leaks(texts()) == [] and _raw_is_withheld(handlers) == []


def test_wi_m2_25_asks_trace_leaves_nothing_in_handlers(capture, monkeypatch):
    import genie_one_eval.tracing.build as build

    texts, handlers = capture

    def record_trace_outcome(obs, q, run):  # The trace path's call (record_trace is its wrapper over this)
        try:
            _mlflow_diagnostics("trace")()
        except RestException:
            return obs, None  # the trace path never raises
        return obs, None

    monkeypatch.setattr(build, "record_trace_outcome", record_trace_outcome)
    obs = SimpleNamespace()
    from genie_one_eval.tracing.build import record_trace  # The trace path (grade's _synced builds through it)

    assert record_trace(obs, None, SimpleNamespace()) is obs
    assert _leaks(texts()) == [] and _raw_is_withheld(handlers) == []


@pytest.mark.parametrize("step", ["resync", "evaluate"])
def test_wi_m2_25_grades_mlflow_boundary_leaves_nothing_in_handlers(capture, monkeypatch, step):
    import genie_one_eval.scorers.run as scorers_run

    texts, handlers = capture
    w = _workspace()
    s = _start(w)
    if step == "resync":
        monkeypatch.setattr(pipeline, "_synced", _mlflow_diagnostics("resync"))
    else:
        monkeypatch.setattr(pipeline, "_synced", lambda *a, **kw: {})
        monkeypatch.setattr(scorers_run, "evaluate_run", _mlflow_diagnostics("evaluate"))
    scores = pipeline._mlflow_after_scores(RUN_1, _cfg(), [], {}, ["kept"],
                                           SimpleNamespace(experiment_id="1", model_id=None), s)
    assert scores == ["kept"]
    (run,) = w.engine.table("runs").rows
    assert json.loads(run["config_json"])["mlflow_errors"] == [f"grade.{step}: RestException"]
    assert _leaks(texts()) == [] and _raw_is_withheld(handlers) == []


# --- round 1 P1 (closed; the formatter is unchanged): the written code is the allow-list's own string ---


class ServiceCode(str, Enum):
    PERMISSION_DENIED = "PERMISSION_DENIED"


class _Coded(Exception):
    def __init__(self, code):
        super().__init__("refused")
        self.error_code = code


class _Sly(str):
    def __str__(self):
        return f"{SECRET} {URL}"

    def __format__(self, spec):
        return f"{SECRET} {URL}"


class _Unreadable(Exception):
    @property
    def error_code(self):
        raise RuntimeError(SECRET)


@pytest.mark.parametrize("code", [ServiceCode.PERMISSION_DENIED, _Sly("PERMISSION_DENIED")])
def test_wi_m2_25_a_str_subclass_equal_to_a_listed_code_is_left_out(code):
    assert error_text(_Coded(code)) == "_Coded"


def test_wi_m2_25_a_code_that_cant_be_read_is_left_out():
    try:
        text = error_text(_Unreadable())
    except Exception as exc:  # error_text must never raise: the snapshot's catch would then fail
        text = f"raised {type(exc).__name__}"
    assert text == "_Unreadable"


def test_wi_m2_25_the_written_code_is_the_allow_lists_own_string():
    code = "".join(["PERMISSION", "_", "DENIED"])  # equal, but not the same object
    text = error_text(_Coded(code))
    assert text == "_Coded PERMISSION_DENIED" and type(text) is str
    assert set(pipeline._CANONICAL_CODES) == set(conventions.ERROR_CODES)
    assert all(k is v for k, v in pipeline._CANONICAL_CODES.items())


@pytest.mark.parametrize("code", [ServiceCode.PERMISSION_DENIED, _Sly("PERMISSION_DENIED")])
def test_wi_m2_25_a_str_enum_code_through_prepare_records_the_class_only(fake_mlflow, monkeypatch, code):
    """Round 1's reproduction: a str Enum member raised by create_external_model during prepare."""
    import mlflow

    f = fake_mlflow()

    def refuse(**kw):
        raise _Coded(code)

    monkeypatch.setattr(mlflow, "create_external_model", refuse)
    w = _workspace()
    config = _cfg()
    run_phase("prepare", RUN_1, config, _start(w, config=config))
    (run,) = w.engine.table("runs").rows
    assert json.loads(run["config_json"])["mlflow_errors"] == ["prepare.snapshot: _Coded"]
    every_row = json.dumps({name: t.rows for name, t in w.engine.tables.items()}, default=str)
    assert "ServiceCode" not in every_row and SECRET not in every_row and f.runs
