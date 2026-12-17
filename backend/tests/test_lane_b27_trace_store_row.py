""": Setup and access's "Answer traces can be saved" row,
app_sp.trace_store.write. One real, bounded probe trace, by the live ask's own path, decides it: ok when it is read back,
missing with reason trace_store_unreachable when the store's connection fails, unknown on anything else. Every MLflow
call is a fake here; no test reaches a workspace. Synthetic data only."""

from __future__ import annotations

import logging
import time

from backend.services import genie_one_eval_grants as grants
from backend.services import genie_one_eval_live_ask as live
from backend.tests._g1e_fakes import g1e  # noqa: F401 - a fixture
from backend.tests.test_wi_m2_35_grants import m2  # noqa: F401 - a fixture

FOLDER = "/Users/app-sp/genie-one-eval"
ROW = "app_sp.trace_store.write"


def test_w1c_a_trace_read_back_is_ok():
    written = []
    assert live.trace_store_check(FOLDER, probe=lambda folder: written.append(folder) or True) == ("ok", None)
    assert written == [FOLDER]


def test_w1c_a_refused_connection_to_the_store_is_missing_with_its_reason():
    def refused(folder):
        raise ConnectionError("[Errno 111] Connection refused")

    assert live.trace_store_check(FOLDER, probe=refused) == ("missing", live.TRACE_STORE_UNREACHABLE)


def test_w1c_mlflows_export_failing_on_the_store_during_the_probe_is_missing_with_its_reason():
    def export_fails(folder):
        live.watch_trace_export()
        record = logging.LogRecord("mlflow.tracing.export.mlflow_v3", logging.WARNING, __file__, 1,
                                   "Failed to send trace to MLflow backend: Max retries exceeded "
                                   "(Caused by NewConnectionError: [Errno 111] Connection refused)", (), None)
        live._WATCH.filter(record)
        return False  # nothing read back

    assert live.trace_store_check(FOLDER, probe=export_fails) == ("missing", live.TRACE_STORE_UNREACHABLE)


def test_w1c_anything_else_is_unknown_and_the_probe_is_bounded(monkeypatch):
    assert live.trace_store_check(None, probe=lambda folder: True) == ("unknown", None)  # no experiment folder
    assert live.trace_store_check(FOLDER, probe=lambda folder: False) == ("unknown", None)  # not read back

    def refused_otherwise(folder):
        raise PermissionError("not the store")

    assert live.trace_store_check(FOLDER, probe=refused_otherwise) == ("unknown", None)
    monkeypatch.setattr(live, "TRACE_STORE_PROBE_SECONDS", 0.2)

    def stuck(folder):
        time.sleep(2)
        return True

    started = time.monotonic()
    assert live.trace_store_check(FOLDER, probe=stuck) == ("unknown", None)
    assert time.monotonic() - started < 1.5


def test_w1c_the_real_probe_writes_and_reads_back_one_trace_in_the_chat_experiment(tmp_path):
    """The probe's own MLflow calls, on MLflow's local store (a tmp dir), never a workspace's. (api
    1.136): it writes and reads only, so the probe trace stays (no single-trace delete in Unity Catalog)."""
    import mlflow

    from genie_one_eval.tracing.experiment import experiment_path

    previous = mlflow.get_tracking_uri()
    mlflow.set_tracking_uri(f"sqlite:///{tmp_path}/mlflow.db")
    try:
        experiment_id = mlflow.create_experiment(experiment_path(FOLDER, live.SCOPE),
                                                 artifact_location=(tmp_path / "artifacts").as_uri())
        assert live.trace_store_check(FOLDER) == ("ok", None)
        assert len(mlflow.search_traces(locations=[experiment_id], return_type="list")) == 1  # It stays
    finally:
        mlflow.set_tracking_uri(previous)


def _row(rig) -> dict:
    response = rig.get("/config?refresh=true")
    assert response.status_code == 200, response.text
    return next(g for g in response.json()["grants"] if g["id"] == ROW)


def test_w1c_the_row_is_listed_on_an_m2_install_after_the_experiment_folder_and_reads_each_status(m2):  # noqa: F811
    ids = [g["id"] for g in m2.get("/config?refresh=true").json()["grants"]]
    assert ids.index(ROW) == ids.index("app_sp.experiment_folder.can_manage") + 1
    ok = _row(m2)
    assert (ok["status"], ok["reason"], ok["required"], ok["needed_for"]) == ("ok", None, False,
                                                                                ["answer traces can be saved"])
    m2.ws.trace_store = ("missing", live.TRACE_STORE_UNREACHABLE)
    missing = _row(m2)
    assert (missing["status"], missing["reason"]) == ("missing", "trace_store_unreachable")
    assert missing["grant_sql"] == grants.TRACE_STORE_INSTRUCTION
    m2.ws.trace_store = ("unknown", None)
    assert (_row(m2)["status"], _row(m2)["reason"]) == ("unknown", None)
    assert m2.get("/config?refresh=true").json()["can_start"] is True  # optional: never blocks Start


def test_w1c_an_m1_install_doesnt_list_it(g1e):  # noqa: F811
    from backend.tests._g1e_fakes import M1_JOB_PARAMETERS

    g1e.ws.job_parameters = list(M1_JOB_PARAMETERS)
    assert ROW not in [g["id"] for g in g1e.get("/config?refresh=true").json()["grants"]]


def test_w1c_the_probe_reads_the_jobs_experiment_folder(monkeypatch, m2):  # noqa: F811
    seen = []
    monkeypatch.setattr(grants, "trace_store_check", lambda settings: seen.append(settings.experiment_folder) or ("ok", None))
    _row(m2)
    assert seen == [FOLDER]
