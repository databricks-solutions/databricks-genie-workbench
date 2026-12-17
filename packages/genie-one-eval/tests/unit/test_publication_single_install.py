"""Task 2A on one installation: an admin's app setting may stand in for the rollout file.

A dev installation with one app and one runner publishes when its newest ``publication_writer`` app setting is
``single_install``. Absent, unreadable or any other value is off. A protected wheel's rollout file, when present,
is still checked: the setting never overrides that evidence. The environment switch alone still marks nothing.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest
from genie_one_eval import app_settings as app
from genie_one_eval.jobs.entry import run_task
from genie_one_eval.pipeline import PublicationRolloutError, run_phase
from genie_one_eval.rules.published_results import PUBLICATION_SCHEMA_VERSION
from genie_one_eval.store.ddl import ensure_tables
from genie_one_eval.store.publication import (
    PUBLICATION_WRITER_ENV,
    PublicationSchemaIncompatibleError,
)

from .test_ts1_app_settings import Executor
from .test_wi_m1_08_job_phases import QS_PATH, RUN_1, _config, _start, _workspace

T0 = datetime(2026, 12, 16, 12, 0, tzinfo=UTC)


def _row(value, at=T0):
    return {"setting_key": app.PUBLICATION_WRITER, "value": value, "reads": None, "source": "app",
            "set_by": "admin@example.com", "set_at": at}


def test_the_setting_is_on_unless_the_newest_row_turns_it_off():
    assert app.read_publication_writer(Executor([_row("single_install")]), "main", "genie_one_eval") is True
    later_off = [_row("single_install"), _row(None, T0 + timedelta(minutes=1))]
    assert app.read_publication_writer(Executor(later_off), "main", "genie_one_eval") is False
    for value in ("true", "SINGLE_INSTALL", "single_install ", "on", ""):
        assert app.read_publication_writer(Executor([_row(value)]), "main", "genie_one_eval") is False, value
    assert app.read_publication_writer(Executor(), "main", "genie_one_eval") is True  # unset: on by default
    assert app.read_publication_writer(Executor(missing=True), "main", "genie_one_eval") is False  # no table yet


def _prepared(single_install: bool, provider=None, enabled: bool = True):
    w = _workspace()
    cfg = replace(_config(repeats=1), publication_writer_enabled=enabled)
    ensure_tables(w.engine, cfg.catalog, cfg.schema)
    services = _start(w, config=cfg)
    services.single_install_publication = single_install
    services.publication_rollout = provider
    return cfg, services


def test_a_single_install_setting_marks_the_run_without_a_rollout_file():
    cfg, services = _prepared(single_install=True)
    run_phase("prepare", RUN_1, cfg, services)
    assert services.store.get_run(RUN_1)["publication_required_version"] == PUBLICATION_SCHEMA_VERSION


def test_without_the_setting_an_enabled_writer_still_needs_the_rollout_file():
    cfg, services = _prepared(single_install=False)
    with pytest.raises(PublicationRolloutError, match="publication_rollout_unconfirmed"):
        run_phase("prepare", RUN_1, cfg, services)
    assert services.store.get_run(RUN_1)["publication_required_version"] is None


def test_the_setting_never_overrides_a_protected_wheels_rollout_evidence():
    def incompatible():
        raise ValueError("publication_rollout_stale")

    cfg, services = _prepared(single_install=True, provider=incompatible)
    with pytest.raises(PublicationRolloutError, match="publication_rollout_unconfirmed"):
        run_phase("prepare", RUN_1, cfg, services)
    assert services.store.get_run(RUN_1)["publication_required_version"] is None


def test_the_setting_alone_marks_nothing_when_the_writer_is_off():
    cfg, services = _prepared(single_install=True, enabled=False)
    run_phase("prepare", RUN_1, cfg, services)
    assert services.store.get_run(RUN_1)["publication_required_version"] is None


def _prepare_task(w):
    return run_task(
        "prepare",
        {"run_id": RUN_1, "catalog": "main", "schema": "genie_one_eval", "question_set_ref": QS_PATH,
         "repeats": "1", "concurrency": "2", "warehouse_id": "wh-1"},
        workspace_client=w,
    )


def _seed_setting(monkeypatch, value):
    """The fake SQL engine runs no app_settings INSERT: the job's read goes through the settings test's executor."""
    rows = [] if value is None else [_row(value)]
    reader = app.read_publication_writer
    seen = []

    def read(executor, catalog, schema):
        seen.append((catalog, schema))
        return reader(Executor(rows), catalog, schema)

    monkeypatch.setattr(app, "read_publication_writer", read)
    return seen


@pytest.mark.parametrize("value,marked", [("single_install", True), (None, True), ("on", False)])
def test_the_job_reads_the_setting_at_prepare(monkeypatch, value, marked):
    monkeypatch.delenv(PUBLICATION_WRITER_ENV, raising=False)
    w = _workspace()
    ensure_tables(w.engine, "main", "genie_one_eval")
    services = _start(w)
    seen = _seed_setting(monkeypatch, value)
    assert _prepare_task(w) == RUN_1
    assert seen == [("main", "genie_one_eval")]
    expected = PUBLICATION_SCHEMA_VERSION if marked else None
    assert services.store.get_run(RUN_1)["publication_required_version"] == expected


def test_a_single_install_prepare_adds_the_publication_storage_a_fresh_install_lacks():
    # Found on the 2026-12-16 fresh installs: bootstrap creates RUNTIME_TABLES only, so the first marked run failed.
    w = _workspace()
    cfg = replace(_config(repeats=1), publication_writer_enabled=True)
    services = _start(w, config=cfg)  # the runtime bootstrap only: no publication columns or tables
    services.single_install_publication = True
    run_phase("prepare", RUN_1, cfg, services)
    assert services.store.get_run(RUN_1)["publication_required_version"] == PUBLICATION_SCHEMA_VERSION


def test_without_the_setting_missing_publication_storage_still_fails_closed():
    w = _workspace()
    cfg = replace(_config(repeats=1), publication_writer_enabled=True)
    services = _start(w, config=cfg)
    services.publication_rollout = lambda: None  # a protected wheel's path: storage is a separate, explicit step
    with pytest.raises(PublicationSchemaIncompatibleError):
        run_phase("prepare", RUN_1, cfg, services)
