"""The installer still offers the trace table at install, and writes it to the app's
settings row (uc 1.74 app_settings, source installer) as well as app.yaml; both installers take this one step
(g1e_access.run_g1e_access_steps), so they agree. The view template has one home (genie_one_eval.app_settings), which
the installer imports, never copies. Synthetic names only."""

from __future__ import annotations

from types import SimpleNamespace

from genie_one_eval import app_settings as app
from scripts.deploy_lib import g1e_access


def test_ts1_the_installers_view_plan_is_the_apps_one_template():
    assert g1e_access.trace_view_plan is app.trace_view_plan
    assert g1e_access.TRACE_VIEW_TEMPLATE is app.TRACE_VIEW_TEMPLATE
    assert g1e_access.grants_for_view is app.grants_for_view


def test_ts1_the_installer_writes_the_setting_row_with_what_app_yaml_takes(monkeypatch):
    ran: list[str] = []
    monkeypatch.setattr(g1e_access, "sql_exec", lambda w, warehouse_id, statement, **kw: ran.append(statement) or {})
    cfg = SimpleNamespace(catalog="main", g1e_trace_table="main.demo.trace_spans", warehouse_id="wh")
    said: list[str] = []
    g1e_access.save_trace_setting(object(), cfg, reads="main.genie_one_eval.g1e_genie_one_trace",
                                  admin="admin@example.com", status=said.append)
    assert ran[0].startswith("CREATE TABLE IF NOT EXISTS `main`.`genie_one_eval`.`app_settings`")
    insert = ran[1]
    assert insert.startswith("INSERT INTO `main`.`genie_one_eval`.`app_settings`")
    for literal in ("'trace_table'", "'main.demo.trace_spans'", "'main.genie_one_eval.g1e_genie_one_trace'",
                    "'installer'", "'admin@example.com'"):
        assert literal in insert
    assert any("settings" in line for line in said)


def test_ts1_an_install_with_no_trace_table_writes_an_off_row(monkeypatch):
    ran: list[str] = []
    monkeypatch.setattr(g1e_access, "sql_exec", lambda w, warehouse_id, statement, **kw: ran.append(statement) or {})
    cfg = SimpleNamespace(catalog="main", g1e_trace_table="", warehouse_id="wh")
    g1e_access.save_trace_setting(object(), cfg, reads="", admin="admin@example.com", status=lambda m: None)
    assert "NULL, NULL, 'installer'" in ran[1]


def test_ts1_a_failed_write_is_left_for_the_admin_and_never_stops_the_install(monkeypatch):
    def refuse(w, warehouse_id, statement, **kw):
        raise RuntimeError("SQL statement failed (FAILED): PERMISSION_DENIED")

    monkeypatch.setattr(g1e_access, "sql_exec", refuse)
    said: list[str] = []
    cfg = SimpleNamespace(catalog="main", g1e_trace_table="main.demo.trace_spans", warehouse_id="wh")
    g1e_access.save_trace_setting(object(), cfg, reads="main.genie_one_eval.g1e_genie_one_trace",
                                  admin="admin@example.com", status=said.append)
    assert any("Settings" in line for line in said)  # the app's Settings sets it instead
