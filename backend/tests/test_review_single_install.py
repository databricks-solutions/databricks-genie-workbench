"""Task 6A on one installation: the dedicated Advisor without an entitlement table.

The readback accepts serving views built without the caller-entitlement table only when the single installation's
mode is explicit. The deployment adapter builds the existing AdvisorDeployment from the admin's advisor_binding and
fails closed on any mismatch. Real SDK, HTTP intercepted; synthetic values only.
"""

from __future__ import annotations

import json
import time
from types import SimpleNamespace

import pytest
from databricks.sdk.errors import PermissionDenied
from genie_one_eval.store.advisor_views import build_advisor_view_ddls

from backend.services.genie_one_eval_chat import (
    review_qualification,
    review_single_install,
)
from backend.services.genie_one_eval_chat.review_binding import inspect_advisor_binding
from backend.services.genie_one_eval_chat.review_qualification import ViewerEvidence
from backend.tests.test_review_binding import (  # noqa: F401 - fixtures
    diagnostics_off,
    inspection,
)
from scripts.deploy_lib import g1e_advisor


def _without_entitlement(meta, args):
    views = build_advisor_view_ddls(
        engine_catalog="demo", engine_schema="genie_one_eval", serving_catalog="demo",
        serving_schema="serving", entitlement_table=None, access_group="readers",
    )
    for identifier, table in meta["tables"].items():
        table["view_definition"] = views[identifier.split(".")[-1]].split(" AS\n", 1)[1]
    return {**args, "entitlement_table": None}


def test_single_install_reads_back_views_without_an_entitlement_table(inspection):  # noqa: F811 - fixture
    meta, _, args = inspection
    single = _without_entitlement(meta, args)
    assert inspect_advisor_binding(**single, single_install=True) is not None
    # Never without the explicit mode, and never the entitlement build's views in single-install mode.
    assert inspect_advisor_binding(**single) is None
    assert inspect_advisor_binding(**{**single, "entitlement_table": ""}, single_install=False) is None


def test_single_install_still_requires_the_exact_views(inspection):  # noqa: F811 - fixture
    meta, _, args = inspection
    assert inspect_advisor_binding(**{**args, "entitlement_table": None}, single_install=True) is None
    single = _without_entitlement(meta, args)
    first = next(iter(meta["tables"].values()))
    first["view_definition"] = first["view_definition"].replace("current_user()", "session_user()", 1)
    assert "session_user()" in first["view_definition"]
    assert inspect_advisor_binding(**single, single_install=True) is None


SETTINGS = SimpleNamespace(enabled=True, configured=True, catalog="demo", schema="genie_one_eval", group="readers")


@pytest.fixture
def single(inspection, monkeypatch):  # noqa: F811 - fixture
    meta, _calls, args = inspection
    _without_entitlement(meta, args)
    config = args["config"]
    binding = {"agent_id": config.agent_id, "warehouse_id": config.warehouse_id, "serving_schema": "serving",
               "volume_path": "/Volumes/demo/serving/guide", "definition_hash": config.definition_hash,
               "manifest_hash": config.manifest_hash}
    clock = {"now": int(time.time())}
    monkeypatch.setattr(review_qualification, "load_settings", lambda: SETTINGS)
    monkeypatch.setattr(review_qualification, "in_databricks_app", lambda: True)
    monkeypatch.setattr(review_qualification, "time", lambda: clock["now"])
    selected = []

    def build(**over):
        kwargs = {"sp": args["workspace"], "settings": SETTINGS, "binding": binding, "clock": lambda: clock["now"],
                  "select_views": lambda obo, wh, sql: selected.append((wh, sql))}
        return review_single_install.build_single_install_deployment(**{**kwargs, **over})

    return meta, binding, clock, selected, build


class Viewer:
    """A delegated client's three reads; each can be denied."""

    def __init__(self, token="viewer-token", deny=()):
        self.config = SimpleNamespace(token=token, host="https://advisor-test.invalid")
        self.deny, self.reads = set(deny), []

        def me():
            self.reads.append("me")
            return SimpleNamespace(user_name="Viewer@Example.com")

        def get_space(space_id):
            self.reads.append("agent")
            if "agent" in self.deny:
                raise PermissionDenied("denied")
            return SimpleNamespace(space_id=space_id)

        def metadata(path):
            self.reads.append("volume")
            if "volume" in self.deny:
                raise PermissionDenied("denied")

        self.current_user = SimpleNamespace(me=me)
        self.genie = SimpleNamespace(get_space=get_space)
        self.files = SimpleNamespace(get_directory_metadata=metadata)


def test_the_binding_becomes_a_qualified_deployment(single):
    _, binding, clock, selected, build = single
    deployment = build()
    assert deployment is not None and deployment.valid_inputs()
    assert deployment.checked_readback() is not None
    assert deployment.approval.access_group == "readers" and deployment.approval.engine_catalog == "demo"
    viewer = Viewer()
    evidence = deployment.current_viewer(viewer)
    assert isinstance(evidence, ViewerEvidence) and evidence.obo is viewer
    access = evidence.access
    assert (access.viewer, access.genie_scope, access.agent_allowed, access.views_allowed, access.volume_readable) == (
        "viewer@example.com", True, True, True, True)
    assert access.managed_revision == deployment.approval.expected.revision
    assert deployment.approval.accepts(evidence, clock["now"])
    [(warehouse, sql)] = selected
    assert warehouse == binding["warehouse_id"] and sql.count("WHERE 1 = 0") == 4


def test_a_viewer_is_rechecked_after_its_cache_expires(single):
    _, _, clock, _selected, build = single
    deployment = build()
    viewer = Viewer()
    deployment.current_viewer(viewer)
    deployment.current_viewer(viewer)
    assert viewer.reads.count("agent") == 1
    clock["now"] += review_single_install.VIEWER_TTL_S
    viewer.deny.add("agent")
    assert deployment.current_viewer(viewer) is None


def test_a_denied_agent_or_view_is_no_viewer_and_a_denied_volume_is_results_only(single):
    _, _, _, _, build = single
    assert build().current_viewer(Viewer(deny={"agent"})) is None

    def no_select(obo, wh, sql):
        raise PermissionDenied("no SELECT")

    assert build(select_views=no_select).current_viewer(Viewer()) is None
    evidence = build().current_viewer(Viewer(deny={"volume"}))
    assert evidence is not None and evidence.access.volume_readable is False


@pytest.mark.parametrize("field,value", [
    ("definition_hash", "e" * 64), ("manifest_hash", "e" * 64), ("serving_schema", "genie_one_eval"),
    ("serving_schema", "other_serving"),
])
def test_any_binding_mismatch_leaves_the_advisor_off(single, field, value):
    _, binding, _, _, build = single
    assert build(binding={**binding, field: value}) is None


def test_an_installed_agent_that_differs_leaves_the_advisor_off(single):
    meta, _, _, _, build = single
    meta["agent"]["title"] = "Another agent"
    assert build() is None


def test_a_later_denial_or_drift_turns_the_advisor_off_at_the_next_refresh(single):
    meta, _, clock, _, build = single
    deployment = build()
    meta["agent"]["title"] = "Another agent"
    assert deployment.checked_readback() is not None  # within the refresh window
    clock["now"] += review_single_install.REFRESH_S
    assert deployment.checked_readback() is None


def test_install_supplies_nothing_without_a_binding(monkeypatch):
    app = SimpleNamespace(state=SimpleNamespace())
    monkeypatch.setattr("backend.services.genie_one_eval_settings.load_settings", lambda: SETTINGS)
    monkeypatch.setattr("genie_one_eval.app_settings.read_advisor_binding", lambda *a: None)
    monkeypatch.setattr("backend.services.auth.get_service_principal_client", lambda: pytest.fail("no client"))
    review_single_install.install_single_install_deployment(app)
    assert getattr(app.state, "advisor_deployment", None) is None


class Recorder:
    def __init__(self, existing=()):
        self.statements, self.uploads, self.deleted, self.permissions = [], {}, [], []
        self.existing = list(existing)
        self.files = SimpleNamespace(
            list_directory_contents=lambda path: [SimpleNamespace(name=n) for n in self.existing],
            delete=lambda path: self.deleted.append(path),
            upload=lambda path, body, overwrite: self.uploads.__setitem__(path, body.read()),
        )
        self.genie = SimpleNamespace(create_space=self.create, update_space=lambda *a, **k: pytest.fail("no update"))
        self.permissions = SimpleNamespace(update=lambda kind, oid, access_control_list: self.granted.append(
            (kind, oid, access_control_list)))
        self.granted = []

    def create(self, warehouse_id, serialized_space, **kwargs):
        self.created = (warehouse_id, serialized_space, kwargs)
        return SimpleNamespace(space_id="a" * 32)


def test_provisioning_creates_the_views_guide_agent_grants_and_binding(inspection):  # noqa: F811 - fixture
    _, _, args = inspection
    ws = Recorder(existing=["stale.md"])
    binding = g1e_advisor.provision_advisor(
        ws=ws, execute=ws.statements.append, catalog="demo", warehouse_id="b" * 16, app_sp="sp-application-id",
        access_group="readers", guide_files=args["guide_files"],
    )
    volume = "/Volumes/demo/genie_one_eval_advisor/advisor_guide"
    assert binding["agent_id"] == "a" * 32 and binding["volume_path"] == volume
    assert ws.deleted == [f"{volume}/stale.md"]
    assert ws.uploads == {f"{volume}/{name}": data for name, data in args["guide_files"].items()}
    views = [s for s in ws.statements if s.startswith("CREATE OR REPLACE VIEW")]
    assert len(views) == 4 and all("genie_one_eval_advisor" in v for v in views)
    assert any(s.startswith("GRANT USE SCHEMA, SELECT ON SCHEMA") for s in ws.statements)
    assert any(s.startswith("GRANT READ VOLUME") for s in ws.statements)
    [(kind, agent, acl)] = ws.granted
    assert (kind, agent, acl[0].service_principal_name) == ("genie", "a" * 32, "sp-application-id")
    [insert] = [s for s in ws.statements if s.startswith("INSERT INTO")]
    assert "'advisor_binding'" in insert and binding["definition_hash"] in insert


class Installer(Recorder):
    """The full install's view of a workspace: the tables the app made, the last binding, and an existing Agent."""

    def __init__(self, *, tables=g1e_advisor.VIEW_SOURCES, binding=None, agent_exists=True, fail_on=None):
        super().__init__()
        self.tables, self.binding, self.fail_on, self.updated = set(tables), binding, fail_on, None
        self.genie = SimpleNamespace(
            create_space=self.create, update_space=self.update,
            get_space=lambda agent_id: SimpleNamespace(space_id=agent_id) if agent_exists else pytest.fail("gone"))
        self.current_user = SimpleNamespace(me=lambda: SimpleNamespace(user_name="admin@example.com"))

    def update(self, agent_id, **kwargs):
        self.updated = agent_id

    def execute(self, statement):
        self.statements.append(statement)
        if self.fail_on and self.fail_on in statement:
            raise RuntimeError(f"PERMISSION_DENIED: {self.fail_on}")
        if "information_schema.tables" in statement:
            return {"result": {"data_array": [[t] for t in sorted(self.tables)]}}
        if statement.startswith("SELECT value FROM"):
            return {"result": {"data_array": [[json.dumps(self.binding)]] if self.binding else []}}
        return {}


def _setup(ws, args, group="Eval Readers", **kwargs):
    lines = []
    changed = g1e_advisor.setup_advisor(
        ws, catalog="demo", warehouse_id="b" * 16, app_sp="sp-application-id", access_group=group,
        status=lines.append, execute=ws.execute, revision="abc123", **kwargs)
    return changed, lines


def test_a_full_install_sets_up_the_advisor_and_asks_for_one_restart(inspection, monkeypatch):  # noqa: F811
    _, _, args = inspection
    monkeypatch.setattr(g1e_advisor, "guide_files", lambda revision: args["guide_files"])
    ws = Installer()
    changed, lines = _setup(ws, args)
    assert changed is True  # a new binding: the app reads it at its next start
    assert ws.created and any("Advisor created" in line for line in lines)
    # The Eval access group (as typed) gets what each viewer's check needs; the views gate rows by the
    # lower-cased name the app reads.
    for statement in g1e_advisor.viewer_grants("demo", "Eval Readers"):
        assert statement in ws.statements
    assert [(k, a[0].group_name, a[0].permission_level.value) for k, _, a in ws.granted if a[0].group_name] == [
        ("genie", "Eval Readers", "CAN_RUN"), ("warehouses", "Eval Readers", "CAN_USE")]
    views = [s for s in ws.statements if s.startswith("CREATE OR REPLACE VIEW")]
    assert views and all("eval readers" in v for v in views)


def test_the_views_owner_reads_every_engine_table_the_views_read_before_they_are_created(inspection, monkeypatch):  # noqa: F811
    import re

    _, _, args = inspection
    monkeypatch.setattr(g1e_advisor, "guide_files", lambda revision: args["guide_files"])
    ddls = build_advisor_view_ddls(engine_catalog="demo", engine_schema="genie_one_eval", serving_catalog="demo",
                                   serving_schema="genie_one_eval_advisor", access_group="g")
    read = {m for ddl in ddls.values() for m in re.findall(r"`?demo`?\.`?genie_one_eval`?\.`?([a-z_]+)", ddl)}
    assert read == set(g1e_advisor.VIEW_SOURCES)

    ws = Installer()
    _setup(ws, args)
    grants = g1e_advisor.owner_grants("demo", "admin@example.com")
    first_view = next(i for i, s in enumerate(ws.statements) if s.startswith("CREATE OR REPLACE VIEW"))
    assert [ws.statements.index(g) for g in grants] == sorted(ws.statements.index(g) for g in grants)
    assert all(ws.statements.index(g) < first_view for g in grants)


def test_an_owner_grant_the_admin_cant_make_is_left_for_the_catalog_owner(inspection, monkeypatch):  # noqa: F811
    _, _, args = inspection
    monkeypatch.setattr(g1e_advisor, "guide_files", lambda revision: args["guide_files"])
    ws = Installer(fail_on="GRANT SELECT ON TABLE")
    _, lines = _setup(ws, args)
    assert any("Left for the catalog owner: GRANT SELECT ON TABLE `demo`.`genie_one_eval`.`runs`" in line for line in lines)


def test_a_reinstall_updates_the_bound_agent_and_needs_no_restart_when_nothing_changed(inspection, monkeypatch):  # noqa: F811
    _, _, args = inspection
    monkeypatch.setattr(g1e_advisor, "guide_files", lambda revision: args["guide_files"])
    first = Installer()
    _setup(first, args)
    [insert] = [s for s in first.statements if s.startswith("INSERT INTO")]
    bound = json.loads(insert.split("VALUES ('advisor_binding', '")[1].split("', NULL")[0])

    again = Installer(binding=bound)
    changed, lines = _setup(again, args)
    assert again.updated == bound["agent_id"] and not hasattr(again, "created")
    assert changed is False and any("Advisor updated" in line for line in lines)


def test_a_deleted_agent_is_created_again(inspection, monkeypatch):  # noqa: F811
    _, _, args = inspection
    monkeypatch.setattr(g1e_advisor, "guide_files", lambda revision: args["guide_files"])
    ws = Installer(binding={"agent_id": "c" * 32}, agent_exists=False)
    _setup(ws, args)
    assert ws.created and ws.updated is None


def test_without_the_engine_tables_the_advisor_is_left_for_the_admin(inspection):  # noqa: F811
    _, _, args = inspection
    ws = Installer(tables=["runs"])
    changed, lines = _setup(ws, args, wait=lambda run, catalog, status: False)
    assert changed is False and not hasattr(ws, "created")
    assert any("didn't create the engine tables in time" in line and "g1e_advisor" in line for line in lines)


def test_a_failed_step_leaves_the_advisor_off_and_never_raises(inspection, monkeypatch):  # noqa: F811
    _, _, args = inspection
    monkeypatch.setattr(g1e_advisor, "guide_files", lambda revision: args["guide_files"])
    ws = Installer(fail_on="CREATE SCHEMA")
    changed, lines = _setup(ws, args)
    assert changed is False and any("The Advisor is not set up (RuntimeError" in line for line in lines)
    assert not any(s.startswith("INSERT INTO") for s in ws.statements)


def test_a_failed_viewer_grant_is_left_for_its_owner_and_the_advisor_still_binds(inspection, monkeypatch):  # noqa: F811
    _, _, args = inspection
    monkeypatch.setattr(g1e_advisor, "guide_files", lambda revision: args["guide_files"])
    ws = Installer(fail_on="GRANT USE CATALOG")
    changed, lines = _setup(ws, args)
    assert changed is True
    assert any("Left for the catalog owner: GRANT USE CATALOG" in line for line in lines)


def test_without_an_access_group_only_admins_are_named(inspection, monkeypatch):  # noqa: F811
    _, _, args = inspection
    monkeypatch.setattr(g1e_advisor, "guide_files", lambda revision: args["guide_files"])
    ws = Installer()
    _, lines = _setup(ws, args, group="")
    assert not any(s.startswith("GRANT USE CATALOG") for s in ws.statements)
    assert any("only workspace admins" in line for line in lines)


def test_waiting_for_the_engine_tables_polls_until_they_exist():
    seen = iter([[], [["runs"]], [[t] for t in g1e_advisor.VIEW_SOURCES]])
    lines, sleeps = [], []
    ok = g1e_advisor.wait_for_engine_tables(lambda q: {"result": {"data_array": next(seen)}}, "demo",
                                            status=lines.append, sleep=sleeps.append, clock=lambda: 0.0)
    assert ok is True and len(sleeps) == 2 and len(lines) == 1
    assert g1e_advisor.wait_for_engine_tables(lambda q: {}, "demo", status=lines.append, sleep=sleeps.append,
                                              clock=iter([0.0, 1000.0]).__next__) is False


def test_the_guide_builds_from_this_checkouts_docs():
    files = g1e_advisor.guide_files(g1e_advisor.source_revision())
    assert files and g1e_advisor._engine()[1].validate_knowledge_volume(files)[0]


class Pool:
    """An asyncpg-shaped pool that records statements."""

    def __init__(self, fail=False):
        self.statements, self.fail = [], fail

    def acquire(self):
        pool = self

        class Conn:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *exc):
                return False

            async def execute(self, sql):
                if pool.fail:
                    raise OSError("unreachable")
                pool.statements.append(sql)

        return Conn()


async def test_the_reservation_tables_are_created_through_the_apps_pool():
    from backend.services.genie_one_eval_chat.review_session import (
        POSTGRES_RESERVATION_DDL,
    )

    pool = Pool()
    assert await review_single_install.ensure_reservation_tables(pool) is True
    assert pool.statements == list(POSTGRES_RESERVATION_DDL)
    assert await review_single_install.ensure_reservation_tables(Pool(fail=True)) is False
    assert await review_single_install.ensure_reservation_tables(None) is False


def test_a_platform_side_agent_update_keeps_the_same_single_install_revision(single):
    # Found on dev: the agent's etag changed by itself after creation (update_time later than the provisioning);
    # the first refresh then turned the Advisor off. Its content is still compared exactly.
    meta, _, clock, _, build = single
    deployment = build()
    meta["agent"]["etag"] = "revision-after-indexing"
    clock["now"] += review_single_install.REFRESH_S
    assert deployment.checked_readback() is not None
    meta["agent"]["description"] = "Changed by someone"
    clock["now"] += review_single_install.REFRESH_S
    assert deployment.checked_readback() is None


def test_the_guarded_readback_still_pins_the_agents_etag(inspection):  # noqa: F811 - fixture
    meta, _, args = inspection
    first = inspect_advisor_binding(**args)
    meta["agent"]["etag"] = "revision-b"
    assert inspect_advisor_binding(**args).revision != first.revision
