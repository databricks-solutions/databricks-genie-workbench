""": the role group's kind, and a data grant the check read and found missing.

On dev, an account group (confirmed by the human's SCIM read) read "A group with this name exists, but it isn't
an account group." The name lookup asks SCIM for a list of attributes, and an answer that leaves ``meta`` out was read
as a group of unknown kind, worded as "isn't an account group". The kind is SCIM ``meta.resourceType``
(databricks-sdk ``iam.ResourceMeta``: ``Group``, an account group; ``WorkspaceGroup``, a workspace-local one). When
the lookup doesn't state it, the group is read again by its id (the SDK's ``groups.get``), the full resource.

A data grant whose every probed asset answered, none readable, names too_many_assets only when no probe failed.
The fake directory is test_wi_m3_21_personas's. Synthetic names."""

from __future__ import annotations

import pytest
from databricks.sdk.errors import DeadlineExceeded, PermissionDenied

from backend import models
from backend.services import genie_one_eval_personas as personas
from backend.tests._g1e_fakes import g1e  # noqa: F401 - the fixture
from backend.tests.test_lane_m22_persona_checks import MembersRefused
from backend.tests.test_wi_m3_21_personas import (  # noqa: F401 - rig is a fixture
    GROUP, OMIT, TABLE, Directory, _readable, _resolution, rig,
)


class NoMetaInLookup(Directory):
    """SCIM's name lookup answers the group without ``meta``, whatever attributes are asked for (the walk's
    answer); the read by id answers the full resource."""

    def _scim(self, query):
        page = super()._scim(query)
        for group in page.get("Resources", []):
            group.pop("meta", None)
        return page


def _group(directory):
    return personas._group_step(directory, GROUP)


def _by_id_reads(directory):
    return [c for c in directory.calls if c[0] == "groups.get"]


# ── W22: the three answers ──

def test_m23_an_account_group_the_lookup_states_no_kind_for_reads_as_an_account_group():
    d = NoMetaInLookup(groups={GROUP: []})
    d.group_types = {GROUP: "Group"}
    step, membership = _group(d)
    assert (step.status, step.reason, membership) == ("ok", None, "none")
    assert [c[1] for c in _by_id_reads(d)] == ["0"]  # read again by the lookup's id, once


def test_m23_a_workspace_local_group_the_lookup_states_no_kind_for_reads_as_not_an_account_group():
    d = NoMetaInLookup(groups={GROUP: []})
    d.group_types = {GROUP: "WorkspaceGroup"}
    step, membership = _group(d)
    assert (step.status, step.reason, membership) == ("missing", "workspace_local", "none")


@pytest.mark.parametrize("raised,reason", [
    (PermissionDenied("no"), "lookup_refused"),
    (DeadlineExceeded("slow"), "lookup_timeout"),
    (RuntimeError("other"), "lookup_failed"),
])
def test_m23_a_kind_that_cant_be_read_by_id_is_couldnt_check_with_why(raised, reason):
    d = NoMetaInLookup(groups={GROUP: []})
    d.by_id = raised
    step, membership = _group(d)
    assert (step.status, step.reason, membership) == ("unknown", reason, "unknown")


def test_m23_a_kind_neither_read_states_is_kind_unread_never_not_an_account_group():
    d = NoMetaInLookup(groups={GROUP: []})
    d.group_types = {GROUP: OMIT}
    step, membership = _group(d)
    assert (step.status, step.reason, membership) == ("unknown", "kind_unread", "unknown")


def test_m23_a_kind_the_lookup_states_is_read_without_a_second_read():
    d = Directory(groups={GROUP: []})
    for kind, expected in (("Group", ("ok", None)), ("WorkspaceGroup", ("missing", "workspace_local"))):
        d.group_types = {GROUP: kind}
        d.calls.clear()
        step, _ = _group(d)
        assert (step.status, step.reason) == expected
        assert not _by_id_reads(d)


@pytest.mark.parametrize("group_id", [None, 7, "", "1/../2", "a b"], ids=["none", "int", "empty", "path", "space"])
def test_m23_an_id_off_its_shape_is_never_put_in_a_path(rig, group_id):
    rig.directory.scim_pages = [{"totalResults": 1, "Resources": [
        {**({} if group_id is None else {"id": group_id}), "displayName": GROUP, "members": []}]}]
    step, _ = _group(rig.directory)
    assert (step.status, step.reason) == ("unknown", "kind_unread")
    assert not _by_id_reads(rig.directory)


def test_m23_the_members_unread_path_reads_the_kind_by_id_too():
    class Both(MembersRefused, NoMetaInLookup):
        pass

    d = Both(groups={GROUP: []})
    step, membership = _group(d)
    assert (step.status, step.reason, membership) == ("ok", "members_unread", "unknown")


def test_m23_the_walks_account_group_reaches_the_data_grant_and_is_never_missing():
    d = NoMetaInLookup(groups={GROUP: []}, grants=_readable(GROUP))
    setup = personas.probe_setup(d, GROUP, models.Resolution.model_validate(_resolution()))
    steps = {s.step: s.status for s in setup.steps}
    assert (steps["group"], steps["data_grant"]) == ("ok", "ok")


# ── W23: a check that ran and found nothing readable ──

def _many(n):
    return tuple(f"main.gold_finance.t{i}" for i in range(n))


def test_m23_too_many_assets_none_readable_is_a_missing_grant(rig, monkeypatch):
    # A probed asset the group can't read is a missing grant (with its SQL), whether or not the probe reads more
    monkeypatch.setattr(personas, "GRANT_PROBE_ASSETS", 2)
    rig.directory.group_rows = {GROUP: []}
    rig.directory.grant_rows = {}  # every probe answers: no privileges
    step = personas._data_grant_step(rig.directory, GROUP, models.Resolution.model_validate(_resolution(_many(3))))
    assert step.status == "missing" and step.sql


def test_m23_too_many_assets_all_probed_readable_names_too_many_assets(rig, monkeypatch):
    # Every probed asset is readable, but the scope has more than the probe reads: ok can't be said
    monkeypatch.setattr(personas, "GRANT_PROBE_ASSETS", 2)
    refs = _many(3)
    rig.directory.group_rows = {GROUP: []}
    rig.directory.grant_rows = {("catalog", "main"): {GROUP: ["USE_CATALOG"]},
                                ("schema", "main.gold_finance"): {GROUP: ["USE_SCHEMA"]},
                                **{("table", ref): {GROUP: ["SELECT"]} for ref in refs[:2]}}
    step = personas._data_grant_step(rig.directory, GROUP, models.Resolution.model_validate(_resolution(refs)))
    assert (step.status, step.reason) == ("unknown", "too_many_assets")


def test_m23_a_failed_probe_names_its_own_reason_before_too_many_assets(rig, monkeypatch):
    monkeypatch.setattr(personas, "GRANT_PROBE_ASSETS", 2)
    rig.directory.group_rows = {GROUP: []}
    rig.directory.grant_rows = {("catalog", "main"): PermissionDenied("no")}
    step = personas._data_grant_step(rig.directory, GROUP, models.Resolution.model_validate(_resolution(_many(3))))
    assert (step.status, step.reason) == ("unknown", "lookup_refused")


def test_m23_every_asset_read_and_none_readable_is_missing_with_its_sql(rig):
    rig.directory.group_rows = {GROUP: []}
    rig.directory.grant_rows = {}
    step = personas._data_grant_step(rig.directory, GROUP, models.Resolution.model_validate(_resolution((TABLE,))))
    assert step.status == "missing" and step.reason is None and step.sql
