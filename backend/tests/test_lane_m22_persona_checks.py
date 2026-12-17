""": every step that can't be decided says why, with a reason code
(api 1.129 PersonaSetupStep.reason), and no step reads "couldn't check" for a reason that isn't its own.

The walk: commercial-analyst's account group exists with no members, but the app service principal's SCIM lookup
raised, so the group read unknown, the data grant read unknown only because the group did, and Assume read not checked
with no word why. The fake directory is test_wi_m3_21_personas's. Synthetic names."""

from __future__ import annotations

import pytest
from databricks.sdk.errors import DeadlineExceeded, PermissionDenied

from backend import models
from backend.services import genie_one_eval_personas as personas
from backend.tests._g1e_fakes import g1e  # noqa: F401 - the fixture
from backend.tests.test_wi_m3_21_personas import (  # noqa: F401 - rig is a fixture
    GROUP, Directory, _readable, _resolution, rig,
)


class MembersRefused(Directory):
    """SCIM answers the group, but refuses a read that asks for its members (as the app service principal may be)."""

    def _scim(self, query):
        if "members" in query["attributes"].split(","):
            self.scim_attributes.append(query["attributes"])
            raise PermissionDenied("the caller may not read members")
        return super()._scim(query)


def _probe(directory, resolution=None, **kw):
    setup = personas.probe_setup(directory, GROUP, models.Resolution.model_validate(resolution or _resolution()), **kw)
    return setup, {s.step: s for s in setup.steps}


def test_m22_a_group_whose_members_cant_be_read_is_found_and_says_its_membership_is_unread():
    d = MembersRefused(groups={GROUP: []}, grants=_readable(GROUP))
    setup, steps = _probe(d)
    assert (steps["group"].status, steps["group"].reason) == ("ok", "members_unread")  # the group exists
    assert steps["data_grant"].status == "ok"  # checked, never "couldn't check" because of the members
    assert setup.status == "unknown"  # whether the role is shared isn't known: never read as ok


@pytest.mark.parametrize("raised,reason", [
    (PermissionDenied("no"), "lookup_refused"),
    (PermissionError("no"), "lookup_refused"),
    (DeadlineExceeded("slow"), "lookup_timeout"),
    (TimeoutError("slow"), "lookup_timeout"),
    (RuntimeError("other"), "lookup_failed"),
])
def test_m22_a_group_lookup_that_fails_names_why(raised, reason):
    d = Directory(groups=raised, grants=_readable(GROUP))
    _, steps = _probe(d)
    assert (steps["group"].status, steps["group"].reason) == ("unknown", reason)


def test_m22_the_data_grant_is_still_checked_when_the_group_lookup_is_undecided():
    d = Directory(groups=PermissionDenied("no"), grants=_readable(GROUP))
    _, steps = _probe(d)
    assert steps["data_grant"].status == "ok"


def test_m22_an_incomplete_scim_answer_is_named():
    d = Directory(groups={GROUP: []})
    d.scim_pages = [{"Resources": []}]  # no totalResults
    _, steps = _probe(d)
    assert (steps["group"].status, steps["group"].reason) == ("unknown", "lookup_incomplete")


@pytest.mark.parametrize("resolution,grants,reason", [
    ({"assets": []}, None, "no_assets"),
    (None, {("catalog", "main"): PermissionDenied("no")}, "lookup_refused"),
    (None, {("catalog", "main"): TimeoutError("slow")}, "lookup_timeout"),
])
def test_m22_a_data_grant_that_cant_be_decided_names_why(resolution, grants, reason):
    d = Directory(groups={GROUP: []}, grants=grants or {})
    resolved = None if resolution is None else {**_resolution(), **resolution}
    _, steps = _probe(d, resolved)
    assert (steps["data_grant"].status, steps["data_grant"].reason) == ("unknown", reason)


def test_m22_assume_with_no_run_yet_says_so():
    _, steps = _probe(Directory(groups={GROUP: []}, grants=_readable(GROUP)))
    assert (steps["assume"].status, steps["assume"].reason) == ("unknown", "not_checked_yet")
