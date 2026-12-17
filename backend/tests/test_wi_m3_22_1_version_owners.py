"""AC-WI-M3-22.1 (source 1), uc 1.55 question_set_versions: a run pinned to a
YAML version's dataset is owned by that version's owners, recorded with the version at import and read at each view
(never cached, never snapshotted on the run). A dataset no YAML import recorded grants nothing. Synthetic only."""

from __future__ import annotations

import json

from backend.tests._g1e_fakes import CATALOG, MEMBER, RUN_A, SCHEMA, g1e  # noqa: F401 - g1e is a fixture
from backend.tests.test_wi_m3_22_5_view_redaction import QS_FILE, _file_run, _q, rig  # noqa: F401 - rig is a fixture

VERSION = "ab" * 32
DATASET = f"{CATALOG}.{SCHEMA}.dataset_syn_finance__v{VERSION[:8]}"
MEMBERS_GROUP = "group:genie-evaluators"  # MEMBER's group in the rig


def _pinned_run(rig, *, ref: str = DATASET, dataset_ref: str | None = None) -> None:
    config = {"schema_version": 1, **({"dataset_ref": dataset_ref} if dataset_ref else {})}
    rig.warehouse.db.execute("UPDATE runs SET question_set_ref = ?, config_json = ? WHERE run_id = ?",
                             (ref, json.dumps(config), RUN_A))
    rig.warehouse.db.commit()


def _version_owners(rig, owners: list[str]) -> None:
    rig.warehouse.db.execute("DELETE FROM question_set_versions WHERE dataset_ref = ?", (DATASET,))
    rig.warehouse.db.commit()
    rig.warehouse.insert("question_set_versions", dataset_ref=DATASET, question_set_ref=QS_FILE,
                         question_set_version=VERSION, owners_json=json.dumps(owners),
                         recorded_at="2026-12-05T10:00:00+00:00")


def _redacted(rig) -> bool:
    return "redaction" in _q(rig.get(f"/runs/{RUN_A}", headers=MEMBER).json(), "q1")


def test_wi_m3_22_1_an_owner_of_the_pinned_version_sees_its_run_unredacted(rig):
    _pinned_run(rig)
    _version_owners(rig, [MEMBERS_GROUP])
    assert not _redacted(rig)
    assert rig.checks == []


def test_wi_m3_22_1_a_viewer_outside_the_versions_owners_gets_the_read_check(rig):
    _pinned_run(rig)
    _version_owners(rig, ["group:syn-curators"])
    assert _redacted(rig)


def test_wi_m3_22_1_a_dataset_no_import_recorded_grants_nothing(rig):
    _pinned_run(rig)
    assert _redacted(rig)


def test_wi_m3_22_9_the_versions_owners_are_read_at_every_view(rig):
    _pinned_run(rig)
    _version_owners(rig, ["group:syn-curators"])
    assert _redacted(rig)
    _version_owners(rig, [MEMBERS_GROUP])
    assert not _redacted(rig)


def test_wi_m3_22_1_a_file_run_with_a_pinned_version_reads_the_versions_owners_not_the_file(rig):
    _file_run(rig, [MEMBERS_GROUP])  # the file now lists MEMBER's group: an edit after the version the run asked
    _pinned_run(rig, ref=QS_FILE, dataset_ref=DATASET)
    _version_owners(rig, ["group:syn-curators"])
    assert _redacted(rig)
