"""Every "contract in force" switch of the history landing selects exactly the source the file on
disk names (history-landing review r1). Each expectation is read here, from the contract file
itself, with the version thresholds written out, never through the switch being checked
(tests/unit/helpers.py ahead_of). No expected failure, so a
wrong switch fails in both directions:
- job_params: clear_history is set aside only while the file on disk is before 1.3;
- diagnosis: earlier_conversation only while it is before 1.5;
- observation: conversation only while it is before 1.4.
The engine side never switches: it carries each name in both states (additive), which the exact
comparisons in test_wi_m1_08, test_wi_m2_11, test_wi_m2_28 and test_wi_m2_30 then hold.
The conventions rows have no switch any more: test_wi_m2_27 reads them from the contract only
(qa's F-070 request) and fails closed without it."""

import typing
from pathlib import Path

import pytest
from .contract_yaml import load_yaml

from genie_one_eval.contracts.observation import CitationKind
from genie_one_eval.jobs.params import DEFAULTS, OPTIONAL
from genie_one_eval.report import scorecard
from genie_one_eval.scorers.slots import M2_SLOTS

from .helpers import DIAGNOSIS_AHEAD, JOB_PARAMS_AHEAD, OBSERVATION_AHEAD, ahead_of

PACKAGE_CONTRACTS = Path(__file__).resolve().parents[4] / "contracts" / "package"

# file -> (the switch, the version the name arrives in, the name), written out here
SWITCHES = {
    "job_params.yaml": (JOB_PARAMS_AHEAD, (1, 3), "clear_history"),
    "diagnosis.yaml": (DIAGNOSIS_AHEAD, (1, 5), "earlier_conversation"),
    "observation.yaml": (OBSERVATION_AHEAD, (1, 4), "conversation"),
}


def _on_disk(name: str) -> tuple[dict, tuple[int, ...]]:
    doc = load_yaml(PACKAGE_CONTRACTS / name)
    return doc, tuple(int(p) for p in str(doc["version"]).split("."))


@pytest.mark.parametrize("name", list(SWITCHES))
def test_s005_each_switch_sets_aside_exactly_what_the_file_on_disk_lacks(name):
    switch, since, key = SWITCHES[name]
    doc, version = _on_disk(name)
    expected = frozenset({key}) if version < since else frozenset()
    assert ahead_of(doc, switch) == expected, (name, version)


def test_s005_the_file_on_disk_lists_each_name_exactly_from_its_version():
    """The thresholds above are the files' own: a name is in the file exactly when its version is reached."""
    jobs, jobs_v = _on_disk("job_params.yaml")
    assert ("clear_history" in jobs["schema"]["properties"]) == (jobs_v >= (1, 3))
    diag, diag_v = _on_disk("diagnosis.yaml")
    assert ("earlier_conversation" in {c["id"] for c in diag["check_ids"]}) == (diag_v >= (1, 5))
    obs, obs_v = _on_disk("observation.yaml")
    kinds = obs["schema"]["properties"]["citations"]["items"]["properties"]["kind"]["enum"]
    assert ("conversation" in kinds) == (obs_v >= (1, 4))


def test_s005_the_engine_carries_each_name_in_both_states():
    assert "clear_history" in OPTIONAL and DEFAULTS["clear_history"] == "true"
    assert scorecard.CHECKS["earlier_conversation"] == ("exact", None, True)
    assert "earlier_conversation" in [s.check_id for s in M2_SLOTS]
    assert "conversation" in typing.get_args(CitationKind)
