"""Reader-before-writer rollout checks. Only this test module supplies synthetic qualification."""

from dataclasses import replace
from hashlib import sha256
from types import MappingProxyType

import pytest
from genie_one_eval.rules.published_results import PUBLICATION_SCHEMA_VERSION
from genie_one_eval.store.rollout import (
    RolloutDeployment,
    RolloutEvidence,
    RolloutQualification,
    require_compatible_rollout,
)


def _digest(label: str) -> str:
    return sha256(label.encode()).hexdigest()


def compatible_rollout() -> RolloutEvidence:
    """For offline Services fixtures only. No real target, release or qualification."""
    jobs = frozenset({_digest("fixture-job")})
    deployed = RolloutDeployment(
        generation=_digest("fixture-deployment"),
        app_readers=frozenset({_digest("fixture-app"), _digest("fixture-compatible-reader")}),
        job_writers=jobs,
        job_consumers=jobs,
        retry_jobs=jobs,
    )
    qualification = RolloutQualification(
        deployment=replace(deployed),
        schema_version=PUBLICATION_SCHEMA_VERSION,
        inventory_complete=True,
        independently_verified=True,
        revision_storage_compatible=True,
        pre_marker_jobs_excluded=True,
        single_writer_enforced=True,
    )
    return MappingProxyType({"deployed": deployed, "qualification": qualification})


def test_only_an_exact_qualified_rollout_passes():
    evidence = compatible_rollout()
    assert require_compatible_rollout(evidence) is None
    with pytest.raises(TypeError):
        evidence["deployed"] = None
    with pytest.raises(AttributeError):
        evidence["qualification"].deployment.retry_jobs = frozenset()


@pytest.mark.parametrize("bad", [None, True, "true", {}, {"independently_verified": True}])
def test_no_flag_or_untyped_claim_is_evidence(bad):
    with pytest.raises(ValueError, match="publication_rollout"):
        require_compatible_rollout(bad)


def test_mutable_or_extended_attestation_is_refused():
    evidence = dict(compatible_rollout())
    with pytest.raises(ValueError, match="publication_rollout"):
        require_compatible_rollout(evidence)
    with pytest.raises(ValueError, match="publication_rollout"):
        require_compatible_rollout(MappingProxyType({**evidence, "override": True}))


@pytest.mark.parametrize("key", ["deployed", "qualification"])
def test_partial_or_untyped_evidence_is_refused(key):
    evidence = dict(compatible_rollout())
    del evidence[key]
    with pytest.raises(ValueError, match="publication_rollout"):
        require_compatible_rollout(MappingProxyType(evidence))
    evidence[key] = "qualified"
    with pytest.raises(ValueError, match="publication_rollout"):
        require_compatible_rollout(MappingProxyType(evidence))


@pytest.mark.parametrize("claim", [
    "inventory_complete", "independently_verified", "revision_storage_compatible",
    "pre_marker_jobs_excluded", "single_writer_enforced",
])
@pytest.mark.parametrize("bad", [False, None, 1, "true"])
def test_every_qualification_claim_requires_explicit_confirmation(claim, bad):
    evidence = dict(compatible_rollout())
    evidence["qualification"] = replace(evidence["qualification"], **{claim: bad})
    with pytest.raises(ValueError, match="publication_rollout_incompatible"):
        require_compatible_rollout(MappingProxyType(evidence))


@pytest.mark.parametrize("version", [True, 1, float(PUBLICATION_SCHEMA_VERSION), "2", 999])
def test_qualification_must_cover_the_exact_marker_version(version):
    evidence = dict(compatible_rollout())
    evidence["qualification"] = replace(evidence["qualification"], schema_version=version)
    with pytest.raises(ValueError, match="publication_rollout_incompatible"):
        require_compatible_rollout(MappingProxyType(evidence))


@pytest.mark.parametrize("field", ["generation", "app_readers", "job_writers", "job_consumers", "retry_jobs"])
def test_changed_target_or_any_changed_release_invalidates_qualification(field):
    evidence = dict(compatible_rollout())
    deployed = evidence["deployed"]
    unexpected = _digest("other-deployment-or-build")
    changed = unexpected if field == "generation" else getattr(deployed, field) | {unexpected}
    evidence["deployed"] = replace(deployed, **{field: changed})
    with pytest.raises(ValueError, match="publication_rollout_stale"):
        require_compatible_rollout(MappingProxyType(evidence))


@pytest.mark.parametrize("change", [
    {"generation": "latest"},
    {"app_readers": frozenset()},
    {"job_writers": None},
    {"job_consumers": frozenset({"v2"})},
    {"retry_jobs": frozenset()},
    {"retry_jobs": frozenset({_digest("unlisted-wheel")})},
    {"retry_jobs": {_digest("fixture-job")}},
])
def test_matching_bad_inventories_are_not_proof(change):
    evidence = dict(compatible_rollout())
    deployed = replace(evidence["deployed"], **change)
    evidence["deployed"] = deployed
    evidence["qualification"] = replace(evidence["qualification"], deployment=deployed)
    with pytest.raises(ValueError, match="publication_rollout"):
        require_compatible_rollout(MappingProxyType(evidence))


def test_pre_marker_completion_is_not_a_publication_but_current_publish_commits():
    """Replay the archived pre-marker job's observed final row, without requiring Git history."""
    from genie_one_eval.pipeline import RunConfig, build_services, run_phase
    from genie_one_eval.store.publication import read_committed_publication

    from .test_publication_recovery import _setup_run

    engine, store, run_id, *_ = _setup_run()
    row, = engine.table("runs").rows
    row.update(status="succeeded", phase="publish", publication_id=None, publication_meta_json=None)
    result = read_committed_publication(store, run_id)
    assert (result.source, result.reason) == ("unavailable", "publication_missing")

    engine, store, run_id, *_ = _setup_run()
    config = RunConfig(catalog=store.catalog, question_set_ref=store.get_run(run_id)["question_set_ref"], repeats=2)
    run_phase("publish", run_id, config, build_services(engine, store.files, config))
    assert read_committed_publication(store, run_id).source == "published"
