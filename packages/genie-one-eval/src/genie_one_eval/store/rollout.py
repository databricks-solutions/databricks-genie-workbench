"""Reader-before-writer preflight for a new publication marker.

Trusted Services must obtain a fresh inventory at prepare and a separately verified
qualification for the same target and deployment generation. Neither run settings nor
job parameters are evidence. This comparison cannot discover a stale inventory, exclude
an old job or serialize writers: deployment controls must do that before attesting.
"""

import re
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import TypeGuard

from genie_one_eval.rules.published_results import PUBLICATION_SCHEMA_VERSION


@dataclass(frozen=True, slots=True, kw_only=True)
class RolloutDeployment:
    """SHA-256 pins for the target-specific deployment generation and all eligible builds.

    Retry jobs include the wheels available to queued work, retries and repairs, not
    just currently active attempts. A redeploy needs a new generation even on rollback.
    """

    generation: str
    app_readers: frozenset[str]
    job_writers: frozenset[str]
    job_consumers: frozenset[str]
    retry_jobs: frozenset[str]


@dataclass(frozen=True, slots=True, kw_only=True)
class RolloutQualification:
    """Independent qualification of exactly this inventory, not of a version label."""

    deployment: RolloutDeployment
    schema_version: int
    inventory_complete: bool
    independently_verified: bool
    revision_storage_compatible: bool
    pre_marker_jobs_excluded: bool
    single_writer_enforced: bool


RolloutEvidence = MappingProxyType[str, RolloutDeployment | RolloutQualification]


@dataclass(frozen=True, slots=True, kw_only=True)
class RolloutTarget:
    workspace_id: int
    catalog: str
    schema: str


@dataclass(frozen=True, slots=True, kw_only=True)
class AdmissionWindow:
    """The operator's freeze and the actual Jobs dispatch it covers."""

    valid_from: int  # UTC epoch seconds
    valid_until: int
    job_run_id: int
    started_ms: int  # Jobs API start_time

    def require_dispatch(self, persisted: int | None) -> None:
        if (type(self.job_run_id) is not int or self.job_run_id <= 0
                or type(persisted) is not int or persisted != self.job_run_id):
            raise ValueError("publication_rollout_unconfirmed")


@dataclass(frozen=True, slots=True, kw_only=True)
class WriterInventory:
    target: RolloutTarget
    deployment: RolloutDeployment
    writer: str  # digest of the executing build, not the configured next job
    window: AdmissionWindow | None = None  # always supplied by the deployed Jobs reader


@dataclass(frozen=True, slots=True, kw_only=True)
class RolloutApproval:
    target: RolloutTarget
    qualification: RolloutQualification
    valid_from: int  # UTC epoch seconds, inclusive
    valid_until: int  # exclusive


@dataclass(frozen=True, slots=True, kw_only=True)
class RolloutAuthority:
    """Two deployment-owned readers, installed in trusted job code only.

    The inventory reader must inspect the executing writer and all eligible builds
    under an administrative freeze. The independent reader returns the current
    qualification for that generation, not one created from this observation.
    Neither an environment switch nor a job widget can supply these readers.
    """

    inventory: Callable[[RolloutTarget], WriterInventory]
    approval: Callable[[RolloutTarget, str], RolloutApproval]
    clock: Callable[[], float] = time.time

    def read(self, target: RolloutTarget, *, read_dispatch: Callable[[], int | None]) -> RolloutEvidence:
        start = self.clock()
        before = self.inventory(target)
        if not _matches_writer(before, target):
            raise ValueError("publication_rollout_invalid")
        window = before.window
        if window is not None:
            window.require_dispatch(read_dispatch())
        permit = self.approval(target, before.deployment.generation)
        after = self.inventory(target)
        if not _matches_writer(after, target) or before != after:
            raise ValueError("publication_rollout_stale")
        if window is not None:
            # Review can be withdrawn or the evaluation reassigned during the remote reads.
            if self.approval(target, after.deployment.generation) != permit:
                raise ValueError("publication_rollout_stale")
            window.require_dispatch(read_dispatch())
        end = self.clock()
        if (
            type(permit) is not RolloutApproval
            or not _matches_target(permit.target, target)
            or type(permit.valid_from) is not int
            or type(permit.valid_until) is not int
            or not permit.valid_from <= start <= end < permit.valid_until
            or end - start > 60
        ):
            raise ValueError("publication_rollout_unconfirmed")
        if window is not None and not (
            window.valid_from <= permit.valid_from <= window.started_ms / 1000 <= start
            and permit.valid_until <= window.valid_until
        ):
            raise ValueError("publication_rollout_stale")
        # The common prepare gate checks every role, pin and qualification claim.
        return MappingProxyType({"deployed": before.deployment, "qualification": permit.qualification})


def _matches_target(actual: RolloutTarget, expected: RolloutTarget) -> bool:
    return (
        type(actual) is RolloutTarget and type(actual.workspace_id) is int and actual.workspace_id > 0
        and type(expected.workspace_id) is int and actual == expected
        and all(type(value) is str and value and value == value.strip() for value in (actual.catalog, actual.schema))
    )


def _matches_writer(observed: WriterInventory, target: RolloutTarget) -> bool:
    return (
        type(observed) is WriterInventory and _matches_target(observed.target, target)
        and _valid_inventory(observed.deployment) and _is_digest(observed.writer)
        and observed.writer in observed.deployment.job_writers
    )


def _is_digest(value: object) -> bool:
    return type(value) is str and re.fullmatch(r"[0-9a-f]{64}", value) is not None


def _valid_inventory(deployment: object) -> TypeGuard[RolloutDeployment]:
    if type(deployment) is not RolloutDeployment or not _is_digest(deployment.generation):
        return False
    roles = (deployment.app_readers, deployment.job_writers, deployment.job_consumers, deployment.retry_jobs)
    return all(type(pins) is frozenset and pins and all(map(_is_digest, pins)) for pins in roles)


def require_compatible_rollout(evidence: Mapping[str, object] | None) -> None:
    """Refuse a new marker without positive evidence covering every eligible release."""
    if type(evidence) is not MappingProxyType or evidence.keys() != {"deployed", "qualification"}:
        raise ValueError("publication_rollout_invalid")
    deployed = evidence.get("deployed")
    qualified = evidence.get("qualification")
    if (
        type(qualified) is not RolloutQualification
        or not _valid_inventory(deployed)
        or not _valid_inventory(qualified.deployment)
    ):
        raise ValueError("publication_rollout_invalid")
    if deployed != qualified.deployment:
        raise ValueError("publication_rollout_stale")
    if (
        type(qualified.schema_version) is not int
        or qualified.schema_version != PUBLICATION_SCHEMA_VERSION
        or qualified.inventory_complete is not True
        or qualified.independently_verified is not True
        or qualified.revision_storage_compatible is not True
        or qualified.pre_marker_jobs_excluded is not True
        or qualified.single_writer_enforced is not True
        or not deployed.retry_jobs.issubset(deployed.job_writers | deployed.job_consumers)
    ):
        raise ValueError("publication_rollout_incompatible")
