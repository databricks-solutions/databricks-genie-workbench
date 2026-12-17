"""Opt-in deployment boundary for the managed Eval Advisor. No discovery, provisioning or I/O.

Only trusted deployment code may supply ``app.state.advisor_deployment`` before lifespan.
The two readers must be synchronous, local and revocation-aware. They return independently
governed evidence or None, never approvals derived from request headers, group membership,
the release itself or a successful inventory. No evidence issuer ships with Workbench.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import asdict, dataclass, replace
from time import time

from databricks.sdk import WorkspaceClient
from fastapi import FastAPI
from genie_one_eval.advisor.definition import build_advisor_definition
from genie_one_eval.targets.eval_advisor import HttpxAdvisorTransport

from backend.services.genie_one_eval_access import contained
from backend.services.genie_one_eval_chat import review_session
from backend.services.genie_one_eval_chat.review_binding import AdvisorReadback
from backend.services.genie_one_eval_chat.review_context import fingerprint
from backend.services.genie_one_eval_chat.review_runtime import (
    AdvisorAccess,
    build_review_runtime,
)
from backend.services.genie_one_eval_identity import in_databricks_app
from backend.services.genie_one_eval_settings import DEFAULT_SCHEMA, load_settings


@dataclass(frozen=True, slots=True, repr=False)
class AdvisorApproval:
    """Release pins from the approving authorities, not inspection output. Times are UTC epoch seconds."""

    expected: AdvisorReadback
    engine_catalog: str
    access_group: str | None
    retention_sha256: str
    caller_policy_sha256: str
    data_owner_sha256: str
    valid_from: int
    expires_at: int
    max_age_seconds: int

    def matches_app(self) -> bool:
        settings = load_settings()
        return (
            in_databricks_app() and settings.enabled and settings.configured
            and settings.schema == DEFAULT_SCHEMA and settings.catalog == self.engine_catalog
            and (settings.group or None) == self.access_group
        )

    def accepts(self, evidence: BindingEvidence | ViewerEvidence, now: float) -> bool:
        # No implicit TTL, grace period or extension when the source stops publishing.
        return (
            evidence.approval == self
            and type(evidence.observed_at) is int and type(evidence.expires_at) is int
            and self.valid_from <= evidence.observed_at <= now < min(self.expires_at, evidence.expires_at)
            and now - evidence.observed_at < self.max_age_seconds
        )


@dataclass(frozen=True, slots=True, repr=False)
class BindingEvidence:
    """The still-active approvals and independent administrator's inspect_advisor_binding receipt."""

    approval: AdvisorApproval
    readback: AdvisorReadback
    observed_at: int
    expires_at: int


@dataclass(frozen=True, slots=True, repr=False)
class ViewerEvidence:
    """Effective rights for this delegated request only. Never persist or reuse the client."""

    approval: AdvisorApproval
    obo: WorkspaceClient
    access: AdvisorAccess
    observed_at: int
    expires_at: int


@dataclass(frozen=True, slots=True, repr=False)
class AdvisorDeployment:
    """Pinned release inputs plus local access to live evidence. Neither reader receives the expected answer."""

    approval: AdvisorApproval
    serving_catalog: str
    serving_schema: str
    knowledge_volume_path: str
    guide_files: tuple[tuple[str, bytes], ...]
    current_binding: Callable[[], BindingEvidence | None]
    current_viewer: Callable[[WorkspaceClient], ViewerEvidence | None]

    def checked_readback(self) -> AdvisorReadback | None:
        binding = self.current_binding()
        if (not isinstance(binding, BindingEvidence) or binding.readback != self.approval.expected
                or not self.approval.matches_app() or not self.approval.accepts(binding, time())):
            return None
        return binding.readback

    def valid_inputs(self) -> bool:
        approval = self.approval
        return (
            isinstance(approval, AdvisorApproval) and isinstance(approval.expected, AdvisorReadback)
            and re.fullmatch("[a-f0-9]{32}", approval.expected.config.agent_id) is not None
            and re.fullmatch("[a-f0-9]{16}", approval.expected.config.warehouse_id) is not None
            and all(re.fullmatch("[a-f0-9]{64}", digest) for digest in (
                approval.retention_sha256, approval.caller_policy_sha256, approval.data_owner_sha256,
            ))
            and all(type(n) is int and n > 0 for n in (
                approval.valid_from, approval.expires_at, approval.max_age_seconds,
            ))
            and callable(self.current_binding) and callable(self.current_viewer)
            and type(self.guide_files) is tuple and all(
                type(item) is tuple and len(item) == 2 and type(item[0]) is str and type(item[1]) is bytes
                for item in self.guide_files
            ) and len(dict(self.guide_files)) == len(self.guide_files)
        )


def install_review_runtime(app: FastAPI) -> None:
    """Called after Lakebase initialization on each worker. Never retain a failed or replaced installation."""
    app.state.advisor_runtime = None
    deployment = getattr(app.state, "advisor_deployment", None)
    if not isinstance(deployment, AdvisorDeployment):
        return
    try:
        with contained():
            if not deployment.valid_inputs():
                return
            pool = review_session.pool()
            readback = deployment.checked_readback()
            if readback is None:
                return
            definition = build_advisor_definition(
                serving_catalog=deployment.serving_catalog, serving_schema=deployment.serving_schema,
                knowledge_volume_path=deployment.knowledge_volume_path,
            )
            runtime = build_review_runtime(
                config=deployment.approval.expected.config, definition=definition, guide_files=dict(deployment.guide_files),
                readback=readback, transport=HttpxAdvisorTransport(contain_diagnostics=contained), pool=pool,
                pool_provider=review_session.pool,
            )
            if runtime is None:
                return

        def access_for(obo: WorkspaceClient) -> AdvisorAccess | None:
            # Called again during SSE after the original route's containment has exited.
            with contained():
                # The pool is recreated at each Lakebase token refresh (found on dev); only a missing
                # pool refuses access. Reservations read the current pool through review_session.pool.
                if app.state.advisor_deployment is not deployment or review_session.pool() is None:
                    return None
                viewer = deployment.current_viewer(obo)
                if (not isinstance(viewer, ViewerEvidence) or viewer.obo is not obo
                        or not isinstance(viewer.access, AdvisorAccess) or type(viewer.access.volume_readable) is not bool
                        or deployment.checked_readback() is None or not deployment.approval.accepts(viewer, time())):
                    return None
                return viewer.access

        # The existing reservation digest pins both the inspected revision and the decisions
        # permitting it. Renewing a viewer or drift check alone must not invalidate history.
        app.state.advisor_runtime = replace(
            runtime, access_for=access_for, approval_revision=fingerprint(asdict(deployment.approval)),
        )
    except Exception:  # noqa: BLE001 - a failed installation disables only the Advisor, without exposing inputs
        return
