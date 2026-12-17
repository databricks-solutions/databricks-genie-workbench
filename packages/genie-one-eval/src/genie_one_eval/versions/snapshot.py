"""The scope's context snapshot (MLflow practices §6).

Answers change when context changes, so prepare records the state of the question set's context:
the expected sources' and routes' tables and metric views with their ``updated_at``, Page IDs and
Genie Agent IDs. The manifest goes to ``runs.config_json``; its SHA-256 goes on an external
LoggedModel ``g1e-<scope>``, made only when no snapshot of the scope has that hash.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable

import mlflow

from genie_one_eval.contracts import mlflow_conventions as conventions
from genie_one_eval.contracts.question_set import SCOPE_PATTERN, Question

_HEX = re.compile(r"^[0-9a-f]{64}$")


@dataclass(frozen=True)
class ContextManifest:
    assets: tuple[tuple[str, str | None], ...]  # sorted (asset_fqn casefolded, updated_at ISO or None)
    page_ids: tuple[str, ...]  # sorted
    agent_ids: tuple[str, ...]  # sorted

    def as_json(self) -> dict:
        """What ``runs.config_json.context_manifest`` holds."""
        return {
            "assets": [{"fqn": fqn, "updated_at": at} for fqn, at in self.assets],
            "page_ids": list(self.page_ids),
            "agent_ids": list(self.agent_ids),
        }


def _iso(value: datetime | None) -> str | None:
    if value is None:
        return None
    if value.tzinfo is not None:
        value = value.astimezone(timezone.utc)
    return value.isoformat()


def context_manifest(questions: list[Question], updated_at: Callable[[str], datetime | None]) -> ContextManifest:
    """The context of these questions. ``updated_at(fqn)`` is None when unknown; any exception it
    raises means None too, so the manifest never fails prepare."""
    fqns: set[str] = set()
    pages: set[str] = set()
    agents: set[str] = set()
    for q in questions:
        refs = [(s.kind, s.ref) for s in q.expected_sources]
        if q.expected_route is not None:
            refs.append((q.expected_route.kind, q.expected_route.ref))
        for kind, ref in refs:
            ref = ref.strip()
            if not ref:
                continue
            if kind == "table_or_metric_view":
                fqns.add(ref.casefold())
            elif kind == "page":
                pages.add(ref)
            elif kind == "agent":
                agents.add(ref)
            # snippets are text in the agent's instructions; the agent ID covers them
    assets = []
    for fqn in sorted(fqns):
        try:
            at = _iso(updated_at(fqn))
        except Exception:  # an unreadable source is in the manifest with no time
            at = None
        assets.append((fqn, at))
    return ContextManifest(assets=tuple(assets), page_ids=tuple(sorted(pages)), agent_ids=tuple(sorted(agents)))


def context_hash(manifest: ContextManifest) -> str:
    """SHA-256 hex over the sorted manifest, in a canonical JSON encoding."""
    encoded = json.dumps(manifest.as_json(), sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(encoded.encode()).hexdigest()


def model_name(scope: str) -> str:
    if not re.match(SCOPE_PATTERN, scope or ""):
        raise ValueError(f"scope: must match {SCOPE_PATTERN}")
    return conventions.logged_model_name(scope)


def _params(manifest: ContextManifest, digest: str) -> dict[str, str]:
    return {
        "context_hash": digest,
        "asset_count": str(len(manifest.assets)),
        "page_count": str(len(manifest.page_ids)),
        "agent_count": str(len(manifest.agent_ids)),
    }


def _param(model, key: str) -> str | None:
    params = model.params or {}
    return params.get(key) if isinstance(params, dict) else None


def _search(experiment_id: str, filter_string: str | None) -> list:
    # No order_by: Databricks refuses `creation_timestamp` as an order_by
    # field (INVALID_PARAMETER_VALUE) where MLflow's own stores take it, and the order is decided
    # here in any case (_latest), so the lookup asks no server for one. With no max_results MLflow
    # reads every page, so _latest sees every model.
    return list(mlflow.search_logged_models(
        experiment_ids=[experiment_id],
        filter_string=filter_string,
        output_format="list",
    ) or [])


def _latest(models: list):
    """The newest model by its creation_timestamp, chosen here, never by the server's order; None
    when the newest isn't shown: a model with no integer timestamp, or two sharing the newest. None
    makes a new snapshot, which is never wrong, where a guess could reuse a stale one."""
    if not models:
        return None
    stamps = [m.creation_timestamp for m in models]
    if any(not isinstance(t, int) or isinstance(t, bool) for t in stamps):
        return None
    newest = max(stamps)
    top = [m for m in models if m.creation_timestamp == newest]
    return top[0] if len(top) == 1 else None


def latest_snapshot(scope: str, experiment_id: str):
    """The scope's latest snapshot, whatever its hash, or None.

    The lookup never filters on ``params.context_hash``: it asks for the scope's models by name,
    and if the server refuses that filter it lists every model in the experiment. Either way the
    name is checked here too, and the caller compares the hash in code (MLflow practices §6), so a
    filter the server ignored can't pick another scope's model. A listing failure raises."""
    name = model_name(scope)
    try:
        found = _search(experiment_id, f"name = '{name}'")
    except Exception:  # the filter isn't supported: list and compare
        found = _search(experiment_id, None)
    mine = [m for m in found if m.name == name and str(m.experiment_id) == str(experiment_id)]
    return _latest(mine)


def ensure_snapshot(scope: str, manifest: ContextManifest, run_id: str, experiment_id: str) -> str:
    """The LoggedModel ID for this context: the scope's latest snapshot when its hash is this one,
    else a new external model (MLflow practices §6: "when the hash differs from the
    latest snapshot for the scope"). So A -> B -> A makes a third model, and a changed hash always
    marks a change of context (reads it as a change signal). Raises on any MLflow failure; the
    caller records it."""
    digest = context_hash(manifest)
    if not _HEX.match(digest):
        raise ValueError("context_hash: must be a SHA-256 hex digest")
    latest = latest_snapshot(scope, experiment_id)
    if latest is not None and _param(latest, "context_hash") == digest:
        return _model_id(latest)
    model = mlflow.create_external_model(
        name=model_name(scope),
        params=_params(manifest, digest),
        tags={conventions.tag_text(conventions.TagKey.SCOPE): scope,
              conventions.tag_text(conventions.TagKey.FIRST_RUN_ID): run_id},
        experiment_id=experiment_id,
    )
    return _model_id(model)


def _model_id(model) -> str:
    """The LoggedModel's ID, which must be a non-empty string: a snapshot with no ID is a failed
    snapshot, never a run linked to ``"None"`` or to nothing (W-08 part 2 review r1 #1)."""
    model_id = model.model_id
    if not isinstance(model_id, str) or not model_id.strip():
        raise ValueError("the snapshot's LoggedModel has no ID")
    return model_id
