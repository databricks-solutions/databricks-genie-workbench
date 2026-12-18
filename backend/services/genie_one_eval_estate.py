"""The estate map shows what a run's scope contains. Only an owner of the run's scope or an admin may read it,
using the scope_ownership rule (genie_one_eval.scope_ownership: the scope's owners list, its creator, or an admin), read at this
view from the scope's newest version. A run with no scope has no estate map.

Kept apart from the results reader, which imports no engine module."""

from __future__ import annotations

from genie_one_eval.scope_ownership import Viewer

from backend.services import genie_one_eval_scope_owners as scope_owners_read
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_settings import EvalSettings

NO_RUN = object()  # the run isn't there, as distinct from a run with no scope


def run_scope(settings: EvalSettings, run_id: str):
    """The run's scope_id; None for a run with no scope; NO_RUN when there is no such run."""
    rows = store._rows_or_empty(settings, f"SELECT scope_id FROM {store.figure_runs(settings)} WHERE run_id = :run_id",
                                {"run_id": run_id})
    if not rows:
        return NO_RUN
    return rows[0].get("scope_id") or None


def may_read_estate(settings: EvalSettings, scope_id: str, viewer: Viewer | None) -> bool:
    """Whether ``viewer`` owns ``scope_id`` or is an admin: the backend's one scope-owner read (
    genie_one_eval_scope_owners.scope_owner_viewer), shared with benchmarks.is_owner."""
    return scope_owners_read.scope_owner_viewer(settings, scope_id, viewer)
