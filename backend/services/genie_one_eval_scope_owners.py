"""The backend's one scope-owner read: whether a viewer owns a scope, read at this view.

The rule is genie_one_eval.scope_ownership's (scope_owners, may_see_unredacted): the scope's newest version's owners
list, its creator, or an admin. This module is the one place the backend reads a scope's row for it, so
benchmarks.is_owner (GT1's corrections), the estate map's check and any later reader agree. An owners
list that can't be read grants nothing (fail closed); the creator still owns. A scope with no row is an admin's only.

Kept apart from the results reader, which imports no engine module."""

from __future__ import annotations

import json

from genie_one_eval.scope_ownership import Viewer, may_see_unredacted, scope_owners

from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_settings import EvalSettings


def _owners_list(definition_json: object) -> tuple:
    """The definition's owners list, or nothing when it can't be read as a list (fail closed)."""
    try:
        listed = json.loads(definition_json or "{}").get("owners")
    except (TypeError, ValueError, AttributeError):
        return ()
    return tuple(listed) if isinstance(listed, list) else ()


def owns_generated_scope(viewer: Viewer | None, owners: tuple | list, created_by: str) -> bool:
    """for a newest scope row already read at this view; no second query or stale owner cache."""
    return bool(viewer and viewer.user and may_see_unredacted(viewer, scope_owners(owners, created_by, generated=True)))


def scope_owner_viewer(settings: EvalSettings, scope_id: str, viewer: Viewer | None) -> bool:
    """Whether ``viewer`` owns ``scope_id`` (its newest version's owners list or its creator) or is an admin.
   : the Owners setting's entries (source 3) are retired and grant nothing."""
    if viewer is None or not viewer.user:
        return False
    rows = store._rows_or_empty(
        settings, f"SELECT definition_json, resolved_assets_json, created_by FROM {settings.table('scopes')} "
                  "WHERE scope_id = :scope_id ORDER BY version DESC LIMIT 1", {"scope_id": scope_id})
    if not rows:
        return viewer.is_admin
    row = rows[0]
    return owns_generated_scope(viewer, _owners_list(row["definition_json"]), row["created_by"])
