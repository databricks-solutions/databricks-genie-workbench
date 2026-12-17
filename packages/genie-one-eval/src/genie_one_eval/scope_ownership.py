"""Scope ownership and view-time redaction.

Pure rules. The caller reads the scope's owners list, its creator and the viewer's own read checks
at the moment of the view and passes them in, so nothing here holds a read between two views
(nothing is cached).

Sources:
- 1 ``owners_list``: the scope's ``owners`` (package/scope.yaml; package/question_set.yaml 1.7).
- 2 ``domain_owners``: off until the ``domains`` scope is on the app (the interim rule).
  Reported as out with ``domains_scope_missing``; no principal is read from a domain here.
- 3 ``owner_setting``: retired (ADR-117 Accepted): a domain's owners are its own fields, changed in
  Catalog Explorer, so the app's added owners grant nothing and no source is reported for them.
- 4 ``scope_creator``: the creator, for a generated benchmark only.

Fail closed: an entry that isn't a name grants nothing, a failed read check redacts, and only an
admin, or a principal that the sources name, sees a scope unredacted.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable
from dataclasses import dataclass

log = logging.getLogger("genie_one_eval.scope_ownership")

REDACTED_TEXT = "cites an asset you can't read"  # names no asset

SOURCE_OWNERS_LIST = "owners_list"
SOURCE_DOMAIN_OWNERS = "domain_owners"
SOURCE_SCOPE_CREATOR = "scope_creator"

REASON_DOMAINS_SCOPE_MISSING = "domains_scope_missing"


@dataclass(frozen=True)
class Viewer:
    user: str
    groups: frozenset[str] = frozenset()
    is_admin: bool = False


@dataclass(frozen=True)
class OwnerInputs:
    """What one view reads: the owners list, the creator, and whether the scope is a generated benchmark."""

    owners: tuple[str, ...] | None
    creator: str | None
    generated: bool


@dataclass(frozen=True)
class SourceState:
    source: str
    state: str  # ok | empty | out
    reason: str | None  # set when out


@dataclass(frozen=True)
class Principal:
    kind: str | None  # "user", "group", or None for a bare name (a user or a group)
    name: str


@dataclass(frozen=True)
class ScopeOwners:
    principals: frozenset[Principal]
    sources: tuple[SourceState, ...]


def _norm(value: str) -> str:
    return value.strip().lower()


def _principal(entry: object, kind: str | None = None) -> Principal | None:
    """One owners entry as a principal; None for anything that isn't a name (it grants nothing)."""
    if not isinstance(entry, str):
        return None
    text = entry.strip()
    for prefix, prefix_kind in (("user:", "user"), ("group:", "group")):
        if text.lower().startswith(prefix):
            text, kind = text[len(prefix):], prefix_kind
            break
    text = _norm(text)
    return Principal(kind, text) if text else None


def scope_owners(owners: Iterable[object] | None, creator: str | None, *, generated: bool) -> ScopeOwners:
    """The owners the sources that are on name. Source 2 grants nothing here (see the module doc); source 3 is
    retired."""
    listed = [p for p in (_principal(e) for e in (owners or ())) if p is not None]
    creator_principal = _principal(creator, "user") if generated and isinstance(creator, str) else None
    principals = frozenset(listed + ([creator_principal] if creator_principal else []))
    sources = (
        SourceState(SOURCE_OWNERS_LIST, "ok" if listed else "empty", None),
        SourceState(SOURCE_DOMAIN_OWNERS, "out", REASON_DOMAINS_SCOPE_MISSING),
        SourceState(SOURCE_SCOPE_CREATOR, "ok" if creator_principal else "empty", None),
    )
    return ScopeOwners(principals, sources)


def owners_at_view(read: Callable[[], OwnerInputs]) -> ScopeOwners:
    """The owners for one view, read now. Every call reads again; nothing is kept between views."""
    inputs = read()
    return scope_owners(inputs.owners, inputs.creator, generated=inputs.generated)


def _matches(principal: Principal, viewer: Viewer) -> bool:
    user = _norm(viewer.user)
    groups = {_norm(g) for g in viewer.groups}
    if principal.kind == "user":
        return principal.name == user
    if principal.kind == "group":
        return principal.name in groups
    return principal.name == user or principal.name in groups


def may_see_unredacted(viewer: Viewer, owners: ScopeOwners) -> bool:
    """Admins, and a viewer one of the owners names (directly or through a group), see the scope unredacted."""
    if viewer.is_admin:
        return True
    return any(_matches(p, viewer) for p in owners.principals)


@dataclass(frozen=True)
class Redaction:
    redacted: bool
    text: str | None  # REDACTED_TEXT when redacted
    unreadable: int  # cited assets the viewer's own read check refused or failed on


def redact_question(cited: Iterable[str], *, unredacted: bool, can_read: Callable[[str], bool]) -> Redaction:
    """Redact a question that cites an asset the viewer can't read.

    Every cited asset is checked before any answer text is shown. A read check that errors, times
    out, or doesn't return exactly True counts as unreadable. The log names the
    exception's class, never the asset.
    """
    if unredacted:
        return Redaction(False, None, 0)
    unreadable = 0
    for ref in cited:
        try:
            readable = can_read(ref) is True
        except Exception as exc:  # noqa: BLE001 -- fail closed
            log.warning("owner read check failed: %s", "timeout" if isinstance(exc, TimeoutError) else "error")
            readable = False
        if not readable:
            unreadable += 1
    if unreadable:
        return Redaction(True, REDACTED_TEXT, unreadable)
    return Redaction(False, None, 0)
