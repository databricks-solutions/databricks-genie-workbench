"""Owners of a recommendation's target (design §6.7 Owners, WI-M2-19, package/recommendation.yaml@1).

``Owners.owner_ref`` is ``recommend``'s ``owner`` lookup: ``(diagnosis, target_ref) -> owner_ref``.

- A table, metric view or column: the Unity Catalog ``owner`` of the table or metric view
  (AC-WI-M2-19.1; a column's is its table's).
- A Page: the user on its latest ``createPage`` or ``updatePage`` audit event; with no such
  event, or the audit unreadable, the curators of the Page's domain (AC-WI-M2-19.2).
- A Genie Agent: the principals granted ``CAN_MANAGE`` on it directly; a domain: its curators
  (AC-WI-M2-19.3).
- Otherwise the platform admin, ``platform_admin:<reason>`` with one of the contract's
  ``owner_fallback_reasons`` (AC-WI-M2-19.4). A lookup never fails the run: any exception is
  ``lookup_error``.

Fail closed by allow-list: an owner is shown only by a non-empty string from the reader. Anything
else a reader returns (a non-string, a blank, a list holding one) is no owner, never a guess.
Several owners are one ``owner_ref``: the distinct principals, sorted, joined by ``", "``, so the
same holders always give the same string (``GET /recommendations`` groups by it).

Every read is as the app service principal. The log names the target's kind and the reason,
never a principal or an asset name.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Callable, Iterable, Protocol

from genie_one_eval.contracts.diagnosis import Diagnosis

log = logging.getLogger("genie_one_eval.recommend.owners")

PLATFORM_ADMIN = "platform_admin"
# package/recommendation.yaml owner_fallback_reasons (a test holds them equal).
NO_AUDIT_ACCESS = "no_audit_access"
NO_DOMAIN = "no_domain"
AGENT_PERMISSIONS_UNREADABLE = "agent_permissions_unreadable"
LOOKUP_ERROR = "lookup_error"
NO_OWNER_VISIBLE = "no_owner_visible"
# recommendation 1.10 (lane Q26j, the human's PP-1, ADR-116 Q3): a domain with neither owner field set, and a
# Domains list that can't be read. Neither is a guess: the reader's words name MANAGE DOMAIN as the curators' privilege.
NO_DOMAIN_OWNER = "no_domain_owner"
DOMAIN_OWNERS_UNREADABLE = "domain_owners_unreadable"
# ADR-120 step 7 (lane FX-2, PP-1): a Page with no visible author and no visible curator. The named privilege is
# MANAGE DISCOVER (the Page owner's privilege, fix_catalogue page rows), never a guess.
NO_MANAGE_DISCOVER_HOLDER = "no_manage_discover_holder"
FALLBACK_REASONS = (NO_AUDIT_ACCESS, NO_DOMAIN, AGENT_PERMISSIONS_UNREADABLE, LOOKUP_ERROR, NO_OWNER_VISIBLE,
                    NO_DOMAIN_OWNER, DOMAIN_OWNERS_UNREADABLE, NO_MANAGE_DISCOVER_HOLDER)
TABLE_KINDS = ("table", "metric_view")
# Roles whose owner isn't the target's: the platform admin (the access lever, AC-WI-M2-20.4) and
# the question-set author (a Benchmark fix, whose target is the question).
NOT_LOOKED_UP = frozenset({PLATFORM_ADMIN, "question_set_author"})
SEPARATOR = ", "


def fallback(reason: str) -> str:
    if reason not in FALLBACK_REASONS:
        reason = LOOKUP_ERROR
    return f"{PLATFORM_ADMIN}:{reason}"


class TableOwners(Protocol):
    def owner(self, full_name: str) -> str | None:
        """The Unity Catalog owner; None when the asset doesn't exist or names none. Raises on failure."""
        ...


class PageAuthors(Protocol):
    def page_author(self, page_id: str) -> str | None:
        """The user on the Page's latest createPage or updatePage event within the audit's 365-day
        retention; None if none. Raises PermissionError when system.access.audit is unreadable, OSError on
        any other failure."""
        ...


class AgentManagers(Protocol):
    def managers(self, space_id: str) -> list[str]:
        """The principals granted CAN_MANAGE on the Genie Agent directly. Raises PermissionError
        when its permissions can't be read, OSError on any other failure."""
        ...


class DomainCurators(Protocol):
    def curators(self, domain: str) -> list[str]:
        """The domain's curators; [] when none is visible. Raises on failure."""
        ...


class DomainOwners(Protocol):
    def owners(self, tag_key: str) -> tuple[list[str], list[str]]:
        """PP-1: the domain's own (Business owner IDs, Technical owner IDs), each [] when unset. Raises when the
        Domains list can't be read, or names no domain with this tag key."""
        ...


DomainOf = Callable[[str], "str | None"]  # "page:<id>" -> "domain:<name>", or None when it has none


class _NoOwner(Exception):
    """No owner shown; ``args[0]`` is the fallback reason."""


def _principal(value: object) -> str | None:
    return value.strip() if isinstance(value, str) and value.strip() else None


def _joined(values: object) -> str | None:
    """The owners as one owner_ref, or None when the reader didn't show at least one."""
    if not isinstance(values, (list, tuple)):
        return None
    principals = [_principal(v) for v in values]
    if not principals or any(p is None for p in principals):
        return None
    return SEPARATOR.join(sorted(set(principals)))


@dataclass
class Owners:
    tables: TableOwners | None = None
    pages: PageAuthors | None = None
    agents: AgentManagers | None = None
    curators: DomainCurators | None = None
    domain_of: DomainOf | None = None
    domain_owners: DomainOwners | None = None  # lane Q26j (PP-1): a domain target's Business, then Technical owner

    def owner_ref(self, d: Diagnosis, target: str) -> str:
        """``recommend``'s ``owner``: the target's owner_ref. Never raises."""
        kind = target.partition(":")[0]
        if d.owner_role in NOT_LOOKED_UP:
            return fallback(NO_OWNER_VISIBLE)
        try:
            return self._lookup(kind, target.partition(":")[2])
        except _NoOwner as no:
            log.info("owner of a %s: %s", kind, no.args[0])
            return fallback(no.args[0])
        except Exception:  # noqa: BLE001 -- no lookup error fails the run (AC-WI-M2-19.4)
            log.warning("owner of a %s: %s", kind, LOOKUP_ERROR)
            return fallback(LOOKUP_ERROR)

    def _lookup(self, kind: str, ref: str) -> str:
        if kind in TABLE_KINDS:
            return self._table(ref)
        if kind == "column":
            parts = ref.split(".")
            if len(parts) < 4:
                raise _NoOwner(NO_OWNER_VISIBLE)
            return self._table(".".join(parts[:3]))
        if kind == "page":
            return self._page(ref)
        if kind == "agent":
            return self._agent(ref)
        if kind == "domain":
            return self._domain(ref)
        raise _NoOwner(NO_OWNER_VISIBLE)

    def _domain(self, tag_key: str) -> str:
        """PP-1 (recommendation 1.10): the domain's Business owner, then its Technical owner; neither set, or the
        list unread, says so. No curator list, scope owner or admin stands in for a domain's owner."""
        if self.domain_owners is None:
            raise _NoOwner(DOMAIN_OWNERS_UNREADABLE)
        try:
            business, technical = self.domain_owners.owners(tag_key)
        except Exception:  # noqa: BLE001 -- refused, failed or not listed: unreadable, never a guess
            raise _NoOwner(DOMAIN_OWNERS_UNREADABLE) from None
        for ids in (business, technical):
            if ids:
                owners = _joined(ids)
                if owners is None:
                    raise _NoOwner(DOMAIN_OWNERS_UNREADABLE)
                return owners
        raise _NoOwner(NO_DOMAIN_OWNER)

    def _table(self, full_name: str) -> str:
        if self.tables is None:
            raise _NoOwner(NO_OWNER_VISIBLE)
        owner = _principal(self.tables.owner(full_name))
        if owner is None:
            raise _NoOwner(NO_OWNER_VISIBLE)
        return owner

    def _page(self, page_id: str) -> str:
        unread: str | None = None  # why the audit didn't name the author, when it couldn't look
        if self.pages is None:
            unread = NO_AUDIT_ACCESS
        else:
            try:
                author = self.pages.page_author(page_id)
            except PermissionError:
                unread = NO_AUDIT_ACCESS
            except Exception:  # noqa: BLE001
                unread = LOOKUP_ERROR
            else:
                if _principal(author) is not None:
                    return _principal(author)
        # No event, or the audit unreadable: the curators of the Page's domain.
        domain = self.domain_of(f"page:{page_id}") if self.domain_of is not None else None
        if not isinstance(domain, str) or not domain.startswith("domain:") or not domain[7:].strip():
            raise _NoOwner(unread or NO_DOMAIN)
        return self._curators(domain[7:], none=unread or NO_MANAGE_DISCOVER_HOLDER)

    def _agent(self, space_id: str) -> str:
        if self.agents is None:
            raise _NoOwner(AGENT_PERMISSIONS_UNREADABLE)
        try:
            managers = self.agents.managers(space_id)
        except PermissionError:
            raise _NoOwner(AGENT_PERMISSIONS_UNREADABLE) from None
        owners = _joined(managers)
        if owners is None:
            raise _NoOwner(NO_OWNER_VISIBLE)
        return owners

    def _curators(self, domain: str, *, none: str) -> str:
        if self.curators is None:
            raise _NoOwner(none)
        owners = _joined(self.curators.curators(domain))
        if owners is None:
            raise _NoOwner(none)
        return owners


# --- the real readers, as the app service principal -------------------------------------


class SdkTableOwners:
    """``tables.get(...).owner`` through the Databricks SDK."""

    def __init__(self, workspace_client):
        self.w = workspace_client

    def owner(self, full_name: str) -> str | None:
        from databricks.sdk.errors import NotFound

        try:
            info = self.w.tables.get(full_name, include_browse=True)
        except NotFound:
            return None
        return info.owner


class StoredDomainOwners:
    """PP-1 (lane Q26j; ADR-117 Q1, lane Q26k): a domain's ``business_owner_ids`` and ``technical_owner_ids`` as
    resolve recorded them on the run's scope version (scope 1.37 resolution.domain_owners, as the resolving person
    saw them), read with no call: the engine makes no raw workspace call (the raw-HTTP guard), and the Domains API
    answers a person's own token, not the job's (permissions.md, SPK-33). A domain with no entry recorded is
    unreadable here, never ownerless."""

    def __init__(self, domains: Iterable[dict] | None):
        self.domains = {d.get("tag_key"): d for d in domains or [] if isinstance(d, dict)}

    def owners(self, tag_key: str) -> tuple[list[str], list[str]]:
        d = self.domains.get(tag_key)
        if d is None or ("business_owner_ids" not in d and "technical_owner_ids" not in d):
            raise LookupError("the domain's owner fields aren't recorded")
        return _ids(d.get("business_owner_ids")), _ids(d.get("technical_owner_ids"))


def _ids(value: object) -> list[str]:
    """An owner IDs field as strings; absent or empty is no owner, anything off the shape raises."""
    if value is None:
        return []
    if not isinstance(value, list):
        raise OSError("owner IDs off the listed shape")
    return [str(v) for v in value if str(v).strip()]


class SdkAgentManagers:
    """``permissions.get("genie", space_id)``: the access control list's direct ``CAN_MANAGE``
    grants. An inherited grant (the workspace admins on every object) isn't the agent's owner."""

    def __init__(self, workspace_client):
        self.w = workspace_client

    def managers(self, space_id: str) -> list[str]:
        from databricks.sdk.errors import NotFound, PermissionDenied

        try:
            acl = self.w.permissions.get("genie", space_id)
        except (PermissionDenied, NotFound):
            raise PermissionError("genie permissions") from None
        return direct_managers(acl.access_control_list or [])


def direct_managers(entries: Iterable) -> list[str]:
    """The principals of an access control list granted CAN_MANAGE directly. An entry with no
    principal, or a CAN_MANAGE whose inheritance isn't stated false, makes the list unreadable. Only
    the SDK's own ``PermissionLevel.CAN_MANAGE`` (built from the response) is a manage grant."""
    from databricks.sdk.service.iam import PermissionLevel

    out: list[str] = []
    for e in entries:
        principal = e.user_name or e.group_name or e.service_principal_name
        for p in e.all_permissions or []:
            if p.permission_level is not PermissionLevel.CAN_MANAGE:
                continue
            if p.inherited is True:
                continue
            if p.inherited is not False or not isinstance(principal, str) or not principal.strip():
                raise PermissionError("genie permissions: an entry not in the listed shape")
            out.append(principal)
    return out
