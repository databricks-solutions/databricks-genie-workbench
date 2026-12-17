"""The Owners section's read (Accepted).

A domain's owners are the platform's: its own Business owner and Technical owner fields, changed in Catalog Explorer
by whoever holds MANAGE DOMAIN on it or MANAGE DISCOVER. The app adds no role and no write of its own.

- ``list_entries`` (GET /owners, x-auth obo) reads the Domains list, ``GET /api/2.0/domains`` (the Beta Domains API;
  the installed databricks-sdk has no Domains service, so its API client makes the call, as the picker does), with the
  caller's own token, so the platform decides what the caller sees: a curator sees every domain, drafts included,
  and anyone else what the platform lets them. Each domain lists its ``business_owner_ids`` and
  ``technical_owner_ids``, each named through the caller's own directory reads (``users.get``, ``groups.get``,
  ``service_principals.get``) or null, "an owner the app can't name", with its Catalog Explorer link.
- The app's added owners (``scope_owner_entries``, source 3) are retired: listed once so an admin
  can set them in Catalog Explorer, they grant nothing, and nothing adds or ends one. Each listed entry keeps its
  state, read against the caller's Domains list: ended, expired, stale (no longer listed), cant_check (unreadable),
  or live; none of them grants.
- ``owner_sources`` is GET /config's: the owners list, the domain owners (out under the interim rule) and the creator.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import Any

from backend.models import DomainOwnerName, OwnerDomain, OwnerEntry, OwnerEntryList
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_settings import EvalSettings

log = logging.getLogger(__name__)

TABLE = "scope_owner_entries"
_COLUMNS = ("entry_id", "domain_id", "tag_key", "principal_kind", "principal", "added_by", "added_at", "expires_at",
            "ended_by", "ended_at")
NO_USER_TOKEN = "no_user_token"
REFUSED = "refused"


class UserTokenMissing(RuntimeError):
    """The request carries no user token, so nothing is read as the caller (the scopes module's, re-exported)."""


def _caller_client():
    """The caller's own client, bounded for reads (the scopes module's OBO pattern)."""
    from backend.services.genie_one_eval_scopes import UserTokenMissing as ScopesTokenMissing
    from backend.services.genie_one_eval_scopes import _user_client, bounded_read_client

    try:
        return bounded_read_client(_user_client())
    except ScopesTokenMissing:
        raise UserTokenMissing("user_token") from None


def _caller_domains() -> list[dict]:
    """GET /api/2.0/domains, every page, with the caller's own token (the picker's reader, _domain_list). Raises when
    the token is missing (UserTokenMissing) or the list can't be read in full."""
    from backend.services.genie_one_eval_scopes import _domain_list

    return _domain_list(_caller_client())


def _caller_names(ids: list[str]) -> dict[str, str | None]:
    """Each owner ID's name through the caller's own directory reads: a user's user name, a group's or a service
    principal's display name; None when none of them finds it (an account-level ID, or one the caller can't read)."""
    if not ids:
        return {}
    try:
        client = _caller_client()
    except Exception:  # noqa: BLE001 -- no reader: every ID is one the app can't name
        return {i: None for i in ids}
    out: dict[str, str | None] = {}
    for owner_id in ids:
        out[owner_id] = None
        for read in (lambda: client.users.get(owner_id).user_name, lambda: client.groups.get(owner_id).display_name,
                     lambda: client.service_principals.get(owner_id).display_name):
            try:
                name = read()
            except Exception:  # noqa: BLE001 -- not this kind, or not readable by the caller
                continue
            if isinstance(name, str) and name.strip():
                out[owner_id] = name.strip()
                break
    return out


def _host() -> str | None:
    from backend.services import genie_one_eval_jobs as jobs

    return jobs.workspace_host()


def _ids(value: object) -> list[str]:
    return [str(v) for v in value if str(v).strip()] if isinstance(value, list) else []


def _owner_domains(listed: list[dict]) -> list[OwnerDomain]:
    host = _host()
    every = [i for d in listed for i in (*_ids(d.get("business_owner_ids")), *_ids(d.get("technical_owner_ids")))]
    names = _caller_names(list(dict.fromkeys(every)))
    out = []
    for d in listed:
        domain_id, key = d.get("domain_id"), d.get("tag_key")
        if not isinstance(domain_id, str) or not domain_id or not isinstance(key, str) or not key:
            continue
        name = d.get("name") if isinstance(d.get("name"), str) else None
        url = f"{host.rstrip('/')}/one/discover/domains/{domain_id}" if host else None
        out.append(OwnerDomain(
            domain_id=domain_id, tag_key=key, name=name,
            business_owners=[DomainOwnerName(id=i, name=names.get(i)) for i in _ids(d.get("business_owner_ids"))],
            technical_owners=[DomainOwnerName(id=i, name=names.get(i)) for i in _ids(d.get("technical_owner_ids"))],
            catalog_explorer_url=url))
    return out


def _rows(settings: EvalSettings, where: str = "", params: dict[str, Any] | None = None) -> list[dict]:
    return store._rows_or_empty(
        settings, f"SELECT {', '.join(_COLUMNS)} FROM {settings.table(TABLE)} {where}ORDER BY added_at DESC, entry_id",
        params or {})


def _state(row: dict, domains: dict[str, str] | None, now: datetime) -> str:
    if row.get("ended_at") is not None and row.get("ended_at") != "":
        return "ended"
    expires = store.as_datetime(row.get("expires_at"))
    if expires is not None and expires <= now:
        return "expired"
    if domains is None:
        return "cant_check"
    return "live" if row["domain_id"] in domains else "stale"


def _entry(row: dict, domains: dict[str, str] | None, now: datetime) -> OwnerEntry:
    return OwnerEntry(
        entry_id=row["entry_id"], domain_id=row["domain_id"], tag_key=row["tag_key"],
        principal_kind=row["principal_kind"], principal=row["principal"], added_by=row["added_by"],
        added_at=store.as_datetime(row["added_at"]), expires_at=store.as_datetime(row.get("expires_at")),
        ended_by=row.get("ended_by") or None, ended_at=store.as_datetime(row.get("ended_at")),
        state=_state(row, domains, now))


def list_entries(settings: EvalSettings) -> OwnerEntryList:
    """GET /owners: the caller's Domains list with each domain's owners, and the retired entries, newest first."""
    try:
        listed = _caller_domains()
        unreadable = None
    except UserTokenMissing:
        listed, unreadable = None, NO_USER_TOKEN
    except Exception as exc:  # noqa: BLE001 -- refused or failed: said in words, never a partial list
        log.warning("Genie One Eval owners: the caller's Domains list wasn't read (%s)", type(exc).__name__)
        listed, unreadable = None, REFUSED
    keys = None if listed is None else {d.get("domain_id"): d.get("tag_key") for d in listed if isinstance(d, dict)}
    now = datetime.now(UTC)
    return OwnerEntryList(entries=[_entry(r, keys, now) for r in _rows(settings)], domains_readable=listed is not None,
                          domains=None if listed is None else _owner_domains([d for d in listed if isinstance(d, dict)]),
                          domains_unreadable=unreadable)


def owner_sources(settings: EvalSettings) -> list:
    """GET /config's owner_sources (api 1.70, 22.9; 1.156): each source's state,
    in source order, source 3 retired. The domain owners source is out under the interim rule
    (domains_scope_missing); the owners list and the creator are read at each view, so they show ok. Never raises."""
    from backend.models import OwnerSource

    if not (settings.catalog and settings.schema):
        return []
    return [OwnerSource(source="owners_list", state="ok", reason=None),
            OwnerSource(source="domain_owners", state="out", reason="domains_scope_missing"),
            OwnerSource(source="creator", state="ok", reason=None)]
